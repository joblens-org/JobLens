/* Copyright 2026 - 2026 wzycc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License. */
/* Discovery-adapter acceptance:
 *
 *   * one authoritative pass (enumerateManagers) names the live managers and
 *     owns source health; observe(manager) publishes only finalized
 *     observations with the correct native identity fields, manager
 *     manager, cgroup and members.
 *   * Missing/unreadable ads yield *no* published observation: never a crash,
 *     never a guessed identity.
 *   * start() installs the sink before any thread exists, stop() is idempotent
 *     and joined, stop()-start()-stop() is safe.
 *   * SourceHealth goes initializing -> healthy on a successful pass and
 *     -> degraded on an injected failure, then recovers.
 *
 * Everything runs against a fixture tree under a temporary root: the discovery
 * roots are injectable, so this needs no root, no eBPF and no live scheduler.
 * The eBPF event source is unavailable on an unprivileged host, which the
 * adapters report as an explicit source note; the process-table manager pass is
 * the part under test.
 */
#include "core/job_registry.hpp"
#include "core/job_identity.hpp"
#include "core/job_discovery.hpp"
#include "core/liveness.hpp"
#include "core/scheduler_adapter.hpp"
#include "common/procfs.hpp"
#include "job_watcher/condor_adapter.hpp"
#include "job_watcher/condor_job_watcher.hpp"
#include "job_watcher/slurm_adapter.hpp"
#include "job_watcher/slurm_job_watcher.hpp"
#include "common/config.hpp"
#include "collection_runtime_fixture.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <unistd.h>

namespace fs = std::filesystem;

struct JobRegistryNamespaceTestAccess {
    static void forkHint(JobRegistry& registry, uint64_t id, pid_t child)
    {
        registry.attributionJobAddPid(id, child);
    }
};

namespace {

constexpr std::int64_t kFakeNowMs = 1700000000123LL;

void check(bool condition, const std::string& message)
{
    if (!condition) throw std::runtime_error(message);
}

void write_file(const fs::path& path, const std::string& content)
{
    std::error_code ec;
    fs::create_directories(path.parent_path(), ec);
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) throw std::runtime_error("cannot write " + path.string());
    out.write(content.data(), static_cast<std::streamsize>(content.size()));
    if (!out) throw std::runtime_error("write failed " + path.string());
}

// /proc/<pid>/stat with `start_ticks` in field 22 (starttime).
std::string stat_line(pid_t pid, const std::string& comm, pid_t ppid, std::uint64_t start_ticks)
{
    std::string line = std::to_string(pid) + " (" + comm + ") S " + std::to_string(ppid);
    for (int field = 5; field <= 21; ++field) line += " 0";
    line += " " + std::to_string(start_ticks) + " 4096 200 0 0 0 0 0 0 0 0 0 0 0\n";
    return line;
}

std::string env_block(const std::vector<std::pair<std::string, std::string>>& variables)
{
    std::string block;
    for (const auto& variable : variables) {
        block += variable.first;
        block += '=';
        block += variable.second;
        block += '\0';
    }
    return block;
}

void make_process(const fs::path& proc_root, pid_t pid, const std::string& comm, pid_t ppid,
                  std::uint64_t start_ticks,
                  const std::vector<std::pair<std::string, std::string>>& environment,
                  const std::string& cgroup_relative)
{
    const auto dir = proc_root / std::to_string(pid);
    fs::create_directories(dir);
    write_file(dir / "stat", stat_line(pid, comm, ppid, start_ticks));

    std::string cmdline = comm + " -f";
    cmdline.push_back('\0');
    write_file(dir / "cmdline", cmdline);
    write_file(dir / "environ", env_block(environment));
    write_file(dir / "cgroup", "0::" + cgroup_relative + "\n");
}

void make_cgroup(const fs::path& cgroup_root, const std::string& relative,
                 const std::vector<pid_t>& pids)
{
    std::string content;
    for (pid_t pid : pids) content += std::to_string(pid) + "\n";
    write_file(cgroup_root / fs::path(relative).relative_path() / "cgroup.procs", content);
}

// The kernel's per-task children file: without a job-scoped cgroup this is the
// only membership source the adapters may read (never a process-table pass).
void make_children(const fs::path& proc_root, pid_t pid, const std::vector<pid_t>& children)
{
    std::string content;
    for (pid_t child : children) content += std::to_string(child) + " ";
    write_file(proc_root / std::to_string(pid) / "task" / std::to_string(pid) / "children",
               content);
}

// Fixture layout mirrors real discovery inputs:
//   <root>/proc/<pid>/{stat,cmdline,environ,cgroup}  process table + env
//   <root>/cgroup/.../cgroup.procs                   execution cgroup membership
//   <root>/condor/ads/*.ad                           _CONDOR_JOB_AD files
//   <root>/slurmd/job<id>/                           slurmd spool per-job dirs
struct Fixture {
    fs::path root;
    fs::path proc;
    fs::path cgroup;
    fs::path ads;
    fs::path slurmd;
    fs::path good_ad;
    fs::path ad_without_global_job_id;
    fs::path missing_ad;

    ~Fixture()
    {
        if (root.empty()) return;
        std::error_code ec;
        fs::remove_all(root, ec);
    }
};

// Fills `fixture` in place: the object owns the temp root and removes it.
void make_fixture(Fixture& fixture, const std::string& base)
{
    std::string pattern = base + ".XXXXXX";
    std::vector<char> buffer(pattern.begin(), pattern.end());
    buffer.push_back('\0');
    char* created = ::mkdtemp(buffer.data());
    if (!created) throw std::runtime_error("mkdtemp failed for " + base);
    fixture.root = created;
    fixture.proc = fixture.root / "proc";
    fixture.cgroup = fixture.root / "cgroup";
    fixture.ads = fixture.root / "condor" / "ads";
    fixture.slurmd = fixture.root / "slurmd";
    fixture.good_ad = fixture.ads / "76226337.0.ad";
    fixture.ad_without_global_job_id = fixture.ads / "no-global-job-id.ad";
    fixture.missing_ad = fixture.ads / "missing.ad";

    write_file(fixture.proc / "sys" / "kernel" / "random" / "boot_id", "boot-fixture-0001\n");
    fs::create_directories(fixture.cgroup);
    fs::create_directories(fixture.ads);

    write_file(fixture.good_ad,
               "GlobalJobId = \"scheduler@schedd07.fixture#76226337.0#1775723895\"\n"
               "Owner = \"alice\"\n"
               "AcctGroup = \"fixture.long\"\n"
               "PrimaryUnixGroup = \"fixture\"\n"
               "Cmd = \"/bin/sleep\"\n");
    // An ad that exists but cannot name a job: incomplete, never guessed.
    write_file(fixture.ad_without_global_job_id, "Owner = \"bob\"\n");

    // Condor: one healthy execution with two member processes in its slot
    // cgroup, one starter whose ad file is missing, one whose ad has no
    // GlobalJobId.
    make_process(fixture.proc, 4101, "condor_starter", 1, 7001,
                 {{"_CONDOR_JOB_AD", fixture.good_ad.string()}}, "/htcondor/slot1");
    make_process(fixture.proc, 4110, "sleep", 4101, 7010, {{"CONDOR_SLOT", "1"}},
                 "/htcondor/slot1");
    make_process(fixture.proc, 4111, "sleep", 4101, 7011, {{"CONDOR_SLOT", "1"}},
                 "/htcondor/slot1");
    make_cgroup(fixture.cgroup, "/htcondor/slot1", {4101, 4110, 4111});
    // Every slot directory exists with its cgroup.procs, mirroring the real
    // startd layout the cgroup-subtree enumeration tier lists.
    make_cgroup(fixture.cgroup, "/htcondor/slot2", {4201});
    make_cgroup(fixture.cgroup, "/htcondor/slot3", {4301});

    make_process(fixture.proc, 4201, "condor_starter", 1, 7020,
                 {{"_CONDOR_JOB_AD", fixture.missing_ad.string()}}, "/htcondor/slot2");
    make_process(fixture.proc, 4301, "condor_starter", 1, 7030,
                 {{"_CONDOR_JOB_AD", fixture.ad_without_global_job_id.string()}},
                 "/htcondor/slot3");

    // Slurm: one stepd with two member processes, one stepd without any
    // attributable member, and a spool job directory with no live stepd.
    make_process(fixture.proc, 5101, "slurmstepd", 1, 8001, {{"SLURM_VERSION", "24.05"}},
                 "/slurm/job_9002/step_3");
    make_process(fixture.proc, 5110, "sleep", 5101, 8010,
                 {{"SLURM_JOB_ID", "9002"},
                  {"SLURM_STEP_ID", "3"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"},
                  {"SLURM_JOB_USER", "alice"},
                  {"SLURM_JOB_NAME", "demo"},
                  {"SLURM_JOB_PARTITION", "debug"},
                  {"SLURM_JOB_ACCOUNT", "fixture-account"}},
                 "/slurm/job_9002/step_3");
    make_process(fixture.proc, 5111, "sleep", 5101, 8011,
                 {{"SLURM_JOB_ID", "9002"},
                  {"SLURM_STEP_ID", "3"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}},
                 "/slurm/job_9002/step_3");
    make_cgroup(fixture.cgroup, "/slurm/job_9002/step_3", {5101, 5110, 5111});

    make_process(fixture.proc, 5201, "slurmstepd", 1, 8100, {{"SLURM_VERSION", "24.05"}},
                 "/slurm/job_9003/step_1");

    fs::create_directories(fixture.slurmd / "job9001");
    fs::create_directories(fixture.slurmd / "not-a-job-directory");
}

// The explicit per-adapter namespace override. Condor fixtures pass the
// cluster namespace here; slurm fixtures pass "" so their observations
// derive the namespace from the fixture environ (or stay incomplete, as the
// spool-only entries must).
DiscoveryOptions fixture_options(const Fixture& fixture,
                                 const std::string& clusterName = "htcondor-fixture")
{
    DiscoveryOptions options;
    options.enable_event_source = false;  // unprivileged fixture: no eBPF
    options.discovery.proc_root = fixture.proc.string();
    options.discovery.cgroup_root = fixture.cgroup.string();
    options.discovery.fixture_cgroup = true;
    options.discovery.clusterName = clusterName;
    options.clock = [] { return kFakeNowMs; };
    return options;
}

// The result of one authoritative pass: the enumerated managers plus the Job
// of every manager this test could observe. The registry observes only the
// managers it does not track yet; observing all of them here is the same read
// path.
struct PassSummary {
    ManagerSet set;
    std::vector<Job> jobs;
    std::size_t unobservable = 0;
};

PassSummary run_pass(IDiscoverySource& source)
{
    PassSummary summary;
    summary.set = source.enumerateManagers();
    summary.jobs.reserve(summary.set.managers.size());
    for (const auto& manager : summary.set.managers) {
        auto job = source.observe(manager);
        if (job) summary.jobs.push_back(std::move(*job));
        else ++summary.unobservable;
    }
    return summary;
}

// A published observation is finalized, so a native id is enough to find it.
const Job* find_complete(const std::vector<Job>& jobs, const std::string& job_native_id)
{
    for (const auto& job : jobs) {
        if (job.JobNativeID == job_native_id) return &job;
    }
    return nullptr;
}

const ProcessIdentity* manager_for(const ManagerSet& set, pid_t pid)
{
    for (const auto& manager : set.managers) {
        if (manager.pid == pid) return &manager;
    }
    return nullptr;
}

std::vector<pid_t> member_pids(const Job& job)
{
    std::vector<pid_t> pids;
    for (const auto& pid_identity : job.execution.pid_identities) {
        pids.push_back(pid_identity.pid);
    }
    return pids;
}

// Managers of the published jobs, in observation order.
std::vector<ProcessIdentity> observed_managers(const std::vector<Job>& jobs)
{
    std::vector<ProcessIdentity> managers;
    managers.reserve(jobs.size());
    for (const auto& job : jobs) managers.push_back(job.execution.manager);
    return managers;
}

// Deterministic comparison order: the enumeration's order is not part of the
// contract, the (pid, start ticks, boot id) set is.
void sort_managers(std::vector<ProcessIdentity>& managers)
{
    std::sort(managers.begin(), managers.end(),
              [](const ProcessIdentity& lhs, const ProcessIdentity& rhs) {
                  if (lhs.pid != rhs.pid) return lhs.pid < rhs.pid;
                  if (lhs.start_ticks != rhs.start_ticks)
                      return lhs.start_ticks < rhs.start_ticks;
                  return lhs.boot_id < rhs.boot_id;
              });
}

bool contains(const std::string& haystack, const std::string& needle)
{
    return haystack.find(needle) != std::string::npos;
}

// A DiscoverySink carrying only the registration callback (the fixture has
// no eBPF, so no exec hints can arrive).
DiscoverySink discovery_sink(JobSink on_job)
{
    DiscoverySink sink;
    sink.on_job = std::move(on_job);
    return sink;
}


// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

void condor_pass_finds_fixture_job(const Fixture& fixture)
{
    CondorJobWatcher watcher(fixture_options(fixture), "htcondor");
    check(watcher.health().state == SourceState::Initializing,
          "a fresh adapter starts in SourceState::Initializing");
    check(!watcher.polling(), "constructing a discovery adapter must not start polling");

    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "condor pass must succeed on the fixture: " + pass.set.error);
    check(pass.set.complete, "condor pass must report complete source coverage");
    check(pass.set.managers.size() == 3,
          "three slot cgroups must name three managers, got " +
              std::to_string(pass.set.managers.size()));
    check(pass.jobs.size() == 1 && pass.unobservable == 2,
          "one complete and two unobservable condor managers, got jobs=" +
              std::to_string(pass.jobs.size()) + " unobservable=" +
              std::to_string(pass.unobservable));
    const std::string note = watcher.health().last_note;
    check(contains(note, "starters enumerated from cgroup subtree"),
          "the cgroup-subtree enumeration tier must engage and say so in the health notes");
    check(contains(note, "eBPF"),
          "an unavailable/disabled eBPF event source must be reported as an explicit note");
    // Every observed Job carries a process-monotonic read order, assigned
    // before the builder reads, so the store can reject an older pass

    for (const auto& discovered : pass.jobs)
        check(discovered.execution.read_order > 0,
              "a discovered Job must carry a read order");

    const auto* job = find_complete(pass.jobs, "76226337.0");
    check(job != nullptr, "the fixture Condor job must be a complete discovery");
    check(job->subtype_name == "condor", "scheduler type must be condor");
    const auto identity = canonicalize(selector_of(*job));
    check(identity.has_value(), "a ready discovery resolves a canonical identity");
    check(identity->key() == "condor|htcondor-fixture@scheduler@schedd07.fixture|76226337.0",
          "canonical key must keep cluster namespace, schedd tag and native id, got " +
              identity->key());
    check(job->clusterTag == "scheduler@schedd07.fixture",
          "the schedd namespace must come from the job ad");
    check(job->execution.manager.pid == 4101 &&
              job->execution.manager.start_ticks == 7001,
          "manager pid/start ticks must identify the executing condor_starter");
    check(job->execution.manager.boot_id == "boot-fixture-0001",
          "manager must carry the boot id");
    check(job->execution.manager.complete(), "manager evidence must be complete");
    const auto& condor_attr = std::get<CondorJobAttr>(job->sub_attr);
    check(condor_attr.slots_cgroup_path == (fixture.cgroup / "htcondor" / "slot1").string(),
          "the slot cgroup path must be discovered, got " + condor_attr.slots_cgroup_path);
    check(job->execution.pid_identities_authoritative, "member process identities must be complete");
    const auto members = member_pids(*job);
    check(members.size() == 2 && members[0] == 4110 && members[1] == 4111,
          "members are the slot cgroup processes without the starter");
    check(condor_attr.owner == "alice", "owner must come from the job ad");
    check(condor_attr.scheduler_host == "schedd07.fixture",
          "schedd host must come from the job ad");
    check(condor_attr.acct_group == "fixture.long" && condor_attr.unix_group == "fixture",
          "Condor group facts must come from the validated same ad");
    // JL-04: the typed pair is the rule/identity substrate the string render
    // was built from; losing it leaves typed selectors matching 0.
    check(condor_attr.cluster_id == 76226337 && condor_attr.proc_id == 0,
          "the typed cluster/proc pair must come from the ad's GlobalJobId, got " +
              std::to_string(condor_attr.cluster_id) + "." +
              std::to_string(condor_attr.proc_id));

    const auto health = watcher.health();
    check(health.state == SourceState::Healthy, "a successful pass makes the source healthy");
    check(health.last_scan_success_ms == kFakeNowMs,
          "health must record the successful pass timestamp");
    check(health.consecutive_failures == 0, "a successful pass resets the failure count");
    check(!health.polling, "the manager pass alone must not start a poll thread");
}

void condor_incomplete_observations_are_not_published(const Fixture& fixture)
{
    CondorJobWatcher watcher(fixture_options(fixture), "htcondor");
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "condor pass must succeed: " + pass.set.error);

    // Incomplete discoveries are never published, so the registry cannot see a
    // half-read job. The two starters with an unusable ad are enumerated (they
    // are live managers) but observe() answers nullopt for them.
    check(pass.unobservable == 2,
          "both starters with an unusable ad must stay unpublished, got " +
              std::to_string(pass.unobservable));
    const auto* missing_ad = manager_for(pass.set, 4201);
    check(missing_ad != nullptr, "the starter with the missing ad must be enumerated");
    check(!watcher.observe(*missing_ad).has_value(),
          "a missing ad file must not publish a Job");
    const auto* unnamed_ad = manager_for(pass.set, 4301);
    check(unnamed_ad != nullptr, "the starter with the nameless ad must be enumerated");
    check(!watcher.observe(*unnamed_ad).has_value(),
          "an ad without GlobalJobId must not publish a Job");
    for (const auto& discovered : pass.jobs) {
        check(!discovered.JobNativeID.empty(),
              "no native job id may be synthesized for an unreadable ad");
        check(execution_complete(discovered.execution),
              "a published discovery must carry complete execution evidence");
    }
}

void slurm_pass_finds_fixture_job(const Fixture& fixture)
{
    auto options = fixture_options(fixture, "");
    SlurmJobWatcher watcher(options, fixture.slurmd.string());

    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "slurm pass must succeed on the fixture: " + pass.set.error);
    check(pass.set.complete, "slurm pass must report complete source coverage");
    check(pass.set.managers.size() == 2,
          "two slurmstepd processes must name two managers, got " +
              std::to_string(pass.set.managers.size()));
    check(pass.jobs.size() == 1 && pass.unobservable == 1,
          "one complete and one unobservable slurm manager, got jobs=" +
              std::to_string(pass.jobs.size()) + " unobservable=" +
              std::to_string(pass.unobservable));

    const auto* job = find_complete(pass.jobs, "9002");
    check(job != nullptr, "the fixture Slurm job must be a complete discovery");
    check(job->subtype_name == "slurm", "scheduler type must be slurm");
    const auto& slurm_step_attr = std::get<SlurmJobAttr>(job->sub_attr);
    check(slurm_step_attr.step_id == 3,
          "step id must be the normalized member step");
    auto slurm_selector = selector_of(*job);
    if (const auto step_name = SlurmJob::special_step_name(slurm_step_attr.step_id))
        slurm_selector.step_id = *step_name;
    else
        slurm_selector.step_id = std::to_string(slurm_step_attr.step_id);
    const auto slurm_identity = canonicalize(slurm_selector);
    check(slurm_identity && slurm_identity->key() == "slurm|slurm-fixture|9002|3",
          "canonical key must keep cluster, job id and step");
    check(job->execution.manager.pid == 5101 &&
              job->execution.manager.start_ticks == 8001,
          "manager pid/start ticks must identify the executing slurmstepd");
    const auto& slurm_attr = std::get<SlurmJobAttr>(job->sub_attr);
    check(slurm_attr.cgroup_path ==
              (fixture.cgroup / "slurm" / "job_9002" / "step_3").string(),
          "the step cgroup path must be discovered, got " + slurm_attr.cgroup_path);
    const auto members = member_pids(*job);
    check(members.size() == 2 && members[0] == 5110 && members[1] == 5111,
          "members are the step processes without slurmstepd");
    check(job->execution.pid_identities_authoritative,
          "a readable step cgroup must make the member set authoritative");
    check(slurm_attr.user == "alice" && slurm_attr.job_name == "demo" &&
              slurm_attr.partition == "debug",
          "scheduler metadata must come from the members' environment");
    check(slurm_attr.acct_group == "fixture-account" && slurm_attr.unix_gid == -1,
          "Slurm must read the account without guessing an absent gid");

    // A slurmstepd without attributable members is enumerated (it is live) but
    // never published, so the registry cannot see a half-read job.
    const auto* unattributable = manager_for(pass.set, 5201);
    check(unattributable != nullptr, "the unattributable stepd must be enumerated");
    check(!watcher.observe(*unattributable).has_value(),
          "a slurmstepd without attributable members must not publish a Job");
    for (const auto& discovered : pass.jobs) {
        check(execution_complete(discovered.execution),
              "a published slurm discovery must carry complete execution evidence");
    }
}

// The spool source no longer produces observations; it only participates in
// the pass coverage. An unreadable configured spool root must degrade the
// source, and spool entries must never become managers.
void slurm_spool_root_is_pass_coverage(const Fixture& fixture)
{
    auto options = fixture_options(fixture, "");
    const auto spool = fixture.root / "missing-spool";
    SlurmJobWatcher watcher(options, spool.string());

    const auto failed = watcher.enumerateManagers();
    check(!failed.complete,
          "an unreadable configured spool root must make the pass incomplete");
    check(contains(failed.error, "spool"),
          "the pass error must name the spool root: " + failed.error);
    check(failed.managers.size() == 2,
          "the live stepds are still enumerated, got " +
              std::to_string(failed.managers.size()));
    auto health = watcher.health();
    check(health.state == SourceState::Degraded,
          "an incomplete pass degrades the source");
    check(health.consecutive_failures == 1, "the failure count must advance");

    fs::create_directories(spool);
    const auto recovered = watcher.enumerateManagers();
    check(recovered.error.empty() && recovered.complete,
          "the pass recovers once the spool root is readable: " + recovered.error);
    check(recovered.managers.size() == 2,
          "spool entries must not become managers, got " +
              std::to_string(recovered.managers.size()));
    health = watcher.health();
    check(health.state == SourceState::Healthy,
          "a readable spool root restores healthy state");
}


void health_degrades_and_recovers(const Fixture& fixture)
{
    auto options = fixture_options(fixture);
    options.discovery.proc_root = (fixture.root / "missing-proc").string();
    CondorJobWatcher watcher(options, "htcondor");
    check(watcher.health().state == SourceState::Initializing, "starts initializing");

    const auto failed = watcher.enumerateManagers();
    check(!failed.error.empty(), "a pass against a missing proc root must fail");
    check(!failed.complete, "a failed pass is never complete");
    check(failed.managers.empty(), "a failed pass must not invent managers");
    check(contains(failed.error, "missing-proc"), "the pass error must name the missing root");

    auto health = watcher.health();
    check(health.state == SourceState::Degraded, "a failed pass degrades the source");
    check(contains(health.last_error, "missing-proc"), "health must keep the failure text");
    check(health.consecutive_failures == 1, "the failure count must advance");
    check(health.last_scan_success_ms == 0, "a failure must not look like a success");

    watcher.set_discovery_environment(fixture_options(fixture).discovery);
    const auto recovered = watcher.enumerateManagers();
    check(recovered.error.empty() && recovered.complete,
          "the pass recovers once the root is readable: " + recovered.error);
    health = watcher.health();
    check(health.state == SourceState::Healthy, "a successful pass restores healthy state");
    check(health.consecutive_failures == 0, "recovery resets the failure count");
    check(health.last_scan_success_ms == kFakeNowMs, "recovery records the success timestamp");
    check(health.last_error.empty(), "a successful pass clears the last error");
}

void rescan_request_is_consumed(const Fixture& fixture)
{
    CondorJobWatcher watcher(fixture_options(fixture), "htcondor");
    watcher.request_rescan();
    check(watcher.health().rescan_requested, "a rescan request must be visible in health");
    watcher.enumerateManagers();
    check(!watcher.health().rescan_requested, "a pass satisfies the pending rescan request");
}

void construction_does_nothing_until_start(const Fixture& fixture)
{
    // The only construction path: no Config read, no eBPF load, no thread.
    CondorJobWatcher watcher(fixture_options(fixture), "htcondor");
    check(!watcher.polling(), "a fresh adapter must not poll");
    check(!watcher.thread_joinable(), "a fresh adapter must not own a thread");
    check(!watcher.health().polling, "health must not report polling before start()");
    check(watcher.health().state == SourceState::Initializing,
          "a fresh adapter is initializing until a pass ran");

    // A pass before start() works: the registry heartbeat owns the timing.
    const auto early = watcher.enumerateManagers();
    check(early.error.empty() && early.complete,
          "the manager pass must work without start(): " + early.error);
    check(watcher.health().state == SourceState::Healthy,
          "a pass records its health without start()");
}

void observe_hint_targets_one_execution(const Fixture& fixture)
{
    CondorJobWatcher condor(fixture_options(fixture), "htcondor");
    // 4110 is a member process whose parent is the starter 4101.
    const auto targeted = condor.observeForHint(4110);
    check(targeted.has_value(), "a hint under a starter must resolve");
    check(targeted->JobNativeID == "76226337.0",
          "the targeted discovery must name the fixture job");
    check(targeted->execution.manager.pid == 4101,
          "the manager is the hint's parent (the starter)");
    check(member_pids(*targeted).size() == 2,
          "the targeted discovery keeps the cgroup member list");

    // Unresolvable hints yield nullopt; discovery then waits for the next pass.
    check(!condor.observeForHint(9999).has_value(), "a dead pid must not resolve");
    check(!condor.observeForHint(4101).has_value(),
          "a pid whose parent is not a starter must not resolve");

    auto slurm_options = fixture_options(fixture, "");
    SlurmJobWatcher slurm(slurm_options, fixture.slurmd.string());
    // 5110's parent is the stepd 5101 of job 9002 step 3.
    const auto step = slurm.observeForHint(5110);
    check(step.has_value(), "a hint under a stepd must resolve");
    check(step->JobNativeID == "9002" &&
              std::get<SlurmJobAttr>(step->sub_attr).step_id == 3,
          "the targeted slurm discovery must name job and step");
    check(step->execution.manager.pid == 5101,
          "the manager is the hint's parent (the stepd)");
}

void polymorphic_source_interface(const Fixture& fixture)
{
    CondorJobWatcher condor(fixture_options(fixture), "htcondor");
    SlurmJobWatcher slurm(fixture_options(fixture, ""));

    IDiscoverySource* sources[] = {&condor, &slurm};
    check(sources[0]->name() == "condor", "the condor source must name itself");
    check(sources[0]->name() == "condor", "condor type");
    check(sources[1]->name() == "slurm", "the slurm source must name itself");
    check(sources[1]->name() == "slurm", "slurm type");

    for (IDiscoverySource* source : sources) {
        source->requestRescan();
        check(source->health().rescan_requested,
              "the interface must expose the rescan request");
        const ManagerSet pass = source->enumerateManagers();
        check(source->health().rescan_requested == false,
              "an interface pass satisfies the rescan request");
        check(pass.error.empty() && pass.complete,
              "the interface pass must complete against the fixture: " + pass.error);
        check(source->health().state == SourceState::Healthy,
              "the interface health must record the pass");
    }

    // Without an event source there is nothing to poll; the sink stays installed.
    check(!sources[0]->start(DiscoverySink{}),
          "start() without an event source must report nothing to poll");
}

void lifecycle_is_safe(const Fixture& fixture)
{
    CondorJobWatcher watcher(fixture_options(fixture), "htcondor");

    std::atomic<int> delivered{0};
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    check(delivered.load() == 0,
          "no callback may run before start(): the sink is a start() argument");

    // The fixture has no event source, so there is nothing to poll: start()
    // refuses the thread and discovery stays with the registry pass.
    check(!watcher.start(discovery_sink(
              [&delivered](const Job&) { delivered.fetch_add(1); return UpsertResult{}; })),
          "start() without an event source must report nothing to poll");
    check(!watcher.polling(), "a refused start() must not report polling");
    check(!watcher.thread_joinable(), "a refused start() must not own a thread");
    check(!watcher.health().polling, "health must not report polling after a refused start");

    watcher.stop();
    check(!watcher.polling() && !watcher.thread_joinable(),
          "stop() after a refused start() is safe");
    watcher.stop();  // idempotent
    check(!watcher.thread_joinable(), "a second stop() must stay a no-op");

    // The adapter stays usable for the authoritative pass after start()/stop().
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty() && pass.set.complete,
          "the adapter must serve a pass after stop(): " + pass.set.error);
    check(pass.jobs.size() == 1 && pass.unobservable == 2,
          "the pass must still publish the fixture job, got jobs=" +
              std::to_string(pass.jobs.size()));
    check(delivered.load() == 0,
          "the exec-event sink must not receive manager-pass discoveries");

    // Same lifecycle for the Slurm adapter.
    SlurmJobWatcher slurm(fixture_options(fixture, ""));
    check(!slurm.start(discovery_sink([](const Job&) { return UpsertResult{}; })),
          "the Slurm adapter must refuse a thread without an event source");
    check(!slurm.polling() && !slurm.thread_joinable(),
          "a refused Slurm start() must own no thread");
    slurm.stop();
    slurm.stop();
    check(!slurm.polling() && !slurm.thread_joinable(), "Slurm stop() is idempotent and joined");
}

// ---------------------------------------------------------------------------
// Adapter fact refresh: the per-record reader the unified update chain uses.
// managerOfPid names the framework supervisor of one job pid; refreshFacts
// refreshes one record in place (facts + execution evidence) and reports what
// the CALLER's probes saw, so the registry keeps deciding removal.
// ---------------------------------------------------------------------------

// One Condor record as the registry holds it: typed facts, a member identity
// and no manager yet — refreshFacts must recover the manager from the member.
Job condor_refresh_record(const Fixture& fixture)
{
    Job job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    job.JobNativeID = "76226337.0";
    job.clusterName = "htcondor-fixture";
    CondorJobAttr attr;
    attr.slots_cgroup_path = (fixture.cgroup / "htcondor" / "slot1").string();
    job.sub_attr = attr;
    job.execution.pid_identities = {ProcessIdentity{4110, 7010, "boot-fixture-0001"}};
    return job;
}

// A process probe that records what it was asked and reports the fixture
// manager as gone: the adapter must consume the answer, not re-probe.
ProcessLivenessProbe recording_probe(std::vector<pid_t>& asked, pid_t dead_pid)
{
    return [&asked, dead_pid](const ProcessIdentity& identity) -> LivenessResult {
        asked.push_back(identity.pid);
        if (identity.pid == dead_pid)
            return LivenessResult{LivenessState::Dead, "fixture: manager ended"};
        return LivenessResult{LivenessState::Alive, "fixture: process live"};
    };
}

void condor_adapter_refresh_evidence(const Fixture& fixture)
{
    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr,
          "the condor adapter must expose its watcher through source()");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    // managerOfPid: the starter that launched the job process.
    const auto manager = adapter.managerOfPid(4110);
    check(manager.has_value(), "a condor job process must resolve its starter");
    check(manager->pid == 4101 && manager->start_ticks == 7001,
          "the manager identity must be the parent's pid and start ticks");
    check(manager->boot_id == "boot-fixture-0001",
          "the manager identity must carry the fixture boot id");
    check(manager->complete(), "a resolved manager must be a complete identity");
    check(!adapter.managerOfPid(4101).has_value(),
          "a pid whose parent is not a condor_starter must not resolve");
    check(!adapter.managerOfPid(9999).has_value(), "an absent pid must not resolve");

    Job job = condor_refresh_record(fixture);
    std::vector<pid_t> asked;
    const ProcessLivenessProbe process_probe = recording_probe(asked, 4101);
    const RefreshResult result =
        adapter.refreshFacts(job, process_probe, make_cgroup_membership_probe());

    check(job.execution.read_order > 0, "refreshFacts must assign a read order");
    check(job.execution.manager.pid == 4101 && job.execution.manager.start_ticks == 7001 &&
              job.execution.manager.boot_id == "boot-fixture-0001",
          "refreshFacts must resolve the manager from a member pid");
    check(job.execution.manager.complete(),
          "a refresh whose manager is resolvable must leave a complete manager");
    check(job.JobNativeID == "76226337.0",
          "a targeted refresh must keep the record's native id, got " + job.JobNativeID);
    check(job.clusterTag.empty() && job.clusterName == "htcondor-fixture",
          "a refresh must not rewrite the record's creation namespace, got '" +
              job.clusterTag + "'");
    const auto members = member_pids(job);
    check(members.size() == 2 && members[0] == 4110 && members[1] == 4111,
          "refreshFacts must refresh the member set from the slot cgroup");
    check(job.execution.pid_identities[0].start_ticks == 7010 &&
              job.execution.pid_identities[0].boot_id == "boot-fixture-0001",
          "member evidence must carry the full process triple");
    check(job.execution.pid_identities_authoritative,
          "a readable slot cgroup makes the member list authoritative");

    check(result.manager == LivenessState::Dead,
          "the injected process probe must decide manager liveness");
    check(!asked.empty() && asked.front() == 4101,
          "the injected probe must be asked about the manager first");
    check(result.any_pid_identity_live, "a live member process must be reported");
    check(!result.pid_identity_inconclusive,
          "the fixture probe answers every member, so none is inconclusive");
    check(!result.cgroup_empty_confirmed,
          "a non-empty execution cgroup is not confirmed empty");

    // The cgroup probe is the caller's too: a readable but empty cgroup is the
    // positive termination evidence the removal rule needs.
    const CgroupMembershipProbe empty_cgroup = [](const std::string&) {
        CgroupMembership membership;
        membership.readable = true;
        return membership;
    };
    const RefreshResult empty = adapter.refreshFacts(job, process_probe, empty_cgroup);
    check(empty.cgroup_empty_confirmed,
          "a readable empty execution cgroup must be reported as confirmed empty");

    // A record with no resolvable manager and no cgroup path reports an
    // Unknown manager: unresolved is never death evidence.
    Job orphan;
    orphan.subtype = JobSubType::Condor;
    orphan.subtype_name = "condor";
    orphan.sub_attr = CondorJobAttr{};
    orphan.execution.pid_identities = {ProcessIdentity{9999, 0, {}}};
    const RefreshResult unresolved =
        adapter.refreshFacts(orphan, process_probe, make_cgroup_membership_probe());
    check(unresolved.manager == LivenessState::Unknown,
          "a record without a manager identity must report Unknown, not Dead");
    check(!unresolved.cgroup_empty_confirmed,
          "a record without a cgroup path cannot confirm an empty cgroup");
}

void slurm_adapter_refresh_evidence(const Fixture& fixture)
{
    SlurmSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<SlurmJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the slurm adapter must expose its watcher through source()");
    watcher->set_discovery_environment(fixture_options(fixture, "").discovery);

    // The per-job manager is slurmstepd, never slurmd.
    const auto manager = adapter.managerOfPid(5110);
    check(manager.has_value(), "a slurm job process must resolve its step daemon");
    check(manager->pid == 5101 && manager->start_ticks == 8001,
          "the manager identity must be the stepd's pid and start ticks");
    check(manager->boot_id == "boot-fixture-0001",
          "the manager identity must carry the fixture boot id");
    check(!adapter.managerOfPid(5101).has_value(),
          "a pid whose parent is not a slurmstepd must not resolve");

    Job job;
    job.subtype = JobSubType::Slurm;
    job.subtype_name = "slurm";
    job.JobNativeID = "9002";
    SlurmJobAttr attr;
    attr.job_id = 9002;
    attr.step_id = 3;
    attr.clusterName = "slurm-fixture";
    attr.cgroup_path = (fixture.cgroup / "slurm" / "job_9002" / "step_3").string();
    job.sub_attr = attr;
    job.execution.pid_identities = {ProcessIdentity{5110, 8010, "boot-fixture-0001"}};

    // A persisted shared daemon tree (an older row) must not become this job's
    // scope for probing or kernel attribution.
    Job shared_path = job;
    SlurmJobAttr shared_attr = attr;
    shared_attr.cgroup_path = (fixture.cgroup / "system.slice" / "slurmd.service").string();
    shared_path.sub_attr = shared_attr;
    check(adapter.cgroupPathOf(shared_path).empty(),
          "a shared slurmd cgroup must never be reported as the job scope");
    check(adapter.cgroupPathOf(job) == attr.cgroup_path,
          "a job-scoped step cgroup must stay this job's scope");

    std::vector<pid_t> asked;
    const ProcessLivenessProbe process_probe = recording_probe(asked, 5101);
    const RefreshResult result =
        adapter.refreshFacts(job, process_probe, make_cgroup_membership_probe());

    check(job.execution.read_order > 0,
          "the slurm refresh must assign a read order");
    check(job.execution.manager.pid == 5101 && job.execution.manager.complete(),
          "the slurm refresh must resolve the stepd from a member pid");
    check(job.JobNativeID == "9002" && std::get<SlurmJobAttr>(job.sub_attr).step_id == 3,
          "the targeted refresh must keep job and step identity");
    const auto members = member_pids(job);
    check(members.size() == 2 && members[0] == 5110 && members[1] == 5111,
          "the step cgroup members must be the refreshed member set");
    check(result.manager == LivenessState::Dead,
          "the injected probe must decide the stepd's liveness");
    check(result.any_pid_identity_live, "a live step member must be reported");
}

// Without a readable cgroup the refresh reads the manager's own children file
// (/proc/<pid>/task/<tid>/children) instead of walking the process table: one
// execution with an unreadable ad still keeps a correct member set.
// Registered last: it extends the shared fixture with its own processes.
void condor_refresh_without_cgroup_reads_children(const Fixture& fixture)
{
    make_process(fixture.proc, 4601, "condor_starter", 1, 7301, {}, "/");
    make_process(fixture.proc, 4610, "sleep", 4601, 7310, {{}}, "/");
    // The kernel's per-task children file is the only membership source here.
    write_file(fixture.proc / "4601" / "task" / "4601" / "children", "4610\n");

    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    Job job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    // A recorded cgroup that cannot be read: the refresh must fall back to the
    // manager's children rather than the process table.
    CondorJobAttr attr;
    attr.slots_cgroup_path = (fixture.root / "no-such-cgroup").string();
    job.sub_attr = attr;
    job.execution.pid_identities = {ProcessIdentity{4610, 7310, "boot-fixture-0001"}};

    std::vector<pid_t> asked;
    const RefreshResult result = adapter.refreshFacts(
        job, recording_probe(asked, 4601), make_cgroup_membership_probe());

    check(job.execution.manager.pid == 4601 && job.execution.manager.start_ticks == 7301,
          "the manager must be resolved from the member's parent");
    const auto members = member_pids(job);
    check(members.size() == 1 && members[0] == 4610,
          "the manager's children must be the refreshed member set");
    check(!job.execution.pid_identities_authoritative,
          "a children-only read cannot claim an authoritative member list");
    check(result.manager == LivenessState::Dead,
          "the caller's probe must decide the manager's liveness");
    check(!result.cgroup_empty_confirmed,
          "an unreadable cgroup is never reported as confirmed empty");
}


// A manual registration (no discovery watcher) names only the member pids and
// never carries the slot cgroup. 0.3.8 derived that cgroup from the member's
// own /proc/<pid>/cgroup and expanded the whole execution scope on every read;
// 0.4.0 must do the same, or the collectors only ever see the wrapper process.
// Registered last for the shared-fixture reason: it adds its own slot.
void condor_refresh_derives_cgroup_from_member(const Fixture& fixture)
{
    make_process(fixture.proc, 4801, "condor_starter", 1, 7501, {}, "/htcondor/slot5");
    make_process(fixture.proc, 4810, "sleep", 4801, 7510, {{}}, "/htcondor/slot5");
    make_process(fixture.proc, 4811, "sleep", 4801, 7511, {{}}, "/htcondor/slot5");
    make_process(fixture.proc, 4812, "sleep", 4801, 7512, {{}}, "/htcondor/slot5");
    make_cgroup(fixture.cgroup, "/htcondor/slot5", {4801, 4810, 4811, 4812});

    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    // The record a manual registration produces: one known member, no cgroup
    // path and no starter pid.
    Job job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    job.JobNativeID = "76226350.0";
    CondorJobAttr attr;
    attr.cluster_id = 76226350;
    attr.collector_host = "htcondor-fixture";
    job.sub_attr = attr;
    job.execution.pid_identities = {ProcessIdentity{4810, 0, {}}};

    std::vector<pid_t> asked;
    const RefreshResult result = adapter.refreshFacts(
        job, recording_probe(asked, 0), make_cgroup_membership_probe());

    const auto& derived = std::get<CondorJobAttr>(job.sub_attr);
    check(derived.slots_cgroup_path ==
              (fixture.cgroup / "htcondor" / "slot5").string(),
          "a missing cgroup path must be derived from the member's /proc cgroup, "
          "got '" + derived.slots_cgroup_path + "'");
    check(derived.starter_pid == 4801,
          "a missing starter pid must be derived from the member's parent, got " +
              std::to_string(derived.starter_pid));
    const auto members = member_pids(job);
    check(members.size() == 3 && members[0] == 4810 && members[1] == 4811 &&
              members[2] == 4812,
          "the derived cgroup must expand the whole execution scope, got " +
              std::to_string(members.size()) + " pid(s)");
    check(job.execution.pid_identities_authoritative,
          "a readable slot cgroup makes the derived member list authoritative");
    check(job.execution.manager.pid == 4801 &&
              job.execution.manager.start_ticks == 7501,
          "the derived starter must be the member's complete parent identity");
    check(result.manager == LivenessState::Alive,
          "the refresh must still report the caller's manager liveness");
}

// A cgroup path the record already carries (discovery watcher facts, or an
// explicit request value) is the recorded fact: the derivation must not run on
// that branch at all. The record here keeps starter_pid 0 on purpose — a
// derivation pass would fill it, so the assertion observes the branch.
void condor_refresh_keeps_recorded_cgroup(const Fixture& fixture)
{
    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    Job job = condor_refresh_record(fixture);  // slot1 path recorded, no starter pid
    std::vector<pid_t> asked;
    adapter.refreshFacts(job, recording_probe(asked, 4101),
                         make_cgroup_membership_probe());

    const auto& kept = std::get<CondorJobAttr>(job.sub_attr);
    check(kept.slots_cgroup_path ==
              (fixture.cgroup / "htcondor" / "slot1").string(),
          "a recorded cgroup path must never be re-derived, got '" +
              kept.slots_cgroup_path + "'");
    check(kept.starter_pid == 0,
          "the derivation must not run when the record already carries a cgroup, got "
          "starter pid " + std::to_string(kept.starter_pid));
    const auto members = member_pids(job);
    check(members.size() == 2 && members[0] == 4110 && members[1] == 4111,
          "the recorded cgroup still supplies the member set");
}

// A derived path whose cgroup.procs cannot be read is missing evidence, not
// termination: the recorded members stay, nothing crashes, no empty scope is
// claimed — and the unproven path is not recorded (the scope proof needs the
// readable cgroup, both for the daemon-tree check and to know the scope is
// current).
void condor_refresh_unreadable_derived_cgroup_keeps_members(const Fixture& fixture)
{
    make_process(fixture.proc, 4831, "condor_starter", 1, 7531, {}, "/htcondor/gone");
    make_process(fixture.proc, 4830, "sleep", 4831, 7530, {{}}, "/htcondor/gone");
    // Deliberately no <cgroup>/htcondor/gone/cgroup.procs in the fixture.

    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    Job job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    CondorJobAttr attr;
    attr.cluster_id = 76226351;
    attr.collector_host = "htcondor-fixture";
    job.sub_attr = attr;
    job.execution.pid_identities = {ProcessIdentity{4830, 0, {}}};

    std::vector<pid_t> asked;
    const RefreshResult result = adapter.refreshFacts(
        job, recording_probe(asked, 0), make_cgroup_membership_probe());

    check(std::get<CondorJobAttr>(job.sub_attr).slots_cgroup_path.empty(),
          "an unreadable cgroup is no scope proof, so its path must not be recorded");
    const auto members = member_pids(job);
    check(members.size() == 1 && members[0] == 4830,
          "an unreadable cgroup is not evidence, so the known member survives");
    check(!result.cgroup_empty_confirmed,
          "an unreadable cgroup can never be reported as confirmed empty");
}

// A node without per-job cgroups keeps the daemons and every job in one
// service cgroup. Deriving that path would make kernel attribution claim the
// whole daemon tree, so the derivation must reject it exactly like the
// discovery reader does.
void condor_refresh_rejects_daemon_shared_derived_cgroup(const Fixture& fixture)
{
    make_process(fixture.proc, 4900, "condor_master", 1, 7540, {}, "/htcondor/shared");
    make_process(fixture.proc, 4901, "condor_starter", 4900, 7541, {}, "/htcondor/shared");
    make_process(fixture.proc, 4910, "sleep", 4901, 7542, {{}}, "/htcondor/shared");
    make_cgroup(fixture.cgroup, "/htcondor/shared", {4900, 4901, 4910});
    make_children(fixture.proc, 4901, {4910});

    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    Job job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    CondorJobAttr attr;
    attr.cluster_id = 76226352;
    attr.collector_host = "htcondor-fixture";
    job.sub_attr = attr;
    job.execution.pid_identities = {ProcessIdentity{4910, 0, {}}};

    std::vector<pid_t> asked;
    adapter.refreshFacts(job, recording_probe(asked, 0), make_cgroup_membership_probe());

    const auto& derived = std::get<CondorJobAttr>(job.sub_attr);
    check(derived.slots_cgroup_path.empty(),
          "a daemon-shared cgroup must never be recorded as the job's scope, got '" +
              derived.slots_cgroup_path + "'");
    check(derived.starter_pid == 4901,
          "the supervisor itself is still a valid fact");
    const auto members = member_pids(job);
    check(members.size() == 1 && members[0] == 4910,
          "the member set falls back to the starter's children, not the daemon tree");
    check(!job.execution.pid_identities_authoritative,
          "a children-only fallback is partial evidence");
}

// The registration request may carry the evidence itself. Explicit values are
// validated against this host's discovery roots and then win over derivation.
void condor_request_facts_accept_explicit_evidence(const Fixture& fixture)
{
    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    const std::string slot_path = (fixture.cgroup / "htcondor" / "slot1").string();
    nlohmann::json request;
    request["JobPIDs"] = {4110};
    request["sub_attr"] = {
        {"cluster_id", 76226337u},
        {"proc_id", 0u},
        {"starter_pid", 4101},
        {"slots_cgroup_path", slot_path},
        {"job_ad_path", fixture.good_ad.string()},
    };

    Job job;
    set_pids(job, {4110});
    adapter.applyRequestFacts(job, request);

    const auto& attr = std::get<CondorJobAttr>(job.sub_attr);
    check(attr.cluster_id == 76226337 && attr.proc_id == 0,
          "the typed cluster/proc pair must still come from the request");
    check(attr.starter_pid == 4101,
          "an explicit starter pid must be kept, got " + std::to_string(attr.starter_pid));
    check(attr.slots_cgroup_path == slot_path,
          "an explicit cgroup path must be kept, got '" + attr.slots_cgroup_path + "'");
    check(attr.job_ad_path == fixture.good_ad.string(),
          "an explicit job ad path must be kept, got '" + attr.job_ad_path + "'");

    // A recorded fact is never re-derived: the periodic refresh keeps the
    // explicit path and starter as they were supplied.
    std::vector<pid_t> refreshed_asked;
    adapter.refreshFacts(job, recording_probe(refreshed_asked, 0),
                         make_cgroup_membership_probe());
    const auto& refreshed = std::get<CondorJobAttr>(job.sub_attr);
    check(refreshed.slots_cgroup_path == slot_path,
          "the refresh must keep the explicit cgroup path, got '" +
              refreshed.slots_cgroup_path + "'");
    check(refreshed.starter_pid == 4101,
          "the refresh must keep the explicit starter pid, got " +
              std::to_string(refreshed.starter_pid));

    // A path outside the configured cgroup root says nothing about this host's
    // execution scopes: it is refused, never stored as a fact.
    nlohmann::json outside;
    outside["JobPIDs"] = {4110};
    outside["sub_attr"] = {
        {"cluster_id", 76226338u},
        {"proc_id", 0u},
        {"slots_cgroup_path", "/etc"},
    };
    Job rejected;
    set_pids(rejected, {4110});
    adapter.applyRequestFacts(rejected, outside);
    check(std::get<CondorJobAttr>(rejected.sub_attr).slots_cgroup_path.empty(),
          "a cgroup path outside cgroup_root must not be recorded");

    // An explicit starter that is not a live process is not evidence either.
    nlohmann::json dead_starter;
    dead_starter["JobPIDs"] = {4110};
    dead_starter["sub_attr"] = {
        {"cluster_id", 76226339u},
        {"proc_id", 0u},
        {"starter_pid", 999999},
    };
    Job unresolved;
    set_pids(unresolved, {4110});
    adapter.applyRequestFacts(unresolved, dead_starter);
    check(std::get<CondorJobAttr>(unresolved.sub_attr).starter_pid == 0,
          "an unreadable explicit starter pid must not be recorded");

    // A shared daemon cgroup is not this job's scope even when the request
    // names it explicitly: the scope proof applies to explicit values too.
    make_process(fixture.proc, 4950, "condor_master", 1, 7560, {}, "/htcondor/shared2");
    make_process(fixture.proc, 4951, "condor_starter", 4950, 7561, {{}}, "/htcondor/shared2");
    make_process(fixture.proc, 4960, "sleep", 4951, 7562, {{}}, "/htcondor/shared2");
    make_cgroup(fixture.cgroup, "/htcondor/shared2", {4950, 4951, 4960});
    nlohmann::json shared;
    shared["JobPIDs"] = {4960};
    shared["sub_attr"] = {
        {"cluster_id", 76226341u},
        {"proc_id", 0u},
        {"starter_pid", 4951},
        {"slots_cgroup_path", (fixture.cgroup / "htcondor" / "shared2").string()},
    };
    Job shared_target;
    set_pids(shared_target, {4960});
    adapter.applyRequestFacts(shared_target, shared);
    check(std::get<CondorJobAttr>(shared_target.sub_attr).slots_cgroup_path.empty(),
          "an explicit daemon-shared cgroup must not be recorded");

    // A slot name is resolved under the adapter's slot subtree and kept only
    // when the directory exists and proves job-scoped.
    make_cgroup(fixture.cgroup, "/system.slice/htcondor/slot7", {4101, 4110});
    nlohmann::json by_slot;
    by_slot["JobPIDs"] = {4110};
    by_slot["sub_attr"] = {
        {"cluster_id", 76226342u},
        {"proc_id", 0u},
        {"slot", "slot7"},
    };
    Job slot_target;
    set_pids(slot_target, {4110});
    adapter.applyRequestFacts(slot_target, by_slot);
    check(std::get<CondorJobAttr>(slot_target.sub_attr).slots_cgroup_path ==
              (fixture.cgroup / "system.slice" / "htcondor" / "slot7").string(),
          "a slot hint must resolve to its readable slot cgroup, got '" +
              std::get<CondorJobAttr>(slot_target.sub_attr).slots_cgroup_path + "'");

    nlohmann::json missing_slot;
    missing_slot["JobPIDs"] = {4110};
    missing_slot["sub_attr"] = {
        {"cluster_id", 76226343u},
        {"proc_id", 0u},
        {"slot", "slot-does-not-exist"},
    };
    Job missing_target;
    set_pids(missing_target, {4110});
    adapter.applyRequestFacts(missing_target, missing_slot);
    check(std::get<CondorJobAttr>(missing_target.sub_attr).slots_cgroup_path.empty(),
          "a slot naming a directory that does not exist must not be recorded");
}

// ---------------------------------------------------------------------------
// Regression: the classic HTCondor layout where _CONDOR_JOB_AD lives on the
// job child process, not on the starter (the old exec-event watcher read it
// there). The manager pass and the exec-hint path must both still find it.
// ---------------------------------------------------------------------------

void condor_ad_on_member_process_is_found(const Fixture& fixture)
{
    // Reuse the fixture root for the extra ad file; the extra processes get
    // their own slot cgroup.
    const auto ad = fixture.ads / "76226340.0.ad";
    write_file(ad,
               "GlobalJobId = \"scheduler@schedd07.fixture#76226340.0#1775723895\"\n"
               "Owner = \"carol\"\n"
               "Cmd = \"/bin/sleep\"\n");

    make_process(fixture.proc, 4401, "condor_starter", 1, 7101, {}, "/htcondor/slot4");
    make_process(fixture.proc, 4410, "sleep", 4401, 7110,
                 {{"_CONDOR_JOB_AD", ad.string()}}, "/htcondor/slot4");
    make_cgroup(fixture.cgroup, "/htcondor/slot4", {4401, 4410});

    CondorJobWatcher watcher(fixture_options(fixture), "htcondor");
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "the pass must succeed: " + pass.set.error);
    const auto* job = find_complete(pass.jobs, "76226340.0");
    check(job != nullptr,
          "an ad that lives on the job process must be discovered by the pass");
    check(std::get<CondorJobAttr>(job->sub_attr).owner == "carol",
          "the ad metadata must come from the member's ad");

    // The exec-hint path must prefer the hinted pid's own environment.
    CondorJobWatcher hints(fixture_options(fixture), "htcondor");
    const auto targeted = hints.observeForHint(4410);
    check(targeted.has_value(), "a hint for the job process must resolve");
    check(targeted->JobNativeID == "76226340.0",
          "the targeted discovery must resolve the ad from the hinted pid");
    check(execution_complete(targeted->execution),
          "the targeted discovery must carry the manager identity");
}

void condor_without_cgroup_still_resolves_members(const Fixture& fixture)
{
    // Starter with the ad in its own environment but no usable cgroup
    // ("0::/" resolves to no execution cgroup). Members must still be
    // discovered through the starter's own children file
    // (/proc/<pid>/task/<tid>/children), flagged as partial — a per-manager
    // read, never a process-table pass. The cgroup-subtree tier cannot see this
    // starter (no slot directory lists it), so the case pins the subtree-off
    // path.
    const auto ad = fixture.ads / "76226341.0.ad";
    write_file(ad,
               "GlobalJobId = \"scheduler@schedd07.fixture#76226341.0#1775723895\"\n"
               "Owner = \"dave\"\n"
               "Cmd = \"/bin/sleep\"\n");

    make_process(fixture.proc, 4501, "condor_starter", 1, 7201,
                 {{"_CONDOR_JOB_AD", ad.string()}}, "/");
    make_process(fixture.proc, 4510, "sleep", 4501, 7210, {{}}, "/");
    make_process(fixture.proc, 4511, "sleep", 4501, 7211, {{}}, "/");
    // No cgroup: the children file is the only membership evidence available.
    make_children(fixture.proc, 4501, {4510, 4511});

    auto options = fixture_options(fixture);
    CondorJobWatcher watcher(options);  // this layout predates slot cgroups
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "the pass must succeed: " + pass.set.error);
    const auto* job = find_complete(pass.jobs, "76226341.0");
    check(job != nullptr, "an execution without a cgroup must still be identified");
    const auto members = member_pids(*job);
    check(members.size() == 2,
          "the starter's children must be discovered as members without a cgroup, got " +
              std::to_string(members.size()));
    check(!job->execution.pid_identities_authoritative,
          "members resolved without a cgroup must be reported as partial evidence");
}

// ---------------------------------------------------------------------------
// Cgroup-subtree tier fallbacks: a subtree that cannot be read and a readable
// subtree that lists no starter must both fall back to the process table.
// They run last: by then the shared fixture holds five starters (the three
// fixture slots, slot4 from the ad-on-member regression and the cgroup-less
// starter of the previous case).
// ---------------------------------------------------------------------------

void condor_cgroup_subtree_missing_falls_back(const Fixture& fixture)
{
    auto options = fixture_options(fixture);
    CondorJobWatcher watcher(options, "no-such-subtree");
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(),
          "the pass must succeed despite the missing subtree: " + pass.set.error);
    check(pass.set.complete, "a missing subtree must fall back to a complete pass");
    check(contains(watcher.health().last_note, "fell back to process-table scan"),
          "the fallback must be visible in the health notes");
    check(pass.set.managers.size() == 5,
          "the fallback pass must still find every starter, got " +
              std::to_string(pass.set.managers.size()));
    check(find_complete(pass.jobs, "76226337.0") != nullptr,
          "the fixture job must still be discovered through the fallback");
}

void condor_cgroup_subtree_without_starters_falls_back(const Fixture& fixture)
{
    // A readable subtree whose slot lists no starter process must not be read
    // as "no starters on this node".
    const auto empty_subtree = fixture.cgroup / "htcondor-empty";
    fs::create_directories(empty_subtree / "slot1");
    write_file(empty_subtree / "slot1" / "cgroup.procs", "");

    auto options = fixture_options(fixture);
    CondorJobWatcher watcher(options, "htcondor-empty");
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty() && pass.set.complete,
          "a starter-less subtree must fall back to a complete pass: " + pass.set.error);
    check(contains(watcher.health().last_note, "fell back to process-table scan"),
          "the starter-less subtree must fall back visibly");
    check(pass.set.managers.size() == 5,
          "the fallback pass must still find every starter, got " +
              std::to_string(pass.set.managers.size()));
    check(find_complete(pass.jobs, "76226337.0") != nullptr,
          "the fixture job must still be discovered through the fallback");
}


// ---------------------------------------------------------------------------
// Unified discovery: enumerateManagers() / observe()
//
// The pass enumerates the managers cheaply and observes only the ones the
// registry does not track yet. observe() must reproduce a manager's Job
// without reading any other execution.
// ---------------------------------------------------------------------------

void condor_pass_owns_health(const Fixture& fixture)
{
    std::int64_t now_ms = kFakeNowMs;
    auto options = fixture_options(fixture);
    options.clock = [&now_ms] { return now_ms; };
    CondorJobWatcher watcher(options, "htcondor");

    const auto first = watcher.enumerateManagers();
    check(first.error.empty() && first.complete,
          "the pass must succeed: " + first.error);
    // The configured slot subtree names four managers: slot1..slot3 plus the
    // slot4 starter added by the ad-on-member regression. The cgroup-less
    // starter has no slot directory and is invisible to this tier.
    check(first.managers.size() == 4,
          "the cgroup-subtree tier must name four managers, got " +
              std::to_string(first.managers.size()));
    auto health = watcher.health();
    check(health.state == SourceState::Healthy, "a complete pass makes the source healthy");
    check(health.last_scan_start_ms == kFakeNowMs, "the pass records its start time");
    check(health.last_scan_success_ms == kFakeNowMs, "a successful pass records its end time");
    check(health.consecutive_failures == 0, "a successful pass resets the failure count");

    // The pass consumes a pending rescan request and stamps the new times.
    // Without this the heartbeat would see rescanRequested() forever and force
    // a pass on every tick.
    now_ms += 1000;
    watcher.requestRescan();
    check(watcher.health().rescan_requested,
          "a rescan request must be visible before the pass");
    const auto second = watcher.enumerateManagers();
    check(second.error.empty() && second.complete,
          "the second pass must succeed: " + second.error);
    health = watcher.health();
    check(!health.rescan_requested, "the pass consumes the pending rescan request");
    check(health.last_scan_start_ms == now_ms, "a pass records its own start time");
    check(health.last_scan_success_ms == now_ms, "a successful pass records its end time");
    check(health.state == SourceState::Healthy,
          "a successful pass keeps the source healthy");
}

void slurm_pass_owns_health(const Fixture& fixture)
{
    std::int64_t now_ms = kFakeNowMs;
    auto options = fixture_options(fixture, "");
    options.clock = [&now_ms] { return now_ms; };
    SlurmJobWatcher watcher(options, fixture.slurmd.string());

    const auto first = watcher.enumerateManagers();
    check(first.error.empty() && first.complete,
          "the pass must succeed: " + first.error);
    check(first.managers.size() == 2,
          "the two fixture stepds must name two managers, got " +
              std::to_string(first.managers.size()));
    auto health = watcher.health();
    check(health.state == SourceState::Healthy, "a complete pass makes the source healthy");
    check(health.last_scan_start_ms == kFakeNowMs, "the pass records its start time");
    check(health.last_scan_success_ms == kFakeNowMs, "a successful pass records its end time");

    now_ms += 1000;
    watcher.requestRescan();
    check(watcher.health().rescan_requested,
          "a rescan request must be visible before the pass");
    const auto second = watcher.enumerateManagers();
    check(second.error.empty() && second.complete,
          "the second pass must succeed: " + second.error);
    health = watcher.health();
    check(!health.rescan_requested, "the pass consumes the pending rescan request");
    check(health.last_scan_start_ms == now_ms, "a pass records its own start time");
    check(health.last_scan_success_ms == now_ms, "a successful pass records its end time");
    check(health.state == SourceState::Healthy,
          "a successful pass keeps the source healthy");
}

void condor_observe_matches_enumerated_managers(const Fixture& /*shared*/)
{
    // A closed-set comparison needs every manager to publish a Job. The shared
    // fixture deliberately keeps two of its three starters incomplete (missing
    // ad, ad without GlobalJobId), so this case uses its own tree: same layout,
    // with a readable ad for each starter.
    Fixture fixture;
    make_fixture(fixture, "/tmp/job_watcher_scan_managers");
    write_file(fixture.missing_ad,
               "GlobalJobId = \"scheduler@schedd07.fixture#76226338.0#1775723895\"\n"
               "Owner = \"bob\"\n");
    write_file(fixture.ad_without_global_job_id,
               "GlobalJobId = \"scheduler@schedd07.fixture#76226339.0#1775723895\"\n"
               "Owner = \"carol\"\n");

    CondorJobWatcher watcher(fixture_options(fixture), "htcondor");
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "the pass must succeed: " + pass.set.error);
    check(pass.jobs.size() == 3,
          "all three starters must publish now, got " + std::to_string(pass.jobs.size()));

    auto observed_set = observed_managers(pass.jobs);
    auto enumerated_set = pass.set.managers;
    sort_managers(observed_set);
    sort_managers(enumerated_set);
    check(enumerated_set.size() == observed_set.size(),
          "one manager per published job, got " + std::to_string(enumerated_set.size()) +
              " for " + std::to_string(observed_set.size()) + " jobs");
    for (std::size_t index = 0; index < enumerated_set.size(); ++index) {
        check(enumerated_set[index] == observed_set[index],
              "the enumerated manager set must equal the observed manager set");
        check(enumerated_set[index].complete(),
              "an enumerated manager must carry the full identity triple");
    }

    // observe() must reproduce that manager's Job: same native identity, same
    // manager, same member set.
    const auto* published_job = find_complete(pass.jobs, "76226337.0");
    check(published_job != nullptr, "the fixture Condor job must be a complete discovery");
    const auto observed = watcher.observe(published_job->execution.manager);
    check(observed.has_value(), "observing a live manager must return its Job");
    check(observed->JobNativeID == published_job->JobNativeID,
          "observe() must name the same native job, got " + observed->JobNativeID);
    check(observed->execution.manager == published_job->execution.manager,
          "observe() must keep the manager identity triple");
    check(member_pids(*observed) == member_pids(*published_job),
          "observe() must reproduce the manager's member set");

    // A manager the pass never reported is not observable: a stale start-tick
    // value and an unknown pid must both yield nullopt, never a Job.
    ProcessIdentity stale = published_job->execution.manager;
    stale.start_ticks += 1;
    check(!watcher.observe(stale).has_value(),
          "a manager with mismatching start ticks must not be observed");
    ProcessIdentity unknown;
    unknown.pid = 999999;
    unknown.start_ticks = 1;
    unknown.boot_id = published_job->execution.manager.boot_id;
    check(!watcher.observe(unknown).has_value(),
          "an unknown manager must not be observed");
}

void slurm_observe_matches_enumerated_managers(const Fixture& /*shared*/)
{
    // Same closed-set requirement as the Condor case: give the fixture's second
    // stepd an attributable member so both managers publish.
    Fixture fixture;
    make_fixture(fixture, "/tmp/job_watcher_scan_slurm_managers");
    make_process(fixture.proc, 5210, "sleep", 5201, 8110,
                 {{"SLURM_JOB_ID", "9003"},
                  {"SLURM_STEP_ID", "1"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}},
                 "/slurm/job_9003/step_1");
    make_cgroup(fixture.cgroup, "/slurm/job_9003/step_1", {5201, 5210});

    auto options = fixture_options(fixture, "");
    SlurmJobWatcher watcher(options, fixture.slurmd.string());
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "the pass must succeed: " + pass.set.error);
    check(pass.jobs.size() == 2,
          "both stepds must publish now, got " + std::to_string(pass.jobs.size()));

    auto observed_set = observed_managers(pass.jobs);
    auto enumerated_set = pass.set.managers;
    sort_managers(observed_set);
    sort_managers(enumerated_set);
    check(enumerated_set.size() == observed_set.size(),
          "one manager per published job, got " + std::to_string(enumerated_set.size()));
    for (std::size_t index = 0; index < enumerated_set.size(); ++index) {
        check(enumerated_set[index] == observed_set[index],
              "the enumerated manager set must equal the observed manager set");
        check(enumerated_set[index].complete(),
              "an enumerated manager must carry the full identity triple");
    }

    // One observe() per manager, each reproducing its own Job.
    for (const auto& manager : pass.set.managers) {
        const auto observed = watcher.observe(manager);
        check(observed.has_value(), "observing a live stepd must return its Job");
        bool matched = false;
        for (const auto& job : pass.jobs) {
            if (job.execution.manager != manager) continue;
            matched = true;
            check(observed->JobNativeID == job.JobNativeID,
                  "observe() must name the same native job");
            check(member_pids(*observed) == member_pids(job),
                  "observe() must reproduce the stepd's member set");
        }
        check(matched, "every enumerated manager must own a published job");
    }

    // A stale or unknown manager must yield nullopt, never a Job.
    ProcessIdentity stale = pass.set.managers.front();
    stale.start_ticks += 1;
    check(!watcher.observe(stale).has_value(),
          "a manager with mismatching start ticks must not be observed");
    ProcessIdentity unknown;
    unknown.pid = 999999;
    unknown.start_ticks = 1;
    unknown.boot_id = pass.set.managers.front().boot_id;
    check(!watcher.observe(unknown).has_value(),
          "an unknown manager must not be observed");
}

void condor_daemon_shared_cgroup_falls_back(const Fixture& /*shared*/)
{
    // A node without per-job cgroups puts a starter in the service cgroup
    // together with every daemon (and with the starter's own parent). That
    // cgroup must never be attributed to the job: the typed cgroup path is
    // cleared and membership comes from the starter's children.
    Fixture fixture;
    make_fixture(fixture, "/tmp/job_watcher_scan_shared_cgroup");
    const auto ad = fixture.ads / "76226342.0.ad";
    write_file(ad,
               "GlobalJobId = \"scheduler@schedd07.fixture#76226342.0#1775723895\"\n"
               "Owner = \"erin\"\n");
    make_process(fixture.proc, 4700, "condor_master", 1, 7400, {}, "/htcondor/shared");
    make_process(fixture.proc, 4701, "condor_starter", 4700, 7401,
                 {{"_CONDOR_JOB_AD", ad.string()}}, "/htcondor/shared");
    make_process(fixture.proc, 4710, "sleep", 4701, 7410, {{}}, "/htcondor/shared");
    make_cgroup(fixture.cgroup, "/htcondor/shared", {4700, 4701, 4710});
    make_children(fixture.proc, 4701, {4710});

    auto options = fixture_options(fixture);
    CondorJobWatcher watcher(options);  // the service cgroup is not a slot dir
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "the pass must succeed: " + pass.set.error);
    const auto* job = find_complete(pass.jobs, "76226342.0");
    check(job != nullptr, "the starter in the daemon cgroup must still publish");
    check(std::get<CondorJobAttr>(job->sub_attr).slots_cgroup_path.empty(),
          "a daemon-shared cgroup must not be recorded as the job's cgroup");
    const auto members = member_pids(*job);
    check(members.size() == 1 && members[0] == 4710,
          "members must come from the starter's children, not the daemon tree");
    check(!job->execution.pid_identities_authoritative,
          "a children-only read is partial evidence");
}

void slurm_manager_only_step_has_no_payload_members(const Fixture& shared)
{
    Fixture fixture;
    make_fixture(fixture, (shared.root / "slurm-empty-payload").string());
    const std::string step = "/slurm/job_9004/step_2";
    make_process(fixture.proc, 5301, "slurmstepd", 1, 8201, {}, step);
    make_process(fixture.proc, 5310, "sleep", 5301, 8210,
                 {{"SLURM_JOB_ID", "9004"}, {"SLURM_STEP_ID", "2"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}}, step);
    make_children(fixture.proc, 5301, {5310});
    make_cgroup(fixture.cgroup, step, {5301, 5310});
    SlurmSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto& watcher = dynamic_cast<SlurmJobWatcher&>(adapter.source());
    watcher.set_discovery_environment(fixture_options(fixture, "").discovery);
    auto job = watcher.observeForHint(5310, 5301);
    check(job && job->execution.pid_identities_authoritative, "expected initial step evidence");

    fs::remove_all(fixture.proc / "5310");
    make_cgroup(fixture.cgroup, step, {5301});
    const auto evidence = adapter.refreshFacts(*job,
        make_proc_liveness_probe(fixture.proc.string(), "boot-fixture-0001"), {});
    check(job->execution.pid_identities_authoritative && job->execution.pid_identities.empty(),
          "a complete read of a manager-only step must clear departed payloads");
    check(evidence.manager == LivenessState::Alive && !evidence.cgroup_empty_confirmed,
          "empty payload membership does not prove that the step has ended");
}

} // namespace


// A refresh must read the RECORDED job-scoped cgroup even when the ad path
// succeeds. Real HTCondor layouts put the starter in the daemon cgroup
// (`/system.slice/condor.service`), where the ad reader only sees the starter's
// direct children; letting that observation replace the membership froze the
// record at one pid while the slot cgroup held the whole execution.
void condor_refresh_prefers_recorded_cgroup_over_starter_children(const Fixture&)
{
    Fixture local;
    make_fixture(local, "joblens-refresh-recorded-cgroup");

    make_process(local.proc, 4001, "condor_master", 1, 7000, {}, "/system.slice/condor.service");
    make_process(local.proc, 4101, "condor_starter", 4001, 7001,
                 {{"_CONDOR_JOB_AD", local.good_ad.string()}},
                 "/system.slice/condor.service");
    // The execution scope: wrapper -> worker -> payload, all in the slot cgroup.
    make_process(local.proc, 4110, "wrapper", 4101, 7010, {}, "/htcondor/slot1");
    make_process(local.proc, 4111, "worker", 4110, 7011, {}, "/htcondor/slot1");
    make_process(local.proc, 4112, "payload", 4111, 7012, {}, "/htcondor/slot1");
    make_cgroup(local.cgroup, "/system.slice/condor.service", {4001, 4101});
    make_cgroup(local.cgroup, "/htcondor/slot1", {4110, 4111, 4112});
    make_children(local.proc, 4101, {4110});

    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(local).discovery);

    Job job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    job.JobNativeID = "105712203.0";
    CondorJobAttr attr;
    attr.starter_pid = 4101;
    attr.slots_cgroup_path = (local.cgroup / "htcondor" / "slot1").string();
    job.sub_attr = attr;
    job.execution.pid_identities = {ProcessIdentity{4110, 7010, "boot-fixture-0001"}};

    adapter.refreshFacts(job, make_proc_liveness_probe(local.proc.string(), "boot-fixture-0001"),
                         make_cgroup_membership_probe());

    const auto members = member_pids(job);
    check(members.size() == 3,
          "a record with a job-scoped cgroup must refresh from that cgroup, not from "
          "the starter's children; got " + std::to_string(members.size()) + " member(s)");
    check(members[0] == 4110 && members[1] == 4111 && members[2] == 4112,
          "the slot cgroup members must be adopted in ascending order");
}

// The derivation anchor must be a member whose parent is a real condor_starter;
// a manual request carries a sorted pid list, so the first entry can be a
// grandchild. Anchoring on a fixed position used to give up while the record
// already named a resolvable member.
void condor_derive_scans_members_for_supervisor(const Fixture& fixture)
{
    // A grandchild under the wrapper is *not* an anchor.
    make_process(fixture.proc, 4120, "grandchild", 4110, 7020, {}, "/htcondor/slot1");
    make_cgroup(fixture.cgroup, "/htcondor/slot1", {4101, 4110, 4111, 4120});

    CondorSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture).discovery);

    Job job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    job.JobNativeID = "105679866.5";
    job.sub_attr = CondorJobAttr{};
    job.execution.pid_identities = {
        ProcessIdentity{4120, 7020, "boot-fixture-0001"},
        ProcessIdentity{4111, 7011, "boot-fixture-0001"},
    };

    adapter.deriveExecutionFacts(job);

    const auto& attr = std::get<CondorJobAttr>(job.sub_attr);
    check(attr.starter_pid == 4101,
          "the derivation must find the starter through any member, got starter " +
              std::to_string(attr.starter_pid));
    check(attr.slots_cgroup_path == (fixture.cgroup / "htcondor" / "slot1").string(),
          "the derivation must record the member's slot cgroup, got '" +
              attr.slots_cgroup_path + "'");
}

// Slurm's batch step does not export SLURM_STEP_ID (the kernel only names it in
// the step cgroup). The watcher must take the step from "<job_N>/step_<name>"
// instead of dropping the job, while an environment/cgroup step disagreement is
// still unresolved (never silently pick one).
void slurm_batch_step_derived_from_cgroup(const Fixture& /*shared*/)
{
    Fixture fixture;
    make_fixture(fixture, "/tmp/job_watcher_scan_slurm_batch_step");

    // batch step: no SLURM_STEP_ID in the member environment.
    make_process(fixture.proc, 5301, "slurmstepd", 1, 8200,
                 {{"SLURM_VERSION", "23.11"}}, "/slurm/job_9101/step_batch");
    make_process(fixture.proc, 5310, "bash", 5301, 8210,
                 {{"SLURM_JOB_ID", "9101"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"},
                  {"SLURM_JOB_USER", "alice"}},
                 "/slurm/job_9101/step_batch");
    make_cgroup(fixture.cgroup, "/slurm/job_9101/step_batch", {5301, 5310});

    // srun step 0: environment and cgroup agree.
    make_process(fixture.proc, 5321, "slurmstepd", 1, 8220,
                 {{"SLURM_VERSION", "23.11"}}, "/slurm/job_9102/step_0");
    make_process(fixture.proc, 5330, "sleep", 5321, 8230,
                 {{"SLURM_JOB_ID", "9102"},
                  {"SLURM_STEP_ID", "0"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}},
                 "/slurm/job_9102/step_0");
    make_cgroup(fixture.cgroup, "/slurm/job_9102/step_0", {5321, 5330});

    // extern step: also named only by the cgroup.
    make_process(fixture.proc, 5341, "slurmstepd", 1, 8240,
                 {{"SLURM_VERSION", "23.11"}}, "/slurm/job_9103/step_extern");
    make_process(fixture.proc, 5350, "sleep", 5341, 8250,
                 {{"SLURM_JOB_ID", "9103"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}},
                 "/slurm/job_9103/step_extern");
    make_cgroup(fixture.cgroup, "/slurm/job_9103/step_extern", {5341, 5350});

    // Conflicting environment and cgroup step: unresolved, never published.
    make_process(fixture.proc, 5361, "slurmstepd", 1, 8260,
                 {{"SLURM_VERSION", "23.11"}}, "/slurm/job_9104/step_2");
    make_process(fixture.proc, 5370, "sleep", 5361, 8270,
                 {{"SLURM_JOB_ID", "9104"},
                  {"SLURM_STEP_ID", "1"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}},
                 "/slurm/job_9104/step_2");
    make_cgroup(fixture.cgroup, "/slurm/job_9104/step_2", {5361, 5370});

    auto options = fixture_options(fixture, "");
    SlurmJobWatcher watcher(options, fixture.slurmd.string());
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "the pass must succeed: " + pass.set.error);
    // The shared base fixture contributes its two stepds (9002 publishes,
    // 9003 stays unobservable); four more are added here.
    check(pass.set.managers.size() == 6,
          "six stepds must name six managers, got " +
              std::to_string(pass.set.managers.size()));
    check(pass.jobs.size() == 4 && pass.unobservable == 2,
          "batch/step0/extern must publish and the conflict must not, got jobs=" +
              std::to_string(pass.jobs.size()) + " unobservable=" +
              std::to_string(pass.unobservable));

    const auto* batch = find_complete(pass.jobs, "9101");
    check(batch != nullptr, "the batch step must be derived from the step cgroup");
    if (batch) {
        const auto& attr = std::get<SlurmJobAttr>(batch->sub_attr);
        check(attr.step_id == SlurmJob::kSlurmBatchStepValue,
              "the batch step must use SLURM_BATCH_SCRIPT");
        check(attr.clusterName == "slurm-fixture",
              "the namespace must survive a missing SLURM_STEP_ID, got '" +
                  attr.clusterName + "'");
        auto selector = selector_of(*batch);
        if (const auto name = SlurmJob::special_step_name(attr.step_id)) selector.step_id = *name;
        const auto identity = canonicalize(selector);
        check(identity && identity->key() == "slurm|slurm-fixture|9101|batch",
              "the batch identity must stay (job, step), got " +
                  (identity ? identity->key() : std::string("<none>")));
        check(attr.cgroup_path ==
                  (fixture.cgroup / "slurm" / "job_9101" / "step_batch").string(),
              "the batch step cgroup path must be recorded, got " + attr.cgroup_path);
    }

    const auto* step_zero = find_complete(pass.jobs, "9102");
    check(step_zero != nullptr, "the srun step 0 must still publish");
    if (step_zero) {
        check(std::get<SlurmJobAttr>(step_zero->sub_attr).step_id == 0,
              "environment and cgroup step 0 must agree");
    }

    const auto* extern_step = find_complete(pass.jobs, "9103");
    check(extern_step != nullptr, "the extern step must be derived from the step cgroup");
    if (extern_step) {
        check(std::get<SlurmJobAttr>(extern_step->sub_attr).step_id == SlurmJob::kSlurmExternStepValue,
              "the extern step must use SLURM_EXTERN_CONT");
    }

    check(find_complete(pass.jobs, "9104") == nullptr,
          "an environment/cgroup step disagreement must not publish");
    for (const auto& discovered : pass.jobs) {
        check(execution_complete(discovered.execution),
              "a published slurm discovery must carry complete execution evidence");
    }
}

// A node without Slurm per-job cgroups keeps every process in the shared
// daemon tree ("/system.slice/slurmd.service"). That tree answers for the
// whole node, so it must never become one job's membership or its recorded
// cgroup: doing so leaked another job's stepd children into accepted samples
// and kept a finished job alive through slurmd. The batch step still publishes
// from the stepd's own children and is named by the missing step id.
void slurm_shared_daemon_cgroup_is_not_job_scope(const Fixture& /*shared*/)
{
    Fixture fixture;
    make_fixture(fixture, "/tmp/job_watcher_scan_slurm_shared_cgroup");

    make_process(fixture.proc, 5400, "slurmd", 1, 9000,
                 {}, "/system.slice/slurmd.service");
    make_process(fixture.proc, 5401, "slurmstepd", 5400, 8200,
                 {{"SLURM_VERSION", "23.02"}}, "/system.slice/slurmd.service");
    make_process(fixture.proc, 5410, "bash", 5401, 8210,
                 {{"SLURM_JOB_ID", "9201"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"},
                  {"SLURM_JOB_USER", "alice"}},
                 "/system.slice/slurmd.service");
    // A grandchild of the stepd is still this job's process.
    make_process(fixture.proc, 5411, "python3", 5410, 8211, {},
                 "/system.slice/slurmd.service");
    // Another job's stepd and payload in the same shared cgroup.
    make_process(fixture.proc, 5421, "slurmstepd", 5400, 8220,
                 {{"SLURM_VERSION", "23.02"}}, "/system.slice/slurmd.service");
    make_process(fixture.proc, 5430, "sleep", 5421, 8230,
                 {{"SLURM_JOB_ID", "9202"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}},
                 "/system.slice/slurmd.service");
    make_children(fixture.proc, 5401, {5410});
    make_children(fixture.proc, 5410, {5411});
    make_children(fixture.proc, 5421, {5430});
    make_cgroup(fixture.cgroup, "/system.slice/slurmd.service",
                {5400, 5401, 5410, 5411, 5421, 5430});

    auto options = fixture_options(fixture, "");
    SlurmJobWatcher watcher(options);
    const auto pass = run_pass(watcher);
    check(pass.set.error.empty(), "the pass must succeed: " + pass.set.error);

    const auto* job = find_complete(pass.jobs, "9201");
    check(job != nullptr, "the batch job must publish from its stepd children");
    if (job) {
        const auto& attr = std::get<SlurmJobAttr>(job->sub_attr);
        check(attr.step_id == SlurmJob::kSlurmBatchStepValue,
              "a step id-less job without a job-scoped cgroup is the batch step");
        check(attr.cgroup_path.empty(),
              "a shared daemon cgroup must not be recorded for kernel attribution, got '" +
                  attr.cgroup_path + "'");
        const auto members = member_pids(*job);
        check(members.size() == 2 && members[0] == 5410 && members[1] == 5411,
              "the batch scope must be the stepd subtree, got " +
                  std::to_string(members.size()));
        check(std::find(members.begin(), members.end(), 5430) == members.end(),
              "another job's payload must not be attributed");
        check(!job->execution.pid_identities_authoritative,
              "children-only membership is partial evidence, not the whole scope");
    }

    const auto* other = find_complete(pass.jobs, "9202");
    check(other != nullptr, "the other job must publish too");
    if (other) {
        const auto members = member_pids(*other);
        check(members.size() == 1 && members[0] == 5430,
              "the other job must keep only its own child");
    }
}

// Independent fixture oracle: the ELF and its Python wrapper live in
// different leaves, and task_2 is not in the daemon's process tree at all.
const std::string kNestedStep = "/system.slice/slurmstepd.scope/job_9310/step_1";
const std::string kNeighborStep = "/system.slice/slurmstepd.scope/job_9310/step_2";
const std::string kFixtureBoot = "boot-fixture-0001";
const std::vector<ProcessIdentity> kStepMembers{
    {5610, 8410, kFixtureBoot}, {5611, 8411, kFixtureBoot}, {5612, 8412, kFixtureBoot}};

fs::path step_file(const Fixture& fixture, const std::string& relative)
{
    return fixture.cgroup / fs::path(kNestedStep + relative).relative_path();
}

void make_nested_step(Fixture& fixture, const Fixture& shared, const std::string& name)
{
    make_fixture(fixture, (shared.root / name).string());
    make_process(fixture.proc, 5601, "slurmstepd", 1, 8400, {}, kNestedStep + "/slurm");
    make_process(fixture.proc, 5610, "python3", 5601, 8410,
                 {{"SLURM_JOB_ID", "9310"}, {"SLURM_STEP_ID", "1"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}}, kNestedStep + "/user/task_0");
    make_process(fixture.proc, 5611, "probe-elf", 5610, 8411, {}, kNestedStep + "/user/task_1");
    make_process(fixture.proc, 5612, "other-task", 1, 8412, {}, kNestedStep + "/user/task_2");
    make_process(fixture.proc, 5630, "other-step", 5621, 8430,
                 {{"SLURM_JOB_ID", "9310"}, {"SLURM_STEP_ID", "1"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}}, kNeighborStep + "/user/task_0");
    make_children(fixture.proc, 5601, {5610});
    make_children(fixture.proc, 5610, {5611});
    make_cgroup(fixture.cgroup, kNestedStep, {});
    make_cgroup(fixture.cgroup, kNestedStep + "/slurm", {5601});
    make_cgroup(fixture.cgroup, kNestedStep + "/user", {});
    make_cgroup(fixture.cgroup, kNestedStep + "/user/task_0", {5610});
    make_cgroup(fixture.cgroup, kNestedStep + "/user/task_1", {5611});
    make_cgroup(fixture.cgroup, kNestedStep + "/user/task_2", {5612});
    make_cgroup(fixture.cgroup, kNeighborStep + "/user/task_0", {5630});
    write_file(step_file(fixture, "/cgroup.events"), "populated 1\nfrozen 0\n");
}

void slurm_step_membership_crosses_own_leaf_groups(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm_nested_step");
    fs::create_directory_symlink(fixture.cgroup / fs::path(kNeighborStep).relative_path(),
                                 step_file(fixture, "/outside"));
    SlurmJobWatcher watcher(fixture_options(fixture, ""));
    const auto pass = run_pass(watcher);
    const auto* discovered = find_complete(pass.jobs, "9310");
    check(discovered && pid_identities_of(*discovered) == kStepMembers,
          "nested step must include all member triples across leaves and exclude the adjacent step");
    const auto hint = watcher.observeForHint(5610, 5601);
    check(hint && pid_identities_of(*hint) == kStepMembers && hint->execution.pid_identities_authoritative,
          "one Slurm hint must read the whole verified step, not just the daemon leaf");

    SlurmSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto& adapter_watcher = dynamic_cast<SlurmJobWatcher&>(adapter.source());
    adapter_watcher.set_discovery_environment(fixture_options(fixture, "").discovery);
    Job without_hint = *discovered;
    without_hint.execution.pid_identities.clear();
    adapter.refreshFacts(without_hint, {}, make_cgroup_membership_probe());
    check(pid_identities_of(without_hint) == kStepMembers && without_hint.execution.pid_identities_authoritative,
          "manager-only refresh must read the recorded step subtree");

    Job wrong_step = without_hint;
    std::get<SlurmJobAttr>(wrong_step.sub_attr).cgroup_path =
        (fixture.cgroup / fs::path(kNeighborStep + "/user/task_0").relative_path()).string();
    check(adapter.cgroupPathOf(wrong_step).empty(), "an adjacent step must not authorize a cgroup lookup");
    struct stat leaf{};
    check(::stat(step_file(fixture, "/slurm").c_str(), &leaf) == 0 &&
              adapter.attributionCgroupId(*discovered) == leaf.st_ino,
          "kernel attribution must keep the checked daemon leaf inode, not the step root inode");
    fs::rename(step_file(fixture, "/slurm"), fixture.root / "other-daemon-leaf");
    fs::create_directory_symlink(fixture.root / "other-daemon-leaf", step_file(fixture, "/slurm"));
    check(adapter.attributionCgroupId(*discovered) == 0,
          "a symlink replacing the recorded leaf must not reach the kernel attribution map");
    fs::remove(step_file(fixture, "/slurm"));
    fs::rename(fixture.root / "other-daemon-leaf", step_file(fixture, "/slurm"));

    fs::remove(step_file(fixture, "/user/task_2/cgroup.procs"));
    const auto partial = watcher.observeForHint(5610, 5601);
    check(partial && !partial->execution.pid_identities_authoritative &&
              pid_identities_of(*partial) == std::vector<ProcessIdentity>({kStepMembers[0], kStepMembers[1]}),
          "a missing leaf must keep verified members of readable leaves without claiming completeness");
}

void slurm_stale_hint_cannot_seed_scope(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-stale-hint");
    SlurmJobWatcher watcher(fixture_options(fixture, ""));
    check(!watcher.observeForHint(5630, 5601),
          "the hint's supplied PPID is stale: the adjacent step cannot be a child of this stepd");

    write_file(fixture.proc / "5630/stat", stat_line(5630, "migrated-child", 5601, 8430));
    check(!watcher.observeForHint(5630, 5601),
          "even a real child in a neighboring cgroup cannot seed this execution");
    const auto pass = run_pass(watcher);
    const auto* job = find_complete(pass.jobs, "9310");
    check(job && pid_identities_of(*job) == kStepMembers,
          "the manager's scan must exclude children which migrated out of its step");
}

void slurm_scope_rejects_intermediate_symlink(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-symlink");
    const auto slice = fixture.cgroup / "system.slice";
    fs::rename(slice, fixture.root / "outside-slice");
    fs::create_directory_symlink(fixture.root / "outside-slice", slice);
    auto options = fixture_options(fixture, "");
    SlurmJobWatcher watcher(options);
    check(!watcher.observeForHint(5610, 5601),
          "a job/step-shaped path beneath an intermediate symlink does not authorize any read");
    fs::remove(slice);
    fs::rename(fixture.root / "outside-slice", slice);
    options.discovery.fixture_cgroup = false;
    watcher.set_discovery_environment(options.discovery);
    check(!watcher.observeForHint(5610, 5601), "production requires a cgroup2 mount, not a regular directory");
}

void slurm_step_read_errors_do_not_prove_empty(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-cgroup-read-error");
    SlurmJobWatcher watcher(fixture_options(fixture, ""));
    const auto procs = step_file(fixture, "/user/task_2/cgroup.procs");
    write_file(procs, "5612oops\n0\n2147483648\n");
    auto job = watcher.observeForHint(5610, 5601);
    check(job && !job->execution.pid_identities_authoritative &&
              pid_identities_of(*job) == std::vector<ProcessIdentity>({kStepMembers[0], kStepMembers[1]}),
          "malformed, zero and out-of-range PID tokens are not authoritative data");
    fs::remove(procs);
    fs::create_directory(procs);  // open/read error even when tests run as root
    write_file(step_file(fixture, "/user/task_2/cgroup.type"), "threaded\n");
    job = watcher.observeForHint(5610, 5601);
    check(job && !job->execution.pid_identities_authoritative &&
              pid_identities_of(*job) == std::vector<ProcessIdentity>({kStepMembers[0], kStepMembers[1]}),
          "an unreadable threaded leaf is partial, not an exception or an empty step");
    fs::remove(fixture.proc / "5610/environ");
    fs::create_directory(fixture.proc / "5610/environ");
    check(!watcher.observeForHint(5610, 5601),
          "a procfs environment read error must yield unknown, not throw from streambuf underflow");
}

JobRegistryOptions slurm_registry_options(const Fixture& fixture, SlurmJobWatcher& source)
{
    JobRegistryOptions options;
    options.db_path = (fixture.root / "registry-db").string();
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    options.test_sources = {{"slurm", &source}};
    options.test_process_probe = make_proc_liveness_probe(fixture.proc.string(), kFixtureBoot);
    options.test_cgroup_probe = make_cgroup_membership_probe();
    return options;
}

void set_registry_slurm_environment(JobRegistry& registry, const Fixture& fixture)
{
    auto* adapter = const_cast<ISchedulerAdapter*>(registry.adapterNamed("slurm"));
    auto* watcher = adapter ? dynamic_cast<SlurmJobWatcher*>(&adapter->source()) : nullptr;
    check(watcher != nullptr, "registry must use the real Slurm facts adapter");
    watcher->set_discovery_environment(fixture_options(fixture, "").discovery);
}

std::optional<JobRecord> nested_step_record(JobRegistry& registry)
{
    const auto key = canonicalize(NativeSelector{"slurm", "slurm-fixture", "", "9310", "1"});
    check(key.has_value(), "fixture key must name step 1");
    return registry.jobRecordByKey(*key);
}

void slurm_fork_refreshes_only_bound_step(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-fork");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    JobRegistry registry(slurm_registry_options(fixture, source));
    set_registry_slurm_environment(registry, fixture);
    const auto initial = nested_step_record(registry);
    check(initial && initial->job.execution.cgroup_scope, "missing initial step binding");
    const auto last_scan = source.health().last_scan_start_ms;
    const auto id = initial->job.JobID;
    // Inherited attribution is only a hint: another step and a child already
    // gone must not be added, even in the same burst as a genuine new member.
    make_process(fixture.proc, 5680, "child", 5610, 8480, {}, kNestedStep + "/user/task_0");
    make_cgroup(fixture.cgroup, kNestedStep + "/user/task_0", {5610, 5680});
    for (auto pid : {5630, 5681, 5680, 5680})
        JobRegistryNamespaceTestAccess::forkHint(registry, id, pid);
    auto expected = kStepMembers;
    expected.push_back({5680, 8480, kFixtureBoot});
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    for (;;) {
        auto row = nested_step_record(registry);
        check(row && row->job.JobID == id && row->job.execution.cgroup_scope == initial->job.execution.cgroup_scope,
              "fork changed execution or step binding");
        const auto& members = pid_identities_of(row->job);
        if (members == expected) break;
        check(members == kStepMembers, "fork hint published unverified or foreign PID");
        check(std::chrono::steady_clock::now() < deadline, "fork waited for periodic reconciliation");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    check(source.health().last_scan_start_ms == last_scan, "fork triggered a full discovery scan");
}

void slurm_registry_refresh_rechecks_migration_and_reuse(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-registry-migration");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    JobRegistry registry(slurm_registry_options(fixture, source));
    set_registry_slurm_environment(registry, fixture);
    const auto initial = nested_step_record(registry);
    check(initial && pid_identities_of(initial->job) == kStepMembers, "registry must start with all triples");

    // The wrapper moved before binding and the ELF's number was recycled in
    // step 2. Both numbers still appear in the stale cgroup.procs fixture.
    write_file(fixture.proc / "5610/cgroup", "0::" + kNeighborStep + "/user/task_0\n");
    make_process(fixture.proc, 5611, "reused-pid", 1, 9411, {}, kNeighborStep + "/user/task_0");
    check(registry.reconcileNow(), "migration refresh did not run");
    const auto refreshed = nested_step_record(registry);
    check(refreshed && refreshed->job.JobID == initial->job.JobID &&
              pid_identities_of(refreshed->job) == std::vector<ProcessIdentity>({kStepMembers[2]}),
          "registry must retain the same-step triple, not commit the moved or recycled process");
    check(!refreshed->job.execution.pid_identities_authoritative,
          "a cgroup list inconsistent with current procfs must be non-authoritative");

    // Restore the same fixture members under a new directory incarnation.
    // The recorded manager is still alive, so manager equality alone cannot
    // protect a job from a same-name scope replacement on the exec path.
    fs::rename(step_file(fixture, ""), fixture.root / "old-step");
    fs::copy(fixture.root / "old-step", step_file(fixture, ""), fs::copy_options::recursive);
    write_file(fixture.proc / "5610/cgroup", "0::" + kNestedStep + "/user/task_0\n");
    make_process(fixture.proc, 5611, "probe-elf", 5610, 8411, {}, kNestedStep + "/user/task_1");
    const auto replacement = source.observeForHint(5610, 5601);
    check(replacement && !registry.upsertObservedJob(*replacement).ok,
          "a same-manager observation must not replace the bound step directory");
    check(registry.reconcileNow(), "replacement refresh did not run");
    const auto kept = nested_step_record(registry);
    check(kept && !kept->presumed_live && !kept->job.execution.pid_identities_authoritative &&
              pid_identities_of(kept->job) == pid_identities_of(refreshed->job),
          "a replaced step is unknown; retry without publishing authority from a different inode");

    write_file(fixture.proc / "5601/cgroup", "0::/system.slice/slurmd.service\n");
    write_file(fixture.proc / "5610/cgroup", "0::/system.slice/slurmd.service\n");
    const auto unscoped = source.observeForHint(5610, 5601);
    check(unscoped && !unscoped->execution.cgroup_scope && !registry.upsertObservedJob(*unscoped).ok,
          "an unscoped observation cannot revive or add members to an already bound scope");
}

void slurm_registry_partial_read_keeps_verified_members(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-registry-partial");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    JobRegistry registry(slurm_registry_options(fixture, source));
    set_registry_slurm_environment(registry, fixture);
    const auto initial = nested_step_record(registry);
    check(initial && pid_identities_of(initial->job) == kStepMembers, "registry must start with all triples");

    fs::remove(step_file(fixture, "/user/task_2/cgroup.procs"));
    const auto partial = source.observeForHint(5610, 5601);
    check(partial && registry.upsertObservedJob(*partial).ok, "registry must accept a partial observation");
    const auto after_event = nested_step_record(registry);
    check(after_event && pid_identities_of(after_event->job) == kStepMembers,
          "a partial exec observation must not erase a still-valid recorded member");
    check(registry.reconcileNow(), "partial refresh did not run");
    const auto after_refresh = nested_step_record(registry);
    check(after_refresh && pid_identities_of(after_refresh->job) == kStepMembers &&
              !after_refresh->job.execution.pid_identities_authoritative,
          "a partial refresh must retain the live member outside the daemon process tree");
}

void slurm_registry_waits_for_recursive_empty(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-registry-retirement");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    JobRegistry registry(slurm_registry_options(fixture, source));
    set_registry_slurm_environment(registry, fixture);
    const auto initial = nested_step_record(registry);
    check(initial && pid_identities_of(initial->job) == kStepMembers, "registry must start with all triples");
    fs::remove_all(fixture.proc / "5601");
    make_cgroup(fixture.cgroup, kNestedStep + "/slurm", {});
    write_file(step_file(fixture, "/cgroup.events"), "populated 1\nfrozen 0\n");
    for (int pass = 0; pass < 3; ++pass) check(registry.reconcileNow(), "live-payload pass did not run");
    const auto running = nested_step_record(registry);
    check(running && running->state == RecordState::Active && running->presumed_live &&
              pid_identities_of(running->job) == kStepMembers,
          "an empty daemon leaf and an absent stepd must not retire a populated step");
    write_file(step_file(fixture, "/cgroup.events"), "populated 0\n");
    check(registry.reconcileNow() && nested_step_record(registry).has_value(),
          "an inconsistent empty report cannot override a verified live step member");

    for (const auto& member : kStepMembers) fs::remove_all(fixture.proc / std::to_string(member.pid));
    for (int task = 0; task < 3; ++task)
        make_cgroup(fixture.cgroup, kNestedStep + "/user/task_" + std::to_string(task), {});
    // A readable but invalid stat cannot prove a different generation or death.
    make_process(fixture.proc, 5601, "slurmstepd", 1, 0, {}, kNestedStep + "/slurm");
    check(registry.reconcileNow() && nested_step_record(registry).has_value(),
          "invalid manager start ticks must not be used as death evidence");
    fs::remove_all(fixture.proc / "5601");
    fs::remove(step_file(fixture, "/cgroup.events"));
    for (int pass = 0; pass < 3; ++pass) check(registry.reconcileNow(), "unknown-step pass did not run");
    check(nested_step_record(registry).has_value(), "missing cgroup.events is unknown even after complete absences");
    write_file(step_file(fixture, "/cgroup.events"), "populated 0\npopulated 1\n");
    check(registry.reconcileNow() && nested_step_record(registry).has_value(),
          "conflicting populated fields do not constitute empty evidence");

    // Same names, different cgroup directory. Empty evidence from this new
    // incarnation must not be applied to the old stepd's job record.
    fs::rename(step_file(fixture, ""), fixture.root / "old-step");
    make_cgroup(fixture.cgroup, kNestedStep, {});
    make_cgroup(fixture.cgroup, kNestedStep + "/slurm", {});
    write_file(step_file(fixture, "/cgroup.events"), "populated 0\nfrozen 0\n");
    check(registry.reconcileNow() && nested_step_record(registry).has_value(),
          "the same textual path at a replacement inode is not the recorded step");
    fs::remove_all(step_file(fixture, ""));
    fs::rename(fixture.root / "old-step", step_file(fixture, ""));
    write_file(step_file(fixture, "/cgroup.events"), "populated 0\nfrozen 0\n");
    check(registry.reconcileNow() && !nested_step_record(registry),
          "a dead stepd and populated=0 from the original step root must retire the record");
}

void slurm_registry_retires_after_step_and_job_cgroups_disappear(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-registry-removed-step");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    JobRegistry registry(slurm_registry_options(fixture, source));
    set_registry_slurm_environment(registry, fixture);
    const auto initial = nested_step_record(registry);
    check(initial && initial->state == RecordState::Active && initial->presumed_live &&
              initial->job.execution.cgroup_scope && pid_identities_of(initial->job) == kStepMembers,
          "the first scan must bind the populated step");
    const auto id = initial->job.JobID;
    const std::vector<std::string> collectors{"new_io_usage"};
    registry.setCollectorValidator(nullptr);
    install_deferred_drain(registry);
    check(registry.applyOneAutoSelection(id, collectors, "fixture") && test_runtime(registry).reconcile(id) &&
              registry.actualCollection(id).collectors == collectors,
          "the fixture runtime must hold a collector before teardown");

    // All teardown happens between scans: the step never reports populated=0.
    fs::remove_all(fixture.proc / "5601");
    for (const auto& member : kStepMembers) fs::remove_all(fixture.proc / std::to_string(member.pid));
    fs::remove_all(fixture.proc / "5630");
    check(fs::remove_all(step_file(fixture, "").parent_path()) > 0, "fixture must delete the job subtree");

    check(registry.reconcileNow(), "teardown pass did not run");
    const auto closing = registry.jobRecord(id);
    check(closing && closing->state == RecordState::Closing,
          "JobRecord did not enter Closing on the first teardown scan (step and job cgroups gone, stepd dead)");
    check(pid_identities_of(closing->job).empty() && !closing->presumed_live &&
              registry.actualCollection(id).draining,
          "retirement must clear stale members and request the normal collector drain");
    check(test_runtime(registry).completeDrain(id) && !nested_step_record(registry) &&
              registry.actualCollection(id).collectors.empty(),
          "the drain acknowledgement must release collectors and remove the active record");
}

void slurm_registry_missing_step_waits_for_migrated_payload(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-registry-removed-step-migration");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    JobRegistry registry(slurm_registry_options(fixture, source));
    set_registry_slurm_environment(registry, fixture);
    const auto initial = nested_step_record(registry);
    check(initial && initial->job.execution.cgroup_scope && pid_identities_of(initial->job) == kStepMembers,
          "the first scan must bind the step with the future migrated member");

    const auto job_group = step_file(fixture, "").parent_path();
    const auto job_relative = kNestedStep.substr(0, kNestedStep.rfind('/'));
    // The former wrapper is now an orphan in another leaf of job_9310, not in step_1.
    make_process(fixture.proc, 5610, "python3", 1, 8410, {}, job_relative + "/holding");
    make_cgroup(fixture.cgroup, job_relative + "/holding", {5610});
    make_cgroup(fixture.cgroup, job_relative, {});  // empty non-recursive file, live subtree
    write_file(job_group / "cgroup.events", "populated 1\nfrozen 0\n");
    for (const auto* pid : {"5601", "5611", "5612", "5630"}) fs::remove_all(fixture.proc / pid);
    fs::remove_all(fixture.cgroup / fs::path(kNeighborStep).relative_path());
    fs::remove_all(step_file(fixture, ""));
    for (int pass = 0; pass < 3; ++pass) check(registry.reconcileNow(), "migration pass did not run");
    const auto kept = nested_step_record(registry);
    check(kept && kept->state == RecordState::Active && !kept->presumed_live &&
              !kept->job.execution.pid_identities_authoritative,
          "a populated job subtree blocks retirement without providing authoritative step membership");

    fs::remove_all(fixture.proc / "5610");
    fs::remove_all(job_group / "holding");
    fs::remove(job_group / "cgroup.events");
    check(registry.reconcileNow() && nested_step_record(registry).has_value(),
          "a missing job-level cgroup.events file cannot prove an existing job cgroup empty");
    write_file(job_group / "cgroup.events", "populated 0\nfrozen 0\n");
    fs::create_directory_symlink(fixture.root / "not-a-cgroup", step_file(fixture, ""));
    check(registry.reconcileNow() && nested_step_record(registry).has_value(),
          "a symlink at the bound step path is a lookup error, not an absent step");
    fs::remove(step_file(fixture, ""));
    check(registry.reconcileNow() && !nested_step_record(registry),
          "a missing step and recursively empty job must retire on the next scan");
}

void slurm_registry_missing_step_waits_for_manager_death(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-registry-removed-step-manager");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    JobRegistry registry(slurm_registry_options(fixture, source));
    set_registry_slurm_environment(registry, fixture);
    const auto initial = nested_step_record(registry);
    check(initial && initial->job.execution.cgroup_scope, "the first scan must bind the step");

    write_file(fixture.proc / "5601/cgroup", "0::/system.slice/slurmd.service\n");
    make_cgroup(fixture.cgroup, "/system.slice/slurmd.service", {5601});
    for (const auto* pid : {"5610", "5611", "5612", "5630"}) fs::remove_all(fixture.proc / pid);
    fs::remove_all(step_file(fixture, "").parent_path());
    for (int pass = 0; pass < 3; ++pass) check(registry.reconcileNow(), "live-manager pass did not run");
    const auto kept = nested_step_record(registry);
    check(kept && kept->state == RecordState::Active && !kept->presumed_live &&
              !kept->job.execution.pid_identities_authoritative,
          "a live stepd with no bound cgroup must stay unverified, not retire");
    write_file(fixture.proc / "5601/stat", stat_line(5601, "slurmstepd", 1, 0));
    check(registry.reconcileNow() && nested_step_record(registry).has_value(),
          "an unreadable manager identity cannot substitute for a dead manager");
}

void slurm_registry_restores_bound_scope_after_stepd_exit(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-registry-reopen");
    SlurmJobWatcher source(fixture_options(fixture, ""), fixture.slurmd.string());
    auto options = slurm_registry_options(fixture, source);
    uint64_t id = 0;
    {
        JobRegistry registry(options);
        const auto started = nested_step_record(registry);
        check(started && started->job.execution.cgroup_scope, "initial scan must bind a scope");
        id = started->job.JobID;
        check(registry.deinit(), "failed to checkpoint the bound execution");
    }
    fs::remove_all(fixture.proc / "5601");
    make_cgroup(fixture.cgroup, kNestedStep + "/slurm", {});
    // Recycle the manager PID into a different step before the first refresh.
    make_process(fixture.proc, 5601, "unrelated-pid", 1, 9400, {}, kNeighborStep + "/slurm");
    JobRegistry reopened(options);
    set_registry_slurm_environment(reopened, fixture);
    check(reopened.reconcileNow(), "reopen refresh did not run");
    const auto running = nested_step_record(reopened);
    check(running && running->job.JobID == id && running->presumed_live &&
              running->job.execution.manager == ProcessIdentity{5601, 8400, kFixtureBoot} &&
              pid_identities_of(running->job) == kStepMembers,
          "reopen must keep the original manager generation and live payload, not rebind the recycled stepd PID");
    check(reopened.deinit(), "could not close the reopened registry");
}

void slurm_step_walk_budget_is_observable_partial(const Fixture& shared)
{
    Fixture fixture;
    make_nested_step(fixture, shared, "slurm-step-budget");
    SlurmJobWatcher watcher(fixture_options(fixture, ""));
    auto job = watcher.observeForHint(5610, 5601);
    check(job && job->execution.cgroup_scope, "budget fixture must start with a bound step");
    // Nest beyond the traversal depth budget, but well below PATH_MAX.
    std::string deep = kNestedStep + "/user";
    for (int i = 0; i < 65; ++i) {
        deep += "/child";
        make_cgroup(fixture.cgroup, deep, {});
    }
    const auto result = SlurmJob::read_step(fixture_options(fixture, "").discovery,
        *job->execution.cgroup_scope, job->execution.manager, false, kStepMembers);
    check(result.scope && !result.reconciled && result.coverage == SlurmJob::StepMembership::Coverage::Partial &&
              result.note.find("budget exceeded: depth") != std::string::npos,
          "over-budget traversal must be observable and not publish a destructive replacement");
}

// A manual record's first pid can belong to the job's batch step while the
// record names an srun step (the trigger forwards scontrol listpids). The
// targeted refresh must not adopt that narrower step's membership and drop the
// requested step's processes; only the record's own step may replace evidence.
void slurm_refresh_keeps_manual_members_across_steps(const Fixture& /*shared*/)
{
    Fixture fixture;
    make_fixture(fixture, "/tmp/job_watcher_scan_slurm_manual_steps");
    const std::string shared = "/system.slice/slurmd.service";

    make_process(fixture.proc, 5501, "slurmstepd", 1, 8300,
                 {{"SLURM_VERSION", "23.02"}}, shared);
    make_process(fixture.proc, 5510, "srun", 5501, 8310,
                 {{"SLURM_JOB_ID", "9301"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}}, shared);
    make_children(fixture.proc, 5501, {5510});

    make_process(fixture.proc, 5521, "slurmstepd", 1, 8320,
                 {{"SLURM_VERSION", "23.02"}}, shared);
    make_process(fixture.proc, 5530, "python3", 5521, 8330,
                 {{"SLURM_JOB_ID", "9301"},
                  {"SLURM_STEP_ID", "1"},
                  {"SLURM_CLUSTER_NAME", "slurm-fixture"}}, shared);
    make_process(fixture.proc, 5531, "python3", 5530, 8340, {}, shared);
    make_children(fixture.proc, 5521, {5530});
    make_children(fixture.proc, 5530, {5531});
    make_cgroup(fixture.cgroup, shared, {5501, 5510, 5521, 5530, 5531});

    SlurmSchedulerAdapter adapter(SchedulerAdapterSettings{});
    auto* watcher = dynamic_cast<SlurmJobWatcher*>(&adapter.source());
    check(watcher != nullptr, "the slurm adapter must expose its watcher");
    watcher->set_discovery_environment(fixture_options(fixture, "").discovery);

    const ProcessLivenessProbe process_probe = [](const ProcessIdentity& identity) {
        LivenessResult result;
        result.state = identity.pid > 0 ? LivenessState::Alive : LivenessState::Unknown;
        return result;
    };
    const CgroupMembershipProbe cgroup_probe = make_cgroup_membership_probe();

    Job job;
    job.subtype = JobSubType::Slurm;
    job.subtype_name = "slurm";
    job.JobNativeID = "9301";
    SlurmJobAttr attr;
    attr.job_id = 9301;
    attr.step_id = 1;
    attr.clusterName = "slurm-fixture";
    job.sub_attr = attr;
    job.execution.pid_identities = {
        ProcessIdentity{5510, 8310, "boot-fixture-0001"},
        ProcessIdentity{5530, 8330, "boot-fixture-0001"},
        ProcessIdentity{5531, 8340, "boot-fixture-0001"}};

    adapter.refreshFacts(job, process_probe, cgroup_probe);
    check(!job.execution.manager.complete(),
          "a hint in another step must not adopt that step's manager");
    const auto kept = member_pids(job);
    check(kept == std::vector<pid_t>({5510, 5530, 5531}),
          "the requested step members must survive a batch-step hint, got " +
              std::to_string(kept.size()));

    // The matching step may refresh its membership from the stepd subtree,
    // including a grandchild the direct-children read would miss.
    Job matched = job;
    matched.execution.pid_identities = {ProcessIdentity{5530, 8330, "boot-fixture-0001"}};
    adapter.refreshFacts(matched, process_probe, cgroup_probe);
    check(matched.execution.manager.pid == 5521,
          "the step's own hint must resolve its stepd");
    const auto refreshed = member_pids(matched);
    check(refreshed == std::vector<pid_t>({5530, 5531}),
          "the matching step must refresh the whole subtree, got " +
              std::to_string(refreshed.size()));
}

int main(int argc, char** argv)
{
    const std::string base =
        argc > 1 ? std::string(argv[1]) : std::string("/tmp/job_watcher_scan_fixture");

    int failures = 0;
    try {
        Fixture fixture;
        make_fixture(fixture, base);

        struct Test {
            const char* name;
            void (*run)(const Fixture&);
        };
        const Test tests[] = {
            {"slurm_fork_refreshes_only_bound_step", slurm_fork_refreshes_only_bound_step},
            {"condor_pass_finds_fixture_job", condor_pass_finds_fixture_job},
            {"condor_incomplete_observations_are_not_published",
             condor_incomplete_observations_are_not_published},
            {"slurm_pass_finds_fixture_job", slurm_pass_finds_fixture_job},
            {"slurm_spool_root_is_pass_coverage", slurm_spool_root_is_pass_coverage},
            {"health_degrades_and_recovers", health_degrades_and_recovers},
            {"rescan_request_is_consumed", rescan_request_is_consumed},
            {"construction_does_nothing_until_start", construction_does_nothing_until_start},
            {"observe_hint_targets_one_execution", observe_hint_targets_one_execution},
            {"polymorphic_source_interface", polymorphic_source_interface},
            {"lifecycle_is_safe", lifecycle_is_safe},
            {"condor_adapter_refresh_evidence", condor_adapter_refresh_evidence},
            {"slurm_adapter_refresh_evidence", slurm_adapter_refresh_evidence},
            // Regressions appended last: they extend the shared fixture with
            // extra processes and would change the counts the cases above
            // assert.
            {"condor_ad_on_member_process_is_found", condor_ad_on_member_process_is_found},
            {"condor_without_cgroup_still_resolves_members",
             condor_without_cgroup_still_resolves_members},
            {"condor_cgroup_subtree_missing_falls_back",
             condor_cgroup_subtree_missing_falls_back},
            {"condor_cgroup_subtree_without_starters_falls_back",
             condor_cgroup_subtree_without_starters_falls_back},
            // Unified discovery (enumerateManagers/observe), appended last for
            // the same fixture-mutation reason.
            {"condor_pass_owns_health", condor_pass_owns_health},
            {"slurm_pass_owns_health", slurm_pass_owns_health},
            {"condor_observe_matches_enumerated_managers",
             condor_observe_matches_enumerated_managers},
            {"slurm_observe_matches_enumerated_managers",
             slurm_observe_matches_enumerated_managers},
            {"condor_daemon_shared_cgroup_falls_back",
             condor_daemon_shared_cgroup_falls_back},
            {"slurm_manager_only_step_has_no_payload_members", slurm_manager_only_step_has_no_payload_members},
            {"slurm_step_membership_crosses_own_leaf_groups", slurm_step_membership_crosses_own_leaf_groups},
            {"slurm_stale_hint_cannot_seed_scope", slurm_stale_hint_cannot_seed_scope},
            {"slurm_scope_rejects_intermediate_symlink", slurm_scope_rejects_intermediate_symlink},
            {"slurm_step_read_errors_do_not_prove_empty", slurm_step_read_errors_do_not_prove_empty},
            {"slurm_registry_refresh_rechecks_migration_and_reuse", slurm_registry_refresh_rechecks_migration_and_reuse},
            {"slurm_registry_partial_read_keeps_verified_members", slurm_registry_partial_read_keeps_verified_members},
            {"slurm_registry_waits_for_recursive_empty", slurm_registry_waits_for_recursive_empty},
            {"slurm_registry_retires_after_step_and_job_cgroups_disappear",
             slurm_registry_retires_after_step_and_job_cgroups_disappear},
            {"slurm_registry_missing_step_waits_for_migrated_payload", slurm_registry_missing_step_waits_for_migrated_payload},
            {"slurm_registry_missing_step_waits_for_manager_death", slurm_registry_missing_step_waits_for_manager_death},
            {"slurm_registry_restores_bound_scope_after_stepd_exit", slurm_registry_restores_bound_scope_after_stepd_exit},
            {"slurm_step_walk_budget_is_observable_partial", slurm_step_walk_budget_is_observable_partial},
            {"slurm_batch_step_derived_from_cgroup", slurm_batch_step_derived_from_cgroup},
            {"slurm_shared_daemon_cgroup_is_not_job_scope",
             slurm_shared_daemon_cgroup_is_not_job_scope},
            {"slurm_refresh_keeps_manual_members_across_steps",
             slurm_refresh_keeps_manual_members_across_steps},
            // Fact refresh without a readable cgroup, appended last: it adds
            // its own starter/child pair to the shared fixture.
            {"condor_refresh_without_cgroup_reads_children",
             condor_refresh_without_cgroup_reads_children},
            // Manual-registration fact completion, appended last for the same
            // shared-fixture reason.
            {"condor_refresh_derives_cgroup_from_member",
             condor_refresh_derives_cgroup_from_member},
            {"condor_refresh_keeps_recorded_cgroup",
             condor_refresh_keeps_recorded_cgroup},
            {"condor_refresh_unreadable_derived_cgroup_keeps_members",
             condor_refresh_unreadable_derived_cgroup_keeps_members},
            {"condor_refresh_rejects_daemon_shared_derived_cgroup",
             condor_refresh_rejects_daemon_shared_derived_cgroup},
            {"condor_request_facts_accept_explicit_evidence",
             condor_request_facts_accept_explicit_evidence},
            {"condor_refresh_prefers_recorded_cgroup_over_starter_children",
             condor_refresh_prefers_recorded_cgroup_over_starter_children},
            {"condor_derive_scans_members_for_supervisor",
             condor_derive_scans_members_for_supervisor},
        };

        for (const auto& test : tests) {
            try {
                test.run(fixture);
                std::cout << "PASS " << test.name << "\n";
            } catch (const std::exception& error) {
                std::cout << "FAIL " << test.name << ": " << error.what() << "\n";
                ++failures;
            }
        }
    } catch (const std::exception& error) {
        std::cerr << "FAIL fixture setup: " << error.what() << "\n";
        return 1;
    }

    if (failures != 0) {
        std::cout << failures << " test(s) failed\n";
        return 1;
    }
    std::cout << "ALL PASS\n";
    return 0;
}
