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
/* Registry lifecycle acceptance:
 *
 *   * construction is the single assembly point: the store opens, the
 *     registry heartbeat starts (providers published) even with no
 *     configured discovery type;
 *   * stopDiscovery() is idempotent and keeps the status provider
 *     published while records drain;
 *   * deinit() finalizes removals, closes the store, retracts the
 *     providers and is idempotent; the destructor only backstops it.
 */
#include "common/config.hpp"
#include "core/status_provider.hpp"
#include "core/job_registry.hpp"
#include "core/rpc/rpc_common.hpp"
#include "core/scheduler_adapter.hpp"
#include "job_watcher/condor_adapter.hpp"
#include "job_watcher/condor_job_watcher.hpp"
#include "job_watcher/slurm_adapter.hpp"
#include "job_watcher/slurm_job_watcher.hpp"
#include "job_fixture.h"
#include "collection_runtime_fixture.hpp"
#include "job_fixture.h"
#include "collection_runtime_fixture.hpp"

#include <sys/types.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>

// Exercise the actual two-stage update with both selections made before
// either mutation, without scheduling assumptions or production hooks.
struct JobRegistryNamespaceTestAccess {
    static void installSnapshotBarrier(JobRegistry& registry, uint64_t id,
                                       std::promise<void>& captured,
                                       std::shared_future<void> release)
    {
        registry.store_->setRowProvider([&registry, id, &captured, release](uint64_t current) {
            auto row = registry.jobRecord(current);
            if (current == id) {
                captured.set_value();
                release.wait();
            }
            return row;
        });
    }
    static void restoreProvider(JobRegistry& registry)
    {
        registry.store_->setRowProvider([&registry](uint64_t id) {
            return registry.jobRecord(id);
        });
    }
    static bool pass(JobRegistry& registry) { return registry.runPass(false, true); }
    static bool mutationLocked(JobRegistry& registry)
    {
        if (!registry.mutation_mtx_.try_lock()) return true;
        registry.mutation_mtx_.unlock();
        return false;
    }
    static std::optional<JobRecord> durableByIdentity(JobRegistry& registry,
                                                       const SchedulerKey& key)
    {
        return registry.store_->readRowByIdentity(key);
    }
    static JobRecord select(JobRegistry& registry, const Job& job)
    {
        auto target = registry.manualUpdateTarget(job, std::nullopt);
        if (target.kind != JobRegistry::ManualTarget::Kind::Update)
            throw std::runtime_error("namespace adoption: expected an update target");
        return target.record;
    }
    static uint64_t attributionCgroupId(JobRegistry& registry, uint64_t id)
    {
        return registry.attributionCgroupId(id);
    }
    static nlohmann::json update(JobRegistry& registry, const JobRecord& target, const Job& job)
    {
        return registry.updateManualInstance(target, job, nlohmann::json::object());
    }
    static std::pair<nlohmann::json, nlohmann::json> updatePreselected(
        JobRegistry& registry, const Job& a, const Job& b)
    {
        auto first = registry.manualUpdateTarget(a, std::nullopt);
        auto second = registry.manualUpdateTarget(b, std::nullopt);
        if (first.kind != JobRegistry::ManualTarget::Kind::Update ||
            second.kind != JobRegistry::ManualTarget::Kind::Update ||
            first.record.job.JobID != second.record.job.JobID)
            throw std::runtime_error("namespace race: both claims must preselect the same row");
        auto first_result = registry.updateManualInstance(first.record, a, nlohmann::json::object());
        auto second_result = registry.updateManualInstance(second.record, b, nlohmann::json::object());
        return {std::move(first_result), std::move(second_result)};
    }
};

namespace {

void check(bool condition, const std::string& message)
{
    if (!condition) throw std::runtime_error(message);
}

void pass_case(const char* id, const char* description)
{
    std::cout << "PASS " << id << " " << description << '\n' << std::flush;
}

std::string fresh_dir(const std::string& base, const std::string& name)
{
    const auto path = std::filesystem::path(base) / name;
    std::filesystem::remove_all(path);
    std::filesystem::create_directories(path);
    return path.string();
}

const char* COLLECTORS_BLOCK =
    "collectors_config:\n"
    "  default_freq: 1\n"
    "  default_use_writers: []\n"
    "  collectors:\n"
    "    - {name: cpumem_collector, type: CPUMemCollector, config: cpumem_collector_config}\n"
    "    - {name: new_io_usage_collector, type: NewIOUsageCollector, config: new_io_usage_collector_config}\n"
    "cpumem_collector_config:\n  freq: 1\n  use_writers: []\n"
    "new_io_usage_collector_config:\n  freq: 1\n  use_writers: []\n";

Job make_common_job()
{
    Job job;
    job.jobtype = JobType::Job;
    job.subtype = JobSubType::Common;
    set_pids(job, {getpid()});
    job.CollectorNames = {"cpumem_collector"};
    CommonJobAttr attr;
    attr.auto_update_child = false;
    job.sub_attr = attr;
    return job;
}

void manual_readd_preserves_creation_metadata(const std::string& base)
{
    JobRegistryOptions options;
    options.db_path = fresh_dir(base, "manual-frozen-metadata");
    options.test_static_registry = true;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    JobRegistry registry(options);
    registry.setCollectorValidator(nullptr);
    NativeSelector selector{"condor", "pool", "schedd", "185.0", ""};
    Job observation = discovered_job(
        selector, ProcessIdentity{4747, 940000, "boot"},
        {ProcessIdentity{4747, 940000, "boot"}}, true);
    auto& original_attr = std::get<CondorJobAttr>(observation.sub_attr);
    original_attr.owner = "alice";
    original_attr.slots_cgroup_path = "/original/cgroup";
    const auto created = registry.upsertObservedJob(observation);
    check(created.ok, "manual freeze: the discovery fixture must register");
    const auto initial = registry.jobRecord(created.job_id);
    const auto writes = registry.storeHealth().durable_commits;

    Job request = observation;
    request.jobtype = JobType::Sys;
    request.JobNativeID = "00185.0";
    request.execution.pid_identities = {{9999, 1234, "forged-boot"}};
    auto& changed_attr = std::get<CondorJobAttr>(request.sub_attr);
    changed_attr.owner = "replacement-owner";
    changed_attr.slots_cgroup_path = "/replacement/cgroup";
    changed_attr.auto_update_child = true;
    const auto noop = registry.addOrUpdateManualJob(request, nlohmann::json::object(), selector);
    const auto kept = registry.jobRecord(created.job_id);
    check(noop.value("status", "") == "success" && kept && initial &&
              kept->revision == initial->revision &&
              registry.storeHealth().durable_commits == writes,
          "metadata-only manual re-add must be a write-free no-op");
    check(kept->job.JobNativeID == "185.0" && kept->job.jobtype == JobType::Job &&
              std::get<CondorJobAttr>(kept->job.sub_attr).owner == "alice" &&
              std::get<CondorJobAttr>(kept->job.sub_attr).slots_cgroup_path == "/original/cgroup" &&
              !std::get<CondorJobAttr>(kept->job.sub_attr).auto_update_child &&
              kept->job.execution.pid_identities == initial->job.execution.pid_identities &&
              kept->index_key == initial->index_key,
          "manual re-add must preserve metadata, identity and execution evidence");

    request.CollectorNames = {"cpumem_collector"};
    const auto selected = registry.addOrUpdateManualJob(request, nlohmann::json::object(), selector);
    const auto selected_record = registry.jobRecord(created.job_id);
    check(selected.value("status", "") == "success" && selected_record &&
              selected_record->revision == initial->revision + 1 &&
              std::get<CondorJobAttr>(selected_record->job.sub_attr).owner == "alice" &&
              registry.selectionRecord(created.job_id).manual ==
                  std::optional<std::vector<std::string>>(std::vector<std::string>{"cpumem_collector"}),
          "manual re-add may change selection without a separate metadata revision");
    const auto repeated = registry.addOrUpdateManualJob(request, nlohmann::json::object(), selector);
    check(repeated.value("status", "") == "success" &&
              registry.jobRecord(created.job_id)->revision == selected_record->revision,
          "repeating the same manual selection must not create a metadata write");

    registry.setKernelCleanupForTest([](uint64_t, const Job&, std::string& error) {
        error = "leave the row closing for the stale-target check";
        return false;
    });
    check(!registry.removeJob(created.job_id),
          "manual freeze: failed cleanup must retain a closing row");
    request.CollectorNames.clear();
    const auto closing = JobRegistryNamespaceTestAccess::update(registry, *initial, request);
    check(closing.value("status", "") == "error" &&
              registry.jobRecord(created.job_id)->state == RecordState::Closing &&
              std::get<CondorJobAttr>(registry.jobRecord(created.job_id)->job.sub_attr).owner == "alice",
          "a stale manual target must not accept a closing metadata-only re-add");
    registry.setKernelCleanupForTest(nullptr);
    check(registry.deinit(), "manual freeze: cleanup must complete after restoring the seam");
}

// A manual Condor registration (no discovery watcher configured) names only
// the job's member pids: the registry must complete the execution-scope facts
// (starter pid + slot cgroup) before the record is built, so the first kernel
// activation already has a cgroup mapping and the refresh pass expands the
// whole scope. The fixture presents a fake procfs/cgroup tree the adapter
// reads through its injectable discovery roots.
void manual_condor_create_derives_execution_facts(const std::string& base)
{
    const std::filesystem::path root = fresh_dir(base, "manual-condor-facts");
    const std::filesystem::path proc = root / "proc";
    const std::filesystem::path cgroup = root / "cgroup";

    const auto write_text = [](const std::filesystem::path& path, const std::string& text) {
        std::filesystem::create_directories(path.parent_path());
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        if (!out) throw std::runtime_error("cannot write " + path.string());
        out << text;
    };
    // /proc/<pid>/stat with starttime in field 22 (the identity tick).
    const auto stat_line = [](pid_t pid, const std::string& comm, pid_t ppid,
                              std::uint64_t start_ticks) {
        std::string line = std::to_string(pid) + " (" + comm + ") S " + std::to_string(ppid);
        for (int field = 5; field <= 21; ++field) line += " 0";
        line += " " + std::to_string(start_ticks) + " 4096 200 0 0 0 0 0 0 0 0 0 0 0\n";
        return line;
    };
    const auto make_process = [&](pid_t pid, const std::string& comm, pid_t ppid,
                                  std::uint64_t start_ticks,
                                  const std::string& cgroup_relative) {
        write_text(proc / std::to_string(pid) / "stat", stat_line(pid, comm, ppid, start_ticks));
        std::string cmdline = comm;
        cmdline.push_back('\0');
        cmdline += "-f";
        cmdline.push_back('\0');
        write_text(proc / std::to_string(pid) / "cmdline", cmdline);
        write_text(proc / std::to_string(pid) / "environ", "");
        write_text(proc / std::to_string(pid) / "cgroup", "0::" + cgroup_relative + "\n");
    };

    write_text(proc / "sys" / "kernel" / "random" / "boot_id", "boot-condor-fixture\n");
    make_process(4801, "condor_starter", 1, 7501, "/htcondor/slot1");
    make_process(4810, "sleep", 4801, 7510, "/htcondor/slot1");
    make_process(4811, "sleep", 4801, 7511, "/htcondor/slot1");
    write_text(cgroup / "htcondor" / "slot1" / "cgroup.procs", "4801\n4810\n4811\n");
    const auto job_ad = root / "condor" / "ads" / "76226360.0.ad";
    write_text(job_ad,
               "GlobalJobId = \"scheduler@schedd.example.com#76226360.0#1775723895\"\n"
               "Owner = \"alice\"\n"
               "AcctGroup = \"fixture.long\"\n"
               "PrimaryUnixGroup = \"fixture\"\n"
               "Cmd = \"/bin/sleep\"\n");
    std::string starter_env = "_CONDOR_JOB_AD=" + job_ad.string();
    starter_env.push_back('\0');
    write_text(proc / "4801" / "environ", starter_env);

    JobRegistryOptions options;
    options.db_path = fresh_dir(base, "manual-condor-facts-db");
    options.test_static_registry = true;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    JobRegistry registry(options);
    registry.setCollectorValidator(nullptr);

    // The registry answers facts questions through its unarmed adapter cache;
    // point that adapter at the fixture roots (production reads /proc).
    auto* adapter = const_cast<ISchedulerAdapter*>(registry.adapterNamed("condor"));
    check(adapter != nullptr, "the registry must build the condor facts adapter");
    auto* watcher = dynamic_cast<CondorJobWatcher*>(&adapter->source());
    check(watcher != nullptr, "the condor adapter must expose its watcher");
    DiscoveryEnvironment environment;
    environment.proc_root = proc.string();
    environment.cgroup_root = cgroup.string();
    environment.clusterName = "pool.example.com";
    environment.fixture_cgroup = true;
    watcher->set_discovery_environment(environment);

    Job job;
    job.jobtype = JobType::Job;
    job.subtype = JobSubType::Condor;
    job.subtype_name = "condor";
    job.JobNativeID = "76226360.0";
    CondorJobAttr attr;
    attr.cluster_id = 76226360;
    attr.proc_id = 0;
    attr.collector_host = "pool.example.com";
    attr.scheduler_name = "scheduler@schedd.example.com";
    job.sub_attr = attr;
    set_pids(job, {4810});  // the manual request knows only one member
    job.CollectorNames = {"cpumem_collector"};

    const auto created = registry.addOrUpdateManualJob(
        job, nlohmann::json::object(),
        NativeSelector{"condor", "pool.example.com", "scheduler@schedd.example.com",
                       "76226360.0", ""});
    check(created.value("status", "") == "success",
          "the manual condor create must succeed: " + created.dump());
    const auto id = std::stoull(created.value("JobID", std::string{}));
    const auto record = registry.jobRecord(id);
    check(record.has_value(), "the created record must be published");

    const auto& facts = std::get<CondorJobAttr>(record->job.sub_attr);
    check(facts.slots_cgroup_path == (cgroup / "htcondor" / "slot1").string(),
          "a manual create must derive the slot cgroup from the member pid, got '" +
              facts.slots_cgroup_path + "'");
    check(facts.starter_pid == 4801,
          "a manual create must derive the starter pid from the member's parent, got " +
              std::to_string(facts.starter_pid));
    check(facts.owner == "alice",
          "a manual create must complete owner from the live job ad, got '" +
              facts.owner + "'");
    check(facts.scheduler_name == "scheduler@schedd.example.com",
          "a manual create must complete scheduler namespace from the live job ad");
    check(facts.job_ad_path == job_ad.string(),
          "a manual create must complete job_ad_path from the live job ad, got '" +
              facts.job_ad_path + "'");
    check(record->job.execution.manager.complete() &&
              record->job.execution.manager.pid == 4801,
          "a manual create must complete the manager identity before returning");
    check(record->job.execution.read_order == 0,
          "a manual create must not acquire a discovery read order before the first refresh");
    const auto* facts_adapter = registry.adapterNamed("condor");
    check(facts_adapter && facts_adapter->cgroupPathOf(record->job) == facts.slots_cgroup_path &&
              JobRegistryNamespaceTestAccess::attributionCgroupId(registry, id) ==
                  facts_adapter->attributionCgroupId(record->job),
          "the registry attribution seam must dispatch to the adapter's derived cgroup");
    check(registry.deinit(), "manual condor facts: deinit must succeed");
    pass_case("CONDOR-FACTS",
              "a manual condor create derives the starter pid and slot cgroup from "
              "the member pid, so kernel attribution and refresh see the whole scope");
}

// A manual Slurm registration (the legacy trigger payload) names only the native
// job/step and the member pids: it carries no namespace or user/group metadata.
// The adapter must fill every query-contract field it can read from the job
// process environment before the record is built. Without the cluster name the
// row can never be matched by a native selector, and every ES sample it writes
// is invisible to queries filtered by the logical cluster name.
void manual_slurm_create_derives_query_contract(const std::string& base)
{
    const std::filesystem::path root = fresh_dir(base, "manual-slurm-namespace");
    const std::filesystem::path proc = root / "proc";

    const auto write_text = [](const std::filesystem::path& path, const std::string& text) {
        std::filesystem::create_directories(path.parent_path());
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        if (!out) throw std::runtime_error("cannot write " + path.string());
        out << text;
    };
    const auto stat_line = [](pid_t pid, const std::string& comm, pid_t ppid,
                              std::uint64_t start_ticks) {
        std::string line = std::to_string(pid) + " (" + comm + ") S " + std::to_string(ppid);
        for (int field = 5; field <= 21; ++field) line += " 0";
        line += " " + std::to_string(start_ticks) + " 4096 200 0 0 0 0 0 0 0 0 0 0 0\n";
        return line;
    };

    write_text(proc / "sys" / "kernel" / "random" / "boot_id", "boot-slurm-fixture\n");
    write_text(proc / "999991" / "stat", stat_line(999991, "python3", 1, 7510));
    std::string cmdline = "python3";
    cmdline.push_back('\0');
    cmdline += "-f";
    cmdline.push_back('\0');
    write_text(proc / "999991" / "cmdline", cmdline);
    std::string environ = "SLURM_CLUSTER_NAME=slurm-fixture";
    environ.push_back('\0');
    environ += "SLURM_JOB_ID=871757";
    environ.push_back('\0');
    environ += "SLURM_JOB_USER=zhuyf";
    environ.push_back('\0');
    environ += "SLURM_JOB_NAME=train";
    environ.push_back('\0');
    environ += "SLURM_JOB_PARTITION=gpu";
    environ.push_back('\0');
    environ += "SLURM_JOB_ACCOUNT=higgsgpu";
    environ.push_back('\0');
    environ += "SLURM_JOB_GID=0";
    environ.push_back('\0');
    write_text(proc / "999991" / "environ", environ);

    // A second member without SLURM_CLUSTER_NAME: the create must fail closed
    // instead of persisting a row no cluster-name query can find.
    write_text(proc / "999992" / "stat", stat_line(999992, "python3", 1, 7511));
    write_text(proc / "999992" / "cmdline", cmdline);
    std::string no_cluster = "SLURM_JOB_USER=zhuyf";
    no_cluster.push_back('\0');
    no_cluster += "SLURM_JOB_ACCOUNT=higgsgpu";
    no_cluster.push_back('\0');
    write_text(proc / "999992" / "environ", no_cluster);

    JobRegistryOptions options;
    options.db_path = fresh_dir(base, "manual-slurm-namespace-db");
    options.test_static_registry = true;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    JobRegistry registry(options);
    registry.setCollectorValidator(nullptr);

    auto* adapter = const_cast<ISchedulerAdapter*>(registry.adapterNamed("slurm"));
    check(adapter != nullptr, "the registry must build the slurm facts adapter");
    auto* watcher = dynamic_cast<SlurmJobWatcher*>(&adapter->source());
    check(watcher != nullptr, "the slurm adapter must expose its watcher");
    DiscoveryEnvironment environment;
    environment.proc_root = proc.string();
    watcher->set_discovery_environment(environment);

    // Drive the exact legacy entry: the trigger forwards the JSON object to
    // jobs/upsert, which parses it here and derives the legacy selector before
    // the create. No hand-built Job and no test-only shortcut.
    check(std::getenv("SLURM_CLUSTER_NAME") == nullptr,
          "manual slurm namespace: the test process must not carry SLURM_CLUSTER_NAME");
    const nlohmann::json request = {
        {"type", "job.slurm"},
        {"JobPIDs", {999991}},
        {"Lens", {"cpumem_collector"}},
        {"sub_attr", {{"job_id", 871757}, {"step_id", 0}}},
    };
    Job job;
    joblens::rpc::parseJobRequest(request, job, registry);
    const auto selector = joblens::rpc::legacy_add_selector(job, registry);
    check(!selector.has_value(),
          "the legacy payload must not resolve a native selector before derivation");
    const auto created = registry.addOrUpdateManualJob(job, request, selector);
    check(created.value("status", "") == "success",
          "the manual slurm create must succeed: " + created.dump());
    const auto id = std::stoull(created.value("JobID", std::string{}));
    const auto record = registry.jobRecord(id);
    check(record.has_value(), "the created slurm record must be published");

    check(record->job.clusterName == "slurm-fixture",
          "a manual slurm create must derive the cluster name from the member pid's "
          "SLURM_CLUSTER_NAME, got '" + record->job.clusterName + "'");
    const auto& facts = std::get<SlurmJobAttr>(record->job.sub_attr);
    check(facts.clusterName == "slurm-fixture",
          "the typed facts must carry the derived cluster name, got '" +
              facts.clusterName + "'");
    // Every field the query contract can fill from the member environment must
    // be filled at registration, not left for a later refresh to guess.
    check(facts.user == "zhuyf",
          "the job user is a query field and must come from SLURM_JOB_USER, got '" +
              facts.user + "'");
    check(facts.job_name == "train",
          "the job name must come from SLURM_JOB_NAME, got '" + facts.job_name + "'");
    check(facts.partition == "gpu",
          "the partition must come from SLURM_JOB_PARTITION, got '" + facts.partition + "'");
    check(facts.acct_group == "higgsgpu",
          "the account group must come from SLURM_JOB_ACCOUNT, got '" + facts.acct_group + "'");
    check(facts.unix_gid == 0,
          "the gid must come from SLURM_JOB_GID, got " + std::to_string(facts.unix_gid));
    check(!facts.unix_group.empty(),
          "the gid must resolve to a group name, got an empty group");
    // Slurm has no schedd tag; the read side explicitly tolerates the empty
    // tag, so this is the one namespace field that is legitimately empty.
    check(record->job.clusterTag.empty(),
          "a Slurm row must not invent a scheduler tag");
    // The ES document carries job_to_json(job) as job_info; assert the wire
    // fields the queries filter on, not only the in-memory record.
    const auto wire = job_to_json(record->job);
    check(wire.value("clusterName", std::string{}) == "slurm-fixture",
          "the ES job_info.clusterName must be non-empty and match the record");
    check(wire.value("JobNativeID", std::string{}) == "871757",
          "the ES job_info.JobNativeID must be the native job id");
    check(wire["sub_attr"].value("user", std::string{}) == "zhuyf",
          "the ES job_info.sub_attr.user must be the query-contract user");
    check(wire["sub_attr"].value("acct_group", std::string{}) == "higgsgpu",
          "the ES job_info.sub_attr.acct_group must be the account group");
    check(!record->index_key.empty(),
          "a typed slurm create must get a canonical identity index");
    const auto identity =
        canonicalize(NativeSelector{"slurm", "slurm-fixture", "", "871757", ""});
    check(identity && record->index_key == identity->index_key(),
          "the derived namespace must be the one a native selector matches");

    // The cluster name is the identity contract: a create whose member does
    // not expose it must fail closed, not persist an invisible row.
    const nlohmann::json incomplete_request = {
        {"type", "job.slurm"},
        {"JobPIDs", {999992}},
        {"Lens", {"cpumem_collector"}},
        {"sub_attr", {{"job_id", 871758}, {"step_id", 0}}},
    };
    Job incomplete;
    joblens::rpc::parseJobRequest(incomplete_request, incomplete, registry);
    const auto incomplete_selector =
        joblens::rpc::legacy_add_selector(incomplete, registry);
    const auto refused = registry.addOrUpdateManualJob(
        incomplete, incomplete_request, incomplete_selector);
    check(refused.value("status", "") == "error" &&
              refused.value("code", "") == "incomplete_identity",
          "a typed create without a derivable cluster namespace must fail closed: " +
              refused.dump());
    check(registry.jobRecords().size() == 1,
          "the refused incomplete create must persist nothing");

    check(registry.deinit(), "manual slurm namespace: deinit must succeed");
    pass_case("SLURM-NAMESPACE",
              "a manual slurm create derives the cluster name and the other query "
              "fields from the member environment, and rejects an incomplete identity");
}

void restored_slurm_record_completes_facts(const std::string& base, bool heartbeat,
                                           StoreFaultMode fault = StoreFaultMode::FailBeforeWrite)
{
    const auto dir = fresh_dir(base, heartbeat ? "slurm-refresh-facts" :
        fault == StoreFaultMode::FailAfterWrite ? "slurm-upsert-after-write" : "slurm-upsert-facts");
    const auto proc = std::filesystem::path(dir) / "proc";
    const auto cgroup = std::filesystem::path(dir) / "cgroup";
    const std::string scope = "/slurm/job_7342/step_0";
    const auto boot = read_boot_id();
    const ProcessIdentity member{93212, 5212, boot};
    const ProcessIdentity manager{93211, 5211, boot};
    const auto write = [](const auto& path, const std::string& text) {
        std::filesystem::create_directories(path.parent_path());
        std::ofstream stream(path, std::ios::binary);
        stream << text;
        check(stream.good(), "slurm repair: cannot write fixture " + path.string());
    };
    const auto write_member = [&](uint64_t ticks) {
        const auto stat = [](pid_t pid, pid_t parent, uint64_t start) {
            std::string line = std::to_string(pid) + " (slurm-test) S " + std::to_string(parent);
            for (int field = 5; field < 22; ++field) line += " 0";
            return line + " " + std::to_string(start) + "\n";
        };
        write(proc / "93211/stat", stat(manager.pid, 1, manager.start_ticks));
        write(proc / "93212/stat", stat(member.pid, manager.pid, ticks));
    };
    check(member.complete(), "slurm repair: need the current boot identity");
    write(proc / "sys/kernel/random/boot_id", boot + "\n");
    write_member(member.start_ticks);

    const std::string db = dir + "/db";
    constexpr uint64_t id = 51;
    {
        // Persist the pre-fix state through JobStore; current registration must
        // not be used to manufacture an invalid new row for the test.
        JobStore store({db, {}});
        JobRecord old;
        old.job.JobID = id;
        old.job.JobNativeID = "7342";
        old.job.jobtype = JobType::Job;
        old.job.subtype = JobSubType::Slurm;
        old.job.subtype_name = "slurm";
        SlurmJobAttr facts;
        facts.job_id = 7342;
        facts.step_id = 0;
        facts.user = "original-user";
        facts.unix_gid = 0;
        old.job.sub_attr = facts;
        old.job.execution.pid_identities = {member};
        old.selection.manual = std::vector<std::string>{"cpumem_collector"};
        old.revision = 4;
        JobStore::WriteOp op;
        op.job_id = id;
        op.record = old;
        std::vector<uint64_t> touched;
        std::string error;
        check(store.commit({op}, true, touched, "pre-fix Slurm record", error),
              "slurm repair: could not persist pre-fix record: " + error);
    }

    JobRegistryOptions options;
    options.db_path = db;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    options.test_static_registry = !heartbeat;
    options.test_heartbeat = heartbeat;
    options.test_process_probe = make_proc_liveness_probe(proc.string(), boot);
    const auto key = canonicalize(NativeSelector{"slurm", "repair-cluster", "", "7342", ""});
    check(key.has_value(), "slurm repair: fixture must have a canonical key");
    {
        JobRegistry registry(options);
        registry.setCollectorValidator(nullptr);
        const auto old = registry.jobRecord(id);
        check(old && old->revision == 4 && old->index_key.empty() && old->job.clusterName.empty(),
              "slurm repair: old row must restore without a namespace");

        auto* adapter = const_cast<ISchedulerAdapter*>(registry.adapterNamed("slurm"));
        auto* watcher = adapter ? dynamic_cast<SlurmJobWatcher*>(&adapter->source()) : nullptr;
        check(watcher != nullptr, "slurm repair: Slurm adapter must work without discovery");
        watcher->set_discovery_environment({proc.string(), cgroup.string(), {}, true});
        write(proc / "93211/cmdline", "slurmstepd");
        write(proc / "93211/cgroup", "0::" + scope + "\n");
        write(proc / "93212/cgroup", "0::" + scope + "\n");
        write(cgroup / scope.substr(1) / "cgroup.procs", "93211\n93212\n");
        std::string env;
        for (const char* entry : {"SLURM_JOB_ID=7342", "SLURM_STEP_ID=0",
                                  "SLURM_CLUSTER_NAME=repair-cluster", "SLURM_JOB_USER=observed-user",
                                  "SLURM_JOB_NAME=training", "SLURM_JOB_PARTITION=gpu",
                                  "SLURM_JOB_ACCOUNT=research", "SLURM_JOB_GID=1001"}) {
            env += entry;
            env.push_back('\0');
        }
        write(proc / "93212/environ", env);

        nlohmann::json request = {
            {"type", "job.slurm"}, {"JobID", 7342}, {"JobPIDs", {member.pid}},
            {"sub_attr", {{"job_id", 7342}, {"step_id", 0}}},
            {"Lens", {"new_io_usage_collector"}},
        };
        const auto upsert = [&] {
            Job job;
            joblens::rpc::parseJobRequest(request, job, registry);
            return registry.addOrUpdateManualJob(
                job, request, joblens::rpc::legacy_add_selector(job, registry));
        };
        if (!heartbeat) {
            // Same numeric PID and job number, different process generation.
            // An explicit namespace claim must not rebind the restored row.
            write_member(member.start_ticks + 1);
            request["clusterName"] = "repair-cluster";
            const auto refused = upsert();
            check(refused.value("code", "") == "namespace_conflict" &&
                      registry.jobRecord(id)->revision == 4 && !registry.jobRecordByKey(*key),
                  "slurm repair: a recycled member must not acquire the old identity");
            request.erase("clusterName");
            write_member(member.start_ticks);
        }
        if (heartbeat) {
            check(registry.reconcileNow(), "slurm repair: heartbeat did not run");
        } else {
            // Losing a transaction must leave both the selection and the index untouched.
            registry.injectStoreFaultForTest(fault);
            const auto failed = upsert();
            const auto unmodified = registry.jobRecord(id);
            check(failed.value("status", "") == "error" && unmodified &&
                      unmodified->revision == old->revision && unmodified->selection == old->selection &&
                      unmodified->job.clusterName.empty() && !registry.jobRecordByKey(*key),
                  "slurm repair: a failed write exposed a partial update");
            const auto result = upsert();
            check(result.value("status", "") == "success" && result.value("JobID", "") == "51",
                  "slurm repair: upsert did not keep the old JobID: " + result.dump());
        }

        const auto updated = registry.jobRecord(id);
        check(updated && updated->job.clusterName == "repair-cluster",
              heartbeat ? "slurm repair: heartbeat left the old namespace empty" :
                          "slurm repair: upsert left the old namespace empty");
        const auto& facts = std::get<SlurmJobAttr>(updated->job.sub_attr);
        check(registry.jobRecords().size() == 1 && updated->revision == 5 &&
                  facts.clusterName == "repair-cluster" && updated->job.clusterTag.empty(),
              "slurm repair: fill the same row exactly once and leave the tag empty");
        check(facts.user == "original-user" && facts.step_id == 0 && facts.unix_gid == 0 &&
                  facts.job_name == "training" && facts.partition == "gpu" &&
                  facts.acct_group == "research",
              "slurm repair: fill available attributes without changing known values or valid zeroes");
        check(facts.stepd_pid == manager.pid && facts.cgroup_path == (cgroup / scope.substr(1)).string(),
              "slurm repair: only the matching step supplies execution-scope facts");
        const auto expected = heartbeat ? std::vector<std::string>{"cpumem_collector"} :
                                         std::vector<std::string>{"cpumem_collector", "new_io_usage_collector"};
        check(updated->selection.effectiveCollectors() == expected,
              "slurm repair: intent and metadata must take effect in the same revision");
        const auto indexed = registry.jobRecordByKey(*key);
        check(indexed && indexed->job.JobID == id, "slurm repair: missing in-memory index");
        if (heartbeat) {
            check(registry.reconcileNow(), "slurm repair: repeated heartbeat did not run");
        } else {
            check(upsert().value("duplicate_observation", false), "slurm repair: repeat must be a no-op");
        }
        check(registry.jobRecord(id)->revision == 5, "slurm repair: repeat advanced the revision");
        check(registry.deinit(), "slurm repair: shutdown failed");
    }

    options.test_static_registry = true;
    options.test_heartbeat = false;
    JobRegistry reopened(options);
    const auto durable = JobRegistryNamespaceTestAccess::durableByIdentity(reopened, *key);
    check(durable && durable->job.JobID == id && durable->revision == 5 &&
              durable->job.clusterName == "repair-cluster",
          "slurm repair: record and identity index must survive restart together");
    check(reopened.deinit(), "slurm repair: reopened registry failed to close");
    pass_case(heartbeat ? "SLURM-REFRESH-FACTS" : "SLURM-UPSERT-FACTS",
              "complete a restored record without replacing its identity or known facts");
}

void condor_upsert_completes_schedd(const std::string& base)
{
    const auto root = std::filesystem::path(fresh_dir(base, "condor-schedd-fill"));
    const auto proc = root / "proc";
    const auto boot = read_boot_id();
    const ProcessIdentity starter{93301, 5301, boot};
    const ProcessIdentity member{93302, 5302, boot};
    const auto write = [](const auto& path, const std::string& bytes) {
        std::filesystem::create_directories(path.parent_path());
        std::ofstream stream(path, std::ios::binary);
        stream << bytes;
        check(stream.good(), "condor repair: could not write fixture " + path.string());
    };
    const auto stat = [](const ProcessIdentity& process, pid_t parent) {
        std::string line = std::to_string(process.pid) + " (condor-test) S " + std::to_string(parent);
        for (int field = 5; field < 22; ++field) line += " 0";
        return line + " " + std::to_string(process.start_ticks) + "\n";
    };
    write(proc / "sys/kernel/random/boot_id", boot + "\n");
    write(proc / "93301/stat", stat(starter, 1));
    write(proc / "93302/stat", stat(member, starter.pid));
    write(proc / "93301/cmdline", "condor_starter");
    const auto ad = root / "fixture.ad";
    write(ad, "GlobalJobId = \"scheduler@submit.example#7343.0#101\"\n"
              "Owner = \"fixture-user\"\nAcctGroup = \"research.queue\"\n"
              "PrimaryUnixGroup = \"research\"\n");
    write(proc / "93301/environ", "_CONDOR_JOB_AD=" + ad.string() + '\0');
    const auto group = root / "cgroup/slot1";
    write(proc / "93301/cgroup", "0::/slot1\n");
    write(proc / "93302/cgroup", "0::/slot1\n");
    write(group / "cgroup.procs", "93301\n93302\n");

    JobRegistryOptions options;
    options.db_path = (root / "db").string();
    options.test_static_registry = true;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    options.test_process_probe = make_proc_liveness_probe(proc.string(), boot);
    const auto before_key = canonicalize(NativeSelector{"condor", "fixture-pool", "", "7343.0", ""});
    const auto after_key = canonicalize(NativeSelector{"condor", "fixture-pool", "scheduler@submit.example", "7343.0", ""});
    check(before_key && after_key, "condor repair: fixture identities must be valid");
    uint64_t id = 0;
    {
        JobRegistry registry(options);
        registry.setCollectorValidator(nullptr);
        Job initial = discovered_job(NativeSelector{"condor", "fixture-pool", "", "7343.0", ""},
                                     starter, {member}, true);
        initial.CollectorNames = {"cpumem_collector"};
        check(registry.addJob(initial), "condor repair: could not register pool-only row");
        const auto before = registry.jobRecordByKey(*before_key);
        check(before.has_value(), "condor repair: pool-only key must be indexed");
        id = before->job.JobID;

        auto* adapter = const_cast<ISchedulerAdapter*>(registry.adapterNamed("condor"));
        auto* watcher = adapter ? dynamic_cast<CondorJobWatcher*>(&adapter->source()) : nullptr;
        check(watcher != nullptr, "condor repair: missing adapter");
        watcher->set_discovery_environment({proc.string(), (root / "cgroup").string(), "fixture-pool"});
        const nlohmann::json request = {
            {"type", "job.condor"}, {"clusterName", "fixture-pool"},
            {"JobPIDs", {member.pid}}, {"sub_attr", {{"cluster_id", 7343}, {"proc_id", 0}}},
            {"Lens", {"new_io_usage_collector"}},
        };
        Job job;
        joblens::rpc::parseJobRequest(request, job, registry);
        const auto accepted = registry.addOrUpdateManualJob(
            job, request, joblens::rpc::legacy_add_selector(job, registry));
        const auto after = registry.jobRecordByKey(*after_key);
        check(accepted.value("status", "") == "success" && after && after->job.JobID == id &&
                  !registry.jobRecordByKey(*before_key) && after->revision == before->revision + 1,
              "condor repair: a verified schedd must replace the pool-only key in place");
        const auto& attr = std::get<CondorJobAttr>(after->job.sub_attr);
        check(after->job.clusterTag == "scheduler@submit.example" && attr.proc_id == 0 &&
                  attr.owner == "fixture-user" && attr.job_ad_path == ad.string() &&
                  attr.acct_group == "research.queue" && attr.unix_group == "research",
              "condor repair: preserve proc 0 and publish the job ad facts");
        check(registry.deinit(), "condor repair: could not checkpoint");
    }
    JobRegistry reopened(options);
    const auto durable = JobRegistryNamespaceTestAccess::durableByIdentity(reopened, *after_key);
    check(durable && durable->job.JobID == id &&
              !JobRegistryNamespaceTestAccess::durableByIdentity(reopened, *before_key),
          "condor repair: old key must stay released after restart");
    check(reopened.deinit(), "condor repair: could not close reopened registry");
    pass_case("CONDOR-UPSERT-FACTS", "complete the schedd from a matching ad and replace the old index key");
}

// An explicit caller JobID is a primary key the allocator does not know about:
// its answer must never reuse that number. The record keeps its own row, the
// allocator skips the id and continues right after it.
void explicit_job_id_is_never_reissued(const std::string& base)
{
    JobRegistryOptions options;
    options.db_path = fresh_dir(base, "explicit-id-vs-allocator");
    options.test_static_registry = true;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    JobRegistry registry(options);
    registry.setCollectorValidator(nullptr);

    Job pinned = make_common_job();
    pinned.JobID = 3;
    pinned.CollectorNames = {"pinned_collector"};
    check(registry.addJob(pinned), "an explicit JobID create must succeed");

    for (int i = 0; i < 3; ++i) {
        Job job = make_common_job();
        check(registry.addJob(job), "an allocated create must skip the explicit id");
    }

    const auto records = registry.jobRecords();
    std::set<uint64_t> ids;
    for (const auto& record : records) ids.insert(record.job.JobID);
    check(records.size() == 4, "one explicit plus three allocated records must coexist");
    check(ids == std::set<uint64_t>({1, 2, 3, 4}),
          "the allocator must issue 1 and 2, skip the explicit 3 and continue at 4");
    const auto pinned_record = registry.jobRecord(3);
    check(pinned_record && pinned_record->selection.manual &&
              pinned_record->selection.manual->front() == "pinned_collector",
          "the explicit record must keep its row and selection");

    Job after = make_common_job();
    check(registry.addJob(after), "a later allocation must still succeed");
    check(registry.jobRecords().size() == 5, "the allocator must continue after the skip");
    check(registry.deinit(), "explicit id: the registry must shut down cleanly");
    pass_case("EXPLICIT-ID",
              "an explicit JobID keeps its row and is never reissued by the allocator");
}

// Two schedulers allocate their native job numbers independently, so a Condor
// cluster 2 and a Slurm job 2 are different jobs. The legacy v1 trigger passes
// the native number as the internal JobID; the internal id is a primary key, so
// that collision used to answer duplicate_job_id / HTTP 500. A fresh internal
// id is the only answer that keeps both scheduler jobs addressable.
void explicit_job_id_collision_across_schedulers_allocates(const std::string& base)
{
    JobRegistryOptions options;
    options.db_path = fresh_dir(base, "cross-scheduler-id-collision");
    options.test_static_registry = true;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    JobRegistry registry(options);
    registry.setCollectorValidator(nullptr);

    Job condor = make_common_job();
    condor.subtype = JobSubType::Condor;
    condor.subtype_name = "condor";
    condor.JobNativeID = "2.0";
    condor.JobID = 2;
    CondorJobAttr condor_attr;
    condor_attr.cluster_id = 2;
    condor_attr.proc_id = 0;
    condor_attr.collector_host = "collector.example";
    condor_attr.scheduler_name = "schedd.example";
    condor.sub_attr = condor_attr;
    check(registry.addJob(condor), "the first scheduler's explicit JobID 2 must be accepted");

    Job slurm = make_common_job();
    slurm.subtype = JobSubType::Slurm;
    slurm.subtype_name = "slurm";
    slurm.JobNativeID = "2";
    slurm.JobID = 2;  // the same native number, a different scheduler namespace
    SlurmJobAttr slurm_attr;
    slurm_attr.job_id = 2;
    slurm_attr.step_id = 1;
    slurm_attr.clusterName = "slurm-cluster";
    slurm.sub_attr = slurm_attr;
    check(registry.addJob(slurm), "a second scheduler job with the same native number must be accepted");

    const auto records = registry.jobRecords();
    check(records.size() == 2, "both scheduler jobs must coexist, got " +
                                   std::to_string(records.size()));
    uint64_t slurm_id = 0;
    for (const auto& record : records) {
        if (record.job.subtype != JobSubType::Slurm) continue;
        slurm_id = record.job.JobID;
        const auto& attr = std::get<SlurmJobAttr>(record.job.sub_attr);
        check(attr.job_id == 2, "the Slurm row must keep its native job number");
        check(attr.step_id == 1, "the Slurm row must keep its step identity");
    }
    check(slurm_id != 0, "the Slurm job must have been registered");
    check(slurm_id != 2, "the colliding explicit id must not overwrite the other scheduler row");
    const auto condor_record = registry.jobRecord(2);
    check(condor_record && condor_record->job.subtype == JobSubType::Condor,
          "JobID 2 must still belong to the first scheduler job");

    check(registry.deinit(), "cross-scheduler id collision: the registry must shut down cleanly");
    pass_case("CROSS-SCHEDULER-ID",
              "a native-number collision across schedulers allocates a fresh internal id");
}

void common_duplicate_put_reports_structured_conflict(const std::string& base)
{
    JobRegistryOptions options;
    options.db_path = fresh_dir(base, "common-dup-put");
    options.test_static_registry = true;
    options.enable_pid_tracker = false;
    options.register_rpc = false;
    JobRegistry registry(options);
    registry.setCollectorValidator(nullptr);

    // A Common job has no typed scheduler identity: the explicit JobID is the
    // only handle the caller owns, and the duplicate screen cannot resolve a
    // Common row (by design — Common has no identity fields to match).
    Job request = make_common_job();
    request.JobID = 9;
    request.CollectorNames = {"cpumem_collector"};
    const auto created = registry.addOrUpdateManualJob(
        request, nlohmann::json::object(), std::nullopt, /*create_only=*/true);
    check(created.value("status", "") == "success",
          "the strict create of an explicit-id Common job must succeed: " +
              created.dump());

    // Same body as an upsert: the request routes to CREATE and collides on the
    // explicit id. The answer must be a structured already_exists conflict the
    // trigger can map to 409 — never a codeless error that surfaces as 503
    // core_error (JL-05).
    const auto upsert = registry.addOrUpdateManualJob(
        request, nlohmann::json::object(), std::nullopt, /*create_only=*/false);
    check(upsert.value("status", "") == "error",
          "the duplicate Common upsert must fail");
    check(upsert.value("code", "") == "already_exists",
          "the duplicate Common upsert must carry a structured conflict code, got: " +
              upsert.dump());
    check(upsert.value("JobID", "") == "9",
          "the conflict must name the instance it collided with: " + upsert.dump());
    check(registry.jobRecords().size() == 1,
          "the duplicate upsert must not create a second row");

    check(registry.deinit(), "common dup put: the registry must shut down cleanly");
    pass_case("COMMON-DUP-PUT",
              "a Common explicit-id duplicate upsert answers already_exists, not a "
              "codeless core error");
}

void run(const std::string& base)
{
    // One configuration file for the whole binary (Config::instance keeps the
    // first path): the first cases run with no discovery types, the automatic
    // selection cases get their own registry instances but read the same file.
    const auto rules_root = std::filesystem::path(base) / "rules";
    std::filesystem::create_directories(base);
    std::filesystem::create_directories(rules_root / "condor_jobs");
    std::filesystem::create_directories(rules_root / "condor_accept_only");
    {
        std::ofstream accept(rules_root / "condor_accept_only" / "condor_job_accept.lua");
        accept << "local rule = {}\n"
                  "rule.name = \"accept_cpumem\"\n"
                  "rule.description = \"always accept and collect cpumem\"\n"
                  "rule.priority = 10\n"
                  "function rule.condition(job)\n"
                  "    return true, \"cpumem_collector\"\n"
                  "end\n"
                  "return rule\n";
        std::ofstream accept_shared(rules_root / "condor_jobs" / "condor_job_accept.lua");
        accept_shared << "local rule = {}\n"
                         "rule.name = \"accept_cpumem\"\n"
                         "rule.description = \"always accept and collect cpumem\"\n"
                         "rule.priority = 10\n"
                         "function rule.condition(job)\n"
                         "    return true, \"cpumem_collector\"\n"
                         "end\n"
                         "return rule\n";
        std::ofstream reject(rules_root / "condor_jobs" / "condor_job_reject.lua");
        reject << "local rule = {}\n"
                  "rule.name = \"reject_everything\"\n"
                  "rule.description = \"never accepts: later rules may still win\"\n"
                  "rule.priority = 5\n"
                  "function rule.condition(job)\n"
                  "    return false\n"
                  "end\n"
                  "return rule\n";
    }
    // Contract fixtures: one directory per engine-level behaviour.
    {
        std::filesystem::create_directories(rules_root / "condor_contract_boolonly");
        std::ofstream boolonly(rules_root / "condor_contract_boolonly" / "condor_job_bare.lua");
        boolonly << "local rule = {}\n"
                   "rule.name = \"accept_bare\"\n"
                   "rule.priority = 10\n"
                   "function rule.condition(job)\n"
                   "    return true\n"
                   "end\n"
                   "return rule\n";
        std::filesystem::create_directories(rules_root / "condor_contract_table");
        std::ofstream table(rules_root / "condor_contract_table" / "condor_job_table.lua");
        table << "local rule = {}\n"
                 "rule.name = \"table_return\"\n"
                 "rule.priority = 10\n"
                 "function rule.condition(job)\n"
                 "    return {passed = true, collectors = {\"cpumem_collector\"}}\n"
                 "end\n"
                 "return rule\n";
        std::filesystem::create_directories(rules_root / "condor_contract_comma");
        std::ofstream comma(rules_root / "condor_contract_comma" / "condor_job_comma.lua");
        comma << "local rule = {}\n"
                 "rule.name = \"comma_list\"\n"
                 "rule.priority = 10\n"
                 "function rule.condition(job)\n"
                 "    return true, \" new_io_usage_collector,,cpumem_collector , \"\n"
                 "end\n"
                 "return rule\n";
        std::filesystem::create_directories(rules_root / "condor_contract_second");
        std::ofstream second(rules_root / "condor_contract_second" / "condor_job_second.lua");
        second << "local rule = {}\n"
                  "rule.name = \"bad_second\"\n"
                  "rule.priority = 10\n"
                  "function rule.condition(job)\n"
                  "    return true, 42\n"
                  "end\n"
                  "return rule\n";
        std::filesystem::create_directories(rules_root / "condor_order");
        std::ofstream decline(rules_root / "condor_order" / "condor_job_decline.lua");
        decline << "local rule = {}\n"
                   "rule.name = \"decline_high\"\n"
                   "rule.priority = 10\n"
                   "function rule.condition(job)\n"
                   "    return false\n"
                   "end\n"
                   "return rule\n";
        std::ofstream late(rules_root / "condor_order" / "condor_job_late.lua");
        late << "local rule = {}\n"
                "rule.name = \"accept_low\"\n"
                "rule.priority = 5\n"
                "function rule.condition(job)\n"
                "    return true, \"new_io_usage_collector\"\n"
                "end\n"
                "return rule\n";
        std::filesystem::create_directories(rules_root / "condor_order_both");
        std::ofstream first(rules_root / "condor_order_both" / "condor_job_first.lua");
        first << "local rule = {}\n"
                 "rule.name = \"accept_first\"\n"
                 "rule.priority = 10\n"
                 "function rule.condition(job)\n"
                 "    return true, \"new_io_usage_collector\"\n"
                 "end\n"
                 "return rule\n";
        std::ofstream also(rules_root / "condor_order_both" / "condor_job_also.lua");
        also << "local rule = {}\n"
                "rule.name = \"accept_second\"\n"
                "rule.priority = 5\n"
                "function rule.condition(job)\n"
                "    return true, \"cpumem_collector\"\n"
                "end\n"
                "return rule\n";
    }
    const auto config_path = std::filesystem::path(base) / "config.yaml";
    {
        std::ofstream config(config_path);
        config << "job_registry_config:\n"
                  "  auto_add_condorjob: true\n"
                  "  job_db_path: " << base << "/cfg.db\n"
                  << COLLECTORS_BLOCK
                  << "condor_job_watcher:\n"
                  "  auto_add_collectors: [cpumem_collector, new_io_usage_collector]\n"
                  "  use_rules: false\n"
                  "  cluster_name: htcondor01\n"
                  "  rules_dir: \"" << rules_root.string() << "/condor_jobs\"\n"
                  "  rules_prefix: condor_job_\n";
    }
    Config::instance(config_path.string());

    // Construction with an empty maintenance configuration: no watchers, but the
    // heartbeat still starts and publishes its providers.
    {
        JobRegistryOptions options;
        options.db_path = fresh_dir(base, "lifecycle-empty");
        options.enable_pid_tracker = false;
        options.register_rpc = false;
        JobRegistry registry(options);

        check(static_cast<bool>(get_status_provider()),
              "construction must publish the status provider");
        check(static_cast<bool>(get_refresh_provider()),
              "construction must publish the on-demand refresh provider");
        check(registry.storeHealth().db_running,
              "construction must leave the store running");

        // stopDiscovery is idempotent and keeps the status visible
        // while records drain (retraction belongs to finalize).
        registry.stopDiscovery();
        registry.stopDiscovery();
        check(static_cast<bool>(get_status_provider()),
              "the status provider must stay published while draining");

        check(registry.deinit(), "deinit must succeed");
        check(!registry.storeHealth().db_running, "deinit must close the store");
        check(!static_cast<bool>(get_status_provider()),
              "deinit must retract the status provider");
        check(!static_cast<bool>(get_refresh_provider()),
              "deinit must retract the refresh provider");
        check(registry.deinit(), "a second deinit must be a no-op that keeps the result");
    }
    // The providers of the previous registry are retracted by its deinit.
    check(!static_cast<bool>(get_status_provider()),
          "the previous registry must not leave providers installed");

    // A closing record is archived by deinit; the destructor does not need to.
    {
        JobRegistryOptions options;
        options.db_path = fresh_dir(base, "lifecycle-archive");
        options.enable_pid_tracker = false;
        options.register_rpc = false;
        JobRegistry registry(options);

        const auto job = make_common_job();
        check(registry.addJob(job), "legacy registration must succeed");
        const uint64_t id = registry.jobRecords().front().job.JobID;
        check(registry.removeJob(id), "remove the instance");
        check(!registry.jobRecord(id).has_value(),
              "removal without subscribers archives immediately");

        check(registry.deinit(), "deinit after removal must succeed");
    }

    // Automatic selection: with auto_add armed, every created
    // instance receives the configured collectors; a manual override still
    // wins; rule evaluation is covered by the policy object below.
    {
        JobRegistryOptions options;
        options.db_path = fresh_dir(base, "lifecycle-autopolicy");
        options.enable_pid_tracker = false;
        options.register_rpc = false;
        JobRegistry registry(options);

        NativeSelector selector;
        selector.adapter = "condor";
        selector.clusterName = "htcondor01";
        selector.job_native_id = "700.0";
        ProcessIdentity manager;
        manager.boot_id = "boot";
        manager.pid = 4242;
        manager.start_ticks = 900000;
        Job observation = discovered_job(selector, manager,
                                         {ProcessIdentity{4242, 900000, "boot"}}, true);
        observation.subtype = JobSubType::Condor;

        const auto created = registry.upsertObservedJob(observation);
        check(created.ok && created.disposition == UpsertDisposition::Created,
              "auto policy: the instance must be created");
        const auto binding = registry.selectionRecord(created.job_id);
        check(binding.mode() == CollectionMode::Auto,
              "auto policy: the selection must be automatic");
        check(binding.automatic.has_value() && binding.automatic->size() == 2 &&
                  binding.automatic->front() == "cpumem_collector",
              "auto policy: defaults mode must add every configured collector");
        check(binding.effectiveCollectors() == *binding.automatic,
              "auto policy: without a manual override the defaults are effective");
        check(binding.automatic_source == "defaults",
              "auto policy: the revision must identify the defaults source");
        check(registry.selectionRecord(created.job_id).effectiveCollectors().size() == 2,
              "auto policy: the derived snapshot must follow the selection");
        check(registry.jobRecord(created.job_id)->job.CollectorNames.empty(),
              "the record image must not carry the dispatch list");

        // A manual override keeps winning over the automatic decision.
                registry.setCollectorValidator([](const std::string& name) {
            return name == "cpumem_collector" || name == "new_io_usage_collector";
        });
        CollectionRequest stop;
        stop.targets = {created.job_id};
        stop.collectors = std::vector<std::string>{};
        check(registry.setCollectors(stop).ok, "auto policy: manual stop must be accepted");
        const auto second = registry.upsertObservedJob(observation);
        check(second.ok, "auto policy: a repeated observation must succeed");
        const auto after = registry.selectionRecord(created.job_id);
        check(after.mode() == CollectionMode::Manual && after.manual.has_value() &&
                  after.manual->empty(),
              "auto policy: the manual override must survive re-registration");
        check(registry.deinit(), "auto policy: deinit after defaults");
    }

    // An observation whose execution manager is not verified yet must be
    // inventoried but never auto-collected. Completing the manager later is
    // the first complete registration and triggers the selection then.
    {
        JobRegistryOptions options;
        options.db_path = fresh_dir(base, "lifecycle-incomplete-manager");
        options.enable_pid_tracker = false;
        options.register_rpc = false;
        JobRegistry registry(options);

        NativeSelector selector;
        selector.adapter = "condor";
        selector.clusterName = "htcondor01";
        selector.job_native_id = "710.0";
        ProcessIdentity manager;
        manager.boot_id = "boot";
        manager.pid = 4343;
        manager.start_ticks = 0;  // unknown: not verified
        Job observation = discovered_job(selector, manager,
                                         {ProcessIdentity{4343, 0, "boot"}}, true);
        observation.subtype = JobSubType::Condor;

        const auto created = registry.upsertObservedJob(observation);
        check(created.ok && created.disposition == UpsertDisposition::Created,
              "incomplete manager: the instance must still be inventoried");
        check(!registry.selectionRecord(created.job_id).automatic.has_value() &&
                  registry.selectionRecord(created.job_id).effectiveCollectors().empty(),
              "incomplete manager: an unverified execution must not be auto-collected");
        check(registry.findJob(created.job_id)->CollectorNames.empty(),
              "incomplete manager: no collector may reach the derived snapshot");

        // The observation that completes the manager selects automatically.
        auto completed = observation;
        completed.execution.manager.start_ticks = 910000;
        completed.execution.pid_identities.front().start_ticks = 910000;
        const auto updated = registry.upsertObservedJob(completed);
        check(updated.ok && updated.disposition == UpsertDisposition::Updated,
              "incomplete manager: the completing observation must update the record");
        const auto binding = registry.selectionRecord(created.job_id);
        check(binding.automatic.has_value() && binding.effectiveCollectors().size() == 2,
              "incomplete manager: the completed manager must trigger the "
              "automatic selection");
        check(registry.selectionRecord(created.job_id).effectiveCollectors().size() == 2,
              "incomplete manager: the derived snapshot must follow the late selection");

        check(registry.deinit(), "incomplete manager: deinit");
    }

    // The policy object itself: defaults add the list verbatim, rules decide
    // per job and an error keeps the previous decision. The walk is
    // first-accept-wins: the highest-priority accepting rule selects, a
    // rejecting rule only declines and never vetoes a later accept. A rule
    // that accepts without naming collectors falls back to the configured
    // defaults; with no defaults the decision is refused as an error.
    {
        const Job job = make_common_job();

        auto defaults = AutoCollectorPolicy::defaults({"cpumem_collector"});
        std::string revision;
        std::string error;
        const auto selected = defaults.select(job, revision, error);
        check(error.empty() && revision == "defaults" && selected.accepted &&
                  selected.collectors.size() == 1 &&
                  selected.collectors.front() == "cpumem_collector",
              "auto policy: defaults must return the configured list verbatim");

        auto rules = AutoCollectorPolicy::rules(
            (rules_root / "condor_accept_only").string(), "condor_job_");
        const auto accepted = rules.select(job, revision, error);
        check(error.empty(), "auto policy: rule evaluation must not fail: " + error);
        check(revision.rfind("rules:", 0) == 0,
              "auto policy: the rules revision must identify the source");
        check(accepted.accepted && accepted.collectors.size() == 1 &&
                  accepted.collectors.front() == "cpumem_collector",
              "auto policy: an accepting rule must select its collectors");

        // The shared dir accepts with a high-priority rule and declines with
        // a lower-priority one: the accepting rule wins, its list is the
        // selection and the declining rule cannot veto it.
        auto mixed = AutoCollectorPolicy::rules(
            (rules_root / "condor_jobs").string(), "condor_job_");
        const auto mixed_selected = mixed.select(job, revision, error);
        check(error.empty() && mixed_selected.accepted &&
                  mixed_selected.collectors.size() == 1 &&
                  mixed_selected.collectors.front() == "cpumem_collector",
              "auto policy: a declining rule must not veto the accepting rule");

        // A high-priority decline followed by a low-priority accept: the walk
        // continues past the decline and the accept selects.
        auto ordered = AutoCollectorPolicy::rules(
            (rules_root / "condor_order").string(), "condor_job_");
        const auto late = ordered.select(job, revision, error);
        check(error.empty() && late.accepted && late.collectors.size() == 1 &&
                  late.collectors.front() == "new_io_usage_collector",
              "auto policy: the walk must continue past a declining rule");

        // Two accepting rules: only the higher-priority one selects.
        auto both = AutoCollectorPolicy::rules(
            (rules_root / "condor_order_both").string(), "condor_job_");
        const auto first_win = both.select(job, revision, error);
        check(error.empty() && first_win.accepted && first_win.collectors.size() == 1 &&
                  first_win.collectors.front() == "new_io_usage_collector",
              "auto policy: the first accepting rule must win exclusively");

        // The collector string is a comma-separated list: trimmed, empty
        // tokens dropped.
        auto comma = AutoCollectorPolicy::rules(
            (rules_root / "condor_contract_comma").string(), "condor_job_");
        const auto list = comma.select(job, revision, error);
        check(error.empty() && list.accepted && list.collectors.size() == 2 &&
                  ((list.collectors[0] == "cpumem_collector" &&
                    list.collectors[1] == "new_io_usage_collector") ||
                   (list.collectors[0] == "new_io_usage_collector" &&
                    list.collectors[1] == "cpumem_collector")),
              "auto policy: the collector string must split on commas");

        // A rule that accepts without naming collectors: the configured
        // defaults become the selection.
        auto bare = AutoCollectorPolicy::rules(
            (rules_root / "condor_contract_boolonly").string(), "condor_job_",
            {"cpumem_collector", "new_io_usage_collector"});
        const auto fallback = bare.select(job, revision, error);
        check(error.empty() && fallback.accepted && fallback.collectors.size() == 2,
              "auto policy: a bare accept must fall back to the configured defaults");

        // The same bare accept without configured defaults: the decision is
        // refused as an error, not silently turned into a reject.
        auto bare_no_defaults = AutoCollectorPolicy::rules(
            (rules_root / "condor_contract_boolonly").string(), "condor_job_");
        const auto refused = bare_no_defaults.select(job, revision, error);
        check(!error.empty() && !refused.accepted && refused.collectors.empty(),
              "auto policy: a bare accept without defaults must be refused");
        error.clear();

        // Contract violations are errors, not verdicts: the table format is
        // gone, and a non-string second return rejects the evaluation.
        auto table = AutoCollectorPolicy::rules(
            (rules_root / "condor_contract_table").string(), "condor_job_");
        const auto table_selected = table.select(job, revision, error);
        check(!error.empty() && !table_selected.accepted && table_selected.collectors.empty(),
              "auto policy: a table return must be an evaluation error");
        error.clear();
        auto bad_second = AutoCollectorPolicy::rules(
            (rules_root / "condor_contract_second").string(), "condor_job_");
        const auto bad_second_selected = bad_second.select(job, revision, error);
        check(!error.empty() && !bad_second_selected.accepted &&
                  bad_second_selected.collectors.empty(),
              "auto policy: a non-string second return must be an evaluation error");
        error.clear();

        auto broken = AutoCollectorPolicy::rules(
            (rules_root / "does-not-exist").string(), "nope_");
        const auto none = broken.select(job, revision, error);
        check(!none.accepted && none.collectors.empty(),
              "auto policy: a rules policy with no rules selects nothing");

        // Startup load: only files whose basename starts with the adapter name
        // belong to that engine, and load() does the work now instead of
        // deferring it to the first select().
        std::filesystem::create_directories(rules_root / "prefix_split");
        {
            std::ofstream condor_rule(rules_root / "prefix_split" / "condor_accept.lua");
            condor_rule << "local rule = {}\n"
                           "rule.name = \"condor_accept\"\n"
                           "rule.priority = 10\n"
                           "function rule.condition(job)\n"
                           "    return true, \"cpumem_collector\"\n"
                           "end\n"
                           "return rule\n";
            std::ofstream slurm_rule(rules_root / "prefix_split" / "slurm_accept.lua");
            slurm_rule << "local rule = {}\n"
                          "rule.name = \"slurm_accept\"\n"
                          "rule.priority = 10\n"
                          "function rule.condition(job)\n"
                          "    return true, \"new_io_usage_collector\"\n"
                          "end\n"
                          "return rule\n";
        }
        auto split = AutoCollectorPolicy::rules(
            (rules_root / "prefix_split").string(), "condor");
        std::string load_error;
        check(split.load(load_error) == 1 && load_error.empty(),
              "auto policy: startup load must count only files matching the adapter prefix");
        const auto split_selected = split.select(job, revision, error);
        check(error.empty() && split_selected.accepted &&
                  split_selected.collectors.size() == 1 &&
                  split_selected.collectors.front() == "cpumem_collector",
              "auto policy: a foreign prefix must not feed this engine");

        auto empty = AutoCollectorPolicy::rules(
            (rules_root / "empty_rules").string(), "condor");
        check(empty.load(load_error) == 0 && load_error.empty(),
              "auto policy: an empty rules directory loads zero rules without error");
        const auto empty_selected = empty.select(job, revision, error);
        check(error.empty() && !empty_selected.accepted,
              "auto policy: zero rules means no rule accepts (no error)");
    }

    // /facts durable but the initial intent write failed. The result
    // must say the decision is not committed (not "ok = everything worked"),
    // the instance must stay inventoried with no binding, and a repeated
    // registration (the record-driven repair) must converge.
    {
        JobRegistryOptions options;
        options.db_path = fresh_dir(base, "lifecycle-intent-failure");
        options.enable_pid_tracker = false;
        options.register_rpc = false;
        JobRegistry registry(options);

        NativeSelector selector;
        selector.adapter = "condor";
        selector.clusterName = "htcondor01";
        selector.job_native_id = "720.0";
        ProcessIdentity manager;
        manager.boot_id = "boot";
        manager.pid = 4545;
        manager.start_ticks = 920000;
        Job job = discovered_job(selector, manager, {ProcessIdentity{4545, 920000, "boot"}},
                                 true);
        job.subtype = JobSubType::Condor;

        // Facts write succeeds, the following intent transaction fails.
        registry.injectStoreFaultForTest(StoreFaultMode::FailBeforeWrite, /*skip=*/1);
        const auto failed = registry.upsertObservedJob(job);
        check(failed.ok, "the facts must stay durable when only the intent write fails");
        check(failed.intent_committed.has_value() && *failed.intent_committed == false,
              "a failed initial intent must be reported as not committed");
        check(failed.code == RegistrationError::InitialIntentWriteFailed,
              "the typed code must identify the intent failure, got " +
                  std::string(to_string(failed.code)));
        check(failed.retry_registration() == false,
              "an intent failure is repaired by record state, never by re-reading metadata");
        {
            const auto binding = registry.selectionRecord(failed.job_id);
            check(!binding.automatic.has_value(),
                  "a failed intent must leave the automatic decision unrecorded");
            check(registry.jobRecord(failed.job_id).has_value(),
                  "the instance must stay inventoried");
        }

        registry.clearStoreFaultsForTest();
        const auto repaired = registry.upsertObservedJob(job);
        check(repaired.ok, "the repeated registration must succeed");
        check(repaired.job_id == failed.job_id,
              "the repair must converge on the same instance");
        check(repaired.intent_committed.has_value() && *repaired.intent_committed,
              "the repeated registration must commit the initial decision");
        check(registry.selectionRecord(failed.job_id).automatic.has_value(),
              "the repaired automatic decision must be durable");
        registry.deinit();
    }

    // production entry: the event path and a maintenance pass must repair
    // a missing initial decision, not only the single-upsert entry.
    {
        JobRegistryOptions options;
        options.db_path = fresh_dir(base, "lifecycle-intent-repair");
        options.enable_pid_tracker = false;
        options.register_rpc = false;
        JobRegistry registry(options);

        NativeSelector selector;
        selector.adapter = "condor";
        selector.clusterName = "htcondor01";
        selector.job_native_id = "730.0";
        ProcessIdentity manager;
        manager.boot_id = "boot";
        manager.pid = 4646;
        manager.start_ticks = 930000;
        Job job = discovered_job(selector, manager, {ProcessIdentity{4646, 930000, "boot"}},
                                 true);
        job.subtype = JobSubType::Condor;

        registry.injectStoreFaultForTest(StoreFaultMode::FailBeforeWrite, /*skip=*/1);
        const auto failed = registry.upsertObservedJob(job);
        check(failed.ok,
              "the facts must stay durable when only the intent write fails");
        check(failed.intent_committed.has_value() && !*failed.intent_committed,
              "the registration must report the missing initial decision");
        check(failed.code == RegistrationError::InitialIntentWriteFailed,
              "the registration must carry the typed intent failure");

        registry.clearStoreFaultsForTest();
        const auto repaired = registry.upsertObservedJob(job);
        check(repaired.ok, "the repeated registration must succeed");
        check(repaired.intent_committed.has_value() && *repaired.intent_committed,
              "a repeated registration must repair the initial decision");

        // Same obligation, driven by a maintenance pass with no new observation.
        Job job2 = discovered_job(selector, manager, {ProcessIdentity{4646, 930000, "boot"}},
                                  true);
        job2.JobNativeID = "731.0";
        registry.injectStoreFaultForTest(StoreFaultMode::FailBeforeWrite, /*skip=*/1);
        const auto failed2 = registry.upsertObservedJob(job2);
        check(failed2.ok && !*failed2.intent_committed,
              "the second instance must start without a decision");
        registry.clearStoreFaultsForTest();
        registry.reconcileNow();
        const auto repaired2 = registry.selectionRecord(failed2.job_id);
        check(repaired2.automatic.has_value(),
              "a maintenance pass must repair the missing initial decision");
        registry.deinit();
    }

    // Manual CRUD upsert (merge): one entry point for the manual add and
    // update routes. Identity hit → UPDATE (collectors union, metadata frozen);
    // sub_attr duplicate without identity → UPDATE by internal id (the old
    // duplicate refusal is gone); no hit → CREATE.
    {
        // --- identity route: add the same identity twice -------------------
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-upsert-identity");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);

            NativeSelector selector;
            selector.adapter = "condor";
            selector.clusterName = "htcondor01";
            selector.job_native_id = "740.0";
            ProcessIdentity manager;
            manager.boot_id = "boot";
            manager.pid = 4747;
            manager.start_ticks = 940000;
            Job observation = discovered_job(
                selector, manager, {ProcessIdentity{4747, 940000, "boot"}}, true);
            observation.subtype = JobSubType::Condor;
            observation.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(observation.sub_attr).cluster_id = 740;
            std::get<CondorJobAttr>(observation.sub_attr).proc_id = 0;

            const auto created = registry.upsertObservedJob(observation);
            check(created.ok && created.disposition == UpsertDisposition::Created,
                  "upsert: the inventoried instance must exist");

            Job manual;
            manual.jobtype = JobType::Job;
            manual.subtype = JobSubType::Condor;
            manual.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(manual.sub_attr).cluster_id = 740;
            std::get<CondorJobAttr>(manual.sub_attr).proc_id = 0;
            manual.CollectorNames = {"cpumem_collector"};

            const auto first =
                registry.addOrUpdateManualJob(manual, nlohmann::json::object(), selector);
            check(first["status"] == "success",
                  "upsert: the identity route must succeed: " + first.dump());
            check(first["JobID"] == format_job_id(created.job_id),
                  "upsert: the identity route must resolve the existing id");
            const uint64_t revision_first = first["revision"];
            {
                const auto binding = registry.selectionRecord(created.job_id);
                check(binding.mode() == CollectionMode::Manual &&
                          binding.manual.has_value() &&
                          *binding.manual == std::vector<std::string>{"cpumem_collector"},
                      "upsert: the first manual add must set the manual selection");
            }

            manual.CollectorNames = {"new_io_usage_collector"};
            const auto second =
                registry.addOrUpdateManualJob(manual, nlohmann::json::object(), selector);
            check(second["status"] == "success",
                  "upsert: the repeated identity add must succeed: " + second.dump());
            check(second["JobID"] == format_job_id(created.job_id),
                  "upsert: the repeated add must keep the same instance");
            const uint64_t revision_second = second["revision"];
            check(revision_second > revision_first,
                  "upsert: the second add must advance the record revision");
            {
                const auto binding = registry.selectionRecord(created.job_id);
                check(binding.manual.has_value() && binding.manual->size() == 2,
                      "upsert: the second add must UNION into the manual selection, "
                      "not replace it");
            }

            // Empty collectors on UPDATE are a valid no-op; both the metadata
            // snapshot and selection stay untouched.
            manual.CollectorNames.clear();
            const auto facts_only =
                registry.addOrUpdateManualJob(manual, nlohmann::json::object(), selector);
            check(facts_only["status"] == "success",
                  "upsert: an empty-collector update must stay valid: " + facts_only.dump());
            {
                const auto binding = registry.selectionRecord(created.job_id);
                check(binding.manual.has_value() && binding.manual->size() == 2,
                      "upsert: an empty re-add must not touch the selection");
            }
            registry.deinit();
        }

        // --- sub_attr route: the duplicate refusal became an update --------
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-upsert-subattr");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);

            // A Condor-typed manual row (the Common matcher matches nothing by
            // definition); no identity selector is passed, so only the typed
            // facts route the request.
            Job manual;
            manual.jobtype = JobType::Job;
            manual.subtype = JobSubType::Condor;
            manual.JobNativeID = "810.0";
            manual.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(manual.sub_attr).cluster_id = 810;
            std::get<CondorJobAttr>(manual.sub_attr).proc_id = 0;
            // The query contract requires a non-empty cluster namespace; the
            // sub_attr route is what this case exercises, not an unknown pool.
            std::get<CondorJobAttr>(manual.sub_attr).collector_host = "collector.example";
            manual.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(manual), "upsert: the manual create must succeed");
            const uint64_t created_id = registry.jobRecords().front().job.JobID;
            const uint64_t revision_before =
                registry.jobRecord(created_id)->revision;

            Job repeat = manual;
            repeat.CollectorNames = {"new_io_usage_collector"};
            const auto updated =
                registry.addOrUpdateManualJob(repeat, nlohmann::json::object(), std::nullopt);
            check(updated["status"] == "success",
                  "upsert: a sub_attr duplicate must update, not error: " + updated.dump());
            check(updated["JobID"] == format_job_id(created_id),
                  "upsert: the sub_attr route must resolve the existing id: " +
                      updated.dump());
            check(registry.jobRecords().size() == 1,
                  "upsert: the sub_attr route must not create a second record");
            const auto binding = registry.selectionRecord(created_id);
            check(binding.manual.has_value() && binding.manual->size() == 2 &&
                      (*binding.manual)[0] == "cpumem_collector",
                  "upsert: the sub_attr update must union into the manual selection");
            check(registry.jobRecord(created_id)->revision > revision_before,
                  "upsert: the sub_attr update must advance the revision");
            registry.deinit();
        }

        // --- schedd discrimination: the same native id, another scheduler --
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-upsert-schedd");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);

            // Two manual rows of one native id, one per schedd. The pool is
            // the query-contract namespace every row carries; the schedd tag
            // is what discriminates the two executions.
            const auto manual_condor = [](const char* name, const char* host) {
                Job job;
                job.jobtype = JobType::Job;
                job.subtype = JobSubType::Condor;
                job.JobNativeID = "172.0";
                job.sub_attr = CondorJobAttr{};
                std::get<CondorJobAttr>(job.sub_attr).cluster_id = 172;
                std::get<CondorJobAttr>(job.sub_attr).proc_id = 0;
                std::get<CondorJobAttr>(job.sub_attr).collector_host = "pool.example.com";
                if (name != nullptr) {
                    std::get<CondorJobAttr>(job.sub_attr).scheduler_name = name;
                    std::get<CondorJobAttr>(job.sub_attr).scheduler_host = host;
                }
                job.CollectorNames = {"cpumem_collector"};
                return job;
            };
            check(registry.addJob(manual_condor("schedd-a", "sa.example.com")),
                  "schedd: the schedd-a create must succeed");
            check(registry.addJob(manual_condor("schedd-b", "sb.example.com")),
                  "schedd: the same native id under another schedd must create, "
                  "not refuse as a sub_attr duplicate");
            check(registry.jobRecords().size() == 2,
                  "schedd: two schedds must persist two records");
            const auto row_of = [&registry](const char* schedd) {
                for (const auto& record : registry.jobRecords()) {
                    const auto* attr = std::get_if<CondorJobAttr>(&record.job.sub_attr);
                    if (attr != nullptr && attr->scheduler_name == schedd)
                        return record;
                }
                throw std::runtime_error(std::string("schedd: no row for ") + schedd);
            };
            const uint64_t id_a = row_of("schedd-a").job.JobID;
            const uint64_t id_b = row_of("schedd-b").job.JobID;
            check(std::get<CondorJobAttr>(row_of("schedd-b").job.sub_attr).scheduler_name ==
                      "schedd-b",
                  "schedd: the created row must keep the claimed scheduler attribution");

            // Same-schedd duplicate: the historical CREATE refusal stays.
            check(!registry.addJob(manual_condor("schedd-b", "sb.example.com")),
                  "schedd: a same-schedd duplicate add must stay refused");
            check(registry.jobRecords().size() == 2,
                  "schedd: the refused duplicate must persist nothing");

            // A schedd-b claim routes to schedd-b's row only; schedd-a's
            // selection is a different job's and must stay untouched.
            Job claim_b = manual_condor("schedd-b", "sb.example.com");
            claim_b.CollectorNames = {"new_io_usage_collector"};
            const auto updated_b =
                registry.addOrUpdateManualJob(claim_b, nlohmann::json::object(), std::nullopt);
            check(updated_b["status"] == "success" && updated_b["JobID"] == format_job_id(id_b),
                  "schedd: the schedd-b claim must update schedd-b's row: " +
                      updated_b.dump());
            {
                const auto binding_a = registry.selectionRecord(id_a);
                check(binding_a.manual.has_value() &&
                          *binding_a.manual == std::vector<std::string>{"cpumem_collector"},
                      "schedd: the schedd-a selection must stay untouched");
                const auto binding_b = registry.selectionRecord(id_b);
                check(binding_b.manual.has_value() && binding_b.manual->size() == 2,
                      "schedd: the schedd-b claim must union into schedd-b's selection");
            }
            Job claim_a = manual_condor("schedd-a", "sa.example.com");
            claim_a.CollectorNames = {"new_io_usage_collector"};
            const auto updated_a =
                registry.addOrUpdateManualJob(claim_a, nlohmann::json::object(), std::nullopt);
            check(updated_a["status"] == "success" && updated_a["JobID"] == format_job_id(id_a),
                  "schedd: the schedd-a claim must update schedd-a's row: " +
                      updated_a.dump());

            // A legacy request with no scheduler attribution matches both
            // rows: an ambiguity the caller must resolve, never a guess.
            Job bare = manual_condor(nullptr, nullptr);
            bare.CollectorNames = {"new_io_usage_collector"};
            const auto ambiguous =
                registry.addOrUpdateManualJob(bare, nlohmann::json::object(), std::nullopt);
            check(ambiguous["status"] == "error" &&
                      ambiguous["code"] == "ambiguous_selector",
                  "schedd: a bare native id across two schedds must be ambiguous: " +
                      ambiguous.dump());
            check(ambiguous["candidates"].size() == 2,
                  "schedd: the ambiguity must list both rows: " + ambiguous.dump());
            check(registry.jobRecords().size() == 2,
                  "schedd: the ambiguous route must create nothing");

            // An existing unknown namespace is frozen too. A later schedd
            // claim must not adopt it or change the selection as a side effect.
            Job legacy;
            legacy.jobtype = JobType::Job;
            legacy.subtype = JobSubType::Condor;
            legacy.JobNativeID = "180.0";
            legacy.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(legacy.sub_attr).cluster_id = 180;
            std::get<CondorJobAttr>(legacy.sub_attr).proc_id = 0;
            // The pool is known; the scheduler attribution is what stays
            // unknown and must not be adopted by a later claim.
            std::get<CondorJobAttr>(legacy.sub_attr).collector_host = "pool.example.com";
            legacy.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(legacy),
                  "schedd: the attribution-less legacy row must create");
            const auto legacy_row = [&registry]() {
                for (const auto& record : registry.jobRecords()) {
                    const auto* attr = std::get_if<CondorJobAttr>(&record.job.sub_attr);
                    if (attr != nullptr && attr->cluster_id == 180) return record;
                }
                throw std::runtime_error("schedd: no legacy 180.0 row");
            }();
            Job claim_legacy = legacy;
            std::get<CondorJobAttr>(claim_legacy.sub_attr).scheduler_name = "schedd-a";
            std::get<CondorJobAttr>(claim_legacy.sub_attr).scheduler_host = "sa.example.com";
            claim_legacy.CollectorNames = {"new_io_usage_collector"};
            const auto tolerated =
                registry.addOrUpdateManualJob(claim_legacy, nlohmann::json::object(), std::nullopt);
            check(tolerated["status"] == "error" &&
                      tolerated.value("code", "") == "namespace_conflict",
                  "schedd: a claim cannot adopt an unknown creation namespace: " +
                      tolerated.dump());
            const auto unchanged_legacy = registry.jobRecord(legacy_row.job.JobID);
            check(unchanged_legacy &&
                      std::get<CondorJobAttr>(unchanged_legacy->job.sub_attr).scheduler_name.empty() &&
                      registry.selectionRecord(legacy_row.job.JobID).manual ==
                          std::optional<std::vector<std::string>>(
                              std::vector<std::string>{"cpumem_collector"}) &&
                      registry.jobRecords().size() == 3,
                  "schedd: a rejected adoption must leave metadata, selection and row count unchanged");
            registry.deinit();
        }

        // --- schedd vs a resolved row with a serialization gap -------------
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-upsert-schedd-identity");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);

            // A discovered row with a resolved identity whose typed
            // scheduler_name predates serialization (the field sits outside
            // the old list): the "@schedd-a" namespace tag is the same fact's
            // durable form and must still discriminate.
            NativeSelector selector;
            selector.adapter = "condor";
            selector.clusterName = "htcondor01";
            selector.clusterTag = "schedd-a";
            selector.job_native_id = "172.0";
            ProcessIdentity manager;
            manager.boot_id = "boot";
            manager.pid = 4747;
            manager.start_ticks = 940000;
            Job observation = discovered_job(
                selector, manager, {ProcessIdentity{4747, 940000, "boot"}}, true);
            observation.subtype = JobSubType::Condor;
            observation.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(observation.sub_attr).cluster_id = 172;
            std::get<CondorJobAttr>(observation.sub_attr).proc_id = 0;
            const auto created = registry.upsertObservedJob(observation);
            check(created.ok && created.disposition == UpsertDisposition::Created,
                  "schedd: the resolved 172.0 instance must exist");
            const uint64_t resolved_id = created.job_id;

            const auto manual_claim = [](const char* name, const char* host) {
                Job job;
                job.jobtype = JobType::Job;
                job.subtype = JobSubType::Condor;
                job.JobNativeID = "172.0";
                job.sub_attr = CondorJobAttr{};
                std::get<CondorJobAttr>(job.sub_attr).cluster_id = 172;
                std::get<CondorJobAttr>(job.sub_attr).proc_id = 0;
                std::get<CondorJobAttr>(job.sub_attr).collector_host = "htcondor01";
                if (name != nullptr) {
                    std::get<CondorJobAttr>(job.sub_attr).scheduler_name = name;
                    std::get<CondorJobAttr>(job.sub_attr).scheduler_host = host;
                }
                job.CollectorNames = {"cpumem_collector"};
                return job;
            };

            // Another schedd's claim must not adopt the resolved row: it
            // creates beside it and the resolved row stays untouched.
            const auto claim_b =
                registry.addOrUpdateManualJob(manual_claim("schedd-b", "sb.example.com"),
                                   nlohmann::json::object(), std::nullopt);
            check(claim_b["status"] == "success",
                  "schedd: another schedd must create beside the resolved row: " +
                      claim_b.dump());
            check(registry.jobRecords().size() == 2,
                  "schedd: the schedd-b claim must persist its own record");
            check(!registry.selectionRecord(resolved_id).manual.has_value(),
                  "schedd: the resolved schedd-a row must stay untouched by the "
                  "schedd-b claim");

            // The agreeing claim adopts the resolved row through the typed
            // fallback: the namespace tag agrees with the request.
            const auto claim_a =
                registry.addOrUpdateManualJob(manual_claim("schedd-a", "sa.example.com"),
                                   nlohmann::json::object(), std::nullopt);
            check(claim_a["status"] == "success" && claim_a["JobID"] == format_job_id(resolved_id),
                  "schedd: the agreeing claim must update the resolved row: " +
                      claim_a.dump());
            check(registry.jobRecords().size() == 2,
                  "schedd: the agreeing claim must not create a second record");
            {
                const auto binding = registry.selectionRecord(resolved_id);
                check(binding.manual.has_value() &&
                          *binding.manual == std::vector<std::string>{"cpumem_collector"},
                      "schedd: the agreeing claim must set the manual selection");
            }
            registry.deinit();
        }

        // Schema-4 delimiter aliases must not merge distinct observations.
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-namespace-alias");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            NativeSelector selector;
            selector.adapter = "condor";
            selector.clusterName = "a";
            selector.clusterTag = "b@c";
            selector.job_native_id = "902.0";
            ProcessIdentity manager{4747, 940000, "boot"};
            Job first = discovered_job(selector, manager,
                                       {ProcessIdentity{4747, 940000, "boot"}}, true);
            check(registry.upsertObservedJob(first).ok,
                  "namespace: first aliased observation must create");
            selector.clusterName = "a@b";
            selector.clusterTag = "c";
            Job second = discovered_job(selector, manager,
                                        {ProcessIdentity{4747, 940000, "boot"}}, true);
            const auto collision = registry.upsertObservedJob(second);
            check(!collision.ok && collision.error == "identity_index_mismatch" &&
                      collision.message.find("aliases") != std::string::npos,
                  "namespace: aliased observation must fail closed explicitly");
            check(registry.jobRecords().size() == 1,
                  "namespace: collision must not create or replace a row");
            const auto held = registry.jobRecords().front().job;
            check(held.clusterName == "a" && held.clusterTag == "b@c",
                  "namespace: collision must not overwrite the original tuple");
            registry.deinit();
        }

        // Equal native IDs under distinct routing labels must not be merged.
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-namespace-pools");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job first;
            first.jobtype = JobType::Job;
            first.subtype = JobSubType::Condor;
            first.JobNativeID = "901.0";
            first.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(first.sub_attr).cluster_id = 901;
            std::get<CondorJobAttr>(first.sub_attr).collector_host = "pool-a";
            std::get<CondorJobAttr>(first.sub_attr).scheduler_name = "schedd@submit";
            first.clusterName = "pool-a";
            first.clusterTag = "schedd@submit";
            first.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(first), "namespace: first pool must create");
            Job second = first;
            second.clusterName = "pool-b";
            std::get<CondorJobAttr>(second.sub_attr).collector_host = "pool-b";
            check(registry.addJob(second),
                  "namespace: distinct pools must not be deduplicated");
            check(!registry.addJob(second),
                  "namespace: identical complete identity must deduplicate");
            const auto rows = registry.jobRecords();
            uint64_t second_id = 0;
            for (const auto& row : rows)
                if (row.job.clusterName == "pool-b") second_id = row.job.JobID;
            check(second_id != 0, "namespace: second pool row exists");
            NativeSelector selector;
            selector.adapter = "condor";
            selector.clusterName = "pool-b";
            selector.clusterTag = "schedd@submit";
            selector.job_native_id = "901.0";
            second.CollectorNames = {"new_io_usage_collector"};
            const auto update = registry.addOrUpdateManualJob(second, nlohmann::json::object(), selector);
            check(update.value("status", "") == "success" && update["JobID"] == format_job_id(second_id),
                  "namespace: exact complete selector updates only its pool");
            second.CollectorNames = {"cpumem_collector"};
            std::get<CondorJobAttr>(second.sub_attr).scheduler_host = "other-host";
            check(!registry.addJob(second),
                  "namespace: execute/scheduler host does not distinguish identity");
            registry.deinit();
        }

        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-namespace-manual-alias");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job a;
            a.jobtype = JobType::Job;
            a.subtype = JobSubType::Condor;
            a.JobNativeID = "903.0";
            a.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(a.sub_attr).cluster_id = 903;
            std::get<CondorJobAttr>(a.sub_attr).collector_host = "a";
            std::get<CondorJobAttr>(a.sub_attr).scheduler_name = "b@c";
            a.clusterName = "a";
            a.clusterTag = "b@c";
            a.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(a), "namespace: first manual alias creates");
            Job b = a;
            b.clusterName = "a@b";
            b.clusterTag = "c";
            std::get<CondorJobAttr>(b.sub_attr).collector_host = "a@b";
            std::get<CondorJobAttr>(b.sub_attr).scheduler_name = "c";
            check(!registry.addJob(b), "namespace: manual key alias fails closed");
            NativeSelector selector{"condor", "a@b", "c", "903.0", ""};
            const auto result = registry.addOrUpdateManualJob(b, nlohmann::json::object(), selector);
            check(result.value("status", "") == "error" &&
                      result.value("code", "") == "ambiguous_selector",
                  "namespace: manual alias must not update existing owner");
            check(registry.jobRecords().size() == 1,
                  "namespace: manual alias leaves one row");
            registry.deinit();
        }

        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-namespace-slurm");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job a;
            a.jobtype = JobType::Job;
            a.subtype = JobSubType::Slurm;
            a.JobNativeID = "904";
            a.clusterName = "cluster-a";
            a.sub_attr = SlurmJobAttr{};
            std::get<SlurmJobAttr>(a.sub_attr).job_id = 904;
            std::get<SlurmJobAttr>(a.sub_attr).clusterName = "cluster-a";
            a.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(a), "namespace: slurm cluster-a creates");
            Job b = a;
            b.clusterName = "cluster-b";
            std::get<SlurmJobAttr>(b.sub_attr).clusterName = "cluster-b";
            check(registry.addJob(b), "namespace: slurm cluster-b creates separately");
            check(!registry.addJob(b), "namespace: identical slurm create deduplicates");
            uint64_t id_b = 0;
            for (const auto& row : registry.jobRecords())
                if (row.job.clusterName == "cluster-b") id_b = row.job.JobID;
            NativeSelector selector{"slurm", "cluster-b", "", "904", ""};
            b.CollectorNames = {"new_io_usage_collector"};
            const auto updated = registry.addOrUpdateManualJob(b, nlohmann::json::object(), selector);
            check(id_b != 0 && updated.value("status", "") == "success" &&
                      updated["JobID"] == format_job_id(id_b),
                  "namespace: exact slurm cluster updates the matching row");
            Job conflict = b;
            std::get<SlurmJobAttr>(conflict.sub_attr).clusterName = "cluster-a";
            check(!registry.addJob(conflict), "namespace: inconsistent cluster facts fail");
            registry.deinit();
        }

        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-namespace-incomplete");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job a;
            a.jobtype = JobType::Job;
            a.subtype = JobSubType::Condor;
            a.JobNativeID = "906.0";
            a.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(a.sub_attr).cluster_id = 906;
            std::get<CondorJobAttr>(a.sub_attr).collector_host = "pool-a";
            a.clusterName = "pool-a";
            a.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(a), "namespace: partial first pool creates");
            Job b = a;
            b.clusterName = "pool-b";
            std::get<CondorJobAttr>(b.sub_attr).collector_host = "pool-b";
            check(registry.addJob(b),
                  "namespace: known pool conflict excludes unknown schedd fallback");
            Job unknown = a;
            unknown.clusterName.clear();
            std::get<CondorJobAttr>(unknown.sub_attr).collector_host.clear();
            const auto ambiguous = registry.addOrUpdateManualJob(unknown, nlohmann::json::object());
            check(ambiguous.value("code", "") == "ambiguous_selector" &&
                      ambiguous["candidates"].size() == 2,
                  "namespace: unknown pool cannot select one compatible row");
            Job c = a;
            c.JobNativeID = "907.0";
            std::get<CondorJobAttr>(c.sub_attr).cluster_id = 907;
            std::get<CondorJobAttr>(c.sub_attr).scheduler_name = "schedd-a@submit";
            check(registry.addJob(c), "namespace: typed schedd-a creates");
            Job d = c;
            std::get<CondorJobAttr>(d.sub_attr).scheduler_name = "schedd-b@submit";
            check(registry.addJob(d),
                  "namespace: typed schedd-b creates separately in same pool");
            registry.deinit();
        }

        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-namespace-restart");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            uint64_t saved = 0;
            {
                JobRegistry registry(options);
                Job job;
                job.jobtype = JobType::Job;
                job.subtype = JobSubType::Condor;
                job.JobNativeID = "905.0";
                job.clusterName = "pool";
                job.clusterTag = "schedd#one@submit";
                job.sub_attr = CondorJobAttr{};
                auto& attr = std::get<CondorJobAttr>(job.sub_attr);
                attr.cluster_id = 905;
                attr.scheduler_name = job.clusterTag;
                job.CollectorNames = {"cpumem_collector"};
                check(registry.addJob(job), "namespace: restart fixture creates");
                saved = registry.jobRecords().front().job.JobID;
                registry.deinit();
            }
            {
                JobRegistry registry(options);
                const auto restored = registry.jobRecord(saved);
                check(restored.has_value(), "namespace: restart restores row");
                check(restored->job.clusterTag == "schedd#one@submit" &&
                          std::get<CondorJobAttr>(restored->job.sub_attr).scheduler_name ==
                              "schedd#one@submit",
                      "namespace: restart preserves intact structured schedd");
                Job request = restored->job;
                request.JobID = 0;
                request.CollectorNames = {"new_io_usage_collector"};
                const auto updated = registry.addOrUpdateManualJob(request, nlohmann::json::object());
                check(updated.value("status", "") == "success" && updated["JobID"] == format_job_id(saved),
                      "namespace: intact schedd matches after restart without reparsing");
                registry.deinit();
            }
        }

        // Two stale selections of one unknown legacy namespace must not let
        // the second claim overwrite the first or add its collectors.
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-namespace-stale-claim");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job legacy;
            legacy.jobtype = JobType::Job;
            legacy.subtype = JobSubType::Condor;
            legacy.JobNativeID = "908.0";
            legacy.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(legacy.sub_attr).cluster_id = 908;
            // The pool is known (query contract); the scheduler tag is the
            // component this case leaves unknown and tries to claim twice.
            std::get<CondorJobAttr>(legacy.sub_attr).collector_host = "pool-0";
            legacy.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(legacy), "namespace race: legacy row creates");
            const auto id = registry.jobRecords().front().job.JobID;
            Job a = legacy;
            std::get<CondorJobAttr>(a.sub_attr).scheduler_name = "schedd-a@submit";
            Job b = legacy;
            std::get<CondorJobAttr>(b.sub_attr).scheduler_name = "schedd-b@submit";
            b.CollectorNames = {"new_io_usage_collector"};
            const auto results = JobRegistryNamespaceTestAccess::updatePreselected(registry, a, b);
            check(results.first.value("status", "") == "error" &&
                      results.first.value("code", "") == "namespace_conflict",
                  "namespace freeze: the first claim cannot adopt an unknown namespace");
            check(results.second.value("status", "") == "error" &&
                      results.second.value("code", "") == "namespace_conflict",
                  "namespace race: stale conflicting second claim fails");
            const auto row = registry.jobRecord(id);
            check(row && std::get<CondorJobAttr>(row->job.sub_attr).scheduler_name.empty(),
                  "namespace freeze: both rejected claims leave the initial namespace unknown");
            const auto selection = registry.selectionRecord(id);
            check(selection.manual &&
                      *selection.manual == std::vector<std::string>{"cpumem_collector"},
                  "namespace race: rejected claim must not change collectors");

            const auto same = JobRegistryNamespaceTestAccess::updatePreselected(registry, legacy, legacy);
            check(same.first.value("status", "") == "success" &&
                      same.second.value("status", "") == "success",
                  "namespace race: matching stale claims remain compatible");

            Job other = legacy;
            other.JobNativeID = "909.0";
            std::get<CondorJobAttr>(other.sub_attr).cluster_id = 909;
            std::get<CondorJobAttr>(other.sub_attr).collector_host = "pool-x";
            check(registry.addJob(other), "namespace race: selector-only fixture creates");
            uint64_t other_id = 0;
            for (const auto& candidate : registry.jobRecords())
                if (candidate.job.JobNativeID == "909.0") other_id = candidate.job.JobID;
            NativeSelector selector{"condor", "pool-a", "schedd-a@submit", "909.0", ""};
            const auto selected = registry.addOrUpdateManualJob(other, nlohmann::json::object(), selector);
            const auto selected_row = registry.jobRecord(other_id);
            check(selected.value("status", "") == "error" &&
                      selected.value("code", "") == "namespace_conflict" && selected_row &&
                      selected_row->job.clusterName == "pool-x" &&
                      selected_row->job.clusterTag.empty(),
                  "namespace freeze: a selector cannot rewrite an existing namespace");

            Job pool_legacy = legacy;
            pool_legacy.JobNativeID = "910.0";
            std::get<CondorJobAttr>(pool_legacy.sub_attr).cluster_id = 910;
            check(registry.addJob(pool_legacy), "namespace race: pool fixture creates");
            Job pool_a = pool_legacy;
            Job pool_b = pool_legacy;
            // The pool is the known namespace; the two claims disagree on the
            // scheduler tag, which is still unknown on the record.
            std::get<CondorJobAttr>(pool_a.sub_attr).scheduler_name = "schedd-a";
            std::get<CondorJobAttr>(pool_b.sub_attr).scheduler_name = "schedd-b";
            pool_b.CollectorNames = {"new_io_usage_collector"};
            const auto pool_results =
                JobRegistryNamespaceTestAccess::updatePreselected(registry, pool_a, pool_b);
            check(pool_results.first.value("code", "") == "namespace_conflict" &&
                      pool_results.second.value("code", "") == "namespace_conflict",
                  "namespace race: stale conflicting tag claim fails");

            Job slurm;
            slurm.jobtype = JobType::Job;
            slurm.subtype = JobSubType::Slurm;
            slurm.JobNativeID = "911";
            slurm.sub_attr = SlurmJobAttr{};
            std::get<SlurmJobAttr>(slurm.sub_attr).job_id = 911;
            // The cluster namespace is part of the query contract; the two
            // claims below must not rewrite this creation value.
            std::get<SlurmJobAttr>(slurm.sub_attr).clusterName = "cluster-0";
            slurm.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(slurm), "namespace race: slurm fixture creates");
            const auto slurm_target = JobRegistryNamespaceTestAccess::select(registry, slurm);
            Job slurm_claim = slurm;
            std::get<SlurmJobAttr>(slurm_claim.sub_attr).clusterName = "cluster-a";
            const auto slurm_rejected =
                JobRegistryNamespaceTestAccess::update(registry, slurm_target, slurm_claim);
            check(slurm_rejected.value("code", "") == "namespace_conflict",
                  "namespace race: a slurm claim cannot rewrite the cluster namespace");
            registry.deinit();
        }

        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-adoption-occupied");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job legacy;
            legacy.jobtype = JobType::Job;
            legacy.subtype = JobSubType::Condor;
            legacy.JobNativeID = "912.0";
            legacy.clusterName = "pool";
            legacy.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(legacy.sub_attr).cluster_id = 912;
            legacy.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(legacy), "adoption occupied: legacy create");
            const auto target = JobRegistryNamespaceTestAccess::select(registry, legacy);
            NativeSelector selector{"condor", "pool", "schedd@submit", "912.0", ""};
            ProcessIdentity manager{4912, 9912, "boot"};
            auto observation = discovered_job(selector, manager,
                                               {ProcessIdentity{4912, 9912, "boot"}}, true);
            const auto owner = registry.upsertObservedJob(observation);
            check(owner.ok && owner.job_id != target.job.JobID,
                  "adoption occupied: other owner creates");
            const auto old_before = registry.jobRecord(target.job.JobID);
            const auto owner_before = registry.jobRecord(owner.job_id);
            const auto owner_selection = registry.selectionRecord(owner.job_id);
            Job claim = legacy;
            claim.clusterTag = selector.clusterTag;
            std::get<CondorJobAttr>(claim.sub_attr).scheduler_name = selector.clusterTag;
            claim.CollectorNames = {"new_io_usage_collector"};
            const auto rejected = JobRegistryNamespaceTestAccess::update(registry, target, claim);
            check(rejected.value("status", "") == "error",
                  "adoption occupied: stale update must reject occupied key");
            const auto old = registry.jobRecord(target.job.JobID);
            const auto held = registry.jobRecord(owner.job_id);
            check(old && held && old_before && owner_before &&
                      old->revision == old_before->revision && held->revision == owner_before->revision &&
                      old->job.clusterTag.empty() &&
                      held->job.clusterTag == "schedd@submit" &&
                      registry.jobRecords().size() == 2,
                  "adoption occupied: both rows remain unchanged");
            check(registry.selectionRecord(target.job.JobID).manual ==
                      std::optional<std::vector<std::string>>(
                          std::vector<std::string>{"cpumem_collector"}),
                  "adoption occupied: rejected collectors remain unchanged");
            check(registry.selectionRecord(owner.job_id).manual == owner_selection.manual,
                  "adoption occupied: owner collectors remain unchanged");
            NativeSelector old_selector{"condor", "pool", "", "912.0", ""};
            const auto old_identity = canonicalize(old_selector);
            const auto new_identity = canonicalize(selector);
            check(old_identity && new_identity, "adoption occupied: valid test identities");
            const auto old_index = registry.jobRecordByKey(*old_identity);
            const auto owner_index = registry.jobRecordByKey(*new_identity);
            check(old_index && owner_index && old_index->job.JobID == target.job.JobID &&
                      owner_index->job.JobID == owner.job_id,
                  "adoption occupied: both index owners remain unchanged");
            registry.deinit();
            JobRegistry reopened(options);
            const auto old_reopened = reopened.jobRecordByKey(*old_identity);
            const auto owner_reopened = reopened.jobRecordByKey(*new_identity);
            check(old_reopened && owner_reopened &&
                      old_reopened->job.JobID == target.job.JobID &&
                      owner_reopened->job.JobID == owner.job_id,
                  "adoption occupied: durable index owners survive restart");
            reopened.deinit();
        }

        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-adoption-observation");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job legacy;
            legacy.jobtype = JobType::Job;
            legacy.subtype = JobSubType::Condor;
            legacy.JobNativeID = "913.0";
            legacy.clusterName = "pool";
            legacy.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(legacy.sub_attr).cluster_id = 913;
            legacy.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(legacy), "adoption observed: legacy create");
            const auto id = registry.jobRecords().front().job.JobID;
            NativeSelector selector{"condor", "pool", "schedd@submit", "913.0", ""};
            Job claim = legacy;
            claim.CollectorNames.clear();
            const auto sync_before = registry.storeHealth().sync_commits;
            const auto adopted = registry.addOrUpdateManualJob(claim, nlohmann::json::object(), selector);
            check(adopted.value("status", "") == "error" &&
                      adopted.value("code", "") == "namespace_conflict",
                  "namespace freeze: a selector-only update cannot move the identity");
            check(registry.storeHealth().sync_commits == sync_before,
                  "adoption observed: index adoption must not fsync");
            NativeSelector old_selector{"condor", "pool", "", "913.0", ""};
            const auto old_identity = canonicalize(old_selector);
            const auto new_identity = canonicalize(selector);
            check(old_identity && new_identity &&
                      registry.jobRecordByKey(*old_identity) &&
                      registry.jobRecordByKey(*old_identity)->job.JobID == id &&
                      !registry.jobRecordByKey(*new_identity),
                  "namespace freeze: a rejected claim leaves the old identity index intact");
            ProcessIdentity manager{4913, 9913, "boot"};
            auto observation = discovered_job(selector, manager,
                                               {ProcessIdentity{4913, 9913, "boot"}}, true);
            const auto result = registry.upsertObservedJob(observation);
            check(result.ok && result.job_id != id && registry.jobRecords().size() == 2,
                  "namespace freeze: a distinct complete identity must create its own record");
            registry.deinit();
            JobRegistry reopened(options);
            const auto restored = reopened.jobRecordByKey(*new_identity);
            check(restored && restored->job.JobID == result.job_id &&
                      reopened.jobRecordByKey(*old_identity) &&
                      reopened.jobRecordByKey(*old_identity)->job.JobID == id,
                  "namespace freeze: both original identities survive restart");
            reopened.deinit();
        }

        for (const auto mode : {StoreFaultMode::FailBeforeWrite, StoreFaultMode::FailAfterWrite}) {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, mode == StoreFaultMode::FailBeforeWrite
                                                  ? "lifecycle-selection-fail-before"
                                                  : "lifecycle-selection-fail-after");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);
            Job legacy;
            legacy.jobtype = JobType::Job;
            legacy.subtype = JobSubType::Condor;
            legacy.JobNativeID = "914.0";
            legacy.clusterName = "pool";
            legacy.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(legacy.sub_attr).cluster_id = 914;
            legacy.CollectorNames = {"cpumem_collector"};
            check(registry.addJob(legacy), "selection recovery: legacy create");
            const auto id = registry.jobRecords().front().job.JobID;
            Job claim = legacy;
            claim.CollectorNames = {"new_io_usage_collector"};
            NativeSelector selector{"condor", "pool", "", "914.0", ""};
            registry.injectStoreFaultForTest(mode);
            const auto failed = registry.addOrUpdateManualJob(claim, nlohmann::json::object(), selector);
            check(failed.value("status", "") == "error",
                  "selection recovery: injected write failure is reported");
            const auto retried = registry.addOrUpdateManualJob(claim, nlohmann::json::object(), selector);
            check(retried.value("status", "") == "success" && retried["JobID"] == format_job_id(id),
                  "selection recovery: retry resolves original ID");
            const auto identity = canonicalize(selector);
            check(identity && registry.jobRecordByKey(*identity) &&
                      registry.jobRecordByKey(*identity)->job.JobID == id &&
                      registry.jobRecords().size() == 1,
                  "selection recovery: row and index resolve together");
            check(registry.selectionRecord(id).manual ==
                      std::optional<std::vector<std::string>>(std::vector<std::string>{"cpumem_collector", "new_io_usage_collector"}) &&
                      registry.jobRecord(id)->job.clusterTag.empty(),
                  "selection recovery: retry changes only collectors, never the namespace");
            registry.deinit();
        }

        // Pause a real maintenance checkpoint after it snapshots an old row.
        // The selection update either completes before release or blocks on
        // checkpoint serialization (fixed code), without scheduler timing.
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-adoption-checkpoint");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            options.test_heartbeat = true;
            JobRegistry registry(options);
            NativeSelector old_selector{"condor", "pool", "", "915.0", ""};
            NativeSelector new_selector{"condor", "pool", "schedd@submit", "915.0", ""};
            ProcessIdentity manager{4915, 9915, "boot"};
            auto old_job = discovered_job(old_selector, manager,
                                          {ProcessIdentity{4915, 9915, "boot"}}, true);
            old_job.subtype = JobSubType::Condor;
            old_job.sub_attr = CondorJobAttr{};
            std::get<CondorJobAttr>(old_job.sub_attr).cluster_id = 915;
            const auto original = registry.upsertObservedJob(old_job);
            check(original.ok, "checkpoint selection: dirty pool-only row creates");

            std::promise<void> captured;
            std::promise<void> release;
            auto captured_future = captured.get_future();
            JobRegistryNamespaceTestAccess::installSnapshotBarrier(
                registry, original.job_id, captured, release.get_future().share());
            bool pass_ok = false;
            std::thread checkpoint([&] { pass_ok = JobRegistryNamespaceTestAccess::pass(registry); });
            captured_future.wait();
            const bool serialized = JobRegistryNamespaceTestAccess::mutationLocked(registry);
            Job claim = old_job;
            claim.CollectorNames = {"new_io_usage_collector"};
            std::promise<void> adoption_started;
            auto started = adoption_started.get_future();
            nlohmann::json adopted;
            std::thread adopter([&] {
                adoption_started.set_value();
                adopted = registry.addOrUpdateManualJob(claim, nlohmann::json::object(), old_selector);
            });
            started.wait();
            if (!serialized) adopter.join();
            release.set_value();
            checkpoint.join();
            if (serialized) adopter.join();
            JobRegistryNamespaceTestAccess::restoreProvider(registry);
            check(pass_ok && adopted.value("status", "") == "success" &&
                      adopted["JobID"] == format_job_id(original.job_id),
                  "checkpoint selection: both operations complete on original ID");
            check(registry.deinit(), "checkpoint selection: clean shutdown");

            JobRegistry reopened(options);
            const auto old_identity = canonicalize(old_selector);
            const auto new_identity = canonicalize(new_selector);
            check(old_identity && new_identity, "checkpoint selection: valid identities");
            const auto durable = JobRegistryNamespaceTestAccess::durableByIdentity(reopened, *old_identity);
            check(durable && durable->index_key == old_identity->index_key() &&
                      durable->job.clusterTag.empty() &&
                      !JobRegistryNamespaceTestAccess::durableByIdentity(reopened, *new_identity) &&
                      reopened.selectionRecord(original.job_id).manual ==
                          std::optional<std::vector<std::string>>(std::vector<std::string>{"new_io_usage_collector"}),
                  "checkpoint selection: the frozen identity and new selection must survive restart");
            auto new_job = old_job;
            const auto observed = reopened.upsertObservedJob(new_job);
            check(observed.ok && observed.job_id == original.job_id &&
                      reopened.jobRecords().size() == 1,
                  "checkpoint selection: observation must reuse original ID after restart");
            reopened.deinit();
            pass_case("CHECKPOINT_NAMESPACE", "checkpoint and selection preserve frozen row/index across restart");
        }

        // --- no hit: CREATE keeps the legacy semantics ---------------------
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-upsert-create");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);

            Job manual = make_common_job();
            manual.JobNativeID = "820.0";
            const auto created = registry.addOrUpdateManualJob(manual, nlohmann::json::object());
            check(created["status"] == "success",
                  "upsert: a fresh manual add must create: " + created.dump());
            check(registry.jobRecords().size() == 1,
                  "upsert: the create branch must persist one record");

            Job empty_collectors = manual;
            empty_collectors.JobNativeID = "830.0";
            empty_collectors.CollectorNames.clear();
            const auto refused =
                registry.addOrUpdateManualJob(empty_collectors, nlohmann::json::object());
            check(refused["status"] == "error",
                  "upsert: empty collectors on CREATE must stay rejected");
            check(registry.jobRecords().size() == 1,
                  "upsert: the rejected create must persist nothing");
            registry.deinit();
        }

        // --- Common rows carry no identity and no duplicate requirement -----
        {
            JobRegistryOptions options;
            options.db_path = fresh_dir(base, "lifecycle-common-duplicates");
            options.enable_pid_tracker = false;
            options.register_rpc = false;
            JobRegistry registry(options);

            Job first = make_common_job();
            first.JobNativeID = "901";
            check(registry.addJob(first), "common: the first row must create");
            Job second = make_common_job();
            second.JobNativeID = "902";
            check(registry.addJob(second),
                  "common: a second row with no scheduler identity must also create");
            check(registry.jobRecords().size() == 2,
                  "common: Common rows carry no duplicate requirement");
            registry.deinit();
        }
    }

    pass_case("LIFECYCLE",
              "construction starts discovery, stop/deinit are idempotent and ordered");
    pass_case("UPSERT",
              "manual upsert: identity/sub_attr routes update with collector union, "
              "the sub_attr route discriminates by the subtype's scheduler (schedd) "
              "with frozen creation namespaces, a fresh add creates, "
              "create still rejects empty collectors");
    pass_case("AUTOPOLICY",
              "auto_add folding selects collectors on registration; rules decide per job");
}

}  // namespace

int main(int argc, char** argv)
{
    const std::string base =
        argc > 1 ? std::string(argv[1]) : std::string("/tmp/opencode/joblens-lifecycle-test");
    std::filesystem::create_directories(base);
    try {
        manual_readd_preserves_creation_metadata(base + "/data");
        manual_condor_create_derives_execution_facts(base + "/data");
        manual_slurm_create_derives_query_contract(base + "/data");
        restored_slurm_record_completes_facts(base + "/data", false);
        restored_slurm_record_completes_facts(base + "/data", false, StoreFaultMode::FailAfterWrite);
        restored_slurm_record_completes_facts(base + "/data", true);
        condor_upsert_completes_schedd(base + "/data");
        explicit_job_id_is_never_reissued(base + "/data");
        explicit_job_id_collision_across_schedulers_allocates(base + "/data");
        common_duplicate_put_reports_structured_conflict(base + "/data");
        run(base + "/data");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAILED: " << error.what() << '\n';
        return 1;
    }
}
