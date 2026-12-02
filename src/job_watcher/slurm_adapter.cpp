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
// SlurmSchedulerAdapter implementation. The facts struct lives in the adapter
// header; this TU owns every projection between those facts and the
// Job/JobRecord, so no scheduler branch leaks into the registry or the store.
#include "job_watcher/slurm_adapter.hpp"

#include <map>
#include <stdexcept>
#include <utility>
#include <variant>

#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include "core/collector_type.h"
#include "job_watcher/slurm_job_watcher.hpp"
#include "common/procfs.hpp"
#include "job_watcher/slurm_job.hpp"

struct SlurmSchedulerAdapter::Impl {
    explicit Impl(DiscoveryOptions options) : watcher(std::move(options)) {}
    SlurmJobWatcher watcher;
};

SlurmSchedulerAdapter::SlurmSchedulerAdapter(const SchedulerAdapterSettings& settings)
    : impl_(std::make_unique<Impl>(discoveryOptions(settings)))
{
}

SlurmSchedulerAdapter::~SlurmSchedulerAdapter() = default;

const std::string& SlurmSchedulerAdapter::name() const
{
    static const std::string value{"slurm"};
    return value;
}

std::string SlurmSchedulerAdapter::configSection() const
{
    return "slurm_job_watcher";
}

IDiscoverySource& SlurmSchedulerAdapter::source()
{
    return impl_->watcher;
}

AdapterTraits SlurmSchedulerAdapter::traits() const
{
    AdapterTraits traits;
    traits.cgroup_scoped_membership = true;
    traits.kernel_attribution = true;
    return traits;
}

DiscoveryOptions SlurmSchedulerAdapter::discoveryOptions(
    const SchedulerAdapterSettings& settings) const
{
    DiscoveryOptions options;
    options.enable_event_source = true;
    if (!settings.clusterName.empty())
        options.discovery.clusterName = settings.clusterName;
    return options;
}

Job SlurmSchedulerAdapter::decodeFacts(const nlohmann::json& row) const
{
    Job job;
    job.jobtype = static_cast<JobType>(row.value("jobtype", 0));
    job.subtype = static_cast<JobSubType>(row.value("subtype", 0));
    job.subtype_name = row.value("subtype_name", name());
    set_pids(job, row.value("pids", nlohmann::json::array()).get<std::vector<pid_t>>());
    job.JobNativeID = row.value("JobNativeID", "");
    job.clusterName = row.value("clusterName", "");
    job.clusterTag = row.value("clusterTag", "");
    job.sub_attr = row.contains("sub_attr")
                       ? row["sub_attr"].get<SlurmJobAttr>()
                       : SlurmJobAttr{};
    projectFacts(job);
    return job;
}

NativeSelector SlurmSchedulerAdapter::legacySelector(const Job& job) const
{
    NativeSelector selector;
    selector.adapter = name();

    const auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr);
    if (attr == nullptr && job.subtype != JobSubType::Slurm) return selector;
    if (attr != nullptr) {
        // The typed facts are the namespace source; the common field is
        // their render (kept as a fallback for facts built before one existed).
        selector.clusterName = attr->clusterName;
        if (attr->step_id != 0) {
            if (const auto name = SlurmJob::special_step_name(attr->step_id)) {
                selector.step_id = *name;
            } else {
                selector.step_id = std::to_string(attr->step_id);
            }
        }
    }
    if (selector.clusterName.empty()) selector.clusterName = job.clusterName;
    // The original native string wins over the typed number: a zero-valued
    // field must not shadow the render.
    if (selector.job_native_id.empty()) selector.job_native_id = job.JobNativeID;
    if (selector.job_native_id.empty() && attr != nullptr)
        selector.job_native_id = std::to_string(attr->job_id);

    return selector;
}

void SlurmSchedulerAdapter::projectFacts(Job& job) const
{
    job.subtype = JobSubType::Slurm;
    job.subtype_name = name();
    if (job.jobtype != JobType::Job && job.jobtype != JobType::Sys)
        job.jobtype = JobType::Job;

    const auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr);
    if (attr == nullptr) return;
    if (job.JobNativeID.empty()) job.JobNativeID = std::to_string(attr->job_id);
    if (job.clusterName.empty()) job.clusterName = attr->clusterName;
    // clusterTag is not a Slurm namespace component and stays as-is:
    // discovery may carry a display value there.
}

NativeSelector SlurmSchedulerAdapter::registrationSelector(const Job& job) const
{
    NativeSelector selector = legacySelector(job);
    if (selector.clusterName.empty())
        selector.clusterName = SlurmJob::clusterName();
    if (selector.clusterName.empty() || selector.job_native_id.empty()) return {};
    return selector;
}

void SlurmSchedulerAdapter::applyRequestFacts(Job& job,
                                              const nlohmann::json& request) const
{
    const auto sub = request.value("sub_attr", nlohmann::json::object());
    const auto native_job_number = sub.value("job_id", nlohmann::json(0u)).get<size_t>();
    const auto step_id = sub.value("step_id", nlohmann::json(0u)).get<uint32_t>();
    // A registration must name a scheduler job; 0 is not a Slurm job id.
    if (native_job_number == 0) {
        throw std::runtime_error("sub_attr.job_id is required");
    }

    SlurmJobAttr attr;
    attr.auto_update_child = request.value("auto_update_child", true);
    attr.job_id = native_job_number;
    attr.step_id = step_id;
    attr.clusterName = sub.value("clusterName", "");
    attr.user = sub.value("user", "");

    job.sub_attr = attr;
    job.subtype = JobSubType::Slurm;
    job.subtype_name = name();
    job.JobNativeID = std::to_string(native_job_number);
    projectFacts(job);
}

// Legacy registration can supply members from multiple steps. Job-wide facts
// come from a verified member of this job; only a matching step supplies an
// execution scope. Never turn the stored step 0 into batch or extern.
void SlurmSchedulerAdapter::deriveExecutionFacts(Job& job) const
{
    const Job observed = readMemberFacts(job, nullptr);
    mergeMissingFacts(job, observed);
    for (auto& pending : job.execution.pid_identities) {
        const auto& verified = pid_identities_of(observed);
        const auto bound = std::find_if(verified.begin(), verified.end(),
            [&pending](const ProcessIdentity& pid) { return pid.pid == pending.pid; });
        if (bound != verified.end()) pending = *bound;
    }
    adoptNamespaceAliases(job, impl_->watcher.discovery_environment().clusterName, {});
    renderNamespace(job);
}

Job SlurmSchedulerAdapter::readManualFacts(const Job& request, const Job& recorded) const
{
    const auto order = next_discovery_read_order();
    Job observed = readMemberFacts(request, &recorded);
    observed.execution.read_order = order;
    return observed;
}

Job SlurmSchedulerAdapter::readMemberFacts(const Job& job, const Job* recorded) const
{
    const auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr);
    if (!attr) return {};
    const DiscoveryEnvironment env = impl_->watcher.discovery_environment();
    const std::string boot = read_boot_id(env.proc_root);
    Job observed;
    SlurmJobAttr seed;
    seed.job_id = attr->job_id;
    seed.step_id = attr->step_id;
    observed.sub_attr = seed;
    projectFacts(observed);
    static const std::vector<std::string> keys{
        "SLURM_JOB_ID", "SLURM_STEP_ID", "SLURM_CLUSTER_NAME", "SLURM_JOB_USER",
        "SLURM_JOB_NAME", "SLURM_JOB_PARTITION", "SLURM_JOB_ACCOUNT", "SLURM_JOB_GID",
    };
    for (const auto& member : pid_identities_of(job)) {
        const auto identity = read_process_identity(env.proc_root, boot, member.pid);
        if (!identity.complete() || (member.start_ticks != 0 && member.start_ticks != identity.start_ticks) ||
            (!member.boot_id.empty() && member.boot_id != identity.boot_id)) continue;

        std::map<std::string, std::string> values;
        std::string error;
        if (!read_proc_env_values(env.proc_root, member.pid, keys, values, error) ||
            SlurmJob::parse_job_id(values["SLURM_JOB_ID"], error) != attr->job_id) continue;

        SlurmJobAttr facts;
        facts.job_id = attr->job_id;
        facts.step_id = attr->step_id;
        facts.clusterName = values["SLURM_CLUSTER_NAME"];
        facts.user = values["SLURM_JOB_USER"];
        facts.job_name = values["SLURM_JOB_NAME"];
        facts.partition = values["SLURM_JOB_PARTITION"];
        if (ClassAdValue::valid_group_value(values["SLURM_JOB_ACCOUNT"], ClassAdValue::kGroupValueMaxLen))
            facts.acct_group = values["SLURM_JOB_ACCOUNT"];
        facts.unix_gid = SlurmJob::parseGroupGid(values["SLURM_JOB_GID"]);

        const auto path = read_proc_cgroup_path(env.proc_root, member.pid, env.cgroup_root);
        const auto scope = SlurmJob::parse_cgroup_job_step(path);
        const auto step = SlurmJob::parse_step_id(values["SLURM_STEP_ID"], error);
        const bool matching_scope = scope && scope->job_id == facts.job_id &&
            scope->step == facts.step_id && (!step || *step == facts.step_id);
        std::optional<ProcessIdentity> manager;
        if (matching_scope || (!scope && step && *step == facts.step_id)) {
            manager = managerOfPid(member.pid);
            if (matching_scope) facts.cgroup_path = path;
            if (manager) facts.stepd_pid = manager->pid;
        }
        if (read_process_identity(env.proc_root, boot, member.pid) != identity) continue;
        if (recorded) {
            const auto& old_members = pid_identities_of(*recorded);
            const auto& old_manager = manager_of(*recorded);
            // Verify each contributing member. An overlapping PID elsewhere
            // in the request cannot vouch for this member's metadata.
            if (manager && old_manager.complete()) {
                if (*manager != old_manager) continue;
            } else if (std::find(old_members.begin(), old_members.end(), identity) == old_members.end()) {
                continue;
            }
        }
        if (facts.clusterName.empty()) facts.clusterName = env.clusterName;
        Job candidate;
        candidate.sub_attr = std::move(facts);
        if (!namespace_facts_compatible(namespaceFacts(job), namespaceFacts(candidate))) continue;
        if (!namespace_facts_compatible(namespaceFacts(observed), namespaceFacts(candidate)) ||
            (manager && manager_of(observed).complete() && *manager != manager_of(observed))) {
            // Do not combine candidate facts across clusters or executions.
            return {};
        }
        mergeMissingFacts(observed, candidate);
        observed.execution.pid_identities.push_back(identity);
        if (manager) observed.execution.manager = *manager;
    }

    auto& result = std::get<SlurmJobAttr>(observed.sub_attr);
    // Resolve a group name for the already-known gid, even if the member does
    // not export it. A different observed gid must not supply its group name.
    if (recorded && !pid_identities_of(observed).empty()) {
        const auto* stored = std::get_if<SlurmJobAttr>(&recorded->sub_attr);
        if (stored && stored->unix_gid >= 0) result.unix_gid = stored->unix_gid;
    }
    if (result.unix_gid >= 0) {
        const auto group = SlurmJob::resolve_unix_group_name(result.unix_gid);
        if (ClassAdValue::valid_group_value(group, ClassAdValue::kGroupValueMaxLen))
            result.unix_group = group;
    }
    return observed;
}

JobGroupView scheduler_groups(const SlurmJobAttr& facts)
{
    return {facts.acct_group, facts.unix_group, facts.unix_gid};
}

bool backfill_scheduler_groups(SlurmJobAttr& target, const SlurmJobAttr& source)
{
    bool changed = fill_missing_text(target.acct_group, source.acct_group);
    if (target.unix_gid < 0 && source.unix_gid >= 0) {
        target.unix_gid = source.unix_gid;
        changed = true;
    }
    if (target.unix_gid == source.unix_gid &&
        fill_missing_text(target.unix_group, source.unix_group)) {
        changed = true;
    }
    return changed;
}

bool SlurmSchedulerAdapter::mergeMissingFacts(Job& target, const Job& observed) const
{
    auto* to = std::get_if<SlurmJobAttr>(&target.sub_attr);
    const auto* from = std::get_if<SlurmJobAttr>(&observed.sub_attr);
    if (!to || !from || to->job_id != from->job_id || to->step_id != from->step_id ||
        !namespace_facts_compatible(namespaceFacts(target), namespaceFacts(observed))) return false;

    bool changed = fill_missing_groups(target, observed);
    changed |= fill_missing_text(to->clusterName, from->clusterName);
    changed |= fill_missing_text(to->user, from->user);
    changed |= fill_missing_text(to->job_name, from->job_name);
    changed |= fill_missing_text(to->partition, from->partition);
    if (to->cgroup_path.empty()) {
        const auto scope = SlurmJob::parse_cgroup_job_step(from->cgroup_path);
        if (scope && scope->job_id == to->job_id && scope->step == to->step_id)
            changed |= fill_missing_text(to->cgroup_path, from->cgroup_path);
    }
    if (to->stepd_pid <= 0 && from->stepd_pid > 0) {
        to->stepd_pid = from->stepd_pid;
        changed = true;
    }
    renderNamespace(target);
    return changed;
}

SubAttrMatcher SlurmSchedulerAdapter::duplicateMatcher(const Job& job) const
{
    SubAttrMatcher matcher;
    matcher.subtype = JobSubType::Slurm;
    if (const auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr)) {
        matcher.require(&SlurmJobAttr::job_id, attr->job_id);
        matcher.require(&SlurmJobAttr::step_id, attr->step_id);
    }
    return matcher;
}

std::optional<ProcessIdentity> SlurmSchedulerAdapter::managerOfPid(pid_t job_pid) const
{
    if (job_pid <= 0) return std::nullopt;
    const DiscoveryEnvironment env = impl_->watcher.discovery_environment();
    const auto parent = read_proc_ppid(env.proc_root, job_pid);
    if (!parent || *parent <= 0) return std::nullopt;

    // The per-job manager is the step daemon, not slurmd (one per node, shared
    // by every job): the parent must be a slurmstepd, which also keeps a
    // recycled pid from fabricating an execution.
    std::string cmdline;
    std::string error;
    if (!read_proc_cmdline(env.proc_root, *parent, cmdline, error)) return std::nullopt;
    if (cmdline.find("slurmstepd") == std::string::npos) return std::nullopt;

    const ProcessIdentity manager =
        read_process_identity(env.proc_root, read_boot_id(env.proc_root), *parent);
    if (!manager.complete()) return std::nullopt;  // a partial identity is no manager
    return manager;
}

RefreshResult SlurmSchedulerAdapter::refreshFacts(
    Job& job, const ProcessLivenessProbe& process_probe,
    const CgroupMembershipProbe& cgroup_probe) const
{
    const DiscoveryEnvironment env = impl_->watcher.discovery_environment();
    ExecutionEvidence& execution = job.execution;
    // Assigned before the first read so the store can reject an older pass
    // overwriting newer facts.
    execution.read_order = next_discovery_read_order();

    const ProcessIdentity recorded_manager = execution.manager;
    const pid_t member_hint = firstPid(job);
    if (!execution.manager.complete() && member_hint > 0) {
        if (const auto manager = managerOfPid(member_hint)) execution.manager = *manager;
    }

    // Targeted refresh through the watcher. It seeds the member map with the
    // one hinted pid and merges the step cgroup, so this stays O(job): the
    // scan's whole-process-table parent map is never rebuilt per record.
    if (execution.manager.complete() && member_hint > 0) {
        if (auto observed =
                impl_->watcher.observeForHint(member_hint, execution.manager.pid,
                    job.group_probe_attempts < ClassAdValue::kMaxGroupProbeAttempts)) {
            // Only the record's own execution may replace its evidence. The
            // hint can live in a different step of the same native job (a
            // manual record's first pid is often the batch-step srun client),
            // and adopting that step's narrower scope would drop this step's
            // members. A different identity leaves the recorded set intact.
            const bool verified = recorded_manager.complete()
                ? recorded_manager == observed->execution.manager
                : shares_bound_member(execution, observed->execution);
            const bool bootstrap = !verified && !recorded_manager.complete() &&
                std::none_of(execution.pid_identities.begin(), execution.pid_identities.end(),
                             [](const ProcessIdentity& pid) { return pid.complete(); }) &&
                keyOf(job).has_value();
            if (matchesObservation(job, *observed) &&
                execution.manager == observed->execution.manager &&
                (verified || bootstrap)) {
                if (!observed->group_probed && observed->group_probe_attempts != 0 && !job.group_probed)
                    observed->group_probe_attempts += job.group_probe_attempts;
                if (verified) mergeMissingFacts(job, *observed);
                execution.manager = observed->execution.manager;
                execution.pid_identities = observed->execution.pid_identities;
                execution.pid_identities_authoritative =
                    observed->execution.pid_identities_authoritative;
                execution.read_order = observed->execution.read_order;
                if (job.group_probed) SlurmJob::probe_groups(job);   // NSS only
                return probeExecutionEvidence(job, process_probe, cgroup_probe);
            }
            spdlog::debug("SlurmSchedulerAdapter: hint {} resolved to another step of '{}'; "
                          "keeping the recorded execution evidence", member_hint,
                          job.JobNativeID);
            execution.manager = recorded_manager;
        }
    }

    // A legacy step-0 record may have a live batch member but no step-0
    // cgroup. The verified member supplies job-wide facts, never another
    // step's membership or cgroup.
    // Keep the existing membership if the targeted read did not confirm its
    // step. A bound member still supplies job-wide facts; never re-root the
    // member set at a second stepd selected from the legacy PID list.
    execution.manager = recorded_manager;
    const auto member_facts = readMemberFacts(job, &job);
    mergeMissingFacts(job, member_facts);
    if (!cgroupPathOf(job).empty() && manager_of(member_facts).complete())
        execution.manager = manager_of(member_facts);

    // No targeted read: the stepd is gone or the record has no member pid to
    // anchor on. Without a manager there is no execution scope to read, so the
    // recorded member identities are the only evidence; with one, keep the
    // membership current from the job-scoped step cgroup or the stepd's whole
    // subtree — never a process-table scan.
    if (!execution.manager.complete() ||
        execution.manager != read_process_identity(env.proc_root, read_boot_id(env.proc_root),
                                                    execution.manager.pid))
        return probeExecutionEvidence(job, process_probe, cgroup_probe);
    const std::string scoped_cgroup = cgroupPathOf(job);
    if (!scoped_cgroup.empty())
        return refreshPidIdentities(
            job, env.proc_root, env.cgroup_root, scoped_cgroup,
            process_probe, cgroup_probe);
    applyPidIdentityEvidence(job, env.proc_root,
                             read_proc_descendants(env.proc_root, execution.manager.pid),
                             /*authoritative=*/false);
    return probeExecutionEvidence(job, process_probe, cgroup_probe);
}

std::string SlurmSchedulerAdapter::cgroupPathOf(const Job& job) const
{
    const auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr);
    if (attr == nullptr || attr->cgroup_path.empty()) return {};
    // Only a job-scoped step cgroup names this execution. A row written by an
    // older build could still carry a shared daemon tree (slurmd.service);
    // that path answers for every job on the node, so it is never this job's
    // scope — not for membership, and not for kernel attribution.
    const auto step = SlurmJob::parse_cgroup_job_step(attr->cgroup_path);
    if (!step || step->job_id != attr->job_id) return {};
    return attr->cgroup_path;
}

NamespaceFacts SlurmSchedulerAdapter::namespaceFacts(const Job& job) const
{
    const auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr);
    return {attr ? attr->clusterName : std::string{}};
}

NamespaceFacts SlurmSchedulerAdapter::selectorNamespaceFacts(
    const NativeSelector& selector) const
{
    return {selector.clusterName};
}

bool SlurmSchedulerAdapter::adoptNamespaceAliases(Job& job,
                                                  const std::string& clusterName,
                                                  const std::string& clusterTag) const
{
    (void)clusterTag;  // Slurm has no schedd-tag namespace component
    auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr);
    if (attr == nullptr) return true;
    if (!clusterName.empty() && !attr->clusterName.empty()
            && clusterName != attr->clusterName) return false;
    if (attr->clusterName.empty()) attr->clusterName = clusterName;
    return true;
}

void SlurmSchedulerAdapter::renderNamespace(Job& job) const
{
    if (const auto* attr = std::get_if<SlurmJobAttr>(&job.sub_attr)) {
        job.clusterName = attr->clusterName;
        // clusterTag is not a Slurm namespace component and stays as-is:
        // discovery may carry a display value there.
    }
}

// The adapter owns its native-id rule, registered alongside it: Slurm
// native ids are the logical job number without a step; a step refines the
// identity (normalized, special names preserved).
REGISTER_NATIVE_ID_RULE("slurm", [](const NativeSelector& selector)
    -> std::optional<CanonicalParts> {
    auto job_number = strip_leading_zeros(selector.job_native_id);
    if (!job_number) return std::nullopt;
    CanonicalParts parts;
    if (!selector.step_id.empty()) {
        auto step = SlurmJob::normalize_step_id(selector.step_id);
        if (!step) return std::nullopt;
        parts.step_id = *step;
    }
    parts.cluster_namespace = selector.clusterName;
    parts.canonical_native = *job_number;
    return parts;
})

REGISTER_SCHEDULER_ADAPTER_WITH_LEGACY_FLAG("slurm", SlurmSchedulerAdapter,
                                          "auto_add_slurmjob")
