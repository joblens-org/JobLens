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

#include <utility>
#include <variant>
#include <stdexcept>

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

JobGroupView scheduler_groups(const SlurmJobAttr& facts)
{
    return {facts.acct_group, facts.unix_group, facts.unix_gid};
}

bool backfill_scheduler_groups(SlurmJobAttr& target, const SlurmJobAttr& source)
{
    bool changed = fill_missing_group_text(target.acct_group, source.acct_group);
    if (target.unix_gid < 0 && source.unix_gid >= 0) {
        target.unix_gid = source.unix_gid;
        changed = true;
    }
    if (target.unix_gid == source.unix_gid &&
        fill_missing_group_text(target.unix_group, source.unix_group)) {
        changed = true;
    }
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

    const pid_t member_hint = firstPid(job);
    const ProcessIdentity recorded_manager = execution.manager;
    if (!execution.manager.complete() && member_hint > 0) {
        if (const auto manager = managerOfPid(member_hint)) execution.manager = *manager;
    }

    // Targeted refresh through the watcher. It seeds the member map with the
    // one hinted pid and merges the step cgroup, so this stays O(job): the
    // scan's whole-process-table parent map is never rebuilt per record.
    if (execution.manager.complete() && member_hint > 0) {
        if (auto observed =
                impl_->watcher.observeForHint(member_hint, execution.manager.pid,
                    !job.group_probed && job.group_probe_attempts < ClassAdValue::kMaxGroupProbeAttempts)) {
            // Only the record's own execution may replace its evidence. The
            // hint can live in a different step of the same native job (a
            // manual record's first pid is often the batch-step srun client),
            // and adopting that step's narrower scope would drop this step's
            // members. A different identity leaves the recorded set intact.
            const auto observed_key = keyOf(*observed);
            const auto job_key = keyOf(job);
            if (observed_key && job_key && *observed_key == *job_key) {
                if (!observed->group_probed && observed->group_probe_attempts != 0 && !job.group_probed)
                    observed->group_probe_attempts += job.group_probe_attempts;
                fill_missing_groups(job, *observed);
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

    // No targeted read: the stepd is gone or the record has no member pid to
    // anchor on. Without a manager there is no execution scope to read, so the
    // recorded member identities are the only evidence; with one, keep the
    // membership current from the job-scoped step cgroup or the stepd's whole
    // subtree — never a process-table scan.
    if (!execution.manager.complete())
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
