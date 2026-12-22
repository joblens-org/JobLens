#include "collector/job_sched_state_collector.hpp"

#include "core/collector_registry.hpp"
#include "core/output_context.hpp"
#include "common/procfs.hpp"

#include <charconv>
#include <fstream>

namespace {

using nlohmann::json;

std::optional<uint64_t> number(const std::string& value)
{
    uint64_t result = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size()) return std::nullopt;
    return result;
}

bool live_identity(const std::string& root, const ProcessIdentity& identity)
{
    if (identity.pid <= 0 || identity.start_ticks == 0 || identity.boot_id.empty()) return false;
    const auto boot_id = read_boot_id(root);
    if (boot_id.empty() || boot_id != identity.boot_id) return false;
    const auto ticks = read_proc_start_ticks(root, identity.pid);
    return ticks && *ticks == identity.start_ticks;
}

} // namespace

AUTO_REGISTER_JOB_COLLECTOR(
    JobSchedStateCollector,
    "Job-scoped scheduler state summary from the target execution members",
    ConfigParams{{"summary", "summary mode (true; per-member detail is not emitted)"},
                 {"proc_root", "procfs root for fixture/testing, default /proc"}})

bool JobSchedStateCollector::init(const nlohmann::json& config, CollectorInitContext&)
{
    if (config.contains("proc_root") && config.at("proc_root").is_string())
        proc_root_ = config.at("proc_root").get<std::string>();
    return !proc_root_.empty();
}

std::vector<OutputChannel> JobSchedStateCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text}};
}

nlohmann::json JobSchedStateCollector::snapshot(const Job& job) const
{
    json out{{"schema", "job_sched_state/v1"}, {"scope", "job"},
             {"job_id", job.JobID}, {"execution_id", job.profile_execution_id},
             {"members", 0}, {"runtime_ns", 0}, {"runqueue_ns", 0},
             {"timeslices", 0}, {"status", "unsupported"}};
    if (job.execution.pid_identities.empty()) return out;

    uint64_t runtime = 0, runqueue = 0, timeslices = 0;
    uint64_t members = 0;
    bool any_read = false;
    bool any_failed = false;
    for (const auto& identity : job.execution.pid_identities) {
        if (!live_identity(proc_root_, identity)) {
            any_failed = true;
            continue;
        }
        std::ifstream sched(std::filesystem::path(proc_root_) / std::to_string(identity.pid) / "schedstat");
        std::string a, b, c;
        if (!(sched >> a >> b >> c)) {
            any_failed = true;
            continue;
        }
        const auto r = number(a), q = number(b), t = number(c);
        if (!r || !q || !t) {
            any_failed = true;
            continue;
        }
        ++members;
        runtime += *r;
        runqueue += *q;
        timeslices += *t;
        any_read = true;
    }
    out["members"] = members;
    out["runtime_ns"] = runtime;
    out["runqueue_ns"] = runqueue;
    out["timeslices"] = timeslices;
    if (any_read) {
        const bool complete = job.execution.pid_identities_authoritative && !any_failed;
        out["status"] = complete ? "observed" : "partial";
        if (!complete) {
            out["quality"] = "partial";
            out["reason"] = job.execution.pid_identities_authoritative
                                 ? "member_read_failed"
                                 : "membership_not_authoritative";
        }
    } else {
        out["status"] = "unobserved";
    }
    return out;
}

CollectOutcome JobSchedStateCollector::collect(const Job& job, OutputContext& output)
{
    const auto doc = snapshot(job);
    if (output.enabled("document"))
        (void)output.emit("document", Document{doc});
    if (output.enabled("text"))
        (void)output.emit("text", Text{"JobSchedStateCollector job_id=" +
                                        std::to_string(job.JobID) + " status=" +
                                        doc.value("status", "unobserved") + "\n"});
    return {};
}
