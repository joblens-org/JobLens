#include "collector/job_cgroup_resource_collector.hpp"

#include "core/collector_registry.hpp"
#include "core/output_context.hpp"

#include <algorithm>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <sstream>
#include <string_view>
#include <sys/stat.h>

namespace {
using nlohmann::json;

std::optional<uint64_t> parse_uint(const std::string& value)
{
    uint64_t result = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size()) return std::nullopt;
    return result;
}

bool read_key_values(const std::filesystem::path& path, json& out,
                     std::initializer_list<std::string_view> allowed = {})
{
    std::ifstream in(path);
    if (!in) return false;
    bool valid = false;
    std::string key, value;
    while (in >> key >> value) {
        const bool known = allowed.size() == 0 ||
            std::find(allowed.begin(), allowed.end(), key) != allowed.end();
        if (known) {
            if (const auto parsed = parse_uint(value)) {
                out[key] = *parsed;
                valid = true;
            }
        }
    }
    return valid;
}

std::optional<uint64_t> read_scalar(const std::filesystem::path& path)
{
    std::ifstream in(path);
    uint64_t value = 0;
    if (!(in >> value)) return std::nullopt;
    return value;
}

std::optional<std::string> read_line(const std::filesystem::path& path)
{
    std::ifstream in(path);
    std::string value;
    if (!std::getline(in, value)) return std::nullopt;
    return value;
}

} // namespace

AUTO_REGISTER_JOB_COLLECTOR(
    JobCgroupResourceCollector,
    "Job-scoped cgroup v2 CPU, memory and I/O resource summary",
    ConfigParams{})

bool JobCgroupResourceCollector::init(const nlohmann::json&, CollectorInitContext&)
{
    return true;
}

std::vector<OutputChannel> JobCgroupResourceCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text}};
}

nlohmann::json JobCgroupResourceCollector::snapshot(const Job& job) const
{
    json out{{"schema", "job_cgroup_resource/v1"}, {"scope", "job"},
             {"job_id", job.JobID}, {"execution_id", job.profile_execution_id},
             {"status", "unsupported"}};
    const auto& scope = job.execution.cgroup_scope;
    if (!scope || scope->root.empty()) return out;
    // A path without the bind-time device/inode identity is not an execution
    // binding. Never trust it as a substitute: the directory may now belong
    // to another job after teardown/reuse.
    if (scope->device == 0 || scope->inode == 0) return out;

    struct stat st{};
    if (::stat(scope->root.c_str(), &st) != 0) {
        out["status"] = "unobserved";
        return out;
    }
    if ((scope->inode != 0 && static_cast<uint64_t>(st.st_ino) != scope->inode) ||
        (scope->device != 0 && static_cast<uint64_t>(st.st_dev) != scope->device)) {
        out["status"] = "unobserved";
        return out;
    }

    const std::filesystem::path root(scope->root);
    json cpu;
    const bool cpu_ok = read_key_values(root / "cpu.stat", cpu,
        {"usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec"});
    if (cpu_ok) {
        if (cpu.contains("usage_usec")) out["cpu_usage_usec"] = cpu["usage_usec"];
        if (cpu.contains("user_usec")) out["cpu_user_usec"] = cpu["user_usec"];
        if (cpu.contains("system_usec")) out["cpu_system_usec"] = cpu["system_usec"];
        if (cpu.contains("nr_periods")) out["cpu_nr_periods"] = cpu["nr_periods"];
        if (cpu.contains("nr_throttled")) out["cpu_nr_throttled"] = cpu["nr_throttled"];
        if (cpu.contains("throttled_usec")) out["cpu_throttled_usec"] = cpu["throttled_usec"];
    }
    if (const auto cpu_max = read_line(root / "cpu.max")) {
        std::istringstream max_fields(*cpu_max);
        std::string quota, period;
        if (max_fields >> quota && quota == "max") {
            if (max_fields >> period && parse_uint(period)) out["cpu_max"] = *cpu_max;
        } else if (parse_uint(quota) && (max_fields >> period) && parse_uint(period)) {
            out["cpu_max"] = *cpu_max;
        }
    }
    if (const auto cpu_weight = read_scalar(root / "cpu.weight")) out["cpu_weight"] = *cpu_weight;
    const auto memory_current = read_scalar(root / "memory.current");
    const auto memory_peak = read_scalar(root / "memory.peak");
    const auto memory_max = read_line(root / "memory.max");
    const auto memory_swap = read_scalar(root / "memory.swap.current");
    if (memory_current) out["memory_current_bytes"] = *memory_current;
    if (memory_peak) out["memory_peak_bytes"] = *memory_peak;
    if (memory_max && (*memory_max == "max" || parse_uint(*memory_max)))
        out["memory_max"] = *memory_max;
    if (memory_swap) out["memory_swap_current_bytes"] = *memory_swap;

    json memory_events;
    if (read_key_values(root / "memory.events", memory_events,
                        {"low", "high", "max", "oom", "oom_kill", "oom_group_kill"}))
        for (const auto& [key, value] : memory_events.items()) out["memory_event_" + key] = value;

    uint64_t io_read = 0, io_write = 0, io_read_ops = 0, io_write_ops = 0;
    bool io_ok = false;
    std::ifstream io(root / "io.stat");
    std::string line;
    while (std::getline(io, line)) {
        std::istringstream fields(line);
        std::string token, device;
        fields >> device; // major:minor; never expose it in the record
        const auto colon = device.find(':');
        if (colon == std::string::npos || !parse_uint(device.substr(0, colon)) ||
            !parse_uint(device.substr(colon + 1))) continue;
        bool line_valid = false;
        while (fields >> token) {
            const auto eq = token.find('=');
            if (eq == std::string::npos) continue;
            const auto value = parse_uint(token.substr(eq + 1));
            if (!value) continue;
            const auto key = token.substr(0, eq);
            if (key == "rbytes") io_read += *value;
            else if (key == "wbytes") io_write += *value;
            else if (key == "rios") io_read_ops += *value;
            else if (key == "wios") io_write_ops += *value;
            else continue;
            line_valid = true;
        }
        io_ok |= line_valid;
    }
    if (io_ok) {
        out["io_read_bytes"] = io_read;
        out["io_write_bytes"] = io_write;
        out["io_read_ops"] = io_read_ops;
        out["io_write_ops"] = io_write_ops;
    }
    json events;
    if (read_key_values(root / "cgroup.events", events, {"populated", "frozen"})) {
        if (events.contains("populated")) out["cgroup_populated"] = events["populated"];
        if (events.contains("frozen")) out["cgroup_frozen"] = events["frozen"];
    }
    if (cpu_ok || memory_current || memory_peak || io_ok) out["status"] = "observed";
    else out["status"] = "unobserved";
    return out;
}

CollectOutcome JobCgroupResourceCollector::collect(const Job& job, OutputContext& output)
{
    const auto doc = snapshot(job);
    if (output.enabled("document"))
        (void)output.emit("document", Document{doc});
    if (output.enabled("text"))
        (void)output.emit("text", Text{"JobCgroupResourceCollector job_id=" +
                                        std::to_string(job.JobID) + " status=" +
                                        doc.value("status", "unobserved") + "\n"});
    return {};
}
