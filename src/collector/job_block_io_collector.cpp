#include "collector/job_block_io_collector.hpp"

#include "core/collector_registry.hpp"
#include "core/output_context.hpp"

#include <algorithm>
#include <charconv>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <sys/stat.h>

using json = nlohmann::json;

AUTO_REGISTER_JOB_COLLECTOR(
    JobBlockIOCollector,
    "Controlled job block I/O summary; block issue/complete tracing is capability-gated",
    ConfigParams{
        {"freq", "Sampling frequency in Hz"},
        {"event_source", "Reserved block_rq_issue/block_rq_complete source (unsupported until available)"},
    })

namespace {

struct DeviceCounters {
    uint64_t read_bytes = 0;
    uint64_t write_bytes = 0;
    uint64_t discard_bytes = 0;
    uint64_t read_ios = 0;
    uint64_t write_ios = 0;
    uint64_t discard_ios = 0;
    bool has_read_bytes = false;
    bool has_write_bytes = false;
    bool has_discard_bytes = false;
    bool has_read_ios = false;
    bool has_write_ios = false;
    bool has_discard_ios = false;
};

bool parse_u64(std::string_view text, uint64_t& value)
{
    if (text.empty()) return false;
    const char* begin = text.data();
    const char* end = begin + text.size();
    auto result = std::from_chars(begin, end, value, 10);
    return result.ec == std::errc{} && result.ptr == end;
}

json operation(std::string_view name, uint64_t bytes, uint64_t ios)
{
    return {{"op", std::string(name)}, {"bytes", bytes}, {"requests", ios}};
}

bool parse_device_id(std::string_view text)
{
    const auto colon = text.find(':');
    if (colon == std::string_view::npos || colon == 0 || colon + 1 >= text.size() ||
        text.find(':', colon + 1) != std::string_view::npos)
        return false;
    uint64_t major = 0, minor = 0;
    return parse_u64(text.substr(0, colon), major) &&
           parse_u64(text.substr(colon + 1), minor);
}

bool parse_io_stat_row(const std::string& line, std::string& device, DeviceCounters& counters)
{
    std::istringstream row(line);
    if (!(row >> device) || !parse_device_id(device)) return false;

    DeviceCounters parsed;
    bool valid_field = false;
    std::string token;
    while (row >> token) {
        const auto split = token.find('=');
        if (split == std::string::npos || split == 0 || split + 1 >= token.size()) continue;
        const auto key = std::string_view(token).substr(0, split);
        uint64_t value = 0;
        if (!parse_u64(std::string_view(token).substr(split + 1), value)) continue;
        if (key == "rbytes") {
            parsed.read_bytes = value;
            parsed.has_read_bytes = true;
        } else if (key == "wbytes") {
            parsed.write_bytes = value;
            parsed.has_write_bytes = true;
        } else if (key == "dbytes") {
            parsed.discard_bytes = value;
            parsed.has_discard_bytes = true;
        } else if (key == "rios") {
            parsed.read_ios = value;
            parsed.has_read_ios = true;
        } else if (key == "wios") {
            parsed.write_ios = value;
            parsed.has_write_ios = true;
        } else if (key == "dios") {
            parsed.discard_ios = value;
            parsed.has_discard_ios = true;
        } else {
            continue;
        }
        valid_field = true;
    }
    if (!valid_field) return false;
    counters = parsed;
    return true;
}

} // namespace

bool JobBlockIOCollector::init(const json&, CollectorInitContext&)
{
    // There is currently no shared block_rq_issue/block_rq_complete producer in
    // the node agent. Keep the collector attachable so every sample reports an
    // explicit unsupported/partial state instead of silently fabricating zeroes.
    initialized_ = true;
    return true;
}

void JobBlockIOCollector::deinit() noexcept
{
    initialized_ = false;
}

std::vector<OutputChannel> JobBlockIOCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text}};
}

json JobBlockIOCollector::snapshot(const Job& job) const
{
    json result{
        {"schema", "job_block_io/v1"},
        {"kind", "summary"},
        {"scope", "job"},
        {"job_id", job.JobID},
        {"execution_id", job.profile_execution_id},
        {"execution_scope", "cgroup"},
        {"event_source", "block_rq_issue_complete"},
        {"devices", json::array()},
        {"latency_histogram", {{"state", "unsupported"}, {"buckets", json::array()}}},
        {"errors", {{"state", "unsupported"}, {"count", nullptr}}},
        {"loss", {{"state", "unsupported"}, {"count", nullptr}}},
    };

    const auto& scope = job.execution.cgroup_scope;
    if (!scope || scope->root.empty()) {
        result["status"] = "unsupported";
        result["data_quality"] = "unsupported";
        result["reason"] = "execution cgroup is unavailable";
        return result;
    }

    struct stat scope_stat{};
    if (!scope->device || !scope->inode || ::stat(scope->root.c_str(), &scope_stat) != 0 ||
        !S_ISDIR(scope_stat.st_mode) ||
        static_cast<uint64_t>(scope_stat.st_dev) != scope->device ||
        static_cast<uint64_t>(scope_stat.st_ino) != scope->inode) {
        result["status"] = "unsupported";
        result["data_quality"] = "unsupported";
        result["reason"] = "execution cgroup identity could not be verified";
        return result;
    }

    std::ifstream input(scope->root + "/io.stat");
    if (!input) {
        result["status"] = "unsupported";
        result["data_quality"] = "unsupported";
        result["reason"] = "execution cgroup io.stat is unavailable";
        return result;
    }

    std::map<std::string, DeviceCounters> devices;
    bool valid_row = false;
    std::string line;
    while (std::getline(input, line)) {
        std::string device;
        DeviceCounters counters;
        if (!parse_io_stat_row(line, device, counters)) continue;
        valid_row = true;
        auto& aggregate = devices[device];
        if (counters.has_read_bytes) {
            aggregate.read_bytes = counters.read_bytes;
            aggregate.has_read_bytes = true;
        }
        if (counters.has_write_bytes) {
            aggregate.write_bytes = counters.write_bytes;
            aggregate.has_write_bytes = true;
        }
        if (counters.has_discard_bytes) {
            aggregate.discard_bytes = counters.discard_bytes;
            aggregate.has_discard_bytes = true;
        }
        if (counters.has_read_ios) {
            aggregate.read_ios = counters.read_ios;
            aggregate.has_read_ios = true;
        }
        if (counters.has_write_ios) {
            aggregate.write_ios = counters.write_ios;
            aggregate.has_write_ios = true;
        }
        if (counters.has_discard_ios) {
            aggregate.discard_ios = counters.discard_ios;
            aggregate.has_discard_ios = true;
        }
    }

    if (!valid_row) {
        result["status"] = "unobserved";
        result["data_quality"] = "unobserved";
        result["reason"] = "cgroup io.stat is empty or malformed";
        return result;
    }

    for (const auto& [device, counters] : devices) {
        json operations = json::array();
        if (counters.has_read_bytes || counters.has_read_ios)
            operations.push_back(operation("read", counters.read_bytes, counters.read_ios));
        if (counters.has_write_bytes || counters.has_write_ios)
            operations.push_back(operation("write", counters.write_bytes, counters.write_ios));
        if (counters.has_discard_bytes || counters.has_discard_ios)
            operations.push_back(operation("discard", counters.discard_bytes, counters.discard_ios));
        result["devices"].push_back({{"device", device}, {"operations", std::move(operations)}});
    }

    result["status"] = "partial";
    result["data_quality"] = "partial";
    result["reason"] = "cgroup io.stat bytes are available; block issue/complete tracing is unsupported";
    return result;
}

CollectOutcome JobBlockIOCollector::collect(const Job& job, OutputContext& output)
{
    if (!initialized_) return {CollectState::Failed, "JobBlockIOCollector not initialized"};
    const auto data = snapshot(job);
    if (output.enabled("document")) (void)output.emit("document", Document{data});
    if (output.enabled("text")) {
        std::ostringstream text;
        text << "JobBlockIOCollector job_id=" << job.JobID
             << " execution_id=" << job.profile_execution_id
             << " status=" << data.at("status").get<std::string>()
             << " devices=" << data.at("devices").size()
             << " event_source=block_rq_issue_complete\n";
        (void)output.emit("text", Text{text.str()});
    }
    return {};
}
