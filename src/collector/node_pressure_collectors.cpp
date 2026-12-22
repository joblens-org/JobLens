#include "collector/node_pressure_collectors.hpp"

#include "collector/collector_utils.hpp"
#include "core/collector_execution_context.hpp"
#include "core/collector_registry.hpp"
#include "core/liveness.hpp"
#include "core/output_context.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using json = nlohmann::json;

// Parse one complete /proc/net/snmp Tcp header/value pair. This intentionally
// rejects the whole row on any malformed token or positional ambiguity: a
// missing value must never be compacted away and associated with a later field.
std::optional<std::uint64_t> parse_tcp_retrans_segments_impl(
    std::string_view header_line, std::string_view values_line)
{
    std::istringstream header{std::string(header_line)};
    std::istringstream values{std::string(values_line)};
    std::string prefix;
    if (!(header >> prefix) || prefix != "Tcp:" || !(values >> prefix) || prefix != "Tcp:")
        return std::nullopt;

    std::vector<std::string> names;
    std::string name;
    while (header >> name) names.push_back(name);
    if (names.empty()) return std::nullopt;

    struct Number {
        bool negative = false;
        std::uint64_t magnitude = 0;
    };
    std::vector<Number> numbers;
    std::string token;
    while (values >> token) {
        bool negative = false;
        std::string_view digits(token);
        if (!digits.empty() && digits.front() == '-') {
            negative = true;
            digits.remove_prefix(1);
        }
        if (digits.empty()) return std::nullopt;
        for (const char ch : digits)
            if (ch < '0' || ch > '9') return std::nullopt;
        std::uint64_t magnitude = 0;
        const auto parsed = std::from_chars(digits.data(), digits.data() + digits.size(), magnitude, 10);
        if (parsed.ec != std::errc{} || parsed.ptr != digits.data() + digits.size())
            return std::nullopt;
        numbers.push_back({negative, magnitude});
    }
    if (numbers.size() != names.size()) return std::nullopt;

    std::unordered_set<std::string> seen;
    std::size_t retrans_index = names.size();
    for (std::size_t i = 0; i < names.size(); ++i) {
        if (!seen.insert(names[i]).second) return std::nullopt;
        if (names[i] == "RetransSegs") retrans_index = i;
    }
    if (retrans_index == names.size() || numbers[retrans_index].negative)
        return std::nullopt;
    return numbers[retrans_index].magnitude;
}

struct Quality {
    std::string state = "observed";
    std::vector<std::string> missing;

    void miss(const std::string& source)
    {
        if (state == "observed") state = "partial";
        missing.push_back(source);
    }

    void unsupported(const std::string& source)
    {
        state = "unsupported";
        missing.push_back(source);
    }

    json document() const
    {
        json result{{"state", state}};
        if (!missing.empty()) result["missing_sources"] = missing;
        return result;
    }
};

std::string read_text(const char* path)
{
    std::ifstream input(path);
    if (!input) return {};
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

bool read_pressure(const char* path, json& pressure, bool& malformed)
{
    malformed = false;
    std::ifstream input(path);
    if (!input) return false;
    pressure = json::object();
    std::string line;
    while (std::getline(input, line)) {
        std::istringstream fields(line);
        std::string kind;
        if (!(fields >> kind)) continue;
        if (kind != "some" && kind != "full") malformed = true;
        json row = json::object();
        std::string field;
        while (fields >> field) {
            const auto equals = field.find('=');
            if (equals == std::string::npos || equals == 0 || equals + 1 >= field.size()) {
                malformed = true;
                continue;
            }
            const auto key = field.substr(0, equals);
            const auto value = field.substr(equals + 1);
            try {
                std::size_t used = 0;
                if (key == "total") {
                    const auto parsed = std::stoull(value, &used);
                    if (used != value.size()) throw std::invalid_argument("trailing total");
                    row[key] = parsed;
                } else {
                    const auto parsed = std::stod(value, &used);
                    if (used != value.size()) throw std::invalid_argument("trailing pressure");
                    row[key] = parsed;
                }
            } catch (...) {
                malformed = true;
            }
        }
        if (row.empty()) malformed = true;
        pressure[kind] = std::move(row);
    }
    return !pressure.empty();
}

json node_identity()
{
    char hostname[256] = {};
    const std::string host = ::gethostname(hostname, sizeof(hostname) - 1) == 0
                                 ? std::string(hostname)
                                 : std::string{};
    const std::string boot = read_boot_id();
    json result{{"hostname", host}, {"boot_id", boot}};
    result["identity_quality"] = (!host.empty() && !boot.empty()) ? "observed" : "partial";
    return result;
}

json envelope(const Clock::time_point begin, const Clock::time_point end,
              Quality quality, json metrics)
{
    const auto begin_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                              begin.time_since_epoch()).count();
    const auto end_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            end.time_since_epoch()).count();
    json result{
        {"scope", "node"},
        {"node", node_identity()},
        {"window", {{"begin_monotonic_ns", begin_ns},
                     {"end_monotonic_ns", end_ns},
                     {"duration_ns", std::max<std::int64_t>(0, end_ns - begin_ns)}}},
        {"data_quality", quality.state},
        {"quality", quality.document()},
        {"metrics", std::move(metrics)},
    };
    return result;
}

bool init_system(bool& initialized, CollectorInitContext& context)
{
    if (initialized || context.scope() != CollectorScope::System) return false;
    initialized = true;
    return true;
}

CollectOutcome emit_document(OutputContext& output, json document,
                             const Clock::time_point begin, const Clock::time_point end)
{
    const auto serialized = document.dump();
    if (output.enabled("document")) {
        (void)output.emit("document", Document{document},
                          ObservationWindow{begin, end});
    }
    if (output.enabled("text")) {
        (void)output.emit("text", Text{serialized + "\n"},
                          ObservationWindow{begin, end});
    }
    return {};
}

bool parse_cpu(const std::string& text, std::array<std::uint64_t, 10>& fields)
{
    std::istringstream input(text);
    std::string label;
    if (!(input >> label) || label != "cpu") return false;
    std::size_t count = 0;
    while (count < fields.size() && (input >> fields[count])) ++count;
    return count >= 8;
}

bool parse_u64(const std::string& value, std::uint64_t& output)
{
    try {
        std::size_t used = 0;
        output = std::stoull(value, &used);
        return used == value.size();
    } catch (...) {
        return false;
    }
}

} // namespace

// Narrow parser seam used by the integration test; the collector itself calls
// the internal implementation below so this does not become a runtime API.
std::optional<std::uint64_t> parse_tcp_retrans_segments(
    std::string_view header_line, std::string_view values_line)
{
    return parse_tcp_retrans_segments_impl(header_line, values_line);
}

AUTO_REGISTER_SYSTEM_COLLECTOR(
    NodeCPUPressureCollector,
    "Node-scoped CPU utilization and PSI pressure summary")
AUTO_REGISTER_SYSTEM_COLLECTOR(
    NodeMemoryPressureCollector,
    "Node-scoped memory utilization and PSI pressure summary")
AUTO_REGISTER_SYSTEM_COLLECTOR(
    NodeBlockPressureCollector,
    "Node-scoped block-device throughput, queue and PSI pressure summary")
AUTO_REGISTER_SYSTEM_COLLECTOR(
    NodeNetworkPressureCollector,
    "Node-scoped network interface throughput, error and drop summary")

bool NodeCPUPressureCollector::init(const nlohmann::json&, CollectorInitContext& context)
{
    return init_system(initialized_, context);
}

void NodeCPUPressureCollector::deinit() noexcept
{
    initialized_ = false;
    have_previous_ = false;
    previous_total_ = previous_idle_ = 0;
}

std::vector<OutputChannel> NodeCPUPressureCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text, true}};
}

CollectOutcome NodeCPUPressureCollector::collect(OutputContext& output)
{
    if (!initialized_) return {CollectState::Failed, "NodeCPUPressureCollector not initialized"};
    const auto begin = Clock::now();
    Quality quality;
    json metrics = json::object();

    std::array<std::uint64_t, 10> cpu{};
    if (!parse_cpu(read_text("/proc/stat"), cpu)) {
        quality.unsupported("/proc/stat");
    } else {
        const std::uint64_t total = std::accumulate(cpu.begin(), cpu.end(), std::uint64_t{0});
        const std::uint64_t idle = cpu[3] + cpu[4];
        json current{{"user_jiffies", cpu[0]}, {"nice_jiffies", cpu[1]},
                     {"system_jiffies", cpu[2]}, {"idle_jiffies", cpu[3]},
                     {"iowait_jiffies", cpu[4]}, {"irq_jiffies", cpu[5]},
                     {"softirq_jiffies", cpu[6]}, {"steal_jiffies", cpu[7]},
                     {"guest_jiffies", cpu[8]}, {"guest_nice_jiffies", cpu[9]},
                     {"total_jiffies", total}};
        if (have_previous_ && total > previous_total_ && idle >= previous_idle_) {
            const auto total_delta = total - previous_total_;
            const auto busy_delta = total_delta - std::min(total_delta, idle - previous_idle_);
            current["utilization_pct"] = 100.0 * static_cast<double>(busy_delta) /
                                          static_cast<double>(total_delta);
            current["rate_quality"] = "observed";
        } else {
            current["rate_quality"] = "unobserved";
        }
        metrics["cpu"] = std::move(current);
        previous_total_ = total;
        previous_idle_ = idle;
        have_previous_ = true;
    }

    json pressure;
    bool pressure_malformed = false;
    if (read_pressure("/proc/pressure/cpu", pressure, pressure_malformed)) metrics["pressure"] = std::move(pressure);
    else quality.unsupported("/proc/pressure/cpu");
    if (pressure_malformed) quality.miss("/proc/pressure/cpu:malformed");
    const auto end = Clock::now();
    return emit_document(output, envelope(begin, end, std::move(quality), std::move(metrics)), begin, end);
}

bool NodeMemoryPressureCollector::init(const nlohmann::json&, CollectorInitContext& context)
{
    return init_system(initialized_, context);
}

void NodeMemoryPressureCollector::deinit() noexcept { initialized_ = false; }

std::vector<OutputChannel> NodeMemoryPressureCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text, true}};
}

CollectOutcome NodeMemoryPressureCollector::collect(OutputContext& output)
{
    if (!initialized_) return {CollectState::Failed, "NodeMemoryPressureCollector not initialized"};
    const auto begin = Clock::now();
    Quality quality;
    json metrics = json::object();
    std::ifstream input("/proc/meminfo");
    std::uint64_t total = 0, available = 0, free = 0, buffers = 0, cached = 0;
    bool saw_total = false, saw_available = false, saw_free = false;
    bool saw_buffers = false, saw_cached = false;
    if (!input) {
        quality.unsupported("/proc/meminfo");
    } else {
        std::string line;
        while (std::getline(input, line)) {
            std::istringstream fields(line);
            std::string key, unit;
            std::uint64_t value = 0;
            if (!(fields >> key >> value)) continue;
            fields >> unit;
            if (!unit.empty() && unit != "kB") continue;
            if (unit == "kB") value *= 1024;
            if (key == "MemTotal:") { total = value; saw_total = true; }
            else if (key == "MemAvailable:") { available = value; saw_available = true; }
            else if (key == "MemFree:") { free = value; saw_free = true; }
            else if (key == "Buffers:") { buffers = value; saw_buffers = true; }
            else if (key == "Cached:") { cached = value; saw_cached = true; }
        }
        if (!saw_total) quality.unsupported("/proc/meminfo:MemTotal");
        else {
            json memory{{"total_bytes", total}};
            if (saw_available) memory["available_bytes"] = available;
            else quality.miss("/proc/meminfo:MemAvailable");
            if (saw_free) memory["free_bytes"] = free;
            else quality.miss("/proc/meminfo:MemFree");
            if (saw_buffers) memory["buffers_bytes"] = buffers;
            else quality.miss("/proc/meminfo:Buffers");
            if (saw_cached) memory["cached_bytes"] = cached;
            else quality.miss("/proc/meminfo:Cached");
            if (saw_available && available <= total) memory["used_bytes"] = total - available;
            metrics["memory"] = std::move(memory);
        }
    }
    json pressure;
    bool pressure_malformed = false;
    if (read_pressure("/proc/pressure/memory", pressure, pressure_malformed)) metrics["pressure"] = std::move(pressure);
    else quality.unsupported("/proc/pressure/memory");
    if (pressure_malformed) quality.miss("/proc/pressure/memory:malformed");
    const auto end = Clock::now();
    return emit_document(output, envelope(begin, end, std::move(quality), std::move(metrics)), begin, end);
}

bool NodeBlockPressureCollector::init(const nlohmann::json&, CollectorInitContext& context)
{
    return init_system(initialized_, context);
}

void NodeBlockPressureCollector::deinit() noexcept
{
    initialized_ = false;
    have_previous_ = false;
    previous_devices_.clear();
}

std::vector<OutputChannel> NodeBlockPressureCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text, true}};
}

CollectOutcome NodeBlockPressureCollector::collect(OutputContext& output)
{
    if (!initialized_) return {CollectState::Failed, "NodeBlockPressureCollector not initialized"};
    const auto begin = Clock::now();
    Quality quality;
    json metrics = json::object();
    json devices = json::array();
    std::unordered_map<std::string, std::array<std::uint64_t, 6>> current_devices;
    std::array<std::uint64_t, 6> node_totals{};
    bool comparable = false;
    std::ifstream input("/proc/diskstats");
    std::string line;
    if (!input) {
        quality.unsupported("/proc/diskstats");
    } else {
        while (std::getline(input, line)) {
            std::istringstream fields(line);
            std::uint64_t major = 0, minor = 0;
            std::string name;
            std::array<std::uint64_t, 11> values{};
            if (!(fields >> major >> minor >> name)) continue;
            bool valid = true;
            for (auto& value : values) if (!(fields >> value)) { valid = false; break; }
            if (!valid) { quality.miss("/proc/diskstats:malformed"); continue; }
            // read/write sectors are 512-byte units; keep the original
            // operation and time counters as well as byte totals.
            std::array<std::uint64_t, 6> current{
                values[0], values[2], values[4], values[6], values[9], values[8]};
            current_devices[name] = current;
            for (std::size_t i = 0; i < node_totals.size(); ++i) node_totals[i] += current[i];
            json device{{"name", name}, {"read_ops_total", current[0]},
                        {"read_bytes_total", current[1] * 512ULL},
                        {"write_ops_total", current[2]},
                        {"write_bytes_total", current[3] * 512ULL},
                        {"io_time_ms_total", current[4]}, {"in_flight", current[5]}};
            const auto previous = previous_devices_.find(name);
            if (have_previous_ && previous != previous_devices_.end()) {
                bool monotonic = true;
                // The first five fields are cumulative disk counters.  The
                // sixth (in_flight) is a queue depth and may legitimately
                // decrease between samples, so it is never delta-compared.
                for (std::size_t i = 0; i < 5; ++i)
                    monotonic = monotonic && current[i] >= previous->second[i];
                if (monotonic) {
                    comparable = true;
                    device["read_ops_delta"] = current[0] - previous->second[0];
                    device["read_bytes_delta"] = (current[1] - previous->second[1]) * 512ULL;
                    device["write_ops_delta"] = current[2] - previous->second[2];
                    device["write_bytes_delta"] = (current[3] - previous->second[3]) * 512ULL;
                    device["io_time_ms_delta"] = current[4] - previous->second[4];
                } else {
                    quality.miss("/proc/diskstats:counter_reset");
                }
            }
            devices.push_back(std::move(device));
        }
        if (devices.empty()) quality.unsupported("/proc/diskstats:empty");
        else {
            metrics["devices"] = std::move(devices);
            metrics["node"] = {
                {"read_ops_total", node_totals[0]},
                {"read_bytes_total", node_totals[1] * 512ULL},
                {"write_ops_total", node_totals[2]},
                {"write_bytes_total", node_totals[3] * 512ULL},
                {"io_time_ms_total", node_totals[4]},
                {"in_flight", node_totals[5]},
            };
        }
    }
    json pressure;
    bool pressure_malformed = false;
    if (read_pressure("/proc/pressure/io", pressure, pressure_malformed)) metrics["pressure"] = std::move(pressure);
    else quality.unsupported("/proc/pressure/io");
    if (pressure_malformed) quality.miss("/proc/pressure/io:malformed");
    metrics["rate_quality"] = comparable ? "observed" : "unobserved";
    previous_devices_ = std::move(current_devices);
    have_previous_ = !previous_devices_.empty();
    const auto end = Clock::now();
    return emit_document(output, envelope(begin, end, std::move(quality), std::move(metrics)), begin, end);
}

bool NodeNetworkPressureCollector::init(const nlohmann::json&, CollectorInitContext& context)
{
    return init_system(initialized_, context);
}

void NodeNetworkPressureCollector::deinit() noexcept
{
    initialized_ = false;
    have_previous_ = false;
    previous_interfaces_.clear();
}

std::vector<OutputChannel> NodeNetworkPressureCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text, true}};
}

CollectOutcome NodeNetworkPressureCollector::collect(OutputContext& output)
{
    if (!initialized_) return {CollectState::Failed, "NodeNetworkPressureCollector not initialized"};
    const auto begin = Clock::now();
    Quality quality;
    json metrics = json::object();
    json interfaces = json::array();
    std::unordered_map<std::string, std::array<std::uint64_t, 8>> current_interfaces;
    std::array<std::uint64_t, 8> node_totals{};
    bool comparable = false;
    std::ifstream input("/proc/net/dev");
    std::string line;
    if (!input) {
        quality.unsupported("/proc/net/dev");
    } else {
        while (std::getline(input, line)) {
            const auto colon = line.find(':');
            if (colon == std::string::npos) continue;
            std::string name = line.substr(0, colon);
            name.erase(0, name.find_first_not_of(" \t"));
            name.erase(name.find_last_not_of(" \t") + 1);
            std::istringstream fields(line.substr(colon + 1));
            std::array<std::uint64_t, 16> values{};
            bool valid = true;
            for (auto& value : values) if (!(fields >> value)) { valid = false; break; }
            if (!valid || name.empty()) { quality.miss("/proc/net/dev:malformed"); continue; }
            std::array<std::uint64_t, 8> current{values[0], values[1], values[2], values[3],
                                                  values[8], values[9], values[10], values[11]};
            current_interfaces[name] = current;
            for (std::size_t i = 0; i < node_totals.size(); ++i) node_totals[i] += current[i];
            json iface{{"name", name}, {"rx_bytes_total", current[0]},
                       {"rx_packets_total", current[1]}, {"rx_errors_total", current[2]},
                       {"rx_drops_total", current[3]}, {"tx_bytes_total", current[4]},
                       {"tx_packets_total", current[5]}, {"tx_errors_total", current[6]},
                       {"tx_drops_total", current[7]}};
            const auto previous = previous_interfaces_.find(name);
            if (have_previous_ && previous != previous_interfaces_.end()) {
                const bool traffic_monotonic = current[0] >= previous->second[0] &&
                                               current[1] >= previous->second[1] &&
                                               current[4] >= previous->second[4] &&
                                               current[5] >= previous->second[5];
                if (traffic_monotonic) {
                    comparable = true;
                    iface["rx_bytes_delta"] = current[0] - previous->second[0];
                    iface["rx_packets_delta"] = current[1] - previous->second[1];
                    iface["tx_bytes_delta"] = current[4] - previous->second[4];
                    iface["tx_packets_delta"] = current[5] - previous->second[5];
                    const bool errors_monotonic = current[2] >= previous->second[2] &&
                                                  current[6] >= previous->second[6];
                    const bool drops_monotonic = current[3] >= previous->second[3] &&
                                                 current[7] >= previous->second[7];
                    if (errors_monotonic) {
                        iface["errors_delta"] = (current[2] - previous->second[2]) +
                                                  (current[6] - previous->second[6]);
                    } else {
                        quality.miss("/proc/net/dev:error_counter_reset");
                    }
                    if (drops_monotonic) {
                        iface["drops_delta"] = (current[3] - previous->second[3]) +
                                                (current[7] - previous->second[7]);
                    } else {
                        quality.miss("/proc/net/dev:drop_counter_reset");
                    }
                } else {
                    quality.miss("/proc/net/dev:traffic_counter_reset");
                }
            }
            interfaces.push_back(std::move(iface));
        }
        if (interfaces.empty()) quality.unsupported("/proc/net/dev:empty");
        else {
            metrics["interfaces"] = std::move(interfaces);
            metrics["node"] = {
                {"rx_bytes_total", node_totals[0]}, {"rx_packets_total", node_totals[1]},
                {"rx_errors_total", node_totals[2]}, {"rx_drops_total", node_totals[3]},
                {"tx_bytes_total", node_totals[4]}, {"tx_packets_total", node_totals[5]},
                {"tx_errors_total", node_totals[6]}, {"tx_drops_total", node_totals[7]},
            };
        }
    }

    // TCP retransmission counters are node totals, not per-connection data.
    std::ifstream snmp("/proc/net/snmp");
    std::string headers, values_line;
    bool tcp_found = false;
    bool snmp_malformed = false;
    if (!snmp) {
        quality.unsupported("/proc/net/snmp");
    }
    while (snmp && std::getline(snmp, line)) {
        if (line.rfind("Tcp:", 0) != 0) continue;
        tcp_found = true;
        if (!std::getline(snmp, values_line)) { snmp_malformed = true; break; }
        const auto retrans = parse_tcp_retrans_segments_impl(line, values_line);
        if (retrans) metrics["tcp_retrans_segments_total"] = *retrans;
        else snmp_malformed = true;
        break;
    }
    if (snmp_malformed) quality.miss("/proc/net/snmp:malformed");
    if (!tcp_found) quality.miss("/proc/net/snmp:Tcp.RetransSegs");
    metrics["rate_quality"] = comparable ? "observed" : "unobserved";
    previous_interfaces_ = std::move(current_interfaces);
    have_previous_ = !previous_interfaces_.empty();
    const auto end = Clock::now();
    return emit_document(output, envelope(begin, end, std::move(quality), std::move(metrics)), begin, end);
}
