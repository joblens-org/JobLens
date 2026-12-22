#include "collector/node_pressure_collectors.hpp"
#include "core/collector_execution_context.hpp"
#include "core/collector_registry.hpp"

#include <iostream>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <type_traits>

// Kept as a narrow parser seam so malformed / shifted / non-decimal rows can
// be tested without trying to replace the host's /proc filesystem.
std::optional<std::uint64_t> parse_tcp_retrans_segments(
    std::string_view header_line, std::string_view values_line);

static_assert(std::is_base_of_v<IPeriodicSystemCollector, NodeCPUPressureCollector>);
static_assert(std::is_base_of_v<IPeriodicSystemCollector, NodeMemoryPressureCollector>);
static_assert(std::is_base_of_v<IPeriodicSystemCollector, NodeBlockPressureCollector>);
static_assert(std::is_base_of_v<IPeriodicSystemCollector, NodeNetworkPressureCollector>);

static void require(bool value, const char* message)
{
    if (!value) throw std::runtime_error(message);
}

template <typename Collector>
static void check_contract(const char* name)
{
    Collector collector;
    NullSourceRegistrar sources;
    CollectorInitContext context(CollectorScope::System, sources);
    require(collector.init({}, context), "node collector init failed");
    const auto channels = collector.output_channels();
    require(channels.size() == 2 && channels[0].name == "document" &&
                channels[0].kind == OutputKind::Document &&
                channels[0].carries_observation_window &&
                channels[1].name == "text" && channels[1].kind == OutputKind::Text &&
                channels[1].carries_observation_window,
            "node collector document contract changed");
    collector.deinit();
    require(CollectorRegistry::instance().getScope(name) == CollectorScope::System,
            "node collector was not registered as System scope");
}

int main()
{
    const auto valid = parse_tcp_retrans_segments(
        "Tcp: RtoAlgorithm RtoMin RtoMax MaxConn ActiveOpens PassiveOpens "
        "AttemptFails EstabResets CurrEstab InSegs OutSegs RetransSegs InErrs "
        "OutRsts InCsumErrors",
        "Tcp: 1 200 120000 -1 20673 6596 1 1121 25 2127887 2698488 55142 2 12836 0");
    require(valid && *valid == 55142, "valid Tcp SNMP row was not parsed");

    // A malformed token must not be removed and then allow a later token to
    // slide into the RetransSegs position.
    require(!parse_tcp_retrans_segments(
                "Tcp: A RetransSegs C", "Tcp: 1 not-a-number 3 4"),
            "non-numeric SNMP token must fail closed");
    require(!parse_tcp_retrans_segments(
                "Tcp: A RetransSegs C", "Tcp: 1 2"),
            "SNMP header/value count mismatch must fail closed");
    require(!parse_tcp_retrans_segments(
                "Tcp: A RetransSegs A", "Tcp: 1 2 3"),
            "duplicate SNMP fields must fail closed");

    check_contract<NodeCPUPressureCollector>("NodeCPUPressureCollector");
    check_contract<NodeMemoryPressureCollector>("NodeMemoryPressureCollector");
    check_contract<NodeBlockPressureCollector>("NodeBlockPressureCollector");
    check_contract<NodeNetworkPressureCollector>("NodeNetworkPressureCollector");
    std::cout << "PASS node pressure collector contracts\n";
}
