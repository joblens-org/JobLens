#pragma once

#include "icollector.h"

#include <array>
#include <cstdint>
#include <unordered_map>

// Four low-cost, node-scoped pressure summaries.  They intentionally share
// only the lifecycle/output plumbing; each collector owns its source parser
// and counter baseline in the implementation.
class NodeCPUPressureCollector : public IPeriodicSystemCollector {
public:
    bool init(const nlohmann::json& config, CollectorInitContext& context) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    CollectOutcome collect(OutputContext& output) override;

private:
    bool initialized_ = false;
    bool have_previous_ = false;
    std::uint64_t previous_total_ = 0;
    std::uint64_t previous_idle_ = 0;
};

class NodeMemoryPressureCollector : public IPeriodicSystemCollector {
public:
    bool init(const nlohmann::json& config, CollectorInitContext& context) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    CollectOutcome collect(OutputContext& output) override;

private:
    bool initialized_ = false;
};

class NodeBlockPressureCollector : public IPeriodicSystemCollector {
public:
    bool init(const nlohmann::json& config, CollectorInitContext& context) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    CollectOutcome collect(OutputContext& output) override;

private:
    bool initialized_ = false;
    bool have_previous_ = false;
    std::unordered_map<std::string, std::array<std::uint64_t, 6>> previous_devices_;
};

class NodeNetworkPressureCollector : public IPeriodicSystemCollector {
public:
    bool init(const nlohmann::json& config, CollectorInitContext& context) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    CollectOutcome collect(OutputContext& output) override;

private:
    bool initialized_ = false;
    bool have_previous_ = false;
    std::unordered_map<std::string, std::array<std::uint64_t, 8>> previous_interfaces_;
};
