#pragma once

#include "collector/icollector.h"

class JobCgroupResourceCollector final : public IPeriodicJobCollector {
public:
    bool init(const nlohmann::json& config, CollectorInitContext&) override;
    void deinit() noexcept override {}
    std::vector<OutputChannel> output_channels() const override;
    CollectOutcome collect(const Job&, OutputContext&) override;

    // Exposed for fixture-backed truth tests; collect() uses the same path.
    nlohmann::json snapshot(const Job&) const;
};
