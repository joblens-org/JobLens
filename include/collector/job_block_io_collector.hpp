#pragma once

#include "collector/icollector.h"

#include <nlohmann/json_fwd.hpp>

class JobBlockIOCollector final : public IPeriodicJobCollector {
public:
    bool init(const nlohmann::json&, CollectorInitContext&) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    CollectOutcome collect(const Job&, OutputContext&) override;

    // Testable, bounded cgroup io.stat projection. The execution cgroup path is
    // an input only and is never returned to callers.
    nlohmann::json snapshot(const Job&) const;

private:
    bool initialized_ = false;
};
