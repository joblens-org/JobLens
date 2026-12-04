// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "collector/icollector.h"

#include <memory>

class JobFlamegraphCollector : public IPeriodicJobCollector {
public:
    JobFlamegraphCollector();
    ~JobFlamegraphCollector() override;
    bool init(const nlohmann::json& config, CollectorInitContext& context) override;
    CollectOutcome collect(const Job&, OutputContext&) override;
    void on_job_updated(const Job&) override;
    void on_job_removed(const Job&) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;

private:
    struct State;
    std::unique_ptr<State> state_;
};
