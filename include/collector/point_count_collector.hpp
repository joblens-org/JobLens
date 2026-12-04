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
#pragma once

#include "collector/icollector.h"
#include "collector/profile_capture.hpp"
#include <memory>

namespace profile { class Bindings; }

class PointCountCollector final : public IPeriodicJobCollector {
public:
    PointCountCollector();
    ~PointCountCollector() override;
    bool init(const nlohmann::json&, CollectorInitContext&) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    void on_job_added(const Job&) override;
    void on_job_updated(const Job&) override;
    void on_job_removed(const Job&) override;
    CollectOutcome collect(const Job&, OutputContext&) override;
private:
    std::optional<profile::PointOptions> options_;
    std::unique_ptr<profile::Bindings> bindings_;
};
