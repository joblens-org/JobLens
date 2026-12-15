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

#include "ebpf/profile_span.h"
#include <nlohmann/json.hpp>
#include <vector>

namespace profile {

struct SpanSummary {
    profile_span_stats stats{};
    std::vector<profile_span_sample> tails;
    u64 tail_omitted = 0; // budget omissions, not lost spans
    u64 faults = 0;
    bool histogram_valid = false;
    bool tails_valid = false;

    [[nodiscard]] bool partial() const noexcept;
};

// Only consume a quiescent bank of this binding. censored_on_close is from
// pending rows in a retired generation; ordinary seal/rotate never walks it.
[[nodiscard]] SpanSummary reduceSpanBank(const std::vector<profile_span_stats>& cpus,
    const profile_span_tail_bank* tail_bank, u64 faults = 0, u64 censored_on_close = 0);

// Business payload only; envelope/coverage are provided by the binding.
[[nodiscard]] nlohmann::json spanSummaryFields(const SpanSummary& summary);

} // namespace profile
