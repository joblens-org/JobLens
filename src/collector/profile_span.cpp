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
#include "collector/profile_span.hpp"

#include <algorithm>
#include <string>

namespace profile {

bool SpanSummary::partial() const noexcept
{
    return faults || !histogram_valid || !tails_valid || stats.overflow || stats.orphan_end ||
           stats.overlap || stats.mismatch || stats.ignored || stats.censored || stats.pending_full;
}

SpanSummary reduceSpanBank(const std::vector<profile_span_stats>& cpus,
    const profile_span_tail_bank* tail_bank, u64 faults, u64 censored_on_close)
{
    SpanSummary summary;
    summary.faults = faults;
    auto& dst = summary.stats;
    dst.censored = censored_on_close;
    auto addCount = [&dst](u64& field, u64 n) {
        profile_span_add(&field, n, &dst.overflow, PROFILE_SPAN_COUNT_OVERFLOW);
    };
    for (const auto& cpu : cpus) {
        if (cpu.completed) {
            dst.min_ns = dst.completed ? std::min(dst.min_ns, cpu.min_ns) : cpu.min_ns;
            dst.max_ns = std::max(dst.max_ns, cpu.max_ns);
            dst.first_begin_ns = dst.completed ? std::min(dst.first_begin_ns, cpu.first_begin_ns) : cpu.first_begin_ns;
            dst.last_end_ns = std::max(dst.last_end_ns, cpu.last_end_ns);
        }
        dst.overflow |= cpu.overflow;
        addCount(dst.begins, cpu.begins);
        addCount(dst.ends, cpu.ends);
        addCount(dst.completed, cpu.completed);
        profile_span_add(&dst.sum_ns, cpu.sum_ns, &dst.overflow, PROFILE_SPAN_SUM_OVERFLOW);
        addCount(dst.orphan_end, cpu.orphan_end);
        addCount(dst.overlap, cpu.overlap);
        addCount(dst.mismatch, cpu.mismatch);
        addCount(dst.ignored, cpu.ignored);
        addCount(dst.censored, cpu.censored);
        addCount(dst.pending_full, cpu.pending_full);
        addCount(dst.tail_qualified, cpu.tail_qualified);
        for (unsigned i = 0; i < PROFILE_SPAN_BUCKETS; ++i) addCount(dst.hist[i], cpu.hist[i]);
    }
    u64 hist_total = 0;
    for (const u64 count : dst.hist) addCount(hist_total, count);
    summary.histogram_valid = !cpus.empty() && !(dst.overflow & PROFILE_SPAN_COUNT_OVERFLOW) &&
                              hist_total == dst.completed;

    const auto expected = std::min<u64>(dst.tail_qualified, PROFILE_SPAN_TAIL_LIMIT);
    summary.tail_omitted = dst.tail_qualified - expected;
    summary.tails_valid = dst.tail_qualified <= dst.completed &&
                          (tail_bank ? tail_bank->used == expected : expected == 0);
    if (summary.tails_valid && tail_bank) {
        for (u64 i = 0; i < expected; ++i) {
            const auto& sample = tail_bank->samples[i];
            if (!sample.tid || !sample.birth_ns || sample.begin_ns > sample.end_ns ||
                sample.begin_ns < dst.first_begin_ns || sample.end_ns > dst.last_end_ns) {
                summary.tails_valid = false;
                summary.tails.clear();
                break;
            }
            summary.tails.push_back(sample);
        }
    }
    return summary;
}

nlohmann::json spanSummaryFields(const SpanSummary& s)
{
    using nlohmann::json;
    const auto& a = s.stats;
    auto bins = json::array();
    for (unsigned i = 0; i < PROFILE_SPAN_BUCKETS; ++i) {
        if (a.hist[i]) bins.push_back(json::array({i, std::to_string(a.hist[i])}));
    }
    auto faults = json::array();
    if (s.faults & PROFILE_SPAN_FAULT_PENDING_FULL) faults.push_back("pending_full");
    if (s.faults & PROFILE_SPAN_FAULT_THREAD_IDENTITY) faults.push_back("thread_identity_unavailable");
    if (s.faults & PROFILE_SPAN_FAULT_BANK_CLAIM) faults.push_back("bank_claim_failed");
    if (s.faults & PROFILE_SPAN_FAULT_PENDING_MAP) faults.push_back("pending_map_error");
    if (s.faults & PROFILE_SPAN_FAULT_MEMBER_LOST) faults.push_back("member_lost");
    if (s.faults & PROFILE_SPAN_FAULT_UNSUPPORTED_ABI) faults.push_back("unsupported_function_abi");
    auto hasCompletion = [&](u64 value) -> json {
        return a.completed ? json(std::to_string(value)) : json(nullptr);
    };
    return {{"begins", std::to_string(a.begins)}, {"ends", std::to_string(a.ends)},
            {"completed", std::to_string(a.completed)}, {"sum_ns", std::to_string(a.sum_ns)},
            {"min_ns", hasCompletion(a.min_ns)}, {"max_ns", hasCompletion(a.max_ns)},
            {"first_contribution_ns", hasCompletion(a.first_begin_ns)},
            {"last_contribution_ns", hasCompletion(a.last_end_ns)},
            {"hist", {{"unit", "ns"}, {"bins", std::move(bins)}}},
            {"tail_qualified", std::to_string(a.tail_qualified)}, {"tail_kept", std::to_string(s.tails.size())},
            {"tail_omitted", std::to_string(s.tail_omitted)},
            {"quality", {{"partial", s.partial()}, {"histogram_valid", s.histogram_valid},
                         {"tails_valid", s.tails_valid}, {"orphan_end", std::to_string(a.orphan_end)},
                         {"overlap", std::to_string(a.overlap)}, {"mismatch", std::to_string(a.mismatch)},
                         {"ignored", std::to_string(a.ignored)}, {"censored", std::to_string(a.censored)},
                         {"pending_full", std::to_string(a.pending_full)},
                         {"count_overflow", bool(a.overflow & PROFILE_SPAN_COUNT_OVERFLOW)},
                         {"sum_overflow", bool(a.overflow & PROFILE_SPAN_SUM_OVERFLOW)},
                         {"faults", std::move(faults)}}}};
}

} // namespace profile
