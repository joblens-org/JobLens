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

#include <atomic>
#include <iostream>
#include <limits>
#include <map>
#include <stdexcept>
#include <thread>
#include <set>

namespace {

#define CHECK(condition) do { \
    if (!(condition)) throw std::runtime_error("line " + std::to_string(__LINE__) + ": " #condition); \
} while (false)

constexpr auto function = PROFILE_SPAN_FUNCTION_X86_64;
constexpr auto usdt = PROFILE_SPAN_USDT;
constexpr auto begin = PROFILE_SPAN_BEGIN;
constexpr auto end = PROFILE_SPAN_END;
constexpr auto retire = PROFILE_SPAN_RETIRE;
constexpr u64 u64max = std::numeric_limits<u64>::max();

// The test controls task identity, the active window and map presence. The
// actual transition, elapsed time, accounting and reducer are production code.
class Fixture {
public:
    enum profile_span_result observe(u32 tid, u64 birth, enum profile_span_event event, u64 now,
                                     u64 sp = 0, u32 slot = 0, unsigned cpu = 0)
    {
        auto key = std::pair{tid, birth};
        auto& pending = frames[key];
        auto result = profile_span_step(&pending, event, mode, slot, now, sp);
        auto& stats = bank.at(cpu);
        if (profile_span_account(&stats, event, result, &pending, now, tail_ns)) {
            const profile_span_sample sample{birth, pending.begin_ns, now, tid, slot};
            profile_span_keep_tail(&tails, &sample);
        }
        if (pending.phase == PROFILE_SPAN_EMPTY) frames.erase(key);
        return result;
    }

    profile::SpanSummary seal(u64 fault = 0, u64 censored_on_close = 0)
    {
        auto out = profile::reduceSpanBank(bank, &tails, fault, censored_on_close);
        bank.assign(2, {});
        tails = {};
        return out;
    }

    enum profile_span_mode mode = function;
    u64 tail_ns = 0;

private:
    std::map<std::pair<u32, u64>, profile_span_pending> frames;
    std::vector<profile_span_stats> bank{2};
    profile_span_tail_bank tails{};
};

void interleaved_threads_and_completion_window()
{
    Fixture f;
    CHECK(f.observe(1, 10, begin, 10, 100) == PROFILE_SPAN_STARTED);
    CHECK(f.observe(2, 12, begin, 12, 200, 1) == PROFILE_SPAN_STARTED);
    auto first = f.seal();
    auto first_json = profile::spanSummaryFields(first);
    CHECK(first.stats.begins == 2 && first.stats.completed == 0);
    CHECK(first_json.at("min_ns").is_null() && first_json.at("max_ns").is_null());
    CHECK(first_json.at("first_contribution_ns").is_null());
    CHECK(f.observe(1, 10, end, 50, 108, 0, 1) == PROFILE_SPAN_COMPLETED);
    CHECK(f.observe(2, 12, end, 92, 208, 1) == PROFILE_SPAN_COMPLETED);
    auto complete = f.seal();
    const auto& s = complete.stats;
    CHECK(s.begins == 0 && s.ends == 2 && s.completed == 2);
    CHECK(s.first_begin_ns == 10 && s.sum_ns == 120 && s.min_ns == 40 && s.max_ns == 80);
    CHECK(s.hist[6] == 1 && s.hist[7] == 1 && complete.histogram_valid && !complete.partial());
    auto json = profile::spanSummaryFields(complete);
    CHECK(json.at("first_contribution_ns") == "10");
    CHECK(json.at("hist").at("bins") == nlohmann::json::parse(R"([[6,"1"],[7,"1"]])"));
    CHECK(f.seal().stats.completed == 0);
}

void recursion_missing_return_and_thread_local_quarantine()
{
    Fixture f;
    f.observe(1, 10, begin, 10, 200);
    CHECK(f.observe(1, 10, begin, 20, 100) == PROFILE_SPAN_OVERLAP);
    // The inner call never returns. The outer's otherwise matching SP must
    // not turn into a pair, nor may a later call on this key recover it.
    CHECK(f.observe(1, 10, end, 50, 208) == PROFILE_SPAN_IGNORED);
    CHECK(f.observe(1, 10, begin, 60, 200) == PROFILE_SPAN_IGNORED);
    CHECK(f.observe(1, 10, end, 70, 208) == PROFILE_SPAN_IGNORED);
    f.observe(2, 20, begin, 70, 200);
    CHECK(f.observe(2, 20, end, 90, 208) == PROFILE_SPAN_COMPLETED);
    auto s = f.seal();
    CHECK(s.stats.overlap == 1 && s.stats.ignored == 3 && s.stats.completed == 1 && s.partial());
    CHECK(f.observe(1, 10, retire, 95) == PROFILE_SPAN_ERASED);
}

void mismatches_and_birth_identity()
{
    Fixture f;
    CHECK(f.observe(1, 10, end, 10, 108) == PROFILE_SPAN_ORPHAN);
    f.observe(1, 10, begin, 20, 100);
    CHECK(f.observe(1, 11, end, 30, 108) == PROFILE_SPAN_ORPHAN);
    CHECK(f.observe(1, 10, end, 31, 100) == PROFILE_SPAN_MISMATCH);
    CHECK(f.observe(1, 10, end, 32, 108) == PROFILE_SPAN_IGNORED);
    f.observe(1, 11, begin, 40, 200);
    CHECK(f.observe(1, 11, end, 39, 208) == PROFILE_SPAN_MISMATCH);
    CHECK(f.observe(2, 20, begin, 40, u64max - 7) == PROFILE_SPAN_MISMATCH);
    f.observe(3, 30, begin, 40, 200);
    CHECK(f.observe(3, 30, end, 42, 208, 1) == PROFILE_SPAN_MISMATCH);
    auto s = f.seal();
    CHECK(s.stats.orphan_end == 2 && s.stats.mismatch == 4 && s.stats.ignored == 1);
    CHECK(s.stats.completed == 0 && s.partial());
}

void usdt_zero_span_and_exit_censorship()
{
    Fixture f;
    f.mode = usdt;
    f.observe(1, 10, begin, 10, 107);
    CHECK(f.observe(2, 20, end, 20, 999) == PROFILE_SPAN_ORPHAN);
    CHECK(f.observe(1, 11, retire, 30) == PROFILE_SPAN_IGNORED);
    CHECK(f.observe(1, 10, retire, 30) == PROFILE_SPAN_CENSORED);
    CHECK(f.observe(1, 10, retire, 31) == PROFILE_SPAN_IGNORED);
    f.observe(1, 11, begin, 40, 321);
    CHECK(f.observe(1, 11, end, 40, 999) == PROFILE_SPAN_COMPLETED);
    auto s = f.seal();
    CHECK(s.stats.censored == 1 && s.stats.completed == 1 && s.stats.hist[0] == 1);
    CHECK(s.stats.orphan_end == 1 && s.stats.ignored == 0 && s.partial());
    CHECK(profile::spanSummaryFields(s).at("min_ns") == "0");
    CHECK(f.seal(0, 3).stats.censored == 3); // Frozen-map close reconciliation.
}

void tail_threshold_and_cap_do_not_reduce_histogram()
{
    Fixture f;
    f.tail_ns = 1000;
    for (u32 i = 1; i <= 40; ++i) {
        f.observe(i, i, begin, 100, 100);
        f.observe(i, i, end, i <= 3 ? 1099 : 1100, 108, 0, i % 2);
    }
    auto s = f.seal();
    CHECK(s.stats.completed == 40 && s.stats.hist[10] == 40 && s.histogram_valid);
    CHECK(s.stats.tail_qualified == 37 && s.tails.size() == 32 && s.tail_omitted == 5);
    CHECK(s.tails.front().tid == 4 && s.tails.back().tid == 35 && !s.partial());
    CHECK(f.seal().tails.empty());
    f.tail_ns = 0;
    f.observe(1, 1, begin, 100, 100);
    f.observe(1, 1, end, 100000, 108);
    const auto off = f.seal();
    CHECK(off.stats.completed == 1 && off.stats.tail_qualified == 0 && off.tails.empty());
}

void contended_tail_reservations()
{
    profile_span_tail_bank bank{};
    std::atomic<unsigned> ready{0};
    std::atomic<bool> release{false};
    std::vector<std::thread> writers;
    for (u32 i = 0; i < 8; ++i) {
        writers.emplace_back([i, &ready, &release, &bank] {
            ++ready;
            while (!release.load(std::memory_order_acquire)) std::this_thread::yield();
            for (u32 j = 1; j <= 8; ++j) {
                const auto tid = i * 8 + j;
                const profile_span_sample sample{tid, 10, 50, tid, i};
                profile_span_keep_tail(&bank, &sample);
            }
        });
    }
    while (ready.load() != writers.size()) std::this_thread::yield();
    release.store(true, std::memory_order_release);
    for (auto& writer : writers) writer.join();
    CHECK(bank.used == PROFILE_SPAN_TAIL_LIMIT);
    std::set<u32> tids;
    for (const auto& sample : bank.samples) {
        CHECK(sample.tid > 0 && sample.tid <= 64 && sample.birth_ns == sample.tid);
        CHECK(sample.begin_ns == 10 && sample.end_ns == 50);
        CHECK(tids.insert(sample.tid).second);
    }
}

void overflow_inconsistent_data_and_capture_faults()
{
    CHECK(profile_span_bucket(0) == 0);
    for (unsigned bit = 0; bit < 64; ++bit) {
        const auto threshold = u64{1} << bit;
        CHECK(profile_span_bucket(threshold) == bit + 1);
        CHECK(profile_span_bucket(threshold - 1) == bit);
    }
    CHECK(profile_span_bucket(u64max) == 64);
    Fixture f;
    f.mode = usdt;
    f.observe(1, 1, begin, 0);
    f.observe(1, 1, end, u64max);
    f.observe(2, 2, begin, 1);
    f.observe(2, 2, end, 2);
    auto saturated = f.seal(PROFILE_SPAN_FAULT_PENDING_FULL);
    profile_span_stats lost{};
    profile_span_pending untracked{};
    CHECK(!profile_span_account(&lost, begin, PROFILE_SPAN_MAP_FULL, &untracked, 20, 1));
    CHECK(lost.begins == 1 && lost.pending_full == 1 && !lost.completed && !lost.tail_qualified);
    CHECK(saturated.stats.sum_ns == u64max && saturated.stats.hist[64] == 1);
    CHECK(saturated.stats.hist[1] == 1 && saturated.histogram_valid && saturated.partial());
    auto fields = profile::spanSummaryFields(saturated);
    CHECK(fields.at("quality").at("sum_overflow") == true);
    CHECK(fields.at("quality").at("faults").at(0) == "pending_full");

    std::vector<profile_span_stats> cpus(2);
    cpus[0].completed = 1;
    CHECK(!profile::reduceSpanBank(cpus, nullptr).histogram_valid);
    cpus[0] = {};
    cpus[0].sum_ns = u64max;
    cpus[1].sum_ns = 1;
    auto merged = profile::reduceSpanBank(cpus, nullptr);
    CHECK(merged.stats.sum_ns == u64max && (merged.stats.overflow & PROFILE_SPAN_SUM_OVERFLOW));
    CHECK(profile::reduceSpanBank({}, nullptr).partial()); // no CPU data is not zero

    cpus.assign(2, {});
    cpus[0].completed = 1;
    cpus[0].hist[0] = 1;
    cpus[0].tail_qualified = 1;
    profile_span_tail_bank bad{};
    bad.used = PROFILE_SPAN_TAIL_LIMIT + 1;
    CHECK(!profile::reduceSpanBank(cpus, &bad).tails_valid);
    bad.used = 1; // zero-filled row cannot be returned as a tail
    auto invalid_tail = profile::reduceSpanBank(cpus, &bad);
    CHECK(!invalid_tail.tails_valid && invalid_tail.tails.empty());
}

} // namespace

int main()
{
    try {
        interleaved_threads_and_completion_window();
        recursion_missing_return_and_thread_local_quarantine();
        mismatches_and_birth_identity();
        usdt_zero_span_and_exit_censorship();
        tail_threshold_and_cap_do_not_reduce_histogram();
        contended_tail_reservations();
        overflow_inconsistent_data_and_capture_faults();
        std::cout << "PASS: 7 profile span groups\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "FAIL: " << ex.what() << '\n';
        return 1;
    }
}
