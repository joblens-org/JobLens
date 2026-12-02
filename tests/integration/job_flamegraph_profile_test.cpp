// SPDX-License-Identifier: Apache-2.0
#include "collector/job_flamegraph_profile.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <cstring>
#include <iostream>
#include <set>
#include <sstream>
#include <stdexcept>

namespace f = joblens::flamegraph;
using nlohmann::json;

namespace {
void check(bool ok, const char* why)
{
    if (!ok) throw std::runtime_error(why);
}

jf_sample sample(uint64_t job = 10, uint64_t cookie = 20, uint64_t epoch = 1)
{
    jf_sample s{};
    s.job_id = job;
    s.cookie = cookie;
    s.member_epoch = epoch;
    s.tgid = 73;
    s.weight = 7;
    std::memcpy(s.comm, "own", 4);
    s.user_frames = 2;
    s.user[0].status = BPF_STACK_BUILD_ID_VALID;
    s.user[0].build_id[0] = 0x21;
    s.user[0].offset = 0x55;
    s.user[1].status = BPF_STACK_BUILD_ID_VALID;
    s.user[1].build_id[0] = 0x12;
    s.user[1].offset = 0x10;
    s.kernel_frames = 1;
    s.kernel[0] = 0xffffffffffff0101ULL;
    return s;
}

f::KernelSymbols symbols()
{
    std::istringstream data("ffffffffffff0100 T _stext\n"
                            "ffffffffffff0100 t wait\n"
                            "ffffffffffff0110 T next_fn\n"
                            "ffffffffffff0200 T _etext\n"
                            "ffffffffffff0300 T foreign [test_module]\n");
    return f::KernelSymbols::read(data);
}

void format_stack()
{
    f::Windows windows;
    windows.bind(10, 20, 1);
    auto event = sample();
    check(windows.add(&event, sizeof(event), symbols()), "own sample did not reach its job window");
    auto snapshot = windows.take(10);
    check(snapshot.folded() == "own;u:1200000000000000000000000000000000000000+0x10;"
                               "u:2100000000000000000000000000000000000000+0x55;k:wait 7\n",
          "folded stack did not reverse leaf-to-root frames within spaces or preserve the wait symbol");
    check(snapshot.total_weight == 7 && windows.take(10).folded().empty(), "window replayed a sample");
}

void window_isolation()
{
    f::Windows windows;
    windows.bind(10, 20, 1); // A's turn drains B's record first
    windows.bind(11, 21, 1);
    auto old_b = sample(11, 21);
    check(windows.add(&old_b, sizeof(old_b), {}), "B did not accumulate during A's drain");
    check(windows.take(10).folded().empty(), "A output contains B's data");
    windows.erase(11);
    windows.bind(11, 22, 1);
    check(!windows.add(&old_b, sizeof(old_b), {}), "queued old attachment was admitted");
    check(windows.take(11).folded().empty(), "B's old buffered window was replayed");
    auto b = sample(11, 22);
    b.weight = 2;
    check(windows.add(&b, sizeof(b), {}), "current B was not admitted");
    windows.bind(11, 22, 0); // stale same-PID membership is now disabled
    check(!windows.add(&b, sizeof(b), {}), "disabled membership was admitted");
    windows.bind(11, 22, 2);
    check(!windows.add(&b, sizeof(b), {}), "stale membership epoch was admitted");
    check(windows.take(11).folded().empty(), "old membership buffer was replayed");
    b.member_epoch = 2;
    check(windows.add(&b, sizeof(b), {}) && windows.take(11).total_weight == 2, "new B was not admitted");
}

void clips_and_sanitizes()
{
    f::Windows windows;
    windows.bind(10, 20, 1);
    for (uint64_t i = 0; i < 65; ++i) {
        auto event = sample();
        std::memcpy(event.comm, "own;bad\n! ", 11);
        event.user[0].offset = i;
        event.user[1].status = BPF_STACK_BUILD_ID_IP;
        event.user[1].ip = 0x4242424242;
        event.kernel[0] = 0xffffffffffff0308ULL; // never expose a raw/module kernel IP
        check(windows.add(&event, sizeof(event), symbols()), "valid capped input rejected");
    }
    const auto snap = windows.take(10);
    const auto folded = snap.folded();
    check(std::count(folded.begin(), folded.end(), '\n') == 65 && snap.total_weight == 455,
          "cardinality cap lost weight or admitted too many rows");
    check(snap.clipped_weight == 7 && folded.find("[other-stacks] 7\n") != std::string::npos,
          "cap did not report overflow weight");
    check(folded.find("own;bad") == std::string::npos && folded.find("4242424242") == std::string::npos &&
          folded.find("ffff") == std::string::npos && folded.find("[kernel-unresolved]") != std::string::npos,
          "folded output leaked control characters or raw virtual addresses");
    auto event = sample();
    event.user_frames = 0;
    event.kernel_frames = 0;
    check(windows.add(&event, sizeof(event), symbols()), "missing stacks were not observable");
    const auto missing = windows.take(10);
    check(missing.unresolved_samples == 1 && missing.folded() == "own;[no-stack] 7\n",
          "missing stack looked like a valid captured stack");
}

void rejects_bad_records()
{
    f::Windows windows;
    windows.bind(10, 20, 1);
    auto event = sample();
    check(!windows.add(&event, sizeof(event) - 1, {}), "truncated record accepted");
    event.user_frames = 17;
    check(!windows.add(&event, sizeof(event), {}), "out-of-bounds depth accepted");
    event.user_frames = 1;
    event.weight = 0;
    check(!windows.add(&event, sizeof(event), {}), "zero weight accepted");
    event = sample(99, 20);
    check(!windows.add(&event, sizeof(event), {}), "foreign job accepted");
    check(windows.take(10).folded().empty(), "invalid inputs changed real output");
}

void config()
{
    const auto on = f::Options::parse({{"mode", "oncpu"}, {"sample_hz", "31"}});
    const auto off = f::Options::parse({{"mode", "offcpu"}, {"pending_limit", 12}});
    check(on.mode == f::Mode::OnCpu && on.sample_hz == 31 &&
          off.mode == f::Mode::OffCpu && off.min_block_us == 1000 && off.pending_limit == 12,
          "valid YAML-scalar options did not select their intended modes");
    for (const json& bad : {json{{"mode", "other"}}, json{{"mode", "oncpu"}, {"sample_hz", 100}},
             json{{"mode", "oncpu"}, {"sample_hz", true}}, json{{"mode", "oncpu"}, {"sample_hz", "33hz"}},
             json{{"mode", "offcpu"}, {"sample_hz", 5}}, json{{"mode", "oncpu"}, {"pending_limit", 12}}}) {
        bool rejected = false;
        try { (void)f::Options::parse(bad); }
        catch (const std::invalid_argument&) { rejected = true; }
        check(rejected, "invalid/wrong-mode option accepted");
    }
    check(f::online_cpus("0-2,5,8-9") == std::vector<int>({0, 1, 2, 5, 8, 9}),
          "sparse online CPU set was not preserved");
}

void failed_admission_releases_capacity()
{
    // Two jobs, one remaining kernel member slot. Partial A must not hold
    // that slot while disarmed; B fits without needing a detach or a restart.
    f::VerifiedMembers a, b;
    std::set<uint32_t> slots;
    bool a_armed = false, b_armed = false, failed = false;
    const auto reserve = [&](uint32_t pid, uint64_t) {
        if (!slots.count(pid) && slots.size() == 1) throw std::runtime_error("map full");
        slots.insert(pid);
    };
    const auto release = [&](uint32_t pid) { slots.erase(pid); };
    try {
        f::replace_members(a, {{101, 1}, {102, 1}}, reserve, release, [&] { a_armed = true; });
    } catch (const std::runtime_error&) {
        failed = true;
    }
    check(failed && !a_armed && slots.empty() && a.empty(), "failed attachment retained a kernel member slot");
    f::replace_members(b, {{201, 1}}, reserve, release, [&] { b_armed = true; });
    check(b_armed && slots == std::set<uint32_t>{201}, "control job could not use the slot returned by failed A");
}

void validates_kernel_stack_inputs()
{
    check(jf_sleep_state(1) && jf_sleep_state(2) && !jf_sleep_state(0) &&
          !jf_sleep_state(256) && !jf_sleep_state(257) && !jf_sleep_state(16),
          "runnable/preempted or exited task treated as a blocking sleep");
    check(jf_frames(-14, 8, 16) == 0 && jf_frames(7, 8, 16) == 0 &&
          jf_frames(136, 8, 16) == 0 && jf_frames(64, 32, 16) == 2,
          "invalid signed helper byte count became a valid stack depth");
}

void verifies_scope_and_retirement()
{
    check(f::eligible_member(22, 13, "boot", "boot") &&
          !f::eligible_member(22, 13, "old-boot", "boot") &&
          !f::eligible_member(22, 0, "boot", "boot"), "unbound/rebooted membership accepted");
    check(jf_job_candidate(7, 0) == 7 && jf_job_candidate(7, 7) == 7 &&
          jf_job_candidate(7, 8) == 0 && jf_job_candidate(0, 8) == 0,
          "conflicting or cgroup-only (possibly a Slurm sibling) evidence accepted");
    const jf_member member{2, 16};
    check(jf_member_matches(&member, 2, 16) && !jf_member_matches(&member, 3, 16) &&
          !jf_member_matches(&member, 2, 17) && !jf_member_matches(&member, 0, 16),
          "removed or recycled process accepted");
    const jf_pending_key old{4, 100, 479, 0};
    const jf_pending_key new_tid{5, 300, 479, 0};
    check(f::reap_pending(old, false, &new_tid, 1000) && !f::reap_pending(new_tid, true, &new_tid, 1000),
          "reclamation would affect replacement state for a reused TID");
    check(!f::reap_pending(old, true, nullptr, 1000) && f::reap_pending(old, true, nullptr, 260000100),
          "pending start publication grace was not respected");
}
} // namespace

int main()
{
    struct { const char* name; void (*run)(); } cases[] = {
        {"folded", format_stack}, {"isolation", window_isolation}, {"caps", clips_and_sanitizes},
        {"validity", rejects_bad_records}, {"config", config}, {"scope", verifies_scope_and_retirement},
        {"kernel-inputs", validates_kernel_stack_inputs}, {"admission-rollback", failed_admission_releases_capacity},
    };
    bool failed = false;
    for (const auto& test : cases) {
        try { test.run(); std::cout << "PASS job_flamegraph/" << test.name << '\n'; }
        catch (const std::exception& ex) {
            std::cerr << "FAIL job_flamegraph/" << test.name << ": " << ex.what() << '\n';
            failed = true;
        }
    }
    return failed ? 1 : 0;
}
