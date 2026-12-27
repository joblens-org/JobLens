// SPDX-License-Identifier: Apache-2.0
#include "collector/job_flamegraph_profile.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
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

void initial_waits()
{
    namespace fs = std::filesystem;
    char path[] = "/tmp/jl-waits-XXXXXX";
    check(mkdtemp(path), "create proc fixture");
    struct Cleanup {
        fs::path root;
        ~Cleanup() { std::error_code ec; fs::remove_all(root, ec); }
    } tmp{path};
    const auto proc = tmp.root / "73", tasks = proc / "task";
    const auto write = [](const fs::path& dir, char state) {
        fs::create_directories(dir);
        std::ofstream stat(dir / "stat");
        stat << dir.filename().string() << " (a ) b) " << state;
        for (int i = 4; i < 22; ++i) stat << " 0";
        stat << " 33\n";
    };
    write(proc, 'R');
    write(tasks / "73", 'R');
    write(tmp.root / "74/task/74", 'S');
    const f::VerifiedMembers members{{73,33}};
    auto s = f::scanInitialWaits(members, path);
    check(s.complete && s.runnable == 1 && !s.ambiguousEmpty(), "unrelated sleeper or false partial");
    write(tasks / "75", 'D');
    write(tasks / "76", 'S');
    s = f::scanInitialWaits(members, path);
    check(s.complete && s.sleeping == 1 && s.uninterruptible == 1 && s.ambiguousEmpty(),
          "count non-leader waits without extrapolating durations");
    s = f::scanInitialWaits({{73,44}}, path);
    check(!s.complete && !s.sleeping && !s.uninterruptible && s.ambiguousEmpty(), "PID reuse");
    fs::remove(tasks / "76/stat");
    check(!f::scanInitialWaits(members, path).complete, "vanished thread is not a zero");
}

jf_ring_sample sample(uint64_t job = 10, uint64_t cookie = 20, uint64_t epoch = 1)
{
    jf_ring_sample record{};
    auto& s = record.sample;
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
    return record;
}

jf_ring_sample timed_sample(uint64_t begin_ns, uint64_t end_ns, uint64_t job = 10,
                            uint64_t cookie = 20, uint64_t epoch = 1)
{
    auto s = sample(job, cookie, epoch);
    s.observed_begin_ns = begin_ns;
    s.observed_end_ns = end_ns;
    s.sample.weight = begin_ns == end_ns ? 1 : end_ns - begin_ns;
    return s;
}

void check_observed(const f::Snapshot& snapshot, uint64_t begin_ns, uint64_t end_ns, const char* why)
{
    check(snapshot.observed && snapshot.observed->begin_ns == begin_ns &&
          snapshot.observed->end_ns == end_ns, why);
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

void kernel_symbol_boundaries()
{
    std::istringstream table("0000 T hidden\n"
                             "0001 T before\n"
                             "1000 T _stext\n"
                             "  1010\tt\twait_fn  \n"
                             "1011 t module_fn [module]\n"
                             "1012 tbroken\n"
                             "1013 D data\n"
                             "1020 W weak_fn\n"
                             "2000 T _etext\n");
    const auto parsed = f::KernelSymbols::read(table);
    check(parsed.resolve(0x1).empty() && parsed.resolve(0x2000).empty(), "resolved outside core text");
    check(parsed.resolve(0x101f) == "wait_fn", "module, invalid row or data displaced a core symbol");
    check(parsed.resolve(0x1020) == "weak_fn", "weak text symbol missing");
    std::istringstream masked("0000 T _stext\n0000 T _etext\n");
    check(f::KernelSymbols::read(masked).resolve(1).empty(), "address masking must remain unknown");
}

profile::FrameIndex codeRanges()
{
    profile::FrameIndex index;
    index.add(73, {0x21}, {{0, 512}});
    index.add(73, {0x12}, {{16, 32}});
    return index;
}

void bad_user_offsets()
{
    f::Windows windows;
    windows.bind(10, 20, 1, codeRanges());
    auto event = timed_sample(100, 107);
    event.sample.kernel_frames = 0;
    event.sample.user_frames = 1;
    event.sample.user[0].offset = 0xffffffffffc00000ULL;
    check(windows.add(&event, sizeof(event), symbols()), "invalid frame lost its sample");
    auto s = windows.take(10);
    using namespace joblens::capture;
    check(s.invalid_user_offset_samples == 1 && s.unresolved_user_samples == 0 &&
          s.qualityFlags({}) == stack_resolution_degraded, "bad offset is not producer loss");
    check(s.folded() == "own;[user-unresolved] 7\n" && s.frameRefs().empty() &&
          s.unresolved_samples == 1 && s.total_weight == 7, "wrapped ELF offset reached a hotspot");
    event.sample.user[0].offset = 512;
    event.sample.user_frames = 2;
    check(windows.add(&event, sizeof(event), symbols()), "mixed user frames");
    auto mixed = windows.take(10);
    check(mixed.frameRefs().size() == 1 && mixed.frameRefs()[0]["offset"] == "0x10" &&
          !mixed.unresolved_samples && mixed.invalid_user_offset_samples == 1,
          "bad frame hid the valid caller or segment end was accepted");
    windows.bind(10, 20, 2, {});
    event.sample.member_epoch = 2;
    check(windows.add(&event, sizeof(event), symbols()), "new member binding");
    check(windows.take(10).unverified_user_samples == 1, "reused previous executable ranges");
    jf_losses loss{};
    loss.ring_full = 1;
    check(f::Snapshot{}.qualityFlags(loss) == producer_loss, "ring overflow not separated");
    check(mixed.qualityFlags(loss) == (producer_loss | stack_resolution_degraded), "mixed fault lost");
    loss = {};
    loss.stack_unavailable = 1;
    check(f::Snapshot{}.qualityFlags(loss) == stack_resolution_degraded, "missing stack counted as lost sample");
}

void format_stack()
{
    f::Windows windows;
    windows.bind(10, 20, 1, codeRanges());
    auto event = sample();
    check(windows.add(&event, sizeof(event), symbols()), "own sample did not reach its job window");
    auto snapshot = windows.take(10);
    check(snapshot.folded() == "own;u:1200000000000000000000000000000000000000+0x10;"
                               "u:2100000000000000000000000000000000000000+0x55;k:wait 7\n",
          "folded stack did not reverse leaf-to-root frames within spaces or preserve the wait symbol");
    const auto refs = snapshot.frameRefs();
    check(refs.is_array() && refs.size() == 2 && refs[0]["offset_kind"] == "elf_file_offset" &&
          refs[0]["build_id"].get<std::string>().size() == 40 && refs[0]["offset"] == "0x10",
          "structured user frame references did not preserve build-id and offset semantics");
    check(snapshot.total_weight == 7 && windows.take(10).folded().empty(), "window replayed a sample");
}

void folded_observation_window()
{
    f::Windows windows;
    windows.bind(10, 20, 1, codeRanges());
    auto point = timed_sample(180, 180);
    auto late = timed_sample(150, 260);
    auto early = timed_sample(100, 140);
    std::memcpy(late.sample.comm, "late", 5);
    for (auto* event : {&point, &late, &early}) {
        event->sample.user_frames = event->sample.kernel_frames = 0;
        check(windows.add(event, sizeof(*event), {}), "valid timed sample was not folded");
    }
    const auto snapshot = windows.take(10);
    check(snapshot.folded() == "late;[no-stack] 110\nown;[no-stack] 41\n" && snapshot.total_weight == 151,
          "adding observation changed mixed point/wait folded weights");
    check_observed(snapshot, 100, 260, "mixed folded contributions lost their min/max observation");
    check(!windows.take(10).observed, "take replayed observation bounds");
}

void window_isolation()
{
    f::Windows windows;
    windows.bind(10, 20, 1, codeRanges()); // A's turn drains B's record first
    windows.bind(11, 21, 1, codeRanges());
    auto old_b = timed_sample(10, 17, 11, 21);
    check(windows.add(&old_b, sizeof(old_b), {}), "B did not accumulate during A's drain");
    const auto empty_a = windows.take(10);
    check(empty_a.folded().empty(), "A output contains B's data");
    check(!empty_a.observed, "B gave the empty A window observation bounds");
    const auto a = timed_sample(171, 171);
    check(windows.add(&a, sizeof(a), {}), "current A was not admitted");
    windows.erase(11);
    windows.bind(11, 22, 1, codeRanges());
    check(!windows.add(&old_b, sizeof(old_b), {}), "queued old attachment was admitted");
    const auto new_cookie = windows.take(11);
    check(new_cookie.folded().empty(), "B's old buffered window was replayed");
    check(!new_cookie.observed, "B's replaced cookie leaked observation bounds");
    auto b = timed_sample(200, 202, 11, 22);
    check(windows.add(&b, sizeof(b), {}), "current B was not admitted");
    windows.bind(11, 22, 0, codeRanges()); // stale same-PID membership is now disabled
    check(!windows.add(&b, sizeof(b), {}), "disabled membership was admitted");
    windows.bind(11, 22, 2, codeRanges());
    check(!windows.add(&b, sizeof(b), {}), "stale membership epoch was admitted");
    const auto new_epoch = windows.take(11);
    check(new_epoch.folded().empty(), "old membership buffer was replayed");
    check(!new_epoch.observed, "B's replaced epoch leaked observation bounds");
    const auto new_b = timed_sample(350, 352, 11, 22, 2);
    check(windows.add(&new_b, sizeof(new_b), {}), "new B was not admitted");
    old_b.sample.member_epoch = 2;
    check(!windows.add(&old_b, sizeof(old_b), {}) && !windows.add(&b, sizeof(b), {}),
          "stale cookie or epoch was admitted into a nonempty window");
    const auto current_b = windows.take(11);
    check(current_b.total_weight == 2, "new B's weight changed");
    check_observed(current_b, 350, 352, "stale cookie or epoch changed B's bounds");
    check_observed(windows.take(10), 171, 171, "A's point bounds changed during B's rebind and take");
}

void clips_and_sanitizes()
{
    f::Windows windows;
    windows.bind(10, 20, 1, codeRanges());
    for (uint64_t i = 0; i < 65; ++i) {
        const auto begin = i == 64 ? 30 : 100 + i;
        auto event = timed_sample(begin, begin + 7);
        std::memcpy(event.sample.comm, "own;bad\n! ", 11);
        event.sample.user[0].offset = i;
        event.sample.user[1].status = BPF_STACK_BUILD_ID_IP;
        event.sample.user[1].ip = 0x4242424242;
        event.sample.kernel[0] = 0xffffffffffff0308ULL; // never expose a raw/module kernel IP
        check(windows.add(&event, sizeof(event), symbols()), "valid capped input rejected");
    }
    const auto snap = windows.take(10);
    const auto folded = snap.folded();
    check(std::count(folded.begin(), folded.end(), '\n') == 65 && snap.total_weight == 455,
          "cardinality cap lost weight or admitted too many rows");
    check(snap.qualityFlags({}) == (joblens::capture::stack_clipped |
          joblens::capture::stack_resolution_degraded), "other-stacks is not a lost sample");
    check(snap.clipped_weight == 7 && folded.find("[other-stacks] 7\n") != std::string::npos,
          "cap did not report overflow weight");
    check_observed(snap, 30, 170, "clipped contribution did not extend observation bounds");
    check(folded.find("own;bad") == std::string::npos && folded.find("4242424242") == std::string::npos &&
          folded.find("ffff") == std::string::npos && folded.find("[kernel-unresolved]") != std::string::npos,
          "folded output leaked control characters or raw virtual addresses");
    auto event = sample();
    event.sample.user_frames = 0;
    event.sample.kernel_frames = 0;
    check(windows.add(&event, sizeof(event), symbols()), "missing stacks were not observable");
    const auto missing = windows.take(10);
    check(missing.unresolved_samples == 1 && missing.folded() == "own;[no-stack] 7\n",
          "missing stack looked like a valid captured stack");
}

void rejects_bad_records()
{
    f::Windows windows;
    windows.bind(10, 20, 1, codeRanges());
    auto event = sample();
    check(!windows.add(&event, sizeof(event) - 1, {}), "truncated record accepted");
    check(!windows.add(&event.sample, sizeof(event.sample), {}), "old untimed ring layout accepted");
    event.sample.user_frames = JF_USER_DEPTH + 2;
    check(!windows.add(&event, sizeof(event), {}), "out-of-bounds depth accepted");
    event.sample.user_frames = 1;
    event.sample.weight = 0;
    check(!windows.add(&event, sizeof(event), {}), "zero weight accepted");
    event = sample(99, 20);
    check(!windows.add(&event, sizeof(event), {}), "foreign job accepted");
    check(windows.take(10).folded().empty(), "invalid inputs changed real output");
}

void unproven_observation_is_not_timed()
{
    constexpr auto unrepresentable = std::numeric_limits<uint64_t>::max();
    const std::pair<uint64_t, uint64_t> bad_bounds[] = {
        {0, 0}, {0, 7}, {8, 0}, {8, 7}, {unrepresentable - 7, unrepresentable},
        {8, 8}, {8, 10}, // contradict the recorded weight of seven
    };
    const auto point = timed_sample(500, 500);
    for (const auto& [begin, end] : bad_bounds) {
        for (const bool good_first : {false, true}) {
            f::Windows windows;
            windows.bind(10, 20, 1, codeRanges());
            if (good_first) check(windows.add(&point, sizeof(point), {}), "valid first sample rejected");
            auto bad = sample();
            bad.observed_begin_ns = begin;
            bad.observed_end_ns = end;
            check(windows.add(&bad, sizeof(bad), {}), "bad time lost a legacy folded contribution");
            check(windows.add(&point, sizeof(point), {}), "valid subsequent sample rejected");
            const auto snapshot = windows.take(10);
            check(snapshot.total_weight == (good_first ? 9u : 8u) && !snapshot.observed,
                  "partially proven folded window was reported as timed or lost weight");
            check(windows.add(&point, sizeof(point), {}), "valid sample in fresh window rejected");
            check_observed(windows.take(10), 500, 500, "invalid timestamp poisoned a later window");
        }
    }
}

void config()
{
    const auto on = f::Options::parse({{"mode", "oncpu"}, {"sample_hz", "31"}});
    const auto off = f::Options::parse({{"mode", "offcpu"}, {"pending_limit", 12}});
    check(on.mode == f::Mode::OnCpu && on.sample_hz == 31 &&
          off.mode == f::Mode::OffCpu && off.min_block_us == 1000 && off.pending_limit == 12,
          "valid YAML-scalar options did not select their intended modes");
    for (const json& bad : {json{{"mode","oncpu"},{"user_depth",65}},
             json{{"mode","offcpu"},{"kernel_depth",0}},json{{"mode", "other"}}, json{{"mode", "oncpu"}, {"sample_hz", 100}},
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

void depth_and_chunks()
{
    auto options = f::Options::parse({{"mode","oncpu"},{"user_depth",16},{"kernel_depth","4"}});
    f::Windows small(options);
    small.bind(10,20,1, codeRanges());
    auto a = timed_sample(1,1);
    a.sample.user_frames = 16;
    a.sample.kernel_frames = 4;
    for (auto& u : a.sample.user) u = a.sample.user[0];
    check(small.add(&a,sizeof(a),symbols()), "exact fit rejected");
    check(!small.take(10).stack_at_limit_samples, "exact fit called a truncation");
    a.sample.user_frames++;
    a.sample.kernel_frames++;
    a.sample.user[16].offset = 0xdeadbeef;
    a.sample.user[2].status = BPF_STACK_BUILD_ID_IP;
    check(small.add(&a,sizeof(a),symbols()), "long stack rejected");
    auto cut = small.take(10);
    check(cut.qualityFlags({}) == (joblens::capture::stack_truncated |
          joblens::capture::stack_resolution_degraded), "depth and IP fallback were conflated");
    check(cut.stack_at_limit_samples == 1 && cut.user_depth_exceeded == 1 &&
          cut.kernel_depth_exceeded == 1 && cut.unresolved_user_samples == 1 &&
          cut.unresolved_samples == 0 && cut.frameRefs().size() == 15 &&
          cut.folded().find("deadbeef") == std::string::npos, "lookahead/partial frame diagnostic");

    f::Windows deep({},256);
    deep.bind(10,20,1, codeRanges());
    for (unsigned i=0; i<170; ++i) {
        auto event = timed_sample(1+i,1+i);
        auto& row = event.sample;
        row.user_frames = 64;
        row.user[0].offset = i;
        for (auto& u : row.user) u = row.user[0];
        check(deep.add(&event,sizeof(event),symbols()), "deep sample rejected");
    }
    auto snapshot = deep.take(10);
    uint64_t total = 0;
    for (auto& chunk : snapshot.parts()) {
        check(chunk.stacks.size() <= 64 && chunk.folded().size() <= 60*1024 &&
              chunk.stacks.size() == chunk.total_weight && !chunk.clipped_weight, "chunk capacity");
        total += chunk.total_weight;
    }
    check(total == 170 && !snapshot.stack_at_limit_samples, "deep stack totals changed");
}

void ranked_output()
{
    f::Windows windows({}, 2);
    windows.bind(10,20,1, codeRanges());
    for (uint64_t weight : {1, 2, 40}) {
        auto event = timed_sample(100, 100 + weight);
        event.sample.user[0].offset = weight;
        check(windows.add(&event, sizeof(event), {}), "weighted sample rejected");
    }
    auto snap = windows.take(10);
    check(snap.total_weight == 43 && snap.clipped_weight == 1 &&
          snap.folded().find("+0x28") != std::string::npos, "late hot stack displaced by arrival order");
    check(snap.stackWindow().at("stacks_total") == 3 && snap.samples_total == 3, "wrong stack totals");
    for (uint64_t i = 1; i <= 10; ++i) {
        auto event = timed_sample(100, 100 + i);
        event.sample.user[0].offset = i;
        windows.add(&event, sizeof(event), {});
    }
    snap = windows.take(10);
    check(snap.stackWindow().at("stacks_total").is_null() && snap.candidates_compacted &&
          snap.clipped_weight == 36 && snap.total_weight == 55, "compaction lost weight or invented a total");
    f::Snapshot wide;
    const std::string prefix = "proc;u:0123456789abcdef0123456789abcdef01234567+0x";
    for (int i=0; i<65; ++i) wide.stacks[prefix + std::to_string(i)] = 1;
    wide.stacks[prefix + "ff"] = 100;
    auto chunks = wide.parts();
    check(chunks.size()==2 && chunks.front().stacks.count(prefix+"ff"), "hot stack sent after first part");
    wide.stacks[prefix+"aa;"+prefix.substr(5)+"aa;"+prefix.substr(5)+"ff"] = 10;
    auto refs = wide.frameRefs(true);
    check(refs.size() == 67 && refs.at(0).at("weight") == 110 && refs.at(1).at("weight") == 10,
          "reference ranking double-counted a recursive frame");
}

void pending_probe_layout()
{
    // The existing OFF-CPU acceptance probe reads the pending map by layout.
    check(sizeof(jf_sample) == 2400 && offsetof(jf_sample, tgid) == 32 &&
          offsetof(jf_sample, comm) == 40, "timing changed the pending-map value read by the OFF-CPU probe");
}
} // namespace

int main()
{
    struct { const char* name; void (*run)(); } cases[] = {
        {"kernel-symbol-boundaries", kernel_symbol_boundaries}, {"bad-user-offsets", bad_user_offsets},
        {"folded", format_stack}, {"isolation", window_isolation}, {"caps", clips_and_sanitizes},
        {"folded-observation", folded_observation_window}, {"unproven-observation", unproven_observation_is_not_timed},
        {"initial-waits", initial_waits},
        {"validity", rejects_bad_records}, {"config", config}, {"scope", verifies_scope_and_retirement},
        {"kernel-inputs", validates_kernel_stack_inputs}, {"admission-rollback", failed_admission_releases_capacity},
        {"pending-probe-layout", pending_probe_layout}, {"depth-and-chunks", depth_and_chunks},
        {"ranked-output", ranked_output},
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
