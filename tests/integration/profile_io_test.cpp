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
#include "ebpf/profile_file_io.h"
#include "collector/profile_io_ring.hpp"
#include "collector/profile_io_trace.hpp"
#include "collector/monitor_io_trace.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

#ifdef PROFILE_IO_KERNEL_TEST
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>
#include <atomic>
#include <chrono>
#include <fstream>
#include <functional>
#include <memory>
#include <sstream>
#include <thread>
#include <vector>
#include "ebpf/profile_observation.h"
#endif

namespace {
void check(bool condition, std::string_view message)
{
    if (!condition) throw std::runtime_error(std::string(message));
}

void testOperationsAndResults()
{
    for (unsigned op = 0; op < PROFILE_IO_OPS; ++op) {
        check(profile_io_positioned(op) == (op == PROFILE_IO_PREAD || op == PROFILE_IO_PWRITE),
              "offset belongs only to positioned operations");
        check(profile_io_is_write(op) == (op == PROFILE_IO_WRITE || op == PROFILE_IO_PWRITE),
              "read/write VFS direction");
    }
    check(!profile_io_valid_op(PROFILE_IO_OPS), "unknown op must not index counters");
    check(profile_io_result(2, 8) == PROFILE_IO_SHORT && profile_io_bytes(2) == 2, "short read");
    check(profile_io_result(8, 8) == PROFILE_IO_TRANSFER, "full transfer");
    check(profile_io_result(0, 8) == PROFILE_IO_ZERO && profile_io_bytes(0) == 0, "EOF/zero");
    for (const int err : {9, 22, 29, 515}) {
        check(profile_io_result(-err, 8) == PROFILE_IO_ERROR && profile_io_errno(-err) == static_cast<unsigned>(err) &&
              profile_io_bytes(-err) == 0, "negative syscall error");
    }
    for (const int restart : {512, 513, 514, 516}) {
        check(profile_io_result(-restart, 8) == PROFILE_IO_RESTART && profile_io_errno(-restart) == 0,
              "kernel restart must not look like user errno");
    }
    check(profile_io_errno(std::numeric_limits<std::int64_t>::min()) == 0 &&
          profile_io_errno(42) == 0, "do not negate overflow or positive return");
    check(profile_io_result(-5000, 0) == PROFILE_IO_UNEXPECTED && profile_io_errno(-5000) == 0,
          "unrecognized negative return stays raw, not fabricated errno");
}

void testHistogramAndPairing()
{
    check(profile_io_size_bin(0) == 0, "zero bucket");
    for (unsigned exponent = 0; exponent < 64; ++exponent) {
        const auto value = std::uint64_t{1} << exponent;
        check(profile_io_size_bin(value) == exponent + 1, "power-of-two bucket");
        check(profile_io_size_bin(value | (value - 1)) == exponent + 1, "end of bucket");
    }
    check(profile_io_size_bin(std::numeric_limits<std::uint64_t>::max()) == 64, "maximum bucket");

    profile_io_pending p{};
    p.op = PROFILE_IO_PREAD;
    p.begin_ns = 99; // A new statistics window starts at 100, but the in-flight call survives.
    p.member = 3;
    check(profile_io_pair(nullptr, PROFILE_IO_PREAD, 3, 101) == PROFILE_IO_ORPHAN,
          "an exit with no entry, including a pre-bind call, cannot increment matched");
    check(profile_io_pair(&p, PROFILE_IO_PREAD, 3, 101) == PROFILE_IO_MATCHED,
          "completed call survives the window transition");
    check(profile_io_pair(&p, PROFILE_IO_READ, 3, 101) == PROFILE_IO_UNPAIRED &&
          profile_io_pair(&p, PROFILE_IO_PREAD, 4, 101) == PROFILE_IO_UNPAIRED &&
          profile_io_pair(&p, PROFILE_IO_PREAD, 3, 98) == PROFILE_IO_UNPAIRED,
          "wrong op, member or clock must not pair");
    p.invalid = 1;
    check(profile_io_pair(&p, PROFILE_IO_PREAD, 3, 101) == PROFILE_IO_UNPAIRED,
          "duplicate entry is not repaired into a plausible sample");

    std::array<profile_io_stats, 2> banks{};
    for (unsigned op = 0; op < PROFILE_IO_OPS; ++op) {
        profile_io_count(&banks[1], op, 8, 2, true);
        const auto& counts = banks[1].ops[op];
        check(counts.matched == 1 && counts.results[PROFILE_IO_SHORT] == 1 &&
              counts.requested_size[4] == 1 && counts.slow == 1 && banks[0].ops[op].matched == 0,
              "each op contributes to its completion bank only");
    }
}

void testTraceFormat()
{
    const std::string fields =
        "field:unsigned int fd; offset:16; size:8; signed:0;\n"
        "field:char * buf; offset:24; size:8; signed:0;\n"
        "field:size_t count; offset:32; size:8; signed:0;\n";
    const std::string nr12 = "field:int __syscall_nr; offset:12; size:4; signed:1;\n";
    const std::string nr8 = "field:int __syscall_nr; offset:8; size:4; signed:1;\n";
    const auto pos = "field:loff_t pos; offset:40; size:8; signed:0;\n";
    const auto ret = "field:long ret; offset:16; size:8; signed:1;\n";
    using profile::ioTraceLayout;
    check(ioTraceLayout(nr12 + fields + pos, true, true) &&
          ioTraceLayout(nr8 + fields, true, false) && ioTraceLayout(nr12 + ret, false, false),
          "named syscall offsets on both header layouts");
    check(!ioTraceLayout(nr12 + fields, true, true) && !ioTraceLayout(nr12 + fields + ret, false, false) &&
          !ioTraceLayout(nr12 + fields + "field:loff_t pos; offset:48; size:8; signed:1;\n", true, true),
          "do not decode missing, duplicated/overlapping, or displaced fields");

    using monitor_io::matchesFormat;
    const std::string shifted = "field:long ret; offset:24; size:8; signed:1;\n";
    check(matchesFormat(nr12 + shifted, "read", false, {12, 24}) &&
          !matchesFormat(nr12 + shifted, "read", false, {12, 16}) &&
          !matchesFormat(nr12 + ret, "read", false, {8, 16}) &&
          !matchesFormat(nr12 + "field:long ret; offset:16; size:8; signed:0;\n", "read", false, {12, 16}),
          "monitor follows target BTF offsets but rejects inconsistent or unsigned return slots");
    const auto entry = nr8 + "field:int dfd; offset:16; size:8; signed:0;\n"
                             "field:const char * pathname; offset:24; size:8; signed:0;\n";
    const auto flag = "field:int flag; offset:32; size:8; signed:0;\n";
    check(matchesFormat(entry + flag, "unlinkat", true, {8, 16}) &&
          !matchesFormat(entry + flag, "openat", true, {8, 16}) &&
          !matchesFormat(entry, "unlinkat", true, {8, 16}) &&
          !matchesFormat(entry + flag + flag, "unlinkat", true, {8, 16}) &&
          !matchesFormat(entry + "field:int flag; offset:32; size:4; signed:0;\n", "unlinkat", true, {8, 16}),
          "monitor checks the exact flag slot, width and syscall-specific name");
    check(matchesFormat(nr12 + fields, "read", true, {12, 16}) &&
          matchesFormat(nr8, "sync", true, {8, 16}) &&
          !matchesFormat(nr8 + fields, "read", true, {8, 24}) &&
          !matchesFormat(nr8 + fields + fields, "read", true, {8, 16}),
          "require the fd slot only where read by the probe");
}

void testRingPrefix()
{
    using namespace profile;
    constexpr auto stride = IoRing::recordBytes;
    IoRingPrefix prefix;
    const auto start = std::numeric_limits<unsigned long>::max() - stride + 1;
    check(prefix.accept(start, start + 3 * stride), "counter wrap still describes three records");
    check(prefix.remaining(start) == 3 && prefix.remaining(start + stride) == 2,
          "accepted prefix uses consumed position including discarded userspace records");
    check(!prefix.accept(start + stride, start + 15 * stride) &&
          prefix.remaining(start + 2 * stride) == 1,
          "later production cannot extend an accepted prefix");
    check(prefix.remaining(start + 3 * stride) == 0, "only the original prefix completes the turn");
    prefix.reset();
    check(!prefix.accept(0, stride + 1) && !prefix.accept(0, PROFILE_IO_RING_BYTES + stride),
          "malformed or oversized producer distances fail closed");
}

void testStackPolicy()
{
    // Compare every build-ID byte (including the high bit) and stack boundary
    // against the simpler decoder. No byte from an invalid slot may escape.
    static_assert(sizeof(profile_io_stack_frame) == 32);
    const profile_io_stack_frame zero{};
    for (const int status : {0, 1, 2, -1, std::numeric_limits<int>::min()}) {
        for (int byte = -1; byte < PROFILE_IO_BUILD_ID_BYTES; ++byte) {
            profile_io_stack_frame original{};
            original.status = status;
            original.offset = UINT64_MAX;
            if (byte >= 0) original.build_id[byte] = 0x80;
            for (unsigned slots = 0; slots <= PROFILE_IO_STACK_MAX; ++slots) {
                for (unsigned i = 0; i < PROFILE_IO_STACK_MAX; ++i) {
                    auto got = original;
                    const bool keep = i < slots && profile_io_visible_frame(&original);
                    check(profile_io_scrub_frame(&got, i, slots) == unsigned(keep) &&
                          std::memcmp(&got, keep ? &original : &zero, sizeof(got)) == 0,
                          "stack scrub changed a valid frame or exposed an invalid frame");
                }
            }
        }
    }
    profile_io_stack_frame frame{};
    frame.status = 2; // BPF_STACK_BUILD_ID_IP, not a build-ID/file-offset result.
    frame.offset = 0xfeedface;
    check(!profile_io_visible_frame(&frame), "IP fallback cannot be exported as a file offset");
    frame.status = 1;
    check(!profile_io_visible_frame(&frame), "empty build ID must not be exported");
    frame.build_id[19] = 1;
    check(profile_io_visible_frame(&frame), "valid build ID and corresponding file offset");
    check(profile_io_stack_failure(-95) == PROFILE_IO_STACK_UNSUPPORTED &&
          profile_io_stack_failure(-14) == PROFILE_IO_STACK_UNWIND_FAILED &&
          profile_io_stack_failure(1) == PROFILE_IO_STACK_UNWIND_FAILED,
          "unsupported and failed/malformed unwinds are different from no stack requested");
}

void testSamplingConservation()
{
    check(profile_io_candidates(0, 64, 999, 1000) == PROFILE_IO_RANDOM, "ordinary random hit");
    check(profile_io_candidates(1, 64, 1000, 1000) == PROFILE_IO_TAIL, "inclusive tail-only hit");
    check(profile_io_candidates(64, 64, 1000, 1000) == (PROFILE_IO_RANDOM | PROFILE_IO_TAIL),
          "dual candidate");
    check(profile_io_candidates(1, 64, 999, 1000) == 0 &&
          profile_io_candidates(63, 1, 0, 0) == PROFILE_IO_RANDOM,
          "unsampled or disabled tail");
    check(profile_io_candidates(0, 0, 0, 0) == 0 &&
          profile_io_candidates(0, 3, 0, 0) == 0, "invalid divisor fails closed");

    profile_io_stats summary{};
    const unsigned both = PROFILE_IO_RANDOM | PROFILE_IO_TAIL;
    profile_io_account_sample(&summary, PROFILE_IO_PREAD, both, both, 0, true);
    profile_io_account_sample(&summary, PROFILE_IO_READ, both, PROFILE_IO_TAIL, 0, false);
    profile_io_account_sample(&summary, PROFILE_IO_PREAD, both, 0, PROFILE_IO_RANDOM, false);
    profile_io_account_sample(&summary, PROFILE_IO_WRITE, 0, 0, 0, false);
    check(summary.ops[PROFILE_IO_PREAD].random_candidates == 2 &&
          summary.ops[PROFILE_IO_PREAD].unique_kept == 1 && summary.ops[PROFILE_IO_READ].unique_kept == 0,
          "sampling breakdown by the original operation");
    check(summary.samples == 1 && summary.ring_dropped == 1 && summary.dual_retained == 1 &&
          summary.dual_ring_dropped == 0, "one event per call, including a dual-reason hit");
    check(summary.reasons[0].candidates == 3 && summary.reasons[0].retained == 1 &&
          summary.reasons[0].quota_omitted == 1 && summary.reasons[0].quota_contended == 1 &&
          summary.reasons[0].ring_dropped == 0, "random denominator and losses");
    check(summary.reasons[1].candidates == 3 && summary.reasons[1].retained == 1 &&
          summary.reasons[1].quota_omitted == 1 && summary.reasons[1].quota_contended == 0 &&
          summary.reasons[1].ring_dropped == 1, "tail denominator and losses");
}
#ifdef PROFILE_IO_KERNEL_TEST
struct KernelFd {
    int fd;
    explicit KernelFd(int fd) : fd(fd) { check(fd >= 0, "fixture fd"); }
    ~KernelFd() { close(fd); }
    KernelFd(const KernelFd&) = delete;
    KernelFd& operator=(const KernelFd&) = delete;
};

struct KernelLinks {
    std::vector<bpf_link*> links;
    ~KernelLinks() { for (auto* link : links) bpf_link__destroy(link); }
};

static unsigned long long ownTicks()
{
    std::ifstream status("/proc/self/stat");
    std::string line;
    std::getline(status, line);
    const auto start = line.rfind(')');
    check(start != std::string::npos, "proc stat format");
    std::istringstream fields(line.substr(start + 1));
    std::string item;
    for (unsigned field = 3; field <= 22; ++field) check(bool(fields >> item), "proc start time");
    return std::stoull(item);
}

static std::vector<profile_io_sample> readPrefix(profile::IoRing& ring, size_t* turns = nullptr,
                                                 size_t* stack_frames = nullptr,
                                                 const std::function<void()>& between_turns = {})
{
    profile::IoRingPrefix prefix(ring.stride());
    check(prefix.accept(ring.consumer(), ring.producer()), "capture a fixed ring prefix");
    std::vector<profile_io_sample> out;
    bool first_turn = true;
    while (const auto remaining = prefix.remaining(ring.consumer())) {
        if (!*remaining) return out;
        if (turns) ++*turns;
        const auto take = std::min(size_t{7}, *remaining);
        for (size_t i = 0; i < take; ++i) {
            profile_io_stacked_sample sample{};
            check(ring.readOne(sample) == profile::IoRing::Read::Item, "fixed-size ring record");
            if (stack_frames) {
                check(sample.stack_state != PROFILE_IO_STACK_DISABLED && sample.stack_slots <= PROFILE_IO_STACK_MAX,
                      "opted-in sample reports bounded stack status");
                for (const auto& frame : sample.frames) {
                    if (profile_io_visible_frame(&frame)) ++*stack_frames;
                    else check(frame.status == 0 && frame.offset == 0, "non-build-ID fallback addresses were cleared in BPF");
                }
            }
            out.push_back(sample.sample);
        }
        if (first_turn && between_turns) between_turns();
        first_turn = false;
    }
    throw std::runtime_error("invalid accepted prefix");
}

static int testKernel(const char* path, bool object_identity, bool stack)
{
    // No pinning or production JobLens maps: the test object uses its own maps.
    int can_bpf = bpf_map_create(BPF_MAP_TYPE_ARRAY, "io_test_check", sizeof(uint32_t),
                                 sizeof(uint32_t), 1, nullptr);
    if (can_bpf < 0 && (errno == EPERM || errno == EACCES)) {
        std::cerr << "NOT RUN: local BPF map creation not permitted: " << std::strerror(errno) << '\n';
        return 77;
    }
    KernelFd bpf_gate(can_bpf);
    for (const auto* op : {"read", "write", "pread64", "pwrite64"}) {
        check(profile::ioTraceAvailable(op, std::string_view(op).find('p') == 0), "named syscall layout");
    }
    if (object_identity) {
        check(profile::ioVfsPrototypes(true, true), "read and write native BTF prototype");
    }
    std::unique_ptr<bpf_object, decltype(&bpf_object__close)> bpf(bpf_object__open_file(path, nullptr), bpf_object__close);
    check(bpf && !libbpf_get_error(bpf.get()), "open private I/O object");
    const bool shared = object_identity &&
        libbpf_probe_bpf_helper(BPF_PROG_TYPE_TRACEPOINT, BPF_FUNC_get_attach_cookie, nullptr) == 1;
    bpf_program* program = nullptr;
    bpf_object__for_each_program(program, bpf.get()) {
        const auto name = std::string_view(bpf_program__name(program));
        const bool shared_exit = name == "io_shared_stack" || name == "io_shared_exit";
        const bool per_op_exit = name.find("io_stack_") == 0 || name.find("io_exit_") == 0;
        // This fixture uses an untimed gate (deadline_ns == 0). Only timed
        // BankProducer captures attach the fork coverage hook.
        if (name == "profile_fork" ||
            (shared_exit && (!shared || name != (stack ? "io_shared_stack" : "io_shared_exit"))) ||
            (per_op_exit && shared) || (!object_identity && name.find("io_vfs_") == 0) ||
            (!stack && name.find("io_stack_") == 0) || (stack && name.find("io_exit_") == 0)) {
            check(bpf_program__set_autoload(program, false) == 0, "disable unselected program variant explicitly");
        }
    }
    check(bpf_object__load(bpf.get()) == 0, "load private I/O object (requires native privileged kernel)");
    const auto map = [&](const char* name) {
        const int fd = bpf_object__find_map_fd_by_name(bpf.get(), name);
        check(fd >= 0, name);
        return fd;
    };
    KernelLinks links;
    bpf_object__for_each_program(program, bpf.get()) {
        if (!bpf_program__autoload(program)) continue;
        if (std::string_view(bpf_program__name(program)).find("io_shared_") == 0) {
            bpf_tracepoint_opts opts{};
            opts.sz = sizeof(opts);
            for (const auto* event : {"sys_exit_read", "sys_exit_write", "sys_exit_pread64", "sys_exit_pwrite64"}) {
                ++opts.bpf_cookie;
                auto* link = bpf_program__attach_tracepoint_opts(program, "syscalls", event, &opts);
                check(link && !libbpf_get_error(link), event);
                links.links.push_back(link);
            }
            continue;
        }
        auto* link = bpf_program__attach(program);
        check(link && !libbpf_get_error(link), bpf_program__name(program));
        links.links.push_back(link);
    }
    check(links.links.size() == (object_identity ? 13u : 11u), "one link per requested hook");
    profile::IoRing ring(map("io_ring"), stack);
    const uint32_t zero = 0, pid = getpid();
    const uint64_t job_id = 42;
    const profile_expected_member member{job_id, ownTicks(), 0, 0};
    check(!bpf_map_update_elem(map("profile_members"), &pid, &member, BPF_NOEXIST) &&
          !bpf_map_update_elem(map("pid2job"), &pid, &job_id, BPF_NOEXIST), "seed only the target process");
    profile_io_config config{1, 1, object_identity}; // both admission reasons on each call
    check(!bpf_map_update_elem(map("io_config"), &zero, &config, BPF_EXIST), "configure both admission reasons");
    auto* mapped = mmap(nullptr, sysconf(_SC_PAGESIZE), PROT_READ | PROT_WRITE, MAP_SHARED, map("profile_ctl"), 0);
    check(mapped != MAP_FAILED, "mmap fixture control");
    struct Mapping {
        void* ptr;
        ~Mapping() { munmap(ptr, sysconf(_SC_PAGESIZE)); }
    } mapping{mapped};
    auto& control = *static_cast<profile_control*>(mapped);
    auto set = [&](u64& field, u64 value) { __atomic_store_n(&field, value, __ATOMIC_SEQ_CST); };
    const auto rawRead = [](int fd, void* bytes, size_t count) { return syscall(SYS_read, fd, bytes, count); };
    const auto pread = [](int fd, void* bytes, size_t count, long offset) { return syscall(SYS_pread64, fd, bytes, count, offset); };
    const auto pwrite = [](int fd, const void* bytes, size_t count, long offset) { return syscall(SYS_pwrite64, fd, bytes, count, offset); };
    // The named path is immediately unlinked; only the held file object matters.
    char filename[] = "/tmp/joblens-profile-io-test.XXXXXX";
    KernelFd file(mkstemp(filename));
    KernelFd ro(open(filename, O_RDONLY | O_CLOEXEC));
    check(unlink(filename) == 0 && pwrite(file.fd, "ABCD", 4, 0) == 4, "file fixture truth");
    check(fcntl(file.fd, F_SETFL, O_APPEND) == 0, "enable append");
    struct stat expected_file{};
    check(fstat(file.fd, &expected_file) == 0, "get actual file inode");
    int pipe_fds[2];
    check(pipe2(pipe_fds, O_CLOEXEC) == 0, "pipe fixture");
    KernelFd pipe_r(pipe_fds[0]), pipe_w(pipe_fds[1]);

    // libbpf may read /sys/devices/system/cpu/possible here for the first
    // time. This process is also the probe target, so resolve it BEFORE
    // arming; otherwise its read contaminates the exact sample counts.
    const int cpus = libbpf_num_possible_cpus();
    check(cpus > 0, "possible CPUs");
    std::vector<profile_io_stats> counters(cpus);
    const int filter = map(".data.io_tgids");
    const uint64_t empty = 0, target = profile_io_tgid_bit(pid);
    check(!bpf_map_update_elem(filter, &zero, &empty, BPF_EXIST), "deny all in private fixture");
    set(control.seq, 1);
    set(control.live, 1);
    char bytes[16]{};
    check(pread(ro.fd, bytes, 1, 0) == 1 && ring.producer() == ring.consumer(),
          "negative filter suppresses even an otherwise verified target");
    check(!bpf_map_update_elem(filter, &zero, &target, BPF_EXIST), "enable the verified target");
    check(pread(ro.fd, bytes, 8, 2) == 2 && std::string_view(bytes, 2) == "CD", "actual short read");
    check(pread(ro.fd, bytes, 8, 4) == 0, "actual EOF");
    check(pread(ro.fd, bytes, 8, -1) == -1 && errno == EINVAL, "negative offset truth");
    check(pread(pipe_r.fd, bytes, 8, 0) == -1 && errno == ESPIPE, "pipe offset truth");
    check(rawRead(-1, bytes, 8) == -1 && errno == EBADF, "bad fd truth");
    check(syscall(SYS_write, ro.fd, "Z", 1) == -1 && errno == EBADF, "write to read-only fd truth");
    check(pwrite(file.fd, "Z", 1, 0) == 1 && pread(ro.fd, bytes, 5, 0) == 5 &&
          std::string_view(bytes, 5) == "ABCDZ", "pwrite offset is requested, not observed append location");
    iovec vector{bytes, 4};
    check(readv(ro.fd, &vector, 1) == 4, "untracked readv truth");

    auto neighbor = fork();
    check(neighbor >= 0, "fork a same-workload nonmember");
    if (!neighbor) {
        // Emulate another allowed TGID colliding with this nonmember.
        const uint64_t collision = target | profile_io_tgid_bit(getpid() + 64);
        if (bpf_map_update_elem(filter, &zero, &collision, BPF_EXIST)) _exit(3);
        for (int i = 0; i < 300; ++i) if (pread(ro.fd, bytes, 1, 0) != 1) _exit(2);
        _exit(0);
    }
    int child_status = 0;
    check(waitpid(neighbor, &child_status, 0) == neighbor && child_status == 0, "neighbor truth: 300 calls");
    pollfd watched{ring.epollFd(), POLLIN, 0};
    check(poll(&watched, 1, 1000) == 1, "selected calls made ring ready without a summary timer");
    size_t turns = 0;
    size_t frame_count = 0;
    const auto samples = readPrefix(ring, &turns, stack ? &frame_count : nullptr, [&] {
        check(pread(ro.fd, bytes, 1, 1) == 1 && bytes[0] == 'B', "a later producer after the accepted boundary");
    });
    if (stack) check(frame_count > 0, "opted-in fixture must prove at least one actual build-ID/file-offset frame");
    check(samples.size() == 8 && turns == 2, "8 target samples, no neighbor/readv, bounded continuation");
    const auto later = readPrefix(ring);
    check(later.size() == 1 && later[0].requested_offset == 1, "producer growth does not move the accepted prefix");
    check(samples[0].ret == 2 && samples[0].requested_offset == 2 && samples[0].requested_bytes == 8 &&
          samples[1].ret == 0 && samples[2].ret == -EINVAL && samples[2].requested_offset == -1 &&
          samples[3].ret == -ESPIPE && samples[4].ret == -EBADF && samples[5].ret == -EBADF,
          "signed request/return facts match independent syscalls");
    for (const auto& sample : samples) {
        check(sample.thread.tgid == pid && sample.member == 0 && sample.window_seq == 1 &&
              sample.end_ns >= sample.begin_ns && (sample.reasons & PROFILE_IO_RANDOM), "binding, window and reasons");
        if (!object_identity) check(sample.identity == PROFILE_IO_FD_ONLY && !sample.inode, "explicit fd_only");
    }
    if (object_identity) {
        check(samples[0].identity == PROFILE_IO_INODE_TUPLE && samples[0].inode == expected_file.st_ino &&
              samples[0].file_type == PROFILE_IO_REGULAR && samples[6].inode == samples[0].inode &&
              samples[6].append == 1 && samples[6].requested_offset == 0, "actual fentry file evidence");
        for (size_t i : {2u, 3u, 4u}) check(samples[i].identity == PROFILE_IO_NO_VFS, "errors before VFS have no object evidence");
    }
    set(control.seq, 2);
    for (unsigned i = 0; i < 200; ++i) check(pread(ro.fd, bytes, 1, 0) == 1, "target burst truth");
    turns = 0;
    const auto burst = readPrefix(ring, &turns);
    check(burst.size() == PROFILE_IO_RANDOM_LIMIT && turns > 1, "quota is across op/CPU, not one sample per matching reason");
    set(control.seq, 3);
    // The fd and its actual object do not need user-space proc lookups.
    check(!bpf_map_lookup_elem(map("profile_stats"), &zero, counters.data()), "sealed burst bank lookup");
    uint64_t matched = 0, random_omitted = 0, tail_omitted = 0, enqueued = 0;
    for (const auto& cpu : counters) {
        matched += cpu.ops[PROFILE_IO_PREAD].matched;
        random_omitted += cpu.reasons[0].quota_omitted;
        tail_omitted += cpu.reasons[1].quota_omitted;
        enqueued += cpu.samples;
    }
    check(matched == 200 && random_omitted == 72 && tail_omitted == 168 && enqueued == 128,
          "all matched remain in denominator; ordinary and tail limits are independent");
    if (object_identity) {
        // Synchronize on the probe's actual selected pipe object before reusing
        // the numeric descriptor. Mere entry (or a sleep) cannot prove fdget.
        const int pending_map = map("io_pending");
        struct stat pipe_stat{};
        check(fstat(pipe_r.fd, &pipe_stat) == 0 && lseek(ro.fd, 0, SEEK_SET) == 0, "identify pipe and file");
        check(!bpf_map_update_elem(map("profile_stats"), &zero,
                                  std::vector<profile_io_stats>(cpus).data(), BPF_EXIST), "reset sealed bank");
        std::atomic<uint32_t> reader_tid{};
        char old_byte = 0;
        long old_ret = 0;
        std::thread reader([&] {
            reader_tid = syscall(SYS_gettid);
            old_ret = rawRead(pipe_r.fd, &old_byte, 1);
        });
        bool entered_pipe = false;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        do {
            profile_io_thread key{};
            // Only the reader can have a pending I/O syscall in this phase.
            if (!bpf_map_get_next_key(pending_map, nullptr, &key) && key.tid == reader_tid) {
                profile_io_pending p{};
                if (!bpf_map_lookup_elem(pending_map, &key, &p) && p.identity == PROFILE_IO_INODE_TUPLE &&
                    p.file_type == PROFILE_IO_PIPE && p.inode == pipe_stat.st_ino && p.fd == pipe_r.fd) {
                    entered_pipe = true;
                    break;
                }
            }
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        const bool replaced = entered_pipe && dup2(ro.fd, pipe_r.fd) == pipe_r.fd;
        set(control.seq, 4);
        const auto write_ret = syscall(SYS_write, pipe_w.fd, "P", 1);
        reader.join();
        check(entered_pipe && replaced && write_ret == 1 && old_ret == 1 && old_byte == 'P',
              "reader definitely blocked on old object while fd reused across window boundary");
        check(rawRead(pipe_r.fd, bytes, 1) == 1 && bytes[0] == 'A', "same fd now reads replacement object");
        const auto reused = readPrefix(ring);
        const profile_io_sample *old = nullptr, *replacement = nullptr;
        for (const auto& item : reused) {
            if (item.op != PROFILE_IO_READ || item.fd != pipe_r.fd) continue;
            if (item.thread.tid == reader_tid) old = &item;
            else if (item.thread.tid == pid) replacement = &item;
        }
        check(reused.size() == 3 && old && replacement && old->window_seq == 4 && replacement->window_seq == 4 &&
              old->identity == PROFILE_IO_INODE_TUPLE && old->file_type == PROFILE_IO_PIPE &&
              old->inode == pipe_stat.st_ino && replacement->identity == PROFILE_IO_INODE_TUPLE &&
              replacement->file_type == PROFILE_IO_REGULAR && replacement->inode == expected_file.st_ino,
              "same fd and different threads keep distinct real objects; the pre-cut call completes in the next bank");
    }
    // Zero sample selection is deterministic in the fixture only. Exercise
    // denominator accounting independently of the ring (options forbid 0).
    const u64 next_seq = object_identity ? 5 : 4;
    const u32 empty_bank = next_seq & 1;
    check(!bpf_map_update_elem(map("profile_stats"), &empty_bank,
                              std::vector<profile_io_stats>(cpus).data(), BPF_EXIST), "reset sealed no-sample bank");
    set(control.seq, next_seq);
    config = {0, 0, object_identity};
    check(!bpf_map_update_elem(map("io_config"), &zero, &config, BPF_EXIST), "fixture-only disabled selection");
    check(pread(ro.fd, bytes, 1, 0) == 1 && ring.consumer() == ring.producer(), "matched, but no ring event");
    set(control.seq, next_seq + 1);
    check(!bpf_map_lookup_elem(map("profile_stats"), &empty_bank, counters.data()), "sealed no-sample bank lookup");
    uint64_t independent_matches = 0;
    for (const auto& cpu : counters) independent_matches += cpu.ops[PROFILE_IO_PREAD].matched;
    check(independent_matches == 1, "no ring event still contributes to the denominator");
    set(control.live, 2);
    config = {1, 1, object_identity};
    check(!bpf_map_update_elem(map("io_config"), &zero, &config, BPF_EXIST), "restore selection after closing gate");
    check(pread(ro.fd, bytes, 1, 0) == 1 && ring.consumer() == ring.producer(), "no sample after closing the gate");
    std::cout << "PASS: FileIOSample private BPF truth (" << (object_identity ? "fentry object" : "fd_only")
              << (stack ? ", opted-in build-ID frames" : "") << ")\n";
    return 0;
}
#endif

} // namespace

int main(int argc, char** argv)
{
    try {
#ifdef PROFILE_IO_KERNEL_TEST
        if (argc >= 3 && argc <= 5) {
            check(std::string_view(argv[1]) == "--kernel", "usage: --kernel <bpf-object> [--object] [--stack]");
            bool object = false, stack = false;
            for (int i = 3; i < argc; ++i) {
                const auto arg = std::string_view(argv[i]);
                if (arg == "--object" && !object) object = true;
                else if (arg == "--stack" && !stack) stack = true;
                else throw std::runtime_error("unexpected I/O test option");
            }
            return testKernel(argv[2], object, stack);
        }
#else
        (void)argv;
#endif
        check(argc == 1, "kernel test must be compiled with PROFILE_IO_KERNEL_TEST");
        testOperationsAndResults();
        testHistogramAndPairing();
        testSamplingConservation();
        testRingPrefix();
        testTraceFormat();
        testStackPolicy();
        std::cout << "PASS: FileIOSample pure operation, pairing, histogram, sampling, prefix, format and stack-policy contracts\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        return 1;
    }
}
