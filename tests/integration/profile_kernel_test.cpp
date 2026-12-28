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
#include "output_test_support.hpp"
#include "core/collector_execution_context.hpp"
#include "core/collector_registry.hpp"
#include "collector/capture_preset.hpp"
#include "collector/profile_runtime.hpp"
#include "core/liveness.hpp"
#include "core/job_pid_tracker.hpp"
#include "core/writer_manager.hpp"
#include "common/local_rpc.hpp"
#include "common/event_poller.hpp"
#include "ebpf/job_pid_track.h"

#include <bpf/bpf.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <poll.h>
#include <map>
#include <sched.h>
#include <set>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace output_test;
using nlohmann::json;
using Clock = std::chrono::steady_clock;

extern "C" __attribute__((noinline,used)) void profile_kernel_truth_point()
{
    asm volatile("" ::: "memory");
}

namespace {
struct Fd {
    explicit Fd(int value = -1) : value(value) {}
    ~Fd() { if (value >= 0) close(value); }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    int value;
};

struct Worker {
    Fd cmd, ack;
    pid_t pid = -1;

    struct Pipes {
        int command[2] = {-1, -1};
        int reply[2] = {-1, -1};
        unsigned count = 0;
    } pipes;
    static constexpr size_t stack_bytes = 128 * 1024;
    void* stack = MAP_FAILED;

    static int payload(void* arg) {
        const auto& p = *static_cast<Pipes*>(arg);
        (void)syscall(SYS_close, p.command[1]);
        (void)syscall(SYS_close, p.reply[0]);
        char c;
        int io_fd = -1;
        // Command traffic must stay out of the scalar I/O counters.
        struct iovec command{&c, 1};
        while (readv(p.command[0], &command, 1) == 1) {
            if (c == 'Q') _exit(0);
            if (c == 'K') {
                const auto child = fork();
                if (!child) _exit(0);
                if (child < 0 || waitpid(child, nullptr, 0) != child) _exit(16);
            } else if (c == 'P') {
                struct rusage usage{};
                for (unsigned i = 0; i < p.count; ++i) {
                    if (syscall(SYS_getrusage, RUSAGE_SELF, &usage) != 0) _exit(3);
                }
            } else if (c == 'F') {
                std::thread old([] { for (int i = 0; i < 11; ++i) profile_kernel_truth_point(); });
                std::thread next([] { for (int i = 0; i < 13; ++i) profile_kernel_truth_point(); });
                for (int i = 0; i < 7; ++i) profile_kernel_truth_point();
                old.join();
                next.join();
            } else if (c == 'M') {
                for (unsigned i = 0; i < p.count; ++i) profile_kernel_truth_point();
            } else if (c == 'B') {
                if (read(p.command[0], &c, 1) != 1 || c != 'B') _exit(10);
            } else if (c == 'Z') {
                char byte;
                if (pread(io_fd, &byte, 1, 4) != 0) _exit(13);
                if (pread(-1, &byte, 1, 0) != -1 || errno != EBADF) _exit(14);
            } else if (c == 'A') {
                // Empty names fail without touching the filesystem. Exercise both
                // branches of each flag decoder and the signed return value.
                for (int flags : {0, O_CREAT})
                    if (syscall(SYS_openat, AT_FDCWD, "", flags, 0) != -1 || errno != ENOENT) _exit(11);
                for (int flags : {0, AT_REMOVEDIR})
                    if (syscall(SYS_unlinkat, AT_FDCWD, "", flags) != -1 || errno != ENOENT) _exit(12);
            } else if (c == 'I') {
                // Keep the descriptor resolvable until collection.
                if (io_fd >= 0) close(io_fd);
                const int fd = io_fd = memfd_create("profile-kernel-truth", MFD_CLOEXEC);
                if (fd < 0 || write(fd, "ABCD", 4) != 4) _exit(7);
                char buf[8]{};
                for (unsigned i = 0; i < 40; ++i) {
                    if (syscall(SYS_pread64, fd, buf, sizeof(buf), 2) != 2) _exit(8);
                }
                struct stat st{};
                if (syscall(SYS_newfstatat, fd, "", &st, AT_EMPTY_PATH)) _exit(9);
            } else {
                _exit(4);
            }
            if (syscall(SYS_write, p.reply[1], &c, 1) != 1) _exit(5);
        }
        _exit(0);
    }

    explicit Worker(unsigned count, bool share_mm = false) {
        check(pipe2(pipes.command, O_CLOEXEC) == 0, "worker command pipe");
        cmd.value = pipes.command[1];
        const Fd command_read(pipes.command[0]);
        check(pipe2(pipes.reply, O_CLOEXEC) == 0, "worker reply pipe");
        ack.value = pipes.reply[0];
        const Fd reply_write(pipes.reply[1]);
        pipes.count = count;
        if (share_mm) {
            stack = mmap(nullptr, stack_bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_STACK, -1, 0);
            check(stack != MAP_FAILED, "worker stack");
            pid = clone(payload, static_cast<char*>(stack) + stack_bytes, CLONE_VM | SIGCHLD, &pipes);
            if (pid < 0) munmap(stack, stack_bytes);
        } else {
            pid = fork();
            if (pid == 0) payload(&pipes);
        }
        check(pid >= 0, "start worker");
    }
    ~Worker() {
        if (pid > 0) { kill(pid, SIGKILL); while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {} }
        if (stack != MAP_FAILED) munmap(stack, stack_bytes);
    }
    void blockRead() const {
        check(write(cmd.value, "B", 1) == 1, "request blocking read");
        const auto deadline = Clock::now() + std::chrono::seconds(2);
        for (;;) {
            std::ifstream syscall("/proc/" + std::to_string(pid) + "/syscall");
            long nr;
            if ((syscall >> nr) && nr == SYS_read) break;
            check(Clock::now() < deadline, "worker never entered blocking read");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    void run(char c) const {
        check(write(cmd.value, &c, 1) == 1, "release worker");
        pollfd p{ack.value, POLLIN, 0};
        char result = 0;
        check(poll(&p, 1, 6000) == 1 && read(ack.value, &result, 1) == 1 && result == c, "worker truth acknowledgement");
    }
};

class ProfileSink : public NativeSink {
public:
    ProfileSink(std::string name, std::string, std::string cfg) : NativeSink(std::move(name), std::move(cfg)) {}
};

int pin_map(bpf_map_type type, const char* name, uint32_t key_size, uint32_t entries)
{
    const auto path = std::string(JOBLENS_BPF_PIN_ROOT) + '/' + name;
    Fd fd(bpf_map_create(type, name, key_size, sizeof(uint64_t), entries, nullptr));
    check(fd.value >= 0, std::string("create private test map: ") + std::strerror(errno));
    check(bpf_obj_pin(fd.value, path.c_str()) == 0, "pin map in private bpffs: " + path);
    const int owned = fd.value;
    fd.value = -1;
    return owned;
}

ProcessIdentity identity(pid_t pid)
{
    auto start = read_process_start_ticks(pid);
    check(start.has_value(), "read target birth ticks");
    return {pid, *start, read_boot_id()};
}

unsigned probe_fds()
{
    unsigned count = 0;
    for (const auto& file : std::filesystem::directory_iterator("/proc/self/fd")) {
        std::error_code ec;
        const auto name = std::filesystem::read_symlink(file, ec).string();
        if (name.find("bpf-") != std::string::npos || name.find("perf_event") != std::string::npos) ++count;
    }
    return count;
}

void runPoint(const Job& job, const Worker& target, const Worker& other, const json& options,
              char release, unsigned expected, bool missing_member = false, bool span = false, unsigned second_member_hits = 0)
{
    const std::string type = span ? "SpanWallCollector" : "PointCountCollector";
    const auto handle = CollectorRegistry::instance().createCollector(type, "profile_truth");
    check(handle.valid() && std::holds_alternative<PeriodicJobBinding>(handle.binding), "registered point contract");
    const auto r = OutputRouter::build("profile_truth", "profile_test", handle.channels);
    check(r.ok(), "build profile routes: " + r.error);
    auto* writer = dynamic_cast<ProfileSink*>(WriterManager::instance().find("capture"));
    check(writer, "capture writer not instantiated");
    const auto initial_fds = probe_fds();
    NullSourceRegistrar null_sources;
    CollectorInitContext init(CollectorScope::Job, null_sources);
    check(handle.init({{"options", options}}, init), "initialize point without kernel attachment in init");
    const auto& run = std::get<PeriodicJobBinding>(handle.binding).collect;
    auto cursor = writer->delivered_count();
    uint64_t sample_id = 0;
    auto poll_output = [&]() -> std::optional<json> {
        OutputContext ctx(r.router, make_sample("profile_truth", type, job.JobID,
                                               "test:" + std::to_string(++sample_id)));
        run(job, ctx);
        check(!ctx.had_error(), "point output submission failed");
        if (!ctx.submitted()) return std::nullopt;
        check(ctx.submitted() == 2, "text/document fan-out must share one fact");
        const auto got = writer->wait_delivered(cursor + 2);
        check(got.size() == cursor + 2, "unexpected duplicate rows");
        const auto& doc = std::get<Document>(got[cursor]->payload).value;
        const auto& text = std::get<Text>(got[cursor + 1]->payload).value;
        cursor += 2;
        check(!text.empty() && text.back() == '\n' && json::parse(text) == doc, "Point document/NDJSON disagreement");
        return doc;
    };
    handle.on_job_added(job);
    std::string capture;
    bool zero_seen = false;
    const auto deadline = Clock::now() + std::chrono::seconds(8);
    while (Clock::now() < deadline) {
        if (auto row = poll_output()) {
            if (missing_member && row->value("coverage_state", "") == "not_bound") {
                check(!row->contains("groups") && (*row)["observed_begin_ns"].is_null(), "not bound was misreported as zero");
                handle.deinit();
                return;
            }
            if (row->value("coverage_state", "") == "unsupported" || row->value("coverage_state", "") == "not_bound") {
                throw std::runtime_error("point attach failed: " + row->dump());
            }
            if (row->value("coverage_state", "") == "observed" && row->value("kind", "") == "summary") {
                if (span) {
                    check(row->at("completed") == "0" && row->at("min_ns").is_null(), "not an empty span window");
                    check(row->value("target_state", "") == "valid_zero",
                          "empty span window must expose valid_zero target_state");
                }
                else {
                    check(row->value("target_state", "") == "observed",
                          "observed point window must expose observed target_state");
                    check(row->at("groups").size() == (second_member_hits ? 2 : 1), "empty window lost members");
                    for (const auto& group : row->at("groups")) check(group.at("hits") == "0", "not a valid empty window");
                }
                capture = row->at("capture_id");
                zero_seen = true;
                break;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    check(zero_seen && !missing_member, "timed out waiting for attached zero window");
    check(probe_fds() > initial_fds, "capture did not own new kernel resources");
    handle.on_job_updated(job); // Same evidence must not revoke/reattach.
    target.run(release);
    other.run(release);
    auto window = poll_output();
    check(window && window->at("kind") == "summary" && window->at("coverage_state") == "observed" &&
          window->at("capture_id") == capture, "expected a summary of the same attached generation");
    if (span) {
        check(window->value("target_state", "") == "observed",
              "completed span window must expose observed target_state");
        check(window->at("begins") == std::to_string(expected) && window->at("ends") == std::to_string(expected) &&
              window->at("completed") == std::to_string(expected), "span pairs or attribution disagree: " + window->dump());
        unsigned counts = 0;
        for (const auto& bin : window->at("hist").at("bins")) counts += std::stoul(bin[1].get<std::string>());
        check(counts == expected, "real span histogram dropped a completion");
    } else {
        std::map<pid_t, std::string> expected_hits{{target.pid, std::to_string(expected)}};
        if (second_member_hits) expected_hits.emplace(other.pid, std::to_string(second_member_hits));
        std::map<pid_t, std::string> got;
        for (const auto& group : window->at("groups"))
            got.emplace(group.at("member").at("tgid").get<pid_t>(), group.at("hits").get<std::string>());
        check(got == expected_hits, "job did not equal independent target/neighbor truth: " + window->dump());
    }
    handle.on_job_removed(job);
    const auto cleanup_deadline = Clock::now() + std::chrono::seconds(4);
    while (probe_fds() != initial_fds && Clock::now() < cleanup_deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    check(probe_fds() == initial_fds, "removal alone leaked BPF/perf resources");
    handle.deinit();
}
void runTransientFork(const Job& job, const Worker& target, const Worker& other)
{
    using namespace joblens::capture;
    const auto presets = configuredPresets(json::object());
    const auto& point = presets.at("point-getrusage");
    auto probe = point.create(job, 1);
    check(probe->arm(5000000000ULL), "arm fork coverage test");
    other.run('K');
    target.run('F'); // creates threads, not new TGIDs
    check(probe->valid() && !probe->issues(), "neighbor fork or thread tainted capture");
    target.run('K'); // child has exited before any userspace membership check
    check(probe->valid() && probe->issues() == 64, "transient fork lost or blindly revoked capture");
    probe->revoke();
    check(probe->release(), "release after fork");
}

void runIoPreset(const Job& job, const Worker& target, const Worker& other, bool summary)
{
    using namespace joblens::capture;
    const std::string name = summary ? "file-io-summary" : "file-io";
    const json options = {{"ops", {"pread64"}}, {"identity_mode", "object"},
                          {"sample_every", 1}, {"tail_us", nullptr}};
    const auto presets = configuredPresets({{"presets", {{name, {{"params", options}}}}}});
    const auto& preset = presets.at(name);
    auto probe = preset.create(job, 1);
    check(probe->arm(5000000000ULL), "arm " + name);
    target.run('I');
    other.run('I');
    auto live = probe->drain(false, false);
    check(!live.faults, "unexpected live I/O faults");
    check(live.records.size() == (summary ? 0u : 40u), name + ": unexpected live sample count");
    for (auto& row : live.records)
        check(preset.record.apply(row) && row.at("member").at("tgid") == target.pid, "unexpected I/O sample");
    target.run('I');
    probe->revoke();
    const auto cutoff = profile::monotonicNs();
    auto& banks = dynamic_cast<WindowRotation&>(*probe);
    const auto until = Clock::now() + std::chrono::seconds(2);
    size_t rows = 0;
    bool complete = false;
    do {
        banks.rotate(true, cutoff);
        auto batch = probe->drain(true, true);
        check(!batch.faults, name + ": unexpected tail faults");
        for (auto& row : batch.records) {
            check(preset.record.apply(row), name + ": record would be rejected by capture RPC");
            if (summary)
                check(row.at("population").at("matched_events") == "80" &&
                      row.at("selection").at("unique_enqueued") == "80", "wrong I/O denominator");
            ++rows;
        }
        if (batch.finished) {
            complete = batch.tail_complete;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    } while (Clock::now() < until);
    check(complete && rows == (summary ? 1u : 40u), name + ": incomplete or mixed final records");
    check(probe->release(), "detach " + name);
}

void runIo(const Job& job, const Worker& target, const Worker& other, bool object)
{
    const std::string type = "FileIOSampleCollector";
    const auto handle = CollectorRegistry::instance().createCollector(type, "profile_truth_io");
    check(handle.valid() && std::holds_alternative<EventJobBinding>(handle.binding), "registered file I/O contract");
    const auto r = OutputRouter::build("profile_truth_io", "profile_test", handle.channels);
    check(r.ok(), "build IO routes: " + r.error);
    auto* writer = dynamic_cast<ProfileSink*>(WriterManager::instance().find("capture"));
    check(writer, "capture writer not instantiated");
    const auto initial_fds = probe_fds();
    std::mutex mu;
    std::condition_variable ready;
    ReadySources pending;
    EventPoller poller;
    poller.start();
    StagedSourceRegistrar registrar(poller, [&](const ReadySources& sources) {
        std::lock_guard lock(mu);
        pending.insert(pending.end(), sources.begin(), sources.end());
        ready.notify_one();
    });
    CollectorInitContext init(CollectorScope::Job, registrar);
    json options = {{"ops", {"pread64"}}, {"identity_mode", object ? "object" : "fd_only"},
                    {"sample_every", 1}, {"tail_us", nullptr}, {"summary_ms", 1200}};
    check(handle.init({{"options", options}}, init) && registrar.commit(), "initialize I/O timer source");
    // The bindings may register ring sources on the worker. Keep both source
    // owners live through any exception or failing check.
    struct Deinit {
        const CollectorHandle& handle;
        ~Deinit() { handle.deinit(); }
    } cleanup{handle};
    handle.on_job_added(job);
    bool more = false;
    bool continuation_seen = false;
    uint64_t sample_id = 0;
    size_t cursor = writer->delivered_count();
    const auto& run = std::get<EventJobBinding>(handle.binding).on_ready;
    auto next = [&](Clock::time_point deadline) {
        ReadySources sources;
        if (!more) {
            std::unique_lock lock(mu);
            ready.wait_until(lock, deadline, [&] { return !pending.empty(); });
            sources.swap(pending);
        } else {
            // No extra readiness is required to finish the accepted prefix.
            continuation_seen = true;
        }
        std::vector<json> rows;
        if (sources.empty() && !more) return rows;
        JobEventContext ctx("profile_truth_io", type, r.router,
                            [&] { return "event:" + std::to_string(++sample_id); }, nullptr);
        const auto result = run(sources, {7, 128 * 1024, 8, Clock::now() + std::chrono::milliseconds(200)}, ctx);
        check(!ctx.had_error() && result.outcome.state != CollectState::Failed, "I/O event budget drain failed: " + ctx.error_summary());
        check(result.consumed <= 7, "I/O exceeded event budget");
        more = result.more;
        // Enqueue and writer delivery are asynchronous. Fetch a stable prefix
        // ending on a complete Document/Text pair before inspecting samples.
        auto records = writer->delivered();
        if (records.size() == cursor && result.consumed) records = writer->wait_delivered(cursor + 2);
        for (; cursor + 1 < records.size(); cursor += 2) {
            const auto& doc = std::get<Document>(records[cursor]->payload).value;
            check(doc == json::parse(std::get<Text>(records[cursor + 1]->payload).value), "I/O JSON parity");
            check(doc.at("job_id") == std::to_string(job.JobID), "Io event routed to another job");
            if (doc.value("coverage_state", "") == "unsupported" || doc.value("coverage_state", "") == "not_bound") {
                throw std::runtime_error("I/O attach failed: " + doc.dump());
            }
            rows.push_back(doc);
        }
        return rows;
    };
    bool empty = false;
    const auto bind_deadline = Clock::now() + std::chrono::seconds(7);
    while (!empty && Clock::now() < bind_deadline) {
        for (const auto& row : next(bind_deadline)) {
            if (row.at("kind") == "summary") {
                check(row.at("coverage_state") == "observed" && row.at("ops").at(0).at("matched") == "0",
                      "I/O timer did not emit an empty qualified denominator");
                check(row.at("population").at("matched_events") == "0" &&
                      row.at("selection").at("unique_enqueued") == "0" &&
                      row.at("retention").at("unique_ring_dropped") == "0",
                      "empty I/O summary accounting is inconsistent");
                empty = true;
            }
        }
    }
    check(empty, "I/O summary timer never delivered an independently qualified window");
    target.run('I');
    other.run('I');
    std::set<std::string> calls;
    bool early = false;
    unsigned matched = 0;
    const auto done = Clock::now() + std::chrono::seconds(6);
    while ((calls.size() < 40 || matched < 40) && Clock::now() < done) {
        for (const auto& row : next(done)) {
            if (row.at("kind") == "sample") {
                check(row.at("member").at("tgid") == target.pid && row.at("ret") == "2" &&
                      row.at("requested_offset") == "2" && row.at("requested_bytes") == "8", "I/O truth mismatch");
                check(calls.insert(row.at("call_id").get<std::string>()).second, "duplicate I/O call");
                check(row.at("file_ref").is_string() == object, "object mode lacks observed file identity");
                if (!matched) early = true;
            } else if (row.at("kind") == "summary") {
                check(row.at("coverage_state") == "observed", "I/O summary not fully observed: " + row.dump());
                matched += std::stoul(row.at("ops").at(0).at("matched").get<std::string>());
                check(std::stoul(row.at("population").at("matched_events").get<std::string>()) ==
                          std::stoul(row.at("ops").at(0).at("matched").get<std::string>()) &&
                      row.at("retention").contains("unique_ring_dropped"),
                      "I/O summary population/retention accounting missing");
            }
        }
    }
    check(calls.size() == 40 && matched == 40 && early && continuation_seen,
          "I/O ring and timer failed independent delivery/continuation or attribution");
    handle.on_job_removed(job);
    handle.deinit();
    check(registrar.active() == 0 && probe_fds() == initial_fds, "I/O source or probe leaked after detach");
}
void runTracker()
{
    std::atomic<uint32_t> added{0}, removed{0};
    JobPidTracker tracker;
    tracker.set_fork_cb([&](uint32_t pid, uint64_t job) { if (job == 88) added = pid; });
    tracker.set_exit_cb([&](uint32_t pid, uint64_t job) { if (job == 88) removed = pid; });
    check(tracker.start() && tracker.set_pid_job(getpid(), 88), "seed process tracker");
    Fd map(bpf_obj_get(JOBLENS_BPF_PIN_ROOT "/" JOBLENS_PID2JOB_MAP_NAME));
    uint32_t child;
    uint64_t owner = 0;
    {
        Worker w(1);
        child = w.pid;
        check(!bpf_map_lookup_elem(map.value, &child, &owner) && owner == 88, "immediate child ownership");
        w.run('F'); // Includes two threads: neither should get a separate PID owner.
    }
    check(bpf_map_lookup_elem(map.value, &child, &owner) && errno == ENOENT, "synchronous exit removal");
    const auto end = Clock::now() + std::chrono::seconds(2);
    while (!removed && Clock::now() < end) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    check(added == child && removed == child && tracker.pushed_events() == 2 && !tracker.dropped_events(),
          "process notifications missing, duplicated or charged to threads");
    tracker.stop();
    std::cout << "PASS immediate child ownership and fork/exit notification delivery\n";
}

// The two processes have valid, distinct kernel attribution throughout.
// Late selection must not expose a neighbour's earlier I/O. Leave the first
// job attached so that removing the second cannot tear down the BPF object.
void runSelection(const Job& job, const Job& neighbour, const Worker& target,
                  const Worker& other, bool metadata, bool details)
{
    const std::string type = metadata ? "FSMetadataCollector" : "NewIOUsageCollector";
    const auto handle = CollectorRegistry::instance().createCollector(type, "profile_truth");
    const auto route = OutputRouter::build("profile_truth", "profile_test", handle.channels);
    auto* writer = dynamic_cast<ProfileSink*>(WriterManager::instance().find("capture"));
    check(handle.valid() && route.ok() && writer, type + ": test setup");
    NullSourceRegistrar sources;
    CollectorInitContext init(CollectorScope::Job, sources);
    check(handle.init({{"include_process_details", details ? "true" : "false"}}, init), type + ": init");
    const auto count = [&](const Job& sample) -> uint64_t {
        const auto cursor = writer->delivered_count();
        OutputContext ctx(route.router, make_sample("profile_truth", type, sample.JobID,
                                                   "selection:" + std::to_string(cursor)));
        std::get<PeriodicJobBinding>(handle.binding).collect(sample, ctx);
        check(!ctx.had_error() && ctx.submitted() == 2, type + ": output");
        auto rows = writer->wait_delivered(cursor + 2);
        const auto& doc = std::get<Document>(rows.at(cursor)->payload).value;
        check(doc.at("job_id") == sample.JobID, type + ": identity");
        check(doc.at("processes").empty() != details, type + ": detail selection");
        const auto total = [&](const json& bins) {
            check(bins.size() == 64, type + ": latency wire shape changed");
            uint64_t sum = 0;
            for (size_t i = 0; i < bins.size(); ++i) {
                const auto n = bins.at(i).get<uint64_t>();
                check(i < 48 || n == 0, type + ": nonzero reserved latency bucket");
                sum += n;
            }
            return sum;
        };
        if (!metadata) {
            const auto& latency = doc.at("job_latency");
            const auto reads = doc.at("job_total").at("syscr").get<uint64_t>();
            const auto writes = doc.at("job_total").at("syscw").get<uint64_t>();
            const bool target_job = sample.JobID == job.JobID;
            if (target_job) check(reads == 80, "EOF or failed read charged as a transfer");
            check(total(latency.at("read_hist")) == reads + (target_job ? 2 : 0) &&
                  total(latency.at("write_hist")) == writes, "reads, writes or failed calls lost from latency");
            if (details && sample.JobID == job.JobID) {
                bool found = false;
                for (const auto& file : doc.at("files"))
                    if (file.at("path").get<std::string>().find("/memfd:profile-kernel-truth") == 0 &&
                        file.at("total").at("rchar").get<uint64_t>() >= 80) found = true;
                check(found, type + ": wrong fd argument");
            }
            return doc.at("job_total").at("rchar");
        }
        for (const auto& op : doc.at("job_ops"))
            check(total(op.at("latency_hist")) == op.at("calls").get<uint64_t>(),
                  "metadata latency must count successes and failures");
        if (sample.JobID == job.JobID) {
            std::set<std::string> expected{"open", "create", "unlink", "rmdir"};
            for (const auto& op : doc.at("job_ops"))
                if (op.at("errors") == 1 && op.at("last_errno") == -ENOENT)
                    expected.erase(op.at("op_name").get<std::string>());
            check(expected.empty(), type + ": wrong flags or signed return value");
        }
        for (const auto& op : doc.at("job_ops")) {
            if (op.at("op_name") == "getattr") return op.at("success");
        }
        return 0;
    };
    const uint64_t unit = metadata ? 1 : 80;
    handle.on_job_added(job);
    if (metadata) target.run('A');
    target.run('I');
    other.run('I');
    handle.on_job_added(neighbour);
    other.run('I');
    check(count(neighbour) == unit, type + ": unselected neighbour was charged");
    if (!metadata) {
        // Keep a scalar read in flight across two binding epochs.
        other.blockRead();
        handle.on_job_removed(neighbour);
        handle.on_job_added(neighbour);
        other.run('B');
        check(count(neighbour) == unit, type + ": charged a cross-epoch read");
    }
    handle.on_job_removed(neighbour);
    other.run('I');
    target.run('I');
    handle.on_job_added(neighbour);
    other.run('I');
    check(count(neighbour) == 2 * unit, type + ": detached interval or missed reattach");
    if (!metadata) target.run('Z');
    check(count(job) == 2 * unit, type + ": lost enabled target I/O");
    if (!metadata) {
        cpu_set_t allowed;
        check(!sched_getaffinity(other.pid, sizeof(allowed), &allowed), "read worker affinity");
        if (CPU_COUNT(&allowed) >= 2) {
            int cpus[2], n = 0;
            for (int i = 0; i < CPU_SETSIZE && n < 2; ++i)
                if (CPU_ISSET(i, &allowed)) cpus[n++] = i;
            for (int i = 0; i < 2; ++i) {
                cpu_set_t one;
                CPU_ZERO(&one);
                CPU_SET(cpus[i], &one);
                check(!sched_setaffinity(other.pid, sizeof(one), &one), "pin blocked worker");
                if (!i) other.blockRead();
            }
            other.run('B');
            check(!sched_setaffinity(other.pid, sizeof(allowed), &allowed), "restore worker affinity");
            check(count(neighbour) == 2 * unit + 1, "missed cross-CPU read completion");
            std::cout << "PASS cross-CPU read pairing\n";
        }
    }
    handle.on_job_removed(neighbour);
    handle.on_job_removed(job);
    handle.deinit();
    std::cout << "PASS kernel per-job selection: " << type << '\n';
}
} // namespace

int main(int argc, char** argv)
{
    const bool reject_layout = argc == 3 && std::string_view(argv[2]) == "--reject-layout";
    if (argc != 2 && !reject_layout) return 2;
    try {
        if (reject_layout) {
            Config::instance(argv[1]);
            NullSourceRegistrar sources;
            CollectorInitContext init(CollectorScope::Job, sources);
            for (const std::string type : {"NewIOUsageCollector", "FSMetadataCollector"}) {
                const auto handle = CollectorRegistry::instance().createCollector(type, "bad_layout");
                const auto before = probe_fds();
                check(handle.valid() && !handle.init(json::object(), init), type + ": accepted mismatched tracefs");
                check(probe_fds() == before && std::filesystem::is_empty(JOBLENS_BPF_PIN_ROOT),
                      type + ": layout rejected after loading probes or pinning maps");
            }
            std::cout << "PASS rejected inconsistent syscall formats before loading either collector\n";
            return 0;
        }
        runTracker();
        Worker target(200), other(300), shared_first(19, true), shared_second(23, true);
        Config::instance(argv[1]);
        RPCServer::instance(std::string(argv[1]) + ".sock").start();
        auto& writers = WriterManager::instance();
        writers.registerWriter<ProfileSink>("ProfileSink");
        writers.initialize();
        Fd pidmap(pin_map(BPF_MAP_TYPE_LRU_HASH, JOBLENS_PID2JOB_MAP_NAME, sizeof(uint32_t), JOBLENS_PID2JOB_MAX_ENTRIES));
        Fd cgroupmap(pin_map(BPF_MAP_TYPE_HASH, JOBLENS_CGROUP2JOB_MAP_NAME, sizeof(uint64_t), JOBLENS_CGROUP2JOB_MAX_ENTRIES));
        const uint64_t id = 101, neighbour_id = 102;
        const uint32_t t = target.pid, n = other.pid;
        check(bpf_map_update_elem(pidmap.value, &t, &id, BPF_NOEXIST) == 0, "seed target");
        check(bpf_map_update_elem(pidmap.value, &n, &neighbour_id, BPF_NOEXIST) == 0, "seed neighbour");
        Job job;
        job.JobID = id;
        job.JobNativeID = "kernel-fixture";
        job.execution.manager = identity(target.pid);
        job.execution.pid_identities = {job.execution.manager};
        Job neighbour;
        neighbour.JobID = neighbour_id;
        neighbour.execution.manager = identity(other.pid);
        neighbour.execution.pid_identities = {neighbour.execution.manager};
        for (bool details : {false, true}) {
            runSelection(job, neighbour, target, other, false, details);
            runSelection(job, neighbour, target, other, true, details);
        }
        runTransientFork(job, target, other);
        auto syscall = json{{"group_by", "member"}, {"target", {{"kind", "syscall"}, {"name", "getrusage"}}}};
        runPoint(job, target, other, syscall, 'P', 200);
        std::cout << "PASS profile kernel syscall: 200 own, 0 neighbour, valid zero, NDJSON parity, closed probes\n";
        auto function = json{{"group_by", "member"}, {"target", {{"kind", "function"}, {"name", "profile_kernel_truth_point"},
                              {"module", {{"basename", "profile_kernel_test"}}}}}};
        runPoint(job, target, other, function, 'F', 31);
        std::cout << "PASS profile kernel function: 31 across threads, same-inode neighbour excluded\n";
        // Two positive-PID links can both fire for tasks sharing an mm.
        // Exact per-member truth must still be 19 and 23, not 38 and 46.
        Job shared_job = job;
        shared_job.JobID = 103;
        shared_job.execution.manager = identity(shared_first.pid);
        shared_job.execution.pid_identities = {identity(shared_first.pid), identity(shared_second.pid)};
        for (const auto& member : shared_job.execution.pid_identities) {
            const u32 pid = member.pid;
            check(bpf_map_update_elem(pidmap.value, &pid, &shared_job.JobID, BPF_NOEXIST) == 0,
                  "seed verified positive-PID shared-mm member");
        }
        runPoint(shared_job, shared_first, shared_second, function, 'M', 19, false, false, 23);
        std::cout << "PASS profile kernel function: distinct link cookies for shared-mm members\n";
        runPoint(job, target, other, {{"mode", "function"}, {"target", function.at("target")}}, 'F', 31, false, true);
        std::cout << "PASS profile kernel strict span: real function entry/return and histogram\n";
        runIo(job, target, other, false);
        runIo(job, target, other, true);
        std::cout << "PASS profile kernel I/O: fd_only and object truth, ring budget continuation, timer denominator, detach\n";
        runIoPreset(job, target, other, false);
        runIoPreset(job, target, other, true);
        std::cout << "PASS file-io / file-io-summary: 80 own, 0 neighbour, distinct shapes, complete tail\n";
        check(bpf_map_delete_elem(pidmap.value, &t) == 0, "remove member attribution");
        runPoint(job, target, other, syscall, 'P', 0, true);
        std::cout << "PASS profile kernel unattached is not zero\n";
        writers.shutdown();
        RPCServer::instance().stop();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL profile kernel: " << e.what() << '\n';
        WriterManager::instance().shutdown();
        return 1;
    }
}
