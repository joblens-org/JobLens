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
#include "collector/file_io_sample_collector.hpp"

#include "collector/profile_capture.hpp"
#include "collector/profile_io_ring.hpp"
#include "collector/profile_io_trace.hpp"
#include "collector/profile_runtime.hpp"
#include "collector/bank_producer.hpp"
#include "collector/capture_preset.hpp"
#include "core/collector_execution_context.hpp"
#include "core/collector_registry.hpp"
#include "ebpf/profile_observation.h"

#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <spdlog/spdlog.h>
#include <sys/random.h>
#include <sys/timerfd.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <limits>
#include <utility>

namespace {
using namespace profile;
using nlohmann::json;

constexpr std::string_view schema = "file_io_sample/v1";
constexpr std::array<std::string_view, PROFILE_IO_OPS> op_names{"read", "write", "pread64", "pwrite64"};
constexpr std::array<std::string_view, PROFILE_IO_RESULTS> result_names{
    "full_positive", "short_positive", "zero", "errno", "restart", "unexpected"};
constexpr std::array<std::string_view, 5> identity_names{
    "fd_only", "no_vfs_evidence", "unknown", "ambiguous_vfs_evidence", "inode_tuple"};
constexpr std::array<std::string_view, 5> file_types{"unknown", "regular", "pipe", "socket", "other"};

unsigned opIndex(Syscall op)
{
    switch (op) {
        case Syscall::Read: return PROFILE_IO_READ;
        case Syscall::Write: return PROFILE_IO_WRITE;
        case Syscall::Pread64: return PROFILE_IO_PREAD;
        case Syscall::Pwrite64: return PROFILE_IO_PWRITE;
        default: throw CaptureError("unsupported", "unexpected I/O syscall");
    }
}

struct IoCapture final : BpfCapture {
    // Load both VFS entry programs only when both directions are requested.
    IoCapture(const Job& job, uint64_t generation, const FileIOOptions& options, SourceRegistrar* registrar,
              std::initializer_list<std::string_view> programs)
        : BpfCapture(job, generation, "profile_file_io.bpf.o", programs),
          ring(mapFd("io_ring"), options.stack == Stack::User), prefix(ring.stride())
    {
        const bool object = options.identity_mode == IdentityMode::Object;
        const uint32_t key = 0;
        const profile_io_config config{
            uint64_t(options.tail_us.value_or(0)) * 1000, options.sample_every, object};
        if (bpf_map_update_elem(mapFd("io_config"), &key, &config, BPF_EXIST)) {
            throw CaptureError("not_bound", "cannot initialize I/O configuration map");
        }
        if (object && getrandom(file_key.data(), file_key.size(), GRND_NONBLOCK) !=
                          static_cast<ssize_t>(file_key.size())) {
            throw CaptureError("not_bound", "cannot obtain capture-local file reference key");
        }
        addLink(bpf_program__attach(program("io_thread_exit")));
        bool read = false, write = false;
        for (auto typed : options.ops) {
            const auto op = opIndex(typed);
            enabled_ops |= 1u << op;
            read |= !profile_io_is_write(op);
            write |= profile_io_is_write(op);
            const std::string name(op_names[op]);
            addLink(bpf_program__attach(program("io_enter_" + name)));
            addLink(bpf_program__attach(program((options.stack == Stack::User ? "io_stack_" : "io_exit_") + name)));
        }
        if (object && read) addLink(bpf_program__attach_trace(program("io_vfs_read")));
        if (object && write) addLink(bpf_program__attach_trace(program("io_vfs_write")));
        // Factory thread: registrar mutex -> poller mutex; the poller releases
        // its mutex before invoking the sink. Register before enabling the gate.
        if (registrar) {
            registration = registrar->watch_probe({ProbeKind::RingBuffer, ring.epollFd(), "profile-file-io"});
            if (!registration) throw CaptureError("not_bound", "cannot register private I/O ring");
        }
        object_mode = object;
    }

    ~IoCapture() override
    {
        registration.reset(); // borrowed epoll FD is still alive
        const auto backlog = ring.producer() - ring.consumer();
        if (backlog) {
            // The gate has closed; a former writer may still be in flight.
            // This is an observed lower bound, not proof of a complete tail.
            spdlog::warn("FileIOSampleCollector: capture {} retired with at least {} unread ring bytes; tail incomplete",
                         generation(), backlog);
        }
    }

    static std::shared_ptr<IoCapture> open(const Job& job, uint64_t generation,
                                           const FileIOOptions& options, SourceRegistrar* registrar)
    {
        const bool stack = options.stack == Stack::User;
        if (stack && libbpf_probe_bpf_helper(BPF_PROG_TYPE_TRACEPOINT, BPF_FUNC_get_stack, nullptr) != 1) {
            throw CaptureError("unsupported", "tracepoint user stack helper is unavailable");
        }
        if (!IoRing::supported()) throw CaptureError("unsupported", "fixed-prefix I/O drain requires libbpf >= 1.5");
        bool read = false, write = false;
        for (auto typed : options.ops) {
            const auto op = opIndex(typed);
            if (!ioTraceAvailable(op_names[op], profile_io_positioned(op))) {
                throw CaptureError("unsupported", "unexpected or inaccessible named syscall format: " + std::string(op_names[op]));
            }
            read |= !profile_io_is_write(op);
            write |= profile_io_is_write(op);
        }
        const bool object = options.identity_mode == IdentityMode::Object;
        if (object && ((read && !ioVfsPrototype(false)) || (write && !ioVfsPrototype(true)))) {
            throw CaptureError("unsupported", "required VFS fentry prototype is not available");
        }
        // BpfCapture's allowlist accepts an initializer list. Four short-lived
        // program sets would otherwise require enumerating every op selection;
        // load the fixed syscall programs but attach only the requested pairs.
#define IO_TRACE_ENTER "io_thread_exit", "io_enter_read", "io_enter_write", "io_enter_pread64", "io_enter_pwrite64"
#define IO_TRACE_EXIT "io_exit_read", "io_exit_write", "io_exit_pread64", "io_exit_pwrite64"
#define IO_TRACE_STACK "io_stack_read", "io_stack_write", "io_stack_pread64", "io_stack_pwrite64"
        auto create = [&](std::initializer_list<std::string_view> programs) {
            return std::make_shared<IoCapture>(job, generation, options, registrar, programs);
        };
        if (stack) {
            if (object && read && write) return create({IO_TRACE_ENTER, IO_TRACE_STACK, "io_vfs_read", "io_vfs_write"});
            if (object && read) return create({IO_TRACE_ENTER, IO_TRACE_STACK, "io_vfs_read"});
            if (object && write) return create({IO_TRACE_ENTER, IO_TRACE_STACK, "io_vfs_write"});
            return create({IO_TRACE_ENTER, IO_TRACE_STACK});
        }
        if (object && read && write) return create({IO_TRACE_ENTER, IO_TRACE_EXIT, "io_vfs_read", "io_vfs_write"});
        if (object && read) return create({IO_TRACE_ENTER, IO_TRACE_EXIT, "io_vfs_read"});
        if (object && write) return create({IO_TRACE_ENTER, IO_TRACE_EXIT, "io_vfs_write"});
        return create({IO_TRACE_ENTER, IO_TRACE_EXIT});
#undef IO_TRACE_ENTER
#undef IO_TRACE_EXIT
#undef IO_TRACE_STACK
    }

    std::string fileRef(const profile_io_sample& sample) const
    {
        const std::array<profile_io_u64, 2> bytes{sample.dev, sample.inode};
        unsigned char digest[EVP_MAX_MD_SIZE];
        unsigned int length = 0;
        if (!HMAC(EVP_sha256(), file_key.data(), file_key.size(),
                  reinterpret_cast<const unsigned char*>(bytes.data()), sizeof(bytes), digest, &length) || length < 16) {
            return {};
        }
        constexpr std::string_view hex = "0123456789abcdef";
        std::string ref = "f-";
        for (unsigned i = 0; i < 16; ++i) {
            ref += hex[digest[i] >> 4];
            ref += hex[digest[i] & 15];
        }
        return ref;
    }

    IoRing ring;
    IoRingPrefix prefix;
    std::optional<SourceRegistration> registration;
    unsigned enabled_ops = 0;
    bool object_mode = false;
    bool failed = false;
    uint64_t consumed = 0, routed = 0, rejected = 0;
    std::array<unsigned char, 32> file_key{};
};

json sampleRecord(const IoCapture& probe, const BindingView& view, std::string_view collector,
                  std::string_view backend, const profile_io_stacked_sample& wire)
{
    const auto& item = wire.sample;
    if (!item.window_seq || !item.cpu_ordinal || item.cpu >= probe.cpuCount() || !item.thread.tid ||
        !item.thread.birth_ns || !item.begin_ns || item.end_ns < item.begin_ns ||
        !profile_io_valid_op(item.op) || !(probe.enabled_ops & (1u << item.op)) ||
        !item.reasons || item.reasons > (PROFILE_IO_RANDOM | PROFILE_IO_TAIL) ||
        item.member >= probe.members().size() || item.append > PROFILE_IO_APPEND_UNKNOWN ||
        item.identity >= identity_names.size() || item.file_type >= file_types.size() ||
        probe.object_mode == (item.identity == PROFILE_IO_FD_ONLY)) return nullptr;
    const auto& member = probe.members()[item.member];
    if (item.thread.tgid != static_cast<uint32_t>(member.pid)) return nullptr;
    auto data = record(schema, "sample", view, collector, backend,
                       {unsigned(item.window_seq & 1), item.window_seq, item.begin_ns, item.end_ns});
    const auto reference = item.identity == PROFILE_IO_INODE_TUPLE && item.inode ? probe.fileRef(item) : "";
    const auto error = profile_io_errno(item.ret);
    const auto result = profile_io_result(item.ret, item.requested_bytes);
    data.update({
        {"call_id", std::to_string(item.window_seq) + ":" + std::to_string(item.cpu) + ":" + std::to_string(item.cpu_ordinal)},
        {"member", {{"tgid", member.pid}, {"start_ticks", std::to_string(member.start_ticks)}}},
        {"thread_id", item.thread.tid}, {"thread_birth", std::to_string(item.thread.birth_ns)},
        {"op", op_names[item.op]}, {"fd", item.fd},
        {"file_ref", reference.empty() ? json(nullptr) : json(reference)},
        {"file_type", file_types[item.file_type]},
        {"identity_quality", item.identity == PROFILE_IO_INODE_TUPLE && reference.empty() ?
                                                 "unknown" : identity_names[item.identity]},
        {"requested_bytes", std::to_string(item.requested_bytes)},
        {"requested_offset", profile_io_positioned(item.op) ? json(std::to_string(item.requested_offset)) : json(nullptr)},
        {"ret", std::to_string(item.ret)}, {"errno", error ? json(error) : json(nullptr)},
        {"result", result_names[result]},
        {"transferred_bytes", std::to_string(profile_io_bytes(item.ret))},
        {"append_flag_observed", item.append == PROFILE_IO_APPEND_UNKNOWN ? json(nullptr) : json(item.append == 1)},
        {"begin_ns", std::to_string(item.begin_ns)}, {"end_ns", std::to_string(item.end_ns)},
        {"reasons", json::array()}, {"stack", {{"state", "disabled"}}},
        {"population_state", "retained"},
    });
    if (item.reasons & PROFILE_IO_RANDOM) data["reasons"].push_back("random");
    if (item.reasons & PROFILE_IO_TAIL) data["reasons"].push_back("tail");
    if (item.identity == PROFILE_IO_AMBIGUOUS || item.identity == PROFILE_IO_UNKNOWN ||
        (item.identity == PROFILE_IO_NO_VFS && item.ret > 0) ||
        (item.identity == PROFILE_IO_INODE_TUPLE && reference.empty())) data["coverage_state"] = "partial";
    if (wire.stack_state != PROFILE_IO_STACK_DISABLED) {
        auto frames = json::array();
        constexpr std::string_view hex = "0123456789abcdef";
        for (unsigned i = 0; i < std::min(unsigned(PROFILE_IO_STACK_MAX), wire.stack_slots); ++i) {
            const auto& frame = wire.frames[i];
            if (!profile_io_visible_frame(&frame)) continue;
            std::string build_id;
            for (const auto byte : frame.build_id) {
                build_id += hex[byte >> 4];
                build_id += hex[byte & 15];
            }
            frames.push_back({{"build_id", build_id}, {"file_offset", std::to_string(frame.offset)}});
        }
        if ((wire.stack_state == PROFILE_IO_STACK_COMPLETE || wire.stack_state == PROFILE_IO_STACK_PARTIAL) && !frames.empty()) {
            const bool partial = wire.stack_state == PROFILE_IO_STACK_PARTIAL || frames.size() != wire.stack_slots;
            data["stack"] = {{"state", partial ? "partial" : "available"}, {"frames", std::move(frames)},
                             {"arch", "x86_64"}, {"offset_kind", "elf_file_offset"},
                             {"depth_limit_reached", wire.stack_slots == PROFILE_IO_STACK_MAX}};
            if (partial) data["stack"]["reason"] = "missing_build_ids";
        } else {
            const auto reason = wire.stack_state == PROFILE_IO_STACK_UNSUPPORTED ? "unsupported" :
                wire.stack_state == PROFILE_IO_STACK_NO_BUILD_IDS ? "missing_build_ids" : "unwind_failed";
            data["stack"] = {{"state", "unavailable"}, {"reason", reason}};
        }
    }
    return data;
}

json summaryRecord(IoCapture& probe, const FileIOOptions& options, const BindingView& view,
                   std::string_view collector, std::string_view backend, const Window& window,
                   std::optional<ObservationWindow>& observed)
{
    const auto cpus = probe.readBank<profile_io_stats>(window.bank);
    uint64_t first = 0, last = 0;
    for (const auto& cpu : cpus) {
        if (cpu.first_begin_ns && (!first || cpu.first_begin_ns < first)) first = cpu.first_begin_ns;
        last = std::max(last, cpu.last_end_ns);
    }
    observed = observation(window, first, last);
    auto data = record(schema, "summary", view, collector, backend, window);
    bool overflow = false;
    const auto add = [&](uint64_t a, uint64_t b) -> uint64_t {
        if (b > std::numeric_limits<uint64_t>::max() - a) {
            overflow = true;
            return std::numeric_limits<uint64_t>::max();
        }
        return a + b;
    };
    data["ops"] = json::array();
    bool counts_ok = true;
    uint64_t matched_total = 0;
    uint64_t op_random_candidates = 0, op_tail_candidates = 0, op_random_kept = 0, op_tail_kept = 0, op_unique_kept = 0;
    for (const auto typed : options.ops) {
        const auto op = opIndex(typed);
        profile_io_op_counts count{};
        for (const auto& cpu : cpus) {
            const auto& values = cpu.ops[op];
            count.matched = add(count.matched, values.matched);
            count.slow = add(count.slow, values.slow);
            count.random_candidates = add(count.random_candidates, values.random_candidates);
            count.tail_candidates = add(count.tail_candidates, values.tail_candidates);
            count.random_kept = add(count.random_kept, values.random_kept);
            count.tail_kept = add(count.tail_kept, values.tail_kept);
            count.unique_kept = add(count.unique_kept, values.unique_kept);
            for (unsigned bin = 0; bin < PROFILE_IO_BINS; ++bin) count.requested_size[bin] = add(count.requested_size[bin], values.requested_size[bin]);
            for (unsigned result = 0; result < PROFILE_IO_RESULTS; ++result) count.results[result] = add(count.results[result], values.results[result]);
        }
        auto bins = json::array();
        auto results = json::object();
        uint64_t histogram_total = 0, result_total = 0;
        for (unsigned bin = 0; bin < PROFILE_IO_BINS; ++bin) {
            histogram_total = add(histogram_total, count.requested_size[bin]);
            if (count.requested_size[bin]) bins.push_back({bin, std::to_string(count.requested_size[bin])});
        }
        for (unsigned i = 0; i < PROFILE_IO_RESULTS; ++i) {
            result_total = add(result_total, count.results[i]);
            results[std::string(result_names[i])] = std::to_string(count.results[i]);
        }
        counts_ok &= histogram_total == count.matched && result_total == count.matched && count.slow <= count.matched;
        counts_ok &= count.random_candidates <= count.matched && count.tail_candidates == count.slow &&
            count.random_kept <= count.random_candidates && count.tail_kept <= count.tail_candidates;
        op_random_candidates = add(op_random_candidates, count.random_candidates);
        op_tail_candidates = add(op_tail_candidates, count.tail_candidates);
        op_random_kept = add(op_random_kept, count.random_kept);
        op_tail_kept = add(op_tail_kept, count.tail_kept);
        op_unique_kept = add(op_unique_kept, count.unique_kept);
        matched_total = add(matched_total, count.matched);
        data["ops"].push_back({{"op", op_names[op]}, {"matched", std::to_string(count.matched)},
                              {"slow_total", std::to_string(count.slow)}, {"request_hist", {{"unit", "byte"}, {"bins", bins}}},
                              {"results", results}, {"random_candidates", std::to_string(count.random_candidates)},
                              {"tail_candidates", std::to_string(count.tail_candidates)}, {"random_kept", std::to_string(count.random_kept)},
                              {"tail_kept", std::to_string(count.tail_kept)}, {"unique_kept", std::to_string(count.unique_kept)}});
    }
    const auto sum = [&](profile_io_u64 profile_io_stats::*field) {
        uint64_t result = 0;
        for (const auto& cpu : cpus) result = add(result, cpu.*field);
        return result;
    };
    const uint64_t samples = sum(&profile_io_stats::samples), dropped = sum(&profile_io_stats::ring_dropped);
    const uint64_t dual = sum(&profile_io_stats::dual_retained), dual_dropped = sum(&profile_io_stats::dual_ring_dropped);
    data["sampling"] = {{"sample_every", options.sample_every}, {"tail_us", options.tail_us ? json(*options.tail_us) : json(nullptr)},
                        {"unique_enqueued", std::to_string(samples)}, {"unique_ring_dropped", std::to_string(dropped)},
                        {"dual_enqueued", std::to_string(dual)}, {"dual_ring_dropped", std::to_string(dual_dropped)}};
    data["population"] = {
        {"matched_events", std::to_string(matched_total)},
        {"random_candidates", std::to_string(op_random_candidates)},
        {"tail_candidates", std::to_string(op_tail_candidates)}
    };
    data["selection"] = {
        {"unique_enqueued", std::to_string(samples)},
        {"random_retained", std::to_string(op_random_kept)},
        {"tail_retained", std::to_string(op_tail_kept)}
    };
    uint64_t retained_sum = 0, dropped_sum = 0, contended = 0;
    for (unsigned i = 0; i < 2; ++i) {
        const auto reason = i == 0 ? "random" : "tail";
        const auto per_reason = [&](profile_io_u64 profile_io_reason_counts::*field) {
            uint64_t result = 0;
            for (const auto& cpu : cpus) result = add(result, cpu.reasons[i].*field);
            return result;
        };
        const auto candidates = per_reason(&profile_io_reason_counts::candidates);
        const auto retained = per_reason(&profile_io_reason_counts::retained);
        const auto quota = per_reason(&profile_io_reason_counts::quota_omitted);
        const auto contention = per_reason(&profile_io_reason_counts::quota_contended);
        const auto ring_loss = per_reason(&profile_io_reason_counts::ring_dropped);
        counts_ok &= candidates == (i == 0 ? op_random_candidates : op_tail_candidates) &&
            retained == (i == 0 ? op_random_kept : op_tail_kept) &&
            candidates == add(add(retained, quota), add(contention, ring_loss)) &&
            add(retained, ring_loss) <= (i == 0 ? PROFILE_IO_RANDOM_LIMIT : PROFILE_IO_TAIL_LIMIT);
        retained_sum = add(retained_sum, retained);
        dropped_sum = add(dropped_sum, ring_loss);
        contended = add(contended, contention);
        data["sampling"][reason] = {{"selection_truncated", quota || contention || ring_loss}, {"candidates", std::to_string(candidates)}, {"enqueued", std::to_string(retained)},
                                     {"quota_omitted", std::to_string(quota)}, {"quota_contention", std::to_string(contention)},
                                     {"ring_dropped", std::to_string(ring_loss)}};
    }
    counts_ok &= samples == op_unique_kept && retained_sum == add(samples, dual) && dropped_sum == add(dropped, dual_dropped);
    auto quality = json::object();
    bool loss = probe.rejected || contended || dropped;
    const auto deviation = [&](const char* key, profile_io_u64 profile_io_stats::*field) {
        auto count = sum(field);
        quality[key] = std::to_string(count);
        loss |= count != 0;
    };
    deviation("orphan_exit", &profile_io_stats::orphan_exit);
    deviation("unpaired_exit", &profile_io_stats::unpaired_exit);
    deviation("pending_full", &profile_io_stats::pending_full);
    deviation("duplicate_enter", &profile_io_stats::duplicate_enter);
    deviation("censored", &profile_io_stats::censored);
    deviation("ambiguous_vfs", &profile_io_stats::ambiguous_vfs);
    deviation("unknown_vfs", &profile_io_stats::unknown_vfs);
    deviation("missing_vfs_on_transfer", &profile_io_stats::missing_vfs_on_transfer);
    data["stack_quality"] = {{"unsupported", std::to_string(sum(&profile_io_stats::stack_unsupported))},
                             {"unwind_failed", std::to_string(sum(&profile_io_stats::stack_unwind_failed))},
                             {"no_build_ids", std::to_string(sum(&profile_io_stats::stack_no_build_ids))},
                             {"partial", std::to_string(sum(&profile_io_stats::stack_partial))}};
    quality["counter_conservation"] = counts_ok && !overflow;
    quality["counter_overflow"] = overflow;
    data["quality"] = std::move(quality);
    // These are capture totals, not per-window; a summary may reach the writer
    // before samples of that window. Never subtract them from the bank counts.
    data["ring_capture_totals"] = {{"consumed", std::to_string(probe.consumed)},
                                   {"routed", std::to_string(probe.routed)},
                                   {"rejected", std::to_string(probe.rejected)}};
    data["retention"] = {
        {"unique_enqueued", std::to_string(samples)},
        {"unique_ring_dropped", std::to_string(dropped)},
        {"dual_enqueued", std::to_string(dual)},
        {"dual_ring_dropped", std::to_string(dual_dropped)}
    };
    if (loss || overflow || !counts_ok || probe.failed) data["coverage_state"] = "partial";
    return data;
}
} // namespace

namespace joblens::capture {
namespace {
class IoProducer final : public BankProducer {
public:
    IoProducer(std::shared_ptr<IoCapture> probe, const Job& job, const FileIOOptions& options, bool summary_only)
        : BankProducer(probe), io_(*probe), view_{job, io_.generation(), {}, "observed", {}},
          options_(options), summary_only_(summary_only) {}

    Batch readWindow(const std::optional<Window>& window, bool final) override {
        Batch out;
        if (window) {
            const char* backend = io_.object_mode ? "syscall_vfs_fentry" : "syscall_fd_only";
            std::optional<ObservationWindow> observed;
            const auto summary = summaryRecord(io_, options_, view_, "file-io", backend, *window, observed);
            const auto& sample = summary.at("sampling");
            submitted_ += std::stoull(sample.at("unique_enqueued").get<std::string>());
            uint64_t matched = 0;
            for (const auto& entry : summary.at("ops")) matched += std::stoull(entry.at("matched").get<std::string>());
            // A deliberate sampling ratio reduces coverage but does not imply
            // the admitted ring prefix was lost. Track those two facts apart.
            if (matched > std::stoull(sample.at("unique_enqueued").get<std::string>()))
                out.faults |= producer_loss;
            if (summary.at("coverage_state") != "observed" ||
                sample["random"]["selection_truncated"] == true || sample["tail"]["selection_truncated"] == true)
                out.faults |= producer_loss;
            if (sample.at("unique_ring_dropped") != "0" || !summary.at("quality").at("counter_conservation").get<bool>())
                lost_ = true;
            if (summary_only_) out.records.push_back(summary);
        }

        const auto backend = io_.object_mode ? "syscall_vfs_fentry" : "syscall_fd_only";
        const bool stable = final && io_.tailRead() && io_.quiet();
        if (stable && !final_pos_) final_pos_ = io_.ring.producer();
        if (!io_.prefix.active() &&
            !io_.prefix.accept(io_.ring.consumer(), final_pos_.value_or(io_.ring.producer())))
            throw CaptureError("partial", "invalid capture I/O ring prefix");
        for (size_t count = 0; count < 64; ++count) {
            const auto remaining = io_.prefix.remaining(io_.ring.consumer());
            if (!remaining) throw CaptureError("partial", "I/O capture crossed its ring prefix");
            if (!*remaining) { io_.prefix.reset(); break; }
            profile_io_stacked_sample item{};
            const auto rc = io_.ring.readOne(item);
            if (rc == IoRing::Read::Busy) break;
            if (rc != IoRing::Read::Item) throw CaptureError("partial", "invalid I/O capture record");
            ++consumed_;
            auto record = sampleRecord(io_, view_, "file-io", backend, item);
            if (record.is_null()) { out.faults |= invalid_observation; lost_ = true; continue; }
            if (record.at("coverage_state") != "observed") out.faults |= producer_loss;
            // Both presets must drain and validate the ring, but the summary
            // receipt only accepts window aggregates, never individual samples.
            if (!summary_only_) out.records.push_back(std::move(record));
        }

        if (final_pos_ && io_.ring.consumer() == *final_pos_) {
            profile_io_thread key{};
            const int rc = bpf_map_get_next_key(io_.mapFd("io_pending"), nullptr, &key);
            if (rc == 0 || (io_.issues() & PROFILE_ISSUE_CENSORED)) out.faults |= open_interval;
            else if (rc != -ENOENT) throw CaptureError("partial", "cannot verify final I/O pending map");
            if (submitted_ != consumed_) out.faults |= producer_loss;
            out.finished = true;
            out.tail_complete = !lost_ && submitted_ == consumed_ && !(out.faults & open_interval);
        }
        return out;
    }
private:
    IoCapture& io_;
    const BindingView view_;
    const FileIOOptions options_;
    const bool summary_only_;
    uint64_t submitted_ = 0, consumed_ = 0;
    bool lost_ = false;
    std::optional<unsigned long> final_pos_;
};

ProducerFactory configureIo(const json& params, const RecordShape& shape) {
    const auto options = std::get<FileIOOptions>(parseOptions("FileIOSampleCollector", params));
    const bool summary_only = shape.kind == "summary";
    return [options, summary_only](const Job& job, uint64_t generation) {
        auto probe = IoCapture::open(job, generation, options, nullptr);
        probe->prepare(job);
        return std::make_unique<IoProducer>(std::move(probe), job, options, summary_only);
    };
}

const PresetRegistration preset{"file-io", {{std::string(schema), "sample"}}, configureIo, LegacyOptions::Flat};
const PresetRegistration summaryPreset{"file-io-summary", {{std::string(schema), "summary"}}, configureIo, LegacyOptions::Flat};
} // namespace
} // namespace joblens::capture

struct FileIOSampleCollector::Impl {
    ~Impl()
    {
        if (bindings) bindings->stop();
        timer_registration.reset();
        if (timer >= 0) close(timer);
    }

    bool setTimer(bool active) noexcept
    {
        if (active == timer_active) return true;
        itimerspec spec{};
        if (active) {
            spec.it_interval.tv_sec = options.summary_ms / 1000;
            spec.it_interval.tv_nsec = (options.summary_ms % 1000) * 1000000L;
            spec.it_value = spec.it_interval;
        }
        if (timerfd_settime(timer, 0, &spec, nullptr)) return false;
        timer_active = active;
        return true;
    }

    FileIOOptions options;
    SourceRegistrar* sources = nullptr;
    int timer = -1;
    bool timer_active = false;
    std::optional<SourceRegistration> timer_registration;
    std::unique_ptr<Bindings> bindings;
    std::vector<std::pair<uint64_t, uint64_t>> summary_due; // JobID, capture generation
    size_t summary_cursor = 0;
    uint64_t last_ring = 0;
};

FileIOSampleCollector::FileIOSampleCollector() = default;
FileIOSampleCollector::~FileIOSampleCollector() = default;

bool FileIOSampleCollector::init(const json& config, CollectorInitContext& context)
{
    try {
        auto impl = std::make_unique<Impl>();
        impl->options = std::get<FileIOOptions>(parseOptions("FileIOSampleCollector", config.at("options")));
        impl->sources = &context.sources();
        impl->timer = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
        if (impl->timer < 0) return false;
        impl->timer_registration = impl->sources->watch_fd(impl->timer, Interest::Readable);
        if (!impl->timer_registration) return false;
        impl->bindings = std::make_unique<Bindings>([state = impl.get()](const Job& job, uint64_t generation) {
            return IoCapture::open(job, generation, state->options, state->sources);
        });
        impl_ = std::move(impl);
        return true;
    } catch (const std::exception& error) {
        spdlog::error("FileIOSampleCollector: {}", error.what());
        return false;
    }
}

void FileIOSampleCollector::deinit() noexcept { impl_.reset(); }

std::vector<OutputChannel> FileIOSampleCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text}};
}

void FileIOSampleCollector::on_job_added(const Job& job) { on_job_updated(job); }

void FileIOSampleCollector::on_job_updated(const Job& job)
{
    if (!impl_) return;
    if (!impl_->setTimer(true)) {
        spdlog::error("FileIOSampleCollector: cannot arm summary timer: {}", errno);
        return;
    }
    impl_->bindings->update(job);
}

void FileIOSampleCollector::on_job_removed(const Job& job)
{
    if (!impl_) return;
    impl_->bindings->remove(job);
    if (impl_->bindings->all().empty() && !impl_->setTimer(false)) {
        spdlog::error("FileIOSampleCollector: cannot disarm summary timer: {}", errno);
    }
}

DrainOutcome FileIOSampleCollector::on_ready(const ReadySources& ready, const WorkBudget& budget,
                                              JobEventContext& context)
{
    DrainOutcome outcome;
    if (!impl_) return outcome;
    auto& state = *impl_;
    const auto backend = state.options.identity_mode == IdentityMode::Object ? "syscall_vfs_fentry" : "syscall_fd_only";
    const auto collector = get_name();
    auto views = state.bindings->all();
    const auto timeLeft = [&] { return std::chrono::steady_clock::now() < budget.deadline; };
    auto matches = [&](SourceHandle handle) {
        return std::any_of(ready.begin(), ready.end(), [&](const auto& item) { return item.source == handle; });
    };
    auto output = [&](const BindingView& view, const json& data,
                      std::optional<ObservationWindow> observed = std::nullopt) {
        auto session = context.open_session(view.job);
        profile::emit(session.context(), data, observed);
        return !session.had_error();
    };
    const bool continuing = state.summary_cursor < state.summary_due.size() ||
        std::any_of(views.begin(), views.end(), [](const auto& view) {
            auto* probe = dynamic_cast<IoCapture*>(view.probe.get());
            return probe && probe->prefix.active();
        });
    const auto timer_handle = state.timer_registration->handle();
    const bool timer_ready = matches(timer_handle);
    const bool accept_timer = timer_ready && !continuing;
    if (timer_ready && continuing && state.summary_due.empty()) {
        if (!state.sources->rearm(timer_handle)) context.record_error("FileIOSampleCollector: cannot defer summary timer");
    }
    if (accept_timer) {
        uint64_t ticks = 0;
        ssize_t n;
        do { n = read(state.timer, &ticks, sizeof(ticks)); } while (n < 0 && errno == EINTR && timeLeft());
        if (n == sizeof(ticks)) {
            state.summary_due.clear();
            state.summary_cursor = 0;
            for (const auto& view : views) state.summary_due.emplace_back(view.job.JobID, view.generation);
        } else if (n < 0 && errno != EAGAIN && errno != EINTR) {
            context.record_error("FileIOSampleCollector: cannot read summary timer");
        }
    }
    // A summary-only tick never samples producer positions or reads ring data.
    // Service at most one stats-bank read per turn, and never reset active banks.
    const bool summary_batch = state.summary_cursor < state.summary_due.size();
    if (summary_batch && timeLeft()) {
        const auto [job_id, generation] = state.summary_due[state.summary_cursor++];
        auto it = std::find_if(views.begin(), views.end(), [&](const auto& view) {
            return view.job.JobID == job_id && view.generation == generation;
        });
        if (it != views.end()) {
            if (auto* probe = dynamic_cast<IoCapture*>(it->probe.get()); probe && probe->valid()) {
                try {
                    if (const auto window = probe->window()) {
                        std::optional<ObservationWindow> observed;
                        auto data = summaryRecord(*probe, state.options, *it, collector, backend, *window, observed);
                        if (!probe->valid()) data["coverage_state"] = "partial";
                        (void)output(*it, data, observed);
                    }
                } catch (const CaptureError& error) {
                    auto data = record(schema, "status", *it, collector, backend, {});
                    data["coverage_state"] = "partial";
                    data["reason"] = error.what();
                    (void)output(*it, data);
                }
            } else {
                const auto data = record(schema, "status", *it, collector, "unavailable", {});
                (void)output(*it, data);
            }
        }
    }
    const bool more_summaries = state.summary_cursor < state.summary_due.size();
    if ((accept_timer || summary_batch) && !more_summaries) {
        state.summary_due.clear();
        state.summary_cursor = 0;
        if (!state.sources->rearm(timer_handle)) context.record_error("FileIOSampleCollector: cannot rearm summary timer");
    }

    auto failRing = [&](IoCapture& probe, const char* reason) {
        probe.prefix.reset();
        probe.failed = true;
        probe.registration.reset();
        spdlog::error("FileIOSampleCollector: capture {}: {}", probe.generation(), reason);
    };
    std::vector<std::pair<IoCapture*, const BindingView*>> rings;
    for (const auto& view : views) {
        auto* probe = dynamic_cast<IoCapture*>(view.probe.get());
        if (probe && !probe->failed && probe->registration) rings.emplace_back(probe, &view);
    }
    std::sort(rings.begin(), rings.end(), [](const auto& a, const auto& b) {
        return a.first->generation() < b.first->generation();
    });
    std::rotate(rings.begin(), std::find_if(rings.begin(), rings.end(), [&](const auto& item) {
        return item.first->generation() > state.last_ring;
    }), rings.end());
    auto rearm = [&](IoCapture& probe) {
        if (!state.sources->rearm(probe.registration->handle())) failRing(probe, "cannot rearm I/O ring");
    };
    // Do not take a new moving prefix while completing a batch. Rearm newly
    // ready, unaccepted rings so they can start a separate batch. No old ready
    // handle ever delivers data through a new binding.
    for (auto [probe, view] : rings) {
        (void)view;
        if (!probe->prefix.active() && matches(probe->registration->handle())) {
            if (continuing || !probe->valid()) rearm(*probe);
            else if (!probe->prefix.accept(probe->ring.consumer(), probe->ring.producer())) {
                failRing(*probe, "invalid I/O ring watermark");
            }
        }
    }

    size_t bytes = 0;
    const auto canRead = [&](const IoRing& ring) {
        return outcome.consumed < budget.max_events && budget.max_bytes - bytes >= ring.stride() && timeLeft();
    };
    for (auto [probe, view] : rings) {
        if (!probe->prefix.active()) continue;
        if (!probe->valid()) {
            // The whole private ring is now stale. Leave it disarmed; teardown
            // accounts the unread tail without routing it to a reused JobID.
            probe->prefix.reset();
            continue;
        }
        auto remaining = probe->prefix.remaining(probe->ring.consumer());
        while (remaining && *remaining && canRead(probe->ring)) {
            profile_io_stacked_sample item{};
            const auto before = probe->ring.consumer();
            const auto read_result = probe->ring.readOne(item);
            if (read_result == IoRing::Read::Busy) break;
            if (probe->ring.consumer() != before) {
                ++outcome.consumed;
                bytes += probe->ring.stride();
                ++probe->consumed;
                state.last_ring = probe->generation();
            }
            if (read_result == IoRing::Read::Error || read_result == IoRing::Read::Malformed) {
                ++probe->rejected;
                failRing(*probe, "I/O ring violated fixed-record contract");
                break;
            }
            const auto data = probe->valid() ? sampleRecord(*probe, *view, collector, backend, item) : json(nullptr);
            if (!data.is_null() && probe->valid() &&
                output(*view, data, observation(item.sample.begin_ns, item.sample.end_ns))) ++probe->routed;
            else ++probe->rejected;
            if (!probe->valid()) {
                probe->prefix.reset();
                break;
            }
            remaining = probe->prefix.remaining(probe->ring.consumer());
        }
        if (!probe->prefix.active()) continue;
        if (!remaining) failRing(*probe, "invalid I/O ring consumer position");
        else if (!*remaining) {
            probe->prefix.reset();
            rearm(*probe);
        } else {
            outcome.more = true;
        }
    }
    outcome.more |= more_summaries;
    return outcome;
}

AUTO_REGISTER_JOB_EVENT_COLLECTOR(FileIOSampleCollector, "Job-scoped scalar syscall I/O samples and denominators");
