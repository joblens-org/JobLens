// SPDX-License-Identifier: Apache-2.0
#include "collector/job_flamegraph_collector.hpp"

#include "collector/job_flamegraph_bpf.hpp"
#include "collector/capture_preset.hpp"
#include "collector/profile_runtime.hpp"
#include "common/procfs.hpp"
#include "core/collector_registry.hpp"
#include "core/liveness.hpp"
#include "core/output_context.hpp"
#include "ebpf/profile_observation.h"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <deque>
#include <fstream>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <system_error>

namespace f = joblens::flamegraph;
using namespace std::chrono;
using nlohmann::json;

AUTO_REGISTER_JOB_COLLECTOR(
    JobFlamegraphCollector,
    "Collect Job-level CPU-clock samples or completed blocking time as folded stacks",
    ConfigParams{
        {"mode", "Required: oncpu (samples) or offcpu (nanoseconds)"},
        {"user_depth", "Maximum retained user frames, 1–64, default 64"},
        {"kernel_depth", "Maximum retained kernel frames, 1–32, default 32"},
        {"sample_hz", "oncpu-only software CPU-clock frequency, 1–99, default 49"},
        {"min_block_us", "offcpu-only minimum completed wait, default 1000 µs"},
        {"max_offcpu_per_cpu", "offcpu-only maximum stack walks per CPU/s, default 100"},
        {"pending_limit", "offcpu-only simultaneous pending wait capacity, 8–4096, default 4096"},
        {"freq", "Periodic output and userspace drain frequency (distinct from sample_hz)"}
    }
)

namespace {
constexpr size_t record_budget = 2048;
constexpr size_t member_retire_budget = 512;
constexpr auto drain_spacing = milliseconds(250);
using Members = f::VerifiedMembers;

void require_map_result(int result, const char* operation)
{
    if (result < 0) throw std::system_error(-result, std::generic_category(), operation);
}

void removed_or_absent(int result, const char* operation)
{
    if (result != -ENOENT) require_map_result(result, operation);
}

uint64_t counter_delta(uint64_t current, uint64_t previous)
{
    return current >= previous ? current - previous : current;
}

uint64_t tick_ns()
{
    const long ticks = sysconf(_SC_CLK_TCK);
    if (ticks <= 0 || 1000000000L % ticks != 0)
        throw std::runtime_error("cannot derive /proc-compatible process start ticks");
    return 1000000000L / ticks;
}

std::shared_ptr<const f::KernelSymbols> core_symbols()
{
    // Only immutable, non-module kernel text is retained. A failed or
    // restricted read must not prevent later captures from trying again.
    static std::mutex mutex;
    static std::shared_ptr<const f::KernelSymbols> cache;
    std::lock_guard guard(mutex);
    if (cache) return cache;
    std::ifstream kallsyms("/proc/kallsyms");
    auto result = std::make_shared<const f::KernelSymbols>(f::KernelSymbols::read(kallsyms));
    if (kallsyms.eof() && !kallsyms.bad() && !result->empty()) cache = result;
    return result;
}
} // namespace

namespace joblens::capture {
namespace {
class FlameProducer final : public Producer {
public:
    FlameProducer(const Job& job, const f::Options& options)
        : job_id_(job.JobID), oncpu_(options.mode == f::Mode::OnCpu), symbols_(core_symbols()), windows_(options, 256) {
        const auto boot = read_boot_id();
        const auto liveness = make_proc_liveness_probe("/proc", boot);
        const auto live = [&](const ProcessIdentity& p) {
            return p.complete() && verify_process_identity(p, boot, liveness).state == LivenessState::Alive;
        };
        const auto& ids = pid_identities_of(job);
        if (ids.empty() || ids.size() > PROFILE_MAX_MEMBERS || !live(manager_of(job)))
            throw std::runtime_error("flamegraph target has no bounded verified membership");
        for (const auto& process : ids) {
            if (!live(process) || !members_.emplace(process.pid, process.start_ticks).second)
                throw std::runtime_error("flamegraph member is not verified");
        }
        kernel_ = std::make_unique<f::KernelCapture>(options, tick_ns(), consume, this, true);
        require_map_result(kernel_->add_counters(cookie), "allocate capture flamegraph counters");
        for (const auto& [pid, start] : members_)
            require_map_result(kernel_->publish_member({cookie, pid, 0}, {epoch, start}), "install capture member");
        windows_.bind(job_id_, cookie, epoch, ::profile::indexFrames(ids));
        require_map_result(kernel_->publish_job(job_id_, {cookie, epoch}), "install closed capture membership");
        if (!oncpu_) {
            const auto begin = ::profile::monotonicNs();
            initial_ = f::scanInitialWaits(members_, "/proc");
            initial_->begin_ns = begin;
            initial_->end_ns = ::profile::monotonicNs();
            if (!begin || initial_->end_ns < begin) initial_->complete = false;
        }
        if (!live(manager_of(job)) || !std::all_of(ids.begin(), ids.end(), live) || !kernel_->verified(job))
            throw std::runtime_error("flamegraph membership changed during attach");
    }

    bool arm(uint64_t duration) noexcept override {
        const auto start = ::profile::monotonicNs();
        if (!start || !duration || UINT64_MAX - start < duration || !kernel_->arm(start + duration)) return false;
        bounds_ = {start, ::profile::monotonicNs(), start + duration};
        if (!bounds_.latest || bounds_.latest >= bounds_.deadline) { revoke(); return false; }
        return true;
    }
    std::optional<OffCpuStart> offCpuStart() const noexcept override { return initial_; }
    Bounds bounds() const noexcept override { return bounds_; }
    bool valid() const noexcept override { return kernel_->live(); }
    void revoke() noexcept override { kernel_->revoke(); }
    bool release() noexcept override { return kernel_->release_links(); }
    uint64_t issues() const noexcept override { return faults_; }

    Batch drain(bool final, bool periodic) override {
        seen_ = 0;
        const int result = kernel_->consume();
        if (callback_failed_) throw std::runtime_error("capture flamegraph ring callback failed");
        if (result != -ECANCELED || seen_ != record_budget) require_map_result(result, "consume capture flamegraph ring");
        Batch out;
        const bool sealed = final && kernel_->quiet() && kernel_->ring_empty();
        if (!periodic && !sealed) return out;
        if (final && !sealed) return out;
        out.report_flushed = true;
        jf_losses stats{};
        require_map_result(kernel_->read_counters(cookie, stats), "read capture flamegraph loss counters");
        if (stats.censored || (sealed && kernel_->pending())) faults_ |= open_interval;
        auto snapshot = windows_.take(job_id_);
        faults_ |= snapshot.qualityFlags(stats);
        if (snapshot.total_weight && snapshot.observed) {
            bool first = true;
            for (const auto& part : snapshot.parts()) {
                auto folded = part.folded();
                auto refs = part.frameRefs(true);
                const size_t ref_count = refs.size();
                const bool first_part = first;
                // The folded representation is authoritative. Only shorten its
                // redundant structured preview to fit the 64 KiB log envelope.
                size_t used = json(folded).dump().size();
                size_t keep = 0;
                for (const auto& ref : refs) {
                    used += ref.dump().size() + 1;
                    if (used > 60 * 1024) break;
                    ++keep;
                }
                bool truncated = keep < refs.size();
                if (truncated) refs.erase(refs.begin() + keep, refs.end());
                json diagnostics{{"clipped_weight", part.clipped_weight}};
                if (first) {
                    // BPF counters are cumulative; snapshot counters are deltas.
                    diagnostics.update({{"ring_full", stats.ring_full}, {"pending_full", stats.pending_full},
                        {"locator_error", stats.locator_error}, {"rate_limited", stats.rate_limited},
                        {"stack_unavailable", stats.stack_unavailable},
                        {"unresolved_samples", snapshot.unresolved_samples},
                        {"unresolved_user_samples", snapshot.unresolved_user_samples},
                        {"invalid_user_offset_samples", snapshot.invalid_user_offset_samples},
                        {"unverified_user_samples", snapshot.unverified_user_samples},
                        {"user_depth_exceeded", snapshot.user_depth_exceeded},
                        {"kernel_depth_exceeded", snapshot.kernel_depth_exceeded},
                        {"stack_at_limit_samples", snapshot.stack_at_limit_samples}});
                    first = false;
                }
                out.records.push_back({{"mode", oncpu_ ? "oncpu" : "offcpu"}, {"unit", oncpu_ ? "samples" : "nanoseconds"},
                    {"folded", std::move(folded)}, {"total_weight", part.total_weight},
                    {"stack_provenance", {{"arch", "x86_64"}, {"user_frame_format", "build_id+offset"},
                                          {"offset_kind", "elf_file_offset"}, {"kernel_frames", "symbolized_or_unresolved"}}},
                    {"frame_refs", std::move(refs)}, {"frame_refs_truncated", truncated},
                    {"frame_refs_total", ref_count}, {"frame_refs_returned", keep},
                    {"frame_refs_rank_by", "part_inclusive_weight_per_comm"},
                    {"observed_begin_ns", std::to_string(snapshot.observed->begin_ns)},
                    {"observed_end_ns", std::to_string(snapshot.observed->end_ns)},
                    {"diagnostics", std::move(diagnostics)}});
                // Emit window totals only once across all parts.
                if (first_part) out.records.back()["stack_window"] = snapshot.stackWindow();
            }
        } else if (snapshot.total_weight) faults_ |= invalid_observation;
        out.faults = faults_;
        out.finished = sealed;
        out.tail_complete = sealed && !stats.ring_full && !stats.pending_full && !stats.locator_error &&
            !(faults_ & (open_interval | invalid_observation));
        return out;
    }

private:
    static int consume(void* arg, void* bytes, size_t size) noexcept {
        auto& self = *static_cast<FlameProducer*>(arg);
        try {
            jf_ring_sample item{};
            if (size != sizeof(item)) self.faults_ |= invalid_observation;
            else {
                std::memcpy(&item, bytes, size);
                if (!self.members_.count(item.sample.tgid) || item.observed_begin_ns < self.bounds_.earliest ||
                    item.observed_end_ns >= self.bounds_.deadline ||
                    !self.windows_.add(bytes, size, *self.symbols_)) self.faults_ |= invalid_observation;
            }
        } catch (...) { self.callback_failed_ = true; return -ECANCELED; }
        return ++self.seen_ >= record_budget ? -ECANCELED : 0;
    }

    // Each timed capture owns fresh maps, never re-armed.
    static constexpr uint64_t cookie = JF_SESSION_COOKIE, epoch = JF_SESSION_EPOCH;
    const uint64_t job_id_;
    const bool oncpu_;
    const std::shared_ptr<const f::KernelSymbols> symbols_;
    Members members_;
    std::optional<OffCpuStart> initial_;
    Bounds bounds_;
    f::Windows windows_;
    size_t seen_ = 0;
    bool callback_failed_ = false;
    uint64_t faults_ = 0;
    std::unique_ptr<f::KernelCapture> kernel_;
};

template<f::Mode mode>
ProducerFactory configureFlame(const json& params, const RecordShape&) {
    const auto options = f::Options::parse(params);
    if (options.mode != mode) throw std::invalid_argument("preset does not match flamegraph mode");
    return [options](const Job& job, uint64_t) { return std::make_unique<FlameProducer>(job, options); };
}

const PresetRegistration onCpu{"on-cpu", {{"job_cpu_flamegraph/v1", "sample"}}, configureFlame<f::Mode::OnCpu>, LegacyOptions::Flat};
const PresetRegistration offCpu{"off-cpu", {{"job_cpu_flamegraph/v1", "sample"}}, configureFlame<f::Mode::OffCpu>, LegacyOptions::Flat};
} // namespace
} // namespace joblens::capture

struct JobFlamegraphCollector::State {
    struct JobBinding {
        uint64_t cookie;
        uint64_t epoch = 0;
        Members installed;
        jf_losses reported{};
    };
    struct Retired {
        uint64_t cookie;
        Members installed;
    };

    const f::Options options;
    const std::string boot_id;
    std::shared_ptr<const f::KernelSymbols> symbols;
    f::Windows windows;
    std::map<uint64_t, JobBinding> jobs;
    std::deque<Retired> retired;
    uint64_t serial = 0;
    uint64_t pending_reclaimed = 0;
    steady_clock::time_point next_drain{};
    size_t records_seen = 0;
    bool callback_failed = false;
    std::unique_ptr<f::KernelCapture> kernel; // destroyed before callback state

    explicit State(const f::Options& opts) : options(opts), boot_id(read_boot_id()), windows(opts)
    {
        if (boot_id.empty()) throw std::runtime_error("host boot ID is unavailable");
        kernel = std::make_unique<f::KernelCapture>(options, tick_ns(), consume_record, this);
        symbols = core_symbols();
    }

    uint64_t new_serial()
    {
        if (++serial == 0) throw std::overflow_error("flamegraph attachment serial exhausted");
        return serial;
    }

    static int consume_record(void* ctx, void* data, size_t len) noexcept
    {
        auto& state = *static_cast<State*>(ctx);
        try {
            // The binding decision is made for the record's JobID, NOT for
            // the job whose periodic callback happened to drain the ring.
            state.windows.add(data, len, *state.symbols);
        } catch (...) {
            state.callback_failed = true;
            return -ECANCELED;
        }
        return ++state.records_seen >= record_budget ? -ECANCELED : 0;
    }

    void disarm(uint64_t job, JobBinding& binding)
    {
        // In user space always reject old data, even if the syscall fails.
        windows.erase(job);
        binding.epoch = 0;
        removed_or_absent(kernel->remove_job(job), "revoke flamegraph job binding");
    }

    JobBinding& binding_for(uint64_t job)
    {
        auto found = jobs.find(job);
        if (found != jobs.end()) return found->second;
        if (jobs.size() == JF_MAX_JOBS) throw std::runtime_error("flamegraph job binding capacity exhausted");
        const auto cookie = new_serial();
        auto it = jobs.emplace(job, JobBinding{cookie, 0, {}, {}}).first;
        const int result = kernel->add_counters(cookie);
        if (result < 0) {
            jobs.erase(it);
            require_map_result(result, "allocate flamegraph loss counters");
        }
        return it->second;
    }

    // Derive membership from this exact Job record, not scheduler native ID or
    // a user-supplied cgroup. The kernel still checks the live leader ticks.
    size_t sync_members(const Job& job, JobBinding& binding)
    {
        Members wanted;
        const auto& evidence = pid_identities_of(job);
        const auto inspect = std::min<size_t>(evidence.size(), JF_MAX_JOB_MEMBERS * 4);
        for (size_t i = 0; i < inspect && wanted.size() < JF_MAX_JOB_MEMBERS; ++i) {
            const auto& process = evidence[i];
            if (f::eligible_member(process.pid, process.start_ticks, process.boot_id, boot_id))
                wanted.emplace(process.pid, process.start_ticks);
        }
        const auto omitted = evidence.size() - wanted.size();
        if (binding.epoch && binding.installed == wanted) return omitted;
        if (wanted.empty() && binding.installed.empty() && !binding.epoch) return omitted;

        disarm(job.JobID, binding);
        const auto epoch = new_serial();
        try {
            f::replace_members(binding.installed, wanted,
                [&](uint32_t pid, uint64_t ticks) {
                    require_map_result(kernel->publish_member({binding.cookie, pid, 0}, {epoch, ticks}),
                                       "install verified flamegraph process binding");
                },
                [&](uint32_t pid) {
                    removed_or_absent(kernel->remove_member({binding.cookie, pid, 0}),
                                      "remove verified flamegraph process binding");
                },
                [&] {
                    std::vector<ProcessIdentity> members;
                    for (const auto& [pid, ticks] : wanted)
                        members.push_back({static_cast<pid_t>(pid), ticks, boot_id});
                    windows.bind(job.JobID, binding.cookie, epoch, ::profile::indexFrames(members));
                    require_map_result(kernel->publish_job(job.JobID, {binding.cookie, epoch}),
                                       "activate verified flamegraph membership");
                    binding.epoch = epoch;
                });
        } catch (...) {
            windows.erase(job.JobID);
            throw;
        }
        return omitted;
    }

    void retire(uint64_t job)
    {
        auto it = jobs.find(job);
        if (it == jobs.end()) return;
        windows.erase(job);
        const int revoked = kernel->remove_job(job);
        const int counter_result = kernel->remove_counters(it->second.cookie);
        if (!it->second.installed.empty())
            retired.push_back({it->second.cookie, std::move(it->second.installed)});
        jobs.erase(it);
        removed_or_absent(revoked, "retire flamegraph job binding");
        removed_or_absent(counter_result, "retire flamegraph loss counters");
    }

    void drain_if_due()
    {
        const auto now = steady_clock::now();
        if (now < next_drain) return;
        next_drain = now + drain_spacing;
        for (size_t i = 0; i < member_retire_budget && !retired.empty(); ++i) {
            auto& front = retired.front();
            const auto member = front.installed.begin();
            removed_or_absent(kernel->remove_member({front.cookie, member->first, 0}),
                              "reap retired flamegraph process binding");
            front.installed.erase(member);
            if (front.installed.empty()) retired.pop_front();
        }
        pending_reclaimed += kernel->reclaim_pending([this](const jf_sample& row) {
            auto job = jobs.find(row.job_id);
            return job != jobs.end() && job->second.cookie == row.cookie && job->second.epoch == row.member_epoch;
        });
        records_seen = 0;
        callback_failed = false;
        const int result = kernel->consume();
        if (callback_failed) throw std::runtime_error("failed to aggregate flamegraph sample");
        if (!(result == -ECANCELED && records_seen == record_budget))
            require_map_result(result, "drain private flamegraph ring");
    }
};

JobFlamegraphCollector::JobFlamegraphCollector() = default;
JobFlamegraphCollector::~JobFlamegraphCollector() = default;

bool JobFlamegraphCollector::init(const json& config, CollectorInitContext&)
{
    try {
        state_ = std::make_unique<State>(f::Options::parse(config));
        return true;
    } catch (const std::exception& e) {
        state_.reset();
        spdlog::error("JobFlamegraphCollector {}: {}", get_name(), e.what());
        return false;
    }
}

void JobFlamegraphCollector::deinit() noexcept
{
    state_.reset();
}

void JobFlamegraphCollector::on_job_removed(const Job& job)
{
    if (state_) state_->retire(job.JobID);
}

void JobFlamegraphCollector::on_job_updated(const Job& job)
{
    if (!state_) return;
    auto it = state_->jobs.find(job.JobID);
    if (it != state_->jobs.end() && it->second.epoch) state_->disarm(job.JobID, it->second);
}

std::vector<OutputChannel> JobFlamegraphCollector::output_channels() const
{
    return {{"text", OutputKind::Text}, {"document", OutputKind::Document, true}};
}

CollectOutcome JobFlamegraphCollector::collect(const Job& job, OutputContext& output)
{
    const bool text = output.enabled("text");
    const bool document = output.enabled("document");
    if (!state_ || !job.JobID || (!text && !document)) return {CollectState::Skipped, {}};
    auto& state = *state_;
    state.drain_if_due();
    auto& binding = state.binding_for(job.JobID);
    const auto omitted = state.sync_members(job, binding);
    auto snapshot = state.windows.take(job.JobID);

    jf_losses current{};
    require_map_result(state.kernel->read_counters(binding.cookie, current), "read flamegraph loss counters");
    const auto previous = std::exchange(binding.reported, current);
    const jf_losses delta{
        counter_delta(current.ring_full, previous.ring_full),
        counter_delta(current.pending_full, previous.pending_full),
        counter_delta(current.locator_error, previous.locator_error),
        counter_delta(current.rate_limited, previous.rate_limited),
        counter_delta(current.stack_unavailable, previous.stack_unavailable),
    };
    if (!snapshot.total_weight && !delta.ring_full && !delta.pending_full && !delta.locator_error &&
        !delta.rate_limited && !delta.stack_unavailable && !omitted)
        return {CollectState::Skipped, {}};

    const auto& sample = output.sample();
    const bool oncpu = state.options.mode == f::Mode::OnCpu;
    const auto flags = snapshot.qualityFlags(delta);
    const bool member_coverage_partial = omitted != 0;
    const char* coverage_state = flags || member_coverage_partial ? "partial" :
        snapshot.total_weight ? "observed" : "valid_zero";
    json profile{
        {"schema", "job_cpu_flamegraph/v1"}, {"job_id", format_job_id(job.JobID)},
        {"job_native_id", job.JobNativeID}, {"cluster_name", job.clusterName}, {"cluster_tag", job.clusterTag},
        {"collector", sample.collector_name}, {"sample_id", sample.sample_id},
        {"timestamp_unix_ms", duration_cast<milliseconds>(sample.sampled_at.time_since_epoch()).count()},
        {"mode", oncpu ? "oncpu" : "offcpu"}, {"unit", oncpu ? "samples" : "nanoseconds"},
        {"stack_window", snapshot.stackWindow()}, {"folded", snapshot.folded()}, {"total_weight", snapshot.total_weight},
        {"coverage_state", coverage_state},
        {"kernel_quality_flags", std::to_string(flags)},
        {"stack_provenance", {{"arch", "x86_64"}, {"user_frame_format", "build_id+offset"},
                              {"offset_kind", "elf_file_offset"}, {"kernel_frames", "symbolized_or_unresolved"}}},
        {"frame_refs", snapshot.frameRefs()},
        {"diagnostics", {{"ring_full", delta.ring_full}, {"pending_full", delta.pending_full},
                         {"locator_error", delta.locator_error}, {"rate_limited", delta.rate_limited},
                         {"stack_unavailable", delta.stack_unavailable}, {"omitted_members", omitted},
                         {"unresolved_samples", snapshot.unresolved_samples},
                         {"unresolved_user_samples", snapshot.unresolved_user_samples},
                         {"invalid_user_offset_samples", snapshot.invalid_user_offset_samples},
                         {"unverified_user_samples", snapshot.unverified_user_samples},
                         {"user_depth_exceeded", snapshot.user_depth_exceeded},
                         {"kernel_depth_exceeded", snapshot.kernel_depth_exceeded},
                         {"stack_at_limit_samples", snapshot.stack_at_limit_samples},
                         {"clipped_weight", snapshot.clipped_weight},
                         {"instance_pending_reclaimed_total", state.pending_reclaimed},
                         {"coverage_state", coverage_state}}},
    };
    if (snapshot.observed) {
        profile["observed_begin_ns"] = std::to_string(snapshot.observed->begin_ns);
        profile["observed_end_ns"] = std::to_string(snapshot.observed->end_ns);
    }
    // Native writer admission records failures. Never retry a snapshot which
    // might already have been accepted by another destination.
    if (text) (void)output.emit("text", Text{profile.dump(-1, ' ', false, json::error_handler_t::replace) + '\n'});
    if (document) {
        std::optional<ObservationWindow> observed;
        if (snapshot.observed) {
            const auto& [begin_ns, end_ns] = *snapshot.observed;
            // bpf_ktime_get_ns() and Linux steady_clock share CLOCK_MONOTONIC.
            observed = ObservationWindow{steady_clock::time_point{nanoseconds{begin_ns}},
                                         steady_clock::time_point{nanoseconds{end_ns}}};
        }
        // Untimed diagnostics remain available to persistent writers only.
        (void)output.emit("document", Document{std::move(profile)}, observed);
    }
    return {};
}
