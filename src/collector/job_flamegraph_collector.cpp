// SPDX-License-Identifier: Apache-2.0
#include "collector/job_flamegraph_collector.hpp"

#include "collector/job_flamegraph_bpf.hpp"
#include "core/collector_registry.hpp"
#include "core/liveness.hpp"
#include "core/output_context.hpp"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <deque>
#include <fstream>
#include <map>
#include <mutex>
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
using Members = std::map<uint32_t, uint64_t>;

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
    // The two optional modes use the same immutable core text table. Drop it
    // when the last instance stops; don't retain it for a disabled profiler.
    static std::mutex mutex;
    static std::weak_ptr<const f::KernelSymbols> cache;
    std::lock_guard guard(mutex);
    if (auto cached = cache.lock()) return cached;
    std::ifstream kallsyms("/proc/kallsyms");
    auto result = std::make_shared<const f::KernelSymbols>(f::KernelSymbols::read(kallsyms));
    cache = result;
    return result;
}
} // namespace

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

    explicit State(const f::Options& opts) : options(opts), boot_id(read_boot_id())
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
        for (auto it = binding.installed.begin(); it != binding.installed.end();) {
            if (wanted.count(it->first)) { ++it; continue; }
            removed_or_absent(kernel->remove_member({binding.cookie, it->first, 0}),
                              "revoke old flamegraph process binding");
            it = binding.installed.erase(it);
        }
        if (wanted.empty()) return omitted;

        const auto epoch = new_serial();
        for (const auto& [pid, ticks] : wanted) {
            // Track every installed key even if a later update fails; the job
            // stays disarmed until a complete set is successfully installed.
            auto [it, inserted] = binding.installed.try_emplace(pid, ticks);
            const int result = kernel->publish_member({binding.cookie, pid, 0}, {epoch, ticks});
            if (result < 0) {
                if (inserted) binding.installed.erase(it);
                require_map_result(result, "install verified flamegraph process binding");
            }
            it->second = ticks;
        }
        windows.bind(job.JobID, binding.cookie, epoch);
        require_map_result(kernel->publish_job(job.JobID, {binding.cookie, epoch}),
                           "activate verified flamegraph membership");
        binding.epoch = epoch;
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
    return {{"text", OutputKind::Text}, {"document", OutputKind::Document}};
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
    json profile{
        {"schema", "job_cpu_flamegraph/v1"}, {"job_id", format_job_id(job.JobID)},
        {"job_native_id", job.JobNativeID}, {"cluster_name", job.clusterName}, {"cluster_tag", job.clusterTag},
        {"collector", sample.collector_name}, {"sample_id", sample.sample_id},
        {"timestamp_unix_ms", duration_cast<milliseconds>(sample.sampled_at.time_since_epoch()).count()},
        {"mode", oncpu ? "oncpu" : "offcpu"}, {"unit", oncpu ? "samples" : "nanoseconds"},
        {"folded", snapshot.folded()}, {"total_weight", snapshot.total_weight},
        {"diagnostics", {{"ring_full", delta.ring_full}, {"pending_full", delta.pending_full},
                         {"locator_error", delta.locator_error}, {"rate_limited", delta.rate_limited},
                         {"stack_unavailable", delta.stack_unavailable}, {"omitted_members", omitted},
                         {"unresolved_samples", snapshot.unresolved_samples},
                         {"stack_at_limit_samples", snapshot.stack_at_limit_samples},
                         {"clipped_weight", snapshot.clipped_weight},
                         {"instance_pending_reclaimed_total", state.pending_reclaimed}}},
    };
    // Native writer admission records failures. Never retry a snapshot which
    // might already have been accepted by another destination.
    if (text) (void)output.emit("text", Text{profile.dump(-1, ' ', false, json::error_handler_t::replace) + '\n'});
    if (document) (void)output.emit("document", Document{std::move(profile)});
    return {};
}
