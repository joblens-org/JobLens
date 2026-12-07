// SPDX-License-Identifier: Apache-2.0
#include "core/rpc/point_capture_rpc.hpp"

#include "collector/profile_session.hpp"
#include "collector/job_flamegraph_profile.hpp"
#include "common/local_rpc.hpp"
#include "common/utils.hpp"
#include "core/rpc/rpc_common.hpp"
#include "ebpf/profile_point.h"
#include "writer/stream_writer.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <charconv>
#include <condition_variable>
#include <limits>
#include <map>
#include <mutex>
#include <openssl/rand.h>
#include <thread>

namespace joblens::capture {
namespace {
using nlohmann::json;
using joblens::rpc::error_payload;
using joblens::profile::Error;
using ::profile::BpfCapture;
using ::profile::monotonicNs;
using ::profile::Window;

constexpr std::string_view point_preset = "point-getrusage";
constexpr std::array<std::string_view, 4> extra_presets{"span-wall", "file-io", "on-cpu", "off-cpu"};
using Recipe = std::variant<::profile::SpanOptions, ::profile::FileIOOptions, flamegraph::Options>;
using Recipes = std::map<std::string, Recipe>;

Recipes configuredPresets(const nlohmann::json& config) {
    Recipes recipes;
    auto allowed = config.find("presets");
    if (allowed == config.end() || !allowed->is_object()) return recipes;
    for (const auto name : extra_presets) {
        auto options = allowed->find(std::string(name));
        if (options == allowed->end()) continue;
        try {
            if (name == "span-wall") {
                auto opts = std::get<::profile::SpanOptions>(::profile::parseOptions("SpanWallCollector", *options));
                if (opts.pairing != ::profile::Pairing::Strict) throw std::invalid_argument("strict spans required");
                recipes.emplace(name, std::move(opts));
            } else if (name == "file-io") {
                recipes.emplace(name, std::get<::profile::FileIOOptions>(::profile::parseOptions("FileIOSampleCollector", *options)));
            } else {
                auto opts = flamegraph::Options::parse(*options);
                if ((name == "on-cpu") != (opts.mode == flamegraph::Mode::OnCpu))
                    throw std::invalid_argument("preset does not match flamegraph mode");
                recipes.emplace(name, opts);
            }
        } catch (const std::exception&) {
            spdlog::warn("Profile capture preset '{}' has invalid node configuration; disabled", name);
        }
    }
    return recipes;
}
constexpr uint64_t second = 1000000000ULL;
constexpr uint64_t ttl_ns = 300 * second;
constexpr uint64_t drain_ns = second / 2;
constexpr size_t max_active = 4;
constexpr size_t max_slots = 16;
constexpr size_t max_records = 64;
constexpr size_t page_size = 8;
constexpr size_t max_record_bytes = 64 * 1024;

std::string getText(const json& args, const char* key) {
    auto p = args.find(key);
    return p != args.end() && p->is_string() ? p->get<std::string>() : std::string{};
}
bool hex(const std::string& value, size_t n) {
    return value.size() == n && value.find_first_not_of("0123456789abcdef") == std::string::npos;
}
bool idempotencyKey(const std::string& key) {
    return !key.empty() && key.size() <= 64 && key.find_first_not_of(
        "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_") == std::string::npos;
}
std::string newId() {
    unsigned char bytes[16];
    if (RAND_bytes(bytes, sizeof(bytes)) != 1) throw std::runtime_error("capture id entropy unavailable");
    constexpr std::string_view digits = "0123456789abcdef";
    std::string out;
    for (auto byte : bytes) { out += digits[byte >> 4]; out += digits[byte & 15]; }
    return out;
}
std::optional<uint64_t> nonnegative(const std::string& text) {
    uint64_t result = 0;
    const auto* end = text.data() + text.size();
    auto parsed = std::from_chars(text.data(), end, result);
    return parsed.ec == std::errc{} && parsed.ptr == end ? std::optional<uint64_t>(result) : std::nullopt;
}
json bad() { return error_payload("invalid_request", "invalid profiler capture request"); }
json disabled() { return error_payload("capture_disabled", "profiler capture is off on this node"); }
json missing() { return error_payload("not_found", "capture does not exist on this Core or has expired"); }
json identityError(Error e) {
    return error_payload(joblens::profile::to_string(e), "job execution could not be verified for this capture");
}

enum class Phase { Pending, Running, Stopping, Done };
const char* stateName(Phase phase) {
    switch (phase) {
    case Phase::Pending: return "pending";
    case Phase::Running: return "running";
    case Phase::Stopping: return "stopping";
    case Phase::Done: return "ended";
    }
    return "unknown";
}

// Row is published once and never rebound. Only the worker may read/close a
// bank; stop may revoke admission concurrently. The receipt mutex does not
// cover procfs, attach, map reads or link destruction.
struct Row {
    std::string id;
    std::string request;
    std::string execution;
    std::string preset;
    uint64_t job = 0, duration = 0, queued = 0;
    Phase phase = Phase::Pending;
    uint64_t first = 0, started = 0, deadline = 0;
    uint64_t cutoff = 0, finalize_by = 0, finished = 0;
    bool released = false, tail = false, log_incomplete = false;
    const char* reason = "";  // only static strings; revocation must not allocate
    uint64_t faults = 0;
    std::vector<json> records;
    std::unique_ptr<Producer> probe;
    // Worker-only fields.
    std::optional<Job> frozen;
    uint64_t next_bank = 0, next_check = 0;
};

json receipt(const Row& r) {
    const auto ns = [](uint64_t n) -> json { return n ? json(std::to_string(n)) : json(nullptr); };
    const std::string_view reason = r.reason;
    const char* quality = r.phase != Phase::Done ? "pending" : !r.started ? "unobserved" :
        r.tail && r.released && !r.faults && (reason == "deadline" || reason == "stopped") ? "observed" : "partial";
    return {{"id",r.id}, {"JobID",std::to_string(r.job)}, {"execution_id",r.execution},
            {"preset",r.preset}, {"phase",stateName(r.phase)}, {"clock","CLOCK_MONOTONIC"},
            {"begin_earliest_ns",ns(r.first)}, {"begin_latest_ns",ns(r.started)},
            {"deadline_ns",ns(r.deadline)}, {"stop_bound_ns",ns(r.cutoff)},
            {"reason",r.reason}, {"coverage_state",quality}, {"tail_complete",r.tail},
            {"released",r.released}, {"kernel_quality_flags",std::to_string(r.faults)},
            {"last_seq",std::to_string(r.records.size())}};
}

json readCount(BpfCapture& probe, const Window& w) {
    std::array<uint64_t, PROFILE_MAX_MEMBERS> totals{};
    for (const auto& cpu : probe.readBank<profile_point_stats>(w.bank)) {
        for (size_t i = 0; i < probe.members().size(); ++i) {
            if (UINT64_MAX - totals[i] < cpu.hits[i]) throw std::overflow_error("PointCount overflow");
            totals[i] += cpu.hits[i];
        }
    }
    auto groups = json::array();
    for (size_t i = 0; i < probe.members().size(); ++i) {
        const auto& p = probe.members()[i];
        groups.push_back({{"member", {{"tgid",p.pid}, {"start_ticks",std::to_string(p.start_ticks)}}},
                          {"hits",std::to_string(totals[i])}});
    }
    return {{"schema","point_count/v1"},{"kind","summary"},{"target",{{"kind","syscall"},{"name","getrusage"}}},
            {"groups", std::move(groups)}, {"window_seq",std::to_string(w.seq)},
            {"coverage_scope","verified_members_only"},
            {"kernel_quality_flags",std::to_string(probe.issues())},
            {"observed_begin_ns",std::to_string(w.begin_earliest_ns)},
            {"observed_end_ns",std::to_string(w.end_ns)}};
}
class PointProducer final : public BankProducer {
public:
    using BankProducer::BankProducer;
    Batch read(const std::optional<Window>& window, bool final, bool) override {
        Batch out;
        if (window) out.records.push_back(readCount(*probe_, *window));
        out.finished = out.tail_complete = final && probe_->tailRead();
        return out;
    }
};
} // namespace

class CaptureSessions {
public:
    CaptureSessions(JobRegistry& registry, Recipes recipes)
        : registry_(registry), recipes_(std::move(recipes)), worker_([this]{ run(); }) {}
    ~CaptureSessions() { shutdown(); }

    void shutdown() {
        {
            std::lock_guard lock(mu_);
            done_ = true;
            for (auto& [id,r] : rows_) if (r->probe) r->probe->revoke();
        }
        cv_.notify_one();
        if (worker_.joinable()) worker_.join();
        // Link destruction is off the server's command stack and finished
        // before registry teardown. A Core restart intentionally loses RAM.
        std::map<std::string,std::shared_ptr<Row>> retired;
        { std::lock_guard lock(mu_); retired.swap(rows_); }
    }

    void revoke(uint64_t job_id) {
        std::lock_guard lock(mu_);
        for (auto& [id,r] : rows_) {
            if (r->job == job_id) stopAdmission(*r, "target_ended_or_changed");
        }
        cv_.notify_one();
    }

    json start(const json& args) {
        if (!args.is_object() || args.size() != 5) return bad();
        const auto job = parse_job_id_text(getText(args,"JobID"));
        const auto exec = getText(args,"execution_id");
        const auto key = getText(args,"request_id");
        const auto preset = getText(args,"preset");
        const auto duration = args.find("duration_ms");
        if (!job || !*job || is_reserved_job_id(*job) || !hex(exec,64) || !idempotencyKey(key) ||
            (preset != point_preset && std::find(extra_presets.begin(), extra_presets.end(), preset) == extra_presets.end()) || duration == args.end() || !duration->is_number_integer() ||
            *duration < 100 || *duration > 60000) return bad();
        // Check numeric representation explicitly: wrapped unsigned values
        // must not be accepted by signed get().
        const auto ms = duration->get<uint64_t>();
        if (ms < 100 || ms > 60000) return bad();
        if (preset != point_preset && !recipes_.count(preset))
            return error_payload("capture_preset_unconfigured", "preset is not configured on this node");
        const auto nanos = ms * 1000000ULL;
        {
            std::lock_guard lock(mu_);
            purgeExpired(monotonicNs());
            if (auto match = replay(key,*job,exec,preset,nanos); !match.is_null()) return match;
        }
        auto r = std::make_shared<Row>();
        r->id = newId(); r->request = key; r->job = *job; r->execution = exec; r->preset = preset; r->duration = nanos;
        r->queued = monotonicNs();
        json response;
        const auto bound = registry_.withProfileExecution({*job,exec,std::string(preset)}, [&] {
            std::lock_guard lock(mu_);
            purgeExpired(monotonicNs());
            if (auto match = replay(key,*job,exec,preset,nanos); !match.is_null()) { response = std::move(match); return Error::None; }
            size_t active = 0;
            for (const auto& [id,row] : rows_) {
                if (row->phase == Phase::Done) continue;
                ++active;
                if (row->job == *job) {
                    response = error_payload("capture_conflict","a capture already owns this job");
                    return Error::None;
                }
            }
            if (done_ || !r->queued) return Error::Unavailable;
            if (rows_.size() >= max_slots || active >= max_active) {
                response = error_payload("capture_quota","active or retained capture capacity is full");
                return Error::None;
            }
            if (!rows_.emplace(r->id,r).second) return Error::Unavailable;
            response = {{"status","ok"},{"capture",receipt(*r)}};
            cv_.notify_one();
            return Error::None;
        });
        return bound == Error::None ? response : identityError(bound);
    }

    json read(const json& args, bool records, bool stop) {
        if (!args.is_object() || args.size() != (records ? 2U : 1U)) return bad();
        auto id = getText(args,"capture_id");
        if (!hex(id,32)) return bad();
        const auto after = records ? nonnegative(getText(args,"after_seq")) : std::optional<uint64_t>(0);
        if (!after) return bad();
        std::lock_guard lock(mu_);
        purgeExpired(monotonicNs());
        auto found = rows_.find(id);
        if (found == rows_.end()) return missing();
        Row& r = *found->second;
        if (stop && r.phase != Phase::Done && r.phase != Phase::Stopping) {
            stopAdmission(r, r.phase == Phase::Pending ? "stopped_before_arm" : "stopped");
            cv_.notify_one();
        }
        json response{{"status","ok"},{"capture",receipt(r)}};
        if (records) {
            if (*after > r.records.size()) return bad();
            response["records"] = json::array();
            const size_t end = std::min(r.records.size(), size_t(*after) + page_size);
            for (size_t i = *after; i < end; ++i) response["records"].push_back(r.records[i]);
            response["more"] = end != r.records.size();
        }
        return response;
    }

private:
    void purgeExpired(uint64_t now) {
        for (auto it = rows_.begin(); it != rows_.end();) {
            const Row& r = *it->second;
            if (r.phase == Phase::Done && now >= r.finished && now - r.finished >= ttl_ns)
                it = rows_.erase(it);
            else ++it;
        }
    }

    json replay(const std::string& key, uint64_t job, const std::string& exec, const std::string& preset, uint64_t duration) const {
        for (const auto& [id,r] : rows_) if (r->request == key) {
            if (r->job != job || r->execution != exec || r->preset != preset || r->duration != duration)
                return error_payload("capture_conflict","request_id was already used for different parameters");
            return {{"status","ok"},{"capture",receipt(*r)}};
        }
        return nullptr;
    }

    void stopAdmission(Row& r, const char* why) {
        // Caller holds mu_. Closing the kernel gate is not a drain ack.
        if (r.phase == Phase::Stopping || r.phase == Phase::Done) return;
        if (r.probe) {
            r.probe->revoke();
            const auto closed_by = monotonicNs();
            r.cutoff = r.deadline && closed_by ? std::min(closed_by, r.deadline) : closed_by;
            r.finalize_by = closed_by + drain_ns;
        }
        r.phase = Phase::Stopping;
        r.reason = why;
    }

    void finish(Row& r, bool tail) {
        std::unique_ptr<Producer> probe;
        {
            std::lock_guard lock(mu_);
            probe = std::move(r.probe);
        }
        const bool released = !probe || probe->release();
        const auto flags = probe ? probe->issues() : 0;
        probe.reset(); // Includes private ring, map and perf FDs, before receipt publication.
        r.frozen.reset();
        std::lock_guard lock(mu_);
        r.faults |= flags; r.released = released;
        r.tail = tail && !r.log_incomplete; r.finished = monotonicNs(); r.phase = Phase::Done;
    }

    std::unique_ptr<Producer> makeProducer(const Row& r, const Job& job) {
        if (std::any_of(pid_identities_of(job).begin(), pid_identities_of(job).end(),
                        [](const auto& p) { return !p.complete(); }))
            throw ::profile::CaptureError("not_bound", "profile member identity is incomplete");
        const auto generation = ++generation_;
        if (r.preset == point_preset)
            return std::make_unique<PointProducer>(::profile::prepareGetrusage(job, generation));
        const auto& recipe = recipes_.at(r.preset);
        if (const auto* opts = std::get_if<::profile::SpanOptions>(&recipe)) return makeSpanProducer(job, generation, *opts);
        if (const auto* opts = std::get_if<::profile::FileIOOptions>(&recipe)) return makeIoProducer(job, generation, *opts);
        return makeFlameProducer(job, std::get<flamegraph::Options>(recipe));
    }

    void prepare(Row& r) {
        if (monotonicNs() >= r.queued + 5 * second) throw ::profile::CaptureError("timeout","start timed out");
        const auto record = registry_.jobRecord(r.job);
        const auto expected = record ? registry_.verifiedProfileExecution(*record) : std::nullopt;
        if (!expected || *expected != r.execution) throw ::profile::CaptureError("identity","execution changed");
        auto probe = makeProducer(r, record->job);
        r.frozen = record->job;
        const auto armed = registry_.withProfileExecution({r.job,r.execution,r.preset}, [&] {
            std::lock_guard lock(mu_);
            if (done_ || r.phase != Phase::Pending || monotonicNs() >= r.queued + 5 * second) return Error::Expired;
            if (!probe->arm(r.duration)) return Error::Unavailable;
            const auto bounds = probe->bounds();
            r.first = bounds.earliest; r.started = bounds.latest; r.deadline = bounds.deadline;
            r.next_bank = r.started + second; r.next_check = r.started + second / 4;
            r.probe = std::move(probe); r.phase = Phase::Running;
            return Error::None;
        }, &*r.frozen);
        if (armed != Error::None) throw ::profile::CaptureError("not_bound","capture did not arm under the execution fence");
    }

    bool append(Row& r, Batch& batch) {
        // Bound serialization outside both the registry and receipt locks.
        const auto oversized = [&](const json& record) { return record.dump().size() + 256 > max_record_bytes; };
        auto first_discard = std::remove_if(batch.records.begin(), batch.records.end(), oversized);
        const bool dropped = first_discard != batch.records.end();
        if (dropped) {
            batch.records.erase(first_discard, batch.records.end());
            batch.faults |= producer_loss;
            batch.tail_complete = false;
        }
        std::lock_guard lock(mu_);
        r.faults |= batch.faults;
        r.log_incomplete |= dropped;
        const auto limit = r.cutoff ? r.cutoff : r.deadline;
        for (auto& data : batch.records) {
            if (r.records.size() == max_records) {
                r.faults |= producer_loss;
                r.log_incomplete = true;
                if (r.phase == Phase::Stopping && (std::string_view(r.reason) == "stopped" ||
                                                  std::string_view(r.reason) == "deadline"))
                    r.reason = "result_limit";
                else stopAdmission(r, "result_limit");
                return false;
            }
            const auto begin = nonnegative(getText(data, "observed_begin_ns"));
            const auto end = nonnegative(getText(data, "observed_end_ns"));
            if (!begin || !end || *begin < r.first || *end < *begin || *end > limit) {
                r.faults |= invalid_observation;
                r.log_incomplete = true;
                continue;
            }
            data["capture_id"] = r.id;
            data["job_id"] = std::to_string(r.job);
            data["seq"] = std::to_string(r.records.size() + 1);
            r.records.push_back(std::move(data));
        }
        return true;
    }

    void tick(Row& r) {
        Phase phase;
        Producer* probe;
        uint64_t cutoff, limit;
        {
            std::lock_guard lock(mu_);
            phase = r.phase; probe = r.probe.get(); cutoff = r.cutoff; limit = r.finalize_by;
        }
        if (phase == Phase::Done) return;
        if (phase == Phase::Pending) { prepare(r); return; }
        const auto now = monotonicNs();
        if (phase == Phase::Running) {
            const char* reason = nullptr;
            if (!now) reason = "target_ended_or_changed";
            else if (now >= r.deadline) reason = "deadline";
            else if (!probe->valid()) reason = "target_ended_or_changed";
            else if (now >= r.next_check) {
                r.next_check = now + second / 4;
                if (registry_.withProfileExecution({r.job,r.execution,r.preset},
                        []{return Error::None;}, &*r.frozen) != Error::None) reason = "target_ended_or_changed";
            }
            const bool periodic = now >= r.next_bank;
            std::optional<Window> window;
            {
                std::lock_guard lock(mu_);
                if (r.phase != Phase::Running) return;
                if (reason) { stopAdmission(r, reason); return; }
                if (periodic) window = probe->rotate(false, 0);
            }
            auto batch = probe->read(window, false, periodic);
            if (window || batch.report_flushed)
                r.next_bank = now + second;
            append(r, batch);
            return;
        }
        if (!probe || !now || now >= limit) { finish(r, false); return; }
        auto batch = probe->read(probe->rotate(true, cutoff), true, true);
        const bool stored = append(r, batch);
        if (batch.finished || !stored) finish(r, stored && batch.tail_complete);
    }

    void run() {
        for (;;) {
            std::vector<std::shared_ptr<Row>> work;
            {
                std::unique_lock lock(mu_);
                cv_.wait_for(lock,std::chrono::milliseconds(35));
                if (done_) return;
                purgeExpired(monotonicNs());
                for (const auto& [id,row] : rows_) if (row->phase != Phase::Done) work.push_back(row);
            }
            for (auto& r : work) {
                try { tick(*r); }
                catch (const std::exception& error) {
                    spdlog::warn("Profile capture {} ({}): {}", r->id, r->preset, error.what());
                    {
                        std::lock_guard lock(mu_);
                        if (r->phase != Phase::Stopping) stopAdmission(*r, r->started ? "counter_read_failed" : "attach_failed");
                        else if (r->started) r->reason = "counter_read_failed";  // Never move a published stop bound.
                    }
                    finish(*r,false);
                }
            }
        }
    }

    JobRegistry& registry_;
    const Recipes recipes_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::map<std::string,std::shared_ptr<Row>> rows_;
    bool done_ = false;
    uint64_t generation_ = 0;
    std::thread worker_;
};

std::shared_ptr<CaptureSessions> registerCaptureRpc(JobRegistry& registry, bool enabled) {
    auto sessions = enabled ? std::make_shared<CaptureSessions>(registry,
        configuredPresets(Utils::yamlToJson(Config::instance().getRawNode("point_capture")))) : nullptr;
    std::weak_ptr<CaptureSessions> weak = sessions;
    auto& server = RPCServer::instance();
    using Access = RPCServer::Access;
    server.register_method("captures/start", [weak](const json& args) {
        auto self = weak.lock(); return self ? self->start(args) : disabled();
    },Access::SameUser);
    auto read = [weak](bool records, bool stop) {
        return [weak,records,stop](const json& args) {
            auto self = weak.lock(); return self ? self->read(args,records,stop) : disabled();
        };
    };
    server.register_method("captures/get", read(false,false), Access::SameUser);
    server.register_method("captures/stop", read(false,true), Access::SameUser);
    server.register_method("captures/records", read(true,false), Access::SameUser);
    return sessions;
}

void stopCaptures(const std::shared_ptr<CaptureSessions>& sessions) {
    if (sessions) sessions->shutdown();
}

void revokeCapture(const std::shared_ptr<CaptureSessions>& sessions, uint64_t job_id) {
    if (sessions) sessions->revoke(job_id);
}
} // namespace joblens::capture
