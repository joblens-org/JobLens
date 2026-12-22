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
#include "collector/span_wall_collector.hpp"
#include "collector/profile_runtime.hpp"
#include "collector/bank_producer.hpp"
#include "collector/capture_preset.hpp"
#include "collector/profile_span.hpp"
#include "collector/profile_targets.hpp"
#include "core/collector_registry.hpp"

#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <algorithm>
#include <cerrno>

namespace {
using namespace profile;
using nlohmann::json;
constexpr auto schema = "span_wall/v1";
constexpr unsigned max_links = 128;
constexpr unsigned lifecycle_links = 3;

json memberFields(const ProcessIdentity& member)
{
    return {{"tgid", member.pid}, {"start_ticks", std::to_string(member.start_ticks)}};
}

bool sameFile(const TargetFileIdentity& a, const TargetFileIdentity& b)
{
    return a.device == b.device && a.inode == b.inode && a.build_id == b.build_id;
}

std::optional<ResolvedTarget> resolveIfPresent(const ProcessIdentity& member, const FunctionTarget& target)
{
    try { return resolveFunction(member, target); }
    catch (const TargetError& e) {
        if (e.status() == TargetStatus::NotFound) return std::nullopt;
        throw;
    }
}

std::optional<ResolvedTarget> resolveIfPresent(const ProcessIdentity& member, const UsdtTarget& target)
{
    try { return resolveUsdt(member, target); }
    catch (const TargetError& e) {
        if (e.status() == TargetStatus::NotFound) return std::nullopt;
        throw;
    }
}

class SpanCapture final : public BpfCapture {
public:
    SpanCapture(const Job& job, uint64_t generation, const SpanOptions& options, bool session = false)
        : BpfCapture(job, generation, "profile_span.bpf.o",
            std::holds_alternative<FunctionTarget>(options.target)
                ? std::initializer_list<std::string_view>{"profile_span_uprobe_begin", "profile_span_uprobe_end", "profile_span_thread_exit"}
                : std::initializer_list<std::string_view>{"profile_span_usdt_begin", "profile_span_usdt_end", "profile_span_thread_exit"}),
          tail_ns_(session ? 1 : options.tail_us ? uint64_t(*options.tail_us) * 1000 : 0)
    {
        options_fd_ = arrayMap("profile_span_options", sizeof(profile_span_options), 1);
        fault_fd_ = arrayMap("profile_span_faults", sizeof(u64), 1);
        tail_fd_ = arrayMap("profile_span_tails", sizeof(profile_span_tail_bank), PROFILE_SPAN_BANKS);
        if (const auto* function = std::get_if<FunctionTarget>(&options.target)) {
            attachFunctionTarget(*function);
            configure(PROFILE_SPAN_FUNCTION_X86_64);
        } else {
            attachUsdtTarget(std::get<UsdtPair>(options.target));
            configure(PROFILE_SPAN_USDT);
        }
    }

    bool covers(size_t slot) const { return slot < coverage_.size() && coverage_[slot]; }
    bool completeCoverage() const { return std::all_of(coverage_.begin(), coverage_.end(), [](bool hit) { return hit; }); }
    const std::string& buildId() const { return build_id_; }
    void recheckTargets() const { for (const auto& target : targets_) verifyTarget(target); }

    SpanSummary readSpanWindow(const Window& window)
    {
        // The array map is snapshotted before releasing the same sealed bank's
        // stats. All CPUs have stopped writing it; the other bank stays live.
        if (bank_failed_) throw CaptureError("partial", "span bank previously failed; no further summaries");
        const u32 bank = window.bank, zero = 0;
        profile_span_tail_bank tails{};
        u64 faults = 0;
        try {
            if (bank >= PROFILE_SPAN_BANKS || (tail_ns_ && bpf_map_lookup_elem(tail_fd_, &bank, &tails) != 0) ||
                bpf_map_lookup_elem(fault_fd_, &zero, &faults) != 0) {
                throw CaptureError("partial", "span auxiliary bank read failed");
            }
            auto cpus = readBank<profile_span_stats>(bank);
            const profile_span_tail_bank empty{};
            if (tail_ns_ && bpf_map_update_elem(tail_fd_, &bank, &empty, BPF_EXIST) != 0) {
                throw CaptureError("partial", "span tail bank reset failed");
            }
            auto summary = reduceSpanBank(cpus, tail_ns_ ? &tails : nullptr, faults);
            for (const auto& sample : summary.tails) {
                if (!covers(sample.member_slot) || sample.end_ns - sample.begin_ns < tail_ns_) {
                    summary.tails_valid = false;
                    summary.tails.clear();
                    break;
                }
            }
            return summary;
        } catch (const CaptureError&) {
            // A lost read/reset must not present fresh zeros or re-emit old
            // tail slots if the next tick tries to collect this capture again.
            bank_failed_ = true;
            throw;
        }
    }

private:
    int arrayMap(std::string_view name, u32 value_size, u32 entries) const
    {
        const int fd = mapFd(name);
        bpf_map_info info{};
        u32 len = sizeof(info);
        if (bpf_obj_get_info_by_fd(fd, &info, &len) != 0 || info.type != BPF_MAP_TYPE_ARRAY ||
            info.key_size != sizeof(u32) || info.value_size != value_size || info.max_entries != entries) {
            throw CaptureError("unsupported", "invalid span map ABI: " + std::string(name));
        }
        return fd;
    }

    void configure(u32 mode)
    {
        for (const auto& target : targets_) verifyTarget(target);
        addLink(bpf_program__attach(program("profile_span_thread_exit")));
        const u32 zero = 0;
        const profile_span_options cfg{tail_ns_, mode, 0};
        if (bpf_map_update_elem(options_fd_, &zero, &cfg, BPF_EXIST) != 0) {
            throw CaptureError("not_bound", "could not configure span pairing ABI");
        }
        // Bindings publishes/arms only after the entire factory succeeds.
    }

    uint64_t memberCookie(const ResolvedTarget& resolved) const
    {
        const auto& ms = members();
        auto it = std::find(ms.begin(), ms.end(), resolved.member());
        if (it == ms.end()) throw CaptureError("not_bound", "span target no longer names a verified member");
        return uint64_t(std::distance(ms.begin(), it)) + 1;
    }

    void attachFunctionTarget(const FunctionTarget& target)
    {
        auto* begin = program("profile_span_uprobe_begin");
        auto* end = program("profile_span_uprobe_end");
        for (const auto& member : members()) {
            auto resolved = resolveIfPresent(member, target);
            coverage_.push_back(bool(resolved));
            if (!resolved) continue;
            if (!targets_.empty() && (!sameFile(targets_.front().identity(), resolved->identity()) ||
                                     targets_.front().fileOffset() != resolved->fileOffset())) {
                throw CaptureError("ambiguous_target", "function members resolve to different ELF targets");
            }
            targets_.push_back(std::move(*resolved));
        }
        if (targets_.empty()) throw CaptureError("not_bound", "no verified member maps the span function");
        build_id_ = targets_.front().identity().build_id;
        for (const auto& resolved : targets_) {
            const auto cookie = memberCookie(resolved);
            addLink(attachFunction(begin, resolved, false, cookie));
            addLink(attachFunction(end, resolved, true, cookie));
        }
    }

    void attachUsdtTarget(const UsdtPair& pair)
    {
        // The configured producer must guarantee same-thread, non-overlapping
        // markers. These probes do not infer intent from arguments or SP.
        auto* begin = program("profile_span_usdt_begin");
        auto* end = program("profile_span_usdt_end");
        const UsdtTarget begin_target{pair.module, pair.begin}, end_target{pair.module, pair.end};
        size_t reserved_links = lifecycle_links;
        for (const auto& member : members()) {
            auto b = resolveIfPresent(member, begin_target);
            auto e = resolveIfPresent(member, end_target);
            if (bool(b) != bool(e)) throw CaptureError("not_bound", "USDT pair has different member coverage");
            coverage_.push_back(bool(b));
            if (!b) continue;
            if (!sameFile(b->identity(), e->identity()) ||
                (!targets_.empty() && !sameFile(targets_.front().identity(), b->identity()))) {
                throw CaptureError("ambiguous_target", "USDT pair does not resolve to one verified ELF target");
            }
            for (const auto& entry : b->sites()) {
                for (const auto& exit : e->sites()) {
                    if (entry.file_offset == exit.file_offset) {
                        throw CaptureError("unsupported", "USDT begin and end alias the same probe site");
                    }
                }
            }
            reserved_links += b->sites().size() + e->sites().size();
            if (reserved_links > max_links) throw CaptureError("not_bound", "USDT span link quota exceeded");
            targets_.push_back(std::move(*b));
            targets_.push_back(std::move(*e));
        }
        if (targets_.empty()) throw CaptureError("not_bound", "no verified member maps the USDT pair");
        build_id_ = targets_.front().identity().build_id;
        for (size_t i = 0; i < targets_.size(); i += 2) {
            const auto cookie = memberCookie(targets_[i]);
            addLink(attachUsdt(begin, targets_[i], cookie));
            addLink(attachUsdt(end, targets_[i + 1], cookie));
        }
    }

    uint64_t tail_ns_;
    int options_fd_ = -1, fault_fd_ = -1, tail_fd_ = -1;
    bool bank_failed_ = false;
    std::vector<bool> coverage_;
    std::vector<ResolvedTarget> targets_;
    std::string build_id_;
};

std::shared_ptr<SpanCapture> attachSpan(const SpanOptions& options, const Job& job, uint64_t generation,
                                       bool session = false)
{
    if (options.pairing != Pairing::Strict) {
        throw CaptureError("unsupported", "x86_lifo8 is disabled pending native return-stack validation");
    }
    try {
        return std::make_shared<SpanCapture>(job, generation, options, session);
    } catch (const TargetError& e) {
        const char* state = e.status() == TargetStatus::Ambiguous ? "ambiguous_target" :
                            e.status() == TargetStatus::Unsupported ? "unsupported" : "not_bound";
        throw CaptureError(state, e.what());
    }
}

json targetFields(const SpanOptions& options, const SpanCapture* capture)
{
    auto moduleFields = [capture](const ModuleSelector& selector) {
        auto module = json::object();
        if (selector.basename) module["basename"] = *selector.basename;
        if (capture && !capture->buildId().empty()) module["build_id"] = capture->buildId();
        else if (selector.build_id) module["build_id"] = *selector.build_id;
        return module;
    };
    if (const auto* function = std::get_if<FunctionTarget>(&options.target)) {
        return {{"kind", "function"}, {"module", moduleFields(function->module)}, {"name", function->name}};
    }
    const auto& pair = std::get<UsdtPair>(options.target);
    return {{"kind", "usdt_pair"}, {"module", moduleFields(pair.module)},
            {"begin", {{"provider", pair.begin.provider}, {"name", pair.begin.name}}},
            {"end", {{"provider", pair.end.provider}, {"name", pair.end.name}}}};
}
} // namespace

namespace joblens::capture {
namespace {
class SpanProducer final : public BankProducer {
public:
    SpanProducer(std::shared_ptr<SpanCapture> probe, const SpanOptions& options)
        : BankProducer(probe), span_(*probe), target_(targetFields(options, probe.get())) {}

    Batch readWindow(const std::optional<Window>& window, bool final) override {
        Batch out;
        if (window) {
            auto summary = span_.readSpanWindow(*window);
            const bool incomplete = summary.partial() || summary.tails.size() != summary.stats.completed;
            if (incomplete || !span_.completeCoverage()) out.faults |= producer_loss;
            for (const auto& tail : summary.tails) {
                const auto& member = span_.members()[tail.member_slot];
                out.records.push_back({{"target", target_},
                    {"pairing", "strict"}, {"window_seq", std::to_string(window->seq)},
                    {"member", memberFields(member)}, {"thread_id", tail.tid},
                    {"thread_birth", std::to_string(tail.birth_ns)},
                    {"begin_ns", std::to_string(tail.begin_ns)}, {"end_ns", std::to_string(tail.end_ns)},
                    {"observed_begin_ns", std::to_string(tail.begin_ns)}, {"observed_end_ns", std::to_string(tail.end_ns)},
                    {"elapsed_ns", std::to_string(tail.end_ns - tail.begin_ns)}});
            }
            lost_ |= incomplete;
        }
        if (final && span_.tailRead() && span_.quiet()) {
            profile_span_thread key{};
            const int fd = span_.mapFd("profile_span_pending");
            const int rc = bpf_map_get_next_key(fd, nullptr, &key);
            if (rc == 0) out.faults |= open_interval;
            else if (rc != -ENOENT) throw CaptureError("partial", "cannot verify final span pending map");
            out.finished = true;
            out.tail_complete = !lost_ && !(out.faults & open_interval);
        }
        return out;
    }
private:
    SpanCapture& span_;
    const json target_;
    bool lost_ = false;
};

ProducerFactory configureSpan(const json& params, const RecordShape&) {
    const auto options = std::get<SpanOptions>(parseOptions("SpanWallCollector", params));
    if (options.pairing != Pairing::Strict) throw std::invalid_argument("strict spans required");
    return [options](const Job& job, uint64_t generation) {
        auto probe = attachSpan(options, job, generation, true);
        probe->prepare(job);
        probe->recheckTargets();
        return std::make_unique<SpanProducer>(std::move(probe), options);
    };
}

const PresetRegistration preset{"span-wall", {{std::string(schema), "sample"}}, configureSpan,
                                LegacyOptions::Flat, true};
} // namespace
} // namespace joblens::capture

AUTO_REGISTER_JOB_COLLECTOR(SpanWallCollector, "Measure strict same-thread job span wall time")

SpanWallCollector::SpanWallCollector() = default;
SpanWallCollector::~SpanWallCollector() { deinit(); }

bool SpanWallCollector::init(const json& config, CollectorInitContext&)
{
    if (bindings_) return false;
    try {
        options_.emplace(std::get<SpanOptions>(parseOptions("SpanWallCollector", config.at("options"))));
        bindings_ = std::make_unique<Bindings>([options = *options_](const Job& job, uint64_t generation) {
            return attachSpan(options, job, generation);
        });
        return true;
    } catch (const std::exception& e) {
        spdlog::error("{}: {}", get_name(), e.what());
        options_.reset();
        return false;
    }
}

void SpanWallCollector::deinit() noexcept { bindings_.reset(); options_.reset(); }
std::vector<OutputChannel> SpanWallCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text}};
}
void SpanWallCollector::on_job_added(const Job& job) { if (bindings_) bindings_->update(job); }
void SpanWallCollector::on_job_updated(const Job& job) { if (bindings_) bindings_->update(job); }
void SpanWallCollector::on_job_removed(const Job& job) { if (bindings_) bindings_->remove(job); }

CollectOutcome SpanWallCollector::collect(const Job& job, OutputContext& output)
{
    if (!bindings_) return {CollectState::Skipped, {}};
    auto view = bindings_->get(job.JobID);
    if (!view) view = BindingView{job, 0, {}, "not_bound", "span capture slot unavailable"};
    if (view->probe && !matchesBinding(job, *view)) return {CollectState::Skipped, {}};
    const char* backend = std::holds_alternative<FunctionTarget>(options_->target) ? "uprobe_uretprobe" : "usdt_pair";
    auto capture = std::static_pointer_cast<SpanCapture>(view->probe);
    auto envelope = [&](std::string_view kind, const Window& w) {
        auto data = record(schema, kind, *view, get_name(), backend, w);
        data["target"] = targetFields(*options_, capture.get());
        data["pairing"] = options_->pairing == Pairing::Strict ? "strict" : "x86_lifo8";
        // target_state is an observation state, not a root-cause judgment.
        // Keep it explicit so an Agent can distinguish an unavailable target
        // from a valid empty span window.
        data["target_state"] = view->state;
        return data;
    };
    if (!capture) {
        emit(output, envelope("status", {}));
        return {};
    }
    try {
        capture->recheckTargets();
    } catch (const TargetError& e) {
        capture->invalidate();
        view->state = "partial";
        view->reason = e.what();
        emit(output, envelope("status", {}));
        return {};
    }
    auto window = capture->window();
    if (!window) return {CollectState::Skipped, {}};
    auto current = [&] {
        const auto latest = bindings_->get(job.JobID);
        return latest && latest->probe == capture && latest->generation == view->generation;
    };
    try {
        auto summary = capture->readSpanWindow(*window);
        if (!current()) return {CollectState::Skipped, {}};
        if (!capture->completeCoverage() || summary.partial() || capture->issues()) view->state = "partial";
        auto data = envelope("summary", *window);
        if (view->state == "observed" && !summary.partial() && !capture->issues())
            data["target_state"] = summary.stats.completed ? "observed" : "valid_zero";
        else
            data["target_state"] = "partial";
        data.update(spanSummaryFields(summary));
        data["quality"]["partial"] = data["coverage_state"] != "observed";
        data["members"] = json::array();
        for (size_t i = 0; i < capture->members().size(); ++i) {
            auto member = memberFields(capture->members()[i]);
            member["coverage_state"] = capture->covers(i) ? "observed" : "target_unavailable";
            data["members"].push_back(std::move(member));
        }
        emit(output, data, observation(*window, summary.stats.first_begin_ns, summary.stats.last_end_ns));
        for (const auto& tail : summary.tails) {
            auto sample = envelope("sample", *window);
            sample["member"] = memberFields(capture->members()[tail.member_slot]);
            sample["thread_id"] = tail.tid;
            sample["thread_birth"] = std::to_string(tail.birth_ns);
            sample["begin_ns"] = sample["observed_begin_ns"] = std::to_string(tail.begin_ns);
            sample["end_ns"] = sample["observed_end_ns"] = std::to_string(tail.end_ns);
            sample["elapsed_ns"] = std::to_string(tail.end_ns - tail.begin_ns);
            emit(output, sample, observation(tail.begin_ns, tail.end_ns));
        }
    } catch (const CaptureError& e) {
        if (!current()) return {CollectState::Skipped, {}};
        view->state = e.state;
        view->reason = e.what();
        emit(output, envelope("status", *window));
    }
    return {};
}
