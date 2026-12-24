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
#include "collector/point_count_collector.hpp"

#include "collector/bank_producer.hpp"
#include "collector/capture_preset.hpp"
#include "collector/profile_targets.hpp"
#include "core/collector_registry.hpp"
#include "ebpf/profile_point.h"

#include <algorithm>
#include <atomic>
#include <bpf/libbpf.h>
#include <fstream>
#include <limits>

namespace {
using namespace profile;
constexpr auto schema = "point_count/v1";

const char* syscallName(Syscall s)
{
    switch (s) {
        case Syscall::Uname: return "uname";
        case Syscall::Getrusage: return "getrusage";
        case Syscall::Read: return "read";
        case Syscall::Write: return "write";
        case Syscall::Pread64: return "pread64";
        case Syscall::Pwrite64: return "pwrite64";
    }
    throw CaptureError("unsupported", "unsupported syscall enum");
}

const char* backend(const PointOptions& options)
{
    if (std::holds_alternative<Syscall>(options.target)) return "syscall_tracepoint";
    if (std::holds_alternative<FunctionTarget>(options.target)) return "uprobe";
    return "usdt";
}

nlohmann::json module(const ModuleSelector& m)
{
    nlohmann::json out = nlohmann::json::object();
    if (m.basename) out["basename"] = *m.basename;
    if (m.build_id) out["build_id"] = *m.build_id;
    return out;
}

nlohmann::json target(const PointOptions& options)
{
    if (const auto* s = std::get_if<Syscall>(&options.target)) {
        return {{"kind", "syscall"}, {"name", syscallName(*s)}};
    }
    if (const auto* f = std::get_if<FunctionTarget>(&options.target)) {
        return {{"kind", "function"}, {"name", f->name}, {"module", module(f->module)}};
    }
    const auto& u = std::get<UsdtTarget>(options.target);
    return {{"kind", "usdt"}, {"provider", u.marker.provider}, {"name", u.marker.name}, {"module", module(u.module)}};
}

bool verifiedTracepoint(const std::string& name)
{
    for (const char* path : {"/sys/kernel/tracing", "/sys/kernel/debug/tracing"}) {
        const auto format_path = std::string(path) + "/events/syscalls/" + name + "/format";
        std::ifstream input(format_path);
        std::string line;
        bool label = false, id = false;
        while (std::getline(input, line)) {
            label |= line == "name: " + name;
            id |= line.find(" __syscall_nr;") != std::string::npos &&
                  (line.find("offset:8;") != std::string::npos || line.find("offset:12;") != std::string::npos) &&
                  (line.find("size:4;") != std::string::npos || line.find("size:8;") != std::string::npos);
        }
        if (label && id) return true;
    }
    return false;
}

class PointProbe : public BpfCapture {
public:
    using BpfCapture::BpfCapture;
    std::vector<ResolvedTarget> resolved;
    std::vector<bool> covered;
};

std::shared_ptr<BpfCapture> attach(const PointOptions& options, const Job& job, uint64_t gen)
{
    if (const auto* sys = std::get_if<Syscall>(&options.target)) {
        const auto name = std::string("sys_enter_") + syscallName(*sys);
        if (!verifiedTracepoint(name)) throw CaptureError("unsupported", "unverified tracepoint: " + name);
        auto probe = std::make_shared<BpfCapture>(job, gen, "profile_point.bpf.o",
                                                  std::initializer_list<std::string_view>{"point_syscall"});
        probe->addLink(bpf_program__attach_tracepoint(probe->program("point_syscall"), "syscalls", name.c_str()));
        return probe;
    }
    const auto* fn = std::get_if<FunctionTarget>(&options.target);
#ifndef JOBLENS_PROFILE_HAVE_USDT
    if (!fn) throw CaptureError("unsupported", "libbpf USDT support is unavailable");
#endif
    const char* entry = fn ? "point_function" : "point_usdt";
    auto probe = std::make_shared<PointProbe>(job, gen, "profile_point.bpf.o",
                                             std::initializer_list<std::string_view>{entry});
    size_t sites = 0;
    for (const auto& member : probe->members()) {
        try {
            auto resolved = fn ? resolveFunction(member, *fn)
                               : resolveUsdt(member, std::get<UsdtTarget>(options.target));
            sites += fn ? 1 : resolved.sites().size();
            if (sites > 126) throw CaptureError("not_bound", "target exceeds attach site quota");
            if (!probe->resolved.empty()) {
                const auto& a = probe->resolved.front().identity();
                const auto& b = resolved.identity();
                if ((a.build_id.empty() || b.build_id.empty()) ?
                    (a.device != b.device || a.inode != b.inode) : a.build_id != b.build_id) {
                    throw CaptureError("not_bound", "ambiguous_target: target builds differ across members");
                }
            }
            const auto cookie = uint64_t(probe->covered.size()) + 1;
            probe->addLink(fn ? attachFunction(probe->program(entry), resolved, false, cookie)
                              : attachUsdt(probe->program(entry), resolved, cookie));
            probe->resolved.push_back(std::move(resolved));
            probe->covered.push_back(true);
        } catch (const TargetError& e) {
            if (e.status() == TargetStatus::NotFound) {
                probe->covered.push_back(false);
                continue;
            }
            throw CaptureError(e.status() == TargetStatus::Unsupported ? "unsupported" : "not_bound", e.what());
        }
    }
    if (probe->resolved.empty()) throw CaptureError("not_bound", "target not mapped in a verified member");
    for (const auto& item : probe->resolved) verifyTarget(item);
    return probe;
}

bool add(uint64_t& sum, uint64_t value)
{
    if (value > std::numeric_limits<uint64_t>::max() - sum) return false;
    sum += value;
    return true;
}

std::shared_ptr<BpfCapture> prepareGetrusage(const Job& job, uint64_t generation)
{
    const auto& members = pid_identities_of(job);
    if (std::any_of(members.begin(), members.end(), [](const auto& member) { return !member.complete(); }))
        throw CaptureError("not_bound", "profile member identity is incomplete");
    PointOptions options;
    options.target = Syscall::Getrusage;
    auto probe = attach(options, job, generation);
    probe->prepare(job);
    return probe;
}
} // namespace

namespace joblens::capture {
namespace {
using nlohmann::json;
using ::profile::Window;
using ::profile::BpfCapture;

json targetFields(const PointOptions& options) {
    if (const auto* syscall = std::get_if<Syscall>(&options.target))
        return {{"kind", "syscall"}, {"name", syscallName(*syscall)}};
    if (const auto* function = std::get_if<FunctionTarget>(&options.target)) {
        json module = json::object();
        if (function->module.basename) module["basename"] = *function->module.basename;
        if (function->module.build_id) module["build_id"] = *function->module.build_id;
        return {{"kind", "function"}, {"module", std::move(module)}, {"name", function->name}};
    }
    const auto& usdt = std::get<UsdtTarget>(options.target);
    json module = json::object();
    if (usdt.module.basename) module["basename"] = *usdt.module.basename;
    if (usdt.module.build_id) module["build_id"] = *usdt.module.build_id;
    return {{"kind", "usdt"}, {"module", std::move(module)},
            {"provider", usdt.marker.provider}, {"name", usdt.marker.name}};
}

json readCount(BpfCapture& probe, const PointOptions& options, const Window& w, bool valid) {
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
    const bool partial_members = [&probe] {
        if (const auto* point = dynamic_cast<const PointProbe*>(&probe)) {
            return std::find(point->covered.begin(), point->covered.end(), false) != point->covered.end();
        }
        return false;
    }();
    const auto target_state = !valid ? "failed" : partial_members ? "partial" : "observed";
    return {{"target", targetFields(options)},
            {"target_state", target_state},
            {"groups", std::move(groups)}, {"window_seq",std::to_string(w.seq)},
            {"coverage_scope","verified_members_only"},
            {"kernel_quality_flags",std::to_string(probe.issues())},
            {"observed_begin_ns",std::to_string(w.begin_earliest_ns)},
            {"observed_end_ns",std::to_string(w.end_ns)}};
}
class PointProducer final : public BankProducer {
public:
    PointProducer(std::shared_ptr<BpfCapture> probe, PointOptions options)
        : BankProducer(std::move(probe)), options_(std::move(options)) {}
    void revoke() noexcept override {
        // finalWindow() requires a closed bank. Its post-revoke live bit
        // describes admission, not the validity of the just-sealed samples.
        valid_before_revoke_ = probe_->valid();
        BankProducer::revoke();
    }
    Batch readWindow(const std::optional<Window>& window, bool final) override {
        Batch out;
        if (window) out.records.push_back(readCount(*probe_, options_, *window,
                                                   final ? valid_before_revoke_.load() : probe_->valid()));
        out.finished = out.tail_complete = final && probe_->tailRead();
        return out;
    }
private:
    std::atomic<bool> valid_before_revoke_{false};
    PointOptions options_;
};

ProducerFactory configurePoint(const json& params, const RecordShape&) {
    if (params.empty()) {
        return [](const Job& job, uint64_t generation) {
            PointOptions options;
            options.target = Syscall::Getrusage;
            return std::make_unique<PointProducer>(prepareGetrusage(job, generation), std::move(options));
        };
    }
    const auto options = std::get<PointOptions>(profile::parseOptions("PointCountCollector", params));
    return [options](const Job& job, uint64_t generation) {
        auto probe = attach(options, job, generation);
        probe->prepare(job);
        return std::make_unique<PointProducer>(std::move(probe), options);
    };
}

const PresetRegistration pointPreset{"point-getrusage", {{schema, "summary"}}, configurePoint,
                                    LegacyOptions::None, true};
} // namespace
} // namespace joblens::capture

PointCountCollector::PointCountCollector() = default;
PointCountCollector::~PointCountCollector() { deinit(); }

bool PointCountCollector::init(const nlohmann::json& cfg, CollectorInitContext& context)
{
    (void)context;
    try {
        options_.emplace(std::get<profile::PointOptions>(profile::parseOptions("PointCountCollector", cfg.at("options"))));
        const auto options = *options_;
        bindings_ = std::make_unique<profile::Bindings>([options](const auto& job, auto gen) {
            return attach(options, job, gen);
        });
        return true;
    } catch (const std::exception& e) {
        spdlog::error("{}: {}", get_name(), e.what());
        return false;
    }
}
void PointCountCollector::deinit() noexcept { bindings_.reset(); options_.reset(); }
std::vector<OutputChannel> PointCountCollector::output_channels() const
{
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text}};
}
void PointCountCollector::on_job_added(const Job& job) { if (bindings_) bindings_->update(job); }
void PointCountCollector::on_job_updated(const Job& job) { if (bindings_) bindings_->update(job); }
void PointCountCollector::on_job_removed(const Job& job) { if (bindings_) bindings_->remove(job); }

CollectOutcome PointCountCollector::collect(const Job& job, OutputContext& output)
{
    if (!bindings_) return {CollectState::Skipped, {}};
    auto view = bindings_->get(job.JobID);
    if (!view) view = profile::BindingView{job, 0, {}, "not_bound", "capture slot unavailable"};
    if (view->probe && !matchesBinding(job, *view)) return {CollectState::Skipped, {}};
    const auto* resolved = dynamic_cast<const PointProbe*>(view->probe.get());
    auto publish = [&](const profile::Window& window, nlohmann::json groups) {
        auto data = profile::record(schema, window.seq ? "summary" : "status", *view,
                                    get_name(), backend(*options_), window);
        data["target"] = target(*options_);
        const auto targetState = [&] {
            if (data.value("coverage_state", "") == "observed") return std::string("observed");
            if (data.value("coverage_state", "") == "partial") return std::string("partial");
            if (view->state == "observed") return std::string("observed");
            if (view->state == "not_bound") return std::string("not_bound");
            if (view->state == "unsupported") return std::string("unsupported");
            if (view->state == "partial") return std::string("partial");
            return std::string("failed");
        }();
        data["target_state"] = targetState;
        data["group_by"] = options_->group_by == GroupBy::Target ? "target" : "member";
        data["delivery"] = "unsampled";
        if (resolved) {
            if (!resolved->resolved.front().identity().build_id.empty()) {
                data["target"]["resolved_build_id"] = resolved->resolved.front().identity().build_id;
            }
            auto coverage = nlohmann::json::array();
            for (size_t i = 0; i < resolved->members().size(); ++i) {
                const auto& m = resolved->members()[i];
                coverage.push_back({{"tgid", m.pid}, {"start_ticks", std::to_string(m.start_ticks)},
                                    {"state", resolved->covered[i] ? "attached" : "target_not_found"}});
            }
            data["members"] = std::move(coverage);
        }
        if (window.seq && data["coverage_state"] == "observed") {
            data["groups"] = std::move(groups);
            if (resolved && std::find(resolved->covered.begin(), resolved->covered.end(), false) != resolved->covered.end()) {
                data["coverage_state"] = "partial";
                data["target_state"] = "partial";
                data["coverage_scope"] = "attached_members_only";
                data["reason"] = "target absent from one or more verified members";
                // Do not emit an apparently whole-job aggregate for a subset.
                if (options_->group_by == GroupBy::Target) data.erase("groups");
            }
        }
        profile::emit(output, data, profile::observation(window));
    };
    if (!view->probe) {
        publish({}, {});
        return {};
    }
    if (resolved) {
        try {
            for (const auto& item : resolved->resolved) verifyTarget(item);
        } catch (const TargetError& e) {
            view->probe->invalidate();
            view->state = "partial";
            view->reason = e.what();
            publish({}, {});
            return {};
        }
    }
    const auto& probe = *view->probe;
    auto window = view->probe->window();
    if (!window) return {CollectState::Skipped, {}};
    try {
        std::array<uint64_t, PROFILE_MAX_MEMBERS> hits{};
        for (const auto& cpu : view->probe->readBank<profile_point_stats>(window->bank)) {
            for (size_t i = 0; i < probe.members().size(); ++i) {
                if (!add(hits[i], cpu.hits[i])) throw CaptureError("partial", "per-member count overflow");
            }
        }
        auto groups = nlohmann::json::array();
        if (options_->group_by == GroupBy::Target) {
            uint64_t total = 0;
            for (auto count : hits) if (!add(total, count)) throw CaptureError("partial", "target count overflow");
            groups.push_back({{"hits", std::to_string(total)}});
        } else {
            for (size_t i = 0; i < probe.members().size(); ++i) {
                if (resolved && !resolved->covered[i]) continue;
                const auto& m = probe.members()[i];
                groups.push_back({{"member", {{"tgid", m.pid}, {"start_ticks", std::to_string(m.start_ticks)}}},
                                  {"hits", std::to_string(hits[i])}});
            }
        }
        if (!probe.valid()) return {CollectState::Skipped, {}};
        publish(*window, std::move(groups));
    } catch (const CaptureError& e) {
        view->state = e.state;
        view->reason = e.what();
        publish(*window, {});
    }
    return {};
}

AUTO_REGISTER_JOB_COLLECTOR(PointCountCollector, "Count configured job syscall, function or USDT entries")
