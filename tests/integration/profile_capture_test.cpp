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
#include "collector/profile_capture.hpp"
#include "collector/capture_preset.hpp"
#include "collector/profile_runtime.hpp"
#include "common/procfs.hpp"
#include "common/utils.hpp"
#include "core/collector_registry.hpp"
#include "ebpf/profile_observation.h"

#include <cstdint>
#include <condition_variable>
#include <thread>
#include <unistd.h>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
using nlohmann::json;
using namespace profile;

void check(bool condition, const std::string& reason)
{
    if (!condition) throw std::runtime_error(reason);
}

void reject(std::string_view type, const json& options, const std::string& field)
{
    try {
        (void)parseOptions(type, options);
    } catch (const std::invalid_argument& e) {
        check(std::string_view(e.what()).find(field) != std::string_view::npos,
              "wrong error for " + field + ": " + e.what());
        return;
    }
    throw std::runtime_error("accepted invalid " + field);
}

void rejectMutation(const json& valid, const json& mutation)
{
    auto input = valid.at(mutation.at("from").get<std::string>());
    auto* cursor = &input;
    std::string path;
    for (const std::string key : mutation.at("path")) {
        if (!path.empty()) path += '.';
        path += key;
        cursor = &(*cursor)[key];
    }
    *cursor = mutation.at("set");
    reject(input.at("type").get<std::string>(), input.at("options"), path);
}

void testVectors(const json& fixture)
{
    const auto& valid = fixture.at("valid");
    auto parse = [&](const char* name) {
        const auto& item = valid.at(name);
        return parseOptions(item.at("type").get<std::string>(), item.at("options"));
    };

    const auto point = std::get<PointOptions>(parse("point"));
    check(std::get<Syscall>(point.target) == Syscall::Getrusage && point.group_by == GroupBy::Member,
          "getrusage/member must survive parsing");
    const auto by_function = std::get<PointOptions>(parse("functionCount"));
    const auto& target = std::get<FunctionTarget>(by_function.target);
    check(target.module.basename == "libanalysis.so" && !target.module.build_id &&
          target.name == "_Z8readStepv" && by_function.group_by == GroupBy::Target,
          "function selector and default group must survive parsing");
    const auto by_usdt = std::get<PointOptions>(parse("usdtCount"));
    const auto& note = std::get<UsdtTarget>(by_usdt.target);
    check(note.module.basename == "libanalysis.so" && note.marker.provider == "analysis" &&
          note.marker.name == "step_done", "USDT requires both provider and name");

    const auto span = std::get<SpanOptions>(parse("function"));
    const auto& fn = std::get<FunctionTarget>(span.target);
    check(fn.module.basename == "libanalysis.so" && fn.module.build_id == "deadbeef" &&
          fn.name == "read_step" && span.pairing == Pairing::Strict && span.tail_us == 5000,
          "function spans must retain both module constraints and tail threshold");
    const auto usdt = std::get<SpanOptions>(parse("usdt"));
    const auto& pair = std::get<UsdtPair>(usdt.target);
    check(pair.module.basename == "libanalysis.so" && pair.begin.provider == "analysis" &&
          pair.end.provider == "analysis" && pair.begin.name == "begin" && pair.end.name == "end" &&
          usdt.pairing == Pairing::Strict && !usdt.tail_us, "USDT span defaults and marks");

    const auto io = std::get<FileIOOptions>(parse("io"));
    check(io.ops == std::vector<Syscall>{Syscall::Pread64, Syscall::Read} &&
          io.identity_mode == IdentityMode::Object && io.sample_every == 64 &&
          io.tail_us == 10000 && io.stack == Stack::User && io.summary_ms == 1000,
          "I/O operations, sampling options and summary period must survive parsing");

    for (const auto& mutation : fixture.at("invalid_shape")) rejectMutation(valid, mutation);
    unsigned semantic_cases = 0;
    for (const auto& mutation : fixture.at("semantic_reject")) {
        // Capability cases require a backend fixture, not a parser rejection.
        if (!mutation.contains("fixture")) {
            rejectMutation(valid, mutation);
            ++semantic_cases;
        }
    }
    check(semantic_cases > 0, "missing parser semantic rejection cases");
}

void testDefaultsAndYaml()
{
    const auto defaults = std::get<FileIOOptions>(parseOptions("FileIOSampleCollector",
                                                              {{"ops", {"read"}}}));
    check(defaults.identity_mode == IdentityMode::Object && defaults.sample_every == 64 &&
          defaults.tail_us == 10000 && defaults.stack == Stack::None &&
          defaults.summary_ms == 1000, "I/O defaults must apply only when omitted");

    const auto yaml = Utils::yamlToJson(YAML::Load(R"(
options:
  ops: [write, pwrite64]
  identity_mode: fd_only
  sample_every: 4096
  tail_us: null
  summary_ms: 250
)"));
    const auto io = std::get<FileIOOptions>(parseOptions("FileIOSampleCollector", yaml.at("options")));
    check(io.ops == std::vector<Syscall>{Syscall::Write, Syscall::Pwrite64} &&
          io.identity_mode == IdentityMode::FdOnly && io.sample_every == 4096 &&
          !io.tail_us && io.summary_ms == 250, "YAML numeric strings and explicit null");

    const auto build_only = json::parse(R"({"mode":"function","target":{"kind":"function",
        "module":{"build_id":"beef"},"name":"f"},"pairing":"x86_lifo8","tail_us":"1000000"})");
    const auto span = std::get<SpanOptions>(parseOptions("SpanWallCollector", build_only));
    check(span.pairing == Pairing::X86Lifo8 && span.tail_us == 1000000 &&
          !std::get<FunctionTarget>(span.target).module.basename,
          "valid syntax must not make an unsupported-backend decision");
}

void testRegistration()
{
    for (const auto* type : {"PointCountCollector", "SpanWallCollector", "FileIOSampleCollector"}) {
        const bool event = std::string_view(type) == "FileIOSampleCollector";
        const auto handle = CollectorRegistry::instance().createCollector(type, "profile_instance");
        check(handle.valid(), std::string(type) + " is not available: " + handle.error);
        check(handle.scope == CollectorScope::Job &&
              handle.trigger == (event ? CollectorTrigger::Event : CollectorTrigger::Periodic) &&
              (event ? std::holds_alternative<EventJobBinding>(handle.binding) :
                       std::holds_alternative<PeriodicJobBinding>(handle.binding)), "wrong profile execution contract");
        bool document = false;
        bool text = false;
        for (const auto& ch : handle.channels) {
            document |= ch.name == "document" && ch.kind == OutputKind::Document && ch.carries_observation_window;
            text |= ch.name == "text" && ch.kind == OutputKind::Text && !ch.carries_observation_window;
        }
        check(document && text, std::string(type) + " must advertise a timed document and unchanged text route");
    }
}

void testSupersededBinding()
{
    std::mutex mu;
    std::condition_variable changed;
    bool old_started = false, release = false;
    unsigned calls = 0;
    Bindings bindings([&](const Job& snapshot, uint64_t) -> std::shared_ptr<BpfCapture> {
        if (snapshot.JobNativeID == "old") {
            std::unique_lock lock(mu);
            old_started = true;
            ++calls;
            changed.notify_one();
            changed.wait_for(lock, std::chrono::seconds(3), [&]{ return release; });
            throw CaptureError("not_bound", "old failed");
        }
        {
            std::lock_guard lock(mu);
            ++calls;
        }
        throw CaptureError("unsupported", "replacement backend unavailable");
    });
    Job old;
    old.JobID = 41;
    old.JobNativeID = "old";
    bindings.update(old);
    {
        std::unique_lock lock(mu);
        check(changed.wait_for(lock, std::chrono::seconds(2), [&]{ return old_started; }), "attach worker did not start");
    }
    const auto first = bindings.get(old.JobID);
    check(first && first->state == "pending" && !first->probe, "accepted job is not an attached probe");
    bindings.update(old);
    const auto duplicate = bindings.get(old.JobID);
    check(duplicate && duplicate->generation == first->generation, "idempotent update scheduled duplicate work");
    bindings.remove(old);
    Job replacement = old;
    replacement.JobNativeID = "new";
    bindings.update(replacement);
    {
        std::lock_guard lock(mu);
        release = true;
    }
    changed.notify_one();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool settled = false;
    do {
        const auto item = bindings.get(old.JobID);
        check(item && item->generation != first->generation && item->job.JobNativeID == "new" &&
              item->reason != "old failed" && !item->probe, "old worker published into a reused job id");
        if (item->state == "unsupported") {
            settled = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while (std::chrono::steady_clock::now() < deadline);
    check(settled, "new generation never reached a distinct unsupported result");
    bindings.stop();
    check(calls == 2, "worker did not coalesce duplicate callbacks");
}

void testCookieAndWindowEvidence()
{
    check(profile_cookie_matches(0, 1) && profile_cookie_matches(15, 16), "valid member attachment cookies");
    check(!profile_cookie_matches(0, 0) && !profile_cookie_matches(0, 2) && !profile_cookie_matches(1, 1),
          "an untagged link or other member sharing the same mm must not count");
    BindingView view;
    view.job.JobID = 7;
    view.generation = 25;
    view.state = "observed";
    const auto row = record("point_count/v1", "summary", view, "point", "syscall_tracepoint",
                            Window{1, 1, 100, 200, 85, 190});
    check(row.at("observed_begin_ns") == "100" && row.at("observed_end_ns") == "200" &&
          row.at("window_boundary_bounds_ns") == json{{"begin_earliest", "85"}, {"begin_latest", "100"},
                                                       {"end_earliest", "190"}, {"end_latest", "200"}},
          "a nominal report edge must not hide the actual clock bracket");
}

void testPointRejectsIncompleteMemberBeforeAttach()
{
    Job job;
    job.JobID = 7;
    const auto manager = read_process_identity("/proc", read_boot_id(), getpid());
    check(manager.complete(), "test needs a positively identified local process");
    job.execution.manager = manager;
    job.execution.pid_identities = {{manager.pid, 0, manager.boot_id}};
    try {
        (void)joblens::capture::configuredPresets(json::object()).at("point-getrusage").create(job, 1);
    } catch (const CaptureError& error) {
        check(std::string_view(error.what()) == "profile member identity is incomplete",
              std::string("incomplete saved identity must be refused before BPF load: ") + error.what());
        return;
    }
    throw std::runtime_error("attempted to attach a member without saved birth ticks");
}

void testCapturePresets(const char* nodeConfig)
{
    using namespace joblens::capture;
    const auto config = Utils::yamlToJson(YAML::LoadFile(nodeConfig)["point_capture"]);
    const auto recipes = configuredPresets(config);
    for (const auto& [name, options] : config.at("presets").items()) {
        if (const auto enabled = options.find("enabled"); enabled != options.end() &&
            ((enabled->is_string() && enabled->get<std::string>() == "false") ||
             (enabled->is_boolean() && !enabled->get<bool>()))) continue;
        check(recipes.count(name) == 1, "configured preset missing from linked Core: " + name);
        const auto& record = options.at("record");
        check(recipes.at(name).record.schema == record.at("schema") &&
              recipes.at(name).record.kind == record.at("kind"), "wrong record contract for " + name);
    }
    const auto allow = [](const json& entries) { return configuredPresets({{"presets", entries}}); };
    check(configuredPresets(json::object()).count("point-getrusage"), "legacy pilot without presets");
    check(allow(json::object()).empty(), "explicit empty allowlist must disable the pilot presets");
    const json cpu{{"mode", "oncpu"}, {"sample_hz", 49}};
    const auto legacy = allow({{"on-cpu", cpu}});
    check(legacy.count("on-cpu") && legacy.count("point-getrusage"), "legacy flat recipes must still work");
    const auto limited = allow({{"on-cpu", {{"params", cpu}}}, {"off-cpu", {{"enabled", false}}},
                                {"unknown-preset", {{"params", cpu}}}});
    check(limited.size() == 1 && limited.count("on-cpu"), "allow only configured and linked names");
    check(allow({{"spelling-error", cpu}}).empty(), "unknown config must not implicitly enable point");
    auto shape = limited.at("on-cpu").record;
    json payload{{"value", 7}};
    check(shape.apply(payload) && payload == json{{"value",7},{"schema","job_cpu_flamegraph/v1"},{"kind","sample"}},
          "configured shape must label a payload");
    payload["kind"] = "wrong";
    check(!shape.apply(payload), "a mislabeled record must not enter the log");
    check(allow({{"off-cpu", {{"params", cpu}}}}).empty(), "reject CPU mode mismatch");
    check(allow({{"point-getrusage", {{"record", {{"kind","summary"},{"schema","wrong/v1"}}}}}}).empty(),
          "do not relabel an unsupported record");
    check(allow({{"point-getrusage", {{"enabled","yes"}}}}).empty(), "invalid enable switch");
    check(allow({{"point-getrusage", {{"params", {{"typo",1}}}}}}).empty(), "reject unknown point option");
}

void testDynamicCaptureTargets(const char* nodeConfig)
{
    using namespace joblens::capture;
    const auto config = Utils::yamlToJson(YAML::LoadFile(nodeConfig)["point_capture"]);
    const auto recipes = configuredPresets(config);
    check(recipes.at("point-getrusage").request_configurable,
          "dynamic point target policy must enable the point primitive");
    check(recipes.at("span-wall").request_configurable,
          "dynamic span target policy must enable the span primitive");

    const json function = {{"target", {{"kind", "function"},
                                        {"module", {{"basename", "profile_observation_workload"}}},
                                        {"name", "profile_count_point"}}},
                           {"group_by", "member"}};
    check(!recipes.at("point-getrusage").validate_request(function, 5000),
          "dynamic function count should pass the configured policy");

    const json blacklisted = {{"target", {{"kind", "function"},
                                          {"module", {{"basename", "profile_observation_workload"}}},
                                          {"name", "malloc"}}}};
    check(recipes.at("point-getrusage").validate_request(blacklisted, 5000).has_value(),
          "blacklisted dynamic function must be rejected");
    check(recipes.at("point-getrusage").validate_request(function, 10001).has_value(),
          "dynamic duration policy must be enforced");

    const json usdt = {{"mode", "usdt_pair"},
                       {"module", {{"basename", "profile_observation_workload"}}},
                       {"begin", {{"provider", "joblens_profile"}, {"name", "begin"}}},
                       {"end", {{"provider", "joblens_profile"}, {"name", "end"}}},
                       {"pairing", "strict"}};
    check(!recipes.at("span-wall").validate_request(usdt, 5000),
          "dynamic USDT span should pass the configured policy");
}

void testStrictRejection()
{
    for (const auto& value : std::vector<json>{"250ms", "250 ", " 250", "-250", "+250", "0x100",
                                              "18446744073709551616", 250.0, true, nullptr,
                                              -1, 10001, 249, UINT64_MAX}) {
        reject("FileIOSampleCollector", {{"ops", {"read"}}, {"summary_ms", value}}, "options.summary_ms");
    }
    for (const auto& value : std::vector<json>{"none", false, "", 0, "1000001"}) {
        reject("FileIOSampleCollector", {{"ops", {"read"}}, {"tail_us", value}}, "options.tail_us");
    }
    reject("PointCountCollector", {{"target", {{"kind", "syscall"}, {"name", "uname"}}},
                                    {"group_by", "owner"}}, "options.group_by");
    auto target = json::parse(R"({"kind":"function","module":{"basename":"a.so"},"name":"f"})");
    target["address"] = "0x1234";
    reject("PointCountCollector", {{"target", target}}, "options.target.address");
    target.erase("address");
    target["name"] = "0x1234";
    reject("PointCountCollector", {{"target", target}}, "options.target.name");
    target["name"] = "f";
    target["module"] = json::object();
    reject("PointCountCollector", {{"target", target}}, "options.target.module");
    target["module"] = {{"basename", ".."}};
    reject("PointCountCollector", {{"target", target}}, "options.target.module.basename");
    target["module"] = {{"build_id", "abc"}};
    reject("PointCountCollector", {{"target", target}}, "options.target.module.build_id");
    reject("FileIOSampleCollector", {{"ops", json::array()}}, "options.ops");
    reject("SpanWallCollector", json::object(), "options.mode");
    reject("PointCountCollector", nullptr, "options");
    reject("UnknownCollector", json::object(), "type");
}
} // namespace

int main(int argc, char** argv)
{
    try {
        check(argc == 4, "expected profile options fixture, temporary config and node preset config");
        { std::ofstream config(argv[2]); config << "collectors_config: {enable_collector_perf: false}\n"; }
        (void)Config::instance(argv[2]);
        std::ifstream input(argv[1]);
        check(input.is_open(), "cannot open profile vectors");
        json fixture;
        input >> fixture;
        testCapturePresets(argv[3]);
        testDynamicCaptureTargets(argv[3]);
        testVectors(fixture);
        testDefaultsAndYaml();
        testStrictRejection();
        testRegistration();
        testSupersededBinding();
        testCookieAndWindowEvidence();
        testPointRejectsIncompleteMemberBeforeAttach();
        const Window bank{0, 5, 110, 200, 100, 196};
        const auto event = observation(bank, 90, 180);
        check(event && event->begin.time_since_epoch() == std::chrono::nanoseconds(90) &&
              event->end.time_since_epoch() == std::chrono::nanoseconds(200),
              "aggregate stream envelope must include earlier contributors and late bank boundary");
        check(!observation(Window{}) && !observation(100, 99) && !observation(0, 99),
              "absent or inverted observation evidence cannot produce a stream window");
        std::cout << "PASS profile options: vectors, defaults, YAML normalization fail-closed validation, registration and stale binding suppression\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL profile options: " << e.what() << '\n';
        return 1;
    }
}
