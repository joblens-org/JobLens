#include "stream_reader_test_support.hpp"
#include "collector/capture_preset.hpp"
#include "collector/profile_runtime.hpp"
#include "common/local_rpc.hpp"
#include "core/collector_registry.hpp"
#include "core/collector_execution_context.hpp"
#include "core/collector_scheduler.hpp"
#include "core/job_registry.hpp"
#include "core/writer_manager.hpp"
#include "writer/stream_writer.hpp"

#include <filesystem>
#include <fstream>
#include <future>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/un.h>

using namespace stream_test;
using nlohmann::json;
using joblens::profile::StreamWriter;

namespace {

std::string socket_path;
std::string profile_dir;

struct Pause {
    std::mutex mutex;
    std::condition_variable cv;
    bool armed = false;
    bool reached = false;
    void hit() {
        std::unique_lock lock(mutex);
        if (!armed) return;
        reached = true;
        cv.notify_all();
        (void)cv.wait_for(lock, 12s, [&] { return !armed; });
    }
    void arm() {
        std::lock_guard lock(mutex);
        reached = false;
        armed = true;
    }
    void wait() {
        std::unique_lock lock(mutex);
        check(cv.wait_for(lock, 5s, [&] { return reached; }), "activation didn't reach prepared FIFO");
    }
    void release() {
        std::lock_guard lock(mutex);
        armed = false;
        cv.notify_all();
    }
} pause;

class TestStreamWriter final : public StreamWriter {
public:
    TestStreamWriter(std::string name, std::string type, std::string config)
        : StreamWriter(std::move(name), std::move(type), std::move(config),
                       {profile_dir, 4096, [] { pause.hit(); }}) {}
};

std::vector<uint8_t> bytes(size_t size) {
    std::vector<uint8_t> out(size);
    for (size_t i = 0; i < size; ++i) out[i] = static_cast<uint8_t>(i * 19);
    return out;
}

struct FixtureCollector : IPeriodicJobCollector {
    bool init(const json&, CollectorInitContext&) override { return true; }
    void deinit() noexcept override {}
    std::vector<OutputChannel> output_channels() const override {
        return {{"document", OutputKind::Document, true}, {"binary", OutputKind::Binary, true}};
    }
    CollectOutcome collect(const Job& job, OutputContext& out) override {
        const auto observed = Clock::now();
        if (const auto* target = out.direct_target("document")) {
            if (out.stream_ticket("document"))
                (void)out.emit_to("document", target->writer_name,
                                  Document{{{"job", job.JobID}, {"instance", get_name()}}},
                                  ObservationWindow{observed, observed});
        }
        if (out.enabled("binary"))
            (void)out.emit("binary", Binary{bytes(256 * 1024), "test-vector"}, ObservationWindow{observed, observed});
        return {};
    }
};

// A real event lane receives one readiness event. An over-limit stream
// write must terminate the subscription, not latch drain_failed on the lane.
class PressureEvent final : public IEventJobCollector {
public:
    bool init(const json&, CollectorInitContext& context) override {
        fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (fd_ < 0) return false;
        registration_ = context.sources().watch_fd(fd_, Interest::Readable);
        if (!registration_) deinit();
        return bool(registration_);
    }
    void deinit() noexcept override {
        registration_.reset();
        if (fd_ >= 0) ::close(std::exchange(fd_, -1));
    }
    std::vector<OutputChannel> output_channels() const override {
        return {{"binary", OutputKind::Binary, true}};
    }
    void on_job_added(const Job& job) override {
        job_id_ = job.JobID;
        observed_ = Clock::now();
        uint64_t value = 1;
        check(::write(fd_, &value, sizeof value) == sizeof value, "signal event lane");
    }
    DrainOutcome on_ready(const ReadySources&, const WorkBudget&, JobEventContext& context) override {
        uint64_t value;
        if (::read(fd_, &value, sizeof value) < 0) return {};
        auto session = context.open_session(job_id_);
        if (session && session->context().enabled("binary")) {
            (void)session->context().emit("binary", Binary{bytes(4 * 1024 * 1024 + 1), "test-vector"},
                                          ObservationWindow{observed_, observed_});
        }
        return {{}, 1, false};
    }
private:
    int fd_ = -1;
    uint64_t job_id_ = 0;
    Clock::time_point observed_;
    std::optional<SourceRegistration> registration_;
};

json rpc(const std::string& method, const json& args = json::object()) {
    Fd fd(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
    check(fd.value >= 0, "control socket");
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    check(socket_path.size() < sizeof addr.sun_path, "control socket path");
    std::copy(socket_path.begin(), socket_path.end(), addr.sun_path);
    timeval timeout{15, 0};  // test can pause activation across a 5 s expiry
    setsockopt(fd.value, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
    check(connect(fd.value, reinterpret_cast<sockaddr*>(&addr), sizeof addr) == 0, "control connect");
    const auto request = json{{"method", method}, {"params", args}}.dump();
    check(send(fd.value, request.data(), request.size(), MSG_NOSIGNAL) == ssize_t(request.size()), "control send");
    std::string response;
    char buffer[4096];
    ssize_t n;
    while ((n = recv(fd.value, buffer, sizeof buffer, 0)) > 0) response.append(buffer, n);
    check(n == 0 && !response.empty(), "complete control reply for " + method);
    return json::parse(response);
}

struct Running {
    JobRegistry& registry;
    CollectorScheduler& scheduler;
    ~Running() {
        RPCServer::instance().stop();
        scheduler.shutdown();
        registry.setCollectionRuntime(nullptr);
        WriterManager::instance().shutdown();
        registry.deinit();
    }
};

struct Client {
    json reservation;
    std::string id;
    Fd fifo;
    Clock::time_point deadline;
};

Client open_stream(const json& params) {
    const auto deadline = Clock::now() + 5s;
    const auto opened = rpc("streams/open", params);
    check(opened.value("status", "") == "ok", "streams/open rejected: " + opened.dump());
    auto fd = open_reader(profile_dir, opened.at("basename"),
                          std::stoull(opened.at("device").get<std::string>()),
                          std::stoull(opened.at("inode").get<std::string>()));
    return {opened, opened.at("stream_id"), std::move(fd), deadline};
}

void activate(Client& client, const json& params) {
    check(rpc("streams/activate", {{"stream_id", client.id}}).value("status", "") == "ok", "activate should not await data");
    const auto m = read_frame(client.fifo.value, client.id, client.deadline).meta;
    check(m.at("type") == "meta" && m.at("version") == 1, "meta is the first frame");
    for (const auto* field : {"JobID", "execution_id", "collector_name", "format"})
        check(m.at(field) == params.at(field), std::string("meta mismatch on ") + field);
}

void close_stream(Client& client, bool drain = true) {
    check(rpc("streams/close", {{"stream_id", client.id}}).at("status") == "ok", "stream close");
    if (drain) {
        const auto deadline = Clock::now() + 5s;
        for (;;) {
            const auto frame = read_frame(client.fifo.value, client.id, deadline);
            if (frame.meta.at("type") != "end") continue;
            check(frame.meta.at("reason") == "closed" && frame.meta.at("ok") == true, "normal close end");
            break;
        }
    }
    client.fifo.reset();
}

// Exercise the real worker and execution fence without kernel privileges.
struct TestProbe final : joblens::capture::Producer {
    bool reject = false;
    joblens::capture::Bounds window;
    bool arm(uint64_t duration) noexcept override {
        const auto now = profile::monotonicNs();
        window = {now, now, now + duration};
        return !reject;
    }
    joblens::capture::Bounds bounds() const noexcept override { return window; }
    bool valid() const noexcept override { return true; }
    void revoke() noexcept override {}
    joblens::capture::Batch drain(bool final, bool) override {
        joblens::capture::Batch batch;
        batch.finished = batch.tail_complete = final;
        return batch;
    }
    bool release() noexcept override { return true; }
    uint64_t issues() const noexcept override { return 0; }
};

joblens::capture::ProducerFactory testFactory(const json& params, const joblens::capture::RecordShape&) {
    return [mode = params.at("mode").get<std::string>()](const Job&, uint64_t) {
        if (mode == "slow") std::this_thread::sleep_for(5200ms);
        if (mode == "timeout") std::this_thread::sleep_for(20100ms);
        auto probe = std::make_unique<TestProbe>();
        probe->reject = mode == "reject";
        return probe;
    };
}

void capture_start_cases(const std::string& execution) {
    auto observe = [&](const char* name) {
        const auto start = rpc("captures/start", {{"JobID","71"}, {"execution_id",execution},
            {"preset",name}, {"duration_ms",100}, {"request_id",name}});
        check(start.value("status","") == "ok", start.dump());
        const json args{{"capture_id",start.at("capture").at("id")}};
        const auto until = Clock::now() + 26s;
        while (Clock::now() < until) {
            std::this_thread::sleep_for(100ms);
            auto receipt = rpc("captures/get", args).at("capture");
            if (receipt.at("phase") == "ended") return receipt;
        }
        throw std::runtime_error("no terminal capture receipt");
    };
    const auto slow = observe("test-slow");
    check(slow.at("reason") == "deadline" && slow.at("coverage_state") == "observed" &&
          std::stoull(slow.at("deadline_ns").get<std::string>()) -
          std::stoull(slow.at("begin_earliest_ns").get<std::string>()) == 100000000 &&
          !slow.contains("failure_reason"), "slow startup consumed sampling window: " + slow.dump());
    for (const auto& [name, reason] : {std::pair{"test-reject","arm_failed"},
                                      std::pair{"test-timeout","start_timeout"}}) {
        const auto failure = observe(name);
        check(failure.at("reason") == "attach_failed" && failure.value("failure_reason","") == reason &&
              failure.at("coverage_state") == "unobserved" && failure.at("released") == true &&
              failure.at("begin_latest_ns").is_null(), "wrong start failure: " + failure.dump());
    }
}

void run(const std::string& work) {
    for (const auto* name : {"test-slow", "test-reject", "test-timeout"})
        joblens::capture::PresetRegistration(name, {{"test/v1","sample"}}, testFactory);
    std::filesystem::create_directory(work);
    socket_path = work + "/rpc.sock";
    profile_dir = work + "/profile";
    const auto config = work + "/config.yaml";
    std::ofstream(config) << R"(
lens_config: {max_collector_threads: 3}
point_capture:
  enabled: true
  presets:
    test-slow: {params: {mode: slow}}
    test-reject: {params: {mode: reject}}
    test-timeout: {params: {mode: timeout}}
writers_config:
  enable_writer_perf: false
  writers: [{name: profile, type: TestStreamWriter, config: profile_cfg}]
profile_cfg: {}
collectors_config:
  enable_collector_perf: false
  default_freq: 20
  collectors:
    - {name: alpha, type: FixtureCollector, config: alpha_cfg}
    - {name: beta, type: FixtureCollector, config: beta_cfg}
    - {name: idle, type: FixtureCollector, config: idle_cfg}
    - {name: pressure, type: PressureEvent, config: pressure_cfg}
alpha_cfg: {outputs: {document: [profile]}}
beta_cfg: {outputs: {binary: [profile]}}
idle_cfg: {outputs: {}}
pressure_cfg: {auto_start: false, outputs: {binary: [profile]}}
)";
    Config::instance(config);
    auto& server = RPCServer::instance(socket_path);
    CollectorRegistry::instance().registerCollector<FixtureCollector>("FixtureCollector", CollectorScope::Job, "test");
    CollectorRegistry::instance().registerCollector<PressureEvent>(
        "PressureEvent", CollectorScope::Job, CollectorTrigger::Event, "test pressure");
    WriterManager::instance().registerWriter<TestStreamWriter>("TestStreamWriter");
    JobRegistryOptions opts;
    opts.db_path = work + "/db";
    opts.test_static_registry = true;
    opts.enable_pid_tracker = false;
    JobRegistry registry(opts);
    auto& scheduler = CollectorScheduler::instance();
    scheduler.attach(&registry, &registry);
    registry.setCollectionRuntime(&scheduler);
    scheduler.start();
    Running running{registry, scheduler};
    server.start();

    // The read-only route table must agree with streams/open without reserving
    // a subscription. alpha has a direct document writer, beta a direct binary
    // writer, and idle has no output at all.
    const auto routes = rpc("streams/routes");
    check(routes.value("status", "") == "ok", "streams/routes status: " + routes.dump());
    auto route_for = [&](const std::string& name) {
        for (const auto& row : routes.at("routes"))
            if (row.at("name") == name) return row;
        check(false, "streams/routes is missing " + name);
        return json{};
    };
    auto channel_for = [&](const json& row, const std::string& name) {
        for (const auto& channel : row.at("channels"))
            if (channel.at("name") == name) return channel;
        check(false, "streams/routes is missing channel " + name);
        return json{};
    };
    const auto alpha_route = route_for("alpha");
    check(alpha_route.at("type") == "FixtureCollector" && alpha_route.at("scope") == "job" &&
              alpha_route.at("route_ok") == true && alpha_route.at("route_error") == "",
          "alpha route identity: " + alpha_route.dump());
    const auto alpha_document = channel_for(alpha_route, "document");
    check(alpha_document.at("kind") == "document" &&
              alpha_document.at("carries_observation_window") == true &&
              alpha_document.at("stream") == true &&
              alpha_document.at("direct_writer") == "profile" &&
              alpha_document.at("formats") == json::array({"ndjson"}) &&
              alpha_document.at("writers") == json::array({{{"name", "profile"}, {"type", "TestStreamWriter"}}}),
          "alpha document route: " + alpha_document.dump());
    const auto alpha_binary = channel_for(alpha_route, "binary");
    check(alpha_binary.at("stream") == false && alpha_binary.at("formats").empty() &&
              alpha_binary.at("writers").empty() && alpha_binary.at("direct_writer").is_null(),
          "alpha unbound binary channel: " + alpha_binary.dump());
    const auto beta_route = route_for("beta");
    const auto beta_binary = channel_for(beta_route, "binary");
    check(beta_binary.at("stream") == true && beta_binary.at("formats") == json::array({"framed"}) &&
              beta_binary.at("direct_writer") == "profile" &&
              channel_for(beta_route, "document").at("stream") == false,
          "beta binary route: " + beta_route.dump());
    const auto idle_route = route_for("idle");
    for (const auto& channel : idle_route.at("channels"))
        check(channel.at("stream") == false && channel.at("writers").empty() &&
                  channel.at("formats").empty() && channel.at("direct_writer").is_null(),
              "idle channel unexpectedly bound: " + channel.dump());
    check(rpc("streams/routes", json{{"unexpected", 1}}).at("code") == "invalid_request",
          "streams/routes must reject parameters");

    const json get_args{{"JobID", "71"}, {"include_stream_identity", true}};
    const auto capability = rpc("joblens/capabilities", {{"include_profile_stream", true}});
    check(capability.value("profile_stream_version", 0) == 1, "opt-in v1 capabilities absent");
    check(!rpc("joblens/capabilities").contains("profile_stream_version"), "legacy capability shape changed");
    Job job;
    job.JobID = 71;
    job.JobNativeID = "local-fixture";
    job.jobtype = JobType::Job;
    job.subtype = JobSubType::Common;
    const uint64_t ticks = read_process_start_ticks(getpid()).value_or(0);
    job.execution.manager = {getpid(), ticks, read_boot_id()};
    job.CollectorNames = {"idle"};
    check(registry.addJob(job), "register fixture with verified manager");
    const auto original = rpc("jobs/get", get_args);
    const std::string execution = original.at("execution_id");
    capture_start_cases(execution);
    check(!execution.empty() && !rpc("jobs/get", {{"JobID", "71"}}).contains("execution_id"), "opt-in identity shape");
    json params{{"JobID", "71"}, {"execution_id", execution}, {"collector_name", "alpha"}, {"format", "ndjson"}};
    check(rpc("streams/open", {{"JobID", 71}}).at("code") == "invalid_request", "strict stream arguments");
    auto unsupported = params;
    unsupported["collector_name"] = "idle";
    check(rpc("streams/open", unsupported).at("code") == "stream_route_unconfigured", "no implicit output");
    unsupported["collector_name"] = "missing";
    check(rpc("streams/open", unsupported).at("code") == "not_found", "unknown collector class");
    Job unverified = job;
    unverified.JobID = 72;
    unverified.JobNativeID = "unverified";
    unverified.execution.manager.start_ticks += 10;
    check(registry.addJob(unverified), "register row with unverified manager");
    unsupported = params;
    unsupported["JobID"] = "72";
    check(rpc("streams/open", unsupported).at("code") == "execution_unverified" &&
              !rpc("jobs/get", {{"JobID", "72"}, {"include_stream_identity", true}}).contains("execution_id"),
          "completeness alone isn't manager verification");

    auto doc = open_stream(params);
    activate(doc, params);
    const auto unchanged = rpc("jobs/get", get_args);
    check(unchanged.at("revision") == original.at("revision") && unchanged.at("desired_collectors") == json::array({"idle"}),
          "opening a stream must not alter job intent");
    auto select = [&](const json& names) {
        const auto response = rpc("jobs/collection/set", {{"selector", {{"JobID", "71"}}},
                                                           {"operation", "set"}, {"collectors", names}});
        check(response.at("status") == "accepted", "explicit collector change: " + response.dump());
    };
    select(json::array({"alpha", "beta"}));
    const auto first = read_frame(doc.fifo.value, doc.id, doc.deadline, 256 * 1024);
    check(first.meta.at("type") == "profile" && json::parse(first.body) == json{{"job", 71}, {"instance", "alpha"}},
          "subscribe-before-collect gave the wrong record");
    auto binary_params = params;
    binary_params["collector_name"] = "beta";
    binary_params["format"] = "framed";
    const auto running_intent = rpc("jobs/get", get_args);
    auto binary = open_stream(binary_params);
    activate(binary, binary_params);
    const auto second = read_frame(binary.fifo.value, binary.id, binary.deadline);
    check(second.meta.at("type") == "profile" && second.meta.at("payload_format") == "test-vector" &&
              second.body == bytes(256 * 1024), "collect-before-subscribe binary bytes");
    close_stream(binary);
    close_stream(doc);
    auto after = rpc("jobs/get", get_args);
    check(after.at("revision") == running_intent.at("revision") && after.at("desired_collectors") == json::array({"alpha", "beta"}),
          "open/close changed collector selection or revision");
    select(json::array());
    select(json::array({"alpha"}));
    check(rpc("jobs/get", get_args).at("execution_id") == execution, "collector stop/restart changed execution id");

    const auto stale_heartbeat = *registry.jobRecord(71);
    auto losing = open_stream(params);
    pause.arm();
    auto activating = std::async(std::launch::async, [&] { return rpc("streams/activate", {{"stream_id", losing.id}}); });
    pause.wait();
    const bool retired = registry.removeJob(71);
    pause.release();
    auto lost = activating.get();
    check(retired && (lost.value("code", "") == "stream_expired" || lost.value("code", "") == "execution_mismatch" ||
                      lost.value("code", "") == "not_found"), "retiring job failed to fence a prepared opener: " + lost.dump());
    eventually([&] { return !registry.jobRecord(71); }, "retired job was not archived");
    job.JobNativeID = "different-local-execution";
    check(registry.addJob(job), "reuse explicit JobID for a new record");
    const auto replacement = rpc("jobs/get", get_args);
    check(replacement.at("execution_id") != execution, "same JobID and manager reused an earlier creation identity");
    check(rpc("streams/open", params).at("code") == "execution_mismatch", "old execution still opens after reuse");
    params["execution_id"] = replacement.at("execution_id");
    // Use the existing collector API to retire the eventing job after an
    // optional stream rejection. A sticky drain failure would keep it Closing.
    job.JobID = 73;
    job.JobNativeID = "event-execution";
    check(registry.addJob(job), "register event fixture");
    auto event_params = params;
    event_params["JobID"] = "73";
    event_params["collector_name"] = "pressure";
    event_params["format"] = "framed";
    event_params["execution_id"] = rpc("jobs/get", {{"JobID", "73"}, {"include_stream_identity", true}}).at("execution_id");
    auto event = open_stream(event_params);
    activate(event, event_params);
    const auto event_set = rpc("jobs/collection/set", {{"selector", {{"JobID", "73"}}},
        {"operation", "set"}, {"collectors", json::array({"pressure"})}});
    check(event_set.at("status") == "accepted", "schedule pressure event");
    const auto event_gap = read_frame(event.fifo.value, event.id, event.deadline);
    const auto event_end = read_frame(event.fifo.value, event.id, event.deadline);
    check(event_gap.meta.at("type") == "gap" && event_end.meta.at("type") == "end" &&
              event_end.meta.at("ok") == false, "event did not hit the real stream limit");
    check(registry.removeJob(73), "request event drain");
    eventually([&] { return !registry.jobRecord(73); }, "optional stream pressure latched drain_failed");

    auto fresh = open_stream(params);
    activate(fresh, params);
    check(!registry.setExecutionPresumedLive(stale_heartbeat, false), "reject outdated liveness verdict");
    check(rpc("jobs/get", get_args).value("execution_id", "") == replacement.at("execution_id"),
          "a delayed absence verdict fenced a replacement execution");
    check(rpc("streams/close", {{"stream_id", losing.id}}).at("status") == "ok", "late close is idempotent");
    select(json::array({"alpha"}));
    check(read_frame(fresh.fifo.value, fresh.id, fresh.deadline).meta.at("type") == "profile", "late close affected new stream");
    close_stream(fresh);
    auto occupancy = [] {
        return rpc("WriterManager/output_status").at("writers").at(0).at("subscriptions").get<int>();
    };
    eventually([&] { return occupancy() == 0; }, "explicit close retained stream quota");

    auto expires = open_stream(params);
    pause.arm();
    auto over_ttl = std::async(std::launch::async, [&] { return rpc("streams/activate", {{"stream_id", expires.id}}); });
    pause.wait();
    // Once past the original deadline there can be no publication, even if
    // the path was already opened and the write FD is being held for commit.
    std::this_thread::sleep_until(expires.deadline + 100ms);
    pause.release();
    check(over_ttl.get().at("code") == "stream_expired", "activation refreshed pending TTL");
    eventually([&] { return occupancy() == 0; }, "TTL race leaked quota or a writer FD");
    check(std::filesystem::is_empty(profile_dir), "expired handshakes left FIFO paths");

    auto live = open_stream(params);
    activate(live, params);
    check(registry.removeJob(71), "retire active stream fixture");
    for (;;) {
        const auto frame = read_frame(live.fifo.value, live.id, live.deadline);
        if (frame.meta.at("type") != "end") continue;
        check(frame.meta.at("ok") == true && frame.meta.at("reason") == "job_retired", "active retirement terminal frame");
        break;
    }
    // The stream can end before the scheduler archives the Closing record.
    // Drain that write before arming a store-wide fault for the next job.
    eventually([&] { return !registry.jobRecord(71); }, "active stream fixture did not finish retirement");

    job.JobID = 74;
    job.JobNativeID = "ambiguous-retirement";
    check(registry.addJob(job), "register record for store recovery fence");
    registry.injectStoreFaultForTest(StoreFaultMode::FailAfterWrite);
    check(!registry.removeJob(74) && registry.storeHealth().recovery_required,
          "fixture must make retirement's durable outcome uncertain");
    const auto unknown = rpc("jobs/get", {{"JobID", "74"}, {"include_stream_identity", true}});
    check(unknown.at("status") == "ok" && !unknown.contains("execution_id"),
          "identity issued while store could not prove which record image was current");
    check(registry.removeJob(74) && !registry.storeHealth().recovery_required, "recover uncertain retirement");
}

} // namespace

int main(int argc, char** argv) {
    try {
        check(argc == 2, "expected fixture directory");
        spdlog::set_level(spdlog::level::warn);
        run(argv[1]);
        std::cout << "PASS stream RPC: v1 opt-ins, selection invariance, byte vectors, verification, optional event failure isolation, TTL/retirement races and reuse\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL stream RPC: " << error.what() << '\n';
        return 1;
    }
}
