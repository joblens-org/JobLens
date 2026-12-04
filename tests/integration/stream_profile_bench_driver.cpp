// Synthetic benchmark only: the real Core router, private RPC and StreamWriter
// are exercised without starting real collectors or attaching kernel probes.
#include "collector/icollector.h"
#include "common/local_rpc.hpp"
#include "core/collector_registry.hpp"
#include "core/collector_scheduler.hpp"
#include "core/job_registry.hpp"
#include "core/writer_manager.hpp"
#include "output_test_support.hpp"
#include "writer/stream_writer.hpp"

#include <fstream>
#include <sys/resource.h>

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using output_test::check;
using nlohmann::json;

namespace {
std::string profile_dir;
int capacity;

class BenchWriter final : public joblens::profile::StreamWriter {
public:
    BenchWriter(std::string name, std::string type, std::string config)
        : StreamWriter(std::move(name), std::move(type), std::move(config), {profile_dir, capacity, {}}) {}
};

class Sink final : public output_test::NativeSink {
public:
    Sink(std::string name, std::string, std::string config) : NativeSink(std::move(name), std::move(config)) {}
};

const std::vector<OutputChannel> channels{
    {"small", OutputKind::Binary, true}, {"medium", OutputKind::Binary, true},
    {"large", OutputKind::Binary, true}, {"fourth", OutputKind::Binary, true},
    {"persist", OutputKind::Document}, {"optional", OutputKind::Document, true}
};

struct Synthetic : IPeriodicJobCollector {
    bool init(const json&, CollectorInitContext&) override { return true; }
    void deinit() noexcept override {}
    CollectOutcome collect(const Job&, OutputContext&) override { return {}; }  // timed externally below
    std::vector<OutputChannel> output_channels() const override { return channels; }
};

void run(const std::string& work, bool streaming) {
    profile_dir = work + "/profile";
    const auto config = work + "/config.yaml";
    const std::vector<std::string> names{"small", "medium", "large", "fourth", "mux", "optional"};
    {
        std::ofstream out(config);
        out << "lens_config: {max_collector_threads: 2}\n"
               "writers_config:\n  enable_writer_perf: false\n  writers:\n"
               "    - {name: sink, type: Sink, config: sink_cfg}\n";
        if (streaming) out << "    - {name: stream, type: BenchWriter, config: stream_cfg}\n";
        out << "sink_cfg: {}\nstream_cfg: {}\ncollectors_config:\n"
               "  default_freq: 1\n  enable_collector_perf: false\n  collectors:\n";
        for (const auto& name : names) out << "    - {name: " << name << ", type: Synthetic, config: " << name << "_cfg}\n";
        for (const auto& name : names) {
            out << name << "_cfg:\n  outputs: {persist: [sink]";
            if (streaming) {
                if (name == "mux") out << ", small: [stream], medium: [stream], large: [stream]";
                else out << ", " << name << ": [stream]";
            }
            out << "}\n";
        }
    }
    Config::instance(config);
    auto& server = RPCServer::instance(work + "/rpc");
    auto& writers = WriterManager::instance();
    writers.registerWriter<Sink>("Sink");
    writers.registerWriter<BenchWriter>("BenchWriter");
    CollectorRegistry::instance().registerCollector<Synthetic>("Synthetic", CollectorScope::Job, "benchmark fixture");
    JobRegistryOptions opts;
    opts.db_path = work + "/db";
    opts.test_static_registry = true;
    opts.enable_pid_tracker = false;
    JobRegistry registry(opts);
    auto& scheduler = CollectorScheduler::instance();
    scheduler.attach(&registry, &registry);
    registry.setCollectionRuntime(&scheduler);
    Job job;
    job.JobID = 42;
    job.jobtype = JobType::Job;
    job.JobNativeID = "fixture";
    job.CollectorNames = {"small"};
    job.execution.manager = {getpid(), read_process_start_ticks(getpid()).value_or(0), read_boot_id()};
    check(registry.addJob(job), "benchmark job registration");
    std::optional<JobRecord> record;
    check(registry.runtimeRecord(42, record) && record, "benchmark job snapshot");
    job = record->job;
    auto* sink = dynamic_cast<Sink*>(writers.find("sink"));
    check(sink != nullptr, "persistent sink");
    std::unordered_map<std::string, std::shared_ptr<OutputRouter>> routers;
    for (const auto& name : names) {
        auto built = OutputRouter::build(name, name + "_cfg", channels, CollectorScope::Job);
        check(built.ok(), built.error);
        routers[name] = std::move(built.router);
    }

    std::atomic<bool> done{false};
    std::atomic<size_t> built_optional{0};
    std::thread producer;
    server.register_method("bench/run", [&](const json& args) -> json {
        if (producer.joinable()) return {{"started", false}};
        const auto roles = args.at("roles").get<std::vector<std::string>>();
        const bool mux = args.at("mux");
        const unsigned count = args.at("count");
        const auto start = Clock::now() + 30ms;
        producer = std::thread([&, roles, mux, count, start] {
            const std::map<std::string, size_t> lengths{{"small", 4096}, {"medium", 256 * 1024},
                                                      {"large", 1024 * 1024}, {"fourth", 4096}};
            auto sample = [&](const std::string& name, unsigned i) {
                auto s = output_test::make_sample(name, "Synthetic", job.JobID, "bench:" + std::to_string(i) + ":" + name);
                s->job = job;
                return s;
            };
            for (unsigned i = 0; i < count; ++i) {
                std::this_thread::sleep_until(start + 20ms * i);
                auto observed = Clock::now();
                OutputContext persistent(routers.at("optional"), sample("optional", i));
                (void)persistent.emit("persist", Document{{{"i", i}}});
                if (persistent.enabled("optional")) {
                    ++built_optional;
                    (void)persistent.emit("optional", Document{{{"i", i}}}, ObservationWindow{observed, observed});
                }
                // A single fixture lane for the mux control; split alternates
                // contexts but submits the same bytes and uses the same schedule.
                OutputContext combined(routers.at("mux"), sample("mux", i));
                for (const auto& role : roles) {
                    OutputContext separate(routers.at(role), sample(role, i));
                    auto& output = mux ? combined : separate;
                    if (!output.enabled(role)) continue;
                    observed = Clock::now();
                    auto payload = std::vector<uint8_t>(lengths.at(role), static_cast<uint8_t>(i));
                    (void)output.emit(role, Binary{std::move(payload), "bench-bytes"}, ObservationWindow{observed, observed});
                }
            }
            done = true;
        });
        return {{"started", true}};
    });
    server.register_method("bench/metrics", [&](const json&) -> json {
        timespec cpu{};
        clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &cpu);
        rlimit nofile{};
        getrlimit(RLIMIT_NOFILE, &nofile);
        json samples = json::array();
        for (const auto& r : sink->delivered()) samples.push_back(std::get<Document>(r->payload).value.at("i"));
        json out{{"done", done.load()}, {"built_optional", built_optional.load()}, {"persisted", samples},
                 {"cpu_ns", cpu.tv_sec * int64_t(1000000000) + cpu.tv_nsec}, {"fd_limit", nofile.rlim_cur}};
        if (const auto writer = writers.profile_writer()) out["stream"] = writer->output_status();
        return out;
    });
    server.start();
    std::cout << "ready\n" << std::flush;
    // Parent ends the fixture after all control/data assertions and reports.
    std::cin.get();
    server.stop();
    if (producer.joinable()) producer.join();
    scheduler.shutdown();
    registry.setCollectionRuntime(nullptr);
    writers.shutdown();
    check(registry.deinit(), "benchmark store shutdown");
}
} // namespace

int main(int argc, char** argv) {
    try {
        check(argc == 4, "usage: stream_profile_bench_driver WORKDIR PIPE_BYTES off|on");
        spdlog::set_level(spdlog::level::err);
        capacity = std::stoi(argv[2]);
        run(argv[1], std::string(argv[3]) != "off");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
