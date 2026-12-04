#include "output_test_support.hpp"
#include "common/local_rpc.hpp"
#include "core/collector_execution_context.hpp"
#include "core/writer_manager.hpp"

#include <fstream>

using namespace output_test;

namespace {

// Use a real buffered writer and a controllable local-admission boundary. A
// reconnect between enabled() and emit() must not pick a different ticket.
class DemandWriter final : public BaseWriter {
public:
    DemandWriter(std::string name, std::string type, std::string config)
        : BaseWriter(std::move(name), std::move(type), std::move(config), Admission::Direct) {}
    ~DemandWriter() override { shutdown(); }
    bool accepts(OutputKind kind) const override { return kind == OutputKind::Document; }

    uint64_t subscription_ticket(const SampleMetadata& sample, const OutputChannel&) const override {
        return sample.job.JobID == subscribed_job ? ticket : 0;
    }

    EnqueueCode enqueue_direct(OutputRecordPtr record, uint64_t pinned) override {
        ++admissions;
        if (pinned != ticket) return EnqueueCode::NotSubscribed;
        if (full) return EnqueueCode::StreamDropped;
        received = std::move(record);
        ++wakes;
        return EnqueueCode::Accepted;
    }

    static inline uint64_t subscribed_job = 2;
    static inline uint64_t ticket = 1;
    static inline size_t admissions = 0;
    static inline size_t wakes = 0;
    static inline OutputRecordPtr received;
    static inline bool full = false;
};

class PersistentSink final : public NativeSink {
public:
    PersistentSink(std::string name, std::string, std::string config)
        : NativeSink(std::move(name), std::move(config)) {}
};

void run(const std::string& prefix) {
    std::ofstream(prefix + ".yaml") << R"(
writers_config:
  enable_writer_perf: false
  writers:
    - {name: stream, type: DemandWriter, config: stream_cfg}
    - {name: persist, type: NativeSink, config: sink_cfg}
stream_cfg: {}
sink_cfg: {max_record_bytes: 1024}
only: {outputs: {document: [stream]}}
both: {outputs: {document: [stream, persist]}}
)";
    Config::instance(prefix + ".yaml");
    RPCServer::instance(prefix + ".sock");
    auto& writers = WriterManager::instance();
    writers.registerWriter<DemandWriter>("DemandWriter");
    writers.registerWriter<PersistentSink>("NativeSink");
    auto only = OutputRouter::build("sample", "only", {{"document", OutputKind::Document, true}}, CollectorScope::Job);
    auto both = OutputRouter::build("sample", "both", {{"document", OutputKind::Document, true}}, CollectorScope::Job);
    check(only.ok() && both.ok(), "route build");
    auto* persist = dynamic_cast<NativeSink*>(writers.find("persist"));
    check(persist != nullptr, "persistent route exists");

    size_t built = 0;
    auto payload = [&]() { ++built; return Document{{{"count", 17}}}; };
    auto periodic = [&](OutputContext& out) {
        if (out.enabled("document")) return out.emit("document", payload());
        return EmitReport{EmitCode::Disabled, {}};
    };
    Job job;
    job.JobID = 1;
    job.jobtype = JobType::Job;
    const auto sample = make_sample("sample", "TestCollector", 1);
    sample->job = job;
    OutputContext no_subscriber(only.router, sample);
    check(periodic(no_subscriber).code == EmitCode::Disabled && built == 0,
          "another job's subscriber triggered a periodic payload");
    JobEventContext unmatched("sample", "TestCollector", only.router, {}, nullptr);
    {
        auto out = unmatched.open_session(job);
        check(periodic(out.context()).code == EmitCode::Disabled && built == 0,
              "another job's subscriber triggered an event payload");
    }
    check(!unmatched.had_error() && DemandWriter::admissions == 0 && DemandWriter::wakes == 0,
          "unmatched work reached stream admission/wakeup");

    DemandWriter::subscribed_job = 1;
    OutputContext fanout(both.router, sample);
    check(periodic(fanout).code == EmitCode::Submitted, "fanout rejected");
    const auto persisted = persist->wait_delivered(1)[0];
    check(DemandWriter::received == persisted && persisted->record_id == "run:1:0",
          "stream and persistent writer did not get the same immutable record");

    OutputContext crossing(both.router, sample);
    check(crossing.enabled("document"), "persistent output is enabled");
    ++DemandWriter::ticket;  // A closed while building; B subscribed to identical source.
    auto crossed = crossing.emit_to("document", "stream", payload());
    check(crossed.writers.size() == 1 && crossed.writers[0].code == EnqueueCode::NotSubscribed &&
              DemandWriter::wakes == 1 && !crossing.had_error(),
          "sample crossed into replacement subscription or failed collection");

    DemandWriter::full = true;
    bool observer_failed = true;
    OutputContext slow(both.router, sample);
    slow.set_write_observer([](auto) {}, [&](auto, bool failed) { observer_failed = failed; });
    auto dropped = periodic(slow);
    check(dropped.code == EmitCode::Submitted && dropped.writers[0].code == EnqueueCode::StreamDropped &&
              !slow.had_error() && !observer_failed,
          "a slow reader failed periodic collection or write observer");
    JobEventContext event("sample", "TestCollector", only.router, {}, nullptr);
    {
        auto out = event.open_session(job);
        periodic(out.context());
    }
    check(!event.had_error(), "a slow reader failed event drain");

    OutputContext reject(both.router, sample);
    reject.set_write_observer([](auto) {}, [&](auto, bool failed) { observer_failed = failed; });
    const auto too_large = reject.emit("document", Document{std::string(2048, 'x')});
    check(too_large.code == EmitCode::Submitted && reject.had_error() && observer_failed,
          "persistent rejection must continue to fail its observer");
    OutputContext invalid(both.router, sample);
    const auto wrong = invalid.emit("document", Text{"wrong"});
    check(wrong.code == EmitCode::Invalid && invalid.had_error(), "wrong payload type was hidden");
}

} // namespace

int main(int argc, char** argv) {
    try {
        check(argc == 2, "expected temporary prefix");
        run(argv[1]);
        WriterManager::instance().shutdown();
        std::cout << "PASS stream output: lazy Periodic/Event, immutable fan-out, reconnect, writer failures\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL stream output: " << e.what() << '\n';
        return 1;
    }
}
