#include "stream_reader_test_support.hpp"
#include "writer/stream_writer.hpp"

#include <filesystem>

using namespace joblens::profile;
using namespace stream_test;

namespace {

OutputRecordPtr record(const Source& source, OutputPayload payload,
                       Clock::time_point begin, Clock::time_point end) {
    auto sample = output_test::make_sample(source.collector_name, "Fixture", source.job_id);
    sample->job.jobtype = JobType::Job;
    sample->job.profile_execution_id = source.execution_id;
    auto out = std::make_shared<OutputRecord>();
    out->sample = std::move(sample);
    out->channel = "profile";
    out->record_id = "fixture:17";
    out->accounted_bytes = estimate_output_bytes(payload);
    out->payload = std::move(payload);
    out->observed = ObservationWindow{begin, end};
    return out;
}

EnqueueCode submit(StreamWriter& writer, const Source& source, OutputPayload payload,
                   Clock::time_point begin, Clock::time_point end = {}) {
    if (end == Clock::time_point{}) end = Clock::now();
    auto out = record(source, std::move(payload), begin, end);
    const OutputChannel channel{"profile", kind_of(out->payload), true};
    return writer.try_enqueue(out, writer.subscription_ticket(*out->sample, channel));
}

void empty(StreamWriter& writer) {
    eventually([&] { return writer.output_status().at("subscriptions") == 0; }, "quota not recovered");
    const auto status = writer.output_status();
    check(status.at("data_fds") == 0 && status.at("pipe_bytes") == 0 && status.at("pending_bytes") == 0,
          "pipe/user budget or descriptors leaked");
}

void run(const std::string& dir) {
    const Source a{41, "run-a", "alpha"}, b{41, "run-a", "beta"}, c{42, "run-b", "alpha"};
    StreamWriter writer("trace", "StreamWriter", "", {dir, 4096, {}});
    const auto before = Clock::now();
    const auto first = writer.reserve(a, Format::Ndjson);
    check(first.error == Error::None, "reservation must create a real FIFO");
    const auto binary = writer.reserve(b, Format::Framed);
    const auto other = writer.reserve(c, Format::Ndjson);
    check(binary.error == Error::None && other.error == Error::None, "one FIFO per collector instance and job");
    check(writer.reserve(a, Format::Framed).error == Error::Busy, "format cannot bypass source lease");
    const auto pending = writer.reserve({41, "run-a", "gamma"}, Format::Ndjson);
    check(pending.error == Error::None, "fourth FIFO slot");
    check(writer.reserve({43, "run-c", "alpha"}, Format::Ndjson).error == Error::Quota,
          "pending lease did not count against node's four FIFO limit");
    writer.close_stream(pending.stream_id);
    eventually([&] { return !std::filesystem::exists(dir + "/" + pending.basename); }, "pending close left FIFO name");
    check(writer.activate(first.stream_id) == Error::ReaderNotReady, "pending retry before reader");
    auto fd = open_reader(dir, first.basename, first.device, first.inode);
    auto fd_binary = open_reader(dir, binary.basename, binary.device, binary.inode);
    auto fd_other = open_reader(dir, other.basename, other.device, other.inode);
    uint8_t byte;
    check(read(fd.value, &byte, 1) == 0, "pre-activation empty read is not an end frame");
    const auto deadline = Clock::now() + 5s;
    check(writer.activate(first.stream_id) == Error::None && writer.activate(binary.stream_id) == Error::None &&
              writer.activate(other.stream_id) == Error::None, "activate three leases");
    check(fcntl(fd_binary.value, F_GETPIPE_SZ) == 4096, "deterministic short-write capacity");
    check(!std::filesystem::exists(dir + "/" + first.basename), "active FIFO pathname was unlinked");
    const auto meta = read_frame(fd.value, first.stream_id, deadline);
    check(meta.meta.at("type") == "meta" && meta.meta.at("version") == 1 && meta.meta.at("JobID") == "41" &&
              meta.meta.at("execution_id") == "run-a" && meta.meta.at("collector_name") == "alpha" &&
              meta.meta.at("format") == "ndjson", "complete starting metadata");
    check(read_frame(fd_binary.value, binary.stream_id, deadline).meta.at("format") == "framed", "binary metadata");
    check(read_frame(fd_other.value, other.stream_id, deadline).meta.at("JobID") == "42", "other job metadata");

    const auto observed = Clock::now();
    const auto doc = Document{{{"n", 71}}};
    check(submit(writer, a, doc, before, before) == EnqueueCode::NotSubscribed, "late old event crossed watermark");
    check(submit(writer, a, doc, before, observed) == EnqueueCode::NotSubscribed, "delta straddled watermark");
    check(writer.activate(first.stream_id) == Error::None, "active activation is idempotent");
    check(submit(writer, a, doc, observed, observed) == EnqueueCode::Accepted, "duplicate activation moved watermark");

    std::vector<uint8_t> opaque(1024 * 1024);
    for (size_t i = 0; i < opaque.size(); ++i) opaque[i] = static_cast<uint8_t>(i * 31);
    check(submit(writer, b, Binary{opaque, "fixture-bytes"}, observed) == EnqueueCode::Accepted, "binary enqueue");
    // Don't read the 1 MiB stream yet. The others still make independent progress.
    check(submit(writer, c, Document{{{"n", 42}}}, observed) == EnqueueCode::Accepted, "other job still accepts");
    const auto body = read_frame(fd.value, first.stream_id, deadline, 256 * 1024);
    check(body.meta.at("sequence") == 1 && body.meta.at("payload_format") == "json" &&
              nlohmann::json::parse(body.body) == doc.value, "structured frame identity/payload");
    check(nlohmann::json::parse(read_frame(fd_other.value, other.stream_id, deadline).body).at("n") == 42,
          "blocked binary reader affected other job");
    const auto decoded = read_frame(fd_binary.value, binary.stream_id, deadline);
    check(decoded.body == opaque && decoded.meta.at("payload_format") == "fixture-bytes" &&
              decoded.meta.at("sequence") == 1, "bytes/NUL/newline and sequence survived short writes");
    const auto pressure = writer.output_status();
    check(pressure.at("short_writes").get<int>() > 0 && pressure.at("would_block").get<int>() > 0,
          "fixture must actually observe short write and EAGAIN");
    // The input fits the JSON DOM budget, but escaping expands past 256 KiB.
    check(submit(writer, c, Document{std::string(50000, '\x01')}, Clock::now()) == EnqueueCode::Accepted,
          "document under the input cap should reach bounded encoding");
    const auto gap = read_frame(fd_other.value, other.stream_id, deadline);
    const auto failed = read_frame(fd_other.value, other.stream_id, deadline);
    check(gap.meta.at("type") == "gap" && gap.meta.at("reason") == "payload_too_large" &&
              failed.meta.at("type") == "end" && failed.meta.at("ok") == false, "oversized encoding did not signal gap/end");

    check(submit(writer, b, Binary{std::vector<uint8_t>(256 * 1024, 0x3a), "fixture-bytes"}, Clock::now()) ==
              EnqueueCode::Accepted, "second binary frame");
    read_exact(fd_binary.value, &byte, 1, deadline); // die with a frame in progress
    fd_binary.reset();
    eventually([&] { return writer.output_status().at("subscriptions") == 1; }, "broken FIFO escaped reaping");
    writer.close_stream(first.stream_id);
    writer.close_stream(first.stream_id);
    const auto end = read_frame(fd.value, first.stream_id, deadline);
    check(end.meta.at("type") == "end" && end.meta.at("ok") == true, "close must supply one terminal frame");

    empty(writer);
    auto reconnect = writer.reserve(a, Format::Ndjson);
    check(reconnect.error == Error::None && reconnect.stream_id != first.stream_id, "fresh lease on reconnect");
    check(writer.output_status().at("data_fds") == 0, "pending must not open a writer FD");
    writer.shutdown();
    empty(writer);
    check(std::filesystem::is_empty(dir), "shutdown left a pending FIFO pathname");

    StreamWriter unavailable("strict", "StreamWriter", "", {dir, 500000, {}});
    auto strict = unavailable.reserve(b, Format::Framed);
    check(strict.error == Error::None, "capacity probe reservation");
    auto strict_reader = open_reader(dir, strict.basename, strict.device, strict.inode);
    check(unavailable.activate(strict.stream_id) == Error::Capacity, "did not reject missing exact capacity");
    empty(unavailable);

    // Exercise the factory default too. On restricted CI an actual failed
    // F_SETPIPE_SZ must refuse; on a capable host the request must be exact.
    StreamWriter production_capacity("default-capacity", "StreamWriter", "", {dir, 512 * 1024, {}});
    strict = production_capacity.reserve(b, Format::Framed);
    check(strict.error == Error::None, "production capacity probe reservation");
    auto production_reader = open_reader(dir, strict.basename, strict.device, strict.inode);
    const auto result = production_capacity.activate(strict.stream_id);
    const bool achieved = fcntl(production_reader.value, F_GETPIPE_SZ) == 512 * 1024;
    check(result == (achieved ? Error::None : Error::Capacity), "silent binary capacity fallback");
    std::cout << "v1 binary capacity: " << (achieved ? "512 KiB" : "profile_capacity_unavailable") << '\n';
    production_capacity.shutdown();
    empty(production_capacity);

    // A small payload can retain a large shared Job snapshot. It must not
    // escape the same 8 MiB queue limit just because its JSON body is tiny.
    StreamWriter metadata_bound("metadata-bound", "StreamWriter", "", {dir, 4096, {}});
    auto meta_heavy = metadata_bound.reserve(a, Format::Ndjson);
    check(meta_heavy.error == Error::None, "metadata budget fixture reservation");
    auto heavy_reader = open_reader(dir, meta_heavy.basename, meta_heavy.device, meta_heavy.inode);
    check(metadata_bound.activate(meta_heavy.stream_id) == Error::None, "metadata budget fixture activation");
    const auto heavy_time = Clock::now();
    auto heavy = std::make_shared<OutputRecord>(*record(a, doc, heavy_time, heavy_time));
    auto heavy_sample = std::make_shared<SampleMetadata>(*heavy->sample);
    heavy_sample->job.sub_attr = nlohmann::json{{"scheduler_fact", std::string(8 * 1024 * 1024, 'x')}};
    heavy->sample = heavy_sample;
    const auto ticket = metadata_bound.subscription_ticket(*heavy_sample, {"profile", OutputKind::Document, true});
    check(ticket && metadata_bound.try_enqueue(heavy, ticket) == EnqueueCode::StreamDropped,
          "shared Job snapshot escaped stream accounting");
    const auto heavy_deadline = Clock::now() + 5s;
    check(read_frame(heavy_reader.value, meta_heavy.stream_id, heavy_deadline).meta.at("type") == "meta",
          "metadata limit fixture preface");
    check(read_frame(heavy_reader.value, meta_heavy.stream_id, heavy_deadline).meta.at("reason") == "queue_full",
          "oversized shared Job was not a stream-only capacity failure");
    check(read_frame(heavy_reader.value, meta_heavy.stream_id, heavy_deadline).meta.at("ok") == false,
          "metadata limit fixture terminal frame");
    empty(metadata_bound);

    StreamWriter jitter("deadlines", "StreamWriter", "", {dir, 4096, {}});
    auto start_binary = [&](const Source& source) {
        const auto lease = jitter.reserve(source, Format::Framed);
        check(lease.error == Error::None, "deadline fixture reservation");
        auto fd = open_reader(dir, lease.basename, lease.device, lease.inode);
        check(jitter.activate(lease.stream_id) == Error::None, "deadline fixture activation");
        check(read_frame(fd.value, lease.stream_id, Clock::now() + 5s).meta.at("type") == "meta", "deadline preface");
        return std::make_pair(lease, std::move(fd));
    };
    auto [closed, drip] = start_binary(a);
    auto [stalled, idle] = start_binary(b);
    check(submit(jitter, a, Binary{opaque, "fixture-bytes"}, Clock::now()) == EnqueueCode::Accepted,
          "close deadline fixture needs a partial frame");
    check(submit(jitter, b, Binary{std::vector<uint8_t>(3800, 0x3a), "fixture-bytes"}, Clock::now()) == EnqueueCode::Accepted,
          "idle deadline fixture needs one complete write");
    const auto old_write = Clock::now();
    eventually([&] { return jitter.output_status().at("pending_records") == 1; }, "idle pipe did not receive complete frame");
    jitter.close_stream(closed.stream_id);
    std::this_thread::sleep_until(old_write + 1500ms);
    check(submit(jitter, b, Binary{opaque, "fixture-bytes"}, Clock::now()) == EnqueueCode::Accepted,
          "new queued frame after idle");
    std::this_thread::sleep_until(old_write + 3500ms);
    uint8_t page[4096];
    read_exact(drip.value, page, sizeof page, old_write + 5s);  // renew progress, not the close deadline
    std::this_thread::sleep_until(old_write + 5700ms);
    const auto reaping = jitter.output_status();
    check(reaping.at("subscriptions") == 1 && reaping.at("active") == 1,
          "closing lease was renewed by a short write, or idle time counted toward the active stall");
    size_t tail = 0;
    for (;;) {
        const auto got = ::read(drip.value, page, sizeof page);
        check(got >= 0, "closing write FD remained open past its deadline");
        if (!got) break;
        tail += static_cast<size_t>(got);
    }
    check(tail + sizeof page < opaque.size(), "partial interrupted frame must not look like a completed profile");
    empty(jitter);
}

} // namespace

int main(int argc, char** argv) {
    try {
        check(argc == 2, "expected temporary directory");
        run(argv[1]);
        std::cout << "PASS stream FIFO: sources, frames, watermark, short writes, reader loss, shutdown, strict capacity\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL stream FIFO: " << e.what() << '\n';
        return 1;
    }
}
