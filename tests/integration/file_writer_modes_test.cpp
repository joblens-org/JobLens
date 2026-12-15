#include "common/local_rpc.hpp"
#include "core/writer_manager.hpp"
#include "writer/file_writer.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <condition_variable>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
namespace fs = std::filesystem;

void check(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

std::string read_file(const fs::path& path) {
    std::ifstream input(path);
    check(input.is_open(), "cannot read " + path.string());
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

OutputRecordPtr record(const std::string& collector, int id, const std::string& text) {
    auto sample = std::make_shared<SampleMetadata>();
    sample->sample_id = "file-mode";
    sample->collector_name = collector;
    sample->sampled_at = std::chrono::system_clock::now();
    auto value = std::make_shared<OutputRecord>();
    value->sample = sample;
    value->channel = "text";
    value->sequence = static_cast<uint64_t>(id);
    value->record_id = "file-mode:" + std::to_string(id);
    value->payload = Text{text};
    value->accounted_bytes = estimate_output_bytes(value->payload);
    return value;
}

class ControlledFileWriter : public FileWriter {
public:
    using FileWriter::FileWriter;
    using FileWriter::flush_impl;
};

struct FlushBarrier {
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false;
    bool released = false;
};

// Only the scheduling seam is instrumented. Every delivered batch goes through
// FileWriter's production flush_impl and real file sink.
class BarrierFileWriter : public FileWriter {
public:
    explicit BarrierFileWriter(FlushBarrier& barrier)
        : FileWriter("drain", "FileWriter", "drain"), barrier_(barrier) {}
    ~BarrierFileWriter() override { shutdown(); }

protected:
    bool flush_impl(const std::vector<OutputRecordPtr>& batch) override {
        {
            std::unique_lock lock(barrier_.mutex);
            if (!barrier_.entered) {
                barrier_.entered = true;
                barrier_.cv.notify_all();
                barrier_.cv.wait(lock, [&] { return barrier_.released; });
            }
        }
        // Test-only negative controls model an incorrectly dropped/replayed
        // queued batch without changing production objects.
        const char* mutation = std::getenv("JOBLENS_M4_WRITER_MUTATION");
        if (mutation && std::string(mutation) == "drop" && batch.size() > 1) return true;
        if (mutation && std::string(mutation) == "duplicate" && batch.size() > 1)
            return FileWriter::flush_impl(batch) && FileWriter::flush_impl(batch);
        return FileWriter::flush_impl(batch);
    }
private:
    FlushBarrier& barrier_;
};

struct ReleaseBarrierOnExit {
    FlushBarrier& barrier;
    ~ReleaseBarrierOnExit() {
        {
            std::lock_guard lock(barrier.mutex);
            barrier.released = true;
        }
        barrier.cv.notify_all();
    }
};

void shutdown_drains_pending_file_records(const fs::path& dir) {
    auto cfg = Config::instance().getRawNode("drain");
    const auto path = dir / "drain";
    cfg["path"] = path.string();
    FlushBarrier barrier;
    BarrierFileWriter writer(barrier);
    ReleaseBarrierOnExit release_on_error{barrier};
    check(writer.try_enqueue(record("drain", 0, "0\n")) == EnqueueCode::Accepted, "first enqueue");
    {
        std::unique_lock lock(barrier.mutex);
        const bool entered = barrier.cv.wait_for(lock, std::chrono::seconds(5), [&] { return barrier.entered; });
        if (!entered) {
            barrier.released = true;
            barrier.cv.notify_all();
            throw std::runtime_error("production FileWriter flush did not enter barrier");
        }
    }
    std::string expected = "0\n";
    for (int i = 1; i <= 500; ++i) {
        const auto line = std::to_string(i) + "\n";
        check(writer.try_enqueue(record("drain", i, line)) == EnqueueCode::Accepted, "pending enqueue");
        expected += line;
    }
    // Must run before the async future: on any failure this guard releases
    // the flush worker before the future's destructor waits for shutdown.
    auto stopping = std::async(std::launch::async, [&] { writer.shutdown(); });
    ReleaseBarrierOnExit release_while_joining{barrier};
    // Closing state and pending count are facts from BaseWriter, not a sleep.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (writer.output_status().at("status") != "closing" && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    const auto status = writer.output_status();
    const bool closing_with_pending = status.at("status") == "closing" && status.at("pending_records") == 501;
    std::ifstream before(path);
    const bool empty_before_release = before.is_open() && before.peek() == std::ifstream::traits_type::eof();
    {
        std::lock_guard lock(barrier.mutex);
        barrier.released = true;
    }
    barrier.cv.notify_all();
    stopping.get();
    check(closing_with_pending, "shutdown did not start with 501 accepted records pending");
    check(empty_before_release, "barrier allowed records to reach disk before shutdown");
    check(read_file(path) == expected, "shutdown lost, duplicated or reordered accepted file records");
    const auto final = writer.output_status();
    check(final.at("accepted") == 501 && final.at("pending_records") == 0 &&
          final.at("released_records") == 501 && final.at("flush_errors") == 0, "final drain status");
}

void routing_and_shared_append(const fs::path& dir) {
    const auto shared = (dir / "shared").string();
    const auto fallback = (dir / "fallback").string();
    auto cfg = Config::instance().getRawNode("routing");
    cfg["path"] = fallback;
    cfg["outputs"] = YAML::Load("- {collector_name: a, file_path: " + shared + "}\n"
                               "- {collector_name: b, file_path: " + shared + "}\n");
    ControlledFileWriter a("a", "FileWriter", "routing");
    ControlledFileWriter b("b", "FileWriter", "routing");
    check(a.flush_impl({record("a", 1, "a1\n"), record("unknown", 2, "fallback\n")}), "routing batch");
    check(b.flush_impl({record("b", 3, "b1\n")}), "shared append batch");
    check(a.flush_impl({record("a", 4, "a2\n")}), "second shared append batch");
    a.shutdown();
    b.shutdown();
    check(read_file(shared) == "a1\nb1\na2\n", "shared path lost or reordered records");
    check(read_file(fallback) == "fallback\n", "unmatched collector did not use default path");
}

void atomic_overwrite(const fs::path& dir) {
    const auto path = dir / "overwrite";
    Config::instance().getRawNode("overwrite")["path"] = path.string();
    Config::instance().getRawNode("overwrite")["write_mode"] = "overwrite";
    ControlledFileWriter writer("overwrite", "FileWriter", "overwrite");
    check(writer.flush_impl({record("x", 1, "first\n")}), "first overwrite");
    const int old = open(path.c_str(), O_RDONLY);
    check(old >= 0, "open old inode");
    const bool success = writer.flush_impl({record("x", 2, "second\n")});
    char bytes[64]{};
    const auto count = read(old, bytes, sizeof(bytes));
    close(old);
    check(success, "second overwrite");
    check(count == 6 && std::string(bytes, count) == "first\n", "overwrite modified old inode");
    check(read_file(path) == "second\n", "overwrite did not replace exact target bytes");
    writer.shutdown();
    for (const auto& entry : fs::directory_iterator(dir))
        check(entry.path().filename().string().find("overwrite.tmp.") == std::string::npos,
              "overwrite left a temporary file");
}

void rotations_are_numbered_batches(const fs::path& dir) {
    for (const auto& name : {"rotate_a", "rotate_b"}) {
        auto cfg = Config::instance().getRawNode(name);
        cfg["path"] = (dir / name).string();
        cfg["enable_rotation"] = true;
        cfg["max_file_size_bytes"] = 8;
        cfg["max_files"] = 2;
    }
    ControlledFileWriter a("rotate-a", "FileWriter", "rotate_a");
    ControlledFileWriter b("rotate-b", "FileWriter", "rotate_b");
    // Both writers are initialized before four distinct, exact-sized batches.
    for (int i = 0; i != 4; ++i) {
        check(a.flush_impl({record("a", i, "A" + std::to_string(i) + "AAAAA\n")}), "rotate a");
        check(b.flush_impl({record("b", i, "B" + std::to_string(i) + "BBBBB\n")}), "rotate b");
    }
    a.shutdown();
    b.shutdown();
    for (const auto& pair : std::vector<std::pair<std::string, std::string>>{{"rotate_a", "A"}, {"rotate_b", "B"}}) {
        const auto path = (dir / pair.first).string();
        const auto suffix = pair.second == "A" ? "AAAAA\n" : "BBBBB\n";
        check(read_file(path) == pair.second + "3" + suffix, "active batch wrong");
        check(read_file(path + ".1") == pair.second + "2" + suffix, "newest backup wrong");
        check(read_file(path + ".2") == pair.second + "1" + suffix, "oldest retained backup wrong");
        check(!fs::exists(path + ".3"), "oldest batch was not removed");
    }
}

void invalid_writer_does_not_stop_good_writer(const fs::path& dir) {
    auto& cfg = Config::instance();
    const auto good = (dir / "manager-good").string();
    cfg.getRawNode("manager_good")["path"] = good;
    cfg.getRawNode("bad_mode")["path"] = (dir / "bad-mode").string();
    cfg.getRawNode("bad_mode")["write_mode"] = "banana";
    cfg.getRawNode("bad_rotation")["path"] = (dir / "bad-rotation").string();
    cfg.getRawNode("bad_rotation")["write_mode"] = "overwrite";
    cfg.getRawNode("bad_rotation")["enable_rotation"] = true;
    cfg.getRawNode("bad_duplicate")["path"] = (dir / "bad-duplicate").string();
    cfg.getRawNode("bad_duplicate")["outputs"] = YAML::Load(
        "- {collector_name: same, file_path: " + (dir / "one").string() + "}\n"
        "- {collector_name: same, file_path: " + (dir / "two").string() + "}\n");
    cfg.getRawNode("bad_overwrite")["path"] = (dir / "bad-overwrite").string();
    cfg.getRawNode("bad_overwrite")["write_mode"] = "overwrite";
    cfg.getRawNode("bad_overwrite")["outputs"] = YAML::Load(
        "- {collector_name: a, file_path: " + (dir / "same").string() + "}\n"
        "- {collector_name: b, file_path: " + (dir / "same").string() + "}\n");
    auto writers = cfg.getRawNode("writers_config");
    writers["enable_writer_perf"] = false;
    writers["writers"] = YAML::Load(
        "- {name: bad1, type: FileWriter, config: bad_mode}\n"
        "- {name: bad2, type: FileWriter, config: bad_rotation}\n"
        "- {name: bad3, type: FileWriter, config: bad_duplicate}\n"
        "- {name: bad4, type: FileWriter, config: bad_overwrite}\n"
        "- {name: good, type: FileWriter, config: manager_good}\n");
    auto& manager = WriterManager::instance();
    manager.initialize();
    check(manager.names() == std::vector<std::string>{"good"}, "invalid writer registered or good writer absent");
    auto* writer = manager.find("good");
    check(writer != nullptr, "good writer missing");
    std::string expected;
    for (int i = 0; i < 500; ++i) {
        const auto line = std::to_string(i) + "\n";
        check(writer->try_enqueue(record("good", i, line)) == EnqueueCode::Accepted, "enqueue rejected");
        expected += line;
    }
    check(writer->output_status().at("accepted") == 500, "accepted count differs");
    manager.shutdown();
    check(read_file(good) == expected, "shutdown lost, duplicated or reordered accepted records");
}
} // namespace

int main(int argc, char** argv) {
    if (argc != 2) return 2;
    char pattern[] = "/tmp/joblens-file-modes-XXXXXX";
    char* name = mkdtemp(pattern);
    if (!name) return 2;
    const fs::path dir(name);
    int result = 0;
    try {
        spdlog::set_level(spdlog::level::off);
        {
            std::ofstream config(dir / "config.yaml");
            config << "writers_config:\n  buffer_capacity: 1024\n"
                      "collectors_config: {enable_collector_perf: false}\n"
                      "routing: {}\noverwrite: {}\nrotate_a: {}\nrotate_b: {}\n"
                      "manager_good: {}\ndrain: {}\nbad_mode: {}\nbad_rotation: {}\n"
                      "bad_duplicate: {}\nbad_overwrite: {}\n";
        }
        Config::instance((dir / "config.yaml").string());
        RPCServer::instance((dir / "rpc.sock").string());
        routing_and_shared_append(dir);
        std::cout << "PASS routing, fallback and shared append\n";
        atomic_overwrite(dir);
        std::cout << "PASS atomic overwrite\n";
        rotations_are_numbered_batches(dir);
        std::cout << "PASS exact numbered rotation\n";
        shutdown_drains_pending_file_records(dir);
        std::cout << "PASS FileWriter shutdown barrier and exact sequence\n";
        invalid_writer_does_not_stop_good_writer(dir);
        std::cout << "PASS invalid writers and full shutdown drain\n";
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        result = 1;
    }
    fs::remove_all(dir);
    return result;
}
