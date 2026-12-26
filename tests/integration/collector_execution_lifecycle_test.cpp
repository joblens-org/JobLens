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
#include "common/config.hpp"
#include "common/local_rpc.hpp"
#include "core/collector_execution_context.hpp"
#include "core/collector_registry.hpp"
#include "core/collector_scheduler.hpp"
#include "core/job_registry.hpp"
#include "job_fixture.h"
#include "collection_runtime_fixture.hpp"
#include "core/writer_manager.hpp"
#include "writer/base_writer.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <fstream>
#include <leveldb/db.h>
#include <iostream>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace std::chrono_literals;

namespace {

void check(bool condition, const std::string& message)
{
    if (!condition) throw std::runtime_error(message);
}

template <typename Predicate>
void eventually(Predicate predicate, const std::string& message,
                std::chrono::milliseconds timeout = 5s)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!predicate()) {
        if (std::chrono::steady_clock::now() >= deadline)
            throw std::runtime_error("timeout: " + message);
        std::this_thread::sleep_for(5ms);
    }
}

class CaptureWriter : public BaseWriter {
public:
    CaptureWriter(std::string name, std::string type, std::string config)
        : BaseWriter(std::move(name), std::move(type), std::move(config)) {}
    ~CaptureWriter() override { shutdown(); }
    bool accepts(OutputKind kind) const override { return kind == OutputKind::Text; }

protected:
    bool flush_impl(const std::vector<OutputRecordPtr>& batch) override
    {
        std::unique_lock lock(store().mutex);
        for (const auto& record : batch) {
            if (store().block_manual && record->sample->collector_name == "manual_event") {
                store().manual_flush_entered = true;
                store().cv.notify_all();
                store().cv.wait(lock, [] { return !store().block_manual; });
                break;
            }
        }
        for (const auto& record : batch) store().records.push_back(record);
        store().cv.notify_all();
        return true;
    }

public:
    struct Store {
        std::mutex mutex;
        std::condition_variable cv;
        std::vector<OutputRecordPtr> records;
        bool block_manual = false;
        bool manual_flush_entered = false;
    };
    static Store& store()
    {
        static Store value;
        return value;
    }
    static std::vector<OutputRecordPtr> wait_for(const std::string& collector, size_t count)
    {
        std::unique_lock lock(store().mutex);
        const bool ok = store().cv.wait_for(lock, 5s, [&] {
            size_t matched = 0;
            for (const auto& record : store().records)
                if (record->sample->collector_name == collector) ++matched;
            return matched >= count;
        });
        check(ok, "collector " + collector + " did not deliver " + std::to_string(count) + " record(s)");
        std::vector<OutputRecordPtr> result;
        for (const auto& record : store().records)
            if (record->sample->collector_name == collector) result.push_back(record);
        return result;
    }
    static size_t count(const std::string& collector)
    {
        std::lock_guard lock(store().mutex);
        size_t matched = 0;
        for (const auto& record : store().records)
            if (record->sample->collector_name == collector) ++matched;
        return matched;
    }
};

struct ReleaseManualFlush {
    ~ReleaseManualFlush()
    {
        std::lock_guard lock(CaptureWriter::store().mutex);
        CaptureWriter::store().block_manual = false;
        CaptureWriter::store().cv.notify_all();
    }
};

struct FakePeriodicJob : IPeriodicJobCollector {
    static inline std::atomic<int> calls{0};
    bool init(const nlohmann::json&, CollectorInitContext&) override { return true; }
    void deinit() noexcept override {}
    CollectOutcome collect(const Job&, OutputContext& output) override
    {
        ++calls;
        (void)output.emit("text", Text{"periodic-job\n"});
        return {};
    }
    std::vector<OutputChannel> output_channels() const override
    {
        return {{"text", OutputKind::Text}};
    }
};

struct FakePeriodicSystem : IPeriodicSystemCollector {
    static inline std::atomic<int> calls{0};
    bool init(const nlohmann::json&, CollectorInitContext&) override { return true; }
    void deinit() noexcept override {}
    CollectOutcome collect(OutputContext& output) override
    {
        ++calls;
        (void)output.emit("text", Text{"periodic-system\n"});
        return {};
    }
    std::vector<OutputChannel> output_channels() const override
    {
        return {{"text", OutputKind::Text}};
    }
};

struct FakeJobEvent : IEventJobCollector {
    static inline std::atomic<int> ready_calls{0};
    static inline std::atomic<int> added{0};
    static inline std::atomic<int> removed{0};
    static inline std::atomic<int> unknown{0};
    static inline std::atomic<int> writer_fd{-1};
    static inline std::atomic<int> reader_fd{-1};
    // Target of byte '3', so a test can drive an event for a job id allocated at
    // runtime by the registry.
    static inline std::atomic<uint64_t> extra_job_id{0};

    bool init(const nlohmann::json&, CollectorInitContext& context) override
    {
        int sockets[2] = {-1, -1};
        if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets) != 0) return false;
        reader_ = sockets[0];
        writer_ = sockets[1];
        const int flags = fcntl(reader_, F_GETFL, 0);
        if (fcntl(reader_, F_SETFL, flags | O_NONBLOCK) != 0) return false;
        registrar_ = &context.sources();
        auto registration = context.sources().watch_fd(reader_, Interest::Readable);
        if (!registration) return false;
        registration_ = std::move(*registration);
        handle_ = registration_->handle();
        reader_fd = reader_;
        writer_fd = writer_;
        return true;
    }

    void deinit() noexcept override
    {
        registration_.reset();
        if (reader_ >= 0) close(reader_);
        if (writer_ >= 0) close(writer_);
        reader_ = writer_ = -1;
        reader_fd = -1;
        writer_fd = -1;
    }

    void on_job_added(const Job&) override { ++added; }
    void on_job_removed(const Job&) override { ++removed; }

    DrainOutcome on_ready(const ReadySources&, const WorkBudget&, JobEventContext& context) override
    {
        ++ready_calls;
        size_t consumed = 0;
        char buffer[64];
        for (;;) {
            const ssize_t size = recv(reader_, buffer, sizeof(buffer), 0);
            if (size <= 0) break;
            for (ssize_t index = 0; index < size; ++index) {
                uint64_t job_id = 0;
                if (buffer[index] == '1') job_id = 101;
                else if (buffer[index] == '2') job_id = 202;
                else if (buffer[index] == '3') job_id = extra_job_id.load();
                else if (buffer[index] == 'x') job_id = 999;
                else continue;
                ++consumed;
                auto session = context.open_session(job_id, 1);
                if (!session) {
                    ++unknown;
                    continue;
                }
                (void)session->context().emit("text", Text{std::to_string(job_id) + "\n"});
            }
        }
        if (registrar_ && registration_) registrar_->rearm(handle_);
        return {CollectOutcome{}, consumed, false};
    }

    std::vector<OutputChannel> output_channels() const override
    {
        return {{"text", OutputKind::Text}};
    }

private:
    int reader_ = -1;
    int writer_ = -1;
    SourceRegistrar* registrar_ = nullptr;
    std::optional<SourceRegistration> registration_;
    SourceHandle handle_{};
};

struct FakeSystemEvent : IEventSystemCollector {
    static inline std::atomic<int> ready_calls{0};
    static inline std::atomic<int> writer_fd{-1};
    static inline std::atomic<uint64_t> last_job_id{1};

    bool init(const nlohmann::json&, CollectorInitContext& context) override
    {
        int sockets[2] = {-1, -1};
        if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets) != 0) return false;
        reader_ = sockets[0];
        writer_ = sockets[1];
        const int flags = fcntl(reader_, F_GETFL, 0);
        if (fcntl(reader_, F_SETFL, flags | O_NONBLOCK) != 0) return false;
        registrar_ = &context.sources();
        auto registration = context.sources().watch_fd(reader_, Interest::Readable);
        if (!registration) return false;
        registration_ = std::move(*registration);
        handle_ = registration_->handle();
        writer_fd = writer_;
        return true;
    }

    void deinit() noexcept override
    {
        registration_.reset();
        if (reader_ >= 0) close(reader_);
        if (writer_ >= 0) close(writer_);
        reader_ = writer_ = -1;
        writer_fd = -1;
    }

    DrainOutcome on_ready(const ReadySources&, const WorkBudget&, SystemEventContext& context) override
    {
        ++ready_calls;
        size_t consumed = 0;
        char buffer[64];
        for (;;) {
            const ssize_t size = recv(reader_, buffer, sizeof(buffer), 0);
            if (size <= 0) break;
            for (ssize_t index = 0; index < size; ++index) {
                ++consumed;
                auto session = context.open_session();
                last_job_id = session.context().sample().job.JobID;
                (void)session.context().emit("text", Text{"system-event\n"});
            }
        }
        if (registrar_ && registration_) registrar_->rearm(handle_);
        return {CollectOutcome{}, consumed, false};
    }

    std::vector<OutputChannel> output_channels() const override
    {
        return {{"text", OutputKind::Text}};
    }

private:
    int reader_ = -1;
    int writer_ = -1;
    SourceRegistrar* registrar_ = nullptr;
    std::optional<SourceRegistration> registration_;
    SourceHandle handle_{};
};

// A separate source tests stop without injecting a stale session: a second
// attached Job supplies a positive control after the first Job has stopped.
struct ManualEvent : IEventJobCollector {
    static inline std::atomic<int> writer_fd{-1};
    static inline std::atomic<uint64_t> target{0};
    static inline std::atomic<uint64_t> survivor{0};
    static inline std::atomic<int> consumed{0};
    static inline std::atomic<int> target_added{0};
    static inline std::atomic<int> target_removed{0};
    static inline std::atomic<int> survivor_added{0};
    static inline std::atomic<uint64_t> target_generation{0};
    static inline std::atomic<uint64_t> survivor_generation{0};

    bool init(const nlohmann::json&, CollectorInitContext& context) override
    {
        int sockets[2] = {-1, -1};
        if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets) != 0) return false;
        reader_ = sockets[0];
        writer_ = sockets[1];
        if (fcntl(reader_, F_SETFL, fcntl(reader_, F_GETFL, 0) | O_NONBLOCK) != 0) return false;
        registrar_ = &context.sources();
        auto registration = registrar_->watch_fd(reader_, Interest::Readable);
        if (!registration) return false;
        registration_ = std::move(*registration);
        handle_ = registration_->handle();
        writer_fd = writer_;
        return true;
    }
    void deinit() noexcept override
    {
        registration_.reset();
        if (reader_ >= 0) close(reader_);
        if (writer_ >= 0) close(writer_);
        writer_fd = -1;
        reader_ = writer_ = -1;
    }
    void on_job_added(const Job& job) override
    {
        if (job.JobID == target.load()) {
            ++target_generation;
            ++target_added;
        } else if (job.JobID == survivor.load()) {
            ++survivor_generation;
            ++survivor_added;
        }
    }
    void on_job_removed(const Job& job) override
    {
        if (job.JobID == target.load()) ++target_removed;
    }
    DrainOutcome on_ready(const ReadySources&, const WorkBudget&, JobEventContext& context) override
    {
        size_t processed = 0;
        char value;
        while (recv(reader_, &value, 1, 0) == 1) {
            const bool other = value == 'b';
            auto session = context.open_session(other ? survivor.load() : target.load(),
                                                other ? survivor_generation.load() : target_generation.load());
            if (session) (void)session->context().emit("text", Text{std::string("manual:") + value});
            ++processed;
            ++consumed;
        }
        if (registrar_ && registration_) registrar_->rearm(handle_);
        return {CollectOutcome{}, processed, false};
    }
    std::vector<OutputChannel> output_channels() const override
    {
        return {{"text", OutputKind::Text}};
    }
private:
    int reader_ = -1;
    int writer_ = -1;
    SourceRegistrar* registrar_ = nullptr;
    std::optional<SourceRegistration> registration_;
    SourceHandle handle_{};
};

AUTO_REGISTER_JOB_COLLECTOR(FakePeriodicJob, "fake periodic Job");
AUTO_REGISTER_SYSTEM_COLLECTOR(FakePeriodicSystem, "fake periodic System");
AUTO_REGISTER_JOB_EVENT_COLLECTOR(FakeJobEvent, "fake Job event");
AUTO_REGISTER_SYSTEM_EVENT_COLLECTOR(FakeSystemEvent, "fake System event");
AUTO_REGISTER_JOB_EVENT_COLLECTOR(ManualEvent, "controlled manual Job event");

Job make_job(uint64_t id, std::vector<std::string> collectors)
{
    Job job;
    job.JobID = id;
    job.JobNativeID = std::to_string(id);
    job.jobtype = JobType::Job;
    job.subtype = JobSubType::Common;
    set_pids(job, {getpid()});
    job.CollectorNames = std::move(collectors);
    CommonJobAttr attr;
    attr.auto_update_child = false;
    job.sub_attr = attr;
    return job;
}

void send_byte(int fd, char value)
{
    check(fd >= 0, "source writer is not initialized");
    check(send(fd, &value, 1, MSG_NOSIGNAL) == 1, "send source byte");
}

nlohmann::json collector_status(CollectorScheduler& scheduler, const std::string& name)
{
    const auto status = scheduler.snapshot();
    for (const auto& collector : status.at("collectors"))
        if (collector.at("name") == name) return collector;
    throw std::runtime_error("missing collector status: " + name);
}

void run(const std::string& base)
{
    const std::string socket_path = base + ".sock";
    {
        std::ofstream config(base + ".yaml");
        config << "lens_config:\n  max_collector_threads: 2\n"
                  "collectors_config:\n"
                  "  enable_collector_perf: false\n"
                  "  default_freq: 20\n"
                  "  default_use_writers: []\n"
                  "  collectors:\n"
                  "    - {name: job_event, type: FakeJobEvent, config: job_event_cfg}\n"
                  "    - {name: manual_event, type: ManualEvent, config: manual_event_cfg}\n"
                  "    - {name: sys_event, type: FakeSystemEvent, config: sys_event_cfg}\n"
                  "    - {name: job_periodic, type: FakePeriodicJob, config: job_periodic_cfg}\n"
                  "    - {name: sys_periodic, type: FakePeriodicSystem, config: sys_periodic_cfg}\n"
                  "writers_config:\n"
                  "  buffer_capacity: 256\n"
                  "  max_pending_records: 4096\n"
                  "  max_pending_bytes: 67108864\n"
                  "  max_record_bytes: 8388608\n"
                  "  writers:\n"
                  "    - {name: w, type: CaptureWriter, config: cap}\n"
                  "cap: {}\n"
                  "job_event_cfg:\n  outputs: {text: [w]}\n"
                  "manual_event_cfg:\n  outputs: {text: [w]}\n"
                  "sys_event_cfg:\n  auto_start: true\n  outputs: {text: [w]}\n"
                  "job_periodic_cfg:\n  freq: 50\n  outputs: {text: [w]}\n"
                  "sys_periodic_cfg:\n  freq: 20\n  auto_start: true\n  outputs: {text: [w]}\n"
                  "job_registry_config:\n  job_db_path: " << base << ".db\n";
    }

    auto& server = RPCServer::instance(socket_path);
    (void)server;
    Config::instance(base + ".yaml");
    // This suite exercises collector execution, not kernel ownership, and the
    // test environment has no BPF privileges. Use the documented test seam so
    // an unavailable kernel attribution does not block removal/archive.
    JobRegistry::instance().setKernelCleanupForTest(
        [](uint64_t, const Job&, std::string&) { return true; });
    WriterManager::instance().registerWriter<CaptureWriter>("CaptureWriter");

    // Hold the worker before its snapshot, not inside a collector hook:
    // hooks run under the same scheduler lock that actual() must acquire.
    struct RecordSource final : IJobRecordSource {
        mutable std::mutex snapshot;
        bool runtimeRecords(std::vector<JobRecord>& out) const override {
            std::lock_guard lock(snapshot);
            return JobRegistry::instance().runtimeRecords(out);
        }
        bool runtimeRecord(uint64_t id, std::optional<JobRecord>& out) const override {
            return JobRegistry::instance().runtimeRecord(id, out);
        }
    };
    static RecordSource source;
    auto& scheduler = CollectorScheduler::instance();
    // Composition: the runtime pulls desired state from the registry and
    // reports drain completion back to it. There is no implicit registration.
    JobRegistry& registry = JobRegistry::instance();
    scheduler.attach(&source, &registry);
    registry.setCollectionRuntime(&scheduler);
    scheduler.start();

    // System periodic runs with zero Jobs and System event uses Job 0.
    eventually([] { return FakePeriodicSystem::calls.load() > 0; },
               "System periodic collector did not run with zero Jobs");
    eventually([] { return FakeSystemEvent::writer_fd.load() >= 0; },
               "System event source was not initialized");
    send_byte(FakeSystemEvent::writer_fd.load(), 's');
    const auto system_event = CaptureWriter::wait_for("sys_event", 1);
    check(system_event[0]->sample->job.JobID == 0, "System event did not use Job 0 envelope");
    check(FakeSystemEvent::last_job_id.load() == 0, "System event sample used a real Job");
    check(FakeSystemEvent::ready_calls.load() >= 1, "System event handler did not run");

    const auto job_one = make_job(101, {"job_event", "job_periodic"});
    check(JobRegistry::instance().addJob(job_one), "add Job 101");
    eventually([] { return FakeJobEvent::writer_fd.load() >= 0; },
               "Job event source was not initialized on first binding");
    eventually([] { return FakePeriodicJob::calls.load() > 0; },
               "Job periodic collector did not start on first binding");

    send_byte(FakeJobEvent::writer_fd.load(), '1');
    const auto first = CaptureWriter::wait_for("job_event", 1);
    check(first[0]->sample->job.JobID == 101, "Job event used the wrong Job snapshot");
    check(FakeJobEvent::added.load() >= 1, "on_job_added did not run");

    const auto job_two = make_job(202, {"job_event", "job_periodic"});
    check(JobRegistry::instance().addJob(job_two), "add Job 202");
    // addJob returns once the record is published; the runtime applies the
    // attachment on its own worker. Sending the event before that binding
    // lands would race the snapshot the event context resolves from.
    eventually(
        [&] { return !JobRegistry::instance().actualCollection(202).collectors.empty(); },
        "Job 202 binding was not applied before the event");
    send_byte(FakeJobEvent::writer_fd.load(), '2');
    const auto two = CaptureWriter::wait_for("job_event", 2);
    check(two[1]->sample->job.JobID == 202, "second Job event attribution");

    // One Job ends; the other continues through the same source/lane.
    JobRegistry::instance().removeJob(101);
    eventually([&] { return JobRegistry::instance().closingJobCount() == 0; },
               "closing Job was not acknowledged by all collectors");
    eventually([&] { return FakeJobEvent::removed.load() >= 1; },
               "on_job_removed did not run for the closing Job");
    send_byte(FakeJobEvent::writer_fd.load(), '2');
    const auto after_close = CaptureWriter::wait_for("job_event", 3);
    check(after_close[2]->sample->job.JobID == 202, "surviving Job event attribution");

    const auto event_status = collector_status(scheduler, "job_event");
    check(event_status.at("scope") == "job", "job_event scope status");
    check(event_status.at("trigger") == "event", "job_event trigger status");
    check(event_status.at("output_policy") == "stream", "job_event output policy status");
    check(collector_status(scheduler, "sys_periodic").at("scope") == "system",
          "System periodic scope status");
    check(event_status.at("operations").contains("event_drain"),
          "event drain observation missing");
    check(scheduler.snapshot().at("scheduler").at("scheduling_semantics_version") == 2,
          "scheduling semantics version missing");

    JobRegistry::instance().removeJob(202);
    eventually([&] { return JobRegistry::instance().closingJobCount() == 0; },
               "last Job was not acknowledged");

    // Removing the last real Job must not stop System collectors.
    const int system_before = FakePeriodicSystem::calls.load();
    eventually([&] { return FakePeriodicSystem::calls.load() > system_before; },
               "System periodic stopped after the last Job was removed");
    send_byte(FakeSystemEvent::writer_fd.load(), 's');
    const auto system_after = CaptureWriter::wait_for("sys_event", 2);
    check(system_after[1]->sample->job.JobID == 0,
          "System event lost its Job 0 envelope after Job removal");

    // ---------------------------------------------------------------------
    // Collection intent reaches the lanes.
    //
    // An inventoried-but-unbound instance must create no collector work; a
    // committed binding must attach the lane and report itself as applied; a
    // persistent stop must detach it; removal must still acknowledge.
    // ---------------------------------------------------------------------
    JobRegistry::instance().setCollectorValidator([](const std::string& name) {
        return name == "job_event" || name == "job_periodic";
    });

    const auto upsert = [](const std::string& native) {
        NativeSelector selector;
        selector.adapter = "condor";
        selector.clusterName = "htcondor01";
        selector.job_native_id = native;
        ProcessIdentity manager;
        manager.boot_id = "test-boot";
        manager.pid = getpid();
        manager.start_ticks = 1;
        Job job = discovered_job(selector, manager,
                                 {ProcessIdentity{getpid(), 1, "test-boot"}}, true);
        job.subtype = JobSubType::Condor;
        CondorJobAttr attr;
        attr.auto_update_child = false;
        attr.starter_pid = getpid();
        job.sub_attr = attr;
        return JobRegistry::instance().upsertObservedJob(job);
    };

    const auto bound = upsert("700.0");
    check(bound.ok && bound.disposition == UpsertDisposition::Created,
          "job upsert must create the instance");
    check(collector_status(scheduler, "job_event").at("job_count").get<size_t>() == 0,
          "an unbound job instance must not attach a collector lane");
    const int added_before_bind = FakeJobEvent::added.load();

    CollectionRequest bind;
    bind.targets = {bound.job_id};
    bind.collectors = std::vector<std::string>{"job_event"};
    // setCollectors wakes the worker before reading actual state. Observe
    // the accepted-but-not-yet-applied case deterministically.
    std::unique_lock hold_snapshot(source.snapshot);
    const auto bound_outcome = JobRegistry::instance().setCollectors(bind);
    check(bound_outcome.ok, "set must be accepted: " + bound_outcome.message);
    const auto& target = bound_outcome.targets.front();
    check(target.revision > 0, "the accepted revision must be committed");
    check(!target.actual.tracked,
          "a command must not claim an attachment before the runtime converges");
    hold_snapshot.unlock();
    eventually([&] {
        return FakeJobEvent::added.load() > added_before_bind &&
               collector_status(scheduler, "job_event").at("job_count").get<size_t>() == 1;
    }, "on_job_added must run when the runtime attaches the lane");
    const auto attached = JobRegistry::instance().actualCollection(bound.job_id);
    check(attached.tracked &&
              attached.collectors == std::vector<std::string>{"job_event"},
          "actual collectors must name the attached lane");
    const auto attached_record = JobRegistry::instance().jobRecord(bound.job_id);
    check(attached_record.has_value() &&
              attached.last_revision == attached_record->revision,
          "the actual state must name the record revision it converged to");

    // The bound instance produces events through the existing source.
    FakeJobEvent::extra_job_id.store(bound.job_id);
    const size_t bound_events_before = CaptureWriter::count("job_event");
    send_byte(FakeJobEvent::writer_fd.load(), '3');
    const auto bound_events = CaptureWriter::wait_for("job_event", bound_events_before + 1);
    check(bound_events.back()->sample->job.JobID == bound.job_id,
          "bound job instance output used the wrong Job snapshot");

    // A persistent stop detaches the lane but keeps the job record.
    const int removed_before_stop = FakeJobEvent::removed.load();
    CollectionRequest stop;
    stop.targets = {bound.job_id};
    stop.collectors = std::vector<std::string>{};
    const auto stopped = JobRegistry::instance().setCollectors(stop);
    check(stopped.ok, "stop must be accepted: " + stopped.message);
    eventually([&] {
        return FakeJobEvent::removed.load() > removed_before_stop &&
               collector_status(scheduler, "job_event").at("job_count").get<size_t>() == 0;
    }, "on_job_removed must run when a stop detaches the lane");
    check(JobRegistry::instance().actualCollection(bound.job_id).collectors.empty(),
          "nothing may remain applied after a persistent stop");
    check(JobRegistry::instance().findJob(bound.job_id).has_value(),
          "stopping collection must keep the job record");

    // Removal of a stopped instance is acknowledged without leaving a lane.
    check(JobRegistry::instance().removeJob(bound.job_id),
          "remove the stopped instance");
    eventually([&] { return JobRegistry::instance().closingJobCount() == 0; },
               "stopped instance was not acknowledged after removal");

    // Natural completion while bound must detach the lane exactly once.
    const auto bound_two = upsert("701.0");
    check(bound_two.ok, "second job upsert");
    CollectionRequest bind_two;
    bind_two.targets = {bound_two.job_id};
    bind_two.collectors = std::vector<std::string>{"job_event"};
    check(JobRegistry::instance().setCollectors(bind_two).ok, "second bind");
    eventually([&] {
        return registry.actualCollection(bound_two.job_id).collectors ==
               std::vector<std::string>{"job_event"};
    }, "second bind must reach the event lane before natural completion");
    const int removed_before_removal = FakeJobEvent::removed.load();
    check(JobRegistry::instance().removeJob(bound_two.job_id),
          "remove the bound instance");
    eventually([&] { return JobRegistry::instance().closingJobCount() == 0; },
               "bound instance was not acknowledged after removal");
    check(FakeJobEvent::removed.load() == removed_before_removal + 1,
          "natural completion must detach a still-bound lane");
    check(collector_status(scheduler, "job_event").at("job_count").get<size_t>() == 0,
          "the removed instance must leave the lane");

    // Manual CREATE uses the real registration entry, not discovery's upsert.
    // A refused CREATE cannot publish a record or create an applied lane.
    Job rejected = make_job(708, {});
    const auto refused = registry.addOrUpdateManualJob(rejected, nlohmann::json::object());
    check(refused.value("status", "") == "error", "empty manual CREATE must be rejected");
    check(!registry.findJob(708).has_value() && !registry.actualCollection(708).tracked,
          "rejected manual CREATE must publish neither a record nor a lane");
    check(collector_status(scheduler, "manual_event").at("job_count") == 0,
          "rejected manual CREATE must not attach the manual event lane");

    const uint64_t manual_id = 707;
    const uint64_t survivor_id = 709;
    ManualEvent::target = manual_id;
    ManualEvent::survivor = survivor_id;
    const int target_added_before = ManualEvent::target_added.load();
    const int target_removed_before = ManualEvent::target_removed.load();
    const int survivor_added_before = ManualEvent::survivor_added.load();
    check(!registry.actualCollection(manual_id).tracked, "manual job must start untracked");
    auto manual = make_job(manual_id, {"manual_event"});
    manual.execution.pid_identities = {ProcessIdentity{getpid(), 1, "test-boot"}};
    const auto accepted = registry.addOrUpdateManualJob(manual, nlohmann::json::object());
    check(accepted.value("status", "") == "success" && accepted.value("revision", 0) > 0,
          "manual CREATE must be accepted with a committed revision: " + accepted.dump());
    check(accepted.at("desired_collectors") == nlohmann::json::array({"manual_event"}),
          "manual CREATE must report desired, not inferred applied collectors");
    eventually([&] {
        const auto actual = registry.actualCollection(manual_id);
        return ManualEvent::target_added == target_added_before + 1 && actual.tracked &&
               actual.collectors == std::vector<std::string>{"manual_event"};
    }, "manual CREATE must converge to an actual event attachment");
    const auto actual = registry.actualCollection(manual_id);
    const auto record = registry.jobRecord(manual_id);
    check(record && actual.last_revision == record->revision,
          "manual attachment must report the applied durable revision");
    auto survivor = make_job(survivor_id, {"manual_event"});
    survivor.execution.pid_identities = {ProcessIdentity{getpid(), 1, "test-boot"}};
    check(registry.addOrUpdateManualJob(survivor, nlohmann::json::object()).value("status", "") == "success",
          "surviving manual job must register");
    eventually([&] {
        return ManualEvent::survivor_added == survivor_added_before + 1 &&
               registry.actualCollection(survivor_id).collectors == std::vector<std::string>{"manual_event"};
    }, "surviving manual job must attach before stop");
    auto* writer = WriterManager::instance().find("w");
    check(writer != nullptr, "capture writer must exist");
    eventually([&] { return writer->output_status().at("pending_records") == 0; },
               "writer must start the controlled tail empty");
    const auto accepted_before = writer->output_status().at("accepted").get<uint64_t>();
    {
        std::lock_guard lock(CaptureWriter::store().mutex);
        CaptureWriter::store().block_manual = true;
        CaptureWriter::store().manual_flush_entered = false;
    }
    ReleaseManualFlush release_on_failure;
    send_byte(ManualEvent::writer_fd.load(), 'a');
    {
        std::unique_lock lock(CaptureWriter::store().mutex);
        check(CaptureWriter::store().cv.wait_for(lock, 5s, [] {
            return CaptureWriter::store().manual_flush_entered;
        }), "manual record must reach a blocked writer flush");
    }
    check(writer->output_status().at("accepted").get<uint64_t>() > accepted_before &&
              writer->output_status().at("pending_records").get<size_t>() > 0 &&
              CaptureWriter::count("manual_event") == 0,
          "the manual record must be accepted but not yet delivered before stop");
    check(registry.actualCollection(manual_id).collectors == std::vector<std::string>{"manual_event"} &&
              ManualEvent::target_removed == target_removed_before,
          "the accepted in-flight record must still belong to an attached job before stop");

    registry.setCollectorValidator([](const std::string& name) {
        return name == "job_event" || name == "job_periodic" || name == "manual_event";
    });
    CollectionRequest manual_stop;
    manual_stop.targets = {manual_id};
    manual_stop.collectors = std::vector<std::string>{};
    const auto stop_result = registry.setCollectors(manual_stop);
    check(stop_result.ok && stop_result.targets.front().revision > record->revision,
          "manual stop must commit a later revision");
    // Reconciliation may already have detached the job before setCollectors
    // returns; the accepted writer tail must stay blocked in either ordering.
    check(CaptureWriter::count("manual_event") == 0 &&
              writer->output_status().at("pending_records").get<size_t>() > 0,
          "the accepted manual record must remain undelivered when stop commits");
    eventually([&] {
        const auto current = registry.actualCollection(manual_id);
        return ManualEvent::target_removed == target_removed_before + 1 && !current.tracked &&
               !current.draining && current.collectors.empty();
    }, "manual stop must detach and release its runtime attachment");
    const auto stopped_record = registry.jobRecord(manual_id);
    check(stopped_record && stopped_record->revision == stop_result.targets.front().revision &&
              stopped_record->selection.stopped() && registry.findJob(manual_id),
          "persistent stop must retain the stopped record");
    {
        std::lock_guard lock(CaptureWriter::store().mutex);
        CaptureWriter::store().block_manual = false;
    }
    CaptureWriter::store().cv.notify_all();
    const auto output = CaptureWriter::wait_for("manual_event", 1);
    check(output.size() == 1 && output[0]->sample->job.JobID == manual_id &&
              std::get_if<Text>(&output[0]->payload) &&
              std::get<Text>(output[0]->payload).value == "manual:a",
          "the accepted tail must be delivered exactly once to the stopped job");
    eventually([&] { return writer->output_status().at("pending_records") == 0; },
               "accepted writer records must drain before post-stop observation");
    const auto before_stale = CaptureWriter::count("manual_event");
    const int before_consumed = ManualEvent::consumed.load();
    // 'b' targets the still-attached survivor on the very same event source.
    // Never open a session on the detached binding: that would poison the lane
    // and mistake an expected resolver failure for a successful drain.
    send_byte(ManualEvent::writer_fd.load(), 'b');
    eventually([&] { return ManualEvent::consumed.load() > before_consumed; },
               "post-stop controlled event must reach the runtime");
    const auto after_stop = CaptureWriter::wait_for("manual_event", before_stale + 1);
    check(after_stop.size() == 2 && after_stop[1]->sample->job.JobID == survivor_id &&
              std::get_if<Text>(&after_stop[1]->payload) &&
              std::get<Text>(after_stop[1]->payload).value == "manual:b",
          "post-stop input must reach the surviving job, not the stopped job");
    check(!collector_status(scheduler, "manual_event").at("has_error").get<bool>(),
          "manual event lane must remain healthy after stop and survivor output");
    eventually([&] { return writer->output_status().at("pending_records") == 0; },
               "post-stop positive-control output must drain");
    std::this_thread::sleep_for(250ms);
    check(CaptureWriter::count("manual_event") == 2,
          "no delayed duplicate or stopped-job sample may appear after stop");

    // A distinct final fixture poisons the event lane: the invalid binding is
    // still diagnosed and emits nothing, but cannot contaminate the successful
    // lifecycle scenarios above. Its real Closing row must survive shutdown.
    const auto failed_job = make_job(303, {"job_event"});
    check(registry.addJob(failed_job), "add failed-drain Job 303");
    eventually([&] { return scheduler.actual(303).tracked; }, "failed-drain job not attached");
    const auto before_invalid = CaptureWriter::count("job_event");
    send_byte(FakeJobEvent::writer_fd.load(), 'x');
    eventually([&] { return collector_status(scheduler, "job_event").at("has_error").get<bool>(); },
               "unknown Job event did not produce a diagnostic");
    check(FakeJobEvent::unknown.load() >= 1, "unknown Job event was not counted");
    check(CaptureWriter::count("job_event") == before_invalid, "unknown Job event produced output");
    CollectionRequest stop_failed;
    stop_failed.targets = {303};
    stop_failed.collectors = std::vector<std::string>{};
    check(registry.setCollectors(stop_failed).ok, "manual stop of failed event lane must be accepted");
    eventually([&] { return collector_status(scheduler, "job_event").at("job_count") == 0; },
               "manual stop did not detach the failed job");
    registry.removeJob(303);
    eventually([&] { return scheduler.actual(303).draining; }, "failed drain not owned by scheduler");
    check(!registry.cleanupClosingJobs(), "shutdown sweep must refuse an unproven live drain");
    check(registry.jobRecord(303).has_value(), "unproven live drain must remain Closing");
    scheduler.shutdown();
    check(!registry.deinit(), "shutdown with an unproven drain must be incomplete");
    leveldb::Options options;
    options.create_if_missing = false;
    leveldb::DB* raw = nullptr;
    const auto opened = leveldb::DB::Open(options, base + ".db", &raw);
    check(opened.ok(), "open closed fixture database: " + opened.ToString());
    std::unique_ptr<leveldb::DB> db(raw);
    std::string value;
    check(db->Get(leveldb::ReadOptions{}, "j:000000000000012f", &value).ok(),
          "durable Closing row must survive deinit");
    check(nlohmann::json::parse(value).at("state") == to_string(RecordState::Closing),
          "surviving durable row must remain Closing");
    std::unique_ptr<leveldb::Iterator> it(db->NewIterator(leveldb::ReadOptions{}));
    it->Seek("h:000000000000012f:");
    check(!it->Valid() || it->key().ToString().rfind("h:000000000000012f:", 0) != 0,
          "unproven drain must not create a history row");
    check(it->status().ok(), "inspect fixture history rows");
    it.reset();
    db.reset();

    // Model a fresh process: only the durable Closing row survives, and a
    // newly composed runtime has no in-process owner for the old epoch.
    JobRegistryOptions reopened_options;
    reopened_options.db_path = base + ".db";
    reopened_options.test_static_registry = true;
    reopened_options.enable_pid_tracker = false;
    reopened_options.register_rpc = false;
    JobRegistry reopened(reopened_options);
    reopened.setKernelCleanupForTest([](uint64_t, const Job&, std::string&) { return true; });
    TestCollectionRuntime fresh_runtime(reopened);
    reopened.setCollectionRuntime(&fresh_runtime);
    const auto restored_manual = reopened.jobRecord(manual_id);
    check(restored_manual && restored_manual->revision == stop_result.targets.front().revision &&
              restored_manual->selection.stopped() && reopened.findJob(manual_id),
          "manual stop and retained job must survive reopening LevelDB");
    check(reopened.jobRecord(303).has_value(), "restart must restore the Closing row");
    check(reopened.cleanupClosingJobs(), "ownerless restored Closing must retain restart fallback");
    check(!reopened.jobRecord(303).has_value(), "restart fallback must finish cleanup");
    check(reopened.deinit(), "reopened fixture must shut down cleanly");
    WriterManager::instance().shutdown();
}

} // namespace

int main(int argc, char** argv)
{
    if (argc != 2) {
        std::cerr << "Usage: collector_execution_lifecycle_test TEMP_BASE\n";
        return 2;
    }
    try {
        run(argv[1]);
        std::cout << "PASS collector lifecycle: event dispatch, System envelope, "
                     "closing acknowledgement and scoped status\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL: " << error.what() << '\n';
        return 1;
    }
}
