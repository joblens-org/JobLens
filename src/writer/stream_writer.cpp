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
#include "writer/stream_writer.hpp"
#include "writer/stream_frame.hpp"
#include "core/writer_manager.hpp"

#include <array>
#include <cerrno>
#include <csignal>
#include <deque>
#include <filesystem>
#include <fcntl.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/stat.h>
#include <unistd.h>

namespace joblens::profile {

const char* to_string(Format format) {
    return format == Format::Framed ? "framed" : "ndjson";
}

const char* to_string(Error error) {
    switch (error) {
        case Error::None: return "ok";
        case Error::InvalidRequest: return "invalid_request";
        case Error::NotFound: return "not_found";
        case Error::ExecutionMismatch: return "execution_mismatch";
        case Error::ExecutionUnverified: return "execution_unverified";
        case Error::Busy: return "stream_busy";
        case Error::RouteUnconfigured: return "stream_route_unconfigured";
        case Error::Expired: return "stream_expired";
        case Error::ReaderNotReady: return "reader_not_ready";
        case Error::Quota: return "profile_quota_exceeded";
        case Error::Capacity: return "profile_capacity_unavailable";
        case Error::Unavailable: return "stream_unavailable";
    }
    return "stream_unavailable";
}

namespace {
using Clock = std::chrono::steady_clock;
using Time = Clock::time_point;
using namespace std::chrono_literals;
constexpr auto kLease = 5s;
constexpr auto kStall = 5s;
constexpr auto kHeartbeat = 2s;
constexpr size_t kSubscriptions = 4;
constexpr size_t kQueueRecords = 128;
constexpr size_t kQueueBytes = 8 * 1024 * 1024;
constexpr size_t kNodeBytes = 32 * 1024 * 1024;
// Includes metadata objects, temporary serialization and header, and the
// subscription/queue bookkeeping. Document encoding is reserved separately.
constexpr size_t kControlBytes = 64 * 1024;
constexpr size_t kWriteSlice = 64 * 1024;
constexpr size_t kMaxLabel = 512;

class FD {
public:
    explicit FD(int fd = -1) : fd_(fd) {}
    ~FD() { reset(); }
    FD(FD&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    FD& operator=(FD&& other) noexcept {
        reset();
        fd_ = std::exchange(other.fd_, -1);
        return *this;
    }
    int get() const { return fd_; }
    explicit operator bool() const { return fd_ >= 0; }
    void reset() { if (*this) ::close(std::exchange(fd_, -1)); }
private:
    int fd_;
};

constexpr int kDirectoryOpen = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;

bool owned_dir(const FD& fd, bool private_mode) {
    struct stat st{};
    return fd && !fstat(fd.get(), &st) && S_ISDIR(st.st_mode) && st.st_uid == geteuid() &&
        (private_mode ? (st.st_mode & 07777) == 0700 : (st.st_mode & 0022) == 0);
}

FD open_directory(const std::filesystem::path& path) {
    FD parent;
    if (path == "/run/JobLens/profile") {
        FD run(::open("/run", kDirectoryOpen));
        if (!owned_dir(run, false)) return FD{};
        if (mkdirat(run.get(), "JobLens", 0700) && errno != EEXIST) return FD{};
        parent = FD(openat(run.get(), "JobLens", kDirectoryOpen));
    } else {
        // Only test/embedded C++ callers can supply an alternate directory.
        parent = FD(::open(path.parent_path().c_str(), kDirectoryOpen));
    }
    if (!owned_dir(parent, false)) return FD{};
    const auto basename = path.filename();
    if (basename.empty() || basename == "." || basename == "..") return FD{};
    if (mkdirat(parent.get(), basename.c_str(), 0700) && errno != EEXIST) return FD{};
    FD dir(openat(parent.get(), basename.c_str(), kDirectoryOpen));
    return owned_dir(dir, true) ? std::move(dir) : FD{};
}

bool valid_fifo(const struct stat& st) {
    return S_ISFIFO(st.st_mode) && st.st_uid == geteuid() && (st.st_mode & 07777) == 0600;
}

struct PendingFifo {
    FD dir;
    std::string name;
    struct stat identity{};
    bool named = false;

    ~PendingFifo() { unlink_own(); }

    bool matches(const struct stat& st) const {
        return valid_fifo(st) && identity.st_ino == st.st_ino && identity.st_dev == st.st_dev;
    }
    bool create(const std::string& directory) {
        dir = open_directory(directory);
        if (!dir || mkfifoat(dir.get(), name.c_str(), 0600)) return false;
        if (fstatat(dir.get(), name.c_str(), &identity, AT_SYMLINK_NOFOLLOW)) return false;
        named = true;
        return valid_fifo(identity);
    }
    bool unlink_own() {
        if (!named) return true;
        struct stat st{};
        if (fstatat(dir.get(), name.c_str(), &st, AT_SYMLINK_NOFOLLOW) || !S_ISFIFO(st.st_mode) ||
            identity.st_ino != st.st_ino || identity.st_dev != st.st_dev) return false;
        if (unlinkat(dir.get(), name.c_str(), 0)) return false;
        named = false;
        return true;
    }
};

bool matches(const Source& a, const Source& b) {
    return a.job_id == b.job_id && a.execution_id == b.execution_id && a.collector_name == b.collector_name;
}

bool matches(const Source& source, const SampleMetadata& sample) {
    return sample.job.jobtype == JobType::Job && source.job_id == sample.job.JobID &&
        source.execution_id == sample.job.profile_execution_id && source.collector_name == sample.collector_name;
}

OutputKind kind(Format format) {
    return format == Format::Framed ? OutputKind::Binary : OutputKind::Document;
}

std::string monotonic_ns(Time timestamp) {
    return std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(timestamp.time_since_epoch()).count());
}

// Charge retained allocations, not serialized bytes. Stop walking once the
// applicable budget is exceeded, including deeply nested open-world facts.
class Charge {
public:
    explicit Charge(size_t limit) : limit_(limit) {}
    void add(size_t amount) { bytes_ += std::min(amount, limit_ + 1 - bytes_); }
    void add(size_t count, size_t width) {
        if (count > limit_ / width) add(limit_ + 1);
        else add(count * width);
    }
    size_t bytes() const { return bytes_; }
    bool over() const { return bytes_ > limit_; }

    void json_value(const nlohmann::json& value, unsigned depth = 0) {
        if (over()) return;
        if (depth == 128) { add(limit_ + 1); return; }
        add(64);  // include a node and conservative allocation overhead
        if (value.is_string()) {
            add(value.get_ref<const std::string&>().capacity() + 1);
        } else if (value.is_binary()) {
            add(value.get_binary().capacity());
        } else if (value.is_array()) {
            add(value.get_ref<const nlohmann::json::array_t&>().capacity(), sizeof(nlohmann::json));
            for (const auto& child : value) {
                if (over()) break;
                json_value(child, depth + 1);
            }
        } else if (value.is_object()) {
            add(value.size(), 96);
            for (auto it = value.begin(); !over() && it != value.end(); ++it) {
                add(it.key().capacity() + 1);
                json_value(it.value(), depth + 1);
            }
        }
    }

private:
    size_t limit_;
    size_t bytes_ = 0;
};

size_t record_charge(const OutputRecord& record, size_t payload_bytes) {
    Charge total(kQueueBytes);
    const auto& sample = *record.sample;
    const auto& job = sample.job;
    total.add(sizeof(OutputRecord) + sizeof(SampleMetadata) + 128);  // two shared_ptr control blocks
    total.add(payload_bytes);
    for (const auto* text : {&record.channel, &record.record_id, &sample.sample_id, &sample.collector_name,
                            &sample.collector_type, &job.JobNativeID, &job.clusterTag, &job.clusterName,
                            &job.subtype_name, &job.profile_execution_id, &job.execution.manager.boot_id})
        total.add(text->capacity() + 1);
    total.add(job.CollectorNames.capacity(), sizeof(std::string));
    for (const auto& name : job.CollectorNames) {
        if (total.over()) break;
        total.add(name.capacity() + 1);
    }
    total.add(job.execution.pid_identities.capacity(), sizeof(ProcessIdentity));
    for (const auto& proc : job.execution.pid_identities) {
        if (total.over()) break;
        total.add(proc.boot_id.capacity() + 1);
    }
    std::visit([&](const auto& facts) {
        if constexpr (std::is_same_v<std::decay_t<decltype(facts)>, nlohmann::json>) {
            total.json_value(facts);
        } else {
            joblens::facts::each(facts, [&](const char*, const auto& value, size_t) {
                using T = std::decay_t<decltype(value)>;
                if constexpr (std::is_same_v<T, std::string>) total.add(value.capacity() + 1);
                else static_assert(std::is_arithmetic_v<T>, "include new dynamic scheduler facts in stream charge");
            });
        }
    }, job.sub_attr);
    return total.bytes();
}

Error guarded(const ExecutionGuard& guard, const Source& source, const Publish& publish) {
    return guard ? guard(source, publish) : publish();
}

enum class State { Pending, Active, Closing };
enum class Stop { None, Close, Retire, Full, TooLarge, Budget, Encode, Abort };
enum class FrameType { Meta, Profile, Heartbeat, Gap, End };

const char* reason(Stop stop) {
    switch (stop) {
        case Stop::Close: return "closed";
        case Stop::Retire: return "job_retired";
        case Stop::Full: return "queue_full";
        case Stop::TooLarge: return "payload_too_large";
        case Stop::Budget: return "budget_exhausted";
        case Stop::Encode: return "encoding_failed";
        default: return "interrupted";
    }
}

bool failed(Stop stop) { return stop != Stop::Close && stop != Stop::Retire; }

struct Entry {
    OutputRecordPtr record;
    size_t charge = 0;
};

struct Subscription {
    Source source;
    Format format;
    uint64_t ticket = 0;
    std::string id;
    Time expires;
    Time closing_deadline = Time::max();

    State state = State::Pending;
    // A handshake pins this slot, including its name/dirfd. The pump must
    // never recycle the quota while a losing opener still owns resources.
    bool handshaking = true;
    std::unique_ptr<PendingFifo> fifo;
    FD writer;
    size_t pipe_bytes = 0;
    Time watermark;
    Stop stop = Stop::None;
    std::deque<Entry> queue;
    size_t records = 0;
    size_t bytes = 0;
    size_t encoding = 0;

    // Only touched by the single pump after the write FD handoff.
    Time write_deadline = Time::max();
    Time heartbeat;
    bool sent_meta = false;
    bool sent_gap = false;
    FrameType frame_type = FrameType::Meta;
    Entry current;
    std::optional<StreamFrame> frame;
    size_t offset = 0;
    uint64_t sequence = 0;
};

nlohmann::json metadata(const Subscription& sub, Stop stop) {
    using nlohmann::json;
    json out{{"stream_id", sub.id}};
    switch (sub.frame_type) {
        case FrameType::Meta:
            out.update(json{{"type", "meta"}, {"version", 1}, {"JobID", format_job_id(sub.source.job_id)},
                            {"execution_id", sub.source.execution_id}, {"collector_name", sub.source.collector_name},
                            {"format", to_string(sub.format)}});
            break;
        case FrameType::Profile: {
            const auto& record = *sub.current.record;
            const auto* binary = std::get_if<Binary>(&record.payload);
            out.update(json{{"type", "profile"}, {"sequence", sub.sequence}, {"channel", record.channel},
                            {"record_id", record.record_id}, {"observed_begin_ns", monotonic_ns(record.observed->begin)},
                            {"observed_end_ns", monotonic_ns(record.observed->end)},
                            {"payload_format", binary ? binary->format : "json"}});
            break;
        }
        case FrameType::Heartbeat: out["type"] = "heartbeat"; break;
        case FrameType::Gap: out.update(json{{"type", "gap"}, {"reason", reason(stop)}}); break;
        case FrameType::End: out.update(json{{"type", "end"}, {"reason", reason(stop)}, {"ok", !failed(stop)}}); break;
    }
    return out;
}

} // namespace

struct StreamWriter::Impl {
    explicit Impl(Options opts) : options(std::move(opts)) {}
    const Options options;
    mutable std::mutex mutex;
    std::array<std::shared_ptr<Subscription>, kSubscriptions> slots{};
    FD wake;
    std::thread pump;
    bool stopping = false;
    uint64_t next_ticket = 0;
    // Avoid even the mutex lookup when no lease is active.
    std::atomic<unsigned> active{0};
    size_t charged = 0;
    size_t peak = 0;
    uint64_t accepted = 0;
    uint64_t dropped = 0;
    uint64_t wakes = 0;
    std::atomic<uint64_t> short_writes{0};
    std::atomic<uint64_t> would_block{0};

    void signal_locked() {
        if (!wake) return;
        uint64_t value = 1;
        ssize_t rc;
        do { rc = ::write(wake.get(), &value, sizeof value); } while (rc < 0 && errno == EINTR);
        if (rc == sizeof value) ++wakes;
    }

    bool start_locked() {
        if (pump.joinable()) return true;
        wake = FD(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK));
        if (!wake) return false;
        try { pump = std::thread([this] { run(); }); }
        catch (...) { wake.reset(); return false; }
        return true;
    }

    void stop_locked(Subscription& sub, Stop why) {
        if (sub.state == State::Closing && why != Stop::Abort) return;
        if (sub.state != State::Closing) sub.closing_deadline = Clock::now() + kStall;
        if (sub.state == State::Active) active.fetch_sub(1, std::memory_order_release);
        sub.stop = why;
        sub.state = State::Closing;
    }

    std::shared_ptr<Subscription> find_locked(const std::string& id) const {
        for (const auto& s : slots) if (s && s->id == id) return s;
        return {};
    }

    void erase_locked(const Subscription& sub) {
        for (auto& slot : slots) {
            if (slot.get() != &sub) continue;
            charged -= kControlBytes + sub.bytes + sub.encoding;
            slot.reset();
            return;
        }
    }

    void reap(const std::shared_ptr<Subscription>& sub) {
        const auto until = Clock::now() + 1ms;
        FD fd;
        std::unique_ptr<PendingFifo> fifo;
        {
            std::lock_guard lock(mutex);
            if (sub->handshaking) return;
            stop_locked(*sub, Stop::Abort);
            fd = std::move(sub->writer);
            fifo = std::move(sub->fifo);
        }
        fd.reset();
        fifo.reset();
        release_frame(*sub);
        // Destroy references outside the mutex and in slices. Quota and
        // remaining bytes stay charged until the last queued record is gone.
        do {
            Entry entry;
            {
                std::lock_guard lock(mutex);
                if (sub->queue.empty()) { erase_locked(*sub); return; }
                entry = std::move(sub->queue.front());
                sub->queue.pop_front();
            }
            entry.record.reset();
            {
                std::lock_guard lock(mutex);
                --sub->records;
                sub->bytes -= entry.charge;
                charged -= entry.charge;
            }
        } while (Clock::now() < until);
    }

    void release_frame(Subscription& sub) {
        sub.frame.reset();
        sub.current.record.reset();
        sub.offset = 0;
        std::lock_guard lock(mutex);
        if (sub.current.charge) --sub.records;
        sub.bytes -= sub.current.charge;
        charged -= sub.current.charge + sub.encoding;
        sub.current.charge = 0;
        sub.encoding = 0;
    }

    bool prepare(Subscription& sub) {
        Stop stop;
        {
            std::lock_guard lock(mutex);
            if (!sub.writer || sub.stop == Stop::Abort) return false;
            stop = sub.stop;
            if (!sub.sent_meta) sub.frame_type = FrameType::Meta;
            else if (stop != Stop::None) {
                sub.frame_type = failed(stop) && !sub.sent_gap ? FrameType::Gap : FrameType::End;
            } else if (!sub.queue.empty()) {
                if (sub.format == Format::Ndjson && kMaxDocument > kNodeBytes - charged) {
                    stop_locked(sub, Stop::Budget);
                    return false;
                }
                sub.current = std::move(sub.queue.front());
                sub.queue.pop_front();
                sub.frame_type = FrameType::Profile;
                ++sub.sequence;
                if (sub.format == Format::Ndjson) {
                    sub.encoding = kMaxDocument;
                    charged += sub.encoding;
                    peak = std::max(peak, charged);
                }
            } else if (Clock::now() >= sub.heartbeat) sub.frame_type = FrameType::Heartbeat;
            else {
                sub.write_deadline = Time::max();
                return false;
            }
            if (sub.write_deadline == Time::max()) sub.write_deadline = Clock::now() + kStall;
        }
        try {
            sub.frame = make_stream_frame(metadata(sub, stop),
                                          sub.current.record ? &sub.current.record->payload : nullptr);
            return true;
        } catch (const FrameTooLarge&) {
            std::lock_guard lock(mutex);
            stop_locked(sub, sub.frame_type == FrameType::Profile ? Stop::TooLarge : Stop::Abort);
        } catch (...) {
            std::lock_guard lock(mutex);
            stop_locked(sub, sub.frame_type == FrameType::Profile ? Stop::Encode : Stop::Abort);
        }
        release_frame(sub);
        return false;
    }

    void service(const std::shared_ptr<Subscription>& sub) {
        bool abort = false;
        {
            std::lock_guard lock(mutex);
            if (sub->state == State::Pending && Clock::now() >= sub->expires)
                stop_locked(*sub, Stop::Abort);
            if (sub->handshaking) return;
            abort = sub->stop == Stop::Abort || (sub->state == State::Closing &&
                    (!sub->writer || Clock::now() >= sub->closing_deadline));
            if (!abort && !sub->writer) return;
        }
        if (abort) { reap(sub); return; }
        size_t remaining = kWriteSlice;
        const auto until = Clock::now() + 1ms;
        do {
            if (!sub->frame && !prepare(*sub)) return;
            if (Clock::now() >= until) return;  // yield after a single expensive encode
            if (Clock::now() >= sub->write_deadline) { reap(sub); return; }
            // Avoid starting an obsolete data frame after a close. If any
            // bytes already escaped, finish it or close without a false end.
            if (sub->frame_type == FrameType::Profile && sub->offset == 0) {
                bool closing;
                {
                    std::lock_guard lock(mutex);
                    closing = sub->state == State::Closing;
                }
                if (closing) { release_frame(*sub); continue; }
            }
            const auto attempted = std::min(remaining, sub->frame->size() - sub->offset);
            const auto n = sub->frame->write_some(sub->writer.get(), sub->offset, remaining);
            if (n < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN) {
                    would_block.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                reap(sub);  // includes EPIPE; SIGPIPE is blocked on this thread only
                return;
            }
            if (n == 0) return;
            if (size_t(n) < attempted) short_writes.fetch_add(1, std::memory_order_relaxed);
            remaining -= static_cast<size_t>(n);
            const auto now = Clock::now();
            sub->write_deadline = now + kStall;
            sub->heartbeat = now + kHeartbeat;
            sub->offset += static_cast<size_t>(n);
            if (sub->offset == sub->frame->size()) {
                if (sub->frame_type == FrameType::End) { reap(sub); return; }
                if (sub->frame_type == FrameType::Meta) sub->sent_meta = true;
                if (sub->frame_type == FrameType::Gap) sub->sent_gap = true;
                release_frame(*sub);
            }
        } while (remaining && Clock::now() < until);
    }

    void run() {
        sigset_t signals;
        sigemptyset(&signals);
        sigaddset(&signals, SIGPIPE);
        pthread_sigmask(SIG_BLOCK, &signals, nullptr);
        for (;;) {
            std::array<std::shared_ptr<Subscription>, kSubscriptions> snapshot;
            {
                std::lock_guard lock(mutex);
                snapshot = slots;
            }
            for (const auto& sub : snapshot) if (sub) service(sub);

            std::array<pollfd, kSubscriptions + 1> ready{};
            ready[0] = {wake.get(), POLLIN, 0};
            Time deadline = Time::max();
            {
                std::lock_guard lock(mutex);
                snapshot = slots;
                bool empty = true;
                for (size_t i = 0; i < snapshot.size(); ++i) {
                    const auto& sub = snapshot[i];
                    ready[i + 1].fd = -1;
                    if (!sub) continue;
                    empty = false;
                    if (sub->handshaking) continue;
                    if (!sub->writer) {
                        deadline = std::min(deadline, sub->state == State::Pending ? sub->expires : Clock::now());
                        continue;
                    }
                    const bool work = !sub->sent_meta || sub->frame || !sub->queue.empty() || sub->state == State::Closing;
                    const short events = work ? POLLOUT : 0;
                    ready[i + 1] = {sub->writer.get(), events, 0};
                    if (!work) sub->write_deadline = Time::max();
                    const auto next = sub->stop == Stop::Abort ? Clock::now() :
                                      work ? sub->write_deadline : sub->heartbeat;
                    deadline = std::min({deadline, next, sub->closing_deadline});
                }
                if (stopping && empty) return;
            }
            const int timeout = deadline == Time::max() ? -1 : static_cast<int>(std::max<int64_t>(0,
                std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()).count()));
            if (::poll(ready.data(), ready.size(), timeout) <= 0) continue;
            if (ready[0].revents & POLLIN) {
                uint64_t ignored;
                (void)::read(wake.get(), &ignored, sizeof ignored);
            }
            for (size_t i = 0; i < snapshot.size(); ++i)
                if (ready[i + 1].revents & (POLLERR | POLLHUP | POLLNVAL)) reap(snapshot[i]);
        }
    }
};

StreamWriter::StreamWriter(std::string name, std::string type, std::string config)
    : StreamWriter(std::move(name), std::move(type), std::move(config), Options{}) {}

StreamWriter::StreamWriter(std::string name, std::string type, std::string config, Options options)
    : BaseWriter(std::move(name), std::move(type), std::move(config), Admission::Direct),
      impl_(std::make_unique<Impl>(std::move(options))) {}

StreamWriter::~StreamWriter() { shutdown(); }

Reservation StreamWriter::reserve(Source source, Format format, const ExecutionGuard& guard) {
    auto rejected = [](Error error) { Reservation out; out.error = error; return out; };
    if (!source.job_id || source.execution_id.empty() || source.execution_id.size() > kMaxLabel ||
        source.collector_name.empty() || source.collector_name.size() > kMaxLabel)
        return rejected(Error::InvalidRequest);
    auto& w = *impl_;
    auto sub = std::make_shared<Subscription>();
    sub->source = std::move(source);
    sub->format = format;
    auto file = std::make_unique<PendingFifo>();
    {
        std::lock_guard lock(w.mutex);
        if (w.stopping || w.next_ticket == UINT64_MAX) return rejected(Error::Unavailable);
        for (const auto& slot : w.slots)
            if (slot && matches(slot->source, sub->source)) return rejected(Error::Busy);
        const auto slot = std::find(w.slots.begin(), w.slots.end(), nullptr);
        if (slot == w.slots.end() || kControlBytes > kNodeBytes - w.charged)
            return rejected(Error::Quota);
        sub->ticket = ++w.next_ticket;
        sub->id = WriterManager::instance().process_run_id() + "-" + std::to_string(sub->ticket);
        file->name = sub->id + ".fifo";
        sub->expires = Clock::now() + kLease;
        *slot = sub;
        w.charged += kControlBytes;
        w.peak = std::max(w.peak, w.charged);
    }
    Reservation out;
    try {
        if (file->create(w.options.directory)) {
            out = {Error::None, sub->id, file->name, uint64_t(file->identity.st_dev), uint64_t(file->identity.st_ino)};
            out.error = guarded(guard, sub->source, [&] {
                std::lock_guard lock(w.mutex);
                if (w.stopping) return Error::Unavailable;
                if (sub->state != State::Pending || Clock::now() >= sub->expires) return Error::Expired;
                if (!w.start_locked()) return Error::Unavailable;
                sub->fifo = std::move(file);
                sub->handshaking = false;
                w.signal_locked();
                return Error::None;
            });
        }
    } catch (...) {
        out.error = Error::Unavailable;
    }
    if (out.error != Error::None) {
        file.reset();
        std::lock_guard lock(w.mutex);
        w.erase_locked(*sub);
        w.signal_locked();
        return rejected(out.error);
    }
    return out;
}

Error StreamWriter::activate(const std::string& id, const ExecutionGuard& guard) {
    auto& w = *impl_;
    std::shared_ptr<Subscription> sub;
    bool already_active = false;
    {
        std::lock_guard lock(w.mutex);
        if (w.stopping) return Error::Unavailable;
        sub = w.find_locked(id);
        if (!sub || sub->state == State::Closing) return Error::Expired;
        already_active = sub->state == State::Active;
        if (!already_active) {
            if (Clock::now() >= sub->expires) return Error::Expired;
            if (sub->handshaking) return Error::Busy;
            sub->handshaking = true;
        }
    }
    if (already_active) {
        return guarded(guard, sub->source, [&] {
            std::lock_guard lock(w.mutex);
            return sub->state == State::Active ? Error::None : Error::Expired;
        });
    }
    auto& fifo = *sub->fifo;
    FD writer(openat(fifo.dir.get(), fifo.name.c_str(), O_WRONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC));
    const int open_errno = errno;
    Error error = Error::Unavailable;
    struct stat st{};
    try {
        if (!writer && open_errno == ENXIO &&
            !fstatat(fifo.dir.get(), fifo.name.c_str(), &st, AT_SYMLINK_NOFOLLOW) && fifo.matches(st)) {
            error = Error::ReaderNotReady;
        } else if (writer && !fstat(writer.get(), &st) && fifo.matches(st)) {
            const bool binary = sub->format == Format::Framed;
            if (binary) (void)fcntl(writer.get(), F_SETPIPE_SZ, w.options.binary_capacity);
            const int capacity = fcntl(writer.get(), F_GETPIPE_SZ);
            if (capacity <= 0 || (binary && capacity != w.options.binary_capacity)) {
                error = Error::Capacity;
            } else {
                if (w.options.before_activate_publish) w.options.before_activate_publish();
                if (fifo.unlink_own()) {
                    fifo.dir.reset();
                    error = guarded(guard, sub->source, [&] {
                        std::lock_guard lock(w.mutex);
                        const auto now = Clock::now();
                        if (w.stopping) return Error::Unavailable;
                        if (sub->state != State::Pending || now >= sub->expires) return Error::Expired;
                        sub->fifo.reset();
                        sub->writer = std::move(writer);
                        sub->pipe_bytes = static_cast<size_t>(capacity);
                        sub->watermark = now;
                        sub->write_deadline = now + kStall;
                        sub->heartbeat = now + kHeartbeat;
                        sub->state = State::Active;
                        sub->handshaking = false;
                        w.active.fetch_add(1, std::memory_order_release);
                        w.signal_locked();
                        return Error::None;
                    });
                    if (error == Error::None) return error;
                }
            }
        }
    } catch (...) { error = Error::Unavailable; }
    writer.reset();
    std::lock_guard lock(w.mutex);
    sub->handshaking = false;
    if (sub->state != State::Pending || Clock::now() >= sub->expires) error = Error::Expired;
    if (error != Error::ReaderNotReady) w.stop_locked(*sub, Stop::Abort);
    w.signal_locked();
    return error;
}

void StreamWriter::close_stream(const std::string& id) {
    auto& w = *impl_;
    std::lock_guard lock(w.mutex);
    if (const auto sub = w.find_locked(id); sub && sub->state != State::Closing) {
        w.stop_locked(*sub, Stop::Close);
        w.signal_locked();
    }
}

void StreamWriter::retire(uint64_t job_id) {
    auto& w = *impl_;
    std::lock_guard lock(w.mutex);
    bool changed = false;
    for (const auto& sub : w.slots) {
        if (sub && sub->source.job_id == job_id && sub->state != State::Closing) {
            w.stop_locked(*sub, Stop::Retire);
            changed = true;
        }
    }
    if (changed) w.signal_locked();
}

bool StreamWriter::accepts(OutputKind kind) const {
    return kind == OutputKind::Document || kind == OutputKind::Binary;
}

uint64_t StreamWriter::subscription_ticket(const SampleMetadata& sample, const OutputChannel& channel) const {
    const auto& w = *impl_;
    if (!channel.carries_observation_window || !w.active.load(std::memory_order_acquire) ||
        sample.job.profile_execution_id.empty()) return 0;
    std::lock_guard lock(w.mutex);
    for (const auto& sub : w.slots)
        if (sub && sub->state == State::Active && kind(sub->format) == channel.kind && matches(sub->source, sample))
            return sub->ticket;
    return 0;
}

EnqueueCode StreamWriter::enqueue_direct(OutputRecordPtr record, uint64_t ticket) {
    if (!record->sample || !record->observed || record->observed->begin == Time{} ||
        record->observed->end < record->observed->begin) return EnqueueCode::NotSubscribed;
    auto& w = *impl_;
    const auto* binary = std::get_if<Binary>(&record->payload);
    if (binary && binary->format.empty()) return EnqueueCode::NotSubscribed;
    Charge payload(binary ? kQueueBytes : kMaxDocument);
    if (binary) {
        payload.add(binary->bytes.capacity());
        payload.add(binary->format.capacity() + 1);
    } else {
        payload.json_value(std::get<Document>(record->payload).value);
    }
    const auto bytes = record_charge(*record, payload.bytes());
    std::lock_guard lock(w.mutex);
    for (const auto& sub : w.slots) {
        if (!sub || sub->ticket != ticket || sub->state != State::Active) continue;
        if (!matches(sub->source, *record->sample) || kind(sub->format) != kind_of(record->payload) ||
            record->observed->begin < sub->watermark) return EnqueueCode::NotSubscribed;
        Stop why = Stop::None;
        if ((binary ? (binary->bytes.size() > kMaxBinary || binary->format.size() > kMaxLabel) :
                      payload.over()) || record->channel.size() > kMaxLabel ||
            record->record_id.size() > kMaxLabel) why = Stop::TooLarge;
        else if (sub->records >= kQueueRecords || bytes > kQueueBytes - sub->bytes) why = Stop::Full;
        else if (bytes > kNodeBytes - w.charged) why = Stop::Budget;
        if (why != Stop::None) {
            ++w.dropped;
            w.stop_locked(*sub, why);
            w.signal_locked();
            return EnqueueCode::StreamDropped;
        }
        const bool wake = sub->queue.empty();
        try {
            sub->queue.push_back({std::move(record), bytes});
        } catch (const std::bad_alloc&) {
            ++w.dropped;
            w.stop_locked(*sub, Stop::Budget);
            w.signal_locked();
            return EnqueueCode::StreamDropped;
        }
        sub->bytes += bytes;
        ++sub->records;
        ++w.accepted;
        w.charged += bytes;
        w.peak = std::max(w.peak, w.charged);
        if (wake) w.signal_locked();
        return EnqueueCode::Accepted;
    }
    return EnqueueCode::NotSubscribed;
}

nlohmann::json StreamWriter::output_status() const {
    const auto& w = *impl_;
    std::lock_guard lock(w.mutex);
    size_t subscriptions = 0, fds = 0, pipe_bytes = 0, records = 0;
    for (const auto& sub : w.slots) {
        if (!sub) continue;
        ++subscriptions;
        fds += bool(sub->writer);
        pipe_bytes += sub->pipe_bytes;
        records += sub->records;
    }
    return {{"name", name_}, {"type", type_}, {"config_name", config_name_},
            {"status", w.stopping ? "closing" : "running"}, {"accepted", w.accepted},
            {"stream_dropped", w.dropped}, {"wakeups", w.wakes}, {"wake_fd", bool(w.wake)},
            {"subscriptions", subscriptions}, {"active", w.active.load(std::memory_order_relaxed)},
            {"data_fds", fds}, {"pipe_bytes", pipe_bytes}, {"pending_records", records},
            {"pending_bytes", w.charged}, {"peak_pending_bytes", w.peak},
            {"short_writes", w.short_writes.load(std::memory_order_relaxed)},
            {"would_block", w.would_block.load(std::memory_order_relaxed)},
            {"limits", {{"max_subscriptions", kSubscriptions}, {"max_pending_records", kQueueRecords},
                        {"max_queue_bytes", kQueueBytes}, {"node_bytes", kNodeBytes}}}};
}

void StreamWriter::do_shutdown() {
    auto& w = *impl_;
    {
        std::lock_guard lock(w.mutex);
        w.stopping = true;
        for (const auto& sub : w.slots) if (sub) w.stop_locked(*sub, Stop::Abort);
        w.signal_locked();
    }
    if (w.pump.joinable()) w.pump.join();
    std::lock_guard lock(w.mutex);
    w.wake.reset();
}

AUTO_REGISTER_WRITER(StreamWriter, "Optional v1 job profile output via a private FIFO", {})

} // namespace joblens::profile
