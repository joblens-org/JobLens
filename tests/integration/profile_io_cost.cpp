/* SPDX-License-Identifier: Apache-2.0
 * Optional --wrap instrumentation for the profile I/O cost runner only.
 * See profile_io_cost.md. Not linked into JobLens or enabled by default.
 */
#include <bpf/btf.h>
#include <bpf/libbpf.h>
#include <nlohmann/json.hpp>

#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <map>
#include <mutex>
#include <string_view>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
#include <vector>

extern "C" {
bpf_object* __real_bpf_object__open_file(const char*, const bpf_object_open_opts*);
btf* __real_btf__load_vmlinux_btf();
int __real_bpf_object__load(bpf_object*);
bpf_link* __real_bpf_program__attach(const bpf_program*);
bpf_link* __real_bpf_program__attach_trace(const bpf_program*);
void __real_bpf_object__close(bpf_object*);
}

namespace {
using nlohmann::json;
using namespace std::literals;

int output()
{
    // Use a private, append-only descriptor. An explicitly requested but
    // unusable log must not silently produce a successful benchmark.
    static const int fd = [] {
        const char* path = std::getenv("JOBLENS_PROFILE_IO_COST");
        if (!path || !*path) return -1;
        int f = open(path, O_CREAT | O_WRONLY | O_APPEND | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (f < 0) {
            std::perror("open JOBLENS_PROFILE_IO_COST");
            std::exit(1);
        }
        return f;
    }();
    return fd;
}

void emit(json event)
{
    static std::atomic<unsigned long> sequence{0};
    event["seq"] = ++sequence;
    event["pid"] = getpid();
    event["tid"] = syscall(SYS_gettid);
    std::string line = event.dump() + '\n';
    ssize_t n;
    do {
        n = write(output(), line.data(), line.size());
    } while (n < 0 && errno == EINTR);
    if (n != static_cast<ssize_t>(line.size())) {
        std::fputs("profile_io_cost: incomplete timing output\n", stderr);
        std::exit(1);
    }
}

uint64_t ns(clockid_t id)
{
    timespec t{};
    if (clock_gettime(id, &t)) {
        std::perror("clock_gettime");
        std::exit(1);
    }
    return uint64_t(t.tv_sec) * 1000000000ull + t.tv_nsec;
}

struct Timer {
    const uint64_t cpu = ns(CLOCK_THREAD_CPUTIME_ID);
    const uint64_t start = ns(CLOCK_MONOTONIC);

    json finish(const char* phase, int rc, const bpf_program* program = nullptr) const
    {
        const auto wall_ns = ns(CLOCK_MONOTONIC) - start;
        const auto cpu_ns = ns(CLOCK_THREAD_CPUTIME_ID) - cpu;
        return {{"phase", phase}, {"rc", rc}, {"start_ns", start},
                {"wall_ns", wall_ns}, {"thread_cpu_ns", cpu_ns},
                {"program", program ? json(bpf_program__name(program)) : json(nullptr)}};
    }
};

// Keep the original errno even on NULL returns: callers use libbpf_get_error().
template <typename F>
auto timedPointer(const char* phase, F call, const bpf_program* program = nullptr)
{
    if (output() < 0) return call();
    const Timer timer;
    auto* result = call();
    int saved = errno;
    const int rc = result ? static_cast<int>(libbpf_get_error(result)) : -(saved ? saved : EIO);
    emit(timer.finish(phase, rc, program));
    errno = saved;
    return result;
}

struct ProgramLog {
    bpf_program* prog;
    int rc = 0;
    std::vector<char> buffer;
};

// libbpf borrows user log buffers. Keep them until close, even on load error.
std::mutex logMutex;
std::map<bpf_object*, std::vector<ProgramLog>> logs;

const std::vector<ProgramLog>& prepareLogs(bpf_object* object, bool verify)
{
    std::lock_guard<std::mutex> lock(logMutex);
    auto& list = logs[object];
    bpf_program* p;
    bpf_object__for_each_program(p, object) {
        if (!bpf_program__autoload(p)) continue;
        list.push_back({p, 0, {}});
        auto& item = list.back();
        if (!verify) continue;
        item.buffer.resize(64 * 1024);
        item.rc = bpf_program__set_log_buf(p, item.buffer.data(), item.buffer.size());
        if (!item.rc) item.rc = bpf_program__set_log_level(p, 4); // BPF_LOG_STATS
    }
    return list;
}

json statValue(std::string_view log, std::string_view prefix, std::string_view unit)
{
    auto pos = log.rfind(prefix);
    if (pos == log.npos) return nullptr;
    const char* end = log.data() + log.size();
    uint64_t value = 0;
    auto parsed = std::from_chars(log.data() + pos + prefix.size(), end, value);
    if (parsed.ec != std::errc() || std::string_view(parsed.ptr, end - parsed.ptr).substr(0, unit.size()) != unit)
        return nullptr;
    return value;
}

void addStats(json& event, const std::vector<ProgramLog>& programs, bool verify)
{
    json rows = json::array();
    uint64_t sum = 0;
    size_t seen = 0;
    for (const auto& p : programs) {
        std::string_view text;
        if (!p.buffer.empty() && !p.rc)
            text = {p.buffer.data(), strnlen(p.buffer.data(), p.buffer.size())};
        const auto us = statValue(text, "verification time "sv, " usec"sv);
        if (!us.is_null()) {
            ++seen;
            sum += us.get<uint64_t>();
        }
        rows.push_back({{"name", bpf_program__name(p.prog)}, {"verify_us", us},
                        {"processed_insns", statValue(text, "processed "sv, " insns"sv)},
                        {"log_setup_rc", verify ? json(p.rc) : json(nullptr)},
                        {"log_bytes", text.size()}});
    }
    event["verify_requested"] = verify;
    event["verify_count"] = seen;
    event["verify_us"] = seen && seen == programs.size() && event["rc"] == 0 ? json(sum) : json(nullptr);
    event["programs"] = std::move(rows);
}
} // namespace

extern "C" bpf_object* __wrap_bpf_object__open_file(const char* path, const bpf_object_open_opts* opts)
{
    return timedPointer("open_file", [&] { return __real_bpf_object__open_file(path, opts); });
}

extern "C" btf* __wrap_btf__load_vmlinux_btf()
{
    return timedPointer("load_vmlinux_btf", __real_btf__load_vmlinux_btf);
}

extern "C" int __wrap_bpf_object__load(bpf_object* obj)
{
    if (output() < 0) return __real_bpf_object__load(obj);
    const char* env = std::getenv("JOBLENS_PROFILE_IO_VERIFY");
    const bool verify = env && std::string_view(env) == "1";
    const auto& programs = prepareLogs(obj, verify);
    const Timer timer;
    const int rc = __real_bpf_object__load(obj);
    const int saved = errno;
    auto event = timer.finish("load", rc);
    addStats(event, programs, verify);
    emit(std::move(event));
    errno = saved;
    return rc;
}

extern "C" bpf_link* __wrap_bpf_program__attach(const bpf_program* program)
{
    return timedPointer("attach", [&] { return __real_bpf_program__attach(program); }, program);
}

extern "C" bpf_link* __wrap_bpf_program__attach_trace(const bpf_program* program)
{
    return timedPointer("attach_trace", [&] { return __real_bpf_program__attach_trace(program); }, program);
}

extern "C" void __wrap_bpf_object__close(bpf_object* obj)
{
    if (output() < 0) return __real_bpf_object__close(obj);
    const Timer timer;
    __real_bpf_object__close(obj);
    const int saved = errno;
    emit(timer.finish("close", 0));
    std::lock_guard<std::mutex> lock(logMutex);
    logs.erase(obj);
    errno = saved;
}
