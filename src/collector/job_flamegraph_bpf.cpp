// SPDX-License-Identifier: Apache-2.0 AND BSD-2-Clause
// The CPU-clock attachment helper adapts BCC libbpf-tools/profile.c from
// c31a1ca305f787ba53e001ead45ebf65233a32cf under its BSD-2-Clause option.
// Copyright (c) 2022 LG Electronics; based on BCC profile by Brendan Gregg
// and others. See licenses/BCC-profile.BSD-2-Clause for conditions/disclaimer.
#include "collector/job_flamegraph_bpf.hpp"

#include "common/ebpf_common.hpp"
#include "ebpf/job_pid_track.h"

#include <bpf/bpf.h>
#include <linux/perf_event.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <cerrno>
#include <fstream>
#include <stdexcept>
#include <system_error>

namespace joblens::flamegraph {
namespace {
constexpr size_t prune_batch = 512;

class Fd {
public:
    explicit Fd(int fd) : fd_(fd) {}
    ~Fd() { if (fd_ >= 0) close(fd_); }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    int get() const { return fd_; }
    void release() { fd_ = -1; }
private:
    int fd_;
};

using Link = std::unique_ptr<bpf_link, decltype(&bpf_link__destroy)>;
using Object = std::unique_ptr<bpf_object, decltype(&bpf_object__close)>;
using Ring = std::unique_ptr<ring_buffer, decltype(&ring_buffer__free)>;

[[noreturn]] void fail(int code, const std::string& operation)
{
    throw std::system_error(code > 0 ? code : EIO, std::generic_category(), operation);
}

void check(int result, const std::string& operation)
{
    if (result < 0) fail(-result, operation);
}

Link link_for(bpf_link* raw, const std::string& operation)
{
    if (!raw) fail(errno, operation);
    if (long error = libbpf_get_error(raw)) fail(static_cast<int>(-error), operation);
    return Link(raw, &bpf_link__destroy);
}

bpf_map* map_required(bpf_object* obj, const char* name)
{
    auto* map = bpf_object__find_map_by_name(obj, name);
    if (!map) throw std::runtime_error(std::string("missing BPF map ") + name);
    return map;
}

void reuse_attribution(bpf_object* obj, const char* name)
{
    const std::string pin = std::string(JOBLENS_BPF_PIN_ROOT) + '/' + name;
    Fd fd(bpf_obj_get(pin.c_str()));
    if (fd.get() < 0) fail(errno, "open existing JobLens pin " + pin);
    bpf_map_info info{};
    uint32_t len = sizeof(info);
    check(bpf_obj_get_info_by_fd(fd.get(), &info, &len), "inspect pin " + pin);
    auto* map = map_required(obj, name);
    if (info.type != bpf_map__type(map) || info.key_size != bpf_map__key_size(map) ||
        info.value_size != bpf_map__value_size(map) || info.max_entries != bpf_map__max_entries(map) ||
        info.map_flags != bpf_map__map_flags(map))
        throw std::runtime_error("incompatible existing JobLens pin " + pin);
    // libbpf duplicates the fd. Only the registry owns the pin, and the
    // profiling BPF code has no operation that writes these maps.
    check(bpf_map__reuse_fd(map, fd.get()), "reuse pin " + pin);
}

// CPU-clock loop derived from the upstream BSD-2-Clause profile loader, with
// exact online CPU enumeration, typed rollback and close-on-exec added here.
std::vector<Link> attach_cpu_clock(bpf_program* prog, uint32_t hz)
{
    std::ifstream online("/sys/devices/system/cpu/online");
    std::string online_text;
    if (!std::getline(online, online_text)) fail(errno, "read online CPU list");
    const auto cpus = online_cpus(online_text);
    perf_event_attr attr{};
    attr.size = sizeof(attr);
    attr.type = PERF_TYPE_SOFTWARE;
    attr.config = PERF_COUNT_SW_CPU_CLOCK;
    attr.freq = 1;
    attr.sample_freq = hz;
    attr.disabled = 1;
    std::vector<Link> links;
    links.reserve(cpus.size());
    for (int cpu : cpus) {
        Fd fd(static_cast<int>(syscall(__NR_perf_event_open, &attr, -1, cpu, -1, PERF_FLAG_FD_CLOEXEC)));
        if (fd.get() < 0) fail(errno, "open CPU-clock perf event on CPU " + std::to_string(cpu));
        const auto operation = "attach CPU-clock perf event on CPU " + std::to_string(cpu);
        auto link = link_for(bpf_program__attach_perf_event(prog, fd.get()), operation);
        fd.release(); // the successful libbpf link owns this perf fd
        links.emplace_back(std::move(link));
    }
    return links;
}

uint64_t monotonic_ns()
{
    timespec ts{};
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) fail(errno, "read monotonic clock");
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}
} // namespace

struct KernelCapture::Impl {
    Object obj{nullptr, &bpf_object__close};
    Ring ring{nullptr, &ring_buffer__free};
    std::vector<Link> links; // destroy links before ring and object
    int jobs = -1;
    int members = -1;
    int stats = -1;
    int pending = -1;
    int locator = -1;
    uint32_t cursor = 0;
    bool cursor_set = false;
    std::vector<jf_pending_key> keys;
    std::vector<jf_sample> values;
};

KernelCapture::KernelCapture(const Options& options, uint64_t ns_per_tick,
                             ring_buffer_sample_fn callback, void* context)
    : impl_(std::make_unique<Impl>())
{
    auto& p = *impl_;
    const bool oncpu = options.mode == Mode::OnCpu;
    const auto path = EbpfCommon::resolve_bpf_obj("job_flamegraph.bpf.o");
    if (path.empty()) throw std::runtime_error("job_flamegraph.bpf.o not found");
    auto* obj = bpf_object__open_file(path.c_str(), nullptr);
    if (!obj) fail(errno, "open job_flamegraph.bpf.o");
    if (long error = libbpf_get_error(obj)) fail(static_cast<int>(-error), "open job_flamegraph.bpf.o");
    p.obj.reset(obj);

    bpf_program* prog = nullptr;
    bpf_object__for_each_program(prog, obj) {
        const std::string_view name(bpf_program__name(prog));
        const bool load = oncpu ? name == "jf_oncpu" : name == "jf_switch" || name == "jf_exit";
        check(bpf_program__set_autoload(prog, load), "select flamegraph BPF hooks");
    }
    if (oncpu) {
        for (const char* name : {"jf_pending", "jf_locator", "jf_last_start"})
            check(bpf_map__set_autocreate(map_required(obj, name), false), "disable unused OFF map");
    } else {
        check(bpf_map__set_max_entries(map_required(obj, "jf_pending"), options.pending_limit),
              "size OFF pending map");
        p.keys.resize(prune_batch);
        p.values.resize(prune_batch);
    }
    reuse_attribution(obj, JOBLENS_PID2JOB_MAP_NAME);
    reuse_attribution(obj, JOBLENS_CGROUP2JOB_MAP_NAME);
    check(bpf_object__load(obj), "load job_flamegraph.bpf.o");

    const auto map_fd = [&](const char* name) {
        const int value = bpf_map__fd(map_required(obj, name));
        check(value, std::string("open loaded map ") + name);
        return value;
    };
    p.jobs = map_fd("jf_jobs");
    p.members = map_fd("jf_verified");
    p.stats = map_fd("jf_stats");
    if (!oncpu) {
        p.pending = map_fd("jf_pending");
        p.locator = map_fd("jf_locator");
    }
    const uint32_t zero = 0;
    const jf_config cfg{ns_per_tick, options.min_block_us * 1000ULL,
                        1000000000ULL / options.max_offcpu_per_cpu};
    check(bpf_map_update_elem(map_fd("jf_cfg"), &zero, &cfg, BPF_ANY), "set sampler config");
    p.ring.reset(ring_buffer__new(map_fd("jf_ring"), callback, context, nullptr));
    if (!p.ring) fail(errno, "map private profiling ring");

    auto required_program = [obj](const char* name) {
        auto* target = bpf_object__find_program_by_name(obj, name);
        if (!target) throw std::runtime_error(std::string("missing BPF program ") + name);
        return target;
    };
    if (oncpu) {
        p.links = attach_cpu_clock(required_program("jf_oncpu"), options.sample_hz);
    } else {
        p.links.reserve(2);
        for (const char* name : {"jf_exit", "jf_switch"}) {
            const auto operation = std::string("attach flamegraph tracepoint ") + name;
            p.links.push_back(link_for(bpf_program__attach(required_program(name)), operation));
        }
    }
}

KernelCapture::~KernelCapture() = default;

int KernelCapture::publish_job(uint64_t job, const jf_active& binding)
{
    return bpf_map_update_elem(impl_->jobs, &job, &binding, BPF_ANY);
}
int KernelCapture::remove_job(uint64_t job)
{
    return bpf_map_delete_elem(impl_->jobs, &job);
}
int KernelCapture::publish_member(const jf_member_key& key, const jf_member& member)
{
    return bpf_map_update_elem(impl_->members, &key, &member, BPF_ANY);
}
int KernelCapture::remove_member(const jf_member_key& key)
{
    return bpf_map_delete_elem(impl_->members, &key);
}
int KernelCapture::add_counters(uint64_t cookie)
{
    const jf_losses zero{};
    return bpf_map_update_elem(impl_->stats, &cookie, &zero, BPF_NOEXIST);
}
int KernelCapture::remove_counters(uint64_t cookie)
{
    return bpf_map_delete_elem(impl_->stats, &cookie);
}
int KernelCapture::read_counters(uint64_t cookie, jf_losses& out) const
{
    return bpf_map_lookup_elem(impl_->stats, &cookie, &out);
}
int KernelCapture::consume()
{
    // The callback returns -ECANCELED after consuming its final admitted
    // record. libbpf publishes the consumed cursor before it returns this
    // status; works on libbpf 1.0+ without consume_n.
    return ring_buffer__consume(impl_->ring.get());
}

size_t KernelCapture::reclaim_pending(const std::function<bool(const jf_sample&)>& admitted)
{
    auto& p = *impl_;
    if (p.pending < 0) return 0;
    uint32_t count = static_cast<uint32_t>(p.keys.size());
    uint32_t next = 0;
    bpf_map_batch_opts opts{};
    opts.sz = sizeof(opts);
    const int result = bpf_map_lookup_batch(p.pending, p.cursor_set ? &p.cursor : nullptr, &next,
                                           p.keys.data(), p.values.data(), &count, &opts);
    if (result < 0 && result != -ENOENT) {
        p.cursor_set = false;
        check(result, "scan private OFF pending map");
    }
    p.cursor_set = result == 0 && count > 0;
    p.cursor = next;
    if (count == 0) return 0;
    const auto now = monotonic_ns();
    size_t reaped = 0;
    for (size_t i = 0; i < count; ++i) {
        const auto& key = p.keys[i];
        const bool live = admitted(p.values[i]);
        jf_pending_key locator{};
        const jf_pending_key* found = nullptr;
        if (live && now >= key.since_ns && (now - key.since_ns) >= 250000000) {
            const int lookup = bpf_map_lookup_elem(p.locator, &key.tid, &locator);
            if (lookup == 0) found = &locator;
            else if (lookup != -ENOENT) check(lookup, "check OFF pending locator");
        }
        if (!reap_pending(key, live, found, now)) continue;
        const int removed = bpf_map_delete_elem(p.pending, &key);
        if (removed == 0) ++reaped;
        else if (removed != -ENOENT) check(removed, "retire OFF pending payload");
    }
    return reaped;
}
} // namespace joblens::flamegraph
