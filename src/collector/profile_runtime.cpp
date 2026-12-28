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
#include "collector/profile_runtime.hpp"

#include "common/ebpf_common.hpp"
#include "common/procfs.hpp"
#include "core/liveness.hpp"
#include "core/output_context.hpp"
#include "ebpf/profile_observation.h"

#include <bpf/bpf.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <unistd.h>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <map>
#include <sstream>
#include <thread>

namespace profile {
namespace {
constexpr size_t max_bindings = 16;
constexpr size_t max_private_map_bytes = 16 * 1024 * 1024;
constexpr unsigned max_links = 128;
std::atomic<uint64_t> generations{0};

uint64_t load(const u64& v) noexcept { return __atomic_load_n(&v, __ATOMIC_SEQ_CST); }
void store(u64& v, u64 n) noexcept { __atomic_store_n(&v, n, __ATOMIC_SEQ_CST); }

struct Executable {
    dev_t dev;
    ino_t ino;
    bool operator==(const Executable& rhs) const { return dev == rhs.dev && ino == rhs.ino; }
};

Executable nativeExecutable(pid_t pid)
{
    const auto path = "/proc/" + std::to_string(pid) + "/exe";
    int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) throw CaptureError("not_bound", "member executable cannot be verified");
    struct stat inode{};
    unsigned char elf[20]{};
    const bool ok = fstat(fd, &inode) == 0 && pread(fd, elf, sizeof(elf), 0) == sizeof(elf);
    close(fd);
    if (!ok || std::memcmp(elf, "\x7f" "ELF", 4) != 0 || elf[4] != 2 || elf[5] != 1 ||
        elf[18] != 62 || elf[19] != 0) {
        throw CaptureError("unsupported", "member is not a verified native x86-64 ELF process");
    }
    return {inode.st_dev, inode.st_ino};
}

void reuse(bpf_object* object, const char* name)
{
    const auto pin = std::string(JOBLENS_BPF_PIN_ROOT) + '/' + name;
    int fd = bpf_obj_get(pin.c_str());
    if (fd < 0) throw CaptureError("not_bound", std::string("attribution map unavailable: ") + name);
    bpf_map* map = bpf_object__find_map_by_name(object, name);
    bpf_map_info info{};
    __u32 size = sizeof(info);
    const bool match = map && bpf_obj_get_info_by_fd(fd, &info, &size) == 0 &&
        info.type == bpf_map__type(map) && info.key_size == bpf_map__key_size(map) &&
        info.value_size == bpf_map__value_size(map) && info.max_entries == bpf_map__max_entries(map);
    int err = match ? bpf_map__reuse_fd(map, fd) : -EINVAL;
    close(fd);
    if (err) throw CaptureError("not_bound", std::string("incompatible attribution map: ") + name);
}

bool sameSnapshot(const Job& a, const Job& b)
{
    if (pid_identities_of(a).size() > PROFILE_MAX_MEMBERS || pid_identities_of(b).size() > PROFILE_MAX_MEMBERS) return false;
    auto members_a = pid_identities_of(a);
    auto members_b = pid_identities_of(b);
    auto order = [](const ProcessIdentity& p, const ProcessIdentity& q) { return p.pid < q.pid; };
    std::sort(members_a.begin(), members_a.end(), order);
    std::sort(members_b.begin(), members_b.end(), order);
    return manager_of(a) == manager_of(b) && members_a == members_b &&
           a.subtype_name == b.subtype_name && a.subtype == b.subtype &&
           a.clusterName == b.clusterName && a.clusterTag == b.clusterTag && a.JobNativeID == b.JobNativeID;
}

const std::string& runPrefix()
{
    static const std::string prefix = [] {
        uint64_t entropy = 0;
        if (getrandom(&entropy, sizeof(entropy), GRND_NONBLOCK) != sizeof(entropy)) entropy = monotonicNs();
        return std::to_string(getpid()) + ':' + std::to_string(entropy);
    }();
    return prefix;
}
} // namespace

uint64_t monotonicNs() noexcept
{
    struct timespec now{};
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) return 0;
    return uint64_t(now.tv_sec) * 1000000000ull + uint64_t(now.tv_nsec);
}

struct BpfCapture::Impl {
    bpf_object* object = nullptr;
    std::vector<bpf_link*> links;
    profile_control* control = nullptr;
    size_t control_size = 0;
    uint64_t id = 0;
    unsigned cpus = 0;
    std::vector<ProcessIdentity> members;
    std::vector<Executable> executables;
    ProcessIdentity manager;
    uint64_t begin = 0, begin_earliest = 0, armed = 0, armed_earliest = 0, deadline = 0;
    bool final_sealed = false;
    std::optional<Window> sealing;
    bool read_allowed = false;

    ~Impl() {
        if (control) store(control->live, 2);
        for (auto it = links.rbegin(); it != links.rend(); ++it) {
            if (bpf_link__destroy(*it) != 0) spdlog::error("profile: link detach failed; gate closed");
        }
        if (control) munmap(control, control_size);
        bpf_object__close(object);
    }
};

BpfCapture::BpfCapture(const Job& job, uint64_t generation, std::string_view filename,
                       const std::vector<std::string_view>& programs)
    : impl_(std::make_unique<Impl>())
{
#if !defined(__x86_64__) || defined(__ILP32__)
    throw CaptureError("unsupported", "profile collectors require native x86-64");
#endif
    if (sysconf(_SC_CLK_TCK) != 100) throw CaptureError("unsupported", "unexpected USER_HZ");
    const int cpu_count = libbpf_num_possible_cpus();
    if (cpu_count < 1 || cpu_count > 512) throw CaptureError("unsupported", "CPU count exceeds capture budget");
    impl_->cpus = static_cast<unsigned>(cpu_count);
    impl_->id = generation;
    impl_->manager = manager_of(job);
    impl_->members = pid_identities_of(job);
    if (impl_->members.empty() || impl_->members.size() > PROFILE_MAX_MEMBERS || !impl_->manager.complete()) {
        throw CaptureError("not_bound", "incomplete job process set or member limit exceeded");
    }
    std::sort(impl_->members.begin(), impl_->members.end(),
              [](const auto& a, const auto& b) { return a.pid < b.pid; });
    if (auto dup = std::adjacent_find(impl_->members.begin(), impl_->members.end(),
                                     [](const auto& a, const auto& b) { return a.pid == b.pid; });
        dup != impl_->members.end()) throw CaptureError("not_bound", "ambiguous member PID");

    // Read identities before opening link resources, then again before publish.
    const auto boot = read_boot_id();
    const auto liveness = make_proc_liveness_probe("/proc", boot);
    auto verify = [&](const ProcessIdentity& p) {
        if (verify_process_identity(p, boot, liveness).state != LivenessState::Alive) {
            throw CaptureError("not_bound", "member identity is not live and verified");
        }
    };
    verify(impl_->manager);
    for (const auto& m : impl_->members) {
        verify(m);
        impl_->executables.push_back(nativeExecutable(m.pid));
    }

    const auto path = EbpfCommon::resolve_bpf_obj(std::string(filename));
    if (path.empty()) throw CaptureError("unsupported", "BPF object is absent");
    auto* object = bpf_object__open_file(path.c_str(), nullptr);
    if (!object || libbpf_get_error(object)) throw CaptureError("unsupported", "could not open BPF object");
    impl_->object = object;
    bpf_program* p = nullptr;
    bpf_object__for_each_program(p, object) {
        std::string_view name(bpf_program__name(p));
        const bool used = name == "profile_exec" || name == "profile_exit" || name == "profile_fork" ||
                          std::find(programs.begin(), programs.end(), name) != programs.end();
        if (int err = bpf_program__set_autoload(p, used); err != 0) {
            throw CaptureError("unsupported", "could not select BPF programs: " + std::to_string(err));
        }
    }
    auto* stats = bpf_object__find_map_by_name(object, "profile_stats");
    if (!stats || bpf_map__type(stats) != BPF_MAP_TYPE_PERCPU_ARRAY || bpf_map__max_entries(stats) != 2 ||
        (size_t(bpf_map__value_size(stats)) + 7) / 8 * 8 * impl_->cpus * 2 > max_private_map_bytes) {
        throw CaptureError("unsupported", "profile counter allocation exceeds policy");
    }
    auto* control = bpf_object__find_map_by_name(object, "profile_ctl");
    if (!control || bpf_map__type(control) != BPF_MAP_TYPE_ARRAY || bpf_map__key_size(control) != sizeof(u32) ||
        bpf_map__value_size(control) != sizeof(profile_control) || bpf_map__max_entries(control) != 1 ||
        !(bpf_map__map_flags(control) & BPF_F_MMAPABLE)) {
        throw CaptureError("unsupported", "profile control layout mismatch; install matching BPF objects");
    }
    reuse(object, JOBLENS_PID2JOB_MAP_NAME);
    reuse(object, JOBLENS_CGROUP2JOB_MAP_NAME);
    if (const int err = bpf_object__load(object); err != 0) {
        throw CaptureError("unsupported", "BPF load failed: " + std::to_string(err));
    }
    const long page = sysconf(_SC_PAGESIZE);
    if (page <= 0 || static_cast<size_t>(page) < sizeof(profile_control)) {
        throw CaptureError("unsupported", "invalid page size for mapped capture control");
    }
    impl_->control_size = static_cast<size_t>(page);
    void* mapped = mmap(nullptr, impl_->control_size, PROT_READ | PROT_WRITE, MAP_SHARED, mapFd("profile_ctl"), 0);
    if (mapped == MAP_FAILED) throw CaptureError("unsupported", "capture control mmap failed");
    impl_->control = static_cast<profile_control*>(mapped);
    store(impl_->control->seq, 1);
    for (u32 i = 0; i < impl_->members.size(); ++i) {
        const auto& m = impl_->members[i];
        u32 pid = m.pid;
        const profile_expected_member expected{job.JobID, m.start_ticks, i, 0};
        if (bpf_map_update_elem(mapFd("profile_members"), &pid, &expected, BPF_NOEXIST) != 0) {
            throw CaptureError("not_bound", "could not initialize verified member map");
        }
    }
    addLink(bpf_program__attach(program("profile_exec")));
    addLink(bpf_program__attach(program("profile_exit")));
}

BpfCapture::~BpfCapture() = default;

void BpfCapture::prepare(const Job& job) const
{
    const auto boot = read_boot_id();
    const auto liveness = make_proc_liveness_probe("/proc", boot);
    if (verify_process_identity(impl_->manager, boot, liveness).state != LivenessState::Alive) {
        throw CaptureError("not_bound", "manager changed during attach");
    }
    const int pidmap = mapFd(JOBLENS_PID2JOB_MAP_NAME);
    const int cgmap = mapFd(JOBLENS_CGROUP2JOB_MAP_NAME);
    for (size_t i = 0; i < impl_->members.size(); ++i) {
        const auto& m = impl_->members[i];
        const u32 pid = m.pid;
        u64 id = 0;
        if (verify_process_identity(m, boot, liveness).state != LivenessState::Alive ||
            !(nativeExecutable(m.pid) == impl_->executables[i]) ||
            bpf_map_lookup_elem(pidmap, &pid, &id) != 0 || id != job.JobID) {
            throw CaptureError("not_bound", "member identity or pid2job changed during attach");
        }
        const auto cg = read_proc_cgroup_path("/proc", m.pid, "/sys/fs/cgroup");
        if (!cg.empty()) {
            struct stat sb{};
            if (::stat(cg.c_str(), &sb) != 0) throw CaptureError("not_bound", "member cgroup cannot be verified");
            const u64 cgid = sb.st_ino;
            u64 cjob = 0;
            if (bpf_map_lookup_elem(cgmap, &cgid, &cjob) == 0 && cjob != job.JobID) {
                throw CaptureError("not_bound", "member cgroup belongs to a different job");
            }
        }
    }
}

void BpfCapture::watchForks()
{
    addLink(bpf_program__attach(program("profile_fork")));
}

void BpfCapture::start() noexcept
{
    impl_->begin_earliest = monotonicNs();
    u64 expected = 0;
    (void)__atomic_compare_exchange_n(&impl_->control->live, &expected, 1, false,
                                     __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST);
    impl_->begin = monotonicNs();
}
bool BpfCapture::armTimed(uint64_t duration_ns) noexcept
{
    auto& p = *impl_;
    p.armed_earliest = p.begin_earliest = monotonicNs();
    if (!p.begin_earliest || !duration_ns || UINT64_MAX - p.begin_earliest < duration_ns) return false;
    p.deadline = p.begin_earliest + duration_ns;
    store(p.control->deadline_ns, p.deadline);
    u64 expected = 0;
    if (!__atomic_compare_exchange_n(&p.control->live, &expected, 1, false,
                                     __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) return false;
    p.armed = p.begin = monotonicNs();
    if (!p.begin || p.begin >= p.deadline) { revoke(); return false; }
    return true;
}

uint64_t BpfCapture::beginEarliest() const noexcept { return impl_->armed_earliest; }
uint64_t BpfCapture::beginLatest() const noexcept { return impl_->armed; }
uint64_t BpfCapture::deadline() const noexcept { return impl_->deadline; }

std::optional<Window> BpfCapture::finalWindow(uint64_t end_ns) noexcept
{
    auto& p = *impl_;
    if (!p.deadline || valid() || !end_ns) return std::nullopt;
    if (!p.sealing) {
        if (p.final_sealed) return std::nullopt;
        const auto seq = load(p.control->seq);
        const auto end = std::min(end_ns, p.deadline);
        if (end < p.begin_earliest) return std::nullopt;
        p.sealing = Window{unsigned(seq & 1), seq, std::min(p.begin, end), end, p.begin_earliest, end};
        p.final_sealed = true;
    }
    // Revoke happened before this load. A racing claimant may still bump the
    // count but rechecks live before accessing counters, so cannot write here.
    if (load(p.control->writers[p.sealing->bank])) return std::nullopt;
    p.read_allowed = true;
    return p.sealing;
}

bool BpfCapture::tailRead() const noexcept { return impl_->final_sealed && !impl_->sealing; }

bool BpfCapture::quiet() const noexcept
{
    auto& ctl = *impl_->control;
    return !valid() && !load(ctl.activities) && !load(ctl.writers[0]) && !load(ctl.writers[1]);
}

bool BpfCapture::detachLinks() noexcept
{
    revoke();
    bool released = true;
    for (auto it = impl_->links.rbegin(); it != impl_->links.rend(); ++it)
        if (bpf_link__destroy(*it) != 0) released = false;
    impl_->links.clear();
    return released;
}

void BpfCapture::revoke() noexcept { store(impl_->control->live, 2); }
void BpfCapture::invalidate() noexcept { revoke(); }
bool BpfCapture::valid() const noexcept { return load(impl_->control->live) == 1; }
uint64_t BpfCapture::issues() const noexcept { return load(impl_->control->issues); }
const std::vector<ProcessIdentity>& BpfCapture::members() const { return impl_->members; }
uint64_t BpfCapture::generation() const { return impl_->id; }
unsigned BpfCapture::cpuCount() const { return impl_->cpus; }

bpf_program* BpfCapture::program(std::string_view name) const
{
    auto* p = bpf_object__find_program_by_name(impl_->object, std::string(name).c_str());
    if (!p || bpf_program__fd(p) < 0) throw CaptureError("unsupported", "BPF program unavailable: " + std::string(name));
    return p;
}

int BpfCapture::mapFd(std::string_view name) const
{
    int fd = bpf_object__find_map_fd_by_name(impl_->object, std::string(name).c_str());
    if (fd < 0) throw CaptureError("unsupported", "BPF map unavailable: " + std::string(name));
    return fd;
}

void BpfCapture::addLink(bpf_link* link)
{
    const long err = link ? libbpf_get_error(link) : (errno != 0 ? -errno : -EINVAL);
    if (err != 0) throw CaptureError("unsupported", "BPF attach failed: " + std::to_string(err));
    std::unique_ptr<bpf_link, decltype(&bpf_link__destroy)> pending(link, bpf_link__destroy);
    if (impl_->links.size() >= max_links) throw CaptureError("not_bound", "link quota exceeded");
    impl_->links.push_back(link);
    (void)pending.release();
}

std::optional<Window> BpfCapture::window()
{
    if (!valid()) return std::nullopt;
    const auto& ctrl = *impl_->control;
    if (!impl_->sealing) {
        const auto seq = load(ctrl.seq);
        const auto now = monotonicNs();
        if (!now || now <= impl_->begin || (impl_->deadline && now >= impl_->deadline)) return std::nullopt;
        store(impl_->control->seq, seq + 1);
        const auto read_after = monotonicNs();
        const auto after = impl_->deadline ? std::min(impl_->deadline, read_after) : read_after;
        impl_->sealing = Window{unsigned(seq & 1), seq, impl_->begin, after, impl_->begin_earliest, now};
        impl_->begin = after;
        impl_->begin_earliest = now;
    }
    const auto w = *impl_->sealing;
    if (load(ctrl.writers[w.bank]) != 0) return std::nullopt;
    impl_->read_allowed = true;
    return w;
}

void BpfCapture::readBankBytes(unsigned bank, std::string_view map, size_t size, void* data)
{
    if (!impl_->read_allowed || !impl_->sealing || impl_->sealing->bank != bank) {
        throw CaptureError("partial", "attempt to read an unsealed counter bank");
    }
    auto* m = bpf_object__find_map_by_name(impl_->object, std::string(map).c_str());
    if (!m || bpf_map__value_size(m) != size || size % 8 != 0 ||
        bpf_map__type(m) != BPF_MAP_TYPE_PERCPU_ARRAY || bpf_map__max_entries(m) != 2) {
        throw CaptureError("partial", "counter map layout mismatch");
    }
    const u32 key = bank;
    const int fd = bpf_map__fd(m);
    if (bpf_map_lookup_elem(fd, &key, data) != 0) throw CaptureError("partial", "counter read failed");
    const std::vector<uint64_t> zero(size / 8 * cpuCount(), 0);
    if (bpf_map_update_elem(fd, &key, zero.data(), BPF_EXIST) != 0) {
        throw CaptureError("partial", "counter reset failed; window not advanced");
    }
    impl_->sealing.reset();
    impl_->read_allowed = false;
}

struct Bindings::Impl {
    struct Slot {
        BindingView view;
        bool dirty = false;
        bool removed = false;
    };
    Factory make;
    std::mutex mutex;
    std::condition_variable cv;
    bool closing = false;
    std::map<uint64_t, Slot> slots;
    std::thread worker;

    explicit Impl(Factory f) : make(std::move(f)), worker([this]{ run(); }) {}

    void run() {
        for (;;) {
            std::shared_ptr<BpfCapture> retired;
            BindingView next;
            {
                std::unique_lock lock(mutex);
                auto ready = [&] { return std::find_if(slots.begin(), slots.end(), [](const auto& p) { return p.second.dirty; }); };
                cv.wait(lock, [&] { return closing || ready() != slots.end(); });
                if (closing) return;
                auto it = ready();
                retired = std::move(it->second.view.probe);
                if (it->second.removed) {
                    slots.erase(it);
                } else {
                    it->second.dirty = false;
                    next = it->second.view;
                }
            }
            retired.reset();
            if (!next.generation) continue;
            try {
                next.probe = make(next.job, next.generation);
                if (!next.probe) throw CaptureError("not_bound", "no probe produced");
                next.probe->prepare(next.job);
                next.state = "observed";
                next.reason.clear();
            } catch (const CaptureError& e) {
                next.probe.reset();
                next.state = e.state;
                next.reason = e.what();
            } catch (const std::exception& e) {
                next.probe.reset();
                next.state = "not_bound";
                next.reason = e.what();
            }
            {
                std::lock_guard lock(mutex);
                auto it = slots.find(next.job.JobID);
                if (closing || it == slots.end() || it->second.removed ||
                    it->second.view.generation != next.generation) continue;
                if (next.probe) next.probe->start();
                it->second.view = std::move(next);
            }
        }
    }

    BindingView snapshot(Slot& slot) {
        auto result = slot.view;
        if (result.probe && !result.probe->valid()) {
            result.probe.reset();
            result.state = "partial";
            result.reason = "member exec or exit invalidated the binding";
            // Drain/destroy the old resources on the worker, never on a
            // scheduler callback. Re-verify the current execution before
            // publishing any replacement; an exited member fails closed.
            slot.view.generation = ++generations;
            slot.view.state = "pending";
            slot.view.reason = "revalidating after member exec or exit";
            slot.dirty = true;
            cv.notify_one();
        }
        return result;
    }
};

Bindings::Bindings(Factory factory) : impl_(std::make_unique<Impl>(std::move(factory))) {}
Bindings::~Bindings() { stop(); }

void Bindings::update(const Job& job)
{
    if (!job.JobID) return;
    auto& impl = *impl_;
    std::lock_guard lock(impl.mutex);
    if (impl.closing) return;
    auto it = impl.slots.find(job.JobID);
    if (it == impl.slots.end()) {
        if (impl.slots.size() >= max_bindings) return;
        it = impl.slots.try_emplace(job.JobID).first;
    } else if (!it->second.removed && sameSnapshot(it->second.view.job, job) &&
               (it->second.view.probe ? it->second.view.probe->valid() : it->second.view.state != "not_bound")) {
        return;
    }
    auto& slot = it->second;
    if (slot.view.probe) slot.view.probe->revoke();
    slot.view.job = job;
    slot.view.generation = ++generations;
    slot.view.state = "pending";
    slot.view.reason = "waiting for verified attach";
    slot.removed = false;
    slot.dirty = true;
    impl.cv.notify_one();
}

void Bindings::remove(const Job& job)
{
    auto& impl = *impl_;
    std::lock_guard lock(impl.mutex);
    auto it = impl.slots.find(job.JobID);
    if (it == impl.slots.end()) return;
    if (it->second.view.probe) it->second.view.probe->revoke();
    it->second.removed = it->second.dirty = true;
    impl.cv.notify_one();
}

void Bindings::stop()
{
    auto& impl = *impl_;
    {
        std::lock_guard lock(impl.mutex);
        impl.closing = true;
        for (auto& p : impl.slots) {
            if (p.second.view.probe) p.second.view.probe->revoke();
        }
    }
    impl.cv.notify_one();
    if (impl.worker.joinable()) impl.worker.join();
    decltype(impl.slots) retired;
    {
        std::lock_guard lock(impl.mutex);
        retired.swap(impl.slots);
    }
}

std::optional<BindingView> Bindings::get(uint64_t jobid)
{
    auto& impl = *impl_;
    std::lock_guard lock(impl.mutex);
    auto it = impl.slots.find(jobid);
    if (it == impl.slots.end() || it->second.removed) return std::nullopt;
    if (it->second.dirty) {
        const auto& view = it->second.view;
        return BindingView{view.job, view.generation, {}, view.state, view.reason};
    }
    return impl.snapshot(it->second);
}

std::vector<BindingView> Bindings::all()
{
    auto& impl = *impl_;
    std::lock_guard lock(impl.mutex);
    std::vector<BindingView> out;
    for (auto& p : impl.slots) {
        auto& slot = p.second;
        if (slot.removed) continue;
        const auto& view = slot.view;
        out.push_back(slot.dirty ? BindingView{view.job, view.generation, {}, view.state, view.reason}
                                 : impl.snapshot(slot));
    }
    return out;
}

bool matchesBinding(const Job& job, const BindingView& view)
{
    return job.JobID == view.job.JobID && sameSnapshot(job, view.job);
}

nlohmann::json record(std::string_view schema, std::string_view kind, const BindingView& view,
                      std::string_view collector, std::string_view backend, const Window& w)
{
    nlohmann::json data = {
        {"schema", schema}, {"kind", kind}, {"job_id", std::to_string(view.job.JobID)},
        {"collector", collector}, {"capture_id", runPrefix() + ':' + std::to_string(view.generation)},
        {"window_seq", std::to_string(w.seq)}, {"backend", backend},
        {"observed_begin_ns", w.seq ? nlohmann::json(std::to_string(w.begin_ns)) : nlohmann::json(nullptr)},
        {"observed_end_ns", w.seq ? nlohmann::json(std::to_string(w.end_ns)) : nlohmann::json(nullptr)},
        {"coverage_state", w.seq && view.probe && (!view.probe->valid() || view.probe->issues()) ? "partial" : view.state}
    };
    if (w.begin_earliest_ns && w.end_earliest_ns) {
        data["window_boundary_bounds_ns"] = {
            {"begin_earliest", std::to_string(w.begin_earliest_ns)}, {"begin_latest", std::to_string(w.begin_ns)},
            {"end_earliest", std::to_string(w.end_earliest_ns)}, {"end_latest", std::to_string(w.end_ns)}
        };
    }
    if (!view.reason.empty()) data["reason"] = view.reason;
    if (view.probe && view.probe->issues()) data["kernel_quality_flags"] = std::to_string(view.probe->issues());
    return data;
}

std::optional<ObservationWindow> observation(uint64_t begin_ns, uint64_t end_ns) noexcept
{
    if (!begin_ns || end_ns < begin_ns || end_ns > uint64_t(INT64_MAX)) return std::nullopt;
    using Clock = std::chrono::steady_clock;
    return ObservationWindow{Clock::time_point(std::chrono::nanoseconds(begin_ns)),
                             Clock::time_point(std::chrono::nanoseconds(end_ns))};
}

std::optional<ObservationWindow> observation(const Window& w, uint64_t first, uint64_t last) noexcept
{
    if (!w.seq || !w.begin_earliest_ns) return std::nullopt;
    return observation(first ? std::min(w.begin_earliest_ns, first) : w.begin_earliest_ns,
                       std::max(w.end_ns, last));
}

void emit(OutputContext& output, const nlohmann::json& data, std::optional<ObservationWindow> observed)
{
    if (output.enabled("document")) (void)output.emit("document", Document{data}, observed);
    if (output.enabled("text")) (void)output.emit("text", Text{data.dump() + '\n'});
}
} // namespace profile
