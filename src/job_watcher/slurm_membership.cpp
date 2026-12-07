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
#include "job_watcher/slurm_membership.hpp"

#include "common/procfs.hpp"
#include "core/liveness.hpp"
#include "job_watcher/slurm_step.hpp"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <memory>
#include <sstream>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include <dirent.h>
#include <fcntl.h>
#include <linux/magic.h>
#include <linux/openat2.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/vfs.h>
#include <unistd.h>

namespace SlurmJob {
namespace {

class Fd {
public:
    explicit Fd(int fd = -1) : fd_(fd) {}
    ~Fd() { if (fd_ >= 0) ::close(fd_); }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    Fd(Fd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    int get() const { return fd_; }
    explicit operator bool() const { return fd_ >= 0; }
private:
    int fd_;
};

constexpr auto kDirFlags = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
constexpr auto kNoLinks = RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS;
constexpr auto kBeneath = kNoLinks | RESOLVE_BENEATH | RESOLVE_NO_XDEV;

Fd open_checked(int dir, const std::string& path, int flags, std::uint64_t resolve)
{
    // No unsafe fallback if the kernel cannot enforce the resolution flags.
    open_how how{};
    how.flags = flags;
    how.resolve = resolve;
    return Fd(static_cast<int>(::syscall(SYS_openat2, dir, path.c_str(), &how, sizeof(how))));
}

bool literal_absolute(std::string_view path)
{
    if (path.empty() || path.front() != '/' || path.size() >= 4096 ||
        path.find('\0') != std::string_view::npos) return false;
    if (path == "/") return true;
    path.remove_prefix(1);
    while (true) {
        const auto slash = path.find('/');
        const auto part = path.substr(0, slash);
        if (part.empty() || part == "." || part == "..") return false;
        if (slash == std::string_view::npos) return true;
        path.remove_prefix(slash + 1);
    }
}

// Inputs are literal paths, not paths made safe-looking by lexical normalization.
std::optional<std::string> below(const std::string& path, const std::string& root)
{
    if (path == root) return ".";
    if (path.size() > root.size() && path.compare(0, root.size(), root) == 0 &&
        path[root.size()] == '/') return path.substr(root.size() + 1);
    return std::nullopt;
}

using DirectoryId = std::pair<std::uint64_t, std::uint64_t>;

DirectoryId directory_id(int fd)
{
    struct stat st{};
    if (::fstat(fd, &st) != 0 || !S_ISDIR(st.st_mode)) return {};
    return {st.st_dev, st.st_ino};
}

Fd open_mount(const DiscoveryEnvironment& env)
{
    if (!literal_absolute(env.cgroup_root)) return Fd{};
    Fd mount = open_checked(AT_FDCWD, env.cgroup_root, kDirFlags, kNoLinks);
    struct statfs metadata{};
    if (!mount || ::fstatfs(mount.get(), &metadata) != 0 ||
        (!env.fixture_cgroup && metadata.f_type != CGROUP2_SUPER_MAGIC)) return Fd{};
    return mount;
}

Fd open_step(const DiscoveryEnvironment& env, int mount, const std::string& root,
             int* open_error = nullptr)
{
    if (open_error) *open_error = 0;
    const auto step = cgroup_step(env, root);
    if (mount < 0 || !step || step->root != root) return Fd{};
    auto dir = open_checked(mount, *below(root, env.cgroup_root), kDirFlags, kBeneath);
    if (!dir && open_error) *open_error = errno;
    return dir;
}

bool binding_current(const DiscoveryEnvironment& env, const ExecutionCgroup& binding)
{
    const auto mount = open_mount(env);
    const auto current = open_step(env, mount.get(), binding.root);
    return current && directory_id(current.get()) == DirectoryId{binding.device, binding.inode};
}

bool still_same(const DiscoveryEnvironment& env, const ProcessIdentity& identity)
{
    return identity.complete() &&
        read_process_identity(env.proc_root, read_boot_id(env.proc_root), identity.pid) == identity;
}

bool direct_anchor_current(const DiscoveryEnvironment& env, const StepAnchor& anchor,
                           const ProcessIdentity& manager, const ExecutionCgroup& binding, int step_fd)
{
    if (!still_same(env, anchor.child)) return false;
    const auto path = process_cgroup(env, anchor.child.pid);
    const auto relative = below(anchor.path, binding.root);
    if (!path || path->path != anchor.path || !relative ||
        read_proc_ppid(env.proc_root, anchor.child.pid) != manager.pid) return false;
    const auto leaf = open_checked(step_fd, *relative, kDirFlags, kBeneath);
    const auto after = process_cgroup(env, anchor.child.pid);
    return leaf && after && after->path == anchor.path &&
        read_proc_ppid(env.proc_root, anchor.child.pid) == manager.pid && still_same(env, anchor.child);
}

// A shared-daemon stepd must still be in its originally observed group. A
// scoped one must still be inside this step, not another job or a sibling.
std::optional<std::string> live_manager_path(const DiscoveryEnvironment& env,
    const ExecutionCgroup& binding, const ProcessIdentity& manager, int step_fd)
{
    if (!still_same(env, manager)) return std::nullopt;
    const auto group = process_cgroup(env, manager.pid);
    if (!group) return std::nullopt;
    if (group->step) {
        if (group->step->root != binding.root) return std::nullopt;
        const auto leaf = open_checked(step_fd, *below(group->path, binding.root), kDirFlags, kBeneath);
        if (!leaf) return std::nullopt;
    } else if (group->path.empty() || group->path != binding.manager_path_at_bind) {
        return std::nullopt;
    }
    const auto after = process_cgroup(env, manager.pid);
    if (!after || after->path != group->path || !still_same(env, manager)) return std::nullopt;
    return group->path;
}

struct ReadBudget {
    using Clock = std::chrono::steady_clock;
    const Clock::time_point deadline = Clock::now() + std::chrono::milliseconds(500);
    std::string note;
    std::size_t dirs = 0;
    std::size_t entries = 0;
    std::size_t pid_tokens = 0;
    bool exhausted = false;

    void incomplete(std::string reason) { if (note.empty()) note = std::move(reason); }
    bool stop(const char* limit = nullptr)
    {
        if (exhausted) return true;
        if (!limit && Clock::now() < deadline) return false;
        const std::string reason = std::string("step membership budget exceeded: ") + (limit ? limit : "time");
        note = note.empty() ? reason : reason + "; " + note;
        return exhausted = true;
    }
};

bool read_control(int dir, const char* name, std::string& out, ReadBudget& budget,
                  std::size_t max_bytes)
{
    const auto file = open_checked(dir, name, O_RDONLY | O_NONBLOCK | O_CLOEXEC, kBeneath);
    struct stat st{};
    if (!file || ::fstat(file.get(), &st) != 0) {
        budget.incomplete(std::string(name) + ": " + std::strerror(errno));
        return false;
    }
    if (!S_ISREG(st.st_mode)) {
        budget.incomplete(std::string(name) + ": not a cgroup control file");
        return false;
    }
    char buf[4096];
    while (!budget.stop()) {
        const auto n = ::read(file.get(), buf, sizeof(buf));
        if (n == 0) return true;
        if (n < 0) {
            if (errno == EINTR) continue;
            // In particular cgroup.procs in a threaded child can fail at read().
            budget.incomplete(std::string(name) + ": " + std::strerror(errno));
            return false;
        }
        if (out.size() + static_cast<std::size_t>(n) > max_bytes) {
            budget.incomplete(std::string(name) + ": size budget exceeded");
            return false;
        }
        out.append(buf, static_cast<std::size_t>(n));
    }
    return false;
}

struct MembershipWalk {
    struct Leaf {
        std::string relative;
        DirectoryId id;
    };
    ReadBudget budget;
    std::vector<Leaf> leaves;
    std::unordered_map<pid_t, std::size_t> pids;
    bool any_readable_list = false;

    void visit(int dir, const std::string& rel, unsigned depth)
    {
        if (budget.stop() || (++budget.dirs > 4096 && budget.stop("directories")) ||
            (depth > 64 && budget.stop("depth"))) return;
        const auto id = directory_id(dir);
        if (!id.second) {
            budget.incomplete("cannot identify cgroup directory");
            return;
        }
        const std::size_t leaf = leaves.size();
        leaves.push_back({rel, id});
        std::string content;
        if (read_control(dir, "cgroup.procs", content, budget, 1024 * 1024)) {
            any_readable_list = true;
            std::istringstream pid_list(content);
            std::string token;
            while (!budget.stop() && pid_list >> token) {
                if (++budget.pid_tokens > 131072 && budget.stop("PID entries")) break;
                pid_t pid = 0;
                const auto end = token.data() + token.size();
                const auto parsed = std::from_chars(token.data(), end, pid);
                if (parsed.ec != std::errc{} || parsed.ptr != end || pid <= 0) {
                    budget.incomplete("invalid PID in cgroup.procs");
                    continue;
                }
                const auto inserted = pids.emplace(pid, leaf);
                if (!inserted.second && inserted.first->second != leaf)
                    budget.incomplete("PID seen in multiple cgroups");
            }
        }

        if (budget.stop()) return;
        const int iteration_fd = ::fcntl(dir, F_DUPFD_CLOEXEC, 0);
        if (iteration_fd < 0) {
            budget.incomplete("cannot duplicate cgroup directory FD");
            return;
        }
        std::unique_ptr<DIR, int(*)(DIR*)> entries(::fdopendir(iteration_fd), ::closedir);
        if (!entries) {
            ::close(iteration_fd);
            budget.incomplete("cannot enumerate cgroup directory");
            return;
        }
        while (!budget.stop()) {
            errno = 0;
            const auto* entry = ::readdir(entries.get());
            if (!entry) {
                if (errno) budget.incomplete("cannot finish cgroup directory enumeration");
                break;
            }
            if (++budget.entries > 262144 && budget.stop("directory entries")) break;
            const std::string name(entry->d_name);
            if (name == "." || name == "..") continue;
            if (entry->d_type == DT_UNKNOWN) {
                struct stat st{};
                if (::fstatat(dir, name.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0) {
                    budget.incomplete("cgroup entry changed during enumeration");
                    continue;
                }
                if (!S_ISDIR(st.st_mode)) continue;
            } else if (entry->d_type != DT_DIR) {
                continue;  // does not follow a symlink, including symlinked leaves
            }
            const std::string child_rel = rel == "." ? name : rel + "/" + name;
            const auto child = open_checked(dir, name, kDirFlags, kBeneath);
            if (!child) {
                budget.incomplete("cannot open step child directory");
                continue;
            }
            visit(child.get(), child_rel, depth + 1);
        }
    }
};

enum class MembershipCheck { Inside, Outside, Unknown };

// Bracket the proc cgroup and directory reads with the same full PID identity.
// An enumerated PID must still be in the directory that listed it. An old
// triple may survive an incomplete list only if it still belongs to this step.
MembershipCheck check_member(const DiscoveryEnvironment& env, int dir,
    const std::string& root, const ProcessIdentity& identity, const MembershipWalk::Leaf* listed)
{
    if (!identity.complete()) return MembershipCheck::Unknown;
    const auto first = process_cgroup(env, identity.pid);
    if (!first) return MembershipCheck::Unknown;
    const auto relative = below(first->path, root);
    if (relative) {
        const auto leaf = open_checked(dir, *relative, kDirFlags, kBeneath);
        if (!leaf || (listed && (listed->relative != *relative || listed->id != directory_id(leaf.get()))))
            return MembershipCheck::Unknown;
    }
    const auto last = process_cgroup(env, identity.pid);
    if (!last || last->path != first->path || !still_same(env, identity)) return MembershipCheck::Unknown;
    return relative ? MembershipCheck::Inside : MembershipCheck::Outside;
}

std::optional<bool> read_populated(int dir, ReadBudget& budget)
{
    std::string content;
    if (!read_control(dir, "cgroup.events", content, budget, 4096)) return std::nullopt;
    std::istringstream lines(content);
    std::string line;
    std::optional<bool> populated;
    while (std::getline(lines, line)) {
        std::istringstream fields(line);
        std::string key, value, trailing;
        if (!(fields >> key) || key != "populated") continue;
        if (populated || !(fields >> value) || (value != "0" && value != "1") || (fields >> trailing))
            return std::nullopt;
        populated = value == "1";
    }
    return populated;
}

enum class JobCgroupState { Unknown, Missing, Empty, Populated };

struct JobCgroupObservation {
    JobCgroupState state = JobCgroupState::Unknown;
    DirectoryId id{};
};

JobCgroupObservation read_job_cgroup(int mount, const std::string& relative, ReadBudget& budget)
{
    const auto job = open_checked(mount, relative, kDirFlags, kBeneath);
    if (!job) {
        if (errno == ENOENT) return {JobCgroupState::Missing, {}};
        return {};
    }
    const auto id = directory_id(job.get());
    if (!id.second) return {};
    const auto populated = read_populated(job.get(), budget);
    if (!populated) return {};
    return {*populated ? JobCgroupState::Populated : JobCgroupState::Empty, id};
}

// Only for an ENOENT opening a previously bound step on a checked mount, with
// the original stepd already proven dead. A job cgroup is retirement evidence
// here, never a source of step membership or attribution.
StepMembership read_removed_step(const DiscoveryEnvironment& env, int mount,
                                 const ExecutionCgroup& binding)
{
    StepMembership result;
    const auto mount_id = directory_id(mount);
    if (!mount_id.second || mount_id.first != binding.device || !binding.inode) {
        result.note = "cannot verify the cgroup mount of the missing step";
        return result;
    }
    const auto relative = *below(binding.root, env.cgroup_root);
    // open_step has already validated the job_N/step_* suffix.
    const auto parent = relative.substr(0, relative.rfind('/'));
    ReadBudget budget;
    const auto first = read_job_cgroup(mount, parent, budget);
    if (first.state == JobCgroupState::Unknown || first.state == JobCgroupState::Populated) {
        result.note = first.state == JobCgroupState::Populated
            ? "bound step missing, job cgroup reports populated=1"
            : "bound step missing, job cgroup population could not be verified";
        return result;
    }

    // Confirm within this pass, not a full scan interval later. A job cgroup
    // may transition from empty to gone, but do not trust a replacement inode.
    const auto current_mount = open_mount(env);
    if (!current_mount || directory_id(current_mount.get()) != mount_id) {
        result.note = "cgroup mount changed while checking the missing step";
        return result;
    }
    const auto step = open_checked(current_mount.get(), relative, kDirFlags, kBeneath);
    if (step || errno != ENOENT) {
        result.note = "bound step absence did not survive revalidation";
        return result;
    }
    const auto last = read_job_cgroup(current_mount.get(), parent, budget);
    const bool empty = last.state == JobCgroupState::Empty && first.id == last.id;
    if (budget.stop() || (!empty && last.state != JobCgroupState::Missing)) {
        result.note = "job cgroup emptiness or absence did not survive revalidation";
        return result;
    }
    result.reconciled = true;  // no members remain in the removed execution scope
    result.empty_scope_source = empty ? "bound step cgroup removed; job cgroup reports populated=0"
                                      : "bound step cgroup and job cgroup both removed";
    return result;
}

} // namespace

std::optional<CgroupJobStep> cgroup_step(const DiscoveryEnvironment& env, const std::string& path)
{
    if (!literal_absolute(path) || !below(path, env.cgroup_root)) return std::nullopt;
    // Identify the step in the mount-relative path, never in the mount prefix.
    std::size_t job = path.find("/job_", env.cgroup_root.size());
    while (job != std::string::npos) {
        const auto step = path.find('/', job + 5);
        if (step == std::string::npos) break;
        const std::string_view text(path);
        const auto job_number = text.substr(job + 5, step - job - 5);
        std::uint64_t number = 0;
        const auto end = job_number.data() + job_number.size();
        const auto parsed = std::from_chars(job_number.data(), end, number);
        if (parsed.ec == std::errc{} && parsed.ptr == end && number != 0 &&
            path.compare(step, 6, "/step_") == 0) {
            const auto stop = path.find('/', step + 6);
            const auto step_name = path.substr(step + 6, stop == std::string::npos ? stop : stop - step - 6);
            const auto value = step_value(step_name);
            if (value && (*value < kSlurmMaxNormalStepId || special_step_value(step_name)))
                return CgroupJobStep{number, *value, path.substr(0, stop)};
        }
        job = path.find("/job_", step);
    }
    return std::nullopt;
}

std::optional<ProcessCgroup> process_cgroup(const DiscoveryEnvironment& env, pid_t pid)
{
    std::string content, error;
    if (!procfs_detail::read_file(procfs_detail::pid_path(env.proc_root, pid, "cgroup"), content, error))
        return std::nullopt;
    std::istringstream lines(content);
    std::string line;
    ProcessCgroup result;
    while (std::getline(lines, line)) {
        if (line.compare(0, 3, "0::") != 0) continue;
        const std::string relative = line.substr(3);
        if (!result.path.empty() || !literal_absolute(relative)) return std::nullopt;
        result.path = relative == "/" ? env.cgroup_root : env.cgroup_root + relative;
        result.step = cgroup_step(env, result.path);
    }
    return result;
}

std::optional<ExecutionCgroup> bind_step(const DiscoveryEnvironment& env,
    const CgroupJobStep& candidate, const ProcessIdentity& manager, const StepAnchor& anchor)
{
    if (!still_same(env, manager)) return std::nullopt;
    const auto observed = process_cgroup(env, manager.pid);
    if (!observed || (observed->step && observed->step->root != candidate.root)) return std::nullopt;
    const auto mount = open_mount(env);
    const auto dir = open_step(env, mount.get(), candidate.root);
    if (!dir) return std::nullopt;
    const auto id = directory_id(dir.get());
    if (!id.second) return std::nullopt;
    const ExecutionCgroup bound{candidate.root, id.first, id.second, observed->path};
    if (((!observed->step || anchor.child.complete()) &&
         !direct_anchor_current(env, anchor, manager, bound, dir.get())) ||
        live_manager_path(env, bound, manager, dir.get()) != observed->path ||
        !binding_current(env, bound)) return std::nullopt;
    return bound;
}

StepMembership read_step(const DiscoveryEnvironment& env, const ExecutionCgroup& binding,
    const ProcessIdentity& manager, bool manager_dead, const std::vector<ProcessIdentity>& previous,
    const StepAnchor& anchor)
{
    StepMembership result;
    if (!manager.complete() || manager.boot_id != read_boot_id(env.proc_root)) {
        result.note = "stepd identity or boot no longer matches the execution binding";
        return result;
    }
    const auto mount = open_mount(env);
    int step_error = 0;
    const auto dir = open_step(env, mount.get(), binding.root, &step_error);
    const auto proc_probe = make_proc_liveness_probe(env.proc_root, manager.boot_id);
    const auto dead = [&] { return manager_dead && proc_probe(manager).state == LivenessState::Dead; };
    if (!dir && step_error == ENOENT) {
        if (!dead()) {
            result.note = "bound step missing, stepd death could not be confirmed";
            return result;
        }
        result = read_removed_step(env, mount.get(), binding);
        if (!result.empty_scope_source.empty() && (!dead() || manager.boot_id != read_boot_id(env.proc_root))) {
            result = {};
            result.note = "stepd death or boot could not be reverified after checking the missing step";
        }
        return result;
    }
    if (!dir || directory_id(dir.get()) != DirectoryId{binding.device, binding.inode}) {
        result.note = "step directory no longer matches the execution binding";
        return result;
    }
    const auto live_path = live_manager_path(env, binding, manager, dir.get());
    const bool manager_is_dead = !live_path && dead();
    if (!live_path && !manager_is_dead) {
        result.note = "stepd identity or current cgroup could not be reverified";
        return result;
    }

    MembershipWalk walk;
    walk.visit(dir.get(), ".", 0);
    std::unordered_set<pid_t> accepted;
    for (const auto& [pid, leaf] : walk.pids) {
        if (walk.budget.stop()) break;
        if (pid == manager.pid) continue;
        const auto identity = read_process_identity(env.proc_root, manager.boot_id, pid);
        if (check_member(env, dir.get(), binding.root, identity, &walk.leaves[leaf]) != MembershipCheck::Inside) {
            walk.budget.incomplete("listed PID changed identity or cgroup");
            continue;
        }
        result.members.push_back(identity);
        accepted.insert(pid);
    }
    for (const auto& identity : previous) {
        if (walk.budget.stop()) break;
        if (accepted.count(identity.pid) || identity.pid == manager.pid) continue;
        const auto current = read_process_identity(env.proc_root, manager.boot_id, identity.pid);
        if (current != identity || !identity.complete()) {
            if (!current.complete() && proc_probe(identity).state == LivenessState::Unknown) {
                walk.budget.incomplete("previous member identity unreadable");
                result.inconclusive_member = true;
            }
            continue;
        }
        switch (check_member(env, dir.get(), binding.root, identity, nullptr)) {
            case MembershipCheck::Inside:
                walk.budget.incomplete("previous member missing from cgroup.procs");
                result.members.push_back(identity);
                accepted.insert(identity.pid);
                break;
            case MembershipCheck::Unknown:
                walk.budget.incomplete("previous member could not be reverified");
                result.inconclusive_member = true;
                break;
            case MembershipCheck::Outside:
                break;
        }
    }
    std::optional<bool> populated;
    if (manager_is_dead) {
        ReadBudget events_budget;
        populated = read_populated(dir.get(), events_budget);
    }
    if (!binding_current(env, binding) ||
        (manager_is_dead ? !dead() : live_manager_path(env, binding, manager, dir.get()) != live_path) ||
        (anchor.child.complete() && !direct_anchor_current(env, anchor, manager, binding, dir.get()))) {
        result = {};
        result.note = "step directory, stepd or discovery anchor changed during membership read";
        return result;
    }
    result.populated = populated == true;
    if (populated == false) {
        if (result.members.empty()) result.empty_scope_source = "bound step cgroup reports populated=0";
        else walk.budget.incomplete("cgroup.events disagrees with verified step members");
    }
    std::sort(result.members.begin(), result.members.end(),
              [](const ProcessIdentity& a, const ProcessIdentity& b) { return a.pid < b.pid; });
    result.scope = binding;
    result.reconciled = !walk.budget.exhausted;
    result.inconclusive_member |= walk.budget.exhausted;
    result.coverage = walk.budget.note.empty() ? StepMembership::Coverage::Complete :
        (walk.budget.exhausted || walk.any_readable_list || !result.members.empty()
             ? StepMembership::Coverage::Partial : StepMembership::Coverage::Unknown);
    result.note = std::move(walk.budget.note);
    return result;
}

std::optional<std::uint64_t> step_leaf_inode(const DiscoveryEnvironment& env,
    const ExecutionCgroup& binding, const std::string& path)
{
    const auto rel = below(path, binding.root);
    if (!rel || !literal_absolute(path)) return std::nullopt;
    const auto mount = open_mount(env);
    const auto root = open_step(env, mount.get(), binding.root);
    if (!root || directory_id(root.get()) != DirectoryId{binding.device, binding.inode}) return std::nullopt;
    const auto leaf = open_checked(root.get(), *rel, kDirFlags, kBeneath);
    if (!leaf) return std::nullopt;
    const auto [device, inode] = directory_id(leaf.get());
    if (inode == 0 || device != binding.device || !binding_current(env, binding)) return std::nullopt;
    return inode;
}

std::vector<ProcessIdentity> unscoped_descendants(const DiscoveryEnvironment& env,
    const ProcessIdentity& manager, const std::vector<pid_t>& child_hints)
{
    const auto start = process_cgroup(env, manager.pid);
    if (!start || start->step || !still_same(env, manager)) return {};
    std::vector<ProcessIdentity> pending{manager};
    std::unordered_set<pid_t> seen{manager.pid};
    for (std::size_t i = 0; i < pending.size() && pending.size() < 131072; ++i) {
        const auto parent = pending[i];
        auto children = read_proc_children(env.proc_root, parent.pid);
        if (i == 0) children.insert(children.end(), child_hints.begin(), child_hints.end());
        for (pid_t pid : children) {
            if (pid <= 0 || seen.count(pid)) continue;
            const auto child = read_process_identity(env.proc_root, manager.boot_id, pid);
            const auto group = process_cgroup(env, pid);
            if (group && !group->step && read_proc_ppid(env.proc_root, pid) == parent.pid &&
                still_same(env, child) && still_same(env, parent)) {
                pending.push_back(child);
                seen.insert(pid);
            }
        }
    }
    const auto finish = process_cgroup(env, manager.pid);
    if (!finish || finish->path != start->path || !still_same(env, manager)) return {};
    pending.erase(pending.begin());
    std::sort(pending.begin(), pending.end(),
              [](const ProcessIdentity& a, const ProcessIdentity& b) { return a.pid < b.pid; });
    return pending;
}

} // namespace SlurmJob
