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
#include "core/liveness.hpp"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <sys/stat.h>
#include <unistd.h>

namespace {

// Reads field 22 (start time in clock ticks) of /proc/<pid>/stat, keeping errno
// so the caller can tell "gone" from "not allowed to look".
enum class StatRead {
    Ok = 0,
    Gone,
    Denied,
    Error,
};

StatRead read_start_ticks_raw(const std::string& proc_root, pid_t pid, std::uint64_t& ticks)
{
    const std::string path = proc_root + "/" + std::to_string(pid) + "/stat";
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT || errno == ESRCH) return StatRead::Gone;
        if (errno == EACCES || errno == EPERM) return StatRead::Denied;
        return StatRead::Error;
    }
    std::string content;
    char buffer[4096];
    while (true) {
        const ssize_t read_bytes = ::read(fd, buffer, sizeof(buffer));
        if (read_bytes < 0) {
            const int saved = errno;
            ::close(fd);
            if (saved == ENOENT || saved == ESRCH) return StatRead::Gone;
            if (saved == EACCES || saved == EPERM) return StatRead::Denied;
            return StatRead::Error;
        }
        if (read_bytes == 0) break;
        content.append(buffer, static_cast<std::size_t>(read_bytes));
    }
    ::close(fd);

    const auto last_rparen = content.rfind(')');
    if (last_rparen == std::string::npos) return StatRead::Error;

    std::istringstream fields(content.substr(last_rparen + 2));
    std::string field;
    // Field 3 (state) is first here; field 22 is index 19.
    for (int index = 3; index <= 22; ++index) {
        if (!(fields >> field)) return StatRead::Error;
        if (index == 22) {
            const auto* end = field.data() + field.size();
            const auto parsed = std::from_chars(field.data(), end, ticks);
            if (parsed.ec != std::errc{} || parsed.ptr != end || ticks == 0) return StatRead::Error;
            return StatRead::Ok;
        }
    }
    return StatRead::Error;
}

}  // namespace

std::optional<std::uint64_t> read_process_start_ticks(pid_t pid, const std::string& proc_root)
{
    if (pid <= 0) return std::nullopt;
    std::uint64_t ticks = 0;
    if (read_start_ticks_raw(proc_root, pid, ticks) != StatRead::Ok) return std::nullopt;
    return ticks;
}

std::string read_boot_id()
{
    std::ifstream input("/proc/sys/kernel/random/boot_id");
    std::string value;
    if (input && std::getline(input, value)) return value;
    return {};
}

ProcessLivenessProbe make_proc_liveness_probe(const std::string& proc_root,
                                              std::string boot_id)
{
    if (boot_id.empty()) boot_id = read_boot_id();
    return [proc_root, boot_id](const ProcessIdentity& identity) -> LivenessResult {
        if (identity.pid <= 0) {
            return LivenessResult{LivenessState::Dead, "no pid"};
        }
        std::uint64_t ticks = 0;
        switch (read_start_ticks_raw(proc_root, identity.pid, ticks)) {
            case StatRead::Gone:
                return LivenessResult{LivenessState::Dead, "process exited"};
            case StatRead::Denied:
                return LivenessResult{LivenessState::Unknown,
                                      "EPERM reading " + proc_root + "/" +
                                          std::to_string(identity.pid) + "/stat"};
            case StatRead::Error:
                return LivenessResult{LivenessState::Unknown,
                                      "unreadable " + proc_root + "/" +
                                          std::to_string(identity.pid) + "/stat"};
            case StatRead::Ok:
                break;
        }
        if (identity.start_ticks != 0 && ticks != identity.start_ticks) {
            // The pid was reused: this is a different process, so the observed
            // execution is gone even though the number is alive.
            return LivenessResult{LivenessState::Dead, "pid reused (start ticks differ)"};
        }
        if (!identity.boot_id.empty() && !boot_id.empty() && identity.boot_id != boot_id) {
            // Same number and ticks, different boot: positive proof that the
            // saved identity names another execution.
            return LivenessResult{LivenessState::Dead, "identity belongs to another boot"};
        }
        return LivenessResult{LivenessState::Alive, "pid live"};
    };
}

LivenessResult verify_process_identity(const ProcessIdentity& identity,
                                       const std::string& current_boot_id,
                                       const ProcessLivenessProbe& probe)
{
    if (identity.pid <= 0) return LivenessResult{LivenessState::Dead, "no pid"};
    if (!identity.boot_id.empty() && !current_boot_id.empty() &&
        identity.boot_id != current_boot_id) {
        return LivenessResult{LivenessState::Dead, "identity belongs to another boot"};
    }
    const LivenessResult probed = probe ? probe(identity) : LivenessResult{};
    if (probed.state != LivenessState::Alive) return probed;
    if (identity.boot_id.empty() || current_boot_id.empty()) {
        // The probe (possibly an injected test double) can only prove "this pid
        // is live", not "this saved execution is live": a boot identity is
        // missing on one side. Verified Alive requires positive boot equality.
        return LivenessResult{LivenessState::Unknown,
                              "boot identity unavailable; cannot positively verify"};
    }
    return probed;
}

// ENOENT on cgroup.procs alone could also mean a missing mount or a
// missing control file. Check the recorded slot relative to its still
// accessible cgroup parent. Sibling jobs may legitimately be populated.
static bool removed_cgroup(const std::filesystem::path& path)
{
    if (!path.is_absolute() || !path.has_filename()) return false;
    const int parent = ::open(path.parent_path().c_str(),
                              O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW | O_PATH);
    if (parent < 0) return false;
    struct stat st{};
    const bool removed =
        ::fstatat(parent, path.filename().c_str(), &st, AT_SYMLINK_NOFOLLOW) < 0 &&
        errno == ENOENT &&
        ::fstatat(parent, "cgroup.procs", &st, AT_SYMLINK_NOFOLLOW) == 0 &&
        S_ISREG(st.st_mode);
    ::close(parent);
    return removed;
}

CgroupMembershipProbe make_cgroup_membership_probe()
{
    return [](const std::string& cgroup_path) -> CgroupMembership {
        CgroupMembership result;
        if (cgroup_path.empty()) {
            result.error = "no cgroup path";
            return result;
        }
        const std::string procs = cgroup_path + "/cgroup.procs";
        const int fd = ::open(procs.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) {
            const int saved = errno;
            result.removed = saved == ENOENT && removed_cgroup(cgroup_path);
            result.error = std::string("cannot read ") + procs + ": " + std::strerror(saved);
            return result;
        }
        std::string content;
        char buffer[4096];
        while (true) {
            const ssize_t read_bytes = ::read(fd, buffer, sizeof(buffer));
            if (read_bytes < 0) {
                result.error = std::string("read error on ") + procs + ": " +
                               std::strerror(errno);
                ::close(fd);
                return result;
            }
            if (read_bytes == 0) break;
            content.append(buffer, static_cast<std::size_t>(read_bytes));
        }
        ::close(fd);
        std::istringstream lines(content);
        std::string line;
        while (std::getline(lines, line)) {
            if (line.empty()) continue;
            try {
                result.pids.push_back(static_cast<pid_t>(std::stol(line)));
            } catch (const std::exception&) {
                result.error = "unparsable cgroup member '" + line + "'";
                result.pids.clear();
                return result;
            }
        }
        std::sort(result.pids.begin(), result.pids.end());
        result.readable = true;
        return result;
    };
}

