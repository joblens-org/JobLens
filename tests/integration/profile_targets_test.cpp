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

#include "collector/profile_targets.hpp"
#include "collector/profile_frame_index.hpp"
#include "common/procfs.hpp"

#ifdef PROFILE_TARGETS_WRAP_ATTACH
#include <bpf/libbpf.h>
#endif

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <dlfcn.h>
#include <fcntl.h>
#include <iostream>
#include <link.h>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>

// Real ELF STAPSDT notes, without a build-time dependency on systemtap headers.
#define TARGET_NOTE(pc, sema, name)                  \
    ".pushsection .note.stapsdt,\"\",@note\n"       \
    ".balign 4\n.long 8, 2f-1f, 3\n"            \
    ".asciz \"stapsdt\"\n.balign 4\n1:\n"       \
    ".quad " pc ", profile_targets_base, " sema "\n" \
    ".asciz \"joblens_fixture\",\"" name "\",\"\"\n"   \
    "2:\n.balign 4\n.popsection\n"

asm(".pushsection .stapsdt.base,\"a\",@progbits\n"
    "profile_targets_base: .byte 0\n.popsection\n");

static inline __attribute__((always_inline)) void profile_targets_always_inlined()
{
    asm volatile("" ::: "memory");
}

extern "C" {
__attribute__((visibility("hidden"))) volatile uint16_t profile_targets_semaphore = 1;
__attribute__((visibility("hidden"))) volatile uint16_t profile_targets_bss_semaphore;
__attribute__((noinline)) void profile_targets_entry()
{
    profile_targets_always_inlined();
    asm volatile("3: nop\n4: nop\n"
        TARGET_NOTE("3b", "profile_targets_semaphore", "tick")
        TARGET_NOTE("4b", "0", "tick")
        TARGET_NOTE("4b", "0", "plain")
        TARGET_NOTE("3b", "0", "duplicate")
        TARGET_NOTE("3b", "0", "duplicate")
        TARGET_NOTE("3b", "0", "conflict")
        TARGET_NOTE("3b", "profile_targets_semaphore", "conflict")
        TARGET_NOTE("profile_targets_semaphore", "0", "bad_site")
        TARGET_NOTE("3b", "0x700000000000", "bad_semaphore")
        TARGET_NOTE("3b", "3b", "text_semaphore")
        TARGET_NOTE("3b", "profile_targets_bss_semaphore", "bss_semaphore")
        ".rept 9\n5: nop\n" TARGET_NOTE("5b", "0", "too_many_sites") ".endr\n"
        ::: "memory");
}
}

#ifdef PROFILE_TARGETS_WRAP_ATTACH
// Optional link-time syscall-boundary stand-ins for checking the arguments
// and rollback of production attach helpers without loading BPF in WSL.
namespace {
struct AttachCall {
    unsigned functions = 0, markers = 0, destroys = 0;
    int pid = 0;
    std::string path, provider, marker;
    size_t offset = 0;
    int mode = -1;
    bool ret = false, multi = true;
    uint64_t cookie = 0;
    void* rewritePage = nullptr;
    long pageSize = 0;
} call;
int fakeProgram, fakeLink;
}
extern "C" int __wrap_bpf_program__fd(const bpf_program* p)
{
    return p == reinterpret_cast<bpf_program*>(&fakeProgram) ? 3 : -1;
}
extern "C" const char* __wrap_bpf_program__section_name(const bpf_program*) { return "usdt"; }
extern "C" bpf_attach_type __wrap_bpf_program__expected_attach_type(const bpf_program*)
{
    return call.multi ? BPF_TRACE_UPROBE_MULTI : static_cast<bpf_attach_type>(0);
}
extern "C" unsigned __wrap_libbpf_major_version() { return 1; }
extern "C" unsigned __wrap_libbpf_minor_version() { return 5; }
extern "C" int __wrap_libbpf_probe_bpf_helper(bpf_prog_type, bpf_func_id, const void*) { return 1; }
extern "C" int __wrap_bpf_link__destroy(bpf_link* link)
{
    if (link != reinterpret_cast<bpf_link*>(&fakeLink)) return -EINVAL;
    ++call.destroys;
    return 0;
}
extern "C" bpf_link* __wrap_bpf_program__attach_uprobe_opts(const bpf_program*, pid_t pid,
        const char* path, size_t offset, const bpf_uprobe_opts* opts)
{
    ++call.functions;
    call.pid = pid;
    call.path = path;
    call.offset = offset;
    call.mode = opts->attach_mode;
    call.ret = opts->retprobe;
    call.cookie = opts->bpf_cookie;
    if (call.rewritePage && mprotect(call.rewritePage, call.pageSize, PROT_READ | PROT_WRITE | PROT_EXEC) != 0)
        return nullptr;
    return reinterpret_cast<bpf_link*>(&fakeLink);
}
extern "C" bpf_link* __wrap_bpf_program__attach_usdt(const bpf_program*, pid_t pid, const char* path,
        const char* provider, const char* marker, const bpf_usdt_opts* opts)
{
    ++call.markers;
    call.pid = pid;
    call.path = path;
    call.provider = provider;
    call.marker = marker;
    call.cookie = opts->usdt_cookie;
    return reinterpret_cast<bpf_link*>(&fakeLink);
}
#endif

namespace {
using namespace profile;

void check(bool ok, const std::string& message)
{
    if (!ok) throw std::runtime_error(message);
}

template <typename F>
void rejects(TargetStatus expected, F f)
{
    try {
        f();
    } catch (const TargetError& e) {
        check(e.status() == expected, std::string("wrong target failure: ") + e.what());
        return;
    }
    throw std::runtime_error("bad target accepted");
}

ProcessIdentity member(pid_t pid)
{
    return read_process_identity("/proc", read_boot_id("/proc"), pid);
}

std::string basename(const std::string& path)
{
    return path.substr(path.find_last_of('/') + 1);
}

// Derive the expected file offset independently, via the live loader's view
// and a real function/data address rather than the resolver's symbol lookup.
uint64_t expectedOffset(uintptr_t address)
{
    struct Lookup { uintptr_t address; uint64_t offset; bool found; } lookup{address, 0, false};
    dl_iterate_phdr([](dl_phdr_info* info, size_t, void* opaque) {
        auto& data = *static_cast<Lookup*>(opaque);
        for (int i = 0; i < info->dlpi_phnum; ++i) {
            const auto& p = info->dlpi_phdr[i];
            const auto begin = info->dlpi_addr + p.p_vaddr;
            if (p.p_type != PT_LOAD || data.address < begin || data.address - begin >= p.p_filesz)
                continue;
            data.offset = p.p_offset + data.address - begin;
            data.found = true;
            return 1;
        }
        return 0;
    }, &lookup);
    check(lookup.found, "fixture address not loaded from file");
    return lookup.offset;
}

void testFunction(const ProcessIdentity& self, const std::string& exe)
{
    const FunctionTarget selector{{basename(exe), {}}, "profile_targets_entry"};
    auto resolved = resolveFunction(self, selector);
    check(resolved.member().pid == self.pid, "wrong member");
    check(resolved.fileOffset() == expectedOffset(reinterpret_cast<uintptr_t>(&profile_targets_entry)),
          "wrong executable file offset");
    check(resolved.sites().empty(), "function incorrectly exposed as USDT");
    check(!resolved.identity().build_id.empty(), "GNU build-id lost");
    FrameIndex::Id id{};
    const auto& hex = resolved.identity().build_id;
    check(hex.size() <= 2 * id.size(), "test executable build ID exceeds BPF ABI");
    for (size_t i = 0; i < hex.size(); i += 2)
        id[i/2] = std::stoul(hex.substr(i, 2), nullptr, 16);
    const auto frames = indexFrames({self});
    using Match = FrameIndex::Match;
    check(frames.check(self.pid, id, resolved.fileOffset()) == Match::Valid, "live text missed");
    check(frames.check(self.pid, id, 0) == Match::InvalidOffset, "ELF header is not code");
    check(frames.check(self.pid, id, UINT64_MAX) == Match::InvalidOffset, "offset wrapped");
    check(frames.check(self.pid + 1, id, resolved.fileOffset()) == Match::Unverified, "wrong member");
    auto recycled = self;
    ++recycled.start_ticks;
    check(indexFrames({recycled}).check(self.pid, id, resolved.fileOffset()) == Match::Unverified,
          "stale process indexed");
    struct stat fromPath{}, fromFd{};
    check(stat(resolved.procfdPath().c_str(), &fromPath) == 0 && fstat(resolved.fd(), &fromFd) == 0,
          "pinned file not open");
    check(fromPath.st_dev == fromFd.st_dev && fromPath.st_ino == fromFd.st_ino &&
          resolved.identity().device == fromFd.st_dev && resolved.identity().inode == fromFd.st_ino,
          "procfd does not identify resolved file");
    auto build = resolveFunction(self, {{{}, resolved.identity().build_id}, selector.name});
    check(build.fileOffset() == resolved.fileOffset(), "build-id-only lookup resolved another target");
    auto wrongBuild = selector;
    wrongBuild.module.build_id = "deadbeef";
    rejects(TargetStatus::NotFound, [&] { (void)resolveFunction(self, wrongBuild); });
    rejects(TargetStatus::NotFound, [&] {
        (void)resolveFunction(self, {selector.module, "profile_targets_always_inlined"});
    });
    rejects(TargetStatus::NotFound, [&] { (void)resolveFunction(self, {selector.module, "stat"}); });
    auto stale = self;
    ++stale.start_ticks;
    rejects(TargetStatus::StaleMember, [&] { (void)resolveFunction(stale, selector); });
    stale = self;
    stale.boot_id = "a different boot";
    rejects(TargetStatus::StaleMember, [&] { (void)resolveFunction(stale, selector); });
    rejects(TargetStatus::StaleMember, [&] { (void)resolveFunction({}, selector); });
#if defined(JOBLENS_PROFILE_HAVE_UPROBE_LINK) && JOBLENS_PROFILE_HAVE_UPROBE_LINK
    rejects(TargetStatus::Failed, [&] { (void)attachFunction(nullptr, resolved); });
#else
    rejects(TargetStatus::Unsupported, [&] { (void)attachFunction(nullptr, resolved); });
#endif
    const auto expectedFd = resolved.fd();
    const auto path = resolved.procfdPath();
    {
        auto moved = std::move(resolved);
        check(resolved.fd() == -1 && moved.fd() == expectedFd, "move did not transfer the FD");
        verifyTarget(moved);
    }
    check(fcntl(expectedFd, F_GETFD) == -1 && errno == EBADF, "resolved FD leaked after destruction");
    check(stat(path.c_str(), &fromPath) == -1, "procfd still valid after destruction");
}

void testUsdt(const ProcessIdentity& self, const std::string& exe)
{
    const auto resolve = [&](const char* name) {
        return resolveUsdt(self, {{basename(exe), {}}, {"joblens_fixture", name}});
    };
    const auto result = resolve("tick");
    check(result.sites().size() == 2, "USDT sites lost or expanded incorrectly");
    const auto& first = result.sites()[0];
    const auto& second = result.sites()[1];
    check(first.file_offset >= expectedOffset(reinterpret_cast<uintptr_t>(&profile_targets_entry)) &&
          second.file_offset == first.file_offset + 1, "USDT locations are not actual fixture NOPs");
    char opcode[2] = {};
    check(pread(result.fd(), opcode, sizeof opcode, first.file_offset) == sizeof opcode &&
          static_cast<unsigned char>(opcode[0]) == 0x90 && opcode[0] == opcode[1],
          "resolved USDT sites do not identify the executable bytes");
    check(first.ref_counter_offset == expectedOffset(reinterpret_cast<uintptr_t>(&profile_targets_semaphore)) &&
          second.ref_counter_offset == 0, "USDT semaphore was not resolved into writable file bytes");
    verifyTarget(result);
#if defined(JOBLENS_PROFILE_HAVE_USDT) && JOBLENS_PROFILE_HAVE_USDT
    rejects(TargetStatus::Failed, [&] { (void)attachUsdt(nullptr, result); });
#else
    rejects(TargetStatus::Unsupported, [&] { (void)attachUsdt(nullptr, result); });
#endif
    check(resolve("duplicate").sites().size() == 1, "duplicate USDT offset not deduplicated");
    rejects(TargetStatus::Ambiguous, [&] { resolve("conflict"); });
    rejects(TargetStatus::Unsupported, [&] { resolve("bad_site"); });
    rejects(TargetStatus::Unsupported, [&] { resolve("bad_semaphore"); });
    rejects(TargetStatus::Unsupported, [&] { resolve("text_semaphore"); });
    rejects(TargetStatus::Unsupported, [&] { resolve("bss_semaphore"); });
    rejects(TargetStatus::Unsupported, [&] { resolve("too_many_sites"); });
    rejects(TargetStatus::NotFound, [&] { resolve("absent"); });
}

void testDso(const ProcessIdentity& self, const std::string& firstPath, const std::string& secondPath)
{
    void* first = dlopen(firstPath.c_str(), RTLD_LOCAL | RTLD_NOW);
    check(first, "could not load first fixture DSO");
    const auto* symbol = dlsym(first, "profile_targets_export");
    check(symbol, "fixture dynamic symbol missing");
    const FunctionTarget fn{{basename(firstPath), {}}, "profile_targets_export"};
    const auto firstTarget = resolveFunction(self, fn);
    check(firstTarget.fileOffset() == expectedOffset(reinterpret_cast<uintptr_t>(symbol)),
          "incorrect DSO file offset");

    const long page = sysconf(_SC_PAGESIZE);
    check(page > 0, "no page size");
    const auto offset = firstTarget.fileOffset() / page * page;
    void* alias = mmap(nullptr, page, PROT_READ | PROT_EXEC, MAP_PRIVATE, firstTarget.fd(), offset);
    check(alias != MAP_FAILED, "could not map same inode at a second address");
    rejects(TargetStatus::StaleMember, [&] { verifyTarget(firstTarget); });
    rejects(TargetStatus::Ambiguous, [&] { (void)resolveFunction(self, fn); });
    check(munmap(alias, page) == 0, "could not unmap alias fixture");
    verifyTarget(firstTarget);

    // A writable executable VMA may be present in maps but cannot be a
    // registered uprobe target on the target kernel family.
    auto* textPage = reinterpret_cast<void*>(reinterpret_cast<uintptr_t>(symbol) / page * page);
    check(mprotect(textPage, page, PROT_READ | PROT_WRITE | PROT_EXEC) == 0, "could not make fixture VMA writable");
    try {
        rejects(TargetStatus::Unsupported, [&] { (void)resolveFunction(self, fn); });
    } catch (...) {
        mprotect(textPage, page, PROT_READ | PROT_EXEC);
        throw;
    }
    check(mprotect(textPage, page, PROT_READ | PROT_EXEC) == 0, "could not restore fixture VMA");

    rejects(TargetStatus::Unsupported, [&] { (void)resolveFunction(self, {fn.module, "profile_targets_ifunc"}); });
    void* second = dlopen(secondPath.c_str(), RTLD_LOCAL | RTLD_NOW);
    check(second, "could not load second fixture DSO");
    rejects(TargetStatus::Ambiguous, [&] { (void)resolveFunction(self, fn); });
    auto selectFirst = fn;
    selectFirst.module.build_id = firstTarget.identity().build_id;
    verifyTarget(resolveFunction(self, selectFirst));
    check(dlclose(first) == 0, "could not unload first DSO fixture");
    rejects(TargetStatus::StaleMember, [&] { verifyTarget(firstTarget); });
    auto stripped = resolveFunction(self, fn);
    check(stripped.identity().build_id != firstTarget.identity().build_id,
          "same display name swallowed the different ELF build-id");
    check(stripped.fileOffset() == expectedOffset(reinterpret_cast<uintptr_t>(dlsym(second, fn.name.c_str()))),
          "stripped object's retained export failed resolution");
    rejects(TargetStatus::NotFound, [&] {
        (void)resolveFunction(self, {fn.module, "_ZL24profile_targets_strippedv"});
    });
    check(dlclose(second) == 0, "could not unload second DSO fixture");
}

#ifdef PROFILE_TARGETS_WRAP_ATTACH
void testAttachCalls(const ProcessIdentity& self, const std::string& exe)
{
    const ModuleSelector module{basename(exe), {}};
    auto* program = reinterpret_cast<bpf_program*>(&fakeProgram);
    const auto fn = resolveFunction(self, {module, "profile_targets_entry"});
    auto* link = attachFunction(program, fn, true, 42);
    check(call.functions == 1 && call.pid == self.pid && call.pid > 0 && call.path == fn.procfdPath() &&
          call.offset == fn.fileOffset() && call.mode == PROBE_ATTACH_MODE_LINK && call.ret && call.cookie == 42,
          "uprobe helper passed incorrect arguments or allowed a fallback");
    check(bpf_link__destroy(link) == 0 && call.destroys == 1, "uprobe link was not transferred to the caller");

    call.pageSize = sysconf(_SC_PAGESIZE);
    check(call.pageSize > 0, "no page size");
    call.rewritePage = reinterpret_cast<void*>(reinterpret_cast<uintptr_t>(&profile_targets_entry) /
                                               call.pageSize * call.pageSize);
    try {
        rejects(TargetStatus::StaleMember, [&] { (void)attachFunction(program, fn); });
    } catch (...) {
        mprotect(call.rewritePage, call.pageSize, PROT_READ | PROT_EXEC);
        throw;
    }
    check(mprotect(call.rewritePage, call.pageSize, PROT_READ | PROT_EXEC) == 0,
          "could not restore fixture mapping after wrapped attach");
    call.rewritePage = nullptr;
    check(call.functions == 2 && call.destroys == 2, "post-attach revalidation did not destroy the link");

    const auto plain = resolveUsdt(self, {module, {"joblens_fixture", "plain"}});
    link = attachUsdt(program, plain, 73);
    check(call.markers == 1 && call.pid == self.pid && call.path == plain.procfdPath() &&
          call.provider == "joblens_fixture" && call.marker == "plain" && call.cookie == 73,
          "USDT helper passed incorrect PID, marker selector, or cookie");
    check(bpf_link__destroy(link) == 0 && call.destroys == 3, "USDT link was not transferred to caller");
    call.multi = false;
    rejects(TargetStatus::Unsupported, [&] { (void)attachUsdt(program, plain); });
    call.multi = true;
    const auto duplicate = resolveUsdt(self, {module, {"joblens_fixture", "duplicate"}});
    rejects(TargetStatus::Unsupported, [&] { (void)attachUsdt(program, duplicate); });
    check(call.markers == 1, "unverified USDT target reached libbpf attach");
}
#endif

enum class MemberTransition { Exit, Exec, FailedExec, ExitBeforeReady };
constexpr auto kFixtureTimeout = std::chrono::seconds(5);

// The replacement image writes 0 from main(). The original child writes
// errno only on setup/exec failure. EOF is exclusively "no status received".
std::optional<int> readExecStatus(int fd)
{
    const auto deadline = std::chrono::steady_clock::now() + kFixtureTimeout;
    for (;;) {
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        check(remaining.count() > 0, "timed out waiting for replacement status");
        pollfd event{fd, POLLIN, 0};
        const int ready = poll(&event, 1, static_cast<int>(remaining.count()));
        if (ready < 0 && errno == EINTR) continue;
        check(ready != 0, "timed out waiting for replacement status");
        check(ready == 1 && (event.revents & (POLLIN | POLLHUP)), "could not poll replacement status pipe");
        int status;
        const ssize_t size = read(fd, &status, sizeof(status));
        if (size < 0 && errno == EINTR) continue;
        if (size == 0) return std::nullopt;
        check(size == sizeof(status) && status >= 0, "invalid replacement status");
        return status;
    }
}

[[noreturn]] void reportExecFailure(int fd, int error)
{
    while (write(fd, &error, sizeof(error)) < 0 && errno == EINTR) {}
    _exit(2);
}

void testMemberLifecycle(const std::string& exe, const std::string& replacement, MemberTransition transition)
{
    const bool requestExec = transition != MemberTransition::Exit;
    // A regular executable cannot be traversed as a directory: force ENOTDIR.
    const std::string execPath = transition == MemberTransition::FailedExec ? replacement + "/missing" : replacement;
    int channel[2], lifetime[2], handshake[2];
    check(pipe2(channel, O_CLOEXEC) == 0 && pipe2(lifetime, O_CLOEXEC) == 0 && pipe2(handshake, O_CLOEXEC) == 0,
          "could not create fixture pipes");
    const auto child = fork();
    check(child >= 0, "could not fork fixture");
    if (child == 0) {
        close(channel[1]);
        close(lifetime[1]);
        close(handshake[0]);
        char done;
        ssize_t size;
        do { size = read(channel[0], &done, 1); } while (size < 0 && errno == EINTR);
        if (!requestExec) _exit(size == 0 ? 0 : 1);
        if (size != 1) _exit(1);
        if (transition == MemberTransition::ExitBeforeReady) _exit(42);
        // dup2 leaves the standard descriptors open across exec; the
        // original pipe descriptors close automatically in the new image.
        if (dup2(lifetime[0], STDIN_FILENO) < 0 || dup2(handshake[1], STDOUT_FILENO) < 0) {
            reportExecFailure(handshake[1], errno);
        }
        execl(execPath.c_str(), execPath.c_str(), nullptr);
        reportExecFailure(handshake[1], errno);
    }
    close(channel[0]);
    close(lifetime[0]);
    close(handshake[1]);
    bool reaped = false;
    try {
        const auto original = member(child);
        const auto target = resolveFunction(original, {{basename(exe), {}}, "profile_targets_entry"});
        verifyTarget(target);
        const auto procExe = "/proc/" + std::to_string(child) + "/exe";
        struct stat oldImage{}, newImage{};
        if (transition == MemberTransition::Exec) {
            check(stat(procExe.c_str(), &oldImage) == 0 && stat(replacement.c_str(), &newImage) == 0 &&
                  (oldImage.st_dev != newImage.st_dev || oldImage.st_ino != newImage.st_ino),
                  "fixture replacement must be a different executable inode");
        }
        if (requestExec) check(write(channel[1], "x", 1) == 1, "could not request fixture exec");
        close(channel[1]);
        channel[1] = -1;
        if (transition == MemberTransition::FailedExec) {
            check(readExecStatus(handshake[0]) == ENOTDIR, "fixture treated a failed exec as ready");
        } else if (transition == MemberTransition::ExitBeforeReady) {
            check(!readExecStatus(handshake[0]).has_value(), "fixture treated an early exit as ready");
        } else if (transition == MemberTransition::Exec) {
            const auto status = readExecStatus(handshake[0]);
            check(status.has_value(), "fixture exited before replacement reported readiness");
            if (*status != 0) throw std::system_error(*status, std::generic_category(), "fixture could not exec replacement");
            check(member(child).start_ticks == original.start_ticks, "same-PID exec changed birth identity");
            struct stat image{};
            check(stat(procExe.c_str(), &image) == 0 && image.st_dev == newImage.st_dev && image.st_ino == newImage.st_ino,
                  "fixture did not exec the replacement image");
            rejects(TargetStatus::StaleMember, [&] { verifyTarget(target); });
        }
        close(lifetime[1]);
        lifetime[1] = -1;
        close(handshake[0]);
        handshake[0] = -1;
        int status = 0;
        pid_t waited;
        const auto deadline = std::chrono::steady_clock::now() + kFixtureTimeout;
        while ((waited = waitpid(child, &status, WNOHANG)) == 0 || (waited < 0 && errno == EINTR)) {
            check(std::chrono::steady_clock::now() < deadline, "timed out waiting for member fixture exit");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        reaped = waited == child || (waited < 0 && errno == ECHILD);
        const int expectedExit = transition == MemberTransition::FailedExec ? 2 :
                                 transition == MemberTransition::ExitBeforeReady ? 42 : 0;
        check(waited == child && WIFEXITED(status) && WEXITSTATUS(status) == expectedExit,
              "member fixture had an unexpected exit status");
        rejects(TargetStatus::StaleMember, [&] { verifyTarget(target); });
    } catch (...) {
        if (channel[1] >= 0) close(channel[1]);
        if (lifetime[1] >= 0) close(lifetime[1]);
        if (handshake[0] >= 0) close(handshake[0]);
        if (!reaped) {
            kill(child, SIGKILL);
            while (waitpid(child, nullptr, 0) < 0 && errno == EINTR) {}
        }
        throw;
    }
}
}

int main(int argc, char** argv)
{
    try {
        check(argc == 4, "usage: PROFILE_TARGETS_TEST ABSOLUTE_DSO ABSOLUTE_STRIPPED_SAME_BASENAME_DSO EXEC_HELPER");
        const auto self = member(getpid());
        testFunction(self, argv[0]);
        testUsdt(self, argv[0]);
        testDso(self, argv[1], argv[2]);
        testMemberLifecycle(argv[0], argv[3], MemberTransition::FailedExec);
        testMemberLifecycle(argv[0], argv[3], MemberTransition::ExitBeforeReady);
        testMemberLifecycle(argv[0], argv[3], MemberTransition::Exit);
        testMemberLifecycle(argv[0], argv[3], MemberTransition::Exec);
        std::cout << "profile_targets: exec readiness, failure and early exit PASS\n";
#ifdef PROFILE_TARGETS_WRAP_ATTACH
        testAttachCalls(self, argv[0]);
        std::cout << "profile_targets: wrapped attach contract and cleanup PASS (no kernel attach)\n";
#endif
        std::cout << "profile_targets: ELF function, USDT, DSO ambiguity and member revalidation PASS\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "profile_targets: " << e.what() << '\n';
        return 1;
    }
}
