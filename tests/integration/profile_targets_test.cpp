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
#include "common/procfs.hpp"

#ifdef PROFILE_TARGETS_WRAP_ATTACH
#include <bpf/libbpf.h>
#endif

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <dlfcn.h>
#include <fcntl.h>
#include <iostream>
#include <link.h>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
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

void testMemberLifecycle(const std::string& exe, bool execImage)
{
    int channel[2], lifetime[2], handshake[2];
    check(pipe(channel) == 0 && pipe(lifetime) == 0 && pipe2(handshake, O_CLOEXEC) == 0,
          "could not create fixture pipes");
    const auto child = fork();
    check(child >= 0, "could not fork fixture");
    if (child == 0) {
        close(channel[1]);
        close(lifetime[1]);
        close(handshake[0]);
        char done;
        if (read(channel[0], &done, 1) != 1 || !execImage) _exit(0);
        if (dup2(lifetime[0], STDIN_FILENO) < 0) _exit(1);
        execl("/bin/cat", "cat", nullptr);
        _exit(2);
    }
    close(channel[0]);
    close(lifetime[0]);
    close(handshake[1]);
    try {
        const auto original = member(child);
        const auto target = resolveFunction(original, {{basename(exe), {}}, "profile_targets_entry"});
        verifyTarget(target);
        if (execImage) check(write(channel[1], "x", 1) == 1, "could not request fixture exec");
        close(channel[1]);
        channel[1] = -1;
        char done;
        check(read(handshake[0], &done, 1) == 0, "fixture child exec/exit did not close handshake");
        if (execImage) {
            check(member(child).start_ticks == original.start_ticks, "same-PID exec changed birth identity");
            struct stat image{}, cat{};
            check(stat(("/proc/" + std::to_string(child) + "/exe").c_str(), &image) == 0 &&
                  stat("/bin/cat", &cat) == 0 && image.st_dev == cat.st_dev && image.st_ino == cat.st_ino,
                  "fixture did not exec the replacement image");
            rejects(TargetStatus::StaleMember, [&] { verifyTarget(target); });
        }
        close(lifetime[1]);
        lifetime[1] = -1;
        close(handshake[0]);
        handshake[0] = -1;
        int status = 0;
        check(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
              "member fixture did not exit successfully");
        rejects(TargetStatus::StaleMember, [&] { verifyTarget(target); });
    } catch (...) {
        if (channel[1] >= 0) close(channel[1]);
        if (lifetime[1] >= 0) close(lifetime[1]);
        if (handshake[0] >= 0) close(handshake[0]);
        waitpid(child, nullptr, 0);
        throw;
    }
}
}

int main(int argc, char** argv)
{
    try {
        check(argc == 3, "usage: PROFILE_TARGETS_TEST ABSOLUTE_DSO ABSOLUTE_STRIPPED_SAME_BASENAME_DSO");
        const auto self = member(getpid());
        testFunction(self, argv[0]);
        testUsdt(self, argv[0]);
        testDso(self, argv[1], argv[2]);
        testMemberLifecycle(argv[0], false);
        testMemberLifecycle(argv[0], true);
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
