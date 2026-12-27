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

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <climits>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <gelf.h>
#include <limits>
#include <map>
#include <string_view>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>
#include <utility>

#if (defined(JOBLENS_PROFILE_HAVE_UPROBE_LINK) && JOBLENS_PROFILE_HAVE_UPROBE_LINK) || \
    (defined(JOBLENS_PROFILE_HAVE_USDT) && JOBLENS_PROFILE_HAVE_USDT)
#include <bpf/libbpf.h>
#endif
#if defined(JOBLENS_PROFILE_HAVE_USDT) && JOBLENS_PROFILE_HAVE_USDT
#include <linux/magic.h>
#include <sys/vfs.h>
#endif

namespace profile {
namespace {

using Status = TargetStatus;

[[noreturn]] void fail(Status status, const char* message)
{
    throw TargetError(status, message);
}

class Fd {
public:
    Fd() noexcept = default;
    explicit Fd(int fd) noexcept : fd_(fd) {}
    ~Fd() { if (fd_ >= 0) close(fd_); }
    Fd(Fd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Fd& operator=(Fd&& other) noexcept
    {
        Fd moved(std::move(other));
        std::swap(fd_, moved.fd_);
        return *this;
    }
    int get() const noexcept { return fd_; }

private:
    int fd_ = -1;
};

using FileKey = std::pair<uint64_t, uint64_t>;

FileKey fileKey(const struct stat& s) { return {s.st_dev, s.st_ino}; }

bool sameStamp(const struct stat& a, const struct stat& b)
{
    return fileKey(a) == fileKey(b) && a.st_size == b.st_size &&
           a.st_mtim.tv_sec == b.st_mtim.tv_sec && a.st_mtim.tv_nsec == b.st_mtim.tv_nsec &&
           a.st_ctim.tv_sec == b.st_ctim.tv_sec && a.st_ctim.tv_nsec == b.st_ctim.tv_nsec;
}

std::string procfd(int fd) { return "/proc/self/fd/" + std::to_string(fd); }

bool inRange(uint64_t addr, uint64_t begin, uint64_t len, uint64_t width)
{
    return addr >= begin && width <= len && addr - begin <= len - width;
}

struct Mapping {
    uint64_t begin, end, offset;
    FileKey file;
    std::string perms, path;

    bool executable() const { return perms[2] == 'x'; }
    bool probeableCode() const { return executable() && perms[1] != 'w' && perms[3] == 'p'; }
    bool writablePrivate() const { return perms[1] == 'w' && perms[3] == 'p'; }
    bool contains(uint64_t address, uint64_t width) const
    {
        return inRange(address, offset, end - begin, width);
    }
};

std::vector<Mapping> readMaps(const std::string& path)
{
    std::ifstream file(path);
    std::vector<Mapping> result;
    std::string line;
    while (std::getline(file, line)) {
        Mapping m{};
        char perms[5] = {};
        uint64_t devMajor, devMinor;
        int pos = 0;
        if (line.size() > 65536 || result.size() >= 65536 ||
            std::sscanf(line.c_str(), "%" SCNx64 "-%" SCNx64 " %4s %" SCNx64 " %" SCNx64
                        ":%" SCNx64 " %" SCNu64 "%n", &m.begin, &m.end, perms, &m.offset,
                        &devMajor, &devMinor, &m.file.second, &pos) != 7 ||
            m.begin >= m.end || std::strlen(perms) != 4 || (line[pos] && line[pos] != ' '))
            fail(Status::Failed, "invalid or excessive member mappings");
        m.file.first = makedev(devMajor, devMinor);
        if (major(m.file.first) != devMajor || minor(m.file.first) != devMinor)
            fail(Status::Failed, "invalid mapping device");
        m.perms = perms;
        const auto first = line.find_first_not_of(' ', pos);
        if (first != std::string::npos) m.path = line.substr(first);
        result.push_back(std::move(m));
    }
    if (!file.eof() || result.empty()) fail(Status::Failed, "cannot read member mappings");
    return result;
}

// The open proc directory prevents mixing different tasks if a numeric PID
// is recycled midway through a procfs walk. The perf syscall still takes a
// numeric TGID, so the caller must also keep the BPF generation gate closed
// until attach and the post-attach recheck have both succeeded.
struct MemberSnapshot {
    Fd directory;
    struct stat procInfo{};
    struct stat imageInfo{};
    std::vector<Mapping> maps;
};

void checkBirth(const ProcessIdentity& member)
{
    if (!member.complete() || read_boot_id("/proc") != member.boot_id ||
        read_proc_start_ticks("/proc", member.pid) != member.start_ticks)
        fail(Status::StaleMember, "member PID, start ticks, or boot identity is not current");
}

bool isNative(const GElf_Ehdr& h)
{
#if defined(__x86_64__) && !defined(__ILP32__)
    return h.e_machine == EM_X86_64 && h.e_ident[EI_CLASS] == ELFCLASS64 &&
           h.e_ident[EI_DATA] == ELFDATA2LSB && (h.e_type == ET_EXEC || h.e_type == ET_DYN);
#else
    (void)h;
    return false;
#endif
}

MemberSnapshot snapshot(const ProcessIdentity& member, bool inspectAbi)
{
    checkBirth(member);
    // A procfs mount from a different PID namespace cannot be used as the
    // source for procfs numbers that are passed directly to perf_event_open.
    std::ifstream selfStatus("/proc/self/status");
    std::string line;
    bool sameNamespace = false;
    while (std::getline(selfStatus, line)) {
        if (line.compare(0, 7, "NStgid:") != 0) continue;
        int local = 0;
        char extra = 0;
        // A mount from an older namespace lists additional inner TGIDs.
        sameNamespace = std::sscanf(line.c_str(), "NStgid: %d %c", &local, &extra) == 1 && local == getpid();
        break;
    }
    if (!sameNamespace) fail(Status::Unsupported, "procfs is not in the collector's PID namespace");
    const auto path = "/proc/" + std::to_string(member.pid);
    MemberSnapshot snap{Fd(open(path.c_str(), O_PATH | O_DIRECTORY | O_CLOEXEC)), {}, {}, {}};
    if (snap.directory.get() < 0 || fstat(snap.directory.get(), &snap.procInfo) != 0)
        fail(Status::StaleMember, "member proc directory is unavailable");
    const auto pinned = procfd(snap.directory.get());
    std::ifstream status(pinned + "/status");
    bool leader = false;
    while (std::getline(status, line)) {
        if (line.compare(0, 5, "Tgid:") != 0) continue;
        int tgid = 0;
        leader = std::sscanf(line.c_str(), "Tgid: %d", &tgid) == 1 && tgid == member.pid;
        break;
    }
    if (!leader) fail(Status::StaleMember, "profile member is not a live TGID");
    if (fstatat(snap.directory.get(), "exe", &snap.imageInfo, 0) != 0)
        fail(Status::StaleMember, "member executable is unavailable");
    if (inspectAbi) {
        const Fd exe(openat(snap.directory.get(), "exe", O_RDONLY | O_NONBLOCK | O_CLOEXEC));
        struct stat actual{};
        GElf_Ehdr h{};
        if (exe.get() < 0 || fstat(exe.get(), &actual) != 0 || !sameStamp(snap.imageInfo, actual) ||
            pread(exe.get(), &h, sizeof(h), 0) != sizeof(h))
            fail(Status::Failed, "cannot read member executable ABI");
        if (std::memcmp(h.e_ident, ELFMAG, SELFMAG) != 0 || !isNative(h))
            fail(Status::Unsupported, "member executable is not native x86-64 ELF");
    }
    snap.maps = readMaps(pinned + "/maps");
    struct stat live{}, image{};
    if (stat(path.c_str(), &live) != 0 || fileKey(live) != fileKey(snap.procInfo) ||
        fstatat(snap.directory.get(), "exe", &image, 0) != 0 || !sameStamp(image, snap.imageInfo))
        fail(Status::StaleMember, "member executable or proc directory changed");
    checkBirth(member);
    return snap;
}

std::string_view mapBasename(std::string_view path)
{
    constexpr std::string_view deleted = " (deleted)";
    if (path.size() >= deleted.size() && path.substr(path.size() - deleted.size()) == deleted)
        path.remove_suffix(deleted.size());
    return path.substr(path.find_last_of('/') + 1);
}

struct OpenFile {
    Fd fd;
    struct stat stamp{};
};

OpenFile openMappedFile(const MemberSnapshot& snap, const std::vector<const Mapping*>& aliases,
                        bool allowPathFallback = true)
{
    auto openChecked = [&](const std::string& path) -> OpenFile {
        // Inspect with O_PATH first: a pathname replaced by a FIFO/device
        // must never be opened for I/O. Reopen the *verified* descriptor.
        Fd handle(openat(snap.directory.get(), path.c_str(), O_PATH | O_CLOEXEC));
        struct stat st{};
        if (handle.get() < 0 || fstat(handle.get(), &st) != 0 || !S_ISREG(st.st_mode) ||
            fileKey(st) != aliases.front()->file) return {};
        Fd fd(open(procfd(handle.get()).c_str(), O_RDONLY | O_CLOEXEC));
        struct stat actual{};
        if (fd.get() < 0 || fstat(fd.get(), &actual) != 0 || !sameStamp(st, actual)) return {};
        return {std::move(fd), actual};
    };

    // Prefer kernel references. map_files often needs CAP_CHECKPOINT_RESTORE
    // even for one's own mappings; the fallback is still checked by dev/ino.
    if (aliases.front()->file == fileKey(snap.imageInfo)) {
        auto opened = openChecked("exe");
        if (opened.fd.get() >= 0) return opened;
    }
    for (const auto* map : aliases) {
        char range[64];
        std::snprintf(range, sizeof(range), "map_files/%" PRIx64 "-%" PRIx64, map->begin, map->end);
        auto opened = openChecked(range);
        if (opened.fd.get() >= 0) return opened;
        if (allowPathFallback && !map->path.empty() && map->path.front() == '/') {
            opened = openChecked("root" + map->path);
            if (opened.fd.get() >= 0) return opened;
        }
    }
    fail(Status::Failed, "cannot pin file matching the member's executable mapping");
}

struct FilePoint { uint64_t address, offset; };

class Image {
public:
    explicit Image(const OpenFile& file, bool framesOnly = false)
        : size_(file.stamp.st_size < 0 ? 0 : static_cast<uint64_t>(file.stamp.st_size))
    {
        if (elf_version(EV_CURRENT) == EV_NONE) fail(Status::Failed, "libelf initialization failed");
        elf_.reset(elf_begin(file.fd.get(), ELF_C_READ, nullptr));
        if (!elf_) fail(Status::Failed, "cannot read mapped file as ELF");
        if (elf_kind(elf_.get()) != ELF_K_ELF) return;
        if (!gelf_getehdr(elf_.get(), &header_)) fail(Status::Unsupported, "invalid ELF header");
        size_t count = 0;
        if (elf_getphdrnum(elf_.get(), &count) != 0 || count > INT_MAX ||
            (framesOnly ? count > 128 : elf_getshdrstrndx(elf_.get(), &strings_) != 0))
            fail(Status::Unsupported, "invalid ELF program or section table");
        for (size_t i = 0; i < count; ++i) {
            GElf_Phdr p{};
            if (!gelf_getphdr(elf_.get(), static_cast<int>(i), &p))
                fail(Status::Unsupported, "invalid ELF program header");
            if (p.p_type != PT_LOAD && p.p_type != PT_NOTE) continue;
            if (!inRange(p.p_offset, 0, size_, p.p_filesz) ||
                (p.p_type == PT_LOAD && (p.p_filesz > p.p_memsz ||
                 p.p_memsz > UINT64_MAX - p.p_vaddr)))
                fail(Status::Unsupported, "ELF segment exceeds file or address bounds");
            if (p.p_type == PT_LOAD) loads_.push_back(p);
            else if (p.p_filesz) notes_.push_back(p);
        }
    }

    bool isElf() const { return elf_kind(elf_.get()) == ELF_K_ELF; }
    bool native() const { return isNative(header_); }
    bool dynamic() const { return header_.e_type == ET_DYN; }
    std::string buildId(bool segmentsOnly = false) const;
    const auto& loads() const { return loads_; }
    FilePoint function(std::string_view name) const;

    struct Site {
        FilePoint code;
        std::optional<FilePoint> semaphore;
        std::string args;
    };
    std::vector<Site> usdt(const UsdtMarker&, bool& duplicates) const;

private:
    struct Section {
        Elf_Scn* handle;
        GElf_Shdr hdr;
        std::string_view name;
    };
    Section section(Elf_Scn* scn) const;
    std::optional<FilePoint> translate(uint64_t address, uint32_t flags, uint64_t width) const;

    std::unique_ptr<Elf, decltype(&elf_end)> elf_{nullptr, elf_end};
    uint64_t size_;
    GElf_Ehdr header_{};
    size_t strings_ = 0;
    std::vector<GElf_Phdr> loads_, notes_;
};

Image::Section Image::section(Elf_Scn* scn) const
{
    GElf_Shdr h{};
    if (!scn || !gelf_getshdr(scn, &h)) fail(Status::Unsupported, "invalid ELF section");
    const char* name = strings_ == SHN_UNDEF ? "" : elf_strptr(elf_.get(), strings_, h.sh_name);
    if (!name) fail(Status::Unsupported, "invalid ELF section name");
    return {scn, h, name};
}

std::optional<FilePoint> Image::translate(uint64_t address, uint32_t flags, uint64_t width) const
{
    const GElf_Phdr* match = nullptr;
    for (const auto& p : loads_) {
        if (!inRange(address, p.p_vaddr, p.p_memsz, width)) continue;
        if (match) fail(Status::Ambiguous, "overlapping ELF load segments for target address");
        match = &p;
    }
    if (!match || !inRange(address, match->p_vaddr, match->p_filesz, width) ||
        !(match->p_flags & flags) || (flags == PF_W && (match->p_flags & PF_X))) return {};
    return FilePoint{address, match->p_offset + address - match->p_vaddr};
}

struct Note {
    uint32_t type;
    std::string_view name, desc;
};

template <typename F>
void eachNote(Elf_Data* data, F callback)
{
    if (!data || !data->d_buf) fail(Status::Unsupported, "invalid ELF notes data");
    const auto* bytes = static_cast<const char*>(data->d_buf);
    for (size_t offset = 0; offset < data->d_size;) {
        GElf_Nhdr note{};
        size_t name = 0, desc = 0;
        const auto next = gelf_getnote(data, offset, &note, &name, &desc);
        if (next <= offset || next > data->d_size ||
            !inRange(name, offset, next - offset, note.n_namesz) ||
            !inRange(desc, offset, next - offset, note.n_descsz))
            fail(Status::Unsupported, "truncated ELF note");
        callback(Note{note.n_type, {bytes + name, note.n_namesz}, {bytes + desc, note.n_descsz}});
        offset = next;
    }
}

std::string Image::buildId(bool segmentsOnly) const
{
    std::string found;
    const auto handle = [&](const Note& n) {
        if (n.type != NT_GNU_BUILD_ID || n.name != std::string_view("GNU\0", 4)) return;
        if (n.desc.empty() || n.desc.size() > 64) fail(Status::Unsupported, "invalid ELF GNU build ID");
        std::string hex;
        for (unsigned char c : n.desc) {
            hex += "0123456789abcdef"[c >> 4];
            hex += "0123456789abcdef"[c & 15];
        }
        if (!found.empty() && found != hex) fail(Status::Ambiguous, "conflicting ELF build IDs");
        found = std::move(hex);
    };
    size_t budget = 16384;
    for (const auto& p : notes_) {
        if (segmentsOnly) {
            if (p.p_filesz > budget) return {};
            budget -= p.p_filesz;
        }
        eachNote(elf_getdata_rawchunk(elf_.get(), p.p_offset, p.p_filesz,
                                    p.p_align == 8 ? ELF_T_NHDR8 : ELF_T_NHDR), handle);
    }
    if (segmentsOnly) return found;
    for (Elf_Scn* scn = nullptr; (scn = elf_nextscn(elf_.get(), scn));) {
        const auto s = section(scn);
        if (s.hdr.sh_type == SHT_NOTE && s.name == ".note.gnu.build-id")
            eachNote(elf_getdata(s.handle, nullptr), handle);
    }
    return found;
}

FilePoint Image::function(std::string_view name) const
{
    std::optional<FilePoint> found;
    bool unsupportedDefinition = false;
    for (Elf_Scn* scn = nullptr; (scn = elf_nextscn(elf_.get(), scn));) {
        const auto s = section(scn);
        if (s.hdr.sh_type != SHT_SYMTAB && s.hdr.sh_type != SHT_DYNSYM) continue;
        if (!s.hdr.sh_entsize || s.hdr.sh_size % s.hdr.sh_entsize)
            fail(Status::Unsupported, "invalid ELF symbol table");
        for (Elf_Data* d = nullptr; (d = elf_getdata(scn, d));) {
            if (d->d_size % s.hdr.sh_entsize || d->d_size / s.hdr.sh_entsize > INT_MAX)
                fail(Status::Unsupported, "invalid ELF symbol data");
            const auto count = static_cast<int>(d->d_size / s.hdr.sh_entsize);
            for (int i = 0; i < count; ++i) {
                GElf_Sym sym{};
                if (!gelf_getsym(d, i, &sym)) fail(Status::Unsupported, "invalid ELF symbol");
                const auto type = GELF_ST_TYPE(sym.st_info);
                if (sym.st_shndx == SHN_UNDEF || (type != STT_FUNC && type != STT_GNU_IFUNC)) continue;
                const char* spelling = elf_strptr(elf_.get(), s.hdr.sh_link, sym.st_name);
                if (!spelling) fail(Status::Unsupported, "invalid ELF symbol name");
                if (name != spelling) continue;
                if (type == STT_GNU_IFUNC || sym.st_shndx >= SHN_LORESERVE) {
                    unsupportedDefinition = true;
                    continue;
                }
                const auto defining = section(elf_getscn(elf_.get(), sym.st_shndx));
                if (!(defining.hdr.sh_flags & SHF_EXECINSTR) || defining.name == ".iplt" ||
                    defining.name == ".plt" || defining.name.substr(0, 5) == ".plt." ||
                    !inRange(sym.st_value, defining.hdr.sh_addr, defining.hdr.sh_size, 1)) {
                    unsupportedDefinition = true;
                    continue;
                }
                const auto point = translate(sym.st_value, PF_X, 1);
                if (!point) { unsupportedDefinition = true; continue; }
                if (found && found->offset != point->offset)
                    fail(Status::Ambiguous, "function name resolves to distinct ELF offsets");
                found = point;
            }
        }
    }
    if (unsupportedDefinition) fail(Status::Unsupported, "function has an unsupported definition");
    if (!found) fail(Status::NotFound, "no defined ELF function with the exact name");
    return *found;
}

std::string_view popString(std::string_view& desc)
{
    const auto end = desc.find('\0');
    if (end == std::string_view::npos) fail(Status::Unsupported, "unterminated ELF USDT note field");
    const auto field = desc.substr(0, end);
    desc.remove_prefix(end + 1);
    return field;
}

std::vector<Image::Site> Image::usdt(const UsdtMarker& marker, bool& duplicates) const
{
    Elf_Scn* notes = nullptr;
    std::optional<uint64_t> base;
    for (Elf_Scn* scn = nullptr; (scn = elf_nextscn(elf_.get(), scn));) {
        const auto s = section(scn);
        if (s.name == ".note.stapsdt") {
            if (notes || s.hdr.sh_type != SHT_NOTE)
                fail(Status::Unsupported, "invalid or repeated .note.stapsdt section");
            notes = scn;
        }
        if (s.name == ".stapsdt.base") {
            if (base || !s.hdr.sh_addr) fail(Status::Unsupported, "invalid .stapsdt.base section");
            base = s.hdr.sh_addr;
        }
    }
    if (!notes) fail(Status::NotFound, "mapped module has no .note.stapsdt section");
    std::map<uint64_t, Site> unique;
    auto* data = elf_getdata(notes, nullptr);
    eachNote(data, [&](const Note& n) {
        if (n.type != 3 || n.name != std::string_view("stapsdt\0", 8))
            fail(Status::Unsupported, "unexpected ELF USDT note type or owner");
        uint64_t addresses[3];
        if (n.desc.size() < sizeof addresses) fail(Status::Unsupported, "short ELF USDT address fields");
        std::memcpy(addresses, n.desc.data(), sizeof addresses); // ELF checked little endian, native x86-64.
        auto desc = n.desc.substr(sizeof addresses);
        const auto provider = popString(desc);
        const auto name = popString(desc);
        const auto args = popString(desc);
        if (provider.empty() || name.empty() || !desc.empty()) fail(Status::Unsupported, "invalid USDT note fields");
        if (name != marker.name || provider != marker.provider) return;
        if (base && *base != addresses[1]) fail(Status::Unsupported, "prelinked USDT notes are not supported");
        const auto code = translate(addresses[0], PF_X, 1);
        if (!code) fail(Status::Unsupported, "USDT site is outside a file-backed executable ELF segment");
        std::optional<FilePoint> semaphore;
        if (addresses[2]) {
            semaphore = translate(addresses[2], PF_W, sizeof(uint16_t));
            if (!semaphore || !semaphore->offset || semaphore->offset % alignof(uint16_t))
                fail(Status::Unsupported, "USDT semaphore is not aligned writable ELF file data");
        }
        const auto [it, inserted] = unique.try_emplace(code->offset, Site{*code, semaphore, std::string(args)});
        if (!inserted) {
            const auto other = it->second.semaphore;
            if (other.has_value() != semaphore.has_value() ||
                (other && other->offset != semaphore->offset) || it->second.args != args)
                fail(Status::Ambiguous, "conflicting USDT notes for the same ELF offset");
            duplicates = true;
        }
        if (unique.size() > 8) fail(Status::Unsupported, "USDT site limit exceeded");
    });
    if (elf_getdata(notes, data)) fail(Status::Unsupported, "fragmented ELF USDT note data");
    if (unique.empty()) fail(Status::NotFound, "no ELF USDT site for the exact provider and name");
    std::vector<Site> sites;
    for (auto& pair : unique) sites.push_back(std::move(pair.second));
    return sites;
}

struct Candidate {
    OpenFile file;
    std::unique_ptr<Image> image;
    std::string buildId;
};

Candidate chooseModule(const MemberSnapshot& snap, const ModuleSelector& selector)
{
    if ((!selector.basename && !selector.build_id) ||
        (selector.basename && (selector.basename->empty() || selector.basename->find('/') != std::string::npos)) ||
        (selector.build_id && selector.build_id->empty()))
        fail(Status::Unsupported, "target requires a basename or complete build ID selector");
    std::map<FileKey, std::vector<const Mapping*>> modules;
    for (const auto& m : snap.maps)
        if (m.executable() && m.file.second) modules[m.file].push_back(&m);

    std::optional<Candidate> selected;
    for (const auto& pair : modules) {
        const auto& maps = pair.second;
        if (selector.basename && std::none_of(maps.begin(), maps.end(), [&](const Mapping* m) {
                return mapBasename(m->path) == *selector.basename;
            })) continue;
        auto file = openMappedFile(snap, maps);
        auto image = std::make_unique<Image>(file);
        if (!image->isElf()) {
            if (!selector.build_id) fail(Status::Unsupported, "basename refers to a non-ELF executable mapping");
            continue;
        }
        auto id = image->buildId();
        if (selector.build_id && id != *selector.build_id) continue;
        if (selected) fail(Status::Ambiguous, "module selector matches more than one mapped ELF file");
        selected.emplace(Candidate{std::move(file), std::move(image), std::move(id)});
    }
    if (!selected) fail(Status::NotFound, "no matching ELF module in member executable mappings");
    if (!selected->image->native()) fail(Status::Unsupported, "target module is not native x86-64 ELF");
    return std::move(*selected);
}

struct LivePoint {
    uint64_t begin, end, offset, address;
    std::string perms;

    bool operator==(const LivePoint& other) const
    {
        return begin == other.begin && end == other.end && offset == other.offset &&
               address == other.address && perms == other.perms;
    }
};

LivePoint livePoint(const MemberSnapshot& snap, FileKey file, const FilePoint& point, bool executable)
{
    const Mapping* match = nullptr;
    for (const auto& m : snap.maps) {
        if (m.file != file || (executable ? !m.executable() : !m.writablePrivate()) ||
            !m.contains(point.offset, executable ? 1 : sizeof(uint16_t))) continue;
        if (match) fail(Status::Ambiguous, "target file offset is mapped more than once by member");
        match = &m;
    }
    if (!match) fail(Status::NotFound, "target offset lacks the required member mapping");
    // Writable or shared executable VMAs can look mapped but be skipped by
    // uprobe registration. Never count them as successful coverage.
    if (executable && !match->probeableCode())
        fail(Status::Unsupported, "target executable mapping is writable or shared");
    return {match->begin, match->end, match->offset, match->begin + (point.offset - match->offset), match->perms};
}

struct Evidence {
    ProcessIdentity member;
    OpenFile file;
    TargetFileIdentity identity;
    std::string procfdPath;
    FileKey procDirectory;
    struct stat mainImage{};
    bool dynamic = false;
    std::optional<FilePoint> function;
    std::optional<UsdtMarker> marker;
    bool duplicate_notes = false;
    std::vector<Image::Site> sites;
    std::vector<UsdtSite> resolvedSites;
    std::vector<LivePoint> mappings;
};

std::vector<LivePoint> witness(const MemberSnapshot& snap, const Evidence& evidence)
{
    const auto file = fileKey(evidence.file.stamp);
    std::vector<LivePoint> points;
    std::optional<uint64_t> bias;
    const auto pageSize = sysconf(_SC_PAGESIZE);
    if (pageSize <= 0) fail(Status::Failed, "cannot read system page size");
    const auto add = [&](const FilePoint& point, bool executable) {
        auto live = livePoint(snap, file, point, executable);
        const auto loadBias = live.address - point.address;
        if ((bias && *bias != loadBias) || (!evidence.dynamic && loadBias != 0) ||
            loadBias % static_cast<uint64_t>(pageSize))
            fail(Status::Unsupported, "member mappings do not identify one loaded ELF image");
        bias = loadBias;
        points.push_back(std::move(live));
    };
    if (evidence.function) add(*evidence.function, true);
    for (const auto& site : evidence.sites) {
        add(site.code, true);
        if (site.semaphore) add(*site.semaphore, false);
    }
    return points;
}

template <class Select>
Evidence resolve(const ProcessIdentity& member, const ModuleSelector& selector, Select select)
{
    auto snap = snapshot(member, true);
    auto candidate = chooseModule(snap, selector);
    auto [device, inode] = fileKey(candidate.file.stamp);
    Evidence result{};
    result.member = member;
    result.file = std::move(candidate.file);
    result.identity = {device, inode, std::move(candidate.buildId)};
    result.procfdPath = procfd(result.file.fd.get());
    result.procDirectory = fileKey(snap.procInfo);
    result.mainImage = snap.imageInfo;
    result.dynamic = candidate.image->dynamic();
    select(*candidate.image, result);
    result.mappings = witness(snap, result);
    return result;
}

#if (defined(JOBLENS_PROFILE_HAVE_UPROBE_LINK) && JOBLENS_PROFILE_HAVE_UPROBE_LINK) || \
    (defined(JOBLENS_PROFILE_HAVE_USDT) && JOBLENS_PROFILE_HAVE_USDT)
void requireLoaded(const bpf_program* program)
{
    if (!program || bpf_program__fd(program) < 0)
        fail(Status::Failed, "profile attach requires an already loaded BPF program");
}

bpf_link* finishAttach(bpf_link* link, const ResolvedTarget& target, const char* operation)
{
    const int saved = errno;
    const int error = link ? static_cast<int>(-libbpf_get_error(link)) : saved;
    if (!link || error) {
        const auto status = error == ENOTSUP || error == ENOSYS ? Status::Unsupported :
                            error == ESRCH ? Status::StaleMember : Status::Failed;
        throw TargetError(status, std::string(operation) + ": " + std::strerror(error ? error : EIO));
    }
    std::unique_ptr<bpf_link, decltype(&bpf_link__destroy)> cleanup(link, bpf_link__destroy);
    verifyTarget(target);
    return cleanup.release();
}
#endif

#if defined(JOBLENS_PROFILE_HAVE_USDT) && JOBLENS_PROFILE_HAVE_USDT
std::string readPmuAttribute(const char* name)
{
    Fd fd(open(name, O_RDONLY | O_CLOEXEC));
    struct statfs fs{};
    char bytes[64];
    if (fd.get() < 0 || fstatfs(fd.get(), &fs) != 0 || fs.f_type != SYSFS_MAGIC) return {};
    const auto count = read(fd.get(), bytes, sizeof bytes);
    return count > 0 && count < static_cast<ssize_t>(sizeof bytes) ? std::string(bytes, count) : std::string{};
}

void requireUsdtBackend(const bpf_program* program, const Evidence& evidence)
{
    // 1.5's usdt_manager uses the same cached multi-link feature as its USDT
    // program loader. Neither branch retries via a different backend on error.
    // Only admit versions with audited implementation (not just the API name).
    if (libbpf_major_version() != 1 || libbpf_minor_version() != 5)
        fail(Status::Unsupported, "USDT libbpf backend is not qualified");
    const char* section = bpf_program__section_name(program);
    const std::string_view name = section ? section : "";
    if (name != "usdt" && name.substr(0, 5) != "usdt/")
        fail(Status::Unsupported, "USDT requires an unmodified libbpf SEC(\"usdt\") attachment type");

    if (evidence.duplicate_notes)
        fail(Status::Unsupported, "libbpf USDT attach would re-expand duplicate notes");
    // Require cookies for ET_DYN with a procfd: libbpf's IP-based fallback
    // looks up pathnames in maps and cannot prove the same target here.
    if (evidence.dynamic && libbpf_probe_bpf_helper(BPF_PROG_TYPE_KPROBE, BPF_FUNC_get_attach_cookie, nullptr) != 1)
        fail(Status::Unsupported, "USDT on ET_DYN requires kernel BPF attach cookies");

    const bool multi = bpf_program__expected_attach_type(program) == BPF_TRACE_UPROBE_MULTI;
    bool anySemaphore = false, allSemaphore = true;
    for (const auto& site : evidence.resolvedSites) {
        anySemaphore |= site.ref_counter_offset != 0;
        allSemaphore &= site.ref_counter_offset != 0;
        if (!multi && site.ref_counter_offset > UINT32_MAX)
            fail(Status::Unsupported, "USDT semaphore offset exceeds the single-uprobe PMU field");
    }
    if (anySemaphore && readPmuAttribute("/sys/bus/event_source/devices/uprobe/format/ref_ctr_offset") != "config:32-63\n")
        fail(Status::Unsupported, "kernel USDT semaphore ref-counting cannot be verified");
    if (multi) return;
    const auto type = readPmuAttribute("/sys/bus/event_source/devices/uprobe/type");
    if (type.size() < 2 || type.back() != '\n' ||
        type.find_first_not_of("0123456789") != type.size() - 1)
        fail(Status::Unsupported, "positive-PID uprobe PMU is unavailable");
    // libbpf 1.5 has no USDT force-PMU option. Its legacy single-uprobe
    // branch rejects *before* creating a tracefs event if a ref-counter is
    // supplied. A sysfs precheck alone cannot give that guarantee for sites
    // without a semaphore (including a mixed marker).
    if (!allSemaphore)
        fail(Status::Unsupported, "single-uprobe USDT without a semaphore cannot exclude tracefs fallback");
}
#endif

} // namespace

// Build once per binding, never inside a ring callback. Only open kernel
// references to pinned regular files; never resolve job-supplied paths here.
FrameIndex indexFrames(const std::vector<ProcessIdentity>& members)
{
    FrameIndex index;
    size_t files = 1024, mappings = 4096;
    for (const auto& member : members) {
        if (!files || !mappings) break;
        MemberSnapshot snap;
        try {
            snap = snapshot(member, false);
        } catch (const TargetError&) {
            continue;
        }
        std::map<FileKey, std::vector<const Mapping*>> images;
        for (const auto& m : snap.maps) {
            if (!m.executable() || !m.file.second) continue;
            if (!mappings) break;
            --mappings;
            images[m.file].push_back(&m);
        }
        for (const auto& [file, aliases] : images) {
            if (!files) break;
            --files;
            try {
                auto pinned = openMappedFile(snap, aliases, false);
                Image image(pinned, true);
                if (!image.isElf() || !image.native()) continue;
                const auto hex = image.buildId(true);
                FrameIndex::Id id{};
                if (hex.empty() || hex.size() > id.size() * 2) continue;
                for (size_t i = 0; i < hex.size(); i += 2)
                    id[i / 2] = std::stoul(hex.substr(i, 2), nullptr, 16);
                std::vector<FrameIndex::Range> ranges;
                for (const auto& p : image.loads()) {
                    if (!(p.p_flags & PF_X)) continue;
                    for (const auto* m : aliases) {
                        const auto length = m->end - m->begin;
                        if (length > UINT64_MAX - m->offset) continue;
                        const auto begin = std::max(p.p_offset, m->offset);
                        const auto end = std::min(p.p_offset + p.p_filesz, m->offset + length);
                        if (begin < end) ranges.push_back({begin, end});
                    }
                }
                struct stat after{};
                if (!fstat(pinned.fd.get(), &after) && sameStamp(after, pinned.stamp))
                    index.add(member.pid, id, std::move(ranges));
            } catch (const TargetError&) {
                // Keep other DSOs and explicitly degrade unverifiable frames.
            }
        }
    }
    return index;
}

struct ResolvedTarget::State {
    explicit State(Evidence&& evidence) : evidence(std::move(evidence)) {}
    Evidence evidence;
};

TargetError::TargetError(TargetStatus status, const std::string& message)
    : std::runtime_error(message), status_(status) {}

ResolvedTarget::ResolvedTarget(std::unique_ptr<State> state) noexcept : state_(std::move(state)) {}
ResolvedTarget::~ResolvedTarget() = default;
ResolvedTarget::ResolvedTarget(ResolvedTarget&&) noexcept = default;
ResolvedTarget& ResolvedTarget::operator=(ResolvedTarget&&) noexcept = default;

const ResolvedTarget::State& ResolvedTarget::state() const
{
    if (!state_) fail(Status::Failed, "profile target no longer owns a file");
    return *state_;
}

int ResolvedTarget::fd() const noexcept { return state_ ? state_->evidence.file.fd.get() : -1; }
const std::string& ResolvedTarget::procfdPath() const { return state().evidence.procfdPath; }
const ProcessIdentity& ResolvedTarget::member() const { return state().evidence.member; }
const TargetFileIdentity& ResolvedTarget::identity() const { return state().evidence.identity; }
const std::vector<UsdtSite>& ResolvedTarget::sites() const { return state().evidence.resolvedSites; }

uint64_t ResolvedTarget::fileOffset() const
{
    const auto& function = state().evidence.function;
    if (!function) fail(Status::Unsupported, "USDT uses sites(), not a single function offset");
    return function->offset;
}

ResolvedTarget resolveFunction(const ProcessIdentity& member, const FunctionTarget& selector)
{
    if (selector.name.empty()) fail(Status::Unsupported, "function selector is empty");
    ResolvedTarget target(std::make_unique<ResolvedTarget::State>(
        resolve(member, selector.module, [&](const Image& image, Evidence& evidence) {
            evidence.function = image.function(selector.name);
        })));
    verifyTarget(target);
    return target;
}

ResolvedTarget resolveUsdt(const ProcessIdentity& member, const UsdtTarget& selector)
{
    if (selector.marker.provider.empty() || selector.marker.name.empty() ||
        selector.marker.provider.find('\0') != std::string::npos ||
        selector.marker.name.find('\0') != std::string::npos)
        fail(Status::Unsupported, "USDT selector requires a valid provider and marker");
    ResolvedTarget target(std::make_unique<ResolvedTarget::State>(
        resolve(member, selector.module, [&](const Image& image, Evidence& evidence) {
            evidence.marker = selector.marker;
            evidence.sites = image.usdt(selector.marker, evidence.duplicate_notes);
            for (const auto& site : evidence.sites)
                evidence.resolvedSites.push_back({site.code.offset, site.semaphore ? site.semaphore->offset : 0});
        })));
    verifyTarget(target);
    return target;
}

void verifyTarget(const ResolvedTarget& target)
{
    const auto& evidence = target.state().evidence;
    struct stat current{};
    if (fstat(evidence.file.fd.get(), &current) != 0 || !sameStamp(current, evidence.file.stamp))
        fail(Status::StaleMember, "pinned target file changed after resolution");
    const auto snap = snapshot(evidence.member, false);
    if (fileKey(snap.procInfo) != evidence.procDirectory || !sameStamp(snap.imageInfo, evidence.mainImage))
        fail(Status::StaleMember, "member or executable changed after resolution");
    try {
        if (witness(snap, evidence) == evidence.mappings) return;
    } catch (const TargetError& error) {
        if (error.status() == Status::Failed) throw;
    }
    fail(Status::StaleMember, "target's executable or semaphore mappings changed after resolution");
}

bpf_link* attachFunction(const bpf_program* program, const ResolvedTarget& target, bool retprobe, uint64_t cookie)
{
    const auto offset = target.fileOffset();
    verifyTarget(target);
#if defined(JOBLENS_PROFILE_HAVE_UPROBE_LINK) && JOBLENS_PROFILE_HAVE_UPROBE_LINK
    requireLoaded(program);
    bpf_uprobe_opts opts{};
    opts.sz = sizeof(opts);
    opts.attach_mode = PROBE_ATTACH_MODE_LINK;
    opts.retprobe = retprobe;
    opts.bpf_cookie = cookie;
    return finishAttach(bpf_program__attach_uprobe_opts(program, target.member().pid,
                        target.procfdPath().c_str(), offset, &opts), target, "positive-PID uprobe link");
#else
    (void)program;
    (void)offset;
    (void)retprobe;
    (void)cookie;
    fail(Status::Unsupported, "explicit positive-PID uprobe link backend was not built");
#endif
}

bpf_link* attachUsdt(const bpf_program* program, const ResolvedTarget& target, uint64_t cookie)
{
    const auto& evidence = target.state().evidence;
    if (!evidence.marker) fail(Status::Unsupported, "USDT attach requires a resolved marker");
    verifyTarget(target);
#if defined(JOBLENS_PROFILE_HAVE_USDT) && JOBLENS_PROFILE_HAVE_USDT
    requireLoaded(program);
    requireUsdtBackend(program, evidence);
    bpf_usdt_opts opts{};
    opts.sz = sizeof(opts);
    opts.usdt_cookie = cookie;
    return finishAttach(bpf_program__attach_usdt(program, target.member().pid, target.procfdPath().c_str(),
                        evidence.marker->provider.c_str(), evidence.marker->name.c_str(), &opts),
                        target, "positive-PID USDT attach");
#else
    (void)program;
    (void)cookie;
    fail(Status::Unsupported, "positive-PID USDT backend was not built");
#endif
}

} // namespace profile
