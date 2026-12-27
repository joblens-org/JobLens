// SPDX-License-Identifier: Apache-2.0
#include "collector/job_flamegraph_profile.hpp"
#include "common/procfs.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstring>
#include <exception>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>

namespace joblens::flamegraph {
capture::OffCpuStart scanInitialWaits(const VerifiedMembers& members, const std::string& proc_root)
{
    namespace fs = std::filesystem;
    capture::OffCpuStart result;
    // Bound even disappearing task entries. This runs once per off-CPU
    // session on the capture worker, outside the registry/receipt locks.
    constexpr unsigned max_tasks = 512;
    unsigned visited = 0;
    for (const auto& [pid, ticks] : members) {
        if (!ticks || read_proc_start_ticks(proc_root, pid) != ticks) {
            result.complete = false;
            continue;
        }
        const auto root = (fs::path(proc_root) / std::to_string(pid) / "task").string();
        std::error_code ec;
        fs::directory_iterator it(root, ec), end;
        bool leader = false;
        capture::OffCpuStart local;
        for (; !ec && it != end; it.increment(ec)) {
            if (visited == max_tasks) {
                result.complete = false;
                break;
            }
            ++visited;
            const auto name = it->path().filename().string();
            int tid = 0;
            const auto last = name.data() + name.size();
            const auto parsed = std::from_chars(name.data(), last, tid);
            if (parsed.ec != std::errc{} || parsed.ptr != last || tid <= 0) {
                result.complete = false;
                continue;
            }
            const auto stat = procfs_detail::read_stat_fields(root, tid);
            if (!stat || stat->size() <= 19 || stat->front().size() != 1) {
                result.complete = false;
                continue;
            }
            leader |= static_cast<uint32_t>(tid) == pid;
            switch (stat->front()[0]) {
                case 'R': ++local.runnable; break;
                case 'S': ++local.sleeping; break;
                case 'D': ++local.uninterruptible; break;
                default: ++local.other; break;
            }
        }
        if (ec || !leader) result.complete = false;
        // Do not carry counts from a recycled process into the receipt.
        if (read_proc_start_ticks(proc_root, pid) != ticks) {
            result.complete = false;
            continue;
        }
        result.runnable += local.runnable;
        result.sleeping += local.sleeping;
        result.uninterruptible += local.uninterruptible;
        result.other += local.other;
    }
    if (!visited) result.complete = false;
    return result;
}

namespace {
constexpr size_t max_rows = 64;
constexpr uint64_t locator_grace_ns = 250000000;
constexpr uint64_t max_observed_ns = std::numeric_limits<std::chrono::nanoseconds::rep>::max();

std::optional<uint64_t> number(std::string_view text, int base = 10)
{
    if (text.empty()) return std::nullopt;
    uint64_t value = 0;
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value, base);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) return std::nullopt;
    return value;
}

uint32_t bounded_option(const nlohmann::json& cfg, const char* name,
                        uint32_t fallback, uint32_t low, uint32_t high)
{
    const auto it = cfg.find(name);
    if (it == cfg.end()) return fallback;
    std::optional<uint64_t> value;
    if (it->is_string()) value = number(it->get_ref<const std::string&>());
    else if (it->is_number_unsigned()) value = it->get<uint64_t>();
    else if (it->is_number_integer() && it->get<int64_t>() >= 0) value = it->get<uint64_t>();
    if (!value || *value < low || *value > high)
        throw std::invalid_argument(std::string(name) + " must be an integer in [" +
                                    std::to_string(low) + ", " + std::to_string(high) + "]");
    return static_cast<uint32_t>(*value);
}

std::string safe_label(std::string_view label)
{
    std::string text;
    const auto length = std::min<size_t>(label.size(), 96);
    text.reserve(length);
    for (unsigned char c : label.substr(0, length))
        text += c > ' ' && c <= '~' && c != ';' ? static_cast<char>(c) : '_';
    return text.empty() ? "[unknown]" : text;
}

uint64_t add_weight(uint64_t a, uint64_t b)
{
    return a + std::min(b, std::numeric_limits<uint64_t>::max() - a);
}

void append_user_frame(std::string& stack, const bpf_stack_build_id& frame)
{
    static constexpr char hex[] = "0123456789abcdef";
    stack += ";u:";
    for (const auto byte : frame.build_id) {
        stack += hex[byte >> 4];
        stack += hex[byte & 15];
    }
    stack += "+0x";
    char digits[16];
    const auto encoded = std::to_chars(digits, digits + sizeof(digits), frame.offset, 16);
    stack.append(digits, encoded.ptr);
}
} // namespace

Options Options::parse(const nlohmann::json& cfg)
{
    Options result;
    if (!cfg.is_object() || !cfg.contains("mode") || !cfg["mode"].is_string())
        throw std::invalid_argument("mode must be 'oncpu' or 'offcpu'");
    const auto& mode = cfg["mode"].get_ref<const std::string&>();
    result.user_depth = bounded_option(cfg, "user_depth", result.user_depth, 1, JF_USER_DEPTH);
    result.kernel_depth = bounded_option(cfg, "kernel_depth", result.kernel_depth, 1, JF_KERNEL_DEPTH);
    if (mode == "oncpu") {
        if (cfg.contains("min_block_us") || cfg.contains("max_offcpu_per_cpu") || cfg.contains("pending_limit"))
            throw std::invalid_argument("offcpu options are not valid in oncpu mode");
        result.sample_hz = bounded_option(cfg, "sample_hz", result.sample_hz, 1, 99);
    } else if (mode == "offcpu") {
        if (cfg.contains("sample_hz")) throw std::invalid_argument("sample_hz is only valid in oncpu mode");
        result.mode = Mode::OffCpu;
        result.min_block_us = bounded_option(cfg, "min_block_us", result.min_block_us, 1, 1000000);
        result.max_offcpu_per_cpu = bounded_option(cfg, "max_offcpu_per_cpu", result.max_offcpu_per_cpu, 1, 200);
        result.pending_limit = bounded_option(cfg, "pending_limit", result.pending_limit, 8, JF_MAX_PENDING);
    } else {
        throw std::invalid_argument("mode must be 'oncpu' or 'offcpu'");
    }
    return result;
}

void replace_members(VerifiedMembers& installed, const VerifiedMembers& wanted,
                     const std::function<void(uint32_t, uint64_t)>& put,
                     const std::function<void(uint32_t)>& remove,
                     const std::function<void()>& activate)
{
    try {
        for (auto it = installed.begin(); it != installed.end();) {
            if (wanted.count(it->first)) { ++it; continue; }
            remove(it->first);
            it = installed.erase(it);
        }
        for (const auto& [pid, ticks] : wanted) {
            auto [it, inserted] = installed.try_emplace(pid, ticks);
            try { put(pid, ticks); }
            catch (...) { if (inserted) installed.erase(it); throw; }
            it->second = ticks;
        }
        if (!wanted.empty()) activate();
    } catch (...) {
        // No epoch is active. Return all tracked capacity immediately so
        // another attached job can use it on the very next callback. If an
        // erase itself fails, retain that key for retry rather than losing
        // track of it, and keep attempting the remaining bounded set.
        std::exception_ptr release_error;
        for (auto it = installed.begin(); it != installed.end();) {
            try {
                remove(it->first);
                it = installed.erase(it);
            } catch (...) {
                if (!release_error) release_error = std::current_exception();
                ++it;
            }
        }
        if (release_error) std::rethrow_exception(release_error);
        throw;
    }
}

std::vector<int> online_cpus(std::string_view text)
{
    constexpr uint64_t cpu_max = 8191;
    std::vector<int> cpus;
    for (;;) {
        const auto comma = text.find(',');
        const auto range = text.substr(0, comma);
        const auto dash = range.find('-');
        const auto first = number(range.substr(0, dash));
        const auto last = dash == std::string_view::npos ? first : number(range.substr(dash + 1));
        if (!first || !last || *first > *last || *last > cpu_max ||
            (!cpus.empty() && *first <= static_cast<uint64_t>(cpus.back())))
            throw std::invalid_argument("invalid /sys/devices/system/cpu/online");
        for (uint64_t cpu = *first; cpu <= *last; ++cpu) cpus.push_back(static_cast<int>(cpu));
        if (comma == std::string_view::npos) return cpus;
        text.remove_prefix(comma + 1);
    }
}

bool eligible_member(int pid, uint64_t start_ticks, std::string_view boot,
                     std::string_view current_boot) noexcept
{
    return pid > 0 && start_ticks > 0 && !current_boot.empty() && current_boot == boot;
}

bool reap_pending(const jf_pending_key& key, bool admitted,
                  const jf_pending_key* locator, uint64_t now_ns) noexcept
{
    if (!admitted) return true;
    if (now_ns < key.since_ns || now_ns - key.since_ns < locator_grace_ns) return false;
    return !locator || locator->cookie != key.cookie || locator->since_ns != key.since_ns ||
           locator->tid != key.tid;
}

KernelSymbols KernelSymbols::read(std::istream& input)
{
    KernelSymbols result;
    // Restrict to non-module core-text addresses. A symbol from an unloaded
    // module must not resolve another module's later allocation.
    std::string line;
    for (size_t count = 0; count < 1000000 && std::getline(input, line); ++count) {
        std::string_view rest(line);
        auto field = [&]() -> std::string_view {
            constexpr std::string_view spaces = " \t\r\v\f";
            const auto start = rest.find_first_not_of(spaces);
            if (start == rest.npos) return {};
            rest.remove_prefix(start);
            const auto token = rest.substr(0, rest.find_first_of(spaces));
            rest.remove_prefix(token.size());
            return token;
        };
        const auto address = field();
        const auto kind = field();
        const auto name = field();
        if (kind.size() != 1 || name.empty() || !field().empty()) continue;
        const char type = kind.front();
        const bool text = type == 'T' || type == 't' || type == 'W' || type == 'w';
        if (!text && name != "_stext" && name != "_etext") continue;
        const auto ip = number(address, 16);
        if (!ip || *ip == 0) continue;
        if (name == "_stext") { result.first_ = *ip; continue; }
        if (name == "_etext") { result.end_ = *ip; continue; }
        if (text && result.symbols_.size() < 300000)
            result.symbols_.emplace_back(*ip, safe_label(name));
    }
    if (!result.first_ || result.end_ <= result.first_) {
        // e.g. kallsyms read blocked by kernel's address-visibility policy.
        return {};
    }
    const auto outside = [&](const auto& symbol) {
        return symbol.first < result.first_ || symbol.first >= result.end_;
    };
    result.symbols_.erase(std::remove_if(result.symbols_.begin(), result.symbols_.end(), outside),
                          result.symbols_.end());
    std::sort(result.symbols_.begin(), result.symbols_.end());
    return result;
}

std::string_view KernelSymbols::resolve(uint64_t ip) const
{
    if (ip < first_ || ip >= end_) return {};
    auto next = std::upper_bound(symbols_.begin(), symbols_.end(), ip,
                                 [](uint64_t key, const auto& row) { return key < row.first; });
    return next == symbols_.begin() ? std::string_view{} : std::string_view(std::prev(next)->second);
}

namespace {
using Stack = std::map<std::string, uint64_t>::value_type;

std::vector<const Stack*> rankedStacks(const Snapshot& snapshot)
{
    std::vector<const Stack*> rows;
    rows.reserve(snapshot.stacks.size());
    for (const auto& row : snapshot.stacks) rows.push_back(&row);
    std::sort(rows.begin(), rows.end(), [](const Stack* a, const Stack* b) {
        return a->second != b->second ? a->second > b->second : a->first < b->first;
    });
    return rows;
}

void retainTop(Snapshot& snapshot, size_t limit)
{
    if (snapshot.stacks.size() <= limit) return;
    const auto rows = rankedStacks(snapshot);
    for (size_t i = limit; i < rows.size(); ++i) {
        snapshot.clipped_weight = add_weight(snapshot.clipped_weight, rows[i]->second);
        snapshot.stacks.erase(rows[i]->first);
    }
}
} // namespace

std::string Snapshot::folded() const
{
    std::string out;
    for (const auto& [stack, weight] : stacks)
        out += stack + ' ' + std::to_string(weight) + '\n';
    if (clipped_weight) out += "[other-stacks] " + std::to_string(clipped_weight) + '\n';
    return out;
}

nlohmann::json Snapshot::stackWindow() const
{
    return {{"samples_total", samples_total}, {"stacks_returned", stacks.size()},
            {"stacks_total", candidates_compacted ? nlohmann::json(nullptr) : nlohmann::json(stack_candidates)},
            {"candidates_compacted", candidates_compacted}, {"truncated", clipped_weight != 0},
            {"rank_by", "retained_weight_desc"}};
}

nlohmann::json Snapshot::frameRefs(bool ranked) const
{
    auto refs = nlohmann::json::array();
    std::map<std::pair<std::string, std::string>, size_t> positions;
    for (const auto& [stack, weight] : stacks) {
        std::set<std::string> seen;
        const auto separator = stack.find(';');
        const auto comm = separator == std::string::npos ? stack : stack.substr(0, separator);
        size_t begin = separator == std::string::npos ? stack.size() : separator + 1;
        while (begin < stack.size()) {
            const auto end = stack.find(';', begin);
            const auto frame = stack.substr(begin, end == std::string::npos ? std::string::npos : end - begin);
            if (frame.rfind("u:", 0) == 0) {
                const auto plus = frame.find("+0x", 2);
                const auto build = frame.substr(2, plus == std::string::npos ? std::string::npos : plus - 2);
                const auto offset = plus == std::string::npos ? std::string{} : frame.substr(plus + 3);
                const auto validHex = [](std::string_view value) {
                    return !value.empty() && std::all_of(value.begin(), value.end(), [](unsigned char c) {
                        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
                    });
                };
                if (build.size() == 40 && validHex(build) && validHex(offset)) {
                    if (!ranked || seen.insert(frame).second) {
                        const auto entry = ranked ? positions.emplace(std::make_pair(comm, frame), refs.size())
                                                  : std::make_pair(positions.end(), true);
                        if (entry.second) {
                            refs.push_back({{"comm", comm}, {"frame", frame}, {"build_id", build},
                                            {"offset", "0x" + offset}, {"offset_kind", "elf_file_offset"},
                                            {"weight", weight}});
                        } else {
                            auto& sum = refs[entry.first->second]["weight"];
                            sum = add_weight(sum.get<uint64_t>(), weight);
                        }
                    }
                }
            }
            if (end == std::string::npos) break;
            begin = end + 1;
        }
    }
    // Equal weights retain the deterministic traversal order of stacks.
    if (ranked) std::stable_sort(refs.begin(), refs.end(), [](const auto& a, const auto& b) {
        return a.at("weight") > b.at("weight");
    });
    return refs;
}

std::vector<Snapshot> Snapshot::parts() const
{
    // Keep every folded row. Metadata is shared by the parts, loss counters
    // belong to the reporting interval and must only be counted once.
    std::vector<Snapshot> result(1);
    result.front().observed = observed;
    result.front().total_weight = result.front().clipped_weight = clipped_weight;
    size_t bytes = 0;
    for (const auto* row : rankedStacks(*this)) {
        const auto& [stack, weight] = *row;
        const auto cost = nlohmann::json(stack).dump().size() + 24;
        if (result.back().stacks.size() == max_rows || bytes + cost > 58 * 1024) {
            result.emplace_back();
            result.back().observed = observed;
            bytes = 0;
        }
        result.back().stacks.emplace(stack, weight);
        result.back().total_weight += weight;
        bytes += cost;
    }
    return result;
}

uint64_t Snapshot::qualityFlags(const jf_losses& losses) const noexcept
{
    uint64_t flags = 0;
    if (losses.ring_full || losses.pending_full || losses.locator_error || losses.rate_limited)
        flags |= capture::producer_loss;
    if (losses.stack_unavailable || unresolved_samples || unresolved_user_samples ||
        invalid_user_offset_samples || unverified_user_samples)
        flags |= capture::stack_resolution_degraded;
    if (stack_at_limit_samples) flags |= capture::stack_truncated;
    if (clipped_weight) flags |= capture::stack_clipped;
    return flags;
}

void Windows::bind(uint64_t job, uint64_t cookie, uint64_t member_epoch, ::profile::FrameIndex frames)
{
    if (!job || !cookie || !member_epoch) { erase(job); return; }
    auto it = bindings_.find(job);
    if (it == bindings_.end() || it->second.cookie != cookie || it->second.epoch != member_epoch)
        bindings_.insert_or_assign(job, Binding{cookie, member_epoch, std::move(frames), {}});
}

void Windows::erase(uint64_t job)
{
    bindings_.erase(job);
}

bool Windows::add(const void* bytes, size_t len, const KernelSymbols& symbols)
{
    if (!bytes || len != sizeof(jf_ring_sample)) return false;
    jf_ring_sample record;
    std::memcpy(&record, bytes, sizeof(record)); // allow a byte-aligned source
    const auto& event = record.sample;
    if (!event.weight || !event.tgid || event.user_frames > options_.user_depth + 1 ||
        event.kernel_frames > options_.kernel_depth + 1 || event.user_frames > JF_USER_DEPTH + 1 ||
        event.kernel_frames > JF_KERNEL_DEPTH + 1) return false;
    auto selected = bindings_.find(event.job_id);
    if (selected == bindings_.end() || selected->second.cookie != event.cookie ||
        selected->second.epoch != event.member_epoch) return false;
    auto& window = selected->second.window;
    const auto terminator = static_cast<const char*>(std::memchr(event.comm, '\0', sizeof(event.comm)));
    std::string stack = safe_label(std::string_view(event.comm, terminator ?
                                                    terminator - event.comm : sizeof(event.comm)));
    const auto bare_name = stack.size();
    bool resolved = false;
    const bool user_cut = event.user_frames > options_.user_depth;
    const bool kernel_cut = event.kernel_frames > options_.kernel_depth;
    bool unresolved_user = false, invalid_offset = false, unverified = false;
    for (size_t i = event.user_frames - user_cut; i; --i) {
        const auto& frame = event.user[i - 1];
        if (frame.status == BPF_STACK_BUILD_ID_EMPTY) continue;
        if (frame.status == BPF_STACK_BUILD_ID_VALID) {
            using Index = ::profile::FrameIndex;
            Index::Id id;
            static_assert(sizeof(frame.build_id) == sizeof(id));
            std::memcpy(id.data(), frame.build_id, id.size());
            const auto match = selected->second.frames.check(event.tgid, id, frame.offset);
            if (match == Index::Match::Valid) {
                append_user_frame(stack, frame);
                resolved = true;
                continue;
            }
            invalid_offset |= match == Index::Match::InvalidOffset;
            unverified |= match == Index::Match::Unverified;
        } else if (frame.status == BPF_STACK_BUILD_ID_IP) unresolved_user = true;
        else unverified = true;
        stack += ";[user-unresolved]";
    }
    if (unresolved_user) ++window.unresolved_user_samples;
    if (invalid_offset) ++window.invalid_user_offset_samples;
    if (unverified) ++window.unverified_user_samples;
    for (size_t i = event.kernel_frames - kernel_cut; i; --i) {
        if (!event.kernel[i - 1]) continue;
        const auto symbol = symbols.resolve(event.kernel[i - 1]);
        if (symbol.empty()) stack += ";[kernel-unresolved]";
        else {
            stack += ";k:";
            stack += symbol;
            resolved = true;
        }
    }
    if (!resolved) ++window.unresolved_samples;
    if (stack.size() == bare_name) stack += ";[no-stack]";
    if (user_cut) ++window.user_depth_exceeded;
    if (kernel_cut) ++window.kernel_depth_exceeded;
    if (user_cut || kernel_cut)
        ++window.stack_at_limit_samples;
    auto found = window.stacks.find(stack);
    if (found != window.stacks.end()) found->second = add_weight(found->second, event.weight);
    else {
        window.stacks.emplace(std::move(stack), event.weight);
        // Allow late arrivals to accumulate. Under sustained overload, compact
        // in batches; dropped weight is never attributed to a retained stack.
        if (window.stacks.size() > 4 * rows_) {
            retainTop(window, 2 * rows_);
            window.candidates_compacted = true;
        }
    }
    ++window.samples_total;

    // Clipped stacks also contribute to the snapshot. Keep the legacy weight
    // for unproven times, but never stream a partial observation window.
    const ObservationBounds observed{record.observed_begin_ns, record.observed_end_ns};
    if (!observed.begin_ns || observed.end_ns < observed.begin_ns || observed.end_ns > max_observed_ns ||
        event.weight != (observed.begin_ns == observed.end_ns ? 1 : observed.end_ns - observed.begin_ns)) {
        window.observed.reset();
    } else if (!window.total_weight) { // Only an empty snapshot can begin proving bounds.
        window.observed = observed;
    } else if (window.observed) {
        window.observed->begin_ns = std::min(window.observed->begin_ns, observed.begin_ns);
        window.observed->end_ns = std::max(window.observed->end_ns, observed.end_ns);
    }
    window.total_weight = add_weight(window.total_weight, event.weight);
    return true;
}

Snapshot Windows::take(uint64_t job)
{
    auto it = bindings_.find(job);
    if (it == bindings_.end()) return {};
    auto snapshot = std::exchange(it->second.window, {});
    snapshot.stack_candidates = snapshot.stacks.size();
    retainTop(snapshot, rows_);
    return snapshot;
}
} // namespace joblens::flamegraph
