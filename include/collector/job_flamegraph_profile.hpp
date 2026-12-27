// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "ebpf/job_flamegraph.h"
#include "collector/profile_session.hpp"
#include "collector/profile_frame_index.hpp"

#include <nlohmann/json_fwd.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <istream>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace joblens::flamegraph {

enum class Mode { OnCpu, OffCpu };

struct Options {
    Mode mode = Mode::OnCpu;
    uint32_t sample_hz = 49;
    uint32_t min_block_us = 1000;
    uint32_t max_offcpu_per_cpu = 100;
    uint32_t pending_limit = JF_MAX_PENDING;
    uint32_t user_depth = 64;
    uint32_t kernel_depth = 32;

    static Options parse(const nlohmann::json& cfg);
};

using VerifiedMembers = std::map<uint32_t, uint64_t>;
capture::OffCpuStart scanInitialWaits(const VerifiedMembers& members, const std::string& proc_root);
// The caller has disarmed this job. Publish the complete new set before
// activating; errors release installed keys (except failed deletes, tracked
// for retry). Bound the input to the job's verified-member limit.
void replace_members(VerifiedMembers& installed, const VerifiedMembers& wanted,
                     const std::function<void(uint32_t, uint64_t)>& put,
                     const std::function<void(uint32_t)>& remove,
                     const std::function<void()>& activate);

std::vector<int> online_cpus(std::string_view text);
bool eligible_member(int pid, uint64_t start_ticks, std::string_view boot,
                     std::string_view current_boot) noexcept;
// Exact payload keys make pruning safe across TID reuse. The locator can lag a
// newly inserted payload for a short period; a revoked epoch needs no grace.
bool reap_pending(const jf_pending_key& key, bool admitted,
                  const jf_pending_key* locator, uint64_t now_ns) noexcept;

class KernelSymbols {
public:
    static KernelSymbols read(std::istream& input);
    bool empty() const noexcept { return symbols_.empty(); }
    std::string_view resolve(uint64_t ip) const;

private:
    uint64_t first_ = 0;
    uint64_t end_ = 0;
    std::vector<std::pair<uint64_t, std::string>> symbols_;
};

struct ObservationBounds {
    uint64_t begin_ns;
    uint64_t end_ns;
};

struct Snapshot {
    std::map<std::string, uint64_t> stacks;
    uint64_t total_weight = 0;
    uint64_t clipped_weight = 0;
    uint64_t samples_total = 0;
    size_t stack_candidates = 0;
    bool candidates_compacted = false;
    uint64_t unresolved_samples = 0;
    uint64_t stack_at_limit_samples = 0;
    uint64_t user_depth_exceeded = 0;
    uint64_t kernel_depth_exceeded = 0;
    uint64_t unresolved_user_samples = 0;
    uint64_t invalid_user_offset_samples = 0;
    uint64_t unverified_user_samples = 0;
    uint64_t qualityFlags(const jf_losses& losses) const noexcept;
    // Bounded records for the timed capture log, including structured refs.
    std::vector<Snapshot> parts() const;
    // Absent when empty or any folded contribution has unproven bounds.
    std::optional<ObservationBounds> observed;

    std::string folded() const;
    nlohmann::json stackWindow() const;
    // Bounded structured user-frame references for deferred symbolization.
    // The folded string remains the compatibility representation.
    nlohmann::json frameRefs(bool ranked = false) const;
};

// One mode-wide ring feeds many windows; both routing and take() are keyed by
// JobID. A different attachment or membership epoch replaces the old window.
class Windows {
public:
    explicit Windows(Options options = {}, size_t rows = 64)
        : options_(options), rows_(rows) {}
    void bind(uint64_t job, uint64_t cookie, uint64_t member_epoch, ::profile::FrameIndex frames);
    void erase(uint64_t job);
    bool add(const void* bytes, size_t len, const KernelSymbols& symbols);
    Snapshot take(uint64_t job);

private:
    Options options_;
    size_t rows_;
    struct Binding {
        uint64_t cookie;
        uint64_t epoch;
        ::profile::FrameIndex frames;
        Snapshot window;
    };
    std::map<uint64_t, Binding> bindings_;
};

} // namespace joblens::flamegraph
