// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include <nlohmann/json.hpp>

namespace joblens::capture {

// Private to the node capture owner. No writer route, persistent selection,
// or reader owns these probes. One worker reads; arm/revoke and bank flips
// share the execution/stop fence. Release and all substantial reads are off it.
struct Bounds { uint64_t earliest = 0, latest = 0, deadline = 0; };
struct Batch {
    std::vector<nlohmann::json> records;
    uint64_t faults = 0;
    bool finished = false;
    bool tail_complete = false;
    bool report_flushed = false;  // advance the next periodic reporting deadline
};

// Low bits are the common BpfCapture ABI. Higher bits describe session
// evidence/loss rather than importing different collectors' fault ABIs.
constexpr uint64_t producer_loss = 1ULL << 16;
constexpr uint64_t open_interval = 1ULL << 17;
constexpr uint64_t invalid_observation = 1ULL << 18;
constexpr uint64_t stack_truncated = 1ULL << 19;
constexpr uint64_t stack_resolution_degraded = 1ULL << 20;
constexpr uint64_t stack_clipped = 1ULL << 21;

// A pre-arm census is context for a capture, not a stack or a duration.
struct OffCpuStart {
    uint64_t begin_ns = 0, end_ns = 0;
    unsigned runnable = 0, sleeping = 0, uninterruptible = 0, other = 0;
    bool complete = true;

    bool ambiguousEmpty() const noexcept {
        return !complete || sleeping || uninterruptible || other;
    }
};

class Producer {
public:
    virtual ~Producer() = default;
    virtual std::optional<OffCpuStart> offCpuStart() const noexcept { return std::nullopt; }
    virtual bool arm(uint64_t duration_ns) noexcept = 0;
    virtual Bounds bounds() const noexcept = 0;
    virtual bool valid() const noexcept = 0;
    virtual void revoke() noexcept = 0;
    virtual Batch drain(bool final, bool periodic) = 0;
    virtual bool release() noexcept = 0;
    virtual uint64_t issues() const noexcept = 0;
};

// Optional capability: called under the stop fence for a periodic rotation;
// final rotation follows revoke. Draining and heavy reads stay off that fence.
class WindowRotation {
public:
    virtual ~WindowRotation() = default;
    virtual void rotate(bool final, uint64_t cutoff) = 0;
};
} // namespace joblens::capture
