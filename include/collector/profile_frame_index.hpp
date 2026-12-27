// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <utility>
#include <vector>

struct ProcessIdentity;

namespace profile {
// Immutable after membership publication. Ranges are file bytes, never VAs.
// Linux zero-pads shorter GNU IDs to the 20-byte stack ABI.
class FrameIndex {
public:
    using Id = std::array<unsigned char, 20>;
    struct Range { uint64_t begin, end; }; // half-open
    enum class Match { Valid, InvalidOffset, Unverified };

    void add(uint32_t pid, const Id& id, std::vector<Range> ranges)
    {
        if (id == Id{}) return;
        auto [it, inserted] = entries_.try_emplace({pid, id}, std::move(ranges));
        // Two distinct files claiming the same (possibly padded) ID.
        if (!inserted) it->second.clear();
    }

    Match check(uint32_t pid, const Id& id, uint64_t offset) const
    {
        if (offset > INT64_MAX) return Match::InvalidOffset;
        auto it = entries_.find({pid, id});
        if (it == entries_.end() || it->second.empty()) return Match::Unverified;
        unsigned matches = 0;
        for (const auto& r : it->second)
            if (offset >= r.begin && offset < r.end) ++matches;
        return matches == 1 ? Match::Valid : Match::InvalidOffset;
    }

private:
    std::map<std::pair<uint32_t, Id>, std::vector<Range>> entries_;
};

FrameIndex indexFrames(const std::vector<ProcessIdentity>& members);
} // namespace profile
