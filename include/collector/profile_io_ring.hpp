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
#pragma once

#include "ebpf/profile_file_io.h"

#include <cstddef>
#include <optional>

struct ring_buffer;
struct ring;

namespace profile {

class IoRing;

// A prefix is measured in ring bytes (including the aligned kernel header),
// not in output samples. Arithmetic intentionally follows unsigned mmap position wrap.
class IoRingPrefix {
public:
    static constexpr std::size_t recordBytes = (sizeof(profile_io_sample) + 8 + 7) & ~std::size_t{7};
    explicit IoRingPrefix(std::size_t stride = recordBytes) noexcept : stride_(stride) {}
    bool accept(unsigned long consumer, unsigned long producer) noexcept
    {
        if (end_ || !valid(producer - consumer)) return false;
        end_ = producer;
        return true;
    }
    std::optional<std::size_t> remaining(unsigned long consumer) const noexcept
    {
        if (!end_) return 0;
        const auto bytes = *end_ - consumer;
        if (!valid(bytes)) return std::nullopt;
        return bytes / stride_;
    }
    bool active() const noexcept { return end_.has_value(); }
    void reset() noexcept { end_.reset(); }

private:
    bool valid(unsigned long distance) const noexcept
    {
        return stride_ && distance <= PROFILE_IO_RING_BYTES && distance % stride_ == 0;
    }
    std::size_t stride_;
    std::optional<unsigned long> end_;
};

class IoRing {
public:
    static constexpr std::size_t recordBytes = IoRingPrefix::recordBytes;
    enum class Read { Busy, Item, Malformed, Error };
    static bool supported() noexcept;
    explicit IoRing(int map_fd, bool stacks = false);
    ~IoRing();
    IoRing(const IoRing&) = delete;
    IoRing& operator=(const IoRing&) = delete;
    int epollFd() const noexcept;
    unsigned long consumer() const noexcept;
    unsigned long producer() const noexcept;
    Read readOne(profile_io_stacked_sample&) noexcept;
    std::size_t stride() const noexcept { return (payloadSize() + 8 + 7) & ~std::size_t{7}; }

private:
    static int receive(void*, void* data, std::size_t size) noexcept;
    ring_buffer* buffer_ = nullptr;
    ring* ring_ = nullptr;
    std::size_t payloadSize() const noexcept { return stacks_ ? sizeof(profile_io_stacked_sample) : sizeof(profile_io_sample); }
    bool stacks_;
    profile_io_stacked_sample* destination_ = nullptr;
    Read received_ = Read::Busy;
};

} // namespace profile
