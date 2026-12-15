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
#include "collector/profile_io_ring.hpp"

#include <bpf/libbpf.h>
#include <bpf/libbpf_version.h>

#include <cstring>
#include <stdexcept>

#if LIBBPF_MAJOR_VERSION > 1 || (LIBBPF_MAJOR_VERSION == 1 && LIBBPF_MINOR_VERSION >= 5)
#define PROFILE_IO_HAS_RING_POS 1
#else
#define PROFILE_IO_HAS_RING_POS 0
#endif

namespace profile {

static_assert(sizeof(profile_io_sample) == 120, "I/O ring ABI changed");
static_assert(IoRing::recordBytes == 128, "I/O ring cursor stride changed");

bool IoRing::supported() noexcept { return PROFILE_IO_HAS_RING_POS; }

IoRing::IoRing(int map_fd, bool stacks) : stacks_(stacks)
{
#if PROFILE_IO_HAS_RING_POS
    buffer_ = ring_buffer__new(map_fd, receive, this, nullptr);
    if (buffer_ && (ring_ = ring_buffer__ring(buffer_, 0))) return;
    ring_buffer__free(buffer_);
#else
    (void)map_fd;
#endif
    throw std::runtime_error("cannot open a position-aware I/O ring (requires libbpf >= 1.5)");
}

IoRing::~IoRing() { ring_buffer__free(buffer_); }
int IoRing::epollFd() const noexcept { return ring_buffer__epoll_fd(buffer_); }

unsigned long IoRing::consumer() const noexcept
{
#if PROFILE_IO_HAS_RING_POS
    return ring__consumer_pos(ring_);
#else
    return 0;
#endif
}

unsigned long IoRing::producer() const noexcept
{
#if PROFILE_IO_HAS_RING_POS
    return ring__producer_pos(ring_);
#else
    return 0;
#endif
}

IoRing::Read IoRing::readOne(profile_io_stacked_sample& sample) noexcept
{
#if PROFILE_IO_HAS_RING_POS
    const auto before = consumer();
    sample = {};
    destination_ = &sample;
    received_ = Read::Busy;
    const int count = ring__consume_n(ring_, 1);
    destination_ = nullptr;
    const auto delta = consumer() - before;
    if (count == 0 && !delta && received_ == Read::Busy) return Read::Busy;
    if (count != 1 || received_ == Read::Busy) return Read::Error;
    if (delta != stride()) return Read::Malformed;
    return received_;
#else
    (void)sample;
    return Read::Error;
#endif
}

int IoRing::receive(void* context, void* data, std::size_t size) noexcept
{
    auto& self = *static_cast<IoRing*>(context);
    if (size == self.payloadSize() && self.destination_) {
        std::memcpy(self.destination_, data, size);
        self.received_ = Read::Item;
    } else {
        self.received_ = Read::Malformed;
    }
    return 0;
}

} // namespace profile
