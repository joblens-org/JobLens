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

#include "core/output_record.h"

namespace joblens::profile {

inline constexpr size_t kMaxMetadata = 16 * 1024;
inline constexpr size_t kMaxDocument = 256 * 1024;
inline constexpr size_t kMaxBinary = 4 * 1024 * 1024;

struct FrameTooLarge {};

// The binary body borrows the in-flight immutable record; its owner must keep
// that record until the frame has finished. The JSON body is encoded once.
struct StreamFrame {
    std::string prefix;
    std::string json_body;
    const Binary* binary = nullptr;
    size_t size() const;
    ssize_t write_some(int fd, size_t offset, size_t max_bytes) const;
};

StreamFrame make_stream_frame(const nlohmann::json& metadata,
                              const OutputPayload* payload = nullptr);

} // namespace joblens::profile
