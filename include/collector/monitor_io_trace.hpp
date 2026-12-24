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

#include <string_view>

struct bpf_object;

namespace monitor_io {
struct TraceLayout {
    unsigned nr;
    unsigned payload;
};

bool matchesFormat(std::string_view format, std::string_view syscall, bool enter, TraceLayout layout) noexcept;
bool validateTracepoints(const bpf_object* object);
} // namespace monitor_io
