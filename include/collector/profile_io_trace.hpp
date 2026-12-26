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

namespace profile {

bool ioTraceLayout(std::string_view format, bool enter, bool positioned) noexcept;
bool ioTraceAvailable(std::string_view op, bool positioned);
// Require a matching native BTF prototype before asking libbpf to load fentry.
bool ioVfsPrototypes(bool need_read, bool need_write);

} // namespace profile
