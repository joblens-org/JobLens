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

#include <charconv>
#include <string_view>

namespace syscall_trace {
inline std::string_view trim(std::string_view value)
{
    const auto at = value.find_first_not_of(" \t\r");
    if (at == std::string_view::npos) return {};
    return value.substr(at, value.find_last_not_of(" \t\r") - at + 1);
}

inline unsigned number(std::string_view line, std::string_view label)
{
    const auto at = line.find(label);
    if (at == std::string_view::npos) return ~0u;
    auto value = line.substr(at + label.size());
    value = trim(value.substr(0, value.find(';')));
    unsigned n = 0;
    if (value.empty()) return ~0u;
    const auto r = std::from_chars(value.data(), value.data() + value.size(), n);
    return r.ec == std::errc{} && r.ptr == value.data() + value.size() ? n : ~0u;
}

template <class Visitor>
bool fields(std::string_view format, Visitor accept) noexcept
{
    while (!format.empty()) {
        auto line = trim(format.substr(0, format.find('\n')));
        const auto newline = format.find('\n');
        format = newline == std::string_view::npos ? std::string_view{} : format.substr(newline + 1);
        if (line.substr(0, 6) != "field:") continue;
        const auto semi = line.find(';');
        if (semi == std::string_view::npos) return false;
        const auto decl = trim(line.substr(6, semi - 6));
        const auto delim = decl.find_last_of(" \t*");
        const auto name = delim == std::string_view::npos ? decl : decl.substr(delim + 1);
        const auto offset = number(line, "offset:");
        const auto width = number(line, "size:");
        if (offset == ~0u || width == ~0u || width == 0 ||
            !accept(name, trim(decl.substr(0, delim)), offset, width, number(line, "signed:"))) return false;
    }
    return true;
}
} // namespace syscall_trace
