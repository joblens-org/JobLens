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

#include <nlohmann/json_fwd.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace profile {

enum class Syscall { Uname, Getrusage, Read, Write, Pread64, Pwrite64 };
enum class GroupBy { Target, Member };
enum class Pairing { Strict, X86Lifo8 };
enum class IdentityMode { Object, FdOnly };
enum class Stack { None, User };

struct ModuleSelector {
    std::optional<std::string> basename;
    std::optional<std::string> build_id;
};

struct FunctionTarget {
    ModuleSelector module;
    std::string name;
};

struct UsdtMarker {
    std::string provider;
    std::string name;
};

struct UsdtTarget {
    ModuleSelector module;
    UsdtMarker marker;
};

struct UsdtPair {
    ModuleSelector module;
    UsdtMarker begin;
    UsdtMarker end;
};

struct PointOptions {
    std::variant<Syscall, FunctionTarget, UsdtTarget> target;
    GroupBy group_by = GroupBy::Target;
};

struct SpanOptions {
    std::variant<FunctionTarget, UsdtPair> target;
    Pairing pairing = Pairing::Strict;
    std::optional<unsigned> tail_us;
};

struct FileIOOptions {
    std::vector<Syscall> ops;
    IdentityMode identity_mode = IdentityMode::Object;
    unsigned sample_every = 64;
    std::optional<unsigned> tail_us = 10000;
    Stack stack = Stack::None;
    unsigned summary_ms = 1000;
};

using Options = std::variant<PointOptions, SpanOptions, FileIOOptions>;

// Only validates instance options; availability, target resolution and binding
// are independent of parsing. Invalid configuration throws std::invalid_argument.
[[nodiscard]] Options parseOptions(std::string_view type, const nlohmann::json& options);

} // namespace profile
