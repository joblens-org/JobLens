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
#include "collector/profile_capture.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <initializer_list>
#include <stdexcept>
#include <utility>

namespace profile {
namespace {
using nlohmann::json;

[[noreturn]] void invalid(const std::string& path, const char* reason)
{
    throw std::invalid_argument(path + ": " + reason);
}

void keys(const json& obj, const std::string& path, std::initializer_list<std::string_view> allowed)
{
    if (!obj.is_object()) invalid(path, "expected an object");
    for (auto field = obj.begin(); field != obj.end(); ++field) {
        if (std::find(allowed.begin(), allowed.end(), field.key()) == allowed.end()) {
            invalid(path + '.' + field.key(), "unknown field");
        }
    }
}

const json& require(const json& obj, const std::string& path, const char* name)
{
    const auto field = obj.find(name);
    if (field == obj.end()) invalid(path + '.' + name, "required field is missing");
    return *field;
}

const std::string& text(const json& value, const std::string& path)
{
    if (!value.is_string()) invalid(path, "expected a string");
    return value.get_ref<const std::string&>();
}

template<typename E>
E choice(const json& value, const std::string& path,
         std::initializer_list<std::pair<std::string_view, E>> allowed)
{
    const auto& name = text(value, path);
    for (const auto& candidate : allowed) {
        if (candidate.first == name) return candidate.second;
    }
    invalid(path, "unsupported value");
}

unsigned decimal(const json& value, const std::string& path, unsigned min, unsigned max)
{
    std::uint64_t parsed;
    if (value.is_number_unsigned()) {
        parsed = value.get<std::uint64_t>();
    } else if (value.is_number_integer() && value.get<std::int64_t>() >= 0) {
        parsed = static_cast<std::uint64_t>(value.get<std::int64_t>());
    } else if (value.is_string()) {
        const auto& digits = text(value, path);
        const auto* end = digits.data() + digits.size();
        const auto result = std::from_chars(digits.data(), end, parsed, 10);
        if (result.ec != std::errc{} || result.ptr != end) invalid(path, "expected a decimal integer");
    } else {
        invalid(path, "expected a decimal integer");
    }
    if (parsed < min || parsed > max) invalid(path, "integer out of range");
    return static_cast<unsigned>(parsed);
}

std::optional<unsigned> tail(const json& obj, std::optional<unsigned> default_value)
{
    const auto value = obj.find("tail_us");
    if (value == obj.end()) return default_value;
    if (value->is_null()) return std::nullopt;
    return decimal(*value, "options.tail_us", 1, 1000000);
}

bool alpha(char c)
{
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

bool digit(char c)
{
    return c >= '0' && c <= '9';
}

ModuleSelector moduleSelector(const json& obj, const std::string& path)
{
    keys(obj, path, {"basename", "build_id"});
    if (obj.empty()) invalid(path, "expected basename or build_id");
    ModuleSelector selector;
    if (const auto value = obj.find("basename"); value != obj.end()) {
        const auto& name = text(*value, path + ".basename");
        if (name.empty() || name.size() > 255 || name == "." || name == ".." ||
            !std::all_of(name.begin(), name.end(), [](char c) {
                return alpha(c) || digit(c) || c == '_' || c == '.' || c == '+' || c == '-';
            })) invalid(path + ".basename", "expected a plain module basename");
        selector.basename = name;
    }
    if (const auto value = obj.find("build_id"); value != obj.end()) {
        const auto& id = text(*value, path + ".build_id");
        if (id.empty() || id.size() > 128 || id.size() % 2 != 0 ||
            !std::all_of(id.begin(), id.end(), [](char c) { return digit(c) || (c >= 'a' && c <= 'f'); })) {
            invalid(path + ".build_id", "expected lowercase hex byte pairs");
        }
        selector.build_id = id;
    }
    return selector;
}

FunctionTarget functionTarget(const json& obj, const std::string& path)
{
    keys(obj, path, {"kind", "module", "name"});
    if (text(require(obj, path, "kind"), path + ".kind") != "function") {
        invalid(path + ".kind", "expected function");
    }
    const auto& name = text(require(obj, path, "name"), path + ".name");
    const auto first = [](char c) { return alpha(c) || c == '_' || c == '.' || c == '$'; };
    if (name.empty() || name.size() > 256 || !first(name.front()) ||
        !std::all_of(name.begin() + 1, name.end(), [&](char c) { return first(c) || digit(c) || c == '@'; })) {
        invalid(path + ".name", "expected a symbol name");
    }
    return {moduleSelector(require(obj, path, "module"), path + ".module"), name};
}

std::string markerPart(const json& value, const std::string& path)
{
    const auto& name = text(value, path);
    if (name.empty() || name.size() > 128 || !(alpha(name.front()) || name.front() == '_') ||
        !std::all_of(name.begin() + 1, name.end(), [](char c) {
            return alpha(c) || digit(c) || c == '_' || c == '.' || c == '-';
        })) invalid(path, "expected a USDT identifier");
    return name;
}

UsdtMarker marker(const json& obj, const std::string& path)
{
    return {markerPart(require(obj, path, "provider"), path + ".provider"),
            markerPart(require(obj, path, "name"), path + ".name")};
}

Syscall syscall(const json& value, const std::string& path)
{
    return choice<Syscall>(value, path, {{"uname", Syscall::Uname}, {"getrusage", Syscall::Getrusage},
                                        {"read", Syscall::Read}, {"write", Syscall::Write},
                                        {"pread64", Syscall::Pread64}, {"pwrite64", Syscall::Pwrite64}});
}

PointOptions pointOptions(const json& obj)
{
    keys(obj, "options", {"target", "group_by"});
    const auto& target = require(obj, "options", "target");
    const std::string path = "options.target";
    if (!target.is_object()) invalid(path, "expected an object");
    const auto& kind = text(require(target, path, "kind"), path + ".kind");
    PointOptions options;
    if (kind == "syscall") {
        keys(target, path, {"kind", "name"});
        options.target = syscall(require(target, path, "name"), path + ".name");
    } else if (kind == "function") {
        options.target = functionTarget(target, path);
    } else if (kind == "usdt") {
        keys(target, path, {"kind", "module", "provider", "name"});
        options.target = UsdtTarget{moduleSelector(require(target, path, "module"), path + ".module"),
                                    marker(target, path)};
    } else {
        invalid(path + ".kind", "unsupported target kind");
    }
    if (const auto value = obj.find("group_by"); value != obj.end()) {
        options.group_by = choice<GroupBy>(*value, "options.group_by", {{"target", GroupBy::Target},
                                                                      {"member", GroupBy::Member}});
    }
    return options;
}

SpanOptions spanOptions(const json& obj)
{
    if (!obj.is_object()) invalid("options", "expected an object");
    const auto& mode = text(require(obj, "options", "mode"), "options.mode");
    SpanOptions options;
    if (mode == "function") {
        keys(obj, "options", {"mode", "target", "pairing", "tail_us"});
        options.target = functionTarget(require(obj, "options", "target"), "options.target");
        if (const auto value = obj.find("pairing"); value != obj.end()) {
            options.pairing = choice<Pairing>(*value, "options.pairing", {{"strict", Pairing::Strict},
                                                                         {"x86_lifo8", Pairing::X86Lifo8}});
        }
    } else if (mode == "usdt_pair") {
        keys(obj, "options", {"mode", "module", "begin", "end", "pairing", "tail_us"});
        const auto& begin = require(obj, "options", "begin");
        const auto& end = require(obj, "options", "end");
        keys(begin, "options.begin", {"provider", "name"});
        keys(end, "options.end", {"provider", "name"});
        UsdtPair pair{moduleSelector(require(obj, "options", "module"), "options.module"),
                      marker(begin, "options.begin"), marker(end, "options.end")};
        if (pair.begin.provider == pair.end.provider && pair.begin.name == pair.end.name) {
            invalid("options.end", "identical_markers: begin and end must differ");
        }
        options.target = std::move(pair);
        if (const auto value = obj.find("pairing"); value != obj.end()) {
            options.pairing = choice<Pairing>(*value, "options.pairing", {{"strict", Pairing::Strict}});
        }
    } else {
        invalid("options.mode", "unsupported span mode");
    }
    options.tail_us = tail(obj, std::nullopt);
    return options;
}

FileIOOptions fileIOOptions(const json& obj)
{
    keys(obj, "options", {"ops", "identity_mode", "sample_every", "tail_us", "stack", "summary_ms"});
    const auto& ops = require(obj, "options", "ops");
    if (!ops.is_array() || ops.empty() || ops.size() > 4) invalid("options.ops", "expected 1 to 4 I/O operations");
    FileIOOptions options;
    for (const auto& op : ops) {
        const auto parsed = choice<Syscall>(op, "options.ops", {{"read", Syscall::Read}, {"write", Syscall::Write},
                                                               {"pread64", Syscall::Pread64}, {"pwrite64", Syscall::Pwrite64}});
        if (std::find(options.ops.begin(), options.ops.end(), parsed) != options.ops.end()) {
            invalid("options.ops", "duplicate I/O operation");
        }
        options.ops.push_back(parsed);
    }
    if (const auto value = obj.find("identity_mode"); value != obj.end()) {
        options.identity_mode = choice<IdentityMode>(*value, "options.identity_mode",
                                                     {{"object", IdentityMode::Object}, {"fd_only", IdentityMode::FdOnly}});
    }
    if (const auto value = obj.find("sample_every"); value != obj.end()) {
        options.sample_every = decimal(*value, "options.sample_every", 1, 4096);
        if ((options.sample_every & (options.sample_every - 1)) != 0) {
            invalid("options.sample_every", "expected a power of two");
        }
    }
    options.tail_us = tail(obj, options.tail_us);
    if (const auto value = obj.find("stack"); value != obj.end()) {
        options.stack = choice<Stack>(*value, "options.stack", {{"none", Stack::None}, {"user", Stack::User}});
    }
    if (const auto value = obj.find("summary_ms"); value != obj.end()) {
        options.summary_ms = decimal(*value, "options.summary_ms", 250, 10000);
    }
    return options;
}
} // namespace

Options parseOptions(std::string_view type, const nlohmann::json& options)
{
    if (type == "PointCountCollector") return pointOptions(options);
    if (type == "SpanWallCollector") return spanOptions(options);
    if (type == "FileIOSampleCollector") return fileIOOptions(options);
    invalid("type", "unknown profile collector type");
}
} // namespace profile
