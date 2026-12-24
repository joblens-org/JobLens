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
#include "collector/monitor_io_trace.hpp"
#include "syscall_trace_fields.hpp"

#include <bpf/btf.h>
#include <bpf/libbpf.h>
#include <spdlog/spdlog.h>

#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <string>

namespace monitor_io {
namespace {
// Match the types used by CO-RE, not a copy of the build host's trace_entry.
std::optional<TraceLayout> layoutFor(const btf* types, bool enter)
{
    const char* name = enter ? "syscall_trace_enter" : "syscall_trace_exit";
    const int id = btf__find_by_name_kind(types, name, BTF_KIND_STRUCT);
    if (id <= 0) return {};
    const auto* record = btf__type_by_id(types, id);
    const auto resolve = [types](unsigned type) {
        const int resolved = btf__resolve_type(types, type);
        return resolved > 0 ? btf__type_by_id(types, resolved) : nullptr;
    };
    std::optional<unsigned> nr, payload;
    for (unsigned i = 0; i < btf_vlen(record); ++i) {
        const auto& member = btf_members(record)[i];
        const auto* field = btf__name_by_offset(types, member.name_off);
        if (!field) return {};
        const bool is_nr = std::string_view(field) == "nr";
        if (!is_nr && std::string_view(field) != (enter ? "args" : "ret")) continue;
        const unsigned bits = btf_member_bit_offset(record, i);
        if (bits % 8 || btf_member_bitfield_size(record, i)) return {};
        const auto* type = resolve(member.type);
        if (!is_nr && enter) {
            if (!type || !btf_is_array(type)) return {};
            type = resolve(btf_array(type)->type);
        }
        if (!type || !btf_is_int(type) || type->size != (is_nr ? 4u : 8u) ||
            btf_int_bits(type) != type->size * 8 ||
            bool(btf_int_encoding(type) & BTF_INT_SIGNED) != (is_nr || !enter)) return {};
        auto& offset = is_nr ? nr : payload;
        if (offset) return {};
        offset = bits / 8;
    }
    if (!nr || !payload || *payload < *nr + 4) return {};
    return TraceLayout{*nr, *payload};
}

bool checkEvent(std::string_view event, bool enter, TraceLayout layout)
{
    const auto op = event.substr(enter ? sizeof("sys_enter_") - 1 : sizeof("sys_exit_") - 1);
    if (op.empty() || op.find('/') != std::string_view::npos) return false;
    for (const auto root : {"/sys/kernel/tracing", "/sys/kernel/debug/tracing"}) {
        std::ifstream file(std::string(root) + "/events/syscalls/" + std::string(event) + "/format");
        if (!file) continue;
        const std::string format{std::istreambuf_iterator<char>(file), {}};
        return matchesFormat(format, op, enter, layout);
    }
    return false;
}
} // namespace

bool matchesFormat(std::string_view format, std::string_view op, bool enter, TraceLayout layout) noexcept
{
    // Only these entry arguments are consumed. Other metadata entries (even
    // zero-argument sync) use the tracepoint solely to start the timer.
    std::string_view required;
    unsigned slot = 0;
    if (!enter) required = "ret";
    else if (op == "read" || op == "write" || op == "pread64" || op == "pwrite64") required = "fd";
    else if (op == "open" || op == "openat" || op == "unlinkat") {
        required = op == "unlinkat" ? "flag" : "flags";
        slot = op == "open" ? 1 : 2;
    }
    bool nr = false, found = false;
    unsigned index = 0;
    const bool valid = syscall_trace::fields(format, [&](std::string_view name, std::string_view,
                                                         unsigned offset, unsigned width, unsigned sign) {
        if (name.substr(0, 7) == "common_") return true;
        if (name == "__syscall_nr") {
            if (nr || offset != layout.nr || width != 4 || sign != 1) return false;
            nr = true;
            return true;
        }
        if (required.empty()) return true;
        if (width != 8 || offset != layout.payload + index * 8 || (!enter && index != 0)) return false;
        if ((index == slot) != (name == required)) return false;
        ++index;
        if (name == required) {
            if (sign != (enter ? 0u : 1u)) return false;
            found = true;
        }
        return true;
    });
    return valid && nr && (required.empty() || found);
}

bool validateTracepoints(const bpf_object* object)
{
    std::unique_ptr<btf, decltype(&btf__free)> types(btf__load_vmlinux_btf(), btf__free);
    if (!types || libbpf_get_error(types.get())) {
        (void)types.release();
        spdlog::error("I/O tracepoints: kernel BTF unavailable");
        return false;
    }
    const auto entry = layoutFor(types.get(), true);
    const auto exit = layoutFor(types.get(), false);
    if (!entry || !exit) {
        spdlog::error("I/O tracepoints: incompatible syscall_trace_enter/exit kernel BTF");
        return false;
    }
    constexpr std::string_view prefix = "tracepoint/syscalls/";
    bpf_program* program;
    bpf_object__for_each_program(program, object) {
        const std::string_view section = bpf_program__section_name(program);
        if (section.substr(0, prefix.size()) != prefix) return false;
        const auto event = section.substr(prefix.size());
        const bool enter = event.substr(0, 10) == "sys_enter_";
        const auto layout = enter ? *entry : *exit;
        if ((!enter && event.substr(0, 9) != "sys_exit_") || !checkEvent(event, enter, layout)) {
            spdlog::error("I/O tracepoints: {} format unavailable or incompatible with BTF (nr={}, payload={})",
                          std::string(event), layout.nr, layout.payload);
            return false;
        }
    }
    return true;
}
} // namespace monitor_io
