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
#include "collector/profile_io_trace.hpp"
#include "syscall_trace_fields.hpp"

#include <bpf/btf.h>
#include <bpf/libbpf.h>

#include <array>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>

namespace profile {
bool ioTraceLayout(std::string_view format, bool enter, bool positioned) noexcept
{
    struct Field { std::string_view name; unsigned offset; bool seen = false; };
    std::array<Field, 4> fields{{{"fd", 16}, {"buf", 24}, {"count", 32}, {"pos", 40}}};
    if (!enter) fields[0] = {"ret", 16};
    const std::size_t size = enter ? (positioned ? 4 : 3) : 1;
    bool syscall_nr = false;
    const bool valid = syscall_trace::fields(format, [&](std::string_view name, std::string_view type,
                                                        unsigned offset, unsigned width, unsigned sign) {
        if (name == "__syscall_nr") {
            if (syscall_nr || width != 4 || (offset != 8 && offset != 12)) return false;
            syscall_nr = true;
        } else if (name.substr(0, 7) != "common_") {
            bool seen = false;
            for (std::size_t i = 0; i < size; ++i) {
                auto& field = fields[i];
                if (field.name != name) continue;
                if (field.seen || field.offset != offset || width != 8) return false;
                if (name == "ret" && sign != 1) return false;
                // Linux's trace_define_field exposes enter args as unsigned
                // words even for the signed loff_t argument. Decode by ABI.
                if (name == "pos" && type != "loff_t") return false;
                field.seen = seen = true;
                break;
            }
            if (!seen) return false;
        }
        return true;
    });
    if (!valid || !syscall_nr) return false;
    for (std::size_t i = 0; i < size; ++i) if (!fields[i].seen) return false;
    return true;
}

bool ioTraceAvailable(std::string_view op, bool positioned)
{
    for (const auto root : {"/sys/kernel/tracing", "/sys/kernel/debug/tracing"}) {
        const auto base = std::string(root) + "/events/syscalls/sys_";
        std::ifstream enter(base + "enter_" + std::string(op) + "/format");
        std::ifstream exit(base + "exit_" + std::string(op) + "/format");
        if (!enter || !exit) continue;
        const std::string enter_format{std::istreambuf_iterator<char>(enter), {}};
        const std::string exit_format{std::istreambuf_iterator<char>(exit), {}};
        return ioTraceLayout(enter_format, true, positioned) && ioTraceLayout(exit_format, false, false);
    }
    return false;
}

static bool ioVfsPrototype(const btf* types, bool write)
{
    const int id = btf__find_by_name_kind(types, write ? "vfs_write" : "vfs_read", BTF_KIND_FUNC);
    if (id < 0) return false;
    auto read = [&](int t) { return t > 0 ? btf__type_by_id(types, t) : nullptr; };
    auto resolve = [&](unsigned t) { return read(btf__resolve_type(types, t)); };
    const auto* function = read(id);
    if (!function) return false;
    const auto* proto = read(function->type);
    if (!proto || !btf_is_func_proto(proto) || btf_vlen(proto) != 4) return false;
    const auto* args = btf_params(proto);
    auto pointee = [&](unsigned id) -> const btf_type* {
        const auto* pointer = resolve(id);
        return pointer && btf_is_ptr(pointer) ? resolve(pointer->type) : nullptr;
    };
    auto isInt = [](const btf_type* type, unsigned bytes, bool signed_int) {
        return type && btf_is_int(type) && type->size == bytes &&
            !!(btf_int_encoding(type) & BTF_INT_SIGNED) == signed_int;
    };
    const auto* file = pointee(args[0].type);
    const char* name = file && btf_is_struct(file) ? btf__name_by_offset(types, file->name_off) : nullptr;
    const auto* buffer = pointee(args[1].type);
    return name && std::string_view(name) == "file" && buffer && btf_is_int(buffer) && buffer->size == 1 &&
        isInt(resolve(args[2].type), 8, false) && isInt(pointee(args[3].type), 8, true) &&
        isInt(resolve(proto->type), 8, true);
}

bool ioVfsPrototypes(bool need_read, bool need_write)
{
    std::unique_ptr<btf, decltype(&btf__free)> types(btf__load_vmlinux_btf(), btf__free);
    if (!types || libbpf_get_error(types.get())) {
        (void)types.release(); // libbpf error pointer, if any
        return false;
    }
    return (!need_read || ioVfsPrototype(types.get(), false)) &&
           (!need_write || ioVfsPrototype(types.get(), true));
}

} // namespace profile
