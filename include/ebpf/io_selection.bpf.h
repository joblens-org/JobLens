// Per loaded collector instance. Only the attribution maps are shared/pinned.
// A new value on each attachment fences outstanding calls across detach/re-add.
#pragma once
#include "ebpf/io_selection.h"

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __type(key, u64);
    __type(value, u64);
    __uint(max_entries, 4096);
} selected_jobs SEC(".maps");

static __always_inline u64 io_selection(u64 job_id)
{
    const u64 *epoch = bpf_map_lookup_elem(&selected_jobs, &job_id);
    return epoch ? *epoch : 0;
}

// Like profile_file_io: named syscall tracepoints expose native-word slots.
struct io_enter_args { struct trace_entry ent; long nr; unsigned long args[6]; };
struct io_exit_args { struct trace_entry ent; long nr; long ret; };
