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

// Named syscall tracepoints use a 32-bit __syscall_nr even on 64-bit kernels.
// With a 12-byte trace_entry (EL9.8), a long would shift both payloads to 24.
struct io_enter_args { struct trace_entry ent; int nr; unsigned long args[6]; };
struct io_exit_args { struct trace_entry ent; int nr; long ret; };
_Static_assert(__builtin_offsetof(struct io_enter_args, args) == 16, "unexpected syscall args offset");
_Static_assert(__builtin_offsetof(struct io_exit_args, ret) == 16, "unexpected syscall ret offset");

// One live syscall per task. Storage belongs to this object and follows the
// thread across CPUs. A zero epoch means idle, never a valid attachment.
struct io_pending {
    u64 job_id;
    u64 epoch;
    u64 ts;
    u32 op;
    u32 fd;
};

struct {
    __uint(type, BPF_MAP_TYPE_TASK_STORAGE);
    __uint(map_flags, BPF_F_NO_PREALLOC);
    __type(key, int);
    __type(value, struct io_pending);
} io_thread SEC(".maps");

static __always_inline void io_begin(u64 id, u64 selection, u32 op, u32 fd)
{
    struct io_pending *p = bpf_task_storage_get(&io_thread, bpf_get_current_task_btf(),
                                                 0, BPF_LOCAL_STORAGE_GET_F_CREATE);
    if (!p) return;
    p->ts = bpf_ktime_get_ns();
    p->job_id = id;
    p->op = op;
    p->fd = fd;
    p->epoch = selection;
}

static __always_inline struct io_pending *io_take(u64 *selection)
{
    struct io_pending *p = bpf_task_storage_get(&io_thread, bpf_get_current_task_btf(), 0, 0);
    if (!p || !p->epoch) return 0;
    *selection = p->epoch;
    p->epoch = 0;
    return p;
}
