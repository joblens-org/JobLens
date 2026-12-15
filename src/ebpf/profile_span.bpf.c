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
#include "ebpf/vmlinux.h"
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
#include <linux/errno.h>
#include "ebpf/profile_observation.h"
#include "ebpf/profile_span.h"

/* Keep the function programs buildable when USDT headers are unavailable.
 * The runtime then cannot find the USDT programs and must reject that mode. */
#if defined(JOBLENS_PROFILE_HAVE_USDT) && JOBLENS_PROFILE_HAVE_USDT && defined(__TARGET_ARCH_x86)
#include <bpf/usdt.bpf.h>
#define PROFILE_SPAN_HAS_USDT 1
#endif

char LICENSE[] SEC("license") = "GPL";

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, u32);
    __type(value, struct profile_span_options);
} profile_span_options SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, PROFILE_SPAN_PENDING_LIMIT);
    __type(key, struct profile_span_thread);
    __type(value, struct profile_span_pending);
} profile_span_pending SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, PROFILE_SPAN_BANKS);
    __type(key, u32);
    __type(value, struct profile_span_stats);
} profile_stats SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, PROFILE_SPAN_BANKS);
    __type(key, u32);
    __type(value, struct profile_span_tail_bank);
} profile_span_tails SEC(".maps");

/* Sticky and generation-local. Never reset on bank rotation. Missing a
 * begin/end can invalidate all later pairs for that key, so the producer
 * stops if a verified event cannot be recorded or a key cannot be retained. */
struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, u32);
    __type(value, u64);
} profile_span_faults SEC(".maps");

struct pt_regs___profile_span_x86 {
    unsigned long sp;
    u16 cs;
} __attribute__((preserve_access_index));

static __always_inline bool span_function_sp(struct pt_regs *ctx, u64 *sp)
{
    struct pt_regs___profile_span_x86 *regs = (void *)ctx;
    u16 cs = 0;
    return bpf_core_field_exists(regs->sp) && bpf_core_field_exists(regs->cs) &&
           BPF_CORE_READ_INTO(&cs, regs, cs) == 0 && cs == 0x33 &&
           BPF_CORE_READ_INTO(sp, regs, sp) == 0;
}

static __always_inline void span_save_tail(u32 bank, const struct profile_span_thread *key,
                                          const struct profile_span_pending *frame, u64 now)
{
    struct profile_span_tail_bank *tails = bpf_map_lookup_elem(&profile_span_tails, &bank);
    if (!tails)
        return; /* consumer checks the candidate count against saved slots */

    const struct profile_span_sample sample = {
        .birth_ns = key->birth_ns,
        .begin_ns = frame->begin_ns,
        .end_ns = now,
        .tid = key->tid,
        .member_slot = frame->member_slot,
    };
    profile_span_keep_tail(tails, &sample);
}

static __always_inline int span_observe(struct pt_regs *ctx, enum profile_span_event event, u32 mode, u64 cookie)
{
    u32 zero = 0, slot = 0;
    const struct profile_span_options *options = bpf_map_lookup_elem(&profile_span_options, &zero);
    u64 *faults = bpf_map_lookup_elem(&profile_span_faults, &zero);
    if (!options || !faults || profile_load(faults))
        return 0;
    if (event != PROFILE_SPAN_RETIRE && options->mode != mode)
        return 0;
    if (event == PROFILE_SPAN_RETIRE && options->mode == PROFILE_SPAN_DISABLED)
        return 0;

    bool member = profile_member(&slot);
    if (!member) {
        /* Ignore neighbors, never mutate their state. If a tracked task
         * temporarily loses attribution, a subsequent eligible return may
         * not pair with its old, no-longer-continuously observed begin. */
        struct profile_control *ctl = profile_control_get();
        if (event != PROFILE_SPAN_RETIRE && ctl && profile_load(&ctl->live) == 1) {
            struct profile_span_thread key = {
                .tid = (u32)bpf_get_current_pid_tgid(), .birth_ns = profile_thread_birth(),
            };
            if (bpf_map_lookup_elem(&profile_span_pending, &key))
                __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_MEMBER_LOST);
        }
        return 0;
    }

    if (event != PROFILE_SPAN_RETIRE && !profile_cookie_matches(slot, cookie))
        return 0;

    struct profile_span_thread key = {
        .tid = (u32)bpf_get_current_pid_tgid(), .birth_ns = profile_thread_birth(),
    };
    if (!key.tid || !key.birth_ns) {
        __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_THREAD_IDENTITY);
        return 0;
    }
    struct profile_span_pending *existing = bpf_map_lookup_elem(&profile_span_pending, &key);
    if (!existing && event == PROFILE_SPAN_RETIRE)
        return 0;

    u32 bank = profile_claim();
    if (bank >= PROFILE_SPAN_BANKS) {
        struct profile_control *ctl = profile_control_get();
        if (ctl && profile_load(&ctl->live) == 1)
            __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_BANK_CLAIM);
        return 0;
    }
    if (profile_load(faults))
        goto out;

    struct profile_span_stats *stats = bpf_map_lookup_elem(&profile_stats, &bank);
    if (!stats) {
        __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_PENDING_MAP);
        goto out;
    }
    u64 now = bpf_ktime_get_ns();
    if (!profile_accepts_time(profile_control_get(), now))
        goto out;
    u64 sp = 0;
    if (mode == PROFILE_SPAN_FUNCTION_X86_64 && !span_function_sp(ctx, &sp)) {
        __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_UNSUPPORTED_ABI);
        goto out;
    }

    struct profile_span_pending frame = {};
    if (existing)
        frame = *existing;
    enum profile_span_result result = profile_span_step(&frame, event, mode, slot, now, sp);
    /* The same birth+TID never executes these hooks concurrently. Update only
     * its own row; allocations neither replace nor evict another task. */
    if (!existing && frame.phase != PROFILE_SPAN_EMPTY) {
        long rc = bpf_map_update_elem(&profile_span_pending, &key, &frame, BPF_NOEXIST);
        if (rc == -E2BIG) {
            __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_PENDING_FULL);
            result = PROFILE_SPAN_MAP_FULL;
        } else if (rc) {
            __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_PENDING_MAP);
            goto out;
        }
    } else if (existing && frame.phase == PROFILE_SPAN_EMPTY) {
        if (bpf_map_delete_elem(&profile_span_pending, &key)) {
            __sync_fetch_and_or(faults, PROFILE_SPAN_FAULT_PENDING_MAP);
            goto out;
        }
    } else if (existing) {
        existing->phase = frame.phase;
    }

    if (profile_span_account(stats, event, result, &frame, now, options->tail_ns))
        span_save_tail(bank, &key, &frame, now);
out:
    profile_release(bank);
    return 0;
}

SEC("uprobe")
int profile_span_uprobe_begin(struct pt_regs *ctx)
{
    return span_observe(ctx, PROFILE_SPAN_BEGIN, PROFILE_SPAN_FUNCTION_X86_64, bpf_get_attach_cookie(ctx));
}

SEC("uretprobe")
int profile_span_uprobe_end(struct pt_regs *ctx)
{
    return span_observe(ctx, PROFILE_SPAN_END, PROFILE_SPAN_FUNCTION_X86_64, bpf_get_attach_cookie(ctx));
}

#ifdef PROFILE_SPAN_HAS_USDT
SEC("usdt")
int profile_span_usdt_begin(struct pt_regs *ctx)
{
    return span_observe(ctx, PROFILE_SPAN_BEGIN, PROFILE_SPAN_USDT, bpf_usdt_cookie(ctx));
}

SEC("usdt")
int profile_span_usdt_end(struct pt_regs *ctx)
{
    return span_observe(ctx, PROFILE_SPAN_END, PROFILE_SPAN_USDT, bpf_usdt_cookie(ctx));
}
#endif

SEC("tracepoint/sched/sched_process_exit")
int profile_span_thread_exit(void *ctx)
{
    (void)ctx;
    return span_observe(0, PROFILE_SPAN_RETIRE, PROFILE_SPAN_DISABLED, 0);
}
