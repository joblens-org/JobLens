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
#include "ebpf/profile_point.h"
#ifdef JOBLENS_PROFILE_HAVE_USDT
#include <bpf/usdt.bpf.h>
#endif

struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 2);
    __type(key, u32);
    __type(value, struct profile_point_stats);
} profile_stats SEC(".maps");

static __always_inline int hit(u32 slot)
{
    if (slot >= PROFILE_MAX_MEMBERS)
        return 0;
    u32 bank = profile_claim();
    if (bank == PROFILE_NO_BANK)
        return 0;
    // Charge the deadline after the claim, not on dequeue or on delivery.
    // A claim still in flight at stop cannot add an event past the deadline.
    struct profile_control *c = profile_control_get();
    if (c && profile_load(&c->deadline_ns) && !profile_accepts_time(c, bpf_ktime_get_ns())) {
        profile_release(bank);
        return 0;
    }
    struct profile_point_stats *stats = bpf_map_lookup_elem(&profile_stats, &bank);
    if (!stats || __sync_fetch_and_add(&stats->hits[slot], 1) == ~0ull)
        profile_issue(PROFILE_ISSUE_OVERFLOW);
    profile_release(bank);
    return 0;
}

// Explicitly attached to one allowlisted sys_enter tracepoint.
SEC("tracepoint/syscalls/sys_enter_getrusage")
int point_syscall(void *ctx)
{
    u32 slot;
    if (!profile_member(&slot))
        return 0;
    if (!profile_native_syscall(ctx)) {
        profile_issue(PROFILE_ISSUE_ABI);
        return 0;
    }
    return hit(slot);
}

SEC("uprobe")
int point_function(void *ctx)
{
    u32 slot;
    return profile_member(&slot) && profile_cookie_matches(slot, bpf_get_attach_cookie(ctx)) ? hit(slot) : 0;
}

#ifdef JOBLENS_PROFILE_HAVE_USDT
SEC("usdt")
int point_usdt(struct pt_regs *ctx)
{
    u32 slot;
    return profile_member(&slot) && profile_cookie_matches(slot, bpf_usdt_cookie(ctx)) ? hit(slot) : 0;
}
#endif

char LICENSE[] SEC("license") = "GPL";
