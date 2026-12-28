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
#ifndef JOBLENS_PROFILE_OBSERVATION_H
#define JOBLENS_PROFILE_OBSERVATION_H

#include "ebpf/job_pid_track.h"

#define PROFILE_MAX_MEMBERS 16
#define PROFILE_NO_BANK 2u
#define PROFILE_ISSUE_ATTRIBUTION (1ull << 0)
#define PROFILE_ISSUE_WINDOW_RACE (1ull << 1)
#define PROFILE_ISSUE_EXEC_OR_EXIT (1ull << 2)
#define PROFILE_ISSUE_ABI (1ull << 3)
#define PROFILE_ISSUE_OVERFLOW (1ull << 4)
#define PROFILE_ISSUE_CENSORED (1ull << 5)
#define PROFILE_ISSUE_MEMBERSHIP_UNCERTAIN (1ull << 6)

struct profile_expected_member {
    u64 job_id;
    u64 start_ticks;
    u32 slot;
    u32 padding;
};

// One mmap-able element, used with mixed BPF and user-space atomics. Writers
// increment before validating the epoch again. A delayed claimant may touch
// writers[] on an old bank, but cannot write its counters after it is sealed.
struct profile_control {
    u64 live;
    u64 seq;
    u64 writers[2];
    u64 issues;
    u64 deadline_ns;  /* CLOCK_MONOTONIC; zero for regular collectors */
    u64 activities;   /* timed I/O hooks that can mutate pending outside a bank */
};

// Distinct TGIDs can share an mm. A per-member perf link also carries its
// slot, which must agree with the verified TGID before counting the hit.
static inline int profile_cookie_matches(u32 slot, u64 cookie)
{
    return cookie == (u64)slot + 1;
}

#ifdef __VMLINUX_H__
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

struct {
    __uint(type, BPF_MAP_TYPE_LRU_HASH);
    __type(key, u32);
    __type(value, u64);
    __uint(max_entries, JOBLENS_PID2JOB_MAX_ENTRIES);
} pid2job SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __type(key, u64);
    __type(value, u64);
    __uint(max_entries, JOBLENS_CGROUP2JOB_MAX_ENTRIES);
} cgroup2job SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __type(key, u32);
    __type(value, struct profile_expected_member);
    __uint(max_entries, PROFILE_MAX_MEMBERS);
} profile_members SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(map_flags, BPF_F_MMAPABLE);
    __type(key, u32);
    __type(value, struct profile_control);
    __uint(max_entries, 1);
} profile_ctl SEC(".maps");

static __always_inline struct profile_control *profile_control_get(void)
{
    u32 zero = 0;
    return bpf_map_lookup_elem(&profile_ctl, &zero);
}

static __always_inline u64 profile_load(u64 *p)
{
    return __sync_fetch_and_add(p, 0);
}

/* Check the timestamp taken before the last live read. A timed observation
 * accepted here cannot be newer than the later userspace revoke stamp. */
static __always_inline bool profile_accepts_time(struct profile_control *c, u64 now)
{
    if (!c) return false;
    const u64 deadline = profile_load(&c->deadline_ns);
    return !deadline || (now && now < deadline && profile_load(&c->live) == 1);
}

/* Zero rejects, 1 is the regular collector, 2 owns a timed writer ref.
 * Rechecking live after taking the ref makes a post-revoke zero stable. */
static __always_inline unsigned profile_activity_begin(struct profile_control *c)
{
    if (!c) return 0;
    const u64 deadline = profile_load(&c->deadline_ns);
    if (!deadline) return 1;
    __sync_fetch_and_add(&c->activities, 1);
    if (bpf_ktime_get_ns() < deadline && profile_load(&c->live) == 1) return 2;
    __sync_fetch_and_sub(&c->activities, 1);
    return 0;
}

static __always_inline void profile_activity_end(struct profile_control *c, unsigned ticket)
{
    if (c && ticket == 2) __sync_fetch_and_sub(&c->activities, 1);
}

static __always_inline void profile_issue(u64 bit)
{
    struct profile_control *c = profile_control_get();
    if (c)
        __sync_fetch_and_or(&c->issues, bit);
}

static __always_inline u64 profile_thread_birth(void)
{
    struct task_struct *task = bpf_get_current_task_btf();
    return task->start_boottime;
}

static __always_inline struct profile_expected_member *profile_birth_member(u32 tgid)
{
    struct profile_expected_member *m = bpf_map_lookup_elem(&profile_members, &tgid);
    if (!m)
        return 0;
    struct task_struct *task = bpf_get_current_task_btf();
    // Native x86-64 Linux procfs USER_HZ == 100 (verified before loading).
    u64 birth = task->group_leader->start_boottime;
    if (!birth || birth / 10000000ull != m->start_ticks)
        return 0;
    return m;
}

static __always_inline bool profile_native_syscall(void *ctx)
{
    // The named tracepoints select the syscall. Their common-header width
    // differs across EL9 builds; never interpret it as raw_syscalls::id.
    (void)ctx;
    struct task_struct *task = bpf_get_current_task_btf();
    const u32 ts_compat = 2u;
    const unsigned long tif_addr32 = 1ul << 29;
    return !(task->thread_info.status & ts_compat) &&
           !(task->thread_info.flags & tif_addr32);
}

static __always_inline bool profile_member_tgid(u32 tgid, u32 *slot)
{
    struct profile_expected_member *m = profile_birth_member(tgid);
    if (!m)
        return false;
    struct profile_control *c = profile_control_get();
    if (!c || profile_load(&c->live) != 1)
        return false;
    u64 *pjob = bpf_map_lookup_elem(&pid2job, &tgid);
    u64 cgid = bpf_get_current_cgroup_id();
    u64 *cjob = bpf_map_lookup_elem(&cgroup2job, &cgid);
    if (!pjob || *pjob != m->job_id || (cjob && *cjob != m->job_id)) {
        __sync_fetch_and_or(&c->issues, PROFILE_ISSUE_ATTRIBUTION);
        return false;
    }
    *slot = m->slot;
    return true;
}

static __always_inline bool profile_member(u32 *slot)
{
    return profile_member_tgid(bpf_get_current_pid_tgid() >> 32, slot);
}

static __always_inline unsigned profile_claim_seq(u64 *out_seq)
{
    struct profile_control *c = profile_control_get();
    if (!c)
        return PROFILE_NO_BANK;
    for (int attempt = 0; attempt < 2; ++attempt) {
        u64 seq = profile_load(&c->seq);
        if (profile_load(&c->live) != 1)
            return PROFILE_NO_BANK;
        unsigned bank = seq & 1;
        __sync_fetch_and_add(&c->writers[bank], 1);
        if (profile_load(&c->seq) == seq && profile_load(&c->live) == 1) {
            *out_seq = seq;
            return bank;
        }
        __sync_fetch_and_sub(&c->writers[bank], 1);
    }
    __sync_fetch_and_or(&c->issues, PROFILE_ISSUE_WINDOW_RACE);
    return PROFILE_NO_BANK;
}

static __always_inline unsigned profile_claim(void)
{
    u64 seq;
    return profile_claim_seq(&seq);
}

static __always_inline void profile_release(unsigned bank)
{
    struct profile_control *c = profile_control_get();
    if (c && bank < 2)
        __sync_fetch_and_sub(&c->writers[bank], 1);
}

static __always_inline void profile_invalidate_member(void)
{
    u32 tgid = bpf_get_current_pid_tgid() >> 32;
    if (profile_birth_member(tgid)) {
        // live=2 means invalidated, including during factory publication. A
        // compare-exchange may only arm an unopened live=0 gate.
        struct profile_control *c = profile_control_get();
        if (c) {
            u64 deadline = profile_load(&c->deadline_ns);
            if (!deadline || bpf_ktime_get_ns() < deadline)
                __sync_fetch_and_or(&c->issues, PROFILE_ISSUE_EXEC_OR_EXIT);
            __sync_lock_test_and_set(&c->live, 2);
        }
    }
}

/* The child can be gone before userspace sees either event. Remember the
 * fork locally, independently of pid2job and the shared event ring. Only
 * the registry can verify whether the child belongs to this execution. */
SEC("tp_btf/sched_process_fork")
int BPF_PROG(profile_fork, struct task_struct *parent, struct task_struct *child)
{
    if (child->pid != child->tgid || !profile_birth_member(parent->tgid))
        return 0;
    struct profile_control *c = profile_control_get();
    if (c && profile_load(&c->live) == 1 && bpf_ktime_get_ns() < profile_load(&c->deadline_ns))
        __sync_fetch_and_or(&c->issues, PROFILE_ISSUE_MEMBERSHIP_UNCERTAIN);
    return 0;
}

SEC("tracepoint/sched/sched_process_exec")
int profile_exec(void *ctx)
{
    (void)ctx;
    profile_invalidate_member();
    return 0;
}

SEC("tracepoint/sched/sched_process_exit")
int profile_exit(void *ctx)
{
    (void)ctx;
    u64 ids = bpf_get_current_pid_tgid();
    if ((u32)ids == (ids >> 32))
        profile_invalidate_member();
    return 0;
}
#endif
#endif
