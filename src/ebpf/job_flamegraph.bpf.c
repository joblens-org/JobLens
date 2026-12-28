/* SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-only */
#include "ebpf/vmlinux.h"
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_tracing.h>
#include "ebpf/job_pid_track.h"
#include "ebpf/job_flamegraph.h"

/* Existing pins are acquired and checked by the loader. This object never
 * pins, creates or updates these two shared maps. */
struct {
    __uint(type, BPF_MAP_TYPE_LRU_HASH);
    __type(key, __u32);
    __type(value, __u64);
    __uint(max_entries, JOBLENS_PID2JOB_MAX_ENTRIES);
} pid2job SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __type(key, __u64);
    __type(value, __u64);
    __uint(max_entries, JOBLENS_CGROUP2JOB_MAX_ENTRIES);
} cgroup2job SEC(".maps");

#define JF_MAP(name, kind, k, v, cap) \
    struct { \
        __uint(type, kind); \
        __type(key, k); \
        __type(value, v); \
        __uint(max_entries, cap); \
    } name SEC(".maps")

JF_MAP(jf_cfg, BPF_MAP_TYPE_ARRAY, __u32, struct jf_config, 1);
JF_MAP(jf_jobs, BPF_MAP_TYPE_HASH, __u64, struct jf_active, JF_MAX_JOBS);
JF_MAP(jf_verified, BPF_MAP_TYPE_HASH, struct jf_member_key, struct jf_member, JF_MAX_MEMBERS);
JF_MAP(jf_stats, BPF_MAP_TYPE_HASH, __u64, struct jf_losses, JF_MAX_JOBS);
JF_MAP(jf_scratch, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, struct jf_sample, 1);

/* Only the OFF object creates these three maps. The locator may recycle a
 * TID; the payload's full immutable key makes user-space reclamation safe. */
JF_MAP(jf_pending, BPF_MAP_TYPE_HASH, struct jf_pending_key, struct jf_sample, JF_MAX_PENDING);
JF_MAP(jf_locator, BPF_MAP_TYPE_LRU_HASH, __u32, struct jf_pending_key, JF_MAX_LOCATORS);
JF_MAP(jf_last_start, BPF_MAP_TYPE_PERCPU_ARRAY, __u32, __u64, 1);

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(map_flags, BPF_F_MMAPABLE);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, struct jf_session_control);
} jf_session_ctl SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, JF_RING_BYTES);
} jf_ring SEC(".maps");

#define JF_LOSS(cookie, field) do { \
    __u64 stats_key = (cookie); \
    struct jf_losses *losses = bpf_map_lookup_elem(&jf_stats, &stats_key); \
    if (losses) __sync_fetch_and_add(&losses->field, 1); \
} while (0)

static __always_inline struct jf_session_control *session_control(void)
{
    __u32 zero = 0;
    return bpf_map_lookup_elem(&jf_session_ctl, &zero);
}

static __always_inline __u64 jf_load(__u64 *word)
{
    return __sync_fetch_and_add(word, 0);
}

static __always_inline unsigned session_claim(struct jf_session_control *ctl, __u64 stamp)
{
    if (!ctl) return 0;
    if (!ctl->mode) return 1;
    if (!stamp || stamp >= jf_load(&ctl->deadline_ns) || jf_load(&ctl->live) != 1) return 0;
    __sync_fetch_and_add(&ctl->writers, 1);
    if (stamp && stamp < jf_load(&ctl->deadline_ns) && jf_load(&ctl->live) == 1) return 2;
    __sync_fetch_and_sub(&ctl->writers, 1);
    return 0;
}

static __always_inline void session_release(struct jf_session_control *ctl, unsigned claim)
{
    if (ctl && claim == 2) __sync_fetch_and_sub(&ctl->writers, 1);
}

static __always_inline __u64 admission(__u32 tgid, __u64 ns_per_tick,
                                        struct jf_active *binding)
{
    if (!tgid || !ns_per_tick)
        return 0;
    __u64 *pid_job = bpf_map_lookup_elem(&pid2job, &tgid);
    if (!pid_job || !*pid_job)
        return 0;
    // Reject other jobs before resolving the (veto-only) cgroup identity.
    __u64 job = *pid_job;
    struct jf_active *active = bpf_map_lookup_elem(&jf_jobs, &job);
    if (!active || !active->member_epoch)
        return 0;
    *binding = *active;
    struct jf_member_key key = { .cookie = binding->cookie, .tgid = tgid };
    struct jf_member *verified = bpf_map_lookup_elem(&jf_verified, &key);
    if (!verified)
        return 0;
    __u64 cgid = bpf_get_current_cgroup_id();
    const __u64 *cgroup_job = bpf_map_lookup_elem(&cgroup2job, &cgid);
    if (!jf_job_candidate(job, cgroup_job ? *cgroup_job : 0))
        return 0;
    struct task_struct *task = (void *)bpf_get_current_task();
    const unsigned int pf_kthread = 0x00200000;
    if (BPF_CORE_READ(task, flags) & pf_kthread)
        return 0;
    __u64 boot_ns = BPF_CORE_READ(task, group_leader, start_boottime);
    return jf_member_matches(verified, binding->member_epoch, boot_ns / ns_per_tick) ? job : 0;
}

static __always_inline int belongs_now(const struct jf_sample *s)
{
    __u64 job = s->job_id;
    struct jf_active *binding = bpf_map_lookup_elem(&jf_jobs, &job);
    return binding && binding->cookie == s->cookie && binding->member_epoch == s->member_epoch;
}

static __always_inline void capture(void *ctx, struct jf_config *cfg, struct jf_sample *s, __u64 job,
                                      struct jf_active binding, __u32 tgid)
{
    s->job_id = job;
    s->cookie = binding.cookie;
    s->member_epoch = binding.member_epoch;
    s->weight = 0;
    s->tgid = tgid;
    bpf_get_current_comm(s->comm, sizeof(s->comm));
    __u32 u = cfg->user_depth;
    __u32 k = cfg->kernel_depth;
    if (u > JF_USER_DEPTH) u = JF_USER_DEPTH;
    if (k > JF_KERNEL_DEPTH) k = JF_KERNEL_DEPTH;
    long bytes = bpf_get_stack(ctx, s->user, (u + 1) * sizeof(s->user[0]),
                               BPF_F_USER_STACK | BPF_F_USER_BUILD_ID);
    s->user_frames = jf_frames(bytes, sizeof(s->user[0]), JF_USER_DEPTH + 1);
    bytes = bpf_get_stack(ctx, s->kernel, (k + 1) * sizeof(s->kernel[0]), 0);
    s->kernel_frames = jf_frames(bytes, sizeof(s->kernel[0]), JF_KERNEL_DEPTH + 1);
}

static __always_inline void emit_sample(const struct jf_sample *s, __u64 begin_ns, __u64 end_ns)
{
    if (!s->user_frames && !s->kernel_frames)
        JF_LOSS(s->cookie, stack_unavailable);
    struct jf_ring_sample *record = bpf_ringbuf_reserve(&jf_ring, sizeof(*record), 0);
    if (!record) {
        JF_LOSS(s->cookie, ring_full);
        return;
    }
    /* Large fixed memcpy lowers to an unavailable libc call on BPF. */
    _Static_assert(sizeof(*s) % 8 == 0, "whole-word ring payload");
#pragma clang loop unroll(full)
    for (int i = 0; i < sizeof(*s) / 8; i++)
        ((volatile __u64 *)&record->sample)[i] = ((const __u64 *)s)[i];
    record->observed_begin_ns = begin_ns;
    record->observed_end_ns = end_ns;
    bpf_ringbuf_submit(record, BPF_RB_NO_WAKEUP);
}

static __always_inline void session_member_event(struct jf_session_control *ctl, bool forked)
{
    if (!ctl || !ctl->mode) return;
    __u32 zero = 0;
    struct jf_config *cfg = bpf_map_lookup_elem(&jf_cfg, &zero);
    struct jf_member_key key = { .cookie = JF_SESSION_COOKIE, .tgid = bpf_get_current_pid_tgid() >> 32 };
    const struct jf_member *verified = bpf_map_lookup_elem(&jf_verified, &key);
    struct task_struct *task = (void *)bpf_get_current_task();
    if (cfg && cfg->ns_per_tick && verified && verified->member_epoch == JF_SESSION_EPOCH &&
        verified->start_ticks == BPF_CORE_READ(task, group_leader, start_boottime) / cfg->ns_per_tick) {
        __u64 deadline = jf_load(&ctl->deadline_ns);
        if (forked) {
            if (jf_load(&ctl->live) == 1 && bpf_ktime_get_ns() < deadline)
                __sync_lock_test_and_set(&ctl->fork_seen, 1);
            return;
        }
        if (!deadline || bpf_ktime_get_ns() < deadline) JF_LOSS(JF_SESSION_COOKIE, censored);
        __sync_lock_test_and_set(&ctl->live, 2);
    }
}

SEC("tp_btf/sched_process_fork")
int BPF_PROG(jf_session_fork, struct task_struct *parent, struct task_struct *child)
{
    (void)parent;
    if (child->pid == child->tgid)
        session_member_event(session_control(), true);
    return 0;
}

SEC("tp/sched/sched_process_exec")
int jf_session_exec(void *ctx)
{
    (void)ctx;
    session_member_event(session_control(), false);
    return 0;
}

SEC("tp/sched/sched_process_exit")
int jf_session_exit(void *ctx)
{
    (void)ctx;
    __u64 id = bpf_get_current_pid_tgid();
    if ((__u32)id == (id >> 32)) session_member_event(session_control(), false);
    return 0;
}

SEC("perf_event")
int jf_oncpu(void *ctx)
{
    __u32 zero = 0;
    struct jf_config *cfg = bpf_map_lookup_elem(&jf_cfg, &zero);
    if (!cfg)
        return 0;
    __u32 tgid = bpf_get_current_pid_tgid() >> 32;
    struct jf_active binding;
    __u64 job = admission(tgid, cfg->ns_per_tick, &binding);
    if (!job)
        return 0;
    struct jf_sample *s = bpf_map_lookup_elem(&jf_scratch, &zero);
    if (!s)
        return 0;
    __u64 sample_ns = bpf_ktime_get_ns();
    struct jf_session_control *ctl = session_control();
    const unsigned claim = session_claim(ctl, sample_ns);
    if (claim) {
        capture(ctx, cfg, s, job, binding, tgid);
        s->weight = 1;
        if (belongs_now(s)) emit_sample(s, sample_ns, sample_ns);
        session_release(ctl, claim);
    }
    return 0;
}

/* sched_switch executes on the outgoing task's stack. We finish incoming
 * observations before looking at the outgoing task's state or membership. */
static __always_inline void complete_wait(__u32 tid, struct jf_pending_key key,
                                          __u64 now, __u64 min_ns, int exiting, unsigned claim)
{
    if (exiting && claim == 2) JF_LOSS(key.cookie, censored);
    if (!exiting && key.since_ns && now > key.since_ns && now - key.since_ns >= min_ns) {
        struct jf_sample *s = bpf_map_lookup_elem(&jf_pending, &key);
        if (s && belongs_now(s)) {
            s->weight = now - key.since_ns;
            emit_sample(s, key.since_ns, now);
        }
    }
    bpf_map_delete_elem(&jf_pending, &key);
    // The incoming/exit transitions for this TID are serialized by the
    // scheduler; user space deliberately never deletes by locator key.
    bpf_map_delete_elem(&jf_locator, &tid);
}

static __always_inline int begin_wait(struct trace_event_raw_sched_switch *ctx,
                                      struct jf_config *cfg, __u64 now, __u64 job,
                                      struct jf_active binding, __u64 id)
{
    __u32 zero = 0;
    __u32 tid = (__u32)id;
    __u32 tgid = id >> 32;
    __u64 *last = bpf_map_lookup_elem(&jf_last_start, &zero);
    if (last && *last && now - *last < cfg->block_gap_ns) {
        JF_LOSS(binding.cookie, rate_limited);
        return 0;
    }
    if (last)
        *last = now;

    struct jf_sample *s = bpf_map_lookup_elem(&jf_scratch, &zero);
    if (!s)
        return 0;
    capture(ctx, cfg, s, job, binding, tgid);
    if (!belongs_now(s))
        return 0;
    struct jf_pending_key key = { .cookie = binding.cookie, .since_ns = now, .tid = tid };
    if (bpf_map_update_elem(&jf_pending, &key, s, BPF_NOEXIST)) {
        JF_LOSS(binding.cookie, pending_full);
        return 0;
    }
    if (bpf_map_update_elem(&jf_locator, &tid, &key, BPF_ANY)) {
        bpf_map_delete_elem(&jf_pending, &key);
        JF_LOSS(binding.cookie, locator_error);
    }
    return 0;
}

SEC("tp/sched/sched_switch")
int jf_switch(struct trace_event_raw_sched_switch *ctx)
{
    __u32 next = ctx->next_pid;
    int sleeping = jf_sleep_state(ctx->prev_state);
    // The incoming task can be ours even if the outgoing task is unrelated
    // or preempted. Never filter by prev before checking the incoming wait.
    struct jf_pending_key *stored = next ? bpf_map_lookup_elem(&jf_locator, &next) : 0;
    if (!stored && !sleeping) return 0;
    __u64 now = bpf_ktime_get_ns();
    __u32 zero = 0;
    struct jf_config *cfg = bpf_map_lookup_elem(&jf_cfg, &zero);
    if (!cfg) return 0;
    if (stored) {
        struct jf_pending_key key = *stored;
        struct jf_session_control *ctl = session_control();
        unsigned claim = session_claim(ctl, now);
        if (claim) {
            complete_wait(next, key, now, cfg->min_block_ns, 0, claim);
            session_release(ctl, claim);
        }
    }
    if (!sleeping) return 0;
    __u64 id = bpf_get_current_pid_tgid();
    if (!(__u32)id || (__u32)id != (__u32)ctx->prev_pid) return 0;
    struct jf_active binding;
    __u64 job = admission(id >> 32, cfg->ns_per_tick, &binding);
    if (!job) return 0;
    struct jf_session_control *ctl = session_control();
    unsigned claim = session_claim(ctl, now);
    if (claim) {
        begin_wait(ctx, cfg, now, job, binding, id);
        session_release(ctl, claim);
    }
    return 0;
}

SEC("tp/sched/sched_process_exit")
int jf_exit(void *ctx)
{
    (void)ctx;
    __u32 tid = (__u32)bpf_get_current_pid_tgid();
    struct jf_pending_key *stored = bpf_map_lookup_elem(&jf_locator, &tid);
    if (!stored) return 0;
    struct jf_pending_key key = *stored;
    struct jf_session_control *ctl = session_control();
    unsigned claim = session_claim(ctl, bpf_ktime_get_ns());
    if (claim) {
        complete_wait(tid, key, 0, 0, 1, claim);
        session_release(ctl, claim);
    }
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
