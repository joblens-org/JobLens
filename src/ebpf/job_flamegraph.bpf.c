/* SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-only */
#include "ebpf/vmlinux.h"
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_core_read.h>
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
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, JF_RING_BYTES);
} jf_ring SEC(".maps");

#define JF_LOSS(cookie, field) do { \
    __u64 stats_key = (cookie); \
    struct jf_losses *losses = bpf_map_lookup_elem(&jf_stats, &stats_key); \
    if (losses) __sync_fetch_and_add(&losses->field, 1); \
} while (0)

static __always_inline __u64 admission(__u32 tgid, __u64 ns_per_tick,
                                        struct jf_active *binding)
{
    if (!tgid || !ns_per_tick)
        return 0;
    __u64 *pid_job = bpf_map_lookup_elem(&pid2job, &tgid);
    if (!pid_job || !*pid_job)
        return 0;
    __u64 cgid = bpf_get_current_cgroup_id();
    __u64 *cgroup_job = bpf_map_lookup_elem(&cgroup2job, &cgid);
    __u64 job = jf_job_candidate(*pid_job, cgroup_job ? *cgroup_job : 0);
    if (!job)
        return 0;
    struct jf_active *active = bpf_map_lookup_elem(&jf_jobs, &job);
    if (!active || !active->member_epoch)
        return 0;
    *binding = *active;
    struct jf_member_key key = { .cookie = binding->cookie, .tgid = tgid };
    struct jf_member *verified = bpf_map_lookup_elem(&jf_verified, &key);
    if (!verified)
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

static __always_inline void capture(void *ctx, struct jf_sample *s, __u64 job,
                                      struct jf_active binding, __u32 tgid)
{
    s->job_id = job;
    s->cookie = binding.cookie;
    s->member_epoch = binding.member_epoch;
    s->weight = 0;
    s->tgid = tgid;
    bpf_get_current_comm(s->comm, sizeof(s->comm));
    long bytes = bpf_get_stack(ctx, s->user, sizeof(s->user), BPF_F_USER_STACK | BPF_F_USER_BUILD_ID);
    s->user_frames = jf_frames(bytes, sizeof(s->user[0]), JF_USER_DEPTH);
    bytes = bpf_get_stack(ctx, s->kernel, sizeof(s->kernel), 0);
    s->kernel_frames = jf_frames(bytes, sizeof(s->kernel[0]), JF_KERNEL_DEPTH);
}

static __always_inline void emit_sample(struct jf_sample *s)
{
    if (!s->user_frames && !s->kernel_frames)
        JF_LOSS(s->cookie, stack_unavailable);
    if (bpf_ringbuf_output(&jf_ring, s, sizeof(*s), BPF_RB_NO_WAKEUP))
        JF_LOSS(s->cookie, ring_full);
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
    capture(ctx, s, job, binding, tgid);
    s->weight = 1;
    if (belongs_now(s))
        emit_sample(s);
    return 0;
}

/* sched_switch executes on the outgoing task's stack. We finish incoming
 * observations before looking at the outgoing task's state or membership. */
static __always_inline void complete_wait(__u32 tid, __u64 now, __u64 min_ns, int exiting)
{
    if (!tid)
        return;
    struct jf_pending_key *stored = bpf_map_lookup_elem(&jf_locator, &tid);
    if (!stored)
        return;
    struct jf_pending_key key = *stored;
    if (!exiting && now > key.since_ns && now - key.since_ns >= min_ns) {
        struct jf_sample *s = bpf_map_lookup_elem(&jf_pending, &key);
        if (s && belongs_now(s)) {
            s->weight = now - key.since_ns;
            emit_sample(s);
        }
    }
    bpf_map_delete_elem(&jf_pending, &key);
    // The incoming/exit transitions for this TID are serialized by the
    // scheduler; user space deliberately never deletes by locator key.
    bpf_map_delete_elem(&jf_locator, &tid);
}

SEC("tp/sched/sched_switch")
int jf_switch(struct trace_event_raw_sched_switch *ctx)
{
    __u32 zero = 0;
    struct jf_config *cfg = bpf_map_lookup_elem(&jf_cfg, &zero);
    if (!cfg)
        return 0;
    __u64 now = bpf_ktime_get_ns();
    complete_wait((__u32)ctx->next_pid, now, cfg->min_block_ns, 0);
    if (!jf_sleep_state(ctx->prev_state))
        return 0;
    __u64 id = bpf_get_current_pid_tgid();
    __u32 tid = (__u32)id;
    __u32 tgid = id >> 32;
    if (!tid || tid != (__u32)ctx->prev_pid)
        return 0;
    struct jf_active binding;
    __u64 job = admission(tgid, cfg->ns_per_tick, &binding);
    if (!job)
        return 0;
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
    capture(ctx, s, job, binding, tgid);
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

SEC("tp/sched/sched_process_exit")
int jf_exit(void *ctx)
{
    (void)ctx;
    complete_wait((__u32)bpf_get_current_pid_tgid(), 0, 0, 1);
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
