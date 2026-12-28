/* SPDX-License-Identifier: Apache-2.0 OR GPL-2.0-only */
#pragma once
#ifndef __VMLINUX_H__
#include <linux/bpf.h>
#endif

/* Capture one additional frame to distinguish exact fits from truncation. */
#define JF_USER_DEPTH 64
#define JF_KERNEL_DEPTH 32
#define JF_COMM_LEN 16
#define JF_MAX_JOBS 64
#define JF_MAX_MEMBERS 8192
#define JF_MAX_JOB_MEMBERS 512
#define JF_MAX_PENDING 4096
#define JF_MAX_LOCATORS 8192
#define JF_RING_BYTES (4 * 1024 * 1024)
#define JF_SESSION_COOKIE 1
#define JF_SESSION_EPOCH 1

/* Stack payload used by both scratch and pending maps. Keep this layout for
 * userspace batch reclamation and the pending-map acceptance probe. */
struct jf_sample {
    __u64 job_id;
    __u64 cookie;
    __u64 member_epoch;
    __u64 weight;
    __u32 tgid;
    __u16 user_frames;
    __u16 kernel_frames;
    char comm[JF_COMM_LEN];
    struct bpf_stack_build_id user[JF_USER_DEPTH + 1];
    __u64 kernel[JF_KERNEL_DEPTH + 1];
};

/* Private ring ABI shared by the BPF object and its userspace collector.
 * The bounds use CLOCK_MONOTONIC and are only needed for emitted samples. */
struct jf_ring_sample {
    struct jf_sample sample;
    __u64 observed_begin_ns;
    __u64 observed_end_ns;
};

struct jf_active {
    __u64 cookie;
    __u64 member_epoch;
};

struct jf_member_key {
    __u64 cookie;
    __u32 tgid;
    __u32 pad;
};

struct jf_member {
    __u64 member_epoch;
    __u64 start_ticks;
};

struct jf_pending_key {
    __u64 cookie;
    __u64 since_ns;
    __u32 tid;
    __u32 pad;
};

struct jf_config {
    __u64 ns_per_tick;
    __u64 min_block_ns;
    __u64 block_gap_ns;
    __u32 user_depth;
    __u32 kernel_depth;
};

/* Zero mode leaves ordinary v1 collector admission unchanged. Timed captures
 * own this mmap-able element and a single frozen job. A producer increments
 * writers before rechecking live, so a zero after revoke fences ring/pending. */
struct jf_session_control {
    __u64 mode;
    __u64 live;
    __u64 deadline_ns;
    __u64 writers;
    __u64 fork_seen;
};

struct jf_losses {
    __u64 ring_full;
    __u64 pending_full;
    __u64 locator_error;
    __u64 rate_limited;
    __u64 stack_unavailable;
    __u64 censored;
};

/* cgroup identity is a veto, never sufficient for admission. */
static inline __u64 jf_job_candidate(__u64 pid_job, __u64 cgroup_job)
{
    return (!cgroup_job || cgroup_job == pid_job) ? pid_job : 0;
}

static inline int jf_member_matches(const struct jf_member* member,
                                    __u64 epoch, __u64 live_ticks)
{
    return epoch && live_ticks && member && member->member_epoch == epoch &&
           member->start_ticks == live_ticks;
}

/* Values of S and D in the cooked sched_switch trace ABI. TASK_REPORT_MAX
 * (preemption) and all other reported states are deliberately excluded. */
static inline int jf_sleep_state(long state)
{
    return state == 1 || state == 2;
}

static inline __u16 jf_frames(long bytes, __u32 frame_size, __u32 capacity)
{
    if (bytes <= 0 || !frame_size || bytes % frame_size || bytes / frame_size > capacity)
        return 0;
    return (__u16)(bytes / frame_size);
}
