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
#include <bpf/bpf_tracing.h>
#include "ebpf/profile_observation.h"
#include "ebpf/profile_file_io.h"

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, u32);
    __type(value, struct profile_io_config);
} io_config SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, PROFILE_IO_PENDING_ENTRIES);
    __type(key, struct profile_io_thread);
    __type(value, struct profile_io_pending);
} io_pending SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 2);
    __type(key, u32);
    __type(value, struct profile_io_stats);
} profile_stats SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, PROFILE_IO_RING_BYTES);
} io_ring SEC(".maps");

/* Separate from per-CPU denominators: the quota is shared by ALL CPUs, per
 * capture window (not per CPU, op, or reason overlap). High 48 bits are the
 * epoch; low bits are the two attempt counts. Never reset an active bank. */
struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 2);
    __type(key, u32);
    __type(value, u64);
} io_quota SEC(".maps");

static __always_inline struct profile_io_thread io_thread(void)
{
    const u64 pid_tgid = bpf_get_current_pid_tgid();
    return (struct profile_io_thread){.birth_ns = profile_thread_birth(),
                                      .tid = (u32)pid_tgid, .tgid = pid_tgid >> 32};
}

/* Patched once before I/O attachment. The all-ones default lets private
 * object-only loaders use the original exact lookup without filtering. */
volatile u64 io_tgids SEC(".data.io_tgids") = ~0ull;

static __always_inline bool io_member(u32 *member)
{
    const u32 tgid = bpf_get_current_pid_tgid() >> 32;
    if (!(io_tgids & profile_io_tgid_bit(tgid))) return false;
    return profile_member_tgid(tgid, member);
}

static __always_inline bool native_member(void *ctx, u32 *member)
{
    if (!io_member(member)) return false;
    if (!profile_native_syscall(ctx)) {
        profile_issue(PROFILE_ISSUE_ABI);
        return false;
    }
    return true;
}

/* Named syscall slots: userspace verifies tracefs before attachment. Neither
 * struct reads __syscall_nr, whose offset/width are not the raw-syscall ABI. */
struct io_named_enter { u64 header[2]; u64 args[4]; };
struct io_named_exit { u64 header[2]; s64 ret; };

static __always_inline int io_enter_verified(struct io_named_enter *ctx, unsigned op, u32 member)
{
    struct profile_io_thread thread = io_thread();
    if (!thread.birth_ns) {
        profile_issue(PROFILE_ISSUE_ATTRIBUTION);
        return 0;
    }
    const u32 zero = 0;
    struct profile_io_config *config = bpf_map_lookup_elem(&io_config, &zero);
    if (!config) return 0;
    struct profile_io_pending *old = bpf_map_lookup_elem(&io_pending, &thread);
    const bool duplicate = old != 0;
    if (old) {
        // Preserve a tombstone until exit; replacing could pair the wrong call.
        old->invalid = 1;
    } else {
        struct profile_io_pending call = {
            .begin_ns = bpf_ktime_get_ns(),
            .requested_bytes = ctx->args[2],
            .requested_offset = profile_io_positioned(op) ? (s64)ctx->args[3] : 0,
            .member = member,
            .op = op,
            .fd = (s32)ctx->args[0],
            .identity = config->object ? PROFILE_IO_NO_VFS : PROFILE_IO_FD_ONLY,
            .append = PROFILE_IO_APPEND_UNKNOWN,
        };
        if (!bpf_map_update_elem(&io_pending, &thread, &call, BPF_NOEXIST)) return 0;
    }
    const unsigned bank = profile_claim();
    if (bank == PROFILE_NO_BANK) return 0;
    struct profile_io_stats *stats = bpf_map_lookup_elem(&profile_stats, &bank);
    if (stats) {
        if (duplicate) ++stats->duplicate_enter;
        else ++stats->pending_full;
    }
    profile_release(bank);
    return 0;
}

static __always_inline int io_enter(struct io_named_enter *ctx, unsigned op)
{
    u32 member = 0;
    if (!native_member(ctx, &member)) return 0;
    struct profile_control *ctl = profile_control_get();
    unsigned ticket = profile_activity_begin(ctl);
    if (ticket) {
        io_enter_verified(ctx, op, member);
        profile_activity_end(ctl, ticket);
    }
    return 0;
}

/* Keep retry states separate from the unrolled stack scrub. */
static __noinline void io_admit(u32 bank, u64 seq, unsigned candidates,
                                    unsigned *admitted, unsigned *contended)
{
    if (!candidates) return;
    u64 *word = bpf_map_lookup_elem(&io_quota, &bank);
    if (!word || seq >= (1ull << 48)) {
        *contended = candidates;
        return;
    }
    const u64 epoch = seq << 16;
    u64 old = profile_load(word);
    for (unsigned attempt = 0; attempt < 8; ++attempt) {
        const u64 counts = (old & ~0xffffull) == epoch ? old & 0xffffull : 0;
        const bool random = (candidates & PROFILE_IO_RANDOM) && (counts & 0xff) < PROFILE_IO_RANDOM_LIMIT;
        const bool tail = (candidates & PROFILE_IO_TAIL) && (counts >> 8) < PROFILE_IO_TAIL_LIMIT;
        const unsigned reasons = (random ? PROFILE_IO_RANDOM : 0) | (tail ? PROFILE_IO_TAIL : 0);
        if (!reasons) return;
        const u64 next = epoch | (counts + (random ? 1 : 0) + (tail ? 256 : 0));
        const u64 observed = __sync_val_compare_and_swap(word, old, next);
        if (observed == old) {
            *admitted = reasons;
            return;
        }
        old = observed;
    }
    *contended = candidates;
}

_Static_assert(sizeof(struct profile_io_stack_frame) == sizeof(struct bpf_stack_build_id), "stack helper ABI");

static __always_inline bool io_sample_with_stack(void *ctx, const struct profile_io_sample *sample,
                                                struct profile_io_stats *stats)
{
    struct profile_io_stacked_sample *event = bpf_ringbuf_reserve(&io_ring, sizeof(*event), 0);
    if (!event) return false;
    event->sample = *sample;
    const long length = bpf_get_stack(ctx, event->frames, sizeof(event->frames),
                                     BPF_F_USER_STACK | BPF_F_USER_BUILD_ID);
    unsigned frames = 0, valid = 0;
    if (length > 0 && (unsigned long)length <= sizeof(event->frames) && (unsigned long)length % sizeof(event->frames[0]) == 0) {
        frames = (unsigned)length / sizeof(event->frames[0]);
    }
#pragma unroll
    for (unsigned i = 0; i < PROFILE_IO_STACK_MAX; ++i) {
        valid += profile_io_scrub_frame(&event->frames[i], i, frames);
    }
    event->stack_slots = frames;
    if (!frames) {
        event->stack_state = profile_io_stack_failure(length);
        if (event->stack_state == PROFILE_IO_STACK_UNSUPPORTED) ++stats->stack_unsupported;
        else ++stats->stack_unwind_failed;
    } else if (!valid) {
        event->stack_state = PROFILE_IO_STACK_NO_BUILD_IDS;
        ++stats->stack_no_build_ids;
    } else if (valid < frames) {
        event->stack_state = PROFILE_IO_STACK_PARTIAL;
        ++stats->stack_partial;
    } else {
        event->stack_state = PROFILE_IO_STACK_COMPLETE;
    }
    // Always commit the fixed-size record, even on stack failure. There is
    // never a discard entry which could bypass the worker's record budget.
    bpf_ringbuf_submit(event, 0);
    return true;
}

static __always_inline int io_complete_verified(struct io_named_exit *ctx, unsigned op, bool stack, u32 member)
{
    struct profile_io_thread thread = io_thread();
    if (!thread.birth_ns) {
        profile_issue(PROFILE_ISSUE_ATTRIBUTION);
        return 0;
    }
    struct profile_io_pending *pending = bpf_map_lookup_elem(&io_pending, &thread);
    const u64 end_ns = bpf_ktime_get_ns();
    if (!profile_accepts_time(profile_control_get(), end_ns)) return 0;
    u64 seq = 0;
    const unsigned bank = profile_claim_seq(&seq);
    if (bank == PROFILE_NO_BANK) {
        // Keep proof of a censored interval if the session closed during claim.
        struct profile_control *ctl = profile_control_get();
        if (ctl && profile_load(&ctl->deadline_ns)) return 0;
        goto remove;
    }
    struct profile_io_stats *stats = bpf_map_lookup_elem(&profile_stats, &bank);
    const u32 zero = 0;
    struct profile_io_config *config = bpf_map_lookup_elem(&io_config, &zero);
    if (!stats || !config) goto release;
    const unsigned pair = profile_io_pair(pending, op, member, end_ns);
    // Keep the explicit NULL check verifier-visible on clang versions that do
    // not fold profile_io_pair's return value back into the pointer branch.
    if (!pending) {
        ++stats->orphan_exit;
        goto release;
    }
    if (pair != PROFILE_IO_MATCHED) {
        ++stats->unpaired_exit;
        goto release;
    }

    const s64 ret = ctx->ret;
    const u64 elapsed = end_ns - pending->begin_ns;
    profile_io_count(stats, op, pending->requested_bytes, ret, config->tail_ns && elapsed >= config->tail_ns);
    profile_io_note_interval(stats, pending->begin_ns, end_ns);
    if (pending->identity == PROFILE_IO_AMBIGUOUS) ++stats->ambiguous_vfs;
    if (pending->identity == PROFILE_IO_UNKNOWN) ++stats->unknown_vfs;
    if (ret > 0 && pending->identity == PROFILE_IO_NO_VFS) ++stats->missing_vfs_on_transfer;
    unsigned admitted = 0, contended = 0;
    const unsigned candidates = profile_io_candidates(bpf_get_prandom_u32(), config->sample_every,
                                                       elapsed, config->tail_ns);
    io_admit(bank, seq, candidates, &admitted, &contended);
    bool submitted = false;
    if (admitted) {
        const struct profile_io_sample sample = {
            .thread = thread,
            .window_seq = seq,
            .cpu_ordinal = stats->samples + 1,
            .begin_ns = pending->begin_ns,
            .end_ns = end_ns,
            .requested_bytes = pending->requested_bytes,
            .requested_offset = pending->requested_offset,
            .ret = ret,
            .inode = pending->inode,
            .dev = pending->dev,
            .member = member,
            .cpu = bpf_get_smp_processor_id(),
            .op = op,
            .fd = pending->fd,
            .identity = pending->identity,
            .file_type = pending->file_type,
            .append = pending->append,
            .reasons = admitted,
        };
        // Every reservation has a fixed size and is submitted, never discarded.
        // The worker uses this invariant to charge a fixed, finite ring prefix.
        submitted = stack ? io_sample_with_stack(ctx, &sample, stats) :
            bpf_ringbuf_output(&io_ring, (void *)&sample, sizeof(sample), 0) == 0;
    }
    profile_io_account_sample(stats, op, candidates, admitted, contended, submitted);
release:
    profile_release(bank);
remove:
    if (pending) bpf_map_delete_elem(&io_pending, &thread);
    return 0;
}

static __always_inline int io_complete(struct io_named_exit *ctx, unsigned op, bool stack)
{
    u32 member = 0;
    if (!native_member(ctx, &member)) return 0;
    struct profile_control *ctl = profile_control_get();
    unsigned ticket = profile_activity_begin(ctl);
    if (ticket) {
        io_complete_verified(ctx, op, stack, member);
        profile_activity_end(ctl, ticket);
    }
    return 0;
}

#define IO_SYSCALL(name, op) \
    SEC("tracepoint/syscalls/sys_enter_" #name) \
    int io_enter_##name(struct io_named_enter *ctx) { return io_enter(ctx, op); } \
    SEC("tracepoint/syscalls/sys_exit_" #name) \
    int io_exit_##name(struct io_named_exit *ctx) { return io_complete(ctx, op, false); } \
    SEC("tracepoint/syscalls/sys_exit_" #name) \
    int io_stack_##name(struct io_named_exit *ctx) { return io_complete(ctx, op, true); }

IO_SYSCALL(read, PROFILE_IO_READ)
IO_SYSCALL(write, PROFILE_IO_WRITE)
IO_SYSCALL(pread64, PROFILE_IO_PREAD)
IO_SYSCALL(pwrite64, PROFILE_IO_PWRITE)

// Multi-op sessions attach one exit program to multiple named tracepoints.
// A nonzero cookie identifies the actual syscall independently of the pending
// entry. Keep the per-op programs for single-op and non-cookie kernels.
static __always_inline int io_exit_by_cookie(struct io_named_exit *ctx, bool stack)
{
    u64 cookie = bpf_get_attach_cookie(ctx);
    if (!cookie || cookie > PROFILE_IO_OPS) return 0;
    return io_complete(ctx, cookie - 1, stack);
}

SEC("tracepoint")
int io_shared_exit(struct io_named_exit *ctx) { return io_exit_by_cookie(ctx, false); }

SEC("tracepoint")
int io_shared_stack(struct io_named_exit *ctx) { return io_exit_by_cookie(ctx, true); }

static __always_inline int io_vfs_verified(struct file *file, bool write, u32 member)
{
    struct profile_io_thread thread = io_thread();
    if (!thread.birth_ns) return 0;
    struct profile_io_pending *pending = bpf_map_lookup_elem(&io_pending, &thread);
    if (!pending || pending->invalid || pending->member != member ||
        pending->identity == PROFILE_IO_FD_ONLY) return 0;
    if (pending->identity != PROFILE_IO_NO_VFS || profile_io_is_write(pending->op) != write) {
        pending->identity = PROFILE_IO_AMBIGUOUS;
        pending->file_type = PROFILE_IO_TYPE_UNKNOWN;
        pending->append = PROFILE_IO_APPEND_UNKNOWN;
        pending->dev = 0;
        pending->inode = 0;
        return 0;
    }
    pending->identity = PROFILE_IO_UNKNOWN;
    struct inode *inode = 0;
    struct super_block *sb = 0;
    if (!file || BPF_CORE_READ_INTO(&inode, file, f_inode) || !inode ||
        BPF_CORE_READ_INTO(&sb, inode, i_sb) || !sb) return 0;
    unsigned long ino = 0;
    unsigned int dev = 0, flags = 0;
    unsigned short mode = 0;
    if (BPF_CORE_READ_INTO(&ino, inode, i_ino) || !ino ||
        BPF_CORE_READ_INTO(&dev, sb, s_dev) || BPF_CORE_READ_INTO(&mode, inode, i_mode)) return 0;
    pending->identity = PROFILE_IO_INODE_TUPLE;
    pending->inode = ino;
    pending->dev = dev;
    switch (mode & 0170000) {
    case 0100000: pending->file_type = PROFILE_IO_REGULAR; break;
    case 0010000: pending->file_type = PROFILE_IO_PIPE; break;
    case 0140000: pending->file_type = PROFILE_IO_SOCKET; break;
    default: pending->file_type = PROFILE_IO_OTHER;
    }
    if (!BPF_CORE_READ_INTO(&flags, file, f_flags)) pending->append = !!(flags & 02000);
    return 0;
}

static __always_inline int io_vfs(struct file *file, bool write)
{
    u32 member = 0;
    if (!io_member(&member)) return 0;
    struct profile_control *ctl = profile_control_get();
    unsigned ticket = profile_activity_begin(ctl);
    if (ticket) {
        io_vfs_verified(file, write, member);
        profile_activity_end(ctl, ticket);
    }
    return 0;
}

SEC("fentry/vfs_read")
int BPF_PROG(io_vfs_read, struct file *file) { (void)ctx; return io_vfs(file, false); }

SEC("fentry/vfs_write")
int BPF_PROG(io_vfs_write, struct file *file) { (void)ctx; return io_vfs(file, true); }

// Non-leader task exit does not close the job gate. Clean up its pending slot;
// common exec/leader exit already invalidates the entire binding on its own.
SEC("tracepoint/sched/sched_process_exit")
int io_thread_exit(void *ctx)
{
    (void)ctx;
    if (!profile_birth_member(bpf_get_current_pid_tgid() >> 32)) return 0;
    struct profile_control *ctl = profile_control_get();
    unsigned ticket = profile_activity_begin(ctl);
    if (!ticket) return 0;
    const struct profile_io_thread thread = io_thread();
    if (!bpf_map_delete_elem(&io_pending, &thread)) {
        if (ticket == 2) profile_issue(PROFILE_ISSUE_CENSORED);
        u32 member = 0;
        if (!profile_member(&member)) goto out;
        const unsigned bank = profile_claim();
        if (bank == PROFILE_NO_BANK) goto out;
        struct profile_io_stats *stats = bpf_map_lookup_elem(&profile_stats, &bank);
        if (stats) ++stats->censored;
        profile_release(bank);
    }
out:
    profile_activity_end(ctl, ticket);
    return 0;
}

char LICENSE[] SEC("license") = "GPL";
