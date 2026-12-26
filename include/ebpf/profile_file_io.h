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
#pragma once

/* Shared by the BPF program and the host. Wire fields use explicit widths and
 * padding; no pointer, raw user address or task/file reference leaves the probe. */
#ifdef __BPF__
typedef __u64 profile_io_u64;
typedef __s64 profile_io_s64;
typedef __u32 profile_io_u32;
typedef __s32 profile_io_s32;
#else
#include <stdint.h>
typedef uint64_t profile_io_u64;
typedef int64_t profile_io_s64;
typedef uint32_t profile_io_u32;
typedef int32_t profile_io_s32;
#endif

#ifndef __always_inline
#define __always_inline inline __attribute__((always_inline))
#endif

enum profile_io_op { PROFILE_IO_READ, PROFILE_IO_WRITE, PROFILE_IO_PREAD,
                     PROFILE_IO_PWRITE, PROFILE_IO_OPS };
enum profile_io_result_kind { PROFILE_IO_TRANSFER, PROFILE_IO_SHORT, PROFILE_IO_ZERO,
                              PROFILE_IO_ERROR, PROFILE_IO_RESTART, PROFILE_IO_UNEXPECTED, PROFILE_IO_RESULTS };
enum profile_io_pair_kind { PROFILE_IO_ORPHAN, PROFILE_IO_UNPAIRED, PROFILE_IO_MATCHED };
enum profile_io_identity { PROFILE_IO_FD_ONLY, PROFILE_IO_NO_VFS, PROFILE_IO_UNKNOWN,
                           PROFILE_IO_AMBIGUOUS, PROFILE_IO_INODE_TUPLE };
enum profile_io_type { PROFILE_IO_TYPE_UNKNOWN, PROFILE_IO_REGULAR, PROFILE_IO_PIPE,
                       PROFILE_IO_SOCKET, PROFILE_IO_OTHER };

enum {
    PROFILE_IO_RANDOM = 1, PROFILE_IO_TAIL = 2, PROFILE_IO_BINS = 65,
    PROFILE_IO_RANDOM_LIMIT = 128, PROFILE_IO_TAIL_LIMIT = 32,
    PROFILE_IO_PENDING_ENTRIES = 512, PROFILE_IO_RING_BYTES = 256 * 1024,
    PROFILE_IO_APPEND_UNKNOWN = 2, PROFILE_IO_STACK_MAX = 16, PROFILE_IO_BUILD_ID_BYTES = 20,
};

struct profile_io_config {
    profile_io_u64 tail_ns; /* zero disables tail selection */
    profile_io_u32 sample_every;
    profile_io_u32 object;
};

struct profile_io_thread {
    profile_io_u64 birth_ns;
    profile_io_u32 tid;
    profile_io_u32 tgid;
};

struct profile_io_pending {
    profile_io_u64 begin_ns;
    profile_io_u64 requested_bytes;
    profile_io_s64 requested_offset;
    profile_io_u64 inode;
    profile_io_u64 dev;
    profile_io_u32 member;
    profile_io_u32 op;
    profile_io_s32 fd;
    profile_io_u32 identity;
    profile_io_u32 file_type;
    profile_io_u32 append;
    profile_io_u32 invalid;
};

struct profile_io_sample {
    struct profile_io_thread thread;
    profile_io_u64 window_seq;
    profile_io_u64 cpu_ordinal;
    profile_io_u64 begin_ns;
    profile_io_u64 end_ns;
    profile_io_u64 requested_bytes;
    profile_io_s64 requested_offset;
    profile_io_s64 ret;
    profile_io_u64 inode;
    profile_io_u64 dev;
    profile_io_u32 member;
    profile_io_u32 cpu;
    profile_io_u32 op;
    profile_io_s32 fd;
    profile_io_u32 identity;
    profile_io_u32 file_type;
    profile_io_u32 append;
    profile_io_u32 reasons;
};

enum profile_io_stack_state {
    PROFILE_IO_STACK_DISABLED, PROFILE_IO_STACK_COMPLETE, PROFILE_IO_STACK_PARTIAL,
    PROFILE_IO_STACK_UNSUPPORTED, PROFILE_IO_STACK_UNWIND_FAILED, PROFILE_IO_STACK_NO_BUILD_IDS,
};

/* Mirrors the BPF stack build-ID helper ABI. Its offset field can initially be
 * an IP; the producer clears any non-VALID frame before committing the ring. */
struct profile_io_stack_frame {
    profile_io_s32 status;
    unsigned char build_id[PROFILE_IO_BUILD_ID_BYTES];
    profile_io_u64 offset;
};

struct profile_io_stacked_sample {
    struct profile_io_sample sample;
    profile_io_u32 stack_state;
    profile_io_u32 stack_slots;
    struct profile_io_stack_frame frames[PROFILE_IO_STACK_MAX];
};

struct profile_io_op_counts {
    profile_io_u64 matched;
    profile_io_u64 slow;
    profile_io_u64 requested_size[PROFILE_IO_BINS];
    profile_io_u64 results[PROFILE_IO_RESULTS];
    profile_io_u64 random_candidates;
    profile_io_u64 tail_candidates;
    profile_io_u64 random_kept;
    profile_io_u64 tail_kept;
    profile_io_u64 unique_kept;
};

struct profile_io_reason_counts {
    profile_io_u64 candidates;
    profile_io_u64 quota_omitted;
    profile_io_u64 quota_contended;
    profile_io_u64 ring_dropped;
    profile_io_u64 retained;
};

struct profile_io_stats {
    struct profile_io_op_counts ops[PROFILE_IO_OPS];
    struct profile_io_reason_counts reasons[2];
    profile_io_u64 samples;
    profile_io_u64 ring_dropped;
    profile_io_u64 dual_retained;
    profile_io_u64 dual_ring_dropped;
    profile_io_u64 orphan_exit;
    profile_io_u64 unpaired_exit;
    profile_io_u64 pending_full;
    profile_io_u64 duplicate_enter;
    profile_io_u64 censored;
    profile_io_u64 ambiguous_vfs;
    profile_io_u64 unknown_vfs;
    profile_io_u64 missing_vfs_on_transfer;
    profile_io_u64 stack_unsupported;
    profile_io_u64 stack_unwind_failed;
    profile_io_u64 stack_no_build_ids;
    profile_io_u64 stack_partial;
    profile_io_u64 first_begin_ns;  /* all matched calls, before sampling */
    profile_io_u64 last_end_ns;

};

static __always_inline int profile_io_valid_op(unsigned op) { return op < PROFILE_IO_OPS; }
static __always_inline int profile_io_positioned(unsigned op)
{
    return op == PROFILE_IO_PREAD || op == PROFILE_IO_PWRITE;
}
static __always_inline int profile_io_is_write(unsigned op)
{
    return op == PROFILE_IO_WRITE || op == PROFILE_IO_PWRITE;
}

static __always_inline int profile_io_visible_frame(const struct profile_io_stack_frame *frame)
{
    if (frame->status != 1) return 0; /* BPF_STACK_BUILD_ID_VALID */
    unsigned nonzero = 0;
#ifdef __BPF__
#pragma unroll
#endif
    for (unsigned i = 0; i < PROFILE_IO_BUILD_ID_BYTES; ++i) nonzero |= frame->build_id[i];
    return nonzero != 0;
}

/* Filter negatives only. A collision must still pass the full member check. */
static __always_inline profile_io_u64 profile_io_tgid_bit(profile_io_u32 tgid)
{
    return 1ull << (tgid & 63);
}

/* Keep exactly the same frames as i < slots && profile_io_visible_frame().
 * Branching per slot multiplies verifier states across the unrolled stack.
 * The native x86-64 ABI packs status in the low 32 bits of word 0, then
 * twenty build-ID bytes and an offset (possibly a fallback IP). */
static __always_inline unsigned profile_io_scrub_frame(struct profile_io_stack_frame *frame,
                                                        unsigned i, unsigned slots)
{
    profile_io_u64 words[4];
    __builtin_memcpy(words, frame, sizeof(words));
    const profile_io_u64 id = (words[0] >> 32) | words[1] | words[2];
    /* Both indices are bounded by STACK_MAX. Unsigned subtraction sets
     * the high bit on underflow; x | -x sets it for any nonzero x. */
    const unsigned in_range = (i - slots) >> 31;
    const profile_io_u64 mismatch = (profile_io_u32)frame->status ^ 1u;
    const unsigned valid_status = (unsigned)((mismatch - 1) >> 63);
    const unsigned has_id = (unsigned)((id | (0ull - id)) >> 63);
    const unsigned keep = in_range & valid_status & has_id;
    const profile_io_u64 mask = 0ull - keep;
    for (unsigned j = 0; j < 4; ++j) words[j] &= mask;
    __builtin_memcpy(frame, words, sizeof(words));
    return keep;
}

static __always_inline unsigned profile_io_stack_failure(long result)
{
    return result == -95 || result == -38 ? PROFILE_IO_STACK_UNSUPPORTED : PROFILE_IO_STACK_UNWIND_FAILED;
}

static __always_inline int profile_io_restart(profile_io_s64 ret)
{
    return ret == -512 || ret == -513 || ret == -514 || ret == -516;
}
static __always_inline unsigned profile_io_errno(profile_io_s64 ret)
{
    return ret < 0 && ret >= -4095 && !profile_io_restart(ret) ? (unsigned)-ret : 0;
}
static __always_inline profile_io_u64 profile_io_bytes(profile_io_s64 ret)
{
    return ret > 0 ? (profile_io_u64)ret : 0;
}
static __always_inline unsigned profile_io_result(profile_io_s64 ret, profile_io_u64 requested)
{
    if (ret < 0) {
        if (profile_io_restart(ret)) return PROFILE_IO_RESTART;
        return profile_io_errno(ret) ? PROFILE_IO_ERROR : PROFILE_IO_UNEXPECTED;
    }
    if (!ret) return PROFILE_IO_ZERO;
    return (profile_io_u64)ret < requested ? PROFILE_IO_SHORT : PROFILE_IO_TRANSFER;
}

/* BPF has no CLZ instruction. This fixed six-branch search also keeps the
 * verifier-visible range within 0..64 without a loop or overflow. */
static __always_inline unsigned profile_io_size_bin(profile_io_u64 value)
{
    if (!value) return 0;
    unsigned n = 1;
    if (value >> 32) { value >>= 32; n += 32; }
    if (value >> 16) { value >>= 16; n += 16; }
    if (value >> 8) { value >>= 8; n += 8; }
    if (value >> 4) { value >>= 4; n += 4; }
    if (value >> 2) { value >>= 2; n += 2; }
    if (value >> 1) ++n;
    return n;
}

static __always_inline unsigned profile_io_pair(const struct profile_io_pending *pending,
                                                 unsigned op, unsigned member,
                                                 profile_io_u64 end_ns)
{
    if (!pending) return PROFILE_IO_ORPHAN;
    return pending->invalid || pending->op != op || pending->member != member ||
        end_ns < pending->begin_ns ? PROFILE_IO_UNPAIRED : PROFILE_IO_MATCHED;
}

static __always_inline void profile_io_count(struct profile_io_stats *stats, unsigned op,
                                             profile_io_u64 requested, profile_io_s64 ret, int slow)
{
    if (!profile_io_valid_op(op)) return;
    struct profile_io_op_counts *count = &stats->ops[op];
    ++count->matched;
    if (slow) ++count->slow;
    const unsigned bin = profile_io_size_bin(requested);
    if (bin < PROFILE_IO_BINS) ++count->requested_size[bin];
    ++count->results[profile_io_result(ret, requested)];
}

static __always_inline void profile_io_note_interval(struct profile_io_stats *stats,
                                                      profile_io_u64 begin, profile_io_u64 end)
{
    if (!stats->first_begin_ns || begin < stats->first_begin_ns) stats->first_begin_ns = begin;
    if (end > stats->last_end_ns) stats->last_end_ns = end;
}

static __always_inline unsigned profile_io_candidates(profile_io_u32 random, unsigned every,
                                                       profile_io_u64 elapsed, profile_io_u64 tail_ns)
{
    unsigned candidates = 0;
    if (every && !(every & (every - 1)) && !(random & (every - 1))) candidates |= PROFILE_IO_RANDOM;
    if (tail_ns && elapsed >= tail_ns) candidates |= PROFILE_IO_TAIL;
    return candidates;
}

static __always_inline void profile_io_account_sample(struct profile_io_stats *stats,
                                                      unsigned op, unsigned candidates, unsigned admitted,
                                                      unsigned contended, int submitted)
{
    if (!profile_io_valid_op(op)) return;
    struct profile_io_op_counts *counts = &stats->ops[op];
    if (candidates & PROFILE_IO_RANDOM) ++counts->random_candidates;
    if (candidates & PROFILE_IO_TAIL) ++counts->tail_candidates;
    if (admitted) {
        if (submitted) {
            ++stats->samples;
            ++counts->unique_kept;
            if (admitted & PROFILE_IO_RANDOM) ++counts->random_kept;
            if (admitted & PROFILE_IO_TAIL) ++counts->tail_kept;
            if (admitted == (PROFILE_IO_RANDOM | PROFILE_IO_TAIL)) ++stats->dual_retained;
        } else {
            ++stats->ring_dropped;
            if (admitted == (PROFILE_IO_RANDOM | PROFILE_IO_TAIL)) ++stats->dual_ring_dropped;
        }
    }
#ifdef __BPF__
#pragma unroll
#endif
    for (unsigned i = 0; i < 2; ++i) {
        const unsigned reason = 1u << i;
        if (!(candidates & reason)) continue;
        struct profile_io_reason_counts *count = &stats->reasons[i];
        ++count->candidates;
        if (admitted & reason) {
            if (submitted) ++count->retained;
            else ++count->ring_dropped;
        } else if (contended & reason) ++count->quota_contended;
        else ++count->quota_omitted;
    }
}
