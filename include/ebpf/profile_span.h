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

#ifdef __cplusplus
#include "ebpf/bpf_types.h"
#endif

#define PROFILE_SPAN_BUCKETS 65
#define PROFILE_SPAN_TAIL_LIMIT 32
#define PROFILE_SPAN_PENDING_LIMIT 512
#define PROFILE_SPAN_BANKS 2

#define PROFILE_SPAN_COUNT_OVERFLOW (1ULL << 0)
#define PROFILE_SPAN_SUM_OVERFLOW (1ULL << 1)

#define PROFILE_SPAN_FAULT_PENDING_FULL (1ULL << 0)
#define PROFILE_SPAN_FAULT_THREAD_IDENTITY (1ULL << 1)
#define PROFILE_SPAN_FAULT_BANK_CLAIM (1ULL << 2)
#define PROFILE_SPAN_FAULT_PENDING_MAP (1ULL << 3)
#define PROFILE_SPAN_FAULT_MEMBER_LOST (1ULL << 4)
#define PROFILE_SPAN_FAULT_UNSUPPORTED_ABI (1ULL << 5)

/* Each object (and its private maps) covers exactly one generation and one
 * logical target; those two parts of the key are implicit in map ownership. */
struct profile_span_thread {
    u64 birth_ns;
    u32 tid;
    u32 reserved;
};

enum profile_span_mode {
    PROFILE_SPAN_DISABLED,
    PROFILE_SPAN_FUNCTION_X86_64,
    PROFILE_SPAN_USDT,
};

struct profile_span_options {
    u64 tail_ns; /* 0: disabled; otherwise inclusive elapsed threshold */
    u32 mode;
    u32 reserved;
};

enum profile_span_phase {
    PROFILE_SPAN_EMPTY,
    PROFILE_SPAN_PENDING,
    PROFILE_SPAN_QUARANTINED,
};

struct profile_span_pending {
    u64 begin_ns;
    u64 entry_sp;
    u32 member_slot;
    u32 phase;
};

struct profile_span_stats {
    u64 begins;
    u64 ends;
    u64 completed;
    u64 sum_ns;
    u64 min_ns;
    u64 max_ns;
    u64 first_begin_ns;
    u64 last_end_ns;
    u64 orphan_end;
    u64 overlap;
    u64 mismatch;
    u64 ignored;
    u64 censored;
    u64 pending_full;
    u64 tail_qualified;
    u64 overflow;
    u64 hist[PROFILE_SPAN_BUCKETS];
};

struct profile_span_sample {
    u64 birth_ns;
    u64 begin_ns;
    u64 end_ns;
    u32 tid;
    u32 member_slot;
};

struct profile_span_tail_bank {
    u64 used;
    struct profile_span_sample samples[PROFILE_SPAN_TAIL_LIMIT];
};

enum profile_span_event { PROFILE_SPAN_BEGIN, PROFILE_SPAN_END, PROFILE_SPAN_RETIRE };
enum profile_span_result {
    PROFILE_SPAN_IGNORED,
    PROFILE_SPAN_STARTED,
    PROFILE_SPAN_COMPLETED,
    PROFILE_SPAN_ORPHAN,
    PROFILE_SPAN_OVERLAP,
    PROFILE_SPAN_MISMATCH,
    PROFILE_SPAN_CENSORED,
    PROFILE_SPAN_ERASED,
    PROFILE_SPAN_MAP_FULL,
};

#define PROFILE_SPAN_INLINE static __inline __attribute__((always_inline))

/* Called only for an eligible thread, under a bank claim. Clearing a slot's
 * phase does not erase its value: the caller must delete that map row and, on
 * COMPLETED, account its copied begin timestamp. No path unquarantines a live
 * thread. Neither epoch rotations nor orphan returns touch another key. */
PROFILE_SPAN_INLINE enum profile_span_result profile_span_step(
    struct profile_span_pending *p, enum profile_span_event event, u32 mode,
    u32 member_slot, u64 now, u64 sp)
{
    if (event == PROFILE_SPAN_RETIRE) {
        enum profile_span_result r = p->phase == PROFILE_SPAN_PENDING ? PROFILE_SPAN_CENSORED :
                                     p->phase == PROFILE_SPAN_QUARANTINED ? PROFILE_SPAN_ERASED :
                                     PROFILE_SPAN_IGNORED;
        p->phase = PROFILE_SPAN_EMPTY;
        return r;
    }
    if (mode != PROFILE_SPAN_FUNCTION_X86_64 && mode != PROFILE_SPAN_USDT)
        return PROFILE_SPAN_IGNORED;
    if (p->phase == PROFILE_SPAN_QUARANTINED)
        return PROFILE_SPAN_IGNORED;

    if (event == PROFILE_SPAN_BEGIN) {
        if (p->phase != PROFILE_SPAN_EMPTY) {
            p->phase = PROFILE_SPAN_QUARANTINED;
            return PROFILE_SPAN_OVERLAP;
        }
        if (mode == PROFILE_SPAN_FUNCTION_X86_64 && (!sp || sp > (~(u64)0) - 8)) {
            p->phase = PROFILE_SPAN_QUARANTINED;
            return PROFILE_SPAN_MISMATCH;
        }
        p->begin_ns = now;
        p->entry_sp = mode == PROFILE_SPAN_FUNCTION_X86_64 ? sp : 0;
        p->member_slot = member_slot;
        p->phase = PROFILE_SPAN_PENDING;
        return PROFILE_SPAN_STARTED;
    }

    if (event != PROFILE_SPAN_END)
        return PROFILE_SPAN_IGNORED;
    if (p->phase == PROFILE_SPAN_EMPTY)
        return PROFILE_SPAN_ORPHAN;
    if (p->phase != PROFILE_SPAN_PENDING || p->member_slot != member_slot || now < p->begin_ns ||
        (mode == PROFILE_SPAN_FUNCTION_X86_64 &&
         (!p->entry_sp || p->entry_sp > (~(u64)0) - 8 || sp != p->entry_sp + 8))) {
        p->phase = PROFILE_SPAN_QUARANTINED;
        return PROFILE_SPAN_MISMATCH;
    }
    p->phase = PROFILE_SPAN_EMPTY;
    return PROFILE_SPAN_COMPLETED;
}

PROFILE_SPAN_INLINE void profile_span_add(u64 *dst, u64 value, u64 *overflow, u64 flag)
{
    if (value > (~(u64)0) - *dst) {
        *dst = ~(u64)0;
        *overflow |= flag;
    } else {
        *dst += value;
    }
}

PROFILE_SPAN_INLINE u32 profile_span_bucket(u64 ns)
{
    if (!ns) return 0;
    u32 bin = 1;
    if (ns >> 32) { ns >>= 32; bin += 32; }
    if (ns >> 16) { ns >>= 16; bin += 16; }
    if (ns >> 8) { ns >>= 8; bin += 8; }
    if (ns >> 4) { ns >>= 4; bin += 4; }
    if (ns >> 2) { ns >>= 2; bin += 2; }
    if (ns >> 1) { bin += 1; }
    return bin;
}

/* Returns true when this completion qualifies for the optional tail slots.
 * Tails are independent of the histogram and never reduce its denominator. */
PROFILE_SPAN_INLINE int profile_span_account(struct profile_span_stats *s,
    enum profile_span_event event, enum profile_span_result result,
    const struct profile_span_pending *p, u64 now, u64 tail_ns)
{
#define PROFILE_SPAN_INC(field) profile_span_add(&(s->field), 1, &s->overflow, PROFILE_SPAN_COUNT_OVERFLOW)
    if (event == PROFILE_SPAN_BEGIN) PROFILE_SPAN_INC(begins);
    if (event == PROFILE_SPAN_END) PROFILE_SPAN_INC(ends);
    switch (result) {
    case PROFILE_SPAN_COMPLETED: {
        u64 elapsed = now - p->begin_ns; /* validated by profile_span_step */
        if (!s->completed || elapsed < s->min_ns) s->min_ns = elapsed;
        if (!s->completed || elapsed > s->max_ns) s->max_ns = elapsed;
        if (!s->completed || p->begin_ns < s->first_begin_ns) s->first_begin_ns = p->begin_ns;
        if (!s->completed || now > s->last_end_ns) s->last_end_ns = now;
        PROFILE_SPAN_INC(completed);
        profile_span_add(&s->sum_ns, elapsed, &s->overflow, PROFILE_SPAN_SUM_OVERFLOW);
        u32 bucket = profile_span_bucket(elapsed);
        if (bucket < PROFILE_SPAN_BUCKETS) PROFILE_SPAN_INC(hist[bucket]); /* BPF bound */
        if (tail_ns && elapsed >= tail_ns) {
            PROFILE_SPAN_INC(tail_qualified);
            return 1;
        }
        break;
    }
    case PROFILE_SPAN_ORPHAN: PROFILE_SPAN_INC(orphan_end); break;
    case PROFILE_SPAN_OVERLAP: PROFILE_SPAN_INC(overlap); break;
    case PROFILE_SPAN_MISMATCH: PROFILE_SPAN_INC(mismatch); break;
    case PROFILE_SPAN_CENSORED: PROFILE_SPAN_INC(censored); break;
    case PROFILE_SPAN_MAP_FULL: PROFILE_SPAN_INC(pending_full); break;
    case PROFILE_SPAN_IGNORED:
        if (event != PROFILE_SPAN_RETIRE) PROFILE_SPAN_INC(ignored);
        break;
    case PROFILE_SPAN_STARTED:
    case PROFILE_SPAN_ERASED:
        break;
    }
#undef PROFILE_SPAN_INC
    return 0;
}

/* A writer owns the bank claim until its reserved sample is fully populated.
 * Readers may copy/reset only after all claimants have left this bank. The
 * cursor cannot move backwards while active, so up to 32 retries suffice. */
PROFILE_SPAN_INLINE void profile_span_keep_tail(struct profile_span_tail_bank *tails,
                                               const struct profile_span_sample *sample)
{
#ifdef __BPF__
#pragma clang loop unroll(disable)
#endif
    for (int attempt = 0; attempt < PROFILE_SPAN_TAIL_LIMIT; ++attempt) {
        u64 index = __sync_fetch_and_add(&tails->used, 0);
        if (index >= PROFILE_SPAN_TAIL_LIMIT)
            return;
        if (__sync_val_compare_and_swap(&tails->used, index, index + 1) == index) {
            tails->samples[index] = *sample;
            return;
        }
    }
}

#undef PROFILE_SPAN_INLINE
