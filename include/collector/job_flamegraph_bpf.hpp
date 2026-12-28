// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "collector/job_flamegraph_profile.hpp"

#include <bpf/libbpf.h>
#include <functional>
#include <memory>

struct Job;
namespace joblens::flamegraph {

// Owns one loaded mode. All methods are called by one collector lane. Map
// errors use libbpf's negative errno convention; constructor errors unwind all
// perf/tracepoint links and map resources.
class KernelCapture {
public:
    KernelCapture(const Options&, uint64_t ns_per_tick, ring_buffer_sample_fn, void* context, bool timed = false);
    ~KernelCapture();
    KernelCapture(const KernelCapture&) = delete;
    KernelCapture& operator=(const KernelCapture&) = delete;

    int publish_job(uint64_t job, const jf_active& binding);
    int remove_job(uint64_t job);
    int publish_member(const jf_member_key&, const jf_member&);
    int remove_member(const jf_member_key&);
    int add_counters(uint64_t cookie);
    int remove_counters(uint64_t cookie);
    int read_counters(uint64_t cookie, jf_losses& out) const;
    int consume();
    bool arm(uint64_t deadline_ns) noexcept;
    void revoke() noexcept;
    bool live() const noexcept;
    bool fork_seen() const noexcept;
    bool quiet() const noexcept;
    bool verified(const Job&) const;
    bool pending() const;
    bool ring_empty() const noexcept;
    bool release_links() noexcept;
    size_t reclaim_pending(const std::function<bool(const jf_sample&)>& admitted);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace joblens::flamegraph
