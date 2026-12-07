// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "collector/profile_capture.hpp"
#include "collector/profile_runtime.hpp"

#include <nlohmann/json.hpp>

namespace joblens::flamegraph { struct Options; }

namespace joblens::capture {

// Private to the node capture owner. No writer route, persistent selection,
// or reader owns these probes. One worker reads; arm/revoke and bank flips
// share the execution/stop fence. Release and all substantial reads are off it.
struct Bounds { uint64_t earliest = 0, latest = 0, deadline = 0; };
struct Batch {
    std::vector<nlohmann::json> records;
    uint64_t faults = 0;
    bool finished = false;
    bool tail_complete = false;
    bool report_flushed = false;  // producer without a counter bank published a window
};

// Low bits are the common BpfCapture ABI. Higher bits describe session
// evidence/loss rather than importing different collectors' fault ABIs.
constexpr uint64_t producer_loss = 1ULL << 16;
constexpr uint64_t open_interval = 1ULL << 17;
constexpr uint64_t invalid_observation = 1ULL << 18;

class Producer {
public:
    virtual ~Producer() = default;
    virtual bool arm(uint64_t duration_ns) noexcept = 0;
    virtual Bounds bounds() const noexcept = 0;
    virtual bool valid() const noexcept = 0;
    virtual void revoke() noexcept = 0;
    virtual std::optional<::profile::Window> rotate(bool final, uint64_t cutoff) = 0;
    virtual Batch read(const std::optional<::profile::Window>&, bool final, bool periodic) = 0;
    virtual bool release() noexcept = 0;
    virtual uint64_t issues() const noexcept = 0;
};

class BankProducer : public Producer {
public:
    explicit BankProducer(std::shared_ptr<::profile::BpfCapture> probe) : probe_(std::move(probe)) {}
    bool arm(uint64_t ns) noexcept override { return probe_->armTimed(ns); }
    Bounds bounds() const noexcept override {
        return {probe_->beginEarliest(), probe_->beginLatest(), probe_->deadline()};
    }
    bool valid() const noexcept override { return probe_->valid(); }
    void revoke() noexcept override { probe_->invalidate(); }
    std::optional<::profile::Window> rotate(bool final, uint64_t cutoff) override {
        return final ? probe_->finalWindow(cutoff) : probe_->window();
    }
    bool release() noexcept override { return probe_->detachLinks(); }
    uint64_t issues() const noexcept override { return probe_->issues(); }
protected:
    const std::shared_ptr<::profile::BpfCapture> probe_;
};

std::unique_ptr<Producer> makeSpanProducer(const Job&, uint64_t generation, const ::profile::SpanOptions&);
std::unique_ptr<Producer> makeIoProducer(const Job&, uint64_t generation, const ::profile::FileIOOptions&);
std::unique_ptr<Producer> makeFlameProducer(const Job&, const flamegraph::Options&);
} // namespace joblens::capture
