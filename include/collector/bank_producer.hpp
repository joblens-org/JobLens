// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "collector/profile_runtime.hpp"
#include "collector/profile_session.hpp"

#include <utility>

namespace joblens::capture {
class BankProducer : public Producer, public WindowRotation {
public:
    explicit BankProducer(std::shared_ptr<::profile::BpfCapture> probe) : probe_(std::move(probe)) {
        probe_->watchForks();
    }
    bool arm(uint64_t ns) noexcept override { return probe_->armTimed(ns); }
    Bounds bounds() const noexcept override {
        return {probe_->beginEarliest(), probe_->beginLatest(), probe_->deadline()};
    }
    bool valid() const noexcept override { return probe_->valid(); }
    void revoke() noexcept override { probe_->invalidate(); }
    void rotate(bool final, uint64_t cutoff) final {
        window_ = final ? probe_->finalWindow(cutoff) : probe_->window();
    }
    Batch drain(bool final, bool) final {
        auto window = std::exchange(window_, std::nullopt);
        auto batch = readWindow(window, final);
        batch.report_flushed = window.has_value();
        return batch;
    }
    bool release() noexcept override { return probe_->detachLinks(); }
    uint64_t issues() const noexcept override { return probe_->issues(); }
protected:
    virtual Batch readWindow(const std::optional<::profile::Window>&, bool final) = 0;
    const std::shared_ptr<::profile::BpfCapture> probe_;
private:
    std::optional<::profile::Window> window_;
};
} // namespace joblens::capture
