// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <memory>

class JobRegistry;
namespace joblens::capture {
class CaptureSessions;
std::shared_ptr<CaptureSessions> registerCaptureRpc(JobRegistry&, bool enabled);
void revokeCapture(const std::shared_ptr<CaptureSessions>&, std::uint64_t job_id);
void stopCaptures(const std::shared_ptr<CaptureSessions>&);
}
