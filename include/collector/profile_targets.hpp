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

#include "collector/profile_capture.hpp"
#include "core/job_identity.hpp"

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

struct bpf_link;
struct bpf_program;

namespace profile {

enum class TargetStatus { NotFound, Ambiguous, Unsupported, StaleMember, Failed };

class TargetError : public std::runtime_error {
public:
    TargetError(TargetStatus status, const std::string& message);
    TargetStatus status() const noexcept { return status_; }

private:
    TargetStatus status_;
};

struct TargetFileIdentity {
    uint64_t device;
    uint64_t inode;
    std::string build_id;  // Lowercase GNU build ID, empty if not present.
};

struct UsdtSite {
    uint64_t file_offset;
    uint64_t ref_counter_offset;  // Zero means the site has no semaphore.
};

class ResolvedTarget {
public:
    ~ResolvedTarget();
    ResolvedTarget(ResolvedTarget&&) noexcept;
    ResolvedTarget& operator=(ResolvedTarget&&) noexcept;
    ResolvedTarget(const ResolvedTarget&) = delete;
    ResolvedTarget& operator=(const ResolvedTarget&) = delete;

    // Borrowed; do not close. A moved-from target has fd() == -1.
    int fd() const noexcept;
    const std::string& procfdPath() const;
    const ProcessIdentity& member() const;
    const TargetFileIdentity& identity() const;
    uint64_t fileOffset() const;  // Valid only for a function.
    const std::vector<UsdtSite>& sites() const;  // Empty for a function.

private:
    struct State;
    explicit ResolvedTarget(std::unique_ptr<State> state) noexcept;
    const State& state() const;
    std::unique_ptr<State> state_;

    friend ResolvedTarget resolveFunction(const ProcessIdentity&, const FunctionTarget&);
    friend ResolvedTarget resolveUsdt(const ProcessIdentity&, const UsdtTarget&);
    friend void verifyTarget(const ResolvedTarget&);
    friend bpf_link* attachFunction(const bpf_program*, const ResolvedTarget&, bool, uint64_t);
    friend bpf_link* attachUsdt(const bpf_program*, const ResolvedTarget&, uint64_t);
};

// Resolution performs no BPF operations. Each target is bound to one verified TGID.
[[nodiscard]] ResolvedTarget resolveFunction(const ProcessIdentity&, const FunctionTarget&);
[[nodiscard]] ResolvedTarget resolveUsdt(const ProcessIdentity&, const UsdtTarget&);
// Throws on detectable member, executable, or site-mapping changes. This is a
// snapshot check, not an exec/exit subscription or a substitute for the BPF gate.
void verifyTarget(const ResolvedTarget&);

// Returns an owning, non-null link (destroy with bpf_link__destroy) or throws
// TargetError. Keep the target for subsequent coverage checks. Attach helpers
// verify before and after attaching, but the caller owns binding publication.
[[nodiscard]] bpf_link* attachFunction(const bpf_program*, const ResolvedTarget&,
                                       bool retprobe = false, uint64_t cookie = 0);
[[nodiscard]] bpf_link* attachUsdt(const bpf_program*, const ResolvedTarget&, uint64_t cookie = 0);

} // namespace profile
