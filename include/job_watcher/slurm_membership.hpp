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

#include "core/job_discovery.hpp"

namespace SlurmJob {

struct CgroupJobStep {
    std::uint64_t job_id;
    std::uint32_t step;
    std::string root;  // end of the job_N/step_* prefix, not a leaf
};

struct ProcessCgroup {
    std::string path;
    std::optional<CgroupJobStep> step;
};

// nullopt is an unreadable/invalid proc entry. A readable unscoped entry has
// no step (including hosts without a unified hierarchy).
std::optional<ProcessCgroup> process_cgroup(const DiscoveryEnvironment& env, pid_t pid);
std::optional<CgroupJobStep> cgroup_step(const DiscoveryEnvironment& env, const std::string& path);

struct StepAnchor {
    ProcessIdentity child;
    std::string path;
};

// The first binding needs a live stepd in the scope, or a positively verified
// direct child if the stepd is in the shared daemon tree. A retired manager
// can never bind a new directory at a remembered path.
std::optional<ExecutionCgroup> bind_step(const DiscoveryEnvironment& env,
    const CgroupJobStep& step, const ProcessIdentity& manager, const StepAnchor& anchor = {});

struct StepMembership {
    enum class Coverage { Unknown, Partial, Complete };
    Coverage coverage = Coverage::Unknown;
    std::vector<ProcessIdentity> members;
    std::optional<ExecutionCgroup> scope;  // the original binding survived revalidation
    bool reconciled = false;  // all previous members were considered, even in a partial walk
    bool populated = false;  // positive populated=1 from the bound step, not inferred from members
    std::string empty_scope_source;  // positive retirement evidence, even if the step itself is gone
    bool inconclusive_member = false;
    std::string note;
};

StepMembership read_step(const DiscoveryEnvironment& env, const ExecutionCgroup& binding,
    const ProcessIdentity& manager, bool manager_dead, const std::vector<ProcessIdentity>& previous = {},
    const StepAnchor& anchor = {});

// A different leaf of this bound step may be useful for exact-id BPF
// attribution. This is not the path to use for recursive membership/retirement.
std::optional<std::uint64_t> step_leaf_inode(const DiscoveryEnvironment& env,
    const ExecutionCgroup& binding, const std::string& path);

// Only on unscoped hosts: partially observed descendants, with live parent
// edges rechecked, never a fallback from a failed step cgroup read.
std::vector<ProcessIdentity> unscoped_descendants(const DiscoveryEnvironment& env,
    const ProcessIdentity& manager, const std::vector<pid_t>& child_hints = {});

} // namespace SlurmJob
