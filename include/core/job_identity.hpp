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
// Identity foundation for the job registry.
//
// ONE identity type, two parts:
//   * logical identity  - which scheduled job (adapter / namespace / native / step)
//   * execution identity - which local run of it (manager process + pid identities)
//
// The internal storage id (uint64 JobID, 0 reserved) and the external decimal
// handle (format_job_id) are addressing, not identity. A native scheduler
// number, a caller hash or a bare PID is never a complete identity; incomplete
// identities fail explicitly and stay out of committed identity indexes.
#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

// ---------------------------------------------------------------------------
// Scheduler identity — the adapter name (string)
// ---------------------------------------------------------------------------
//
// Normalizes a wire/persisted scheduler name: lowercase, whitespace-stripped.
// Unknown names are NOT errors here (open world); call sites that need a
// registered adapter validate against SchedulerAdapterRegistry.
std::string normalize_adapter_name(const std::string& raw);

// ---------------------------------------------------------------------------
// Job IDs (uint64-safe parse/format)
// ---------------------------------------------------------------------------

// JobID 0 is the system sentinel; no job record may use it.
inline constexpr uint64_t kSystemSentinelJobId = 0;
inline bool is_reserved_job_id(uint64_t id) { return id == kSystemSentinelJobId; }

// Strict decimal parse of a job ID string: digits only, no sign, no
// whitespace, no overflow. New APIs carry job IDs as decimal strings so
// JavaScript consumers keep uint64 precision.
std::optional<uint64_t> parse_job_id_text(const std::string& decimal);
std::string format_job_id(uint64_t id);

// Legacy JSON nodes may carry JobID as a JSON number or as a decimal string.
// Parsing is explicitly uint64: an unsigned integer up to UINT64_MAX or an
// integer in [0, INT64_MAX] is accepted, anything else (negative, fractional,
// oversized, non-decimal text) fails. Callers decide whether absence, an
// invalid value or the reserved sentinel is an error.
enum class LegacyIdStatus { Absent, Invalid, Reserved, Valid };
struct LegacyId {
    LegacyIdStatus status = LegacyIdStatus::Absent;
    uint64_t value = 0;
};
LegacyId parse_job_id(const nlohmann::json& node);

// ---------------------------------------------------------------------------
// Native selector (query side) and process identity (evidence leaf)
// ---------------------------------------------------------------------------

struct NativeSelector {
    std::string adapter;            // adapter registry name; empty = unresolved
    std::string clusterName;  // resolved cluster namespace (never empty)
    // Optional adapter-defined namespace component.
    std::string clusterTag;
    std::string job_native_id;  // original native string, preserved verbatim
    // Adapter-defined execution selector; empty means no step claim. Use
    // scope=instance selectors with a step for step-exact targeting.
    std::string step_id;
};

// A numeric PID alone is insufficient: the same number maps to different
// processes across forks and reboots. Equality uses the full triple.
struct ProcessIdentity {
    pid_t pid = 0;
    uint64_t start_ticks = 0;  // /proc/<pid>/stat field 22
    std::string boot_id;       // /proc/sys/kernel/random/boot_id

    bool complete() const { return pid > 0 && start_ticks > 0 && !boot_id.empty(); }
};
bool operator==(const ProcessIdentity& lhs, const ProcessIdentity& rhs);
bool operator!=(const ProcessIdentity& lhs, const ProcessIdentity& rhs);

// ---------------------------------------------------------------------------
// SchedulerKey — the derived logical identity. ExecutionEvidence — the observed run.
// ---------------------------------------------------------------------------
//
// Which scheduled job this is, derived from the facts by the adapter's native
// id rule. It names the record for deduplication and the identity index, but it
// is never stored: the facts that produced it are the single copy.
struct SchedulerKey {
    std::string adapter;             // adapter registry name (never empty)
    std::string cluster_namespace;   // clusterName plus tag when applicable
    std::string job_native_id;       // original native string, preserved
    std::string canonical_native;    // numeric-normalized form used for keys
    std::string step_id;             // normalized adapter-defined step, or empty

    bool complete() const
    {
        return !adapter.empty() && !cluster_namespace.empty() &&
               !job_native_id.empty() && !canonical_native.empty();
    }
    // Total-order key: equal keys mean the same logical scheduler identity.
    std::string key() const;
    // Durable i: index key (length-prefixed namespace, step-aware).
    std::string index_key() const;
};

bool operator==(const SchedulerKey& lhs, const SchedulerKey& rhs);
bool operator!=(const SchedulerKey& lhs, const SchedulerKey& rhs);

// An opened execution directory, tied to the complete manager identity in
// the same evidence record (including its boot). A path alone is not a token
// for the same cgroup after a stepd or directory has been replaced.
struct ExecutionCgroup {
    std::string root;
    std::uint64_t device = 0;
    std::uint64_t inode = 0;
    std::string manager_path_at_bind;   // also supports a stepd in the shared daemon tree

    bool operator==(const ExecutionCgroup& other) const
    {
        return root == other.root && device == other.device && inode == other.inode;
    }
    bool operator!=(const ExecutionCgroup& other) const { return !(*this == other); }
};

// Which local run produced the facts: the adapter's manager process plus the
// pid identity set. Evidence, not identity — it is rebuilt from a read and
// never the thing that names the job. A bare pid is not evidence: the triple
// defeats PID reuse.
struct ExecutionEvidence {
    ProcessIdentity manager;                 // boot_id + pid + start_ticks
    std::vector<ProcessIdentity> pid_identities;
    bool pid_identities_authoritative = false;
    uint64_t read_order = 0;                 // assigned before the read
    std::optional<ExecutionCgroup> cgroup_scope;
};

// A verified manager or a shared bound member proves continuity. Different
// known managers disprove it, even if the two PID lists overlap.
bool same_execution(const ExecutionEvidence& recorded, const ExecutionEvidence& observed);
bool shares_bound_member(const ExecutionEvidence& recorded, const ExecutionEvidence& observed);

inline bool execution_complete(const ExecutionEvidence& evidence)
{
    return evidence.manager.complete();
}

// ---------------------------------------------------------------------------
// Shared decimal helper for native-id rules
// ---------------------------------------------------------------------------

// Leading zeros are tolerated on native components; the canonical numeric
// value removes them. Nullopt for
// anything that is not pure decimal digits.
std::optional<std::string> strip_leading_zeros(const std::string& decimal);

// ---------------------------------------------------------------------------
// Native-id rules (per-adapter, self-registered)
// ---------------------------------------------------------------------------

// What one adapter's rule derives from a selector: the canonical native form
// used in identity keys, the cluster namespace and the normalized step. The
// rule owns every scheduler-specific detail. Returning nullopt means
// "this selector cannot name a job of mine" —
// an incomplete observation, never a guess.
struct CanonicalParts {
    std::string canonical_native;
    std::string cluster_namespace;
    std::string step_id;   // normalized, or empty
};
using NativeIdRule =
    std::function<std::optional<CanonicalParts>(const NativeSelector&)>;

class NativeIdRuleRegistry {
public:
    static NativeIdRuleRegistry& instance();

    // Registers (or replaces) the rule for one adapter name. Replacement is
    // intentional (last wins), mirroring SchedulerAdapterRegistry.
    void registerRule(const std::string& adapter, NativeIdRule rule);
    // nullptr when no rule exists: callers must treat the selector as
    // unresolvable, never fall back to a generic guess.
    const NativeIdRule* find(const std::string& adapter) const;

private:
    mutable std::mutex mutex_;
    std::map<std::string, NativeIdRule> rules_;
};

// Registers a native-id rule at TU scope. Every adapter — the built-ins
// included — registers its rule alongside the adapter, e.g.
//   REGISTER_NATIVE_ID_RULE("ssh", [](const NativeSelector& s) { ... })
// JOBLENS_GLUE makes __COUNTER__ expand before token pasting: one TU may
// include several adapters' headers (job_registry.hpp includes both
// built-ins), and a literal paste would collide on the second registration.
#define JOBLENS_GLUE_(a, b) a##b
#define JOBLENS_GLUE(a, b) JOBLENS_GLUE_(a, b)
#define REGISTER_NATIVE_ID_RULE(NAME, FN)                                       \
    static bool JOBLENS_GLUE(joblens_native_id_reg_, __COUNTER__) = [] {        \
        NativeIdRuleRegistry::instance().registerRule(NAME, FN);                \
        return true;                                                            \
    }();

// Validates and completes a selector through the adapter's registered rule.
// No rule, an empty adapter name, a missing cluster namespace or an
// unparsable native id yields nullopt: an incomplete observation, never a
// guess. Only the logical part is filled; execution evidence stays default.
std::optional<SchedulerKey> canonicalize(const NativeSelector& selector);

void to_json(nlohmann::json& out, const NativeSelector& selector);
void from_json(const nlohmann::json& in, NativeSelector& selector);

// Serialization round trips preserve the original native string, the
// normalized step and every namespace field. The adapter name is written
// under BOTH "adapter" and the legacy "scheduler_type" key (same lowercase
// name, byte-identical to what to_string(SchedulerType) produced, so old
// readers and persisted rows keep working); deserialization accepts either.
//
// SchedulerKey is derived on demand and never serialized.
