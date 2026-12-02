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
#include "core/job_identity.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdio>
#include <limits>

namespace {

bool is_decimal(const std::string& text)
{
    if (text.empty()) return false;
    return std::all_of(text.begin(), text.end(),
                       [](unsigned char c) { return std::isdigit(c) != 0; });
}

} // namespace

// ---------------------------------------------------------------------------
// Scheduler identity (adapter name) and native-id rules
// ---------------------------------------------------------------------------

std::string normalize_adapter_name(const std::string& raw)
{
    std::string normalized;
    normalized.reserve(raw.size());
    for (const char c : raw) {
        if (c == ' ' || c == '\t' || c == '\n' || c == '\r') continue;
        normalized.push_back(static_cast<char>(
            std::tolower(static_cast<unsigned char>(c))));
    }
    return normalized;
}

NativeIdRuleRegistry& NativeIdRuleRegistry::instance()
{
    static NativeIdRuleRegistry registry;
    return registry;
}

void NativeIdRuleRegistry::registerRule(const std::string& adapter, NativeIdRule rule)
{
    std::lock_guard<std::mutex> lock(mutex_);
    rules_[adapter] = std::move(rule);
}

const NativeIdRule* NativeIdRuleRegistry::find(const std::string& adapter) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = rules_.find(adapter);
    return it == rules_.end() ? nullptr : &it->second;
}

// Leading zeros are tolerated on native components; the canonical numeric
// value removes them.
std::optional<std::string> strip_leading_zeros(const std::string& decimal)
{
    if (!is_decimal(decimal)) return std::nullopt;
    const auto first_non_zero = decimal.find_first_not_of('0');
    if (first_non_zero == std::string::npos) return std::string{"0"};
    return decimal.substr(first_non_zero);
}

// ---------------------------------------------------------------------------
// Job IDs
// ---------------------------------------------------------------------------

std::optional<uint64_t> parse_job_id_text(const std::string& decimal)
{
    if (decimal.empty() || decimal.size() > 20) return std::nullopt;
    if (!is_decimal(decimal)) return std::nullopt;
    uint64_t value = 0;
    const auto* begin = decimal.data();
    const auto* end = decimal.data() + decimal.size();
    const auto result = std::from_chars(begin, end, value, 10);
    if (result.ec != std::errc() || result.ptr != end) return std::nullopt;
    return value;
}

std::string format_job_id(uint64_t id)
{
    return std::to_string(id);
}

LegacyId parse_job_id(const nlohmann::json& node)
{
    LegacyId parsed;
    if (node.is_null()) {
        parsed.status = LegacyIdStatus::Absent;
        return parsed;
    }
    uint64_t value = 0;
    if (node.is_number_unsigned()) {
        value = node.get<uint64_t>();
    } else if (node.is_number_integer()) {
        const auto signed_value = node.get<int64_t>();
        if (signed_value < 0) {
            parsed.status = LegacyIdStatus::Invalid;
            return parsed;
        }
        value = static_cast<uint64_t>(signed_value);
    } else if (node.is_string()) {
        const auto decimal = parse_job_id_text(node.get<std::string>());
        if (!decimal) {
            parsed.status = LegacyIdStatus::Invalid;
            return parsed;
        }
        value = *decimal;
    } else {
        // Floats, booleans, containers: never silently coerced.
        parsed.status = LegacyIdStatus::Invalid;
        return parsed;
    }
    parsed.value = value;
    parsed.status = is_reserved_job_id(value) ? LegacyIdStatus::Reserved
                                                   : LegacyIdStatus::Valid;
    return parsed;
}

// ---------------------------------------------------------------------------
// Canonical identity
// ---------------------------------------------------------------------------

std::string SchedulerKey::key() const
{
    std::string joined;
    joined.reserve(adapter.size() + cluster_namespace.size() +
                   canonical_native.size() + step_id.size() + 8);
    joined += adapter;
    joined += '|';
    joined += cluster_namespace;
    joined += '|';
    joined += canonical_native;
    if (!step_id.empty()) {
        joined += '|';
        joined += step_id;
    }
    return joined;
}

std::string SchedulerKey::index_key() const
{
    std::string key;
    key.reserve(cluster_namespace.size() + canonical_native.size() + 32);
    key += adapter;
    key += '|';
    key += std::to_string(cluster_namespace.size());
    key += ':';
    key += cluster_namespace;
    key += '|';
    key += canonical_native;
    key += '|';
    key += step_id;
    return key;
}

bool operator==(const SchedulerKey& lhs, const SchedulerKey& rhs)
{
    return lhs.adapter == rhs.adapter &&
           lhs.cluster_namespace == rhs.cluster_namespace &&
           lhs.canonical_native == rhs.canonical_native &&
           lhs.step_id == rhs.step_id;
}

bool operator!=(const SchedulerKey& lhs, const SchedulerKey& rhs) { return !(lhs == rhs); }

std::optional<SchedulerKey> canonicalize(const NativeSelector& selector)
{
    if (selector.adapter.empty()) return std::nullopt;
    if (selector.clusterName.empty()) return std::nullopt;
    if (selector.job_native_id.empty()) return std::nullopt;

    // Everything scheduler-specific lives in the adapter's registered rule;
    // no rule means this layer cannot name the job — explicitly incomplete.
    const NativeIdRule* rule = NativeIdRuleRegistry::instance().find(selector.adapter);
    if (rule == nullptr || !*rule) return std::nullopt;
    const auto parts = (*rule)(selector);
    if (!parts) return std::nullopt;

    SchedulerKey identity;
    identity.adapter = selector.adapter;
    identity.job_native_id = selector.job_native_id; // preserved verbatim
    identity.cluster_namespace = parts->cluster_namespace;
    identity.canonical_native = parts->canonical_native;
    identity.step_id = parts->step_id;
    return identity;
}

// ---------------------------------------------------------------------------
// Process identity
// ---------------------------------------------------------------------------

bool operator==(const ProcessIdentity& lhs, const ProcessIdentity& rhs)
{
    return lhs.pid == rhs.pid && lhs.start_ticks == rhs.start_ticks &&
           lhs.boot_id == rhs.boot_id;
}

bool operator!=(const ProcessIdentity& lhs, const ProcessIdentity& rhs)
{
    return !(lhs == rhs);
}

bool same_execution(const ExecutionEvidence& recorded, const ExecutionEvidence& observed)
{
    if (recorded.manager.complete() && observed.manager.complete())
        return recorded.manager == observed.manager;
    return shares_bound_member(recorded, observed);
}

bool shares_bound_member(const ExecutionEvidence& recorded, const ExecutionEvidence& observed)
{
    for (const auto& member : observed.pid_identities) {
        if (member.complete() &&
            std::find(recorded.pid_identities.begin(), recorded.pid_identities.end(), member) !=
                recorded.pid_identities.end()) return true;
    }
    return false;
}

// ---------------------------------------------------------------------------
// Serialization
// ---------------------------------------------------------------------------

void to_json(nlohmann::json& out, const NativeSelector& selector)
{
    out = nlohmann::json::object();
    // Both keys, same lowercase name: new readers prefer "adapter", the
    // legacy key keeps old binaries and rollback scenarios reading new rows.
    out["adapter"] = selector.adapter;
    out["scheduler_type"] = selector.adapter;
    out["clusterName"] = selector.clusterName;
    out["clusterTag"] = selector.clusterTag;
    out["JobNativeID"] = selector.job_native_id;
    out["step_id"] = selector.step_id;
}

void from_json(const nlohmann::json& in, NativeSelector& selector)
{
    std::string name;
    if (in.contains("adapter") && in.at("adapter").is_string())
        name = in.at("adapter").get<std::string>();
    else
        name = in.at("scheduler_type").get<std::string>();
    selector.adapter = normalize_adapter_name(name);
    selector.clusterName = in.at("clusterName").get<std::string>();
    selector.clusterTag = in.value("clusterTag", "");
    selector.job_native_id = in.at("JobNativeID").get<std::string>();
    selector.step_id = in.value("step_id", "");
}
