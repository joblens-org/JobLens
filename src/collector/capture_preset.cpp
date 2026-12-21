// SPDX-License-Identifier: Apache-2.0
#include "collector/capture_preset.hpp"

#include <algorithm>
#include <charconv>
#include <spdlog/spdlog.h>

namespace joblens::capture {
namespace {
using nlohmann::json;
struct Descriptor {
    std::vector<RecordShape> shapes;
    ConfigurePreset configure;
    LegacyOptions legacy;
    bool request_configurable = false;
};

struct DynamicPolicy {
    bool enabled = false;
    uint64_t max_duration_ms = 10000;
    std::vector<std::string> function_blacklist;
    std::vector<std::string> module_blacklist;
};

bool boolValue(const json& value, bool fallback) {
    if (value.is_boolean()) return value.get<bool>();
    if (value.is_string()) {
        const auto text = value.get<std::string>();
        if (text == "true" || text == "1" || text == "yes" || text == "on") return true;
        if (text == "false" || text == "0" || text == "no" || text == "off") return false;
    }
    return fallback;
}

uint64_t uintValue(const json& value, uint64_t fallback) {
    if (value.is_number_unsigned()) return value.get<uint64_t>();
    if (value.is_number_integer() && value.get<int64_t>() >= 0) return value.get<uint64_t>();
    if (value.is_string()) {
        uint64_t parsed = 0;
        const auto text = value.get<std::string>();
        const auto result = std::from_chars(text.data(), text.data() + text.size(), parsed);
        if (result.ec == std::errc{} && result.ptr == text.data() + text.size()) return parsed;
    }
    return fallback;
}

auto& registry() {
    static std::map<std::string, Descriptor> entries;
    return entries;
}

bool wrapped(const json& entry) {
    return entry.contains("params") || entry.contains("enabled") || entry.contains("record");
}

bool enabled(const json& entry) {
    const auto it = entry.find("enabled");
    if (it == entry.end()) return true;
    if ((it->is_boolean() && it->get<bool>()) || (it->is_string() && it->get<std::string>() == "true")) return true;
    if ((it->is_boolean() && !it->get<bool>()) || (it->is_string() && it->get<std::string>() == "false")) return false;
    throw std::invalid_argument("enabled must be true or false");
}

std::optional<std::string> targetName(const json& params) {
    if (!params.is_object()) return std::nullopt;
    const auto mode = params.value("mode", std::string{});
    if (mode == "usdt_pair") {
        const auto begin = params.find("begin");
        const auto end = params.find("end");
        if (begin != params.end() && begin->is_object() && end != params.end() && end->is_object()) {
            return begin->value("name", std::string{}) + ":" + end->value("name", std::string{});
        }
    }
    const auto target = params.find("target");
    if (target == params.end() || !target->is_object()) return std::nullopt;
    if (target->value("kind", std::string{}) == "usdt_pair") {
        const auto begin = target->find("begin");
        const auto end = target->find("end");
        if (begin != target->end() && begin->is_object() && end != target->end() && end->is_object()) {
            return begin->value("name", std::string{}) + ":" + end->value("name", std::string{});
        }
    }
    const auto name = target->find("name");
    if (name != target->end() && name->is_string()) return name->get<std::string>();
    const auto provider = target->find("provider");
    if (provider != target->end() && provider->is_string() && name != target->end() && name->is_string())
        return provider->get<std::string>() + ":" + name->get<std::string>();
    return std::nullopt;
}

std::optional<std::string> targetModule(const json& params) {
    if (!params.is_object()) return std::nullopt;
    const auto target = params.find("target");
    if (target != params.end() && target->is_object()) {
        const auto module = target->find("module");
        if (module != target->end() && module->is_object() && module->contains("basename"))
            return module->value("basename", std::string{});
    }
    const auto module = params.find("module");
    if (module != params.end() && module->is_object() && module->contains("basename"))
        return module->value("basename", std::string{});
    return std::nullopt;
}

std::optional<std::string> validateDynamic(const DynamicPolicy& policy, const json& params,
                                           uint64_t duration_ms) {
    if (!policy.enabled) return std::string("dynamic target requests are disabled");
    if (duration_ms > policy.max_duration_ms)
        return std::string("dynamic target duration exceeds policy limit");
    const auto name = targetName(params);
    const auto module = targetModule(params);
    if (module && std::find(policy.module_blacklist.begin(), policy.module_blacklist.end(), *module) !=
                      policy.module_blacklist.end())
        return std::string("target module is blacklisted");
    if (name) {
        const auto version = name->find('@');
        const auto unversioned = name->substr(0, version == std::string::npos ? name->size() : version);
        if (std::find(policy.function_blacklist.begin(), policy.function_blacklist.end(), *name) !=
                policy.function_blacklist.end() ||
            std::find(policy.function_blacklist.begin(), policy.function_blacklist.end(), unversioned) !=
                policy.function_blacklist.end())
            return std::string("target function is blacklisted");
    }
    return std::nullopt;
}

ConfiguredPreset configure(const Descriptor& descriptor, const json& entry,
                           const DynamicPolicy& policy) {
    const bool envelope = wrapped(entry);
    if (envelope) {
        for (const auto& item : entry.items())
            if (item.key() != "params" && item.key() != "enabled" && item.key() != "record")
                throw std::invalid_argument("unexpected preset field: " + item.key());
    }
    const auto& shapes = descriptor.shapes;
    auto selected = shapes.begin();
    if (entry.contains("record")) {
        const auto& record = entry.at("record");
        selected = std::find_if(shapes.begin(), shapes.end(), [&](const RecordShape& s) {
            return record == json{{"schema", s.schema}, {"kind", s.kind}};
        });
        if (selected == shapes.end()) throw std::invalid_argument("unsupported record schema/kind");
    }
    if (!envelope && !entry.empty() && descriptor.legacy != LegacyOptions::Flat)
        throw std::invalid_argument("preset parameters belong under params");
    const auto params = envelope ? entry.value("params", json::object()) : entry;
    if (!params.is_object()) throw std::invalid_argument("params must be a mapping");
    auto factory = descriptor.configure(params, *selected);
    if (!factory) throw std::invalid_argument("missing producer factory");
    const auto record = *selected;
    const bool request_configurable = descriptor.request_configurable && policy.enabled;
    auto dynamic_configure = [configure = descriptor.configure, record](const json& request_params) {
        auto producer = configure(request_params, record);
        if (!producer) throw std::invalid_argument("missing dynamic producer factory");
        return producer;
    };
    auto validator = [policy](const json& request_params, uint64_t duration_ms) {
        return validateDynamic(policy, request_params, duration_ms);
    };
    return {record, std::move(factory), std::move(dynamic_configure), std::move(validator), request_configurable};
}
} // namespace

bool RecordShape::apply(nlohmann::json& payload) const {
    if (!payload.is_object() || (payload.contains("schema") && payload.at("schema") != schema) ||
        (payload.contains("kind") && payload.at("kind") != kind)) return false;
    payload.emplace("schema", schema);
    payload.emplace("kind", kind);
    return true;
}

PresetRegistration::PresetRegistration(std::string name, std::vector<RecordShape> shapes,
                                       ConfigurePreset configure, LegacyOptions legacy,
                                       bool request_configurable) {
    if (name.empty() || name.size() > 64 || name.front() < 'a' || name.front() > 'z' ||
        name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != std::string::npos ||
        !configure || shapes.empty() || std::any_of(shapes.begin(), shapes.end(),
            [](const auto& shape) { return shape.schema.empty() || shape.kind.empty(); }))
        throw std::logic_error("invalid capture preset registration: " + name);
    if (!registry().emplace(name, Descriptor{std::move(shapes), configure, legacy, request_configurable}).second)
        throw std::logic_error("duplicate capture preset registration: " + name);
}

bool registeredPreset(const std::string& name) { return registry().count(name) != 0; }

Presets configuredPresets(const json& config) {
    Presets result;
    if (!config.is_object()) return result;
    DynamicPolicy dynamic;
    if (const auto policy = config.find("dynamic"); policy != config.end() && policy->is_object()) {
        if (const auto value = policy->find("enabled"); value != policy->end())
            dynamic.enabled = boolValue(*value, false);
        if (const auto value = policy->find("max_duration_ms"); value != policy->end())
            dynamic.max_duration_ms = uintValue(*value, 10000);
        if (const auto items = policy->find("function_blacklist"); items != policy->end() && items->is_array())
            for (const auto& item : *items) if (item.is_string()) dynamic.function_blacklist.push_back(item.get<std::string>());
        if (const auto items = policy->find("module_blacklist"); items != policy->end() && items->is_array())
            for (const auto& item : *items) if (item.is_string()) dynamic.module_blacklist.push_back(item.get<std::string>());
        if (dynamic.max_duration_ms < 100 || dynamic.max_duration_ms > 60000)
            throw std::invalid_argument("point_capture.dynamic.max_duration_ms must be 100..60000");
    }
    auto entries = config.value("presets", json::object());
    if (!entries.is_object()) {
        spdlog::warn("point_capture.presets must be a mapping; no presets enabled");
        return result;
    }
    // Pre-registry nodes had an implicit point preset and flat collector options.
    // An explicit empty map or a map using the new envelope is an exact allowlist.
    const auto oldOptionMap = [](const auto& item) {
        const auto desc = registry().find(item.key());
        return desc != registry().end() && desc->second.legacy == LegacyOptions::Flat &&
               item.value().is_object() && !wrapped(item.value());
    };
    const auto items = entries.items();
    const bool legacy = !config.contains("presets") ||
        (!entries.empty() && std::all_of(items.begin(), items.end(), oldOptionMap));
    if (legacy && !entries.contains("point-getrusage")) entries["point-getrusage"] = json::object();
    for (const auto& [name, entry] : entries.items()) {
        try {
            if (!entry.is_object()) throw std::invalid_argument("entry must be a mapping");
            if (!enabled(entry)) continue;
            const auto it = registry().find(name);
            if (it == registry().end()) throw std::invalid_argument("preset not registered in this Core");
            result.emplace(name, configure(it->second, entry, dynamic));
        } catch (const std::exception& e) {
            spdlog::warn("Profile capture preset '{}': {}; disabled", name, e.what());
        }
    }
    return result;
}
} // namespace joblens::capture
