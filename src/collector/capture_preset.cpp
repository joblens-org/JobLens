// SPDX-License-Identifier: Apache-2.0
#include "collector/capture_preset.hpp"

#include <algorithm>
#include <spdlog/spdlog.h>

namespace joblens::capture {
namespace {
using nlohmann::json;
struct Descriptor {
    std::vector<RecordShape> shapes;
    ConfigurePreset configure;
    LegacyOptions legacy;
};

auto& registry() {
    static std::map<std::string, Descriptor> entries;
    return entries;
}

bool wrapped(const json& entry) {
    return entry.contains("params") || entry.contains("enabled") || entry.contains("record");
}

bool enabled(const json& entry) {
    const auto it = entry.find("enabled");
    if (it == entry.end() || *it == true || *it == "true") return true;
    if (*it == false || *it == "false") return false;
    throw std::invalid_argument("enabled must be true or false");
}

ConfiguredPreset configure(const Descriptor& descriptor, const json& entry) {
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
    return {*selected, std::move(factory)};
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
                                       ConfigurePreset configure, LegacyOptions legacy) {
    if (name.empty() || name.size() > 64 || name.front() < 'a' || name.front() > 'z' ||
        name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != std::string::npos ||
        !configure || shapes.empty() || std::any_of(shapes.begin(), shapes.end(),
            [](const auto& shape) { return shape.schema.empty() || shape.kind.empty(); }))
        throw std::logic_error("invalid capture preset registration: " + name);
    if (!registry().emplace(name, Descriptor{std::move(shapes), configure, legacy}).second)
        throw std::logic_error("duplicate capture preset registration: " + name);
}

bool registeredPreset(const std::string& name) { return registry().count(name) != 0; }

Presets configuredPresets(const json& config) {
    Presets result;
    if (!config.is_object()) return result;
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
            result.emplace(name, configure(it->second, entry));
        } catch (const std::exception& e) {
            spdlog::warn("Profile capture preset '{}': {}; disabled", name, e.what());
        }
    }
    return result;
}
} // namespace joblens::capture
