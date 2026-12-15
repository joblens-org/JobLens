// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "collector/profile_session.hpp"

#include <functional>
#include <map>
#include <memory>
#include <string>

struct Job;

namespace joblens::capture {
struct RecordShape {
    std::string schema, kind;
    // Complete an unlabeled payload; reject a conflicting producer label.
    bool apply(nlohmann::json& payload) const;
};

using ProducerFactory = std::function<std::unique_ptr<Producer>(const Job&, uint64_t generation)>;
using ConfigurePreset = ProducerFactory (*)(const nlohmann::json& params, const RecordShape& selected);

enum class LegacyOptions { None, Flat };

// Declare a const instance next to the producer. No probe or node configuration
// is touched during static initialization. The first shape is the default.
class PresetRegistration {
public:
    PresetRegistration(std::string name, std::vector<RecordShape> shapes, ConfigurePreset,
                       LegacyOptions legacy = LegacyOptions::None);
};

struct ConfiguredPreset {
    RecordShape record;
    ProducerFactory create;
};
using Presets = std::map<std::string, ConfiguredPreset>;

bool registeredPreset(const std::string& name);
Presets configuredPresets(const nlohmann::json& point_capture);
} // namespace joblens::capture
