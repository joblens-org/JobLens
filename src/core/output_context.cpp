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
#include "core/output_context.hpp"

#include <limits>

#include "writer/base_writer.hpp"

namespace {
const std::vector<OutputTarget> kNoTargets{};
}

OutputContext::OutputContext(std::shared_ptr<const OutputRouter> router,
                             std::shared_ptr<const SampleMetadata> sample)
    : router_(std::move(router)), sample_(std::move(sample))
{
}

uint64_t OutputContext::ticket_for(const ResolvedChannel& route) const
{
    if (!route.direct_index || !sample_) return 0;
    if (first_ticket_.first == &route) return first_ticket_.second;
    for (const auto& ticket : more_tickets_)
        if (ticket.first == &route) return ticket.second;
    const auto ticket = route.writers[*route.direct_index]->subscription_ticket(*sample_, route.channel);
    if (!first_ticket_.first) first_ticket_ = {&route, ticket};
    else more_tickets_.emplace_back(&route, ticket);
    return ticket;
}

bool OutputContext::enabled(std::string_view channel) const
{
    const auto* route = router_ ? router_->find(channel) : nullptr;
    if (!route || route->writers.empty()) return false;
    if (!route->direct_index) return true;
    const auto ticket = ticket_for(*route);  // pin even with a persistent destination
    return ticket != 0 || route->writers.size() > 1;
}

const std::vector<OutputTarget>& OutputContext::targets(std::string_view channel) const
{
    const auto* route = router_ ? router_->find(channel) : nullptr;
    return route ? route->targets : kNoTargets;
}

const OutputTarget* OutputContext::direct_target(std::string_view channel) const
{
    const auto* route = router_ ? router_->find(channel) : nullptr;
    return route && route->direct_index ? &route->targets[*route->direct_index] : nullptr;
}

uint64_t OutputContext::stream_ticket(std::string_view channel) const
{
    const auto* route = router_ ? router_->find(channel) : nullptr;
    return route ? ticket_for(*route) : 0;
}

EmitReport OutputContext::emit(std::string_view channel, OutputPayload payload,
                               std::optional<ObservationWindow> observed)
{
    const bool began = begin_write(channel);
    EmitReport report = emit_internal(channel, std::nullopt, std::move(payload), observed);
    end_write(channel, report, began);
    return report;
}

EmitReport OutputContext::emit_to(std::string_view channel,
                                  std::string_view writer_name,
                                  OutputPayload payload,
                                  std::optional<ObservationWindow> observed)
{
    const bool began = begin_write(channel);
    EmitReport report = emit_internal(channel, writer_name, std::move(payload), observed);
    end_write(channel, report, began);
    return report;
}

void OutputContext::set_write_observer(WriteBegin begin, WriteEnd end)
{
    write_begin_ = std::move(begin);
    write_end_ = std::move(end);
}

bool OutputContext::begin_write(std::string_view channel)
{
    if (!write_begin_) return false;
    write_begin_(channel);
    return true;
}

void OutputContext::end_write(std::string_view channel, const EmitReport& report, bool began)
{
    if (!began || !write_end_) return;
    bool failed = report.code == EmitCode::Invalid;
    for (const auto& acceptance : report.writers) {
        if (enqueue_failed(acceptance.code)) failed = true;
    }
    try {
        write_end_(channel, failed);
    } catch (...) {
    }
}

EmitReport OutputContext::emit_internal(std::string_view channel,
                                        std::optional<std::string_view> writer_name,
                                        OutputPayload payload,
                                        std::optional<ObservationWindow> observed)
{
    const auto* route = router_ ? router_->find(channel) : nullptr;
    if (!route) {
        record_error("unknown output channel '" + std::string(channel) + "'");
        return {EmitCode::Invalid, {}};
    }
    if (!writer_name) {
        if (route->writers.empty()) return {EmitCode::Disabled, {}};
        return submit(*route, 0, route->writers.size(), std::move(payload), observed);
    }
    for (std::size_t i = 0; i < route->targets.size(); ++i) {
        if (route->targets[i].writer_name == *writer_name)
            return submit(*route, i, i + 1, std::move(payload), observed);
    }
    record_error("writer '" + std::string(*writer_name) + "' is not bound to channel '" +
                 std::string(channel) + "'");
    return {EmitCode::Invalid, {}};
}

EmitReport OutputContext::submit(const ResolvedChannel& route, size_t first, size_t last,
                                 OutputPayload payload, std::optional<ObservationWindow> observed)
{
    const auto& channel = route.channel.name;
    EmitReport report;
    if (!sample_) {
        record_error("missing sample metadata");
        return {EmitCode::Invalid, {}};
    }
    if (kind_of(payload) != route.channel.kind) {
        record_error("payload kind " + std::string(to_string(kind_of(payload))) +
                     " does not match channel '" + std::string(channel) + "' kind " +
                     to_string(route.channel.kind));
        return {EmitCode::Invalid, {}};
    }
    // Only one optional destination per channel. Do not construct or measure
    // a record when no selected destination can use it.
    const auto ticket = ticket_for(route);
    const bool optional_only = last == first + 1 && route.direct_index == first;
    if (optional_only && !ticket)
        return {EmitCode::Disabled, {{route.targets[first].writer_name, EnqueueCode::NotSubscribed, {}}}};
    if (next_sequence_ == std::numeric_limits<uint64_t>::max()) {
        record_error("record sequence counter exhausted on channel '" + std::string(channel) + "'");
        return {EmitCode::Invalid, {}};
    }

    const uint64_t sequence = next_sequence_++;
    auto record = std::make_shared<OutputRecord>();
    record->sample = sample_;
    record->channel = std::string(channel);
    record->sequence = sequence;
    record->record_id = sample_->sample_id + ":" + std::to_string(sequence);
    record->payload = std::move(payload);
    record->observed = observed;
    if (!optional_only) record->accounted_bytes = estimate_output_bytes(record->payload);
    OutputRecordPtr owned = record;

    report.code = EmitCode::Submitted;
    report.writers.reserve(last - first);
    bool submitted = false;
    for (std::size_t i = first; i < last; ++i) {
        const bool direct = route.direct_index == i;
        WriterAcceptance acceptance;
        acceptance.writer_name = route.targets[i].writer_name;
        try {
            acceptance.code = direct && !ticket ? EnqueueCode::NotSubscribed
                                                : route.writers[i]->try_enqueue(owned, direct ? ticket : 0);
        } catch (const std::exception& e) {
            acceptance.code = direct ? EnqueueCode::StreamDropped : EnqueueCode::Failed;
            acceptance.error = e.what();
        } catch (...) {
            acceptance.code = direct ? EnqueueCode::StreamDropped : EnqueueCode::Failed;
            acceptance.error = "unknown exception";
        }
        if (enqueue_failed(acceptance.code)) {
            if (acceptance.error.empty()) acceptance.error = to_string(acceptance.code);
            record_error("writer '" + acceptance.writer_name + "' on channel '" +
                         std::string(channel) + "' rejected record: " + acceptance.error);
        }
        submitted |= !direct || acceptance.code == EnqueueCode::Accepted;
        report.writers.push_back(std::move(acceptance));
    }
    if (submitted) ++submitted_;
    else report.code = EmitCode::Disabled;
    return report;
}

void OutputContext::record_error(std::string message)
{
    if (errors_.size() < 32) errors_.push_back(std::move(message));
}

std::string OutputContext::error_summary() const
{
    std::string summary;
    for (const auto& error : errors_) {
        if (!summary.empty()) summary += "; ";
        summary += error;
    }
    return summary;
}
