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
#include "core/rpc/streams_rpc.hpp"

#include "common/local_rpc.hpp"
#include "core/rpc/rpc_common.hpp"
#include "writer/stream_writer.hpp"

namespace joblens::rpc {
namespace {
using namespace joblens::profile;

json reply(Error error) {
    if (error == Error::None) return {{"status", "ok"}};
    return error_payload(to_string(error), to_string(error));
}

const std::string* text(const json& args, const char* key) {
    const auto it = args.find(key);
    if (it == args.end() || !it->is_string()) return nullptr;
    const auto& value = it->get_ref<const std::string&>();
    if (value.empty() || value.size() > 512 || value.find('\0') != std::string::npos) return nullptr;
    return &value;
}

ExecutionGuard guard(JobRegistry& registry) {
    return [&registry](const Source& source, const Publish& publish) {
        return registry.withProfileExecution(source, publish);
    };
}

} // namespace

void registerStreamsRpc(JobRegistry& registry) {
    using Access = RPCServer::Access;
    auto& server = RPCServer::instance();
    server.register_method("streams/open", [&registry](const json& args) -> json {
        if (!args.is_object() || args.size() != 4) return reply(Error::InvalidRequest);
        const auto* job = text(args, "JobID");
        const auto* execution = text(args, "execution_id");
        const auto* collector = text(args, "collector_name");
        const auto* format = text(args, "format");
        const auto id = job ? parse_job_id_text(*job) : std::nullopt;
        if (!id || is_reserved_job_id(*id) || !execution || !collector || !format ||
            (*format != "ndjson" && *format != "framed")) return reply(Error::InvalidRequest);
        const bool binary = *format == "framed";
        Source source{*id, *execution, *collector};
        auto verify = guard(registry);
        const auto result = verify(source, [] { return Error::None; });
        if (result != Error::None) return reply(result);
        auto* runtime = registry.collectionRuntime();
        if (!runtime) return reply(Error::RouteUnconfigured);
        const auto route = runtime->profileRoute(*collector, binary ? OutputKind::Binary : OutputKind::Document);
        if (!route) return reply(Error::NotFound);
        const auto writer = registry.profileWriter();
        if (!*route || !writer) return reply(Error::RouteUnconfigured);
        const auto opened = writer->reserve(std::move(source), binary ? Format::Framed : Format::Ndjson, verify);
        if (opened.error != Error::None) return reply(opened.error);
        return {{"status", "ok"}, {"stream_id", opened.stream_id}, {"basename", opened.basename},
                {"device", std::to_string(opened.device)}, {"inode", std::to_string(opened.inode)}};
    }, Access::SameUser);

    server.register_method("streams/activate", [&registry](const json& args) -> json {
        if (!args.is_object() || args.size() != 1) return reply(Error::InvalidRequest);
        const auto* id = text(args, "stream_id");
        if (!id) return reply(Error::InvalidRequest);
        const auto writer = registry.profileWriter();
        return reply(writer ? writer->activate(*id, guard(registry)) : Error::Unavailable);
    }, Access::SameUser);

    server.register_method("streams/close", [&registry](const json& args) -> json {
        if (!args.is_object() || args.size() != 1) return reply(Error::InvalidRequest);
        const auto* id = text(args, "stream_id");
        if (!id) return reply(Error::InvalidRequest);
        if (const auto writer = registry.profileWriter()) writer->close_stream(*id);
        return reply(Error::None);
    }, Access::SameUser);

    // Read-only capability discovery: report every registered collector's
    // declared output channels, the writers currently bound to each channel,
    // and which channels can satisfy a v1 relay request. This never reserves a
    // subscription or touches a producer.
    server.register_method("streams/routes", [&registry](const json& args) -> json {
        if (!args.is_object() || !args.empty()) return reply(Error::InvalidRequest);
        auto* runtime = registry.collectionRuntime();
        if (!runtime) return reply(Error::Unavailable);
        return runtime->profileRoutes();
    }, Access::SameUser);
}

} // namespace joblens::rpc
