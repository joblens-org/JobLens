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

#include "writer/base_writer.hpp"

namespace joblens::profile {

enum class Format { Ndjson, Framed };
const char* to_string(Format format);

enum class Error {
    None, InvalidRequest, NotFound, ExecutionMismatch, ExecutionUnverified,
    Busy, RouteUnconfigured, Expired, ReaderNotReady, Quota, Capacity, Unavailable
};
const char* to_string(Error error);

struct Source {
    uint64_t job_id = 0;
    std::string execution_id;
    std::string collector_name;
};

struct Reservation {
    Error error = Error::Unavailable;
    std::string stream_id;
    std::string basename;
    uint64_t device = 0;
    uint64_t inode = 0;
};

// Run the final publication under the registry's current-execution decision.
// Opening a FIFO, checking capacity and all data I/O stay outside that guard.
using Publish = std::function<Error()>;
using ExecutionGuard = std::function<Error(const Source&, const Publish&)>;

class StreamWriter : public BaseWriter {
public:
    struct Options {
        std::string directory = "/run/JobLens/profile";
        int binary_capacity = 512 * 1024;
        // Test seam: after real fstat/capacity preparation, before publication.
        std::function<void()> before_activate_publish;
    };

    StreamWriter(std::string name, std::string type, std::string config);
    StreamWriter(std::string name, std::string type, std::string config, Options options);
    ~StreamWriter() override;

    Reservation reserve(Source source, Format format, const ExecutionGuard& guard = {});
    Error activate(const std::string& stream_id, const ExecutionGuard& guard = {});
    void close_stream(const std::string& stream_id);
    void retire(uint64_t job_id);

    bool accepts(OutputKind kind) const override;
    uint64_t subscription_ticket(const SampleMetadata&, const OutputChannel&) const override;
    nlohmann::json output_status() const override;

protected:
    EnqueueCode enqueue_direct(OutputRecordPtr record, uint64_t ticket) override;
    void do_shutdown() override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace joblens::profile
