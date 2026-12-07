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

#include "core/collector_type.h"
#include "core/output_record.h"

#include <cstdint>
#include <initializer_list>
#include <memory>
#include <stdexcept>

struct bpf_link;
struct bpf_program;

namespace profile {

class CaptureError : public std::runtime_error {
public:
    CaptureError(std::string state, std::string reason)
        : std::runtime_error(std::move(reason)), state(std::move(state)) {}
    const std::string state;
};

struct Window {
    unsigned bank = 0;
    uint64_t seq = 0, begin_ns = 0, end_ns = 0;
    // Logical edges are the post-transition clock samples; these lower
    // bounds bracket the actual arm/flip if user space was descheduled.
    uint64_t begin_earliest_ns = 0, end_earliest_ns = 0;
};

// Owns one unpublished set of links, two bounded counter banks and a verified
// member set. Bindings publishes it only after its entire factory succeeds.
class BpfCapture {
public:
    BpfCapture(const Job&, uint64_t generation, std::string_view object_filename,
               std::initializer_list<std::string_view> programs);
    virtual ~BpfCapture();
    BpfCapture(const BpfCapture&) = delete;
    BpfCapture& operator=(const BpfCapture&) = delete;

    bpf_program* program(std::string_view name) const;
    int mapFd(std::string_view name) const;
    void addLink(bpf_link*);
    const std::vector<ProcessIdentity>& members() const;
    uint64_t generation() const;
    unsigned cpuCount() const;
    bool valid() const noexcept;
    void invalidate() noexcept;
    uint64_t issues() const noexcept;
    std::optional<Window> window();
    // Bounded capture producers: prepare off the registry lock, then arm
    // the already verified attachment under the execution fence.
    void prepare(const Job&) const;
    bool armTimed(uint64_t duration_ns) noexcept;
    uint64_t beginEarliest() const noexcept;
    uint64_t beginLatest() const noexcept;
    uint64_t deadline() const noexcept;
    std::optional<Window> finalWindow(uint64_t end_ns) noexcept;
    bool tailRead() const noexcept;
    bool quiet() const noexcept;
    bool detachLinks() noexcept;

    // A bank must be sealed by window() before it is read. Data are copied
    // out and the sealed bank reset, never the currently active bank.
    template<class T>
    std::vector<T> readBank(unsigned bank, std::string_view map = "profile_stats") {
        std::vector<T> out(cpuCount());
        readBankBytes(bank, map, sizeof(T), out.data());
        return out;
    }

private:
    friend class Bindings;
    struct Impl;
    std::unique_ptr<Impl> impl_;
    void readBankBytes(unsigned bank, std::string_view map, size_t size, void* data);
    void start() noexcept;
    void revoke() noexcept;
};

struct BindingView {
    Job job;
    uint64_t generation = 0;
    std::shared_ptr<BpfCapture> probe;
    std::string state;
    std::string reason;
};

// Hooks only update a bounded mailbox and close the old gate. Libbpf, ELF,
// procfs reads and final resource destruction happen outside hook locks.
class Bindings {
public:
    using Factory = std::function<std::shared_ptr<BpfCapture>(const Job&, uint64_t)>;
    explicit Bindings(Factory);
    ~Bindings();
    Bindings(const Bindings&) = delete;
    Bindings& operator=(const Bindings&) = delete;

    void update(const Job&);
    void remove(const Job&);
    void stop();
    std::optional<BindingView> get(uint64_t jobid);
    std::vector<BindingView> all();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

uint64_t monotonicNs() noexcept;
std::shared_ptr<BpfCapture> prepareGetrusage(const Job&, uint64_t generation);
bool matchesBinding(const Job&, const BindingView&);
nlohmann::json record(std::string_view schema, std::string_view kind, const BindingView&,
                      std::string_view collector, std::string_view backend, const Window&);
std::optional<ObservationWindow> observation(uint64_t begin_ns, uint64_t end_ns) noexcept;
std::optional<ObservationWindow> observation(const Window&, uint64_t first = 0, uint64_t last = 0) noexcept;
void emit(OutputContext&, const nlohmann::json&, std::optional<ObservationWindow> = std::nullopt);

} // namespace profile
