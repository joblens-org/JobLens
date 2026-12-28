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
#include "core/job_registry.hpp"
#include "core/rpc/point_capture_rpc.hpp"
#include "writer/stream_writer.hpp"

#include <openssl/sha.h>

namespace {

std::string profile_execution_id(const std::string& db_uuid, uint64_t job_id,
                                 int64_t first_seen_us, const ProcessIdentity& manager)
{
    if (db_uuid.empty() || !job_id || first_seen_us <= 0 || !manager.complete()) return {};
    // first_seen_us is the creation stamp stored with the row, not the time
    // of this query or the last observation. Length-prefix opaque fields.
    const std::string key = "joblens-profile-v1:" + std::to_string(db_uuid.size()) + ":" + db_uuid +
        ":" + std::to_string(job_id) + ":" + std::to_string(first_seen_us) + ":" +
        std::to_string(manager.pid) + ":" + std::to_string(manager.start_ticks) + ":" + manager.boot_id;
    unsigned char digest[SHA256_DIGEST_LENGTH];
    if (!SHA256(reinterpret_cast<const unsigned char*>(key.data()), key.size(), digest)) return {};
    constexpr char hex[] = "0123456789abcdef";
    std::string result(sizeof digest * 2, '0');
    for (size_t i = 0; i < sizeof digest; ++i) {
        result[2 * i] = hex[digest[i] >> 4];
        result[2 * i + 1] = hex[digest[i] & 15];
    }
    return result;
}

bool may_stream(const JobRecord& record) {
    return record.state == RecordState::Active && record.presumed_live &&
           record.job.jobtype == JobType::Job && manager_of(record.job).complete();
}

void project_profile_execution(const std::string& db_uuid, JobRecord& record) {
    if (may_stream(record))
        record.job.profile_execution_id = profile_execution_id(db_uuid, record.job.JobID,
                                                               record.first_seen_us, manager_of(record.job));
}

} // namespace

bool JobRegistry::sameRecordExecution(const JobRecord& before, const JobRecord& after) {
    return before.job.JobID == after.job.JobID && before.first_seen_us == after.first_seen_us &&
           manager_of(before.job) == manager_of(after.job);
}

std::shared_ptr<joblens::profile::StreamWriter> JobRegistry::profileWriter() const {
    std::shared_lock lock(records_mtx_);
    return profile_writer_.lock();
}

std::optional<std::string> JobRegistry::verifiedProfileExecution(const JobRecord& record) const {
    if (!store_ || !store_->ready() || store_->recoveryRequired() ||
        !may_stream(record) || profile_db_uuid_.empty()) return std::nullopt;
    const auto& manager = manager_of(record.job);
    static const auto boot_id = read_boot_id();
    if (verify_process_identity(manager, boot_id, process_probe_).state != LivenessState::Alive)
        return std::nullopt;
    auto id = profile_execution_id(profile_db_uuid_, record.job.JobID, record.first_seen_us, manager);
    if (id.empty()) return std::nullopt;
    std::shared_lock lock(records_mtx_);
    const auto current = records_.find(record.job.JobID);
    if (store_->recoveryRequired() || current == records_.end() ||
        !may_stream(current->second) || !sameRecordExecution(record, current->second)) return std::nullopt;
    return id;
}

joblens::profile::Error JobRegistry::withProfileExecution(
    const joblens::profile::Source& source,
    const std::function<joblens::profile::Error()>& publish,
    const Job* frozen_membership, bool arming) const {
    using joblens::profile::Error;
    // Probe /proc outside the records lock, then fence publication with the
    // same lock that publishes retirement/replacement. Changes to selection
    // don't fence this operation; only the record incarnation/evidence does.
    if (!store_ || !store_->ready() || store_->recoveryRequired()) return Error::Unavailable;
    const auto snapshot = ownRecord(source.job_id);
    if (!snapshot) return Error::NotFound;
    if (snapshot->state == RecordState::Closing) return Error::Expired;
    const auto identity = verifiedProfileExecution(*snapshot);
    if (!identity) return Error::ExecutionUnverified;
    if (*identity != source.execution_id) return Error::ExecutionMismatch;
    std::shared_lock lock(records_mtx_);
    if (store_->recoveryRequired()) return Error::Unavailable;
    const auto current = records_.find(source.job_id);
    if (current == records_.end() || current->second.state == RecordState::Closing) return Error::Expired;
    if (!sameRecordExecution(*snapshot, current->second)) return Error::ExecutionMismatch;
    if (!may_stream(current->second)) return Error::ExecutionUnverified;
    // An existing window has its own fork coverage guard. A new window
    // cannot rely on that guard for children born before it was attached.
    if (arming && (fork_pending_.count(source.job_id) || fork_checking_.count(source.job_id) ||
                   (current->second.job.execution.cgroup_scope &&
                    !current->second.job.execution.pid_identities_authoritative)))
        return Error::ExecutionUnverified;
    if (frozen_membership && pid_identities_of(current->second.job) != pid_identities_of(*frozen_membership))
        return Error::ExecutionMismatch;
    return publish();
}

void JobRegistry::retireProfileLocked(const JobRecord& previous, const JobRecord* next) {
    const bool same_live_execution = next && may_stream(*next) && sameRecordExecution(previous, *next);
    // The pilot freezes its verified member set, unlike the v1 inbox. Revoke
    // admission before publication; never drain or detach on this path.
    if (profile_sessions_ && (!same_live_execution || pid_identities_of(previous.job) != pid_identities_of(next->job)))
        joblens::capture::revokeCapture(profile_sessions_, previous.job.JobID);
    if (!same_live_execution) {
        if (auto writer = profile_writer_.lock()) writer->retire(previous.job.JobID);
    }
}

bool JobRegistry::runtimeRecords(std::vector<JobRecord>& out) const {
    out.clear();
    // Unavailable is not empty: the runtime must keep its attachments instead
    // of detaching everything because the store cannot be read. The same holds
    // while a write outcome is unknown: memory and disk may disagree, so the
    // runtime must not act on either image.
    if (!store_ || !store_->ready() || store_->recoveryRequired()) return false;
    out = ownRecords();
    if (profileWriter()) for (auto& record : out) project_profile_execution(profile_db_uuid_, record);
    return true;
}

bool JobRegistry::runtimeRecord(uint64_t job_id,
                                std::optional<JobRecord>& out) const {
    out.reset();
    if (!store_ || !store_->ready() || store_->recoveryRequired()) return false;
    out = ownRecord(job_id);
    if (out && profileWriter()) project_profile_execution(profile_db_uuid_, *out);
    return true;
}

bool JobRegistry::setExecutionPresumedLive(const JobRecord& observed, bool presumed_live) {
    // Liveness evidence only. It never changes the lifecycle state and never
    // authorizes removal; it gates kernel and live-stream admission.
    std::unique_lock lock(records_mtx_);
    const auto it = records_.find(observed.job.JobID);
    if (it == records_.end() || it->second.state != RecordState::Active ||
        !sameRecordExecution(observed, it->second) ||
        (observed.job.execution.cgroup_scope &&
         observed.job.execution.read_order != it->second.job.execution.read_order)) return false;
    if (it->second.presumed_live && !presumed_live) retireProfileLocked(it->second, nullptr);
    it->second.presumed_live = presumed_live;
    return true;
}
