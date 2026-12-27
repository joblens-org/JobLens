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
#include "collector/new_io_usage_collector.hpp"
#include "collector/monitor_io_trace.hpp"
#include <algorithm>
#include "core/output_context.hpp"
#include "common/mountinfo_utils.hpp"
#include "common/procfs.hpp"
#include "common/welford_utils.hpp"
#include "core/collector_registry.hpp"
#include "common/utils.hpp"
#include "common/ebpf_common.hpp"
#include "ebpf/job_pid_track.h"
#include "writer/prometheus_exporter_writer.hpp"
#include <unistd.h>
#include <nlohmann/json.hpp>
#include <limits>
#include <optional>
#include <sstream>
#include <unordered_map>
#include <unordered_set>
#include <cstring>
#include <utility>

AUTO_REGISTER_JOB_COLLECTOR(
    NewIOUsageCollector,
    "Collect IO usage aggregated by Job and file (eBPF job-level + latency distribution)",
    ConfigParams{
        {"freq", "Sampling frequency in Hz"},
        {"include_process_details", "Whether to include per-process and per-file details (true/false), default true"}
    }
)

using json = nlohmann::json;

namespace {

bool live_member(const ProcessIdentity& member, const std::string& boot)
{
    if (!member.complete() || member.boot_id != boot) return false;
    const auto fields = procfs_detail::read_stat_fields("/proc", member.pid);
    return fields && fields->size() > 19 && fields->at(0) != "Z" && fields->at(0) != "X" &&
        fields->at(19) == std::to_string(member.start_ticks);
}

std::string make_file_identity_key(const std::string& mount_point, const std::string& fs_type, const std::string& path)
{
    // NUL 分隔避免字符串拼接歧义；写出时只使用 FileIOStat::path。
    std::string key;
    key.reserve(mount_point.size() + fs_type.size() + path.size() + 2);
    key.append(mount_point);
    key.push_back('\0');
    key.append(fs_type);
    key.push_back('\0');
    key.append(path);
    return key;
}

bool add_saturating_u64(u64& target, u64 value)
{
    if (value > std::numeric_limits<u64>::max() - target) {
        target = std::numeric_limits<u64>::max();
        return true;
    }
    target += value;
    return false;
}

struct IoAggregationStatus {
    bool byte_saturated{false};
    WelfordUtils::MergeStatus welford;

    void absorb(const WelfordUtils::MergeStatus& status) noexcept
    {
        welford.absorb(status);
    }

    bool needs_warning() const noexcept
    {
        return byte_saturated || !welford.ok();
    }
};

void merge_rw_stat_into_io(IoCounters& target, const rw_stat& source, IoAggregationStatus& status)
{
    status.byte_saturated = add_saturating_u64(target.rchar, source.read_bytes) || status.byte_saturated;
    status.byte_saturated = add_saturating_u64(target.wchar, source.write_bytes) || status.byte_saturated;

    WelfordUtils::Aggregate read_target{target.syscr, target.read_mean, target.read_variance};
    const WelfordUtils::Aggregate read_source{source.read_count, source.read_mean, source.read_variance};
    status.absorb(WelfordUtils::merge_into(read_target, read_source));
    target.syscr = read_target.count;
    target.read_mean = read_target.mean;
    target.read_variance = read_target.m2;

    WelfordUtils::Aggregate write_target{target.syscw, target.write_mean, target.write_variance};
    const WelfordUtils::Aggregate write_source{source.write_count, source.write_mean, source.write_variance};
    status.absorb(WelfordUtils::merge_into(write_target, write_source));
    target.syscw = write_target.count;
    target.write_mean = write_target.mean;
    target.write_variance = write_target.m2;
}

json io_counters_to_json(const IoCounters& io)
{
    return {
        {"rchar", io.rchar}, {"wchar", io.wchar},
        {"syscr", io.syscr}, {"syscw", io.syscw},
        {"read_mean", io.read_mean}, {"write_mean", io.write_mean},
        {"read_variance", io.read_variance}, {"write_variance", io.write_variance},
        {"rchar_speed", io.rchar_speed}, {"wchar_speed", io.wchar_speed}
    };
}

}

bool NewIOUsageCollector::init(const json& cfg, CollectorInitContext& /*context*/){
    include_process_details = !cfg.contains("include_process_details") ||
        cfg["include_process_details"].get<std::string>() == "true";
    spdlog::info("NewIOUsageCollector: configuration applied include_process_details={} details_configured={}",
                 include_process_details, cfg.contains("include_process_details"));

    if (!init_ebpf()){
        spdlog::error("NewIOUsageCollector: init ebpf error");
        deinit_ebpf();
        return false;
    }
    return true;
}

bool NewIOUsageCollector::init_ebpf(){
    auto path = EbpfCommon::resolve_bpf_obj("job_io_new.bpf.o");
    if (path.empty()) return false;
    bpf_obj_ = EbpfCommon::load_bpf_obj_pinned(path, bpf_links_, JOBLENS_BPF_PIN_ROOT,
                                               monitor_io::validateTracepoints);
    spdlog::info("NewIOUsageCollector: eBPF load completed loaded={} links={}",
                 bpf_obj_ != nullptr, bpf_links_.size());
    auto* totals = bpf_obj_ ? bpf_object__find_map_by_name(bpf_obj_, jobstat_map_name.c_str()) : nullptr;
    if (!totals || bpf_map__value_size(totals) != sizeof(job_io_totals)) {
        spdlog::error("NewIOUsageCollector: incompatible job_stat; install matching BPF objects");
        return false;
    }
    return selection_.bind(bpf_obj_);
}

void NewIOUsageCollector::deinit_ebpf(){
    selection_ = {};
    EbpfCommon::unload_bpf_obj(bpf_obj_, bpf_links_);
}

void NewIOUsageCollector::deinit() noexcept{
    deinit_ebpf();
    dump_keys_.clear();
    dump_vals_.clear();
    dump_index_.clear();
    dump_cache_valid_ = false;
    streams_.clear();
    known_pids_.clear();
    last_job_time_.clear();
    last_proc_io_.clear();
    last_file_io_.clear();
    last_file_proc_io_.clear();
    last_job_io_.clear();
    last_job_latency_.clear();
    spdlog::info("NewIOUsageCollector deinit");
}

bool NewIOUsageCollector::refresh_dump_cache_if_needed(bool force){
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_dump_time_).count();
    if (!force && elapsed < DUMP_TTL_MS && dump_cache_valid_) return false;

    std::vector<job_pid_fd_key> keys;
    std::vector<rw_stat> values;
    bool complete = false;
    EbpfCommon::lookup_hashmap_batch<job_pid_fd_key, rw_stat>(
        bpf_obj_, jobfdstat_map_name, keys, values, 1024, &complete);
    dump_end_ = std::chrono::steady_clock::now();
    JobFdIndex index;
    index.rebuild(keys);
    dump_keys_ = std::move(keys);
    dump_vals_ = std::move(values);
    dump_index_ = std::move(index);
    dump_cache_valid_ = complete;
    spdlog::debug("NewIOUsageCollector: fd cache refreshed keys={} values={} cache_age_ms={}",
                  dump_keys_.size(), dump_vals_.size(), elapsed);
    last_dump_time_ = now;
    return true;
}

// 清理已死且已输出过的短命进程的 eBPF 条目（保证"至少输出一次"后延迟清理）
bool NewIOUsageCollector::cleanup_dead_pids(uint64_t job_id, std::unordered_map<pid_t, bool>& pid_liveness,
                                            bool fresh_dump){
    auto known_it = known_pids_.find(job_id);
    if (known_it == known_pids_.end()) return false;

    std::unordered_set<pid_t> to_cleanup;
    for (const auto& [pid, st] : known_it->second){
        if (!st.alive && st.output_count >= 1 && st.complete_sample){
            // A numeric PID may have been reused since the completed sample.
            // Reuse this query during aggregation so each PID is checked once.
            const bool alive = Utils::is_process_running(pid);
            pid_liveness.emplace(pid, alive);
            if (!alive) to_cleanup.insert(pid);
        }
    }
    if (to_cleanup.empty()){
        if (known_it->second.empty()) known_pids_.erase(known_it);
        return false;
    }
    // A replacement may also have exited between rounds. Refresh a reused
    // cache and compare the actual returned records before authorizing cleanup.
    if (!fresh_dump) refresh_dump_cache_if_needed(true);
    if (!dump_cache_valid_) return false;
    for (const auto i : dump_index_.entries(job_id)) {
        const pid_t pid = static_cast<pid_t>(dump_keys_[i].pid);
        if (!to_cleanup.count(pid)) continue;
        const auto& emitted = known_it->second.at(pid).emitted_fds;
        const auto previous = emitted.find({dump_keys_[i].start_boottime_ns, dump_keys_[i].fd});
        if (previous == emitted.end() ||
            std::memcmp(&previous->second, &dump_vals_[i], sizeof(rw_stat)) != 0) {
            // Keep the whole PID snapshot so rates and process totals include
            // both previously observed and newly arrived FD records.
            to_cleanup.erase(pid);
        }
    }
    if (to_cleanup.empty()) return false;
    bool cache_changed = false;
    for (const auto i : dump_index_.entries(job_id)){
        if (to_cleanup.count(static_cast<pid_t>(dump_keys_[i].pid))){
            EbpfCommon::delete_hashmap_elem<job_pid_fd_key, rw_stat>(
                bpf_obj_, jobfdstat_map_name, dump_keys_[i]);
            cache_changed = true;
        }
    }
    for (pid_t pid : to_cleanup){
        known_it->second.erase(pid);
        pid_liveness.erase(pid);
    }
    if (known_it->second.empty()){
        known_pids_.erase(known_it);
    }
    if (cache_changed){
        spdlog::debug("NewIOUsageCollector: dead process cleanup job_id={} dead_pids={} cached_keys={}",
                      job_id, to_cleanup.size(), dump_keys_.size());
        dump_keys_.clear();
        dump_vals_.clear();
        dump_index_.clear();
        dump_cache_valid_ = false;
        last_dump_time_ = std::chrono::steady_clock::time_point{};
    }
    return cache_changed;
}

JobIOStat NewIOUsageCollector::sample_job(const Job& job, bool force_dump){
    JobIOStat result;
    result.job_id = job.JobID;

    // pid2job / cgroup2job 由 JobRegistry + 内核 fork/exit hook 统一维护, 本处只读。

    // One map read supplies both totals and all populated latency bins.
    const auto totals = EbpfCommon::lookup_hashmap_elem<uint64_t, job_io_totals>(
        bpf_obj_, jobstat_map_name, job.JobID);
    if (totals) {
        const auto& io = totals->io;
        result.job_total.rchar = io.read_bytes;
        result.job_total.wchar = io.write_bytes;
        result.job_total.syscr = io.read_count;
        result.job_total.syscw = io.write_count;
        result.job_total.read_mean = io.read_mean;
        result.job_total.write_mean = io.write_mean;
        result.job_total.read_variance = io.read_variance;
        result.job_total.write_variance = io.write_variance;
        std::copy_n(totals->read_hist, IO_USED_BUCKETS, result.job_latency.read_hist);
        std::copy_n(totals->write_hist, IO_USED_BUCKETS, result.job_latency.write_hist);
        result.detail_loss = totals->detail_drops != 0;
        if (result.detail_loss) result.data_quality = "partial";
    }
    // EOF and failures contribute latency but not a successful byte count.
    if (!totals || (!totals->io.read_count && !totals->io.write_count)) {
        result.data_quality = "partial";
        result.counter_state = "unavailable";
    }

    result.window_state = "fresh";
    std::unordered_map<pid_t, bool> pid_liveness;
    if (include_process_details) {
        const bool fresh_dump = refresh_dump_cache_if_needed(force_dump);
        if (!fresh_dump) result.window_state = dump_cache_valid_ ? "cached" : "partial";
        if (!dump_cache_valid_) result.data_quality = "partial";
        if (cleanup_dead_pids(job.JobID, pid_liveness, fresh_dump)) refresh_dump_cache_if_needed();
    }
    std::unordered_map<pid_t, std::optional<MountInfoUtils::MountTable>> mount_tables;
    std::unordered_map<pid_t, DeadFds> dead_snapshots;
    IoAggregationStatus io_status;
    bool file_identity_partial = false;
    for (const auto i : dump_index_.entries(job.JobID)){
        pid_t pid = static_cast<pid_t>(dump_keys_[i].pid);
        auto [alive_it, inserted] = pid_liveness.try_emplace(pid, false);
        if (inserted) alive_it->second = Utils::is_process_running(pid);
        if (!alive_it->second)
            dead_snapshots[pid][{dump_keys_[i].start_boottime_ns, dump_keys_[i].fd}] = dump_vals_[i];

        // 进程级聚合（含短命进程）
        u32 fd = dump_keys_[i].fd;
        const rw_stat& s = dump_vals_[i];
        auto& proc = result.processes[pid];
        proc.pid = pid;
        merge_rw_stat_into_io(proc.io, s, io_status);
        proc.alive = alive_it->second;
        proc.source = proc.alive ? "alive" : "ephemeral";

        // 文件级聚合（仅存活进程能 fd→path；短命进程死后无法反查文件路径）。
        // fd→path 反查（mountinfo/readlink）是明细路径的主要开销，受开关控制。
        if (proc.alive){
            std::string fdpath = "/proc/" + std::to_string(pid) + "/fd/" + std::to_string(fd);
            char buf[512];
            ssize_t n = ::readlink(fdpath.c_str(), buf, sizeof(buf) - 1);
            if (n > 0){
                buf[n] = '\0';
                std::string path(buf);
                if (!path.empty() && path[0] == '/'){
                    auto mount_table_it = mount_tables.find(pid);
                    if (mount_table_it == mount_tables.end()) {
                        mount_table_it = mount_tables.emplace(pid, MountInfoUtils::read_for_pid(pid)).first;
                    }
                    // Never query target metadata: AFS authentication may block collection.
                    std::string mount_point;
                    std::string fs_type;
                    if (mount_table_it->second) {
                        if (auto mount_entry = MountInfoUtils::resolve(*mount_table_it->second, path)) {
                            mount_point = mount_entry->mount_point;
                            fs_type = mount_entry->fs_type;
                        } else file_identity_partial = true;
                    } else file_identity_partial = true;
                    const auto file_key = make_file_identity_key(mount_point, fs_type, path);
                    auto& finfo = result.files[file_key];
                    finfo.path = path;
                    finfo.mount_point = mount_point;
                    finfo.fs_type = fs_type;
                    merge_rw_stat_into_io(finfo.total, s, io_status);
                    auto& pfinfo = finfo.processes[pid];
                    pfinfo.pid = pid;
                    pfinfo.alive = true;
                    merge_rw_stat_into_io(pfinfo.io, s, io_status);
                }
            } else {
                file_identity_partial = true;
            }
        }
    }
    if (io_status.needs_warning()){
        result.data_quality = "partial";
        result.counter_state = "saturated_or_invalid";
        spdlog::warn(
            "NewIOUsageCollector: invalid or saturated fd aggregate while collecting job_id={} invalid_m2={} count_saturated={} mean_saturated={} m2_saturated={} byte_saturated={}",
            job.JobID,
            io_status.welford.invalid_input,
            io_status.welford.count_saturated,
            io_status.welford.mean_saturated,
            io_status.welford.m2_saturated,
            io_status.byte_saturated);
    }

    spdlog::debug("NewIOUsageCollector: detail aggregation job_id={} include_process_details={} cached_keys={} processes={} files={} read_bytes={} write_bytes={}",
                  job.JobID, include_process_details, dump_keys_.size(), result.processes.size(),
                  result.files.size(), result.job_total.rchar, result.job_total.wchar);

    // 5. speed 差分（Job 级）
    auto now = std::chrono::steady_clock::now();
    auto it_time = last_job_time_.find(job.JobID);
    if (it_time != last_job_time_.end()){
        double period = std::chrono::duration<double>(now - it_time->second).count();
        result.collect_period = period;
        auto it_io = last_job_io_.find(job.JobID);
        if (it_io != last_job_io_.end() && period > 0){
            bool reset = false;
            reset = result.job_total.rchar < it_io->second.rchar ||
                result.job_total.wchar < it_io->second.wchar ||
                result.job_total.syscr < it_io->second.syscr ||
                result.job_total.syscw < it_io->second.syscw;
            result.job_total.rchar_speed = (result.job_total.rchar >= it_io->second.rchar)
                ? (result.job_total.rchar - it_io->second.rchar) / period : 0;
            result.job_total.wchar_speed = (result.job_total.wchar >= it_io->second.wchar)
                ? (result.job_total.wchar - it_io->second.wchar) / period : 0;
            if (reset) {
                result.data_quality = "partial";
                result.counter_state = "reset";
            }
        }

        if (period > 0){
            auto proc_snapshot_it = last_proc_io_.find(job.JobID);
            auto file_snapshot_it = last_file_io_.find(job.JobID);
            auto file_proc_snapshot_it = last_file_proc_io_.find(job.JobID);
            for (auto& [pid, proc] : result.processes){
                if (proc_snapshot_it != last_proc_io_.end()){
                    auto it_proc_io = proc_snapshot_it->second.find(pid);
                    if (it_proc_io == proc_snapshot_it->second.end()) continue;
                    proc.io.rchar_speed = (proc.io.rchar >= it_proc_io->second.rchar)
                        ? (proc.io.rchar - it_proc_io->second.rchar) / period : 0;
                    proc.io.wchar_speed = (proc.io.wchar >= it_proc_io->second.wchar)
                        ? (proc.io.wchar - it_proc_io->second.wchar) / period : 0;
                }
            }

            for (auto& [file_key, file] : result.files){
                if (file_snapshot_it != last_file_io_.end()){
                    auto it_file_io = file_snapshot_it->second.find(file_key);
                    if (it_file_io != file_snapshot_it->second.end()){
                        file.total.rchar_speed = (file.total.rchar >= it_file_io->second.rchar)
                            ? (file.total.rchar - it_file_io->second.rchar) / period : 0;
                        file.total.wchar_speed = (file.total.wchar >= it_file_io->second.wchar)
                            ? (file.total.wchar - it_file_io->second.wchar) / period : 0;
                    }
                }
                if (file_proc_snapshot_it == last_file_proc_io_.end()) continue;
                auto file_proc_it = file_proc_snapshot_it->second.find(file_key);
                if (file_proc_it == file_proc_snapshot_it->second.end()) continue;
                for (auto& [pid, proc] : file.processes){
                    auto it_file_proc_io = file_proc_it->second.find(pid);
                    if (it_file_proc_io != file_proc_it->second.end()){
                        proc.io.rchar_speed = (proc.io.rchar >= it_file_proc_io->second.rchar)
                            ? (proc.io.rchar - it_file_proc_io->second.rchar) / period : 0;
                        proc.io.wchar_speed = (proc.io.wchar >= it_file_proc_io->second.wchar)
                            ? (proc.io.wchar - it_file_proc_io->second.wchar) / period : 0;
                    }
                }
            }
        }
    }
    ProcessIoSnapshot process_snapshot;
    for (const auto& [pid, proc] : result.processes){
        process_snapshot[pid] = proc.io;
    }
    FileIoSnapshot file_snapshot;
    FileProcessIoSnapshot file_process_snapshot;
    for (const auto& [file_key, file] : result.files){
        file_snapshot[file_key] = file.total;
        auto& process_snapshot_for_file = file_process_snapshot[file_key];
        for (const auto& [pid, proc] : file.processes){
            process_snapshot_for_file[pid] = proc.io;
        }
    }
    // Commit related baselines together only after all cancellable work.
    last_job_time_[job.JobID] = now;
    last_job_io_[job.JobID] = result.job_total;
    last_proc_io_[job.JobID] = std::move(process_snapshot);
    last_file_io_[job.JobID] = std::move(file_snapshot);
    last_file_proc_io_[job.JobID] = std::move(file_process_snapshot);
    if (file_identity_partial) {
        result.data_quality = "partial";
        result.file_identity_state = "partial";
    }
    if (!pid_liveness.empty()) {
        auto& job_known_pids = known_pids_[job.JobID];
        for (const auto& [pid, alive] : pid_liveness) {
            auto& state = job_known_pids[pid];
            ++state.output_count;
            state.alive = alive;
            state.complete_sample = dump_cache_valid_;
            if (alive) state.emitted_fds.clear();
            else state.emitted_fds = std::move(dead_snapshots[pid]);
        }
    }

    spdlog::debug("NewIOUsageCollector: collection completed job_id={} processes={} files={} read_bytes={} write_bytes={}",
                  job.JobID, result.processes.size(), result.files.size(),
                  result.job_total.rchar, result.job_total.wchar);
    return result;
}

std::vector<OutputChannel> NewIOUsageCollector::output_channels() const {
    return {{"document", OutputKind::Document, true}, {"text", OutputKind::Text}};
}

nlohmann::json NewIOUsageCollector::to_document(const JobIOStat& s) const {
    nlohmann::json j;
    j["job_id"] = s.job_id;
    j["collect_period"] = s.collect_period;
    j["data_quality"] = s.data_quality;
    j["window_state"] = s.window_state;
    j["counter_state"] = s.counter_state;
    j["file_identity_state"] = s.file_identity_state;
    j["job_total"] = io_counters_to_json(s.job_total);
    j["job_latency"] = {
        {"read_hist", std::vector<u64>(std::begin(s.job_latency.read_hist), std::end(s.job_latency.read_hist))},
        {"write_hist", std::vector<u64>(std::begin(s.job_latency.write_hist), std::end(s.job_latency.write_hist))}
    };
    j["files"] = nlohmann::json::array();
    for (const auto& file_entry : s.files){
        const auto& f = file_entry.second;
        nlohmann::json fj;
        fj["path"] = f.path;
        fj["mount_point"] = f.mount_point;
        fj["fs_type"] = f.fs_type;
        fj["pos"] = nullptr;
        fj["total"] = io_counters_to_json(f.total);
        fj["processes"] = nlohmann::json::array();
        for (const auto& [pid, p] : f.processes){
            nlohmann::json pj = io_counters_to_json(p.io);
            pj["pid"] = pid;
            pj["alive"] = p.alive;
            fj["processes"].push_back(std::move(pj));
        }
        j["files"].push_back(std::move(fj));
    }
    j["processes"] = nlohmann::json::array();
    for (const auto& [pid, p] : s.processes){
        nlohmann::json pj = io_counters_to_json(p.io);
        pj["pid"] = pid;
        pj["source"] = p.source;
        pj["alive"] = p.alive;
        j["processes"].push_back(std::move(pj));
    }
    return j;
}

std::string NewIOUsageCollector::to_text(const JobIOStat& s) const {
    std::ostringstream out;
    out << "NewIOUsageCollector job_id=" << s.job_id
        << " collect_period=" << s.collect_period
        << " rchar=" << s.job_total.rchar
        << " wchar=" << s.job_total.wchar
        << " syscr=" << s.job_total.syscr
        << " syscw=" << s.job_total.syscw
        << " read_mean=" << s.job_total.read_mean
        << " write_mean=" << s.job_total.write_mean
        << " read_variance=" << s.job_total.read_variance
        << " write_variance=" << s.job_total.write_variance
        << " rchar_speed=" << s.job_total.rchar_speed
        << " wchar_speed=" << s.job_total.wchar_speed
        << '\n';
    for (size_t i = 0; i < LATENCY_BUCKETS; ++i){
        if (s.job_latency.read_hist[i] == 0 && s.job_latency.write_hist[i] == 0) continue;
        out << "NewIOUsageCollector latency_bucket"
            << " job_id=" << s.job_id
            << " bucket=" << i
            << " read_count=" << s.job_latency.read_hist[i]
            << " write_count=" << s.job_latency.write_hist[i]
            << '\n';
    }
    for (const auto& [pid, p] : s.processes){
        out << "NewIOUsageCollector process"
            << " job_id=" << s.job_id
            << " pid=" << pid
            << " source=" << p.source
            << " alive=" << p.alive
            << " rchar=" << p.io.rchar
            << " wchar=" << p.io.wchar
            << " syscr=" << p.io.syscr
            << " syscw=" << p.io.syscw
            << " read_mean=" << p.io.read_mean
            << " write_mean=" << p.io.write_mean
            << " read_variance=" << p.io.read_variance
            << " write_variance=" << p.io.write_variance
            << " rchar_speed=" << p.io.rchar_speed
            << " wchar_speed=" << p.io.wchar_speed
            << '\n';
    }
    for (const auto& file_entry : s.files){
        const auto& f = file_entry.second;
        out << "NewIOUsageCollector file"
            << " job_id=" << s.job_id
            << " path=" << f.path
            << " mount_point=" << f.mount_point
            << " fs_type=" << f.fs_type
            << " pos=unknown"
            << " rchar=" << f.total.rchar
            << " wchar=" << f.total.wchar
            << " syscr=" << f.total.syscr
            << " syscw=" << f.total.syscw
            << " read_mean=" << f.total.read_mean
            << " write_mean=" << f.total.write_mean
            << " read_variance=" << f.total.read_variance
            << " write_variance=" << f.total.write_variance
            << " rchar_speed=" << f.total.rchar_speed
            << " wchar_speed=" << f.total.wchar_speed
            << '\n';
        for (const auto& [pid, p] : f.processes){
            out << "NewIOUsageCollector file_process"
                << " job_id=" << s.job_id
                << " path=" << f.path
                << " pid=" << pid
                << " alive=" << p.alive
                << " rchar=" << p.io.rchar
                << " wchar=" << p.io.wchar
                << " syscr=" << p.io.syscr
                << " syscw=" << p.io.syscw
                << " read_mean=" << p.io.read_mean
                << " write_mean=" << p.io.write_mean
                << " read_variance=" << p.io.read_variance
                << " write_variance=" << p.io.write_variance
                << " rchar_speed=" << p.io.rchar_speed
                << " wchar_speed=" << p.io.wchar_speed
                << '\n';
        }
    }
    return out.str();
}

void NewIOUsageCollector::on_job_updated(const Job& job) {
    auto found = streams_.find(job.JobID);
    if (found == streams_.end()) return;
    auto& members = found->second.members;
    std::unordered_set<pid_t> retained;
    for (const auto& id : pid_identities_of(job)) {
        auto it = members.find(id.pid);
        if (it != members.end() && it->second.identity == id) retained.insert(id.pid);
    }
    for (auto it = members.begin(); it != members.end();) {
        if (!retained.count(it->first)) it = members.erase(it);
        else ++it;
    }
}

std::optional<NewIOUsageCollector::StreamFrame> NewIOUsageCollector::sample_stream(
    const Job& job, uint64_t ticket, JobIOStat& persistent) {
    using Clock = std::chrono::steady_clock;
    auto& state = streams_[job.JobID];
    if (state.ticket != ticket) {
        state = {};
        state.ticket = ticket;
    }
    const auto begin = Clock::now();
    const auto boot = read_boot_id("/proc");
    if (!live_member(job.execution.manager, boot)) {
        state.members.clear();
        persistent = sample_job(job);
        return std::nullopt;
    }
    std::unordered_map<pid_t, StreamMember> current;
    std::unordered_set<pid_t> mismatched;
    for (const auto& id : pid_identities_of(job)) {
        if (!current.emplace(id.pid, StreamMember{id}).second || !live_member(id, boot))
            mismatched.insert(id.pid);
    }
    // A shared dump taken for another job predates our identity checks. Refresh
    // it once; a repeat of our own snapshot inside the TTL is not a new sample.
    persistent = sample_job(job, state.sampled != dump_end_);
    const long hz = ::sysconf(_SC_CLK_TCK);
    if (!include_process_details || persistent.detail_loss || !dump_cache_valid_ || dump_end_ <= state.sampled ||
        last_dump_time_ < begin || hz <= 0 || 1000000000L % hz) {
        state.members.clear();
        return std::nullopt;
    }
    const uint64_t ns_per_tick = 1000000000L / hz;
    std::unordered_set<pid_t> invalid;
    for (const auto i : dump_index_.entries(job.JobID)) {
        const auto& key = dump_keys_[i];
        const auto it = current.find(key.pid);
        if (it == current.end()) continue; // Includes dead or out-of-snapshot processes.
        auto& m = it->second;
        if (!key.start_boottime_ns || key.start_boottime_ns / ns_per_tick != m.identity.start_ticks ||
            (m.birth_ns && m.birth_ns != key.start_boottime_ns)) {
            mismatched.insert(key.pid);
            continue;
        }
        m.birth_ns = key.start_boottime_ns;
        if (add_saturating_u64(m.rchar, dump_vals_[i].read_bytes) ||
            add_saturating_u64(m.wchar, dump_vals_[i].write_bytes))
            invalid.insert(key.pid);
    }
    auto rows = json::array();
    ObservationWindow observed{begin, {}};
    const double seconds = std::chrono::duration<double>(dump_end_ - state.sampled).count();
    for (auto it = current.begin(); it != current.end();) {
        const auto& [pid, m] = *it;
        if (!live_member(m.identity, boot)) mismatched.insert(pid);
        if (mismatched.count(pid) || invalid.count(pid) || !m.birth_ns) {
            it = current.erase(it);
            continue;
        }
        json row{{"pid", pid}, {"start_ticks", m.identity.start_ticks},
                 {"rchar", m.rchar}, {"wchar", m.wchar}};
        const auto old = state.members.find(pid);
        if (old != state.members.end() && m.identity == old->second.identity &&
            m.birth_ns == old->second.birth_ns && seconds > 0 &&
            m.rchar >= old->second.rchar && m.wchar >= old->second.wchar) {
            row["rchar_speed"] = (m.rchar - old->second.rchar) / seconds;
            row["wchar_speed"] = (m.wchar - old->second.wchar) / seconds;
            observed.begin = state.begin;
        }
        rows.push_back(std::move(row));
        ++it;
    }
    if (!live_member(job.execution.manager, boot)) {
        state.members.clear();
        return std::nullopt;
    }
    observed.end = Clock::now();
    state.begin = begin;
    state.sampled = dump_end_;
    state.members = std::move(current);
    state.mismatches += mismatched.size();
    if (rows.empty()) return std::nullopt;
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(dump_end_.time_since_epoch());
    return StreamFrame{json{{"processes", std::move(rows)}, {"sample_mono_ns", ns.count()},
                            {"member_mismatch", state.mismatches}}, observed};
}

CollectOutcome NewIOUsageCollector::collect(const Job& job, OutputContext& output) {
    const auto* direct = output.direct_target("document");
    const auto ticket = direct ? output.stream_ticket("document") : 0;
    if (!ticket) streams_.erase(job.JobID);
    if (!output.enabled("document") && !output.enabled("text")) return {};
    JobIOStat stat;
    if (ticket && include_process_details) {
        auto frame = sample_stream(job, ticket, stat);
        if (frame)
            (void)output.emit_to("document", direct->writer_name, Document{std::move(frame->document)},
                                 frame->observed);
    } else {
        stat = sample_job(job);
    }
    if (output.enabled("document")) {
        if (!direct) {
            (void)output.emit("document", Document{to_document(stat)});
        } else {
            for (const auto& target : output.targets("document")) {
                if (target.writer_name != direct->writer_name)
                    (void)output.emit_to("document", target.writer_name, Document{to_document(stat)});
            }
        }
    }
    if (output.enabled("text")) (void)output.emit("text", Text{to_text(stat)});
    return {};
}
