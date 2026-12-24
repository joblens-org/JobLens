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
#define SPDLOG_ACTIVE_LEVEL SPDLOG_LOGGER_TRACE

#include "core/collector_type.h"
#include "core/output_record.h"
#include "icollector.h"
#include "collector/job_fd_index.hpp"
#include "collector/io_selection.hpp"
#include <spdlog/spdlog.h>
#include <bpf/libbpf.h>
#include "ebpf/job_io_new.h"
#include <chrono>
#include <map>
#include <optional>
#include <string>
#include <sys/types.h>
#include <unordered_map>
#include <vector>

// 统一 I/O 计量结构：VFS syscall 层语义（弃用物理块 read_bytes/write_bytes）
struct IoCounters {
    u64 rchar{0}, wchar{0};
    u64 syscr{0}, syscw{0};
    u64 read_mean{0}, write_mean{0};
    s64 read_variance{0}, write_variance{0};
    double rchar_speed{0}, wchar_speed{0};  // 用户态差分
};

// 文件内单个进程的 IO
struct ProcFileIO {
    pid_t pid{0};
    bool alive{false};
    IoCounters io;
};

// 文件级：total + 按进程细分
struct FileIOStat {
    std::string path;
    std::string mount_point;
    std::string fs_type;
    IoCounters total;
    std::unordered_map<pid_t, ProcFileIO> processes;
};

// 进程级聚合（含短命进程）
struct ProcIOStat {
    pid_t pid{0};
    std::string source;  // "alive" | "ephemeral"
    bool alive{false};
    IoCounters io;
};

// 时延直方图
struct LatencyHist {
    u64 read_hist[LATENCY_BUCKETS]{};
    u64 write_hist[LATENCY_BUCKETS]{};
};

// 顶层：一次 collect 返回一个 Job 的完整快照
struct JobIOStat {
    uint64_t job_id{0};
    double collect_period{0};
    // Explicit telemetry state. These fields describe collection quality;
    // they do not attempt to diagnose the I/O bottleneck.
    std::string data_quality{"observed"};
    std::string window_state{"unknown"};
    std::string counter_state{"observed"};
    std::string file_identity_state{"observed"};
    IoCounters job_total;
    LatencyHist job_latency;
    std::unordered_map<std::string, FileIOStat> files;
    std::unordered_map<pid_t, ProcIOStat> processes;
};

class NewIOUsageCollector : public IPeriodicJobCollector {
public:
    bool init(const nlohmann::json& cfg, CollectorInitContext& context) override;
    CollectOutcome collect(const Job& job, OutputContext& output) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    JobIOStat sample_job(const Job& job, bool force_dump = false);
    void on_job_added(const Job& job) override { selection_.add(job.JobID, include_process_details); }
    void on_job_removed(const Job& job) override {
        streams_.erase(job.JobID);
        selection_.remove(job.JobID);
    }
    void on_job_updated(const Job& job) override;
    nlohmann::json to_document(const JobIOStat& s) const;
    std::string to_text(const JobIOStat& s) const;
private:
    friend struct NewIOUsageCollectorTestAccess;
    IoSelection selection_;
    bool init_ebpf();
    void deinit_ebpf();
    // 周期缓存：DUMP_TTL 内共享一次全表遍历
    bool refresh_dump_cache_if_needed(bool force = false);
    using Time = std::chrono::steady_clock::time_point;
    struct StreamMember {
        ProcessIdentity identity;
        uint64_t birth_ns = 0, rchar = 0, wchar = 0;
    };
    struct StreamState {
        uint64_t ticket = 0, mismatches = 0;
        Time begin{}, sampled{};
        std::unordered_map<pid_t, StreamMember> members;
    };
    struct StreamFrame {
        nlohmann::json document;
        ObservationWindow observed;
    };
    std::optional<StreamFrame> sample_stream(const Job&, uint64_t ticket, JobIOStat& persistent);
    std::unordered_map<uint64_t, StreamState> streams_;
    // 清理已死且已输出过的短命进程的 eBPF 条目
    bool cleanup_dead_pids(uint64_t job_id, std::unordered_map<pid_t, bool>& pid_liveness,
                          bool fresh_dump);

    // false 时输出仅含 Job 级聚合（processes/files 明细为空）。
    // 关闭明细时内核不再写 job_fd_stat；作业级累计仍包含短命进程。
    bool include_process_details{true};
    // 短命进程生命周期状态
    using DeadFds = std::map<std::pair<uint64_t, uint32_t>, rw_stat>; // birth, FD
    struct EphemeralState {
        uint64_t output_count{0};
        bool alive{false};
        bool complete_sample{false}; // A partial dump may omit still-unseen FDs.
        DeadFds emitted_fds; // Only populated for dead PIDs.
    };
    using ProcessIoSnapshot = std::unordered_map<pid_t, IoCounters>;
    using FileIoSnapshot = std::unordered_map<std::string, IoCounters>;
    using FileProcessIoSnapshot = std::unordered_map<std::string, std::unordered_map<pid_t, IoCounters>>;

    std::string jobstat_map_name = "job_stat";
    std::string jobfdstat_map_name = "job_fd_stat";
    std::string latency_map_name = "latency_hist";

    bpf_object* bpf_obj_{nullptr};
    std::vector<bpf_link*> bpf_links_;

    // 周期遍历缓存
    static constexpr int DUMP_TTL_MS = 200;
    std::chrono::steady_clock::time_point last_dump_time_{};
    Time dump_end_{};
    bool dump_cache_valid_{false};
    std::vector<job_pid_fd_key> dump_keys_;
    std::vector<rw_stat> dump_vals_;
    JobFdIndex dump_index_;

    // 短命进程状态 + 上周期基线
    std::unordered_map<uint64_t, std::unordered_map<pid_t, EphemeralState>> known_pids_;
    std::unordered_map<uint64_t, std::chrono::steady_clock::time_point> last_job_time_;
    std::unordered_map<uint64_t, ProcessIoSnapshot> last_proc_io_;
    std::unordered_map<uint64_t, FileIoSnapshot> last_file_io_;
    std::unordered_map<uint64_t, FileProcessIoSnapshot> last_file_proc_io_;
    std::unordered_map<uint64_t, IoCounters> last_job_io_;
    std::unordered_map<uint64_t, LatencyHist> last_job_latency_;
};
