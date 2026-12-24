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
#include "collector/fs_metadata_collector.hpp"
#include "collector/monitor_io_trace.hpp"
#include "core/output_context.hpp"
#include "core/collector_registry.hpp"
#include "common/utils.hpp"
#include "common/ebpf_common.hpp"
#include "ebpf/job_pid_track.h"
#include "writer/prometheus_exporter_writer.hpp"
#include <nlohmann/json.hpp>
#include <sstream>
#include <unistd.h>

using json = nlohmann::json;
using namespace std::chrono;

AUTO_REGISTER_JOB_COLLECTOR(
    FSMetadataCollector,
    "Collect filesystem metadata operation statistics via eBPF (job-level + latency buckets)",
    ConfigParams{
        {"freq", "Sampling frequency in Hz, e.g., 0.2 for once every 5 seconds"},
        {"include_process_details", "Whether to include per-process details (true/false), default true"}
    }
)

// 静态辅助函数：将操作ID转换为操作名称
static std::string op_name_from_id(uint32_t op_id) {
    switch (op_id) {
        case FS_META_OPEN:        return "open";
        case FS_META_CLOSE:       return "close";
        case FS_META_GETATTR:     return "getattr";
        case FS_META_READDIR:     return "readdir";
        case FS_META_CREATE:      return "create";
        case FS_META_MKDIR:       return "mkdir";
        case FS_META_MKNOD:       return "mknod";
        case FS_META_UNLINK:      return "unlink";
        case FS_META_RMDIR:       return "rmdir";
        case FS_META_RENAME:      return "rename";
        case FS_META_LINK:        return "link";
        case FS_META_SYMLINK:     return "symlink";
        case FS_META_READLINK:    return "readlink";
        case FS_META_SETATTR:     return "setattr";
        case FS_META_GETXATTR:    return "getxattr";
        case FS_META_SETXATTR:    return "setxattr";
        case FS_META_LISTXATTR:   return "listxattr";
        case FS_META_REMOVEXATTR: return "removexattr";
        case FS_META_STATFS:      return "statfs";
        case FS_META_SYNC:        return "sync";
        case FS_META_FSYNC:       return "fsync";
        default:                  return "unknown";
    }
}

bool FSMetadataCollector::init(const nlohmann::json& cfg, CollectorInitContext& /*context*/) {
    include_process_details = !cfg.contains("include_process_details") ||
        cfg["include_process_details"].get<std::string>() == "true";

    // 默认启用 eBPF（不再提供 use_ebpf 开关）
    if (!init_ebpf()) {
        spdlog::error("FSMetadataCollector: init ebpf error");
        deinit_ebpf();
        return false;
    }
    return true;
}

bool FSMetadataCollector::init_ebpf() {
    auto path = EbpfCommon::resolve_bpf_obj("fs_metadata.bpf.o");
    if (path.empty()) return false;
    // 复用共享 pinned pid2job / cgroup2job（对标 new_io）
    bpf_obj_ = EbpfCommon::load_bpf_obj_pinned(path, bpf_links_, JOBLENS_BPF_PIN_ROOT,
                                               monitor_io::validateTracepoints);
    if (!bpf_obj_ || !selection_.bind(bpf_obj_)) {
        spdlog::error("FSMetadataCollector: failed to load eBPF object from {}", path);
        return false;
    }
    spdlog::info("FSMetadataCollector: eBPF loaded, {} links attached", bpf_links_.size());
    return true;
}

void FSMetadataCollector::deinit_ebpf() {
    selection_ = {};
    EbpfCommon::unload_bpf_obj(bpf_obj_, bpf_links_);
    bpf_obj_ = nullptr;
}

void FSMetadataCollector::deinit() noexcept {
    deinit_ebpf();
    last_proc_op_calls_.clear();
    last_proc_op_errors_.clear();
    last_job_op_calls_.clear();
    last_job_op_errors_.clear();
    last_job_time_.clear();
    spdlog::info("FSMetadataCollector deinit");
}

void FSMetadataCollector::refresh_dump_cache_if_needed() {
    auto now = steady_clock::now();
    auto elapsed = duration_cast<milliseconds>(now - last_dump_time_).count();
    if (elapsed < DUMP_TTL_MS && !dump_keys_.empty()) return;

    std::vector<fs_meta_key> keys;
    std::vector<fs_meta_stat> values;
    bool complete = false;
    EbpfCommon::lookup_hashmap_batch<fs_meta_key, fs_meta_stat>(
        bpf_obj_, fs_meta_map_name, keys, values, 1024, &complete);
    dump_keys_ = std::move(keys);
    dump_vals_ = std::move(values);
    dump_complete_ = complete;
    last_dump_time_ = complete ? now : steady_clock::time_point{};
}

JobFSMetaStat FSMetadataCollector::sample_job(const Job& job) {
    JobFSMetaStat result;
    result.job_id = job.JobID;
    result.coverage_state = "observed";
    result.data_quality = "observed";

    // pid2job / cgroup2job 由 JobRegistry + 内核 fork/exit hook 统一维护, 本处只读。

    // 1. Job 级按 op 聚合 + 时延直方图（按 job_id 直接切片）
    for (uint32_t op = 0; op < FS_META_MAX; ++op) {
        // Job 级 op 计数
        fs_meta_job_key jkey{};
        jkey.job_id = job.JobID;
        jkey.op = op;
        auto jval = EbpfCommon::lookup_hashmap_elem<fs_meta_job_key, fs_meta_stat>(
            bpf_obj_, fs_meta_job_map_name, jkey);
        if (jval.has_value() && jval->calls > 0) {
            const auto& v = jval.value();
            FSMetaOpCounters oc{};
            oc.op_id = op;
            oc.op_name = op_name_from_id(op);
            oc.calls = v.calls;
            oc.success = v.success;
            oc.errors = v.errors;
            oc.last_errno = v.last_errno;
            oc.total_latency_ns = v.total_latency_ns;
            oc.max_latency_ns = v.max_latency_ns;
            result.job_ops[op] = oc;
            result.job_metadata_ops_total += v.calls;
        }

        // Job 级各 op 的时延直方图（逐桶查询）
        FSMetaLatencyHist hist{};
        bool any = false;
        for (uint32_t b = 0; b < FS_META_LATENCY_BUCKETS; ++b) {
            fs_meta_latency_key lk{};
            lk.job_id = job.JobID;
            lk.op = op;
            lk.bucket = b;
            if (auto c = EbpfCommon::lookup_hashmap_elem<fs_meta_latency_key, u64>(
                    bpf_obj_, fs_meta_latency_map_name, lk)) {
                hist.hist[b] = *c;
                any = true;
            }
        }
        if (any) {
            result.job_latency[op] = hist;
        }
    }

    // 2. 刷新周期缓存 + 按 Job 切片聚合进程（含短命进程）
    if (include_process_details) {
        refresh_dump_cache_if_needed();
        if (!dump_complete_) {
            result.coverage_state = "partial";
            result.data_quality = "partial";
        }
        for (size_t i = 0; i < dump_keys_.size(); ++i) {
            if (dump_keys_[i].job_id != job.JobID) continue;
            pid_t pid = static_cast<pid_t>(dump_keys_[i].pid);
            uint32_t op = dump_keys_[i].op;
            const fs_meta_stat& s = dump_vals_[i];
            if (s.calls == 0) continue;

            auto& proc = result.processes[pid];
            proc.pid = pid;

            FSMetaOpCounters oc{};
            oc.op_id = op;
            oc.op_name = op_name_from_id(op);
            oc.calls = s.calls;
            oc.success = s.success;
            oc.errors = s.errors;
            oc.last_errno = s.last_errno;
            oc.total_latency_ns = s.total_latency_ns;
            oc.max_latency_ns = s.max_latency_ns;
            proc.ops[op] = oc;
            proc.metadata_ops_total += s.calls;
        }
    }

    if (result.job_metadata_ops_total == 0 && result.processes.empty() &&
        result.coverage_state == "observed") {
        result.coverage_state = "valid_zero";
    }

    // 3. 速率差分（Job 级 + 进程级各 op）
    auto now = steady_clock::now();
    auto it_time = last_job_time_.find(job.JobID);
    double period = 0.0;
    if (it_time != last_job_time_.end()) {
        period = duration<double>(now - it_time->second).count();
        result.collect_period = period;
    }

    auto compute_rate = [period](u64 current, const auto* previous, auto key) -> double {
        if (period <= 0 || previous == nullptr) return 0.0;
        auto it = previous->find(key);
        if (it == previous->end() || current < it->second) return 0.0;
        return static_cast<double>(current - it->second) / period;
    };

    auto job_calls_it = last_job_op_calls_.find(job.JobID);
    auto job_errors_it = last_job_op_errors_.find(job.JobID);
    const auto* previous_job_calls = job_calls_it != last_job_op_calls_.end() ? &job_calls_it->second : nullptr;
    const auto* previous_job_errors = job_errors_it != last_job_op_errors_.end() ? &job_errors_it->second : nullptr;

    for (auto& [op, oc] : result.job_ops) {
        oc.calls_rate = compute_rate(oc.calls, previous_job_calls, op);
        oc.error_rate = compute_rate(oc.errors, previous_job_errors, op);
        result.job_metadata_ops_rate += oc.calls_rate;
    }

    auto proc_calls_job_it = last_proc_op_calls_.find(job.JobID);
    auto proc_errors_job_it = last_proc_op_errors_.find(job.JobID);
    for (auto& [pid, proc] : result.processes) {
        const std::unordered_map<uint32_t, u64>* previous_proc_calls = nullptr;
        const std::unordered_map<uint32_t, u64>* previous_proc_errors = nullptr;
        if (proc_calls_job_it != last_proc_op_calls_.end()) {
            auto it = proc_calls_job_it->second.find(pid);
            if (it != proc_calls_job_it->second.end()) previous_proc_calls = &it->second;
        }
        if (proc_errors_job_it != last_proc_op_errors_.end()) {
            auto it = proc_errors_job_it->second.find(pid);
            if (it != proc_errors_job_it->second.end()) previous_proc_errors = &it->second;
        }
        for (auto& [op, oc] : proc.ops) {
            oc.calls_rate = compute_rate(oc.calls, previous_proc_calls, op);
            oc.error_rate = compute_rate(oc.errors, previous_proc_errors, op);
            proc.metadata_ops_rate += oc.calls_rate;
        }
    }

    // Build all rate baselines before replacing any previous sample.
    std::unordered_map<uint32_t, u64> current_job_calls, current_job_errors;
    std::unordered_map<pid_t, std::unordered_map<uint32_t, u64>> current_proc_calls, current_proc_errors;
    for (const auto& [op, oc] : result.job_ops) {
        current_job_calls[op] = oc.calls;
        current_job_errors[op] = oc.errors;
    }
    for (const auto& [pid, proc] : result.processes) {
        auto& proc_calls = current_proc_calls[pid];
        auto& proc_errors = current_proc_errors[pid];
        for (const auto& [op, oc] : proc.ops) {
            proc_calls[op] = oc.calls;
            proc_errors[op] = oc.errors;
        }
    }
    last_job_time_[job.JobID] = now;
    if (current_job_calls.empty()) {
        last_job_op_calls_.erase(job.JobID);
        last_job_op_errors_.erase(job.JobID);
    } else {
        last_job_op_calls_[job.JobID] = std::move(current_job_calls);
        last_job_op_errors_[job.JobID] = std::move(current_job_errors);
    }
    if (current_proc_calls.empty()) {
        last_proc_op_calls_.erase(job.JobID);
        last_proc_op_errors_.erase(job.JobID);
    } else {
        last_proc_op_calls_[job.JobID] = std::move(current_proc_calls);
        last_proc_op_errors_[job.JobID] = std::move(current_proc_errors);
    }

    return result;
}

std::vector<OutputChannel> FSMetadataCollector::output_channels() const {
    return {
        {"document", OutputKind::Document},
        {"text", OutputKind::Text},
        {"metrics", OutputKind::Metrics}
    };
}

nlohmann::json FSMetadataCollector::to_document(const JobFSMetaStat& s) const {
    using json = nlohmann::json;
    json j;
    j["job_id"] = s.job_id;
    j["collect_period"] = s.collect_period;
    j["coverage_state"] = s.coverage_state;
    j["data_quality"] = s.data_quality;
    j["job_metadata_ops_total"] = s.job_metadata_ops_total;
    j["job_metadata_ops_rate"] = s.job_metadata_ops_rate;
    j["job_ops"] = json::array();
    for (const auto& [op, oc] : s.job_ops) {
        json oj;
        oj["op_id"] = oc.op_id;
        oj["op_name"] = oc.op_name;
        oj["calls"] = oc.calls;
        oj["calls_rate"] = oc.calls_rate;
        oj["error_rate"] = oc.error_rate;
        oj["success"] = oc.success;
        oj["errors"] = oc.errors;
        oj["last_errno"] = oc.last_errno;
        oj["total_latency_ns"] = oc.total_latency_ns;
        oj["max_latency_ns"] = oc.max_latency_ns;
        auto it = s.job_latency.find(op);
        if (it != s.job_latency.end()) {
            oj["latency_hist"] = std::vector<u64>(std::begin(it->second.hist), std::end(it->second.hist));
        }
        j["job_ops"].push_back(std::move(oj));
    }
    j["processes"] = json::array();
    for (const auto& [pid, p] : s.processes) {
        json pj;
        pj["pid"] = p.pid;
        pj["metadata_ops_total"] = p.metadata_ops_total;
        pj["metadata_ops_rate"] = p.metadata_ops_rate;
        pj["ops"] = json::array();
        for (const auto& [op, oc] : p.ops) {
            pj["ops"].push_back({
                {"op_id", oc.op_id}, {"op_name", oc.op_name},
                {"calls", oc.calls}, {"calls_rate", oc.calls_rate},
                {"error_rate", oc.error_rate},
                {"success", oc.success}, {"errors", oc.errors},
                {"last_errno", oc.last_errno},
                {"total_latency_ns", oc.total_latency_ns},
                {"max_latency_ns", oc.max_latency_ns}
            });
        }
        j["processes"].push_back(std::move(pj));
    }
    return j;
}

std::string FSMetadataCollector::to_text(const JobFSMetaStat& s) const {
    std::ostringstream out;
    out << "FSMetadataCollector job_id=" << s.job_id
        << " collect_period=" << s.collect_period
        << " metadata_ops_total=" << s.job_metadata_ops_total
        << " metadata_ops_rate=" << s.job_metadata_ops_rate
        << '\n';
    for (const auto& [op, oc] : s.job_ops) {
        out << "FSMetadataCollector job_op"
            << " job_id=" << s.job_id
            << " op=" << oc.op_name
            << " calls=" << oc.calls
            << " calls_rate=" << oc.calls_rate
            << " error_rate=" << oc.error_rate
            << " success=" << oc.success
            << " errors=" << oc.errors
            << " last_errno=" << oc.last_errno
            << " total_latency_ns=" << oc.total_latency_ns
            << " max_latency_ns=" << oc.max_latency_ns
            << '\n';
    }
    for (const auto& [op, hist] : s.job_latency) {
        for (size_t b = 0; b < FS_META_LATENCY_BUCKETS; ++b) {
            if (hist.hist[b] == 0) continue;
            out << "FSMetadataCollector latency_bucket"
                << " job_id=" << s.job_id
                << " op=" << op_name_from_id(op)
                << " bucket=" << b
                << " count=" << hist.hist[b]
                << '\n';
        }
    }
    for (const auto& [pid, p] : s.processes) {
        for (const auto& [op, oc] : p.ops) {
            out << "FSMetadataCollector process_op"
                << " job_id=" << s.job_id
                << " pid=" << p.pid
                << " op=" << oc.op_name
                << " calls=" << oc.calls
                << " calls_rate=" << oc.calls_rate
                << " error_rate=" << oc.error_rate
                << " success=" << oc.success
                << " errors=" << oc.errors
                << " last_errno=" << oc.last_errno
                << " total_latency_ns=" << oc.total_latency_ns
                << " max_latency_ns=" << oc.max_latency_ns
                << '\n';
        }
    }
    return out.str();
}

MetricBatch FSMetadataCollector::to_metrics(const JobFSMetaStat& s) const {
    MetricBatch ret;
    ret.samples.reserve(s.processes.size() * 4 + 4);
    uint64_t job_errors = 0;
    double job_errors_per_sec = 0.0;
    for (const auto& [op, counters] : s.job_ops) {
        (void)op;
        job_errors += counters.errors;
        job_errors_per_sec += counters.error_rate;
    }
    const std::vector<MetricLabel> job_labels{{"pid", "0"}};
    ret.samples.push_back({"job_fs_metadata_ops_total", MetricType::Counter,
        "Total filesystem metadata operations", job_labels,
        static_cast<double>(s.job_metadata_ops_total)});
    ret.samples.push_back({"job_fs_metadata_ops_per_sec", MetricType::Gauge,
        "Filesystem metadata operations per second", job_labels,
        s.job_metadata_ops_rate});
    ret.samples.push_back({"job_fs_metadata_errors_total", MetricType::Counter,
        "Total filesystem metadata errors", job_labels,
        static_cast<double>(job_errors)});
    ret.samples.push_back({"job_fs_metadata_errors_per_sec", MetricType::Gauge,
        "Filesystem metadata errors per second", job_labels,
        job_errors_per_sec});

    for (const auto& [pid, process] : s.processes) {
        uint64_t total_errors = 0;
        double errors_per_sec = 0.0;
        for (const auto& [op, counters] : process.ops) {
            (void)op;
            total_errors += counters.errors;
            errors_per_sec += counters.error_rate;
        }
        const std::vector<MetricLabel> labels{{"pid", std::to_string(pid)}};
        ret.samples.push_back({"job_fs_metadata_ops_total", MetricType::Counter,
            "Total filesystem metadata operations", labels,
            static_cast<double>(process.metadata_ops_total)});
        ret.samples.push_back({"job_fs_metadata_ops_per_sec", MetricType::Gauge,
            "Filesystem metadata operations per second", labels,
            process.metadata_ops_rate});
        ret.samples.push_back({"job_fs_metadata_errors_total", MetricType::Counter,
            "Total filesystem metadata errors", labels,
            static_cast<double>(total_errors)});
        ret.samples.push_back({"job_fs_metadata_errors_per_sec", MetricType::Gauge,
            "Filesystem metadata errors per second", labels, errors_per_sec});
    }
    return ret;
}

CollectOutcome FSMetadataCollector::collect(const Job& job, OutputContext& output) {
    if (!output.enabled("document") && !output.enabled("text") && !output.enabled("metrics")) return {};
    const auto stat = sample_job(job);
    if (output.enabled("document")) output.emit("document", Document{to_document(stat)});
    if (output.enabled("text")) output.emit("text", Text{to_text(stat)});
    if (output.enabled("metrics")) output.emit("metrics", to_metrics(stat));
    return {};
}
