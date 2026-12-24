#include "collector/cpumem_collector.hpp"
#include "core/collector_execution_context.hpp"
#include "core/liveness.hpp"
#include <cerrno>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <iostream>
#include <map>
#include <signal.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

static bool init_collector(CPUMemCollector& collector, const nlohmann::json& cfg)
{
    NullSourceRegistrar registrar;
    CollectorInitContext context(CollectorScope::Job, registrar);
    return collector.init(cfg, context);
}

static std::string denied_stat;
static int denied_stat_errno = EACCES;
static std::map<std::string, std::string> fake_files;   // 目标 /proc 路径 -> 伪造文件路径
static std::map<std::string, int> fake_file_fds;
static std::map<std::string, int> fake_opens;           // 目标 /proc 路径被读取的次数
static unsigned clock_queries = 0, core_queries = 0;

static std::string stat_path(pid_t pid) {
    return "/proc/" + std::to_string(pid) + "/stat";
}

static std::string status_path(pid_t pid) {
    return "/proc/" + std::to_string(pid) + "/status";
}

static std::string rollup_path(pid_t pid) {
    return "/proc/" + std::to_string(pid) + "/smaps_rollup";
}

static std::string smaps_path(pid_t pid) {
    return "/proc/" + std::to_string(pid) + "/smaps";
}

// 为某个 /proc 路径登记伪造内容；同一目标后续调用原地重写文件。
static void write_fake_stat(const std::string& target, const std::string& content) {
    auto it = fake_file_fds.find(target);
    int fd;
    if (it == fake_file_fds.end()) {
        char tmpl[] = "/tmp/jl_fake_stat_XXXXXX";
        fd = mkstemp(tmpl);
        if (fd < 0) throw std::runtime_error("mkstemp failed");
        fake_file_fds[target] = fd;
        fake_files[target] = tmpl;
    } else {
        fd = it->second;
    }
    if (ftruncate(fd, 0) != 0 || lseek(fd, 0, SEEK_SET) != 0 ||
        write(fd, content.data(), content.size()) != static_cast<ssize_t>(content.size()))
        throw std::runtime_error("cannot rewrite fake stat");
}

static std::string make_stat_line(pid_t pid, const std::string& comm,
                                  unsigned long long utime, unsigned long long stime,
                                  unsigned long long starttime) {
    std::ostringstream os;
    os << pid << " (" << comm << ") S 1 2 3 4 5 0 0 0 0 0 "
       << utime << " " << stime << " 0 0 20 0 1 0 " << starttime
       << " 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0";
    return os.str() + "\n";
}

// 带子进程累计量的 /proc/<pid>/stat：cutime/cstime 是已被回收子进程的 CPU 时间。
static std::string make_stat_line_with_children(pid_t pid, const std::string& comm,
                                                unsigned long long utime, unsigned long long stime,
                                                unsigned long long cutime, unsigned long long cstime,
                                                unsigned long long starttime) {
    std::ostringstream os;
    os << pid << " (" << comm << ") S 1 2 3 4 5 0 0 0 0 0 "
       << utime << " " << stime << " " << cutime << " " << cstime
       << " 20 0 1 0 " << starttime
       << " 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0";
    return os.str() + "\n";
}

static std::string make_status_line(unsigned long long rss_kb, unsigned long long vm_kb,
                                    unsigned long long hwm_kb, unsigned long long swap_kb,
                                    int threads) {
    std::ostringstream os;
    os << "Name:\tworker\n"
       << "VmPeak:\t" << vm_kb << " kB\n"
       << "VmSize:\t" << vm_kb << " kB\n"
       << "VmHWM:\t" << hwm_kb << " kB\n"
       << "VmRSS:\t" << rss_kb << " kB\n"
       << "RssAnon:\t" << rss_kb << " kB\n"
       << "VmSwap:\t" << swap_kb << " kB\n"
       << "Threads:\t" << threads << "\n";
    return os.str();
}

// smaps_rollup 只有一组聚合行，Pss_* 子项不能被计入顶层 Pss。
static std::string make_rollup_line(unsigned long long pss_kb) {
    std::ostringstream os;
    os << "00400000-7ffc0000 r-xp 00000000 08:01 1 /usr/bin/worker\n"
       << "Rss:\t\t" << pss_kb * 2 << " kB\n"
       << "Pss:\t\t" << pss_kb << " kB\n"
       << "Pss_Anon:\t" << pss_kb / 2 << " kB\n"
       << "Pss_File:\t" << pss_kb / 2 << " kB\n"
       << "Pss_Shmem:\t0 kB\n"
       << "Swap:\t\t0 kB\n";
    return os.str();
}

// 逐 VMA 的 smaps：每个映射各有一条 Pss 行，降级路径需要把它们累加。
static std::string make_smaps_body(unsigned long long pss_a, unsigned long long pss_b) {
    std::ostringstream os;
    os << "00400000-00401000 r-xp 00000000 08:01 1 /usr/bin/worker\n"
       << "Size:\t4 kB\nRss:\t4 kB\nPss:\t" << pss_a << " kB\nPss_Anon:\t0 kB\n\n"
       << "7f000000-7f001000 rw-p 00000000 00:00 0 [heap]\n"
       << "Size:\t4 kB\nRss:\t4 kB\nPss:\t" << pss_b << " kB\nPss_Anon:\t" << pss_b << " kB\n\n";
    return os.str();
}

// 伪造 /proc/stat 第一行：read_system_cpu 求和该行所有数值字段。
static std::string make_proc_stat_line(unsigned long long total) {
    std::ostringstream os;
    os << "cpu  " << total << " 0 0 0 0 0 0 0 0 0\n";
    return os.str();
}

// 拦截 fopen64：命中伪造表的 /proc 路径读伪造文件，denied_stat 命中则模拟 EACCES，
// 其余一律走真实 procfs。
extern "C" FILE* fopen64(const char* path, const char* mode) {
    using Open = FILE* (*)(const char*, const char*);
    static const auto real_open = reinterpret_cast<Open>(dlsym(RTLD_NEXT, "fopen64"));
    if (!denied_stat.empty() && denied_stat == path) {
        errno = denied_stat_errno;
        return nullptr;
    }
    const auto it = fake_files.find(path ? std::string(path) : std::string());
    if (it != fake_files.end()) {
        ++fake_opens[path];
        return real_open(it->second.c_str(), mode);
    }
    return real_open(path, mode);
}

extern "C" long __real_sysconf(int);
extern "C" long __wrap_sysconf(int name) {
    if (name == _SC_CLK_TCK) ++clock_queries;
    if (name == _SC_NPROCESSORS_ONLN) ++core_queries;
    return __real_sysconf(name);
}

// 访问私有基线表，用于验证陈旧 PID 基线的清理行为。
struct CPUMemCollectorTestAccess {
    static nlohmann::json profile(CPUMemCollector& collector, const Job& job, uint64_t ticket,
                                  ObservationWindow& window, nlohmann::json& persistent) {
        CPUMemCollector::ProfileSnapshot snapshot;
        snapshot.ticket = ticket;
        snapshot.execution_id = job.profile_execution_id;
        persistent = collector.to_document(collector.sample_job(job, &snapshot));
        return collector.profile_document(job.JobID, std::move(snapshot), window);
    }
    static void insert_stale(CPUMemCollector& collector, int pid,
                             const std::chrono::steady_clock::time_point& seen) {
        collector.pid_state_dict[pid].last_seen = seen;
    }
    static bool has(const CPUMemCollector& collector, int pid) {
        return collector.pid_state_dict.count(pid) != 0;
    }
    static size_t size(const CPUMemCollector& collector) {
        return collector.pid_state_dict.size();
    }
    static void reset_prune_clock(CPUMemCollector& collector) { collector.last_prune_ = {}; }
    static void prune_now(CPUMemCollector& collector) {
        collector.prune_stale_pid_states(std::chrono::steady_clock::now());
    }
    static size_t job_peaks(const CPUMemCollector& collector) {
        return collector.job_peak_map.size();
    }
    static bool uses_rollup(const CPUMemCollector& collector) {
        return collector.pss_mode == CPUMemCollector::PssMode::Rollup;
    }
    static void force_smaps_mode(CPUMemCollector& collector) {
        collector.pss_mode = CPUMemCollector::PssMode::Smaps;
    }
    static int pss_cap(const CPUMemCollector& collector) {
        return collector.pss_max_processes;
    }
};

static const CPUMemInfo& summary_of(const std::vector<CPUMemInfo>& infos) {
    for (const auto& info : infos) {
        if (info.pid == 0) return info;
    }
    throw std::runtime_error("summary record missing");
}

static const CPUMemInfo& record_of(const std::vector<CPUMemInfo>& infos, pid_t pid) {
    for (const auto& info : infos) {
        if (info.pid == pid) return info;
    }
    throw std::runtime_error("process record missing");
}

static void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

static void mark(const std::string& value) {
    const auto line = value + '\n';
    require(write(STDERR_FILENO, line.data(), line.size()) == static_cast<ssize_t>(line.size()),
            "cannot write phase marker");
}

struct Child {
    pid_t pid = fork();
    Child() {
        require(pid >= 0, "fork failed");
        if (pid == 0) { for (;;) pause(); }
    }
    ~Child() { if (pid > 0) { kill(pid, SIGTERM); waitpid(pid, nullptr, 0); } }
};

static void check_profile() {
    using Clock = std::chrono::steady_clock;
    Child child;
    const auto boot = read_boot_id();
    const auto start = read_process_start_ticks(child.pid).value();
    Job job;
    job.JobID = 42;
    job.profile_execution_id = "first";
    job.execution.manager = {getpid(), read_process_start_ticks(getpid()).value(), boot};
    job.execution.pid_identities = {{child.pid, start, boot}};
    CPUMemCollector collector;
    require(init_collector(collector, {{"summary", true}, {"pss", false}}), "profile init failed");
    ObservationWindow window;
    nlohmann::json persistent;
    auto observe = [&](uint64_t ticket) {
        return CPUMemCollectorTestAccess::profile(collector, job, ticket, window, persistent);
    };
    const auto begin = Clock::now();
    auto first = observe(1);
    require(first.at("process_data").at(0).at("pid") == child.pid &&
            !first.at("process_data").at(0).contains("cpuPercent") &&
            first.at("process_data").at(0).at("pss_state") == "disabled" &&
            first.at("process_data").at(0).at("data_quality") == "observed" &&
            !first.at("summary").contains("cpuPercent") &&
            persistent.at("summary").at("cpuPercent") == 0.0 &&
            window.begin >= begin && window.end >= window.begin && window.end <= Clock::now(),
            "first live profile must have a true snapshot window and no rate");
    auto& member = job.execution.pid_identities.front();
    member.boot_id = "other-boot";
    require(observe(1).is_null(), "foreign boot was accepted");
    member.boot_id = boot;
    ++member.start_ticks;
    require(observe(1).is_null(), "reused PID was accepted");
    member.start_ticks = start;

    const auto cores = __real_sysconf(_SC_NPROCESSORS_ONLN);
    auto sample = [&](unsigned long long total, unsigned long long user, unsigned long long children,
                      uint64_t ticket = 1) {
        write_fake_stat("/proc/stat", make_proc_stat_line(total));
        write_fake_stat(stat_path(child.pid),
                        make_stat_line_with_children(child.pid, "worker", user, 0, children, 0, start));
        return observe(ticket);
    };
    require(!sample(100, 10, 0).at("summary").contains("cpuPercent"), "gap reused CPU baseline");
    const auto baseline = window;
    const auto rate = sample(500, 20, 90);
    require(rate.at("online_cpus") == cores && rate.at("system_cpu_ticks") == 500 &&
            rate.at("process_data").at(0).at("cpuPercent") == 25.0 * cores &&
            rate.at("summary").at("cpuPercent") == 25.0 * cores &&
            window.begin == baseline.begin && window.end > baseline.end,
            "profile rate omitted children, used wrong system ticks or failed to include baseline");
    require(sample(600, 20, 90).at("summary").at("cpuPercent") == 0.0 &&
            window.begin > baseline.end, "idle rate was omitted or observation window chained");
    require(!sample(700, 10, 120).at("summary").contains("cpuPercent"),
            "one regressing CPU counter was hidden by a growing total");
    require(!sample(700, 20, 120).at("summary").contains("cpuPercent"), "zero denominator accepted");
    require(!sample(800, 30, 120, 2).at("summary").contains("cpuPercent") &&
            persistent.at("summary").at("cpuPercent") == 10.0 * cores,
            "subscription replacement reused a rate or reset persistent data");
    job.profile_execution_id = "replacement";
    require(!sample(900, 40, 120, 2).at("summary").contains("cpuPercent"),
            "CPU rate crossed an execution boundary");
    collector.on_job_removed(job);
    require(!sample(1000, 50, 120, 2).at("summary").contains("cpuPercent"),
            "CPU rate survived collector detachment");
    collector.deinit();
    for (const auto& [path, fd] : fake_file_fds) {
        close(fd);
        unlink(fake_files.at(path).c_str());
    }
    fake_files.clear();
    fake_file_fds.clear();
}

int main() {
    spdlog::set_level(spdlog::level::warn);
    try {
        const double cores = static_cast<double>(__real_sysconf(_SC_NPROCESSORS_ONLN));
        const bool pss_supported = access("/proc/self/smaps_rollup", F_OK) == 0 ||
                                   access("/proc/self/smaps", F_OK) == 0;
        Child child;
        CPUMemCollector collector;
        require(init_collector(collector, {}), "collector init failed");
        for (const auto& channel : collector.output_channels()) {
            require(channel.carries_observation_window == (channel.name == "document"),
                    "only CPU documents must advertise an observation window");
        }
        Job job;
        job.JobID = 7;
        set_pids(job, {getpid(), child.pid});
        std::string expected_name;
        for (const auto* phase : {"first", "second"}) {
            const auto before_cores = core_queries;
            mark(std::string("CPUMEM_BEGIN ") + phase);
            const auto infos = collector.sample_job(job);
            mark(std::string("CPUMEM_END ") + phase);
            require(infos.size() == 2, "live processes missing");
            for (const auto& info : infos) {
                require(!info.name.empty() && info.hz > 0 && info.mem_rss_kb > 0 &&
                        std::isfinite(info.cpuPercent), "real proc sample invalid");
                require(info.process_state != '?' && info.data_quality == "observed",
                        "real proc evidence state missing");
                require(info.pss_state == (pss_supported ? "observed" : "unsupported"),
                        "PSS state does not describe runtime capability");
                require(info.cpuPercent >= 0.0 && info.cpuPercent <= 100.0 * cores,
                        "cpuPercent outside physical machine range");
                if (pss_supported) {
                    require(info.mem_pss_kb >= 0 && info.mem_pss_kb <= info.mem_rss_kb,
                            "real PSS sample outside [0, RSS]");
                } else {
                    require(info.mem_pss_kb == -1, "PSS unavailable but a value was reported");
                }
                if (info.pid == child.pid) expected_name = info.name;
            }
            require(core_queries - before_cores == 1, "online core count queried more than once per Job");
        }
        require(clock_queries == 1, "CLK_TCK was not cached across samples");
        denied_stat = "/proc/" + std::to_string(child.pid) + "/stat";
        mark("CPUMEM_BEGIN fallback");
        const auto fallback = collector.sample_job(job);
        mark("CPUMEM_END fallback");
        require(fallback.size() == 2, "stat failure discarded a live process");
        for (const auto& info : fallback) {
            if (info.pid == child.pid) {
                require(info.name == expected_name && info.utime == 0 && info.starttime == 0 &&
                        info.mem_rss_kb > 0, "comm fallback or status collection changed after stat failure");
            }
        }
        denied_stat.clear();
        // Invalid UTF-8 is accepted as a JSON string but dump() rejects it.
        // With trace disabled, the ES parser must leave serialization to the writer.
        CPUMemInfo raw_name;
        raw_name.pid = getpid();
        raw_name.name = std::string(1, static_cast<char>(0xff));
        const auto json = collector.to_document(std::vector<CPUMemInfo>{raw_name});
        require(json.at("process_data").at(0).at("name").get<std::string>() == raw_name.name,
                "disabled trace changed the raw process name");
        collector.deinit();

        Child reused_child;
        CPUMemCollector reuse_collector;
        require(init_collector(reuse_collector, {}), "reuse collector init failed");
        Job reuse_job;
        reuse_job.JobID = 8;
        set_pids(reuse_job, {reused_child.pid});

        write_fake_stat(stat_path(reused_child.pid), make_stat_line(reused_child.pid, "ps", 3, 15, 111));
        mark("CPUMEM_BEGIN reuse_old");
        const auto old_infos = reuse_collector.sample_job(reuse_job);
        mark("CPUMEM_END reuse_old");
        require(old_infos.size() == 1 && std::isfinite(old_infos.front().cpuPercent) &&
                old_infos.front().cpuPercent < 10000.0, "old process sample invalid");

        usleep(50000);
        write_fake_stat(stat_path(reused_child.pid), make_stat_line(reused_child.pid, "appinit", 1, 1, 222));
        mark("CPUMEM_BEGIN reuse_new");
        const auto new_infos = reuse_collector.sample_job(reuse_job);
        mark("CPUMEM_END reuse_new");
        require(new_infos.size() == 1, "reused process sample missing");
        require(new_infos.front().cpuPercent == 0.0, "PID reuse underflow was not neutralized");

        usleep(50000);
        write_fake_stat(stat_path(reused_child.pid), make_stat_line(reused_child.pid, "appinit", 0, 0, 222));
        mark("CPUMEM_BEGIN reuse_regress");
        const auto regressed = reuse_collector.sample_job(reuse_job);
        mark("CPUMEM_END reuse_regress");
        require(regressed.size() == 1 && regressed.front().cpuPercent == 0.0,
                "CPU counter regression underflow was not neutralized");

        usleep(50000);
        write_fake_stat(stat_path(reused_child.pid), make_stat_line(reused_child.pid, "appinit", 10, 5, 222));
        mark("CPUMEM_BEGIN reuse_grow");
        const auto grown = reuse_collector.sample_job(reuse_job);
        mark("CPUMEM_END reuse_grow");
        require(grown.size() == 1 && grown.front().cpuPercent > 0.0 &&
                std::isfinite(grown.front().cpuPercent) && grown.front().cpuPercent < 100000.0,
                "normal CPU growth regressed after baseline reset");
        reuse_collector.deinit();
        fake_files.clear();
        fake_file_fds.clear();

        // 多作业共享同一个采集器实例：调度器在一个 tick 内对 A、B 依次 collect()，
        // 而 /proc/stat 在两次调用之间只会前进 ε（真实系统里就是前一个作业的采集耗时）。
        // 回归点：若系统总 jiffies 基线是实例级共享的，B 的 Δproc（覆盖整个 tick）会被
        // 除以近零的 Δtotal，cpuPercent 被放大数千倍。
        {
            Child workerA, workerB;
            write_fake_stat(stat_path(workerA.pid), make_stat_line(workerA.pid, "workerA", 100, 0, 601));
            write_fake_stat(stat_path(workerB.pid), make_stat_line(workerB.pid, "workerB", 100, 0, 602));
            CPUMemCollector multi;
            require(init_collector(multi, {}), "multi-job collector init failed");
            Job jobA;
            jobA.JobID = 11;
            set_pids(jobA, {workerA.pid});
            Job jobB;
            jobB.JobID = 12;
            set_pids(jobB, {workerB.pid});

            const unsigned long long t0 = 1000000000ULL;
            const unsigned long long tick = 500ULL * static_cast<unsigned long long>(cores);  // 5s @ HZ=100

            // tick1：为两个作业各自建立基线，首采样输出 0
            write_fake_stat("/proc/stat", make_proc_stat_line(t0));
            mark("CPUMEM_BEGIN multi_tick1");
            (void)multi.sample_job(jobA);
            (void)multi.sample_job(jobB);
            mark("CPUMEM_END multi_tick1");

            // tick2：jobA 采样前系统前进整个 tick，Δproc=50 jiffies → 期望 10%
            write_fake_stat(stat_path(workerA.pid), make_stat_line(workerA.pid, "workerA", 150, 0, 601));
            write_fake_stat("/proc/stat", make_proc_stat_line(t0 + tick));
            mark("CPUMEM_BEGIN multi_tick2_a");
            const auto a2 = multi.sample_job(jobA);
            mark("CPUMEM_END multi_tick2_a");
            require(a2.size() == 1 && std::abs(a2.front().cpuPercent - 10.0) < 0.5,
                    "jobA cpuPercent does not match its sampling interval");

            // jobB 采样前系统只前进 1 jiffy：正确实现仍应得到 ~10%，共享基线会得到 5000*cores
            write_fake_stat(stat_path(workerB.pid), make_stat_line(workerB.pid, "workerB", 150, 0, 602));
            write_fake_stat("/proc/stat", make_proc_stat_line(t0 + tick + 1));
            mark("CPUMEM_BEGIN multi_tick2_b");
            const auto b2 = multi.sample_job(jobB);
            mark("CPUMEM_END multi_tick2_b");
            require(b2.size() == 1, "jobB sample missing");
            require(std::abs(b2.front().cpuPercent - 10.0) < 0.5,
                    "jobB cpuPercent inflated by cross-job shared system baseline");
            require(b2.front().cpuPercent <= 100.0 * cores, "jobB cpuPercent exceeds machine capacity");
            multi.deinit();
            fake_files.clear();
            fake_file_fds.clear();
        }

        // 超过 TTL 后先确认进程身份：清理已退出/复用的 PID，保留低频采样的存活进程。
        {
            Child worker;
            write_fake_stat(stat_path(worker.pid), make_stat_line(worker.pid, "workerP", 10, 0, 701));
            const unsigned long long t0 = 1000000000ULL;
            const unsigned long long interval = 100ULL * static_cast<unsigned long long>(cores);
            write_fake_stat("/proc/stat", make_proc_stat_line(t0));
            CPUMemCollector pruner;
            require(init_collector(pruner, {}), "prune collector init failed");
            Job prune_job;
            prune_job.JobID = 21;
            set_pids(prune_job, {worker.pid});
            (void)pruner.sample_job(prune_job);
            require(CPUMemCollectorTestAccess::has(pruner, worker.pid), "active pid baseline missing");

            constexpr int kGhostPid = 999999;
            CPUMemCollectorTestAccess::insert_stale(
                pruner, kGhostPid, std::chrono::steady_clock::now() - std::chrono::seconds(600));
            CPUMemCollectorTestAccess::insert_stale(
                pruner, worker.pid, std::chrono::steady_clock::now() - std::chrono::seconds(600));
            const size_t before = CPUMemCollectorTestAccess::size(pruner);

            write_fake_stat(stat_path(worker.pid), make_stat_line(worker.pid, "worker (P)", 20, 0, 701));
            write_fake_stat("/proc/stat", make_proc_stat_line(t0 + interval));
            denied_stat = stat_path(kGhostPid);
            denied_stat_errno = ENOENT;
            CPUMemCollectorTestAccess::reset_prune_clock(pruner);
            mark("CPUMEM_BEGIN prune");
            const auto slow_sample = pruner.sample_job(prune_job);
            mark("CPUMEM_END prune");
            denied_stat.clear();
            denied_stat_errno = EACCES;

            require(CPUMemCollectorTestAccess::size(pruner) < before,
                    "stale pid baseline was not pruned");
            require(!CPUMemCollectorTestAccess::has(pruner, kGhostPid), "stale pid baseline retained");
            require(CPUMemCollectorTestAccess::has(pruner, worker.pid), "live pid baseline was pruned");
            require(slow_sample.size() == 1 && std::abs(slow_sample.front().cpuPercent - 10.0) < 0.01,
                    "slow sampling lost the live process CPU baseline");

            CPUMemCollectorTestAccess::insert_stale(
                pruner, worker.pid, std::chrono::steady_clock::now() - std::chrono::seconds(600));
            write_fake_stat(stat_path(worker.pid), make_stat_line(worker.pid, "worker (P)", 30, 0, 701));
            write_fake_stat("/proc/stat", make_proc_stat_line(t0 + 2 * interval));
            CPUMemCollectorTestAccess::reset_prune_clock(pruner);
            const auto next_slow_sample = pruner.sample_job(prune_job);
            require(next_slow_sample.size() == 1 && std::abs(next_slow_sample.front().cpuPercent - 10.0) < 0.01,
                    "repeated slow sampling lost the live process CPU baseline");

            // 无权限或 stat 解析失败不能确认退出，保留基线供下次检查。
            CPUMemCollectorTestAccess::insert_stale(
                pruner, worker.pid, std::chrono::steady_clock::now() - std::chrono::seconds(600));
            denied_stat = stat_path(worker.pid);
            CPUMemCollectorTestAccess::reset_prune_clock(pruner);
            CPUMemCollectorTestAccess::prune_now(pruner);
            denied_stat.clear();
            require(CPUMemCollectorTestAccess::has(pruner, worker.pid),
                    "permission error was treated as process exit");

            for (const auto* malformed : {"invalid stat\n", "42 (worker)\n", "42 (worker) S 1\n", ""}) {
                write_fake_stat(stat_path(worker.pid), malformed);
                CPUMemCollectorTestAccess::reset_prune_clock(pruner);
                CPUMemCollectorTestAccess::prune_now(pruner);
                require(CPUMemCollectorTestAccess::has(pruner, worker.pid),
                        "malformed stat was treated as process exit");
            }

            // PID 仍存在但 starttime 改变，清理旧进程基线，新进程首采样为 0。
            write_fake_stat(stat_path(worker.pid), make_stat_line(worker.pid, "newWorker", 1, 0, 702));
            CPUMemCollectorTestAccess::reset_prune_clock(pruner);
            CPUMemCollectorTestAccess::prune_now(pruner);
            require(!CPUMemCollectorTestAccess::has(pruner, worker.pid),
                    "expired baseline survived PID reuse");
            const auto reused_sample = pruner.sample_job(prune_job);
            require(reused_sample.size() == 1 && reused_sample.front().cpuPercent == 0.0,
                    "reused PID inherited the old process CPU baseline");
            pruner.deinit();
            require(CPUMemCollectorTestAccess::size(pruner) == 0,
                    "deinit did not release pid baselines");
            fake_files.clear();
            fake_file_fds.clear();
        }

        // 作业级计量口径：peak 取「采样聚合值」的时序 max（而不是各进程峰值之和），
        // 同时覆盖 VmSwap、PSS 聚合与 cutime/cstime 补齐短命子进程 CPU。
        {
            Child a, b;
            CPUMemCollector agg;
            require(init_collector(agg, {{"summary", "true"}}), "summary collector init failed");
            if (access("/proc/self/smaps_rollup", F_OK) == 0) {
                require(CPUMemCollectorTestAccess::uses_rollup(agg),
                        "smaps_rollup capability probe did not pick the fast path");
            }
            Job agg_job;
            agg_job.JobID = 31;
            set_pids(agg_job, {a.pid, b.pid});
            const unsigned long long t0 = 1000000000ULL;
            const unsigned long long tick = 500ULL * static_cast<unsigned long long>(cores);

            // 采样 1：A 10MB/PSS 4MB/swap 1MB，B 20MB/PSS 6MB/swap 2MB；两进程 VmHWM 都是 50MB
            write_fake_stat(stat_path(a.pid), make_stat_line_with_children(a.pid, "a", 0, 0, 0, 0, 811));
            write_fake_stat(stat_path(b.pid), make_stat_line_with_children(b.pid, "b", 0, 0, 0, 0, 812));
            write_fake_stat(status_path(a.pid), make_status_line(10240, 65536, 51200, 1024, 2));
            write_fake_stat(status_path(b.pid), make_status_line(20480, 65536, 51200, 2048, 3));
            write_fake_stat(rollup_path(a.pid), make_rollup_line(4096));
            write_fake_stat(rollup_path(b.pid), make_rollup_line(6144));
            write_fake_stat("/proc/stat", make_proc_stat_line(t0));
            const auto first_sample = agg.sample_job(agg_job);
            require(first_sample.size() == 3, "summary record missing");
            const auto& sum1 = summary_of(first_sample);
            require(sum1.mem_rss_kb == 30720 && sum1.mem_pss_kb == 10240 && sum1.mem_swap_kb == 3072,
                    "summary aggregation of RSS/PSS/VmSwap is wrong");
            require(sum1.mem_peak_rss_kb == 30720 && sum1.mem_peak_pss_kb == 10240 &&
                    sum1.sample_count == 1, "first sample peak is not the aggregated value");
            for (const auto& info : first_sample) {
                if (info.pid != 0) {
                    require(info.mem_peak_rss_kb == 51200, "per-process VmHWM semantics changed");
                }
            }

            // 采样 2：A 40MB/PSS 10MB/swap 4MB + 已回收子进程 90 jiffies；B 30MB/PSS 8MB/swap 3MB
            write_fake_stat(stat_path(a.pid), make_stat_line_with_children(a.pid, "a", 10, 0, 90, 0, 811));
            write_fake_stat(stat_path(b.pid), make_stat_line_with_children(b.pid, "b", 0, 0, 0, 0, 812));
            write_fake_stat(status_path(a.pid), make_status_line(40960, 65536, 51200, 4096, 2));
            write_fake_stat(status_path(b.pid), make_status_line(30720, 65536, 51200, 3072, 3));
            write_fake_stat(rollup_path(a.pid), make_rollup_line(10240));
            write_fake_stat(rollup_path(b.pid), make_rollup_line(8192));
            write_fake_stat("/proc/stat", make_proc_stat_line(t0 + tick));
            const auto second_sample = agg.sample_job(agg_job);
            const auto& sum2 = summary_of(second_sample);
            require(sum2.mem_rss_kb == 71680 && sum2.mem_pss_kb == 18432 && sum2.mem_swap_kb == 7168,
                    "second sample aggregation is wrong");
            // 各进程 VmHWM 之和是 100MB，真实作业峰值是两次采样聚合值的 max = 70MB
            require(sum2.mem_peak_rss_kb == 71680, "job peak still sums per-process VmHWM");
            require(sum2.mem_peak_pss_kb == 18432 && sum2.sample_count == 2,
                    "job PSS peak or sample count is wrong");
            require(sum2.cutime == 90 && sum2.cstime == 0,
                    "reaped children CPU was not carried into the job summary");
            require(std::abs(record_of(second_sample, a.pid).cpuPercent - 20.0) < 0.5,
                    "cpuPercent does not include reaped children CPU");

            const auto agg_doc = agg.to_document(second_sample);
            const auto& sum_json = agg_doc.at("summary");
            require(sum_json.at("mem_peak_rss_kb").get<long>() == 71680 &&
                    sum_json.at("mem_pss_kb").get<long>() == 18432 &&
                    sum_json.at("sample_count").get<unsigned long long>() == 2 &&
                    sum_json.contains("cutime") && sum_json.contains("cstime"),
                    "summary JSON lost the job-level accounting fields");
            require(CPUMemCollectorTestAccess::job_peaks(agg) == 1, "job peak state is not per-job");
            agg.deinit();
            require(CPUMemCollectorTestAccess::job_peaks(agg) == 0,
                    "deinit did not release job peak states");
            fake_files.clear();
            fake_file_fds.clear();
        }

        // PSS 开关：关闭后不得再读 smaps_rollup，且输出中省略字段而不是给 0。
        {
            Child c;
            CPUMemCollector no_pss;
            require(init_collector(no_pss, {{"summary", "true"}, {"pss", "false"}}), "pss=false init failed");
            Job no_pss_job;
            no_pss_job.JobID = 32;
            set_pids(no_pss_job, {c.pid});
            write_fake_stat(stat_path(c.pid), make_stat_line_with_children(c.pid, "c", 0, 0, 0, 0, 821));
            write_fake_stat(status_path(c.pid), make_status_line(8192, 65536, 9000, 512, 1));
            write_fake_stat(rollup_path(c.pid), make_rollup_line(4096));
            fake_opens.clear();
            const auto no_pss_sample = no_pss.sample_job(no_pss_job);
            require(fake_opens[rollup_path(c.pid)] == 0, "pss=false still read smaps_rollup");
            require(summary_of(no_pss_sample).mem_pss_kb == -1 &&
                    summary_of(no_pss_sample).mem_peak_pss_kb == -1,
                    "disabled PSS must stay unavailable");
            const auto no_pss_doc = no_pss.to_document(no_pss_sample);
            require(!no_pss_doc.at("summary").contains("mem_pss_kb") &&
                    !no_pss_doc.at("summary").contains("mem_peak_pss_kb"),
                    "unavailable PSS was rendered as a value");
            no_pss.deinit();
            fake_files.clear();
            fake_file_fds.clear();
        }

        // 降级路径：内核无 smaps_rollup 时逐 VMA 累加 smaps 的 Pss 行。
        {
            Child legacy_child;
            CPUMemCollector legacy;
            require(init_collector(legacy, {{"summary", "true"}}), "legacy collector init failed");
            CPUMemCollectorTestAccess::force_smaps_mode(legacy);
            Job legacy_job;
            legacy_job.JobID = 33;
            set_pids(legacy_job, {legacy_child.pid});
            write_fake_stat(stat_path(legacy_child.pid),
                            make_stat_line_with_children(legacy_child.pid, "legacy", 0, 0, 0, 0, 831));
            write_fake_stat(status_path(legacy_child.pid),
                            make_status_line(8192, 65536, 9000, 0, 1));
            write_fake_stat(smaps_path(legacy_child.pid), make_smaps_body(12, 8));
            const auto legacy_sample = legacy.sample_job(legacy_job);
            require(record_of(legacy_sample, legacy_child.pid).mem_pss_kb == 20,
                    "smaps fallback did not accumulate per-VMA Pss");
            require(summary_of(legacy_sample).mem_pss_kb == 20 &&
                    summary_of(legacy_sample).mem_peak_pss_kb == 20,
                    "smaps fallback PSS was not aggregated into the summary");
            legacy.deinit();
            fake_files.clear();
            fake_file_fds.clear();
        }

        // PSS 安全阀：作业进程数超过 pss_max_processes 时整体跳过，不做部分求和。
        {
            Child s1, s2;
            CPUMemCollector capped;
            require(init_collector(capped, {{"summary", "true"}, {"pss_max_processes", "1"}}),
                    "pss_max_processes init failed");
            require(CPUMemCollectorTestAccess::pss_cap(capped) == 1,
                    "pss_max_processes config was not applied");
            Job cap_job;
            cap_job.JobID = 34;
            set_pids(cap_job, {s1.pid, s2.pid});
            write_fake_stat(stat_path(s1.pid), make_stat_line_with_children(s1.pid, "s1", 0, 0, 0, 0, 841));
            write_fake_stat(stat_path(s2.pid), make_stat_line_with_children(s2.pid, "s2", 0, 0, 0, 0, 842));
            write_fake_stat(status_path(s1.pid), make_status_line(4096, 32768, 5000, 0, 1));
            write_fake_stat(status_path(s2.pid), make_status_line(4096, 32768, 5000, 0, 1));
            write_fake_stat(rollup_path(s1.pid), make_rollup_line(2048));
            write_fake_stat(rollup_path(s2.pid), make_rollup_line(2048));
            fake_opens.clear();
            const auto capped_sample = capped.sample_job(cap_job);
            require(fake_opens[rollup_path(s1.pid)] == 0 && fake_opens[rollup_path(s2.pid)] == 0,
                    "over-cap job still read smaps_rollup");
            require(summary_of(capped_sample).mem_pss_kb == -1 &&
                    summary_of(capped_sample).mem_peak_pss_kb == -1,
                    "over-cap job must report no PSS at all");
            for (const auto& info : capped_sample) {
                if (info.pid != 0) {
                    require(info.mem_pss_kb == -1, "over-cap per-process PSS must be absent");
                }
            }
            const auto capped_doc = capped.to_document(capped_sample);
            require(!capped_doc.at("summary").contains("mem_pss_kb"),
                    "over-cap summary rendered a PSS value");
            capped.deinit();

            // 0 = 不限：同一份数据和同一组进程必须重新给出完整 PSS。
            CPUMemCollector uncapped;
            require(init_collector(uncapped, {{"summary", "true"}, {"pss_max_processes", "0"}}),
                    "pss_max_processes=0 init failed");
            const auto uncapped_sample = uncapped.sample_job(cap_job);
            require(summary_of(uncapped_sample).mem_pss_kb == 4096,
                    "pss_max_processes=0 must mean unlimited");
            require(CPUMemCollectorTestAccess::pss_cap(uncapped) == 0,
                    "pss_max_processes=0 was not accepted");
            uncapped.deinit();
            fake_files.clear();
            fake_file_fds.clear();
        }

        check_profile();
        std::cout << "PASS CPUMem verified profile windows and rates, real proc samples, shared CPU inputs, comm fallback, PID reuse guard, "
                     "per-PID system baseline across jobs and identity-aware stale baseline pruning, "
                     "job peak from aggregated series, VmSwap, PSS aggregate/switch/degrade/cap, "
                     "reaped children CPU\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
