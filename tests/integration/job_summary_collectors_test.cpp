#include "collector/job_sched_state_collector.hpp"
#include "collector/job_cgroup_resource_collector.hpp"
#include "core/collector_execution_context.hpp"
#include "core/output_context.hpp"
#include "core/collector_registry.hpp"

#include <filesystem>
#include <fstream>
#include <algorithm>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <sys/stat.h>

namespace fs = std::filesystem;

static void check(bool value, const char* message)
{
    if (!value) throw std::runtime_error(message);
}

static void write_file(const fs::path& path, const std::string& value)
{
    fs::create_directories(path.parent_path());
    std::ofstream out(path);
    out << value;
}

static Job make_job(pid_t pid, uint64_t start_ticks, const fs::path& cgroup = {})
{
    Job job;
    job.JobID = 77;
    job.profile_execution_id = "exec-77";
    job.execution.manager = ProcessIdentity{pid, start_ticks, "boot"};
    job.execution.pid_identities = {ProcessIdentity{pid, start_ticks, "boot"}};
    job.execution.pid_identities_authoritative = true;
    if (!cgroup.empty()) {
        struct stat st{};
        check(::stat(cgroup.c_str(), &st) == 0, "test cgroup stat failed");
        job.execution.cgroup_scope = ExecutionCgroup{cgroup.string(),
            static_cast<uint64_t>(st.st_dev), static_cast<uint64_t>(st.st_ino), cgroup.string()};
    }
    return job;
}

int main()
{
    try {
        const auto registered = CollectorRegistry::instance().list();
        check(std::find(registered.begin(), registered.end(), "JobSchedStateCollector") != registered.end(),
              "sched collector registration");
        check(std::find(registered.begin(), registered.end(), "JobCgroupResourceCollector") != registered.end(),
              "cgroup collector registration");
        const auto root = fs::temp_directory_path() / "joblens-summary-collectors-test";
        fs::remove_all(root);
        fs::create_directories(root / "proc" / "1234");
        write_file(root / "proc" / "sys" / "kernel" / "random" / "boot_id", "boot\n");
        write_file(root / "proc" / "1234" / "stat",
                   "1234 (worker) R 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 900 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39\n");
        write_file(root / "proc" / "1234" / "schedstat", "1000 20 3\n");

        JobSchedStateCollector sched;
        NullSourceRegistrar registrar;
        CollectorInitContext context(CollectorScope::Job, registrar);
        check(sched.init({{"proc_root", (root / "proc").string()}}, context), "sched init");
        const auto job = make_job(1234, 900);
        const auto sched_doc = sched.snapshot(job);
        check(sched_doc.at("status") == "observed", "sched status");
        check(sched_doc.at("job_id") == 77 && sched_doc.at("execution_id") == "exec-77", "sched identity");
        check(sched_doc.at("members") == 1 && sched_doc.at("runtime_ns") == 1000, "sched aggregate");
        auto partial_membership = job;
        partial_membership.execution.pid_identities_authoritative = false;
        const auto partial_doc = sched.snapshot(partial_membership);
        check(partial_doc.at("status") == "partial" &&
              partial_doc.at("reason") == "membership_not_authoritative",
              "non-authoritative membership must stay partial");
        auto wrong_boot = job;
        wrong_boot.execution.pid_identities.front().boot_id = "other-boot";
        check(sched.snapshot(wrong_boot).at("status") == "unobserved", "boot identity binding");

        fs::create_directories(root / "cgroup");
        write_file(root / "cgroup" / "cpu.stat", "usage_usec 12\nuser_usec 7\nsystem_usec 5\nnr_periods 2\nnr_throttled 1\nthrottled_usec 3\n");
        write_file(root / "cgroup" / "memory.current", "4096\n");
        write_file(root / "cgroup" / "memory.peak", "8192\n");
        write_file(root / "cgroup" / "memory.events", "low 0\nhigh 1\nmax 0\nome 0\nome_kill 0\n");
        write_file(root / "cgroup" / "io.stat", "8:0 rbytes=10 wbytes=20 rios=1 wios=2\n");
        write_file(root / "cgroup" / "cgroup.events", "populated 1\nfrozen 0\n");

        JobCgroupResourceCollector cgroup;
        check(cgroup.init({}, context), "cgroup init");
        const auto cgroup_job = make_job(1234, 900, root / "cgroup");
        const auto cgroup_doc = cgroup.snapshot(cgroup_job);
        check(cgroup_doc.at("status") == "observed", "cgroup status");
        check(cgroup_doc.at("memory_current_bytes") == 4096, "cgroup memory");
        check(cgroup_doc.at("io_read_bytes") == 10 && cgroup_doc.at("io_write_bytes") == 20, "cgroup io");

        auto unbound_scope = cgroup_job;
        unbound_scope.execution.cgroup_scope->device = 0;
        const auto unbound_scope_doc = cgroup.snapshot(unbound_scope);
        check(unbound_scope_doc.at("status") == "unsupported" &&
              !unbound_scope_doc.contains("memory_current_bytes"),
              "cgroup scope without inode/device must not be read");

        Job no_scope = make_job(1234, 900);
        const auto unsupported_doc = cgroup.snapshot(no_scope);
        check(unsupported_doc.at("status") == "unsupported", "unsupported status");

        fs::remove(root / "cgroup" / "cpu.stat");
        fs::remove(root / "cgroup" / "memory.current");
        fs::remove(root / "cgroup" / "memory.peak");
        fs::remove(root / "cgroup" / "memory.events");
        write_file(root / "cgroup" / "io.stat", "not-a-device rbytes=nope\n");
        const auto malformed_doc = cgroup.snapshot(cgroup_job);
        check(malformed_doc.at("status") == "unobserved", "malformed cgroup status");
        check(!malformed_doc.contains("io_read_bytes") && !malformed_doc.contains("io_write_bytes") &&
              !malformed_doc.contains("io_read_ops") && !malformed_doc.contains("io_write_ops"),
              "malformed cgroup io must not fabricate zeroes");
        write_file(root / "cgroup" / "io.stat", "");
        const auto empty_io_doc = cgroup.snapshot(cgroup_job);
        check(empty_io_doc.at("status") == "unobserved" && !empty_io_doc.contains("io_read_bytes"),
              "empty cgroup io must stay unobserved");
        fs::remove_all(root);
        std::cout << "job summary collectors: ok\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
