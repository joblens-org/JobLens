#include "collector/job_block_io_collector.hpp"
#include "core/collector_execution_context.hpp"
#include "core/collector_registry.hpp"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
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

static Job make_job(const fs::path& cgroup)
{
    struct stat st{};
    check(::stat(cgroup.c_str(), &st) == 0, "test cgroup stat failed");
    Job job;
    job.JobID = 42;
    job.profile_execution_id = "exec-42";
    job.execution.cgroup_scope = ExecutionCgroup{
        cgroup.string(), static_cast<uint64_t>(st.st_dev),
        static_cast<uint64_t>(st.st_ino), cgroup.string()};
    return job;
}

int main()
{
    const auto root = fs::temp_directory_path() / "joblens-block-io-collector-test";
    fs::remove_all(root);
    try {
        fs::create_directories(root / "cgroup");
        write_file(root / "cgroup" / "io.stat",
                   "8:0 rbytes=10 wbytes=20 rios=1 wios=2 dbytes=3 dios=4\n"
                   "259:1 rbytes=7 rios=3\n");

        JobBlockIOCollector collector;
        NullSourceRegistrar sources;
        CollectorInitContext context(CollectorScope::Job, sources);
        check(collector.init({}, context), "block I/O collector init failed");
        check(CollectorRegistry::instance().getScope("JobBlockIOCollector") == CollectorScope::Job,
              "block I/O collector was not registered as Job scope");

        const auto observed = collector.snapshot(make_job(root / "cgroup"));
        check(observed.at("schema") == "job_block_io/v1", "schema");
        check(observed.at("status") == "partial", "cgroup bytes should be partial, not observed");
        check(observed.at("job_id") == 42 && observed.at("execution_id") == "exec-42", "execution identity");
        check(observed.at("devices").size() == 2, "device isolation");
        const auto device = std::find_if(observed.at("devices").begin(), observed.at("devices").end(),
                                         [](const auto& item) { return item.at("device") == "8:0"; });
        check(device != observed.at("devices").end(), "first device");
        check(device->at("operations")[0].at("op") == "read", "read op");
        check(device->at("operations")[0].at("bytes") == 10, "read bytes");
        check(device->at("operations")[1].at("op") == "write", "write op");
        check(device->at("operations")[1].at("bytes") == 20, "write bytes");
        check(observed.at("latency_histogram").at("state") == "unsupported", "latency must be explicit");
        check(observed.at("latency_histogram").at("buckets").empty(), "latency must not be fabricated");
        check(observed.at("errors").at("state") == "unsupported", "errors must be explicit");
        check(observed.at("errors").at("count").is_null(), "errors count must be unknown");
        check(observed.at("loss").at("state") == "unsupported", "loss must be explicit");
        check(observed.at("loss").at("count").is_null(), "loss count must be unknown");
        check(!observed.contains("pid") && !observed.contains("cgroup_path"), "identity leakage");

        auto mismatched_job = make_job(root / "cgroup");
        mismatched_job.execution.cgroup_scope->inode += 1;
        const auto mismatched = collector.snapshot(mismatched_job);
        check(mismatched.at("status") == "unsupported", "cgroup identity mismatch");
        check(mismatched.at("data_quality") == "unsupported", "mismatch quality");
        check(mismatched.at("devices").empty(), "mismatch must not read io.stat");

        auto device_mismatch_job = make_job(root / "cgroup");
        device_mismatch_job.execution.cgroup_scope->device += 1;
        const auto device_mismatch = collector.snapshot(device_mismatch_job);
        check(device_mismatch.at("status") == "unsupported", "cgroup device mismatch");
        check(device_mismatch.at("devices").empty(), "device mismatch must not read io.stat");

        auto zero_device_job = make_job(root / "cgroup");
        zero_device_job.execution.cgroup_scope->device = 0;
        const auto zero_device = collector.snapshot(zero_device_job);
        check(zero_device.at("status") == "unsupported", "zero cgroup device metadata");
        check(zero_device.at("devices").empty(), "zero device must not read io.stat");

        auto zero_inode_job = make_job(root / "cgroup");
        zero_inode_job.execution.cgroup_scope->inode = 0;
        const auto zero_inode = collector.snapshot(zero_inode_job);
        check(zero_inode.at("status") == "unsupported", "zero cgroup inode metadata");
        check(zero_inode.at("devices").empty(), "zero inode must not read io.stat");

        Job no_scope;
        no_scope.JobID = 43;
        no_scope.profile_execution_id = "exec-43";
        const auto unsupported = collector.snapshot(no_scope);
        check(unsupported.at("status") == "unsupported", "missing execution scope");
        check(unsupported.at("devices").empty(), "unsupported must not emit devices");
        check(!unsupported.contains("cgroup_path"), "unsupported cgroup path leakage");

        // Empty and wholly malformed io.stat input must not create garbage
        // devices or claim partial data quality.
        write_file(root / "cgroup" / "io.stat",
                   "not-a-device rbytes=nope\n"
                   "8:x rbytes=10\n"
                   "8:0 unknown=1\n"
                   "\n");
        const auto malformed = collector.snapshot(make_job(root / "cgroup"));
        check(malformed.at("devices").empty(), "malformed io.stat must not emit devices");
        check(malformed.at("status") == "unobserved" || malformed.at("status") == "unsupported",
              "malformed io.stat status must be unobserved/unsupported");
        check(malformed.at("data_quality") == "unobserved" ||
                  malformed.at("data_quality") == "unsupported",
              "malformed io.stat quality must be unobserved/unsupported");

        // A valid row is retained even when another row is malformed; the
        // malformed row must never become a zero-valued device.
        write_file(root / "cgroup" / "io.stat",
                   "bad-device rbytes=100\n"
                   "8:0 rbytes=0\n");
        const auto mixed = collector.snapshot(make_job(root / "cgroup"));
        check(mixed.at("devices").size() == 1, "only valid io.stat devices may be emitted");
        check(mixed.at("devices")[0].at("device") == "8:0", "valid device identity");
        check(mixed.at("devices")[0].at("operations").size() == 1,
              "explicit zero rbytes is still a valid read operation");

        collector.deinit();
        fs::remove_all(root);
        std::cout << "PASS job block I/O cgroup truth and unsupported event contract\n";
        return 0;
    } catch (...) {
        fs::remove_all(root);
        throw;
    }
}
