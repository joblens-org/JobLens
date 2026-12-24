#pragma once

#include "ebpf/io_selection.h"
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <cerrno>
#include <cstdint>
#include <system_error>

// Owned by a single collector lane. Job hooks and teardown are serialized;
// the BPF object owns the map FD and drops all selections at deinit.
class IoSelection {
public:
    bool bind(bpf_object* object) {
        fd_ = bpf_object__find_map_fd_by_name(object, "selected_jobs");
        return fd_ >= 0;
    }

    void add(uint64_t job, bool details) {
        if (++epoch_ == JOBLENS_IO_DETAILS) epoch_ = 1;
        const uint64_t selection = epoch_ | (details ? JOBLENS_IO_DETAILS : 0);
        if (bpf_map_update_elem(fd_, &job, &selection, BPF_ANY))
            throw std::system_error(errno, std::generic_category(), "select I/O job");
    }

    void remove(uint64_t job) {
        if (fd_ < 0 || !bpf_map_delete_elem(fd_, &job) || errno == ENOENT) return;
        // A disabled entry also rejects outstanding syscall completions.
        const uint64_t disabled = 0;
        if (bpf_map_update_elem(fd_, &job, &disabled, BPF_EXIST) && errno != ENOENT)
            throw std::system_error(errno, std::generic_category(), "deselect I/O job");
    }

private:
    int fd_ = -1;
    uint64_t epoch_ = 0;
};
