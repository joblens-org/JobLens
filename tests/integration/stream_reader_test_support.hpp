#pragma once

#include "output_test_support.hpp"

#include <cerrno>
#include <chrono>
#include <fcntl.h>
#include <poll.h>
#include <sys/stat.h>
#include <unistd.h>

namespace stream_test {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using output_test::check;

class Fd {
public:
    explicit Fd(int fd = -1) : value(fd) {}
    ~Fd() { reset(); }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    Fd(Fd&& other) noexcept : value(std::exchange(other.value, -1)) {}
    void reset() { if (value >= 0) ::close(std::exchange(value, -1)); }
    int value;
};

inline Fd open_reader(const std::string& dir, const std::string& name,
                      uint64_t device, uint64_t inode) {
    Fd dirfd(::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
    check(dirfd.value >= 0, "private dirfd");
    struct stat directory{};
    check(!fstat(dirfd.value, &directory) && (directory.st_mode & 0777) == 0700 &&
              directory.st_uid == geteuid(), "directory mode/owner");
    check(!name.empty() && name.find('/') == std::string::npos, "basename only");
    Fd fd(::openat(dirfd.value, name.c_str(), O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC));
    struct stat st{};
    check(fd.value >= 0 && !fstat(fd.value, &st) && S_ISFIFO(st.st_mode) &&
              (st.st_mode & 0777) == 0600 && uint64_t(st.st_dev) == device &&
              uint64_t(st.st_ino) == inode, "reader FIFO identity/mode");
    return fd;
}

inline void read_exact(int fd, uint8_t* bytes, size_t count, Clock::time_point deadline) {
    while (count > 0) {
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
        check(left.count() > 0, "frame deadline");
        pollfd pfd{fd, POLLIN, 0};
        const int ready = poll(&pfd, 1, static_cast<int>(left.count()));
        if (ready < 0 && errno == EINTR) continue;
        check(ready > 0, "frame poll deadline");
        const auto n = read(fd, bytes, count);
        if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
        check(n > 0, "incomplete frame (EOF/read error)");
        bytes += n;
        count -= static_cast<size_t>(n);
    }
}

inline uint32_t u32be(const uint8_t* p) {
    return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | p[3];
}

struct Frame { nlohmann::json meta; std::vector<uint8_t> body; };

// Independent consumer: validate sizes, type and stream id before reading body.
inline Frame read_frame(int fd, const std::string& id, Clock::time_point deadline,
                        size_t max_body = 4 * 1024 * 1024) {
    uint8_t header[8];
    read_exact(fd, header, sizeof header, deadline);
    const auto meta_bytes = u32be(header);
    const auto body_bytes = u32be(header + 4);
    check(meta_bytes && meta_bytes <= 16 * 1024 && body_bytes <= max_body, "v1 frame lengths");
    std::vector<uint8_t> meta(meta_bytes);
    read_exact(fd, meta.data(), meta.size(), deadline);
    Frame frame{nlohmann::json::parse(meta), {}};
    check(frame.meta.at("stream_id") == id, "record delivered to another stream");
    const std::string type = frame.meta.at("type");
    check(type == "profile" || type == "meta" || type == "gap" || type == "heartbeat" || type == "end",
          "unexpected frame type");
    check(type == "profile" || body_bytes == 0, "control frame has a payload");
    frame.body.resize(body_bytes);
    read_exact(fd, frame.body.data(), frame.body.size(), deadline);
    return frame;
}

template <class Ready>
void eventually(Ready ready, const std::string& message, std::chrono::milliseconds timeout = 5s) {
    const auto limit = Clock::now() + timeout;
    while (!ready()) {
        check(Clock::now() < limit, message);
        std::this_thread::sleep_for(5ms);
    }
}

} // namespace stream_test
