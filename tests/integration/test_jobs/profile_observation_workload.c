/* Standalone Linux truth producer; no BPF or JobLens dependency.
 *
 * Usage: profile_observation_workload DIR target|neighbour [timeout_seconds]
 * Atomically replace DIR/command with "<next seq, starting at 1> <operation>\n".
 * Wait for ack.<seq>.json before replacing it (span additionally publishes
 * active.<seq>.json and waits on a pipe until release.<seq> appears). All
 * timestamps use CLOCK_MONOTONIC on the worker, also used by bpf_ktime_get_ns.
 * readv/writev keep command and evidence I/O out of the observed scalar ops.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifdef PROFILE_WORKLOAD_USDT
#include <sys/sdt.h>
#endif

static uint64_t deadline;
static int directory;
static const char *role;
static long pid;
static uint64_t start_ticks;

static void check(int ok, const char *what)
{
    if (!ok) {
        fprintf(stderr, "profile observation workload: %s\n", what);
        exit(1);
    }
}

static uint64_t now_ns(void)
{
    struct timespec ts;
    check(clock_gettime(CLOCK_MONOTONIC, &ts) == 0, "clock_gettime");
    return (uint64_t)ts.tv_sec * 1000000000 + (uint64_t)ts.tv_nsec;
}

static void poll_pause(void)
{
    struct timespec ts = { .tv_nsec = 20000000 };
    check(now_ns() < deadline, "safety deadline exceeded");
    nanosleep(&ts, NULL);
}

static void write_bytes(int fd, const char *bytes, size_t size)
{
    while (size) {
        struct iovec iov = { .iov_base = (void *)bytes, .iov_len = size };
        ssize_t result = writev(fd, &iov, 1);
        if (result < 0 && errno == EINTR) {
            continue;
        }
        check(result > 0, "writev");
        size -= (size_t)result;
        bytes += result;
    }
}

static ssize_t read_bytes(int fd, char *bytes, size_t size)
{
    struct iovec iov = { .iov_base = bytes, .iov_len = size };
    ssize_t result;
    do {
        result = readv(fd, &iov, 1);
    } while (result < 0 && errno == EINTR);
    return result;
}

static void publish(const char *name, const char *json)
{
    char temporary[80];
    check(snprintf(temporary, sizeof(temporary), "%s.tmp", name) < (int)sizeof(temporary), "marker name too long");
    int fd = openat(directory, temporary, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    check(fd >= 0, "create marker");
    write_bytes(fd, json, strlen(json));
    write_bytes(fd, "\n", 1);
    check(close(fd) == 0, "close marker");
    check(renameat(directory, temporary, directory, name) == 0, "publish marker");
}

static uint64_t read_start_ticks(void)
{
    char stat[4096];
    int fd = open("/proc/self/stat", O_RDONLY | O_CLOEXEC);
    check(fd >= 0, "open proc stat");
    ssize_t size = read_bytes(fd, stat, sizeof(stat) - 1);
    close(fd);
    check(size > 0, "read proc stat");
    stat[size] = '\0';
    const char *field = strrchr(stat, ')');
    check(field != NULL && field[1] == ' ', "parse proc stat");
    field += 2;
    for (int n = 3; n < 22; ++n) {
        field = strchr(field, ' ');
        check(field != NULL, "missing proc stat field");
        ++field;
    }
    uint64_t ticks = strtoull(field, NULL, 10);
    check(ticks > 0, "invalid proc start ticks");
    return ticks;
}

/* Preserve a real function entry in optimized builds; the same inode is used
 * for the job and the same-UID neighbour. Optional USDT emits two real sites. */
__attribute__((noinline, noclone, used)) void profile_count_point(void)
{
#ifdef PROFILE_WORKLOAD_USDT
    STAP_PROBE(joblens_profile, function_hit);
    STAP_PROBE(joblens_profile, function_hit);
#endif
    __asm__ volatile ("" ::: "memory");
}

struct function_run {
    unsigned calls;
    long tid;
};

static void *count_calls(void *ptr)
{
    struct function_run *run = ptr;
    const unsigned requested = run->calls;
    run->calls = 0;
    run->tid = syscall(SYS_gettid);
    for (unsigned i = 0; i < requested; ++i) {
        profile_count_point();
        ++run->calls;
    }
    return NULL;
}

static pthread_mutex_t function_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t function_cond = PTHREAD_COND_INITIALIZER;
static struct function_run existing;
static int function_state;  /* 0 idle, 1 requested, 2 complete, 3 finish */

static void *existing_thread(void *unused)
{
    (void)unused;
    pthread_mutex_lock(&function_mutex);
    existing.tid = syscall(SYS_gettid);
    pthread_cond_broadcast(&function_cond);
    for (;;) {
        while (function_state != 1 && function_state != 3) {
            pthread_cond_wait(&function_cond, &function_mutex);
        }
        if (function_state == 3) {
            pthread_mutex_unlock(&function_mutex);
            return NULL;
        }
        count_calls(&existing);
        function_state = 2;
        pthread_cond_signal(&function_cond);
    }
}

static void count_functions(char *result, size_t capacity)
{
    pthread_t created;
    struct function_run fresh = { .calls = 13 };
    struct function_run main_run = { .calls = 7 };
    pthread_mutex_lock(&function_mutex);
    existing.calls = 11;
    function_state = 1;
    pthread_cond_signal(&function_cond);
    pthread_mutex_unlock(&function_mutex);
    check(pthread_create(&created, NULL, count_calls, &fresh) == 0, "create count thread");
    count_calls(&main_run);
    check(pthread_join(created, NULL) == 0, "join count thread");
    pthread_mutex_lock(&function_mutex);
    while (function_state != 2) {
        pthread_cond_wait(&function_cond, &function_mutex);
    }
    check(snprintf(result, capacity, ",\"calls\":%u,\"threads\":["
                   "{\"kind\":\"existing\",\"tid\":%ld,\"calls\":%u},"
                   "{\"kind\":\"new\",\"tid\":%ld,\"calls\":%u},"
                   "{\"kind\":\"main\",\"tid\":%ld,\"calls\":%u}]",
                   existing.calls + fresh.calls + main_run.calls, existing.tid, existing.calls,
                   fresh.tid, fresh.calls, main_run.tid, main_run.calls) < (int)capacity,
          "format function truth");
    pthread_mutex_unlock(&function_mutex);
}

struct span_run {
    char release[48];
    char active[48];
    int pipe[2];
};

static void *span_release(void *ptr)
{
    const struct span_run *run = ptr;
    while (faccessat(directory, run->release, F_OK, 0) != 0) {
        check(errno == ENOENT, "check span release");
        poll_pause();
    }
    write_bytes(run->pipe[1], "1", 1);
    return NULL;
}

__attribute__((noinline, noclone, used)) void profile_span_point(const struct span_run *run)
{
#ifdef PROFILE_WORKLOAD_USDT
    STAP_PROBE(joblens_profile, span_begin);
#endif
    char report[128], byte;
    check(snprintf(report, sizeof(report), "{\"pid\":%ld,\"inside_ns\":\"%" PRIu64 "\"}", pid, now_ns())
          < (int)sizeof(report), "format span marker");
    publish(run->active, report);
    check(read_bytes(run->pipe[0], &byte, 1) == 1 && byte == '1', "span pipe release");
#ifdef PROFILE_WORKLOAD_USDT
    STAP_PROBE(joblens_profile, span_end);
#endif
}

static void run_span(unsigned sequence, char *result, size_t capacity)
{
    struct span_run run;
    snprintf(run.release, sizeof(run.release), "release.%u", sequence);
    snprintf(run.active, sizeof(run.active), "active.%u.json", sequence);
    check(pipe2(run.pipe, O_CLOEXEC) == 0, "span pipe");
    pthread_t driver;
    check(pthread_create(&driver, NULL, span_release, &run) == 0, "create span release thread");
    uint64_t begin = now_ns();
    profile_span_point(&run);
    uint64_t end = now_ns();
    check(pthread_join(driver, NULL) == 0, "join span release thread");
    close(run.pipe[0]);
    close(run.pipe[1]);
    check(snprintf(result, capacity, ",\"span_begin_ns\":\"%" PRIu64 "\",\"span_end_ns\":\"%" PRIu64 "\"",
                   begin, end) < (int)capacity, "format span truth");
}

struct io_call {
    const char *op;
    int fd;
    size_t size;
    long offset;
    long ret;
    int error;
    uint64_t begin;
    uint64_t end;
};

static struct io_call io_call(int write, int fd, size_t size, long offset, char *buffer)
{
    struct io_call call = { .op = write ? "pwrite64" : "pread64", .fd = fd, .size = size, .offset = offset };
    call.begin = now_ns();
    call.ret = syscall(write ? SYS_pwrite64 : SYS_pread64, fd, buffer, size, offset);
    call.error = call.ret < 0 ? errno : 0;
    call.end = now_ns();
    return call;
}

static void run_io(char *result, size_t capacity)
{
    int append = openat(directory, "io-data", O_RDWR | O_CREAT | O_EXCL | O_APPEND | O_CLOEXEC, 0600);
    check(append >= 0, "open append fixture");
    write_bytes(append, "ABCD", 4);
    int ro = openat(directory, "io-data", O_RDONLY | O_CLOEXEC);
    check(ro >= 0, "open read-only fixture");
    int pipe_fds[2];
    check(pipe2(pipe_fds, O_CLOEXEC) == 0, "I/O pipe");
    char buffer[8];
    struct io_call calls[7];
    calls[0] = io_call(0, ro, 8, 2, buffer);
    check(calls[0].ret == 2 && !memcmp(buffer, "CD", 2), "short pread truth");
    calls[1] = io_call(0, ro, 8, 4, buffer);
    check(calls[1].ret == 0, "EOF pread truth");
    calls[2] = io_call(0, -1, 8, 0, buffer);
    check(calls[2].error == EBADF, "bad fd truth");
    calls[3] = io_call(0, ro, 8, -1, buffer);
    check(calls[3].error == EINVAL, "negative offset truth");
    calls[4] = io_call(0, pipe_fds[0], 8, 0, buffer);
    check(calls[4].error == ESPIPE, "pipe offset truth");
    buffer[0] = 'Z';
    calls[5] = io_call(1, ro, 1, 0, buffer);
    check(calls[5].error == EBADF, "read-only fd write truth");
    check(ftruncate(append, 3) == 0, "reset append truth to ABC");
    calls[6] = io_call(1, append, 1, 0, buffer);
    struct iovec iov = { .iov_base = buffer, .iov_len = sizeof(buffer) };
    check(calls[6].ret == 1 && preadv(ro, &iov, 1, 0) == 4 && !memcmp(buffer, "ABCZ", 4), "append pwrite truth");
    close(ro);
    close(append);
    close(pipe_fds[0]);
    close(pipe_fds[1]);
    check(unlinkat(directory, "io-data", 0) == 0, "unlink I/O fixture");

    size_t used = 0;
    unsigned call_count = sizeof(calls) / sizeof(*calls);
    for (unsigned i = 0; i < call_count; ++i) {
        struct io_call *call = &calls[i];
        char error[32] = "null";
        if (call->error) {
            snprintf(error, sizeof(error), "%d", call->error);
        }
        int n = snprintf(result + used, capacity - used,
                         "%s{\"op\":\"%s\",\"fd\":%d,\"requested_bytes\":%zu,\"requested_offset\":%ld,"
                         "\"ret\":%ld,\"errno\":%s,\"begin_ns\":\"%" PRIu64 "\",\"end_ns\":\"%" PRIu64 "\"}",
                         i ? "," : ",\"append_contents\":\"ABCZ\",\"calls\":[", call->op, call->fd, call->size,
                         call->offset, call->error ? -call->error : call->ret, error, call->begin, call->end);
        check(n >= 0 && (size_t)n < capacity - used, "format I/O truth");
        used += (size_t)n;
    }
    check(capacity - used > 1, "end I/O truth");
    strcpy(result + used, "]");
}

static const char *env_value(const char *name)
{
    const char *value = getenv(name);
    if (!value || strspn(value, "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_.") != strlen(value)) {
        return "";
    }
    return value;
}

static void ready(void)
{
    struct stat exe;
    check(stat("/proc/self/exe", &exe) == 0, "stat executable");
    char report[1024];
#ifdef PROFILE_WORKLOAD_USDT
    const char *usdt = "true";
#else
    const char *usdt = "false";
#endif
    check(snprintf(report, sizeof(report),
                   "{\"role\":\"%s\",\"pid\":%ld,\"start_ticks\":%" PRIu64 ",\"uid\":%lu,\"gid\":%lu,"
                   "\"exe_dev\":\"%" PRIuMAX "\",\"exe_ino\":\"%" PRIuMAX "\",\"ready_ns\":\"%" PRIu64 "\","
                   "\"existing_tid\":%ld,\"usdt_enabled\":%s,"
                   "\"slurm_job\":\"%s\",\"slurm_step\":\"%s\",\"slurm_cluster\":\"%s\"}",
                   role, pid, start_ticks, (unsigned long)getuid(), (unsigned long)getgid(),
                   (uintmax_t)exe.st_dev, (uintmax_t)exe.st_ino, now_ns(), existing.tid, usdt,
                   env_value("SLURM_JOB_ID"), env_value("SLURM_STEP_ID"), env_value("SLURM_CLUSTER_NAME"))
          < (int)sizeof(report), "format readiness");
    publish("ready.json", report);
}

static void wait_command(unsigned expected, char *operation)
{
    for (;;) {
        int fd = openat(directory, "command", O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (fd >= 0) {
            char line[96], extra;
            ssize_t n = read_bytes(fd, line, sizeof(line) - 1);
            close(fd);
            check(n > 0 && n < (ssize_t)sizeof(line) - 1 && line[n - 1] == '\n', "incomplete command");
            line[n] = '\0';
            unsigned serial;
            check(sscanf(line, "%u %31s %c", &serial, operation, &extra) == 2 && serial <= expected,
                  "invalid or skipped command sequence");
            if (serial == expected) {
                return;
            }
        } else {
            check(errno == ENOENT, "open command");
        }
        poll_pause();
    }
}

int main(int argc, char **argv)
{
    check(argc == 3 || argc == 4, "usage: profile_observation_workload DIR target|neighbour [timeout_seconds]");
    role = argv[2];
    int target = !strcmp(role, "target");
    check(target || !strcmp(role, "neighbour"), "invalid role");
    char *endptr = NULL;
    long seconds = argc == 4 ? strtol(argv[3], &endptr, 10) : 600;
    check((!endptr || !*endptr) && seconds > 0 && seconds <= 600, "invalid timeout");
    deadline = now_ns() + (uint64_t)seconds * 1000000000;
    directory = open(argv[1], O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    check(directory >= 0, "open command directory");
    pid = (long)getpid();
    start_ticks = read_start_ticks();
    pthread_t background;
    check(pthread_create(&background, NULL, existing_thread, NULL) == 0, "create existing thread");
    pthread_mutex_lock(&function_mutex);
    while (!existing.tid) {
        pthread_cond_wait(&function_cond, &function_mutex);
    }
    pthread_mutex_unlock(&function_mutex);
    ready();

    pid_t child = 0;
    int child_gate[2] = {-1, -1};
    for (unsigned seq = 1; ; ++seq) {
        char op[32], details[3072] = "", marker[48], report[4096];
        wait_command(seq, op);
        uint64_t begin = now_ns();
        int finish = 0;
        if (!strcmp(op, "syscalls")) {
            unsigned calls = target ? 200 : 300;
            struct rusage usage;
            for (unsigned i = 0; i < calls; ++i) {
                check(syscall(SYS_getrusage, RUSAGE_SELF, &usage) == 0, "direct getrusage");
            }
            snprintf(details, sizeof(details), ",\"calls\":%u", calls);
        } else if (!strcmp(op, "function")) {
            count_functions(details, sizeof(details));
        } else if (!strcmp(op, "span")) {
            run_span(seq, details, sizeof(details));
        } else if (!strcmp(op, "io")) {
            run_io(details, sizeof(details));
        } else if (!strcmp(op, "fork_member")) {
            check(!child && pipe2(child_gate, O_CLOEXEC) == 0, "create child gate");
            check((child = fork()) >= 0, "fork observed child");
            if (!child) {
                close(child_gate[1]);
                char release;
                _exit(read(child_gate[0], &release, 1) < 0 ? 1 : 0);
            }
            close(child_gate[0]);
            snprintf(details, sizeof(details), ",\"child_pid\":%ld", (long)child);
        } else if (!strcmp(op, "finish")) {
            if (child) {
                close(child_gate[1]);
                int status;
                check(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
                      "child exited cleanly");
            }
            pthread_mutex_lock(&function_mutex);
            function_state = 3;
            pthread_cond_signal(&function_cond);
            pthread_mutex_unlock(&function_mutex);
            check(pthread_join(background, NULL) == 0, "join existing thread");
            finish = 1;
        } else {
            check(0, "unknown operation");
        }
        uint64_t end = now_ns();
        snprintf(marker, sizeof(marker), "ack.%u.json", seq);
        check(snprintf(report, sizeof(report),
                       "{\"operation\":\"%s\",\"seq\":%u,\"role\":\"%s\",\"pid\":%ld,\"start_ticks\":%" PRIu64
                       ",\"begin_ns\":\"%" PRIu64 "\",\"end_ns\":\"%" PRIu64 "\"%s}",
                       op, seq, role, pid, start_ticks, begin, end, details) < (int)sizeof(report), "format ack");
        publish(marker, report);
        if (finish) {
            snprintf(report, sizeof(report), "{\"result\":\"success\",\"reason\":\"released\","
                     "\"parent\":{\"pid\":%ld,\"start_ticks\":%" PRIu64 "},"
                     "\"worker\":{\"pid\":%ld,\"start_ticks\":%" PRIu64 "}}", pid, start_ticks, pid, start_ticks);
            publish("ready.json.done", report);
            close(directory);
            return 0;
        }
    }
}
