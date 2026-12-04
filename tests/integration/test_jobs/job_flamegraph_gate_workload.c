// SPDX-License-Identifier: Apache-2.0
// Test-only ELF. Run as the scheduler job owner, never as root.
#define _GNU_SOURCE
#include <ctype.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#define NS_PER_MS UINT64_C(1000000)
#define PRESSURE_THREADS 16

struct sleeper {
    pthread_t thread;
    atomic_int tid;
    int fd;
    char marker[16];
};

struct group {
    const char *fifo;
    int count;
    int fd;
    struct sleeper sleepers[PRESSURE_THREADS];
};

static struct group groups[] = {{.fifo = "warm.fifo"}, {.fifo = "old.fifo"}, {.fifo = "pressure.fifo"}};

static void require(bool ok, const char *message)
{
    if (!ok) {
        fprintf(stderr, "flamegraph probe: %s\n", message);
        exit(EXIT_FAILURE);
    }
}

static uint64_t now_ns(void)
{
    struct timespec ts;
    require(clock_gettime(CLOCK_MONOTONIC, &ts) == 0, "clock_gettime failed");
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
}

static void set_marker(const char *marker)
{
    require(strlen(marker) > 0 && strlen(marker) <= 15, "invalid comm length");
    for (const char *c = marker; *c; ++c)
        require(isalnum((unsigned char)*c), "invalid comm character");
    require(prctl(PR_SET_NAME, marker, 0, 0, 0) == 0, "PR_SET_NAME failed");
}

static void pace_block_start(void)
{
    // The test config allows one capture every 5 ms per CPU. Stay runnable
    // while pacing so our control thread doesn't fill the pending map.
    const uint64_t deadline = now_ns() + 25 * NS_PER_MS;
    while (now_ns() < deadline)
        sched_yield();
}

static __attribute__((noinline)) void flamegraph_spin(void)
{
    uint64_t deadline = now_ns() + 1500 * NS_PER_MS;
    volatile uint64_t value = 1;
    do {
        for (int i = 0; i < 4096; ++i)
            value = value * 1664525 + 1013904223;
    } while (now_ns() < deadline);
}

static __attribute__((noinline)) uint64_t flamegraph_sleep(void)
{
    const struct timespec interval = {.tv_nsec = 180 * NS_PER_MS};
    uint64_t start = now_ns();
    require(nanosleep(&interval, NULL) == 0, "nanosleep interrupted");
    return now_ns() - start;
}

static void *fifo_wait(void *opaque)
{
    struct sleeper *sleeper = opaque;
    set_marker(sleeper->marker);
    atomic_store(&sleeper->tid, (int)syscall(SYS_gettid));
    char byte;
    require(read(sleeper->fd, &byte, 1) == 1 && byte == 'x', "FIFO wait did not receive release byte");
    return NULL;
}

static void hold(int index, const char *prefix)
{
    struct group *group = &groups[index];
    require(group->count == 0 && strlen(prefix) <= 13, "invalid FIFO group or marker prefix");
    require(mkfifo(group->fifo, 0600) == 0, "mkfifo failed");
    // Open read/write so each thread blocks in read, not the FIFO open handshake.
    group->fd = open(group->fifo, O_RDWR | O_CLOEXEC);
    require(group->fd >= 0, "FIFO open failed");
    group->count = index == 2 ? PRESSURE_THREADS : 1;
    printf("{\"syscall\":%d,\"fd\":%d,\"waiters\":[", SYS_read, group->fd);
    for (int i = 0; i < group->count; ++i) {
        struct sleeper *sleeper = &group->sleepers[i];
        snprintf(sleeper->marker, sizeof sleeper->marker, "%s%02x", prefix, (unsigned int)i);
        atomic_store(&sleeper->tid, 0);
        sleeper->fd = group->fd;
        pace_block_start();
        require(pthread_create(&sleeper->thread, NULL, fifo_wait, sleeper) == 0, "pthread_create failed");
        int tid;
        while ((tid = atomic_load(&sleeper->tid)) == 0)
            sched_yield();
        printf("%s{\"tid\":%d,\"comm\":\"%s\"}", i ? "," : "", tid, sleeper->marker);
    }
    // The last TID was announced immediately before read(). Give that
    // waiter a turn before both this thread and the relay sleep again.
    pace_block_start();
    puts("]}");
}

static void release(int index)
{
    struct group *group = &groups[index];
    char bytes[PRESSURE_THREADS];
    memset(bytes, 'x', sizeof bytes);
    require(group->count > 0 && write(group->fd, bytes, (size_t)group->count) == group->count,
            "FIFO release failed");
    for (int i = 0; i < group->count; ++i)
        require(pthread_join(group->sleepers[i].thread, NULL) == 0, "pthread_join failed");
    require(close(group->fd) == 0 && unlink(group->fifo) == 0, "FIFO cleanup failed");
    group->count = 0;
    puts("{}");
}

int main(void)
{
    char line[80], action[16], marker[16];
    int arg;
    set_marker("fgidle");
    require(puts("ready") >= 0 && fflush(stdout) == 0, "cannot announce probe readiness");
    while (fgets(line, sizeof line, stdin)) {
        int fields = sscanf(line, "%15s %15s %d", action, marker, &arg);
        require(fields >= 2, "invalid command");
        if (strcmp(action, "spin") == 0) {
            set_marker(marker);
            flamegraph_spin();
            set_marker("fgidle");
            puts("{}");
        } else if (strcmp(action, "sleep") == 0) {
            require(fields == 3 && arg >= 1 && arg <= 12, "invalid sleep count");
            pace_block_start();
            set_marker(marker);
            printf("{\"elapsed_ns\":[");
            for (int i = 0; i < arg; ++i)
                printf("%s%" PRIu64, i ? "," : "", flamegraph_sleep());
            set_marker("fgidle");
            puts("]}");
        } else if (strcmp(action, "hold") == 0 || strcmp(action, "release") == 0) {
            require(fields == 3 && arg >= 0 && arg < 3, "invalid FIFO group");
            if (strcmp(action, "hold") == 0)
                hold(arg, marker);
            else
                release(arg);
        } else {
            require(false, "unknown action");
        }
        require(fflush(stdout) == 0, "cannot acknowledge probe");
    }
    require(!ferror(stdin) && !groups[0].count && !groups[1].count && !groups[2].count,
            "workload closed with outstanding FIFO waits");
    return EXIT_SUCCESS;
}
