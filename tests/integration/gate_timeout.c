/* Timeout shim used only in the disposable kernel gate to record real ELF tests. */
#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc < 3 || !getenv("JOBLENS_KERNEL_HANDSHAKE")) return 2;
    const char *tested = argv[2];
    if (strcmp(tested, "unshare") == 0) {
        tested = NULL;
        for (int i = 3; i < argc; ++i) {
            if (argv[i][0] == '/') {
                tested = argv[i];
                break;
            }
        }
        if (!tested) return 2;
    }
    FILE *binary = fopen(tested, "rb");
    unsigned char magic[4];
    if (!binary) return 2;
    size_t n = fread(magic, 1, sizeof magic, binary);
    fclose(binary);
    if (n != 4 || memcmp(magic, "\177ELF", 4)) return 2;
    int fd = open(getenv("JOBLENS_KERNEL_HANDSHAKE"), O_WRONLY | O_APPEND);
    if (fd < 0 || dprintf(fd, "start\n") < 0) return 2;
    pid_t child = fork();
    if (child < 0) return 2;
    if (!child) {
        execv("/usr/bin/timeout", argv);
        _exit(127);
    }
    int status = 0;
    while (waitpid(child, &status, 0) < 0) {
        if (errno != EINTR) return 2;
    }
    int result = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
    if (dprintf(fd, "finish %d\n", result) < 0 || close(fd) != 0) return 2;
    return result;
}
