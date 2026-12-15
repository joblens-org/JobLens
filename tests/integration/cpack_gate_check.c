/* Check payload files from an unpacked CPack RPM, not the unified package. */
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <dirent.h>
#include <ctype.h>
#include <errno.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static int elf(const char *path) {
    unsigned char header[4];
    FILE *file = fopen(path, "rb");
    if (!file) return 0;
    size_t n = fread(header, 1, sizeof header, file);
    fclose(file);
    return n == sizeof header && memcmp(header, "\177ELF", sizeof header) == 0;
}

static int version_runs(const char *path) {
    struct stat info;
    if (stat(path, &info) != 0 || !S_ISREG(info.st_mode) ||
        !(info.st_mode & (S_IXUSR | S_IXGRP | S_IXOTH)) || access(path, X_OK) != 0) return 0;
    pid_t child = fork();
    if (child < 0) return 0;
    if (child == 0) {
        execl(path, path, "--version", (char *)NULL);
        _exit(127);
    }
    int status;
    while (waitpid(child, &status, 0) < 0) {
        if (errno != EINTR) return 0;
    }
    return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

static int service_executes_job(const char *path) {
    FILE *file = fopen(path, "r");
    if (!file) return 0;
    char *line = NULL;
    size_t capacity = 0;
    ssize_t length;
    int in_service = 0, commands = 0, correct = 0;
    while ((length = getline(&line, &capacity, file)) >= 0) {
        char *p = line;
        while (isspace((unsigned char)*p)) ++p;
        char *end = p + strlen(p);
        while (end > p && isspace((unsigned char)end[-1])) --end;
        *end = '\0';
        if (*p == '#') continue;
        if (*p == '[') { in_service = strcmp(p, "[Service]") == 0; continue; }
        if (!in_service) continue;
        char *equals = strchr(p, '=');
        if (!equals) continue;
        char *key_end = equals;
        while (key_end > p && isspace((unsigned char)key_end[-1])) --key_end;
        *key_end = '\0';
        if (strcmp(p, "ExecStart") != 0) continue;
        ++commands;
        p = equals + 1;
        while (*p == ' ' || *p == '\t') ++p;
        const char *executable = "/usr/bin/JobLens";
        size_t size = strlen(executable);
        if (strncmp(p, executable, size) == 0 && (!p[size] || isspace((unsigned char)p[size]))) correct = 1;
    }
    int ok = !ferror(file) && commands == 1 && correct;
    free(line);
    fclose(file);
    return ok;
}

int main(int argc, char **argv) {
    if (argc < 5 || !elf(argv[1]) || !version_runs(argv[1]) || !service_executes_job(argv[2])) return 1;
    DIR *directory = opendir(argv[3]);
    if (!directory) return 1;
    int objects = 0;
    struct dirent *entry;
    while ((entry = readdir(directory))) {
        size_t length = strlen(entry->d_name);
        if (length >= 6 && strcmp(entry->d_name + length - 6, ".bpf.o") == 0) ++objects;
    }
    closedir(directory);
    if (objects != argc - 4) return 1;
    for (int i = 4; i < argc; ++i) {
        const char *name = strrchr(argv[i], '/');
        name = name ? name + 1 : argv[i];
        size_t len = strlen(name);
        if (len <= 6 || strcmp(name + len - 6, ".bpf.c")) return 1;
        const char *dot = strchr(name, '.');
        if (!dot || dot == name) return 1;
        size_t base = (size_t)(dot - name);
        size_t size = strlen(argv[3]) + base + 8;
        char *path = malloc(size);
        if (!path) return 1;
        snprintf(path, size, "%s/%.*s.bpf.o", argv[3], (int)base, name);
        int ok = elf(path);
        free(path);
        if (!ok) return 1;
    }
    puts("CPack core ELF, service and all BPF objects verified");
    return 0;
}
