/* Check payload files from an unpacked CPack RPM, not the unified package. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <dirent.h>

static int elf(const char *path) {
    unsigned char header[4];
    FILE *file = fopen(path, "rb");
    if (!file) return 0;
    size_t n = fread(header, 1, sizeof header, file);
    fclose(file);
    return n == sizeof header && memcmp(header, "\177ELF", sizeof header) == 0;
}

int main(int argc, char **argv) {
    if (argc < 5 || !elf(argv[1])) return 1;
    FILE *service = fopen(argv[2], "rb");
    if (!service) return 1;
    char buffer[8192];
    size_t count = fread(buffer, 1, sizeof buffer - 1, service);
    fclose(service);
    buffer[count] = '\0';
    if (!strstr(buffer, "ExecStart=") || !strstr(buffer, "JobLens")) return 1;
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
