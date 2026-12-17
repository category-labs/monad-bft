// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

// LD_PRELOAD shim: once the file PQ_FAIL_TRIGGER exists, write(2) and
// friends on files opened under PQ_FAIL_DIR fail with ENOSPC.

#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

#define MAX_FDS 65536

static unsigned char watched[MAX_FDS];
static unsigned long failed;

static int under_dir(int dirfd, const char *path) {
    const char *dir = getenv("PQ_FAIL_DIR");
    if (!dir || !path) {
        return 0;
    }
    if (path[0] == '/' || dirfd == AT_FDCWD) {
        char resolved[4096];
        if (path[0] != '/') {
            if (!getcwd(resolved, sizeof resolved)) {
                return 0;
            }
            strncat(resolved, "/", sizeof resolved - strlen(resolved) - 1);
            strncat(resolved, path, sizeof resolved - strlen(resolved) - 1);
            path = resolved;
        }
        return strncmp(path, dir, strlen(dir)) == 0;
    }
    return 0;
}

static int active(int fd) {
    if (fd < 0 || fd >= MAX_FDS || !watched[fd]) {
        return 0;
    }
    const char *trigger = getenv("PQ_FAIL_TRIGGER");
    struct stat st;
    return trigger && stat(trigger, &st) == 0;
}

static int track(int fd, int dirfd, const char *path) {
    if (fd >= 0 && fd < MAX_FDS) {
        watched[fd] = (unsigned char)under_dir(dirfd, path);
    }
    return fd;
}

#define REAL(name) static __typeof__(name) *real_##name; if (!real_##name) real_##name = dlsym(RTLD_NEXT, #name)

int open64(const char *path, int flags, ...) {
    REAL(open64);
    va_list ap;
    va_start(ap, flags);
    mode_t mode = va_arg(ap, mode_t);
    va_end(ap);
    return track(real_open64(path, flags, mode), AT_FDCWD, path);
}

int open(const char *path, int flags, ...) {
    REAL(open);
    va_list ap;
    va_start(ap, flags);
    mode_t mode = va_arg(ap, mode_t);
    va_end(ap);
    return track(real_open(path, flags, mode), AT_FDCWD, path);
}

int openat64(int dirfd, const char *path, int flags, ...) {
    REAL(openat64);
    va_list ap;
    va_start(ap, flags);
    mode_t mode = va_arg(ap, mode_t);
    va_end(ap);
    return track(real_openat64(dirfd, path, flags, mode), dirfd, path);
}

int close(int fd) {
    REAL(close);
    if (fd >= 0 && fd < MAX_FDS) {
        watched[fd] = 0;
    }
    return real_close(fd);
}

ssize_t write(int fd, const void *buf, size_t count) {
    REAL(write);
    if (active(fd)) {
        __atomic_add_fetch(&failed, 1, __ATOMIC_RELAXED);
        errno = ENOSPC;
        return -1;
    }
    return real_write(fd, buf, count);
}

ssize_t writev(int fd, const struct iovec *iov, int iovcnt) {
    REAL(writev);
    if (active(fd)) {
        __atomic_add_fetch(&failed, 1, __ATOMIC_RELAXED);
        errno = ENOSPC;
        return -1;
    }
    return real_writev(fd, iov, iovcnt);
}

ssize_t pwrite64(int fd, const void *buf, size_t count, off_t offset) {
    REAL(pwrite64);
    if (active(fd)) {
        __atomic_add_fetch(&failed, 1, __ATOMIC_RELAXED);
        errno = ENOSPC;
        return -1;
    }
    return real_pwrite64(fd, buf, count, offset);
}
