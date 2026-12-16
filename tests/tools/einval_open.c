/* LD_PRELOAD library: open() fails with EINVAL for every path that contains
 * the value of the EINVAL_OPEN environment variable, with or without O_DIRECT.
 * A caller that keeps retrying is stopped with exit code 99 after
 * MAX_FAILURES such failures.
 */
#undef _FILE_OFFSET_BITS /* declare open() and open64() separately */
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define MAX_FAILURES 1000

static int einval_open(const char *name, const char *path, int flags, mode_t mode)
{
    static int failures;
    const char *match = getenv("EINVAL_OPEN");
    if (match && *match && strstr(path, match)) {
        if (__atomic_add_fetch(&failures, 1, __ATOMIC_RELAXED) > MAX_FAILURES) {
            fprintf(stderr, "einval_open: open(%s) retried %d times\n", path, MAX_FAILURES);
            _exit(99);
        }
        errno = EINVAL;
        return -1;
    }
    int (*libc_open)(const char *, int, ...) = dlsym(RTLD_NEXT, name);
    return libc_open(path, flags, mode);
}

int open(const char *path, int flags, ...)
{
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, mode_t);
        va_end(ap);
    }
    return einval_open("open", path, flags, mode);
}

int open64(const char *path, int flags, ...)
{
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, mode_t);
        va_end(ap);
    }
    return einval_open("open64", path, flags, mode);
}
