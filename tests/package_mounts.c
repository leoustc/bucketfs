/* Benchmark only. Run the packaged executable with the same simulated
 * mount table as the link-time tests. Never load into the test runner. */
#include "mount_shim.c"
#include <dlfcn.h>

#define EXPORT_SHIM(name) \
    extern __typeof__(__wrap_##name) name \
        __attribute__((alias("__wrap_" #name), visibility("default")))
EXPORT_SHIM(mkdir);
EXPORT_SHIM(open64);
EXPORT_SHIM(fopen64);
EXPORT_SHIM(mount);
EXPORT_SHIM(umount2);
EXPORT_SHIM(fuse_mount);
EXPORT_SHIM(fuse_unmount);
EXPORT_SHIM(fuse_session_fd);
EXPORT_SHIM(fuse_session_receive_buf);
EXPORT_SHIM(fuse_session_process_buf);

/* Only the temporary test bucket path is remapped. */
#define NEXT(name) ((__typeof__(&name))dlsym(RTLD_NEXT, #name))
int __real_mkdir(const char *path, mode_t mode) {
    return NEXT(mkdir)(path, mode);
}
int __real_open64(const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, int);
        va_end(ap);
    }
    return NEXT(open64)(path, flags, mode);
}
FILE *__real_fopen64(const char *path, const char *mode) {
    return NEXT(fopen64)(path, mode);
}
