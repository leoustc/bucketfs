/* Linker wrappers for lifecycle tests. No FUSE device or mount syscall is used. */
#define _GNU_SOURCE
#define FUSE_USE_VERSION 35
#include <fuse3/fuse.h>
#include <fuse3/fuse_lowlevel.h>

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {
    char path[PATH_MAX];
    struct fuse *fuse;
    int pipe[2];
    bool mounted;
} fake_mount;

static fake_mount mounts[16];
static int count;

extern int __real_mkdir(const char *path, mode_t mode);
extern int __real_open64(const char *path, int flags, ...);
extern FILE *__real_fopen64(const char *path, const char *mode);
extern char *__real_realpath(const char *path, char *resolved);
extern char *__real___realpath_chk(const char *path, char *resolved, size_t size);
extern int __real_pthread_join(pthread_t thread, void **result);
extern int __real_pthread_create(pthread_t *, const pthread_attr_t *, void *(*)(void *), void *);

static const char *test_config_path(const char *path) {
    if (strcmp(path, "/etc/bucketfs/config")) return path;
    const char *fixture = getenv("BFS_TEST_DEFAULT_CONFIG");
    if (!fixture) abort();
    return fixture;
}

char *__wrap_realpath(const char *path, char *resolved) {
    return __real_realpath(test_config_path(path), resolved);
}

char *__wrap___realpath_chk(const char *path, char *resolved, size_t size) {
    return __real___realpath_chk(test_config_path(path), resolved, size);
}

static const char *test_path(const char *path, char *mapped) {
    const char *prefix = "/bucketfs-test-";
    if (strncmp(path, prefix, strlen(prefix)) != 0) return path;
    int n = snprintf(mapped, PATH_MAX, "%s%s", getenv("BFS_TEST_MOUNTS"), path);
    if (n < 0 || n >= PATH_MAX) abort();
    return mapped;
}

int __wrap_mkdir(const char *path, mode_t mode) {
    char mapped[PATH_MAX];
    return __real_mkdir(test_path(path, mapped), mode);
}

int __wrap_open64(const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, int);
        va_end(ap);
    }
    char mapped[PATH_MAX];
    return __real_open64(test_path(path, mapped), flags, mode);
}

FILE *__wrap_fopen64(const char *path, const char *mode) {
    if (strcmp(path, "/proc/self/mountinfo")) return __real_fopen64(path, mode);
    FILE *file = tmpfile();
    if (!file) return NULL;
    for (int i = 0; i < count; i++) {
        if (mounts[i].mounted)
            fprintf(file, "%d 1 0:1 / %s rw - fuse bucketfs rw\n", i + 2, mounts[i].path);
    }
    if (getenv("BFS_TEST_FOREIGN_CHILD") && count == 2 && mounts[1].mounted)
        fprintf(file, "99 3 0:2 / %s/foreign rw - tmpfs none rw\n", mounts[1].path);
    rewind(file);
    return file;
}

static void event(const char *action, const char *path) {
    FILE *file = __real_fopen64(getenv("BFS_TEST_EVENTS"), "a");
    if (!file) abort();
    fprintf(file, "%ld %s %s\n", (long)getpid(), action, path);
    fclose(file);
}

static fake_mount *record_mount(const char *path, struct fuse *fuse) {
    if (count == (int)(sizeof(mounts) / sizeof(mounts[0]))) abort();
    fake_mount *item = &mounts[count++];
    snprintf(item->path, sizeof(item->path), "%s", path);
    item->mounted = true;
    item->fuse = fuse;
    return item;
}

int __wrap_fuse_mount(struct fuse *fuse, const char *path) {
    const char *failure = getenv("BFS_TEST_FAIL_FUSE");
    if (failure && !strcmp(failure, path)) {
        event("fuse-failed", path);
        errno = EIO;
        return -1;
    }
    fake_mount *item = record_mount(path, fuse);
    if (pipe2(item->pipe, O_CLOEXEC) != 0) abort();
    if (write(item->pipe[1], "I", 1) != 1) abort();
    event("fuse-mounted", path);
    return 0;
}

static fake_mount *session_mount(struct fuse_session *session) {
    for (int i = 0; i < count; i++) {
        if (mounts[i].fuse && fuse_get_session(mounts[i].fuse) == session) return &mounts[i];
    }
    abort();
}

int __wrap_fuse_session_fd(struct fuse_session *session) {
    return session_mount(session)->pipe[0];
}

int __wrap_fuse_session_receive_buf(struct fuse_session *session, struct fuse_buf *buf) {
    (void)buf;
    fake_mount *item = session_mount(session);
    const char *failure = getenv("BFS_TEST_FAIL_INIT");
    if (failure && !strcmp(failure, item->path)) {
        event("fuse-init-failed", item->path);
        return -EIO;
    }
    char init;
    return (int)read(item->pipe[0], &init, sizeof(init));
}

void __wrap_fuse_session_process_buf(struct fuse_session *session, const struct fuse_buf *buf) {
    (void)buf;
    event("fuse-ready", session_mount(session)->path);
}

static int upload_phase(void) {
    for (int i = 0; i < count; i++) if (mounts[i].mounted) return 0;
    return count || getenv("BUCKETFS_SIDECAR_ATTACH");
}

int __wrap_pthread_create(pthread_t *thread, const pthread_attr_t *attr,
                          void *(*start)(void *), void *arg) {
    static int downloads, uploads;
    int upload = upload_phase();
    if (upload && getenv("BFS_TEST_FAIL_SECOND_UPLOAD_THREAD") && uploads == 1) return EAGAIN;
    if (!count && getenv("BFS_TEST_FAIL_SECOND_THREAD") && downloads == 1) return EAGAIN;
    int rc = __real_pthread_create(thread, attr, start, arg);
    if (!rc && (upload || !count)) {
        if (upload) uploads++;
        else downloads++;
        if (getenv("BFS_TEST_TRACE_POOL")) event(upload ? "upload-started" : "download-started", "-");
    }
    return rc;
}

int __wrap_pthread_join(pthread_t thread, void **result) {
    int rc = __real_pthread_join(thread, result);
    int upload = upload_phase();
    /* Report a join error only after the real worker has safely exited. */
    if (!rc && upload && getenv("BFS_TEST_FAIL_UPLOAD_JOIN")) return EINVAL;
    if (!rc && !upload && count) {
        static int joins;
        event("fuse-worker-joined", "-");
        const char *failure = getenv("BFS_TEST_FAIL_FUSE_JOIN");
        if (failure && ++joins == atoi(failure)) return EINVAL;
    }
    else if (!rc && getenv("BFS_TEST_TRACE_POOL")) event(upload ? "upload-joined" : "download-joined", "-");
    return rc;
}

void __wrap_fuse_unmount(struct fuse *fuse) {
    for (int i = 0; i < count; i++) {
        fake_mount *item = &mounts[i];
        if (item->fuse == fuse && item->mounted) {
            for (int j = 0; j < count; j++) {
                size_t n = strlen(item->path);
                if (mounts[j].mounted && !strncmp(mounts[j].path, item->path, n) &&
                    mounts[j].path[n] == '/') abort();
            }
            close(item->pipe[0]);
            close(item->pipe[1]);
            item->fuse = NULL;
            const char *stuck = getenv("BFS_TEST_STUCK_FUSE");
            item->mounted = stuck && !strcmp(stuck, item->path);
            event(item->mounted ? "fuse-unmount-stuck" : "fuse-unmounted", item->path);
            return;
        }
    }
    abort();
}

int __wrap_mount(const char *source, const char *target, const char *type,
                 unsigned long flags, const void *data) {
    (void)type;
    (void)data;
    struct stat st;
    if (flags != MS_BIND || stat(source, &st) != 0 || !S_ISDIR(st.st_mode)) abort();
    const char *failure = getenv("BFS_TEST_FAIL_BIND");
    if (failure && !strcmp(failure, target)) {
        event("bind-failed", target);
        errno = EIO;
        return -1;
    }
    record_mount(target, NULL);
    event("bind-mounted", target);
    return 0;
}

int __wrap_umount2(const char *path, int flags) {
    for (int i = 0; i < count; i++) {
        fake_mount *item = &mounts[i];
        if (item->mounted && item->fuse && !strcmp(item->path, path)) {
            if (flags != UMOUNT_NOFOLLOW) abort();
            __wrap_fuse_unmount(item->fuse);
            if (getenv("BFS_TEST_FUSE_UMOUNT_ERROR")) {
                errno = EBUSY; /* Even an empty follow-up view cannot erase this error. */
                return -1;
            }
            return 0;
        }
        if (item->mounted && !item->fuse && !strcmp(item->path, path)) {
            if (flags == 0 && getenv("BFS_TEST_BUSY_BIND")) {
                event("bind-busy", path);
                errno = EBUSY;
                return -1;
            }
            item->mounted = false;
            event(flags ? "bind-detached" : "bind-unmounted", path);
            return 0;
        }
    }
    abort();
}
