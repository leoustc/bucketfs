#define FUSE_USE_VERSION 35
#define _GNU_SOURCE
#define DEFAULT_SECTION "default"
#define DEFAULT_CONFIG_PATH "bucketfs.conf"
#define DEFAULT_LOG_PATH "/var/log/bucketfs.log"

#include <fuse3/fuse.h>
#include <curl/curl.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdbool.h>
#include <stdarg.h>
#include <ctype.h>
#include <sys/statvfs.h>
#include <sys/time.h>
#include <time.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <sys/file.h>
#include <pthread.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <dirent.h>
#include <unistd.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif
#ifndef VERSION_STR
#define VERSION_STR "unknown"
#endif

/* ============================================================
 * CONFIG + GLOBAL STATE
 * ============================================================ */

typedef struct {
    char bucket[256];
    char mount[PATH_MAX];
    char cachepath[PATH_MAX];
    char workdir[PATH_MAX];
    char lastuploadfile[PATH_MAX];
    char endpoint[512];
    char region[64];
    char aws_access_key_id[256];
    char aws_secret_access_key[256];
    bool s3_path_style;
    int download_retries;
} config_t;

typedef struct {
    char root[PATH_MAX];
    char index[PATH_MAX];
    char pid[PATH_MAX];
} paths_t;

typedef struct {
    config_t cfg;
    paths_t path;
    pthread_mutex_t synced_lock;
    char **synced_dirs;
    size_t synced_len;
    size_t synced_cap;
    bool synced_init;
} bucket_ctx;

typedef struct {
    char name[128];
    config_t cfg;
} config_entry;

typedef struct {
    config_entry *items;
    size_t len;
    size_t cap;
} config_list;

typedef struct {
    int fd;
    char path[PATH_MAX];
    bool write_logged;
} file_handle;

static config_t G_cfg;
static paths_t  G_path;
static volatile sig_atomic_t G_shutdown = 0;
static volatile sig_atomic_t G_abort_transfers = 0;
static const char *G_progname = NULL;
static __thread bucket_ctx *G_active_ctx = NULL;

static bucket_ctx *current_ctx(void) {
    if (G_active_ctx) return G_active_ctx;
    struct fuse_context *ctx = fuse_get_context();
    if (ctx && ctx->private_data) return (bucket_ctx *)ctx->private_data;
    return NULL;
}

static config_t *cfg(void) {
    bucket_ctx *ctx = current_ctx();
    return ctx ? &ctx->cfg : &G_cfg;
}

static paths_t *paths(void) {
    bucket_ctx *ctx = current_ctx();
    return ctx ? &ctx->path : &G_path;
}

static void dir_cache_init(bucket_ctx *ctx) {
    if (!ctx) return;
    pthread_mutex_init(&ctx->synced_lock, NULL);
    ctx->synced_dirs = NULL;
    ctx->synced_len = 0;
    ctx->synced_cap = 0;
    ctx->synced_init = true;
}

static bool dir_cache_has(bucket_ctx *ctx, const char *s3_dir) {
    if (!ctx || !ctx->synced_init || !s3_dir) return false;
    bool found = false;
    pthread_mutex_lock(&ctx->synced_lock);
    for (size_t i = 0; i < ctx->synced_len; i++) {
        if (!strcmp(ctx->synced_dirs[i], s3_dir)) {
            found = true;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->synced_lock);
    return found;
}

static void dir_cache_add(bucket_ctx *ctx, const char *s3_dir) {
    if (!ctx || !ctx->synced_init || !s3_dir) return;
    pthread_mutex_lock(&ctx->synced_lock);
    for (size_t i = 0; i < ctx->synced_len; i++) {
        if (!strcmp(ctx->synced_dirs[i], s3_dir)) {
            pthread_mutex_unlock(&ctx->synced_lock);
            return;
        }
    }
    if (ctx->synced_len == ctx->synced_cap) {
        size_t cap = ctx->synced_cap ? ctx->synced_cap * 2 : 64;
        char **p = realloc(ctx->synced_dirs, cap * sizeof(char *));
        if (!p) {
            pthread_mutex_unlock(&ctx->synced_lock);
            return;
        }
        ctx->synced_dirs = p;
        ctx->synced_cap = cap;
    }
    ctx->synced_dirs[ctx->synced_len++] = strdup(s3_dir);
    pthread_mutex_unlock(&ctx->synced_lock);
}

static void dir_cache_free(bucket_ctx *ctx) {
    if (!ctx || !ctx->synced_init) return;
    pthread_mutex_lock(&ctx->synced_lock);
    for (size_t i = 0; i < ctx->synced_len; i++) {
        free(ctx->synced_dirs[i]);
    }
    free(ctx->synced_dirs);
    ctx->synced_dirs = NULL;
    ctx->synced_len = 0;
    ctx->synced_cap = 0;
    pthread_mutex_unlock(&ctx->synced_lock);
    pthread_mutex_destroy(&ctx->synced_lock);
    ctx->synced_init = false;
}

/* ============================================================
 * LOGGING
 * ============================================================ */

static void log_info(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "[INFO] ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n");
    va_end(ap);
}

static void log_warn(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "[WARN] ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n");
    va_end(ap);
}

static int daemonize_to_log(const char *log_path) {
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid > 0) _exit(0);
    if (setsid() < 0) return -1;
    int fd = open(log_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) return -1;
    int devnull = open("/dev/null", O_RDONLY);
    if (devnull >= 0) {
        dup2(devnull, STDIN_FILENO);
        if (devnull > STDERR_FILENO) close(devnull);
    }
    dup2(fd, STDOUT_FILENO);
    dup2(fd, STDERR_FILENO);
    if (fd > STDERR_FILENO) close(fd);
    return 0;
}

static void on_signal(int sig) {
    (void)sig;
    G_shutdown = 1;
    G_abort_transfers = 1;
}

static int curl_xferinfo(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
                         curl_off_t ultotal, curl_off_t ulnow) {
    (void)clientp; (void)dltotal; (void)dlnow; (void)ultotal; (void)ulnow;
    return G_abort_transfers ? 1 : 0;
}

static const char *open_flags_str(int flags, char *buf, size_t cap) {
    const char *acc = "RDONLY";
    switch (flags & O_ACCMODE) {
        case O_WRONLY: acc = "WRONLY"; break;
        case O_RDWR: acc = "RDWR"; break;
        default: acc = "RDONLY"; break;
    }
    snprintf(buf, cap, "%s", acc);
    if (flags & O_CREAT) strncat(buf, "|CREAT", cap - strlen(buf) - 1);
    if (flags & O_TRUNC) strncat(buf, "|TRUNC", cap - strlen(buf) - 1);
    if (flags & O_APPEND) strncat(buf, "|APPEND", cap - strlen(buf) - 1);
    return buf;
}

/* ============================================================
 * UTILITIES
 * ============================================================ */

static void mkdir_p(const char *path) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s", path);
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = 0;
            mkdir(tmp, 0755);
            *p = '/';
        }
    }
    mkdir(tmp, 0755);
}

static int remove_tree(const char *path) {
    DIR *d = opendir(path);
    if (!d) return -errno;
    struct dirent *e;
    int rc = 0;
    while ((e = readdir(d))) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        char buf[PATH_MAX];
        snprintf(buf, sizeof(buf), "%s/%s", path, e->d_name);
        struct stat st;
        if (lstat(buf, &st) != 0) { rc = -errno; break; }
        if (S_ISDIR(st.st_mode)) {
            int r = remove_tree(buf);
            if (r != 0) { rc = r; break; }
            if (rmdir(buf) != 0) { rc = -errno; break; }
        } else {
            if (unlink(buf) != 0) { rc = -errno; break; }
        }
    }
    closedir(d);
    return rc;
}

static bool is_mountpoint(const char *path) {
    FILE *f = fopen("/proc/self/mountinfo", "r");
    if (!f) return false;
    char line[4096];
    bool found = false;
    while (fgets(line, sizeof(line), f)) {
        char *p = line;
        for (int field = 1; field <= 5; field++) {
            char *start = p;
            char *space = strchr(start, ' ');
            if (!space) break;
            *space = '\0';
            p = space + 1;
            if (field == 5) {
                if (!strcmp(start, path)) found = true;
                break;
            }
        }
        if (found) break;
    }
    fclose(f);
    return found;
}

static int unmount_path(const char *path, const char *label) {
    if (!path || !path[0]) return 0;
    if (umount2(path, 0) != 0) {
        int err = errno;
        if (err == EINVAL || err == ENOENT) return 0;
        if (err == ENOTCONN) {
            if (umount2(path, MNT_DETACH) == 0) {
                log_info("umount %s %s (stale)", label, path);
                return 0;
            }
            if (errno == EINVAL || errno == ENOENT) return 0;
        }
        log_warn("umount %s failed %s rc=%d", label, path, -errno);
        return -errno;
    }
    log_info("umount %s %s", label, path);
    return 0;
}

static void ensure_parent(const char *path) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s", path);
    char *p = strrchr(tmp, '/');
    if (p) {
        *p = 0;
        mkdir_p(tmp);
    }
}

static void kill_fusermount_for_mount(const char *mount) {
    if (!mount || !mount[0]) return;
    DIR *d = opendir("/proc");
    if (!d) return;
    struct dirent *e;
    pid_t self = getpid();
    while ((e = readdir(d))) {
        if (!isdigit((unsigned char)e->d_name[0])) continue;
        pid_t pid = (pid_t)atoi(e->d_name);
        if (pid <= 0 || pid == self) continue;
        char cmdline_path[PATH_MAX];
        snprintf(cmdline_path, sizeof(cmdline_path), "/proc/%d/cmdline", (int)pid);
        int fd = open(cmdline_path, O_RDONLY);
        if (fd < 0) continue;
        char buf[4096];
        ssize_t n = read(fd, buf, sizeof(buf) - 1);
        close(fd);
        if (n <= 0) continue;
        buf[n] = '\0';
        bool is_fuse = false;
        bool has_mount = false;
        for (char *p = buf; p < buf + n; ) {
            size_t len = strlen(p);
            if (len == 0) break;
            if (!is_fuse) {
                if (strstr(p, "fusermount3") || strstr(p, "fusermount")) {
                    is_fuse = true;
                }
            }
            if (!strcmp(p, mount)) {
                has_mount = true;
            }
            p += len + 1;
        }
        if (is_fuse && has_mount) {
            log_info("shutdown kill fusermount pid=%d mount=%s", (int)pid, mount);
            kill(pid, SIGTERM);
            usleep(200000);
            if (kill(pid, 0) == 0) {
                kill(pid, SIGKILL);
            }
        }
    }
    closedir(d);
}

static void local_path(const char *fuse, char *out) {
    if (!fuse || !fuse[0]) {
        snprintf(out, PATH_MAX, "%s", paths()->root);
        return;
    }
    if (fuse[0] == '/') snprintf(out, PATH_MAX, "%s%s", paths()->root, fuse);
    else snprintf(out, PATH_MAX, "%s/%s", paths()->root, fuse);
}

static void s3_path_from_fuse(const char *fuse, char *out, size_t cap) {
    if (!fuse || !fuse[0]) {
        snprintf(out, cap, "%s", cfg()->mount);
        return;
    }
    if (fuse[0] == '/') snprintf(out, cap, "%s%s", cfg()->mount, fuse);
    else snprintf(out, cap, "%s/%s", cfg()->mount, fuse);
}

static void s3_dir_from_fuse(const char *fuse, char *out, size_t cap) {
    s3_path_from_fuse(fuse, out, cap);
    size_t n = strlen(out);
    if (n == 0 || out[n - 1] == '/') return;
    if (n + 1 < cap) {
        out[n] = '/';
        out[n + 1] = '\0';
    }
}

static void fuse_path_from_s3(const char *abs, char *out, size_t cap) {
    if (!abs || !abs[0]) {
        snprintf(out, cap, "/");
        return;
    }
    size_t n = strlen(cfg()->mount);
    if (cfg()->mount[0] && strncmp(abs, cfg()->mount, n) == 0) {
        if (abs[n] == '\0') {
            snprintf(out, cap, "/");
            return;
        }
        if (abs[n] == '/') {
            snprintf(out, cap, "%s", abs + n);
            return;
        }
    }
    snprintf(out, cap, "%s", abs);
}

/* Forward declarations for S3 stubs */
static int s3_download(const char *fuse_path, const char *local);
static int s3_upload(const char *fuse_path, const char *local);
static int s3_delete(const char *fuse_path);
static int s3_list_prefix(const char *fuse_path,
                          int (*cb)(const char *, void *),
                          void *arg);
static int s3_object_stat(const char *s3_path, long long *size_out);
static bool s3_prefix_exists(const char *s3_prefix);
static int prefetch_one(const char *path, void *arg);

static bool is_in_workdir(const char *path) {
    if (!cfg()->workdir[0] || strcmp(cfg()->workdir, "/") == 0) return false;
    if (!path || path[0] != '/') return false;
    char s3_path[PATH_MAX];
    s3_path_from_fuse(path, s3_path, sizeof(s3_path));
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s", cfg()->workdir);
    size_t len = strlen(tmp);
    while (len > 1 && tmp[len - 1] == '/') {
        tmp[--len] = '\0';
    }
    size_t n = strlen(tmp);
    if (strncmp(s3_path, tmp, n) != 0) return false;
    return s3_path[n] == '\0' || s3_path[n] == '/';
}

static int deny_write_outside(const char *op, const char *path) {
    if (is_in_workdir(path)) return 0;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_warn("deny %s outside workdir %s", op, abs_path);
    return -EROFS;
}

static void normalize_abs_path(const char *in, char *out, size_t cap) {
    char tmp[PATH_MAX];
    char *parts[PATH_MAX / 2];
    size_t count = 0;
    if (!in || !in[0] || cap == 0) {
        if (cap > 0) out[0] = '\0';
        return;
    }
    snprintf(tmp, sizeof(tmp), "%s", in);
    char *p = tmp;
    while (*p == '/') p++;
    while (*p) {
        char *start = p;
        while (*p && *p != '/') p++;
        if (*p) *p++ = '\0';
        if (!strcmp(start, ".") || start[0] == '\0') continue;
        if (!strcmp(start, "..")) {
            if (count > 0) count--;
            continue;
        }
        if (count < (sizeof(parts) / sizeof(parts[0]))) {
            parts[count++] = start;
        }
    }
    size_t len = 0;
    if (len < cap) out[len++] = '/';
    for (size_t i = 0; i < count && len < cap; i++) {
        size_t n = strlen(parts[i]);
        if (i > 0 && len + 1 < cap) out[len++] = '/';
        if (len + n >= cap) n = cap - len - 1;
        memcpy(out + len, parts[i], n);
        len += n;
    }
    if (len >= cap) len = cap - 1;
    out[len] = '\0';
}

static bool symlink_target_fuse(const char *from, const char *to, char *out, size_t cap) {
    if (!from || !from[0] || cap == 0) return false;
    if (from[0] == '/') {
        size_t mlen = strlen(cfg()->mount);
        if (cfg()->mount[0] && strncmp(from, cfg()->mount, mlen) == 0 &&
            (from[mlen] == '\0' || from[mlen] == '/')) {
            const char *rest = from + mlen;
            if (rest[0] == '\0') rest = "/";
            normalize_abs_path(rest, out, cap);
            return true;
        }
        return false;
    }
    char base[PATH_MAX];
    snprintf(base, sizeof(base), "%s", to ? to : "/");
    char *slash = strrchr(base, '/');
    if (slash) {
        if (slash == base) {
            slash[1] = '\0';
        } else {
            *slash = '\0';
        }
    } else {
        snprintf(base, sizeof(base), "/");
    }
    char joined[PATH_MAX];
    if (!strcmp(base, "/")) snprintf(joined, sizeof(joined), "/%s", from);
    else snprintf(joined, sizeof(joined), "%s/%s", base, from);
    normalize_abs_path(joined, out, cap);
    return true;
}

static int ensure_cached_any(const char *fuse_path) {
    char local[PATH_MAX];
    struct stat st;
    char s3_path[PATH_MAX];
    bool local_is_dir = false;
    bool local_is_reg = false;
    local_path(fuse_path, local);
    if (lstat(local, &st) == 0) {
        local_is_dir = S_ISDIR(st.st_mode);
        local_is_reg = S_ISREG(st.st_mode);
        if (local_is_reg && st.st_size > 0) return 0;
        if (!local_is_reg && !local_is_dir) return 0;
        /* dirs or zero-size regular files: check S3 */
    }
    s3_path_from_fuse(fuse_path, s3_path, sizeof(s3_path));
    long long size = 0;
    int stat_rc = s3_object_stat(s3_path, &size);
    if (stat_rc == 0) {
        if (local_is_dir) return -EISDIR;
        ensure_parent(local);
        char abs_path[PATH_MAX];
        s3_path_from_fuse(fuse_path, abs_path, sizeof(abs_path));
        log_info("fetch %s", abs_path);
        struct timeval t0, t1;
        gettimeofday(&t0, NULL);
        int rc = s3_download(s3_path, local);
        gettimeofday(&t1, NULL);
        long long sz = (lstat(local, &st) == 0) ? (long long)st.st_size : -1;
        long long dt_ms = (long long)(t1.tv_sec - t0.tv_sec) * 1000LL +
                          (long long)(t1.tv_usec - t0.tv_usec) / 1000LL;
        if (dt_ms < 0) dt_ms = 0;
        double mb_s = 0.0;
        if (sz > 0 && dt_ms > 0) {
            mb_s = ((double)sz / (1024.0 * 1024.0)) / ((double)dt_ms / 1000.0);
        }
        log_info("fetch done %s size=%lld time_ms=%lld speed_mbps=%.2f",
                 abs_path, sz, dt_ms, mb_s);
        if (rc != 0) {
            log_warn("fetch failed %s rc=%d", abs_path, rc);
        }
        return rc;
    }
    if (stat_rc == -ENOENT) {
        char s3_dir[PATH_MAX];
        s3_dir_from_fuse(fuse_path, s3_dir, sizeof(s3_dir));
        if (!s3_prefix_exists(s3_dir)) {
            if (fuse_path && !strcmp(fuse_path, "/")) return 0;
            return -ENOENT;
        }
        if (lstat(local, &st) == 0 && !S_ISDIR(st.st_mode)) {
            (void)remove(local);
        }
        mkdir_p(local);
        return 0;
    }
    return stat_rc;
}

static int ensure_cached(const char *fuse_path) {
    if (is_in_workdir(fuse_path)) return 0;
    return ensure_cached_any(fuse_path);
}

static int sync_dir_full(const char *fuse_path) {
    if (!fuse_path) return -EINVAL;
    char s3_dir[PATH_MAX];
    s3_dir_from_fuse(fuse_path, s3_dir, sizeof(s3_dir));
    if (!s3_prefix_exists(s3_dir)) return -ENOENT;
    char local_dir[PATH_MAX];
    local_path(fuse_path, local_dir);
    mkdir_p(local_dir);
    log_info("sync dir %s", s3_dir);
    int rc = s3_list_prefix(s3_dir, prefetch_one, NULL);
    if (rc != 0) log_warn("sync dir failed %s rc=%d", s3_dir, rc);
    if (rc == 0) dir_cache_add(current_ctx(), s3_dir);
    return rc;
}

/* ============================================================
 * PATH SETUP
 * ============================================================ */

static void make_paths(void) {
    const char *base = cfg()->cachepath[0] ? cfg()->cachepath : "/";

    if (strcmp(base, "/") == 0) {
        snprintf(paths()->root, PATH_MAX, "/.%s", cfg()->bucket);
    } else {
        char tmp[PATH_MAX];
        snprintf(tmp, sizeof(tmp), "%s", base);
        size_t n = strlen(tmp);
        if (n > 1 && tmp[n - 1] == '/') tmp[n - 1] = 0;
        snprintf(paths()->root, PATH_MAX, "%s/.%s", tmp, cfg()->bucket);
    }

    snprintf(paths()->index,   PATH_MAX, "%s.index",   paths()->root);
    snprintf(paths()->pid,     PATH_MAX, "%s.pid",     paths()->root);
}

static int bind_mount_workdir(void) {
    if (!cfg()->workdir[0]) return 0;
    if (!strcmp(cfg()->workdir, cfg()->mount)) {
        log_warn("bind mount skipped (workdir is mount root)");
        return 0;
    }
    char fuse_workdir[PATH_MAX];
    fuse_path_from_s3(cfg()->workdir, fuse_workdir, sizeof(fuse_workdir));
    if (!strcmp(fuse_workdir, "/")) {
        log_warn("bind mount skipped (workdir is mount root)");
        return 0;
    }
    if (is_mountpoint(cfg()->workdir)) return 0;
    log_info("bind mount attempt workdir=%s", cfg()->workdir);
    char local_workdir[PATH_MAX];
    local_path(fuse_workdir, local_workdir);
    mkdir_p(local_workdir);
    mkdir_p(cfg()->workdir);
    {
        struct stat st;
        if (lstat(local_workdir, &st) != 0 || !S_ISDIR(st.st_mode)) {
            log_warn("bind source not dir %s rc=%d", local_workdir, -errno);
        }
        if (lstat(cfg()->workdir, &st) != 0) {
            log_warn("bind target missing %s rc=%d", cfg()->workdir, -errno);
        }
    }
    if (mount(local_workdir, cfg()->workdir, NULL, MS_BIND, NULL) != 0) {
        int mrc = -errno;
        log_warn("bind mount failed %s -> %s rc=%d err=%s",
                 local_workdir, cfg()->workdir, mrc, strerror(errno));
        return -errno;
    }
    {
        unsigned long remount_flags = MS_BIND | MS_REMOUNT | MS_NOATIME | MS_NODIRATIME;
#ifdef MS_LAZYTIME
        remount_flags |= MS_LAZYTIME;
#endif
        if (mount(NULL, cfg()->workdir, NULL, remount_flags, NULL) != 0) {
            int remount_err = -errno;
#ifdef MS_LAZYTIME
            unsigned long fallback_flags = remount_flags & ~((unsigned long)MS_LAZYTIME);
            if (mount(NULL, cfg()->workdir, NULL, fallback_flags, NULL) != 0) {
                log_warn("bind remount opts failed %s rc=%d", cfg()->workdir, -errno);
            } else {
                log_warn("bind remount dropped lazytime rc=%d", remount_err);
            }
#else
            log_warn("bind remount opts failed %s rc=%d", cfg()->workdir, remount_err);
#endif
        }
    }
    log_info("bind mounted workdir %s -> %s", local_workdir, cfg()->workdir);
    return 0;
}

static int unmount_workdir_bind(void) {
    if (!cfg()->workdir[0]) return 0;
    if (!strcmp(cfg()->workdir, cfg()->mount)) return 0;
    if (!strcmp(cfg()->workdir, "/")) return 0;
    return unmount_path(cfg()->workdir, "workdir");
}

static int stop_fuse_mounts(const char *op, bool killfs) {
    const char *label = op ? op : "stop";
    int wd_rc = unmount_workdir_bind();
    int um_rc = unmount_path(cfg()->mount, "fuse");
    if (um_rc != 0 || killfs) {
        FILE *pf = fopen(paths()->pid, "r");
        int pid = 0;
        if (pf) {
            if (fscanf(pf, "%d", &pid) != 1) {
                log_warn("%s read pid failed %s", label, paths()->pid);
            }
            fclose(pf);
        }
        if (pid > 0) {
            kill(pid, SIGTERM);
            usleep(200000);
            if (um_rc != 0) {
                um_rc = unmount_path(cfg()->mount, "fuse");
            }
        }
    }
    if (wd_rc != 0 || um_rc != 0) {
        log_warn("%s unmount failed", label);
        return -1;
    }
    return 0;
}


/* ============================================================
 * CONFIG PARSER (INI)
 * ============================================================ */

static void config_defaults(config_t *c) {
    memset(c, 0, sizeof(*c));
    c->s3_path_style = true;
    c->download_retries = 5;
    snprintf(c->cachepath, sizeof(c->cachepath), "/tmp/bucketfs");
    snprintf(c->lastuploadfile, sizeof(c->lastuploadfile), ".exitcode");
}

static char *trim_space(char *s) {
    if (!s) return s;
    while (isspace((unsigned char)*s)) s++;
    char *end = s + strlen(s);
    while (end > s && isspace((unsigned char)end[-1])) end--;
    *end = '\0';
    return s;
}

static void strip_inline_comment(char *s) {
    if (!s) return;
    bool in_single = false;
    bool in_double = false;
    for (char *p = s; *p; p++) {
        if (*p == '\'' && !in_double) {
            in_single = !in_single;
        } else if (*p == '"' && !in_single) {
            in_double = !in_double;
        } else if (!in_single && !in_double && (*p == '#' || *p == ';')) {
            *p = '\0';
            break;
        }
    }
    (void)trim_space(s);
}

static void strip_quotes(char *s) {
    if (!s || !s[0]) return;
    char q = s[0];
    size_t n = strlen(s);
    if ((q == '\'' || q == '"') && n >= 2 && s[n - 1] == q) {
        memmove(s, s + 1, n - 2);
        s[n - 2] = '\0';
    }
}

static int config_list_add(config_list *list, const char *name) {
    if (!list || !name || !name[0]) return -EINVAL;
    if (list->len == list->cap) {
        size_t cap = list->cap ? list->cap * 2 : 8;
        config_entry *p = realloc(list->items, cap * sizeof(*p));
        if (!p) return -ENOMEM;
        list->items = p;
        list->cap = cap;
    }
    config_entry *entry = &list->items[list->len++];
    memset(entry, 0, sizeof(*entry));
    snprintf(entry->name, sizeof(entry->name), "%s", name);
    config_defaults(&entry->cfg);
    return 0;
}

static void config_list_free(config_list *list) {
    if (!list) return;
    free(list->items);
    list->items = NULL;
    list->len = 0;
    list->cap = 0;
}

static void config_finalize_entry(config_entry *entry) {
    if (!entry) return;
    if (!entry->cfg.bucket[0] && entry->name[0]) {
        snprintf(entry->cfg.bucket, sizeof(entry->cfg.bucket), "%s", entry->name);
    }
    if (entry->cfg.download_retries <= 0) entry->cfg.download_retries = 5;
    if (entry->cfg.bucket[0]) {
        snprintf(entry->cfg.mount, sizeof(entry->cfg.mount), "/%s", entry->cfg.bucket);
    }
}

static bool config_is_complete(const config_t *c) {
    if (!c) return false;
    return c->bucket[0] && c->endpoint[0] && c->region[0] &&
           c->aws_access_key_id[0] && c->aws_secret_access_key[0];
}

static int load_config_all(const char *file, config_list *out) {
    if (!file || !out) return -EINVAL;
    FILE *f = fopen(file, "r");
    if (!f) return -1;

    char line[1024];
    config_entry *cur = NULL;

    while (fgets(line, sizeof(line), f)) {
        char *p = trim_space(line);
        if (!p[0] || p[0] == '#' || p[0] == ';') continue;

        if (p[0] == '[') {
            char *end = strchr(p, ']');
            if (!end) continue;
            *end = '\0';
            char *name = trim_space(p + 1);
            if (!name[0]) continue;
            if (config_list_add(out, name) != 0) {
                fclose(f);
                return -ENOMEM;
            }
            cur = &out->items[out->len - 1];
            continue;
        }

        if (!cur) continue;

        char *eq = strchr(p, '=');
        if (!eq) continue;
        *eq = '\0';
        char *k = trim_space(p);
        char *v = trim_space(eq + 1);
        strip_inline_comment(v);
        strip_quotes(v);
        v = trim_space(v);

        if (!strcmp(k, "bucket")) snprintf(cur->cfg.bucket, sizeof(cur->cfg.bucket), "%s", v);
        else if (!strcmp(k, "cachepath") || !strcmp(k, "cachpath"))
            snprintf(cur->cfg.cachepath, sizeof(cur->cfg.cachepath), "%s", v);
        else if (!strcmp(k, "workdir"))
            snprintf(cur->cfg.workdir, sizeof(cur->cfg.workdir), "%s", v);
        else if (!strcmp(k, "lastuploadfile"))
            snprintf(cur->cfg.lastuploadfile, sizeof(cur->cfg.lastuploadfile), "%s", v);
        else if (!strcmp(k, "endpoint"))
            snprintf(cur->cfg.endpoint, sizeof(cur->cfg.endpoint), "%s", v);
        else if (!strcmp(k, "region"))
            snprintf(cur->cfg.region, sizeof(cur->cfg.region), "%s", v);
        else if (!strcmp(k, "aws_access_key_id"))
            snprintf(cur->cfg.aws_access_key_id, sizeof(cur->cfg.aws_access_key_id), "%s", v);
        else if (!strcmp(k, "aws_secret_access_key"))
            snprintf(cur->cfg.aws_secret_access_key, sizeof(cur->cfg.aws_secret_access_key), "%s", v);
        else if (!strcmp(k, "download_retries"))
            cur->cfg.download_retries = atoi(v);
        else if (!strcmp(k, "s3PathStyleAccess")) {
            if (!strcmp(v, "false") || !strcmp(v, "0") || !strcmp(v, "no")) cur->cfg.s3_path_style = false;
            else cur->cfg.s3_path_style = true;
        }
    }
    fclose(f);

    size_t out_i = 0;
    for (size_t i = 0; i < out->len; i++) {
        config_entry *entry = &out->items[i];
        config_finalize_entry(entry);
        if (!config_is_complete(&entry->cfg)) {
            log_warn("config section %s missing required fields", entry->name[0] ? entry->name : "(unknown)");
            continue;
        }
        if (out_i != i) out->items[out_i] = *entry;
        out_i++;
    }
    out->len = out_i;

    return out->len > 0 ? 0 : -1;
}

static const config_entry *config_list_find(const config_list *list, const char *name) {
    if (!list || !name || !name[0]) return NULL;
    for (size_t i = 0; i < list->len; i++) {
        const config_entry *entry = &list->items[i];
        if (!strcmp(entry->name, name) || !strcmp(entry->cfg.bucket, name)) return entry;
    }
    return NULL;
}

/* ============================================================
 * S3 HELPERS
 * ============================================================ */

typedef struct {
    char *data;
    size_t len;
} mem_buf;

static size_t curl_write_mem(void *ptr, size_t size, size_t nmemb, void *userdata) {
    mem_buf *b = (mem_buf*)userdata;
    size_t n = size * nmemb;
    char *p = realloc(b->data, b->len + n + 1);
    if (!p) return 0;
    b->data = p;
    memcpy(b->data + b->len, ptr, n);
    b->len += n;
    b->data[b->len] = '\0';
    return n;
}

static size_t curl_write_file(void *ptr, size_t size, size_t nmemb, void *userdata) {
    FILE *f = (FILE*)userdata;
    return fwrite(ptr, size, nmemb, f);
}

static void hex_encode(const unsigned char *in, size_t n, char *out_hex, size_t out_cap) {
    static const char *hex = "0123456789abcdef";
    if (out_cap < n * 2 + 1) return;
    for (size_t i = 0; i < n; i++) {
        out_hex[i*2]   = hex[(in[i] >> 4) & 0xF];
        out_hex[i*2+1] = hex[in[i] & 0xF];
    }
    out_hex[n*2] = '\0';
}

static void sha256_hex(const char *data, size_t len, char out_hex[65]) {
    unsigned char h[SHA256_DIGEST_LENGTH];
    SHA256((const unsigned char*)data, len, h);
    hex_encode(h, sizeof(h), out_hex, 65);
}

static void hmac_sha256(const unsigned char *key, size_t keylen,
                        const unsigned char *msg, size_t msglen,
                        unsigned char out[SHA256_DIGEST_LENGTH]) {
    unsigned int outlen = 0;
    unsigned char *res = HMAC(EVP_sha256(), key, (int)keylen, msg, msglen, NULL, &outlen);
    if (!res || outlen != SHA256_DIGEST_LENGTH) return;
    memcpy(out, res, SHA256_DIGEST_LENGTH);
}

static void iso8601_basic(time_t t, char amz_date[17], char date_yyyymmdd[9]) {
    struct tm g;
    gmtime_r(&t, &g);
    snprintf(amz_date, 17, "%04d%02d%02dT%02d%02d%02dZ",
             g.tm_year + 1900, g.tm_mon + 1, g.tm_mday,
             g.tm_hour, g.tm_min, g.tm_sec);
    snprintf(date_yyyymmdd, 9, "%04d%02d%02d",
             g.tm_year + 1900, g.tm_mon + 1, g.tm_mday);
}

static void parse_host_from_endpoint(const char *endpoint, const char *bucket,
                                     bool path_style, char *host_out, size_t cap) {
    const char *p = endpoint;
    const char *s = strstr(p, "://");
    if (s) p = s + 3;
    const char *slash = strchr(p, '/');
    size_t n = slash ? (size_t)(slash - p) : strlen(p);
    if (n + 1 > cap) n = cap - 1;
    if (path_style) {
        memcpy(host_out, p, n);
        host_out[n] = '\0';
        return;
    }
    if (bucket && bucket[0]) {
        size_t bn = strlen(bucket);
        if (bn + 1 + n + 1 > cap) bn = cap > n + 2 ? cap - n - 2 : 0;
        snprintf(host_out, cap, "%s.%.*s", bucket, (int)n, p);
        return;
    }
    memcpy(host_out, p, n);
    host_out[n] = '\0';
}

static void url_encode(const char *in, char *out, size_t cap) {
    static const char *hex = "0123456789ABCDEF";
    size_t o = 0;
    for (size_t i = 0; in[i] && o + 4 < cap; i++) {
        unsigned char c = (unsigned char)in[i];
        if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
            (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~') {
            out[o++] = (char)c;
        } else {
            out[o++] = '%';
            out[o++] = hex[(c >> 4) & 0xF];
            out[o++] = hex[c & 0xF];
        }
    }
    out[o] = '\0';
}

static char *aws_sigv4_authorization(const char *method,
                                     const char *canonical_uri,
                                     const char *canonical_query,
                                     const char *host,
                                     const char *amz_date,
                                     const char *date_yyyymmdd,
                                     const char *region,
                                     const char *access_key,
                                     const char *secret_key,
                                     const char *service,
                                     const char *signed_headers,
                                     const char *payload_hash) {
    char canonical_headers[1024];
    snprintf(canonical_headers, sizeof(canonical_headers),
             "host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
             host, payload_hash, amz_date);

    size_t cr_len = strlen(method) + strlen(canonical_uri) + strlen(canonical_query) +
                    strlen(canonical_headers) + strlen(signed_headers) + strlen(payload_hash) + 64;
    char *canonical_request = (char*)malloc(cr_len);
    if (!canonical_request) return NULL;
    snprintf(canonical_request, cr_len,
             "%s\n%s\n%s\n%s\n%s\n%s",
             method, canonical_uri, canonical_query, canonical_headers, signed_headers, payload_hash);

    char cr_hash[65];
    sha256_hex(canonical_request, strlen(canonical_request), cr_hash);
    free(canonical_request);

    char scope[256];
    snprintf(scope, sizeof(scope), "%s/%s/%s/aws4_request", date_yyyymmdd, region, service);

    char sts[1024];
    snprintf(sts, sizeof(sts), "AWS4-HMAC-SHA256\n%s\n%s\n%s", amz_date, scope, cr_hash);

    unsigned char kDate[SHA256_DIGEST_LENGTH], kRegion[SHA256_DIGEST_LENGTH],
                  kService[SHA256_DIGEST_LENGTH], kSigning[SHA256_DIGEST_LENGTH];

    char kSecret[256];
    snprintf(kSecret, sizeof(kSecret), "AWS4%s", secret_key);

    hmac_sha256((unsigned char*)kSecret, strlen(kSecret),
                (unsigned char*)date_yyyymmdd, strlen(date_yyyymmdd), kDate);
    hmac_sha256(kDate, SHA256_DIGEST_LENGTH,
                (unsigned char*)region, strlen(region), kRegion);
    hmac_sha256(kRegion, SHA256_DIGEST_LENGTH,
                (unsigned char*)service, strlen(service), kService);
    hmac_sha256(kService, SHA256_DIGEST_LENGTH,
                (unsigned char*)"aws4_request", strlen("aws4_request"), kSigning);

    unsigned char sigbin[SHA256_DIGEST_LENGTH];
    hmac_sha256(kSigning, SHA256_DIGEST_LENGTH,
                (unsigned char*)sts, strlen(sts), sigbin);

    char sighex[65];
    hex_encode(sigbin, sizeof(sigbin), sighex, sizeof(sighex));

    char *auth = (char*)malloc(1024);
    if (!auth) return NULL;
    snprintf(auth, 1024,
             "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
             access_key, scope, signed_headers, sighex);
    return auth;
}

static int s3_key_from_path(const char *s3_path, char *out, size_t cap) {
    if (!s3_path || s3_path[0] != '/') return -EINVAL;
    size_t blen = strlen(cfg()->bucket);
    if (strncmp(s3_path + 1, cfg()->bucket, blen) != 0) return -EINVAL;
    const char *p = s3_path + 1 + blen;
    if (*p == '/') p++;
    snprintf(out, cap, "%s", p);
    return 0;
}

static void s3_canonical_uri(const char *key, char *out, size_t cap) {
    if (cfg()->s3_path_style) {
        if (!key || key[0] == '\0') snprintf(out, cap, "/%s", cfg()->bucket);
        else snprintf(out, cap, "/%s/%s", cfg()->bucket, key);
    } else {
        if (!key || key[0] == '\0') snprintf(out, cap, "/");
        else snprintf(out, cap, "/%s", key);
    }
}

static void split_endpoint(const char *endpoint,
                           char *scheme, size_t scheme_cap,
                           char *host, size_t host_cap,
                           char *suffix, size_t suffix_cap) {
    const char *p = endpoint;
    const char *s = strstr(p, "://");
    if (s) {
        size_t n = (size_t)(s - p);
        if (n + 1 > scheme_cap) n = scheme_cap - 1;
        memcpy(scheme, p, n);
        scheme[n] = '\0';
        p = s + 3;
    } else {
        snprintf(scheme, scheme_cap, "https");
    }
    const char *slash = strchr(p, '/');
    size_t hn = slash ? (size_t)(slash - p) : strlen(p);
    if (hn + 1 > host_cap) hn = host_cap - 1;
    memcpy(host, p, hn);
    host[hn] = '\0';
    if (slash) snprintf(suffix, suffix_cap, "%s", slash);
    else suffix[0] = '\0';
}

static char *build_s3_url(const char *key, const char *query) {
    char scheme[16], host[512], suffix[512];
    split_endpoint(cfg()->endpoint, scheme, sizeof(scheme), host, sizeof(host),
                   suffix, sizeof(suffix));
    size_t cap = PATH_MAX * 2;
    char *url = (char*)malloc(cap);
    if (!url) return NULL;
    if (cfg()->s3_path_style) {
        if (!key || key[0] == '\0') {
            snprintf(url, cap, "%s://%s%s/%s%s", scheme, host, suffix,
                     cfg()->bucket, query ? query : "");
        } else {
            snprintf(url, cap, "%s://%s%s/%s/%s%s", scheme, host, suffix,
                     cfg()->bucket, key, query ? query : "");
        }
    } else {
        if (!key || key[0] == '\0') {
            snprintf(url, cap, "%s://%s.%s%s%s", scheme, cfg()->bucket, host,
                     suffix, query ? query : "");
        } else {
            snprintf(url, cap, "%s://%s.%s%s/%s%s", scheme, cfg()->bucket, host,
                     suffix, key, query ? query : "");
        }
    }
    return url;
}

static int s3_signed_request(const char *method,
                             const char *key,
                             const char *query,
                             FILE *out_fp,
                             const char *upload_path,
                             mem_buf *out_mem,
                             const char *range,
                             curl_off_t *content_len_out,
                             long *http_code_out) {
    CURL *curl = curl_easy_init();
    if (!curl) return -EIO;

    char host[512];
    parse_host_from_endpoint(cfg()->endpoint, cfg()->bucket, cfg()->s3_path_style, host, sizeof(host));

    time_t now = time(NULL);
    char amz_date[17], ymd[9];
    iso8601_basic(now, amz_date, ymd);

    char canon_uri[PATH_MAX];
    s3_canonical_uri(key, canon_uri, sizeof(canon_uri));

    const char *payload_hash = "UNSIGNED-PAYLOAD";
    const char *signed_headers = "host;x-amz-content-sha256;x-amz-date";
    char *auth = aws_sigv4_authorization(method, canon_uri, query ? query + 1 : "",
                                         host, amz_date, ymd,
                                         cfg()->region, cfg()->aws_access_key_id,
                                         cfg()->aws_secret_access_key,
                                         "s3", signed_headers, payload_hash);
    if (!auth) {
        curl_easy_cleanup(curl);
        return -EIO;
    }

    struct curl_slist *headers = NULL;
    char h1[1024], h2[1024], h3[2048];
    snprintf(h1, sizeof(h1), "Host: %s", host);
    snprintf(h2, sizeof(h2), "x-amz-date: %s", amz_date);
    snprintf(h3, sizeof(h3), "Authorization: %s", auth);
    headers = curl_slist_append(headers, h1);
    headers = curl_slist_append(headers, "x-amz-content-sha256: UNSIGNED-PAYLOAD");
    headers = curl_slist_append(headers, h2);
    headers = curl_slist_append(headers, h3);

    char *url = build_s3_url(key, query);
    if (!url) {
        curl_slist_free_all(headers);
        free(auth);
        curl_easy_cleanup(curl);
        return -EIO;
    }

    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, curl_xferinfo);
    curl_easy_setopt(curl, CURLOPT_XFERINFODATA, NULL);
    curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
    if (range && range[0]) {
        curl_easy_setopt(curl, CURLOPT_RANGE, range);
    }
    if (strcmp(method, "HEAD") == 0) {
        curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
    }

    if (out_fp) {
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_file);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, out_fp);
    } else if (out_mem) {
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_mem);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, out_mem);
    }

    FILE *up = NULL;
    struct stat st;
    if (upload_path) {
        up = fopen(upload_path, "rb");
        if (!up) {
            free(url);
            curl_slist_free_all(headers);
            free(auth);
            curl_easy_cleanup(curl);
            return -errno;
        }
        if (stat(upload_path, &st) != 0) {
            fclose(up);
            free(url);
            curl_slist_free_all(headers);
            free(auth);
            curl_easy_cleanup(curl);
            return -errno;
        }
        curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);
        curl_easy_setopt(curl, CURLOPT_READDATA, up);
        curl_easy_setopt(curl, CURLOPT_INFILESIZE_LARGE, (curl_off_t)st.st_size);
    }

    CURLcode res = curl_easy_perform(curl);
    long code = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &code);
    if (http_code_out) *http_code_out = code;
    if (content_len_out) {
        curl_off_t clen = -1;
        if (curl_easy_getinfo(curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &clen) == CURLE_OK) {
            *content_len_out = clen;
        } else {
            *content_len_out = -1;
        }
    }

    if (up) fclose(up);
    free(url);
    curl_slist_free_all(headers);
    free(auth);
    curl_easy_cleanup(curl);

    if (res != CURLE_OK) return G_abort_transfers ? -EINTR : -EIO;
    if (code >= 300) return -EIO;
    return 0;
}

static bool xml_find_tag(const char *xml, const char *tag, char *out, size_t cap, const char **next) {
    char open[64], close[64];
    snprintf(open, sizeof(open), "<%s>", tag);
    snprintf(close, sizeof(close), "</%s>", tag);
    const char *p = strstr(xml, open);
    if (!p) return false;
    p += strlen(open);
    const char *e = strstr(p, close);
    if (!e) return false;
    size_t n = (size_t)(e - p);
    if (n + 1 > cap) n = cap - 1;
    memcpy(out, p, n);
    out[n] = '\0';
    if (next) *next = e + strlen(close);
    return true;
}

static int s3_object_stat(const char *s3_path, long long *size_out) {
    char key[PATH_MAX];
    if (s3_key_from_path(s3_path, key, sizeof(key)) != 0) return -EINVAL;
    long code = 0;
    curl_off_t clen = -1;
    int rc = s3_signed_request("HEAD", key, NULL, NULL, NULL, NULL, NULL, &clen, &code);
    if (rc != 0) {
        if (code == 404) return -ENOENT;
        return -EIO;
    }
    if (size_out) *size_out = (clen >= 0) ? (long long)clen : 0;
    return 0;
}

static bool s3_prefix_exists(const char *s3_prefix) {
    char key_prefix[PATH_MAX];
    if (s3_key_from_path(s3_prefix, key_prefix, sizeof(key_prefix)) != 0) return false;

    char enc_prefix[PATH_MAX * 3];
    url_encode(key_prefix, enc_prefix, sizeof(enc_prefix));

    char query[4096];
    snprintf(query, sizeof(query), "?list-type=2&max-keys=1&prefix=%s", enc_prefix);

    mem_buf resp = {0};
    long code = 0;
    int rc = s3_signed_request("GET", NULL, query, NULL, NULL, &resp, NULL, NULL, &code);
    if (rc != 0) {
        free(resp.data);
        return false;
    }

    bool found = (resp.data && strstr(resp.data, "<Key>") != NULL);
    free(resp.data);
    return found;
}

/* ============================================================
 * S3 (REAL)
 * ============================================================ */

static int s3_download(const char *fuse_path, const char *local) {
    char key[PATH_MAX];
    if (s3_key_from_path(fuse_path, key, sizeof(key)) != 0) return -EINVAL;

    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s.tmp", local);
    int retries = (cfg()->download_retries > 0) ? cfg()->download_retries : 5;
    for (int attempt = 1; attempt <= retries; attempt++) {
        struct stat st;
        bool resume = false;
        long long offset = 0;
        if (lstat(tmp, &st) == 0 && S_ISREG(st.st_mode) && st.st_size > 0) {
            resume = true;
            offset = (long long)st.st_size;
        }
        FILE *fp = fopen(tmp, resume ? "ab" : "wb");
        if (!fp) return -errno;

        char range[64];
        const char *range_arg = NULL;
        if (resume) {
            snprintf(range, sizeof(range), "%lld-", offset);
            range_arg = range;
        }

        long code = 0;
        int rc = s3_signed_request("GET", key, NULL, fp, NULL, NULL, range_arg, NULL, &code);
        fclose(fp);
        if (rc == -EINTR) return -EINTR;
        if (rc == 0) {
            if (rename(tmp, local) != 0) {
                return -errno;
            }
            return 0;
        }
        if (code == 404) {
            remove(tmp);
            return -ENOENT;
        }
        if (resume && (code == 200 || code == 416)) {
            remove(tmp);
        }
        if (attempt < retries) {
            usleep(100000 * attempt);
        }
    }
    return -ENOENT;
}

static int s3_upload(const char *fuse_path, const char *local) {
    char key[PATH_MAX];
    if (s3_key_from_path(fuse_path, key, sizeof(key)) != 0) return -EINVAL;
    int retries = (cfg()->download_retries > 0) ? cfg()->download_retries : 5;
    for (int attempt = 1; attempt <= retries; attempt++) {
        long code = 0;
        int rc = s3_signed_request("PUT", key, NULL, NULL, local, NULL, NULL, NULL, &code);
        if (rc == -EINTR) return -EINTR;
        if (rc == 0) return 0;
        if (attempt < retries) usleep(100000 * attempt);
    }
    return -EIO;
}

static int s3_delete(const char *fuse_path) {
    char key[PATH_MAX];
    if (s3_key_from_path(fuse_path, key, sizeof(key)) != 0) return -EINVAL;
    int retries = (cfg()->download_retries > 0) ? cfg()->download_retries : 5;
    for (int attempt = 1; attempt <= retries; attempt++) {
        long code = 0;
        int rc = s3_signed_request("DELETE", key, NULL, NULL, NULL, NULL, NULL, NULL, &code);
        if (rc == -EINTR) return -EINTR;
        if (rc == 0) return 0;
        if (attempt < retries) usleep(100000 * attempt);
    }
    return -EIO;
}

static int s3_list_prefix_impl(const char *fuse_path,
                               const char *delimiter,
                               int (*cb)(const char *, void *),
                               void *arg) {
    char key_prefix[PATH_MAX];
    if (s3_key_from_path(fuse_path, key_prefix, sizeof(key_prefix)) != 0) return -EINVAL;

    char enc_prefix[PATH_MAX * 3];
    url_encode(key_prefix, enc_prefix, sizeof(enc_prefix));

    char cont_token[1024] = {0};
    bool truncated = false;

    do {
        char query[4096];
        if (cont_token[0]) {
            char enc_token[2048];
            url_encode(cont_token, enc_token, sizeof(enc_token));
            if (delimiter && delimiter[0]) {
                char enc_delim[32];
                url_encode(delimiter, enc_delim, sizeof(enc_delim));
                snprintf(query, sizeof(query),
                         "?continuation-token=%s&delimiter=%s&list-type=2&prefix=%s",
                         enc_token, enc_delim, enc_prefix);
            } else {
                snprintf(query, sizeof(query),
                         "?continuation-token=%s&list-type=2&prefix=%s",
                         enc_token, enc_prefix);
            }
        } else {
            if (delimiter && delimiter[0]) {
                char enc_delim[32];
                url_encode(delimiter, enc_delim, sizeof(enc_delim));
                snprintf(query, sizeof(query),
                         "?delimiter=%s&list-type=2&prefix=%s",
                         enc_delim, enc_prefix);
            } else {
                snprintf(query, sizeof(query), "?list-type=2&prefix=%s", enc_prefix);
            }
        }

        mem_buf resp = {0};
        long code = 0;
    int rc = s3_signed_request("GET", NULL, query, NULL, NULL, &resp, NULL, NULL, &code);
        if (rc != 0) {
            free(resp.data);
            return rc;
        }

        const char *p = resp.data;
        char key[PATH_MAX];
        while (xml_find_tag(p, "Key", key, sizeof(key), &p)) {
            char abs[PATH_MAX];
            snprintf(abs, sizeof(abs), "/%s/%s", cfg()->bucket, key);
            if (cb) {
                int cb_rc = cb(abs, arg);
                if (cb_rc != 0) {
                    free(resp.data);
                    return cb_rc;
                }
            }
        }
        if (delimiter && delimiter[0]) {
            const char *pp = resp.data;
            while (xml_find_tag(pp, "Prefix", key, sizeof(key), &pp)) {
                char abs[PATH_MAX];
                snprintf(abs, sizeof(abs), "/%s/%s", cfg()->bucket, key);
                if (cb) {
                    int cb_rc = cb(abs, arg);
                    if (cb_rc != 0) {
                        free(resp.data);
                        return cb_rc;
                    }
                }
            }
        }

        truncated = false;
        char val[32];
        if (xml_find_tag(resp.data, "IsTruncated", val, sizeof(val), NULL)) {
            truncated = (strcmp(val, "true") == 0 || strcmp(val, "True") == 0);
        }
        cont_token[0] = '\0';
        if (truncated) {
            char token[1024];
            if (xml_find_tag(resp.data, "NextContinuationToken", token, sizeof(token), NULL)) {
                snprintf(cont_token, sizeof(cont_token), "%s", token);
            } else {
                truncated = false;
            }
        }

        free(resp.data);
    } while (truncated);

    return 0;
}

static int s3_list_prefix(const char *fuse_path,
                          int (*cb)(const char *, void *),
                          void *arg) {
    return s3_list_prefix_impl(fuse_path, NULL, cb, arg);
}

static int s3_list_children(const char *fuse_path,
                            int (*cb)(const char *, void *),
                            void *arg) {
    return s3_list_prefix_impl(fuse_path, "/", cb, arg);
}

/* ============================================================
 * PLACEHOLDER POPULATION
 * ============================================================ */

static int placeholder_one(const char *s3_abs, void *arg) {
    (void)arg;
    if (!s3_abs || !s3_abs[0]) return 0;
    size_t n = strlen(s3_abs);
    bool is_dir = (n > 0 && s3_abs[n - 1] == '/');
    char fuse_path[PATH_MAX];
    fuse_path_from_s3(s3_abs, fuse_path, sizeof(fuse_path));
    char local[PATH_MAX];
    local_path(fuse_path, local);
    if (is_dir) {
        mkdir_p(local);
        return 0;
    }
    struct stat st;
    if (lstat(local, &st) == 0) return 0;
    ensure_parent(local);
    int fd = open(local, O_WRONLY | O_CREAT | O_EXCL, 0644);
    if (fd >= 0) {
        close(fd);
        return 0;
    }
    if (errno == EEXIST) return 0;
    return -errno;
}

static int populate_placeholders(const char *fuse_path) {
    if (!fuse_path) return -EINVAL;
    if (is_in_workdir(fuse_path)) return 0;
    bucket_ctx *ctx = current_ctx();
    char s3_dir[PATH_MAX];
    s3_dir_from_fuse(fuse_path, s3_dir, sizeof(s3_dir));
    if (dir_cache_has(ctx, s3_dir)) return 0;
    if (strcmp(fuse_path, "/") != 0 && !s3_prefix_exists(s3_dir)) {
        return -ENOENT;
    }
    char local_dir[PATH_MAX];
    local_path(fuse_path, local_dir);
    mkdir_p(local_dir);
    int rc = s3_list_children(s3_dir, placeholder_one, NULL);
    if (rc == 0) dir_cache_add(ctx, s3_dir);
    return rc;
}

/* ============================================================
 * WORKDIR PREFETCH
 * ============================================================ */

static int prefetch_one(const char *path, void *arg) {
    (void)arg;
    size_t n = strlen(path);
    if (n > 0 && path[n - 1] == '/') {
        char fuse_dir[PATH_MAX];
        char local_dir[PATH_MAX];
        fuse_path_from_s3(path, fuse_dir, sizeof(fuse_dir));
        local_path(fuse_dir, local_dir);
        mkdir_p(local_dir);
        return 0;
    }
    char fuse_path[PATH_MAX];
    fuse_path_from_s3(path, fuse_path, sizeof(fuse_path));
    int rc = ensure_cached_any(fuse_path);
    if (rc != 0 && rc != -ENOENT) {
        log_warn("prefetch failed %s rc=%d", path, rc);
        return rc;
    }
    return 0;
}

static int prefetch_workdir(void) {
    if (!cfg()->workdir[0]) return 0;
    log_info("starting workdir prefetch: s3:/%s", cfg()->workdir);
    char local_dir[PATH_MAX];
    char fuse_path[PATH_MAX];
    char s3_dir[PATH_MAX];
    fuse_path_from_s3(cfg()->workdir, fuse_path, sizeof(fuse_path));
    local_path(fuse_path, local_dir);
    mkdir_p(local_dir);
    s3_dir_from_fuse(fuse_path, s3_dir, sizeof(s3_dir));
    int rc = s3_list_prefix(s3_dir, prefetch_one, NULL);
    if (rc != 0) return rc;
    log_info("workdir prefetch finished");
    return 0;
}

/* ============================================================
 * FUSE OPERATIONS
 * ============================================================ */

static int fs_getattr(const char *path, struct stat *st,
                      struct fuse_file_info *fi) {
    (void)fi;
    if (!path) {
        log_warn("getattr null path");
        return -EINVAL;
    }
    if (!strcmp(path, "/")) {
        memset(st, 0, sizeof(*st));
        st->st_mode = S_IFDIR | 0755;
        st->st_nlink = 2;
        return 0;
    }
    char lp[PATH_MAX];
    local_path(path, lp);
    if (lstat(lp, st) == 0) {
        if (S_ISREG(st->st_mode) && st->st_size == 0 && !is_in_workdir(path)) {
            char s3_abs[PATH_MAX];
            s3_path_from_fuse(path, s3_abs, sizeof(s3_abs));
            long long size = 0;
            int stat_rc = s3_object_stat(s3_abs, &size);
            if (stat_rc == 0) st->st_size = size;
        }
        return 0;
    }
    if (errno != ENOENT && errno != ENOTDIR) return -errno;
    if (is_in_workdir(path)) return -ENOENT;

    char s3_abs[PATH_MAX];
    s3_path_from_fuse(path, s3_abs, sizeof(s3_abs));
    long long size = 0;
    int stat_rc = s3_object_stat(s3_abs, &size);
    if (stat_rc == 0) {
        memset(st, 0, sizeof(*st));
        st->st_mode = S_IFREG | 0644;
        st->st_nlink = 1;
        st->st_size = size;
        return 0;
    }
    if (stat_rc != -ENOENT) return stat_rc;

    char s3_prefix[PATH_MAX];
    s3_path_from_fuse(path, s3_prefix, sizeof(s3_prefix));
    size_t n = strlen(s3_prefix);
    if (n == 0 || s3_prefix[n - 1] != '/') {
        if (n + 1 < sizeof(s3_prefix)) {
            s3_prefix[n] = '/';
            s3_prefix[n + 1] = '\0';
        }
    }

    if (s3_prefix_exists(s3_prefix)) {
        memset(st, 0, sizeof(*st));
        st->st_mode = S_IFDIR | 0755;
        st->st_nlink = 2;
        return 0;
    }

    return -ENOENT;
}

typedef struct {
    char **seen;
    size_t seen_len;
    size_t seen_cap;
    void *buf;
    fuse_fill_dir_t filler;
} readdir_ctx;

static int seen_add(readdir_ctx *ctx, const char *name) {
    for (size_t i = 0; i < ctx->seen_len; i++) {
        if (!strcmp(ctx->seen[i], name)) return 0;
    }
    if (ctx->seen_len == ctx->seen_cap) {
        size_t cap = ctx->seen_cap ? ctx->seen_cap * 2 : 64;
        char **p = realloc(ctx->seen, cap * sizeof(char*));
        if (!p) return -ENOMEM;
        ctx->seen = p;
        ctx->seen_cap = cap;
    }
    ctx->seen[ctx->seen_len++] = strdup(name);
    return 1;
}

static int fs_readdir(const char *path, void *buf, fuse_fill_dir_t filler,
                      off_t off, struct fuse_file_info *fi,
                      enum fuse_readdir_flags flags) {
    (void)off; (void)fi; (void)flags;
    if (!path) {
        log_warn("readdir null path");
        return -EINVAL;
    }

    filler(buf, ".", NULL, 0, 0);
    filler(buf, "..", NULL, 0, 0);

    readdir_ctx ctx = {
        .buf = buf,
        .filler = filler,
    };
    int rc = 0;

    if (!is_in_workdir(path)) {
        rc = populate_placeholders(path);
        if (rc != 0) return rc;
    }

    char local_dir[PATH_MAX];
    if (!strcmp(path, "/")) snprintf(local_dir, sizeof(local_dir), "%s", paths()->root);
    else local_path(path, local_dir);
    DIR *d = opendir(local_dir);
    if (d) {
        struct dirent *e;
        while ((e = readdir(d))) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
            if (seen_add(&ctx, e->d_name) == 1) {
                ctx.filler(ctx.buf, e->d_name, NULL, 0, 0);
            }
        }
        closedir(d);
    } else if (errno == ENOTDIR) {
        rc = -ENOTDIR;
    }

    for (size_t i = 0; i < ctx.seen_len; i++) free(ctx.seen[i]);
    free(ctx.seen);

    return rc;
}

static int fs_open(const char *path, struct fuse_file_info *fi) {
    char lp[PATH_MAX];
    if (!is_in_workdir(path)) {
        int acc = fi->flags & O_ACCMODE;
        if (acc != O_RDONLY || (fi->flags & (O_CREAT | O_TRUNC | O_APPEND))) {
            char flags_buf[64];
            char abs_path[PATH_MAX];
            s3_path_from_fuse(path, abs_path, sizeof(abs_path));
            log_warn("deny open outside workdir %s flags=%s",
                     abs_path,
                     open_flags_str(fi->flags, flags_buf, sizeof(flags_buf)));
            return -EROFS;
        }
    }
    if (!(fi->flags & O_CREAT)) {
        int rc = ensure_cached(path);
        if (rc != 0) return rc;
    }

    if (path && strcmp(path, "/") != 0 && path[strlen(path) - 1] != '/') {
        char flags_buf[64];
        char abs_path[PATH_MAX];
        struct stat st;
        long long sz = -1;
        s3_path_from_fuse(path, abs_path, sizeof(abs_path));
        local_path(path, lp);
        if (lstat(lp, &st) == 0 && S_ISREG(st.st_mode)) sz = (long long)st.st_size;
        log_info("open %s flags=%s size=%lld", abs_path,
                 open_flags_str(fi->flags, flags_buf, sizeof(flags_buf)), sz);
    }
    local_path(path, lp);

    int fd = open(lp, fi->flags, 0644);
    if (fd < 0) return -errno;
    file_handle *h = (file_handle*)malloc(sizeof(*h));
    if (!h) { close(fd); return -ENOMEM; }
    h->fd = fd;
    snprintf(h->path, sizeof(h->path), "%s", path ? path : "");
    h->write_logged = false;
    fi->fh = (uint64_t)h;
    return 0;
}

static int fs_create(const char *path, mode_t mode, struct fuse_file_info *fi) {
    int deny_rc = deny_write_outside("create", path);
    if (deny_rc != 0) return deny_rc;
    char flags_buf[64];
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("create %s flags=%s", abs_path,
             open_flags_str(fi->flags, flags_buf, sizeof(flags_buf)));
    char lp[PATH_MAX];
    local_path(path, lp);
    ensure_parent(lp);

    int fd = open(lp, fi->flags | O_CREAT, mode);
    if (fd < 0) return -errno;
    file_handle *h = (file_handle*)malloc(sizeof(*h));
    if (!h) { close(fd); return -ENOMEM; }
    h->fd = fd;
    snprintf(h->path, sizeof(h->path), "%s", path ? path : "");
    h->write_logged = false;
    fi->fh = (uint64_t)h;
    return 0;
}

static int fs_read(const char *p, char *b, size_t s, off_t o,
                   struct fuse_file_info *fi) {
    file_handle *h = (file_handle*)fi->fh;
    const char *cache_path = (h && h->path[0]) ? h->path : p;
    int cache_rc = ensure_cached(cache_path);
    if (cache_rc != 0) {
        if (cache_rc != -ENOENT) return cache_rc;
        if (!h) return cache_rc;
        struct stat st;
        if (fstat(h->fd, &st) != 0 || !S_ISREG(st.st_mode)) return cache_rc;
    }
    if (h && h->path[0] && !is_in_workdir(h->path)) {
        struct stat st;
        if (fstat(h->fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_size == 0) {
            char lp[PATH_MAX];
            local_path(h->path, lp);
            int newfd = open(lp, fi->flags, 0644);
            if (newfd >= 0) {
                close(h->fd);
                h->fd = newfd;
            }
        }
    }
    if (h && h->path[0]) {
        char abs_path[PATH_MAX];
        s3_path_from_fuse(h->path, abs_path, sizeof(abs_path));
        log_info("read %s", abs_path);
    }
    ssize_t r = pread(h->fd, b, s, o);
    return r < 0 ? -errno : r;
}

static int fs_write(const char *path, const char *b, size_t s, off_t o,
                    struct fuse_file_info *fi) {
    file_handle *h = (file_handle*)fi->fh;
    int deny_rc = deny_write_outside("write", path);
    if (deny_rc != 0) return deny_rc;
    size_t total = 0;
    while (total < s) {
        ssize_t w = pwrite(h->fd, b + total, s - total, o + (off_t)total);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -errno;
        }
        if (w == 0) break;
        total += (size_t)w;
    }
    if (total > 0 && h && h->path[0] && is_in_workdir(h->path)) {
        struct stat st;
        if (fstat(h->fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_nlink == 1) {
            if (!h->write_logged) {
                char abs_path[PATH_MAX];
                s3_path_from_fuse(h->path, abs_path, sizeof(abs_path));
                log_info("write %s", abs_path);
                h->write_logged = true;
            }
        }
    }
    return (int)total;
}

static int fs_truncate(const char *path, off_t size, struct fuse_file_info *fi) {
    (void)fi;
    int deny_rc = deny_write_outside("truncate", path);
    if (deny_rc != 0) return deny_rc;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("truncate %s size=%ld", abs_path, (long)size);
    char lp[PATH_MAX];
    local_path(path, lp);
    if (truncate(lp, size) != 0) return -errno;
    return 0;
}

static int fs_release(const char *p, struct fuse_file_info *fi) {
    (void)p;
    file_handle *h = (file_handle*)fi->fh;
    if (h) {
        close(h->fd);
        free(h);
    }
    return 0;
}

static int fs_mkdir(const char *path, mode_t mode) {
    int deny_rc = deny_write_outside("mkdir", path);
    if (deny_rc != 0) return deny_rc;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("mkdir %s", abs_path);
    char lp[PATH_MAX];
    local_path(path, lp);
    ensure_parent(lp);
    if (mkdir(lp, mode) != 0) return -errno;
    return 0;
}

static int fs_unlink(const char *path) {
    int deny_rc = deny_write_outside("unlink", path);
    if (deny_rc != 0) return deny_rc;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("unlink %s", abs_path);
    char lp[PATH_MAX];
    local_path(path, lp);
    if (unlink(lp) != 0) return -errno;
    return 0;
}

static int fs_rmdir(const char *path) {
    int deny_rc = deny_write_outside("rmdir", path);
    if (deny_rc != 0) return deny_rc;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("rmdir %s", abs_path);
    char lp[PATH_MAX];
    local_path(path, lp);
    if (rmdir(lp) != 0) return -errno;
    return 0;
}

static int fs_rename(const char *from, const char *to, unsigned int flags) {
    if (flags != 0) return -EINVAL;
    if (!is_in_workdir(from) || !is_in_workdir(to)) {
        char abs_from[PATH_MAX];
        char abs_to[PATH_MAX];
        s3_path_from_fuse(from, abs_from, sizeof(abs_from));
        s3_path_from_fuse(to, abs_to, sizeof(abs_to));
        log_warn("deny rename outside workdir %s -> %s", abs_from, abs_to);
        return -EROFS;
    }
    char abs_from[PATH_MAX];
    char abs_to[PATH_MAX];
    s3_path_from_fuse(from, abs_from, sizeof(abs_from));
    s3_path_from_fuse(to, abs_to, sizeof(abs_to));
    log_info("rename %s -> %s", abs_from, abs_to);
    char lfrom[PATH_MAX];
    char lto[PATH_MAX];
    local_path(from, lfrom);
    local_path(to, lto);
    ensure_parent(lto);
    if (rename(lfrom, lto) != 0) return -errno;
    return 0;
}

static int fs_link(const char *from, const char *to) {
    int deny_rc = deny_write_outside("link", to);
    if (deny_rc != 0) return deny_rc;
    char abs_from[PATH_MAX];
    char abs_to[PATH_MAX];
    s3_path_from_fuse(from, abs_from, sizeof(abs_from));
    s3_path_from_fuse(to, abs_to, sizeof(abs_to));
    log_info("link %s -> %s", abs_from, abs_to);
    if (ensure_cached(from) != 0) return -ENOENT;
    char lfrom[PATH_MAX];
    char lto[PATH_MAX];
    local_path(from, lfrom);
    local_path(to, lto);
    ensure_parent(lto);
    if (link(lfrom, lto) != 0) return -errno;
    return 0;
}

static int fs_symlink(const char *from, const char *to) {
    /* Symlink targets don't need to exist; prefetch only when target is in mount. */
    int deny_rc = deny_write_outside("symlink", to);
    if (deny_rc != 0) return deny_rc;
    {
        char abs_to[PATH_MAX];
        s3_path_from_fuse(to, abs_to, sizeof(abs_to));
        log_info("symlink %s target=%s", abs_to, from ? from : "");
    }
    if (from && from[0]) {
        char target_fuse[PATH_MAX];
        if (symlink_target_fuse(from, to, target_fuse, sizeof(target_fuse)) &&
            !is_in_workdir(target_fuse)) {
            char s3_dir[PATH_MAX];
            s3_dir_from_fuse(target_fuse, s3_dir, sizeof(s3_dir));
            int rc = s3_prefix_exists(s3_dir) ? sync_dir_full(target_fuse)
                                              : ensure_cached(target_fuse);
            if (rc != 0 && rc != -ENOENT) return rc;
        }
    }
    char lto[PATH_MAX];
    local_path(to, lto);
    ensure_parent(lto);
    if (symlink(from, lto) != 0) return -errno;
    return 0;
}

static int fs_readlink(const char *path, char *buf, size_t size) {
    char lp[PATH_MAX];
    local_path(path, lp);
    ssize_t n = readlink(lp, buf, size - 1);
    if (n < 0) return -errno;
    buf[n] = '\0';
    return 0;
}

static int fs_chmod(const char *path, mode_t mode, struct fuse_file_info *fi) {
    (void)fi;
    int deny_rc = deny_write_outside("chmod", path);
    if (deny_rc != 0) return deny_rc;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("chmod %s mode=%o", abs_path, (unsigned int)mode);
    char lp[PATH_MAX];
    local_path(path, lp);
    if (chmod(lp, mode) != 0) return -errno;
    return 0;
}

static int fs_chown(const char *path, uid_t uid, gid_t gid, struct fuse_file_info *fi) {
    (void)fi;
    int deny_rc = deny_write_outside("chown", path);
    if (deny_rc != 0) return deny_rc;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("chown %s uid=%u gid=%u", abs_path, (unsigned int)uid, (unsigned int)gid);
    char lp[PATH_MAX];
    local_path(path, lp);
    if (lchown(lp, uid, gid) != 0) return -errno;
    return 0;
}

static int fs_utimens(const char *path, const struct timespec ts[2],
                      struct fuse_file_info *fi) {
    (void)fi;
    int deny_rc = deny_write_outside("utimens", path);
    if (deny_rc != 0) return deny_rc;
    char abs_path[PATH_MAX];
    s3_path_from_fuse(path, abs_path, sizeof(abs_path));
    log_info("utimens %s", abs_path);
    char lp[PATH_MAX];
    local_path(path, lp);
    if (utimensat(AT_FDCWD, lp, ts, AT_SYMLINK_NOFOLLOW) != 0) return -errno;
    return 0;
}

static int fs_access(const char *path, int mask) {
    if ((mask & W_OK) && !is_in_workdir(path)) return -EROFS;
    char lp[PATH_MAX];
    local_path(path, lp);
    if (access(lp, mask) != 0) return -errno;
    return 0;
}

static int fs_statfs(const char *path, struct statvfs *st) {
    (void)path;
    if (statvfs(paths()->root, st) != 0) return -errno;
    return 0;
}

static struct fuse_operations ops = {
    .getattr = fs_getattr,
    .readdir = fs_readdir,
    .open    = fs_open,
    .create  = fs_create,
    .read    = fs_read,
    .write   = fs_write,
    .truncate = fs_truncate,
    .release = fs_release,
    .mkdir   = fs_mkdir,
    .unlink  = fs_unlink,
    .rmdir   = fs_rmdir,
    .rename  = fs_rename,
    .link    = fs_link,
    .symlink = fs_symlink,
    .readlink = fs_readlink,
    .chmod   = fs_chmod,
    .chown   = fs_chown,
    .utimens = fs_utimens,
    .access  = fs_access,
    .statfs  = fs_statfs,
};

static int commit_sync_dir(const char *local_dir, const char *fuse_dir,
                           int *total, int *uploaded, int *failed, int *skipped,
                           const char *lastupload_s3,
                           bool *lastupload_present) {
    DIR *d = opendir(local_dir);
    if (!d) {
        if (errno == ENOENT) return 0;
        log_warn("commit opendir failed %s rc=%d", local_dir, -errno);
        return -errno;
    }
    struct dirent *e;
    int rc = 0;
    while ((e = readdir(d))) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        char child_local[PATH_MAX];
        char child_fuse[PATH_MAX];
        if (!strcmp(fuse_dir, "/")) {
            snprintf(child_fuse, sizeof(child_fuse), "/%s", e->d_name);
        } else {
            snprintf(child_fuse, sizeof(child_fuse), "%s/%s", fuse_dir, e->d_name);
        }
        snprintf(child_local, sizeof(child_local), "%s/%s", local_dir, e->d_name);
        struct stat st;
        if (lstat(child_local, &st) != 0) {
            if (skipped) (*skipped)++;
            continue;
        }
        if (S_ISDIR(st.st_mode)) {
            int sub_rc = commit_sync_dir(child_local, child_fuse, total,
                                         uploaded, failed, skipped,
                                         lastupload_s3, lastupload_present);
            if (sub_rc != 0) rc = sub_rc;
            continue;
        }
        if (!S_ISREG(st.st_mode) || st.st_nlink != 1) {
            if (skipped) (*skipped)++;
            continue;
        }
        char s3_path[PATH_MAX];
        s3_path_from_fuse(child_fuse, s3_path, sizeof(s3_path));
        bool is_last = false;
        if (lastupload_s3 && lastupload_s3[0] &&
            strcmp(s3_path, lastupload_s3) == 0) {
            is_last = true;
            if (lastupload_present) *lastupload_present = true;
        }
        (*total)++;
        if (is_last) continue;
        log_info("commit upload %s", s3_path);
        int up_rc = s3_upload(s3_path, child_local);
        if (up_rc == 0) {
            (*uploaded)++;
        } else {
            (*failed)++;
            log_warn("commit upload failed %s rc=%d", s3_path, up_rc);
            rc = up_rc;
        }
    }
    closedir(d);
    return rc;
}

/* ============================================================
 * COMMIT
 * ============================================================ */

static int cmd_commit(bool killfs, bool unmount_first) {
    log_info("commit start");
    if (!cfg()->workdir[0]) {
        log_info("commit skipped (no workdir)");
        return 0;
    }
    char lock_path[PATH_MAX];
    snprintf(lock_path, sizeof(lock_path), "%s.commit.lock", paths()->root);
    int lock_fd = open(lock_path, O_CREAT | O_RDWR, 0644);
    if (lock_fd < 0) {
        log_warn("commit lock open failed %s rc=%d", lock_path, -errno);
        return 1;
    }
    if (flock(lock_fd, LOCK_EX | LOCK_NB) != 0) {
        if (errno == EWOULDBLOCK || errno == EAGAIN) {
            log_warn("commit already in progress");
        } else {
            log_warn("commit lock failed %s rc=%d", lock_path, -errno);
        }
        close(lock_fd);
        return 1;
    }

    if (unmount_first) {
        if (stop_fuse_mounts("commit", killfs) != 0) {
            close(lock_fd);
            return 1;
        }
    }

    int total = 0;
    int uploaded = 0;
    int failed = 0;
    int skipped = 0;
    int deleted = 0;
    const char *workdir_s3 = cfg()->workdir[0] ? cfg()->workdir : cfg()->mount;
    char fuse_dir[PATH_MAX];
    fuse_path_from_s3(workdir_s3, fuse_dir, sizeof(fuse_dir));
    if (!fuse_dir[0]) snprintf(fuse_dir, sizeof(fuse_dir), "/");
    char last_s3[PATH_MAX] = "";
    char last_local[PATH_MAX] = "";
    bool last_enabled = false;
    bool last_present = false;
    if (cfg()->lastuploadfile[0]) {
        char rel[PATH_MAX];
        snprintf(rel, sizeof(rel), "%s", cfg()->lastuploadfile);
        while (rel[0] == '/') {
            memmove(rel, rel + 1, strlen(rel));
        }
        if (rel[0]) {
            size_t n = strlen(workdir_s3);
            if (n > 0 && workdir_s3[n - 1] == '/') {
                snprintf(last_s3, sizeof(last_s3), "%s%s", workdir_s3, rel);
            } else {
                snprintf(last_s3, sizeof(last_s3), "%s/%s", workdir_s3, rel);
            }
            char last_fuse[PATH_MAX];
            fuse_path_from_s3(last_s3, last_fuse, sizeof(last_fuse));
            local_path(last_fuse, last_local);
            last_enabled = true;
        }
    }
    char local_dir[PATH_MAX];
    local_path(fuse_dir, local_dir);
    int rc = commit_sync_dir(local_dir, fuse_dir, &total, &uploaded, &failed,
                             &skipped, last_s3, &last_present);
    if (!last_enabled) {
        log_info("commit skip last upload (not configured)");
    } else if (!last_present) {
        log_info("commit skip last upload missing %s", last_s3);
        skipped++;
    } else {
        struct stat st;
        if (lstat(last_local, &st) != 0) {
            if (errno == ENOENT) {
                log_info("commit skip last upload missing %s", last_s3);
                skipped++;
            } else {
                failed++;
                log_warn("commit last upload stat failed %s rc=%d", last_local, -errno);
                rc = -errno;
            }
        } else if (!S_ISREG(st.st_mode) || st.st_nlink != 1) {
            log_info("commit skip last upload non-regular %s", last_s3);
            skipped++;
        } else {
            log_info("commit send last upload %s", last_s3);
            int up_rc = s3_upload(last_s3, last_local);
            if (up_rc == 0) {
                uploaded++;
            } else {
                failed++;
                log_warn("commit upload failed %s rc=%d", last_s3, up_rc);
                rc = up_rc;
            }
        }
    }

    log_info("commit done total=%d uploaded=%d deleted=%d failed=%d skipped=%d",
             total, uploaded, deleted, failed, skipped);

    close(lock_fd);
    return (failed > 0 || rc != 0) ? 1 : 0;
}

/* ============================================================
 * MAIN
 * ============================================================ */

static void print_usage(const char *prog) {
    fprintf(stderr,
            "Usage:\n"
            "  %s start [-f <config>] [-foreground|-g]\n"
            "  %s commit [-f <config>] [--kill]\n",
            prog, prog);
    fprintf(stderr, "Version: %s\n", VERSION_STR);
}

static int validate_workdir(void) {
    if (!cfg()->workdir[0]) return 0;
    if (!strcmp(cfg()->workdir, "/")) {
        log_warn("workdir ignored '/' (must include /%s)", cfg()->bucket);
        cfg()->workdir[0] = '\0';
        return 0;
    }
    char expected[PATH_MAX];
    snprintf(expected, sizeof(expected), "/%s", cfg()->bucket);
    size_t n = strlen(expected);
    if (strncmp(cfg()->workdir, expected, n) != 0 ||
        (cfg()->workdir[n] != '\0' && cfg()->workdir[n] != '/')) {
        log_warn("workdir ignored (outside /%s)", cfg()->bucket);
        cfg()->workdir[0] = '\0';
        return 0;
    }
    return 0;
}

static int prepare_runtime(bool clear_cache) {
    int wd_rc = validate_workdir();
    if (wd_rc != 0) return wd_rc;
    make_paths();
    if (clear_cache) {
        (void)remove_tree(paths()->root);
    }
    mkdir_p(paths()->root);
    FILE *idx = fopen(paths()->index, "a");
    if (idx) fclose(idx);
    return 0;
}

typedef struct {
    pthread_mutex_t lock;
    pthread_cond_t cond;
    size_t mounted;
    size_t total;
} start_state;

typedef struct {
    bucket_ctx ctx;
    pthread_t thread;
    struct fuse *fuse;
    bool start;
    bool thread_started;
    bool mount_done;
    int mount_rc;
    start_state *state;
} bucket_runtime;

static void start_state_init(start_state *state, size_t total) {
    pthread_mutex_init(&state->lock, NULL);
    pthread_cond_init(&state->cond, NULL);
    state->mounted = 0;
    state->total = total;
}

static void start_state_destroy(start_state *state) {
    pthread_mutex_destroy(&state->lock);
    pthread_cond_destroy(&state->cond);
}

static void start_state_notify(start_state *state) {
    pthread_mutex_lock(&state->lock);
    state->mounted++;
    pthread_cond_signal(&state->cond);
    pthread_mutex_unlock(&state->lock);
}

static void *fuse_thread_main(void *arg) {
    bucket_runtime *rt = (bucket_runtime *)arg;
    if (!rt) return NULL;
    G_active_ctx = &rt->ctx;

    const char *prog = G_progname ? G_progname : "bucketfs";
    struct fuse_args args = FUSE_ARGS_INIT(0, NULL);
    fuse_opt_add_arg(&args, prog);
    fuse_opt_add_arg(&args, "-o");
    fuse_opt_add_arg(&args, "auto_unmount");
    fuse_opt_add_arg(&args, "-o");
    fuse_opt_add_arg(&args, "fsname=bucketfs");
    fuse_opt_add_arg(&args, "-o");
    fuse_opt_add_arg(&args, "subtype=bucketfs");

    log_info("fuse new start");
    struct fuse *fuse = fuse_new(&args, &ops, sizeof(ops), &rt->ctx);
    if (!fuse) {
        fuse_opt_free_args(&args);
        rt->mount_rc = 1;
        rt->mount_done = true;
        start_state_notify(rt->state);
        G_active_ctx = NULL;
        return NULL;
    }
    log_info("fuse new ok");
    log_info("fuse mount start %s", cfg()->mount);
    if (fuse_mount(fuse, cfg()->mount) != 0) {
        fuse_destroy(fuse);
        fuse_opt_free_args(&args);
        rt->mount_rc = 1;
        rt->mount_done = true;
        start_state_notify(rt->state);
        G_active_ctx = NULL;
        return NULL;
    }
    log_info("fuse mount ok %s", cfg()->mount);
    rt->fuse = fuse;
    rt->mount_rc = 0;
    rt->mount_done = true;
    start_state_notify(rt->state);

    log_info("fuse loop start");
    int rc = fuse_loop(fuse);
    log_info("fuse loop exit rc=%d", rc);
    if (is_mountpoint(cfg()->mount)) {
        fuse_unmount(fuse);
    }
    fuse_destroy(fuse);
    rt->fuse = NULL;
    fuse_opt_free_args(&args);
    G_active_ctx = NULL;
    return NULL;
}

static int prepare_and_prefetch(bucket_runtime *rt) {
    G_active_ctx = &rt->ctx;
    if (prepare_runtime(true) != 0) {
        G_active_ctx = NULL;
        return 1;
    }
    if (cfg()->mount[0]) {
        mkdir_p(cfg()->mount);
    }
    if (geteuid() != 0) {
        if (access(cfg()->mount, W_OK) != 0) {
            log_warn("%s is not writable (run with sudo or fix permissions)", cfg()->mount);
            G_active_ctx = NULL;
            return 1;
        }
        log_warn("start may require sudo to mount FUSE");
    }
    {
        struct stat st;
        if (lstat(cfg()->mount, &st) != 0 && errno == ENOTCONN) {
            log_warn("%s is a stale mount (run: fusermount -u %s)", cfg()->mount, cfg()->mount);
            G_active_ctx = NULL;
            return 1;
        }
    }
    log_info("bucket=%s", cfg()->bucket);
    log_info("mount=%s", cfg()->mount);
    log_info("cache=%s", paths()->root);
    if (cfg()->workdir[0]) {
        log_info("workdir=%s (prefetch)", cfg()->workdir);
        if (prefetch_workdir() != 0) {
            G_active_ctx = NULL;
            return 1;
        }
    } else {
        log_info("workdir not set (read-only)");
    }
    FILE *pf = fopen(paths()->pid, "w");
    if (pf) { fprintf(pf, "%d\n", getpid()); fclose(pf); }
    G_active_ctx = NULL;
    return 0;
}

static int run_commit_for_entry(const config_entry *entry, bool killfs) {
    if (!entry) return 1;
    bucket_ctx ctx = { .cfg = entry->cfg };
    G_active_ctx = &ctx;
    int rc = 0;
    if (prepare_runtime(false) != 0) {
        G_active_ctx = NULL;
        return 1;
    }
    if (!cfg()->workdir[0]) {
        rc = cmd_commit(killfs, true);
        G_active_ctx = NULL;
        return rc;
    }
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != 0) {
        G_active_ctx = NULL;
        return 1;
    }
    rc = cmd_commit(killfs, true);
    curl_global_cleanup();
    G_active_ctx = NULL;
    return rc;
}

static int run_start_all(const config_list *list);

static int run_start_selected(const config_entry *entry) {
    if (!entry) return 1;
    config_list tmp = { .items = (config_entry *)entry, .len = 1, .cap = 1 };
    return run_start_all(&tmp);
}

static int run_start_all(const config_list *list) {
    if (!list || list->len == 0) return 1;
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != 0) return 1;

    bucket_runtime *rts = calloc(list->len, sizeof(*rts));
    if (!rts) {
        curl_global_cleanup();
        return 1;
    }

    int rc = 0;
    for (size_t i = 0; i < list->len; i++) {
        memset(&rts[i].ctx, 0, sizeof(rts[i].ctx));
        dir_cache_init(&rts[i].ctx);
        rts[i].ctx.cfg = list->items[i].cfg;
        rts[i].fuse = NULL;
        rts[i].start = false;
        rts[i].thread_started = false;
        rts[i].mount_done = false;
        rts[i].mount_rc = 1;
        if (prepare_and_prefetch(&rts[i]) != 0) {
            rc = 1;
            continue;
        }
        rts[i].start = true;
    }

    size_t total_threads = 0;
    start_state state;
    start_state_init(&state, 0);

    for (size_t i = 0; i < list->len; i++) {
        if (!rts[i].start) continue;
        rts[i].state = &state;
        if (pthread_create(&rts[i].thread, NULL, fuse_thread_main, &rts[i]) != 0) {
            log_warn("start thread failed for %s", rts[i].ctx.cfg.bucket);
            rts[i].mount_rc = 1;
            rts[i].mount_done = true;
            rc = 1;
            continue;
        }
        rts[i].thread_started = true;
        total_threads++;
    }

    if (total_threads == 0) {
        start_state_destroy(&state);
        for (size_t i = 0; i < list->len; i++) {
            dir_cache_free(&rts[i].ctx);
        }
        free(rts);
        curl_global_cleanup();
        return 1;
    }

    state.total = total_threads;
    pthread_mutex_lock(&state.lock);
    while (state.mounted < state.total) {
        pthread_cond_wait(&state.cond, &state.lock);
    }
    pthread_mutex_unlock(&state.lock);

    sleep(5);
    for (size_t i = 0; i < list->len; i++) {
        if (!rts[i].thread_started || rts[i].mount_rc != 0) continue;
        if (!rts[i].ctx.cfg.workdir[0]) continue;
        G_active_ctx = &rts[i].ctx;
        int b_rc = bind_mount_workdir();
        if (b_rc == 0 && is_mountpoint(cfg()->workdir)) {
            log_info("bind ok %s", cfg()->workdir);
        } else if (b_rc != 0) {
            log_warn("bind failed %s rc=%d", cfg()->workdir, b_rc);
            rc = 1;
        } else {
            log_warn("bind not mounted %s", cfg()->workdir);
            rc = 1;
        }
    }
    G_active_ctx = NULL;

    log_info("start ready buckets=%zu", list->len);
    while (!G_shutdown) {
        pause();
    }
    log_info("shutdown signal received");

    log_info("shutdown unmount workdir");
    for (size_t i = 0; i < list->len; i++) {
        G_active_ctx = &rts[i].ctx;
        (void)unmount_workdir_bind();
    }
    G_active_ctx = NULL;

    log_info("shutdown stop fuse loops");
    for (size_t i = 0; i < list->len; i++) {
        if (!rts[i].thread_started || !rts[i].fuse) continue;
        fuse_exit(rts[i].fuse);
    }

    log_info("shutdown unmount fuse");
    for (size_t i = 0; i < list->len; i++) {
        G_active_ctx = &rts[i].ctx;
        if (is_mountpoint(cfg()->mount)) {
            if (unmount_path(cfg()->mount, "fuse") != 0 &&
                is_mountpoint(cfg()->mount)) {
                if (umount2(cfg()->mount, MNT_DETACH) == 0) {
                    log_info("umount fuse %s (lazy)", cfg()->mount);
                }
            }
        }
        kill_fusermount_for_mount(cfg()->mount);
    }
    G_active_ctx = NULL;

    log_info("shutdown sync workdir");
    G_abort_transfers = 0;
    for (size_t i = 0; i < list->len; i++) {
        G_active_ctx = &rts[i].ctx;
        if (!cfg()->workdir[0]) {
            log_info("shutdown sync skip bucket=%s (no workdir)", cfg()->bucket);
            continue;
        }
        log_info("shutdown sync bucket=%s", cfg()->bucket);
        if (cmd_commit(false, false) != 0) rc = 1;
    }
    G_active_ctx = NULL;
    log_info("shutdown done");
    return rc;

    start_state_destroy(&state);
    for (size_t i = 0; i < list->len; i++) {
        dir_cache_free(&rts[i].ctx);
    }
    free(rts);
    curl_global_cleanup();
    return rc;
}

static int run_commit_all(const config_list *list, bool killfs) {
    if (!list || list->len == 0) return 1;
    int rc = 0;
    for (size_t i = 0; i < list->len; i++) {
        int c_rc = run_commit_for_entry(&list->items[i], killfs);
        if (c_rc != 0) rc = 1;
    }
    return rc;
}

int main(int argc, char **argv) {
    if (argc < 2) {
        print_usage(argv[0]);
        return 1;
    }

    G_progname = argv[0];
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);

    const char *cmd = argv[1];
    const char *cfg = DEFAULT_CONFIG_PATH;
    const char *section = NULL;
    bool killfs = false;
    bool foreground = false;

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "-f")) {
            if (i + 1 >= argc) {
                print_usage(argv[0]);
                return 1;
            }
            cfg = argv[++i];
        } else if (!strcmp(argv[i], "-c")) {
            if (i + 1 >= argc) {
                print_usage(argv[0]);
                return 1;
            }
            section = argv[++i];
        } else if (!strcmp(argv[i], "--kill")) {
            killfs = true;
        } else if (!strcmp(argv[i], "-foreground") || !strcmp(argv[i], "-g")) {
            foreground = true;
        }
    }

    if (!strcmp(cmd, "stop")) {
        log_warn("stop is handled by SIGTERM; use systemctl stop bucketfs.service");
        return 1;
    }

    config_list configs = {0};
    if (load_config_all(cfg, &configs) != 0) {
        log_warn("config load failed %s", cfg);
        return 1;
    }

    const config_entry *entry = section ? config_list_find(&configs, section) : NULL;
    int rc = 1;

    if (!strcmp(cmd, "start")) {
        if (!foreground) {
            if (daemonize_to_log(DEFAULT_LOG_PATH) != 0) {
                log_warn("daemonize failed (log=%s)", DEFAULT_LOG_PATH);
                return 1;
            }
        }
        if (section) {
            if (!entry) {
                log_warn("config section not found %s", section);
                rc = 1;
            } else {
                rc = run_start_selected(entry);
            }
        } else {
            rc = run_start_all(&configs);
        }
    } else if (!strcmp(cmd, "commit")) {
        if (section) {
            if (!entry) {
                log_warn("config section not found %s", section);
                rc = 1;
            } else {
                rc = run_commit_for_entry(entry, killfs);
            }
        } else {
            rc = run_commit_all(&configs, killfs);
        }
    } else {
        print_usage(argv[0]);
        rc = 1;
    }

    config_list_free(&configs);
    return rc;
}
