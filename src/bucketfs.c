#define FUSE_USE_VERSION 35
#define _GNU_SOURCE
#define DEFAULT_CONFIG_PATH "/etc/bucketfs/config"
#define SIDECAR_DATA "/data"
#define SIDECAR_EXPORT "/bucketfs"
#define SIDECAR_GATE "/run/bucketfs-gate"
#define SIDECAR_WRITER 10001
#define SIDECAR_OBSERVER 10002
#define MAX_TRANSFER_WORKERS 8

#include <fuse3/fuse.h>
#include <fuse3/fuse_lowlevel.h>
#include <linux/openat2.h>
#include <poll.h>
#include <stdatomic.h>
#include <stdint.h>
#include <sys/signalfd.h>
#include <sys/random.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <curl/curl.h>
#include <expat.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <search.h>
#include <stdbool.h>
#include <stdarg.h>
#include <ctype.h>
#include <inttypes.h>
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
    int transfer_workers;
} config_t;

typedef struct {
    char root[PATH_MAX];
    char staging[PATH_MAX];
} paths_t;

typedef struct {
    off_t size;
    unsigned char sha256[SHA256_DIGEST_LENGTH];
} file_fingerprint;

typedef struct {
    char *key;
    file_fingerprint content;
} baseline_entry;

typedef struct {
    config_t cfg;
    paths_t path;
    baseline_entry *baseline;
    size_t baseline_len;
    size_t baseline_cap;
    uint64_t prepared_bytes, uploaded_bytes, skipped_bytes;
    size_t uploaded_files, skipped_files;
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
} file_handle;

static config_t G_cfg;
static paths_t  G_path;
static int G_signal_fd = -1;
static bool G_terminated;
static atomic_bool G_stop_workers;
static __thread bool G_in_fuse;
static const char *G_progname = NULL;
static __thread bucket_ctx *G_active_ctx = NULL;
static __thread CURL *G_transfer_curl;
static __thread atomic_bool *G_transfer_stop;
static bool G_shared_namespace;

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

static int dir_cache_init(bucket_ctx *ctx) {
    int err = pthread_mutex_init(&ctx->synced_lock, NULL);
    if (err) return -err;
    ctx->synced_dirs = NULL;
    ctx->synced_len = 0;
    ctx->synced_cap = 0;
    ctx->synced_init = true;
    return 0;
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

static int dir_cache_add(bucket_ctx *ctx, const char *s3_dir) {
    if (!ctx || !ctx->synced_init || !s3_dir) return -EINVAL;
    pthread_mutex_lock(&ctx->synced_lock);
    for (size_t i = 0; i < ctx->synced_len; i++) {
        if (!strcmp(ctx->synced_dirs[i], s3_dir)) {
            pthread_mutex_unlock(&ctx->synced_lock);
            return 0;
        }
    }
    if (ctx->synced_len == ctx->synced_cap) {
        size_t cap = ctx->synced_cap ? ctx->synced_cap * 2 : 64;
        char **p = reallocarray(ctx->synced_dirs, cap, sizeof(char *));
        if (!p) {
            pthread_mutex_unlock(&ctx->synced_lock);
            return -ENOMEM;
        }
        ctx->synced_dirs = p;
        ctx->synced_cap = cap;
    }
    char *copy = strdup(s3_dir);
    if (copy) ctx->synced_dirs[ctx->synced_len++] = copy;
    pthread_mutex_unlock(&ctx->synced_lock);
    return copy ? 0 : -ENOMEM;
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
    flockfile(stderr);
    fprintf(stderr, "[INFO] ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n");
    funlockfile(stderr);
    va_end(ap);
}

static void log_warn(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    flockfile(stderr);
    fprintf(stderr, "[WARN] ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n");
    funlockfile(stderr);
    va_end(ap);
}

static int64_t monotonic_ms(void) {
    struct timespec time;
    if (clock_gettime(CLOCK_MONOTONIC, &time) != 0) return 0;
    return (int64_t)time.tv_sec * 1000 + time.tv_nsec / 1000000;
}

static bool termination_requested(void) {
    struct signalfd_siginfo info;
    ssize_t n = -1;
    if (G_signal_fd >= 0 && !G_terminated) {
        do {
            n = read(G_signal_fd, &info, sizeof(info));
        } while (n < 0 && errno == EINTR);
    }
    if (n == sizeof(info)) {
        G_terminated = true;
    }
    return G_terminated;
}

static bool transfer_cancelled(void) {
    if (G_transfer_stop) {
        /* Only the coordinator consumes signals, after joining the pool. */
        struct pollfd pending = { .fd = G_signal_fd, .events = POLLIN };
        if (poll(&pending, 1, 0) != 0) atomic_store(G_transfer_stop, true);
        return atomic_load(G_transfer_stop);
    }
    return G_in_fuse ? atomic_load(&G_stop_workers) : termination_requested();
}

static int curl_xferinfo(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
                         curl_off_t ultotal, curl_off_t ulnow) {
    (void)clientp; (void)dltotal; (void)dlnow; (void)ultotal; (void)ulnow;
    return transfer_cancelled() ? 1 : 0;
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

static int make_directory(const char *path) {
    if (mkdir(path, 0755) == 0) return 0;
    if (errno != EEXIST) return -errno;
    struct stat st;
    if (lstat(path, &st) != 0) return -errno;
    return S_ISDIR(st.st_mode) ? 0 : -ENOTDIR;
}

static int mkdir_p(const char *path) {
    char tmp[PATH_MAX];
    size_t len = strlen(path);
    if (len >= sizeof(tmp)) return -ENAMETOOLONG;
    memcpy(tmp, path, len + 1);
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = 0;
            int rc = make_directory(tmp);
            if (rc != 0) return rc;
            *p = '/';
        }
    }
    return make_directory(tmp);
}

static int ensure_parent(const char *path) {
    char tmp[PATH_MAX];
    size_t len = strlen(path);
    if (len >= sizeof(tmp)) return -ENAMETOOLONG;
    memcpy(tmp, path, len + 1);
    char *parent = strrchr(tmp, '/');
    if (!parent || parent == tmp) return 0;
    *parent = 0;
    return mkdir_p(tmp);
}

static int append_path(const char *root, const char *path, char *out, size_t cap) {
    if (!path) path = "";
    const char *separator = *path && *path != '/' ? "/" : "";
    int n = snprintf(out, cap, "%s%s%s", root, separator, path);
    return n >= 0 && (size_t)n < cap ? 0 : -ENAMETOOLONG;
}

static int local_path(const char *fuse, char *out) {
    return append_path(paths()->root, fuse, out, PATH_MAX);
}

static int s3_path_from_fuse(const char *fuse, char *out, size_t cap) {
    return append_path(cfg()->mount, fuse, out, cap);
}

static int s3_dir_from_fuse(const char *fuse, char *out, size_t cap) {
    int rc = s3_path_from_fuse(fuse, out, cap);
    if (rc != 0) return rc;
    size_t n = strlen(out);
    if (out[n - 1] == '/') return 0;
    if (n + 1 >= cap) return -ENAMETOOLONG;
    out[n] = '/';
    out[n + 1] = '\0';
    return 0;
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

/* S3 transfer and metadata operations. */
static int s3_download(const char *fuse_path, const char *local, file_fingerprint *content);
static int s3_upload(const char *fuse_path, int fd);
static int s3_list_prefix(const char *fuse_path,
                          int (*cb)(const char *, void *),
                          void *arg);
static int s3_object_stat(const char *s3_path, long long *size_out);
static int s3_prefix_stat(const char *s3_prefix);

static bool is_in_workdir(const char *path) {
    if (!*cfg()->workdir || !path) return false;
    const char *workdir = cfg()->workdir + strlen(cfg()->mount);
    size_t len = strlen(workdir);
    return !strncmp(path, workdir, len) && (path[len] == '\0' || path[len] == '/');
}

/* Reject ambiguous local projections of remote keys and config paths. */
static bool valid_relative_path(const char *path, bool directory_marker) {
    if (!path || !*path || *path == '/') return false;
    while (*path) {
        const char *slash = strchr(path, '/');
        size_t len = slash ? (size_t)(slash - path) : strlen(path);
        if (!len || len > 255 || (len == 1 && path[0] == '.') ||
            (len == 2 && path[0] == '.' && path[1] == '.')) return false;
        if (!slash) return true;
        path = slash + 1;
    }
    return directory_marker;
}

static int ensure_cached_any(const char *fuse_path) {
    char local[PATH_MAX];
    struct stat st;
    char s3_path[PATH_MAX];
    bool local_is_dir = false;
    bool local_is_reg = false;
    if (local_path(fuse_path, local) != 0) return -ENAMETOOLONG;
    if (lstat(local, &st) == 0) {
        local_is_dir = S_ISDIR(st.st_mode);
        local_is_reg = S_ISREG(st.st_mode);
        if (local_is_reg && st.st_size > 0) return 0;
        if (!local_is_reg && !local_is_dir) return 0;
        /* dirs or zero-size regular files: check S3 */
    }
    if (s3_path_from_fuse(fuse_path, s3_path, sizeof(s3_path)) != 0) return -ENAMETOOLONG;
    long long size = 0;
    int stat_rc = s3_object_stat(s3_path, &size);
    if (stat_rc == 0) {
        if (local_is_dir) return -EISDIR;
        int rc = ensure_parent(local);
        if (rc != 0) return rc;
        log_info("fetch %s", s3_path);
        struct timeval t0, t1;
        gettimeofday(&t0, NULL);
        rc = s3_download(s3_path, local, NULL);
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
                 s3_path, sz, dt_ms, mb_s);
        if (rc != 0) {
            log_warn("fetch failed %s rc=%d", s3_path, rc);
        }
        return rc;
    }
    if (stat_rc == -ENOENT) {
        char s3_dir[PATH_MAX];
        if (s3_dir_from_fuse(fuse_path, s3_dir, sizeof(s3_dir)) != 0) return -ENAMETOOLONG;
        int rc = s3_prefix_stat(s3_dir);
        if (rc == -ENOENT && !strcmp(fuse_path, "/")) return 0;
        if (rc) return rc;
        if (lstat(local, &st) == 0 && !S_ISDIR(st.st_mode)) {
            (void)remove(local);
        }
        return mkdir_p(local);
    }
    return stat_rc;
}

static int ensure_cached(const char *fuse_path) {
    if (is_in_workdir(fuse_path)) return 0;
    return ensure_cached_any(fuse_path);
}

/* ============================================================
 * CONFIG PARSER (INI)
 * ============================================================ */

static void config_defaults(config_t *c) {
    memset(c, 0, sizeof(*c));
    c->s3_path_style = true;
    c->download_retries = 5;
    c->transfer_workers = 4;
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
        if (!strchr(line, '\n') && !feof(f)) {
            int next = fgetc(f);
            if (next != EOF && next != '\n') {
                fclose(f);
                log_warn("configuration line is too long");
                return -EINVAL;
            }
        }
        char *p = trim_space(line);
        if (!p[0] || p[0] == '#' || p[0] == ';') continue;

        if (p[0] == '[') {
            char *end = strchr(p, ']');
            if (!end) { fclose(f); return -EINVAL; }
            *end = '\0';
            char *name = trim_space(p + 1);
            if (!name[0] || strlen(name) >= sizeof(cur->name)) { fclose(f); return -EINVAL; }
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
        else if (!strcmp(k, "transfer_workers")) {
            char *end;
            long workers = strtol(v, &end, 10);
            if (*end || workers < 1 || workers > MAX_TRANSFER_WORKERS) {
                log_warn("transfer_workers must be between 1 and %d", MAX_TRANSFER_WORKERS);
                fclose(f);
                return -EINVAL;
            }
            cur->cfg.transfer_workers = (int)workers;
        } else if (!strcmp(k, "s3PathStyleAccess")) {
            if (!strcmp(v, "false") || !strcmp(v, "0") || !strcmp(v, "no")) cur->cfg.s3_path_style = false;
            else cur->cfg.s3_path_style = true;
        }
    }
    int read_error = ferror(f);
    fclose(f);
    if (read_error) return -EIO;
    for (size_t i = 0; i < out->len; i++) {
        config_entry *entry = &out->items[i];
        config_finalize_entry(entry);
        if (!config_is_complete(&entry->cfg)) {
            log_warn("config section %s missing required fields", entry->name[0] ? entry->name : "(unknown)");
            return -EINVAL;
        }
    }

    return out->len > 0 ? 0 : -1;
}

/* ============================================================
 * S3 HELPERS
 * ============================================================ */

#define S3_XML_LIMIT (16 * 1024 * 1024)

typedef struct {
    char *data;
    size_t len;
    size_t cap;
} mem_buf;

static bool mem_append(mem_buf *b, const char *data, size_t len) {
    if (len > S3_XML_LIMIT - b->len) return false;
    size_t needed = b->len + len + 1;
    if (needed > b->cap) {
        size_t cap = b->cap ? b->cap : 256;
        while (cap < needed) cap *= 2;
        char *p = realloc(b->data, cap);
        if (!p) return false;
        b->data = p;
        b->cap = cap;
    }
    memcpy(b->data + b->len, data, len);
    b->len += len;
    b->data[b->len] = '\0';
    return true;
}

static size_t curl_write_mem(void *ptr, size_t size, size_t nmemb, void *userdata) {
    size_t n = size * nmemb;
    return mem_append(userdata, ptr, n) ? n : 0;
}

typedef struct {
    FILE *file;
    EVP_MD_CTX *digest;
} download_sink;

static size_t curl_write_file(void *ptr, size_t size, size_t nmemb, void *userdata) {
    download_sink *sink = userdata;
    size_t written = fwrite(ptr, 1, size * nmemb, sink->file);
    if (sink->digest && EVP_DigestUpdate(sink->digest, ptr, written) != 1) return 0;
    return written;
}

static bool finish_sha256(EVP_MD_CTX *digest, unsigned char sha256[SHA256_DIGEST_LENGTH]) {
    unsigned int n = 0;
    return EVP_DigestFinal_ex(digest, sha256, &n) == 1 && n == SHA256_DIGEST_LENGTH;
}

static size_t curl_discard(void *ptr, size_t size, size_t nmemb, void *userdata) {
    (void)ptr;
    (void)userdata;
    return size * nmemb;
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
    if (!HMAC(EVP_sha256(), key, (int)keylen, msg, msglen, out, &outlen) ||
        outlen != SHA256_DIGEST_LENGTH) memset(out, 0, SHA256_DIGEST_LENGTH);
}

static bool iso8601_basic(time_t t, char amz_date[17], char date_yyyymmdd[9]) {
    struct tm g;
    return gmtime_r(&t, &g) && strftime(amz_date, 17, "%Y%m%dT%H%M%SZ", &g) == 16 &&
           strftime(date_yyyymmdd, 9, "%Y%m%d", &g) == 8;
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

    char kSecret[sizeof(cfg()->aws_secret_access_key) + sizeof("AWS4") - 1];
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
    if (*p && *p != '/') return -EINVAL;
    if (*p == '/') p++;
    snprintf(out, cap, "%s", p);
    return 0;
}

/* Keep one request target for SigV4 and libcurl. Endpoint paths are URL
 * paths already, while object keys and query values are raw S3 names. */
static bool uri_unreserved(unsigned char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
           (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~';
}

static int hex_digit(unsigned char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
}

static char *uri_encode(const char *input, bool keep_slash, bool endpoint_path) {
    static const char hex[] = "0123456789ABCDEF";
    size_t len = strlen(input);
    if (len > (SIZE_MAX - 1) / 3) return NULL;
    char *encoded = malloc(len * 3 + 1);
    if (!encoded) return NULL;
    char *out = encoded;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)input[i];
        bool escaped = false;
        if (endpoint_path && c == '%' && i + 2 < len) {
            int hi = hex_digit(input[i + 1]), lo = hex_digit(input[i + 2]);
            if (hi >= 0 && lo >= 0) {
                c = (unsigned char)(hi * 16 + lo);
                escaped = true;
                i += 2;
            }
        }
        if (uri_unreserved(c) || (c == '/' && keep_slash && !escaped)) {
            *out++ = (char)c;
        } else {
            *out++ = '%';
            *out++ = hex[c >> 4];
            *out++ = hex[c & 15];
        }
    }
    *out = '\0';
    return encoded;
}

typedef struct {
    char *origin;
    char *host;
    char *uri;
} s3_target;

static void free_s3_target(s3_target *target) {
    free(target->origin);
    free(target->host);
    free(target->uri);
}

static int make_s3_target(const char *key, s3_target *target) {
    CURLU *endpoint = curl_url();
    if (!endpoint) return -ENOMEM;
    char *scheme = NULL, *host = NULL, *port = NULL, *path = NULL, *extra = NULL;
    char *prefix = NULL, *encoded_key = NULL;
    int rc = -EINVAL;
    if (curl_url_set(endpoint, CURLUPART_URL, cfg()->endpoint,
                     CURLU_DEFAULT_SCHEME | CURLU_PATH_AS_IS | CURLU_DISALLOW_USER) != CURLUE_OK ||
        curl_url_get(endpoint, CURLUPART_SCHEME, &scheme, 0) != CURLUE_OK ||
        (strcmp(scheme, "http") && strcmp(scheme, "https")) ||
        curl_url_get(endpoint, CURLUPART_HOST, &host, 0) != CURLUE_OK ||
        curl_url_get(endpoint, CURLUPART_PATH, &path, 0) != CURLUE_OK ||
        curl_url_get(endpoint, CURLUPART_QUERY, &extra, 0) != CURLUE_NO_QUERY ||
        curl_url_get(endpoint, CURLUPART_FRAGMENT, &extra, 0) != CURLUE_NO_FRAGMENT) goto done;
    CURLUcode port_rc = curl_url_get(endpoint, CURLUPART_PORT, &port, CURLU_NO_DEFAULT_PORT);
    if (port_rc != CURLUE_OK && port_rc != CURLUE_NO_PORT) goto done;

    rc = -ENOMEM;
    prefix = uri_encode(path, true, true);
    encoded_key = uri_encode(key ? key : "", true, false);
    if (!prefix || !encoded_key) goto done;
    const char *join = *prefix && prefix[strlen(prefix) - 1] == '/' ? "" : "/";
    if (asprintf(&target->host, "%s%s%s%s%s", cfg()->s3_path_style ? "" : cfg()->bucket,
                 cfg()->s3_path_style ? "" : ".", host, port ? ":" : "", port ? port : "") < 0 ||
        asprintf(&target->origin, "%s://%s/", scheme, target->host) < 0) goto done;

    if (cfg()->s3_path_style) {
        if (asprintf(&target->uri, "%s%s%s%s%s", prefix, join, cfg()->bucket,
                     *encoded_key ? "/" : "", encoded_key) < 0) goto done;
    } else if (asprintf(&target->uri, "%s%s%s", prefix, join, encoded_key) < 0) {
        goto done;
    }
    rc = 0;

done:
    curl_free(scheme);
    curl_free(host);
    curl_free(port);
    curl_free(path);
    curl_free(extra);
    curl_url_cleanup(endpoint);
    free(prefix);
    free(encoded_key);
    if (rc != 0) free_s3_target(target);
    return rc;
}

#define S3_ETAG_CAP 256

typedef struct {
    int fd;
    off_t offset;
    off_t size;
} upload_range;

typedef struct {
    const char *method;
    const char *key;
    const char *query;
    download_sink *download;
    const upload_range *upload;
    const mem_buf *xml;
    bool abort_upload;
} s3_request;

typedef struct {
    mem_buf *body;
    long status;
    curl_off_t content_length;
    CURLcode transport;
    bool attempted;
    bool read_error;
    bool etag_invalid;
    char etag[S3_ETAG_CAP];
} s3_response;

typedef struct {
    upload_range range;
    off_t sent;
    bool failed;
} range_reader;

static size_t read_upload_range(char *ptr, size_t size, size_t count, void *userdata) {
    range_reader *reader = userdata;
    size_t limit = size * count;
    off_t remaining = reader->range.size - reader->sent;
    if (!limit || !remaining) return 0;
    if ((uint64_t)remaining < limit) limit = (size_t)remaining;
    ssize_t n;
    do {
        n = pread(reader->range.fd, ptr, limit, reader->range.offset + reader->sent);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) {
        reader->failed = true;
        return CURL_READFUNC_ABORT;
    }
    reader->sent += n;
    return (size_t)n;
}

static size_t read_s3_headers(char *ptr, size_t size, size_t count, void *userdata) {
    s3_response *resp = userdata;
    size_t len = size * count;
    if (len >= 5 && !memcmp(ptr, "HTTP/", 5)) {
        resp->etag[0] = '\0';
        resp->etag_invalid = false;
    } else if (len >= 5 && !strncasecmp(ptr, "ETag:", 5)) {
        const char *start = ptr + 5, *end = ptr + len;
        while (start < end && (*start == ' ' || *start == '\t')) start++;
        while (end > start && strchr(" \t\r\n", end[-1])) end--;
        size_t n = (size_t)(end - start);
        if (resp->etag[0] || n < 3 || n >= sizeof(resp->etag) ||
            start[0] != '"' || end[-1] != '"') {
            resp->etag_invalid = true;
        } else {
            for (const char *p = start + 1; p < end - 1; p++) {
                if (*p < '!' || *p > '~' || *p == '"') resp->etag_invalid = true;
            }
            memcpy(resp->etag, start, n);
            resp->etag[n] = '\0';
        }
    }
    return len;
}

static bool add_header(struct curl_slist **headers, const char *value) {
    struct curl_slist *updated = curl_slist_append(*headers, value);
    if (!updated) return false;
    *headers = updated;
    return true;
}

/* Return transport/local errors separately from status so the caller can
 * distinguish a transient failure from an ambiguous multipart operation. */
static int s3_signed_request(const s3_request *req, s3_response *resp) {
    if (!req->abort_upload && transfer_cancelled()) return -EINTR;
    s3_target target = {0};
    int rc = make_s3_target(req->key, &target);
    if (rc != 0) return rc;

    CURL *curl = G_transfer_curl ? G_transfer_curl : curl_easy_init();
    struct curl_slist *headers = NULL;
    char *auth = NULL, *request_target = NULL;
    range_reader reader = {0};
    char date[17], ymd[9];

    rc = -EIO;
    if (!curl || !iso8601_basic(time(NULL), date, ymd)) goto done;
    const char *query = req->query ? req->query : "";
    const char *wire_query = !strcmp(query, "uploads=") ? "uploads" : query;
    if (asprintf(&request_target, "%s%s%s", target.uri, *wire_query ? "?" : "", wire_query) < 0)
        goto done;
    auth = aws_sigv4_authorization(req->method, target.uri, query, target.host, date, ymd,
                                   cfg()->region, cfg()->aws_access_key_id, cfg()->aws_secret_access_key,
                                   "s3", "host;x-amz-content-sha256;x-amz-date", "UNSIGNED-PAYLOAD");
    if (!auth) goto done;
    char host_header[1024], date_header[64], auth_header[2048];
    if (snprintf(host_header, sizeof(host_header), "Host: %s", target.host) >= (int)sizeof(host_header))
        goto done;
    snprintf(date_header, sizeof(date_header), "x-amz-date: %s", date);
    snprintf(auth_header, sizeof(auth_header), "Authorization: %s", auth);
    if (!add_header(&headers, host_header) || !add_header(&headers, date_header) ||
        !add_header(&headers, "x-amz-content-sha256: UNSIGNED-PAYLOAD") ||
        !add_header(&headers, auth_header) ||
        (req->xml && !add_header(&headers, "Content-Type: application/xml"))) goto done;

#define SETOPT(option, value) do { if (curl_easy_setopt(curl, option, value) != CURLE_OK) goto done; } while (0)
    SETOPT(CURLOPT_URL, target.origin);
    SETOPT(CURLOPT_REQUEST_TARGET, request_target);
    SETOPT(CURLOPT_HTTPHEADER, headers);
    SETOPT(CURLOPT_NOSIGNAL, 1L);
    SETOPT(CURLOPT_CONNECTTIMEOUT, req->abort_upload ? 5L : 10L);
    SETOPT(CURLOPT_LOW_SPEED_LIMIT, 1L);
    SETOPT(CURLOPT_LOW_SPEED_TIME, 30L);
    if (req->abort_upload) {
        SETOPT(CURLOPT_TIMEOUT, 5L);
    } else {
        SETOPT(CURLOPT_XFERINFOFUNCTION, curl_xferinfo);
        SETOPT(CURLOPT_NOPROGRESS, 0L);
    }
    SETOPT(CURLOPT_HEADERFUNCTION, read_s3_headers);
    SETOPT(CURLOPT_HEADERDATA, resp);

    if (!strcmp(req->method, "HEAD")) {
        SETOPT(CURLOPT_NOBODY, 1L);
    } else if (req->upload) {
        reader.range = *req->upload;
        SETOPT(CURLOPT_UPLOAD, 1L);
        SETOPT(CURLOPT_READFUNCTION, read_upload_range);
        SETOPT(CURLOPT_READDATA, &reader);
        SETOPT(CURLOPT_INFILESIZE_LARGE, (curl_off_t)reader.range.size);
    } else if (!strcmp(req->method, "POST")) {
        /* Avoid a transparent replay on a stale connection for create/complete. */
        SETOPT(CURLOPT_FRESH_CONNECT, 1L);
        SETOPT(CURLOPT_POSTFIELDS, req->xml ? req->xml->data : "");
        SETOPT(CURLOPT_POSTFIELDSIZE_LARGE, req->xml ? (curl_off_t)req->xml->len : (curl_off_t)0);
    } else if (req->abort_upload) {
        SETOPT(CURLOPT_CUSTOMREQUEST, "DELETE");
    }

    if (req->download) {
        SETOPT(CURLOPT_WRITEFUNCTION, curl_write_file);
        SETOPT(CURLOPT_WRITEDATA, req->download);
    } else if (resp->body) {
        SETOPT(CURLOPT_WRITEFUNCTION, curl_write_mem);
        SETOPT(CURLOPT_WRITEDATA, resp->body);
    } else {
        SETOPT(CURLOPT_WRITEFUNCTION, curl_discard);
    }
#undef SETOPT

    resp->attempted = true;
    resp->transport = curl_easy_perform(curl);
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &resp->status);
    resp->content_length = -1;
    curl_easy_getinfo(curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &resp->content_length);
    resp->read_error = reader.failed || (req->upload && resp->transport == CURLE_OK &&
                       resp->status == 200 && reader.sent != reader.range.size);
    if (resp->transport == CURLE_OK && !resp->read_error) rc = 0;
    else if (!req->abort_upload && transfer_cancelled()) rc = -EINTR;

done:
    /* Drop all request pointers but retain this worker's connection cache. */
    if (G_transfer_curl) curl_easy_reset(curl);
    else if (curl) curl_easy_cleanup(curl);
    curl_slist_free_all(headers);
    free(auth);
    free(request_target);
    free_s3_target(&target);
    return rc;
}

enum s3_xml_kind { S3_LIST, S3_INITIATED, S3_COMPLETED };
enum s3_xml_field { XML_NONE, XML_KEY, XML_TOKEN, XML_TRUNCATED, XML_ENCODING, XML_UPLOAD_ID, XML_ETAG };

typedef struct {
    enum s3_xml_kind kind;
    XML_Parser parser;
    unsigned depth;
    const char *container_field;
    bool container_has_key;
    enum s3_xml_field field;
    unsigned field_depth;
    mem_buf text;
    bool error;
    bool truncated_set;
    bool truncated;
    bool url_encoded;
    char *keys[1000];
    size_t key_count;
    char *token;
    char *upload_id;
    char *etag;
} s3_xml;

static void free_s3_xml(s3_xml *xml) {
    for (size_t i = 0; i < xml->key_count; i++) free(xml->keys[i]);
    free(xml->text.data);
    free(xml->token);
    free(xml->upload_id);
    free(xml->etag);
}

static const char *xml_local_name(const char *name) {
    const char *sep = strrchr(name, '|');
    return sep ? sep + 1 : name;
}

static void XMLCALL s3_xml_open(void *userdata, const char *name, const char **attrs) {
    (void)attrs;
    s3_xml *xml = userdata;
    const char *tag = xml_local_name(name);
    xml->depth++;
    if (xml->field != XML_NONE) {
        XML_StopParser(xml->parser, XML_FALSE); /* Captured fields must contain text only. */
        return;
    }
    if (xml->depth == 1) {
        xml->error = !strcmp(tag, "Error");
        const char *root = xml->kind == S3_LIST ? "ListBucketResult" :
                           xml->kind == S3_INITIATED ? "InitiateMultipartUploadResult" :
                           "CompleteMultipartUploadResult";
        if (!xml->error && strcmp(tag, root)) XML_StopParser(xml->parser, XML_FALSE);
        return;
    }
    if (xml->error) return;
    if (xml->kind != S3_LIST && !strcmp(tag, "Error")) {
        xml->error = true;
        return;
    }
    if (xml->kind == S3_LIST && xml->depth == 2) {
        if (!strcmp(tag, "Contents") || !strcmp(tag, "CommonPrefixes")) {
            xml->container_field = !strcmp(tag, "Contents") ? "Key" : "Prefix";
            xml->container_has_key = false;
        } else if (!strcmp(tag, "IsTruncated")) xml->field = XML_TRUNCATED;
        else if (!strcmp(tag, "NextContinuationToken")) xml->field = XML_TOKEN;
        else if (!strcmp(tag, "EncodingType")) xml->field = XML_ENCODING;
    } else if (xml->kind == S3_LIST && xml->depth == 3 && xml->container_field &&
               !strcmp(tag, xml->container_field)) {
        xml->field = XML_KEY;
    } else if (xml->depth == 2) {
        if (xml->kind == S3_INITIATED && !strcmp(tag, "UploadId")) xml->field = XML_UPLOAD_ID;
        if (xml->kind == S3_COMPLETED && !strcmp(tag, "ETag")) xml->field = XML_ETAG;
    }
    if (xml->field != XML_NONE) {
        xml->field_depth = xml->depth;
        xml->text.len = 0;
    }
}

static void XMLCALL s3_xml_text(void *userdata, const char *text, int len) {
    s3_xml *xml = userdata;
    if (xml->field != XML_NONE && (xml->text.len + (size_t)len > 16384 ||
                                  !mem_append(&xml->text, text, (size_t)len)))
        XML_StopParser(xml->parser, XML_FALSE);
}

static void XMLCALL s3_xml_close(void *userdata, const char *name) {
    (void)name;
    s3_xml *xml = userdata;
    bool ok = true;
    if (xml->field != XML_NONE && xml->field_depth == xml->depth) {
        const char *text = xml->text.len ? xml->text.data : "";
        switch (xml->field) {
        case XML_KEY:
            ok = !xml->container_has_key && *text &&
                 xml->key_count < sizeof(xml->keys) / sizeof(xml->keys[0]);
            if (ok) {
                char *key = strdup(text);
                ok = key != NULL;
                if (ok) xml->keys[xml->key_count++] = key;
            }
            xml->container_has_key = ok;
            break;
        case XML_TOKEN:
            ok = !xml->token && *text && (xml->token = strdup(text));
            break;
        case XML_TRUNCATED:
            ok = !xml->truncated_set && (!strcmp(text, "true") || !strcmp(text, "false"));
            xml->truncated_set = true;
            xml->truncated = !strcmp(text, "true");
            break;
        case XML_ENCODING:
            ok = !xml->url_encoded && !strcmp(text, "url");
            xml->url_encoded = ok;
            break;
        case XML_UPLOAD_ID:
            ok = !xml->upload_id && *text && (xml->upload_id = strdup(text));
            break;
        case XML_ETAG:
            if (!xml->etag && xml->text.len) {
                char *etag = trim_space(xml->text.data);
                ok = *etag && (xml->etag = strdup(etag));
            } else {
                ok = false;
            }
            break;
        case XML_NONE:
            break;
        }
        xml->field = XML_NONE;
    }
    if (xml->depth == 2 && xml->container_field) {
        ok = ok && xml->container_has_key;
        xml->container_field = NULL;
    }
    if (!ok) XML_StopParser(xml->parser, XML_FALSE);
    xml->depth--;
}

static void XMLCALL reject_s3_doctype(void *userdata, const char *name, const char *sysid,
                                     const char *pubid, int internal) {
    (void)name; (void)sysid; (void)pubid; (void)internal;
    s3_xml *xml = userdata;
    XML_StopParser(xml->parser, XML_FALSE);
}

static int uri_decode_list_key(char *key) {
    char *out = key;
    for (const char *in = key; *in; in++) {
        if (*in == '%') {
            if (!in[1] || !in[2]) return -EINVAL;
            int hi = hex_digit(in[1]), lo = hex_digit(in[2]);
            if (hi < 0 || lo < 0 || (!hi && !lo)) return -EINVAL;
            *out++ = (char)(hi * 16 + lo);
            in += 2;
        } else {
            *out++ = *in; /* Plus is a literal character in URI-encoded S3 keys. */
        }
    }
    *out = '\0';
    return 0;
}

/* A well-formed S3 Error is distinct from a missing or malformed reply. */
static int parse_s3_xml(const mem_buf *body, s3_xml *xml) {
    if (!body->len) return -EBADMSG;
    const char *start = body->data;
    size_t len = body->len;
    /* S3 may send whitespace while processing CompleteMultipartUpload. */
    if (xml->kind == S3_COMPLETED) {
        while (len && strchr(" \t\r\n", *start) && *start) {
            start++;
            len--;
        }
    }
    xml->parser = XML_ParserCreateNS(NULL, '|');
    if (!xml->parser) return -ENOMEM;
    XML_SetUserData(xml->parser, xml);
    XML_SetElementHandler(xml->parser, s3_xml_open, s3_xml_close);
    XML_SetCharacterDataHandler(xml->parser, s3_xml_text);
    XML_SetStartDoctypeDeclHandler(xml->parser, reject_s3_doctype);
    bool well_formed = XML_Parse(xml->parser, start, (int)len, XML_TRUE) == XML_STATUS_OK;
    XML_ParserFree(xml->parser);
    if (!well_formed) return -EBADMSG;
    if (xml->error) return -EREMOTEIO;
    if (xml->kind == S3_INITIATED) return xml->upload_id ? 0 : -EBADMSG;
    if (xml->kind == S3_COMPLETED) return xml->etag ? 0 : -EBADMSG;
    if (!xml->truncated_set || (xml->truncated && !xml->token)) return -EBADMSG;
    if (xml->url_encoded) {
        for (size_t i = 0; i < xml->key_count; i++) {
            if (uri_decode_list_key(xml->keys[i]) != 0) return -EBADMSG;
        }
    }
    return 0;
}

static int s3_object_stat(const char *s3_path, long long *size_out) {
    char key[PATH_MAX];
    if (s3_key_from_path(s3_path, key, sizeof(key)) != 0) return -EINVAL;
    s3_request request = { .method = "HEAD", .key = key };
    s3_response response = {0};
    int rc = s3_signed_request(&request, &response);
    if (rc != 0) return rc;
    if (response.status == 404) return -ENOENT;
    if (response.status != 200) return -EIO;
    if (response.content_length < 0) return -EIO;
    if (size_out) *size_out = (long long)response.content_length;
    return 0;
}

static int s3_list_page(const char *prefix, const char *delimiter, const char *token,
                        bool probe, s3_xml *xml) {
    char *enc_prefix = uri_encode(prefix, false, false);
    char *enc_delimiter = delimiter ? uri_encode(delimiter, false, false) : NULL;
    char *enc_token = token ? uri_encode(token, false, false) : NULL;
    char *query = NULL;
    mem_buf body = {0};
    int rc = -ENOMEM;
    if (!enc_prefix || (delimiter && !enc_delimiter) || (token && !enc_token)) goto done;
    /* SigV4 sorts query parameter names after encoding. */
    if (asprintf(&query, "%s%s%s%s%s%sencoding-type=url&list-type=2&%sprefix=%s",
                 token ? "continuation-token=" : "", token ? enc_token : "", token ? "&" : "",
                 delimiter ? "delimiter=" : "", delimiter ? enc_delimiter : "", delimiter ? "&" : "",
                 probe ? "max-keys=1&" : "", enc_prefix) < 0) goto done;
    s3_request request = { .method = "GET", .query = query };
    s3_response response = { .body = &body };
    rc = s3_signed_request(&request, &response);
    if (rc == 0) rc = response.status == 200 ? parse_s3_xml(&body, xml) : -EIO;

done:
    free(query);
    free(enc_prefix);
    free(enc_delimiter);
    free(enc_token);
    free(body.data);
    return rc;
}

static int s3_prefix_stat(const char *s3_prefix) {
    char key_prefix[PATH_MAX];
    if (s3_key_from_path(s3_prefix, key_prefix, sizeof(key_prefix)) != 0) return -EINVAL;
    s3_xml xml = { .kind = S3_LIST };
    int rc = s3_list_page(key_prefix, NULL, NULL, true, &xml);
    if (!rc && !xml.key_count) rc = xml.truncated ? -EBADMSG : -ENOENT;
    if (!rc && strncmp(xml.keys[0], key_prefix, strlen(key_prefix))) rc = -EBADMSG;
    free_s3_xml(&xml);
    return rc;
}

/* Cap provider-controlled pagination. Store fixed-size fingerprints rather
 * than opaque tokens. A repeated first key also catches an endpoint that
 * replays a page under fresh tokens, without assuming lexicographic order. */
#ifndef S3_MAX_LIST_PAGES
#define S3_MAX_LIST_PAGES 65536
#endif

static int compare_digest(const void *a, const void *b) {
    return memcmp(a, b, SHA256_DIGEST_LENGTH);
}

static int remember_page_field(void **tree, const char *value) {
    unsigned char *digest = malloc(SHA256_DIGEST_LENGTH);
    if (!digest) return -ENOMEM;
    if (!SHA256((const unsigned char *)value, strlen(value), digest)) {
        free(digest);
        return -EIO;
    }
    void **entry = tsearch(digest, tree, compare_digest);
    if (entry && *entry == digest) return 0;
    free(digest);
    return entry ? -EBADMSG : -ENOMEM;
}

static int s3_list_prefix_impl(const char *fuse_path, const char *delimiter,
                               int (*cb)(const char *, void *), void *arg) {
    char prefix[PATH_MAX];
    if (s3_key_from_path(fuse_path, prefix, sizeof(prefix)) != 0) return -EINVAL;
    char *token = NULL;
    void *tokens = NULL, *first_keys = NULL;
    size_t pages = 0;
    int rc;
    do {
        s3_xml xml = { .kind = S3_LIST };
        rc = s3_list_page(prefix, delimiter, token, false, &xml);
        pages++;
        if (!rc && xml.truncated && !xml.key_count) rc = -EBADMSG;
        if (!rc && xml.truncated && pages >= S3_MAX_LIST_PAGES) rc = -EOVERFLOW;
        if (!rc && xml.truncated) rc = remember_page_field(&tokens, xml.token);
        if (!rc && (token || xml.truncated) && xml.key_count)
            rc = remember_page_field(&first_keys, xml.keys[0]);
        for (size_t i = 0; rc == 0 && i < xml.key_count; i++) {
            const char *key = xml.keys[i];
            char abs[PATH_MAX];
            if (!valid_relative_path(key, true) || strncmp(key, prefix, strlen(prefix))) {
                rc = -EINVAL;
            } else if (append_path(cfg()->mount, key, abs, sizeof(abs)) != 0) {
                rc = -ENAMETOOLONG;
            } else if (cb) {
                rc = cb(abs, arg);
            }
        }
        free(token);
        token = NULL;
        if (rc == 0 && xml.truncated) {
            token = xml.token;
            xml.token = NULL;
        }
        free_s3_xml(&xml);
    } while (token);
    tdestroy(tokens, free);
    tdestroy(first_keys, free);
    return rc;
}

static int s3_download(const char *s3_path, const char *local, file_fingerprint *content) {
    char key[PATH_MAX];
    if (s3_key_from_path(s3_path, key, sizeof(key)) != 0) return -EINVAL;
    for (int attempt = 0; attempt < cfg()->download_retries; attempt++) {
        if (transfer_cancelled()) return -EINTR;
        char tmp[PATH_MAX];
        int len = snprintf(tmp, sizeof(tmp), "%s/download-XXXXXX", paths()->staging);
        if (len < 0 || (size_t)len >= sizeof(tmp)) return -ENAMETOOLONG;
        int fd = mkostemp(tmp, O_CLOEXEC);
        if (fd < 0) return -errno;
        FILE *file = fdopen(fd, "wb");
        if (!file) {
            int error = errno;
            close(fd);
            unlink(tmp);
            return -error;
        }
        download_sink sink = { .file = file };
        if (content) {
            sink.digest = EVP_MD_CTX_new();
            if (!sink.digest || EVP_DigestInit_ex(sink.digest, EVP_sha256(), NULL) != 1) {
                EVP_MD_CTX_free(sink.digest);
                fclose(file);
                unlink(tmp);
                return -EIO;
            }
        }
        s3_request request = { .method = "GET", .key = key, .download = &sink };
        s3_response response = {0};
        int rc = s3_signed_request(&request, &response);
        if (rc == 0 && response.status == 200 && content) {
            content->size = ftello(file);
            if (content->size < 0 || !finish_sha256(sink.digest, content->sha256)) rc = -EIO;
        }
        EVP_MD_CTX_free(sink.digest);
        if (fclose(file) != 0) rc = -EIO;
        if (G_transfer_curl && transfer_cancelled()) rc = -EINTR;
        if (rc == 0 && response.status == 200) {
            if (rename(tmp, local) == 0) return 0;
            rc = -errno;
            unlink(tmp);
            return rc;
        }
        unlink(tmp);
        if (rc == -EINTR) return rc;
        if (response.status == 404) return -ENOENT;
    }
    return -EIO;
}

static bool s3_transient(const s3_response *response) {
    if (response->read_error) return false;
    switch (response->status) {
    case 408: case 429: case 500: case 502: case 503: case 504:
        return true;
    }
    switch (response->transport) {
    case CURLE_COULDNT_RESOLVE_PROXY: case CURLE_COULDNT_RESOLVE_HOST:
    case CURLE_COULDNT_CONNECT: case CURLE_OPERATION_TIMEDOUT: case CURLE_GOT_NOTHING:
    case CURLE_SEND_ERROR: case CURLE_RECV_ERROR: case CURLE_PARTIAL_FILE:
    case CURLE_HTTP2: case CURLE_HTTP2_STREAM:
        return true;
    default:
        return false;
    }
}

static int s3_put(const char *key, const char *query, upload_range range,
                  char etag[S3_ETAG_CAP]) {
    s3_request request = { .method = "PUT", .key = key, .query = query, .upload = &range };
    for (int attempt = 0; attempt < cfg()->download_retries; attempt++) {
        s3_response response = {0};
        int rc = s3_signed_request(&request, &response);
        if (rc == 0 && response.status == 200) {
            if (etag) {
                if (!response.etag[0] || response.etag_invalid) return -EBADMSG;
                memcpy(etag, response.etag, S3_ETAG_CAP);
            }
            return 0;
        }
        if (rc == -EINTR || transfer_cancelled()) return -EINTR;
        if (!s3_transient(&response) || attempt + 1 == cfg()->download_retries)
            return rc != 0 ? rc : -EIO;
        usleep(100000);
    }
    return -EIO;
}

#ifndef S3_MULTIPART_PART_SIZE
#define S3_MULTIPART_PART_SIZE (INT64_C(64) * 1024 * 1024)
#endif
#define S3_MAX_PARTS 10000
#define S3_MAX_PART_SIZE (INT64_C(5) * 1024 * 1024 * 1024)
/* A conservative object limit for compatibility with older S3 providers. */
#define S3_MAX_OBJECT_SIZE (INT64_C(5) * 1024 * 1024 * 1024 * 1024)

typedef struct {
    off_t part_size;
    unsigned part_count;
} multipart_plan;

static int plan_multipart(off_t size, multipart_plan *plan) {
    if (size <= 0 || size > S3_MAX_OBJECT_SIZE) return -EFBIG;
    off_t part_size = size / S3_MAX_PARTS + (size % S3_MAX_PARTS != 0);
    if (part_size < S3_MULTIPART_PART_SIZE) part_size = S3_MULTIPART_PART_SIZE;
    if (part_size > S3_MAX_PART_SIZE) return -EFBIG;
    plan->part_size = part_size;
    plan->part_count = (unsigned)(size / part_size + (size % part_size != 0));
    return 0;
}

static bool append_part_etag(mem_buf *xml, unsigned part, const char *etag) {
    const char head[] = "<Part><ETag>";
    if (!mem_append(xml, head, sizeof(head) - 1)) return false;
    for (const char *p = etag; *p; p++) {
        const char *entity = NULL;
        switch (*p) {
        case '&': entity = "&amp;"; break;
        case '<': entity = "&lt;"; break;
        case '>': entity = "&gt;"; break;
        }
        if (!mem_append(xml, entity ? entity : p, entity ? strlen(entity) : 1)) return false;
    }
    char tail[64];
    int n = snprintf(tail, sizeof(tail), "</ETag><PartNumber>%u</PartNumber></Part>", part);
    return n > 0 && (size_t)n < sizeof(tail) && mem_append(xml, tail, (size_t)n);
}

static void abort_multipart(const char *key, const char *upload_query) {
    /* The caller only supplies a query containing a known, nonempty upload ID.
     * This DELETE applies to the incomplete upload, never to the object. */
    s3_request request = { .method = "DELETE", .key = key, .query = upload_query,
                           .abort_upload = true };
    s3_response response = {0};
    int rc = s3_signed_request(&request, &response);
    if (rc != 0 || (response.status != 204 && response.status != 404)) {
        log_warn("multipart abort unconfirmed for %s (HTTP %ld). Provider lifecycle cleanup may be needed",
                 key, response.status);
    }
}

static bool s3_definitive_rejection(const s3_response *response) {
    return response->transport == CURLE_OK && response->status >= 400 &&
           response->status < 500 && !s3_transient(response);
}

static int s3_multipart(const char *key, int fd, off_t size, const multipart_plan *plan) {
    mem_buf body = {0}, manifest = {0};
    char *encoded_id = NULL, *upload_query = NULL;
    bool abort_on_exit = false;
    const char root_open[] = "<CompleteMultipartUpload>";
    const char root_close[] = "</CompleteMultipartUpload>";
    if (!mem_append(&manifest, root_open, sizeof(root_open) - 1)) return -ENOMEM;

    s3_request create = { .method = "POST", .key = key, .query = "uploads=" };
    s3_response created = { .body = &body };
    s3_xml initiation = { .kind = S3_INITIATED };
    int rc = s3_signed_request(&create, &created);
    int parsed = created.status == 200 ? parse_s3_xml(&body, &initiation) : -EBADMSG;
    free(body.data);
    body = (mem_buf){0};
    if (parsed == 0) {
        encoded_id = uri_encode(initiation.upload_id, false, false);
        if (encoded_id && asprintf(&upload_query, "uploadId=%s", encoded_id) >= 0) {
            abort_on_exit = true;
        } else {
            log_warn("cannot construct multipart cleanup request for %s", key);
            rc = -ENOMEM;
        }
    }
    free_s3_xml(&initiation);
    if (rc != 0 || parsed != 0) {
        if (created.attempted && !abort_on_exit && parsed != -EREMOTEIO &&
            !s3_definitive_rejection(&created)) {
            log_warn("multipart initiation outcome unknown for %s. Provider lifecycle cleanup may be needed", key);
        } else if (rc == 0) {
            log_warn("multipart initiation rejected for %s (HTTP %ld)", key, created.status);
        }
        if (rc == 0) rc = -EIO;
        goto done;
    }

    off_t offset = 0;
    for (unsigned part = 1; part <= plan->part_count; part++) {
        char *query = NULL;
        if (asprintf(&query, "partNumber=%u&%s", part, upload_query) < 0) {
            rc = -ENOMEM;
            goto done;
        }
        off_t length = size - offset;
        if (length > plan->part_size) length = plan->part_size;
        char etag[S3_ETAG_CAP];
        rc = s3_put(key, query, (upload_range){ .fd = fd, .offset = offset, .size = length }, etag);
        free(query);
        if (rc != 0) {
            log_warn("multipart part %u failed for %s", part, key);
            goto done;
        }
        if (!append_part_etag(&manifest, part, etag)) {
            rc = -ENOMEM;
            goto done;
        }
        offset += length;
    }
    if (!mem_append(&manifest, root_close, sizeof(root_close) - 1)) {
        rc = -ENOMEM;
        goto done;
    }

    s3_request complete = { .method = "POST", .key = key, .query = upload_query, .xml = &manifest };
    s3_response completed = { .body = &body };
    s3_xml completion = { .kind = S3_COMPLETED };
    rc = s3_signed_request(&complete, &completed);
    parsed = completed.status == 200 ? parse_s3_xml(&body, &completion) : -EBADMSG;
    free_s3_xml(&completion);
    if (rc == 0 && parsed == 0) {
        abort_on_exit = false;
    } else if (completed.attempted && !(rc == 0 && parsed == -EREMOTEIO) &&
               !s3_definitive_rejection(&completed)) {
        log_warn("multipart completion outcome unknown for %s. Provider lifecycle cleanup may be needed", key);
        /* Cancellation still gets one best-effort abort of a known upload ID.
         * Otherwise leave an ambiguous completion to provider cleanup. */
        abort_on_exit = rc == -EINTR;
        if (rc == 0) rc = -EIO;
    } else if (rc == 0) {
        log_warn("multipart completion rejected for %s (HTTP %ld)", key, completed.status);
        rc = -EIO;
    }

done:
    if (abort_on_exit) abort_multipart(key, upload_query);
    free(encoded_id);
    free(upload_query);
    free(body.data);
    free(manifest.data);
    return rc;
}

static int s3_upload(const char *fuse_path, int fd) {
    char key[PATH_MAX];
    if (s3_key_from_path(fuse_path, key, sizeof(key)) != 0) return -EINVAL;
    if (!key[0] || strlen(key) > 1024) return -ENAMETOOLONG;
    struct stat st;
    if (fstat(fd, &st) != 0) return -errno;
    if (!S_ISREG(st.st_mode) || st.st_size < 0) return -EINVAL;
    if (st.st_size < S3_MULTIPART_PART_SIZE)
        return s3_put(key, NULL, (upload_range){ .fd = fd, .size = st.st_size }, NULL);

    multipart_plan plan;
    int rc = plan_multipart(st.st_size, &plan);
    if (rc != 0) {
        log_warn("file size %lld exceeds BucketFS multipart limits for %s", (long long)st.st_size, key);
        return rc;
    }
    return s3_multipart(key, fd, st.st_size, &plan);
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
    if (local_path(fuse_path, local) != 0) return -ENAMETOOLONG;
    if (is_dir) return mkdir_p(local);
    struct stat st;
    if (lstat(local, &st) == 0) return 0;
    int rc = ensure_parent(local);
    if (rc != 0) return rc;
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
    if (s3_dir_from_fuse(fuse_path, s3_dir, sizeof(s3_dir)) != 0) return -ENAMETOOLONG;
    if (dir_cache_has(ctx, s3_dir)) return 0;
    if (strcmp(fuse_path, "/") != 0) {
        int rc = s3_prefix_stat(s3_dir);
        if (rc) return rc;
    }
    char local_dir[PATH_MAX];
    if (local_path(fuse_path, local_dir) != 0) return -ENAMETOOLONG;
    int rc = mkdir_p(local_dir);
    if (rc != 0) return rc;
    rc = s3_list_children(s3_dir, placeholder_one, NULL);
    if (rc == 0) rc = dir_cache_add(ctx, s3_dir);
    return rc;
}

/* ============================================================
 * WORKDIR PREFETCH
 * ============================================================ */

static int compare_baseline_keys(const void *a, const void *b) {
    return strcmp(((const baseline_entry *)a)->key, ((const baseline_entry *)b)->key);
}

/* Collect keys in the baseline itself. Finish pagination and all directory
 * creation before sharing the sorted, fixed-size array with workers. */
static int plan_download(const char *path, void *arg) {
    bucket_ctx *ctx = arg;
    if (termination_requested()) return -EINTR;
    char key[PATH_MAX], local[PATH_MAX];
    int rc = s3_key_from_path(path, key, sizeof(key));
    if (rc != 0 || !*key) return -EINVAL;
    if (local_path(key, local) != 0) return -ENAMETOOLONG;
    if (key[strlen(key) - 1] == '/') return mkdir_p(local);
    rc = ensure_parent(local);
    if (rc != 0) return rc;
    if (ctx->baseline_len == ctx->baseline_cap) {
        size_t cap = ctx->baseline_cap ? ctx->baseline_cap * 2 : 64;
        if (cap <= ctx->baseline_len || cap > SIZE_MAX / sizeof(*ctx->baseline)) return -ENOMEM;
        baseline_entry *entries = realloc(ctx->baseline, cap * sizeof(*entries));
        if (!entries) return -ENOMEM;
        ctx->baseline = entries;
        ctx->baseline_cap = cap;
    }
    char *copy = strdup(key);
    if (!copy) return -ENOMEM;
    ctx->baseline[ctx->baseline_len++] = (baseline_entry){ .key = copy, .content.size = -1 };
    return 0;
}

/* Each call claims and processes at most one file. Zero means exhausted,
 * negative means fail the workdir and cancel its other in-flight requests. */
typedef struct {
    bucket_ctx *ctx;
    int (*next)(void *);
    void *state;
    atomic_bool stop;
} transfer_pool;

static void *transfer_worker(void *arg) {
    transfer_pool *pool = arg;
    bucket_ctx *previous = G_active_ctx;
    G_active_ctx = pool->ctx;
    G_transfer_stop = &pool->stop;
    G_transfer_curl = curl_easy_init();
    if (!G_transfer_curl) atomic_store(&pool->stop, true);
    while (!transfer_cancelled()) {
        int rc = pool->next(pool->state);
        if (rc < 0) atomic_store(&pool->stop, true);
        if (rc <= 0) break;
    }
    if (G_transfer_curl) curl_easy_cleanup(G_transfer_curl);
    G_transfer_curl = NULL;
    G_transfer_stop = NULL;
    G_active_ctx = previous;
    return NULL;
}

/* Buckets and phases run sequentially. Count the caller toward the limit. */
static int run_transfers(bucket_ctx *ctx, size_t limit, int (*next)(void *), void *state) {
    transfer_pool pool = { .ctx = ctx, .next = next, .state = state, .stop = false };
    pthread_t threads[MAX_TRANSFER_WORKERS - 1];
    size_t started = 0;
    if (termination_requested()) return -EINTR;
    while (started + 1 < limit && !atomic_load(&pool.stop)) {
        int err = pthread_create(&threads[started], NULL, transfer_worker, &pool);
        if (err) {
            atomic_store(&pool.stop, true);
            log_warn("cannot start transfer worker: %s", strerror(err));
            break;
        }
        started++;
    }
    if (!atomic_load(&pool.stop)) transfer_worker(&pool);
    for (size_t i = 0; i < started; i++) {
        /* No mounts exist in either phase. Never release shared storage or
         * proceed to publication if a worker's lifetime is uncertain. */
        int err = pthread_join(threads[i], NULL);
        if (err) {
            log_warn("cannot join transfer worker: %s", strerror(err));
            _exit(1);
        }
    }
    if (termination_requested()) return -EINTR;
    return atomic_load(&pool.stop) ? -EIO : 0;
}

static int download_next(void *arg) {
    bucket_ctx *ctx = current_ctx();
    atomic_size_t *next = arg;
    size_t i = atomic_fetch_add(next, 1);
    if (i >= ctx->baseline_len) return 0;
    baseline_entry *entry = &ctx->baseline[i];
    char path[PATH_MAX], local[PATH_MAX];
    int rc = append_path(ctx->cfg.mount, entry->key, path, sizeof(path));
    if (!rc) rc = local_path(entry->key, local);
    if (!rc) rc = s3_download(path, local, &entry->content);
    if (rc != 0) {
        log_warn("prefetch failed %s rc=%d", entry->key, rc);
        return -EIO;
    }
    return 1;
}

static int download_workdir(bucket_ctx *ctx) {
    if (!ctx->baseline_len) return 0;
    atomic_size_t next = 0;
    size_t limit = (size_t)ctx->cfg.transfer_workers;
    if (limit > ctx->baseline_len) limit = ctx->baseline_len;
    int rc = run_transfers(ctx, limit, download_next, &next);
    if (rc != 0) return rc;
    for (size_t i = 0; i < ctx->baseline_len; i++) {
        if (ctx->baseline[i].content.size < 0) return -EIO;
        ctx->prepared_bytes += (uint64_t)ctx->baseline[i].content.size;
    }
    return 0;
}

static int prefetch_workdir(void) {
    if (!cfg()->workdir[0]) return 0;
    int64_t started = monotonic_ms();
    log_info("starting workdir prefetch: s3:/%s", cfg()->workdir);
    char local_dir[PATH_MAX];
    char fuse_path[PATH_MAX];
    char s3_dir[PATH_MAX];
    fuse_path_from_s3(cfg()->workdir, fuse_path, sizeof(fuse_path));
    if (local_path(fuse_path, local_dir) != 0 ||
        s3_dir_from_fuse(fuse_path, s3_dir, sizeof(s3_dir)) != 0) return -ENAMETOOLONG;
    int rc = mkdir_p(local_dir);
    if (rc != 0) return rc;
    bucket_ctx *ctx = current_ctx();
    rc = s3_list_prefix(s3_dir, plan_download, ctx);
    if (rc != 0) return rc;
    if (ctx->baseline_len > 1) {
        qsort(ctx->baseline, ctx->baseline_len, sizeof(*ctx->baseline), compare_baseline_keys);
    }
    for (size_t i = 0; i < ctx->baseline_len; i++) {
        if (termination_requested()) return -EINTR;
        if (i && !compare_baseline_keys(&ctx->baseline[i - 1], &ctx->baseline[i])) return -EBADMSG;
        /* A file that is also a directory prefix cannot be projected. */
        char local[PATH_MAX];
        struct stat st;
        if (local_path(ctx->baseline[i].key, local) != 0 ||
            lstat(local, &st) == 0 || errno != ENOENT) return -EINVAL;
    }
    rc = download_workdir(ctx);
    if (rc != 0) return rc;
    log_info("workdir prefetch finished: %zu files, %" PRIu64 " bytes, %" PRId64 " ms",
             ctx->baseline_len, ctx->prepared_bytes, monotonic_ms() - started);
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
    if (local_path(path, lp) != 0) return -ENAMETOOLONG;
    if (lstat(lp, st) == 0) {
        if (G_shared_namespace) {
            if (!S_ISREG(st->st_mode) && !S_ISDIR(st->st_mode)) return -ENOENT;
            st->st_mode = S_ISDIR(st->st_mode) ? S_IFDIR | 0555 : S_IFREG | 0444;
            st->st_uid = st->st_gid = 0;
        }
        if (S_ISREG(st->st_mode) && st->st_size == 0 && !is_in_workdir(path)) {
            char s3_abs[PATH_MAX];
            if (s3_path_from_fuse(path, s3_abs, sizeof(s3_abs)) != 0) return -ENAMETOOLONG;
            long long size = 0;
            int stat_rc = s3_object_stat(s3_abs, &size);
            if (stat_rc) return stat_rc;
            st->st_size = size;
        }
        return 0;
    }
    if (errno != ENOENT && errno != ENOTDIR) return -errno;
    if (is_in_workdir(path)) return -ENOENT;

    char s3_abs[PATH_MAX];
    if (s3_path_from_fuse(path, s3_abs, sizeof(s3_abs)) != 0) return -ENAMETOOLONG;
    long long size = 0;
    int stat_rc = s3_object_stat(s3_abs, &size);
    if (stat_rc == 0) {
        memset(st, 0, sizeof(*st));
        st->st_mode = S_IFREG | (G_shared_namespace ? 0444 : 0644);
        st->st_nlink = 1;
        st->st_size = size;
        return 0;
    }
    if (stat_rc != -ENOENT) return stat_rc;

    char s3_prefix[PATH_MAX];
    if (s3_dir_from_fuse(path, s3_prefix, sizeof(s3_prefix)) != 0) return -ENAMETOOLONG;

    int rc = s3_prefix_stat(s3_prefix);
    if (rc) return rc;
    memset(st, 0, sizeof(*st));
    st->st_mode = S_IFDIR | 0755;
    st->st_nlink = 2;
    return 0;
}

static int fs_readdir(const char *path, void *buf, fuse_fill_dir_t filler,
                      off_t off, struct fuse_file_info *fi,
                      enum fuse_readdir_flags flags) {
    (void)off; (void)fi; (void)flags;
    if (!path) {
        log_warn("readdir null path");
        return -EINVAL;
    }

    int rc = populate_placeholders(path);
    if (rc) return rc;
    char local_dir[PATH_MAX];
    if (local_path(path, local_dir) != 0) return -ENAMETOOLONG;
    DIR *d = opendir(local_dir);
    if (!d) return -errno;
    /* A single native directory stream already contains unique names,
     * including dot entries. No second allocation per entry is needed. */
    for (;;) {
        errno = 0;
        struct dirent *e = readdir(d);
        if (!e) { rc = -errno; break; }
        if (filler(buf, e->d_name, NULL, 0, 0)) { rc = -ENOMEM; break; }
    }
    if (closedir(d) && !rc) rc = -errno;
    return rc;
}

static int fs_open(const char *path, struct fuse_file_info *fi) {
    char lp[PATH_MAX];
    if ((fi->flags & O_ACCMODE) != O_RDONLY || (fi->flags & (O_CREAT | O_TRUNC | O_APPEND))) {
        return -EROFS;
    }
    int rc = ensure_cached(path);
    if (rc != 0) return rc;
    if (local_path(path, lp) != 0) return -ENAMETOOLONG;

    if (path && strcmp(path, "/") != 0 && path[strlen(path) - 1] != '/') {
        char flags_buf[64];
        char abs_path[PATH_MAX];
        struct stat st;
        long long sz = -1;
        if (s3_path_from_fuse(path, abs_path, sizeof(abs_path)) != 0) return -ENAMETOOLONG;
        if (lstat(lp, &st) == 0 && S_ISREG(st.st_mode)) sz = (long long)st.st_size;
        log_info("open %s flags=%s size=%lld", abs_path,
                 open_flags_str(fi->flags, flags_buf, sizeof(flags_buf)), sz);
    }

    int fd = open(lp, fi->flags | O_CLOEXEC | (G_shared_namespace ? O_NOFOLLOW : 0));
    if (fd < 0) return -errno;
    file_handle *h = (file_handle*)malloc(sizeof(*h));
    if (!h) { close(fd); return -ENOMEM; }
    h->fd = fd;
    snprintf(h->path, sizeof(h->path), "%s", path ? path : "");
    fi->fh = (uint64_t)h;
    return 0;
}

static int fs_read(const char *p, char *b, size_t s, off_t o,
                   struct fuse_file_info *fi) {
    file_handle *h = (file_handle*)fi->fh;
    if (!h) return -EBADF;
    const char *cache_path = h->path[0] ? h->path : p;
    int cache_rc = ensure_cached(cache_path);
    if (cache_rc != 0) {
        if (cache_rc != -ENOENT) return cache_rc;
        struct stat st;
        if (fstat(h->fd, &st) != 0 || !S_ISREG(st.st_mode)) return cache_rc;
    }
    if (h->path[0] && !is_in_workdir(h->path)) {
        struct stat st;
        if (fstat(h->fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_size == 0) {
            char lp[PATH_MAX];
            if (local_path(h->path, lp) != 0) return -ENAMETOOLONG;
            int newfd = open(lp, fi->flags | O_CLOEXEC);
            if (newfd >= 0) {
                close(h->fd);
                h->fd = newfd;
            }
        }
    }
    if (h->path[0]) {
        char abs_path[PATH_MAX];
        if (s3_path_from_fuse(h->path, abs_path, sizeof(abs_path)) != 0) return -ENAMETOOLONG;
        log_info("read %s", abs_path);
    }
    ssize_t r = pread(h->fd, b, s, o);
    return r < 0 ? -errno : r;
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

static int fs_readlink(const char *path, char *buf, size_t size) {
    if (G_shared_namespace) return -ENOENT;
    char lp[PATH_MAX];
    if (local_path(path, lp) != 0) return -ENAMETOOLONG;
    ssize_t n = readlink(lp, buf, size - 1);
    if (n < 0) return -errno;
    buf[n] = '\0';
    return 0;
}

static int fs_access(const char *path, int mask) {
    if (mask & W_OK) return -EROFS;
    if (G_shared_namespace) {
        struct stat st;
        int rc = fs_getattr(path, &st, NULL);
        if (rc == 0 && (mask & X_OK) && !S_ISDIR(st.st_mode)) return -EACCES;
        return rc;
    }
    char lp[PATH_MAX];
    if (local_path(path, lp) != 0) return -ENAMETOOLONG;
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
    .read    = fs_read,
    .release = fs_release,
    .readlink = fs_readlink,
    .access  = fs_access,
    .statfs  = fs_statfs,
};

/* Runtime ownership is held on the underlying mount and scratch directories. */
typedef struct {
    bucket_ctx ctx;
    char mount_path[PATH_MAX];
    char bind_path[PATH_MAX];
    int mount_fd;
    int cache_fd;
    struct fuse *fuse;
    unsigned long fuse_id;
    unsigned long bind_id;
    bool fuse_mounted;
    bool bind_mounted;
    pthread_t thread;
    bool thread_started;
    int stop_fd;
    int failed_fd;
    int ready_fd;
} bucket_runtime;

typedef struct {
    unsigned long id, parent, shared, master;
    bool propagates, readonly;
    char device[32], root[PATH_MAX], type[64], source[96];
} mount_record;

static mount_record G_data_mount, G_export_mount;

static bool mount_option(const char *options, const char *name) {
    size_t len = strlen(name);
    for (const char *p = options; p; ) {
        if (!strncmp(p, name, len) && (p[len] == ',' || !p[len])) return true;
        p = strchr(p, ',');
        if (p) p++;
    }
    return false;
}

static int open_scratch(int parent, const char *path, unsigned long flags) {
    struct open_how how = {
        .flags = flags | O_CLOEXEC,
        .resolve = RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_XDEV,
    };
    return (int)syscall(SYS_openat2, parent, path, &how, sizeof(how));
}

static int clear_scratch(int fd) {
    /* A separate open description keeps the locked directory's offset intact. */
    int scan = open_scratch(fd, ".", O_RDONLY | O_DIRECTORY);
    if (scan < 0) return -1;
    DIR *dir = fdopendir(scan);
    if (!dir) {
        close(scan);
        return -1;
    }
    int rc = 0;
    for (;;) {
        errno = 0;
        struct dirent *entry = readdir(dir);
        if (!entry) {
            if (errno) rc = -1;
            break;
        }
        if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, "..")) continue;
        struct stat st;
        if (fstatat(fd, entry->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0) {
            rc = -1;
            break;
        }
        if (S_ISDIR(st.st_mode)) {
            int child = open_scratch(fd, entry->d_name, O_RDONLY | O_DIRECTORY);
            if (child < 0) {
                rc = -1;
                break;
            }
            rc = clear_scratch(child);
            close(child);
            if (rc != 0 || unlinkat(fd, entry->d_name, AT_REMOVEDIR) != 0) {
                rc = -1;
                break;
            }
        } else if (unlinkat(fd, entry->d_name, 0) != 0) {
            rc = -1;
            break;
        }
    }
    closedir(dir);
    return rc;
}

/* Inspect mount ownership without looking up paths inside a FUSE mount. */
static int mount_records(const char *path, unsigned long *id, bool descendants,
                         mount_record *record, mount_record *second) {
    FILE *file = fopen("/proc/self/mountinfo", "re");
    if (!file) return -1;
    char *line = NULL;
    size_t cap = 0;
    int count = 0;
    size_t path_len = strlen(path);
    while (getline(&line, &cap, file) >= 0) {
        char *state;
        char *field = strtok_r(line, " ", &state);
        if (!field) continue;
        unsigned long mount_id = strtoul(field, NULL, 10);
        char *parent = strtok_r(NULL, " ", &state);
        char *device = strtok_r(NULL, " ", &state);
        char *root = strtok_r(NULL, " ", &state);
        field = strtok_r(NULL, " ", &state);
        if (!field) continue;
        char *out = field;
        for (const char *in = field; *in; in++) {
            if (*in == '\\' && in[1] >= '0' && in[1] <= '7' &&
                in[2] >= '0' && in[2] <= '7' && in[3] >= '0' && in[3] <= '7') {
                *out++ = (char)((in[1] - '0') * 64 + (in[2] - '0') * 8 + in[3] - '0');
                in += 3;
            } else {
                *out++ = *in;
            }
        }
        *out = '\0';
        if (!strcmp(field, path) ||
            (descendants && !strncmp(field, path, path_len) && field[path_len] == '/')) {
            if (id) *id = mount_id;
            if (record) {
                if (count == 1 && second) record = second;
                char *options = strtok_r(NULL, " ", &state);
                if (!options) { count = -1; break; }
                *record = (mount_record){
                    .id = mount_id, .parent = strtoul(parent, NULL, 10),
                    .readonly = mount_option(options, "ro"),
                };
                while ((options = strtok_r(NULL, " ", &state)) && strcmp(options, "-")) {
                    if (!strncmp(options, "shared:", 7))
                        record->shared = strtoul(options + 7, NULL, 10);
                    if (!strncmp(options, "master:", 7))
                        record->master = strtoul(options + 7, NULL, 10);
                    if (!strncmp(options, "propagate_from:", 15) || !strcmp(options, "unbindable"))
                        record->propagates = true;
                }
                char *type = options ? strtok_r(NULL, " ", &state) : NULL;
                if (!type || strlen(device) >= sizeof(record->device) ||
                    strlen(root) >= sizeof(record->root) || strlen(type) >= sizeof(record->type)) {
                    count = -1;
                    break;
                }
                strcpy(record->device, device);
                strcpy(record->root, root);
                strcpy(record->type, type);
                char *source = strtok_r(NULL, " ", &state);
                if (!source) { count = -1; break; }
                snprintf(record->source, sizeof(record->source), "%s", source);
            }
            count++;
        }
    }
    if (ferror(file) || !feof(file)) count = -1;
    free(line);
    fclose(file);
    return count;
}

static int read_mount_info(const char *path, unsigned long *id, bool descendants,
                           mount_record *record) {
    return mount_records(path, id, descendants, record, NULL);
}

static int mount_info(const char *path, unsigned long *id, bool descendants) {
    return read_mount_info(path, id, descendants, NULL);
}

static bool private_data_mount(const mount_record *mount) {
    return !mount->shared && !mount->master && !mount->propagates;
}

static bool same_mount(const mount_record *a, const mount_record *b) {
    return a->id == b->id && !strcmp(a->device, b->device) && !strcmp(a->root, b->root);
}

static bool sidecar_disk_is_private(void) {
    mount_record disk;
    return read_mount_info(SIDECAR_DATA, NULL, false, &disk) == 1 &&
           same_mount(&disk, &G_data_mount) && !disk.readonly && private_data_mount(&disk);
}

static int verify_pod_volumes(bool restart) {
    const char *uid = getenv("POD_UID");
    const char *valid = "0123456789abcdef-";
    char suffix[128];
    struct stat gate;
    struct stat device;
    mount_record disk;
    if (!uid || strlen(uid) != 36 || strspn(uid, valid) != 36 ||
        lstat("/dev/fuse", &device) != 0 || !S_ISCHR(device.st_mode) ||
        lstat(SIDECAR_GATE, &gate) != 0 || !S_ISDIR(gate.st_mode) ||
        gate.st_uid != 0 || (gate.st_mode & 0022)) return -1;
    if (read_mount_info(SIDECAR_DATA, NULL, false, &disk) != 1 ||
        read_mount_info(SIDECAR_EXPORT, NULL, false, &G_export_mount) != 1 ||
        mount_info(SIDECAR_DATA, NULL, true) != 1 ||
        (!restart && mount_info(SIDECAR_EXPORT, NULL, true) != 1) ||
        !G_export_mount.shared || G_export_mount.readonly ||
        strcmp(G_export_mount.type, "tmpfs") || disk.readonly ||
        (strcmp(disk.type, "ext4") && strcmp(disk.type, "xfs"))) return -1;
    snprintf(suffix, sizeof(suffix), "/pods/%s/volumes/kubernetes.io~empty-dir/disk", uid);
    size_t length = strlen(disk.root), tail = strlen(suffix);
    if (length < tail || strcmp(disk.root + length - tail, suffix)) return -1;
    snprintf(suffix, sizeof(suffix), "/pods/%s/volumes/kubernetes.io~empty-dir/export", uid);
    length = strlen(G_export_mount.root);
    tail = strlen(suffix);
    /* A tmpfs mounted directly on the kubelet volume directory has root "/". */
    if (strcmp(G_export_mount.root, "/") &&
        (length < tail || strcmp(G_export_mount.root + length - tail, suffix))) return -1;
    G_data_mount = disk;
    /* A replacement driver never exports anything or changes propagation. */
    if (restart) return 0;
    if (mount(NULL, SIDECAR_DATA, NULL, MS_PRIVATE, NULL) != 0 || !sidecar_disk_is_private())
        return -1;
    log_info("phase: verified private Pod disk mount");
    return 0;
}

static bool path_within(const char *path, const char *root) {
    size_t len = strlen(root);
    return !strncmp(path, root, len) && (path[len] == '\0' || path[len] == '/');
}

static int validate_config(config_list *list) {
    for (size_t i = 0; i < list->len; i++) {
        config_entry *entry = &list->items[i];
        config_t *c = &entry->cfg;
        if (!valid_relative_path(c->bucket, false) ||
            strspn(c->bucket, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_") != strlen(c->bucket)) {
            log_warn("invalid bucket name in section %s", entry->name);
            return -1;
        }

        size_t len = strlen(c->workdir);
        while (len > 1 && c->workdir[len - 1] == '/') c->workdir[--len] = '\0';
        if (*c->workdir && !path_within(c->workdir, c->mount)) {
            log_warn("workdir ignored outside bucket in section %s", entry->name);
            c->workdir[0] = '\0';
        }
        if (*c->workdir &&
            (!strcmp(c->workdir, c->mount) ||
             !valid_relative_path(c->workdir + strlen(c->mount) + 1, false))) {
            log_warn("workdir must be a proper bucket subdirectory in section %s", entry->name);
            return -1;
        }
        if (*c->lastuploadfile && !valid_relative_path(c->lastuploadfile, false)) {
            log_warn("invalid lastuploadfile in section %s", entry->name);
            return -1;
        }

        char absolute[PATH_MAX];
        int n;
        if (c->cachepath[0] == '/') {
            n = snprintf(absolute, sizeof(absolute), "%s", c->cachepath);
        } else {
            char cwd[PATH_MAX];
            if (!getcwd(cwd, sizeof(cwd))) return -1;
            const char *relative = c->cachepath;
            while (!strncmp(relative, "./", 2)) relative += 2;
            n = snprintf(absolute, sizeof(absolute), "%s/%s", cwd,
                         strcmp(relative, ".") ? relative : "");
        }
        if (n < 1 || (size_t)n >= sizeof(absolute)) return -1;
        len = strlen(absolute);
        while (len > 1 && absolute[len - 1] == '/') absolute[--len] = '\0';
        if (len > 1 && !valid_relative_path(absolute + 1, false)) {
            log_warn("cachepath must name a dedicated directory in section %s", entry->name);
            return -1;
        }
        /* Keep the serialized config identity independent of the input spelling. */
        memset(c->cachepath, 0, sizeof(c->cachepath));
        memcpy(c->cachepath, absolute, len + 1);

        for (size_t j = 0; j < i; j++) {
            if (!strcmp(c->bucket, list->items[j].cfg.bucket) ||
                !strcmp(entry->name, list->items[j].name)) {
                log_warn("bucket names and section names must be unique");
                return -1;
            }
        }
    }
    return 0;
}

/* Walk the cache base without following symlink components. */
static int open_cache_base(const char *path) {
    int fd = open("/", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return -1;
    char copy[PATH_MAX];
    memcpy(copy, path + 1, strlen(path));
    char *state;
    for (char *part = strtok_r(copy, "/", &state); part; part = strtok_r(NULL, "/", &state)) {
        if (mkdirat(fd, part, 0700) != 0 && errno != EEXIST) {
            close(fd);
            return -1;
        }
        int next = openat(fd, part, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        close(fd);
        if (next < 0) return -1;
        fd = next;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_uid != geteuid() || (st.st_mode & 0022)) {
        log_warn("cache base must be owned by the invoking user and protected from other writers");
        close(fd);
        return -1;
    }
    return fd;
}

static int lock_mountpoint(bucket_runtime *rt) {
    const char *path = rt->mount_path;
    if (mount_info(path, NULL, true) != 0) return -1;
    if (mkdir(path, 0755) != 0 && errno != EEXIST) return -1;
    rt->mount_fd = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (rt->mount_fd < 0 || flock(rt->mount_fd, LOCK_EX | LOCK_NB) != 0 ||
        mount_info(path, NULL, true) != 0) return -1;

    int scan = openat(rt->mount_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (scan < 0) return -1;
    DIR *dir = fdopendir(scan);
    if (!dir) {
        close(scan);
        return -1;
    }
    bool empty = true;
    errno = 0;
    for (struct dirent *entry; (entry = readdir(dir));) {
        if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..")) {
            empty = false;
            break;
        }
    }
    if (errno) empty = false;
    closedir(dir);
    if (!empty) log_warn("mountpoint must be empty: %s", path);
    return empty ? 0 : -1;
}

/* The prefetch tree is still private and contains only directories and files. */
static int handoff_workdir(int fd) {
    int scan = open_scratch(fd, ".", O_RDONLY | O_DIRECTORY);
    if (scan < 0) return -1;
    DIR *dir = fdopendir(scan);
    if (!dir) { close(scan); return -1; }
    int rc = 0;
    for (;;) {
        if (termination_requested()) { rc = -1; break; }
        errno = 0;
        struct dirent *entry = readdir(dir);
        if (!entry) { if (errno) rc = -1; break; }
        if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, "..")) continue;
        int item = open_scratch(fd, entry->d_name, O_RDONLY | O_NONBLOCK);
        struct stat st;
        if (item < 0 || fstat(item, &st) != 0) rc = -1;
        else if (S_ISDIR(st.st_mode)) rc = handoff_workdir(item);
        else if (!S_ISREG(st.st_mode) || st.st_nlink != 1 ||
                 fchown(item, SIDECAR_WRITER, SIDECAR_WRITER) != 0) rc = -1;
        if (item >= 0) close(item);
        if (rc != 0) break;
    }
    closedir(dir);
    return rc == 0 ? fchown(fd, SIDECAR_WRITER, SIDECAR_WRITER) : -1;
}

static int lock_runtime_paths(bucket_runtime *rt, bool attach) {
    const config_t *c = &rt->ctx.cfg;
    if (!attach && lock_mountpoint(rt) != 0) return -1;
    int base = open_cache_base(c->cachepath);
    if (base < 0) return -1;
    char name[sizeof(c->bucket) + 1];
    snprintf(name, sizeof(name), ".%s", c->bucket);
    if (attach || mkdirat(base, name, 0700) == 0 || errno == EEXIST)
        rt->cache_fd = open_scratch(base, name, O_RDONLY | O_DIRECTORY);
    close(base);
    if (rt->cache_fd < 0 || flock(rt->cache_fd, LOCK_EX | LOCK_NB) != 0 ||
        mount_info(rt->ctx.path.root, NULL, true) != 0) return -1;
    struct stat st;
    if (fstat(rt->cache_fd, &st) != 0 || st.st_uid != geteuid() || (st.st_mode & 0022)) return -1;
    return fchmod(rt->cache_fd, 0700);
}

static int initialize_buckets(bucket_runtime *rts, const config_list *list,
                              int stop_fd, int failed_fd, int ready_fd, bool attach) {
    for (size_t i = 0; i < list->len; i++) {
        bucket_runtime *rt = &rts[i];
        rt->ctx.cfg = list->items[i].cfg;
        rt->mount_fd = -1;
        rt->cache_fd = -1;
        rt->stop_fd = stop_fd;
        rt->failed_fd = failed_fd;
        rt->ready_fd = ready_fd;
    }
    for (size_t i = 0; i < list->len; i++) {
        bucket_runtime *rt = &rts[i];
        if (dir_cache_init(&rt->ctx)) return -1;
        const char *export = G_shared_namespace ? SIDECAR_EXPORT : "";
        const config_t *c = &rt->ctx.cfg;
        int n = snprintf(rt->mount_path, sizeof(rt->mount_path), "%s%s", export, c->mount);
        if (n < 0 || (size_t)n >= sizeof(rt->mount_path)) return -1;
        n = snprintf(rt->bind_path, sizeof(rt->bind_path), "%s%s", export, c->workdir);
        if (n < 0 || (size_t)n >= sizeof(rt->bind_path)) return -1;
        const char *base = rt->ctx.cfg.cachepath;
        n = snprintf(rt->ctx.path.root, sizeof(rt->ctx.path.root), "%s%s.%s",
                         base, strcmp(base, "/") ? "/" : "", rt->ctx.cfg.bucket);
        if (n < 0 || (size_t)n + 32 >= sizeof(rt->ctx.path.root)) return -1;
        for (size_t j = 0; j < list->len; j++) {
            if (path_within(rt->ctx.cfg.cachepath, list->items[j].cfg.mount) ||
                (j < i && (path_within(rt->ctx.cfg.cachepath, rts[j].ctx.path.root) ||
                           path_within(rts[j].ctx.cfg.cachepath, rt->ctx.path.root)))) {
                log_warn("cache paths must be outside mountpoints and other bucket scratch directories");
                return -1;
            }
        }
    }
    /* Claim all paths before changing any disposable data. */
    for (size_t i = 0; i < list->len; i++) {
        if (termination_requested() || lock_runtime_paths(&rts[i], attach) != 0) {
            log_warn("cannot exclusively own runtime paths for %s", rts[i].ctx.cfg.bucket);
            return -1;
        }
    }
    if (attach) {
        /* The sidecar already validated its Pod-local initialization identity.
         * The app accesses the native directory directly, without our mounts.
         * Leave the baseline empty so commit will upload all eligible files. */
        const config_t *c = &rts[0].ctx.cfg;
        const char *relative = c->workdir + strlen(c->mount) + 1;
        int fd = open_scratch(rts[0].cache_fd, relative, O_RDONLY | O_DIRECTORY);
        if (fd < 0) return -1;
        close(fd);
        return 0;
    }
    for (size_t i = 0; i < list->len; i++) {
        bucket_runtime *rt = &rts[i];
        G_active_ctx = &rt->ctx;
        if (termination_requested() || clear_scratch(rt->cache_fd) != 0) return -1;
        int n = snprintf(paths()->staging, sizeof(paths()->staging), "%s%s.download-XXXXXX",
                         cfg()->cachepath, strcmp(cfg()->cachepath, "/") ? "/" : "");
        if (n < 0 || (size_t)n >= sizeof(paths()->staging) || !mkdtemp(paths()->staging)) {
            paths()->staging[0] = '\0';
            return -1;
        }
        if (prefetch_workdir() != 0) return -1;
        if (cfg()->workdir[0]) {
            char local[PATH_MAX];
            if (local_path(cfg()->workdir + strlen(cfg()->mount), local) != 0) return -1;
            struct stat st;
            if (lstat(local, &st) != 0 || !S_ISDIR(st.st_mode)) return -1;
            if (G_shared_namespace) {
                int fd = open_scratch(rt->cache_fd, cfg()->workdir + strlen(cfg()->mount) + 1,
                                      O_RDONLY | O_DIRECTORY);
                if (fd < 0) return -1;
                int rc = handoff_workdir(fd);
                if (rc == 0 && !strcmp(cfg()->lastuploadfile, ".bucketfs-committed") &&
                    (fstatat(fd, cfg()->lastuploadfile, &st, AT_SYMLINK_NOFOLLOW) == 0 ||
                     errno != ENOENT)) {
                    log_warn("reserved sidecar marker exists; use a fresh attempt prefix");
                    rc = -1;
                }
                close(fd);
                if (rc != 0) return -1;
            }
        }
    }
    G_active_ctx = NULL;
    return 0;
}

static void *fuse_thread_main(void *arg) {
    bucket_runtime *rt = arg;
    G_active_ctx = &rt->ctx;
    G_in_fuse = true;
    struct fuse_session *session = fuse_get_session(rt->fuse);
    struct fuse_buf buf = {0};
    struct pollfd fds[] = {
        { .fd = fuse_session_fd(session), .events = POLLIN },
        { .fd = rt->stop_fd, .events = POLLIN },
    };
    bool stopped = false;
    bool initialized = false;
    for (;;) {
        if (atomic_load(&G_stop_workers)) {
            stopped = true;
            break;
        }
        int rc = poll(fds, 2, -1);
        if (rc < 0 && errno == EINTR) continue;
        if (rc > 0 && fds[1].revents) {
            stopped = true;
            break;
        }
        if (rc < 0 || !(fds[0].revents & POLLIN)) break;
        rc = fuse_session_receive_buf(session, &buf);
        if (rc == -EINTR || rc == -EAGAIN) continue;
        if (rc <= 0) break;
        fuse_session_process_buf(session, &buf);
        /* The first request on a mounted FUSE device is the INIT exchange. */
        if (!initialized) {
            if (write(rt->ready_fd, "+", 1) != 1) break;
            initialized = true;
        }
    }
    free(buf.mem);
    if (!stopped) {
        log_warn("FUSE worker exited for %s", cfg()->bucket);
        ssize_t n = write(rt->failed_fd, "!", 1);
        if (n < 0 && errno != EAGAIN) log_warn("cannot notify main of worker exit");
    }
    return NULL;
}

/* One generation per Pod. Only the privileged driver can write started/.
 * Never persist credentials or use mount IDs outside their original namespace. */
#define PEERS SIDECAR_EXPORT "/.bucketfs+"
#define OWNER SIDECAR_GATE "/started"
#define PLAN OWNER "/plan"
enum layer { ABSENT, BUCKET, PEER, NATIVE };
typedef struct {
    char bucket[256], relative[PATH_MAX];
    ino_t inode;
    unsigned long fuse_group, native_group;
    enum layer layer;
} export_item;

static struct {
    char uid[37], device[32], root[PATH_MAX], disk[PATH_MAX], disk_device[32];
    unsigned long shared;
    uint64_t nonce;
    size_t count;
} generation;
static export_item *exports;

/* Both the foreground daemon and the short-lived helper retain this
 * descriptor until process exit. Never replace the locked directory. */
static int lock_generation(void) {
    struct stat st;
    int fd = open(OWNER, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd >= 0 && !fstat(fd, &st) && !st.st_uid && !(st.st_mode & 0077) &&
        !flock(fd, LOCK_EX | LOCK_NB)) return fd;
    if (fd >= 0) close(fd);
    return -1;
}

static bool same_generation(void) {
    mount_record root, disk;
    return !memcmp(generation.uid, getenv("POD_UID"), sizeof(generation.uid)) &&
           !memcmp(generation.disk_device, G_data_mount.device, sizeof(generation.disk_device)) &&
           !memcmp(generation.disk, G_data_mount.root, sizeof(generation.disk)) &&
           read_mount_info(SIDECAR_DATA, NULL, false, &disk) == 1 &&
           same_mount(&disk, &G_data_mount) && !disk.readonly &&
           (!G_shared_namespace || private_data_mount(&disk)) &&
           read_mount_info(SIDECAR_EXPORT, NULL, false, &root) == 1 &&
           same_mount(&root, &G_export_mount) && !root.readonly && !strcmp(root.type, "tmpfs") &&
           !memcmp(generation.device, root.device, sizeof(generation.device)) &&
           !memcmp(generation.root, root.root, sizeof(generation.root)) &&
           root.shared == generation.shared && root.shared && generation.nonce;
}

static int save_plan(void) {
    int fd = open(PLAN ".new", O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600);
    if (fd < 0) return -1;
    FILE *file = fdopen(fd, "w");
    if (!file) { close(fd); return -1; }
    bool ok = fwrite(&generation, sizeof(generation), 1, file) == 1 &&
              fwrite(exports, sizeof(*exports), generation.count, file) == generation.count;
    if (fclose(file) || !ok) return -1;
    return rename(PLAN ".new", PLAN);
}

static int plan_exports(bucket_runtime *rts, size_t count) {
    if (mkdir(PEERS, 0700) || !count ||
        getrandom(&generation.nonce, sizeof(generation.nonce), 0) != sizeof(generation.nonce))
        return -1;
    strcpy(generation.uid, getenv("POD_UID"));
    strcpy(generation.device, G_export_mount.device);
    strcpy(generation.root, G_export_mount.root);
    strcpy(generation.disk, G_data_mount.root);
    strcpy(generation.disk_device, G_data_mount.device);
    generation.shared = G_export_mount.shared;
    generation.count = count;
    exports = calloc(count, sizeof(*exports));
    if (!exports || !same_generation()) return -1;
    for (size_t i = 0; i < count; i++) {
        const config_t *c = &rts[i].ctx.cfg;
        export_item *e = &exports[i];
        strcpy(e->bucket, c->bucket);
        if (!*c->workdir) continue;
        strcpy(e->relative, c->workdir + strlen(c->mount) + 1);
        struct stat st;
        if (fstatat(rts[i].cache_fd, e->relative, &st, AT_SYMLINK_NOFOLLOW) ||
            !S_ISDIR(st.st_mode)) return -1;
        e->inode = st.st_ino;
    }
    return save_plan();
}

static void fuse_source(char name[64], size_t index) {
    snprintf(name, 64, "bucketfs-%016" PRIx64 "-%zu", generation.nonce, index);
}

static int project_peer(const bucket_runtime *rt) {
    char slot[PATH_MAX];
    snprintf(slot, sizeof(slot), PEERS "/%s", rt->ctx.cfg.bucket);
    /* A shared peer of the covered FUSE directory receives the SAME bind
     * event at its root. A second independent bind of the data cannot do this. */
    if (mkdir(slot, 0700) || mount(rt->bind_path, slot, NULL, MS_BIND, NULL)) return -1;
    mount_record fuse, peer;
    return read_mount_info(rt->mount_path, NULL, false, &fuse) == 1 &&
           read_mount_info(slot, NULL, false, &peer) == 1 &&
           fuse.id == rt->fuse_id && fuse.shared && peer.shared == fuse.shared &&
           peer.parent == G_export_mount.id && !strcmp(peer.device, fuse.device) &&
           !strcmp(peer.root, rt->bind_path + strlen(rt->mount_path)) ? 0 : -1;
}

static int mount_bucket_fuse(bucket_runtime *rt, int ready_fd, int failed_fd, size_t index) {
    const char *path = rt->mount_path;
    char shared_options[192], source[64];
    const char *options = "-oro,fsname=bucketfs,subtype=bucketfs";
    if (G_shared_namespace) {
        fuse_source(source, index);
        snprintf(shared_options, sizeof(shared_options),
                 "-oro,nosuid,nodev,noexec,allow_other,default_permissions,fsname=%s,subtype=bucketfs", source);
        options = shared_options;
    }
    struct fuse_args args = FUSE_ARGS_INIT(0, NULL);
    if (fuse_opt_add_arg(&args, G_progname) == 0 &&
        fuse_opt_add_arg(&args, options) == 0)
        rt->fuse = fuse_new(&args, &ops, sizeof(ops), &rt->ctx);
    fuse_opt_free_args(&args);
    if (!rt->fuse || fuse_mount(rt->fuse, path) != 0) return -1;
    rt->fuse_mounted = true;
    if (mount_info(path, &rt->fuse_id, false) != 1) return -1;
    int fd = fuse_session_fd(fuse_get_session(rt->fuse));
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0 ||
        pthread_create(&rt->thread, NULL, fuse_thread_main, rt) != 0) return -1;
    rt->thread_started = true;
    struct pollfd fds[] = {
        { .fd = ready_fd, .events = POLLIN },
        { .fd = failed_fd, .events = POLLIN },
        { .fd = G_signal_fd, .events = POLLIN },
    };
    int polled;
    do {
        polled = poll(fds, 3, -1);
    } while (polled < 0 && errno == EINTR);
    char ready;
    if (polled <= 0 || fds[1].revents || fds[2].revents ||
        !(fds[0].revents & POLLIN) || read(ready_fd, &ready, sizeof(ready)) != sizeof(ready))
        return -1;
    log_info("phase: FUSE initialized: %s", path);
    return 0;
}

static int mount_bucket_workdir(bucket_runtime *rt) {
    const config_t *c = &rt->ctx.cfg;
    if (!*c->workdir) return 0;
    if (G_shared_namespace && !sidecar_disk_is_private()) return -1;
    char local[PATH_MAX];
    G_active_ctx = &rt->ctx;
    int rc = local_path(c->workdir + strlen(c->mount), local);
    G_active_ctx = NULL;
    if (rc != 0 || mount_info(rt->bind_path, NULL, true) != 0 ||
        (G_shared_namespace && project_peer(rt) != 0) ||
        mount(local, rt->bind_path, NULL, MS_BIND, NULL) != 0) return -1;
    rt->bind_mounted = true;
    if (mount_info(rt->bind_path, &rt->bind_id, false) != 1) return -1;
    log_info("phase: native workdir bound: %s", rt->bind_path);
    return 0;
}

static bool owns_mount(const char *path, unsigned long expected) {
    unsigned long id = 0;
    return mount_info(path, &id, false) == 1 && id == expected;
}

/* Local IDs remain binding even before readiness. A replacement driver
 * has no local IDs and validates the persisted generation graph instead. */
static bool original_mounts(const bucket_runtime *rts, size_t count, bool complete) {
    if (!rts) return !complete;
    for (size_t i = 0; i < count; i++) {
        const bucket_runtime *rt = &rts[i];
        if ((complete || rt->fuse_mounted) && !owns_mount(rt->mount_path, rt->fuse_id))
            return false;
        if ((rt->bind_mounted || (complete && *rt->ctx.cfg.workdir)) &&
            !owns_mount(rt->bind_path, rt->bind_id)) return false;
    }
    return true;
}

/* A lazily detached writable mount can still have users. Keep its backing
 * directory out of the next run's scratch path before detaching it. */
static int retire_busy_cache(const bucket_runtime *rt) {
    char retired[PATH_MAX];
    int n = snprintf(retired, sizeof(retired), "%s.detached-XXXXXX", rt->ctx.path.root);
    if (n < 0 || (size_t)n >= sizeof(retired) || !mkdtemp(retired)) return -1;
    if (rename(rt->ctx.path.root, retired) != 0) {
        rmdir(retired);
        return -1;
    }
    log_warn("busy workdir scratch retired at %s", retired);
    return 0;
}

static int describe_mount(FILE *out, const char *kind, const char *path, const mount_record *m) {
    if (!m->shared || m->master || m->propagates) return -1;
    if (out && fprintf(out, "%s %s %s %s %lu\n", kind, path, m->device, m->root, m->shared) < 0)
        return -1;
    return 0;
}

/* Reconcile a crash at any syscall boundary. Only the root-only slot may
 * have two layers. Never resolve a workdir pathname through a dead FUSE. */
static int inspect_export(FILE *out, bool discover, bool complete) {
    struct stat dir;
    if (!same_generation() || lstat(PEERS, &dir) || !S_ISDIR(dir.st_mode) ||
        dir.st_uid || (dir.st_mode & 0777) != 0700 ||
        describe_mount(out, "root", SIDECAR_EXPORT, &G_export_mount)) return -1;
    int expected = 1;
    for (size_t i = 0; i < generation.count; i++) {
        export_item *e = &exports[i];
        mount_record fuse, bind, pair[2];
        char path[PATH_MAX], slot[PATH_MAX], native[PATH_MAX], source[64], root[PATH_MAX];
        snprintf(path, sizeof(path), SIDECAR_EXPORT "/%s", e->bucket);
        snprintf(slot, sizeof(slot), PEERS "/%s", e->bucket);
        fuse_source(source, i);
        int nf = read_mount_info(path, NULL, false, &fuse);
        int ns = mount_records(slot, NULL, false, pair, pair + 1);
        if (nf < 0 || nf > 1 || ns < 0 || ns > 2 || (ns && (!nf || !*e->relative))) return -1;
        enum layer layer = !nf ? ABSENT : ns == 2 ? NATIVE : ns ? PEER : BUCKET;
        if ((!discover && layer != e->layer) ||
            (complete && layer != (*e->relative ? NATIVE : BUCKET))) return -1;
        e->layer = layer;
        if (!nf) continue;
        if (fuse.parent != G_export_mount.id || !fuse.readonly || strcmp(fuse.root, "/") ||
            strcmp(fuse.type, "fuse.bucketfs") || strcmp(fuse.source, source) ||
            (e->fuse_group && fuse.shared != e->fuse_group) ||
            describe_mount(out, "fuse", path, &fuse)) return -1;
        e->fuse_group = fuse.shared;
        expected++;
        if (!ns) continue;
        int p = ns == 2 && pair[1].parent == G_export_mount.id;
        mount_record *peer = &pair[p], *cover = &pair[1-p];
        if (peer->parent != G_export_mount.id || peer->shared != fuse.shared ||
            !peer->readonly || strcmp(peer->type, fuse.type) || strcmp(peer->source, source) ||
            strcmp(peer->device, fuse.device) || peer->root[0] != '/' ||
            strcmp(peer->root + 1, e->relative) || describe_mount(out, "peer", slot, peer))
            return -1;
        expected++;
        if (ns == 1) continue;
        int n = snprintf(root, sizeof(root), "%s/cache/.%s/%s", G_data_mount.root,
                         e->bucket, e->relative);
        struct stat st;
        if (n < 0 || (size_t)n >= sizeof(root) ||
            append_path(path, e->relative, native, sizeof(native)) ||
            read_mount_info(native, NULL, false, &bind) != 1 ||
            bind.parent != fuse.id || cover->parent != peer->id ||
            bind.shared == fuse.shared || bind.shared == G_export_mount.shared ||
            (e->native_group && bind.shared != e->native_group) ||
            bind.shared != cover->shared || bind.readonly || cover->readonly ||
            strcmp(bind.type, G_data_mount.type) || strcmp(cover->type, bind.type) ||
            strcmp(bind.device, G_data_mount.device) || strcmp(cover->device, bind.device) ||
            strcmp(bind.root, root) || strcmp(cover->root, root) ||
            describe_mount(out, "native", native, &bind) || describe_mount(out, "cover", slot, cover) ||
            lstat(slot, &st) || !S_ISDIR(st.st_mode) || st.st_ino != e->inode) return -1;
        e->native_group = bind.shared;
        expected += 2;
    }
    return mount_info(SIDECAR_EXPORT, NULL, true) == expected ? 0 : -1;
}

static int sidecar_notice(const char *name, const char *challenge) {
    char temporary[] = SIDECAR_GATE "/.notice-XXXXXX";
    char target[128];
    snprintf(target, sizeof(target), "%s/%s", SIDECAR_GATE, name);
    int fd = mkstemp(temporary);
    if (fd < 0) return -1;
    FILE *out = fdopen(fd, "w");
    if (!out) { close(fd); unlink(temporary); return -1; }
    int rc = fchmod(fd, 0644);
    if (fprintf(out, "%s%s%s\n", generation.uid, challenge ? " " : "", challenge ? challenge : "") < 0)
        rc = -1;
    if (!rc && (challenge || !strcmp(name, "mounts"))) rc = inspect_export(out, false, !challenge);
    if (fclose(out) != 0) rc = -1;
    if (rc == 0) rc = rename(temporary, target);
    if (rc != 0) unlink(temporary);
    return rc;
}

static bool generation_matches(const char *path, uid_t owner) {
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return false;
    char value[38];
    struct stat st;
    bool matches = fstat(fd, &st) == 0 && S_ISREG(st.st_mode) &&
        st.st_uid == owner && st.st_size == 37 &&
        read(fd, value, sizeof(value)) == 37 &&
        !memcmp(value, getenv("POD_UID"), 36) && value[36] == '\n';
    close(fd);
    return matches;
}

static int await_observer(const char *path, int worker_fd) {
    struct pollfd fds[] = {
        { .fd = worker_fd, .events = POLLIN },
        { .fd = G_signal_fd, .events = POLLIN },
    };
    for (int i = 0; i < 200; i++) {
        if (termination_requested() || poll(fds, 2, 0) != 0) break;
        if (generation_matches(path, SIDECAR_OBSERVER)) return 0;
        if (poll(fds, 2, 100) != 0) break;
    }
    log_warn("observer did not verify mount propagation: %s", path);
    return -1;
}

static int lock_sidecar_workdir(bool require_seal) {
    const char *gate = SIDECAR_GATE "/writers";
    struct stat st;
    int fd = open(gate, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return -1;
    if (fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_uid || (st.st_mode & 0022) ||
        flock(fd, LOCK_EX | LOCK_NB) != 0 ||
        (require_seal && (!generation_matches(SIDECAR_GATE "/sealed", 0) ||
                          !generation_matches(SIDECAR_GATE "/ack/completed", SIDECAR_OBSERVER)))) {
        close(fd);
        return -1;
    }
    return fd;
}

/* The unprivileged observer checks its own slave view. Require a fresh
 * response even when the driver restarts halfway through a previous drain. */
static int confirm_view(void) {
    uint64_t token;
    char challenge[18];
    if (getrandom(&token, sizeof(token), 0) != sizeof(token)) return -1;
    snprintf(challenge, sizeof(challenge), "%016" PRIx64, token);
    if (sidecar_notice("check", challenge)) return -1;
    strcat(challenge, "\n");
    for (int i = 0; i < 60; i++) {
        char value[18];
        struct stat st;
        int fd = open(SIDECAR_GATE "/ack/checked", O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
        if (fd >= 0) {
            bool match = !fstat(fd, &st) && st.st_uid == SIDECAR_OBSERVER &&
                S_ISREG(st.st_mode) && read(fd, value, sizeof(value)) == 17 &&
                !memcmp(value, challenge, 17);
            close(fd);
            if (match) return inspect_export(NULL, false, false);
        }
        poll(NULL, 0, 100);
    }
    return -1;
}

static int remove_layer(export_item *e, enum layer layer, bool retry) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/%s", layer == BUCKET ? SIDECAR_EXPORT : PEERS, e->bucket);
    for (int i = 0; ; i++) {
        if (inspect_export(NULL, false, false)) return -1;
        if (!umount2(path, UMOUNT_NOFOLLOW)) break;
        if (!retry || errno != EBUSY || i >= 20) {
            log_warn("strict unmount refused for %s: %s", path, strerror(errno));
            return -1;
        }
        poll(NULL, 0, 100);
    }
    e->layer = layer - 1;
    if (inspect_export(NULL, false, false)) return -1;
    log_info("phase: %s unmounted: %s", layer == NATIVE ? "native workdir" :
             layer == PEER ? "protected FUSE peer" : "FUSE", e->bucket);
    return 0;
}

static void stop_fuse_workers(bucket_runtime *rts, size_t count, int stop_write) {
    atomic_store(&G_stop_workers, true);
    close(stop_write);
    for (size_t i = count; i-- > 0;) {
        if (!rts[i].thread_started) continue;
        int err = pthread_join(rts[i].thread, NULL);
        if (err) {
            /* Session and context may still be in use. Close the control
             * connection by exiting. Only independent cleanup may follow. */
            log_warn("cannot join FUSE worker: %s", strerror(err));
            _exit(1);
        }
    }
}

/* A replacement driver has neither FUSE sessions nor S3 context. */
static int drain_export(bucket_runtime *rts, size_t count, int stop_write,
                        bool fenced, bool complete, int (*verify)(void)) {
    int rc = -1;
    if (fenced && exports && generation.count == count &&
        original_mounts(rts, count, complete) &&
        !inspect_export(NULL, true, complete) && !verify()) {
        rc = 0;
        for (size_t i = count; i-- > 0;) {
            export_item *e = &exports[i];
            if (e->layer == NATIVE && remove_layer(e, NATIVE, !rts)) { rc = -1; break; }
        }
        if (!rc) rc = verify();
    }
    if (rts) stop_fuse_workers(rts, count, stop_write);
    for (size_t i = count; i-- > 0;) {
        if (rts && rts[i].fuse) fuse_destroy(rts[i].fuse);
        if (rc) continue;
        export_item *e = &exports[i];
        if (e->layer == PEER) rc = remove_layer(e, PEER, !rts);
        if (!rc && e->layer == BUCKET) rc = remove_layer(e, BUCKET, !rts);
    }
    if (rc || mount_info(SIDECAR_EXPORT, NULL, true) != 1 || verify()) return -1;
    log_info("phase: observer verified empty propagated export");
    return 0;
}

#ifdef BUCKETFS_ENABLE_SIDECAR
static int load_plan(void) {
    int fd = open(PLAN, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return -1;
    struct stat st;
    FILE *in = fdopen(fd, "r");
    if (!in) { close(fd); return -1; }
    int rc = -1;
    if (fstat(fd, &st) || st.st_uid || !S_ISREG(st.st_mode) || (st.st_mode & 0077) ||
        fread(&generation, sizeof(generation), 1, in) != 1 || !same_generation() ||
        !generation.count || generation.count > (SIZE_MAX - sizeof(generation)) / sizeof(*exports) ||
        (size_t)st.st_size != sizeof(generation) + generation.count * sizeof(*exports)) goto done;
    exports = calloc(generation.count, sizeof(*exports));
    if (!exports || fread(exports, sizeof(*exports), generation.count, in) != generation.count) goto done;
    for (size_t i = 0; i < generation.count; i++) {
        const export_item *e = &exports[i];
        const char *safe = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-";
        if (e->bucket[sizeof(e->bucket)-1] || e->relative[sizeof(e->relative)-1] ||
            !valid_relative_path(e->bucket, false) || strspn(e->bucket, safe) != strlen(e->bucket) ||
            (*e->relative && (!valid_relative_path(e->relative, false) ||
                              strpbrk(e->relative, " \t\n\\\r")))) goto done;
        for (size_t j = 0; j < i; j++) if (!strcmp(e->bucket, exports[j].bucket)) goto done;
    }
    rc = 0;
done:
    fclose(in);
    return rc;
}

static int cleanup_only(void) {
    if (geteuid() || lock_generation() < 0 ||
        (unlink(SIDECAR_GATE "/ready") && errno != ENOENT) ||
        verify_pod_volumes(true) || load_plan()) return 1;
    for (int i = 0; i < 80; i++) {
        /* Hold both exclusive locks until this short-lived helper exits. */
        if (lock_sidecar_workdir(false) >= 0)
            return drain_export(NULL, generation.count, -1, true, false, confirm_view) != 0;
        poll(NULL, 0, 100);
    }
    log_warn("writer gate busy; leaving export intact");
    return 1;
}
#endif

static int quiesce(bucket_runtime *rts, size_t count, int stop_write) {
    int rc = 0;
    bool writable = false;
    for (size_t i = 0; i < count; i++)
        if (*rts[i].ctx.cfg.workdir) writable = true;
    for (size_t i = count; i-- > 0;) {
        bucket_runtime *rt = &rts[i];
        if (!rt->bind_mounted) continue;
        const char *path = rt->bind_path;
        if (!owns_mount(path, rt->bind_id) || mount_info(path, NULL, true) != 1) {
            log_warn("cannot verify owned bind mount at %s", path);
            rc = -1;
            continue;
        }
        if (umount2(path, 0) != 0) {
            int err = errno;
            log_warn("cannot quiesce %s: %s", path, strerror(err));
            rc = -1;
            if (err != EBUSY || !owns_mount(path, rt->bind_id) ||
                mount_info(path, NULL, true) != 1 || retire_busy_cache(rt) != 0 ||
                umount2(path, MNT_DETACH) != 0) continue;
        }
        if (mount_info(path, NULL, true) != 0) {
            log_warn("mounts remain under workdir %s", path);
            rc = -1;
            continue;
        }
        rt->bind_mounted = false;
        log_info("phase: native workdir unmounted: %s", path);
    }
    stop_fuse_workers(rts, count, stop_write);
    for (size_t i = count; i-- > 0;) {
        bucket_runtime *rt = &rts[i];
        if (!rt->fuse) continue;
        if (rt->fuse_mounted) {
            const char *path = rt->mount_path;
            if (rt->bind_mounted || !owns_mount(path, rt->fuse_id) ||
                mount_info(path, NULL, true) != 1) {
                log_warn("cannot release owned FUSE mount at %s", path);
                rc = -1;
            } else {
                /* A publishing runtime already needs mount privileges. Close
                 * the session first, then require a real, non-lazy unmount
                 * result even for its read-only buckets. Preserve fusermount
                 * support for entirely read-only, unprivileged runtimes. */
                if (writable) {
                    fuse_destroy(rt->fuse);
                    rt->fuse = NULL;
                    if (umount2(path, UMOUNT_NOFOLLOW)) {
                        log_warn("strict FUSE unmount failed at %s: %s", path, strerror(errno));
                        rc = -1;
                    }
                } else {
                    fuse_unmount(rt->fuse);
                }
                if (mount_info(path, NULL, true) != 0) {
                    log_warn("mounts remain under bucket %s", path);
                    rc = -1;
                }
            }
        }
        if (rt->fuse) fuse_destroy(rt->fuse);
    }
    return rc;
}

/* One shared depth-first cursor. Keep only the ancestor chain, a marker
 * descriptor and at most one regular data descriptor per worker. */
typedef struct scan_dir {
    DIR *stream;
    size_t prefix_len;
    struct scan_dir *parent;
} scan_dir;

/* The exact marker path bypasses incremental comparison and uploads last. */
typedef struct {
    const char *workdir;
    const char *marker;
    int marker_fd;
    pthread_mutex_t lock;
    scan_dir *dir;
    char prefix[PATH_MAX];
} commit_state;

static int upload_file(int fd, const char *path) {
    if (transfer_cancelled()) return -EINTR;
    log_info("upload %s", path);
    int rc = s3_upload(path, fd);
    if (rc != 0) log_warn("upload failed: %s (%d)", path, rc);
    return rc;
}

static int hash_open_file(int fd, const struct stat *before, unsigned char sha256[SHA256_DIGEST_LENGTH]) {
    EVP_MD_CTX *digest = EVP_MD_CTX_new();
    if (!digest) return -ENOMEM;
    int rc = EVP_DigestInit_ex(digest, EVP_sha256(), NULL) == 1 ? 0 : -EIO;
    unsigned char buf[64 * 1024];
    for (off_t offset = 0; rc == 0 && offset < before->st_size;) {
        if (transfer_cancelled()) {
            rc = -EINTR;
            break;
        }
        off_t remaining = before->st_size - offset;
        size_t want = remaining < (off_t)sizeof(buf) ? (size_t)remaining : sizeof(buf);
        ssize_t n = pread(fd, buf, want, offset);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0 || EVP_DigestUpdate(digest, buf, (size_t)n) != 1) rc = -EIO;
        else offset += n;
    }
    if (rc == 0 && !finish_sha256(digest, sha256)) rc = -EIO;
    EVP_MD_CTX_free(digest);
    return rc;
}

static int sync_file(int fd, const struct stat *st, const char *workdir,
                     const char *relative, bool *skipped) {
    char path[PATH_MAX], key[PATH_MAX];
    int rc = append_path(workdir, relative, path, sizeof(path));
    if (rc != 0) return rc;
    rc = s3_key_from_path(path, key, sizeof(key));
    if (rc != 0) return rc;

    bucket_ctx *ctx = current_ctx();
    baseline_entry needle = { .key = key };
    const baseline_entry *entry = ctx->baseline_len ?
        bsearch(&needle, ctx->baseline, ctx->baseline_len, sizeof(*entry), compare_baseline_keys) : NULL;
    if (entry && entry->content.size == st->st_size) {
        unsigned char sha256[SHA256_DIGEST_LENGTH];
        rc = hash_open_file(fd, st, sha256);
        if (rc != 0) {
            log_warn("cannot compare local contents: %s (%d)", path, rc);
            return rc;
        }
        if (!memcmp(entry->content.sha256, sha256, sizeof(sha256))) {
            *skipped = true;
            return 0;
        }
    }
    return upload_file(fd, path);
}

/* Takes ownership of fd even on failure. */
static int push_dir(commit_state *state, int fd, size_t len) {
    if (fd < 0) return -EIO;
    scan_dir *dir = malloc(sizeof(*dir));
    if (!dir || !(dir->stream = fdopendir(fd))) {
        free(dir);
        close(fd);
        return -EIO;
    }
    dir->parent = state->dir;
    dir->prefix_len = len;
    state->dir = dir;
    return 0;
}

static int pop_dir(commit_state *state) {
    scan_dir *dir = state->dir;
    state->dir = dir->parent;
    int rc = closedir(dir->stream);
    free(dir);
    return rc;
}

/* Under the cursor lock, claim each path exactly once. Never trust d_type
 * or follow a link or a mount into a different tree. */
static int claim_upload(commit_state *state, char child[PATH_MAX], struct stat *opened, int *file) {
    while (state->dir) {
        if (transfer_cancelled()) return -EINTR;
        scan_dir *dir = state->dir;
        errno = 0;
        struct dirent *entry = readdir(dir->stream);
        if (!entry) {
            if (errno || pop_dir(state) != 0) return -EIO;
            continue;
        }
        if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, "..")) continue;
        state->prefix[dir->prefix_len] = 0;
        int len = snprintf(child, PATH_MAX, "%s%s%s", state->prefix,
                           dir->prefix_len ? "/" : "", entry->d_name);
        if (len < 0 || len >= PATH_MAX) return -ENAMETOOLONG;
        int fd = dirfd(dir->stream);
        struct stat st;
        if (fstatat(fd, entry->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0) return -EIO;
        if (!S_ISDIR(st.st_mode) && (!S_ISREG(st.st_mode) || st.st_nlink != 1)) continue;
        int item = open_scratch(fd, entry->d_name, O_RDONLY | O_NONBLOCK |
                                (S_ISDIR(st.st_mode) ? O_DIRECTORY : 0));
        if (item < 0) return -EIO;
        if (fstat(item, opened) != 0 || opened->st_dev != st.st_dev ||
            opened->st_ino != st.st_ino || opened->st_mode != st.st_mode ||
            opened->st_nlink != st.st_nlink) {
            close(item);
            return -EIO;
        }
        if (S_ISDIR(st.st_mode)) {
            if (push_dir(state, item, len) != 0) return -EIO;
            memcpy(state->prefix, child, len + 1);
        } else if (!strcmp(child, state->marker)) {
            if (state->marker_fd >= 0) {
                close(item);
                return -EIO;
            }
            state->marker_fd = item;
        } else {
            *file = item;
            return 1;
        }
    }
    return 0;
}

static int upload_next(void *arg) {
    commit_state *state = arg;
    char child[PATH_MAX];
    struct stat before, after;
    int fd = -1;
    pthread_mutex_lock(&state->lock);
    int rc = claim_upload(state, child, &before, &fd);
    if (rc < 0) atomic_store(G_transfer_stop, true);
    pthread_mutex_unlock(&state->lock);
    if (rc <= 0) return rc;

    /* Baselines are immutable. Hash and stream outside the cursor lock. */
    bool skipped = false;
    rc = sync_file(fd, &before, state->workdir, child, &skipped);
    if (rc == 0 && (fstat(fd, &after) != 0 || after.st_nlink != 1 ||
                    before.st_size != after.st_size ||
                    before.st_mtim.tv_sec != after.st_mtim.tv_sec ||
                    before.st_mtim.tv_nsec != after.st_mtim.tv_nsec ||
                    before.st_ctim.tv_sec != after.st_ctim.tv_sec ||
                    before.st_ctim.tv_nsec != after.st_ctim.tv_nsec)) rc = -EIO;
    close(fd);
    if (rc != 0) return -EIO;

    bucket_ctx *ctx = current_ctx();
    pthread_mutex_lock(&state->lock);
    if (skipped) {
        ctx->skipped_files++;
        ctx->skipped_bytes += (uint64_t)before.st_size;
    } else {
        ctx->uploaded_files++;
        ctx->uploaded_bytes += (uint64_t)before.st_size;
    }
    pthread_mutex_unlock(&state->lock);
    return 1;
}

static int commit_bucket(bucket_runtime *rt) {
    G_active_ctx = &rt->ctx;
    if (!*cfg()->workdir) return 0;
    int64_t started = monotonic_ms();
    const char *workdir = cfg()->workdir + strlen(cfg()->mount) + 1;
    int fd = open_scratch(rt->cache_fd, workdir, O_RDONLY | O_DIRECTORY);
    if (fd < 0) return -1;
    commit_state state = {
        .workdir = cfg()->workdir,
        .marker = cfg()->lastuploadfile,
        .marker_fd = -1,
        .lock = PTHREAD_MUTEX_INITIALIZER,
    };
    int rc = 0;
    bool managed_marker = G_shared_namespace && !strcmp(state.marker, ".bucketfs-committed");
    struct stat existing;
    if (managed_marker &&
        (fstatat(fd, state.marker, &existing, AT_SYMLINK_NOFOLLOW) == 0 || errno != ENOENT)) {
        log_warn("reserved sidecar marker was created by the workload");
        rc = -1;
    }
    if (rc == 0) rc = push_dir(&state, open_scratch(fd, ".", O_RDONLY | O_DIRECTORY), 0);
    if (rc == 0) rc = run_transfers(&rt->ctx, cfg()->transfer_workers, upload_next, &state);
    while (state.dir) pop_dir(&state);
    pthread_mutex_destroy(&state.lock);
    /* Only the coordinator can create or send a marker, after all joins. */
    if (rc == 0 && managed_marker && !termination_requested()) {
        const char marker[] = "bucketfs sync complete\n";
        state.marker_fd = openat(fd, state.marker, O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
        if (state.marker_fd < 0 ||
            write(state.marker_fd, marker, sizeof(marker) - 1) != (ssize_t)sizeof(marker) - 1) rc = -1;
    }
    close(fd);
    if (rc == 0 && termination_requested()) rc = -1;
    if (state.marker_fd >= 0) {
        if (rc == 0) {
            char path[PATH_MAX];
            rc = append_path(state.workdir, state.marker, path, sizeof(path));
            if (rc == 0) rc = upload_file(state.marker_fd, path);
            if (rc == 0) log_info("completion marker published for %s", cfg()->bucket);
        }
        close(state.marker_fd);
    }
    if (rc != 0) log_warn("commit failed for %s", cfg()->bucket);
    log_info("workdir sync %s: uploaded %zu files (%" PRIu64 " bytes), skipped %zu (%" PRIu64
             " bytes), %" PRId64 " ms",
             cfg()->bucket, rt->ctx.uploaded_files, rt->ctx.uploaded_bytes,
             rt->ctx.skipped_files, rt->ctx.skipped_bytes, monotonic_ms() - started);
    return rc;
}

typedef struct {
    unsigned char fingerprint[SHA256_DIGEST_LENGTH];
    uint64_t mount_namespace;
} commit_request;

typedef struct {
    char directory[64];
    char lock_name[80];
    char log_name[80];
    struct sockaddr_un address;
    int directory_fd;
    int lock_fd;
    int listener;
} control_endpoint;

static void describe_control(control_endpoint *control, const char *config_file) {
    char hash[65];
    sha256_hex(config_file, strlen(config_file), hash);
    *control = (control_endpoint){
        .directory_fd = -1, .lock_fd = -1, .listener = -1,
        .address.sun_family = AF_UNIX,
    };
    snprintf(control->directory, sizeof(control->directory), "/tmp/bucketfs-%lu",
             (unsigned long)geteuid());
    snprintf(control->lock_name, sizeof(control->lock_name), "%s.lock", hash);
    snprintf(control->log_name, sizeof(control->log_name), "%s.log", hash);
    /* uid_t is at most 32 bits on Linux. This fixed path fits in sun_path. */
    snprintf(control->address.sun_path, sizeof(control->address.sun_path),
             "/tmp/bucketfs-%lu/%s.sock", (unsigned long)geteuid(), hash);
}

static int open_control_dir(const control_endpoint *control) {
    int fd = open(control->directory, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    struct stat st;
    if (fd >= 0 && (fstat(fd, &st) != 0 || st.st_uid != geteuid() ||
                    (st.st_mode & 0777) != 0700)) {
        close(fd);
        fd = -1;
    }
    return fd;
}

static int lock_control(control_endpoint *control) {
    if (mkdir(control->directory, 0700) != 0 && errno != EEXIST) return -1;
    control->directory_fd = open_control_dir(control);
    if (control->directory_fd < 0 || flock(control->directory_fd, LOCK_EX) != 0) return -1;

    /* Serialize unlink and acquisition so a lock inode cannot split across runs. */
    int fd = openat(control->directory_fd, control->lock_name,
                    O_RDWR | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) == 0) {
        control->lock_fd = fd;
    } else if (fd >= 0) {
        close(fd);
    }
    flock(control->directory_fd, LOCK_UN);
    if (control->lock_fd < 0) return -1;
    if (unlink(control->address.sun_path) != 0 && errno != ENOENT) return -1;
    return 0;
}

static int listen_control(control_endpoint *control) {
    control->listener = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (control->listener < 0 ||
        bind(control->listener, (struct sockaddr *)&control->address, sizeof(control->address)) != 0 ||
        listen(control->listener, 4) != 0) return -1;
    return 0;
}

static void release_control(control_endpoint *control) {
    if (control->listener >= 0) close(control->listener);
    if (control->lock_fd >= 0) {
        unlink(control->address.sun_path);
        if (flock(control->directory_fd, LOCK_EX) == 0) {
            unlinkat(control->directory_fd, control->lock_name, 0);
            close(control->lock_fd);
            flock(control->directory_fd, LOCK_UN);
        } else {
            close(control->lock_fd);
        }
    }
    if (control->directory_fd >= 0) close(control->directory_fd);
}

static bool same_user(int fd) {
    struct ucred peer;
    socklen_t len = sizeof(peer);
    return getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) == 0 &&
           len == sizeof(peer) && peer.uid == geteuid();
}

static bool send_packet(int fd, const void *data, size_t size) {
    ssize_t n;
    do {
        n = send(fd, data, size, MSG_NOSIGNAL);
    } while (n < 0 && errno == EINTR);
    return n == (ssize_t)size;
}

static bool receive_packet(int fd, void *data, size_t size) {
    ssize_t n;
    do {
        n = recv(fd, data, size, MSG_TRUNC);
    } while (n < 0 && errno == EINTR);
    return n == (ssize_t)size;
}

static int await_commit(int listener, int failed, const commit_request *expected) {
    struct pollfd fds[] = {
        { .fd = G_signal_fd, .events = POLLIN },
        { .fd = failed, .events = POLLIN },
        { .fd = listener, .events = POLLIN },
    };
    for (;;) {
        fds[2].fd = listener;
        if (G_shared_namespace && utimensat(AT_FDCWD, SIDECAR_GATE "/ready", NULL, 0) != 0)
            return -1;
        int rc = poll(fds, 3, G_shared_namespace ? 1000 : -1);
        if (rc < 0 && errno == EINTR) continue;
        if (rc < 0 || fds[0].revents || fds[1].revents) return -1;
        if (rc == 0) continue;
        if (!(fds[2].revents & POLLIN)) return -1;
        int client = accept4(listener, NULL, NULL, SOCK_CLOEXEC | SOCK_NONBLOCK);
        if (client < 0) {
            if (errno == EINTR || errno == EAGAIN) continue;
            return -1;
        }
        fds[2].fd = client;
        rc = poll(fds, 3, 2000);
        if (rc < 0 || fds[0].revents || fds[1].revents) {
            close(client);
            return -1;
        }
        commit_request request;
        if (rc > 0 && (fds[2].revents & POLLIN) && same_user(client) &&
            receive_packet(client, &request, sizeof(request)) &&
            request.mount_namespace == expected->mount_namespace &&
            CRYPTO_memcmp(request.fingerprint, expected->fingerprint,
                          sizeof(request.fingerprint)) == 0) {
            return client;
        }
        unsigned char failed_status = 1;
        (void)send_packet(client, &failed_status, sizeof(failed_status));
        close(client);
    }
}

static int redirect_daemon(const control_endpoint *control) {
    int input = open("/dev/null", O_RDONLY | O_CLOEXEC);
    int log = openat(control->directory_fd, control->log_name,
                     O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC, 0600);
    int rc = -1;
    if (input >= 0 && log >= 0 && dup2(input, STDIN_FILENO) >= 0 &&
        dup2(log, STDOUT_FILENO) >= 0 && dup2(log, STDERR_FILENO) >= 0) rc = 0;
    if (input >= 0) close(input);
    if (log >= 0) close(log);
    return rc;
}

static int run_daemon(control_endpoint *control, const config_list *list,
                      const commit_request *request, const sigset_t *signals, int readiness,
                      bool attach) {
    int rc = 1, client = -1, writer_gate = -1;
    int stop[2] = {-1, -1}, failed[2] = {-1, -1}, mounted[2] = {-1, -1};
    bucket_runtime *rts = NULL;
    bool curl_ready = false, released = false, sealed = false;

    if ((!G_shared_namespace && setsid() < 0) || chdir("/") != 0 || lock_control(control) != 0 ||
        (!G_shared_namespace && redirect_daemon(control) != 0)) goto cleanup;
    signal(SIGPIPE, SIG_IGN);
    G_signal_fd = signalfd(-1, signals, SFD_CLOEXEC | SFD_NONBLOCK);
    if (G_signal_fd < 0 || pipe2(stop, O_CLOEXEC) != 0 ||
        pipe2(failed, O_CLOEXEC | O_NONBLOCK) != 0 ||
        pipe2(mounted, O_CLOEXEC | O_NONBLOCK) != 0) goto cleanup;
    if (G_shared_namespace && (lock_generation() < 0 || !access(PLAN, F_OK) ||
                               errno != ENOENT || verify_pod_volumes(false))) {
        log_warn("missing /dev/fuse or cannot verify the private Pod disk and shared export");
        goto cleanup;
    }
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) goto cleanup;
    curl_ready = true;
    rts = calloc(list->len, sizeof(*rts));
    if (!rts) goto cleanup;

    if (initialize_buckets(rts, list, stop[0], failed[1], mounted[1], attach) != 0) {
        log_warn("startup preparation failed");
        goto drain;
    }
    log_info("phase: all workdirs prepared");
    /* Before a complete ownership plan exists we have attached nothing.
     * Never reconcile an incomplete in-memory plan against external mounts. */
    if (G_shared_namespace && plan_exports(rts, list->len)) goto cleanup;
    struct pollfd worker = { .fd = failed[0], .events = POLLIN };
    /* Preparation and all FUSE handshakes precede the first writable bind. */
    for (size_t i = 0; !attach && i < list->len; i++) {
        if (termination_requested() || mount_bucket_fuse(&rts[i], mounted[0], failed[0], i) != 0) {
            log_warn("FUSE initialization failed for %s", rts[i].ctx.cfg.bucket);
            goto drain;
        }
    }
    for (size_t i = 0; !attach && i < list->len; i++) {
        if (termination_requested() || poll(&worker, 1, 0) != 0 || mount_bucket_workdir(&rts[i]) != 0) {
            log_warn("workdir mount phase failed for %s", rts[i].ctx.cfg.bucket);
            goto drain;
        }
    }

    if (termination_requested() || poll(&worker, 1, 0) != 0 || listen_control(control) != 0)
        goto drain;
    if (G_shared_namespace) {
        if (!original_mounts(rts, list->len, true) || inspect_export(NULL, true, true) ||
            save_plan() || sidecar_notice("mounts", NULL) ||
            await_observer(SIDECAR_GATE "/ack/seen", failed[0]) != 0 ||
            sidecar_notice("ready", NULL) != 0) {
            log_warn("shared mount generation failed readiness");
            goto drain;
        }
        released = true;
    } else {
        unsigned char ready = 0;
        if (!send_packet(readiness, &ready, sizeof(ready))) goto drain;
        close(readiness);
        readiness = -1;
    }
    log_info("ready: %zu bucket(s)", list->len);
    client = await_commit(control->listener, failed[0], request);

drain:
    if (G_shared_namespace) {
        unlink(SIDECAR_GATE "/ready");
        if (client >= 0) {
            writer_gate = lock_sidecar_workdir(true);
            sealed = writer_gate >= 0;
            if (!sealed) log_warn("no exclusive sealed writer gate; refusing publication");
        }
        if (writer_gate < 0) {
            /* Readiness is gone. Give the cooperative launcher time to stop. */
            for (int i = 0; i < 60 && writer_gate < 0; i++) {
                writer_gate = lock_sidecar_workdir(false);
                if (writer_gate < 0) poll(NULL, 0, 100);
            }
            if (writer_gate < 0) log_warn("writer gate busy; leaving shared mounts for Pod teardown");
        }
    }
    if (control->listener >= 0) {
        close(control->listener);
        control->listener = -1;
    }
    G_active_ctx = NULL;
    int drained = G_shared_namespace ?
        drain_export(rts, list->len, stop[1], writer_gate >= 0, released, confirm_view) :
        quiesce(rts, list->len, stop[1]);
    stop[1] = -1;
    /* Check worker failures again: one can occur as commit is being admitted. */
    struct pollfd worker_status = { .fd = failed[0], .events = POLLIN };
    if (G_shared_namespace && (!sealed || drained)) {
        log_warn("seal or propagated teardown not verified; refusing publication");
        drained = -1;
    }
    if (client >= 0 && drained == 0 && poll(&worker_status, 1, 0) == 0 &&
        !termination_requested()) {
        log_info("mount teardown complete; starting S3 publication");
        rc = 0;
        for (size_t i = 0; i < list->len; i++) {
            if (termination_requested() || commit_bucket(&rts[i]) != 0) rc = 1;
        }
    }
    G_active_ctx = NULL;
    if (client >= 0) log_info("commit %s", rc == 0 ? "succeeded" : "failed");

cleanup:
    free(exports);
    if (writer_gate >= 0) close(writer_gate);
    if (rts) {
        for (size_t i = 0; i < list->len; i++) {
            bucket_runtime *rt = &rts[i];
            if (*rt->ctx.path.staging) rmdir(rt->ctx.path.staging);
            if (rt->cache_fd >= 0) close(rt->cache_fd);
            if (rt->mount_fd >= 0) close(rt->mount_fd);
            dir_cache_free(&rt->ctx);
            for (size_t j = 0; j < rt->ctx.baseline_len; j++) free(rt->ctx.baseline[j].key);
            free(rt->ctx.baseline);
        }
        free(rts);
    }
    if (curl_ready) curl_global_cleanup();
    for (size_t i = 0; i < 2; i++) {
        if (stop[i] >= 0) close(stop[i]);
        if (failed[i] >= 0) close(failed[i]);
        if (mounted[i] >= 0) close(mounted[i]);
    }
    if (G_signal_fd >= 0) close(G_signal_fd);
    release_control(control);
    unsigned char status = rc != 0;
    if (client >= 0) {
        (void)send_packet(client, &status, sizeof(status));
        close(client);
    }
    if (readiness >= 0) {
        (void)send_packet(readiness, &status, sizeof(status));
        close(readiness);
    }
    return rc;
}

static int start_daemon(control_endpoint *control, const config_list *list,
                        const commit_request *request, bool attach) {
    sigset_t signals, previous;
    sigemptyset(&signals);
    sigaddset(&signals, SIGTERM);
    sigaddset(&signals, SIGINT);
    if (G_shared_namespace) {
        if (sigprocmask(SIG_BLOCK, &signals, NULL) != 0) return 1;
        return run_daemon(control, list, request, &signals, -1, false);
    }
    int ready[2];
    if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, ready) != 0) return 1;
    if (sigprocmask(SIG_BLOCK, &signals, &previous) != 0) {
        close(ready[0]);
        close(ready[1]);
        return 1;
    }
    pid_t child = fork();
    if (child == 0) {
        close(ready[0]);
        _exit(run_daemon(control, list, request, &signals, ready[1], attach));
    }
    sigprocmask(SIG_SETMASK, &previous, NULL);
    close(ready[1]);
    unsigned char status;
    bool success = child > 0 && receive_packet(ready[0], &status, sizeof(status)) && status == 0;
    close(ready[0]);
    if (!success) {
        if (child > 0) while (waitpid(child, NULL, 0) < 0 && errno == EINTR) {}
        log_warn("start failed (runtime may already be active); log: %s/%s",
                 control->directory, control->log_name);
        return 1;
    }
    printf("BucketFS ready (%zu bucket%s)\n", list->len, list->len == 1 ? "" : "s");
    return 0;
}

static int request_commit(control_endpoint *control, const commit_request *request) {
    int directory = open_control_dir(control);
    int fd = directory >= 0 ? socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0) : -1;
    if (directory >= 0) close(directory);
    if (fd < 0 || connect(fd, (struct sockaddr *)&control->address, sizeof(control->address)) != 0 ||
        !same_user(fd)) {
        if (fd >= 0) close(fd);
        log_warn("no active daemon for this configuration");
        return 1;
    }
    unsigned char status;
    bool success = send_packet(fd, request, sizeof(*request)) &&
                   receive_packet(fd, &status, sizeof(status)) && status == 0;
    close(fd);
    if (!success) {
        log_warn("commit failed. Check the log: %s/%s. For an active daemon use the "
                 "original binary and unchanged configuration to commit before upgrading.",
                 control->directory, control->log_name);
        return 1;
    }
    puts("BucketFS commit succeeded");
    return 0;
}

static void print_usage(FILE *out) {
    fputs("Usage:\n  bucketfs start [-f <config>]\n  bucketfs commit [-f <config>]\n"
          "Default configuration: " DEFAULT_CONFIG_PATH "\n", out);
}

int main(int argc, char **argv) {
#ifdef BUCKETFS_ENABLE_SIDECAR
    const char *role = getenv("BUCKETFS_SHARED_NAMESPACE");
    if (role && !strcmp(role, "cleanup")) return argc == 1 ? cleanup_only() : 1;
#endif
    if (argc == 2 && !strcmp(argv[1], "--help")) {
        print_usage(stdout);
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--version")) {
        puts(VERSION_STR);
        return 0;
    }
    if ((argc != 2 && argc != 4) || (strcmp(argv[1], "start") && strcmp(argv[1], "commit")) ||
        (argc == 4 && (strcmp(argv[2], "-f") || !argv[3][0] || argv[3][0] == '-'))) {
        print_usage(stderr);
        return 1;
    }

    const char *config_path = argc == 4 ? argv[3] : DEFAULT_CONFIG_PATH;
    char config_file[PATH_MAX];
    config_list list = {0};
    struct stat ns;
    if (!realpath(config_path, config_file) || stat("/proc/self/ns/mnt", &ns) != 0 ||
        load_config_all(config_file, &list) != 0 || validate_config(&list) != 0) {
        config_list_free(&list);
        log_warn("cannot use the requested configuration");
        return 1;
    }

    commit_request request = { .mount_namespace = (uint64_t)ns.st_ino };
    /* Commit identity is deliberately local to one version and config layout. */
    unsigned char identity[sizeof(VERSION_STR) + SHA256_DIGEST_LENGTH] = VERSION_STR;
    if (!SHA256((const unsigned char *)list.items, list.len * sizeof(*list.items),
                identity + sizeof(VERSION_STR)) ||
        !SHA256(identity, sizeof(identity), request.fingerprint)) {
        config_list_free(&list);
        return 1;
    }
    control_endpoint control;
    describe_control(&control, config_file);
    G_progname = argv[0];
    umask(0077);
    bool start = !strcmp(argv[1], "start");
    bool attach = false;
#ifdef BUCKETFS_ENABLE_SIDECAR
    const char *mode = getenv("BUCKETFS_SIDECAR_ATTACH");
    attach = start && mode && !strcmp(mode, "1");
    mode = getenv("BUCKETFS_SHARED_NAMESPACE");
    G_shared_namespace = start && mode && !strcmp(mode, "1");
    if (G_shared_namespace) {
        if (attach || geteuid() != 0) goto invalid_shared_config;
        for (size_t i = 0; i < list.len; i++) {
            const config_t *c = &list.items[i].cfg;
            const char *safe = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._/-";
            if (strcmp(c->cachepath, SIDECAR_DATA "/cache") ||
                strspn(c->workdir, safe) != strlen(c->workdir)) goto invalid_shared_config;
        }
    }
    if (attach && (list.len != 1 || !*list.items[0].cfg.workdir)) {
        log_warn("sidecar attach requires exactly one writable workdir");
        config_list_free(&list);
        return 1;
    }
#endif
    int rc = start ? start_daemon(&control, &list, &request, attach)
                   : request_commit(&control, &request);
    config_list_free(&list);
    return rc;
#ifdef BUCKETFS_ENABLE_SIDECAR
invalid_shared_config:
    log_warn("shared namespace requires privileged startup, /data/cache and simple workdir paths");
    config_list_free(&list);
    return 1;
#endif
}
