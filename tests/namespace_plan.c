/* Isolated mountinfo fixtures exercise the shared-mode guards without FUSE. */
#define main bucketfs_cli_main
#include "../src/bucketfs.c"
#undef main

#include <assert.h>

#define TEST_UID "11111111-2222-3333-4444-555555555555"
#define DISK_ROOT "/kubelet/pods/" TEST_UID "/volumes/kubernetes.io~empty-dir/disk"

static bool wrong_disk, disk_child, disk_private, native_busy, extra_export;
static bool fuse_a, fuse_b, native, peer, wrong_source, wrong_parent, stacked, lingering;
static unsigned confirmations, reject;
static export_item plan[2];
static unsigned private_calls;
static char teardown[16];
static size_t teardown_len;

FILE *__wrap_fopen64(const char *path, const char *mode) {
    (void)mode;
    assert(!strcmp(path, "/proc/self/mountinfo"));
    FILE *file = tmpfile();
    assert(file);
    fprintf(file, "20 1 259:2 %s /data rw %s- ext4 /dev/test rw\n",
            wrong_disk ? "/unrelated" : DISK_ROOT, disk_private ? "" : "shared:1755 ");
    fputs("21 1 0:66 / /bucketfs rw shared:1163 - tmpfs tmpfs rw\n", file);
    if (disk_child) fputs("25 20 0:2 / /data/extra rw - tmpfs tmpfs rw\n", file);
    if (extra_export) fputs("26 21 0:3 / /bucketfs/extra rw - tmpfs tmpfs rw\n", file);
    char a[64], b[64];
    fuse_source(a, 0);
    fuse_source(b, 1);
    if (fuse_a) fprintf(file, "22 21 0:91 / /bucketfs/a ro shared:1755 - fuse.bucketfs %s ro\n",
                        wrong_source ? "replaced" : a);
    if (fuse_b) fprintf(file, "23 21 0:92 / /bucketfs/b ro shared:1780 - fuse.bucketfs %s ro\n", b);
    if (peer) fprintf(file, "25 21 0:91 /work " PEERS "/a ro shared:1755 - fuse.bucketfs %s ro\n", a);
    if (native || lingering) fputs("24 22 259:2 " DISK_ROOT "/cache/.a/work /bucketfs/a/work rw "
                                   "shared:1801 - ext4 /dev/test rw\n", file);
    if (native) fprintf(file, "26 %d 259:2 " DISK_ROOT "/cache/.a/work " PEERS "/a rw "
                        "shared:1801 - ext4 /dev/test rw\n", wrong_parent ? 21 : 25);
    if (stacked) fputs("27 26 0:33 / " PEERS "/a rw shared:1802 - tmpfs tmpfs rw\n", file);
    rewind(file);
    return file;
}

int __wrap_lstat64(const char *path, struct stat *st) {
    if (!strcmp(path, "/dev/fuse")) {
        *st = (struct stat){ .st_mode = S_IFCHR | 0600 };
        return 0;
    }
    if (!strcmp(path, PEERS) || !strcmp(path, PEERS "/a")) {
        *st = (struct stat){ .st_mode = S_IFDIR | 0700, .st_ino = 5 };
        return 0;
    }
    assert(!strcmp(path, SIDECAR_GATE));
    *st = (struct stat){ .st_mode = S_IFDIR | 0755, .st_uid = 0 };
    return 0;
}

int __wrap_mount(const char *source, const char *target, const char *type,
                 unsigned long flags, const void *data) {
    assert(!source && !type && !data && !strcmp(target, SIDECAR_DATA) && flags == MS_PRIVATE);
    private_calls++;
    disk_private = true;
    return 0;
}

void __wrap_fuse_destroy(struct fuse *fuse) {
    assert(fuse);
    teardown[teardown_len++] = 'c';
}

int __wrap_umount2(const char *path, int flags) {
    assert(flags == UMOUNT_NOFOLLOW);
    if (!strcmp(path, PEERS "/a") && !native) {
        assert(peer && fuse_a);
        teardown[teardown_len++] = 'p';
        peer = false;
    } else if (!strcmp(path, PEERS "/a")) {
        if (native_busy) { errno = EBUSY; return -1; }
        assert(native && fuse_a && fuse_b);
        teardown[teardown_len++] = 'n';
        native = false;
    } else {
        assert(!native);
        if (!strcmp(path, "/bucketfs/b")) {
            teardown[teardown_len++] = 'b';
            fuse_b = false;
        } else {
            assert(!strcmp(path, "/bucketfs/a"));
            teardown[teardown_len++] = 'a';
            fuse_a = false;
        }
    }
    return 0;
}

static void setup_runtime(bucket_runtime rts[2]) {
    memset(rts, 0, 2 * sizeof(*rts));
    rts[0].fuse_mounted = rts[1].fuse_mounted = rts[0].bind_mounted = true;
    rts[0].fuse = rts[1].fuse = (struct fuse *)rts;
    rts[0].fuse_id = 22;
    rts[1].fuse_id = 23;
    rts[0].bind_id = 24;
    strcpy(rts[0].mount_path, "/bucketfs/a");
    strcpy(rts[1].mount_path, "/bucketfs/b");
    strcpy(rts[0].bind_path, "/bucketfs/a/work");
    strcpy(rts[0].ctx.cfg.workdir, "/a/work");
    strcpy(generation.uid, TEST_UID);
    strcpy(generation.root, "/");
    strcpy(generation.device, "0:66");
    strcpy(generation.disk, DISK_ROOT);
    strcpy(generation.disk_device, "259:2");
    generation.shared = 1163;
    generation.nonce = 42;
    generation.count = 2;
    exports = plan;
    plan[0] = (export_item){.bucket = "a", .relative = "work", .inode = 5};
    plan[1] = (export_item){.bucket = "b"};
    fuse_a = fuse_b = native = peer = true;
    confirmations = reject = 0;
    native_busy = lingering = false;
    memset(teardown, 0, sizeof(teardown));
    teardown_len = 0;
}

static int observe(void) {
    return ++confirmations == reject ? -1 : inspect_export(NULL, false, false);
}

static int fail_join;
int __wrap_pthread_join(pthread_t thread, void **result) {
    (void)thread; (void)result;
    assert(teardown_len == 1 && *teardown == 'n');
    return --fail_join == 0 ? EINVAL : 0;
}

int main(void) {
    assert(setenv("POD_UID", TEST_UID, 1) == 0);
    G_shared_namespace = true;
    wrong_disk = true;
    assert(verify_pod_volumes(false) != 0 && private_calls == 0);
    wrong_disk = false;
    disk_child = true;
    assert(verify_pod_volumes(false) != 0 && private_calls == 0);
    disk_child = false;
    extra_export = true;
    assert(verify_pod_volumes(false) != 0 && private_calls == 0);
    extra_export = false;
    assert(verify_pod_volumes(false) == 0 && private_calls == 1 && sidecar_disk_is_private());

    bucket_runtime rts[2];
    setup_runtime(rts);
    for (fail_join = 1; fail_join <= 2; fail_join++) {
        pid_t child = fork();
        assert(child >= 0);
        if (!child) {
            rts[0].thread_started = rts[1].thread_started = true;
            drain_export(rts, 2, -1, true, true, observe);
            _exit(2);
        }
        int status;
        assert(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 1);
    }
    FILE *manifest = tmpfile();
    assert(manifest && !inspect_export(manifest, true, true));
    fclose(manifest);
    bool *invalid[] = {&wrong_source, &wrong_parent, &stacked, &extra_export};
    for (size_t i = 0; i < sizeof(invalid)/sizeof(*invalid); i++) {
        *invalid[i] = true;
        assert(drain_export(NULL, 2, -1, true, false, observe) && !teardown_len);
        *invalid[i] = false;
    }
    disk_private = false;
    assert(inspect_export(NULL, true, true));
    disk_private = true;
    generation.uid[0] = '2';
    assert(inspect_export(NULL, true, true));
    generation.uid[0] = '1';
    plan[0].inode++;
    assert(inspect_export(NULL, true, true));
    plan[0].inode--;
    plan[0].native_group++;
    assert(inspect_export(NULL, true, true));
    plan[0].native_group--;
    assert(!drain_export(rts, 2, -1, true, true, observe) && !strcmp(teardown, "ncbcpa"));
    assert(confirmations == 3 && mount_info("/bucketfs", NULL, true) == 1);
    setup_runtime(rts);
    rts[0].bind_id++;
    assert(drain_export(rts, 2, -1, true, true, observe) && native && fuse_a && fuse_b);
    assert(!confirmations && !strcmp(teardown, "cc"));
    setup_runtime(rts);
    rts[0].bind_id++;
    assert(drain_export(rts, 2, -1, true, false, observe) && native && fuse_a && fuse_b);
    assert(!confirmations && !strcmp(teardown, "cc"));
    setup_runtime(rts);
    /* Mid-startup, only the first FUSE attachment has occurred. */
    native = peer = fuse_b = false;
    rts[0].bind_id = rts[1].fuse_id = 0;
    rts[0].bind_mounted = rts[1].fuse_mounted = false;
    rts[1].fuse = NULL;
    assert(!drain_export(rts, 2, -1, true, false, observe) && !strcmp(teardown, "ca"));
    setup_runtime(rts);
    native_busy = true;
    assert(drain_export(rts, 2, -1, true, true, observe) && native && fuse_a && fuse_b);
    assert(!strcmp(teardown, "cc"));
    native_busy = false;
    assert(!drain_export(NULL, 2, -1, true, false, observe) && !strcmp(teardown, "ccnbpa"));
    setup_runtime(rts);
    assert(drain_export(rts, 2, -1, false, true, observe) && native && fuse_a && fuse_b);
    assert(!strcmp(teardown, "cc"));
    setup_runtime(rts);
    reject = 2;
    assert(drain_export(NULL, 2, -1, true, false, observe) && !strcmp(teardown, "n"));
    assert(!drain_export(NULL, 2, -1, true, false, observe) && !strcmp(teardown, "nbpa"));
    setup_runtime(rts);
    lingering = true;
    assert(drain_export(NULL, 2, -1, true, false, observe) && !strcmp(teardown, "n"));
    setup_runtime(rts);
    peer = native = false;
    assert(inspect_export(NULL, true, true));
    assert(!drain_export(NULL, 2, -1, true, false, observe) && !strcmp(teardown, "ba"));
    setup_runtime(rts);
    reject = 3;
    assert(drain_export(rts, 2, -1, true, true, observe) && !fuse_a && !fuse_b);
    puts("Shared namespace guards passed (identity, foreign stack, busy, partial, reverse removal, observer)");
    return 0;
}
