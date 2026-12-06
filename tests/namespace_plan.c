/* Isolated mountinfo fixtures exercise the shared-mode guards without FUSE. */
#define main bucketfs_cli_main
#include "../src/bucketfs.c"
#undef main

#include <assert.h>

#define TEST_UID "11111111-2222-3333-4444-555555555555"
#define DISK_ROOT "/kubelet/pods/" TEST_UID "/volumes/kubernetes.io~empty-dir/disk"

static bool wrong_disk, disk_child, disk_private, native_busy, extra_export;
static bool fuse_a, fuse_b, native;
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
    if (fuse_a) fputs("22 21 0:91 / /bucketfs/a ro shared:1755 - fuse.bucketfs bucketfs ro\n", file);
    if (fuse_b) fputs("23 21 0:92 / /bucketfs/b ro shared:1780 - fuse.bucketfs bucketfs ro\n", file);
    if (native) fprintf(file, "24 22 259:2 " DISK_ROOT "/cache/.a/work /bucketfs/a/work rw "
                        "shared:1801 - ext4 /dev/test rw\n");
    rewind(file);
    return file;
}

int __wrap_lstat64(const char *path, struct stat *st) {
    if (!strcmp(path, "/dev/fuse")) {
        *st = (struct stat){ .st_mode = S_IFCHR | 0600 };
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
    if (!strcmp(path, "/bucketfs/a/work")) {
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
    strcpy(rts[0].ctx.cfg.bucket, "a");
    strcpy(rts[0].ctx.cfg.mount, "/a");
    strcpy(rts[0].ctx.cfg.workdir, "/a/work");
    fuse_a = fuse_b = native = true;
    memset(teardown, 0, sizeof(teardown));
    teardown_len = 0;
}

int main(void) {
    assert(setenv("POD_UID", TEST_UID, 1) == 0);
    G_shared_namespace = true;
    wrong_disk = true;
    assert(make_sidecar_disk_private() != 0 && private_calls == 0);
    wrong_disk = false;
    disk_child = true;
    assert(make_sidecar_disk_private() != 0 && private_calls == 0);
    disk_child = false;
    extra_export = true;
    assert(make_sidecar_disk_private() != 0 && private_calls == 0);
    extra_export = false;
    assert(make_sidecar_disk_private() == 0 && private_calls == 1 && sidecar_disk_is_private());

    bucket_runtime rts[2];
    setup_runtime(rts);
    FILE *manifest = tmpfile();
    assert(manifest && describe_export(manifest, rts, 2) == 0);
    disk_private = false;
    assert(describe_export(manifest, rts, 2) != 0);
    disk_private = true;
    extra_export = true;
    assert(describe_export(manifest, rts, 2) != 0);
    extra_export = false;
    fclose(manifest);

    assert(quiesce(rts, 2, -1, true) == 0 && !strcmp(teardown, "ncbca"));
    assert(mount_info("/bucketfs", NULL, true) == 1);
    setup_runtime(rts);
    native_busy = true;
    assert(quiesce(rts, 2, -1, true) != 0 && native && fuse_a && fuse_b);
    assert(!strcmp(teardown, "cc"));
    setup_runtime(rts);
    assert(quiesce(rts, 2, -1, false) != 0 && native && fuse_a && fuse_b);
    assert(!strcmp(teardown, "cc"));
    puts("Shared namespace mount guards passed (ownership, private disk, foreign mounts, reverse strict teardown, busy and unfenced failures)");
    return 0;
}
