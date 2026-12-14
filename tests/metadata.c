/* Call lazy FUSE callbacks against the lifecycle suite's loopback endpoint. */
#define main bucketfs_cli_main
#include "../src/bucketfs.c"
#undef main
#include <assert.h>

static bool fail_copy;
char *__real_strdup(const char *);
char *__wrap_strdup(const char *s) {
    if (fail_copy && !strcmp(s, "/fixture/")) return NULL;
    return __real_strdup(s);
}

int main(int argc, char **argv) {
    assert(argc == 3);
    bucket_ctx ctx = { .cfg = { .bucket = "fixture", .mount = "/fixture",
                                .region = "test", .s3_path_style = true } };
    G_active_ctx = &ctx;
    snprintf(ctx.cfg.endpoint, sizeof(ctx.cfg.endpoint), "%s", argv[1]);
    snprintf(ctx.path.root, sizeof(ctx.path.root), "%s", argv[2]);
    assert(!curl_global_init(CURL_GLOBAL_DEFAULT));
    dir_cache_init(&ctx);
    struct stat st;
    assert(!placeholder_one("/fixture/listed", NULL));
    assert(fs_getattr("/listed", &st, NULL) == -EIO);
    assert(!fs_getattr("/listed", &st, NULL) && st.st_size == 4);
    assert(fs_getattr("/denied", &st, NULL) == -EIO);
    assert(fs_getattr("/unknown", &st, NULL) == -EIO);
    assert(!fs_getattr("/empty", &st, NULL) && !st.st_size);
    assert(fs_getattr("/missing", &st, NULL) == -ENOENT);
    assert(fs_getattr("/unavailable", &st, NULL) == -EIO);
    assert(ensure_cached_any("/unavailable") == -EIO);
    assert(populate_placeholders("/unavailable") == -EIO);
    assert(fs_getattr("/bad", &st, NULL) == -EBADMSG);
    assert(!fs_getattr("/dir", &st, NULL) && S_ISDIR(st.st_mode));
    fail_copy = true;
    assert(populate_placeholders("/") == -ENOMEM && !ctx.synced_len);
    fail_copy = false;
    assert(!populate_placeholders("/") && dir_cache_has(&ctx, "/fixture/"));
    dir_cache_free(&ctx);
    curl_global_cleanup();
    return 0;
}
