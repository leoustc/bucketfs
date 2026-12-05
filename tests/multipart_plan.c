/* Exercise the production planner without large files or an S3 connection. */
#define main bucketfs_cli_main
#include "../src/bucketfs.c"
#undef main

#include <assert.h>

int main(void) {
    multipart_plan plan;
    assert(plan_multipart(S3_MULTIPART_PART_SIZE, &plan) == 0);
    assert(plan.part_size == S3_MULTIPART_PART_SIZE && plan.part_count == 1);
    assert(plan_multipart(S3_MULTIPART_PART_SIZE * S3_MAX_PARTS, &plan) == 0);
    assert(plan.part_size == S3_MULTIPART_PART_SIZE && plan.part_count == S3_MAX_PARTS);
    assert(plan_multipart(S3_MULTIPART_PART_SIZE * S3_MAX_PARTS + 1, &plan) == 0);
    assert(plan.part_size == S3_MULTIPART_PART_SIZE + 1 && plan.part_count == S3_MAX_PARTS);
    assert(plan_multipart(S3_MAX_OBJECT_SIZE, &plan) == 0);
    assert(plan.part_count <= S3_MAX_PARTS && plan.part_size <= S3_MAX_PART_SIZE);
    assert(plan.part_size * (plan.part_count - 1) < S3_MAX_OBJECT_SIZE);
    assert(plan.part_size * plan.part_count >= S3_MAX_OBJECT_SIZE);
    assert(plan_multipart(S3_MAX_OBJECT_SIZE + 1, &plan) == -EFBIG);
    assert(plan_multipart(0, &plan) == -EFBIG);
    assert(plan_multipart(-1, &plan) == -EFBIG);

    FILE *file = tmpfile();
    assert(file);
    assert(fwrite("abcdef", 1, 6, file) == 6 && fflush(file) == 0);
    range_reader bounded = { .range = { .fd = fileno(file), .offset = 2, .size = 2 } };
    char buf[8];
    assert(read_upload_range(buf, 1, sizeof(buf), &bounded) == 2);
    assert(!memcmp(buf, "cd", 2));
    assert(read_upload_range(buf, 1, sizeof(buf), &bounded) == 0);
    range_reader short_read = { .range = { .fd = fileno(file), .offset = 4, .size = 4 } };
    assert(read_upload_range(buf, 1, sizeof(buf), &short_read) == 2);
    assert(read_upload_range(buf, 1, sizeof(buf), &short_read) == CURL_READFUNC_ABORT);
    assert(short_read.failed);
    fclose(file);
    puts("Multipart planner and bounded range reader passed");
    return 0;
}
