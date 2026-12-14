#!/bin/sh
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT HUP INT TERM
version=$(cat "$root/VERSION")
if [ "${1:-}" = --benchmark-transfers ]; then
    make -C "$root" build OUT_DIR="$scratch"
    dpkg-deb -x "$scratch/bucketfs_$(dpkg --print-architecture).deb" "$scratch/pkg"
    binary="$scratch/pkg/usr/bin/bucketfs"
    test "$("$binary" --version)" = "$version"
    sha256sum "$binary" | cut -d" " -f1
    cc -O2 -Wall -Wextra -fPIC -shared -fvisibility=hidden -ffunction-sections \
        -Wl,--gc-sections,-z,defs "$root/tests/package_mounts.c" \
        $(pkg-config fuse3 --cflags --libs) -ldl -o "$scratch/mounts.so"
    python3 -B "$root/tests/benchmark_prefetch.py" "$binary" "$binary" "$scratch/mounts.so"
    exit
fi
make -C "$root/src" all
parts='-DS3_MULTIPART_PART_SIZE=64 -DS3_MAX_LIST_PAGES=8'
build_shim() {
    cc -O2 -Wall -Wextra -pthread -D_FILE_OFFSET_BITS=64 $parts -DBUCKETFS_ENABLE_SIDECAR "-DVERSION_STR=\"$1\"" \
        $(pkg-config fuse3 expat --cflags) "$root/src/bucketfs.c" "$root/tests/mount_shim.c" \
        -Wl,--wrap=mkdir,--wrap=open64,--wrap=fopen64,--wrap=fuse_mount,--wrap=fuse_unmount \
        -Wl,--wrap=fuse_session_fd,--wrap=mount,--wrap=umount2,--wrap=pthread_create,--wrap=pthread_join \
        -Wl,--wrap=realpath,--wrap=__realpath_chk \
        -Wl,--wrap=fuse_session_receive_buf,--wrap=fuse_session_process_buf \
        $(pkg-config fuse3 expat --libs) -lcurl -lssl -lcrypto -o "$2"
}
build_shim "$version" "$scratch/bucketfs-mount-shim"
build_shim previous "$scratch/previous-shim"
if [ "$#" -eq 0 ]; then
    cc -O2 -Wall -Wextra -pthread -D_FILE_OFFSET_BITS=64 \
        $(pkg-config fuse3 expat --cflags) "$root/tests/multipart_plan.c" \
        $(pkg-config fuse3 expat --libs) -lcurl -lssl -lcrypto -o "$scratch/multipart-plan"
    "$scratch/multipart-plan"
    cc -O2 -Wall -Wextra -pthread -D_FILE_OFFSET_BITS=64 \
        $(pkg-config fuse3 expat --cflags) "$root/tests/namespace_plan.c" \
        -Wl,--wrap=fopen64,--wrap=lstat64,--wrap=mount,--wrap=umount2,--wrap=fuse_destroy,--wrap=pthread_join \
        $(pkg-config fuse3 expat --libs) -lcurl -lssl -lcrypto -o "$scratch/namespace-plan"
    "$scratch/namespace-plan"
fi
cc -O2 -Wall -Wextra -pthread -D_FILE_OFFSET_BITS=64 \
    $(pkg-config fuse3 expat --cflags) "$root/tests/metadata.c" -Wl,--wrap=strdup \
    $(pkg-config fuse3 expat --libs) -lcurl -lssl -lcrypto -o "$scratch/metadata"
python3 -B "$root/tests/lifecycle.py" "$root/src/bucketfs" "$scratch/bucketfs-mount-shim" "$@"
