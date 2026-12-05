#!/bin/sh
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT HUP INT TERM
make -C "$root/src" all
version=$(cat "$root/VERSION")
cc -O2 -Wall -Wextra -pthread -D_FILE_OFFSET_BITS=64 "-DVERSION_STR=\"$version\"" \
    $(pkg-config fuse3 --cflags) "$root/src/bucketfs.c" "$root/tests/mount_shim.c" \
    -Wl,--wrap=mkdir,--wrap=open64,--wrap=fopen64,--wrap=fuse_mount,--wrap=fuse_unmount \
    -Wl,--wrap=fuse_session_fd,--wrap=mount,--wrap=umount2 \
    -Wl,--wrap=realpath,--wrap=__realpath_chk \
    -Wl,--wrap=fuse_session_receive_buf,--wrap=fuse_session_process_buf \
    $(pkg-config fuse3 --libs) -lcurl -lssl -lcrypto -o "$scratch/bucketfs-mount-shim"
python3 -B "$root/tests/lifecycle.py" "$root/src/bucketfs" "$scratch/bucketfs-mount-shim" "$@"
