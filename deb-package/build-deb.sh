#!/usr/bin/env bash
set -euo pipefail
umask 022

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="$ROOT_DIR/src"
OUT_DIR="${OUT_DIR:-$ROOT_DIR/build}"

if [ ! -d "$SRC_DIR" ]; then
  echo "Source dir not found: $SRC_DIR" >&2
  exit 1
fi

if [ -f "$ROOT_DIR/VERSION" ]; then
  VERSION="$(cat "$ROOT_DIR/VERSION")"
else
  echo "VERSION file not found at $ROOT_DIR/VERSION" >&2
  exit 1
fi
VERSION_STR="$VERSION"

ARCH="${ARCH:-}"
if [ -z "$ARCH" ]; then
  if command -v dpkg >/dev/null 2>&1; then
    ARCH="$(dpkg --print-architecture)"
  else
    ARCH="$(uname -m)"
  fi
fi

BUILD_DIR="$(mktemp -d)"
PKG_DIR="$BUILD_DIR/pkg"

cleanup() {
  rm -rf "$BUILD_DIR"
}
trap cleanup EXIT

mkdir -p "$OUT_DIR"

make -C "$SRC_DIR" all BIN="$BUILD_DIR/bucketfs" VERSION_STR="$VERSION_STR"

mkdir -p \
  "$PKG_DIR/DEBIAN" \
  "$PKG_DIR/usr/bin" \
  "$PKG_DIR/usr/share/doc/bucketfs"

install -m 0755 "$BUILD_DIR/bucketfs" "$PKG_DIR/usr/bin/bucketfs"
install -m 0644 "$ROOT_DIR/config.sample" "$PKG_DIR/usr/share/doc/bucketfs/config.sample"
for doc in README.md ARCHITECTURE.md LICENSE; do
  install -m 0644 "$ROOT_DIR/$doc" "$PKG_DIR/usr/share/doc/bucketfs/$doc"
done
cat > "$PKG_DIR/DEBIAN/control" <<CTRL
Package: bucketfs
Version: $VERSION
Section: utils
Priority: optional
Architecture: $ARCH
Depends: fuse3, libcurl4, libssl3, libexpat1
Maintainer: Leo Li <leoustc@icloud.com>
Description: bucketfs FUSE filesystem backed by S3
 A local POSIX filesystem with an S3-backed cache.
CTRL

DPKG_DEB="${DPKG_DEB:-dpkg-deb}"
$DPKG_DEB --root-owner-group --build "$PKG_DIR" "$OUT_DIR/bucketfs_${VERSION}_${ARCH}.deb"

# latest hard copy
cp "$OUT_DIR/bucketfs_${VERSION}_${ARCH}.deb" "$OUT_DIR/bucketfs_${ARCH}.deb"

echo "Built: $OUT_DIR/bucketfs_${VERSION}_${ARCH}.deb"
