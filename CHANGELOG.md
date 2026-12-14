# Changelog

## 0.3.2

- Standalone Linux Debian release. [Drain with the original CLI before upgrading](README.md#drain-before-upgrading).
  A mismatched CLI now refuses to commit an active daemon.
- Parallelized workdir downloads and uploads across independent objects.
  Set `transfer_workers` to 1–8 per bucket, default 4. Workers reuse HTTP
  connections. Multipart parts stay sequential and markers follow all
  successful data transfers. See the [package benchmark](README.md#standalone-transfer-benchmark).
- Blocked publication after failed joins or incomplete teardown. Lazy
  metadata errors now reach callers. Repeated or stalled listing pages
  fail preparation.
- Added protected mount peers, launcher verification and distinct Job
  attempt prefixes for the experimental sidecar. Live testing is deferred.
  [BFS-001](BUGS.md) remains open. Only matching release tags can publish images.

## 0.3.1

- Added an opt-in full-namespace Kubernetes sidecar for controlled deployments.
  Applications can read multiple S3 buckets through lazy read-only FUSE and
  write to native workdirs on disk-backed `emptyDir`.
- Verified normal Job and graceful Pod publication, same-Pod app restart,
  fresh-Pod restore, and marker-last S3 publication in the live candidate run.
- Documented the confirmed abnormal-loss mount cleanup failure and the
  limits of this feature's qualification in [BUGS.md](BUGS.md). The default
  workdir-only entrypoint and standalone CLI remain available.

## 0.3.0

- Added a reusable Kubernetes BucketFS sidecar image and a RustFS deployment
  example under `sidecar/example/`. The application receives a native POSIX
  workdir on disk-backed `emptyDir`, without S3 credentials or BucketFS commands.
- Added Pod-local initialization and non-destructive same-Pod sidecar recovery.
  Standalone BucketFS retains its fresh-start behavior; no PVC is required.
- Added startup gating, verified graceful Pod deletion and writer quiescence,
  and sidecar-owned marker-last S3 publication.
- Verified native NVMe-backed ext4 workdir access, one application restart,
  one sidecar restart, data preservation, and final publication in a live
  MicroK8s/RustFS smoke test with the `0.2.3` development image.
- Added GitHub Actions build and test coverage for the Linux amd64 sidecar
  image and publication to `ghcr.io/leoustc/bucketfs` on main and version tags.

## 0.2.3

- Added automatic multipart uploads for files at or above 64 MiB, with bounded streaming, part retries, and best-effort cleanup of known incomplete uploads.
- Made workdir commit an upload-only incremental sync. It uses in-memory size and SHA-256 fingerprints to skip unchanged files and leaves existing S3 keys in place after local deletion or rename.
- Workdir startup now downloads the configured `lastuploadfile`. Commit uploads that exact path separately and last after the required sync succeeds, even if the marker is unchanged. Workflows own marker freshness, and a failed sync can leave an older remote marker in place.
- Fixed S3 request signing for encoded keys and endpoint path prefixes, and added structured XML parsing for listings and multipart responses.
- Expanded the isolated tests to cover multipart, incremental sync, and marker ordering. Release CI runs the suite before building packages.

## 0.2.2

- Established the `bucketfs start` and `bucketfs commit` lifecycle with disposable local scratch, lazy read-only FUSE access, and native writable workdirs.
- Added readiness reporting and explicit commit after quiescence, with ordered marker publication and support for multiple S3-compatible endpoints.
