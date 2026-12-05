# Changelog

## 0.2.3

- Added automatic multipart uploads for files at or above 64 MiB, with bounded streaming, part retries, and best-effort cleanup of known incomplete uploads.
- Made workdir commit an upload-only incremental sync. It uses in-memory size and SHA-256 fingerprints to skip unchanged files and leaves existing S3 keys in place after local deletion or rename.
- Workdir startup now downloads the configured `lastuploadfile`. Commit uploads that exact path separately and last after the required sync succeeds, even if the marker is unchanged. Workflows own marker freshness, and a failed sync can leave an older remote marker in place.
- Fixed S3 request signing for encoded keys and endpoint path prefixes, and added structured XML parsing for listings and multipart responses.
- Expanded the isolated tests to cover multipart, incremental sync, and marker ordering. Release CI runs the suite before building packages.

## 0.2.2

- Established the `bucketfs start` and `bucketfs commit` lifecycle with disposable local scratch, lazy read-only FUSE access, and native writable workdirs.
- Added readiness reporting and explicit commit after quiescence, with ordered marker publication and support for multiple S3-compatible endpoints.
