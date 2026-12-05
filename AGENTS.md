# BucketFS development guide

Read [README.md](README.md) for the workflow and
[ARCHITECTURE.md](ARCHITECTURE.md) for the contract. Keep BucketFS stateless
across runs. S3 is authoritative, local scratch is disposable, FUSE is
read-only, and the writable workdir is a native bind mount.

The public lifecycle is `bucketfs start` and `bucketfs commit`. Both default
to `/etc/bucketfs/config` and accept `-f <config>`. Start recursively downloads
each workdir prefix, records a transient content baseline, and waits for
readiness. After quiescence, the daemon recursively uploads new or
content-changed files, returns the actual status, and exits. Assume one writer
per prefix and no external updates during a run.

Sync-down includes the configured last-upload file. Ordinary sync-up excludes
only its exact workdir-relative path. Send that file separately and last if
eligible, even when unchanged, after its preceding required sync operations
succeed. An empty setting disables special handling. The workflow owns marker
freshness and interpretation. A failed sync can leave an old remote marker.
Signals request teardown or cancel an active commit. Do not add persistent
local recovery, write-through or bidirectional sync, remote deletion or
rollback, or service management without an explicit design change.

Run `make build` for packages in `build/` and `make test` for the isolated
lifecycle suite. Use the root VERSION and root-owned package files. Package
the configuration sample and keep populated configs, private credentials,
unrelated monorepo history, and private scripts out of public work.
Deployment, tagging, pushing, and public release require explicit authorization.
