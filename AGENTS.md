# BucketFS development guide

Read [README.md](README.md) for the user-facing workflow and
[ARCHITECTURE.md](ARCHITECTURE.md) for the intended contract. The architecture
is stateless across runs: S3 is authoritative, cache/workdir are disposable,
FUSE is read-only outside the native writable bind mount, and graceful
shutdown commits eligible outputs. Publish the configured last-upload file
only after all required preceding uploads and quiescence succeed. Do not
introduce persistent local recovery journals, write-through synchronization,
or remote deletion/rollback without an explicit design change.

Build with `make build`; packages are produced in `build/`. Build and
release workflows must use the root VERSION and root-owned package files.
Do not expose populated configs, private credentials, unrelated monorepo
history or private scripts. No deployment, tag, push or public release
without explicit authorization.
