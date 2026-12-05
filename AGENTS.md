# BucketFS development guide

Read [README.md](README.md) for the workflow and
[ARCHITECTURE.md](ARCHITECTURE.md) for the contract. Keep BucketFS stateless
across runs. S3 is authoritative, local scratch is disposable, FUSE is
read-only, and the writable workdir is a native bind mount.

The public lifecycle is `bucketfs start` and `bucketfs commit`. Both default
to `/etc/bucketfs/config` and accept `-f <config>`. Start waits for readiness.
The active daemon owns commit, returns its actual status, and exits.
Publish the application-created last-upload file only after quiescence and
the required preceding uploads for its workdir succeed. Signals request
teardown. Do not add persistent local recovery, write-through sync, remote
deletion or rollback, or service management without an explicit design change.

Run `make build` for packages in `build/` and `make test` for the isolated
lifecycle suite. Use the root VERSION and root-owned package files. Package
the configuration sample and keep populated configs, private credentials,
unrelated monorepo history, and private scripts out of public work.
Deployment, tagging, pushing, and public release require explicit authorization.
