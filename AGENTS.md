# BucketFS development guide

## Non-negotiable design philosophy and rules

Always read and apply these rules before planning, coding, reviewing, or
testing a change. They take precedence over feature expansion or convenience.
If a proposed change contradicts them, stop and raise the conflict with Leo.

**Global storage. Local performance. Disposable computing.**
**Recover when possible. Recompute when necessary.**

- S3-compatible object storage is the only durable data layer. BucketFS is a
  storage adapter, not another persistent storage infrastructure system.
- Local workdirs, downloaded caches and runtime metadata are disposable by
  design. Same-Pod container restart may preserve local data; Pod or node
  loss may destroy uncommitted state. Restore a previously published S3
  attempt or recompute. Do not promise durability before publication.
- Kubernetes uses only Pod-local emptyDir for storage: disk-backed emptyDir
  for actual workdirs and cache, and a small memory-backed emptyDir for the
  shared mount tree. No PVC, PV, CSI driver, StorageClass, hostPath storage,
  persistent recovery journal/database, distributed filesystem, or storage
  controller/operator. Projected credentials/configuration are not data
  storage.
- Preserve the global multi-bucket read-only S3 namespace through FUSE and
  lazy content downloads outside the workdir. Native writable workdirs
  bypass FUSE through bind mounts. Never trade these semantics for a
  workdir-only namespace or write-through filesystem.
- In Kubernetes only the trusted sidecar manages FUSE, /dev/fuse and mount
  propagation; the application stays unprivileged and has no S3 credentials
  or S3-specific integration. Verify the private disk emptyDir mount before
  exporting binds (the qualified MicroK8s topology requires making that
  exact owned mount private), and scope propagation to the Pod export tree.
- Keep a single writer per S3 writable prefix. Reuse the existing
  synchronization engine and standalone CLI contract. Refactoring src/ is
  allowed when necessary; preserving behavior and simplicity matters more
  than preserving individual source files.
- No continuous/background sync-up, persistent local state, remote deletes,
  distributed coherence, or transactional guarantees not implemented.
  The per-workdir completion marker is evidence of publication, not
  application success. Use fresh attempt prefixes to avoid stale markers.

## The sequential lifecycle — fundamental design trick

**Sync down -> FUSE mounts -> native binds -> compute -> native unmounts ->
FUSE teardown -> verify cleanup -> sync up -> completion marker last.**

These are strict phase barriers across the complete configured bucket set,
not merely an example workflow. No direct workdir sync-down or sync-up may
overlap the mounted compute phase. On-demand read-only FUSE downloads during
computation are intentional.

1. Claim and verify all owned runtime paths and the current attempt identity.
   In Kubernetes, establish safe Pod-scoped mount topology and private disk
   backing. Clear disposable scratch only for a genuinely fresh start before
   application exposure; never clear initialized workdirs on recovery.
2. Directly sync down every configured writable workdir, recording transient
   content baselines. Finish all preparation before starting any FUSE mount.
3. Mount every read-only FUSE bucket and wait for each actual readiness
   handshake. Only then bind native writable workdirs over their paths.
4. Verify complete mount topology and readiness (including propagation into
   the main container in Kubernetes). Release the application only after
   the entire mounted generation is ready.
5. Compute with global lazy read-only access and native local writable I/O.
   No background publication or destructive reinitialization.
6. Verify finalization and stop/quiesce all readers and writers. Fence
   new access using the writer gate where applicable. Never treat a
   sidecar restart, missing finalization evidence or a busy mount as safe.
7. Remove all owned native bind mounts first, in reverse dependency order.
   Stop/join FUSE workers and remove all owned FUSE mounts next, in reverse
   order. Verify ownership and actual removal, including propagated mounts
   in Kubernetes. Lazy detachment or unverified teardown is not success.
8. ONLY after complete successful quiescence and teardown, directly sync
   new/changed eligible files from native workdirs to S3. Upload each
   workdir's exact configured last-upload file separately and last, after
   that workdir's required transfers succeed. Preserve the existing
   standalone marker rules and report the real result.

Failure is fail-closed: failed prep/mounting prevents readiness; unsafe
quiescence or incomplete teardown prevents all publication; a required
upload failure suppresses that workdir's new marker. Roll back partially
created owned mounts in reverse dependency order; never remove foreign
mounts. A crash must not bypass these barriers. Preserve initialized native
data where possible, fence affected processes before reconstructing a mount
generation, and conservatively upload eligible files if the in-memory
baseline was lost. Dead FUSE handles cannot be assumed to survive a crash;
application restart or Pod disposal may be required.

Every relevant development task must test the phase ordering and failure
paths, not just the happy-path output. Use ordered lifecycle/mount events
and independent S3 request traces. For Kubernetes integration verify the
sidecar, consumer and approved node mount observations; prove native I/O
bypasses FUSE, read-only access stays read-only, no premature PUT occurs,
and no residual owned mounts remain. Explicitly distinguish simulated
tests from live Kubernetes evidence. Report PASS / FAIL / NOT VERIFIED.
Production claims require actual integrated acceptance evidence.

Keep one current public sidecar smoke-test report at
`sidecar/example/SMOKETEST.md`. Update it in place for the current release
candidate. Label local, synthetic live, and integrated live evidence
separately and mark unexecuted checks NOT VERIFIED. Keep superseded reports
and raw evidence under ignored `.agents/`. Publish only sanitized evidence.
Omit credentials and use placeholders for environment-specific settings.

## Release gates

Standalone Linux is the mandatory release target. Test the exact versioned
Debian package, including installation, upgrade after draining active
daemons, lifecycle failures, transfer integrity and marker order. Shared
core failures block publication.

After runtime or deployment changes, run relevant local tests first.
The Kubernetes sidecar is optional and experimental. Live MicroK8s testing
is deferred for the Debian release. Require isolated real regression before
claiming Kubernetes qualification or closing a live incident. Record PASS,
FAIL or NOT VERIFIED with blockers and cleanup status. Respect explicit
deferrals and never reuse an unsafe test environment. Routine isolated
reruns have standing approval once the deferral is lifted and safe cleanup
is verified. Production changes, cluster-wide changes, deployment outside
test scope, push, tagging and release require explicit authorization.

## Existing development contract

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
