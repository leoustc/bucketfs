# BucketFS architecture

BucketFS — A simple, scalable, and high-performance storage adapter for disposable high-performance computing.

All persistent state lives in object storage. Compute instances and their
local filesystems are disposable. Each job starts from S3, computes locally,
commits durable results, and can then discard its execution environment.
Temporary in-run data becomes durable only when published successfully. The runtime
uses scratch and transient controls without a local recovery journal.

## Key Features

- **S3-scale global filesystem namespace.** Each compute instance maps
  globally addressable S3 objects to ordinary POSIX paths. FUSE retrieves
  content on demand without copying the whole namespace. Local views do not
  provide cross-host POSIX coherence.
- **Multiple bucket support.** One INI file maps each bucket to `/<bucket>`
  with an optional native writable workdir. Bucket names are unique per host
  because they also identify scratch at `<cachepath>/.<bucket>`.
- **Multi-vendor S3 support.** Each bucket has its own endpoint, signing
  region, credentials, and addressing mode. See the
  [multi-endpoint example](README.md#quickstart).

Configure, start, compute, and commit are the four workflow steps. Independent
compute instances share S3-backed inputs and use separate writable prefixes.
Native filesystem I/O handles writes within the workdir. FUSE handles lazy
input reads outside it, and only explicit commit uploads outputs.

## Lifecycle

Both `bucketfs start` and `bucketfs commit` default to
`/etc/bucketfs/config`. Either accepts `-f <config>`. The daemon matches a
commit request to its version, canonical config and parsed settings,
effective user and mount namespace. [Drain each daemon before upgrading](README.md#drain-before-upgrading).

| Phase | Behavior |
| --- | --- |
| Configure | Choose bucket names, provider settings, and distinct writer prefixes. |
| Start | Acquire lifetime ownership of mount and cache directories, clear owned scratch, and recursively download each configured workdir prefix. Start read-only FUSE and native writable binds. Report readiness after all mounts succeed. Roll back owned mounts on failure. |
| Compute | Use the local namespace. The whole workdir is prefetched. Other file contents are fetched on open or read. Metadata and listings can contact S3. |
| Commit | The daemon quiesces writable binds, stops and joins FUSE workers, and unmounts all buckets. It recursively syncs new and content-changed eligible files to each workdir prefix, returns the actual result, and exits. |

A private Unix socket carries commit requests and status. Startup reports
readiness over a separate channel. A busy writable mount or failed
quiescence prevents upload. If a FUSE join fails, the daemon exits without
freeing potentially live sessions or starting publication. SIGINT and SIGTERM request teardown or cancel an
active commit. There is no automatic restart.

Lazy metadata lookups propagate failed HEAD and LIST requests and unknown
lengths. A zero-length placeholder alone cannot establish an empty object.
A single listing can span at most 65,536 pages. Repeated tokens, repeated
page-leading keys and empty truncated pages fail the listing. The guard
keeps two fixed-size digests per continued page. Preparation also retains
one baseline entry per file.

## Folder sync and publication

Each bucket uses one `transfer_workers` limit for both directions (1–8,
default 4). Buckets run in sequence. The caller counts as one worker.
Each worker owns a curl handle and handles one object at a time, including
all parts of a multipart upload. Lazy FUSE reads run outside this pool.

Download workers take distinct slots in the sorted baseline and join
before the first FUSE mount. After verified teardown, upload workers share
one directory walk. Each takes a checked file descriptor under a lock,
then compares and streams the file outside the lock. A failure cancels
outstanding work for that bucket. The coordinator joins all workers before
publishing a marker or starting another bucket. Completed writes can remain
if another transfer fails.

Sync-down records the canonical S3 key, size, and streaming SHA-256 digest
of every successfully prefetched file. This per-bucket baseline stays in
memory for the runtime. Sync-up walks the quiesced workdir and uploads new
keys and changed-size files directly. For a baseline key with the same size,
it hashes the open local file and uploads only when the digest differs.
The comparison uses local reads without querying S3 again. One writer owns
the prefix, and the baseline assumes other clients leave its contents
unchanged during the run.

`lastuploadfile` defaults to `.exitcode`. Sync-down includes this file like
any other input. Ordinary sync-up excludes only the exact configured
workdir-relative path. If an eligible file is present there, the daemon
uploads it separately and last after all required sync operations for that
workdir succeed, including when its contents match the baseline. An empty
setting disables the exclusion and ordering. BucketFS leaves interpretation
and freshness to the workflow.

Workflows that require fresh completion state can overwrite or remove the
inherited local marker, or use a distinct attempt prefix. Any old remote
marker can remain after a failed sync. Individual S3 objects can become
visible as they succeed. A failed commit can leave partial output, and an
interrupted PUT can leave its remote outcome unknown.

Commit uses a single PUT for files below 64 MiB, including zero-byte files.
Files at or above that threshold use sequential multipart requests over
bounded ranges of the open file. The target part size starts at 64 MiB and
grows as needed to stay within 10,000 parts. The limits are 5 GiB per part
and a conservative 5 TiB per object. The last part may be shorter. File
sizes above the object limit fail before initiation.

The daemon keeps upload IDs and the ordered completion manifest in memory.
Transient part retries reuse their part number and byte range. Success
requires the completion response to report a valid result. A confirmed
failure or cancellation triggers one bounded abort attempt for a known
incomplete upload ID. An uncertain initiation or completion is reported
without replay and may require provider lifecycle cleanup. A required file
failure suppresses its workdir marker.

## Kubernetes sidecar

The [BucketFS Sidecar](sidecar/README.md) adapts the same storage lifecycle
to a Kubernetes Pod. The default entrypoint exposes one writable workdir
directly to the application through a disk-backed `emptyDir`; the app does
not use the sidecar's FUSE namespace, credentials, or S3 client.

A native sidecar startup probe gates application startup. Initial preparation
syncs down into the local workdir and records a Pod-local initialization
identity. Same-Pod container restarts preserve that workdir. A sidecar-only
attach path reconstructs the commit daemon without clearing or redownloading
files; losing the in-memory comparison baseline requires uploading all
eligible files on the next commit.

During graceful Pod deletion, the sidecar verifies the Pod identity and
deletion state, acquires the exclusive writer gate, and commits only after
writers have stopped. It publishes `.bucketfs-committed` last. This marker
reports data publication, not application success. The standard standalone
start/commit behavior remains unchanged.

Kubernetes storage is limited to disposable Pod-local `emptyDir` volumes.
There is no PVC, PV, CSI driver, StorageClass, hostPath, additional storage
service or persistent recovery journal. A new Pod restores a
selected published S3 prefix or starts a new computation. Pod or node loss
can destroy uncommitted local data. See the
[deployment example](sidecar/example/README.md).

The [opt-in full-namespace sidecar](sidecar/README.md#full-namespace-jobs)
uses the same synchronization engine and phase barriers. It exports read-only
FUSE mounts and their nested native workdir binds through a Pod-local tmpfs.
The privileged driver verifies and privatizes the separate disk-backed
`emptyDir` before exporting any bind. The application launcher verifies the
generation in its own mount namespace. A read-only mount observer confirms
propagated teardown before the driver starts sync-up.

The full-namespace template has one cooperative app launcher. An observer
records its entry and return in the Pod gate. A new entry invalidates the
previous return. A lost view leaves the entry unfinished. Both the driver
and the daemon require the observer's current return receipt and exclusive
writer access before finalization. The driver also checks Pod status. A
lost FUSE generation requires a fresh Pod. The 0.3.1 integrated test passed
the orderly lifecycle and failed crash cleanup. Live candidate testing is
pending. Use controlled deployments only. See the [known issues](BUGS.md) and
[smoke-test report](sidecar/example/SMOKETEST.md).

## Boundaries and validation

Standalone Linux Debian validation gates releases. The optional sidecar
shares the same correctness requirements. Live MicroK8s qualification is
deferred for 0.3.2. It remains a prerequisite for Kubernetes production
claims and for closing [BFS-001](BUGS.md).

- Each writable S3 prefix has one writer. External updates to its contents
  during a run are unsupported. Sync is one-way in each phase, with no
  distributed locking, conflict resolution, write-through, or remote rollback.
- Commit leaves existing remote keys after local deletion or rename. A rename
  to a new key uploads the destination. Directories, POSIX metadata, symlinks,
  and hard-link relationships remain local. Multiply linked files are skipped.
- The caller keeps the configuration at mode `0600` and owns the private
  cache. Temporary staging sits outside the mounted namespace. Scratch path
  confinement uses Linux `openat2`.
- The isolated tests cover readiness, runtime ownership, incremental sync,
  marker ordering, and signed multipart requests with simulated mounts and
  loopback HTTP. Live synthetic fixtures verify mount feasibility for the
  full-namespace candidate. End-to-end candidate behavior, broader provider
  interoperability, and throughput require separate validation.
