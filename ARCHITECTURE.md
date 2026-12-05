# BucketFS architecture

## 1. Purpose and boundary

BucketFS separates durable storage from the filesystem used by a running
application. An S3-compatible bucket is the authoritative persistent data
store. A BucketFS process creates a disposable local POSIX execution
environment, exposes input data on demand and publishes results at an
explicit workflow boundary. It is designed for reproducible, rerunnable HPC,
scientific and AI workloads, rather than for distributed filesystem coherence.

The design is stateless **across runs**: transient local files, in-memory
metadata and process locks are allowed during execution, but no local
transaction journal, durable recovery database or persistent dirty-file index
is required. Every start begins with a fresh cache. No uncommitted local data
is promised to survive a failure.

## 2. Components and data paths

```text
                 Application / workflow
                          |
                 Local POSIX namespace
                    /              \
      Read-only FUSE mount     Writable workdir
       lazy content fetch     native bind mount
                    \              /
                 Disposable local cache
                    ^              |
       S3 GET / metadata      PUT on commit
                    |              v
                S3-compatible object storage
```

Each configured bucket has one mount, `/<bucket>`, and a per-bucket cache
under `<cachepath>/.<bucket>`. The read-only namespace represents S3 object
keys as filesystem paths. Listing and metadata operations can contact S3;
file contents are fetched on demand. A directory may be hydrated when needed.
A configured workdir is prefetched as a whole before use and exposed through
a native local bind mount. Native local operations do not require remote
write acknowledgements. Without a workdir the whole mount is read-only.

Internal staging files, process identifiers and cache metadata must be
isolated from the application namespace and must not become uploaded outputs.
The local filesystem is scratch space, not a second source of truth.

## 3. Lifecycle and intended transaction contract

```text
Fresh start -> Prefetch -> Active -> Quiesce -> Upload data -> Publish marker
                                                 |              |
                                          any failure      successful commit
                                                 v
                                      report failure; rerun fresh
```

**Start.** Validate configuration, storage identity and mount ownership; only
one live instance may own a cache/mount. Clear the previous disposable
environment, prefetch the workdir, mount FUSE, bind the workdir, and expose
readiness only after all required initialization succeeds.

**Active.** The application reads from the read-only namespace and writes
to the native workdir. S3 is not updated by local write operations. The
application owns its outputs and completion file; it must finish all writes
and close its files before requesting commit.

**Quiesce.** SIGTERM (including a graceful systemd stop) requests commit.
The process must ensure no writer can still mutate the commit input, detach
the writable bind mount, stop FUSE workers and unmount the namespace. If
quiescence cannot be established, fail the commit rather than upload a moving
target. Do not publish the completion file on that failure.

**Commit.** Enumerate eligible regular files in the workdir. Upload the data
files to their corresponding object keys. If every required upload succeeds,
and the configured completion file exists and is eligible, upload it last.
Return a successful outcome only if the required operations succeeded.
If an upload fails, do not publish the marker. No remote DELETE, rollback,
persistent local recovery journal or implicit conflict resolution is required.
Read-only buckets do not commit.

**Restart.** After a failure, report it and rerun the workload using a fresh
execution environment. Startup is not a recovery procedure. It must never
clear a cache belonging to another live instance. Normal graceful restart is
a commit attempt followed by a fresh start.

## 4. Completion barrier and storage semantics

The `lastuploadfile` setting names an application-created file relative to
the workdir (default: `.exitcode`). For example:

```ini
[workflow]
bucket = workflow-data
endpoint = https://s3.amazonaws.com
region = us-east-1
aws_access_key_id = REPLACE_WITH_ACCESS_KEY_ID
aws_secret_access_key = REPLACE_WITH_SECRET_ACCESS_KEY
workdir = /workflow-data/jobs/job-001
lastuploadfile = .exitcode
```

The marker object is `jobs/job-001/.exitcode` in the S3 bucket
`workflow-data`. A consumer must distinguish the current attempt from any
previous attempt. A new workdir prefix per run is the simplest approach.
The application can use the file to record its exit status or other completion
information; BucketFS does not interpret that content.

The protocol provides **logical completion**, not atomic multi-object S3
updates. Individual PUT operations may become visible before completion.
If a failure occurs midway, partial remote results can remain. A retry
starting from S3 can see those results; exact reproducibility therefore
depends on immutable inputs and a fresh attempt prefix or orchestrator-managed
remote state. Consumers must not use an old marker or partial output set as
evidence of a new successful commit.

The current upload-only mapping persists eligible regular file contents and
overwrites existing object keys; it does not synchronize remote deletes,
directory metadata, symlinks or hard-link relationships. A native local
rename is POSIX-correct locally but does not delete the old S3 key. These
limits are distinct from local filesystem behavior.

## 5. Configuration and operation

See [README](README.md#configure-bucketfsconf) for the complete INI setting
reference, defaults, installation and examples. In brief:

- Connection: bucket name, endpoint, signing region, access key and secret key,
  and optional S3 path-style addressing.
- Execution: cache base, optional writable workdir and retry count.
- Commit: optional last-upload file (defaults to `.exitcode`).
- Service: `/etc/bucketfs/bucketfs.conf`, foreground daemon under systemd,
  graceful SIGTERM, log at `/var/log/bucketfs.log`.

The cache must be private to the service, have adequate capacity and never
contain irreplaceable data. Use HTTPS and scoped storage credentials. Never
commit a populated configuration or publication credential to source control.
One writer owns a workdir prefix; BucketFS does not coordinate competing
writers or provide shared mutable POSIX storage across hosts.

## 6. Implementation structure and current release status

The C implementation uses FUSE3 for the read-only namespace, native bind
mounts for the writable directory, libcurl for S3 requests, OpenSSL for
request signing and pthreads for per-bucket loops. The main process coordinates
initialization, stop and upload. The package installs a systemd unit and a
configuration sample.

The architecture above specifies intended behavior. Version 0.2.1 has known
gaps that must be addressed before relying on the full commit contract:

- The last-upload file can be sent even after an earlier upload failed.
- Shutdown can proceed after a busy unmount and does not consistently join
  workers before upload.
- Startup does not enforce exclusive lifetime cache ownership or consistently
  report failure of every required mount.
- Download staging and range retries need response validation, path isolation
  and reliable missing-object versus transfer-error handling.
- Multiply linked regular files are currently skipped on commit. S3 key
  encoding, local path confinement, service access policy and transfer limits
  require validation.

These are correctness issues, not reasons to introduce persistent local
recovery. A release should exercise transfer failures, marker suppression,
fresh restart, exclusive ownership, mount readiness, unmount failures, native
workdir behavior and package ownership in an isolated test environment.
No claim of production readiness is implied by this design document.
