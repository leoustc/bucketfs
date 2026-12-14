# BucketFS

BucketFS — A simple, scalable, and high-performance storage adapter for disposable high-performance computing.

All persistent state lives in object storage. Compute instances and their local
filesystems are disposable. Each job starts from S3, computes locally, commits
durable results, and can then discard its execution environment. Temporary
in-run data becomes durable only when published successfully. There is no local
recovery journal.

For an architectural review of the project, see [Assessment from ChatGPT](ASSESSMENT_FROM_CHATGPT.md).

**Standalone Linux is the release target.** [Download the 0.3.2 amd64 Debian package](https://github.com/leoustc/bucketfs/releases/download/0.3.2/bucketfs_0.3.2_amd64.deb).
[Drain active runtimes before upgrading](#drain-before-upgrading).
The optional Kubernetes sidecar is experimental. Live 0.3.2 qualification
is deferred. See [known issues](BUGS.md).

## Deployment Models

BucketFS supports two complementary ways to run HPC on object storage:

| | Standalone Linux | Kubernetes |
| --- | --- | --- |
| Component | BucketFS | BucketFS Sidecar |
| Application view | Multi-bucket S3 namespace with native writable workdirs | One native POSIX workdir per sidecar |
| Local storage | Configurable native scratch filesystem | Disk-backed `emptyDir`, preferably on local NVMe |
| Lifecycle | Explicit `bucketfs start` and `bucketfs commit` | Automatic preparation and graceful Pod-shutdown publication |
| Recovery | Start a new disposable execution from S3 | Reuse the workdir on container restart; recover or recompute on Pod loss |

Both models share the same principle: object storage for persistence, native
local storage for computation, and disposable compute infrastructure.

## HPC on Object Storage (Kubernetes)

[BucketFS Sidecar](sidecar/README.md) brings disposable high-performance
computing to Kubernetes. It prepares and publishes an S3-backed workdir
automatically, while the main application uses ordinary local POSIX files.

For controlled testing, use the matching Linux amd64 image when available
or [build from the same checkout](sidecar/README.md#build-and-configure).

```sh
docker pull ghcr.io/leoustc/bucketfs:0.3.2
```

- **Transparent object storage.** The sidecar handles S3 access; the main
  application needs no S3 credentials, SDK, or BucketFS commands.
- **Native local I/O.** Share a disk-backed `emptyDir` workdir, with NVMe
  performance potential when the node storage is backed by local NVMe.
  No PVC or FUSE data path is required in the application container.
- **Automatic data lifecycle.** Sync down before the application starts;
  sync up after verified graceful Pod shutdown and writer quiescence.
  Publish the completion marker last.
- **Container restart resilience.** Reuse the initialized workdir when
  the application or sidecar restarts within the same Pod.
- **Disposable infrastructure.** Recover published data from S3 after Pod
  or node loss and recompute when necessary. Uncommitted data can be lost.

See the [sidecar guide](sidecar/README.md),
[Kubernetes deployment example](sidecar/example/README.md), and
[candidate smoke-test report](sidecar/example/SMOKETEST.md).

The default workdir-only entrypoint targets Linux and Kubernetes 1.33 or later. It exposes the
prepared native workdir directly to the app, not the surrounding standalone
FUSE namespace. The example publishes after verified graceful Pod deletion
and writer quiescence, not on every application process exit. The
sidecar-owned `.bucketfs-committed` marker confirms data publication, not
application success. After sidecar reattachment, the next commit uploads
all eligible files because the in-memory comparison baseline was lost.

The opt-in [full-namespace sidecar](sidecar/README.md#full-namespace-jobs)
adds multi-bucket FUSE access for controlled deployments. Abrupt daemon
loss can leave mounts on the node. Review the [known issues](BUGS.md)
before using this early feature.

**Container-restart resilient. Pod-disposable. S3-persistent.**

## Design Tricks

The following describes the standalone Linux adapter. The sidecar reuses
its storage engine with a Kubernetes-specific lifecycle.

- **Prepare the local workdir first.** Sync the entire S3 workdir prefix down
  to a native local directory before mounting, including `lastuploadfile`.
- **Keep the global namespace.** Mount each bucket through read-only FUSE;
  files outside the workdir are downloaded only when needed.
- **Bypass FUSE transparently.** Bind-mount the prepared local workdir over
  its path inside the FUSE namespace. Applications retain the same S3-backed
  path but perform native POSIX I/O on local storage.
- **Separate computation from persistence.** Unmount the local binds and
  stop and unmount FUSE before syncing results directly from local storage.
  Neither sync direction passes through FUSE.
- **Avoid competing S3 data paths.** Perform sync-down before starting FUSE
  and sync-up after stopping it. This avoids contention between FUSE-driven
  S3 requests and the direct S3 synchronization engine during these phases.
- **Reduce sensitivity to HPC resource pressure.** CPU-intensive or
  memory-intensive workloads can delay FUSE userspace requests under
  scheduling or memory pressure. Native bind-mounted workdir I/O removes
  that dependency from the main compute data path; lazy reads outside the
  workdir still depend on FUSE and shared system resources.
- **Sync only what changed.** Upload new and content-modified files, skipping
  unchanged files and using multipart uploads for large files.
- **Publish the last file separately.** Exclude `lastuploadfile` from normal
  sync-up and upload it last if present and that workdir's sync succeeds.

## Workflow

```python
# bucketfs start
for b in writable_buckets:
    sync_down(b.s3_workdir, b.local_workdir)
for b in buckets:
    fuse_mount_and_wait_ready(b)
for b in writable_buckets:
    bind_mount(b.local_workdir, b.workdir)
verify_all_views()

# HPC workload
run_hpc_workload()

# bucketfs commit
fence_and_quiesce_users()
unmount_all_binds(reverse=True)
stop_and_unmount_fuse(reverse=True)
verify_complete_teardown()  # Includes propagation in full-namespace mode.
for b in writable_buckets:
    if sync_up(b.local_workdir, b.s3_workdir,
               exclude=b.lastuploadfile):
        put_last_file_if_present(b)
```

Sync-down includes the marker; sync-up skips unchanged files and never
removes remote objects. The marker is uploaded last per workdir. Any failure
is reported to the caller, and failed teardown prevents all uploads.

## Key Features

1. **S3-scale global filesystem namespace.** Map globally addressable S3
   objects to ordinary POSIX paths on compute instances. FUSE fetches input
   contents on demand, so starting a job requires no copy of the entire
   namespace. Each instance has its own view, without cross-host POSIX coherence.
2. **Multiple bucket support.** One INI configuration exposes several buckets
   at `/<bucket>`. Each bucket can have a native writable workdir. Omit the
   workdir for a read-only bucket.
3. **Multi-vendor S3 support.** Mix S3-compatible providers in one instance.
   Set the endpoint, signing region, credentials, and addressing mode
   independently for each bucket.

**Simple** means configure, start, compute, and commit. **Scalable** means
independent compute instances can share S3-backed input and write to separate
prefixes. **High-performance** refers to native local filesystem I/O in the
writable workdir, lazy input retrieval, and deferred uploads that skip
unchanged files.

## Quickstart

For standalone Linux, follow the steps below. For Kubernetes, see the
[sidecar build and configuration guide](sidecar/README.md).

### 1. Configure

Both commands default to `/etc/bucketfs/config` and accept `-f <config>`.
For a new setup, copy the packaged sample and edit it with your provider
settings. Keep populated configs private, at mode `0600`, and out of Git.

```sh
sudo install -d -m 0750 /etc/bucketfs
sudo test -e /etc/bucketfs/config ||
    sudo install -m 0600 /usr/share/doc/bucketfs/config.sample /etc/bucketfs/config
sudoedit /etc/bucketfs/config
```

This example uses placeholder endpoints for AWS-style, OCI-compatible, and
other S3-compatible providers. Use your providers' actual connection settings.
Bucket names must be unique on each host because they identify both the mount
and its local cache. Assign a separate writable S3 prefix to each writer.

```ini
[aws-input]
bucket = reference-data
endpoint = https://s3.aws.example
region = AWS_REGION
aws_access_key_id = REPLACE_WITH_ACCESS_KEY_ID
aws_secret_access_key = REPLACE_WITH_SECRET_ACCESS_KEY
s3PathStyleAccess = false

[oci-input]
bucket = model-data
endpoint = https://s3.oci.example
region = OCI_REGION
aws_access_key_id = REPLACE_WITH_ACCESS_KEY_ID
aws_secret_access_key = REPLACE_WITH_SECRET_ACCESS_KEY
s3PathStyleAccess = true

[outputs]
bucket = workflow-data
endpoint = https://objects.provider.example
region = STORAGE_REGION
aws_access_key_id = REPLACE_WITH_ACCESS_KEY_ID
aws_secret_access_key = REPLACE_WITH_SECRET_ACCESS_KEY
s3PathStyleAccess = true
workdir = /workflow-data/jobs/attempt-001
transfer_workers = 4
lastuploadfile = .exitcode
```

### 2. Start

```sh
bucketfs start
```

BucketFS prepares fresh scratch and recursively downloads each configured
workdir prefix, including a configured marker if present. Start returns
success when all mounts are ready. Linux needs FUSE3, `/dev/fuse`,
and kernel 5.6 or later. Mountpoints must be empty. Native writable binds
require mount privileges, typically root. Use the same unchanged config,
effective user, and mount namespace for both commands.

### 3. Compute

```sh
cd /workflow-data/jobs/attempt-001 || exit
my-application --input /reference-data/input.dat --output results
rc=$?
printf '%s\n' "$rc" > .exitcode
cd /
```

The application owns the marker and can overwrite an inherited one as shown.
Finish all writes, close files, and leave the mount before committing.

### 4. Commit

```sh
bucketfs commit
```

The daemon quiesces the writable mounts, stops FUSE, unmounts all buckets,
and recursively uploads new or content-changed regular files. It compares
against an in-memory record of prefetched sizes and SHA-256 digests, so
same-size edits are detected and unchanged files use no upload bandwidth.
The command waits for the actual result and the daemon ends the runtime.
SIGTERM and SIGINT request teardown during compute and cancel an in-progress
commit.

## Configuration reference

| Field | Default or requirement | Purpose |
| --- | --- | --- |
| `[section]` | Required | Unique section name. |
| `bucket` | Section name | Bucket name and mount identity at `/<bucket>`. |
| `endpoint` | Required | S3-compatible API endpoint. Use HTTPS. |
| `region` | Required | Provider's signing region. |
| `aws_access_key_id` | Required | Access key ID. Use credentials scoped to the workload. |
| `aws_secret_access_key` | Required | Secret access key. |
| `s3PathStyleAccess` | `true` | Use the bucket in the URL path. Set `false` for virtual-host addressing. |
| `cachepath` | `/tmp/bucketfs` | Private scratch base. Each bucket uses `<cachepath>/.<bucket>`. |
| `workdir` | Unset | Writable subdirectory under `/<bucket>`. |
| `transfer_workers` | `4` | Concurrent workdir objects for both startup downloads and commit uploads. Set `1` for serial transfers or choose up to `8`. |
| `download_retries` | `5` | Transfer attempts for downloads and uploads. |
| `lastuploadfile` | `.exitcode` | Exact workdir-relative marker path. An empty value disables special handling. |

BucketFS processes one bucket at a time. All downloads finish before the
first FUSE mount. Uploads start only after verified teardown. Independent
objects can transfer in parallel, while parts of one large object stream
sequentially. A failed or cancelled transfer blocks that workdir’s new
marker. This setting leaves lazy FUSE reads unchanged.

## Standalone transfer benchmark

Run `make benchmark-transfers` on Linux with the build dependencies below,
Python 3.9+ and `dpkg-deb`. The test runs the extracted amd64 Debian binary
with simulated mounts and a synthetic HTTP endpoint on loopback. Each data
GET and PUT incurs 10 ms of added delay. Each cell shows **download / upload
in MiB/s** from median wall time over three runs, including the full
`start` or `commit` command. The column is the shared `transfer_workers`
setting. These figures measure concurrency on one machine. Real S3, TLS,
network, mount and disk costs will differ.

| Fixture per direction | 0.3.1 serial | 0.3.2 · 1 | 2 | 4 (default) | 8 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 96 × 16 KiB | 1.46 / 1.45 | 1.49 / 1.48 | 2.95 / 2.90 | 5.84 / 5.62 | 11.24 / 10.53 |
| 96 mixed, 23 MiB | 21.50 / 21.92 | 22.37 / 22.42 | 44.25 / 44.38 | 85.81 / 85.57 | 162.90 / 161.39 |
| 8 × 8 MiB | 414.15 / 465.50 | 430.31 / 473.76 | 740.66 / 832.85 | 1263.63 / 1269.65 | 1729.08 / 1873.94 |

The comparison used a local rebuild of the 0.3.1 tag with the same fixtures.
The mixed set has 64 × 16 KiB, 24 × 256 KiB and 8 × 2 MiB. Half the outputs
are new keys and half are same-size edits. The test checks all bytes, the
PUT set and the final marker. Each object fits one PUT. Multipart parts
remain sequential. With four workers, the mixed run took 268 ms to start
and 269 ms to commit. Median daemon CPU time was 60 ms for the cycle and
median peak RSS was 7,720 KiB. The fixture server runs separately.

## Completion and limits

Commit excludes the exact `lastuploadfile` path from ordinary sync-up. If an
eligible marker is present, the daemon uploads it separately and last after
all required sync-up operations for that workdir succeed, even if its contents
match the prefetched copy. An empty setting makes every path follow ordinary
incremental comparison.

The workflow owns the marker's meaning. For fresh completion state, overwrite
or remove an inherited local marker, or use a fresh attempt prefix. Removing
it locally prevents another upload. The previous remote marker can remain
even after a failed commit. Files can become visible before the marker, so
publication can leave partial results when a commit fails.

Files below **64 MiB**, including empty files, use one S3 PUT. At **64 MiB**
and above, BucketFS streams sequential multipart uploads, starting with
64 MiB parts and increasing their size to stay within 10,000 parts. BucketFS
permits parts up to 5 GiB and files up to 5 TiB. Providers can impose lower
limits. The final part may be shorter.

Transient failures retry the same part and bytes within `download_retries`.
On a confirmed failure or cancellation, BucketFS makes one bounded attempt
to abort the known incomplete upload. It reports uncertain initiation or
completion outcomes without replaying them. Configure the provider's
incomplete-upload lifecycle cleanup where available. A failed multipart
output suppresses that workdir's completion marker.

Use one writer per workdir prefix and keep its remote contents unchanged by
other clients during a run. Commit compares against the bytes fetched at
start and does no remote revalidation. Local deletion leaves the remote key
in place. A rename to a new path uploads the destination and leaves the old
key in place. Symlinks, empty directories, POSIX metadata, and hard-link
relationships stay local. Multiply linked regular files are skipped. A failed
teardown can leave a stale mount or retired scratch. Release any remaining
users before removing retired scratch.

## Drain before upgrading

1. Keep the original executable and config available. Stop all readers and
   writers, then run `bucketfs commit` with the **same binary** that started
   each runtime. For a custom config use `bucketfs commit -f <config>` with
   the original unchanged file, user and mount namespace.
2. Require exit status zero and verify the expected S3 outputs and marker.
   On failure, preserve scratch and inspect the log. If a different CLI
   rejected an active daemon, use the original binary to finish. Do not
   run a fresh start over unpublished data.
3. Upgrade only after every runtime has drained. Finish Kubernetes attempts
   using their original image and launcher. Start new Pods with a matched
   image and launcher from the same revision.

## Build and test

On Debian or Ubuntu, install `build-essential`, `pkg-config`, `libfuse3-dev`,
`libcurl4-openssl-dev`, `libssl-dev`, and `libexpat1-dev`, then run `make build`.
The Debian packages in `build/` include the executable, documentation, and
the sample configuration. To install the package for your architecture,
run `sudo apt install "./build/bucketfs_$(dpkg --print-architecture).deb"`.
The administrator creates the active config.

Pull requests and pushes to main build and test both artifacts without publishing. The
[image workflow](.github/workflows/sidecar.yml) publishes the tested image
as `ghcr.io/leoustc/bucketfs:<VERSION>` and `:latest` only for a matching
release tag at the tip of main. Release tags are immutable. The workflow
refuses to overwrite an existing version or proceed if its absence is
uncertain. Verify both registry digests independently after publication.

`make test` exercises the lifecycle with simulated mounts and loopback S3
endpoints, including incremental sync and signed multipart requests.
`make test-sidecar` runs the wrapper and Kubernetes example checks.
The [candidate smoke-test report](sidecar/example/SMOKETEST.md) records local and
integrated checks, including the crash-cleanup failure. Broader provider
interoperability and performance validation remain open.

See [Architecture](ARCHITECTURE.md) and the [Apache 2.0 license](LICENSE).
