# BucketFS

BucketFS — A simple, scalable, and high-performance storage adapter for disposable high-performance computing.

All persistent state lives in object storage. Compute instances and their local
filesystems are disposable. Each job starts from S3, computes locally, commits
durable results, and can then discard its execution environment. Temporary
in-run data becomes durable only when published successfully. There is no local
recovery journal.

For an architectural review of the project, see [Assessment from ChatGPT](ASSESSMENT_FROM_CHATGPT.md).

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

Pull the Linux amd64 sidecar image from GitHub Container Registry.

```sh
docker pull ghcr.io/leoustc/bucketfs:0.3.0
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
[real MicroK8s smoke-test report](sidecar/example/SMOKETEST.md).
The smoke test with the `0.2.3` development image on MicroK8s v1.35.6 verified
native NVMe-backed ext4 access, one application crash/restart, one sidecar
crash/restart, preservation of local data, and marker-last publication to
RustFS.

The sidecar targets Linux and Kubernetes 1.33 or later. It exposes the
prepared native workdir directly to the app, not the surrounding standalone
FUSE namespace. The example publishes after verified graceful Pod deletion
and writer quiescence, not on every application process exit. The
sidecar-owned `.bucketfs-committed` marker confirms data publication, not
application success. After sidecar reattachment, the next commit uploads
all eligible files because the in-memory comparison baseline was lost.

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
    fuse_mount(b)
    if b.workdir:
        bind_mount(b.local_workdir, b.workdir)

# HPC workload
run_hpc_workload()

# bucketfs commit
unmount_all_binds(reverse=True)
stop_and_unmount_fuse(reverse=True)
# Proceed only if teardown succeeds.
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
| `download_retries` | `5` | Transfer attempts for downloads and uploads. |
| `lastuploadfile` | `.exitcode` | Exact workdir-relative marker path. An empty value disables special handling. |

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

## Build and test

On Debian or Ubuntu, install `build-essential`, `pkg-config`, `libfuse3-dev`,
`libcurl4-openssl-dev`, `libssl-dev`, and `libexpat1-dev`, then run `make build`.
The Debian packages in `build/` include the executable, documentation, and
the sample configuration. To install the package for your architecture,
run `sudo apt install "./build/bucketfs_$(dpkg --print-architecture).deb"`.
The administrator creates the active config.

`make test` exercises the lifecycle with simulated mounts and loopback S3
endpoints, including incremental sync and signed multipart requests. The
[Kubernetes smoke test](sidecar/example/SMOKETEST.md) additionally verifies
the sidecar lifecycle against real RustFS on MicroK8s. The recorded local
regression run passed 25 lifecycle tests and 15 sidecar/example tests,
plus multipart planning and bounded-reader checks. Replacement-Pod recovery,
normal incremental skipping without a sidecar restart, and registry image
pulls were not verified in the live smoke test. Broader provider
interoperability and performance validation remain open.

See [Architecture](ARCHITECTURE.md) and the [Apache 2.0 license](LICENSE).
