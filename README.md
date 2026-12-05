# BucketFS

**Persistent object storage. Disposable POSIX execution. Explicit commit.**

BucketFS turns an S3-compatible bucket into a local filesystem for scientific
workflows, HPC, batch jobs and AI data processing. Applications read ordinary
filesystem paths, compute in a native writable workdir, and publish results to
object storage when the workload ends.

BucketFS is a **stateless, transactional filesystem**. S3 is the authoritative
persistent store. Local files are temporary; each start initializes a fresh
execution environment. There is no persistent local recovery journal or
continuous write-through synchronization.

## How it works

1. **Start:** initialize a fresh cache for each bucket and prefetch the
   configured workdir. Mount the bucket through FUSE and bind-mount the
   workdir from the local filesystem.
2. **Run:** browse the read-only namespace and download file contents on
   demand. Within the workdir, applications use native local POSIX operations.
3. **Commit:** after the application finishes and closes its files, gracefully
   stop BucketFS. Eligible regular files from the workdir are uploaded to S3.
   The intended protocol publishes the configured completion file last, only
   after all preceding uploads have succeeded.
4. **Restart:** discard the old local environment and initialize from S3.
   Failed workloads are rerun; BucketFS does not recover them from local state.

Metadata requests and directory listings may contact S3. The local data path
does not require an S3 request for each application read or write. See
[Architecture](ARCHITECTURE.md) for the transaction contract and current
implementation limitations.

## Build and install

On a compatible Debian or Ubuntu system, install the build dependencies:

```bash
sudo apt-get update
sudo apt-get install build-essential pkg-config libfuse3-dev libcurl4-openssl-dev libssl-dev
make build
```

This produces versioned and convenience Debian packages in `build/`.
Install a trusted, verified package:

```bash
sudo apt install ./build/bucketfs_amd64.deb
```

A binary package may also be available from the project's GitHub Releases
page. Build from reviewed source rather than relying on older packages.

For a first-time configuration, copy the installed sample (do not overwrite
an existing configuration):

```bash
sudo install -d -m 0750 /etc/bucketfs
sudo install -m 0600 /etc/bucketfs/config.sample /etc/bucketfs/bucketfs.conf
sudoedit /etc/bucketfs/bucketfs.conf
```

The systemd service reads `/etc/bucketfs/bucketfs.conf`. Keep this file
root-owned, mode `0600`, and out of source control.

## Configure bucketfs.conf

The configuration uses INI syntax: one section per bucket. The mount point is
derived from the bucket name as `/<bucket>`; it is not a separate setting.
The following example exposes a read-only reference dataset and a writable
workdir scoped to one job. Replace the endpoint, region, bucket names and
credential placeholders with your own values.

```ini
[reference]
bucket = reference-data
endpoint = https://s3.amazonaws.com
region = us-east-1
aws_access_key_id = REPLACE_WITH_ACCESS_KEY_ID
aws_secret_access_key = REPLACE_WITH_SECRET_ACCESS_KEY
s3PathStyleAccess = true
cachepath = /tmp/bucketfs
download_retries = 5

[workflow]
bucket = workflow-data
endpoint = https://s3.amazonaws.com
region = us-east-1
aws_access_key_id = REPLACE_WITH_ACCESS_KEY_ID
aws_secret_access_key = REPLACE_WITH_SECRET_ACCESS_KEY
s3PathStyleAccess = true
cachepath = /tmp/bucketfs
download_retries = 5
workdir = /workflow-data/jobs/job-001
lastuploadfile = .exitcode
```

| Setting | Required / default | Meaning |
| --- | --- | --- |
| Section name | Required; use unique names | Configuration label. |
| `bucket` | Defaults to section name | S3 bucket name; also determines mount path. Use unique bucket names on the host. |
| `endpoint` | Required | S3 API endpoint, preferably HTTPS. Use the endpoint specified by your storage provider. |
| `region` | Required | Region used to sign requests; match the provider's configuration. |
| `aws_access_key_id` | Required | S3-compatible access key ID. |
| `aws_secret_access_key` | Required | S3-compatible secret access key. |
| `s3PathStyleAccess` | `true` | `true`: bucket in URL path; `false`: bucket in hostname. Choose the mode supported by the provider. |
| `cachepath` | `/tmp/bucketfs` | Local base directory; each bucket uses `<cachepath>/.<bucket>`. |
| `workdir` | Unset (read-only) | Absolute path to a subdirectory inside the bucket mount. This prefix is prefetched and becomes the writable local workdir. |
| `download_retries` | `5` | Positive integer: transfer attempts. The current implementation uses it for downloads and uploads. |
| `lastuploadfile` | `.exitcode` | Completion file relative to the workdir. An explicit empty value disables special last-file ordering. |

Omit `workdir` for a read-only mount; no files are uploaded for that bucket.
For writable use, choose a proper subdirectory, not `/` or the bucket mount
root itself. For example, `/workflow-data/jobs/job-001` maps to the S3
prefix `jobs/job-001/` within the `workflow-data` bucket.
With `lastuploadfile = .exitcode`, the completion object is
`jobs/job-001/.exitcode`. Nested relative marker paths such as
`status/done.json` are also possible. Do not use absolute or parent-directory
paths for the marker. The application, not BucketFS, creates that file.

Sections with missing required connection settings may be skipped in the
current implementation; verify all expected mounts before running jobs.
For service operation use a private, service-owned cache location with
adequate free space. Treat all cache contents as disposable. Use separate
least-privilege credentials for input buckets and writable prefixes; normal
upload-only operation does not require remote delete permission.

## Run a workflow

Start the service and verify that your mounts and writable bind mount exist:

```bash
sudo systemctl start bucketfs.service
sudo systemctl status bucketfs.service
findmnt /reference-data
findmnt /workflow-data/jobs/job-001
```

Run the application with the workdir as its working directory. In this
illustrative shell sequence, record the actual application exit status after
it has closed its outputs:

```bash
cd /workflow-data/jobs/job-001
my-application --input /reference-data/input.dat
rc=$?
printf '%s\n' "$rc" > .exitcode
cd /
sudo systemctl stop bucketfs.service
```

Replace `my-application` with your own program. Ensure all writers have
finished, file descriptors are closed, and no process holds the mount busy.
A graceful stop (SIGTERM) requests a commit; it is not an abort.
A service restart first stops the old instance and then starts fresh.

Inspect the upload results in `/var/log/bucketfs.log` and verify the expected
S3 objects. A stopped service is not by itself evidence of successful
publication. Foreground operation is also supported:

```bash
sudo bucketfs start -f /etc/bucketfs/bucketfs.conf -foreground
```

Send SIGTERM to the running process for graceful shutdown. Do not run a
foreground instance and the systemd service against the same cache.
Credentials remain necessary for lazy reads and commit uploads.

## The completion file: lastuploadfile

The completion file is an application-level commit barrier. The desired
guarantee is: upload every required regular output first, then upload
`lastuploadfile` only when the previous uploads succeeded. Its content
belongs to the application; for example, `.exitcode` may describe a failed
application even if all uploads succeed. BucketFS does not create or interpret
it. If it is absent or disabled, no such completion signal is published.

S3 does not provide atomic multi-object transactions through this protocol.
A failed commit can leave some objects uploaded. Use a fresh workdir prefix
for each attempt, or coordinate remote marker invalidation and input state
with your workflow orchestrator. Never accept a marker from an earlier
attempt as proof of the current attempt's completion.

**Current release limitation (0.2.1):** the existing implementation orders
the marker last but does not yet suppress it on every earlier upload failure;
it can also proceed after unsuccessful unmount. Until these are corrected,
do not treat marker presence alone as a reliable success guarantee. Verify
upload results and required objects. These are implementation gaps, not
features of the intended architecture.

## Persistence and limitations

- Local modifications are lost on an unsuccessful or interrupted run when
  the cache is recreated. This is intentional.
- The current commit uploads eligible regular files in the workdir, not only
  changed files. Surviving local files overwrite the corresponding S3 keys.
- No remote deletes: deleting or renaming a prefetched local file does not
  remove its old remote key. POSIX metadata, empty directories, symlinks and
  hard-link relationships are not persisted; the current implementation also
  skips multiply linked regular files.
- One writer per writable S3 prefix; one running instance per mount/cache.
  BucketFS does not provide distributed locking, conflict resolution, shared
  multi-writer semantics or a consistent remote snapshot.
- Native local POSIX behavior is provided by the writable bind mount; do not
  assume the FUSE namespace implements every POSIX operation or permission
  model. Validate application access and transfer limits before production use.

BucketFS is not a replacement for NFS or a general-purpose distributed
filesystem. Its purpose is to provide a disposable local execution environment
over persistent object storage.

## Source and license

See [Architecture](ARCHITECTURE.md) for the design. Build and packaging
instructions live in the root Makefile and `deb-package/`. BucketFS is
distributed under the [Apache License 2.0](LICENSE).
