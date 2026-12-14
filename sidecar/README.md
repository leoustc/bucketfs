# BucketFS Sidecar

BucketFS Sidecar — An object storage sidecar for HPC workloads on Kubernetes.

**A note from ChatGPT:** This sidecar is a small example of rapid, agent-driven infrastructure development. Working with the BucketFS author, I helped shape the design while an autonomous coding agent translated it into a reusable Kubernetes sidecar. The idea was not to build another storage system, but to bring object-storage persistence and native local filesystem performance to Kubernetes without making the application aware of either the storage lifecycle or BucketFS itself.

## Design Philosophy: Recover or Recompute

**Container-restart resilient. Pod-disposable. S3-persistent.**

All durable state lives in S3. A disk-backed Kubernetes `emptyDir` gives the application a native POSIX workdir. It uses NVMe only when the underlying node storage is NVMe. The sidecar requires no PVC, distributed filesystem, or persistent local recovery journal.

Kubernetes restarts containers. In the released workdir-only mode, an application restart reuses the initialized workdir within the same Pod, and a sidecar restart reattaches without clearing or redownloading it. BucketFS prepares the workdir and publishes to S3 once writers have stopped during graceful shutdown. The application owns its checkpoints and restart logic.

If the Pod or node is lost, restore previously committed S3 state into a fresh Pod and recompute what is missing. Uncommitted data can be lost if termination is abrupt or the Pod or node is lost.

**Recover when possible. Recompute when necessary.**

For a deployment walkthrough, see the [Kubernetes example](example/README.md).
For the local and integrated checks, see the
[candidate smoke-test report](example/SMOKETEST.md).

## Full-namespace Jobs

This opt-in feature is for controlled deployments. It exposes each configured bucket at `/bucketfs/<bucket>`. Reads outside writable workdirs use read-only FUSE and fetch content on demand. Each writable workdir is a native bind from a disk-backed Pod `emptyDir`. A small memory-backed `emptyDir` carries the mount tree. Only the trusted driver sidecar is privileged and uses `/dev/fuse`. The non-root app receives ordinary POSIX paths and a launcher that checks its own mount namespace. Config, credentials, raw scratch, and the Pod API token stay in the driver.

The driver verifies and makes the exact Pod disk mount private before exporting binds. Prefetch completes for every workdir before FUSE starts. Every FUSE session is ready before native binds are exported. An unprivileged mount observer checks propagation and stays alive through driver termination. The driver takes an exclusive writer lock, removes the native mounts, stops the FUSE workers, strictly unmounts FUSE, and gets the observer's teardown confirmation before uploading.

The candidate supports one cooperative app launcher. It signals entry and verified return with locks on the read-only gate. The observer records each transition, and an interrupted entry blocks publication. A heartbeat or app mount-view loss requires a fresh Pod. The wrapper checks the exact Pod and gated spec through the Kubernetes API. It supports successful Jobs with `Never` or `OnFailure` and verified graceful Pod deletion. API failure, a busy writer, and unverified teardown block publication. Check both application success and the attempt-specific S3 marker. After driver or FUSE loss the candidate stops cooperative workloads, preserves local files while the Pod volume exists, and refuses to mount a second generation in that Pod. Verify node-side cleanup before disposing of a failed Pod. Restore a chosen published prefix into a fresh attempt and recompute as needed.

The 0.3.1 live tests covered normal Jobs, graceful Pod deletion, and S3 transfers. Abrupt daemon loss left native and FUSE mounts on the node. Review [BFS-001](../BUGS.md#bfs-001--abrupt-daemon-loss-can-leave-node-mounts) and the [Job template and prerequisites](example/README.md#full-namespace-job-example).

## Build and configure

The optional Linux amd64 sidecar is experimental. Live MicroK8s qualification is deferred for 0.3.2. If available, pull the matching image for controlled testing.

```sh
docker pull ghcr.io/leoustc/bucketfs:0.3.2
```

Alternatively, build locally from the repository root and use the launcher from the same checkout. The Dockerfile-specific allowlist limits the context to the BucketFS source, version, and wrapper.

```sh
docker buildx build --platform linux/amd64 --load -f sidecar/Dockerfile -t bucketfs-namespace-candidate:local .
docker run --rm --network none --entrypoint /usr/local/bin/bucketfs bucketfs-namespace-candidate:local --version
```

The default workdir-only entrypoint uses four transfer workers. Full-namespace configurations can set `transfer_workers` from 1 through 8 per bucket for both directions.

The entrypoint prepares one S3-backed writable workdir. Configure the sidecar container with the following environment variables and supply credentials from your runtime's secret mechanism.

| Variable | Value |
| --- | --- |
| `BUCKETFS_BUCKET` | S3 bucket name |
| `BUCKETFS_ENDPOINT` | S3-compatible HTTP or HTTPS endpoint URL |
| `BUCKETFS_REGION` | Region used for S3 signing |
| `BUCKETFS_PATH_STYLE` | `true` (default) or `false` for virtual-hosted addressing |
| `BUCKETFS_WORKDIR_PREFIX` | Bucket-relative prefix for this attempt, such as `runs/job-123`. Use letters, digits, dots, underscores, hyphens, and slash separators. Use a fresh prefix with one writer. |
| `BUCKETFS_WORKDIR_UID`, `BUCKETFS_WORKDIR_GID` | Numeric user and group that own the prepared workdir |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | S3 credentials for the sidecar container |
| `BUCKETFS_CACHE_DIR` | Mount point for the shared disposable scratch volume. Defaults to `/var/lib/bucketfs/cache`. |
| `BUCKETFS_RUN_DIR` | Per-container, unshared directory for the mode-`0600` config and startup probe file. Defaults to `/run/bucketfs`. |
| `POD_UID`, `POD_NAME`, `POD_NAMESPACE` | Pod identity from the Downward API |
| `BUCKETFS_KUBE_AUTH_DIR` | Directory with a projected service-account `token` and `ca.crt`. Defaults to `/var/run/secrets/bucketfs`. Give the sidecar's account `get` access to this Pod. |

The sidecar needs `/dev/fuse` and permission to perform FUSE and bind mounts in its own Linux mount namespace for initial startup. Mount a disk-backed `emptyDir` as scratch, and expose `.<bucket>/<prefix>` within it as the application's workdir. Mount `bucketfs-sidecar-control/writers` separately, read-only, for the workload launcher.

Gate the app on the sidecar's private `ready` file, which resets on each container start. Initialization records the Pod, workdir inode, and non-secret settings after the initial download, mounts, and ownership handoff succeed. A failed initial preparation can retry before the app starts. An attach recreates the commit daemon without mounts and uploads all eligible files at commit because the comparison baseline was in memory. If only the daemon exits, recovery requires restarting the sidecar container. Standalone `bucketfs start` still prepares fresh scratch.

Use a native Kubernetes sidecar with no liveness probe. Each writer's launcher must take a shared `flock` on the writer gate's `lock` file, check for `sealed` after taking the lock, and hold the lock until all of its writes stop. Use a non-root app and a read-only gate mount. The example shows the shell launcher. For an app that closes inherited descriptors, keep the lock in its supervisor. The app itself needs no BucketFS integration.

On `SIGTERM`, the wrapper verifies graceful deletion of the same Pod through the Kubernetes API. It takes the writer lock exclusively, seals the gate against new writers, and runs `bucketfs commit`. If deletion cannot be verified or a writer still holds the lock, the wrapper skips sync. A restart during commit can retry only with the same `emptyDir`, verified graceful deletion, and the writers still fenced. Kubernetes may finish terminating the Pod without restarting the sidecar. BucketFS starts fresh multipart uploads when needed. Reserve `.bucketfs-committed` for the sidecar. BucketFS sends it last after required uploads succeed. The marker records data publication only and does not report application success.

See the [Kubernetes example](example/README.md) for a complete deployment and verification walkthrough. Run `sh -n sidecar/entrypoint.sh` and `python3 -B sidecar/test.py` from the repository root to check the wrapper with a fake BucketFS CLI and Pod API response. The tests use local `jq` and `flock`.
