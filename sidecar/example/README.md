# BucketFS native sidecar example

This demo uses two Linux Pods on Kubernetes 1.33 or later. A standalone RustFS Pod serves S3 on a namespace-local ClusterIP. In the runtime Pod, a short-lived AWS CLI init container seeds `workspace/jobs/<pod UID>/input.txt`. The BucketFS sidecar downloads that prefix and starts its private FUSE and bind mounts. A startup probe lets the app start only after BucketFS reports readiness and the sidecar has handed the workdir to app UID/GID `10001`.

The app uses ordinary POSIX files at `/workdir`, mounted from `.workspace/jobs/<pod UID>` in a disk-backed `emptyDir` via `subPathExpr`. Its launcher holds a shared kernel lock on a second, read-only mount containing the writer gate. The app receives no S3 credentials, API token, or BucketFS commands. No mount propagation is needed.

Both the app and the native sidecar use `restartPolicy: Always` in this long-running Pod. On app restart, it sees the same workdir and the demo keeps its existing `output.txt`. The app is responsible for resuming its own computation or checkpoints. `OnFailure` is appropriate for batch apps that should retry failures without rerunning a successful main process. This example publishes on explicit graceful Pod deletion and does not publish automatically when a batch process exits.

If the sidecar restarts after initialization, it reattaches to the same workdir without downloading or clearing files. The next commit uploads all eligible files because the comparison baseline was in memory. On graceful Pod deletion, kubelet stops the app before signaling the native sidecar. The wrapper verifies deletion of this exact Pod using its Pod-scoped `get` permission, takes the exclusive writer lock, then commits. It skips commits on an ordinary restart, an unverifiable termination, or an active writer. The `.bucketfs-committed` marker is published last and records **data publication only**. Each Pod UID gets its own prefix with one writer.

The example requires a Linux node and container runtime that expose `/dev/fuse` to the privileged sidecar and permit FUSE and bind mounts. Use a disposable demo namespace whose policy permits that container. Disk-backed `emptyDir` uses the kubelet's node storage. If you want NVMe-backed scratch, provision node-local NVMe under that kubelet storage and schedule the Pod on those nodes. RustFS uses HTTP and its own `emptyDir`, which survives container restarts within the storage Pod and is lost if that Pod or node is lost. Use external durable object storage for real data.

See [Kubernetes native sidecars](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) and the [RustFS container guide](https://docs.rustfs.com/en/installation/container/docker).

The [0.3.1 smoke-test report](SMOKETEST.md) records local and integrated
checks for the opt-in full-namespace mode. See [known issues](../../BUGS.md)
before evaluating it.

## Run the demo

The manifest uses `ghcr.io/leoustc/bucketfs:0.3.0` for Linux amd64 nodes. Run the commands below from the repository root.

If the registry image is unavailable, build the image from the 0.3.0 source
tag and load it onto every eligible node. For kind, run
`kind load docker-image ghcr.io/leoustc/bucketfs:0.3.0 --name YOUR_KIND_CLUSTER`.
The manifest uses `IfNotPresent` so the kubelet can reuse the loaded image.
The nodes also need access to the RustFS, AWS CLI, and Debian images.

Select the context explicitly and create a fresh namespace. Keep this shell for verification so it retains the generated demo credentials.

```sh
context=YOUR_DEMO_CONTEXT
ns=bucketfs-demo
k() { kubectl --context "$context" --namespace "$ns" "$@"; }

access_key=$(openssl rand -hex 12) &&
secret_key=$(openssl rand -hex 24) &&
kubectl --context "$context" create namespace "$ns" &&
k create secret generic bucketfs-demo-s3 \
  --from-literal=access-key="$access_key" --from-literal=secret-key="$secret_key" &&
k apply -f sidecar/example/k8s.yaml
```

## Verify through S3

Check the app log for `seeded input`. Save the Pod UID before requesting graceful deletion of the runtime Pod. Keep the RustFS Pod and Service running. The marker in S3 is the publication check even if the terminated runtime Pod and its logs are gone.

```sh
k logs pod/bucketfs-demo -c app
pod_uid=$(k get pod bucketfs-demo -o jsonpath='{.metadata.uid}') &&
k delete pod bucketfs-demo --wait=false
```

In a second terminal, forward the Service on loopback using the same context and namespace. Keep the command running while you verify.

```sh
kubectl --context YOUR_DEMO_CONTEXT --namespace bucketfs-demo \
  port-forward service/rustfs 19000:9000
```

Back in the first shell, use the AWS CLI as a separate S3 observer. Run these checks after termination has had time to complete. If the marker is still missing, the check fails. It compares the actual bytes of the remote marker, seed, and output.

```sh
(
  set -eu
  observed=$(mktemp -d)
  trap 'rm -r -- "$observed"' 0
  unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
  s3() {
    AWS_ACCESS_KEY_ID="$access_key" AWS_SECRET_ACCESS_KEY="$secret_key" \
      AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
      AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
      aws --region us-east-1 --no-cli-pager --endpoint-url http://127.0.0.1:19000 s3api "$@"
  }
  for name in .bucketfs-committed input.txt output.txt; do
    s3 get-object --bucket workspace --key "jobs/$pod_uid/$name" "$observed/$name" >/dev/null
  done
  printf 'seeded input\n' | cmp - "$observed/input.txt"
  printf 'SEEDED INPUT\n' | cmp - "$observed/output.txt"
  printf 'bucketfs sync complete\n' | cmp - "$observed/.bucketfs-committed"
  echo 'Verified input, output, and sync marker in RustFS'
)
```

The demo gives Pod shutdown 300 seconds. Forced deletion, eviction, node loss, grace expiry, or an unavailable Kubernetes API can leave uncommitted data behind. A lost or replaced Pod gets a fresh `emptyDir` and UID. To recover from a published attempt while its object store is still available, set the seed container's `RECOVERY_PREFIX` in `k8s.yaml` to `jobs/<previous Pod UID>` after verifying that attempt's marker. Reapply the manifest after the old runtime Pod is gone. The seed init container checks for the old marker and copies the inputs and outputs into the new Pod's prefix without the old marker. Choose a prefix that has stopped receiving writes. An empty `RECOVERY_PREFIX` seeds a fresh input and does not try to infer the most recent run.

Stop the port-forward with Ctrl-C. When you are finished, remove the demo namespace, including the RustFS Pod and its data.

```sh
kubectl --context "$context" delete namespace "$ns"
unset access_key secret_key
```

## Local checks

Run `python3 -B sidecar/example/test.py` from the repository root. It uses PyYAML to check the manifest and checks the embedded shell commands without running them.

## Full-namespace Job example

[full-namespace-job.yaml](full-namespace-job.yaml) exercises the opt-in 0.3.1
sidecar on Kubernetes 1.33+ Linux in a controlled environment. The template
uses a local tag. Load the image onto eligible test nodes using the cluster's
existing image-load mechanism. The separate workdir-only demo stays pinned
to `0.3.0`.

```sh
docker pull ghcr.io/leoustc/bucketfs:0.3.1
docker tag ghcr.io/leoustc/bucketfs:0.3.1 bucketfs-namespace-candidate:local
docker run --rm --network none --cap-drop ALL --user 65534:65534 \
  --entrypoint /usr/local/bin/bucketfs bucketfs-namespace-candidate:local --version
```

For a local build, use the [sidecar build instructions](../README.md#build-and-configure)
and tag the resulting image as `bucketfs-namespace-candidate:local`.

Use an isolated test namespace whose policy admits the privileged driver. Qualify mount propagation on the target kubelet/CRI first. The app runs as UID/GID 10001 with all capabilities dropped. Its image needs a POSIX shell, `awk`, `flock`, `setsid`, `date` and `stat` for the launcher. The separate observer runs as UID/GID 10002. Only the driver mounts the projected token. The template grants `get` on Pods in the isolated namespace because the Job controller chooses the Pod name.

Prepare two S3 buckets for the synthetic workload. Seed `reference/lazy.txt` with `reference input` and `results/attempt/input.txt` with `staged input`. Choose a fresh writable attempt prefix and adjust the workload path and config together. Provide a mode-0600 INI with `cachepath = /data/cache` in both sections, an empty workdir for `reference`, and `workdir = /results/attempt` plus `lastuploadfile = .bucketfs-committed` for `results`. Use separate endpoint, region, addressing mode and credential values per section as needed. Supply credentials scoped to the test buckets and use TLS for external storage. The candidate reserves this marker name for its own publication and rejects an inherited copy. Other configured marker names retain the usual application-owned behavior.

From an explicitly selected test context and fresh namespace, create the config Secret from that file and the launcher ConfigMap from `sidecar/namespace.sh`. Then check admission with server dry-run and run the Job. Verify `results/attempt/output.txt` and `results/attempt/.bucketfs-committed` independently through S3 after the app exits. Use sidecar and observer logs to check gate admission and teardown. Before deleting test resources, verify the exact Pod's propagated mount tree is clear using an authorized node observer. See [BFS-001](../../BUGS.md#bfs-001--abrupt-daemon-loss-can-leave-node-mounts) for crash-cleanup limits.

```sh
k create secret generic bucketfs-full-namespace --from-file=config="$private_config"
k create configmap bucketfs-namespace-launcher --from-file=sidecar/namespace.sh
k create --dry-run=server -f sidecar/example/full-namespace-job.yaml
k create -f sidecar/example/full-namespace-job.yaml
```
