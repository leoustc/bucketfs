# BucketFS native sidecar example

This demo uses two Linux Pods on Kubernetes 1.33 or later. A standalone RustFS Pod serves S3 on a namespace-local ClusterIP. In the runtime Pod, a short-lived AWS CLI init container seeds `workspace/jobs/<pod UID>/input.txt`. The BucketFS sidecar downloads that prefix and starts its private FUSE and bind mounts. A startup probe lets the app start only after BucketFS reports readiness and the sidecar has handed the workdir to app UID/GID `10001`.

The app uses ordinary POSIX files at `/workdir`, mounted from `.workspace/jobs/<pod UID>` in a disk-backed `emptyDir` via `subPathExpr`. Its launcher holds a shared kernel lock on a second, read-only mount containing the writer gate. The app receives no S3 credentials, API token, or BucketFS commands. No mount propagation is needed.

Both the app and the native sidecar use `restartPolicy: Always` in this long-running Pod. On app restart, it sees the same workdir and the demo keeps its existing `output.txt`. The app is responsible for resuming its own computation or checkpoints. `OnFailure` is appropriate for batch apps that should retry failures without rerunning a successful main process. This example publishes on explicit graceful Pod deletion and does not publish automatically when a batch process exits.

If the sidecar restarts after initialization, it reattaches to the same workdir without downloading or clearing files. The next commit uploads all eligible files because the comparison baseline was in memory. On graceful Pod deletion, kubelet stops the app before signaling the native sidecar. The wrapper verifies deletion of this exact Pod using its Pod-scoped `get` permission, takes the exclusive writer lock, then commits. It skips commits on an ordinary restart, an unverifiable termination, or an active writer. The `.bucketfs-committed` marker is published last and records **data publication only**. Each Pod UID gets its own prefix with one writer.

The example requires a Linux node and container runtime that expose `/dev/fuse` to the privileged sidecar and permit FUSE and bind mounts. Use a disposable demo namespace whose policy permits that container. Disk-backed `emptyDir` uses the kubelet's node storage. If you want NVMe-backed scratch, provision node-local NVMe under that kubelet storage and schedule the Pod on those nodes. RustFS uses HTTP and its own `emptyDir`, which survives container restarts within the storage Pod and is lost if that Pod or node is lost. Use external durable object storage for real data.

See [Kubernetes native sidecars](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) and the [RustFS container guide](https://docs.rustfs.com/en/installation/container/docker).

The [candidate smoke-test report](SMOKETEST.md) records local and integrated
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

[full-namespace-job.yaml](full-namespace-job.yaml) targets the experimental
0.3.2 sidecar on Kubernetes 1.33+ Linux. [Build the candidate](../README.md#build-and-configure)
and load `bucketfs-namespace-candidate:local` onto eligible nodes using the
cluster's existing image loader. Pin the same image throughout the attempt.
Use the launcher from that exact checkout. The published 0.3.1 image lacks
the new launcher protocol. The separate workdir-only demo stays on 0.3.0.

Use an isolated test namespace whose policy admits the privileged driver. Qualify mount propagation on the target kubelet/CRI first. The app runs as UID/GID 10001 with all capabilities dropped. Its image needs a POSIX shell, `awk`, `flock`, `setsid`, `date` and `stat` for the launcher. The separate observer runs as UID/GID 10002. Only the driver mounts the projected token. The template grants `get` on Pods in the isolated namespace because the Job controller chooses the Pod name.

Seed two immutable inputs, `reference/lazy.txt` containing `reference input`
and `results/seed/input.txt` containing `staged input`. Supply a private
mode-0600 INI with per-bucket credentials, region, addressing and endpoint.
Use TLS and grant only the access required for the test. Set
`cachepath = /data/cache` for both buckets. Omit the workdir for `reference`.
In the `results` section use these literal, unquoted lines.

```ini
workdir = /results/attempts/@POD_UID@
lastuploadfile = .bucketfs-committed
```

The example sets `BUCKETFS_POD_ATTEMPT=1` and requires every nonempty
workdir to end in `/@POD_UID@`. The driver substitutes the Pod UID only
there. Each replacement Pod writes a fresh prefix, even if the Job controller
overlaps attempts. A container restart in the same Pod keeps the same path.
The managed marker must be absent at startup. For recovery, verify an older
attempt's marker and bytes, then select its immutable outputs as inputs for
the next attempt. Keep the new output prefix separate. Custom configurations
must enforce one writer per prefix through publication.

Use the `k` function above with an explicitly chosen context and a fresh
isolated namespace. Set `private_config` to your INI file. Select the exact
Pod whose output you want to verify if there are multiple attempts.

```sh
k create secret generic bucketfs-full-namespace --from-file=config="$private_config"
k create configmap bucketfs-namespace-launcher --from-file=sidecar/namespace.sh
k create --dry-run=server -f sidecar/example/full-namespace-job.yaml
k create -f sidecar/example/full-namespace-job.yaml
k get pods -l job-name=bucketfs-full-namespace
pod=SELECTED_TEST_POD
pod_uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
k wait --for=condition=complete job/bucketfs-full-namespace --timeout=900s
```

After the launcher and driver exit, use a separately configured read-only
S3 observer for the results bucket. Set `S3_ENDPOINT_URL` for that observer.

```sh
(
  set -eu
  prefix="attempts/${pod_uid:?}"
  observed=$(mktemp -d)
  trap 'rm -r -- "$observed"' 0
  for name in output.txt .bucketfs-committed; do
    aws --endpoint-url "$S3_ENDPOINT_URL" s3api get-object --bucket results \
      --key "$prefix/$name" "$observed/$name" >/dev/null
  done
  printf 'computed output\n' | cmp - "$observed/output.txt"
  printf 'bucketfs sync complete\n' | cmp - "$observed/.bucketfs-committed"
)
```

Check app status separately. Verify the observer and driver teardown events
and confirm the Pod's propagated mounts are gone in the authorized node
views before removing test resources. Stop on any residuals.
See [BFS-001](../../BUGS.md) for crash-cleanup limits.
