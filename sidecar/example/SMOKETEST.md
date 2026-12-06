# BucketFS MicroK8s smoke test

The live run on 2026-12-06 passed on MicroK8s with Kubernetes `v1.35.6`. It exercised same-Pod container recovery and publication to RustFS during graceful Pod deletion. The [example manifest](k8s.yaml) was the base for a temporary test overlay. The commands below are for reproduction. The evidence section records observations from the completed run.

## Plan and topology

1. Admit the runtime Pod, start RustFS, and seed `workspace/jobs/<pod UID>/input.txt`.
2. Hold the sidecar before initialization. Confirm that its startup probe blocks the app, then release it and check the workdir, input, and output.
3. Edit the output and add a file. Crash the app once, then crash the sidecar once while the app is running. Check the same Pod UID, restart counts and exit codes, local bytes, and remote contents after each restart.
4. Gracefully delete the runtime Pod while RustFS stays running. Read the committed bytes over S3 and check the order of successful PUTs. Remove the disposable resources after verification.

One isolated namespace contained a RustFS Pod and Service, the runtime Pod with a seed init container, native BucketFS sidecar and app, and a temporary S3 request trace proxy. A separate AWS CLI observer read RustFS directly. The app saw only its native `/workdir` and read-only writer gate. RustFS data and the shared runtime scratch used disk-backed `emptyDir` volumes. The test service account could read only the runtime Pod. A test-only init container unpacked the built sidecar filesystem into a separate `emptyDir`.

## Prerequisites

- An authorized Linux Kubernetes 1.33+ test cluster that admits native sidecars and the example's privileged sidecar, exposes `/dev/fuse`, and allows FUSE and bind mounts. The test needs namespace creation and deletion, namespaced object creation, `pods/exec`, `pods/log`, and `pods/portforward`.
- Docker, `kubectl`, AWS CLI, OpenSSL, `jq`, Python 3 with PyYAML, and standard shell tools. The overlay used Debian for the artifact loader and as the sidecar container base, in addition to the images in the example. Allow time for image pulls and use test-only storage and credentials.

## Reproduce

Run from the repository root. Use an explicitly authorized context. Keep the temporary files and credentials private.

### Prepare the namespace and artifact

```bash
set -euo pipefail
umask 077
context=YOUR_AUTHORIZED_TEST_CONTEXT
ns="bucketfs-smoke-$(openssl rand -hex 5)"
work=$(mktemp -d)
tag="bucketfs-sidecar:$ns"
k() { kubectl --context "$context" --namespace "$ns" --request-timeout=15s "$@"; }
n() { kubectl --context "$context" --namespace default --request-timeout=15s "$@"; }

k version
n auth can-i create namespaces
n auth can-i delete namespaces
n create namespace "$ns"
namespace_uid=$(n get namespace "$ns" -o jsonpath='{.metadata.uid}')
printf '%s' "$(openssl rand -hex 12)" > "$work/access-key"
printf '%s' "$(openssl rand -hex 24)" > "$work/secret-key"
k create secret generic bucketfs-demo-s3 \
  --from-file=access-key="$work/access-key" --from-file=secret-key="$work/secret-key"

# Stage only the Dockerfile inputs, including when using the legacy builder.
mkdir -p "$work/context/src" "$work/context/sidecar"
cp VERSION "$work/context/"
cp src/Makefile src/bucketfs.c "$work/context/src/"
cp sidecar/Dockerfile sidecar/entrypoint.sh "$work/context/sidecar/"
cp sidecar/Dockerfile.dockerignore "$work/context/.dockerignore"
docker build -f "$work/context/sidecar/Dockerfile" -t "$tag" "$work/context"
docker image inspect --format '{{.Id}}' "$tag" | tee "$work/image-id"
cid=$(docker create --network none "$tag")
docker export "$cid" | gzip -1 > "$work/rootfs.tar.gz"
docker rm "$cid"
sha256sum "$work/rootfs.tar.gz" | cut -d ' ' -f1 > "$work/rootfs.sha256"
```

### Prepare the test-only overlay and start the Pods

The commands below render a temporary overlay from [k8s.yaml](k8s.yaml). It keeps the app, seed, service account, and native sidecar settings from the example. It caps scratch and RustFS at `256Mi` each, the image volume at `384Mi`, and Pod lifetime at 1,200 seconds. The runtime Pod gets a 120-second termination grace period.

The loader and native sidecar both mount the exported image at `/image`. The loader waits for `/image/.loaded`. Save the following script locally as `$work/runner.sh`. Its temporary mounts stay inside the test sidecar's mount namespace.

```sh
i=0
until test -f /image/.allow-start; do i=$((i + 1)); test "$i" -lt 120; sleep 1; done
mount -t tmpfs -o size=8m tmpfs /image/run
mount -t tmpfs -o size=8m tmpfs /image/tmp
mkdir -p /image/run/secrets/bucketfs /image/var/lib/bucketfs/cache
mount --bind /proc /image/proc
mount --bind /dev /image/dev
mount --bind /var/lib/bucketfs/cache /image/var/lib/bucketfs/cache
mount --bind /var/run/secrets/bucketfs /image/run/secrets/bucketfs
cp /etc/resolv.conf /image/etc/resolv.conf
cp /etc/hosts /image/etc/hosts
chroot /image /usr/local/bin/bucketfs-sidecar &
child=$!
printf '%s\n' "$child" > /run/bucketfs-test.pid
stop() {
  trap '' TERM INT
  kill -TERM "$child" 2>/dev/null || :
  status=0
  wait "$child" || status=$?
  exit "$status"
}
trap stop TERM INT
wait "$child"
```

For ordering evidence, save the following synthetic-test proxy as `$work/proxy.py`. It preserves the `Host`, request target, signing headers, and body. Its log records method, path, and status without headers or query strings. Use it only with small smoke-test objects. The seed and observer access RustFS directly.

```python
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from time import time_ns
from urllib.parse import urlsplit


class Proxy(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def forward(self):
        size = int(self.headers.get('Content-Length', '0'))
        if size > 1024 * 1024 or self.headers.get('Transfer-Encoding'):
            self.send_error(413)
            return
        headers = {key: value for key, value in self.headers.items()
                   if key.lower() not in ('connection', 'expect', 'transfer-encoding')}
        body = self.rfile.read(size) if size else None
        connection = HTTPConnection('rustfs', 9000, timeout=10)
        try:
            connection.request(self.command, self.path, body, headers)
            response = connection.getresponse()
            data = response.read()
            print(time_ns(), self.command, urlsplit(self.path).path, response.status, flush=True)
            self.send_response_only(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ('connection', 'transfer-encoding', 'content-length'):
                    self.send_header(key, value)
            length = response.getheader('Content-Length', '0') if self.command == 'HEAD' else len(data)
            self.send_header('Content-Length', str(length))
            self.end_headers()
            if self.command != 'HEAD':
                self.wfile.write(data)
        finally:
            connection.close()

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = forward


ThreadingHTTPServer(('0.0.0.0', 9000), Proxy).serve_forever()
```

```bash
python3 - "$work" <<'PY'
from pathlib import Path
import sys
import yaml

work = Path(sys.argv[1])
docs = list(yaml.safe_load_all(Path('sidecar/example/k8s.yaml').read_text()))
rustfs, runtime = docs[0], docs[-1]
for obj in (rustfs, runtime):
    spec = obj['spec']
    spec['activeDeadlineSeconds'] = 1200
    for volume in spec['volumes']:
        if 'emptyDir' in volume:
            volume['emptyDir']['sizeLimit'] = '256Mi'
runtime['spec']['terminationGracePeriodSeconds'] = 120
runtime['spec']['volumes'].append({'name': 'image', 'emptyDir': {'sizeLimit': '384Mi'}})
seed, sidecar = runtime['spec']['initContainers']
image_mount = {'name': 'image', 'mountPath': '/image'}
loader = {
    'name': 'image-loader', 'image': 'debian:bookworm-slim',
    'command': ['/bin/sh', '-ec', 'n=0; until test -f /image/.loaded; do n=$((n+1)); test "$n" -lt 180; sleep 2; done'],
    'volumeMounts': [image_mount], 'securityContext': {'allowPrivilegeEscalation': False},
}
runtime['spec']['initContainers'].insert(0, loader)
sidecar['image'] = 'debian:bookworm-slim'
sidecar['volumeMounts'].append(dict(image_mount))
sidecar['startupProbe']['exec']['command'][-1] = '/image/run/bucketfs/ready'
sidecar['command'] = ['/bin/sh', '-ec', (work / 'runner.sh').read_text()]
next(e for e in sidecar['env'] if e['name'] == 'BUCKETFS_ENDPOINT')['value'] = 'http://s3-trace:9000'
for container in [loader, seed, sidecar, *runtime['spec']['containers']]:
    container['resources'] = {'requests': {'cpu': '25m', 'memory': '32Mi'},
                              'limits': {'cpu': '1', 'memory': '256Mi'}}
rustfs['spec']['containers'][0]['resources'] = {
    'requests': {'cpu': '100m', 'memory': '128Mi'}, 'limits': {'cpu': '1', 'memory': '1Gi'},
}
(work / 'objects.yaml').write_text(yaml.safe_dump_all(docs[:-1], sort_keys=False))
(work / 'runtime.yaml').write_text(yaml.safe_dump(runtime, sort_keys=False))
PY
cat > "$work/trace.yaml" <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: s3-trace
  labels: {app: s3-trace}
spec:
  automountServiceAccountToken: false
  activeDeadlineSeconds: 1200
  restartPolicy: Never
  securityContext: {runAsNonRoot: true, runAsUser: 10001, runAsGroup: 10001}
  containers:
    - name: proxy
      image: python:3.12-slim
      command: [python3, -B, -u, /trace/proxy.py]
      ports: [{name: http, containerPort: 9000}]
      readinessProbe: {tcpSocket: {port: http}}
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      resources:
        requests: {cpu: 25m, memory: 32Mi}
        limits: {cpu: 500m, memory: 128Mi}
      volumeMounts: [{name: trace, mountPath: /trace, readOnly: true}]
  volumes: [{name: trace, configMap: {name: s3-trace}}]
---
apiVersion: v1
kind: Service
metadata: {name: s3-trace}
spec:
  selector: {app: s3-trace}
  ports: [{port: 9000, targetPort: http}]
YAML
k create configmap s3-trace --from-file=proxy.py="$work/proxy.py"
k create --dry-run=server -f "$work/objects.yaml"
k create -f "$work/objects.yaml"
k create -f "$work/trace.yaml"
kubectl --context "$context" -n "$ns" wait --for=condition=Ready pod/rustfs pod/s3-trace --timeout=150s
k create --dry-run=server -f "$work/runtime.yaml"
k create -f "$work/runtime.yaml"
kubectl --context "$context" -n "$ns" wait --timeout=120s \
  --for=jsonpath='{.status.initContainerStatuses[?(@.name=="image-loader")].state.running.startedAt}' \
  pod/bucketfs-demo
timeout 150s kubectl --context "$context" -n "$ns" exec -i bucketfs-demo -c image-loader -- sh -ec '
  cat > /image/.artifact.tar.gz
  printf "%s  /image/.artifact.tar.gz\n" "$1" | sha256sum -c -
  tar -xzf /image/.artifact.tar.gz --no-same-owner -C /image
  rm /image/.artifact.tar.gz
  test -x /image/usr/local/bin/bucketfs
  test -x /image/usr/local/bin/bucketfs-sidecar
  : >/image/.loaded
' image-loader "$(cat "$work/rootfs.sha256")" < "$work/rootfs.tar.gz"
```

### Check startup, crash both containers, and verify publication

While the sidecar is running and its startup gate is held, record its `.started` value and the app's waiting state. Then release the gate and record both start times. The startup-probe state is distinct from the sidecar process start time.

```bash
kubectl --context "$context" -n "$ns" wait --timeout=120s \
  --for=jsonpath='{.status.initContainerStatuses[?(@.name=="bucketfs")].state.running.startedAt}' \
  pod/bucketfs-demo
gate=$(k get pod bucketfs-demo -o jsonpath='{.status.initContainerStatuses[?(@.name=="bucketfs")].started}:{.status.containerStatuses[?(@.name=="app")].state.waiting.reason}')
printf '%s\n' "$gate"
test "$gate" = 'false:PodInitializing'
k exec bucketfs-demo -c bucketfs -- sh -ec '
  test -c /dev/fuse; test ! -e /image/run/bucketfs/ready; : >/image/.allow-start
'
kubectl --context "$context" -n "$ns" wait --for=condition=Ready pod/bucketfs-demo --timeout=90s
k get pod bucketfs-demo -o jsonpath='{.status.initContainerStatuses[?(@.name=="bucketfs")].state.running.startedAt}{"\n"}{.status.containerStatuses[?(@.name=="app")].state.running.startedAt}{"\n"}'
pod_uid=$(k get pod bucketfs-demo -o jsonpath='{.metadata.uid}')
prefix="jobs/$pod_uid"
k exec bucketfs-demo -c app -- sh -ec '
  test -z "${AWS_ACCESS_KEY_ID+x}${AWS_SECRET_ACCESS_KEY+x}"
  if command -v bucketfs >/dev/null; then exit 1; fi
  grep " /workdir " /proc/self/mountinfo
  cat /workdir/input.txt /workdir/output.txt
'
```

Keep an independent observer connected before, during, and after the restart checks. In another terminal with the same test context and namespace variables, use `kubectl --context "$context" -n "$ns" port-forward --address 127.0.0.1 service/rustfs 19000:9000`. Back in the test shell:

```bash
unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
s3() {
  AWS_ACCESS_KEY_ID="$(cat "$work/access-key")" AWS_SECRET_ACCESS_KEY="$(cat "$work/secret-key")" \
    AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_MAX_ATTEMPTS=1 AWS_PAGER= \
    AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
    aws --region us-east-1 --cli-connect-timeout 3 --cli-read-timeout 5 \
      --endpoint-url http://127.0.0.1:19000 s3api "$@"
}
list_keys() {
  s3 list-objects-v2 --bucket workspace --prefix "$prefix/" \
    --query 'sort(Contents[].Key)' --output text
}
assert_seed_only() { test "$(list_keys)" = "$prefix/input.txt"; }
assert_seed_only
s3 get-object --bucket workspace --key "$prefix/input.txt" "$work/input.before" >/dev/null
printf 'seeded input\n' | cmp - "$work/input.before"
printf 'edited output before restart\n' > "$work/expected-output"
printf 'new file created by active application container\n' > "$work/expected-added"
k exec -i bucketfs-demo -c app -- sh -ec 'cat > /workdir/output.txt' < "$work/expected-output"
k exec -i bucketfs-demo -c app -- sh -ec 'cat > /workdir/added.txt' < "$work/expected-added"
k logs s3-trace -c proxy > "$work/trace.before"
test -s "$work/trace.before"
if grep -q ' PUT ' "$work/trace.before"; then exit 1; fi

# Kill only the writer child of PID 1 in the test app container.
k exec bucketfs-demo -c app -- sh -ec 'set -- $(cat /proc/1/task/1/children); test "$#" = 1; kill -KILL "$1"'
kubectl --context "$context" -n "$ns" wait --timeout=90s \
  --for=jsonpath='{.status.containerStatuses[?(@.name=="app")].restartCount}'=1 pod/bucketfs-demo
kubectl --context "$context" -n "$ns" wait --timeout=90s --for=condition=Ready pod/bucketfs-demo
check_bytes() {
  test "$(k get pod bucketfs-demo -o jsonpath='{.metadata.uid}')" = "$pod_uid"
  k exec bucketfs-demo -c app -- cat /workdir/input.txt | cmp - "$work/input.before"
  k exec bucketfs-demo -c app -- cat /workdir/output.txt | cmp - "$work/expected-output"
  k exec bucketfs-demo -c app -- cat /workdir/added.txt | cmp - "$work/expected-added"
  assert_seed_only
}
check_bytes

# Kill only the test wrapper child. Its launcher exits and kubelet restarts the sidecar.
k exec bucketfs-demo -c bucketfs -- sh -ec 'kill -KILL "$(cat /run/bucketfs-test.pid)"'
kubectl --context "$context" -n "$ns" wait --timeout=90s \
  --for=jsonpath='{.status.initContainerStatuses[?(@.name=="bucketfs")].restartCount}'=1 pod/bucketfs-demo
kubectl --context "$context" -n "$ns" wait --timeout=90s \
  --for=jsonpath='{.status.initContainerStatuses[?(@.name=="bucketfs")].started}'=true pod/bucketfs-demo
check_bytes
k logs s3-trace -c proxy > "$work/trace.after"
cmp "$work/trace.before" "$work/trace.after"
k get pod bucketfs-demo -o json | jq '
  [.status.initContainerStatuses[], .status.containerStatuses[]]
  | map(select(.name == "app" or .name == "bucketfs")
    | {name, restartCount, exitCode: .lastState.terminated.exitCode})'

# Leave RustFS and the observer running. Gracefully delete just the runtime Pod.
k delete pod bucketfs-demo --wait=false
published=0
for i in $(seq 1 42); do
  if s3 get-object --bucket workspace --key "$prefix/.bucketfs-committed" "$work/marker" >/dev/null 2>&1; then
    published=1; break
  fi
  sleep 1
done
test "$published" = 1
for f in input.txt output.txt added.txt; do
  s3 get-object --bucket workspace --key "$prefix/$f" "$work/remote-$f" >/dev/null
done
cmp "$work/input.before" "$work/remote-input.txt"
cmp "$work/expected-output" "$work/remote-output.txt"
cmp "$work/expected-added" "$work/remote-added.txt"
printf 'bucketfs sync complete\n' | cmp - "$work/marker"
kubectl --context "$context" -n "$ns" wait --for=delete pod/bucketfs-demo --timeout=100s
k logs s3-trace -c proxy | awk '$2 == "PUT" || $2 == "DELETE"'
```

Check that the three successful data PUTs precede the marker PUT and that no DELETE was sent to RustFS. Stop the observer port-forward with Ctrl-C, then clean up the owned resources.

```bash
test "$(n get namespace "$ns" -o jsonpath='{.metadata.uid}')" = "$namespace_uid"
n delete namespace "$ns" --wait=false
kubectl --context "$context" -n default wait --for=delete "namespace/$ns" --timeout=120s
test -z "$(n get namespace "$ns" --ignore-not-found -o name)"
docker image rm "$tag"
if docker image inspect "$tag" >/dev/null 2>&1; then exit 1; fi
rm -rf -- "$work"
```

## Observed evidence

The image ID was `sha256:a0cb245d5588f98be374e055d02434863bdd941001f43caeb167db3f1643b8a9`. The run exported the image filesystem, streamed it through the Kubernetes API, checked SHA-256 in the loader, and started the built sidecar via `chroot`. This verified execution of the built artifact. A standard registry pull of this sidecar image was outside the run.

The loader printed `/image/.artifact.tar.gz: OK`. Before release, the sidecar reported `started: false` and the app was waiting with reason `PodInitializing`. After release, the app read `seeded input` and produced `SEEDED INPUT`. The mount info identified the kubelet `emptyDir` as ext4 on `/dev/nvme0n1p2`. The separately observed `statfs` string was `ext2/ext3`.

After each crash, Kubernetes reported a restart count of `1` and a previous exit code of `137` for the targeted container. Both restarts used the original Pod UID. Byte comparisons succeeded after each crash, and the proxy log was unchanged across the restarts. The independent observer saw only the seed object while the writer was active.

The live trace recorded the following successful PUTs after graceful deletion. The paths below retain only the names printed by the verifier.

```text
2026-12-06T07:47:08.281+00:00 PUT input.txt 200
2026-12-06T07:47:08.312+00:00 PUT added.txt 200
2026-12-06T07:47:08.330+00:00 PUT output.txt 200
2026-12-06T07:47:08.356+00:00 PUT .bucketfs-committed 200
App finished at 2026-12-06T07:47:08Z
```

The sidecar logged `BucketFS commit succeeded`. The observer compared the remote seed, edited output and added file byte-for-byte, and confirmed the marker was `bucketfs sync complete` plus one newline.

## Acceptance matrix

| Check | Acceptance criterion | Result |
| --- | --- | --- |
| Admission and seed | Privileged native sidecar admitted, `/dev/fuse` available, RustFS ready, seed bytes match. | PASS |
| Startup gate | App waits before sidecar readiness, then reads the seed and writes expected output through a native workdir with no S3 credentials or BucketFS CLI. | PASS |
| App restart | Exactly one crash restart with exit `137`, same Pod UID, and identical local bytes. | PASS |
| Sidecar restart | Exactly one crash restart with exit `137` while the app stays active, same Pod UID, identical local bytes, and zero additional S3 requests during reattach. | PASS |
| No premature publication | The S3 prefix contains only the seed while the writer is active, including after both crashes. | PASS |
| Graceful commit | The app exits, S3 has the expected data bytes, and the marker is the final successful PUT with the expected contents. | PASS |
| Ordinary incremental skip | An unchanged file has no PUT when a commit has the original in-memory baseline and the sidecar has not restarted. | NOT VERIFIED |
| Replacement-Pod recovery | A fresh Pod restores an earlier published prefix after Pod or node loss. | NOT VERIFIED |
| Registry image pull | Kubernetes pulls the built sidecar image from a registry. | NOT VERIFIED |

The live scenario exercised commit after reattach. That path has lost its in-memory comparison baseline and uploads all eligible files, including unchanged `input.txt`. The ordinary unchanged-file skip was covered by the local lifecycle suite.

## Regression and cleanup

The recorded local regression commands were `make test` in an isolated source copy, `python3 -B sidecar/test.py`, and `python3 -B sidecar/example/test.py`. Shell syntax and `git diff --check` also passed. The local suite used loopback fake S3 and simulated mounts.

```text
Multipart planner and bounded range reader passed
Ran 25 tests in 63.114s
OK
Ran 13 tests in 0.535s
OK
Ran 2 tests in 0.023s
OK
```

The runtime Pod was deleted first, leaving RustFS available for the final comparisons. After verification, the namespace deletion completed and a separate API lookup confirmed it was absent. Removal of the temporary Docker tag and local test files was also verified. The context remained selected as before the run.
