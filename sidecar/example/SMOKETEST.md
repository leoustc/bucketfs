# BucketFS smoke-test report

## 0.3.2 local verification

**[BFS-001](../../BUGS.md) remains open.** Standalone Debian validation
gates this release. Both sidecar modes are experimental. Live MicroK8s
qualification is deferred. Use controlled environments only.

Before binding each writable directory, the driver creates a root-only
peer of the underlying FUSE directory. The native bind propagates to that
peer. Ordinary unmount there removes the original nested bind without
looking up a path through disconnected FUSE. The app keeps its ordinary
nested workdir. No descriptor to the native mount needs to stay open.

| Check | Result | Evidence |
| --- | --- | --- |
| Cold cleanup primitive | **PASS** in a disposable VM | Three shallow and deep cases on Ubuntu Linux 6.8.0-136 with expired or zero cache timeouts. The original path returned `ENOTCONN`. Both guest views lost the native child before FUSE teardown. |
| Local regression | **PASS** | 48 lifecycle tests plus multipart and mount guards. 36 sidecar and example tests. Debian and local Linux amd64 image version checks passed. |
| Normal commit | **PASS** in the VM | The compiled driver and shell observer verified three FUSE buckets and two native ext4 workdirs. Both binds disappeared in reverse order before FUSE. The loopback S3 fixture saw the expected six-byte file and both exact per-workdir markers only after observer confirmation. |
| Daemon and supervisor loss | **PASS** in the VM | Separate `SIGKILL` cases fenced an active unprivileged workload. After PID 1 loss, a fresh wrapper performed cleanup only and exited unsuccessfully. |
| Refusal and retry | **PASS** in the VM | A busy consumer, a foreign overmount and a held writer lock each blocked cleanup. Removal succeeded after the fixture released the obstruction. A separate run interrupted cleanup after native removal and resumed with FUSE teardown. |
| Retained 0.3.1 generation | **FAIL** | A read-only recheck found the same two native and three FUSE children in both node and kubelet views. That generation has no prepared peer. Resources remain isolated. |
| Current full-image MicroK8s regression | **NOT VERIFIED** | Retained-resource cleanup is deferred. No cluster access or new workload for this revision. Kubernetes production qualification remains blocked. |

### Release review follow-up

The offline Linux amd64 image reported `0.3.2` without network access.
Its local image ID was
`sha256:3a30232abb1263d1eb04dd3b2e0b9c5fef9192347325b11036437860997cad67`.
The VM used the same C source and launcher, compiled separately for the
guest on Ubuntu Linux 6.8.0-136. All nine scenarios passed. The first seven
exercised the full namespace with empty input lists. The normal path used
the unprivileged launcher and a read-only gate, followed by a direct
sealed CLI commit. Two standalone scenarios used the extracted Debian binary. They verified
one lazy GET across two opens, native file bytes, data then marker,
and zero PUTs with a busy read-only FUSE bucket. After releasing that
reader, the fixture removed the remaining mount with an ordinary unmount.
The VM did not exercise Kubernetes status handling or run the OCI image.

| Regression | Local result | Evidence |
| --- | --- | --- |
| R01 · Teardown | **PASS** | Injected first and last join failures stopped both teardown paths. Simulated failed unmount and foreign child prevented publication. Partial rollback rejected a changed mount ID. |
| R02 · Admission | **PASS** | Mock API and launcher checks accepted successful Job completion and stale running status after graceful return. Missing, waiting, unstarted, ungated and lost-view cases refused publication. |
| R03 · Metadata | **PASS** | Direct callbacks distinguished 403, 503, malformed listing, unknown length, absence and real empty content. Cache allocation failure allowed a clean retry. |
| R04 · Upgrade | **PASS** | Both mixed CLI directions refused publication. The matching binaries finished the original daemons. The test included source from released 0.3.1. |
| R05 · Attempt isolation | **PASS** | Two synthetic Pod UIDs rendered distinct paths. Fixed and malformed writable prefixes failed before start. |
| R06 · Listing progress | **PASS** | Repeated tokens, replayed keys and empty truncated pages blocked readiness. Valid multi-page listings completed. The test cap was eight pages. |
| GHCR and hosted CI | **NOT VERIFIED** | Offline workflow tests checked the tag-only policy and refusal on existing or ambiguous versions. Hosted publishing is separate from this local test. |

### Shared transfer workers

**PASS** — The default four workers overlapped across independent objects.
Downloads joined before mounting. Data PUTs followed complete simulated
teardown, and each bucket's marker followed all successful joins. Worker
creation and join failures, cancellation and transfer errors suppressed publication
of the affected marker. Two multipart objects overlapped with sequential
parts within each object.

The [standalone benchmark](../../README.md#standalone-transfer-benchmark)
verified bytes and marker order in 36 runs against loopback with simulated
mounts. These measurements exclude Kubernetes and real provider latency.

### Earlier protected-peer and retained-resource evidence

The retained Pod and its owner matched the original test records. All
containers in that Pod were terminal. The visible propagation paths and
parent relationships matched the recorded tree. The observer lacked
access to some processes' open files and working directories, so it could
not rule out active users. The original generation has no protected route
around the disconnected FUSE parent. No unmount, detach or deletion was
attempted during this recheck.

All seven full-namespace VM scenarios preserved the local test bytes and ended
with zero child mounts in the guest's shared and receiving namespaces.
The six abnormal cases made no S3 requests after initial preparation.
These tests used a locally compiled driver, real guest mounts and a
synthetic endpoint. Local image checks covered version and launcher identity.
Cleanup requires a surviving supervisor or a permitted restart, a trusted
mount owner, cooperative workloads and an available observer. It cannot
restore open FUSE handles or recover an already lost Pod.

## 0.3.1 integrated baseline

**Status: the full-namespace sidecar is an early feature for controlled
deployments.** The live candidate passed ordinary Job completion, graceful
Pod deletion, application restart, and fresh-Pod restore. Crash cleanup
failed and remains open under [BFS-001](../../BUGS.md). The earlier synthetic
FUSE fixture remains separate evidence for mount feasibility.

### Candidate and environments

| Item | Recorded evidence |
| --- | --- |
| Source | Development changes based on commit `65b52d794084a037994d64f5e855826a287c0ba3` |
| Integrated build | Linux amd64, image ID `sha256:ce772ab8e6851ebf6f808dcc1752dfe5a5aca99a76b714031061f5291fdc1121`; deployed driver reported `0.3.0` during candidate testing |
| Local release rebuild | Linux amd64, image ID `sha256:c294093ef4ba406845878b763b345124cc8849202bd6d3efa6c6322bf6d42534`; image and Debian binary reported `0.3.1` |
| Local tools | Docker 29.1.3, Debian Bookworm image, simulated mounts, loopback fake S3, and a rootless mount-namespace probe |
| Live feasibility environment | MicroK8s v1.35.6 and containerd 2.1.6, using real FUSE with synthetic payloads |
| Integrated environment | MicroK8s v1.35.6, containerd 2.1.6, and disposable RustFS 1.0.7 |

Direct image import was unavailable. The test mounted the executable and
launcher extracted from the recorded candidate image read-only over a
released runtime base. Their SHA-256 hashes matched the local artifacts.
The driver, observer, and app ran in their own mount namespaces. Running
the entire candidate OCI image on the node remains unverified.

The release kept the tested runtime sources, launchers, container recipe,
and deployment manifests. Rebuilding those sources with the original
`0.3.0` version reproduced the live driver binary byte-for-byte. The
`0.3.1` rebuild was verified locally. The retained crash-test mounts made
the test environment unsuitable for another live regression.

### Ordered lifecycle

The candidate downloads all configured workdirs before starting FUSE. All
read-only bucket mounts become ready before any native writable workdir is
bound. The app launcher checks the propagated mounts in its own namespace
before starting the workload. During compute, FUSE can fetch input on demand,
and workdir I/O goes directly to the native filesystem.

On finalization, the driver verifies that writers have stopped and seals the
writer gate. It removes native binds in reverse order, stops and joins the
FUSE workers, and strictly removes the FUSE mounts. The mount observer must
confirm propagated cleanup before the driver starts direct S3 sync-up.
Each workdir's configured marker is uploaded separately and last after its
required transfers succeed. A fresh marker records data publication. Check
the application result separately.

### Integrated observations

The app saw three read-only FUSE buckets and two writable native ext4
workdirs on disk-backed `emptyDir`. Driver, observer, app, and read-only
node observations confirmed the shared export and private backing mount.
The app and driver saw the same device and inode for the native workdir.
The app ran without capabilities, the FUSE device, the driver configuration,
or its API token. A write outside the workdir was rejected. Two reads of
the same lazy object generated one S3 content GET, with none before first
access.

Independent request timestamps and mount events showed that all workdir
downloads finished before any FUSE readiness event, all three FUSE sessions
were ready before either native bind, and no S3 writes occurred while the
app was computing. Both native binds disappeared in reverse order before
FUSE teardown. The mount observer confirmed an empty export before the
first S3 write. The same order held during normal Job completion and
graceful deletion of a non-Job Pod.

The S3 observer compared output and marker bytes for both writable prefixes.
The trace showed a same-size edit uploaded, unchanged inputs skipped, and
the 65 MiB output sent as two multipart parts. The retrieved multipart
object's SHA-256 matched the workload's file. Both markers contained
`bucketfs sync complete` followed by a newline, and each was the final
successful write for its prefix.

The first graceful deletion attempts refused publication while the API
still showed the app running. The API published terminal status after the
sidecars exited. The revised driver verifies that the deleting Pod uses
the launcher and shares its writer gate before using the exclusive lock
as quiescence evidence. Ordinary Jobs still require successful terminal
status. The final run verified publication after graceful deletion.

The `OnFailure` app exited with code 23 and restarted once in the same
Pod. It checked the preserved native bytes before resuming. The sidecar
did not restart, and no output was published during the restart. A fresh
Pod restored selected bytes from the verified completed prefix, used a
fresh marker, and published its results.

An unsuccessful app exit and an API permission failure produced no S3
writes. When the fixture rejected both workdirs' output PUTs, an earlier
data PUT could remain, and neither workdir published a marker. Interrupting
the sidecar while the app was active stopped the workload, blocked
publication, and left the node export clear. The affected Job stayed in
progress during the 55-second observation while the sidecar restarted
and refused to remount. The test Job was removed after the node check.

A daemon-only `SIGKILL` stopped the app with exit code 1. The S3 trace
showed one initial prefetch, no re-download, and no publication. Node
observers still saw two native bind mounts and three FUSE mounts in the
failed Pod's export tree. The test stopped with that Pod, its Job, and
the isolated namespace retained. No mounts were forced or detached.
Recovery requires clean mounts and a fresh Pod. This run did not verify
recovery of open FUSE handles.

A follow-up checked the retained mount generation against the Pod, consumer,
node, and kubelet records. With the app stopped and the writer gate held
exclusively, a bounded helper in the same Pod attempted ordinary unmount of
the first native bind in reverse order. The kernel returned `ENOTCONN`
while resolving the path through the disconnected FUSE parent. All five
mounts remained, and the test resources were retained. A separate local
mount-namespace probe found that holding an open descriptor to the target
also blocked ordinary unmount with `EBUSY`. Runtime code was unchanged,
and no new live regression ran after this cleanup gate failed. The
temporary helper exited, and the independent S3 trace showed no
re-download or publication for the retained attempt.
The Job eventually reached `Failed` at its active deadline. The five
mounts still appeared in both node views, and the two native bind roots
were marked deleted. Job termination did not clear the export tree.

### Earlier feasibility and local results

In the live fixture run, an unprivileged app read two distinct FUSE payloads
and could not write to the read-only trees. The fixture recorded no payload
reads before readiness and recorded callbacks during the app's first reads.
The app wrote through a nested native ext4 bind, and the driver read the
same bytes from its backing directory. The first attempt found that the
disk volume's default propagation was shared. The retest verified the
exact Pod-owned disk mount, made it private in the driver namespace, and
confirmed that it stayed private after the bind. Driver, app, and node
observations showed the native bind disappearing while both FUSE mounts
were still present, followed by removal of both FUSE mounts.

The local lifecycle suite ran 28 tests, plus the multipart planner,
bounded-reader, and shared-mount guard checks. A loopback S3 trace showed
workdir downloads finishing before the first simulated mount. It recorded
no content GET for objects outside the workdirs during startup and no PUT
before teardown. Each writable prefix's data PUT preceded its marker PUT.
The suite also checked incremental skips, multipart behavior, and
publication suppression on unsafe teardown or a required upload failure.

The sidecar suite passed 29 tests (13 wrapper, 2 example, and 14 candidate).
Fixtures exercised successful Job status, graceful deletion, active writers,
API and commit failure, lost readiness, and refusal to remount a lost
generation. The candidate requires a fresh Pod after FUSE generation loss.
Recovery into that Pod uses a selected previously published S3 state.

### Acceptance matrix

| Check | Result | Evidence |
| --- | --- | --- |
| Disk mount isolation | **FAIL** on initial live fixture, **PASS** on retest | The initial mount was shared. The verified private mount stayed private through bind creation |
| Read-only FUSE, native workdir, and propagation | **PASS** for the live fixture | First-read callbacks, rejected writes, native file bytes, and matching mount observations |
| Ordered teardown and fixture cleanup | **PASS** for the live fixture | Native bind removed before FUSE. Node checks found no residual fixture mounts after cleanup |
| Candidate phase order and marker-last | **PASS** locally | Simulated mount events and loopback S3 request order across multiple buckets |
| Candidate Job, failure, and recovery guards | **PASS** locally | Status, fencing, readiness loss, and teardown failure fixtures |
| Release build and regressions | **PASS** locally | 28 lifecycle tests plus helper checks, 29 sidecar/example tests, and 0.3.1 Debian package and image version checks |
| Integrated FUSE, native access, and propagation | **PASS** | Private disk mount, three FUSE trees, two native binds, unprivileged app, and one content GET for two lazy reads |
| Normal Job and graceful Pod deletion | **PASS** on final candidate | Independent mount, S3 order, and output checks passed. Initial graceful deletion failed closed |
| Incremental and multipart publication | **PASS** | Same-size edit uploaded, unchanged inputs skipped, independent 65 MiB output hash matched, and markers were last |
| App restart and fresh-Pod restore | **PASS** | One restart preserved same-Pod bytes. A fresh Pod restored selected published bytes and produced a fresh marker |
| Failed app, API access, and output upload | **PASS** for publication fencing | App and API failures issued no writes. Rejected output PUTs withheld both markers |
| Sidecar interruption | **PASS** for fencing and mount cleanup | App exited, no writes or markers were observed, and the node export was clear |
| Automatic Job termination after sidecar interruption | **FAIL** within the observed window | The Job remained active for 55 seconds while the driver refused to restart the lost generation |
| Abrupt daemon loss | **PASS** for publication fencing | Workload stopped, and no re-download, writes, or markers were observed |
| Abrupt daemon-loss cleanup | **FAIL** | Ordinary native-first unmount returned `ENOTCONN` through the dead FUSE parent. All five child mounts and the test namespace were retained |
| Abrupt sidecar process kill and busy-mount injection | **NOT VERIFIED** live | The sidecar case used a handled interrupt. The simulated suite covers busy mounts |
| Full candidate OCI image on the node | **NOT VERIFIED** | The node ran checksum-verified candidate artifacts with the released runtime dependencies |

The local rootless probe verified reverse cleanup using read-only tmpfs
stand-ins and a native ext4 bind. Both synthetic fixture attempts were
removed and checked for residual mounts.
For the integrated run, all completed attempts except the daemon-loss
case passed their post-removal node checks. The retained namespace
contained no PVCs.

## Reproduce the local checks

From the repository root, run the following. Use a disposable output
directory for the package. The recorded Docker build used a temporary
context populated from the source allowlist because Buildx was unavailable.
The [sidecar guide](../README.md#build-and-configure) has the standard build
command.

```sh
make test test-sidecar
make benchmark-transfers
make build OUT_DIR="$(mktemp -d)"
docker run --rm --network none --cap-drop ALL \
  --security-opt no-new-privileges --user 65534:65534 \
  --entrypoint /usr/local/bin/bucketfs CANDIDATE_IMAGE --version
```

## Reproduce the integrated checks

Wait for verified clearance of the retained generation. Use the
[candidate Job template](full-namespace-job.yaml) in a dedicated
test namespace. Use the approved test environment's image-loading
mechanism and run the complete candidate image for qualification.
Follow the [attempt-specific setup](README.md#full-namespace-job-example).
Use immutable synthetic inputs and a fresh results prefix per Pod UID.
Before allowing the test workload to exit, check that it reads lazy input
and writes native output. Compare the driver and app mount views against
the approved read-only node observation.

```sh
context=APPROVED_TEST_CONTEXT
namespace=TEST_NAMESPACE
pod=TEST_POD

kubectl --context "$context" --namespace "$namespace" \
  create --dry-run=server -f CANDIDATE_JOB_MANIFEST
kubectl --context "$context" --namespace "$namespace" \
  exec "$pod" -c app -- awk '$5 ~ /^\/bucketfs(\/|$)/' /proc/self/mountinfo
kubectl --context "$context" --namespace "$namespace" \
  logs "$pod" -c bucketfs --timestamps
```

After the workload exits, use an independent S3 observer to compare the
output bytes and read the completion marker. For the example's managed
marker, configure the observer's credentials separately and use disposable
local files for the checks.

```sh
pod_uid=$(kubectl --context "$context" --namespace "$namespace" get pod "$pod" -o jsonpath='{.metadata.uid}')
ATTEMPT_PREFIX="attempts/${pod_uid:?}"
observed=$(mktemp -d)
aws --endpoint-url "$S3_ENDPOINT_URL" s3api get-object \
  --bucket "$TEST_BUCKET" --key "$ATTEMPT_PREFIX/output.txt" \
  "$observed/output.txt" >/dev/null
aws --endpoint-url "$S3_ENDPOINT_URL" s3api get-object \
  --bucket "$TEST_BUCKET" --key "$ATTEMPT_PREFIX/.bucketfs-committed" \
  "$observed/marker" >/dev/null
cmp EXPECTED_OUTPUT_FILE "$observed/output.txt"
printf 'bucketfs sync complete\n' | cmp - "$observed/marker"
```

Correlate the ordered mount events with an S3 trace limited to request
methods, neutral object labels, and status codes. Check for no uploads
during compute, no re-upload of unchanged input, and a marker PUT after
all required writes, including any
multipart completion. Record the Job result separately. Verify that owned
mounts are gone before removing test resources, and check again afterward.
Report unresolved mounts or cleanup failures in this same report.
