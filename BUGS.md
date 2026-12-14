# Known issues

## BFS-001 — Abrupt daemon loss can leave node mounts

- **Status** Open. Confirmed in 0.3.1. The 0.3.2 cleanup path passed offline VM tests. Live verification is deferred for the standalone Debian release.
- **Severity** High for node operation and test cleanup.
- **Affected mode** The opt-in full-namespace Kubernetes sidecar.

If the BucketFS daemon is killed with `SIGKILL` while a Job is computing,
the app launcher fences the workload. The tested failure issued no re-download,
PUT, or completion-marker request. Two native binds and three FUSE mounts
remained in the Pod's propagated export tree. A bounded cleanup attempt
verified ownership and held the exclusive writer gate, but ordinary unmount
of the first native bind returned `ENOTCONN` through its disconnected FUSE
parent. The remaining mounts were left in place.

The residual mounts consume node resources and can block safe cleanup. The
Job reaching its deadline did not clear those mounts. A stopped app or failed
Job gives no assurance that workdir data is durable. Check the attempt's
publication separately in S3 and recover from a verified published prefix.

### Operator guidance

Use the full-namespace mode only in a controlled test or pilot environment
with an authorized operator who can inspect mount propagation. On generation
loss, keep the workload fenced and preserve the affected test resources for
inspection. Have the operator verify the exact owned mounts in the sidecar,
consumer, and node views before removing resources or reusing paths. Start
a fresh attempt after safe cleanup has been established.

### Expected fix and acceptance

A cleanup-only path must continue to work after daemon or sidecar loss. It
must verify the exact mount generation and writer quiescence, strictly
unmount owned native binds in reverse order before FUSE, then independently
confirm propagated teardown. It must refuse unsafe, busy, or foreign mounts
and keep S3 publication disabled throughout abnormal recovery.

Verify daemon kill, abrupt sidecar loss, and busy-mount refusal on the target
runtime. Record mount order, show no remaining owned mounts after recovery,
and verify no re-download, PUT, or completion marker for the failed attempt.
Re-run normal Job and graceful Pod publication, including marker-last order.

### Current evidence

New full-namespace generations prepare a protected peer of each FUSE
workdir before binding native data. This gives a surviving or restarted
driver a route to remove the original bind after FUSE disconnects.
Cleanup requires exclusive ownership, a fenced workload and independent
mount observations. It cannot publish results. The driver must survive
or be restarted to perform cleanup. Older generations lack this route.

The 0.3.2 source passed nine offline kernel scenarios,
including daemon and supervisor loss, busy and foreign mounts, interrupted
cleanup and standalone refusal with a busy FUSE reader. Local tests also
verify that an unconfirmed worker join prevents publication. That failure
terminates the daemon to avoid freeing live worker state and can leave
mounts requiring independent cleanup. The last authorized live cleanup
stopped during read-only inspection. Both node and kubelet views
still showed the original five child mounts. The workload had stopped,
but the observer could not exclude references held by privileged processes.
No mounts or resources were removed. Live regression requires an operator
to verify quiescence, isolate the affected tree and confirm removal in both
views before the test environment is reused. Cleanup and live testing
remain deferred. No new live observation was made for this revision.

Full-namespace publication now requires one cooperative launcher, a
generation-specific observer receipt and exclusive writer access. If
the launcher or its mount view is lost, keep the attempt fenced. Use a
fresh Pod after verifying cleanup. These changes have local coverage only.
[Drain active runtimes before upgrading](README.md#drain-before-upgrading).

The following results apply to the **0.3.1 live candidate**.

| Result | Scope |
| --- | --- |
| **PASS** | Normal Job completion, graceful Pod deletion, same-Pod app restart, fresh-Pod restore, and independent S3 byte and marker-last checks. Daemon-loss and handled sidecar-interruption fencing prevented publication. |
| **FAIL** | Full-namespace cleanup after daemon `SIGKILL`. A Job with a handled sidecar interruption also remained active during the 55-second observation. |
| **NOT VERIFIED** | Abrupt sidecar process kill, live busy-mount injection, and execution of the complete candidate OCI image on the node. The live test used checksum-verified candidate artifacts over the released runtime base. |

See the [smoke-test report](sidecar/example/SMOKETEST.md) for the exact
scope of the local and integrated checks.
