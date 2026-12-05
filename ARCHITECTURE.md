# BucketFS architecture

BucketFS — A simple, scalable, and high-performance storage adapter for disposable high-performance computing.

All persistent state lives in object storage. Compute instances and their
local filesystems are disposable. Each job starts from S3, computes locally,
commits durable results, and can then discard its execution environment.
Temporary in-run data becomes durable only when published successfully. The runtime
uses scratch and transient controls without a local recovery journal.

## Key Features

- **S3-scale global filesystem namespace.** Each compute instance maps
  globally addressable S3 objects to ordinary POSIX paths. FUSE retrieves
  content on demand without copying the whole namespace. Local views do not
  provide cross-host POSIX coherence.
- **Multiple bucket support.** One INI file maps each bucket to `/<bucket>`
  with an optional native writable workdir. Bucket names are unique per host
  because they also identify scratch at `<cachepath>/.<bucket>`.
- **Multi-vendor S3 support.** Each bucket has its own endpoint, signing
  region, credentials, and addressing mode. See the
  [multi-endpoint example](README.md#quickstart).

Configure, start, compute, and commit are the four workflow steps. Independent
compute instances share S3-backed inputs and use separate writable prefixes.
Native filesystem I/O handles writes within the workdir. FUSE handles lazy
input reads outside it, and only explicit commit uploads outputs.

## Lifecycle

Both `bucketfs start` and `bucketfs commit` default to
`/etc/bucketfs/config`. Either accepts `-f <config>`. The daemon matches a
commit request to its canonical config and parsed settings, effective user,
and mount namespace.

| Phase | Behavior |
| --- | --- |
| Configure | Choose bucket names, provider settings, and distinct writer prefixes. |
| Start | Acquire lifetime ownership of mount and cache directories, clear owned scratch, prefetch workdirs, and start read-only FUSE and native writable binds. Report readiness after all mounts succeed. Roll back owned mounts on failure. |
| Compute | Use the local namespace. The whole workdir is prefetched. Other file contents are fetched on open or read. Metadata and listings can contact S3. |
| Commit | The daemon quiesces writable binds, stops and joins FUSE workers, and unmounts all buckets. It uploads eligible outputs, returns the actual result, and exits. |

A private Unix socket carries commit requests and status. Startup reports
readiness over a separate channel. A busy writable mount or failed
quiescence prevents upload. SIGINT and SIGTERM request teardown, and there
is no automatic restart.

## Publication boundary

`lastuploadfile` names an application-created file relative to the workdir.
It defaults to `.exitcode`. Startup excludes the configured marker from
prefetch. After quiescence, the daemon publishes an eligible marker only
when all preceding required uploads for that workdir succeed. An empty
setting disables the barrier. The application determines the marker content.

This is logical completion for one workdir, with individual S3 PUTs visible
as they succeed. S3 updates are not atomic across objects or buckets.
A failed commit can leave partial output, and interruption during a PUT can
leave its remote outcome unknown. Use a distinct attempt prefix or let the
orchestrator manage remote state so consumers only trust the current
attempt's marker.

## Boundaries and validation

- Each writable S3 prefix has one writer. There is no distributed locking,
  conflict resolution, write-through sync, or remote rollback.
- Commit writes eligible regular file contents and leaves existing remote
  keys after local deletion or rename. Directories, POSIX metadata, symlinks,
  and hard-link relationships remain local. Multiply linked files are skipped.
- The caller keeps the configuration at mode `0600` and owns the private
  cache. Temporary staging sits outside the mounted namespace. Scratch path
  confinement uses Linux `openat2`.
- The isolated tests cover readiness, runtime ownership, and the marker
  barrier with simulated mounts and loopback HTTP. Kernel mounts, provider
  interoperability, key encoding, and transfer limits need target-environment
  verification. The test suite does not establish throughput or provider
  certification.
