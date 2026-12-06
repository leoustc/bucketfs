#!/bin/sh
set -eu
umask 077

cache=${BUCKETFS_CACHE_DIR:-/var/lib/bucketfs/cache}
runtime=${BUCKETFS_RUN_DIR:-/run/bucketfs}
bucket=${BUCKETFS_BUCKET:-}
prefix=${BUCKETFS_WORKDIR_PREFIX:-}
endpoint=${BUCKETFS_ENDPOINT:-}
region=${BUCKETFS_REGION:-}
path_style=${BUCKETFS_PATH_STYLE:-true}
uid=${BUCKETFS_WORKDIR_UID:-}
gid=${BUCKETFS_WORKDIR_GID:-}
pod_uid=${POD_UID:-}
pod_name=${POD_NAME:-}
namespace=${POD_NAMESPACE:-}
auth=${BUCKETFS_KUBE_AUTH_DIR:-/var/run/secrets/bucketfs}
config=$runtime/bucketfs.conf
ready=$runtime/ready
workdir=$cache/.$bucket/$prefix
marker=$workdir/.bucketfs-committed
control=$cache/bucketfs-sidecar-control
gate=$control/writers
idle_pid=

fail() {
    printf 'bucketfs-sidecar: %s\n' "$1" >&2
    exit 1
}

stop_idle() {
    if [ -n "$idle_pid" ]; then
        kill "$idle_pid" 2>/dev/null || :
        wait "$idle_pid" 2>/dev/null || :
    fi
}

pod_is_deleting() {
    token=$(cat -- "$auth/token") || return 1
    [ -n "$token" ] || return 1
    pod=$(printf 'oauth2-bearer = "%s"\n' "$token" |
        curl --disable --config - --silent --fail --max-time 5 --noproxy '*' \
            --cacert "$auth/ca.crt" \
            "https://kubernetes.default.svc/api/v1/namespaces/$namespace/pods/$pod_name") || return 1
    printf '%s' "$pod" | jq -e --arg uid "$pod_uid" '
        .metadata | .uid == $uid and (.deletionTimestamp | type == "string" and length > 0)
        and (.deletionGracePeriodSeconds | type == "number" and . > 0)
    ' >/dev/null
}

finish() {
    trap '' TERM INT
    [ -f "$ready" ] || fail 'stopped before startup completed'
    rm -f -- "$ready"
    if [ "$1" != TERM ] || ! pod_is_deleting; then
        printf 'bucketfs-sidecar: Pod deletion not verified; skipping commit\n' >&2
        exit 0
    fi
    exec 9<"$gate/lock"
    flock -xn 9 || fail 'workdir still has an active writer; skipping commit'
    if [ ! -e "$gate/sealed" ]; then
        [ ! -e "$marker" ] && [ ! -L "$marker" ] || fail 'reserved completion marker already exists'
        : > "$gate/sealed"
    fi
    if [ -e "$marker" ] || [ -L "$marker" ]; then
        [ -f "$marker" ] && [ ! -L "$marker" ] &&
            [ "$(stat -c '%u:%h' -- "$marker")" = "$(id -u):1" ] &&
            printf 'bucketfs sync complete\n' | cmp -s - "$marker" ||
            fail 'invalid marker from an interrupted commit'
    else
        (printf 'bucketfs sync complete\n' > "$control/marker" && mv -T -- "$control/marker" "$marker") ||
            fail 'could not create the reserved completion marker'
    fi
    if bucketfs commit -f "$config"; then
        printf 'bucketfs-sidecar: commit succeeded\n'
    else
        status=$?
        printf 'bucketfs-sidecar: commit failed (status %s)\n' "$status" >&2
        exit "$status"
    fi
    exit 0
}

case $bucket in
    ''|[!a-z0-9]*|*[!a-z0-9]|*[!a-z0-9.-]*) fail 'missing or invalid BUCKETFS_BUCKET' ;;
esac
[ "${#bucket}" -le 63 ] || fail 'BUCKETFS_BUCKET exceeds 63 characters'
case /$prefix/ in
    *//*|*/./*|*/../*|*[!a-zA-Z0-9_./-]*) fail 'missing or invalid BUCKETFS_WORKDIR_PREFIX' ;;
esac
case $endpoint in
    *[[:space:][:cntrl:]]*|*'#'*|*';'*|*'?'*) fail 'invalid BUCKETFS_ENDPOINT' ;;
    http://?*|https://?*) ;;
    *) fail 'BUCKETFS_ENDPOINT must be an HTTP or HTTPS URL' ;;
esac
[ "${#endpoint}" -lt 512 ] || fail 'BUCKETFS_ENDPOINT is too long'
case $region in
    ''|*[!a-zA-Z0-9-]*) fail 'missing or invalid BUCKETFS_REGION' ;;
esac
[ "${#region}" -lt 64 ] || fail 'BUCKETFS_REGION is too long'
case $path_style in
    true|false) ;;
    *) fail 'BUCKETFS_PATH_STYLE must be true or false' ;;
esac
for value in "$pod_uid" "$pod_name" "$namespace"; do
    case $value in
        ''|*[!a-zA-Z0-9.-]*) fail 'invalid or missing Pod identity' ;;
    esac
done
for value in "$uid" "$gid"; do
    case $value in
        ''|*[!0-9]*) fail 'BUCKETFS_WORKDIR_UID and BUCKETFS_WORKDIR_GID must be numeric' ;;
    esac
done
[ "$uid" -gt 0 ] || fail 'the workdir writer must be non-root'
for value in "${AWS_ACCESS_KEY_ID:-}" "${AWS_SECRET_ACCESS_KEY:-}"; do
    case $value in
        ''|*[!a-zA-Z0-9._/+=-]*) fail 'missing or invalid S3 credentials' ;;
    esac
    [ "${#value}" -lt 256 ] || fail 'S3 credential is too long'
done
unset value
case $cache in
    /*) ;;
    *) fail 'cache path must be absolute' ;;
esac
case $cache in
    *[!a-zA-Z0-9_./-]*) fail 'invalid cache path' ;;
esac

mkdir -p -- "$runtime"
rm -f -- "$ready"
trap stop_idle 0
trap 'finish TERM' TERM
trap 'finish INT' INT

# Old guards cannot prove whether an earlier wrapper exposed the workdir.
[ ! -e "$cache/.bucketfs-sidecar-run" ] && [ ! -e "$cache/bucketfs-sidecar-run" ] ||
    fail 'legacy cache guard found; use a fresh Pod'
chmod 0700 -- "$cache"
mkdir -p -- "$gate"
chmod 0755 -- "$gate"
: >> "$gate/lock"
chmod 0644 -- "$gate/lock"

identity=$(
    printf '%s\n' "$pod_uid" "$pod_name" "$namespace" "$cache" "$bucket" "$prefix" \
        "$endpoint" "$region" "$path_style" "$uid" "$gid" | sha256sum
)
attach=0
if [ -f "$control/initialized" ]; then
    recorded=$(cat -- "$control/initialized")
    inode=$(stat -c '%d:%i' -- "$workdir") || fail 'initialized workdir is missing'
    [ "$recorded" = "$identity $inode" ] || fail 'initialized workdir identity mismatch'
    attach=1
fi
printf '%s\n' \
    '[workdir]' \
    "bucket = $bucket" \
    "endpoint = $endpoint" \
    "region = $region" \
    "s3PathStyleAccess = $path_style" \
    "aws_access_key_id = $AWS_ACCESS_KEY_ID" \
    "aws_secret_access_key = $AWS_SECRET_ACCESS_KEY" \
    "cachepath = $cache" \
    "workdir = /$bucket/$prefix" \
    'lastuploadfile = .bucketfs-committed' > "$config"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY

if BUCKETFS_SIDECAR_ATTACH=$attach bucketfs start -f "$config"; then
    if [ "$attach" -eq 0 ]; then
        [ ! -e "$marker" ] && [ ! -L "$marker" ] || fail 'completion marker already exists in this attempt'
        chown -R -- "+$uid:+$gid" "$workdir"
        inode=$(stat -c '%d:%i' -- "$workdir")
        printf '%s %s\n' "$identity" "$inode" > "$control/initializing"
        mv -T -- "$control/initializing" "$control/initialized"
    fi
else
    status=$?
    printf 'bucketfs-sidecar: start failed (status %s)\n' "$status" >&2
    exit "$status"
fi

sleep infinity &
idle_pid=$!
: > "$ready"
printf 'bucketfs-sidecar: workdir ready\n'
wait "$idle_pid"
fail 'idle process exited unexpectedly'
