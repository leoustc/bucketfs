#!/bin/sh
set -eu

gate=/run/bucketfs-gate
runtime=/run/bucketfs-namespace
generation=${POD_UID:-}

fail() {
    printf 'bucketfs-namespace: %s\n' "$*" >&2
    exit 1
}

# Validate the same propagation groups, devices, roots, and parent/child
# relationships in each consumer's own namespace. A stale or extra mount fails.
view_matches() {
    awk -v uid="$generation" -v token="${2:-}" '
        FNR == NR {
            if (FNR == 1) { if ($1 != uid || $2 != token) bad = 1; next }
            path = ($1 == "cover" ? "+" : "") $2
            if (NF != 5 || path in kind || $5 !~ /^[1-9][0-9]*$/) bad = 1
            kind[path] = $1
            device[path] = $3
            root[path] = $4
            master[path] = "master:" $5
            next
        }
        $5 == "/bucketfs" || index($5, "/bucketfs/") == 1 {
            path = $5
            for (i = 7; i <= NF && $i != "-"; i++) {}
            type = $(i + 1)
            if (kind[path] == "peer" && type != "fuse.bucketfs") path = "+" path
            if (!(path in kind) || seen[path]++) { bad = 1; next }
            actual_id[path] = $1
            parent[path] = $2
            if ($3 != device[path] || $4 != root[path]) bad = 1
            has_master = 0
            for (j = 7; j < i; j++) {
                if ($j == master[path]) has_master = 1
                if ($j ~ /^shared:/) bad = 1
            }
            if (!has_master || i + 3 > NF) bad = 1
            if (kind[path] == "root" && path == "/bucketfs" && type == "tmpfs") {
                if ($6 !~ /(^|,)ro(,|$)/) bad = 1
            } else if ((kind[path] == "fuse" || kind[path] == "peer") && type == "fuse.bucketfs") {
                if ($6 !~ /(^|,)ro(,|$)/ || $(i + 3) !~ /(^|,)allow_other(,|$)/ ||
                    $(i + 3) !~ /(^|,)default_permissions(,|$)/) bad = 1
            } else if ((kind[path] == "native" || kind[path] == "cover") && (type == "ext4" || type == "xfs")) {
                if ($6 !~ /(^|,)rw(,|$)/) bad = 1
            } else bad = 1
        }
        END {
            if (kind["/bucketfs"] != "root" || !seen["/bucketfs"]) bad = 1
            for (p in kind) {
                if (!seen[p]) bad = 1
                if ((kind[p] == "fuse" || kind[p] == "peer") && parent[p] != actual_id["/bucketfs"]) bad = 1
                if (kind[p] == "cover" && parent[p] != actual_id[substr(p, 2)]) bad = 1
                if (kind[p] == "native") {
                    split(p, pieces, "/")
                    bucket = "/bucketfs/" pieces[3]
                    if (kind[bucket] != "fuse" || parent[p] != actual_id[bucket]) bad = 1
                }
            }
            exit bad ? 1 : 0
        }
    ' "$gate/$1" /proc/self/mountinfo
}

current() {
    [ ! -e "$gate/sealed" ] && [ "$(cat "$gate/ready" 2>/dev/null)" = "$generation" ] &&
        changed=$(stat -c %Y "$gate/ready" 2>/dev/null) &&
        now=$(date +%s) && [ "$now" -ge "$changed" ] && [ "$((now - changed))" -le 5 ]
}

# One cooperative launcher, one mount generation per Pod. The app can
# signal over read-only files, but only the observer can write receipts.
requested() {
    rc=0
    flock -xn -E 42 8 8<"$gate/$1" || rc=$?
    [ "$rc" = 42 ]
}

observe_launch() {
    if requested enter && [ ! -e "$gate/ack/active" ]; then
        rm -f -- "$gate/ack/completed"
        printf '%s\n' "$generation" > "$gate/ack/.active"
        mv -T -- "$gate/ack/.active" "$gate/ack/active"
    elif requested leave && [ -f "$gate/ack/active" ] && current && view_matches mounts; then
        mv -T -- "$gate/ack/active" "$gate/ack/completed"
    fi
}

signal_observer() {
    exec 8<"$gate/$1"
    flock -x -w 2 8 || fail 'launcher signal busy'
    for delay in 0.25 0.25 0.5 1 1 1 1; do
        if [ -f "$gate/ack/$2" ]; then
            exec 8<&-
            return
        fi
        sleep "$delay"
    done
    fail 'launcher acknowledgement missing'
}

observe() {
    trap 'exit 0' TERM INT
    umask 077
    last=
    while :; do
        if [ -s "$gate/check" ]; then
            read -r uid token < "$gate/check"
            if [ "$uid" = "$generation" ] && [ -n "$token" ] && [ "$last" != "$token" ] &&
                view_matches check "$token"; then
                printf '%s\n' "$token" > "$gate/ack/.checked"
                mv -T -- "$gate/ack/.checked" "$gate/ack/checked"
                last=$token
            fi
        elif [ ! -e "$gate/ack/seen" ] && [ -s "$gate/mounts" ] && view_matches mounts; then
            printf '%s\n' "$generation" > "$gate/ack/.seen"
            mv -T -- "$gate/ack/.seen" "$gate/ack/seen"
            printf 'bucketfs-namespace: observer verified mounted generation\n'
        fi
        if [ -e "$gate/ready" ] && [ -e "$gate/enter" ]; then
            observe_launch
        fi
        sleep 0.25
    done
}

stop_workload() {
    # The workload normally has its own process group. The PID fallback also
    # covers TERM arriving before setsid ran.
    kill -TERM "-$workload" 2>/dev/null || kill -TERM "$workload" 2>/dev/null || :
}

launch() {
    [ "$#" -gt 0 ] || fail 'workload command required'
    # Invalidate a previous return before a restarted app tries to enter.
    # Keep the shared writer lock through the final receipt.
    exec 9<"$gate/writers"
    flock -sn 9 && current || fail 'mount generation is unavailable'
    [ ! -e "$gate/ack/active" ] || fail 'previous launcher lost its generation'
    signal_observer enter active
    # Propagation can lag in this consumer even when the peer is ready.
    for delay in 1 1 1 1 1; do
        current && view_matches mounts && break
        sleep "$delay"
    done
    current && view_matches mounts || fail 'mount generation is unavailable'
    printf 'bucketfs-namespace: workload entering verified generation %s\n' "$generation"
    setsid -- "$@" &
    workload=$!
    generation_lost=0
    trap 'stop_workload' TERM INT
    trap 'generation_lost=1' USR1
    (
        exec 9<&-
        while kill -0 "$workload" 2>/dev/null; do
            if ! current || ! view_matches mounts; then
                printf 'bucketfs-namespace: lost mount generation; stopping workload\n' >&2
                kill -USR1 "$$"
                stop_workload
                sleep 3
                kill -KILL "-$workload" 2>/dev/null || kill -KILL "$workload" 2>/dev/null || :
                exit 1
            fi
            sleep 1
        done
    ) &
    watcher=$!
    status=0
    # wait can return on a trapped signal while the writer is still running.
    while :; do
        status=0
        wait "$workload" || status=$?
        kill -0 "$workload" 2>/dev/null || break
    done
    wait "$watcher" || generation_lost=1
    # Leave no children of a completed command writing in the same group.
    kill -KILL "-$workload" 2>/dev/null || :
    # A lost launcher leaves active in place. A later restart cannot turn
    # that loss into a publication, even if the driver is still healthy.
    [ "$generation_lost" -eq 0 ] && current && view_matches mounts || exit 1
    case $status in 126|127) exit "$status" ;; esac
    signal_observer leave completed
    exit "$status"
}

pod_finalization() {
    jq -e --arg uid "$generation" '
        def gated:
            (.spec.containers | length) == 1 and
            (.status.containerStatuses | type == "array" and length == 1) and
            .status.containerStatuses[0].name == .spec.containers[0].name and
            (.spec.initContainers | map(.name)) == ["mount-observer","bucketfs"] and
            ((.spec.ephemeralContainers // []) | length) == 0 and
            any(.spec.initContainers[]?; .name == "bucketfs" and
                any(.volumeMounts[]?; .name == "gate" and .mountPath == "/run/bucketfs-gate")) and
            all(.spec.containers[];
                any(.volumeMounts[]?; .name == "export" and .mountPath == "/bucketfs" and
                    .readOnly == true and .mountPropagation == "HostToContainer") and
                .command[0:3] == ["/bin/sh", "/launch/namespace.sh", "launch"] and
                any(.volumeMounts[]?; .name == "gate" and .mountPath == "/run/bucketfs-gate" and
                    .readOnly == true and .subPath == null and .subPathExpr == null));
        .status.containerStatuses[0].state as $state |
        .metadata.uid == $uid and gated and $state.waiting == null and
        if any(.metadata.ownerReferences[]?;
            .controller == true and .kind == "Job" and .apiVersion == "batch/v1")
        then (.spec.restartPolicy == "Never" or .spec.restartPolicy == "OnFailure") and
             $state.terminated.exitCode == 0
        else (.metadata.deletionTimestamp | type == "string" and length > 0) and
             (.metadata.deletionGracePeriodSeconds | type == "number" and . > 0) and
             ((($state.running | type) == "object" and .status.containerStatuses[0].started != false)
              or ($state.terminated.exitCode | type) == "number")
        end
    ' >/dev/null
}

get_pod() {
    auth=/var/run/secrets/bucketfs
    token=$(cat "$auth/token") || return 1
    [ -n "$token" ] || return 1
    printf 'oauth2-bearer = "%s"\n' "$token" |
        curl --disable --config - --silent --fail --max-time 3 --noproxy '*' \
            --cacert "$auth/ca.crt" \
            "https://kubernetes.default.svc/api/v1/namespaces/$POD_NAMESPACE/pods/$POD_NAME"
}

finish() {
    trap '' TERM INT
    if [ "$1" = TERM ] && current; then
        # The kubelet publishes terminal Pod status after native sidecars stop
        # during deletion. For a gated workload, the exclusive lock below
        # supplies independent quiescence evidence while that status is stale.
        deadline=$(($(date +%s) + 15))
        while [ "$(date +%s)" -lt "$deadline" ]; do
            if pod=$(get_pod) && printf '%s' "$pod" | pod_finalization; then
                exec 9<"$gate/writers"
                flock -xn 9 && current && [ ! -e "$gate/ack/active" ] &&
                    [ "$(cat "$gate/ack/completed" 2>/dev/null)" = "$generation" ] || break
                printf '%s\n' "$generation" > "$gate/.seal"
                mv -T -- "$gate/.seal" "$gate/sealed"
                # Core holds the exclusive lock from admission through publication.
                exec 9<&-
                if bucketfs commit -f "$runtime/config"; then
                    wait "$daemon"
                    trap - 0
                    printf 'bucketfs-namespace: commit succeeded\n'
                    exit 0
                fi
                fail 'commit did not complete'
            fi
            sleep 1
        done
    fi
    exec 9<&-
    printf 'bucketfs-namespace: finalization or writer quiescence not verified; skipping commit\n' >&2
    kill -TERM "$daemon" 2>/dev/null || :
    wait "$daemon" 2>/dev/null || :
    exit 1
}

cleanup_only() {
    trap '' TERM INT
    # Only the generation-lock owner may revoke a live driver's readiness.
    if [ -f "$gate/started/plan" ]; then
        BUCKETFS_SHARED_NAMESPACE=cleanup bucketfs ||
            printf 'bucketfs-namespace: cleanup unverified; retain export for inspection\n' >&2
    else
        rm -f -- "$gate/ready"
    fi
}

serve() {
    for value in "${POD_NAME:-}" "${POD_NAMESPACE:-}"; do
        case $value in ''|*[!a-z0-9.-]*) fail 'invalid Pod name or namespace' ;; esac
    done
    umask 077
    install -d -m 0700 "$runtime"
    # Claim the shared Pod volume before any destructive preparation. A dead
    # FUSE generation cannot be safely reattached in a new mount namespace.
    if ! mkdir "$gate/started"; then
        cleanup_only
        fail 'this Pod already started a mount generation; use a fresh Pod'
    fi
    trap 'cleanup_only' 0
    chmod 0755 "$gate"
    mkdir -m 0711 "$gate/ack"
    chown 10002:10002 "$gate/ack"
    for name in writers enter leave; do
        : > "$gate/$name"
        chmod 0644 "$gate/$name"
    done
    if [ "${BUCKETFS_POD_ATTEMPT:-}" = 1 ]; then
        # The example requires a distinct final path component on every
        # writable prefix. Do not expand shell syntax or credential fields.
        awk -v uid="$generation" '
            /^[[:space:]]*workdir[[:space:]]*=/ {
                if ($0 !~ /^[[:space:]]*workdir[[:space:]]*=[[:space:]]*$/) {
                    if ($0 !~ /^[[:space:]]*workdir[[:space:]]*=[[:space:]]*\/[a-zA-Z0-9._\/-]+\/@POD_UID@$/) exit 1
                    sub(/@POD_UID@$/, uid)
                    found = 1
                }
            }
            { print }
            END { if (!found) exit 1 }
        ' /etc/bucketfs-secret/config > "$runtime/config" ||
            fail 'each writable attempt must end in /@POD_UID@'
    else
        install -m 0600 /etc/bucketfs-secret/config "$runtime/config"
    fi
    BUCKETFS_SHARED_NAMESPACE=1 bucketfs start -f "$runtime/config" &
    daemon=$!
    trap 'finish TERM' TERM
    trap 'finish INT' INT
    wait "$daemon" || :
    rm -f -- "$gate/ready"
    fail 'daemon exited; use a fresh Pod'
}

case $generation in ''|*[!0-9a-f-]*) fail 'invalid Pod UID' ;; esac
[ "${#generation}" -eq 36 ] || fail 'invalid Pod UID length'
case ${1:-} in
    serve) serve ;;
    observe) observe ;;
    ready) current ;;
    launch) shift; launch "$@" ;;
    check-finalization) pod_finalization ;;
    *) fail 'unknown namespace role' ;;
esac
