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
    awk -v uid="$generation" -v view="$1" '
        FNR == NR {
            if (FNR == 1) { if ($0 != uid) bad = 1; next }
            if (NF != 5 || $2 in kind || $5 !~ /^[1-9][0-9]*$/) bad = 1
            kind[$2] = $1
            device[$2] = $3
            root[$2] = $4
            master[$2] = "master:" $5
            next
        }
        $5 == "/bucketfs" || index($5, "/bucketfs/") == 1 {
            path = $5
            if (!(path in kind) || seen[path]++ || (view == "drained" && path != "/bucketfs")) {
                bad = 1; next
            }
            actual_id[path] = $1
            parent[path] = $2
            if ($3 != device[path] || $4 != root[path]) bad = 1
            has_master = 0
            shared = 0
            for (i = 7; i <= NF && $i != "-"; i++) {
                if ($i == master[path]) has_master = 1
                if ($i ~ /^shared:/) shared = 1
            }
            if (!has_master || shared || i + 3 > NF) bad = 1
            type = $(i + 1)
            if (kind[path] == "root" && path == "/bucketfs" && type == "tmpfs") {
                if ($6 !~ /(^|,)ro(,|$)/) bad = 1
            } else if (kind[path] == "fuse" && type == "fuse.bucketfs") {
                if ($6 !~ /(^|,)ro(,|$)/ || $(i + 3) !~ /(^|,)allow_other(,|$)/ ||
                    $(i + 3) !~ /(^|,)default_permissions(,|$)/) bad = 1
            } else if (kind[path] == "native" && (type == "ext4" || type == "xfs")) {
                if ($6 !~ /(^|,)rw(,|$)/) bad = 1
            } else bad = 1
        }
        END {
            if (kind["/bucketfs"] != "root" || !seen["/bucketfs"]) bad = 1
            for (p in kind) {
                if (view == "drained") continue
                if (!seen[p]) bad = 1
                if (kind[p] == "fuse" && parent[p] != actual_id["/bucketfs"]) bad = 1
                if (kind[p] == "native") {
                    split(p, pieces, "/")
                    bucket = "/bucketfs/" pieces[3]
                    if (kind[bucket] != "fuse" || parent[p] != actual_id[bucket]) bad = 1
                }
            }
            exit bad ? 1 : 0
        }
    ' "$gate/mounts" /proc/self/mountinfo
}

current() {
    [ ! -e "$gate/sealed" ] && [ "$(cat "$gate/ready" 2>/dev/null)" = "$generation" ] &&
        changed=$(stat -c %Y "$gate/ready" 2>/dev/null) &&
        now=$(date +%s) && [ "$now" -ge "$changed" ] && [ "$((now - changed))" -le 5 ]
}

observe() {
    trap 'exit 0' TERM INT
    umask 077
    while ! { [ -s "$gate/mounts" ] && view_matches mounted; }; do sleep 1; done
    printf '%s\n' "$generation" > "$gate/ack/.seen"
    mv -T -- "$gate/ack/.seen" "$gate/ack/seen"
    printf 'bucketfs-namespace: observer verified mounted generation %s\n' "$generation"
    while ! { [ "$(cat "$gate/unmounted" 2>/dev/null)" = "$generation" ] &&
        view_matches drained; }; do sleep 1; done
    printf '%s\n' "$generation" > "$gate/ack/.drained"
    mv -T -- "$gate/ack/.drained" "$gate/ack/drained"
    printf 'bucketfs-namespace: observer verified empty export %s\n' "$generation"
    # Native sidecars stop in reverse order. Stay up until the driver exits.
    while :; do sleep 1; done
}

stop_workload() {
    # The workload normally has its own process group. The PID fallback also
    # covers TERM arriving before setsid ran.
    kill -TERM "-$workload" 2>/dev/null || kill -TERM "$workload" 2>/dev/null || :
}

launch() {
    [ "$#" -gt 0 ] || fail 'workload command required'
    # Propagation can lag in this particular consumer even when the peer is ready.
    for delay in 1 1 1 1 1; do
        current && view_matches mounted && break
        sleep "$delay"
    done
    exec 9<"$gate/writers"
    flock -sn 9 && current && view_matches mounted || fail 'mount generation is unavailable'
    printf 'bucketfs-namespace: workload entering verified generation %s\n' "$generation"
    setsid -- "$@" &
    workload=$!
    generation_lost=0
    trap 'stop_workload' TERM INT
    trap 'generation_lost=1' USR1
    (
        exec 9<&-
        while kill -0 "$workload" 2>/dev/null; do
            if ! current || ! view_matches mounted; then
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
    kill "$watcher" 2>/dev/null || :
    wait "$watcher" 2>/dev/null || :
    # Leave no children of a completed command writing in the same group.
    kill -KILL "-$workload" 2>/dev/null || :
    [ "$generation_lost" -eq 0 ] || exit 1
    exit "$status"
}

pod_finalization() {
    jq -e --arg uid "$generation" '
        def terminated:
            (.spec.containers | map(.name) | sort) as $names |
            ($names | length) > 0 and
            (.status.containerStatuses | type == "array") and
            (.status.containerStatuses | map(.name) | sort) == $names and
            all(.status.containerStatuses[]; (.state.terminated.exitCode | type) == "number");
        def gated:
            (.spec.containers | length) > 0 and
            ((.spec.ephemeralContainers // []) | length) == 0 and
            any(.spec.initContainers[]?; .name == "bucketfs" and
                any(.volumeMounts[]?; .name == "gate" and .mountPath == "/run/bucketfs-gate")) and
            all(.spec.containers[];
                .command[0:3] == ["/bin/sh", "/launch/namespace.sh", "launch"] and
                any(.volumeMounts[]?; .name == "gate" and .mountPath == "/run/bucketfs-gate" and
                    .readOnly == true and .subPath == null and .subPathExpr == null));
        .metadata.uid == $uid and
        if any(.metadata.ownerReferences[]?;
            .controller == true and .kind == "Job" and .apiVersion == "batch/v1")
        then (.spec.restartPolicy == "Never" or .spec.restartPolicy == "OnFailure") and
             terminated and
             all(.status.containerStatuses[]; .state.terminated.exitCode == 0)
        else (.metadata.deletionTimestamp | type == "string" and length > 0) and
             (.metadata.deletionGracePeriodSeconds | type == "number" and . > 0) and
             (terminated or gated)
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
                flock -xn 9 || break
                printf '%s\n' "$generation" > "$gate/.seal"
                mv -T -- "$gate/.seal" "$gate/sealed"
                # Core holds the exclusive lock from admission through publication.
                exec 9<&-
                if bucketfs commit -f "$runtime/config"; then
                    wait "$daemon"
                    printf 'bucketfs-namespace: commit succeeded\n'
                    exit 0
                fi
                fail 'commit did not complete'
            fi
            sleep 1
        done
    fi
    printf 'bucketfs-namespace: finalization or writer quiescence not verified; skipping commit\n' >&2
    kill -TERM "$daemon" 2>/dev/null || :
    wait "$daemon" 2>/dev/null || :
    exit 1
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
        rm -f -- "$gate/ready"
        fail 'this Pod already started a mount generation; use a fresh Pod'
    fi
    trap 'rm -f -- "$gate/ready"' 0
    chmod 0755 "$gate"
    mkdir -m 0700 "$gate/ack"
    chown 10002:10002 "$gate/ack"
    : > "$gate/writers"
    chmod 0644 "$gate/writers"
    install -m 0600 /etc/bucketfs-secret/config "$runtime/config"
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
