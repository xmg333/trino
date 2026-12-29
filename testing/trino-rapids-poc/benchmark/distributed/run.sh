#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
# Execute on three already prepared pods, then copy the outputs to a fresh local directory.
set -euo pipefail
mode=${1:?cpu, gpu or strict}
out=${2:?new local output directory}
warmups=${3:?warmup rounds}
rounds=${4:?measurement rounds}
concurrency=${5:?concurrent queries}
shift 5
case "$mode" in cpu|gpu|strict) ;; *) exit 2;; esac
root=${RUNTIME:-/warehouse/runtime}
stage=${STAGE:-/tmp/distributed}
app=${APP:-/tmp/app}
cache=${CACHE_BYTES:-0}
[[ $cache =~ ^[0-9]+$ ]] || { echo "Expected CACHE_BYTES in bytes" >&2; exit 2; }
if [[ $mode == cpu && $cache != 0 ]]; then
    echo "The CPU comparison requires CACHE_BYTES=0" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
if [[ $# == 0 ]]; then
    templates="$here/../templates"
    if [[ ! -d "$templates" ]]; then
        templates="$here/../../../trino-benchmark-queries/src/main/resources/sql/trino/tpcds"
    fi
    for sql in "$templates"/q*.sql; do
        file=${sql##*/}
        set -- "$@" "${file%.sql}"
    done
    [[ $# == 103 ]] || { echo 'Expected the 103 repository SQL templates' >&2; exit 2; }
fi
mkdir "$out"
remote="/tmp/sf100-$mode-$(date +%s)-$$"
echo "$remote" > "$out/remote.txt"
coord=trino-sf100-coordinator
nodes=(trino-sf100-worker-1 trino-sf100-worker-2)
discovery="http://$(kubectl -n hpc-bench get pod "$coord" -o jsonpath='{.status.podIP}'):8080"
peers=
for node in "$coord" "${nodes[@]}"; do
    ip=$(kubectl -n hpc-bench get pod "$node" -o jsonpath='{.status.podIP}')
    test -n "$ip"
    peers="${peers:+$peers,}$ip"
done
workers=()

launch_node() {
    local pod=$1 role=$2
    shift 2
    kubectl -n hpc-bench exec "$pod" -- env "DISCOVERY_URI=$discovery" "BENCH_PEERS=$peers" "RUNTIME=$root" "APP=$app" \
        "CACHE_BYTES=$cache" \
        bash "$stage/node.sh" "$role" "$mode" "$remote/$role" "$@"
}

stop_workers() {
    local node
    for node in "${nodes[@]}"; do
        kubectl -n hpc-bench exec "$node" -- bash -c 'if test -d "$1"; then touch "$1/stop"; fi' \
            _ "$remote/worker" || true
    done
}
trap stop_workers EXIT
launch_node "$coord" coordinator "$warmups" "$rounds" "$concurrency" "$@" &
coordinator_pid=$!
for attempt in {1..120}; do
    if kubectl -n hpc-bench exec "$coord" -- test -s "$remote/coordinator/node.json" 2>/dev/null; then
        break
    fi
    if ! kill -0 "$coordinator_pid" 2>/dev/null || [[ $attempt -eq 120 ]]; then
        kubectl -n hpc-bench exec "$coord" -- tail -60 "$remote/coordinator.log" >&2
        exit 1
    fi
    sleep 1
done
for node in "${nodes[@]}"; do
    launch_node "$node" worker &
    workers+=("$!")
done
rc=0
wait "$coordinator_pid" || rc=1
stop_workers
for pid in "${workers[@]}"; do
    wait "$pid" || rc=1
done
trap - EXIT

for node in "$coord" "${nodes[@]}"; do
    dest="$out/$node"
    mkdir "$dest"
    kubectl -n hpc-bench exec "$node" -- tar czf - -C "$remote" . | tar xzf - -C "$dest" || rc=1
done
for file in queries.jsonl rows; do
    if [[ -e "$out/$coord/coordinator/$file" ]]; then
        ln -s "$coord/coordinator/$file" "$out/$file"
    fi
done
if [[ -f "$out/queries.jsonl" ]]; then
    python3 -B "$here/resources.py" "$out" || rc=1
fi
exit "$rc"
