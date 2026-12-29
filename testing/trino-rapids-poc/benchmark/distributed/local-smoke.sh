#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
# Three independent loopback JVMs. Reuses existing, read-only Hive ORC tables.
set -euo pipefail
: "${WAREHOUSE:?local warehouse containing metastore/sf100}"
: "${APP:?compiled benchmark overlay with templates/}"
: "${RUNTIME:?runtime with jdk, lib and cudf.jar}"
out=${1:?new absolute output directory}
shift
if [[ $# == 0 ]]; then
    set -- q03
fi
[[ "$out" = /* ]] || exit 2
mkdir "$out"
here=$(cd "$(dirname "$0")" && pwd)
export BENCH_CLASSES="$out/classes"
export POD_IP=127.0.0.1
export HEAP=${HEAP:-2g} CORES=${CORES:-2} TASK_CONCURRENCY=${TASK_CONCURRENCY:-2}
base=${BASE_PORT:-19080}
export DISCOVERY_URI="http://127.0.0.1:$base"
coord=trino-sf100-coordinator
workers=()
stop_workers() {
    for n in 1 2; do
        local worker="$out/trino-sf100-worker-$n/worker"
        if [[ -d "$worker" ]]; then touch "$worker/stop"; fi
    done
}
trap stop_workers EXIT
POD_NAME="$coord" PORT="$base" bash "$here/node.sh" coordinator cpu "$out/$coord/coordinator" \
    "${WARMUPS:-1}" "${ROUNDS:-2}" "${CONCURRENCY:-1}" "$@" &
pid=$!
for attempt in {1..120}; do
    if [[ -s "$out/$coord/coordinator/node.json" ]]; then break; fi
    if ! kill -0 "$pid" 2>/dev/null || [[ $attempt -eq 120 ]]; then
        tail -40 "$out/$coord/coordinator.log"
        exit 1
    fi
    sleep 1
done
for n in 1 2; do
    name="trino-sf100-worker-$n"
    POD_NAME="$name" PORT=$((base + n)) bash "$here/node.sh" worker cpu "$out/$name/worker" &
    workers+=("$!")
done
rc=0
wait "$pid" || rc=1
stop_workers
for worker in "${workers[@]}"; do
    wait "$worker" || rc=1
done
trap - EXIT
for file in queries.jsonl rows; do
    ln -s "$coord/coordinator/$file" "$out/$file"
done
python3 -B "$here/resources.py" "$out"
exit "$rc"
