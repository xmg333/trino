#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
set -euo pipefail
role=${1:?coordinator or worker}
mode=${2:?cpu, gpu or strict}
out=${3:?absolute path to a new output directory}
[[ "$out" = /* && ! -e "$out" ]] || { echo "Expected unused absolute output path" >&2; exit 2; }
case "$mode" in cpu|gpu|strict) ;; *) exit 2 ;; esac
root=${RUNTIME:-/tmp}
app=${APP:-$root/app}
base=$(cd "$(dirname "$0")" && pwd)
export PATH="$root/jdk/bin:$PATH"
export LD_LIBRARY_PATH="/usr/local/cuda/lib64:${LD_LIBRARY_PATH:-}"
export TZ=UTC
case "$role" in
    coordinator) cores=${CORES:-4}; heap=${HEAP:-8g};;
    worker) cores=${CORES:-16}; heap=${HEAP:-32g}; : "${DISCOVERY_URI:?}";;
    *) exit 2;;
esac
mkdir -p "$(dirname "$out")"
classes=${BENCH_CLASSES:-$base/classes}
cp="$app:$root/cudf.jar:$root/lib/*"
if [[ ! -s "$classes/io/trino/rapids/DistributedBench.class" || "$base/DistributedBench.java" -nt "$classes/io/trino/rapids/DistributedBench.class" ]]; then
    mkdir -p "$classes"
    javac --release 25 -proc:none -cp "$cp" -d "$classes" "$base/DistributedBench.java"
fi
# The test app normally lists TrackingBackend first. Use the production provider
# for these separate JVMs and avoid sharing its in-process test counters.
mkdir -p "$classes/META-INF/services"
echo io.trino.rapids.CudfBackend > "$classes/META-INF/services/io.trino.operator.RapidsBackend"
cd "$app"
java -Xmx"$heap" -XX:ActiveProcessorCount="$cores" \
    -Dbench.address="${POD_IP:?}" -Dbench.peers="${BENCH_PEERS:-$POD_IP}" -Dbench.node="${POD_NAME:?}" -Dbench.port="${PORT:-8080}" \
    -Dbench.threads="$cores" -Dbench.concurrency="${TASK_CONCURRENCY:-16}" \
    -Dbench.discovery="${DISCOVERY_URI:-}" -Dwarehouse="${WAREHOUSE:-/warehouse}" \
    -Dtrino.rapids.pool-bytes=17179869184 -Dtrino.rapids.pool-limit-bytes=68719476736 \
    -Dtrino.rapids.pinned-bytes=536870912 -Dtrino.rapids.stripe-cache-bytes="${CACHE_BYTES:-0}" \
    --enable-native-access=ALL-UNNAMED --add-modules=jdk.incubator.vector \
    -cp "$classes:$cp" io.trino.rapids.DistributedBench "$@" >"$out.log" 2>&1 &
pid=$!
monitor=
trap 'if [[ -n "$monitor" ]]; then kill "$monitor" 2>/dev/null || true; fi' EXIT
trap 'kill "$pid" 2>/dev/null || true' TERM INT
if [[ "$role" = worker ]] && command -v nvidia-smi >/dev/null; then
    nvidia-smi --query-gpu=timestamp,index,utilization.gpu,memory.used,power.draw \
        --format=csv,noheader,nounits -lms 100 >"$out.gpu.csv" 2>"$out.gpu.err" &
    monitor=$!
fi
if [[ -d /proc/$pid ]]; then
    echo 'epoch_s,user_ticks,system_ticks,rss_pages' >"$out.jvm.csv"
    while read -ra fields 2>/dev/null <"/proc/$pid/stat"; do
        echo "${EPOCHREALTIME},${fields[13]},${fields[14]},${fields[23]}"
        sleep 0.1
    done >>"$out.jvm.csv"
fi
wait "$pid"
