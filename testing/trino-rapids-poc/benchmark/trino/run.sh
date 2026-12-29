#!/usr/bin/env bash
set -euo pipefail
mode=$1
output=$2
test ! -e "$output"
mkdir -p "$(dirname "$output")"
root=${RUNTIME:-/tmp}
app=${APP:-$root/app}
cd "$app"
export PATH="$root/jdk/bin:$PATH"
export LD_LIBRARY_PATH="/usr/local/cuda/lib64:${LD_LIBRARY_PATH:-}"
cp=".:$root/cudf.jar:$root/lib/*"
if [[ $mode == legacy || $mode == cpu ]]; then
    cp="$root/baseline:$root/cudf.jar:$root/lib/*"
fi
nvidia-smi --query-gpu=timestamp,index,utilization.gpu,memory.used,power.draw --format=csv,noheader,nounits -lms 100 >"$output.gpu.csv" 2>"$output.gpu.err" &
monitor=$!
trap 'kill "$monitor" 2>/dev/null || true' EXIT
java -Xmx32g -XX:ActiveProcessorCount=16 -Dbenchmark.split-size="${SPLIT_SIZE:-64MB}" \
    -Dbenchmark.memory-per-node="${QUERY_MEMORY:-}" -Dbenchmark.filter-wait="${FILTER_WAIT:-0s}" \
    -Dtrino.rapids.stripe-cache-bytes="${CACHE_BYTES:-0}" -Dtrino.rapids.pool-bytes=17179869184 -Dtrino.rapids.pool-limit-bytes=68719476736 -Dtrino.rapids.pinned-bytes=536870912 \
    --enable-native-access=ALL-UNNAMED --add-modules=jdk.incubator.vector \
    -cp "$cp" io.trino.rapids.Sf100Bench "$@" >"$output.log" 2>&1 &
pid=$!
echo 'epoch_s,user_ticks,system_ticks,rss_pages' >"$output.jvm.csv"
while read -ra fields 2>/dev/null <"/proc/$pid/stat"; do
    echo "${EPOCHREALTIME},${fields[13]},${fields[14]},${fields[23]}"
    sleep 0.1
done >>"$output.jvm.csv"
wait "$pid"
