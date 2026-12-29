#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
set -euo pipefail
mode=${1:?expected cpu or gpu}
output=${2:?expected a new output directory}
shift 2
script=$(cd "$(dirname "$0")" && pwd)
runtime=${SPARK_RUNTIME:-/tmp/spark-runtime}
export JAVA_HOME=${JAVA_HOME:-$runtime/jdk}
export SPARK_HOME=${SPARK_HOME:-$runtime/pyspark/deps}
export SPARK_LOCAL_IP=${SPARK_LOCAL_IP:-127.0.0.1}
export PYSPARK_PYTHON=${PYSPARK_PYTHON:-python3}
export PYSPARK_PIN_THREAD=true
cores=${CORES:-16}
gpu=()
case "$mode" in
    gpu)
        test -s "$runtime/rapids.jar"
        gpu=(--jars "$runtime/rapids.jar"
            --conf spark.plugins=com.nvidia.spark.SQLPlugin
            --conf spark.rapids.sql.enabled=true
            --conf spark.rapids.sql.format.orc.read.enabled=${GPU_ORC:-false}
            --conf spark.rapids.sql.explain=ALL
            --conf spark.rapids.sql.concurrentGpuTasks=${GPU_TASKS:-2})
        ;;
    cpu) ;;
    *) echo "Expected cpu or gpu" >&2; exit 2 ;;
esac
if [[ -e "$output" ]]; then
    echo "$output already exists" >&2
    exit 2
fi
mkdir -p "$(dirname "$output")"
"$SPARK_HOME/bin/spark-submit" --master "local[$cores]" --driver-memory "${HEAP:-32g}" \
    --conf "spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=$cores" \
    --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions="${SHUFFLE_PARTITIONS:-64}" \
    --conf spark.sql.ansi.enabled=true --conf spark.sql.session.timeZone=UTC \
    --conf spark.sql.adaptive.enabled=false \
    "${gpu[@]}" "$script/benchmark.py" --mode "$mode" --output "$output" "$@" >"$output.log" 2>&1 &
pid=$!
if [[ $mode == gpu ]]; then
    nvidia-smi --query-gpu=timestamp,index,utilization.gpu,memory.used,power.draw \
        --format=csv,noheader,nounits -lms 100 >"$output.gpu.csv" 2>"$output.gpu.err" &
    monitor=$!
    trap 'kill "$monitor" 2>/dev/null || true' EXIT
fi
if [[ -d /proc/$pid ]]; then
    echo 'epoch_s,user_ticks,system_ticks,rss_pages' >"$output.jvm.csv"
    while read -ra fields 2>/dev/null <"/proc/$pid/stat"; do
        echo "${EPOCHREALTIME},${fields[13]},${fields[14]},${fields[23]}"
        sleep 0.1
    done >>"$output.jvm.csv"
fi
wait "$pid"
