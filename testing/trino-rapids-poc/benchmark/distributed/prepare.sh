#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
# Stage only the benchmark overlay and launcher. The shared runtime remains read-only.
set -euo pipefail
archive=${1:?path to compiled engine overlay.tgz}
test -s "$archive"
here=$(cd "$(dirname "$0")" && pwd)
root=${RUNTIME:-/warehouse/runtime}
stage=${STAGE:-/tmp/distributed}
app=${APP:-/tmp/app}
prepare_node() {
    local pod=$1
    kubectl -n hpc-bench exec "$pod" -- bash -euc '
        test -x "$1/jdk/bin/javac"
        test -s "$1/cudf.jar"
        test -d "$1/lib"
        mkdir "$2" "$3"
    ' _ "$root" "$stage" "$app"
    kubectl -n hpc-bench exec -i "$pod" -- tar xzf - -C "$app" < "$archive"
    COPYFILE_DISABLE=1 tar czf - -C "$here" DistributedBench.java node.sh |
        kubectl -n hpc-bench exec -i "$pod" -- tar xzf - -C "$stage"
    kubectl -n hpc-bench exec "$pod" -- bash -euc '
        root=$1
        stage=$2
        cd "$3"
        test -e io/trino/server/testing/TestingTrinoServer.class
        test -s templates/q01.sql
        test -s templates/q99.sql
        cp=".:$root/cudf.jar:$root/lib/*"
        if [[ -e CudfBackend.java ]]; then
            "$root/jdk/bin/javac" --release 25 -proc:none -cp "$cp" -d . \
                Cudf*.java GpuOrcReader.java TransformConnectorPageSource.java HivePageSourceProvider.java \
                RapidsOrcPageSourceFactory.java OrcPageSourceFactory.java OrcStripePlan.java
        fi
        "$root/jdk/bin/javac" --release 25 -proc:none -cp "$cp" -d "$stage/classes" "$stage/DistributedBench.java"
    ' _ "$root" "$stage" "$app"
}

pids=()
for node in coordinator worker-1 worker-2; do
    prepare_node "trino-sf100-$node" &
    pids+=("$!")
done
rc=0
for pid in "${pids[@]}"; do
    wait "$pid" || rc=1
done
exit "$rc"
