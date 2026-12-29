#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
set -euo pipefail
if [[ $# -ne 4 || ( $2 != load && $2 != verify ) ]]; then
    echo "Usage: kubernetes.sh namespace load|verify new-results-directory lib-directory" >&2
    exit 2
fi
namespace=$1
mode=$2
output=$3
lib=$(cd "$4" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
pod=trino-load-sf100
kubectl -n "$namespace" wait --for=condition=Ready "pod/$pod" --timeout=300s
mkdir "$output"
remote=$(kubectl -n "$namespace" exec "$pod" -- mktemp -d)
echo "Pod staging directory $remote"
COPYFILE_DISABLE=1 tar czf - -C "$here" Sf100Load.java checksum.sql run.sh |
    kubectl -n "$namespace" exec -i "$pod" -- tar xzf - -C "$remote"
kubectl -n "$namespace" exec "$pod" -- mkdir "$remote/lib"
COPYFILE_DISABLE=1 tar czf - -C "$lib" . |
    kubectl -n "$namespace" exec -i "$pod" -- tar xzf - -C "$remote/lib"
kubectl -n "$namespace" exec "$pod" -- bash "$remote/run.sh" "$mode" /warehouse "$remote/out" "$remote/lib" \
    2>&1 | tee "$output/load.log"
kubectl -n "$namespace" exec "$pod" -- tar czf - -C "$remote/out" tables.csv checksums.csv queries.sql |
    tar xzf - -C "$output"
python3 "$here/check.py" "$output"
