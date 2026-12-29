#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
set -euo pipefail
if [[ $# -ne 4 ]]; then
    echo "Usage: run.sh load|verify|smoke warehouse new-results-directory lib-directory" >&2
    exit 2
fi
mode=$1
warehouse=$(cd "$2" && pwd)
out=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
lib=$(cd "$4" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT
cd "$here"
javac --release 25 -proc:none -cp "$lib/*" -d "$classes" Sf100Load.java
java -Xmx"${HEAP:-32g}" -XX:ActiveProcessorCount="${CORES:-24}" \
    --enable-native-access=ALL-UNNAMED --add-modules=jdk.incubator.vector \
    -cp "$classes:$lib/*" Sf100Load "$mode" "$warehouse" "$out"
