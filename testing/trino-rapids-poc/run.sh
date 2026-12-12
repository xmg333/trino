#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
classpath="target/test-classes:target/classes:$(cat target/classpath.txt)"
case "${1:-}" in
    reference|gpu|auto) ;;
    *) echo "Usage: bash run.sh reference|gpu|auto" >&2; exit 2 ;;
esac
exec java --enable-native-access=ALL-UNNAMED --add-modules=jdk.incubator.vector -cp "$classpath" io.trino.rapids.SqlSmoke "$1"
