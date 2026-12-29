#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
# Execute one isolated JVM per configuration on the same worker. Never overlap arms.
set -euo pipefail
out=${1:?new absolute result directory}
suite=${2:-core}
[[ $out == /* && ! -e $out ]] || { echo 'Expected a fresh absolute output path' >&2; exit 2; }
root=${RUNTIME:-/tmp}
app=${APP:-$root/app}
export APP=$app RUNTIME=$root SPLIT_SIZE=${SPLIT_SIZE:-512MB} QUERY_MEMORY=${QUERY_MEMORY:-16GB}
export GPU_ORC=${GPU_ORC:-false}
warmups=${WARMUPS:-2}
rounds=${ROUNDS:-5}
read -ra levels <<< "${LEVELS:-1 4 8}"
read -ra arms <<< "${ARMS:-cpu legacy gpu spark}"
names=(q03 q07 q19 q27 q42 q52 q55 q73 q96 q98)
case "$suite" in
    core) ;;
    all)
        names=()
        for sql in "$app"/templates/q*.sql; do
            name=${sql##*/}
            names+=("${name%.sql}")
        done
        [[ ${#names[@]} -eq 103 ]] || { echo 'Missing SQL templates' >&2; exit 2; }
        ;;
    *) echo 'Expected core or all' >&2; exit 2 ;;
esac
[[ ${arms[0]} == cpu ]] || { echo 'Run CPU first for reference results' >&2; exit 2; }
mkdir -p "$out"
printf 'suite=%s\nwarmups=%s\nrounds=%s\nsplit=%s\nqueryMemory=%s\ngpuOrc=%s\n' \
    "$suite" "$warmups" "$rounds" "$SPLIT_SIZE" "$QUERY_MEMORY" "$GPU_ORC" >"$out/config.txt"
printf 'arm,concurrency,start_s,end_s,status\n' >"$out/status.csv"
failure=0
for concurrency in "${levels[@]}"; do
    dir="$out/c$concurrency"
    mkdir "$dir"
    inputs=()
    for mode in "${arms[@]}"; do
        start=$SECONDS
        echo "$(date -u) $suite $mode concurrency=$concurrency"
        rc=0
        case "$mode" in
            cpu|legacy|gpu)
                bash "$app/run.sh" "$mode" "$dir/$mode" "$warmups" "$rounds" "$concurrency" "${names[@]}" || rc=$?
                ;;
            spark)
                bash "$app/spark/run.sh" gpu "$dir/spark" --templates "$app/templates" --queries "${names[@]}" \
                    --reference "$dir/cpu/rows" --warmups "$warmups" --rounds "$rounds" --concurrency "$concurrency" || rc=$?
                ;;
            *) echo "Unknown arm $mode" >&2; exit 2 ;;
        esac
        echo "$mode,$concurrency,$start,$SECONDS,$rc" >>"$out/status.csv"
        if (( rc != 0 )); then failure=1; fi
        inputs+=("--$mode" "$dir/$mode")
    done
    python3 -B "$app/report.py" "${inputs[@]}" --queries "${names[@]}" --rounds "$rounds" --output "$dir/report" --strict || failure=1
    if [[ -s "$dir/report/summary.csv" ]]; then
        python3 -B "$app/dashboard.py" --report "$dir/report" --output "$dir/report/dashboard.html"
    fi
done
exit "$failure"
