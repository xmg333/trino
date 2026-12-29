# Staging a benchmark overlay

Run from the checkout root with JDK 25+, Python 3.9+ and local Git history
containing the baseline revision `7dcd773c73beefe3faf6470a90216b3f7db734da`.
The packaging script reads the current compiled engine and sources, and
writes a new tarball locally. It neither submits jobs nor copies files to Pods.

```bash
./mvnw -pl core/trino-main -am compile -DskipTests -Dair.check.skip-all=true
bash testing/trino-rapids-poc/benchmark/package.sh /tmp/overlay.tgz
```

The archive includes the selected Trino classes, Hive and provider Java sources,
two separate provider revisions, service descriptors, 103 SQL templates,
standalone and distributed launchers, Spark scripts and the comparison script.
It excludes the JDK, jars, test data, credentials and benchmark outputs.

## Inputs on the benchmark machine

* A compatible Linux JDK 25 under `RUNTIME/jdk`, cuDF 26.12.0 CUDA 12
  classifier at `RUNTIME/cudf.jar` and all jars in `RUNTIME/lib/` for the
  matching 485-SNAPSHOT baseline. Include the original Trino engine with
  RapidsBackend, its testing dependencies, Hive and transitive jars. The
  overlay takes classpath precedence over these baseline jars. Mixing versions
  can break class loading or the worker protocol.
* Read-only NFS PVC at `/warehouse` containing the Hive file metastore,
  table metadata and 24 ORC tables at `/warehouse/metastore/sf100/`.
  The staged comparison environment stores the runtime separately under
  `/warehouse/runtime` on this PVC. Use local writable space for compiled
  classes, JVM temporary files and results.
* For GPU measurements use the CUDA 12 native libraries, a compatible driver,
  a visible full GPU and nvidia-smi. JVM and GPU tracing use Bash 5 and Linux
  procfs. Provide the same CPU and memory constraints to both arms.

## Standalone staging

[The single-worker Pod](trino/pod.yaml) requests a full A800 from the benchmark
queue with 16 CPU cores and 64 GiB of host memory. The Volcano vGPU memory
units are cluster specific. Verify a single visible 81,920 MiB device with
nvidia-smi. The NFS volume is read-only during query runs. This CUDA base
image also needs Python 3 for Spark and reporting.


Transfer the tarball to the authorized benchmark Pod as `/tmp/overlay.tgz`.
Use a fresh local runtime directory. When the dependency files already exist
under `/tmp`, omit the symlinks and set `RUNTIME=/tmp`.

```bash
set -euo pipefail
export RUNTIME=/tmp/sf100
mkdir "$RUNTIME" "$RUNTIME/app" "$RUNTIME/baseline"
for file in jdk cudf.jar lib; do ln -s "/warehouse/runtime/$file" "$RUNTIME/$file"; done
tar xzf /tmp/overlay.tgz -C "$RUNTIME/app"
cd "$RUNTIME/app"
cp="$RUNTIME/cudf.jar:$RUNTIME/lib/*"
"$RUNTIME/jdk/bin/javac" --release 25 -proc:none -cp ".:$cp" -d . *.java
baseline="$RUNTIME/baseline"
mkdir -p "$baseline/io/trino/server/testing" "$baseline/META-INF/services"
cp io/trino/server/testing/TestingTrinoServer*.class "$baseline/io/trino/server/testing/"
cp META-INF/services/io.trino.operator.RapidsBackend "$baseline/META-INF/services/"
"$RUNTIME/jdk/bin/javac" --release 25 -proc:none -cp "$baseline:$cp" -d "$baseline" \
    Sf100Bench.java baseline-src/*.java
bash run.sh cpu /tmp/sf100-cpu 1 2 1 q03 q07
bash run.sh legacy /tmp/sf100-legacy 1 2 1 q03 q07
bash run.sh gpu /tmp/sf100-gpu 1 2 1 q03 q07
```

To run the full suite, pass every template name explicitly to the standalone
launcher in place of `q03 q07`. Arguments before the query list are the
mode, fresh absolute output path, warmup count, measured rounds and concurrency.
The CPU and legacy arms run the baseline code with the same test server
thread configuration. The GPU arm runs the patched engine in AUTO mode.
Preserve sibling `.jvm.csv`, `.gpu.csv`, `.gpu.err` and `.log` files
when collecting results.

For distributed staging, use [distributed/README.md](distributed/README.md)
with this same tarball. For Spark, see [spark/README.md](spark/README.md).
When running from an extracted overlay, pass `--templates "$RUNTIME/app/templates"`
to the Spark launcher. Its Python, Java 17 and cuDF dependencies are separate.

```bash
python3 -B report.py --cpu /tmp/sf100-cpu --legacy /tmp/sf100-legacy --gpu /tmp/sf100-gpu \
    --queries q03 q07 --rounds 2 --output /tmp/sf100-report --strict
```

Omit `--queries` for the complete suite. Add `--spark /path/to/spark-output`
when available. Pairing requires matching concurrency and fully checked results.

## Repeatable runs

The packaged matrix launcher starts the engines one at a time and records
errors, raw rows, samples and validated comparisons for each concurrency.
It uses 512 MB splits, a 16 GB per-node query limit, two warmups and five
measured rounds by default. Each engine starts in a new process. The NFS and
Linux page caches are shared across runs. No host-wide cache flush is issued.

```bash
export RUNTIME=/tmp/sf100 SPARK_RUNTIME=/tmp/spark-runtime
bash "$RUNTIME/app/matrix.sh" /tmp/core-matrix core
LEVELS=1 WARMUPS=0 ROUNDS=1 bash "$RUNTIME/app/matrix.sh" /tmp/all-validation all
```

Use `all` without the environment overrides for all 103 queries and the full
repetition schedule. Check remaining Pod lifetime and free storage before
launching long runs. Set ARMS to a space-separated subset starting with cpu.
The optional stripe cache is disabled unless CACHE_BYTES is set.

## Full-suite regression comparison

Use separate immutable overlays for the previous engine and the candidate.
Keep the same standalone Pod, warehouse, JVM heap, task concurrency, 512 MB
splits and 16 GB per-node query limit. Run arms sequentially in fresh JVMs.
For each arm, expand the sorted list of all 103 template names and pass
`0 1 1` for warmup, rounds and concurrency. Set `CACHE_BYTES=0` for CPU and
direct arms and `CACHE_BYTES=51539607552` for the adaptive cache arms.
Retain resource samples next to each run directory. The strict planning check
can exit with a nonzero status. Preserve its errors and verify that all
103 templates were attempted before generating a report.

Run these checks in the candidate application's directory after compiling
the overlay. Each smoke test runs in its own JVM on the assigned GPU.

```bash
cp=".:$RUNTIME/cudf.jar:$RUNTIME/lib/*"
for class in ExpressionSmoke CudfFinalSmoke HashJoinSmoke ColumnarExchangeSmoke; do
    "$RUNTIME/jdk/bin/java" -ea --enable-native-access=ALL-UNNAMED --add-modules=jdk.incubator.vector \
        -Dtrino.rapids.pool-bytes=1073741824 -Dtrino.rapids.pool-limit-bytes=4294967296 \
        -cp "$cp" "io.trino.rapids.$class" gpu
done
```

Use the candidate benchmark tools to compare one complete pass per arm.

```bash
python3 -B suite.py --cpu runs/cpu --previous runs/previous --previous-cache runs/previous-cache \
    --direct runs/direct --cache runs/cache --strict runs/strict --output results
```

The summary requires matching ordered rows, the same SQL sequence and
at least 98% sampling coverage for each measured arm. Validation includes
row counts and SHA-256 of the original ordered JSON lines. Device counters
are collected per query only at concurrency one. The GPU final aggregate
input count can coexist with CPU fallback rows for the same query. Distinct
probe rows form a subset of total hash probe rows. Exchange counters separate
full column movement, local hash computation and the host assignment path.
