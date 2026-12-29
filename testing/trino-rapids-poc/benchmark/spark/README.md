# Spark baseline for the Trino TPC-DS workload

Use an isolated Linux x86_64 process with one visible GPU and the same CPU limit as
the Trino run. Mount the same NFS PVC at `/warehouse`. The runner loads 24 unpartitioned
ORC directories under `/warehouse/metastore/sf100` as temporary views and checks
their column names against each table's `.trinoSchema`. It leaves the data unchanged.
All processes use Spark local mode, with one JVM and a Python driver. Stop other
engines before measuring so their caches, memory pools and GPU activity do not
overlap.

## Install

Provide Bash 5, Python 3.9–3.11, tar, GNU coreutils, curl or Debian apt-helper,
a CUDA 12 compatible NVIDIA driver and nvidia-smi. The installer downloads and
checks the SHA-256 digests of Corretto 17, PySpark 3.5.8 including Spark's JVM
distribution and the NVIDIA 26.04.2 Scala 2.12 CUDA 12 assembly. This assembly
includes a spark358 shim and its own cuDF libraries. Keep it separate from
the Trino process's cuDF classpath. See the [NVIDIA compatibility matrix](https://docs.nvidia.com/cudf-spark/26.04/getting-started/overview.html)
and [single-node configuration](https://docs.nvidia.com/cudf-spark/26.04/getting-started/on-premise.html).

From this directory, run the following commands. To stage without outbound
network access, populate the runtime directory with the three files named in
`install.sh` before running the installer.

```bash
export SPARK_RUNTIME=/tmp/spark-runtime
bash install.sh "$SPARK_RUNTIME"
export JAVA_HOME="$SPARK_RUNTIME/jdk" SPARK_HOME="$SPARK_RUNTIME/pyspark/deps"
python3 -B -m unittest -v test_benchmark
```

## Run

Use a fresh output path per invocation. If only the scripts are copied, pass
`--templates /path/to/tpcds` pointing at the 103 SQL files from
`testing/trino-benchmark-queries/src/main/resources/sql/trino/tpcds`.
To review the exact translations without Spark, use
`python3 benchmark.py --mode cpu --phase translate --output /tmp/sql-review`.
The translator handles the fixed templates' identifiers, decimal literals
and Trino's NULLS LAST ordering, including three implicit ascending lists.

```bash
export CORES=16 HEAP=32g SHUFFLE_PARTITIONS=64 GPU_TASKS=2
bash run.sh cpu /tmp/spark-analysis --phase analyze
bash run.sh cpu /tmp/spark-cpu --concurrency 1 --warmups 2 --rounds 5
bash run.sh gpu /tmp/spark-gpu --concurrency 1 --warmups 2 --rounds 5 --reference /tmp/spark-cpu/rows
```

Select a subset with `--queries q03 q14a q90` or a different scale with
`--tables /warehouse/metastore/sf10`. In concurrent runs, each iteration queues
one job per query on the same JVM. Iterations are separated by a barrier.
The CPU and GPU modes both enable ANSI SQL, use UTC and disable adaptive execution.
Each query's wall time includes planning and collection of all rows. It excludes
plan capture, validation and Spark startup. Warmups execute the same work.

## Interpret results

* `manifest.json` records versions, PID and arguments. `sql/` contains
  translated queries. `plans/` contains physical plan text and per-node SQL metrics
  after collection. Analysis alone produces logical plans and cannot establish
  GPU coverage.
* `results.jsonl` records every attempt, warmup status, timestamps, errors,
  CPU/GPU operators, row count, schema types and digests. Count only successful
  measured pairs with verified results when comparing performance. Placement
  classifies plan nodes and excludes common boundary wrappers. It cannot prove
  that each expression or task ran on the GPU. Review the plugin's explain logs
  and utilization trace for fallback. GPU runs fail if no measured GPU node is
  observed. Add `--require-all-gpu` to reject mixed and CPU plans too.
* `rows/qNN.jsonl` holds the first result as positional JSON arrays of strings
  or null, one per line. Reference and repeat checks distinguish exact order,
  changed order with preserved multiplicity and different values. Integers and
  decimals compare exactly. Only floats allow `--tolerance` (default 1e-9,
  relative and absolute). Different order, mismatch or a missing reference file
  causes a nonzero exit and needs investigation. Ties, LIMIT, decimal division
  and CHAR handling may differ across engines. Without `--reference`, the first
  result is explicitly unchecked.
* Sibling files `OUT.log`, `OUT.jvm.csv` and, for GPU runs, `OUT.gpu.csv`
  and `OUT.gpu.err` record Spark output and samples approximately every 100 ms.
  JVM CPU ticks and resident pages come from Linux procfs. Convert using
  `getconf CLK_TCK` and `getconf PAGESIZE`. GPU utilization, used MiB and watts
  cover the whole visible device. Exclude startup and warmup intervals using
  the query timestamps. For concurrent jobs these samples describe aggregate
  resource consumption. They cannot attribute shared costs to one query.

## SF100 compatibility checks

The 26.04.2 GPU reader produced wrong results on nine of the ten initial
queries against this Trino writer's ZSTD files. The launcher defaults to
GPU_ORC=false so Spark reads ORC on the CPU and can still offload joins,
aggregation, sorting and exchange to RAPIDS. The manifest records this setting.
Use GPU_ORC=true only to reproduce and diagnose the original GPU scan. Check the
physical plans and the CPU reference before comparing performance.

Spark and Trino infer different decimal precision and scale for some templates.
The translator explicitly casts three decimal averages in Q07 and Q27 to
DECIMAL(7,2) and the Q98 revenue ratio to DECIMAL(38,6) to match Trino's result
scale. Every translated SQL file is retained. Numeric and order differences
outside these template adjustments remain visible in the report.

## Check result scales independently

Run the packaged Sf100Types class in the Trino test JVM from the application
directory. Pass an output JSON file followed by the query names. It calls
DESCRIBE OUTPUT on the prepared statements. Compare that schema with the
raw Spark output to classify decimal-scale differences after the run.

```bash
python3 -B check_types.py --spark /tmp/validation/spark --reference /tmp/validation/cpu/rows \
    --types /tmp/types.json --output /tmp/decimal-diagnostics.csv
```

The diagnostic only rounds Spark decimal outputs with more fractional digits
than the corresponding Trino decimal type. It uses HALF_UP and checks for
overflow. Raw mismatches remain excluded from speed comparisons.

For a separate compatibility run, pass `--trino-types /path/to/types.json`
to the Spark launcher. It declares the decimal output scale in the DataFrame
projection and saves both schemas with the run. Five templates also require
intermediate type handling. Q44 casts AVG before ranking, Q54 rounds before
the integer cast, Q58 rounds both divisions, Q66 rounds before summing and
Q84 trims CHAR padding before concatenation. Keep compatibility runs in
their own output directory so the original results and timings remain intact.
