# Materialize and verify TPC-DS SF100 on NFS

The CPU loader starts an embedded Trino server with the Hive and TPC-DS plugins from
this checkout. It writes 24 unpartitioned tables to a dedicated NFS PVC. Point the
[Trino](../trino/run.sh) and [Spark](../spark/README.md) benchmarks at the same
read-only volume once validation has finished. The loader does not install the
benchmark runtimes.

## Build and test locally

Run from the repository root with JDK 25, Bash, tar and Python 3. Use a new
dependency directory each time to avoid mixing Trino versions. Rebuild
`trino-main` from this branch so the test server honors the worker thread limit.

```bash
load=testing/trino-rapids-poc/benchmark/load
work=$(mktemp -d)
./mvnw -pl plugin/trino-hive,plugin/trino-tpcds -am install \
    -DskipTests -Dair.check.skip-all=true -Dmaven.javadoc.skip=true
./mvnw -f "$load/pom.xml" org.apache.maven.plugins:maven-dependency-plugin:3.11.0:copy-dependencies \
    -DoutputDirectory="$work/lib"
mkdir "$work/warehouse"
CORES=4 HEAP=6g bash "$load/run.sh" smoke "$work/warehouse" "$work/smoke" "$work/lib"
```

The smoke run uses the connector's `tiny` schema. It executes CTAS, ANALYZE,
ORC checks and source regeneration for every table. Its output is independent
of the SF100 reference. No CUDA installation is needed.

## Load on Kubernetes

[loader.yaml](loader.yaml) requests a 64 GiB ReadWriteMany claim using the
`nfs-client` StorageClass and a temporary CPU pod with 32 cores, 64 GiB of
memory and a four-hour deadline. Adapt the storage class, image and scheduler
to the target cluster. The image needs Bash, tar and a JDK 25 installation.
The PVC must allow writes from the loader. The namespace must already exist.

For a new claim use the following commands in the same shell. For an existing
claim create only the Pod document from the manifest. Use a single writer
and stop benchmarks while loading. Set `ns` to the benchmark namespace.

```bash
ns=hpc-bench
kubectl -n "$ns" create -f "$load/loader.yaml"
bash "$load/kubernetes.sh" "$ns" load "$work/results" "$work/lib"
```

`kubernetes.sh` uploads the loader and locally resolved dependencies into a
temporary directory inside the pod. It streams logs, copies the CSV files
and executed SQL into a new local directory, then runs the reference check.
A failure returns a nonzero status. The remote staging directory is printed
at startup and remains available for inspection until the pod exits.

`load` uses `CREATE TABLE IF NOT EXISTS` and can resume after interrupted
materialization. Existing tables are checked and their statistics refreshed.
The loader never drops tables. A mismatch stops the run. Use a fresh claim
to replace an incompatible dataset. To recheck existing data without CTAS
or ANALYZE, use the optional `verify` command below. It still scans all
Hive tables and independently regenerates all source rows.

```bash
bash "$load/kubernetes.sh" "$ns" verify "$work/recheck" "$work/lib"
```

Release only the temporary pod after collecting the output.

```bash
kubectl -n "$ns" delete pod trino-load-sf100
```

Mount `trino-tpcds-sf100` at `/warehouse` in each benchmark pod. The Hive file
metastore uses `local:///metastore` under that mount. Query `hive.sf100` or
read the ORC directories under `/warehouse/metastore/sf100`. Use identical
files for each engine and report the cache conditions.

## Data and checks

* The generator uses `tpcds.sf100`, 32 splits and all tables except
  `dbgen_version`. The ORC writer uses ZSTD, a 384 MiB target file size and
  a 64 MiB stripe limit. File counts and sizes depend on writer scheduling.
* `queries.sql` records the CTAS, ANALYZE and generated validation queries.
  [checksum.sql](checksum.sql) groups by the first numeric column modulo 16,
  assigning nulls to bucket zero. All columns are included in Trino's
  order-independent row checksum. Each Hive bucket must match the regenerated
  source count and checksum, including the set of nonempty buckets.
* `tables.csv` records row, file, byte, stripe and column counts and maximum
  stripe size. The loader compares source and Hive column names, order and
  types. It checks each file's ZSTD codec, ORC column names, stripe extents,
  stripe rows and footer row count. Footer totals must agree with the SQL
  counts and, in write modes, the ANALYZE result.
* `checksums.csv` contains the matching bucket results. Run
  `python3 "$load/check.py" "$work/results"` to compare those logical results
  with [sf100-reference.csv](sf100-reference.csv). Each per-table SHA-256
  digest summarizes ASCII lines of `bucket,rows,checksum` sorted by numeric
  bucket with an LF after every line. This checks the observed results,
  subject to the collision limits of Trino's checksum. File sizes are
  recorded for context and can vary across materializations.

## Captured SF100 result

The reference was collected on 2026-12-29 using Trino commit
`7dcd773c73beefe3faf6470a90216b3f7db734da` and the Java TPC-DS 1.7
generator. The original run used parallel loaders for distinct tables.
The reusable script writes one table at a time. Both use the same split
count and SQL semantics. SF100 denotes the logical scale factor. These
figures describe an engineering workload without official TPC-DS certification.

| Metric | Observed |
| --- | ---: |
| Tables materialized, analyzed and checked | 24 |
| Rows | 959,037,925 |
| Nonempty checksum buckets | 383 |
| Mismatched buckets | 0 |
| ORC files | 101 |
| Stripes | 462 |
| Compressed data, excluding metadata | 23,126,746,205 bytes (21.54 GiB) |
| Median file size for the three sales tables | 381 MiB |
| Sales files between 256 and 512 MiB | 49 of 58 |
| Largest stripe | 65,131,326 bytes |
