# Experimental RAPIDS execution for Trino

This module provides a cuDF backend for the experimental hooks in this checkout.
It runs on a worker with a single visible CUDA device. The normal Trino build
does not package cuDF. Keep the engine and the provider at the same revision.

## Build and check

Use JDK 25 and build the modified Hive plugin as well as the engine.

```bash
./mvnw -pl core/trino-main,plugin/trino-hive -am install -DskipTests -Dair.check.skip-all=true -Dmaven.javadoc.skip=true
./mvnw -f testing/trino-rapids-poc/pom.xml package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
bash testing/trino-rapids-poc/run.sh reference
bash testing/trino-rapids-poc/run.sh gpu
```

The test classpath puts the forwarding provider first. The production service
descriptor selects CudfBackend. The GPU needs CUDA 12, compatible NVRTC and
nvJitLink libraries, and a compatible NVIDIA driver. In the embedded test
runner the engine, Hive connector and provider share a class loader. An isolated
Hive plugin must be able to discover its optional ORC service independently.
Missing services leave the standard Hive reader in use.

## Session settings

```sql
SET SESSION rapids_mode = 'AUTO';
EXPLAIN ANALYZE
SELECT cr_reason_sk, cr_ship_mode_sk, sum(cr_return_amount), avg(cr_return_amount), count(*)
FROM hive.sf100.catalog_returns
WHERE cr_return_quantity >= 4 AND cr_return_quantity < 100
GROUP BY 1, 2;
```

| Setting | Behavior |
| --- | --- |
| OFF | Default. An explicit OFF overrides the older boolean flags. |
| AUTO | Compile supported operators into GPU batches. Preserve Trino execution where the provider declines a plan or split. |
| STRICT | Reject unhandled operator factories during worker planning. Check the device scan again at execution. A rejection can identify only the first failing stage. |
| rapids_enabled=true | Enable the previous operator paths when rapids_mode is absent. Benchmarks use a separate engine and provider from revision 7dcd773c73b for the legacy arm. |

The old rapids_filter_enabled flag remains available for filter-only experiments.
The SQL smoke test for legacy paths uses TPCH. PipelineSmoke, HiveOrcSmoke,
OrcSmoke, DomainFilterSmoke, ExpressionSmoke, CudfFinalSmoke, HashJoinSmoke, ColumnarExchangeSmoke and StripeCacheSmoke cover individual GPU features.
Run these in separate JVMs with the test classpath, native access enabled and
the incubator vector module loaded.

## Execution boundaries

| Path | Work on the GPU | Remaining host work |
| --- | --- | --- |
| Hive ORC | Decompress eligible ZSTD streams, decode projected stripes, evaluate supported domains and pass device columns to a fused filter or partial aggregate | Authorize files, select splits, inspect metadata, prune stripes and assemble projected streams from the filesystem |
| Filter | Numeric and date comparisons, supported string predicates, IS NULL, IS NOT NULL, small IN lists and conjunctions of disjunctions | Plan expressions and materialize selected rows for downstream CPU operators |
| Projection | Supported integer and short decimal arithmetic, lossless casts and single-branch numeric CASE. Reuse a computed column in a partial aggregate | Unsupported expressions, narrowing conversions and unsupported precision or overflow cases |
| Partial aggregation | Multiple keys and states, including COUNT, supported MIN/MAX, short DECIMAL SUM/AVG and integer AVG | Serialize partial states, merge results, handle unsupported grouping sets, masks and distinct aggregates |
| Final aggregation | Merge supported partial COUNT, MIN, MAX, decimal SUM and integer or decimal AVG states across batches, including global aggregates | Serialize and reconstruct partial states, check output ranges, finish decimal division and rounding, handle high-cardinality fallback |
| Hash join | A shared cuDF index across eligible non-spilling build partitions. Probe composite keys with duplicate and NULL handling for INNER and LEFT. A verified unique build can use a single gather map. Eligible dense outputs gather fixed-width payload columns on device | Retain build pages for fallback. Assemble sparse and duplicate matches from position maps. Keep residual, spilling, output-single-match and build-outer semantics in Trino |
| Sort, TopN, window | Compute eligible multi-key order permutations and TopN candidates | Apply row addresses, merge partial runs and candidates, evaluate window frames |
| Exchange | Stable GPU reordering of fixed-width columns for eligible local and output partitions. A CUDA transform computes compatible single-key local partition IDs | Connector, composite and remote partition functions, Trino memory accounting and page buffers, serialization and HTTP transport |

A fused scan uses the device batch only if the connector returns the same page
after any required transformations. The lease ends with the synchronous scan
call, including exceptional exits. A scan with a dynamic filter can feed a
supported partial aggregate through a direct column projection. The connector
receives the live filter, and the compiled pipeline enforces every static
conjunct even on host pages. An unsupported projection, residual predicate or
aggregate keeps the standard scan planning path. Page-based operators coalesce small inputs
up to 262,144 rows or a 16 MiB builder target. Each driver has at most one batch
in flight. Four threads serve these asynchronous pipeline operations. Join and
scan concurrency is separate.

The GPU reader accepts direct, flat projected columns in the benchmark
warehouses and honors the original split offsets. It retains standard Hive
handling for transactional tables, unsupported physical types and coercions.
For the tested Trino ZSTD writer, the in-memory ORC header advertises a 512 KiB
upper bound for the original 256 KiB compression blocks. This avoids incorrect
integer decoding observed with a mix of full and short compressed frames.
The authorized data streams and stored files stay unchanged. Other ZSTD layouts
use host decompression in AUTO and fail in STRICT. Large or variable-width
projections use chunked decoding. Fixed-width projections can combine stripes
from one split. The reader bounds the projected image and estimated decoded size.

### GPU execution limits

AUTO buffers at most 524,288 partial rows or 16 MiB of retained input per
final aggregation driver before choosing CPU execution. Until it delivers
output, an eligible driver can replay the original pages on CPU after a
recognized device allocation failure. STRICT has no CPU delegate. A driver
that changes threads synchronizes outstanding per-thread CUDA work before
publishing retained aggregation state.

The shared hash join supports up to eight fixed-width integer, date or short
decimal keys, 16,777,216 build rows and 1,048,576 matches per probe page.
The device index budget is bounded by 2 GiB and one quarter of the RMM
limit. Ineligible pages can lazily construct a Trino lookup. GPU payload
gathering requires an eligible projection and a bounded complete mapping.
The CPU lookup and the device index share the original partition order.

Columnar exchange accepts integer and long physical blocks, including
wrapped blocks, in batches of at least 8,192 rows with a 32 MiB estimate
limit. Payload values retain their original bit patterns and validity.
The local hash transform requires NVRTC. Connector or composite
partitioning invokes the original assignment function once. On device
allocation failure, an already computed assignment is reused. Other
layouts follow standard partitioning. Single-destination exchange does
not need repartitioning. This path does not implement a GPU network
transport. STRICT continues to reject unsupported execution boundaries.

## Device memory and metrics

| JVM property | Default | Purpose |
| --- | --- | --- |
| trino.rapids.pool-bytes | 512 MiB | Initial RMM allocation |
| trino.rapids.pool-limit-bytes | Initial size | Upper bound for RMM pool growth |
| trino.rapids.pinned-bytes | 0 | Optional pinned host memory pool |
| trino.rapids.stripe-cache-bytes | 0 | Optional limit for retaining complete decoded projections |
| trino.rapids.join-payload-bytes | 512 MiB | Worker payload budget, also capped at one quarter of the RMM limit |

Pass byte counts as integers. Pool sizes must be multiples of 256. The SF100
runner starts at 16 GiB and permits growth up to 64 GiB on an 80 GiB A800.
The CUDA context, JVM, pinned host buffers and NFS page cache use separate
resources. The optional GPU cache checks the entire authorized projected
image on every lookup, including the schema and postscript. Its content key
uses SHA-256. A hit avoids decoding while retaining the filesystem read.
Only compare cache-enabled results with explicit labeling.

Recognized device allocation failures can split a page-based filter or partial
aggregate before it emits any rows. A complete ORC batch decode that runs
out of device memory can release the worker's cache and retry once before
emitting rows. Each such reclaim halves the target cache capacity for the
rest of the JVM. Read `cacheReclaims` and `cacheTargetBytes` alongside the
configured limit. Outstanding leases retain their columns until released.
Stateful ORC chunk readers have no general out-of-core retry. A failed device join can decline a build or probe before publishing matches.
Other execution errors fail the query. The CPU spill paths retain their
original semantics.

In EXPLAIN ANALYZE, look for RapidsScanPipeline, RapidsFilterPipeline,
RapidsAggregationPipeline, RapidsFilterAggregationPipeline, AdaptiveFinalAggregationOperator and RapidsTopNCandidates.
A factory name alone does not establish actual GPU execution. Check per-query
device rows, ORC split and fallback counters, join calls and RMM usage.
Transfer counters describe instrumented column buffers only. They do not include
all PCIe traffic. The process CPU and RSS samples include native execution
that Trino operator CPU time can miss.

## SF100 experiments

* [Materialize and validate the NFS data](benchmark/load/README.md)
* [Build and stage the benchmark overlay](benchmark/PACKAGING.md)
* [Compare Spark RAPIDS](benchmark/spark/README.md)
* [Run a coordinator and two workers](benchmark/distributed/README.md)

Keep CPU, legacy and GPU runs on identical hardware and immutable ORC files.
Set SPLIT_SIZE consistently across Trino arms. The default is 64MB. Use 512MB
to combine several stripes per split. QUERY_MEMORY overrides the Trino per-node
query limit without changing the pod or JVM limits. FILTER_WAIT sets Hive's
dynamic filtering timeout. CACHE_BYTES controls the optional device cache.
These scripts exercise the repository's 103 SQL variants and do not produce
an official TPC-DS result.

See the [SF100 full-suite comparison](benchmark/SF100-operators.md) for the latest
operator measurements and [the earlier study](benchmark/SF100.md) for the
repeated workload and two-worker experiment.
