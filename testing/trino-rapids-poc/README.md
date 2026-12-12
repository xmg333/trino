# SQL to RAPIDS smoke test

Build from the Trino checkout with JDK 25. This standalone Maven project keeps cuDF out of the default engine build.

```bash
./mvnw -pl core/trino-main -am install -DskipTests -Dair.check.skip-all=true -Dmaven.javadoc.skip=true
./mvnw -f testing/trino-rapids-poc/pom.xml package dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
bash testing/trino-rapids-poc/run.sh reference
bash testing/trino-rapids-poc/run.sh gpu
```

The reference run registers a test-only CPU implementation of the selection interface. GPU mode requires a CUDA device and fails on unavailable JNI or a missing RAPIDS operator. The optional `auto` mode exercises the production provider and accepts native Trino fallback on a CPU worker. Each run starts an embedded Trino server, disables TPCH predicate pushdown for reproducibility, and compares ordered results and operator input counts with the session flag off and on.

## Worker setup

Deploy the modified Trino distribution on the cluster. On GPU workers put `target/trino-rapids-poc-1.jar` and `ai.rapids:cudf:26.12.0:cuda12` (the CUDA 12 classifier JAR) on the engine classpath in `lib/`, then restart. The provider uses Java ServiceLoader and CUDA device 0. Use a compatible NVIDIA driver, expose CUDA 12 libnvrtc.so.12 and libnvJitLink.so.12 to the dynamic loader, and allow native access for unnamed modules. The test-only reference provider is excluded from the production JAR.

```sql
SET SESSION rapids_enabled = true;
EXPLAIN ANALYZE
SELECT name, nationkey FROM tpch.tiny.nation WHERE nationkey > 10;
```

The session property `rapids_enabled` defaults to false. The earlier `rapids_filter_enabled` property still enables only the filter path. A worker without a provider or a usable CUDA device keeps the standard Trino path. An execution error after GPU work starts fails the query.

| Operation | GPU work | CPU work |
| --- | --- | --- |
| Filter and projection | Compare a BIGINT column and a BIGINT literal using =, <>, <, <=, > or >= | Apply selected row IDs to direct column projections |
| Partial aggregation | Group one BIGINT key and calculate one COUNT(*), COUNT(BIGINT), MIN(BIGINT) or MAX(BIGINT) per group per page | Merge partial states across pages and workers |
| Hash join | Batch probe distinct non-null build keys using cuDF gather maps in Trino's single BIGINT hash specialization | Build chain heads, handle scalar probes, duplicate matches, unmatched rows and residual filters |
| Local and remote exchange | Generate a stable permutation for partition IDs in local partitioned exchange and eligible columnar output batches | Compute partition IDs, handle special replication paths, materialize, serialize and transfer pages |
| TopN | Choose candidates on pages larger than N for one BIGINT sort key, with explicit null placement | Merge candidates using Trino TopN |

Check query operator summaries for `RapidsFilterProjectOperator`, `RapidsPartialAggregationOperator` and `RapidsTopNOperator`. Join and exchange run inside existing operators. The smoke test uses a test-only forwarding provider to count backend calls and compare SQL results with the flag disabled. The embedded runner exercises local exchange. Distributed transfer needs a multi-worker cluster. Connector pushdown, optimizer simplification and unsupported expressions can leave work on Trino's standard path.

The worker initializes one fixed RMM pool on device 0. The default is 512 MiB. Set the JVM property `-Dtrino.rapids.pool-bytes=1073741824` for a 1 GiB pool. The size must be a positive multiple of 256. The provider declines to replace an existing initialized RMM allocator. CUDA context and host allocations are separate from this pool.

Filter, partial aggregation and TopN candidate processing use one shared asynchronous processing thread with one pending page per driver. Join and exchange calls are synchronous. Build keys are uploaded for every batch. This PoC returns results to CPU pages at operator boundaries. Benchmark on the target GPU before drawing throughput conclusions.
