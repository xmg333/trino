# SF100 query coverage and full-suite measurements

This run compares the implementation at 5284069793d with aa257e27a57.
The [previous study](SF100.md) measured a different node and also included
a repeated ten-query workload. Use the same-node CPU and GPU references
below for this experiment. These are experimental results for the 103
repository templates, without TPC certification.

## Test setup

The same Kubernetes Pod on g3 ran each arm sequentially in a new JVM. It
had 16 vCPUs, 64 GiB of memory and an entire 80 GiB A800 PCIe. The CPU arm
left the assigned card idle. JVM heap was 32 GiB, query memory per node
16 GB and Trino split size 512 MB. The same read-only NFS claim supplied
the 24 materialized Hive ORC ZSTD tables. JDK 25 and cuDF 26.12.0 came
from the shared runtime. See [packaging and execution](PACKAGING.md).

Each arm made a single pass in query number order. Timing starts before
each query and includes result materialization. It excludes startup of
the JVM and the final file comparison. The host and NFS caches were left
intact. Small differences between runs can arise from scheduling and cache
state. The measured durations alone do not establish reproducible gains.

## Performance and resources

All measured GPU runs matched the CPU for every query, including row
order. P95 describes the distribution across SQL templates. Sampling
covered all measured query intervals. RSS and GPU memory are peaks.
Board energy includes idle power and excludes host CPU and storage.

| Arm | Total s | P95 s | Faster than CPU | JVM core s | RSS GiB | GPU GiB | Mean GPU % | GPU kJ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CPU | 587.17 | 19.49 | — | 7902 | 28.84 | 0 | 0 | 27.69 |
| Previous GPU | 819.54 | 31.67 | 32 | 9740 | 38.49 | 16.41 | 81.8 | 85.77 |
| New GPU | 799.00 | 31.81 | 38 | 9420 | 39.94 | 16.41 | 81.7 | 83.93 |
| Previous GPU with cache | 683.27 | 21.62 | 42 | 8336 | 36.55 | 64.35 | 72.7 | 71.74 |
| New GPU with cache | 674.68 | 22.77 | 45 | 8120 | 39.50 | 64.35 | 71.5 | 70.55 |

The cached candidate took 14.9% longer than CPU. The cache began with
48 GiB and reduced the target to 24 GiB after one reclamation on Q13.
There were 2,612 hits, 5,458 misses and 4,429 evictions. The previous
engine reclaimed on Q16. New GPU execution saved 10.69 seconds over CPU
on Q23b and cost an extra 13.33 seconds on Q64 with caching.

## Operator evidence

The following counts denote actual device work. A query can use the
same operator on the GPU and CPU in different stages or drivers.

| Operation | Uncached queries | Cached queries |
| --- | ---: | ---: |
| Expression evaluation | 30 | 30 |
| Expressions on device scan input | 4 | 4 |
| Final aggregation | 77 | 77 |
| Adaptive final aggregation fallback | 10 | 10 |
| New hash join probe | 99 | 99 |
| GPU payload gathering | 24 | 25 |
| Columnar partitioning | 47 | 47 |
| Single-key local hash | 30 | 29 |

Before the unique-key specialization and dense gather path, total duration
was 882.96 s uncached and 736.66 s cached. Without caching, Q14a and Q14b
together went from 109.59 to 74.01 s. The specialized path handled about
93.6% of new hash probe rows. All 634 uncached and 636 cached hash indexes
were released, with zero residual RMM bytes outside the measured cache at
the end of each query.

STRICT rejected all 103 templates. The first unsupported stage included
an exchange source or sink in many cases. Single-worker execution exercised
local column movement. It did not exercise a distributed multi-destination
output exchange. Host work still includes unsupported projections, aggregate
state conversion, sparse join output assembly, window frames and exchange
serialization. Host scan/filter/project, lookup join and aggregation
remained prominent in operator profiling.
