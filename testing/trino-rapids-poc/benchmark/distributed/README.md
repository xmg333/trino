# Distributed SF100 comparison

Run one Trino coordinator and two independent workers using the same patched
engine as the embedded benchmark. Each process uses a separate JVM and HTTP
listener. The coordinator runs the benchmark client, creates a dynamic Hive
catalog, waits for both workers to join and passes the session to each query.
The query scheduler excludes the coordinator. Each result records task node IDs
so a misplaced task fails the run. A single small query may only need one worker.

## Requirements

* The `hpc-bench` namespace, Volcano queue, full-card A800 resource units and the
  `trino-tpcds-sf100` PVC are specific to this deployment. Inspect `pods.yaml`
  before using another cluster. The coordinator requests 4 CPUs and 16 GiB.
  Each worker requests 16 CPUs, 64 GiB and one A800 with all compute and memory.
  These are Pod limits with matching implicit Kubernetes requests. The PVC
  mounts read-only on all three Pods. Outputs and downloaded classes go to
  local temporary storage.
* The PVC already contains the Linux x86-64 benchmark runtime at
  `/warehouse/runtime`, including `jdk/bin/java`, `jdk/bin/javac` (JDK 25),
  the CUDA 12 classifier of cuDF 26.12.0 as `cudf.jar` and `lib/*` containing
  the matching Trino, Hive and dependency jars. Override `RUNTIME` consistently
  for prepare and run if these files are staged elsewhere.
* Supply the same trusted engine overlay tarball used by the embedded run.
  Its root contains the patched `io/trino/` classes, including TestingTrinoServer,
  the ORC service descriptor, the compiled cuDF classes or their PoC sources
  and all 103 `templates/q*.sql` files. The launcher adds its own production
  backend descriptor ahead of the embedded test provider on the classpath.
  GPU workers abort if the production device backend is unavailable.
* The client machine needs Bash, kubectl, tar, Python 3.9+ and access to the
  benchmark namespace. These JVMs use Trino testing access control and its
  built-in shared secret. Use an isolated test namespace with enforced
  ingress restrictions. No public Service is created.
  The launcher also passes the three current Pod addresses to a server-side
  servlet filter. Requests from other addresses receive HTTP 403. This is
  important when namespace policies include an additive ingress allow rule.

## Cluster run

Run from this directory. The policy allows port 8080 from the benchmark Pods
in the same namespace. Check for additional allow policies in the namespace.
The software binds to each Pod IP, with service discovery at the coordinator's
Pod IP. Prepare starts from fresh Pod-local directories.

```bash
kubectl apply -f network-policy.yaml
kubectl create -f pods.yaml
kubectl -n hpc-bench wait --for=condition=Ready -f pods.yaml --timeout=15m
bash prepare.sh /path/to/overlay.tgz
bash run.sh cpu /tmp/dist-cpu 1 2 1 q03 q07
bash run.sh gpu /tmp/dist-gpu 1 2 1 q03 q07
CACHE_BYTES=51539607552 bash run.sh gpu /tmp/dist-cache 1 2 1 q03 q07
python3 -B ../report.py --cpu /tmp/dist-cpu --gpu /tmp/dist-gpu --rounds 2 \
    --queries q03 q07 --output /tmp/dist-report --strict
```

After mode and a fresh output directory, `run.sh` accepts warmups, measured
rounds, query concurrency and optional template names. Omit names on both
runs and `--queries` in the report for all 103 variants. Modes `cpu`, `gpu`
and `strict` set `rapids_mode` to `OFF`, `AUTO` and `STRICT`. Run arms
sequentially on the same Pods. The runner copies logs and results locally
even when query execution failed. The directory named in `remote.txt`
remains available inside each Pod until removal. Release resources after
checking the outputs.

The decoded ORC cache is disabled by default. `CACHE_BYTES` sets a separate
device budget on each worker. A split may run on a different worker in each
round. Report per-worker hits and evictions, and compare this arm separately
against the same CPU reference. Restarting the workers resets both caches.

```bash
kubectl delete -f pods.yaml
kubectl delete -f network-policy.yaml
```

The three Pod processes remain separate for the lifetime of one arm.
`queries.jsonl` and `rows/` point at coordinator results in the same format
as the embedded run. `tasks.csv` maps each measured Trino task to a worker.
`resources.csv` contains **per-node** measurements over the union of
non-warmup wall-clock intervals. CPU core seconds and GPU joules may be
summed across nodes with adequate coverage. Memory peaks occur at different
times, so keep them per node. Machine clocks must agree for the timestamps
to align. Worker `counters.json` files are process-wide and **include warmups**.
No process-global counter is attributed to an individual distributed query.
The common report omits single-JVM sampling columns for distributed runs.
Read `resources.csv` alongside it. The aggregate Trino query statistics
remain available, including exchange inputs and operator CPU time.

## Local CPU verification

Use the same dependency jars with a native local JDK 25+ and a writable
temporary output directory. Supply existing unpartitioned ORC data and its
Hive file metastore under `WAREHOUSE/metastore/sf100`. Only the tables named
by the chosen templates are needed. A small local query can be staged in
the temporary overlay as `templates/smoke.sql`.

```bash
export RUNTIME=/path/to/local-runtime APP=/path/to/compiled-overlay WAREHOUSE=/path/to/warehouse
echo 'SELECT count(*), sum(cc_call_center_sk) FROM hive.sf100.call_center' > "$APP/templates/smoke.sql"
bash local-smoke.sh /tmp/dist-smoke smoke
python3 -B ../report.py --cpu /tmp/dist-smoke --queries smoke --output /tmp/dist-smoke-report --strict
```

This launches three loopback JVMs on ports 19080–19082. Override
`BASE_PORT`, `HEAP`, `CORES`, `WARMUPS`, `ROUNDS` and `CONCURRENCY` as needed.
Local CPU checks cover discovery, dynamic catalog loading, task placement,
result materialization and repeatability. Multi-host networking, GPU kernels,
Linux procfs and resource assignment still require cluster validation.
