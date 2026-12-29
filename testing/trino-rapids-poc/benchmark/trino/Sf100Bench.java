/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.rapids;

import ai.rapids.cudf.Rmm;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.operator.RapidsBackend;
import io.trino.plugin.hive.HivePlugin;
import io.trino.testing.StandaloneQueryRunner;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;

// Also compiled against the unmodified 7dcd773c73b backend for the legacy arm.
public final class Sf100Bench
{
    private static final ObjectMapper JSON = new ObjectMapper();

    private Sf100Bench() {}

    public static void main(String[] args)
            throws Exception
    {
        String mode = args[0];
        Path output = Path.of(args[1]);
        int warmups = Integer.parseInt(args[2]);
        int rounds = Integer.parseInt(args[3]);
        int concurrency = Integer.parseInt(args[4]);
        List<String> queries = Arrays.asList(args).subList(5, args.length);
        if (queries.isEmpty() || warmups < 0 || rounds < 1 || concurrency < 1 || Files.exists(output)) {
            throw new IllegalArgumentException("Expected mode, new output folder, warmups, rounds, concurrency and query names");
        }
        Files.createDirectories(output.resolve("rows"));
        var builder = testSessionBuilder().setSystemProperty("task_concurrency", "16");
        switch (mode) {
            case "cpu" -> {}
            case "legacy" -> builder.setSystemProperty("rapids_enabled", "true");
            case "gpu" -> builder.setSystemProperty("rapids_mode", "AUTO");
            case "strict" -> builder.setSystemProperty("rapids_mode", "STRICT");
            default -> throw new IllegalArgumentException("Unknown mode " + mode);
        }
        if (!mode.equals("cpu")) {
            TrackingBackend.delegate = new CudfBackend();
            if (!TrackingBackend.delegate.available() || !(RapidsBackend.availableBackend().orElseThrow() instanceof TrackingBackend)) {
                throw new IllegalStateException("A working cuDF device is required");
            }
        }
        Session session = builder.build();
        String queryMemory = System.getProperty("benchmark.memory-per-node", "");
        int failures = 0;
        try (var runner = new StandaloneQueryRunner(session, server -> {
            server.addProperty("task.max-worker-threads", "16")
                    .addProperty("exchange.max-buffer-size", "64MB");
            if (!queryMemory.isEmpty()) {
                server.addProperty("query.max-memory-per-node", queryMemory);
            }
        });
                var pool = Executors.newFixedThreadPool(concurrency)) {
            runner.installPlugin(new HivePlugin());
            runner.createCatalog("hive", "hive", Map.of(
                    "hive.metastore", "file",
                    "hive.metastore.catalog.dir", "local:///metastore",
                    "fs.local.enabled", "true",
                    "local.location", System.getProperty("warehouse", "/warehouse"),
                    "hive.storage-format", "ORC",
                    "hive.dynamic-filtering.wait-timeout", System.getProperty("benchmark.filter-wait", "0s"),
                    "hive.max-split-size", System.getProperty("benchmark.split-size", "64MB")));
            for (int round = -warmups; round < rounds; round++) {
                List<Callable<Boolean>> tasks = new ArrayList<>();
                int iteration = round;
                for (String name : queries) {
                    String sql = Files.readString(Path.of("templates", name + ".sql"))
                            .replace("${database}", "hive")
                            .replace("${schema}", "sf100");
                    tasks.add(() -> run(runner, session, mode, output, iteration, name, sql, concurrency));
                }
                for (var result : pool.invokeAll(tasks)) {
                    if (!result.get()) {
                        failures++;
                    }
                }
            }
        }
        finally {
            if (mode.equals("gpu") || mode.equals("strict")) {
                Class.forName("io.trino.rapids.CudfStripeCache").getMethod("clear").invoke(null);
            }
        }
        if (failures != 0) {
            throw new IllegalStateException(failures + " queries failed");
        }
    }

    private static boolean run(StandaloneQueryRunner runner, Session session, String mode, Path output, int round, String name, String sql, int concurrency)
            throws Exception
    {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("mode", mode);
        result.put("queryMemoryPerNode", System.getProperty("benchmark.memory-per-node", "default"));
        result.put("splitSize", System.getProperty("benchmark.split-size", "64MB"));
        result.put("round", round);
        result.put("query", name);
        result.put("concurrency", concurrency);
        boolean counters = concurrency == 1 && !mode.equals("cpu");
        var calls = Map.of(
                "filters", TrackingBackend.filters,
                "filterRows", TrackingBackend.filterRows,
                "partialBatches", TrackingBackend.groups,
                "aggregateRows", TrackingBackend.aggregateRows,
                "probeBatches", TrackingBackend.probes,
                "builds", TrackingBackend.builds,
                "buildRows", TrackingBackend.buildRows,
                "avoidedRows", TrackingBackend.avoidedRows,
                "exchangeBatches", TrackingBackend.exchanges,
                "topBatches", TrackingBackend.topPages);
        if (counters) {
            calls.values().forEach(counter -> counter.set(0));
            deviceCounters(true);
            Rmm.resetScopedMaximumBytesAllocated();
        }
        result.put("startMs", System.currentTimeMillis());
        long start = System.nanoTime();
        try {
            var query = runner.executeWithPlan(session, sql);
            result.put("durationNs", System.nanoTime() - start);
            result.put("endMs", System.currentTimeMillis());
            result.put("id", query.queryId().toString());
            var done = new CompletableFuture<QueryInfo>();
            runner.getCoordinator().addFinalQueryInfoListener(query.queryId(), done::complete);
            var stats = done.orTimeout(30, TimeUnit.SECONDS).join().getQueryStats();
            result.put("cpuMs", stats.getTotalCpuTime().toMillis());
            result.put("peakBytes", stats.getPeakTotalMemoryReservation().toBytes());
            result.put("readBytes", stats.getPhysicalInputDataSize().toBytes());
            result.put("readMs", stats.getPhysicalInputReadTime().toMillis());
            result.put("spilledBytes", stats.getSpilledDataSize().toBytes());
            result.put("operators", stats.getOperatorSummaries().stream().map(op -> Map.of(
                    "type", op.getOperatorType(),
                    "plan", op.getPlanNodeId().toString(),
                    "in", op.getInputPositions(),
                    "out", op.getOutputPositions(),
                    "cpuMs", op.getAddInputCpu().toMillis() + op.getGetOutputCpu().toMillis() + op.getFinishCpu().toMillis(),
                    "blockedMs", op.getBlockedWall().toMillis())).toList());
            if (counters) {
                calls.forEach((key, counter) -> result.put(key, counter.get()));
                Map<String, Object> device = deviceCounters(false);
                result.putAll(device);
                addDeviceCount(result, device, "filters", "deviceFilterBatches");
                addDeviceCount(result, device, "filterRows", "deviceFilterRows");
                addDeviceCount(result, device, "partialBatches", "deviceAggregationBatches");
                addDeviceCount(result, device, "aggregateRows", "deviceAggregationRows");
                result.put("rmmPeakBytes", Rmm.getScopedMaximumBytesAllocated());
                result.put("rmmEndBytes", Rmm.getTotalBytesAllocated());
            }
            var rows = query.result().getMaterializedRows();
            result.put("rows", rows.size());
            var lines = new ArrayList<String>();
            for (var row : rows) {
                lines.add(JSON.writeValueAsString(row.getFields().stream().map(Sf100Bench::format).toList()));
            }
            Path path = output.resolve("rows").resolve(name + ".jsonl");
            if (round == 0) {
                Files.write(path, lines);
            }
            else if (round > 0 && !Files.readAllLines(path).equals(lines)) {
                Files.write(output.resolve("rows").resolve(name + "." + round + ".jsonl"), lines);
                result.put("orderOrValuesChanged", true);
            }
            result.put("ok", true);
        }
        catch (RuntimeException failure) {
            result.put("endMs", System.currentTimeMillis());
            result.put("ok", false);
            result.put("error", failure.toString());
            failure.printStackTrace();
        }
        append(output, result);
        return (boolean) result.get("ok");
    }

    private static String format(Object value)
    {
        return switch (value) {
            case null -> null;
            case BigDecimal decimal -> decimal.toPlainString();
            default -> value.toString();
        };
    }

    private static synchronized void append(Path output, Map<String, Object> result)
            throws IOException
    {
        Files.writeString(output.resolve("queries.jsonl"), JSON.writeValueAsString(result) + "\n", CREATE, APPEND);
        System.err.printf("RESULT %s %s %s %s %s%n", result.get("mode"), result.get("round"), result.get("query"), result.get("ok"), result.get("durationNs"));
    }

    private static void addDeviceCount(Map<String, Object> result, Map<String, Object> device, String total, String field)
    {
        if (device.containsKey(field)) {
            result.put(total, (long) result.get(total) + (long) device.get(field));
        }
    }

    private static void readCounters(Map<String, Object> result, boolean reset, String className, String prefix, String... counters)
            throws ReflectiveOperationException
    {
        try {
            Class<?> source = Class.forName(className);
            for (String counter : counters) {
                var field = source.getDeclaredField(counter);
                if (!field.trySetAccessible()) {
                    throw new IllegalAccessException(field.toString());
                }
                var value = (LongAdder) field.get(null);
                if (reset) {
                    value.reset();
                }
                String name = prefix.isEmpty() ? counter : prefix + Character.toUpperCase(counter.charAt(0)) + counter.substring(1);
                result.put(name, value.sum());
            }
        }
        catch (ClassNotFoundException | NoSuchFieldException ignored) {
            // An earlier benchmark arm might predate this family of counters.
        }
    }

    // Older jars have no pipeline or ORC counters. Never report a missing measurement as zero.
    private static Map<String, Object> deviceCounters(boolean reset)
            throws ReflectiveOperationException
    {
        Map<String, Object> result = new LinkedHashMap<>();
        try {
            Class<?> pipeline = Class.forName("io.trino.rapids.CudfPipeline");
            for (String name : List.of(
                    "uploaded",
                    "downloaded",
                    "deviceRows",
                    "deviceFilterBatches",
                    "deviceFilterRows",
                    "deviceAggregationBatches",
                    "deviceAggregationRows",
                    "payloadBuilds",
                    "payloadBuildRows",
                    "payloadBatches",
                    "payloadRows",
                    "payloadOutputBytes",
                    "payloadReleases")) {
                var value = (LongAdder) pipeline.getDeclaredField(name).get(null);
                if (reset) {
                    value.reset();
                }
                result.put(name, value.sum());
            }
            readCounters(
                    result,
                    reset,
                    "io.trino.rapids.CudfPipeline",
                    "",
                    "expressionBatches",
                    "expressionRows",
                    "deviceExpressionRows",
                    "conditionalRows");
            readCounters(
                    result,
                    reset,
                    "io.trino.rapids.CudfFinalAggregation",
                    "final",
                    "batches",
                    "inputRows",
                    "outputRows",
                    "merges");
            readCounters(
                    result,
                    reset,
                    "io.trino.operator.RapidsFinalAggregationOperator",
                    "final",
                    "fallbacks",
                    "fallbackRows");
            readCounters(
                    result,
                    reset,
                    "io.trino.rapids.CudfHashJoin",
                    "",
                    "hashBuilds",
                    "hashBuildRows",
                    "hashProbes",
                    "hashProbeRows",
                    "hashOutputRows",
                    "hashReleases",
                    "distinctBuilds",
                    "distinctProbeRows");
            readCounters(
                    result,
                    reset,
                    "io.trino.rapids.CudfColumnarExchange",
                    "exchange",
                    "localBatches",
                    "outputBatches",
                    "hashRows",
                    "partitionRows",
                    "partitionBytes",
                    "pressureFallbacks");
            Class<?> reader = Class.forName("io.trino.rapids.CudfOrcPageSourceFactory");
            if (reset) {
                reader.getMethod("resetCounters").invoke(null);
            }
            result.put("orc", reader.getMethod("counters").invoke(null));
        }
        catch (ClassNotFoundException ignored) {
            // Optional components.
        }
        return result;
    }
}
