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
import com.google.inject.TypeLiteral;
import com.google.inject.matcher.Matchers;
import com.google.inject.spi.InjectionListener;
import com.google.inject.spi.TypeEncounter;
import com.google.inject.spi.TypeListener;
import io.airlift.node.NodeConfig;
import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.operator.RapidsBackend;
import io.trino.plugin.hive.HivePlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.testing.StandaloneQueryRunner;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.inject.multibindings.Multibinder.newSetBinder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class DistributedBench
{
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int WORKERS = 2;
    private static final String ADDRESS = System.getProperty("bench.address", "127.0.0.1");
    private static final String NODE = System.getProperty("bench.node");
    private static final String PORT = System.getProperty("bench.port", "8080");

    private DistributedBench() {}

    public static void main(String[] args)
            throws Exception
    {
        String role = args[0];
        String mode = args[1];
        Path output = Path.of(args[2]);
        checkArgument(!Files.exists(output), "Output already exists: %s", output);
        Files.createDirectories(output);
        if (role.equals("worker")) {
            runWorker(mode, output);
            return;
        }
        checkArgument(role.equals("coordinator"), "Unexpected role %s", role);
        int warmups = Integer.parseInt(args[3]);
        int rounds = Integer.parseInt(args[4]);
        int concurrency = Integer.parseInt(args[5]);
        List<String> names = Arrays.asList(args).subList(6, args.length);
        checkArgument(!names.isEmpty() && names.stream().distinct().count() == names.size() &&
                warmups >= 0 && rounds > 0 && concurrency > 0, "Invalid query list or repetitions");
        runCoordinator(mode, output, warmups, rounds, concurrency, names);
    }

    private static TestingTrinoServer.Builder configure(TestingTrinoServer.Builder builder)
    {
        Set<String> peers = Set.copyOf(Arrays.asList(System.getProperty("bench.peers", ADDRESS).split(",")));
        checkState(peers.contains(ADDRESS), "This node is missing from the benchmark addresses");
        Filter ingress = (request, response, chain) -> {
            if (!peers.contains(request.getRemoteAddr())) {
                ((HttpServletResponse) response).sendError(HttpServletResponse.SC_FORBIDDEN);
                return;
            }
            chain.doFilter(request, response);
        };
        return builder.setEnvironment("sf100")
                .addProperty("http-server.http.port", PORT)
                .addProperty("task.max-worker-threads", System.getProperty("bench.threads", "16"))
                .addProperty("exchange.max-buffer-size", "64MB")
                // TestingNodeModule directly binds a loopback NodeConfig instance.
                // Configure that instance before NodeInfo and the HTTP listener are created.
                .setAdditionalModule(binder -> {
                    newSetBinder(binder, Filter.class).addBinding().toInstance(ingress);
                    binder.bindListener(Matchers.only(TypeLiteral.get(NodeConfig.class)), new TypeListener()
                    {
                        @Override
                        public <I> void hear(TypeLiteral<I> type, TypeEncounter<I> encounter)
                        {
                            encounter.register((InjectionListener<I>) value -> ((NodeConfig) value)
                                    .setNodeId(NODE)
                                    .setNodeBindIp(ADDRESS)
                                    .setNodeInternalAddress(ADDRESS)
                                    .setNodeExternalAddress(ADDRESS));
                        }
                    });
                });
    }

    private static void recordNode(TestingTrinoServer server, Path output)
            throws IOException
    {
        var node = server.getCurrentNode();
        checkState(node.getNodeIdentifier().equals(NODE) && node.getInternalUri().getHost().equals(ADDRESS),
                "Unexpected discovery identity: %s",
                node);
        Files.writeString(output.resolve("node.json"), JSON.writeValueAsString(Map.of(
                "id", NODE,
                "uri", node.getInternalUri().toString(),
                "coordinator", server.isCoordinator(),
                "pid", ProcessHandle.current().pid())));
    }

    private static void runWorker(String mode, Path output)
            throws Exception
    {
        if (!mode.equals("cpu")) {
            checkState(RapidsBackend.availableBackend().orElseThrow() instanceof CudfBackend, "Worker has no usable production GPU backend");
        }
        try (var server = configure(TestingTrinoServer.builder().setCoordinator(false))
                .addProperty("discovery.uri", System.getProperty("bench.discovery"))
                .setAdditionalConfiguration(worker -> worker.installPlugin(new HivePlugin()))
                .build()) {
            recordNode(server, output);
            while (!Files.exists(output.resolve("stop"))) {
                Thread.sleep(500);
            }
            if (!mode.equals("cpu")) {
                // Worker-local totals include warmups and concurrent queries.
                Files.writeString(output.resolve("counters.json"), JSON.writeValueAsString(Map.of(
                        "uploaded", CudfPipeline.uploaded.sum(),
                        "downloaded", CudfPipeline.downloaded.sum(),
                        "deviceRows", CudfPipeline.deviceRows.sum(),
                        "orc", CudfOrcPageSourceFactory.counters(),
                        "rmmPeakBytes", Rmm.getScopedMaximumBytesAllocated(),
                        "rmmEndBytes", Rmm.getTotalBytesAllocated())));
            }
        }
    }

    private static void runCoordinator(String mode, Path output, int warmups, int rounds, int concurrency, List<String> names)
            throws Exception
    {
        var builder = testSessionBuilder().setSystemProperty("task_concurrency", System.getProperty("bench.concurrency", "16"));
        switch (mode) {
            case "cpu" -> builder.setSystemProperty("rapids_mode", "OFF");
            case "gpu" -> builder.setSystemProperty("rapids_mode", "AUTO");
            case "strict" -> builder.setSystemProperty("rapids_mode", "STRICT");
            default -> throw new IllegalArgumentException("Unexpected mode " + mode);
        }
        Session session = builder.build();
        Map<String, String> queries = new LinkedHashMap<>();
        for (String name : names) {
            checkArgument(name.matches("[a-zA-Z0-9_-]+"), "Invalid query name");
            queries.put(name, Files.readString(Path.of("templates", name + ".sql"))
                    .replace("${database}", "hive")
                    .replace("${schema}", "sf100"));
        }

        int failures = 0;
        Files.createDirectory(output.resolve("rows"));
        try (var runner = new StandaloneQueryRunner(session, server -> configure(server)
                .addProperty("node-scheduler.include-coordinator", "false")
                .addProperty("query-manager.required-workers", String.valueOf(WORKERS))
                .addProperty("query-manager.required-workers-max-wait", "2m"));
                var pool = Executors.newFixedThreadPool(concurrency)) {
            var coordinator = runner.getCoordinator();
            runner.installPlugin(new HivePlugin());
            runner.createCatalog("hive", "hive", Map.of(
                    "hive.metastore", "file",
                    "hive.metastore.catalog.dir", "local:///metastore",
                    "fs.local.enabled", "true",
                    "local.location", System.getProperty("warehouse", "/warehouse"),
                    "hive.storage-format", "ORC",
                    "hive.max-split-size", System.getProperty("benchmark.split-size", "512MB")));
            recordNode(coordinator, output);
            long deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
            do {
                checkState(System.nanoTime() < deadline, "Expected two workers, found %s", coordinator.getWorkerCount());
                Thread.sleep(500);
                coordinator.refreshNodes();
            }
            while (coordinator.getWorkerCount() != WORKERS);
            for (int round = -warmups; round < rounds; round++) {
                coordinator.refreshNodes();
                checkState(coordinator.getWorkerCount() == WORKERS, "Worker count changed");
                int iteration = round;
                List<Callable<Boolean>> tasks = new ArrayList<>();
                queries.forEach((name, sql) -> tasks.add(() -> execute(runner, session, mode, output, concurrency, iteration, name, sql)));
                for (var result : pool.invokeAll(tasks)) {
                    if (!result.get()) {
                        failures++;
                    }
                }
            }
        }
        checkState(failures == 0, "%s queries failed", failures);
    }

    private static boolean execute(StandaloneQueryRunner runner, Session session, String mode, Path output, int concurrency, int round, String name, String sql)
            throws IOException
    {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("mode", mode);
        result.put("round", round);
        result.put("query", name);
        result.put("concurrency", concurrency);
        result.put("startMs", System.currentTimeMillis());
        long start = System.nanoTime();
        try {
            var query = runner.executeWithPlan(session, sql);
            result.put("durationNs", System.nanoTime() - start);
            result.put("endMs", System.currentTimeMillis());
            result.put("id", query.queryId().toString());
            result.put("workers", runner.getCoordinator().getWorkerCount());
            var finalInfo = new CompletableFuture<QueryInfo>();
            runner.getCoordinator().addFinalQueryInfoListener(query.queryId(), finalInfo::complete);
            collectStats(finalInfo.orTimeout(30, SECONDS).join(), result);
            checkState(runner.getCoordinator().getWorkerCount() == WORKERS, "Lost a worker");
            List<String> lines = new ArrayList<>();
            for (var row : query.result().getMaterializedRows()) {
                lines.add(JSON.writeValueAsString(row.getFields().stream().map(DistributedBench::format).toList()));
            }
            result.put("rows", lines.size());
            Path path = output.resolve("rows").resolve(name + ".jsonl");
            if (round == 0) {
                Files.write(path, lines);
            }
            else if (round > 0 && (!Files.exists(path) || !Files.readAllLines(path).equals(lines))) {
                Files.write(output.resolve("rows").resolve(name + "." + round + ".jsonl"), lines);
                result.put("orderOrValuesChanged", true);
            }
            result.put("ok", true);
        }
        catch (RuntimeException failure) {
            result.putIfAbsent("endMs", System.currentTimeMillis());
            result.put("ok", false);
            result.put("error", failure.toString());
            failure.printStackTrace();
        }
        append(output, result);
        return (boolean) result.get("ok");
    }

    private static void collectStats(QueryInfo info, Map<String, Object> result)
    {
        result.put("rapidsMode", info.getSession().getSystemProperties().get("rapids_mode"));
        var stats = info.getQueryStats();
        result.put("cpuMs", stats.getTotalCpuTime().toMillis());
        result.put("peakBytes", stats.getPeakTotalMemoryReservation().toBytes());
        result.put("readBytes", stats.getPhysicalInputDataSize().toBytes());
        result.put("readMs", stats.getPhysicalInputReadTime().toMillis());
        result.put("spilledBytes", stats.getSpilledDataSize().toBytes());
        result.put("networkBytes", stats.getInternalNetworkInputDataSize().toBytes());
        result.put("operators", stats.getOperatorSummaries().stream().map(op -> Map.of(
                "type", op.getOperatorType(),
                "plan", op.getPlanNodeId().toString(),
                "in", op.getInputPositions(),
                "out", op.getOutputPositions(),
                "cpuMs", op.getAddInputCpu().toMillis() + op.getGetOutputCpu().toMillis() + op.getFinishCpu().toMillis(),
                "blockedMs", op.getBlockedWall().toMillis())).toList());
        info.getStages().ifPresent(stages -> {
            var tasks = stages.getStages().stream().flatMap(stage -> stage.tasks().stream()).toList();
            result.put("tasks", tasks.stream().map(task -> Map.of(
                    "node", task.taskStatus().nodeId(),
                    "task", task.taskStatus().taskId().toString(),
                    "cpuMs", task.stats().totalCpuTime().toMillis(),
                    "readBytes", task.stats().physicalInputDataSize().toBytes(),
                    "networkBytes", task.stats().internalNetworkInputDataSize().toBytes())).toList());
            checkState(tasks.stream().noneMatch(task -> task.taskStatus().nodeId().equals(NODE)), "Data task scheduled on coordinator");
        });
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
}
