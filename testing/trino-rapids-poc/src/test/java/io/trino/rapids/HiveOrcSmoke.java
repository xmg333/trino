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

import io.trino.Session;
import io.trino.plugin.hive.HivePlugin;
import io.trino.testing.StandaloneQueryRunner;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.SystemSessionProperties.RAPIDS_MODE;
import static io.trino.rapids.CudfOrcPageSourceFactory.counters;
import static io.trino.rapids.CudfOrcPageSourceFactory.resetCounters;
import static io.trino.testing.TestingSession.testSessionBuilder;

/// Exercise the Hive connector, ORC storage, optional decoder and ordinary CPU fallback in one JVM.
public final class HiveOrcSmoke
{
    private HiveOrcSmoke() {}

    public static void main(String[] args)
            throws Exception
    {
        if (args.length != 1 || !List.of("cpu", "gpu").contains(args[0])) {
            throw new IllegalArgumentException("Usage: HiveOrcSmoke cpu|gpu");
        }
        boolean gpu = args[0].equals("gpu");
        TrackingBackend.delegate = new CudfBackend();
        if (TrackingBackend.delegate.available() != gpu) {
            throw new IllegalStateException("Expected " + args[0] + " environment");
        }
        Session cpu = testSessionBuilder().setSystemProperty("task_concurrency", "2").build();
        Session auto = Session.builder(cpu).setSystemProperty(RAPIDS_MODE, "AUTO").build();
        Path warehouse = Files.createTempDirectory("trino-rapids-warehouse");
        try (StandaloneQueryRunner runner = new StandaloneQueryRunner(cpu)) {
            runner.installPlugin(new HivePlugin());
            runner.createCatalog("hive", "hive", Map.of(
                    "hive.metastore", "file",
                    "hive.metastore.catalog.dir", "local:///metastore",
                    "fs.local.enabled", "true",
                    "local.location", warehouse.toString(),
                    "hive.compression-codec", "ZSTD"));
            runner.execute(cpu, "CREATE SCHEMA hive.sf100");
            runner.execute(cpu,
                    """
                    CREATE TABLE hive.sf100.sample WITH (format = 'ORC') AS
                    SELECT * FROM (VALUES
                        (1, BIGINT '-9', DECIMAL '-3.17', DATE '1999-12-31', CAST('x ' AS CHAR(16)), CAST('abc' AS VARCHAR(50))),
                        (2, NULL, NULL, NULL, NULL, NULL),
                        (3, BIGINT '5', DECIMAL '127.66', DATE '2020-01-01', CAST('z' AS CHAR(16)), '中文')
                    ) AS t(id, quantity, amount, dt, code, title)
                    """);
            String sql = "SELECT title, amount, code, dt, quantity, id FROM hive.sf100.sample";
            check(runner, cpu, auto, sql, gpu ? "splits" : "fallback.device");
            check(runner, cpu, auto, sql + " WHERE id = 1", gpu ? "splits" : "fallback.device");
        }
        finally {
            deleteRecursively(warehouse, ALLOW_INSECURE);
        }
        System.out.println("PASS Hive ORC " + args[0]);
    }

    private static void check(StandaloneQueryRunner runner, Session cpu, Session auto, String sql, String expectedCounter)
    {
        resetCounters();
        var expected = runner.execute(cpu, sql + " ORDER BY id").getMaterializedRows();
        if (expected.isEmpty() || counters().values().stream().anyMatch(value -> value != 0)) {
            throw new AssertionError("Unexpected CPU scan " + counters());
        }
        var actual = runner.execute(auto, sql + " ORDER BY id").getMaterializedRows();
        if (!actual.equals(expected) || counters().get(expectedCounter) == 0 ||
                (expectedCounter.equals("splits") && (counters().get("rows") < expected.size() || counters().get("bytes") == 0 || counters().get("fallback.zstd") != 0))) {
            throw new AssertionError("Unexpected ORC scan " + counters() + ", expected " + expected + ", actual " + actual);
        }
        System.out.println(counters());
    }
}
