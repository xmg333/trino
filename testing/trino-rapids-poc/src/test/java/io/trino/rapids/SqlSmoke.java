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
import io.trino.execution.QueryInfo;
import io.trino.operator.OperatorStats;
import io.trino.operator.RapidsBackend;
import io.trino.operator.RapidsFilterProjectOperator;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.MaterializedResult;
import io.trino.testing.StandaloneQueryRunner;

import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static io.trino.SystemSessionProperties.RAPIDS_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;

public final class SqlSmoke
{
    private SqlSmoke() {}

    public static void main(String[] args)
    {
        RapidsBackend backend = args[0].equals("reference") ? new ReferenceBackend() : ServiceLoader.load(RapidsBackend.class).stream()
                                                                                       .filter(provider -> provider.type() == CudfBackend.class)
                                                                                       .findFirst().orElseThrow().get();
        TrackingBackend.delegate = backend;
        boolean available = backend.available();
        if (args[0].equals("gpu") && (!(backend instanceof CudfBackend) || !available)) {
            throw new IllegalStateException("GPU mode requires a working cuDF device");
        }
        if (available && !(RapidsBackend.availableBackend().orElseThrow() instanceof TrackingBackend)) {
            throw new IllegalStateException("Expected test provider to load before the production provider");
        }
        System.out.println("Backend " + backend.getClass().getSimpleName() + ", available=" + available);
        Session session = testSessionBuilder().setSystemProperty("task_concurrency", "4").build();
        Session enabled = Session.builder(session).setSystemProperty(RAPIDS_ENABLED, "true").build();
        try (StandaloneQueryRunner runner = new StandaloneQueryRunner(session)) {
            runner.installPlugin(new TpchPlugin());
            runner.createCatalog("tpch", "tpch", Map.of("tpch.predicate-pushdown-enabled", "false"));
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT k FROM UNNEST(ARRAY[INTEGER '-1', 0, 1, NULL, 3]) AS t(k)
                    WHERE k >= 0 AND k < 3 ORDER BY k
                    """,
                    available);
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT k, sum(v) FROM (VALUES (1, BIGINT '3'), (1, -5), (2, NULL), (NULL, 6)) AS t(k, v)
                    GROUP BY k ORDER BY k
                    """,
                    false);
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT k, sum(v) FROM (VALUES (1, BIGINT '9223372036854775807'), (1, -1), (NULL, NULL)) AS t(k, v)
                    GROUP BY k ORDER BY k
                    """,
                    false);
            if (available && TrackingBackend.groups.get() == 0) {
                throw new AssertionError("Missing INTEGER group key with BIGINT sum");
            }
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT a.k, b.v FROM (VALUES (-1), (0), (NULL), (2)) AS a(k)
                    LEFT JOIN (VALUES (-1, 1), (-1, 2), (NULL, 3), (1, 4)) AS b(k, v)
                    ON a.k = b.k ORDER BY 1, 2
                    """,
                    false);
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT a.k, b.v FROM UNNEST(sequence(-2048, 2048)) AS a(k)
                    LEFT JOIN (VALUES (-1, 1), (-1, 2), (NULL, 3), (1, 4)) AS b(k, v)
                    ON a.k = b.k ORDER BY 1, 2
                    """,
                    false);
            if (available && TrackingBackend.probes.get() == 0) {
                throw new AssertionError("Missing INTEGER join probe");
            }
            for (String predicate : List.of(
                    "nationkey > 10",
                    "10 >= nationkey",
                    "nationkey < 5",
                    "nationkey >= 19",
                    "nationkey = 2",
                    "nationkey <> 3",
                    "nationkey > 999")) {
                String sql = "SELECT name, nationkey FROM tpch.tiny.nation WHERE " + predicate + " ORDER BY nationkey";
                check(runner, session, enabled, sql, available);
            }
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT ordinal, key
                    FROM UNNEST(ARRAY[BIGINT '1', NULL, -1, 1, 0]) WITH ORDINALITY AS t(key, ordinal)
                    WHERE key > 0
                    ORDER BY ordinal
                    """,
                    available);
            check(runner, session, enabled, "SELECT count(*) FROM tpch.tiny.orders WHERE orderkey > 100", available);
            check(runner, session, enabled, "SELECT name FROM tpch.tiny.nation WHERE length(name) > 5 ORDER BY name", false);
            check(runner, session, enabled, "SELECT custkey, count(*) FROM tpch.tiny.orders GROUP BY custkey ORDER BY custkey", false);
            check(runner, session, enabled, "SELECT a.nationkey, b.regionkey FROM tpch.tiny.nation a JOIN tpch.tiny.region b ON a.regionkey = b.regionkey ORDER BY 1, 2", false);
            check(runner, session, enabled, "SELECT a.nationkey, b.nationkey FROM tpch.tiny.nation a LEFT JOIN tpch.tiny.nation b ON a.regionkey = b.regionkey ORDER BY 1, 2", false);
            for (String function : List.of("min", "max", "count")) {
                check(runner, session, enabled, "SELECT custkey, " + function + "(nullif(orderkey, 1)) FROM tpch.tiny.orders GROUP BY custkey ORDER BY custkey", false);
            }
            check(runner, session, enabled, "SELECT orderkey FROM tpch.tiny.orders ORDER BY orderkey DESC LIMIT 7", false);
            check(runner, session, enabled, "SELECT nullif(orderkey, 1) AS k FROM tpch.tiny.orders ORDER BY k ASC NULLS FIRST LIMIT 8", false);
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT nullif(regionkey, 1) AS k, count(nullif(nationkey, 2))
                    FROM tpch.tiny.nation GROUP BY 1 ORDER BY 1
                    """,
                    false);
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT n.nationkey, r.name
                    FROM tpch.tiny.nation n LEFT JOIN tpch.tiny.region r ON n.nationkey = r.regionkey
                    ORDER BY 1
                    """,
                    false);
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT nullif(orderkey, 1) AS k FROM tpch.tiny.orders
                    ORDER BY k DESC NULLS LAST LIMIT 9
                    """,
                    false);
            check(runner,
                    session,
                    enabled,
                    """
                    SELECT custkey, count(*) FROM tpch.tiny.orders WHERE orderkey > 100
                    GROUP BY custkey ORDER BY custkey LIMIT 11
                    """,
                    available);
            check(runner, session, enabled, "SELECT count(*) FROM tpch.tiny.orders o JOIN tpch.tiny.customer c ON o.custkey = c.custkey", false);
            System.out.println("Backend calls: aggregate=%d probe=%d exchange=%d topN=%d".formatted(
                    TrackingBackend.groups.get(), TrackingBackend.probes.get(), TrackingBackend.exchanges.get(), TrackingBackend.topPages.get()));
            if (available && (TrackingBackend.groups.get() == 0 || TrackingBackend.probes.get() == 0 ||
                    TrackingBackend.exchanges.get() == 0 || TrackingBackend.topPages.get() == 0)) {
                throw new AssertionError("Missing backend execution");
            }
        }
        if (available && (TrackingBackend.builds.get() == 0 || TrackingBackend.builds.get() != TrackingBackend.releases.get())) {
            throw new AssertionError("Unbalanced join index lifecycle: %d builds, %d releases".formatted(TrackingBackend.builds.get(), TrackingBackend.releases.get()));
        }
    }

    private static void check(StandaloneQueryRunner runner, Session session, Session enabled, String sql, boolean expectOperator)
    {
        MaterializedResult expected = execute(runner, session, sql, false);
        MaterializedResult result = execute(runner, enabled, sql, expectOperator);
        if (!result.equals(expected)) {
            throw new AssertionError("Result mismatch for " + sql);
        }
        System.out.println("PASS rows=%d rapidsFilter=%s %s".formatted(result.getRowCount(), expectOperator, sql));
    }

    private static MaterializedResult execute(StandaloneQueryRunner runner, Session session, String sql, boolean expectOperator)
    {
        var query = runner.executeWithPlan(session, sql);
        var done = new CompletableFuture<QueryInfo>();
        runner.getCoordinator().addFinalQueryInfoListener(query.queryId(), done::complete);
        var stats = done.orTimeout(30, TimeUnit.SECONDS).join().getQueryStats().getOperatorSummaries();
        long inputs = stats.stream()
                .filter(operator -> operator.getOperatorType().equals(RapidsFilterProjectOperator.class.getSimpleName()))
                .mapToLong(OperatorStats::getInputPositions)
                .sum();
        if ((inputs > 0) != expectOperator) {
            throw new AssertionError("Unexpected RAPIDS input count %d for %s, operators %s"
                    .formatted(inputs, sql, stats.stream().map(OperatorStats::getOperatorType).toList()));
        }
        return query.result();
    }
}
