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
import io.trino.operator.RapidsBackend;
import io.trino.spi.Page;
import io.trino.testing.StandaloneQueryRunner;

import java.util.List;

import static io.trino.SystemSessionProperties.RAPIDS_MODE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;

public final class PipelineSmoke
{
    private PipelineSmoke() {}

    public static void main(String[] args)
    {
        verifySplit();
        if (List.of(args).equals(List.of("plan"))) {
            System.out.println("PASS batch retries");
            return;
        }
        if (!List.of(args).equals(List.of("gpu"))) {
            throw new IllegalArgumentException("Expected plan or gpu");
        }
        TrackingBackend.delegate = new CudfBackend();
        if (!(RapidsBackend.availableBackend().orElseThrow() instanceof TrackingBackend)) {
            throw new IllegalStateException("Expected a working GPU behind the tracking provider");
        }
        Session cpu = testSessionBuilder().setSystemProperty("task_concurrency", "4").build();
        Session gpu = Session.builder(cpu).setSystemProperty(RAPIDS_MODE, "AUTO").build();
        try (var runner = new StandaloneQueryRunner(cpu)) {
            for (String sql : List.of(
                    """
                    SELECT k FROM UNNEST(ARRAY[1, 2, 3, 4, NULL, 7, 9]) AS t(k)
                    WHERE k IN (1, 7, 9) OR k IS NULL ORDER BY k
                    """,
                    """
                    SELECT k, v FROM (VALUES (1, NULL), (2, 7), (NULL, 2), (8, 11), (7, 12)) AS t(k, v)
                    WHERE k IN (1, 7) OR v = 2 OR v IS NULL ORDER BY k
                    """,
                    """
                    SELECT k, s, sum(v), avg(v), count(v), count(*), min(v), max(v), avg(n)
                    FROM (VALUES (1, 'a', DECIMAL '999999999999999.99', BIGINT '6'),
                                 (1, 'a', DECIMAL '-1.20', BIGINT '7'), (1, 'a', NULL, NULL),
                                 (NULL, 'x', NULL, NULL), (0, NULL, DECIMAL '0.00', -9)) AS t(k, s, v, n)
                    GROUP BY 1, 2 ORDER BY 1, 2
                    """,
                    """
                    SELECT key, sum(value), count(*) FROM (
                        SELECT CAST(mod(n, 9) AS INTEGER) AS key, CAST(n AS DECIMAL(12,2)) AS value
                        FROM UNNEST(sequence(1, 9000)) t(n))
                    WHERE key IN (1, 3, 8) GROUP BY 1 ORDER BY 1
                    """,
                    """
                    SELECT n, nullif(mod(n, 31), 0) k FROM UNNEST(sequence(1, 9000)) t(n)
                    ORDER BY k DESC NULLS FIRST, n LIMIT 57
                    """,
                    """
                    SELECT n, rank() OVER (ORDER BY nullif(mod(n, 31), 0) NULLS LAST, n DESC) r
                    FROM UNNEST(sequence(1, 9000)) t(n) ORDER BY n
                    """)) {
                var expected = runner.execute(cpu, sql).getMaterializedRows();
                var actual = runner.execute(gpu, sql).getMaterializedRows();
                if (expected.isEmpty() || !expected.equals(actual)) {
                    throw new AssertionError("CPU/GPU mismatch for " + sql);
                }
            }
            if (TrackingBackend.filters.get() == 0 || TrackingBackend.groups.get() == 0 || TrackingBackend.topPages.get() == 0) {
                throw new AssertionError("GPU calls filter=" + TrackingBackend.filters + " aggregate=" + TrackingBackend.groups + " order=" + TrackingBackend.topPages);
            }
        }
        System.out.println("PASS GPU pipelines");
    }

    private static void verifySplit()
    {
        var builder = BIGINT.createFixedSizeBlockBuilder(9);
        for (int index = 0; index < 9; index++) {
            BIGINT.writeLong(builder, index);
        }
        var input = new Page(builder.build());
        Page output = CudfBatchRetry.execute(input, List.of(BIGINT), page -> {
            if (page.getPositionCount() > 2) {
                throw new OutOfMemoryError("rmm::bad_alloc");
            }
            return page;
        });
        if (output.getPositionCount() != input.getPositionCount()) {
            throw new AssertionError("Rows missing after batch split");
        }
        for (int row = 0; row < output.getPositionCount(); row++) {
            if (BIGINT.getLong(output.getBlock(0), row) != row) {
                throw new AssertionError("Order changed after batch split");
            }
        }
        var heap = new OutOfMemoryError("Java heap space");
        try {
            CudfBatchRetry.execute(input, List.of(BIGINT), _ -> { throw heap; });
            throw new AssertionError("Expected failure");
        }
        catch (OutOfMemoryError failure) {
            if (heap != failure) {
                throw failure;
            }
        }
    }
}
