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
package io.trino.operator;

import io.trino.Session;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.ComparisonOperator;

import java.util.Optional;
import java.util.ServiceLoader;

import static io.trino.SystemSessionProperties.isRapidsEnabled;

public interface RapidsBackend
{
    boolean available();

    // Return non-null matches in input order.
    int[] select(Block keys, ComparisonOperator operator, long value);

    enum Reduction
    {
        COUNT, MIN, MAX, SUM
    }

    // One partial BIGINT state per key, including the null group.
    Page aggregate(Block keys, Reduction reduction, Optional<Block> values);

    int[] topN(Block keys, SortOrder order, int limit);

    // Index into the unique build keys for each probe, or -1 for a miss.
    int[] probe(long[] build, long[] probes);

    // One lazily created index per build partition, owned by the hash builder.
    default JoinIndex buildJoin(long[] build)
    {
        return probes -> probe(build, probes);
    }

    interface JoinIndex
            extends AutoCloseable
    {
        int[] probe(long[] probes);

        @Override
        default void close() {}
    }

    // Stable permutation by partition ID. Only the first rows entries are valid.
    int[] partitionOrder(int[] partitions, int rows);

    static Optional<RapidsBackend> forSession(Session session)
    {
        if (!isRapidsEnabled(session)) {
            return Optional.empty();
        }
        return availableBackend();
    }

    static Optional<RapidsBackend> availableBackend()
    {
        return Holder.INSTANCE.filter(RapidsBackend::available);
    }

    class Holder
    {
        private static final Optional<RapidsBackend> INSTANCE = ServiceLoader.load(RapidsBackend.class, RapidsBackend.class.getClassLoader()).findFirst();

        private Holder() {}
    }
}
