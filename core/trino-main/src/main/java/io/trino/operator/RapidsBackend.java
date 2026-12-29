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
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.ServiceLoader;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static io.trino.SystemSessionProperties.isRapidsEnabled;

public interface RapidsBackend
{
    boolean available();

    // A provider must decline an unsupported pipeline before consuming any input.
    default Optional<UnaryOperator<Page>> compile(RapidsPipeline pipeline)
    {
        return Optional.empty();
    }

    default Optional<Supplier<RapidsFinalAggregation.Accumulator>> compileFinal(RapidsFinalAggregation plan)
    {
        return Optional.empty();
    }

    record Partition(int id, Page page) {}

    // A single integral local hash channel follows LocalPartitionGenerator. Otherwise
    // the provider must invoke assignments exactly once on success, never on decline.
    default Optional<List<Partition>> partitionColumnar(Page page, int partitionCount, OptionalInt localHashChannel, Supplier<int[]> assignments, boolean local)
    {
        return Optional.empty();
    }

    // Return non-null matches in input order.
    int[] select(Block keys, ComparisonOperator operator, long value);

    enum Reduction
    {
        COUNT, MIN, MAX, SUM
    }

    // One partial BIGINT state per key, including the null group.
    Page aggregate(Block keys, Reduction reduction, Optional<Block> values);

    int[] topN(Block keys, SortOrder order, int limit);

    // The page contains only the requested keys, in sort order.
    default Optional<Function<Page, int[]>> ordering(List<Type> types, List<SortOrder> orders)
    {
        return Optional.empty();
    }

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

    // Column-major, distinct, non-null INTEGER/BIGINT tuples. Decline before creating device state.
    // The host columns are temporary and must not be retained by the index.
    default Optional<MultiKeyJoinIndex> buildMultiKeyJoin(long[][] buildColumns)
    {
        return Optional.empty();
    }

    interface MultiKeyJoinIndex
            extends AutoCloseable
    {
        // One index into the build tuples per non-null probe tuple in input order, or -1 for a miss.
        int[] probe(long[][] probeColumns);

        @Override
        default void close() {}
    }

    // One list of blocks per output column, in partition and row order. Do not retain host blocks.
    default Optional<JoinPayload> buildJoinPayload(List<Type> types, List<List<Block>> columns, int rows)
    {
        return Optional.empty();
    }

    interface JoinPayload
            extends AutoCloseable
    {
        // Each position selects one build row. The positive sentinel "rows" requests a null row.
        Page gather(int[] positions);

        @Override
        void close();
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
