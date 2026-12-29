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

import io.trino.operator.RapidsBackend;
import io.trino.operator.RapidsFinalAggregation;
import io.trino.operator.RapidsPipeline;
import io.trino.operator.join.RapidsHashJoinProvider;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

public final class TrackingBackend
        implements RapidsBackend, RapidsHashJoinProvider
{
    static final AtomicLong filters = new AtomicLong();
    static final AtomicLong filterRows = new AtomicLong();
    static final AtomicLong aggregateRows = new AtomicLong();
    static final AtomicLong builds = new AtomicLong();
    static final AtomicLong releases = new AtomicLong();
    static final AtomicLong buildRows = new AtomicLong();
    static final AtomicLong avoidedRows = new AtomicLong();
    static final AtomicLong groups = new AtomicLong();
    static final AtomicLong topPages = new AtomicLong();
    static final AtomicLong probes = new AtomicLong();
    static final AtomicLong exchanges = new AtomicLong();
    static RapidsBackend delegate;

    @Override
    public boolean available()
    {
        return delegate.available();
    }

    @Override
    public Optional<UnaryOperator<Page>> compile(RapidsPipeline pipeline)
    {
        return delegate.compile(pipeline).map(operation -> page -> {
            Page result = operation.apply(page);
            if (!pipeline.predicates().isEmpty()) {
                filters.incrementAndGet();
                filterRows.addAndGet(page.getPositionCount());
            }
            if (!pipeline.measures().isEmpty()) {
                groups.incrementAndGet();
                aggregateRows.addAndGet(page.getPositionCount());
            }
            return result;
        });
    }

    @Override
    public Optional<Supplier<RapidsFinalAggregation.Accumulator>> compileFinal(RapidsFinalAggregation plan)
    {
        return delegate.compileFinal(plan);
    }

    @Override
    public Optional<RapidsHashJoinProvider.Index> buildHashJoin(List<Type> keyTypes, List<List<Block>> keyColumns, int rows)
    {
        if (delegate instanceof RapidsHashJoinProvider provider) {
            return provider.buildHashJoin(keyTypes, keyColumns, rows);
        }
        return Optional.empty();
    }

    @Override
    public Optional<List<Partition>> partitionColumnar(Page page, int partitionCount, OptionalInt localHashChannel, Supplier<int[]> assignments, boolean local)
    {
        return delegate.partitionColumnar(page, partitionCount, localHashChannel, assignments, local);
    }

    @Override
    public int[] select(Block keys, ComparisonOperator operator, long value)
    {
        filters.incrementAndGet();
        filterRows.addAndGet(keys.getPositionCount());
        return delegate.select(keys, operator, value);
    }

    @Override
    public Page aggregate(Block keys, Reduction reduction, Optional<Block> counted)
    {
        Page output = delegate.aggregate(keys, reduction, counted);
        groups.incrementAndGet();
        aggregateRows.addAndGet(keys.getPositionCount());
        return output;
    }

    @Override
    public Optional<Function<Page, int[]>> ordering(List<Type> types, List<SortOrder> orders)
    {
        return delegate.ordering(types, orders).map(sort -> page -> {
            int[] result = sort.apply(page);
            topPages.incrementAndGet();
            return result;
        });
    }

    @Override
    public int[] topN(Block keys, SortOrder order, int limit)
    {
        int[] result = delegate.topN(keys, order, limit);
        topPages.incrementAndGet();
        return result;
    }

    @Override
    public int[] probe(long[] build, long[] keys)
    {
        int[] output = delegate.probe(build, keys);
        probes.incrementAndGet();
        return output;
    }

    @Override
    public JoinIndex buildJoin(long[] build)
    {
        JoinIndex index = delegate.buildJoin(build);
        int size = build.length;
        builds.incrementAndGet();
        buildRows.addAndGet(size);
        return new JoinIndex()
        {
            private boolean used;

            @Override
            public int[] probe(long[] keys)
            {
                int[] output = index.probe(keys);
                probes.incrementAndGet();
                if (used) {
                    avoidedRows.addAndGet(size);
                }
                used = true;
                return output;
            }

            @Override
            public void close()
            {
                index.close();
                releases.incrementAndGet();
            }
        };
    }

    @Override
    public Optional<MultiKeyJoinIndex> buildMultiKeyJoin(long[][] columns)
    {
        return delegate.buildMultiKeyJoin(columns).map(index -> {
            int size = columns[0].length;
            builds.incrementAndGet();
            buildRows.addAndGet(size);
            return new MultiKeyJoinIndex()
            {
                private boolean used;

                @Override
                public int[] probe(long[][] keys)
                {
                    int[] output = index.probe(keys);
                    probes.incrementAndGet();
                    if (used) {
                        avoidedRows.addAndGet(size);
                    }
                    used = true;
                    return output;
                }

                @Override
                public void close()
                {
                    index.close();
                    releases.incrementAndGet();
                }
            };
        });
    }

    @Override
    public Optional<JoinPayload> buildJoinPayload(List<Type> types, List<List<Block>> columns, int rows)
    {
        return delegate.buildJoinPayload(types, columns, rows).map(payload -> {
            CudfPipeline.payloadBuilds.increment();
            CudfPipeline.payloadBuildRows.add(rows);
            return new JoinPayload()
            {
                @Override
                public Page gather(int[] positions)
                {
                    Page result = payload.gather(positions);
                    CudfPipeline.payloadBatches.increment();
                    CudfPipeline.payloadRows.add(result.getPositionCount());
                    CudfPipeline.payloadOutputBytes.add(result.getSizeInBytes());
                    return result;
                }

                @Override
                public void close()
                {
                    payload.close();
                    CudfPipeline.payloadReleases.increment();
                }
            };
        });
    }

    @Override
    public int[] partitionOrder(int[] partitions, int rows)
    {
        int[] output = delegate.partitionOrder(partitions, rows);
        exchanges.incrementAndGet();
        return output;
    }
}
