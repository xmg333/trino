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
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.ComparisonOperator;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

public final class TrackingBackend
        implements RapidsBackend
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
    public int[] partitionOrder(int[] partitions, int rows)
    {
        int[] output = delegate.partitionOrder(partitions, rows);
        exchanges.incrementAndGet();
        return output;
    }
}
