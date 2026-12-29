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

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

import static io.trino.SystemSessionProperties.RapidsMode.OFF;
import static io.trino.SystemSessionProperties.getRapidsMode;

// Sort key columns on the device. Retain payload blocks and permute only the row addresses.
// The same permutation applies to in-memory sort, individual spill runs and window partitions.
final class RapidsOrdering
        extends PagesIndexOrdering
{
    private static final int MIN_ROWS = 4096;
    private static final long MAX_BATCH_BYTES = 128L << 20;
    private final OperatorContext context;
    private final List<Integer> channels;
    private final Function<Page, int[]> order;

    private RapidsOrdering(OperatorContext context, PagesIndexOrdering cpu, List<Integer> channels, Function<Page, int[]> order)
    {
        super(cpu.getComparator());
        this.context = context;
        this.channels = List.copyOf(channels);
        this.order = order;
    }

    static PagesIndexOrdering create(OperatorContext context, PagesIndex index, List<Integer> channels, List<SortOrder> orders)
    {
        PagesIndexOrdering cpu = index.createPagesIndexComparator(channels, orders);
        if (getRapidsMode(context.getSession()) == OFF || channels.isEmpty()) {
            return cpu;
        }
        List<Type> types = channels.stream().map(index::getType).toList();
        if (types.stream().anyMatch(type -> type instanceof VarcharType varchar && varchar.isUnbounded())) {
            return cpu;
        }
        return RapidsBackend.forSession(context.getSession())
                .flatMap(backend -> backend.ordering(types, orders))
                .<PagesIndexOrdering>map(order -> new RapidsOrdering(context, cpu, channels, order))
                .orElse(cpu);
    }

    @Override
    public void sort(PagesIndex index, int start, int end)
    {
        int size = end - start;
        long bytesPerRow = Long.BYTES + Integer.BYTES;
        for (int channel : channels) {
            Type type = index.getType(channel);
            if (type instanceof VarcharType varchar) {
                bytesPerRow += 32L + 4L * varchar.getBoundedLength();
            }
            else {
                bytesPerRow += 16;
            }
        }
        long bytes = size * bytesPerRow;
        if (size < MIN_ROWS || bytes > MAX_BATCH_BYTES) {
            super.sort(index, start, end);
            return;
        }

        var memory = context.aggregateUserMemoryContext().newLocalMemoryContext(RapidsOrdering.class.getSimpleName());
        try {
            if (!memory.trySetBytes(bytes)) {
                super.sort(index, start, end);
                return;
            }
            Block[] keys = new Block[channels.size()];
            for (int field = 0; field < channels.size(); field++) {
                int channel = channels.get(field);
                var builder = index.getType(channel).createBlockBuilder(null, size);
                for (int position = start; position < end; position++) {
                    index.appendTo(channel, position, builder);
                }
                keys[field] = builder.build();
            }
            int[] positions = order.apply(new Page(size, keys));
            if (positions.length != size) {
                throw new IllegalStateException("Invalid sort result size");
            }
            long[] addresses = index.getValueAddresses().elements();
            long[] original = Arrays.copyOfRange(addresses, start, end);
            for (int row = 0; row < size; row++) {
                addresses[start + row] = original[positions[row]];
            }
        }
        finally {
            memory.close();
        }
    }
}
