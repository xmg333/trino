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
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.RapidsBackend.Partition;
import io.trino.operator.exchange.LocalPartitionGenerator;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;

public final class ColumnarExchangeSmoke
{
    private ColumnarExchangeSmoke() {}

    public static void main(String[] args)
    {
        if (!new CudfBackend().available()) {
            throw new AssertionError("Requires CUDA");
        }
        long before = Rmm.getTotalBytesAllocated();
        int rows = 16473;
        int[] sequence = new int[rows];
        int[] dictionary = new int[rows];
        long[] random = new long[rows];
        var values = new Random(5);
        long[] validity = new long[(rows + 63) / 64];
        for (int i = 0; i < rows; i++) {
            sequence[i] = i;
            dictionary[i] = i % 257;
            random[i] = values.nextLong();
            if (i % 7 != 0) {
                validity[i / 64] |= 1L << i;
            }
        }
        random[1] = Long.MIN_VALUE;
        random[2] = Long.MAX_VALUE;
        var longs = new LongArrayBlock(rows, Optional.of(validity), random);
        Block ints = new IntArrayBlock(rows, Optional.of(validity), values.ints(rows).toArray());
        var positions = new IntArrayBlock(rows, Optional.empty(), sequence);
        Page page = new Page(positions, longs, ints.getPositions(dictionary, 0, rows));
        for (int count : List.of(2, 16, 128)) {
            check(page, BIGINT, 1, count);
            check(page, INTEGER, 2, count);
        }
        if (CudfColumnarExchange.partition(page.getRegion(0, 11), 16, OptionalInt.empty(), () -> {
            throw new AssertionError("Declining a page must not advance the partition function");
        }, false).isPresent()) {
            throw new AssertionError("Expected a small-page fallback");
        }
        if (Rmm.getTotalBytesAllocated() != before) {
            throw new AssertionError("Leaked columnar exchange buffers");
        }
        System.out.println("PASS ColumnarExchangeSmoke");
    }

    private static void compareFallback(Page page, int[] assignments, int count, List<Partition> result)
    {
        List<Partition> expected = CudfColumnarExchange.useAssignments(page, assignments, count);
        if (result.size() != expected.size()) {
            throw new AssertionError("Different destination count after fallback");
        }
        for (int i = 0; i < expected.size(); i++) {
            Page first = expected.get(i).page();
            Page second = result.get(i).page();
            if (expected.get(i).id() != result.get(i).id() || first.getPositionCount() != second.getPositionCount()) {
                throw new AssertionError("Different partition sizes after fallback");
            }
            for (int row = 0; row < first.getPositionCount(); row++) {
                if (INTEGER.getInt(first.getBlock(0), row) != INTEGER.getInt(second.getBlock(0), row)) {
                    throw new AssertionError("Changed row order after fallback");
                }
            }
        }
    }

    private static void check(Page page, Type type, int channel, int count)
    {
        int rows = page.getPositionCount();
        var generator = new LocalPartitionGenerator(createChannelsHashGenerator(List.of(type), new int[] {channel}, new NullSafeHashCompiler(new TypeOperators())), count);
        int[] partitions = new int[rows + 8];
        generator.getPartitions(page, 0, rows, partitions);
        for (boolean local : List.of(false, true)) {
            var calls = new AtomicInteger();
            List<Partition> output = CudfColumnarExchange.partition(page, count, local ? OptionalInt.of(channel) : OptionalInt.empty(), () -> {
                calls.incrementAndGet();
                return partitions;
            }, local).orElseThrow();
            if (calls.get() != (local ? 0 : 1)) {
                throw new AssertionError("Unexpected host partition function call");
            }
            compareFallback(page, partitions, count, output);
            boolean[] seen = new boolean[rows];
            for (var split : output) {
                int previous = -1;
                for (int i = 0; i < split.page().getPositionCount(); i++) {
                    int row = INTEGER.getInt(split.page().getBlock(0), i);
                    if (row <= previous || seen[row] || partitions[row] != split.id()) {
                        throw new AssertionError("Invalid partition for %s row %d, expected %d, saw %d".formatted(type, row, partitions[row], split.id()));
                    }
                    seen[row] = true;
                    previous = row;
                    for (int c = 0; c < page.getChannelCount(); c++) {
                        Type physical = c == 1 ? BIGINT : INTEGER;
                        var left = page.getBlock(c);
                        var right = split.page().getBlock(c);
                        if (left.isNull(row) != right.isNull(i) || (!left.isNull(row) && physical.getLong(left, row) != physical.getLong(right, i))) {
                            throw new AssertionError("Invalid payload channel %s at row %s".formatted(c, row));
                        }
                    }
                }
            }
            for (boolean found : seen) {
                if (!found) {
                    throw new AssertionError("Dropped an exchange row");
                }
            }
        }
    }
}
