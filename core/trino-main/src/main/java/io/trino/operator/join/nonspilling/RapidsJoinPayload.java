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
package io.trino.operator.join.nonspilling;

import com.google.common.collect.ImmutableList;
import io.trino.operator.PagesIndex;
import io.trino.operator.RapidsBackend.JoinPayload;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.toIntExact;

// One lazily uploaded table per join bridge, shared by its probe drivers.
// Keep the full build order, including duplicate and null keys, not just hash chain heads.
final class RapidsJoinPayload
        implements AutoCloseable
{
    private static final int MIN_BATCH_ROWS = 4096;
    private static final long MAX_BUILD_BYTES = 64L << 20;
    private static final int MAX_BLOCKS = 262_144;

    @FunctionalInterface
    interface Builder
    {
        Optional<JoinPayload> build(List<Type> types, List<List<Block>> columns, int rows);
    }

    private record Partition(int rows, List<List<Block>> columns) {}

    private final List<Type> types;
    private final Builder builder;
    private final Partition[] partitions;
    private final int[] offsets;
    private final int rowShift;
    private final int rowBytes;
    private int registered;
    private int rows;
    private int blocks;
    private boolean disabled;
    @Nullable
    private JoinPayload device;

    static boolean supports(List<Type> types)
    {
        return !types.isEmpty() && types.stream().allMatch(type ->
                type.equals(INTEGER) || type.equals(BIGINT) || type.equals(DATE) || (type instanceof DecimalType decimal && decimal.isShort()));
    }

    RapidsJoinPayload(List<Type> types, int partitionCount, Builder builder)
    {
        this.types = types;
        this.builder = builder;
        partitions = new Partition[partitionCount];
        offsets = new int[partitionCount + 1];
        // Single-partition lookups return plain row numbers.
        rowShift = partitionCount == 1 ? 0 : PartitionedLookupSource.rowShift(partitionCount);
        rowBytes = types.stream().mapToInt(type -> ((FixedWidthType) type).getFixedSize() + 1).sum();
    }

    int rowBytes()
    {
        return rowBytes;
    }

    synchronized void register(int partition, PagesIndex index, List<Integer> channels)
    {
        if (disabled) {
            return;
        }
        checkState(partitions[partition] == null && channels.size() == types.size(), "Invalid build partition");
        long count = (long) rows + index.getPositionCount();
        long references = (long) blocks + (long) channels.size() * index.getChannel(channels.getFirst()).size();
        if (count > MAX_BUILD_BYTES / rowBytes || references > MAX_BLOCKS) {
            close();
            return;
        }
        // The non-spilling builder never sorts its index. These blocks are already owned by the hash.
        List<List<Block>> columns = channels.stream().<List<Block>>map(index::getChannel).toList();
        partitions[partition] = new Partition(index.getPositionCount(), columns);
        rows = toIntExact(count);
        blocks = toIntExact(references);
        registered++;
        if (registered == partitions.length) {
            for (int part = 0; part < partitions.length; part++) {
                offsets[part + 1] = offsets[part] + partitions[part].rows();
            }
        }
    }

    synchronized boolean ready()
    {
        return !disabled && registered == partitions.length && rows > 0;
    }

    synchronized Optional<Page> gather(long[] positions, int size)
    {
        if (!ready() || size < MIN_BATCH_ROWS) {
            return Optional.empty();
        }

        int[] indices = new int[size];
        int matches = 0;
        for (int i = 0; i < size; i++) {
            long position = positions[i];
            if (position == -1) {
                // cuDF negative gather indices count from the end, so use a positive out-of-bounds index.
                indices[i] = rows;
                continue;
            }
            int partition = (int) (position & (partitions.length - 1));
            int row = toIntExact(position >>> rowShift);
            checkState(row < offsets[partition + 1] - offsets[partition], "Invalid build row");
            indices[i] = offsets[partition] + row;
            matches++;
        }
        if (matches == 0) {
            return Optional.empty();
        }

        if (device == null) {
            ImmutableList.Builder<List<Block>> columns = ImmutableList.builder();
            for (int channel = 0; channel < types.size(); channel++) {
                ImmutableList.Builder<Block> column = ImmutableList.builder();
                for (Partition partition : partitions) {
                    column.addAll(partition.columns().get(channel));
                }
                columns.add(column.build());
            }
            device = builder.build(types, columns.build(), rows).orElse(null);
            Arrays.fill(partitions, null);
            if (device == null) {
                disabled = true;
                return Optional.empty();
            }
        }

        Page result = device.gather(indices);
        checkState(result.getPositionCount() == size && result.getChannelCount() == types.size(), "Invalid payload dimensions");
        return Optional.of(result);
    }

    @Override
    public synchronized void close()
    {
        disabled = true;
        Arrays.fill(partitions, null);
        if (device != null) {
            JoinPayload toClose = device;
            device = null;
            toClose.close();
        }
    }
}
