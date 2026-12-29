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
import io.trino.operator.join.RapidsHashJoinProvider;
import io.trino.operator.join.RapidsHashJoinProvider.Index;
import io.trino.operator.join.RapidsHashJoinProvider.Matches;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.operator.join.RapidsHashJoinProvider.MAX_MATCH_ROWS;

// One unpartitioned cuDF index per bridge. The build pages are immutable once lent.
// Retain their row order to gather arbitrary payload types from the original pages.
final class RapidsHashJoin
        implements AutoCloseable
{
    private static final int MAX_BUILD_ROWS = 16 << 20;
    private static final int MAX_BLOCKS = 262_144;

    private final List<Type> types;
    private final List<Integer> keys;
    private final List<Integer> outputs;
    private final PagesIndex[] partitions;
    private final int[] offsets;
    private final RapidsHashJoinProvider provider;
    private int registered;
    private int rows;
    private int blocks;
    private boolean disabled;
    @Nullable
    private Index device;

    RapidsHashJoin(List<Type> types, List<Integer> keys, List<Integer> outputs, int count, RapidsHashJoinProvider provider)
    {
        this.types = List.copyOf(types);
        this.keys = List.copyOf(keys);
        this.outputs = List.copyOf(outputs);
        this.partitions = new PagesIndex[count];
        this.offsets = new int[count + 1];
        this.provider = provider;
    }

    synchronized boolean register(int partition, PagesIndex build, List<Integer> hashChannels, List<Integer> outputChannels)
    {
        checkState(partitions[partition] == null, "Duplicate build partition");
        long count = (long) rows + build.getPositionCount();
        long references = (long) blocks + (long) keys.size() * build.getChannel(keys.getFirst()).size();
        if (disabled || !keys.equals(hashChannels) || !outputs.equals(outputChannels) ||
                count > MAX_BUILD_ROWS || references > MAX_BLOCKS) {
            disabled = true;
            return false;
        }

        partitions[partition] = build;
        rows = (int) count;
        blocks = (int) references;
        if (++registered == partitions.length) {
            for (int i = 0; i < partitions.length; i++) {
                offsets[i + 1] = offsets[i] + partitions[i].getPositionCount();
            }
        }
        return true;
    }

    synchronized boolean ready()
    {
        return !disabled && registered == partitions.length && rows > 0;
    }

    private synchronized Optional<Index> index()
    {
        if (!ready()) {
            return Optional.empty();
        }
        if (device == null) {
            ImmutableList.Builder<List<Block>> columns = ImmutableList.builder();
            for (int channel : keys) {
                ImmutableList.Builder<Block> column = ImmutableList.builder();
                for (PagesIndex partition : partitions) {
                    column.addAll(partition.getChannel(channel));
                }
                columns.add(column.build());
            }
            device = provider.buildHashJoin(types, columns.build(), rows).orElse(null);
            disabled = device == null;
            if (device != null) {
                List<Type> outputTypes = outputs.stream().map(partitions[0]::getType).toList();
                if (outputs.isEmpty() || (RapidsJoinPayload.supports(outputTypes) && (long) blocks * outputs.size() <= (long) MAX_BLOCKS * keys.size())) {
                    ImmutableList.Builder<List<Block>> payload = ImmutableList.builder();
                    for (int channel : outputs) {
                        ImmutableList.Builder<Block> column = ImmutableList.builder();
                        for (PagesIndex partition : partitions) {
                            column.addAll(partition.getChannel(channel));
                        }
                        payload.add(column.build());
                    }
                    device.attachPayload(outputTypes, payload.build());
                }
            }
        }
        return Optional.ofNullable(device);
    }

    Optional<Matches> probe(Page page, boolean left)
    {
        if (page.getChannelCount() != keys.size() || page.getPositionCount() > MAX_MATCH_ROWS) {
            return Optional.empty();
        }
        return index().flatMap(hash -> hash.probe(page, left));
    }

    void appendTo(int position, PageBuilder output)
    {
        checkState(position >= 0 && position < rows, "Invalid build position");
        if (outputs.isEmpty()) {
            return;
        }

        // Upper bound rather than exact binary search, since empty partitions share offsets.
        int low = 0;
        int high = partitions.length;
        while (low + 1 < high) {
            int middle = (low + high) >>> 1;
            if (offsets[middle] <= position) {
                low = middle;
            }
            else {
                high = middle;
            }
        }
        for (int i = 0; i < outputs.size(); i++) {
            partitions[low].appendTo(outputs.get(i), position - offsets[low], output.getBlockBuilder(i));
        }
    }

    @Override
    public synchronized void close()
    {
        disabled = true;
        if (device != null) {
            Index hash = device;
            device = null;
            hash.close();
        }
    }
}
