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
package io.trino.operator.join;

import io.trino.Session;
import io.trino.operator.RapidsBackend;
import io.trino.operator.RapidsBackend.MultiKeyJoinIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.SystemSessionProperties.RapidsMode.OFF;
import static io.trino.SystemSessionProperties.getRapidsMode;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;

/**
 * A partition owns one optional device index. Only chain heads are uploaded, so
 * position links, residual predicates, outer joins and payloads stay in Trino.
 */
public final class RapidsMultiKeyJoin
        implements AutoCloseable
{
    private static final int INSTANCE_SIZE = instanceSize(RapidsMultiKeyJoin.class);
    private static final int MIN_PROBE_ROWS = 1024;
    private static final long MAX_BUILD_KEY_BYTES = 64L << 20;

    @FunctionalInterface
    public interface IndexBuilder
    {
        Optional<MultiKeyJoinIndex> build(long[][] columns);
    }

    private final IndexBuilder builder;
    private final List<Type> types;
    private final List<Integer> joinChannels;
    private final List<ObjectArrayList<Block>> channels;
    private final BlockPositionIndex positions;
    private final int[] heads;

    @Nullable
    private MultiKeyJoinIndex index;
    private boolean declined;
    private boolean released;

    public static Optional<IndexBuilder> builderFor(Session session, int rows, List<Type> types)
    {
        if (types.size() < 2 || rows == 0 || rows > MAX_BUILD_KEY_BYTES / Long.BYTES / types.size() ||
                getRapidsMode(session) == OFF || !types.stream().allMatch(type -> type.equals(INTEGER) || type.equals(BIGINT))) {
            return Optional.empty();
        }
        return RapidsBackend.availableBackend().map(backend -> backend::buildMultiKeyJoin);
    }

    public RapidsMultiKeyJoin(
            IndexBuilder builder,
            List<Type> types,
            List<Integer> joinChannels,
            List<ObjectArrayList<Block>> channels,
            BlockPositionIndex positions,
            int[] keys)
    {
        this.builder = builder;
        this.types = types;
        this.joinChannels = joinChannels;
        this.channels = channels;
        this.positions = positions;

        // The hash slots already exclude NULL tuples and point at the start of each duplicate chain.
        int distinct = 0;
        for (int key : keys) {
            if (key >= 0) {
                distinct++;
            }
        }
        heads = new int[distinct];
        int next = 0;
        for (int key : keys) {
            if (key >= 0) {
                heads[next++] = key;
            }
        }
    }

    public static long estimatedSize(int rows, int channels)
    {
        // Also reserve the temporary host columns for the first large probe.
        return INSTANCE_SIZE + sizeOfIntArray(rows) + sizeOfObjectArray(channels) + sizeOfLongArray(rows) * channels;
    }

    public long reservedBytes()
    {
        return estimatedSize(heads.length, types.size());
    }

    private long[][] buildColumns()
    {
        long[][] columns = new long[types.size()][heads.length];
        for (int row = 0; row < heads.length; row++) {
            int block = positions.decodeBlockIndex(heads[row]);
            int position = positions.decodePosition(heads[row], block);
            for (int channel = 0; channel < types.size(); channel++) {
                Block values = channels.get(joinChannels.get(channel)).get(block);
                columns[channel][row] = types.get(channel).getLong(values, position);
            }
        }
        return columns;
    }

    public synchronized Optional<int[]> probe(int[] nonNullPositions, Page page)
    {
        checkState(!released, "Join index already released");
        if (declined || heads.length == 0 || nonNullPositions.length < MIN_PROBE_ROWS) {
            return Optional.empty();
        }
        if (index == null) {
            index = builder.build(buildColumns()).orElse(null);
            if (index == null) {
                declined = true;
                return Optional.empty();
            }
        }
        // JoinProbe already excluded positions with a null in any key column.
        long[][] probes = new long[types.size()][nonNullPositions.length];
        for (int channel = 0; channel < types.size(); channel++) {
            Block block = page.getBlock(channel);
            Type type = types.get(channel);
            long[] values = probes[channel];
            for (int row = 0; row < values.length; row++) {
                values[row] = type.getLong(block, nonNullPositions[row]);
            }
        }
        int[] matches = index.probe(probes);
        checkState(matches.length == nonNullPositions.length, "Wrong number of join matches");
        for (int row = 0; row < matches.length; row++) {
            if (matches[row] != -1) {
                matches[row] = heads[matches[row]];
            }
        }
        return Optional.of(matches);
    }

    @Override
    public synchronized void close()
    {
        released = true;
        if (index != null) {
            MultiKeyJoinIndex toClose = index;
            index = null;
            toClose.close();
        }
    }
}
