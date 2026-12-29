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

import ai.rapids.cudf.CloseableArray;
import ai.rapids.cudf.ColumnVector;
import ai.rapids.cudf.DType;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.OrderByArg;
import ai.rapids.cudf.RmmException;
import ai.rapids.cudf.Scalar;
import ai.rapids.cudf.Table;
import io.trino.operator.RapidsBackend.Partition;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;

// Preserve the physical integer bits (including dates, doubles and short decimals).
// Download one contiguous result per column, independent of the destination count.
final class CudfColumnarExchange
{
    private static final int MIN_ROWS = 8192;
    private static final int MAX_BYTES = 32 << 20;
    static final LongAdder localBatches = new LongAdder();
    static final LongAdder outputBatches = new LongAdder();
    static final LongAdder hashRows = new LongAdder();
    static final LongAdder partitionRows = new LongAdder();
    static final LongAdder partitionBytes = new LongAdder();
    static final LongAdder pressureFallbacks = new LongAdder();

    private CudfColumnarExchange() {}

    static Optional<List<Partition>> partition(Page page, int count, OptionalInt localHashChannel, Supplier<int[]> assignments, boolean local)
    {
        int rows = page.getPositionCount();
        int columns = page.getChannelCount();
        if (rows < MIN_ROWS || count < 2 || columns == 0 || rows > MAX_BYTES / (8L * columns + 8)) {
            return Optional.empty();
        }
        for (int i = 0; i < columns; i++) {
            var block = page.getBlock(i).getUnderlyingValueBlock();
            if (!(block instanceof IntArrayBlock || block instanceof LongArrayBlock)) {
                return Optional.empty();
            }
        }

        // Evaluate the caller's potentially stateful function outside the device retry boundary.
        int[] assigned = localHashChannel.isPresent() ? new int[0] : assignments.get();
        try (var vectors = CloseableArray.wrap(new ColumnVector[columns + 2])) {
            for (int i = 0; i < columns; i++) {
                ColumnVector values = upload(page.getBlock(i));
                vectors.set(i, values);
                CudfPipeline.uploaded.add(values.getDeviceMemorySize());
            }
            if (localHashChannel.isPresent()) {
                checkState(local && Integer.bitCount(count) == 1, "Expected power-of-two local partitions");
                vectors.set(columns, localPartitions(vectors.get(localHashChannel.getAsInt()), count));
                hashRows.add(rows);
            }
            else {
                checkState(assigned.length >= rows, "Incomplete exchange assignments");
                ColumnVector partitions = ColumnVector.fromInts(assigned.length == rows ? assigned : Arrays.copyOf(assigned, rows));
                vectors.set(columns, partitions);
                CudfPipeline.uploaded.add(partitions.getDeviceMemorySize());
            }
            // A second sort key preserves input order within each destination, also for ties.
            try (Scalar zero = Scalar.fromInt(0)) {
                vectors.set(columns + 1, ColumnVector.sequence(zero, rows));
            }
            try (Table input = new Table(vectors.getArray());
                    Table sorted = input.orderBy(OrderByArg.asc(columns), OrderByArg.asc(columns + 1));
                    HostColumnVector destinations = sorted.getColumn(columns).copyToHost()) {
                int[] ids = CudfBackend.positions(destinations);
                CudfPipeline.downloaded.add(sorted.getColumn(columns).getDeviceMemorySize());
                Block[] blocks = new Block[columns];
                for (int i = 0; i < columns; i++) {
                    try (HostColumnVector host = sorted.getColumn(i).copyToHost()) {
                        blocks[i] = CudfJoinPayload.download(host, rows);
                        CudfPipeline.downloaded.add(sorted.getColumn(i).getDeviceMemorySize());
                    }
                }
                List<Partition> result = split(ids, blocks, count);
                if (local) {
                    localBatches.increment();
                }
                else {
                    outputBatches.increment();
                }
                partitionRows.add(rows);
                partitionBytes.add(page.getSizeInBytes());
                return Optional.of(result);
            }
        }
        catch (RmmException | OutOfMemoryError failure) {
            if (!CudfBatchRetry.isDeviceOutOfMemory(failure)) {
                throw failure;
            }
            pressureFallbacks.increment();
            if (localHashChannel.isPresent()) {
                // No assignment function has run yet. The caller can partition normally.
                return Optional.empty();
            }
            return Optional.of(useAssignments(page, assigned, count));
        }
    }

    static List<Partition> useAssignments(Page page, int[] assigned, int count)
    {
        int[] offsets = new int[count + 1];
        for (int row = 0; row < page.getPositionCount(); row++) {
            offsets[assigned[row] + 1]++;
        }
        for (int id = 1; id <= count; id++) {
            offsets[id] += offsets[id - 1];
        }
        int[] next = offsets.clone();
        int[] order = new int[page.getPositionCount()];
        for (int row = 0; row < order.length; row++) {
            order[next[assigned[row]]++] = row;
        }
        List<Partition> result = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int length = offsets[i + 1] - offsets[i];
            if (length > 0) {
                result.add(new Partition(i, page.copyPositions(order, offsets[i], length)));
            }
        }
        return List.copyOf(result);
    }

    private static List<Partition> split(int[] ids, Block[] blocks, int count)
    {
        List<Partition> result = new ArrayList<>();
        int start = 0;
        while (start < ids.length) {
            int id = ids[start];
            checkState(id >= 0 && id < count && (start == 0 || id > ids[start - 1]), "Invalid GPU partition ID: %s", id);
            int end = start + 1;
            while (end < ids.length && ids[end] == id) {
                end++;
            }
            Block[] region = new Block[blocks.length];
            for (int i = 0; i < blocks.length; i++) {
                // Each destination owns its slice. Avoid retaining the whole sorted page per buffer.
                region[i] = blocks[i].copyRegion(start, end - start);
            }
            result.add(new Partition(id, new Page(end - start, region)));
            start = end;
        }
        return List.copyOf(result);
    }

    private static ColumnVector upload(Block block)
    {
        int rows = block.getPositionCount();
        if (block instanceof IntArrayBlock ints && !ints.mayHaveNull() && ints.getRawValuesOffset() == 0 && ints.getRawValues().length == rows) {
            return ColumnVector.fromInts(ints.getRawValues());
        }
        if (block instanceof LongArrayBlock longs && !longs.mayHaveNull() && longs.getRawValuesOffset() == 0 && longs.getRawValues().length == rows) {
            return ColumnVector.fromLongs(longs.getRawValues());
        }
        var raw = block.getUnderlyingValueBlock();
        return ColumnVector.build(raw instanceof IntArrayBlock ? DType.INT32 : DType.INT64, rows, builder -> {
            for (int i = 0; i < rows; i++) {
                if (block.isNull(i)) {
                    builder.appendNull();
                }
                else if (raw instanceof IntArrayBlock ints) {
                    builder.append(ints.getInt(block.getUnderlyingValuePosition(i)));
                }
                else {
                    builder.append(((LongArrayBlock) raw).getLong(block.getUnderlyingValuePosition(i)));
                }
            }
        });
    }

    // Single-key AbstractLongType.hash followed by LocalPartitionGenerator's
    // XxHash64.hash(Long.reverse(rawHash)). A null key has raw hash zero.
    private static ColumnVector localPartitions(ColumnVector keys, int count)
    {
        String function =
                """
                __device__ void trino_partition(int* out, long long key) {
                    using u64 = unsigned long long;
                    const u64 p1 = 0x9E3779B185EBCA87ULL;
                    const u64 p2 = 0xC2B2AE3D27D4EB4FULL;
                    const u64 p3 = 0x165667B19E3779F9ULL;
                    const u64 p4 = 0x85EBCA77C2B2AE63ULL;
                    const u64 p5 = 0x27D4EB2F165667C5ULL;
                    u64 v = (u64)key * p2;
                    v = ((v << 31) | (v >> 33)) * p1;
                    v = __brevll(v) * p2;
                    u64 hash = (p5 + 8) ^ (((v << 31) | (v >> 33)) * p1);
                    hash = ((hash << 27) | (hash >> 37)) * p1 + p4;
                    hash = (hash ^ (hash >> 33)) * p2;
                    hash = (hash ^ (hash >> 29)) * p3;
                    *out = (int)((hash ^ (hash >> 32)) & %dULL);
                }
                """.formatted(count - 1);
        try (ColumnVector wide = keys.castTo(DType.INT64);
                Scalar zero = Scalar.fromLong(0);
                ColumnVector values = wide.hasNulls() ? wide.replaceNulls(zero) : wide.incRefCount()) {
            return values.transform(function, false, DType.INT32);
        }
    }
}
