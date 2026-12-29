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
import ai.rapids.cudf.ColumnView;
import ai.rapids.cudf.DType;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.OutOfBoundsPolicy;
import ai.rapids.cudf.Rmm;
import ai.rapids.cudf.Table;
import io.trino.operator.RapidsBackend.JoinPayload;
import io.trino.spi.Page;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.toIntExact;

final class CudfJoinPayload
        implements JoinPayload
{
    private static final long POOL_LIMIT = Long.getLong("trino.rapids.pool-limit-bytes", Long.getLong("trino.rapids.pool-bytes", 512L << 20));
    private static final long MAX_BUDGET = Math.min(POOL_LIMIT / 4, 512L << 20);
    private static final long BUDGET = Math.min(MAX_BUDGET, Long.getLong("trino.rapids.join-payload-bytes", MAX_BUDGET));
    private static final AtomicLong RESERVED = new AtomicLong();

    private final Table table;
    private final long reserved;
    private boolean closed;

    private CudfJoinPayload(Table table, long reserved)
    {
        this.table = table;
        this.reserved = reserved;
    }

    static Optional<JoinPayload> create(List<Type> types, List<List<Block>> columns, int rows)
    {
        if (BUDGET <= 0 || rows <= 0 || types.isEmpty() || types.size() != columns.size()) {
            return Optional.empty();
        }
        // Reserve data, validity and allocation padding. The backend only stores physical integers.
        long bytes = 0;
        for (Type type : types) {
            if (!narrow(type) && !type.equals(BIGINT) && !(type instanceof DecimalType decimal && decimal.isShort())) {
                return Optional.empty();
            }
            bytes += (long) rows * (narrow(type) ? Integer.BYTES : Long.BYTES) + (rows + 7L) / 8 + 512;
        }
        if (bytes > 64L << 20) {
            return Optional.empty();
        }
        long used;
        do {
            used = RESERVED.get();
            if (bytes > BUDGET - used || Rmm.getTotalBytesAllocated() > POOL_LIMIT - 2 * bytes) {
                return Optional.empty();
            }
        }
        while (!RESERVED.compareAndSet(used, used + bytes));

        try (var vectors = CloseableArray.wrap(new ColumnVector[types.size()])) {
            for (int channel = 0; channel < types.size(); channel++) {
                Type type = types.get(channel);
                List<Block> blocks = columns.get(channel);
                boolean narrow = narrow(type);
                vectors.set(channel, ColumnVector.build(narrow ? DType.INT32 : DType.INT64, rows, builder -> {
                    for (Block block : blocks) {
                        for (int row = 0; row < block.getPositionCount(); row++) {
                            if (block.isNull(row)) {
                                builder.appendNull();
                            }
                            else if (narrow) {
                                builder.append(toIntExact(type.getLong(block, row)));
                            }
                            else {
                                builder.append(type.getLong(block, row));
                            }
                        }
                    }
                }));
                checkState(vectors.get(channel).getRowCount() == rows, "Invalid build column length");
                CudfPipeline.uploaded.add(vectors.get(channel).getDeviceMemorySize());
            }
            return Optional.of(new CudfJoinPayload(new Table(vectors.getArray()), bytes));
        }
        catch (RuntimeException | Error failure) {
            RESERVED.addAndGet(-bytes);
            throw failure;
        }
    }

    private static boolean narrow(Type type)
    {
        return type.equals(INTEGER) || type.equals(DATE);
    }

    @Override
    public synchronized Page gather(int[] positions)
    {
        checkState(!closed && positions.length > 0, "Invalid payload gather");
        try (ColumnVector indices = ColumnVector.fromInts(positions)) {
            CudfPipeline.uploaded.add(indices.getDeviceMemorySize());
            return gather(indices);
        }
    }

    // The caller holds the owning hash index's read lock for this operation.
    Page gather(ColumnView indices)
    {
        int size = toIntExact(indices.getRowCount());
        try (Table result = table.gather(indices, OutOfBoundsPolicy.NULLIFY)) {
            CudfPipeline.downloaded.add(result.getDeviceMemorySize());
            Block[] blocks = new Block[result.getNumberOfColumns()];
            for (int channel = 0; channel < blocks.length; channel++) {
                try (HostColumnVector host = result.getColumn(channel).copyToHost()) {
                    // DATE and short DECIMAL use the same physical blocks as INTEGER and BIGINT.
                    blocks[channel] = download(host, size);
                }
            }
            return new Page(size, blocks);
        }
    }

    static Block download(HostColumnVector host, int rows)
    {
        Optional<long[]> validity = Optional.empty();
        if (host.hasNulls()) {
            long[] bits = new long[Bitmap.wordsForBits(rows)];
            host.getValidity().getLongs(bits, 0, 0, bits.length);
            validity = Optional.of(bits);
        }
        if (host.getType().equals(DType.INT32)) {
            int[] values = new int[rows];
            host.getData().getInts(values, 0, 0, rows);
            return new IntArrayBlock(rows, validity, values);
        }
        checkState(host.getType().equals(DType.INT64), "Unexpected join payload type");
        long[] values = new long[rows];
        host.getData().getLongs(values, 0, 0, rows);
        return new LongArrayBlock(rows, validity, values);
    }

    @Override
    public synchronized void close()
    {
        if (!closed) {
            closed = true;
            try {
                table.close();
            }
            finally {
                RESERVED.addAndGet(-reserved);
            }
        }
    }
}
