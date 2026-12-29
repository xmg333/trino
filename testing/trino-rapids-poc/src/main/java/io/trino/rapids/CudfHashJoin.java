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
import ai.rapids.cudf.Cuda;
import ai.rapids.cudf.DType;
import ai.rapids.cudf.DistinctHashJoin;
import ai.rapids.cudf.GatherMap;
import ai.rapids.cudf.HashJoin;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.JoinMatchContext;
import ai.rapids.cudf.OrderByArg;
import ai.rapids.cudf.Rmm;
import ai.rapids.cudf.RmmException;
import ai.rapids.cudf.Table;
import io.trino.operator.join.RapidsHashJoinProvider.Index;
import io.trino.operator.join.RapidsHashJoinProvider.Matches;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.IntFunction;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.operator.join.RapidsHashJoinProvider.MAX_MATCH_ROWS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

final class CudfHashJoin
        implements Index
{
    private static final long POOL_LIMIT = Long.getLong("trino.rapids.pool-limit-bytes", Long.getLong("trino.rapids.pool-bytes", 512L << 20));
    private static final long BUDGET = min(POOL_LIMIT / 4, 2L << 30);
    private static final AtomicLong RESERVED = new AtomicLong();

    static final LongAdder hashBuilds = new LongAdder();
    static final LongAdder hashBuildRows = new LongAdder();
    static final LongAdder hashProbes = new LongAdder();
    static final LongAdder hashProbeRows = new LongAdder();
    static final LongAdder hashOutputRows = new LongAdder();
    static final LongAdder hashReleases = new LongAdder();
    static final LongAdder distinctBuilds = new LongAdder();
    static final LongAdder distinctProbeRows = new LongAdder();

    private final List<Type> types;
    private final HashJoin hash;
    private final DistinctHashJoin distinctHash;
    private final long reserved;
    private final int rows;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private boolean closed;
    private boolean probeOnly;
    private CudfJoinPayload payload;

    private CudfHashJoin(List<Type> types, HashJoin hash, DistinctHashJoin distinctHash, long reserved, int rows)
    {
        checkState((hash == null) != (distinctHash == null), "Expected a single device hash index");
        this.types = List.copyOf(types);
        this.hash = hash;
        this.distinctHash = distinctHash;
        this.reserved = reserved;
        this.rows = rows;
    }

    static Optional<Index> create(List<Type> types, List<List<Block>> columns, int rows)
    {
        if (rows <= 0 || types.isEmpty() || types.size() > 8 || types.size() != columns.size()) {
            return Optional.empty();
        }
        // Include the open-addressing hash table, validity masks and allocation padding.
        long bytes = (long) rows * 32 + 4096;
        for (Type type : types) {
            if (!narrow(type) && !type.equals(BIGINT) && !(type instanceof DecimalType decimal && decimal.isShort())) {
                return Optional.empty();
            }
            bytes += (long) rows * (narrow(type) ? Integer.BYTES : Long.BYTES) + (rows + 7L) / 8 + 512;
        }
        long used;
        do {
            used = RESERVED.get();
            if (bytes > BUDGET - used || Rmm.getTotalBytesAllocated() > POOL_LIMIT - 2 * bytes) {
                return Optional.empty();
            }
        }
        while (!RESERVED.compareAndSet(used, used + bytes));

        boolean success = false;
        HashJoin hash = null;
        DistinctHashJoin distinctHash = null;
        try {
            try (Table keys = upload(types, columns::get, rows)) {
                // cuDF retains the build columns. SQL '=' never matches a NULL key.
                if (distinctKeys(keys)) {
                    distinctHash = new DistinctHashJoin(keys, false);
                }
                else {
                    hash = new HashJoin(keys, false);
                }
                // The first probe driver may publish this index to drivers on other CUDA streams.
                Cuda.DEFAULT_STREAM.sync();
            }
            Index result = new CudfHashJoin(types, hash, distinctHash, bytes, rows);
            if (distinctHash != null) {
                distinctBuilds.increment();
            }
            hashBuilds.increment();
            hashBuildRows.add(rows);
            success = true;
            return Optional.of(result);
        }
        catch (RmmException | OutOfMemoryError failure) {
            if (!CudfBatchRetry.isDeviceOutOfMemory(failure)) {
                throw failure;
            }
            return Optional.empty();
        }
        finally {
            if (!success) {
                RESERVED.addAndGet(-bytes);
                if (hash != null) {
                    hash.close();
                }
                if (distinctHash != null) {
                    distinctHash.close();
                }
            }
        }
    }

    @Override
    public void attachPayload(List<Type> types, List<List<Block>> columns)
    {
        if (distinctHash == null) {
            return;
        }
        probeOnly = types.isEmpty();
        if (!probeOnly && (long) rows * types.size() <= 4L << 20) {
            try {
                payload = (CudfJoinPayload) CudfJoinPayload.create(types, columns, rows).orElse(null);
                if (payload != null) {
                    Cuda.DEFAULT_STREAM.sync();
                    CudfPipeline.payloadBuilds.increment();
                    CudfPipeline.payloadBuildRows.add(rows);
                }
            }
            catch (RmmException | OutOfMemoryError failure) {
                if (!CudfBatchRetry.isDeviceOutOfMemory(failure)) {
                    throw failure;
                }
            }
        }
    }

    private static boolean distinctKeys(Table keys)
    {
        for (int channel = 0; channel < keys.getNumberOfColumns(); channel++) {
            if (keys.getColumn(channel).hasNulls()) {
                return false;
            }
        }
        // Test the complete tuple across all build partitions once, before constructing either index.
        return keys.distinctCount() == keys.getRowCount();
    }

    private static boolean narrow(Type type)
    {
        return type.equals(INTEGER) || type.equals(DATE);
    }

    private static Table upload(List<Type> types, IntFunction<List<Block>> columns, int rows)
    {
        try (var vectors = CloseableArray.wrap(new ColumnVector[types.size()])) {
            for (int channel = 0; channel < types.size(); channel++) {
                Type type = types.get(channel);
                boolean narrow = narrow(type);
                List<Block> blocks = columns.apply(channel);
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
                checkState(vectors.get(channel).getRowCount() == rows, "Invalid join key length");
                CudfPipeline.uploaded.add(vectors.get(channel).getDeviceMemorySize());
            }
            return new Table(vectors.getArray());
        }
    }

    @Override
    public Optional<Matches> probe(Page keys, boolean left)
    {
        int count = keys.getPositionCount();
        if (count > MAX_MATCH_ROWS || keys.getChannelCount() != types.size()) {
            return Optional.empty();
        }
        lock.readLock().lock();
        try {
            checkState(!closed, "Hash join is closed");
            if (count == 0) {
                return Optional.of(new Matches(new int[0], new int[0]));
            }
            try (Table probes = upload(types, channel -> List.of(keys.getBlock(channel)), count)) {
                Matches result;
                if (distinctHash != null) {
                    result = distinctMatches(probes, count, left);
                    distinctProbeRows.add(count);
                }
                else {
                    try (JoinMatchContext context = left ? probes.leftJoinMatchContext(hash) : probes.innerJoinMatchContext(hash)) {
                        // Size first. A single highly duplicated key can otherwise exhaust all device memory.
                        long size = context.getOutputSize();
                        if (size > MAX_MATCH_ROWS) {
                            return Optional.empty();
                        }
                        result = size == 0 ? new Matches(new int[0], new int[0]) : matches(context, count, toIntExact(size), left);
                    }
                }
                hashProbes.increment();
                hashProbeRows.add(count);
                hashOutputRows.add(result.buildPositions().length);
                return Optional.of(result);
            }
        }
        catch (RmmException | OutOfMemoryError failure) {
            if (!CudfBatchRetry.isDeviceOutOfMemory(failure)) {
                throw failure;
            }
            return Optional.empty();
        }
        finally {
            lock.readLock().unlock();
        }
    }

    private Matches distinctMatches(Table probes, int count, boolean left)
    {
        // A unique build yields exactly one position per probe in input order, including misses.
        // Reconstruct the probe positions locally and compact out misses for INNER joins.
        try (GatherMap map = probes.leftDistinctJoinGatherMap(distinctHash);
                ColumnView indices = map.toColumnView(0, count);
                HostColumnVector host = indices.copyToHost()) {
            int[] builds = CudfBackend.positions(host);
            CudfPipeline.downloaded.add((long) count * Integer.BYTES);
            int size = count;
            for (int row = 0; row < count; row++) {
                if (builds[row] < 0 || builds[row] >= rows) {
                    builds[row] = -1;
                    if (!left) {
                        size--;
                    }
                }
            }
            int[] positions = new int[size];
            if (size == count) {
                for (int row = 0; row < count; row++) {
                    positions[row] = row;
                }
                if (count <= 8192) {
                    if (probeOnly) {
                        return new Matches(positions, builds, Optional.of(new Page(count)));
                    }
                    // A miss is represented by cuDF's out-of-range sentinel. Only
                    // gather dense matches here, leaving outer misses to Trino.
                    if (payload != null && count >= 4096 && Arrays.stream(builds).allMatch(position -> position >= 0)) {
                        Page output = payload.gather(indices);
                        CudfPipeline.payloadBatches.increment();
                        CudfPipeline.payloadRows.add(count);
                        CudfPipeline.payloadOutputBytes.add(output.getSizeInBytes());
                        return new Matches(positions, builds, Optional.of(output));
                    }
                }
                return new Matches(positions, builds);
            }
            int output = 0;
            for (int row = 0; row < count; row++) {
                if (builds[row] >= 0) {
                    positions[output] = row;
                    builds[output++] = builds[row];
                }
            }
            return new Matches(positions, Arrays.copyOf(builds, size));
        }
    }

    private Matches matches(JoinMatchContext context, int count, int size, boolean left)
    {
        // Trino's probe page builder requires ordered positions. Duplicate links visit newest rows first.
        try (var maps = CloseableArray.wrap(context.partitionGatherMaps(0, count));
                ColumnView probeView = maps.get(0).toColumnView(0, size);
                ColumnView buildView = maps.get(1).toColumnView(0, size);
                ColumnVector probes = probeView.copyToColumnVector();
                ColumnVector builds = buildView.copyToColumnVector();
                Table pairs = new Table(probes, builds);
                Table ordered = pairs.orderBy(OrderByArg.asc(0), OrderByArg.desc(1));
                HostColumnVector probe = ordered.getColumn(0).copyToHost();
                HostColumnVector build = ordered.getColumn(1).copyToHost()) {
            int[] probePositions = new int[size];
            int[] buildPositions = new int[size];
            probe.getData().getInts(probePositions, 0, 0, size);
            build.getData().getInts(buildPositions, 0, 0, size);
            CudfPipeline.downloaded.add(2L * size * Integer.BYTES);
            for (int i = 0; i < size; i++) {
                int position = buildPositions[i];
                if (position < 0 || position >= rows) {
                    checkState(left, "Invalid INNER join build position");
                    buildPositions[i] = -1;
                }
            }
            return new Matches(probePositions, buildPositions);
        }
    }

    @Override
    public void close()
    {
        lock.writeLock().lock();
        try {
            if (!closed) {
                closed = true;
                RESERVED.addAndGet(-reserved);
                try (CudfJoinPayload retained = payload) {
                    if (distinctHash != null) {
                        distinctHash.close();
                    }
                    else {
                        hash.close();
                    }
                    hashReleases.increment();
                    if (retained != null) {
                        CudfPipeline.payloadReleases.increment();
                    }
                }
            }
        }
        finally {
            lock.writeLock().unlock();
        }
    }
}
