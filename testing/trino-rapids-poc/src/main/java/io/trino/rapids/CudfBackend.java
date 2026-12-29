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

import ai.rapids.cudf.ColumnVector;
import ai.rapids.cudf.ColumnView;
import ai.rapids.cudf.Cuda;
import ai.rapids.cudf.DType;
import ai.rapids.cudf.DistinctHashJoin;
import ai.rapids.cudf.GatherMap;
import ai.rapids.cudf.GroupByAggregation;
import ai.rapids.cudf.GroupByAggregationOnColumn;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.NullPolicy;
import ai.rapids.cudf.OrderByArg;
import ai.rapids.cudf.Rmm;
import ai.rapids.cudf.RmmCudaMemoryResource;
import ai.rapids.cudf.RmmPoolMemoryResource;
import ai.rapids.cudf.RmmTrackingResourceAdaptor;
import ai.rapids.cudf.Scalar;
import ai.rapids.cudf.Table;
import io.trino.operator.RapidsBackend;
import io.trino.operator.RapidsFinalAggregation;
import io.trino.operator.RapidsPipeline;
import io.trino.operator.join.RapidsHashJoinProvider;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.ComparisonOperator;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.toIntExact;

public final class CudfBackend
        implements RapidsBackend, RapidsHashJoinProvider
{
    private static final System.Logger LOG = System.getLogger(CudfBackend.class.getName());
    private static final boolean AVAILABLE = detectDevice();

    private static boolean detectDevice()
    {
        try {
            if (Cuda.getDeviceCount() == 0 || Rmm.isInitialized()) {
                return false;
            }
            Cuda.setDevice(0);
            long poolBytes = Long.getLong("trino.rapids.pool-bytes", 512L << 20);
            if (poolBytes <= 0 || poolBytes % 256 != 0) {
                throw new IllegalArgumentException("RAPIDS pool size must be a positive multiple of 256 bytes");
            }
            long limitBytes = Long.getLong("trino.rapids.pool-limit-bytes", poolBytes);
            if (limitBytes < poolBytes || limitBytes % 256 != 0) {
                throw new IllegalArgumentException("GPU memory limit must cover the initial pool and be aligned to 256 bytes");
            }
            long pinnedBytes = Long.getLong("trino.rapids.pinned-bytes", 0L);
            if (pinnedBytes > 0) {
                Rmm.configureDefaultCudfPinnedPoolSize(pinnedBytes);
            }
            var upstream = new RmmCudaMemoryResource();
            ai.rapids.cudf.RmmDeviceMemoryResource resource = upstream;
            try {
                resource = new RmmPoolMemoryResource<>(upstream, poolBytes, limitBytes);
                resource = new RmmTrackingResourceAdaptor<>(resource, 256);
                Rmm.setCurrentDeviceResource(resource, null, false);
            }
            catch (Throwable failure) {
                resource.close();
                throw failure;
            }
            return true;
        }
        catch (LinkageError | RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "RAPIDS unavailable on this worker", failure);
            return false;
        }
    }

    @Override
    public boolean available()
    {
        return AVAILABLE;
    }

    @Override
    public Optional<UnaryOperator<Page>> compile(RapidsPipeline pipeline)
    {
        return CudfPipeline.compile(pipeline).map(operation -> operation);
    }

    @Override
    public Optional<Supplier<RapidsFinalAggregation.Accumulator>> compileFinal(RapidsFinalAggregation plan)
    {
        return Optional.of(() -> new CudfFinalAggregation(plan));
    }

    @Override
    public Optional<RapidsHashJoinProvider.Index> buildHashJoin(List<Type> keyTypes, List<List<Block>> keyColumns, int rows)
    {
        return CudfHashJoin.create(keyTypes, keyColumns, rows);
    }

    @Override
    public Optional<List<Partition>> partitionColumnar(Page page, int partitionCount, OptionalInt localHashChannel, Supplier<int[]> assignments, boolean local)
    {
        return CudfColumnarExchange.partition(page, partitionCount, localHashChannel, assignments, local);
    }

    @Override
    public int[] select(Block keys, ComparisonOperator operator, long value)
    {
        try (ColumnVector input = upload(keys);
                Scalar threshold = Scalar.fromLong(value);
                ColumnVector mask = compare(input, operator, threshold);
                Scalar zero = Scalar.fromInt(0);
                ColumnVector indices = ColumnVector.sequence(zero, keys.getPositionCount());
                Table positions = new Table(indices);
                Table selected = positions.filter(mask);
                HostColumnVector result = selected.getColumn(0).copyToHost()) {
            return positions(result);
        }
    }

    static int[] positions(HostColumnVector result)
    {
        int[] output = new int[toIntExact(result.getRowCount())];
        if (output.length > 0) {
            result.getData().getInts(output, 0, 0, output.length);
        }
        return output;
    }

    @Override
    public Page aggregate(Block keys, Reduction reduction, Optional<Block> counted)
    {
        GroupByAggregationOnColumn operation = switch (reduction) {
            case COUNT -> counted.isEmpty()
                    ? GroupByAggregation.count(NullPolicy.INCLUDE).onColumn(0)
                    : GroupByAggregation.count(NullPolicy.EXCLUDE).onColumn(1);
            case SUM -> GroupByAggregation.sum().onColumn(1);
            case MIN -> GroupByAggregation.min().onColumn(1);
            case MAX -> GroupByAggregation.max().onColumn(1);
        };
        try (ColumnVector groups = upload(keys);
                ColumnVector values = counted.map(CudfBackend::upload).orElse(null);
                Table input = values == null ? new Table(groups) : new Table(groups, values);
                Table result = input.groupBy(0).aggregate(operation);
                HostColumnVector groupKeys = result.getColumn(0).copyToHost();
                HostColumnVector states = result.getColumn(1).copyToHost()) {
            int size = toIntExact(result.getRowCount());
            BlockBuilder groupOutput = BIGINT.createFixedSizeBlockBuilder(size);
            BlockBuilder stateOutput = BIGINT.createFixedSizeBlockBuilder(size);
            for (int row = 0; row < size; row++) {
                if (groupKeys.isNull(row)) {
                    groupOutput.appendNull();
                }
                else {
                    BIGINT.writeLong(groupOutput, groupKeys.getLong(row));
                }
                if (states.isNull(row)) {
                    stateOutput.appendNull();
                }
                else {
                    BIGINT.writeLong(stateOutput, reduction == Reduction.COUNT ? states.getInt(row) : states.getLong(row));
                }
            }
            return new Page(groupOutput.build(), stateOutput.build());
        }
    }

    @Override
    public Optional<Function<Page, int[]>> ordering(List<Type> types, List<SortOrder> orders)
    {
        if (types.isEmpty() || types.size() != orders.size() || !types.stream().allMatch(CudfPipeline::supported) ||
                types.stream().anyMatch(type -> type instanceof VarcharType varchar && (varchar.isUnbounded() || varchar.getBoundedLength() > 64))) {
            return Optional.empty();
        }
        OrderByArg[] sort = new OrderByArg[types.size() + 1];
        for (int key = 0; key < types.size(); key++) {
            SortOrder order = orders.get(key);
            boolean nullSmallest = order.isAscending() == order.isNullsFirst();
            sort[key] = order.isAscending() ? OrderByArg.asc(key, nullSmallest) : OrderByArg.desc(key, nullSmallest);
        }
        sort[types.size()] = OrderByArg.asc(types.size());
        return Optional.of(page -> {
            try (var keys = ai.rapids.cudf.CloseableArray.wrap(new ColumnVector[sort.length]);
                    Scalar zero = Scalar.fromInt(0)) {
                for (int key = 0; key < types.size(); key++) {
                    ColumnVector vector = CudfPipeline.upload(types.get(key), page.getBlock(key));
                    keys.set(key, vector);
                    CudfPipeline.uploaded.add(vector.getDeviceMemorySize());
                }
                keys.set(types.size(), ColumnVector.sequence(zero, page.getPositionCount()));
                try (Table table = new Table(keys.getArray());
                        ColumnVector sorted = table.sortOrder(sort);
                        HostColumnVector host = sorted.copyToHost()) {
                    CudfPipeline.downloaded.add(sorted.getDeviceMemorySize());
                    return positions(host);
                }
            }
        });
    }

    @Override
    public int[] topN(Block keys, SortOrder order, int limit)
    {
        boolean nullSmallest = order.isAscending() == order.isNullsFirst();
        OrderByArg sort = order.isAscending() ? OrderByArg.asc(0, nullSmallest) : OrderByArg.desc(0, nullSmallest);
        try (ColumnVector input = upload(keys);
                Scalar zero = Scalar.fromInt(0);
                ColumnVector indices = ColumnVector.sequence(zero, keys.getPositionCount());
                Table table = new Table(input, indices);
                ColumnVector sorted = table.sortOrder(sort, OrderByArg.asc(1));
                HostColumnVector host = sorted.copyToHost()) {
            return Arrays.copyOf(positions(host), limit);
        }
    }

    @Override
    public int[] probe(long[] build, long[] probes)
    {
        if (build.length == 0) {
            int[] misses = new int[probes.length];
            Arrays.fill(misses, -1);
            return misses;
        }
        try (JoinIndex index = buildJoin(build)) {
            return index.probe(probes);
        }
    }

    @Override
    public JoinIndex buildJoin(long[] build)
    {
        try (ColumnVector keys = ColumnVector.fromLongs(build);
                Table table = new Table(keys)) {
            return new DeviceJoinIndex(new DistinctHashJoin(table, false), build.length);
        }
    }

    @Override
    public Optional<MultiKeyJoinIndex> buildMultiKeyJoin(long[][] buildColumns)
    {
        return Optional.of(new CudfMultiKeyJoinIndex(buildColumns));
    }

    @Override
    public Optional<JoinPayload> buildJoinPayload(List<Type> types, List<List<Block>> columns, int rows)
    {
        return CudfJoinPayload.create(types, columns, rows);
    }

    private record DeviceJoinIndex(DistinctHashJoin index, int buildSize)
            implements JoinIndex
    {
        @Override
        public int[] probe(long[] probes)
        {
            try (ColumnVector left = ColumnVector.fromLongs(probes);
                    Table probeTable = new Table(left);
                    GatherMap matches = probeTable.leftDistinctJoinGatherMap(index);
                    ColumnView indices = matches.toColumnView(0, probes.length);
                    HostColumnVector host = indices.copyToHost()) {
                int[] result = positions(host);
                for (int row = 0; row < result.length; row++) {
                    if (result[row] < 0 || result[row] >= buildSize) {
                        result[row] = -1;
                    }
                }
                return result;
            }
        }

        @Override
        public void close()
        {
            index.close();
        }
    }

    @Override
    public int[] partitionOrder(int[] partitions, int rows)
    {
        try (ColumnVector ids = ColumnVector.fromInts(Arrays.copyOf(partitions, rows));
                Scalar zero = Scalar.fromInt(0);
                ColumnVector indices = ColumnVector.sequence(zero, rows);
                Table input = new Table(ids, indices);
                ColumnVector order = input.sortOrder(OrderByArg.asc(0), OrderByArg.asc(1));
                HostColumnVector host = order.copyToHost()) {
            return positions(host);
        }
    }

    private static ColumnVector upload(Block keys)
    {
        return ColumnVector.build(DType.INT64, keys.getPositionCount(), builder -> {
            for (int row = 0; row < keys.getPositionCount(); row++) {
                if (keys.isNull(row)) {
                    builder.appendNull();
                }
                else {
                    builder.append(BIGINT.getLong(keys, row));
                }
            }
        });
    }

    static ColumnVector compare(ColumnVector input, ComparisonOperator operator, Scalar threshold)
    {
        return switch (operator) {
            case EQUAL -> input.equalTo(threshold);
            case NOT_EQUAL -> input.notEqualTo(threshold);
            case LESS_THAN -> input.lessThan(threshold);
            case LESS_THAN_OR_EQUAL -> input.lessOrEqualTo(threshold);
            case GREATER_THAN -> input.greaterThan(threshold);
            case GREATER_THAN_OR_EQUAL -> input.greaterOrEqualTo(threshold);
            case IDENTICAL -> throw new IllegalArgumentException("Unsupported null-safe comparison");
        };
    }
}
