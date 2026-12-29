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
import ai.rapids.cudf.DType;
import ai.rapids.cudf.GroupByAggregation;
import ai.rapids.cudf.GroupByAggregationOnColumn;
import ai.rapids.cudf.GroupByOptions;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.NullPolicy;
import ai.rapids.cudf.Scalar;
import ai.rapids.cudf.Table;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.RapidsPipeline;
import io.trino.operator.RapidsPipeline.Function;
import io.trino.operator.RapidsPipeline.Measure;
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateSerializer;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateSerializer;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.UnaryOperator;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.lang.Math.toIntExact;

final class CudfPipeline
        implements UnaryOperator<Page>
{
    // Device column sizes, excluding temporary allocations and columns produced by kernels.
    static final LongAdder payloadBuilds = new LongAdder();
    static final LongAdder payloadBuildRows = new LongAdder();
    static final LongAdder payloadBatches = new LongAdder();
    static final LongAdder payloadRows = new LongAdder();
    static final LongAdder payloadOutputBytes = new LongAdder();
    static final LongAdder payloadReleases = new LongAdder();
    static final LongAdder uploaded = new LongAdder();
    static final LongAdder downloaded = new LongAdder();
    static final LongAdder deviceRows = new LongAdder();
    static final LongAdder deviceFilterBatches = new LongAdder();
    static final LongAdder deviceFilterRows = new LongAdder();
    static final LongAdder deviceAggregationBatches = new LongAdder();
    static final LongAdder deviceAggregationRows = new LongAdder();
    private static final io.trino.spi.function.AccumulatorStateSerializer<LongAndDoubleState> AVERAGE_SERIALIZER = StateCompiler.generateStateSerializer(LongAndDoubleState.class);
    private static final io.trino.spi.function.AccumulatorStateFactory<LongAndDoubleState> AVERAGE_FACTORY = StateCompiler.generateStateFactory(LongAndDoubleState.class);

    private final RapidsPipeline plan;
    private final List<Integer> channels;
    private final int[] projection;
    private final List<Type> outputTypes;

    private CudfPipeline(RapidsPipeline plan, List<Integer> channels)
    {
        this.plan = plan;
        this.channels = channels;
        this.outputTypes = plan.outputTypes();
        projection = plan.projection().stream().mapToInt(Integer::intValue).toArray();
    }

    static Optional<CudfPipeline> compile(RapidsPipeline plan)
    {
        var channels = new LinkedHashSet<Integer>();
        for (var predicate : plan.predicates().stream().flatMap(List::stream).toList()) {
            if (predicate.value() != null && plan.inputs().get(predicate.channel()) instanceof CharType &&
                    predicate.operator() != io.trino.sql.ir.ComparisonOperator.EQUAL &&
                    predicate.operator() != io.trino.sql.ir.ComparisonOperator.NOT_EQUAL) {
                return Optional.empty();
            }
            channels.add(predicate.channel());
        }
        channels.addAll(plan.grouping());
        for (Measure measure : plan.measures()) {
            measure.input().ifPresent(channels::add);
            Type type = measure.input().map(plan.inputs()::get).orElse(null);
            boolean supported = switch (measure.function()) {
                case COUNT -> measure.stateType().equals(BIGINT);
                case MIN, MAX -> measure.stateType().equals(type) && !(type instanceof VarcharType || type instanceof CharType);
                case SUM -> type instanceof DecimalType && measure.stateType().equals(VARBINARY);
                case AVG -> (type instanceof DecimalType && measure.stateType().equals(VARBINARY)) ||
                        ((BIGINT.equals(type) || INTEGER.equals(type)) && measure.stateType().equals(AVERAGE_SERIALIZER.getSerializedType()));
            };
            if (!supported) {
                return Optional.empty();
            }
        }
        if (channels.stream().map(plan.inputs()::get).anyMatch(type -> !supported(type) && !(type instanceof CharType))) {
            return Optional.empty();
        }
        return Optional.of(new CudfPipeline(plan, List.copyOf(channels)));
    }

    static boolean supported(Type type)
    {
        return type.equals(INTEGER) || type.equals(BIGINT) || type.equals(DATE) ||
                type instanceof VarcharType || (type instanceof DecimalType decimal && decimal.isShort());
    }

    @Override
    public Page apply(Page page)
    {
        return CudfBatchRetry.execute(page, outputTypes, this::process);
    }

    private Page process(Page page)
    {
        if (page.getPositionCount() == 0 && plan.measures().isEmpty()) {
            return page.getColumns(projection);
        }
        List<ColumnVector> columns = new ArrayList<>();
        try {
            for (int channel : channels) {
                ColumnVector vector = upload(plan.inputs().get(channel), page.getBlock(channel));
                columns.add(vector);
                uploaded.add(vector.getDeviceMemorySize());
            }
            try (ColumnVector mask = mask(columns)) {
                if (plan.measures().isEmpty()) {
                    return select(page, mask);
                }
                return reduce(columns, mask, page.getPositionCount());
            }
        }
        finally {
            columns.forEach(ColumnVector::close);
        }
    }

    Page process(Table table)
    {
        deviceRows.add(table.getRowCount());
        if (!plan.predicates().isEmpty()) {
            deviceFilterBatches.increment();
            deviceFilterRows.add(table.getRowCount());
        }
        if (!plan.measures().isEmpty()) {
            deviceAggregationBatches.increment();
            deviceAggregationRows.add(table.getRowCount());
        }
        List<ColumnVector> columns = new ArrayList<>();
        try {
            for (int channel : channels) {
                ColumnVector vector = table.getColumn(channel);
                Type type = plan.inputs().get(channel);
                if (type instanceof DecimalType decimal) {
                    if (!vector.getType().isDecimalType() || vector.getType().getScale() != -decimal.getScale()) {
                        throw new IllegalStateException("Unexpected ORC decimal type " + vector.getType());
                    }
                    DType storage = vector.getType().getTypeId() == DType.DTypeEnum.DECIMAL32 ? DType.INT32 : DType.INT64;
                    try (var unscaled = vector.bitCastTo(storage)) {
                        columns.add(unscaled.castTo(DType.INT64));
                    }
                }
                else if (type instanceof CharType) {
                    try (Scalar space = Scalar.fromString(" ")) {
                        columns.add(vector.rstrip(space));
                    }
                }
                else if (type.equals(DATE)) {
                    try (var days = vector.bitCastTo(DType.INT32)) {
                        columns.add(days.castTo(DType.INT64));
                    }
                }
                else if (type.equals(INTEGER)) {
                    columns.add(vector.castTo(DType.INT64));
                }
                else {
                    columns.add(vector.incRefCount());
                }
            }
            try (ColumnVector mask = mask(columns)) {
                if (!plan.measures().isEmpty()) {
                    return reduce(columns, mask, toIntExact(table.getRowCount()));
                }
                if (projection.length == 0) {
                    try (Table filtered = table.filter(mask)) {
                        return new Page(toIntExact(filtered.getRowCount()));
                    }
                }
                try (Table projected = new Table(java.util.Arrays.stream(projection).mapToObj(table::getColumn).toArray(ColumnVector[]::new));
                        Table filtered = projected.filter(mask)) {
                    return CudfOrcPageSourceFactory.downloadAndCount(filtered, plan.outputTypes());
                }
            }
        }
        finally {
            columns.forEach(ColumnVector::close);
        }
    }

    private Page reduce(List<ColumnVector> columns, ColumnVector mask, int rows)
    {
        // A constant key also handles count(*) with zero input columns.
        if (plan.grouping().isEmpty()) {
            try (Scalar zero = Scalar.fromInt(0)) {
                columns.add(ColumnVector.fromScalar(zero, rows));
            }
        }
        try (Table input = new Table(columns.toArray(ColumnVector[]::new));
                Table filtered = mask == null ? null : input.filter(mask)) {
            return aggregate(filtered == null ? input : filtered);
        }
    }

    private ColumnVector mask(List<ColumnVector> columns)
    {
        return combine(plan.predicates(), true, alternatives -> combine(alternatives, false, predicate -> {
            ColumnVector column = columns.get(channels.indexOf(predicate.channel()));
            if (predicate.value() == null) {
                return column.isNull();
            }
            try (Scalar value = predicate.value() instanceof Slice slice ? Scalar.fromUTF8String(slice.getBytes()) : Scalar.fromLong((long) predicate.value());
                    ColumnVector comparison = CudfBackend.compare(column, predicate.operator(), value)) {
                // Under WHERE, positive AND/OR clauses only need to distinguish TRUE from
                // the other two truth values. In particular TRUE OR UNKNOWN must survive.
                if (alternatives.size() == 1 || !comparison.hasValidityVector()) {
                    return comparison.incRefCount();
                }
                try (Scalar reject = Scalar.fromBool(false)) {
                    return comparison.replaceNulls(reject);
                }
            }
        }));
    }

    private static <T> ColumnVector combine(List<T> terms, boolean conjunction, java.util.function.Function<T, ColumnVector> evaluate)
    {
        ColumnVector mask = null;
        try {
            for (T term : terms) {
                try (ColumnVector next = evaluate.apply(term);
                        ColumnVector previous = mask) {
                    mask = null;
                    if (previous == null) {
                        mask = next.incRefCount();
                    }
                    else {
                        mask = conjunction ? previous.and(next) : previous.or(next);
                    }
                }
            }
            ColumnVector result = mask;
            mask = null;
            return result;
        }
        finally {
            if (mask != null) {
                mask.close();
            }
        }
    }

    private Page select(Page page, ColumnVector mask)
    {
        Page output = page.getColumns(projection);
        if (mask == null) {
            return output;
        }
        try (Scalar zero = Scalar.fromInt(0);
                ColumnVector indices = ColumnVector.sequence(zero, page.getPositionCount());
                Table input = new Table(indices);
                Table selected = input.filter(mask)) {
            int size = toIntExact(selected.getRowCount());
            if (size == page.getPositionCount()) {
                return output;
            }
            downloaded.add(selected.getDeviceMemorySize());
            try (HostColumnVector host = selected.getColumn(0).copyToHost()) {
                return output.getPositions(CudfBackend.positions(host), 0, size);
            }
        }
    }

    private Page aggregate(Table input)
    {
        List<ColumnVector> columns = new ArrayList<>();
        try {
            for (int index = 0; index < input.getNumberOfColumns(); index++) {
                columns.add(input.getColumn(index).incRefCount());
            }
            int[] keys = plan.grouping().isEmpty() ? new int[] {channels.size()} : plan.grouping().stream().mapToInt(channels::indexOf).toArray();
            List<GroupByAggregationOnColumn> operations = new ArrayList<>();
            var widened = new java.util.HashMap<Integer, Integer>();
            for (Measure measure : plan.measures()) {
                int column = measure.input().map(channels::indexOf).orElse(0);
                switch (measure.function()) {
                    case COUNT -> operations.add(GroupByAggregation.count(measure.input().isPresent() ? NullPolicy.EXCLUDE : NullPolicy.INCLUDE).onColumn(column));
                    case MIN -> operations.add(GroupByAggregation.min().onColumn(column));
                    case MAX -> operations.add(GroupByAggregation.max().onColumn(column));
                    case SUM, AVG -> {
                        // Widen unscaled DECIMAL64 before summing. A batch of at most Integer.MAX_VALUE
                        // short decimals always fits in DECIMAL128, including negative values.
                        DType target = plan.inputs().get(measure.input().orElseThrow()) instanceof DecimalType
                                ? DType.create(DType.DTypeEnum.DECIMAL128, 0)
                                : DType.FLOAT64;
                        int wide = widened.computeIfAbsent(column, index -> {
                            columns.add(columns.get(index).castTo(target));
                            return columns.size() - 1;
                        });
                        operations.add(GroupByAggregation.sum().onColumn(wide));
                        if (measure.function() == Function.AVG) {
                            operations.add(GroupByAggregation.count(NullPolicy.EXCLUDE).onColumn(column));
                        }
                    }
                }
            }
            try (Table values = new Table(columns.toArray(ColumnVector[]::new));
                    Table result = values.groupBy(GroupByOptions.builder().withIgnoreNullKeys(false).build(), keys)
                            .aggregate(operations.toArray(GroupByAggregationOnColumn[]::new))) {
                return download(result, keys.length);
            }
        }
        finally {
            columns.forEach(ColumnVector::close);
        }
    }

    private Page download(Table result, int index)
    {
        List<Block> blocks = new ArrayList<>();
        for (int key : plan.grouping()) {
            blocks.add(read(result.getColumn(blocks.size()), plan.inputs().get(key), false));
        }
        for (Measure measure : plan.measures()) {
            ColumnVector column = result.getColumn(index++);
            switch (measure.function()) {
                case COUNT, MIN, MAX -> blocks.add(read(column, measure.stateType(), measure.function() == Function.COUNT));
                case SUM -> blocks.add(decimal(column, null));
                case AVG -> {
                    ColumnVector counts = result.getColumn(index++);
                    blocks.add(measure.stateType().equals(VARBINARY) ? decimal(column, counts) : average(column, counts));
                }
            }
        }
        return new Page(toIntExact(result.getRowCount()), blocks.toArray(Block[]::new));
    }

    private static Block average(ColumnVector result, ColumnVector counts)
    {
        int size = toIntExact(result.getRowCount());
        var output = AVERAGE_SERIALIZER.getSerializedType().createBlockBuilder(null, size);
        var state = AVERAGE_FACTORY.createSingleState();
        downloaded.add(result.getDeviceMemorySize() + counts.getDeviceMemorySize());
        try (HostColumnVector sums = result.copyToHost();
                HostColumnVector numbers = counts.copyToHost()) {
            for (int row = 0; row < size; row++) {
                state.setLong(numbers.getInt(row));
                state.setDouble(sums.isNull(row) ? 0 : sums.getDouble(row));
                AVERAGE_SERIALIZER.serialize(state, output);
            }
        }
        return output.build();
    }

    private static Block decimal(ColumnVector result, ColumnVector counts)
    {
        var sum = new LongDecimalWithOverflowStateFactory().createSingleState();
        var avg = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
        var sumSerializer = new LongDecimalWithOverflowStateSerializer();
        var avgSerializer = new LongDecimalWithOverflowAndLongStateSerializer();
        int rows = toIntExact(result.getRowCount());
        var output = VARBINARY.createBlockBuilder(null, rows);
        downloaded.add(result.getDeviceMemorySize() + (counts == null ? 0 : counts.getDeviceMemorySize()));
        try (HostColumnVector host = result.copyToHost();
                HostColumnVector count = counts == null ? null : counts.copyToHost()) {
            for (int row = 0; row < rows; row++) {
                if (host.isNull(row)) {
                    output.appendNull();
                    continue;
                }
                Int128 value = Int128.valueOf(host.getBigDecimal(row).unscaledValue());
                if (count == null) {
                    sum.setNotNull();
                    sum.getDecimalArray()[0] = value.getHigh();
                    sum.getDecimalArray()[1] = value.getLow();
                    sumSerializer.serialize(sum, output);
                }
                else {
                    avg.setLong(count.getInt(row));
                    avg.getDecimalArray()[0] = value.getHigh();
                    avg.getDecimalArray()[1] = value.getLow();
                    avgSerializer.serialize(avg, output);
                }
            }
        }
        return output.build();
    }

    private static Block read(ColumnVector result, Type type, boolean count)
    {
        int rows = toIntExact(result.getRowCount());
        var output = type.createBlockBuilder(null, rows);
        downloaded.add(result.getDeviceMemorySize());
        try (HostColumnVector host = result.copyToHost()) {
            for (int row = 0; row < rows; row++) {
                if (host.isNull(row)) {
                    output.appendNull();
                }
                else if (type instanceof VarcharType || type instanceof CharType) {
                    type.writeSlice(output, Slices.wrappedBuffer(host.getUTF8(row)));
                }
                else {
                    type.writeLong(output, count ? host.getInt(row) : host.getLong(row));
                }
            }
        }
        return output.build();
    }

    static ColumnVector upload(Type type, Block input)
    {
        if (type instanceof VarcharType || type instanceof CharType) {
            return ColumnVector.build(input.getPositionCount(), Math.max(1, input.getSizeInBytes()), builder -> {
                for (int row = 0; row < input.getPositionCount(); row++) {
                    if (input.isNull(row)) {
                        builder.appendNull();
                    }
                    else {
                        Slice value = type.getSlice(input, row);
                        builder.appendUTF8String(value.byteArray(), value.byteArrayOffset(), value.length());
                    }
                }
            });
        }
        return ColumnVector.build(DType.INT64, input.getPositionCount(), builder -> {
            for (int row = 0; row < input.getPositionCount(); row++) {
                if (input.isNull(row)) {
                    builder.appendNull();
                }
                else {
                    builder.append(type.getLong(input, row));
                }
            }
        });
    }
}
