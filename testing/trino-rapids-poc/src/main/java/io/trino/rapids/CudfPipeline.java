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
import io.trino.operator.RapidsPipeline.Predicate;
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateSerializer;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateSerializer;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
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
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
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
    static final LongAdder expressionBatches = new LongAdder();
    static final LongAdder expressionRows = new LongAdder();
    static final LongAdder deviceExpressionRows = new LongAdder();
    static final LongAdder conditionalRows = new LongAdder();
    static final LongAdder deviceRows = new LongAdder();
    static final LongAdder deviceFilterBatches = new LongAdder();
    static final LongAdder deviceFilterRows = new LongAdder();
    static final LongAdder deviceAggregationBatches = new LongAdder();
    static final LongAdder deviceAggregationRows = new LongAdder();
    private static final io.trino.spi.function.AccumulatorStateSerializer<LongAndDoubleState> AVERAGE_SERIALIZER = StateCompiler.generateStateSerializer(LongAndDoubleState.class);
    private static final io.trino.spi.function.AccumulatorStateFactory<LongAndDoubleState> AVERAGE_FACTORY = StateCompiler.generateStateFactory(LongAndDoubleState.class);

    private final RapidsPipeline plan;
    private final List<Integer> channels;
    private final List<Integer> rawChannels;
    private final List<Integer> aggregateChannels;
    private final int[] rawProjection;
    private final List<Type> outputTypes;

    private CudfPipeline(RapidsPipeline plan, List<Integer> channels)
    {
        this.plan = plan;
        this.channels = channels;
        this.outputTypes = plan.outputTypes();
        rawChannels = channels.subList(0, channels.size() - plan.expressions().size());
        rawProjection = plan.measures().isEmpty()
                ? plan.projection().stream().filter(channel -> channel < plan.inputs().size()).mapToInt(Integer::intValue).toArray()
                : new int[0];
        var aggregateInputs = new LinkedHashSet<>(plan.grouping());
        plan.measures().forEach(measure -> measure.input().ifPresent(aggregateInputs::add));
        aggregateChannels = List.copyOf(aggregateInputs);
    }

    static Optional<CudfPipeline> compile(RapidsPipeline plan)
    {
        var channels = new LinkedHashSet<Integer>();
        if (!CudfExpressions.collectPredicates(plan, plan.predicates(), channels)) {
            return Optional.empty();
        }
        for (var expression : plan.expressions()) {
            if (!CudfExpressions.collect(plan, expression, channels)) {
                return Optional.empty();
            }
        }
        plan.grouping().stream().filter(channel -> channel < plan.inputs().size()).forEach(channels::add);
        for (Measure measure : plan.measures()) {
            measure.input().filter(channel -> channel < plan.inputs().size()).ifPresent(channels::add);
            Type type = measure.input().map(plan::channelType).orElse(null);
            boolean supported = switch (measure.function()) {
                case COUNT -> measure.stateType().equals(BIGINT);
                case MIN, MAX -> measure.stateType().equals(type) && !(type instanceof VarcharType || type instanceof CharType);
                case SUM -> (type instanceof DecimalType && measure.stateType().equals(VARBINARY)) ||
                        (BIGINT.equals(type) && measure.stateType().equals(BIGINT) && measure.input()
                                .filter(channel -> channel >= plan.inputs().size())
                                .map(channel -> plan.expressions().get(channel - plan.inputs().size()).fitsInteger())
                                .orElse(false));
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
        for (int index = 0; index < plan.expressions().size(); index++) {
            channels.add(plan.inputs().size() + index);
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
            return new PageBuilder(1, outputTypes).build();
        }
        List<ColumnVector> columns = new ArrayList<>();
        try {
            for (int channel : rawChannels) {
                ColumnVector vector = upload(plan.inputs().get(channel), page.getBlock(channel));
                columns.add(vector);
                uploaded.add(vector.getDeviceMemorySize());
            }
            try (ColumnVector mask = mask(columns, plan.predicates())) {
                evaluate(columns, mask, page.getPositionCount(), false);
                if (!plan.measures().isEmpty()) {
                    return reduce(columns, mask, page.getPositionCount());
                }
                Page passthrough = rawProjection.length == 0 && !plan.expressions().isEmpty() ? null : select(page, mask);
                return project(passthrough, columns, mask);
            }
        }
        finally {
            columns.forEach(ColumnVector::close);
        }
    }

    Page process(Table table)
    {
        if (table.getRowCount() == 0 && plan.measures().isEmpty()) {
            return new PageBuilder(1, outputTypes).build();
        }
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
            for (int channel : rawChannels) {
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
            try (ColumnVector mask = mask(columns, plan.predicates())) {
                evaluate(columns, mask, toIntExact(table.getRowCount()), true);
                if (!plan.measures().isEmpty()) {
                    return reduce(columns, mask, toIntExact(table.getRowCount()));
                }
                if (plan.projection().isEmpty()) {
                    try (Table filtered = mask == null ? null : table.filter(mask)) {
                        return new Page(toIntExact(filtered == null ? table.getRowCount() : filtered.getRowCount()));
                    }
                }
                Page passthrough = null;
                if (rawProjection.length != 0) {
                    try (Table projected = new Table(java.util.Arrays.stream(rawProjection).mapToObj(table::getColumn).toArray(ColumnVector[]::new));
                            Table filtered = mask == null ? null : projected.filter(mask)) {
                        var types = java.util.Arrays.stream(rawProjection).mapToObj(plan::channelType).toList();
                        passthrough = CudfOrcPageSourceFactory.downloadAndCount(filtered == null ? projected : filtered, types);
                    }
                }
                return project(passthrough, columns, mask);
            }
        }
        finally {
            columns.forEach(ColumnVector::close);
        }
    }

    private void evaluate(List<ColumnVector> columns, ColumnVector mask, int rows, boolean device)
    {
        if (plan.expressions().isEmpty()) {
            return;
        }
        var evaluator = new CudfExpressions(
                channel -> columns.get(channels.indexOf(channel)),
                predicates -> mask(columns, predicates),
                rows,
                mask);
        for (var expression : plan.expressions()) {
            columns.add(evaluator.evaluate(expression));
        }
        expressionBatches.increment();
        expressionRows.add(rows);
        if (device) {
            deviceExpressionRows.add(rows);
        }
        if (evaluator.hasConditional()) {
            conditionalRows.add(rows);
        }
    }

    private Page project(Page passthrough, List<ColumnVector> columns, ColumnVector mask)
    {
        if (plan.expressions().isEmpty()) {
            return passthrough;
        }
        // Raw Page columns stay on the host. Download each distinct derived column once.
        try (Table derived = new Table(columns.subList(rawChannels.size(), columns.size()).toArray(ColumnVector[]::new));
                Table filtered = mask == null ? null : derived.filter(mask)) {
            Table result = filtered == null ? derived : filtered;
            Block[] computed = new Block[plan.expressions().size()];
            for (int index = 0; index < computed.length; index++) {
                ColumnVector value = result.getColumn(index);
                // Short decimals use the same unscaled long block as BIGINT.
                if (plan.expressions().get(index).type().equals(INTEGER)) {
                    try (ColumnVector integers = value.castTo(DType.INT32)) {
                        computed[index] = downloadExpression(integers, INTEGER);
                    }
                }
                else {
                    computed[index] = downloadExpression(value, BIGINT);
                }
            }
            Block[] output = new Block[plan.projection().size()];
            int next = 0;
            for (int index = 0; index < output.length; index++) {
                int channel = plan.projection().get(index);
                output[index] = channel < plan.inputs().size() ? passthrough.getBlock(next++) : computed[channel - plan.inputs().size()];
            }
            return new Page(toIntExact(result.getRowCount()), output);
        }
    }

    private static Block downloadExpression(ColumnVector value, Type storage)
    {
        downloaded.add(value.getDeviceMemorySize());
        try (HostColumnVector host = value.copyToHost()) {
            return CudfOrcPageSourceFactory.block(host, storage);
        }
    }

    private Page reduce(List<ColumnVector> columns, ColumnVector mask, int rows)
    {
        // Drop predicate-only and arithmetic input columns before filtering and grouping.
        ColumnVector[] selected = new ColumnVector[aggregateChannels.size() + (plan.grouping().isEmpty() ? 1 : 0)];
        for (int index = 0; index < aggregateChannels.size(); index++) {
            selected[index] = columns.get(channels.indexOf(aggregateChannels.get(index)));
        }
        // A constant key also handles count(*) with zero input columns.
        if (plan.grouping().isEmpty()) {
            try (Scalar zero = Scalar.fromInt(0)) {
                selected[aggregateChannels.size()] = ColumnVector.fromScalar(zero, rows);
                columns.add(selected[aggregateChannels.size()]);
            }
        }
        try (Table input = new Table(selected)) {
            while (!columns.isEmpty()) {
                columns.removeLast().close();
            }
            try (Table filtered = mask == null ? null : input.filter(mask)) {
                return aggregate(filtered == null ? input : filtered);
            }
        }
    }

    private ColumnVector mask(List<ColumnVector> columns, List<List<Predicate>> predicates)
    {
        return combine(predicates, true, alternatives -> combine(alternatives, false, predicate -> {
            ColumnVector column = columns.get(channels.indexOf(predicate.channel()));
            if (predicate.value() == null) {
                return predicate.operator() == NOT_EQUAL ? column.isNotNull() : column.isNull();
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
        Page output = page.getColumns(rawProjection);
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
            int[] keys = plan.grouping().isEmpty() ? new int[] {aggregateChannels.size()} : plan.grouping().stream().mapToInt(aggregateChannels::indexOf).toArray();
            List<GroupByAggregationOnColumn> operations = new ArrayList<>();
            var widened = new java.util.HashMap<Integer, Integer>();
            for (Measure measure : plan.measures()) {
                int column = measure.input().map(aggregateChannels::indexOf).orElse(0);
                switch (measure.function()) {
                    case COUNT -> operations.add(GroupByAggregation.count(measure.input().isPresent() ? NullPolicy.EXCLUDE : NullPolicy.INCLUDE).onColumn(column));
                    case MIN -> operations.add(GroupByAggregation.min().onColumn(column));
                    case MAX -> operations.add(GroupByAggregation.max().onColumn(column));
                    case SUM, AVG -> {
                        if (measure.function() == Function.SUM && measure.stateType().equals(BIGINT)) {
                            operations.add(GroupByAggregation.sum().onColumn(column));
                            continue;
                        }
                        // Widen unscaled DECIMAL64 before summing. A batch of at most Integer.MAX_VALUE
                        // short decimals always fits in DECIMAL128, including negative values.
                        DType target = plan.channelType(measure.input().orElseThrow()) instanceof DecimalType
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
            blocks.add(read(result.getColumn(blocks.size()), plan.channelType(key), false));
        }
        for (Measure measure : plan.measures()) {
            ColumnVector column = result.getColumn(index++);
            switch (measure.function()) {
                case COUNT, MIN, MAX -> blocks.add(read(column, measure.stateType(), measure.function() == Function.COUNT));
                case SUM -> blocks.add(measure.stateType().equals(BIGINT) ? read(column, BIGINT, false) : decimal(column, null));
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
