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
import ai.rapids.cudf.Cuda;
import ai.rapids.cudf.DType;
import ai.rapids.cudf.GroupByAggregation;
import ai.rapids.cudf.GroupByAggregationOnColumn;
import ai.rapids.cudf.GroupByOptions;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.RmmException;
import ai.rapids.cudf.Scalar;
import ai.rapids.cudf.Table;
import io.airlift.slice.Slices;
import io.trino.operator.RapidsFinalAggregation;
import io.trino.operator.RapidsFinalAggregation.Measure;
import io.trino.operator.RapidsPipeline.Function;
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongConsumer;
import java.util.stream.IntStream;

import static io.trino.spi.StandardErrorCode.EXCEEDED_FUNCTION_MEMORY_LIMIT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static java.lang.Math.addExact;
import static java.lang.Math.toIntExact;

// A level holds one reduced run of 2^level batches. Merging equal-sized runs avoids repeatedly
// copying a growing high-cardinality table. All intermediate groups remain on the device.
final class CudfFinalAggregation
        implements RapidsFinalAggregation.Accumulator
{
    static final LongAdder batches = new LongAdder();
    static final LongAdder inputRows = new LongAdder();
    static final LongAdder outputRows = new LongAdder();
    static final LongAdder merges = new LongAdder();

    private static final GroupByOptions OPTIONS = GroupByOptions.builder().withIgnoreNullKeys(false).build();
    private static final io.trino.spi.function.AccumulatorStateSerializer<LongAndDoubleState> AVERAGE_SERIALIZER = StateCompiler.generateStateSerializer(LongAndDoubleState.class);
    private static final io.trino.spi.function.AccumulatorStateFactory<LongAndDoubleState> AVERAGE_FACTORY = StateCompiler.generateStateFactory(LongAndDoubleState.class);

    private final RapidsFinalAggregation plan;
    private final int[] keys;
    private final GroupByAggregationOnColumn[] reductions;
    private final List<Table> levels = new ArrayList<>();
    private Table current;
    private long rows;
    private int offset;
    private boolean draining;

    CudfFinalAggregation(RapidsFinalAggregation plan)
    {
        this.plan = plan;
        // A constant non-null key allows global aggregation to use the same merge kernels.
        keys = IntStream.range(0, Math.max(1, plan.grouping().size())).toArray();
        List<GroupByAggregationOnColumn> operations = new ArrayList<>();
        for (Measure measure : plan.measures()) {
            for (int column = 0; column < width(measure); column++) {
                GroupByAggregation reduction = switch (measure.function()) {
                    case COUNT, SUM, AVG -> GroupByAggregation.sum();
                    case MIN -> GroupByAggregation.min();
                    case MAX -> GroupByAggregation.max();
                };
                operations.add(reduction.onColumn(keys.length + operations.size()));
            }
        }
        reductions = operations.toArray(GroupByAggregationOnColumn[]::new);
    }

    private static int width(Measure measure)
    {
        return switch (measure.function()) {
            case COUNT, MIN, MAX -> 1;
            case SUM -> 3;
            case AVG -> measure.outputType() instanceof DecimalType ? 4 : 2;
        };
    }

    @Override
    public void addInput(Page page, LongConsumer reserve)
    {
        try {
            accumulate(page, reserve);
        }
        finally {
            synchronizeDriver();
        }
    }

    private static void synchronizeDriver()
    {
        // Trino may resume this driver on a different thread. Publish completed
        // reductions before another per-thread CUDA stream reads or closes them.
        if (Cuda.isPtdsEnabled()) {
            Cuda.DEFAULT_STREAM.sync();
        }
    }

    private void accumulate(Page page, LongConsumer reserve)
    {
        if (draining) {
            throw new IllegalStateException("Final aggregation is draining");
        }
        if (page.getPositionCount() == 0) {
            return;
        }
        rows = addExact(rows, page.getPositionCount());
        long estimate = page.getSizeInBytes() + (long) page.getPositionCount() * (keys.length + reductions.length) * 17;
        reserve.accept(retainedBytes() + 2 * estimate);
        try (Table input = upload(page)) {
            CudfPipeline.uploaded.add(input.getDeviceMemorySize());
            current = reduce(input);
        }
        batches.increment();
        inputRows.add(page.getPositionCount());
        int level = 0;
        while (level < levels.size() && levels.get(level) != null) {
            merge(level++, reserve);
        }
        if (level == levels.size()) {
            levels.add(current);
        }
        else {
            levels.set(level, current);
        }
        current = null;
    }

    private Table reduce(Table input)
    {
        return input.groupBy(OPTIONS, keys).aggregate(reductions);
    }

    private void merge(int level, LongConsumer reserve)
    {
        Table previous = levels.get(level);
        if (previous.getRowCount() + current.getRowCount() > Integer.MAX_VALUE) {
            throw new TrinoException(EXCEEDED_FUNCTION_MEMORY_LIMIT, "GPU final aggregation exceeded the cuDF table row limit");
        }
        // The concatenated input and result can coexist with both reduced runs.
        reserve.accept(retainedBytes() + 2 * (previous.getDeviceMemorySize() + current.getDeviceMemorySize()));
        levels.set(level, null);
        try (previous; Table next = current) {
            current = null;
            try (Table combined = Table.concatenate(previous, next)) {
                current = reduce(combined);
            }
        }
        merges.increment();
    }

    private Table upload(Page page)
    {
        try (var columns = CloseableArray.wrap(new ColumnVector[keys.length + reductions.length])) {
            int index = 0;
            if (plan.grouping().isEmpty()) {
                try (Scalar zero = Scalar.fromLong(0)) {
                    columns.set(index++, ColumnVector.fromScalar(zero, page.getPositionCount()));
                }
            }
            for (int channel : plan.grouping()) {
                columns.set(index++, CudfPipeline.upload(plan.inputs().get(channel), page.getBlock(channel)));
            }
            for (Measure measure : plan.measures()) {
                Block block = page.getBlock(measure.channel());
                switch (measure.function()) {
                    case COUNT, MIN, MAX -> columns.set(index, CudfPipeline.upload(plan.inputs().get(measure.channel()), block));
                    case SUM, AVG -> {
                        if (measure.outputType() instanceof DecimalType) {
                            CudfFinalDecimal.upload(block, measure.function() == Function.AVG, columns, index);
                        }
                        else {
                            uploadAverage(block, columns, index);
                        }
                    }
                }
                index += width(measure);
            }
            return new Table(columns.getArray());
        }
    }

    private static void uploadAverage(Block block, CloseableArray<ColumnVector> columns, int index)
    {
        LongAndDoubleState state = AVERAGE_FACTORY.createSingleState();
        try (var sums = HostColumnVector.builder(DType.FLOAT64, block.getPositionCount());
                var counts = HostColumnVector.builder(DType.INT64, block.getPositionCount())) {
            for (int row = 0; row < block.getPositionCount(); row++) {
                if (block.isNull(row)) {
                    sums.appendNull();
                    counts.appendNull();
                }
                else {
                    AVERAGE_SERIALIZER.deserialize(block, row, state);
                    sums.append(state.getDouble());
                    counts.append(state.getLong());
                }
            }
            columns.set(index, sums.buildAndPutOnDevice());
            columns.set(index + 1, counts.buildAndPutOnDevice());
        }
    }

    @Override
    public Page getOutput(LongConsumer reserve)
    {
        try {
            return drain(reserve);
        }
        finally {
            synchronizeDriver();
        }
    }

    private Page drain(LongConsumer reserve)
    {
        if (!draining) {
            draining = true;
            for (int level = 0; level < levels.size(); level++) {
                if (levels.get(level) != null) {
                    if (current == null) {
                        current = levels.set(level, null);
                    }
                    else {
                        merge(level, reserve);
                    }
                }
            }
        }
        if (current == null) {
            return null;
        }
        int remaining = toIntExact(current.getRowCount()) - offset;
        long bytes = current.getDeviceMemorySize();
        int count = Math.min(remaining, toIntExact(Math.clamp((1L << 20) * current.getRowCount() / Math.max(1, bytes), 1, 65_536)));
        reserve.accept(bytes + 2 * Math.min(bytes, 1L << 20));
        Page output = download(count);
        offset += count;
        if (offset == current.getRowCount()) {
            try (Table done = current) {
                current = null;
            }
        }
        outputRows.add(count);
        return output;
    }

    private Page download(int count)
    {
        try (var host = CloseableArray.wrap(new HostColumnVector[current.getNumberOfColumns()])) {
            for (int i = plan.grouping().isEmpty() ? 1 : 0; i < current.getNumberOfColumns(); i++) {
                ColumnVector column = current.getColumn(i);
                try (ColumnVector slice = count == current.getRowCount() ? column.incRefCount() : column.subVector(offset, offset + count)) {
                    CudfPipeline.downloaded.add(slice.getDeviceMemorySize());
                    host.set(i, slice.copyToHost());
                }
            }
            List<Block> blocks = new ArrayList<>();
            for (int channel : plan.grouping()) {
                blocks.add(read(host.get(blocks.size()), plan.inputs().get(channel), false, count));
            }
            int index = keys.length;
            for (Measure measure : plan.measures()) {
                switch (measure.function()) {
                    case COUNT, MIN, MAX -> blocks.add(read(host.get(index), measure.outputType(), measure.function() == Function.COUNT, count));
                    case SUM, AVG -> {
                        if (measure.outputType() instanceof DecimalType decimal) {
                            blocks.add(CudfFinalDecimal.download(host, index, count, decimal, measure.function() == Function.AVG));
                        }
                        else {
                            blocks.add(average(host.get(index), host.get(index + 1), count));
                        }
                    }
                }
                index += width(measure);
            }
            return new Page(count, blocks.toArray(Block[]::new));
        }
    }

    private static Block read(HostColumnVector column, Type type, boolean count, int size)
    {
        var output = type.createBlockBuilder(null, size);
        for (int row = 0; row < size; row++) {
            if (column.isNull(row) && !count) {
                output.appendNull();
            }
            else if (type instanceof VarcharType || type instanceof CharType) {
                type.writeSlice(output, Slices.wrappedBuffer(column.getUTF8(row)));
            }
            else {
                type.writeLong(output, column.isNull(row) ? 0 : column.getLong(row));
            }
        }
        return output.build();
    }

    private static Block average(HostColumnVector sums, HostColumnVector counts, int size)
    {
        var output = DOUBLE.createBlockBuilder(null, size);
        for (int row = 0; row < size; row++) {
            if (counts.isNull(row) || counts.getLong(row) == 0) {
                output.appendNull();
            }
            else {
                DOUBLE.writeDouble(output, sums.getDouble(row) / counts.getLong(row));
            }
        }
        return output.build();
    }

    @Override
    public boolean isDeviceOutOfMemory(Throwable failure)
    {
        return (failure instanceof RmmException || failure instanceof OutOfMemoryError) && CudfBatchRetry.isDeviceOutOfMemory(failure);
    }

    @Override
    public long retainedBytes()
    {
        long bytes = current == null ? 0 : current.getDeviceMemorySize();
        for (Table level : levels) {
            if (level != null) {
                bytes += level.getDeviceMemorySize();
            }
        }
        return bytes;
    }

    @Override
    public void close()
    {
        draining = true;
        if (current != null) {
            levels.add(current);
            current = null;
        }
        try (var tables = CloseableArray.wrap(levels.toArray(Table[]::new))) {
            levels.clear();
        }
    }
}
