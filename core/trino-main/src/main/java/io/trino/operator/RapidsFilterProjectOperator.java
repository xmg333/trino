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
package io.trino.operator;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static java.util.Objects.requireNonNull;

public final class RapidsFilterProjectOperator
        implements Operator
{
    private static final int TARGET_ROWS = 65_536;
    private static final int TARGET_BYTES = 4 * 1024 * 1024;

    // Each driver retains at most one batch. Release the worker thread when idle.
    private static final ThreadPoolExecutor EXECUTOR = new ThreadPoolExecutor(
            0,
            1,
            30,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            Thread.ofPlatform().daemon().name("rapids-page-", 0).factory());

    private static final ThreadPoolExecutor PIPELINE_EXECUTOR = new ThreadPoolExecutor(
            4,
            4,
            30,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            Thread.ofPlatform().daemon().name("rapids-pipeline-", 0).factory());

    static {
        PIPELINE_EXECUTOR.allowCoreThreadTimeOut(true);
    }

    public static Optional<UnaryOperator<Page>> processor(Expression predicate, List<Expression> projections, Map<Symbol, Integer> layout)
    {
        List<Expression> terms = extractConjuncts(predicate);
        if (terms.size() > 1) {
            List<UnaryOperator<Page>> filters = new ArrayList<>();
            List<Expression> identity = layout.entrySet().stream()
                    .sorted(Map.Entry.comparingByValue())
                    .<Expression>map(entry -> entry.getKey().toSymbolReference())
                    .toList();
            for (int index = 0; index < terms.size(); index++) {
                var filter = processor(terms.get(index), index == terms.size() - 1 ? projections : identity, layout);
                if (filter.isEmpty()) {
                    return Optional.empty();
                }
                filters.add(filter.orElseThrow());
            }
            return Optional.of(page -> {
                for (var filter : filters) {
                    page = filter.apply(page);
                }
                return page;
            });
        }
        Comparison comparison = matchComparison(predicate);
        if (comparison == null || comparison instanceof Comparison.Identical ||
                !projections.stream().allMatch(Reference.class::isInstance)) {
            return Optional.empty();
        }

        Expression left = comparison.left();
        Expression right = comparison.right();
        ComparisonOperator operator = comparison.operator();
        if (left instanceof Constant) {
            left = comparison.right();
            right = comparison.left();
            operator = operator.flip();
        }
        if (!(left instanceof Reference key) || (!key.type().equals(BIGINT) && !key.type().equals(INTEGER)) ||
                !(right instanceof Constant constant) || !(constant.value() instanceof Long value)) {
            return Optional.empty();
        }

        int keyChannel = layout.get(Symbol.from(key));
        int[] channels = projections.stream().mapToInt(expression -> layout.get(Symbol.from(expression))).toArray();
        ComparisonOperator normalized = operator;
        return RapidsBackend.availableBackend().map(backend -> page -> {
            if (page.getPositionCount() == 0) {
                return page.getColumns(channels);
            }
            int[] positions = backend.select(widen(page.getBlock(keyChannel), key.type()), normalized, value);
            Page projected = page.getColumns(channels);
            if (positions.length == page.getPositionCount()) {
                return projected;
            }
            return projected.getPositions(positions, 0, positions.length);
        });
    }

    public static Page aggregate(RapidsBackend backend, Block keys, Type keyType, RapidsBackend.Reduction reduction, Optional<Block> value, Type valueType)
    {
        // cuDF integer sums wrap. Emit individual partial states when the page could overflow,
        // leaving checked addition to the final Trino aggregation.
        if (reduction == RapidsBackend.Reduction.SUM) {
            Block values = value.orElseThrow();
            long bound = Long.MAX_VALUE / Math.max(1, values.getPositionCount());
            for (int index = 0; index < values.getPositionCount(); index++) {
                if (!values.isNull(index)) {
                    long number = BIGINT.getLong(values, index);
                    if (number < -bound || number > bound) {
                        return new Page(keys, values);
                    }
                }
            }
        }
        Page result = backend.aggregate(widen(keys, keyType), reduction, value.map(block -> widen(block, valueType)));
        if (keyType.equals(BIGINT)) {
            return result;
        }
        Block groups = result.getBlock(0);
        var output = INTEGER.createFixedSizeBlockBuilder(groups.getPositionCount());
        for (int index = 0; index < groups.getPositionCount(); index++) {
            if (groups.isNull(index)) {
                output.appendNull();
            }
            else {
                INTEGER.writeLong(output, BIGINT.getLong(groups, index));
            }
        }
        return new Page(output.build(), result.getBlock(1));
    }

    private static Block widen(Block input, Type type)
    {
        if (type.equals(BIGINT)) {
            return input;
        }
        var output = BIGINT.createFixedSizeBlockBuilder(input.getPositionCount());
        for (int index = 0; index < input.getPositionCount(); index++) {
            if (input.isNull(index)) {
                output.appendNull();
            }
            else {
                BIGINT.writeLong(output, type.getLong(input, index));
            }
        }
        return output.build();
    }

    public static final class Factory
            implements OperatorFactory
    {
        private final String operatorType;
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final UnaryOperator<Page> processor;
        private final List<Type> inputTypes;
        private boolean closed;

        public Factory(String operatorType, int operatorId, PlanNodeId planNodeId, UnaryOperator<Page> processor)
        {
            this(operatorType, operatorId, planNodeId, processor, List.of());
        }

        public Factory(String operatorType, int operatorId, PlanNodeId planNodeId, UnaryOperator<Page> processor, List<Type> inputTypes)
        {
            this.inputTypes = List.copyOf(inputTypes);
            this.operatorType = requireNonNull(operatorType, "operatorType is null");
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.processor = requireNonNull(processor, "processor is null");
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            if (closed) {
                throw new IllegalStateException("Factory is closed");
            }
            OperatorContext context = driverContext.addOperatorContext(
                    operatorId, planNodeId, operatorType);
            return new RapidsFilterProjectOperator(context, processor, inputTypes);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new Factory(operatorType, operatorId, planNodeId, processor, inputTypes);
        }
    }

    private final OperatorContext context;
    private final UnaryOperator<Page> processor;
    private final Optional<PageBuilder> batch;
    private final int targetRows;
    private final int targetBytes;
    private final ThreadPoolExecutor executor;
    private ListenableFuture<Page> pending;
    private ListenableFuture<Void> blocked = NOT_BLOCKED;
    private boolean finishing;

    private RapidsFilterProjectOperator(OperatorContext context, UnaryOperator<Page> processor, List<Type> inputTypes)
    {
        boolean pipeline = io.trino.SystemSessionProperties.getRapidsMode(context.getSession()) != io.trino.SystemSessionProperties.RapidsMode.OFF;
        executor = pipeline ? PIPELINE_EXECUTOR : EXECUTOR;
        targetRows = pipeline ? 262_144 : TARGET_ROWS;
        targetBytes = pipeline ? 16 << 20 : TARGET_BYTES;
        this.batch = inputTypes.isEmpty() ? Optional.empty() : Optional.of(PageBuilder.withMaxPageSize(targetBytes, inputTypes));
        this.context = context;
        this.processor = processor;
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return context;
    }

    @Override
    public boolean needsInput()
    {
        return !finishing && pending == null;
    }

    @Override
    public void addInput(Page input)
    {
        if (!needsInput()) {
            throw new IllegalStateException("Operator cannot accept input");
        }
        if (input.getPositionCount() == 0) {
            return;
        }
        if (batch.isEmpty()) {
            submit(input);
            return;
        }

        PageBuilder builder = batch.orElseThrow();
        int rows = input.getPositionCount();
        if (builder.isEmpty() && (rows >= targetRows || input.getSizeInBytes() >= targetBytes)) {
            submit(input);
            return;
        }
        for (int channel = 0; channel < input.getChannelCount(); channel++) {
            builder.getBlockBuilder(channel).appendBlockRange(input.getBlock(channel), 0, rows);
        }
        builder.declarePositions(rows);
        if (builder.isFull() || builder.getPositionCount() >= targetRows) {
            flush(builder);
        }
        else {
            context.localUserMemoryContext().setBytes(builder.getRetainedSizeInBytes());
        }
    }

    private void flush(PageBuilder builder)
    {
        Page page = builder.build();
        builder.reset();
        submit(page);
    }

    private void submit(Page input)
    {
        context.localUserMemoryContext().setBytes(input.getRetainedSizeInBytes() + batch.map(PageBuilder::getRetainedSizeInBytes).orElse(0L));
        UnaryOperator<Page> operation = processor;
        pending = Futures.submit(() -> operation.apply(input), executor);
        blocked = Futures.transform(pending, _ -> null, directExecutor());
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        return blocked;
    }

    @Override
    public Page getOutput()
    {
        if (pending == null || !pending.isDone()) {
            return null;
        }
        Page output = getFutureValue(pending);
        pending = null;
        blocked = NOT_BLOCKED;
        context.localUserMemoryContext().setBytes(batch.map(PageBuilder::getRetainedSizeInBytes).orElse(0L));
        return output.getPositionCount() == 0 ? null : output;
    }

    @Override
    public void finish()
    {
        if (!finishing) {
            finishing = true;
            batch.filter(builder -> !builder.isEmpty()).ifPresent(this::flush);
        }
    }

    @Override
    public boolean isFinished()
    {
        return finishing && pending == null;
    }

    @Override
    public void close()
    {
        finishing = true;
        if (pending != null) {
            pending.cancel(false);
            pending = null;
        }
        blocked = NOT_BLOCKED;
        context.localUserMemoryContext().setBytes(0);
    }
}
