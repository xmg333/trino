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
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;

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
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static java.util.Objects.requireNonNull;

public final class RapidsFilterProjectOperator
        implements Operator
{
    // Each driver retains at most one input. Release the worker thread when idle.
    private static final ThreadPoolExecutor EXECUTOR = new ThreadPoolExecutor(
            0,
            1,
            30,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            Thread.ofPlatform().daemon().name("rapids-page-", 0).factory());

    public static Optional<UnaryOperator<Page>> processor(Expression predicate, List<Expression> projections, Map<Symbol, Integer> layout)
    {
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
        if (!(left instanceof Reference key) || !key.type().equals(BIGINT) ||
                !(right instanceof Constant constant) || !(constant.value() instanceof Long value)) {
            return Optional.empty();
        }

        int keyChannel = layout.get(Symbol.from(key));
        int[] channels = projections.stream().mapToInt(expression -> layout.get(Symbol.from(expression))).toArray();
        ComparisonOperator normalized = operator;
        return RapidsBackend.availableBackend().map(backend -> page -> {
            int[] positions = backend.select(page.getBlock(keyChannel), normalized, value);
            Page projected = page.getColumns(channels);
            if (positions.length == page.getPositionCount()) {
                return projected;
            }
            return projected.getPositions(positions, 0, positions.length);
        });
    }

    public static final class Factory
            implements OperatorFactory
    {
        private final String operatorType;
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final UnaryOperator<Page> processor;
        private boolean closed;

        public Factory(String operatorType, int operatorId, PlanNodeId planNodeId, UnaryOperator<Page> processor)
        {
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
            return new RapidsFilterProjectOperator(context, processor);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new Factory(operatorType, operatorId, planNodeId, processor);
        }
    }

    private final OperatorContext context;
    private final UnaryOperator<Page> processor;
    private ListenableFuture<Page> pending;
    private ListenableFuture<Void> blocked = NOT_BLOCKED;
    private boolean finishing;

    private RapidsFilterProjectOperator(OperatorContext context, UnaryOperator<Page> processor)
    {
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
        context.localUserMemoryContext().setBytes(input.getRetainedSizeInBytes());
        UnaryOperator<Page> operation = processor;
        pending = Futures.submit(() -> operation.apply(input), EXECUTOR);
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
        context.localUserMemoryContext().setBytes(0);
        return output.getPositionCount() == 0 ? null : output;
    }

    @Override
    public void finish()
    {
        finishing = true;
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
