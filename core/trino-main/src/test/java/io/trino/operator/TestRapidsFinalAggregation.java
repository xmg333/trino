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

import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationOperator.AggregationOperatorFactory;
import io.trino.operator.RapidsFinalAggregation.Measure;
import io.trino.spi.Page;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.LongConsumer;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.RapidsPipeline.Function.COUNT;
import static io.trino.operator.RapidsPipeline.Function.MAX;
import static io.trino.operator.RapidsPipeline.Function.SUM;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRapidsFinalAggregation
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final PlanNodeId ID = new PlanNodeId("final");
    private static final RapidsFinalAggregation COUNT_PLAN = new RapidsFinalAggregation(List.of(BIGINT), List.of(), List.of(new Measure(COUNT, 0, BIGINT)));

    @Test
    void testSerializedDecimalState()
    {
        var type = createDecimalType(7, 2);
        var output = createDecimalType(38, 2);
        Symbol key = new Symbol(INTEGER, "grouping_key");
        Symbol state = new Symbol(VARBINARY, "partial_sum");
        var function = FUNCTIONS.resolveFunction("sum", fromTypes(type));
        var sum = new AggregationNode.Aggregation(function, List.of(state.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty());
        var node = new AggregationNode(
                ID,
                new ValuesNode(new PlanNodeId("source"), List.of(state, key)),
                Map.of(new Symbol(output, "result"), sum),
                singleGroupingSet(List.of(key)),
                List.of(),
                FINAL,
                Optional.empty());
        var result = RapidsFinalAggregation.compile(node, List.of(VARBINARY, INTEGER), Map.of(state, 0, key, 1)).orElseThrow();
        assertThat(result.grouping()).containsExactly(1);
        assertThat(result.measures()).containsExactly(new Measure(SUM, 0, output));
        assertThat(result.outputTypes()).containsExactly(INTEGER, output);
        assertThat(RapidsFinalAggregation.supported(SUM, BIGINT, List.of(BIGINT), BIGINT)).isFalse();
        assertThat(RapidsFinalAggregation.supported(SUM, VARBINARY, List.of(type), createDecimalType(38, 4))).isFalse();
    }

    @Test
    void testEmptyInput()
            throws Exception
    {
        try (var executor = newScheduledThreadPool(2)) {
            for (boolean grouped : List.of(true, false)) {
                DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                        .addPipelineContext(0, true, true, false)
                        .addDriverContext();
                var plan = new RapidsFinalAggregation(List.of(BIGINT), grouped ? List.of(0) : List.of(), List.of(new Measure(COUNT, 0, BIGINT), new Measure(MAX, 0, BIGINT)));
                try (Operator operator = new RapidsFinalAggregation.Factory(0, ID, plan, TestRapidsFinalAggregation::unexpectedDevice).createOperator(driver)) {
                    operator.addInput(new Page(0));
                    operator.finish();
                    operator.finish();
                    Page result = operator.getOutput();
                    if (grouped) {
                        assertThat(result).isNull();
                    }
                    else {
                        assertThat(result.getPositionCount()).isOne();
                        assertThat(BIGINT.getLong(result.getBlock(0), 0)).isZero();
                        assertThat(result.getBlock(1).isNull(0)).isTrue();
                    }
                    assertThat(operator.isFinished()).isTrue();
                    assertThat(operator.getOutput()).isNull();
                }
            }
        }
    }

    @Test
    void testReplayBeforeDeviceWork()
            throws Exception
    {
        var count = FUNCTIONS.getAggregateFunction("count", List.of()).createAggregatorFactory(FINAL, List.of(0), OptionalInt.empty());
        var fallback = new AggregationOperatorFactory(0, ID, List.of(count));
        var factory = new RapidsFinalAggregation.Factory(1, ID, COUNT_PLAN, TestRapidsFinalAggregation::unexpectedDevice, Optional.of(fallback));
        OperatorFactory duplicate = factory.duplicate();
        factory.noMoreOperators();
        try (var executor = newScheduledThreadPool(2)) {
            DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();
            assertThatThrownBy(() -> factory.createOperator(driver)).isInstanceOf(IllegalStateException.class);
            try (Operator operator = duplicate.createOperator(driver)) {
                duplicate.noMoreOperators();
                operator.addInput(new Page(createLongsBlock(7)));
                assertThat(operator.getOperatorContext().localUserMemoryContext().getBytes()).isPositive();
                operator.addInput(new Page(RunLengthEncodedBlock.create(createLongsBlock(2), RapidsFinalAggregationOperator.MAX_BUFFERED_ROWS)));
                assertThat(operator.needsInput()).isTrue();
                operator.addInput(new Page(createLongsBlock(5)));
                operator.finish();
                operator.finish();
                assertThat(operator.needsInput()).isFalse();
                assertThat(BIGINT.getLong(operator.getOutput().getBlock(0), 0))
                        .isEqualTo(12L + 2L * RapidsFinalAggregationOperator.MAX_BUFFERED_ROWS);
                assertThat(operator.isFinished()).isTrue();
            }
            assertThat(driver.getOperatorContexts()).allSatisfy(context -> assertThat(context.localUserMemoryContext().getBytes()).isZero());
        }
    }

    @Test
    void testDeviceAllocationFailureReplaysCompleteInput()
            throws Exception
    {
        try (var executor = newScheduledThreadPool(2)) {
            for (boolean failOnInput : List.of(true, false)) {
                DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                        .addPipelineContext(0, true, true, false)
                        .addDriverContext();
                var state = new AllocationFailure(failOnInput, false);
                var factory = adaptiveFactory(state);
                try (Operator operator = factory.createOperator(driver)) {
                    factory.noMoreOperators();
                    for (int i = 1; i <= 3; i++) {
                        operator.addInput(new Page(RunLengthEncodedBlock.create(createLongsBlock(i), 65_536)));
                    }
                    var memory = operator.getOperatorContext().localUserMemoryContext();
                    long originalBytes = memory.getBytes();
                    operator.finish();
                    assertThat(operator.getOutput()).isNull();
                    assertThat(memory.getBytes()).isEqualTo(originalBytes + state.retainedBytes());
                    if (!failOnInput) {
                        assertThat(operator.getOutput()).isNull();
                    }
                    Page output = operator.getOutput();
                    assertThat(BIGINT.getLong(output.getBlock(0), 0)).isEqualTo(6L * 65_536);
                    assertThat(state.closes).isOne();
                    assertThat(memory.getBytes()).isZero();
                    assertThat(operator.isFinished()).isTrue();
                }
                assertThat(state.closes).isOne();
            }
        }
    }

    @Test
    void testDeviceFailureAfterOutputDoesNotReplay()
            throws Exception
    {
        try (var executor = newScheduledThreadPool(2)) {
            DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();
            var state = new AllocationFailure(false, true);
            var factory = adaptiveFactory(state);
            try (Operator operator = factory.createOperator(driver)) {
                operator.addInput(new Page(createLongsBlock(3)));
                operator.finish();
                assertThat(operator.getOutput()).isNotNull();
                assertThat(operator.getOperatorContext().localUserMemoryContext().getBytes()).isEqualTo(state.retainedBytes());
                assertThatThrownBy(operator::getOutput).isSameAs(state.failure);
            }
            assertThat(state.closes).isOne();
        }
    }

    private static OperatorFactory adaptiveFactory(RapidsFinalAggregation.Accumulator state)
    {
        var count = FUNCTIONS.getAggregateFunction("count", List.of()).createAggregatorFactory(FINAL, List.of(0), OptionalInt.empty());
        var fallback = new AggregationOperatorFactory(0, ID, List.of(count));
        return new RapidsFinalAggregation.Factory(1, ID, COUNT_PLAN, () -> state, Optional.of(fallback));
    }

    @Test
    void testBatchAndReleaseOnFailure()
            throws Exception
    {
        try (var executor = newScheduledThreadPool(2)) {
            DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();
            var accumulator = new FailingAccumulator();
            var factory = adaptiveFactory(accumulator);
            try (Operator operator = factory.createOperator(driver)) {
                operator.addInput(new Page(createLongsBlock(1L, null)));
                operator.addInput(new Page(createLongsBlock(3L)));
                assertThat(operator.getOutput()).isNull();
                operator.finish();
                assertThatThrownBy(operator::getOutput).isInstanceOf(IllegalStateException.class).hasMessage("Device failure");
                assertThat(operator.getOperatorContext().localUserMemoryContext().getBytes()).isGreaterThanOrEqualTo(1024);
            }
            assertThat(accumulator.closed).isTrue();
            assertThat(driver.getOperatorContexts()).allSatisfy(context -> assertThat(context.localUserMemoryContext().getBytes()).isZero());
        }
    }

    private static RapidsFinalAggregation.Accumulator unexpectedDevice()
    {
        throw new AssertionError("Device must not be initialized");
    }

    private static final class AllocationFailure
            implements RapidsFinalAggregation.Accumulator
    {
        private final OutOfMemoryError failure = new OutOfMemoryError("rmm::bad_alloc");
        private final boolean failOnInput;
        private boolean emitPage;
        private int inputs;
        private int closes;

        private AllocationFailure(boolean failOnInput, boolean emitPage)
        {
            this.failOnInput = failOnInput;
            this.emitPage = emitPage;
        }

        @Override
        public void addInput(Page page, LongConsumer reserve)
        {
            reserve.accept(2048);
            inputs++;
            if (failOnInput && inputs == 2) {
                throw failure;
            }
        }

        @Override
        public Page getOutput(LongConsumer reserve)
        {
            reserve.accept(4096);
            if (emitPage) {
                emitPage = false;
                return new Page(createLongsBlock(3));
            }
            throw failure;
        }

        @Override
        public boolean isDeviceOutOfMemory(Throwable throwable)
        {
            return throwable == failure;
        }

        @Override
        public long retainedBytes()
        {
            return 1024;
        }

        @Override
        public void close()
        {
            closes++;
        }
    }

    private static final class FailingAccumulator
            implements RapidsFinalAggregation.Accumulator
    {
        private boolean closed;

        @Override
        public void addInput(Page page, LongConsumer reserve)
        {
            assertThat(page.getPositionCount()).isEqualTo(3);
            assertThat(page.getBlock(0).isNull(1)).isTrue();
            reserve.accept(1024);
            throw new IllegalStateException("Device failure");
        }

        @Override
        public Page getOutput(LongConsumer reserve)
        {
            throw new AssertionError();
        }

        @Override
        public long retainedBytes()
        {
            return 0;
        }

        @Override
        public void close()
        {
            closed = true;
        }
    }
}
