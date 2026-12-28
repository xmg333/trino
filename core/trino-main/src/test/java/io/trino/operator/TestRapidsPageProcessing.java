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

import com.google.common.util.concurrent.SettableFuture;
import io.trino.spi.Page;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRapidsPageProcessing
{
    @Test
    void testBatchAndFlush()
            throws Exception
    {
        try (var executor = newScheduledThreadPool(2)) {
            DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();
            OperatorFactory factory = new RapidsFilterProjectOperator.Factory("test", 0, new PlanNodeId("batch"), page -> page, List.of(BIGINT));
            try (Operator operator = factory.createOperator(driver)) {
                operator.addInput(new Page(createLongsBlock(1L, null)));
                operator.addInput(new Page(createLongsBlock(3L)));
                assertThat(operator.needsInput()).isTrue();
                assertThat(operator.getOutput()).isNull();
                operator.finish();
                operator.finish();
                operator.isBlocked().get(10, SECONDS);
                Page output = operator.getOutput();
                assertThat(output.getPositionCount()).isEqualTo(3);
                assertThat(BIGINT.getLong(output.getBlock(0), 0)).isEqualTo(1);
                assertThat(output.getBlock(0).isNull(1)).isTrue();
                assertThat(BIGINT.getLong(output.getBlock(0), 2)).isEqualTo(3);
                assertThat(operator.isFinished()).isTrue();
            }
        }
    }

    @Test
    void testBackpressureAndDrain()
            throws Exception
    {
        try (var executor = newScheduledThreadPool(2)) {
            DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();
            SettableFuture<Page> result = SettableFuture.create();
            OperatorFactory factory = new RapidsFilterProjectOperator.Factory("test", 0, new PlanNodeId("filter"), _ -> getFutureValue(result));
            try (Operator operator = factory.createOperator(driver)) {
                factory.noMoreOperators();
                Page page = new Page(2);
                operator.addInput(page);
                assertThat(operator.isBlocked().isDone()).isFalse();
                assertThat(operator.needsInput()).isFalse();
                assertThat(operator.getOutput()).isNull();
                assertThatThrownBy(() -> operator.addInput(page)).isInstanceOf(IllegalStateException.class);
                operator.finish();
                assertThat(operator.isFinished()).isFalse();
                result.set(page);
                operator.isBlocked().get(10, SECONDS);
                assertThat(operator.getOutput()).isSameAs(page);
                assertThat(operator.isFinished()).isTrue();
                assertThat(operator.getOperatorContext().localUserMemoryContext().getBytes()).isZero();
            }
            finally {
                result.cancel(false);
            }
        }
    }

    @Test
    void testBackendFailure()
            throws Exception
    {
        try (var executor = newScheduledThreadPool(2)) {
            DriverContext driver = createTaskContext(executor, executor, TEST_SESSION)
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();
            OperatorFactory factory = new RapidsFilterProjectOperator.Factory("test", 0, new PlanNodeId("test"), _ -> {
                throw new IllegalStateException("backend failed");
            });
            try (Operator operator = factory.createOperator(driver)) {
                factory.noMoreOperators();
                operator.addInput(new Page(1));
                assertThatThrownBy(() -> operator.isBlocked().get(10, SECONDS)).hasRootCauseMessage("backend failed");
                assertThatThrownBy(operator::getOutput).isInstanceOf(IllegalStateException.class).hasMessage("backend failed");
            }
        }
    }
}
