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

import io.trino.Session;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.RAPIDS_ENABLED;
import static io.trino.SystemSessionProperties.RAPIDS_MODE;
import static io.trino.SystemSessionProperties.isRapidsEnabled;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRapidsScan
{
    private static final RapidsPipeline PLAN = RapidsPipeline.input(List.of());
    private static final RapidsPipeline.Factory FACTORY = new RapidsPipeline.Factory(0, new PlanNodeId("test"), PLAN, UnaryOperator.identity());

    @Test
    void testDeviceLease()
    {
        var page = new Page(17);
        var batch = new DevicePage(() -> page);
        assertThat(read(() -> RapidsScan.retain(batch), true)).isSameAs(page);
        assertThat(batch.closed).isTrue();
        assertThat(RapidsScan.active()).isFalse();
    }

    @Test
    void testConnectorTransformationIsPreserved()
    {
        var batch = new DevicePage(() -> { throw new AssertionError(); });
        Page transformed = new Page(4);
        assertThat(read(() -> {
            RapidsScan.retain(batch);
            return SourcePage.create(transformed);
        }, false)).isSameAs(transformed);
        assertThat(batch.closed).isTrue();
    }

    @Test
    void testNoReplayOnFailure()
    {
        var batch = new DevicePage(() -> { throw new IllegalStateException("device failed"); });
        assertThatThrownBy(() -> read(() -> RapidsScan.retain(batch), false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("device failed");
        assertThat(batch.closed).isTrue();
        assertThat(RapidsScan.active()).isFalse();
    }

    @Test
    void testStrictRejectsCpuPages()
    {
        assertThatThrownBy(() -> read(() -> SourcePage.create(1), true))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("STRICT");
    }

    private static Page read(Supplier<SourcePage> input, boolean strict)
    {
        return RapidsScan.read(new FixedPageSource(List.of(), _ -> {})
        {
            @Override
            public SourcePage getNextSourcePage()
            {
                return input.get();
            }
        }, FACTORY, strict).output();
    }

    private static final class DevicePage
            implements RapidsScan.DevicePage
    {
        private final Supplier<Page> output;
        private boolean closed;

        private DevicePage(Supplier<Page> output)
        {
            this.output = output;
        }

        @Override
        public Optional<Page> process(RapidsPipeline plan)
        {
            assertThat(plan).isSameAs(PLAN);
            return Optional.of(output.get());
        }

        @Override
        public void close()
        {
            assertThat(closed).isFalse();
            closed = true;
        }

        @Override
        public int getPositionCount()
        {
            return 42;
        }

        @Override
        public long getSizeInBytes()
        {
            return 1024;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            throw new AssertionError();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            throw new AssertionError();
        }

        @Override
        public int getChannelCount()
        {
            throw new AssertionError();
        }

        @Override
        public Block getBlock(int channel)
        {
            throw new AssertionError();
        }

        @Override
        public Page getPage()
        {
            throw new AssertionError();
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            throw new AssertionError();
        }
    }

    @Test
    void testExplicitModeWins()
    {
        Session legacy = Session.builder(TEST_SESSION).setSystemProperty(RAPIDS_ENABLED, "true").build();
        assertThat(isRapidsEnabled(TEST_SESSION)).isFalse();
        assertThat(isRapidsEnabled(legacy)).isTrue();
        assertThat(isRapidsEnabled(Session.builder(legacy).setSystemProperty(RAPIDS_MODE, "OFF").build())).isFalse();
        assertThat(isRapidsEnabled(Session.builder(TEST_SESSION).setSystemProperty(RAPIDS_MODE, "AUTO").build())).isTrue();
        assertThat(isRapidsEnabled(Session.builder(TEST_SESSION).setSystemProperty(RAPIDS_MODE, "STRICT").build())).isTrue();
    }
}
