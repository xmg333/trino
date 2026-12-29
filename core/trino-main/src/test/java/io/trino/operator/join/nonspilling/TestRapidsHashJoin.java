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
package io.trino.operator.join.nonspilling;

import com.google.common.collect.ImmutableList;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.WorkProcessor;
import io.trino.operator.join.JoinStatisticsCounter;
import io.trino.operator.join.JoinType;
import io.trino.operator.join.RapidsHashJoinProvider;
import io.trino.operator.join.RapidsHashJoinProvider.Index;
import io.trino.operator.join.RapidsHashJoinProvider.Matches;
import io.trino.operator.join.nonspilling.JoinProbe.JoinProbeFactory;
import io.trino.spi.Page;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;

class TestRapidsHashJoin
{
    private static final NullSafeHashCompiler HASH = new NullSafeHashCompiler(new TypeOperators());
    private static final List<Type> BUILD = List.of(BIGINT, BIGINT);
    private static final List<Type> OUTPUT = List.of(BIGINT);
    private static final List<Integer> KEYS = List.of(1);
    private static final List<Integer> OUTPUTS = List.of(0);
    private static final JoinProbeFactory PROBES = new JoinProbeFactory(
            List.of(1), List.of(0), false, createPagePrefixHashGenerator(List.of(BIGINT), HASH));

    @Test
    void testInnerAndLeftAcrossPartitions()
    {
        var builds = new AtomicInteger();
        var releases = new AtomicInteger();
        RapidsHashJoinProvider provider = (types, columns, rows) -> {
            builds.incrementAndGet();
            assertThat(types).containsExactly(BIGINT);
            assertThat(rows).isEqualTo(4);
            assertThat(columns.getFirst()).hasSize(2);
            assertBlockEquals(BIGINT, columns.getFirst().getFirst(), createLongsBlock(7L, 7L, null));
            assertBlockEquals(BIGINT, columns.getFirst().getLast(), createLongsBlock(2));
            return Optional.of(new Index()
            {
                @Override
                public Optional<Matches> probe(Page keys, boolean left)
                {
                    assertThat(keys.getChannelCount()).isEqualTo(1);
                    assertBlockEquals(BIGINT, keys.getBlock(0), createLongsBlock(2L, null, 7L, 8L));
                    if (left) {
                        return Optional.of(new Matches(new int[] {0, 1, 2, 2, 3}, new int[] {3, -1, 1, 0, -1}));
                    }
                    return Optional.of(new Matches(new int[] {0, 2, 2}, new int[] {3, 1, 0}));
                }

                @Override
                public void close()
                {
                    releases.incrementAndGet();
                }
            });
        };

        var bridge = new PartitionedLookupSourceFactory(BUILD, OUTPUT, List.of(BIGINT), 4, false, HASH);
        try {
            for (int partition = 3; partition >= 0; partition--) {
                var index = new PagesIndex.TestingFactory(false).newPagesIndex(BUILD, 4);
                if (partition == 1) {
                    index.addPage(new Page(createLongsBlock(10, 11, 12), createLongsBlock(7L, 7L, null)));
                }
                if (partition == 3) {
                    index.addPage(new Page(createLongsBlock(13), createLongsBlock(2)));
                }
                assertThat(bridge.hashJoin()).isEmpty();
                assertThat(bridge.registerHashJoin(partition, index, KEYS, OUTPUTS, provider)).isTrue();
                bridge.lendPartitionLookupSource(partition, new RapidsDeferredLookupSource(index.getPositionCount(), 123, () -> {
                    throw new AssertionError("CPU build should not run");
                }));
            }
            assertThat(bridge.hashJoin()).isPresent();
            assertThat(builds).hasValue(0);
            var input = new Page(createLongsBlock(2L, null, 7L, 8L), createLongSequenceBlock(100, 104));
            Page inner = join(bridge, INNER, input).getFirst();
            assertBlockEquals(BIGINT, inner.getBlock(0), createLongsBlock(100, 102, 102));
            assertBlockEquals(BIGINT, inner.getBlock(1), createLongsBlock(13, 11, 10));

            Page left = join(bridge, PROBE_OUTER, input).getFirst();
            assertBlockEquals(BIGINT, left.getBlock(0), createLongsBlock(100, 101, 102, 102, 103));
            assertBlockEquals(BIGINT, left.getBlock(1), createLongsBlock(13L, null, 11L, 10L, null));
            assertThat(builds).hasValue(1);
        }
        finally {
            bridge.destroy();
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void testResumeDuplicatesAndDeclineEntirePage()
    {
        int rows = MAX_BATCH_SIZE + 1;
        var build = new PagesIndex.TestingFactory(false).newPagesIndex(BUILD, rows);
        build.addPage(new Page(createLongSequenceBlock(0, rows), RunLengthEncodedBlock.create(createLongsBlock(7), rows)));
        var fallbackBuilds = new AtomicInteger();
        var fallback = new RapidsDeferredLookupSource(rows, 999, () -> {
            fallbackBuilds.incrementAndGet();
            return build.createLookupSourceSupplier(TEST_SESSION, KEYS, Optional.empty(), OptionalInt.empty(), List.of(), Optional.of(OUTPUTS), defaultHashArraySizeSupplier());
        });
        var probes = new AtomicInteger();
        RapidsHashJoinProvider provider = (_, _, _) -> Optional.of(new Index()
        {
            @Override
            public Optional<Matches> probe(Page keys, boolean left)
            {
                probes.incrementAndGet();
                if (BIGINT.getLong(keys.getBlock(0), 0) == 7) {
                    return Optional.of(new Matches(new int[rows], IntStream.range(0, rows).map(i -> rows - 1 - i).toArray()));
                }
                return Optional.empty();
            }

            @Override
            public void close() {}
        });
        var bridge = new PartitionedLookupSourceFactory(BUILD, OUTPUT, List.of(BIGINT), 1, false, HASH);
        try {
            assertThat(bridge.registerHashJoin(0, build, KEYS, OUTPUTS, provider)).isTrue();
            bridge.lendPartitionLookupSource(0, fallback);
            Page hit = new Page(createLongsBlock(7), createLongsBlock(88));
            Page miss = new Page(createLongsBlock(8), createLongsBlock(99));
            List<Page> result = join(bridge, PROBE_OUTER, hit, miss, miss);
            assertThat(result).extracting(Page::getPositionCount).containsExactly(MAX_BATCH_SIZE, 1, 1, 1);
            assertThat(BIGINT.getLong(result.getFirst().getBlock(1), 0)).isEqualTo(rows - 1);
            assertBlockEquals(BIGINT, result.get(1).getBlock(1), createLongsBlock(0));
            assertBlockEquals(BIGINT, result.getLast().getBlock(0), createLongsBlock(99));
            assertThat(result.getLast().getBlock(1).isNull(0)).isTrue();
            assertThat(join(bridge, INNER, miss)).isEmpty();
            assertThat(fallbackBuilds).hasValue(1);
            assertThat(probes).hasValue(4);
        }
        finally {
            bridge.destroy();
            fallback.releaseJoinIndex();
        }
    }

    @Test
    void testDensePageKeepsProbeColumns()
    {
        var build = new PagesIndex.TestingFactory(false).newPagesIndex(BUILD, 2);
        build.addPage(new Page(createLongsBlock(10, 20), createLongsBlock(5, 6)));
        var fallback = new RapidsDeferredLookupSource(2, 999, () -> {
            throw new AssertionError("Unexpected CPU lookup");
        });
        var payload = new Page(createLongsBlock(20, 10));
        RapidsHashJoinProvider provider = (_, _, _) -> Optional.of(new Index()
        {
            @Override
            public Optional<Matches> probe(Page keys, boolean left)
            {
                return Optional.of(new Matches(new int[] {0, 1}, new int[] {1, 0}, Optional.of(payload)));
            }

            @Override
            public void close() {}
        });
        var bridge = new PartitionedLookupSourceFactory(BUILD, OUTPUT, List.of(BIGINT), 1, false, HASH);
        try {
            assertThat(bridge.registerHashJoin(0, build, KEYS, OUTPUTS, provider)).isTrue();
            bridge.lendPartitionLookupSource(0, fallback);
            Page input = new Page(createLongsBlock(6, 5), createLongsBlock(41, 42));
            var pages = join(bridge, INNER, input, input);
            assertThat(pages).hasSize(2);
            for (Page page : pages) {
                assertThat(page.getBlock(0)).isSameAs(input.getBlock(1));
                assertThat(page.getBlock(1)).isSameAs(payload.getBlock(0));
            }
        }
        finally {
            bridge.destroy();
            fallback.releaseJoinIndex();
        }
    }

    @Test
    void testRejectOuterAndResidual()
    {
        var build = new PagesIndex.TestingFactory(false).newPagesIndex(BUILD, 1);
        build.addPage(new Page(createLongsBlock(11), createLongsBlock(7)));
        RapidsHashJoinProvider provider = (_, _, _) -> {
            throw new AssertionError("Unsupported join reached the device");
        };
        var outer = new PartitionedLookupSourceFactory(BUILD, OUTPUT, List.of(BIGINT), 1, true, HASH);
        assertThat(outer.registerHashJoin(0, build, KEYS, OUTPUTS, provider)).isFalse();
        outer.destroy();

        try (var hash = new RapidsHashJoin(List.of(BIGINT), KEYS, OUTPUTS, 1, provider)) {
            assertThat(hash.register(0, build, KEYS, OUTPUTS)).isTrue();
            var filtered = new JoinProbeFactory(List.of(0), List.of(0), true, createPagePrefixHashGenerator(List.of(BIGINT), HASH));
            assertThat(filtered.createHashProbe(new Page(createLongsBlock(7)), hash, false)).isEmpty();
        }
    }

    private static List<Page> join(PartitionedLookupSourceFactory bridge, JoinType type, Page... pages)
    {
        try (var executor = newScheduledThreadPool(2)) {
            var context = TestingTaskContext.builder(executor, executor, TEST_SESSION).build()
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext()
                    .addOperatorContext(0, new PlanNodeId("join"), "Join");
            var statistics = new JoinStatisticsCounter(type);
            try (var joiner = new PageJoiner(context, OUTPUT, type, false, PROBES, bridge, bridge.createLookupSource(), statistics)) {
                List<Page> output = ImmutableList.copyOf(WorkProcessor.of(pages).transform(joiner).iterator());
                assertThat(statistics.get().getTotalProbes()).isEqualTo(pages.length);
                assertThat(context.aggregateUserMemoryContext().getBytes()).isZero();
                return output;
            }
        }
    }
}
