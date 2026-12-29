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
package io.trino.operator.join;

import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.RapidsBackend.MultiKeyJoinIndex;
import io.trino.operator.SimplePagesHashStrategy;
import io.trino.operator.join.nonspilling.JoinProbe;
import io.trino.operator.join.nonspilling.JoinProbe.JoinProbeFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.TypeOperators;
import io.trino.type.BlockTypeOperators;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.block.DictionaryBlock.create;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRapidsMultiKeyJoin
{
    private static final TypeOperators TYPES = new TypeOperators();
    private static final InterpretedHashGenerator HASH = createPagePrefixHashGenerator(List.of(INTEGER, BIGINT), new NullSafeHashCompiler(TYPES));
    private static final JoinProbeFactory PROBES = new JoinProbeFactory(List.of(), List.of(1, 0), true, HASH);
    private static final int[] EXPECTED_HEADS = {3, 1, -1, -1, -1, 4};

    @Test
    void testResidentIndexAndDuplicateChain()
    {
        var builds = new AtomicInteger();
        var probes = new AtomicInteger();
        var closes = new AtomicInteger();
        Fixture fixture = build(columns -> {
            builds.incrementAndGet();
            assertThat(columns.length).isEqualTo(2);
            assertThat(columns[0]).containsExactlyInAnyOrder(-2, -2, 1);
            assertThat(columns[1]).containsExactlyInAnyOrder(Long.MIN_VALUE, Long.MAX_VALUE, Long.MAX_VALUE);
            return Optional.of(new MultiKeyJoinIndex()
            {
                @Override
                public int[] probe(long[][] values)
                {
                    probes.incrementAndGet();
                    assertThat(values[0]).hasSize(2048);
                    int[] matches = new int[values[0].length];
                    for (int row = 0; row < matches.length; row++) {
                        matches[row] = -1;
                        for (int key = 0; key < columns[0].length; key++) {
                            if (values[0][row] == columns[0][key] && values[1][row] == columns[1][key]) {
                                matches[row] = key;
                            }
                        }
                    }
                    return matches;
                }

                @Override
                public void close()
                {
                    closes.incrementAndGet();
                }
            });
        });
        assertProbeResults(fixture, 1);
        assertThat(builds).hasValue(0);
        assertProbeResults(fixture, 512);
        assertProbeResults(fixture, 512);
        assertThat(builds).hasValue(1);
        assertThat(probes).hasValue(2);
        fixture.hash().releaseJoinIndex();
        fixture.hash().releaseJoinIndex();
        assertThat(closes).hasValue(1);
        assertThatThrownBy(() -> assertProbeResults(fixture, 512))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Join index already released");
    }

    @Test
    void testProviderDeclineFallsBackOnce()
    {
        var attempts = new AtomicInteger();
        Fixture fixture = build(_ -> {
            attempts.incrementAndGet();
            return Optional.empty();
        });
        assertProbeResults(fixture, 512);
        assertProbeResults(fixture, 512);
        assertThat(attempts).hasValue(1);
        fixture.hash().releaseJoinIndex();
    }

    @Test
    void testDeviceFailureIsNotRetriedOnCpu()
    {
        Fixture fixture = build(_ -> Optional.of(_ -> {
            throw new IllegalStateException("device failure");
        }));
        assertThatThrownBy(() -> assertProbeResults(fixture, 512))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("device failure");
        fixture.hash().releaseJoinIndex();
    }

    private record Fixture(PagesHash hash, JoinHash lookup) {}

    private static Fixture build(RapidsMultiKeyJoin.IndexBuilder builder)
    {
        // The build order is payload, BIGINT, INTEGER. Two pages share a duplicate key.
        List<ObjectArrayList<Block>> channels = List.of(
                ObjectArrayList.of(createIntsBlock(100, 101, 102), createIntsBlock(103, 104, 105)),
                ObjectArrayList.of(createLongsBlock(Long.MAX_VALUE, Long.MIN_VALUE, null), createLongsBlock(Long.MAX_VALUE, Long.MAX_VALUE, 0L)),
                ObjectArrayList.of(createIntsBlock(-2, -2, 1), createIntsBlock(-2, 1, null)));
        List<Integer> keys = List.of(2, 1);
        var strategy = new SimplePagesHashStrategy(List.of(INTEGER, BIGINT, INTEGER), List.of(0), channels, keys, Optional.empty(), new BlockTypeOperators(TYPES));
        var links = ArrayPositionLinks.builder(6);
        PagesHash hash = new DefaultPagesHash(
                LongArrayList.wrap(new long[6]),
                strategy,
                channels,
                IntArrayList.of(3, 3),
                keys,
                HASH,
                links,
                defaultHashArraySizeSupplier(),
                Optional.of(builder));
        return new Fixture(hash, new JoinHash(hash, Optional.of((build, _, _) -> build != 3), Optional.of(links.build().create(List.of())), 0));
    }

    private static void assertProbeResults(Fixture fixture, int repeats)
    {
        int[] ids = IntStream.range(0, EXPECTED_HEADS.length * repeats).map(i -> i % EXPECTED_HEADS.length).toArray();
        Page page = new Page(
                create(ids.length, createLongsBlock(Long.MAX_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, 0L, null, Long.MAX_VALUE), ids),
                create(ids.length, createIntsBlock(-2, -2, 1, null, 1, 1), ids));

        JoinHash lookup = fixture.lookup();
        JoinProbe probe = PROBES.createJoinProbe(page, lookup);
        long[] results = new long[ids.length];
        while (probe.advanceNextPosition()) {
            results[probe.getPosition()] = probe.getCurrentJoinPosition();
        }
        assertThat(results).containsExactly(IntStream.of(ids).mapToLong(i -> EXPECTED_HEADS[i]).toArray());
        assertThat(lookup.isJoinPositionEligible(results[0], 0, page)).isFalse();
        long next = lookup.getNextJoinPosition(results[0], 0, page);
        assertThat(next).isZero();
        assertThat(lookup.isJoinPositionEligible(next, 0, page)).isTrue();
        assertThat(lookup.getNextJoinPosition(next, 0, page)).isEqualTo(-1);
        var output = new PageBuilder(List.of(INTEGER));
        output.declarePosition();
        lookup.appendTo(next, output, 0);
        assertThat(INTEGER.getLong(output.build().getBlock(0), 0)).isEqualTo(100);
    }
}
