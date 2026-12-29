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

import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.RapidsBackend.JoinPayload;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.nonspilling.JoinProbe.JoinProbeFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRapidsJoinPayload
{
    private static final List<Type> OUTPUT = List.of(INTEGER, BIGINT);
    private static final List<Integer> OUTPUT_CHANNELS = List.of(2, 0);
    private static final NullSafeHashCompiler HASH = new NullSafeHashCompiler(new TypeOperators());
    private static final JoinProbeFactory PROBES = new JoinProbeFactory(
            List.of(0), List.of(0), false, createPagePrefixHashGenerator(List.of(BIGINT), HASH));

    @Test
    void testPartitionedOutputMatchesScalarAppend()
    {
        PagesIndex first = build(10);
        PagesIndex second = build(30);
        var reference = new Reference();
        try (var payload = new RapidsJoinPayload(OUTPUT, 2, reference);
                LookupSource lookup = PartitionedLookupSource.createPartitionedLookupSourceSupplier(
                        List.of(lookup(first), lookup(second)), List.of(BIGINT), false, HASH).getLookupSource()) {
            // Build completion order can differ from partition numbering.
            payload.register(1, second, OUTPUT_CHANNELS);
            assertThat(payload.ready()).isFalse();
            payload.register(0, first, OUTPUT_CHANNELS);
            assertThat(payload.ready()).isTrue();

            var actual = new LookupJoinPageBuilder(OUTPUT);
            actual.enablePayload(payload, lookup);
            compareOutput(lookup, actual, 5);
            assertThat(reference.builds).hasValue(0);
            compareOutput(lookup, actual, 8192);
            compareOutput(lookup, actual, 4096);
            assertThat(reference.builds).hasValue(1);
            assertThat(reference.gathers).hasValue(2);
        }
        assertThat(reference.closes).hasValue(1);
    }

    @Test
    void testDeclinedPayloadReplaysMatchesOnce()
    {
        PagesIndex first = build(10);
        PagesIndex second = build(30);
        var calls = new AtomicInteger();
        try (var payload = new RapidsJoinPayload(OUTPUT, 2, (_, _, _) -> {
            calls.incrementAndGet();
            return Optional.empty();
        });
                LookupSource lookup = PartitionedLookupSource.createPartitionedLookupSourceSupplier(
                        List.of(lookup(first), lookup(second)), List.of(BIGINT), false, HASH).getLookupSource()) {
            payload.register(0, first, OUTPUT_CHANNELS);
            payload.register(1, second, OUTPUT_CHANNELS);
            var actual = new LookupJoinPageBuilder(OUTPUT);
            actual.enablePayload(payload, lookup);
            compareOutput(lookup, actual, 4096);
            compareOutput(lookup, actual, 4096);
            assertThat(calls).hasValue(1);
        }
    }

    @Test
    void testSinglePartitionSharedByDrivers()
            throws Exception
    {
        var reference = new Reference();
        var payload = new RapidsJoinPayload(OUTPUT, 1, reference);
        long[] positions = new long[4096];
        Arrays.fill(positions, -1);
        payload.register(0, build(10), OUTPUT_CHANNELS);
        assertThat(payload.gather(positions, positions.length)).isEmpty();
        assertThat(reference.builds).hasValue(0);
        positions[0] = 2;
        try (payload; var executor = Executors.newFixedThreadPool(4)) {
            var futures = IntStream.range(0, 8)
                    .mapToObj(_ -> executor.submit(() -> payload.gather(positions, positions.length).orElseThrow()))
                    .toList();
            for (var future : futures) {
                Page result = future.get();
                assertThat(BIGINT.getLong(result.getBlock(1), 0)).isEqualTo(12);
                assertThat(result.getBlock(1).isNull(1)).isTrue();
            }
        }
        payload.close();
        assertThat(reference.builds).hasValue(1);
        assertThat(reference.gathers).hasValue(8);
        assertThat(reference.closes).hasValue(1);
        assertThat(payload.gather(positions, positions.length)).isEmpty();
    }

    @Test
    void testUnsupportedAndOversizedBuild()
    {
        assertThat(RapidsJoinPayload.supports(List.of())).isFalse();
        assertThat(RapidsJoinPayload.supports(List.of(VARCHAR))).isFalse();
        assertThat(RapidsJoinPayload.supports(List.of(createDecimalType(19, 2)))).isFalse();
        assertThat(RapidsJoinPayload.supports(List.of(DATE, INTEGER, BIGINT, createDecimalType(18, 2)))).isTrue();
        var index = new PagesIndex.TestingFactory(false).newPagesIndex(List.of(BIGINT), 0);
        try (var payload = new RapidsJoinPayload(List.of(BIGINT), 1, new Reference())) {
            payload.register(0, index, List.of(0));
            assertThat(payload.ready()).isFalse();
        }
        index.addPage(new Page(createLongSequenceBlock(0, 1024)));
        try (var payload = new RapidsJoinPayload(Collections.nCopies(8192, BIGINT), 1, new Reference())) {
            payload.register(0, index, Collections.nCopies(8192, 0));
            assertThat(payload.ready()).isFalse();
        }
    }

    @Test
    void testFailureDoesNotReplay()
    {
        try (var payload = new RapidsJoinPayload(OUTPUT, 1, (_, _, _) -> {
            throw new IllegalStateException("device failure");
        })) {
            payload.register(0, build(10), OUTPUT_CHANNELS);
            assertThatThrownBy(() -> payload.gather(new long[4096], 4096))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("device failure");
        }
    }

    @Test
    void testRleProbe()
    {
        var index = build(10);
        var reference = new Reference();
        try (var payload = new RapidsJoinPayload(OUTPUT, 1, reference);
                LookupSource lookup = lookup(index).get()) {
            payload.register(0, index, OUTPUT_CHANNELS);
            var actual = new LookupJoinPageBuilder(OUTPUT);
            actual.enablePayload(payload, lookup);
            JoinProbe probe = PROBES.createJoinProbe(new Page(RunLengthEncodedBlock.create(createLongsBlock(1), 5000)), lookup);
            assertThat(probe.advanceNextPosition()).isTrue();
            actual.appendRow(probe, lookup, 2);
            actual.repeatBuildRow();
            Page page = actual.build(probe);
            assertThat(page.getPositionCount()).isEqualTo(5000);
            assertThat(BIGINT.getLong(page.getBlock(2), 4999)).isEqualTo(12);
            assertThat(reference.builds).hasValue(0);
        }
    }

    private static PagesIndex build(int start)
    {
        var index = new PagesIndex.TestingFactory(false).newPagesIndex(List.of(BIGINT, BIGINT, INTEGER), 3);
        index.addPage(new Page(createLongsBlock((long) start, null), createLongsBlock(1, 1), createIntsBlock(start, start + 1)));
        index.addPage(new Page(createLongsBlock(start + 2), createLongsBlock(2), createIntsBlock((Integer) null)));
        return index;
    }

    private static Supplier<LookupSource> lookup(PagesIndex index)
    {
        return index.createLookupSourceSupplier(
                TEST_SESSION,
                List.of(1),
                Optional.empty(),
                OptionalInt.empty(),
                List.of(),
                Optional.of(OUTPUT_CHANNELS),
                defaultHashArraySizeSupplier());
    }

    private static void compareOutput(LookupSource lookup, LookupJoinPageBuilder actual, int rows)
    {
        JoinProbe probe = PROBES.createJoinProbe(new Page(createLongSequenceBlock(0, rows)), lookup);
        var expected = new LookupJoinPageBuilder(OUTPUT);
        for (int row = 0; row < rows; row++) {
            // Repeat probe positions, including a pair of different build matches for the same key.
            if (row % 3 != 1) {
                assertThat(probe.advanceNextPosition()).isTrue();
            }
            if (row % 5 == 4) {
                actual.appendNullForBuild(probe);
                expected.appendNullForBuild(probe);
            }
            else {
                long position = ((long) (row % 3) << PartitionedLookupSource.rowShift(2)) | (row / 3 % 2);
                actual.appendRow(probe, lookup, position);
                expected.appendRow(probe, lookup, position);
            }
        }
        assertThat(actual.isFull()).isEqualTo(expected.isFull());
        Page result = actual.build(probe);
        Page cpu = expected.build(probe);
        assertBlockEquals(BIGINT, result.getBlock(0), cpu.getBlock(0));
        assertBlockEquals(INTEGER, result.getBlock(1), cpu.getBlock(1));
        assertBlockEquals(BIGINT, result.getBlock(2), cpu.getBlock(2));
        actual.reset();
    }

    private static final class Reference
            implements RapidsJoinPayload.Builder
    {
        private final AtomicInteger builds = new AtomicInteger();
        private final AtomicInteger gathers = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();

        @Override
        public Optional<JoinPayload> build(List<Type> types, List<List<Block>> columns, int rows)
        {
            builds.incrementAndGet();
            var table = new PageBuilder(types);
            for (int channel = 0; channel < columns.size(); channel++) {
                var builder = table.getBlockBuilder(channel);
                for (Block block : columns.get(channel)) {
                    builder.appendBlockRange(block, 0, block.getPositionCount());
                }
                builder.appendNull();
            }
            table.declarePositions(rows + 1);
            Page values = table.build();
            return Optional.of(new JoinPayload()
            {
                @Override
                public Page gather(int[] positions)
                {
                    gathers.incrementAndGet();
                    return values.copyPositions(positions, 0, positions.length);
                }

                @Override
                public void close()
                {
                    closes.incrementAndGet();
                }
            });
        }
    }
}
