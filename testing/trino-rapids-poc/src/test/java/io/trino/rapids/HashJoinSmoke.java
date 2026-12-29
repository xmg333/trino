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

import ai.rapids.cudf.Rmm;
import io.trino.operator.join.RapidsHashJoinProvider.Matches;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;

public final class HashJoinSmoke
{
    private HashJoinSmoke() {}

    public static void main(String[] args)
            throws Exception
    {
        if (!new CudfBackend().available()) {
            throw new AssertionError("Requires CUDA");
        }

        long baseline = Rmm.getTotalBytesAllocated();
        List<Type> types = List.of(INTEGER, BIGINT, DATE, createDecimalType(18, 2));
        List<List<Block>> columns = List.of(
                List.of(block(INTEGER, 7L, 8L), block(INTEGER, 7L, null, 7L)),
                List.of(block(BIGINT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, 1L, null)),
                List.of(block(DATE, -1L, 0L, -1L, 1L, -1L)),
                List.of(block(types.getLast(), 123L, -5000L, 123L, null, 123L)));
        var keys = new Page(
                block(INTEGER, 7L, 7L, 8L, null, 7L, 7L),
                block(BIGINT, Long.MIN_VALUE, Long.MIN_VALUE, Long.MAX_VALUE, 1L, null, Long.MIN_VALUE),
                block(DATE, -1L, 1L, 0L, 1L, -1L, -1L),
                block(types.getLast(), 123L, 123L, -5000L, null, 123L, 123L));
        try (var index = CudfHashJoin.create(types, columns, 5).orElseThrow();
                var executor = Executors.newFixedThreadPool(4)) {
            var results = IntStream.range(0, 8)
                    .mapToObj(i -> executor.submit(() -> index.probe(keys, i % 2 == 0).orElseThrow()))
                    .toList();
            for (int i = 0; i < results.size(); i++) {
                Matches result = results.get(i).get();
                if (i % 2 == 0) {
                    check(result, new int[] {0, 0, 1, 2, 3, 4, 5, 5}, new int[] {2, 0, -1, 1, -1, -1, 2, 0});
                }
                else {
                    check(result, new int[] {0, 0, 2, 5, 5}, new int[] {2, 0, 1, 2, 0});
                }
            }
            check(index.probe(keys.getRegion(3, 2), false).orElseThrow(), new int[0], new int[0]);
        }

        Block repeated = RunLengthEncodedBlock.create(block(INTEGER, 7L), 2048);
        try (var index = CudfHashJoin.create(List.of(INTEGER), List.of(List.of(repeated)), 2048).orElseThrow()) {
            if (index.probe(new Page(repeated), false).isPresent()) {
                throw new AssertionError("Excessive fanout must decline the full probe page");
            }
            check(index.probe(new Page(block(INTEGER, 5L)), true).orElseThrow(), new int[] {0}, new int[] {-1});
        }

        if (Rmm.getTotalBytesAllocated() != baseline) {
            throw new AssertionError("Leaked hash join allocations");
        }
        if (CudfHashJoin.hashBuilds.sum() != 2 || CudfHashJoin.hashBuildRows.sum() != 2053 ||
                CudfHashJoin.hashProbes.sum() != 10 || CudfHashJoin.hashProbeRows.sum() != 51 ||
                CudfHashJoin.hashOutputRows.sum() != 53 || CudfHashJoin.hashReleases.sum() != 2 ||
                CudfHashJoin.distinctBuilds.sum() != 0 || CudfHashJoin.distinctProbeRows.sum() != 0) {
            throw new AssertionError("Unexpected hash join counters");
        }
        testDistinct();
        testDensePayload();
        System.out.println("PASS HashJoinSmoke");
    }

    private static void testDensePayload()
    {
        long baseline = Rmm.getTotalBytesAllocated();
        List<List<Block>> keys = List.of(List.of(block(INTEGER, 3L, 7L)));
        try (var index = CudfHashJoin.create(List.of(INTEGER), keys, 2).orElseThrow()) {
            index.attachPayload(List.of(BIGINT, INTEGER), List.of(List.of(block(BIGINT, 12L, 21L)), List.of(block(INTEGER, 8L, null))));
            Block matches = RunLengthEncodedBlock.create(block(INTEGER, 7L), 8192);
            Page result = index.probe(new Page(matches), false).orElseThrow().densePayload().orElseThrow();
            if (result.getPositionCount() != 8192 || BIGINT.getLong(result.getBlock(0), 8191) != 21 || !result.getBlock(1).isNull(0)) {
                throw new AssertionError("Invalid device payload projection");
            }
            Block misses = RunLengthEncodedBlock.create(block(INTEGER, 9L), 8192);
            if (index.probe(new Page(misses), true).orElseThrow().densePayload().isPresent()) {
                throw new AssertionError("Outer misses require null extension");
            }
        }
        if (Rmm.getTotalBytesAllocated() != baseline || CudfPipeline.payloadBuilds.sum() != CudfPipeline.payloadReleases.sum()) {
            throw new AssertionError("Unreleased device payload");
        }
    }

    private static void testDistinct()
    {
        long baseline = Rmm.getTotalBytesAllocated();
        long downloaded = CudfPipeline.downloaded.sum();
        // Neither individual key is distinct. Only the combined tuple is unique.
        List<List<Block>> columns = List.of(
                List.of(block(INTEGER, 7L, 8L), block(INTEGER, 7L, 8L)),
                List.of(block(BIGINT, Long.MIN_VALUE, 2L, 2L, Long.MIN_VALUE)));
        var keys = new Page(
                block(INTEGER, 8L, 7L, 7L, 7L, null, 8L, 9L, 8L),
                block(BIGINT, 2L, Long.MIN_VALUE, 2L, 2L, 2L, null, 2L, Long.MIN_VALUE));
        try (var index = CudfHashJoin.create(List.of(INTEGER, BIGINT), columns, 4).orElseThrow()) {
            check(index.probe(keys, true).orElseThrow(), new int[] {0, 1, 2, 3, 4, 5, 6, 7}, new int[] {1, 0, 2, 2, -1, -1, -1, 3});
            check(index.probe(keys, false).orElseThrow(), new int[] {0, 1, 2, 3, 7}, new int[] {1, 0, 2, 2, 3});
            check(index.probe(keys.getRegion(0, 4), false).orElseThrow(), new int[] {0, 1, 2, 3}, new int[] {1, 0, 2, 2});
            check(index.probe(keys.getRegion(4, 3), false).orElseThrow(), new int[0], new int[0]);
        }
        if (Rmm.getTotalBytesAllocated() != baseline) {
            throw new AssertionError("Leaked distinct hash join allocations");
        }
        if (CudfHashJoin.distinctBuilds.sum() != 1 || CudfHashJoin.distinctProbeRows.sum() != 23 ||
                CudfHashJoin.hashBuilds.sum() != 3 || CudfHashJoin.hashBuildRows.sum() != 2057 ||
                CudfHashJoin.hashProbes.sum() != 14 || CudfHashJoin.hashProbeRows.sum() != 74 ||
                CudfHashJoin.hashOutputRows.sum() != 70 || CudfHashJoin.hashReleases.sum() != 3) {
            throw new AssertionError("Unexpected distinct hash join counters");
        }
        if (CudfPipeline.downloaded.sum() - downloaded != 23L * Integer.BYTES) {
            throw new AssertionError("Expected a single build position per probe");
        }
    }

    private static Block block(Type type, Long... values)
    {
        var builder = type.createBlockBuilder(null, values.length);
        for (Long value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                type.writeLong(builder, value);
            }
        }
        return builder.build();
    }

    private static void check(Matches actual, int[] probes, int[] builds)
    {
        if (!Arrays.equals(actual.probePositions(), probes) || !Arrays.equals(actual.buildPositions(), builds)) {
            throw new AssertionError("Unexpected probe/build positions %s %s".formatted(Arrays.toString(actual.probePositions()), Arrays.toString(actual.buildPositions())));
        }
    }
}
