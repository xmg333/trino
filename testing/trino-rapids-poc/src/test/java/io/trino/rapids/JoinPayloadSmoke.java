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
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;

/// Run inside the GPU worker with the same cuDF libraries and native access as Sf100Bench.
public final class JoinPayloadSmoke
{
    private JoinPayloadSmoke() {}

    public static void main(String[] args)
    {
        var backend = new CudfBackend();
        if (!backend.available()) {
            throw new IllegalStateException("GPU required");
        }
        long baseline = Rmm.getTotalBytesAllocated();
        List<Type> types = List.of(INTEGER, BIGINT, DATE, createDecimalType(18, 2));
        List<List<Long>> values = List.of(
                List.of((long) Integer.MIN_VALUE, 0L, 10L, (long) Integer.MAX_VALUE),
                List.of(Long.MAX_VALUE, 0L, -3L, Long.MIN_VALUE),
                List.of(-1500L, 0L, 0L, 1000L),
                List.of(-999_999_999_999_999_999L, 0L, 1L, 999_999_999_999_999_999L));
        List<List<Block>> columns = new ArrayList<>();
        for (int column = 0; column < types.size(); column++) {
            Type type = types.get(column);
            var builder = type.createBlockBuilder(null, 4);
            for (int row = 0; row < 4; row++) {
                if (row == column) {
                    builder.appendNull();
                }
                else {
                    type.writeLong(builder, values.get(column).get(row));
                }
            }
            Block block = builder.build();
            columns.add(List.of(block.getRegion(0, 2), block.getRegion(2, 2)));
        }

        try (var payload = backend.buildJoinPayload(types, columns, 4).orElseThrow()) {
            for (int size : List.of(1, 63, 65, 8192)) {
                int[] positions = IntStream.range(0, size).map(i -> 4 - (i % 5)).toArray();
                var result = payload.gather(positions);
                for (int column = 0; column < types.size(); column++) {
                    Block block = result.getBlock(column);
                    for (int row = 0; row < size; row++) {
                        int source = positions[row];
                        boolean missing = source == 4 || source == column;
                        if (block.isNull(row) != missing || (!missing && types.get(column).getLong(block, row) != values.get(column).get(source))) {
                            throw new AssertionError("Mismatch for column %s row %s".formatted(column, row));
                        }
                    }
                }
            }
        }
        if (Rmm.getTotalBytesAllocated() != baseline) {
            throw new AssertionError("Join payload did not return to the initial RMM allocation");
        }
        System.out.println("PASS JoinPayloadSmoke");
    }
}
