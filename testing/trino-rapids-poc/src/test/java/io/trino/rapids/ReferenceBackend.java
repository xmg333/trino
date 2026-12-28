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

import io.trino.operator.RapidsBackend;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.ComparisonOperator;

import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.trino.spi.type.BigintType.BIGINT;

public final class ReferenceBackend
        implements RapidsBackend
{
    @Override
    public boolean available()
    {
        return true;
    }

    @Override
    public int[] select(Block keys, ComparisonOperator operator, long value)
    {
        int[] result = new int[keys.getPositionCount()];
        int count = 0;
        for (int row = 0; row < result.length; row++) {
            if (keys.isNull(row)) {
                continue;
            }
            long key = BIGINT.getLong(keys, row);
            boolean selected = switch (operator) {
                case EQUAL -> key == value;
                case NOT_EQUAL -> key != value;
                case LESS_THAN -> key < value;
                case LESS_THAN_OR_EQUAL -> key <= value;
                case GREATER_THAN -> key > value;
                case GREATER_THAN_OR_EQUAL -> key >= value;
                case IDENTICAL -> throw new AssertionError("Unexpected comparison");
            };
            if (selected) {
                result[count++] = row;
            }
        }
        return Arrays.copyOf(result, count);
    }

    @Override
    public Page aggregate(Block keys, Reduction reduction, Optional<Block> counted)
    {
        Map<Long, Long> counts = new HashMap<>();
        for (int row = 0; row < keys.getPositionCount(); row++) {
            Long key = keys.isNull(row) ? null : BIGINT.getLong(keys, row);
            if (reduction == Reduction.COUNT) {
                counts.merge(key, counted.isEmpty() || !counted.orElseThrow().isNull(row) ? 1L : 0L, Long::sum);
            }
            else {
                Block values = counted.orElseThrow();
                counts.putIfAbsent(key, null);
                if (!values.isNull(row)) {
                    counts.merge(key, BIGINT.getLong(values, row), switch (reduction) {
                        case MIN -> Long::min;
                        case MAX -> Long::max;
                        case SUM -> Math::addExact;
                        case COUNT -> throw new AssertionError();
                    });
                }
            }
        }
        BlockBuilder groups = BIGINT.createFixedSizeBlockBuilder(counts.size());
        BlockBuilder values = BIGINT.createFixedSizeBlockBuilder(counts.size());
        counts.forEach((key, count) -> {
            if (key == null) {
                groups.appendNull();
            }
            else {
                BIGINT.writeLong(groups, key);
            }
            if (count == null) {
                values.appendNull();
            }
            else {
                BIGINT.writeLong(values, count);
            }
        });
        return new Page(groups.build(), values.build());
    }

    @Override
    public int[] topN(Block keys, SortOrder order, int limit)
    {
        Comparator<Long> comparator = order.isAscending() ? Comparator.naturalOrder() : Comparator.reverseOrder();
        Comparator<Long> nullable = order.isNullsFirst() ? Comparator.nullsFirst(comparator) : Comparator.nullsLast(comparator);
        return IntStream.range(0, keys.getPositionCount()).boxed()
                .sorted(Comparator.comparing(row -> keys.isNull(row) ? null : BIGINT.getLong(keys, row), nullable))
                .limit(limit)
                .mapToInt(Integer::intValue)
                .toArray();
    }

    @Override
    public int[] probe(long[] build, long[] probes)
    {
        Map<Long, Integer> index = new HashMap<>();
        for (int row = 0; row < build.length; row++) {
            index.put(build[row], row);
        }
        return Arrays.stream(probes).mapToInt(key -> index.getOrDefault(key, -1)).toArray();
    }

    @Override
    public int[] partitionOrder(int[] partitions, int rows)
    {
        return IntStream.range(0, rows).boxed()
                .sorted(java.util.Comparator.comparingInt(row -> partitions[row]))
                .mapToInt(Integer::intValue)
                .toArray();
    }
}
