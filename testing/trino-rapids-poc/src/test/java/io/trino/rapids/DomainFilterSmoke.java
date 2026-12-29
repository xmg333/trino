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

import ai.rapids.cudf.ColumnVector;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.Table;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;

/// Run "plan" without CUDA, then "gpu" to compare device filtering with Trino's domain evaluator.
public final class DomainFilterSmoke
{
    private DomainFilterSmoke() {}

    public static void main(String[] args)
    {
        if (args.length != 1 || !List.of("plan", "gpu").contains(args[0])) {
            throw new IllegalArgumentException("Usage: DomainFilterSmoke plan|gpu");
        }
        boolean gpu = args[0].equals("gpu");
        for (Type type : List.of(INTEGER, BIGINT, DATE)) {
            long low = type.equals(BIGINT) ? Long.MIN_VALUE : Integer.MIN_VALUE;
            long high = type.equals(BIGINT) ? Long.MAX_VALUE : Integer.MAX_VALUE;
            Long[] values = {null, low, -2L, -1L, 0L, 1L, 2L, 3L, high, null};
            check(gpu, type, values, Domain.all(type), 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
            check(gpu, type, values, Domain.none(type));
            check(gpu, type, values, Domain.onlyNull(type), 0, 9);
            check(gpu, type, values, Domain.notNull(type), 1, 2, 3, 4, 5, 6, 7, 8);
            check(gpu, type, values, Domain.singleValue(type, low), 1);
            check(gpu, type, values, Domain.singleValue(type, -1L, true), 0, 3, 9);
            check(gpu, type, values, Domain.multipleValues(type, List.of(high, low, 2L), true), 0, 1, 6, 8, 9);
            check(gpu, type, values, Domain.multipleValues(type, LongStream.range(0, 8192).map(key -> key * 2).boxed().toList()), 4, 6);
            check(gpu, type, values, Domain.create(ValueSet.ofRanges(Range.range(type, -2L, false, 1L, true)), true), 0, 3, 4, 5, 9);
            check(gpu, type, values, Domain.create(ValueSet.ofRanges(Range.range(type, -2L, true, 1L, false)), false), 2, 3, 4);
            check(gpu, type, values, Domain.create(ValueSet.ofRanges(Range.lessThan(type, -1L)), false), 1, 2);
            check(gpu, type, values, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, 2L)), false), 6, 7, 8);
        }
        requireSkipped(INTEGER, Domain.singleValue(BIGINT, 1L));
        requireSkipped(VARCHAR, Domain.singleValue(VARCHAR, utf8Slice("value")));
        requireSkipped(INTEGER, Domain.create(ValueSet.ofRanges(Range.lessThan(INTEGER, 1L), Range.greaterThan(INTEGER, 5L)), false));
        testDynamicDomains(gpu);
        if (gpu) {
            testConjunction();
        }
        System.out.println("PASS DomainFilterSmoke " + args[0]);
    }

    private static void testDynamicDomains(boolean gpu)
    {
        List<Type> types = List.of(INTEGER, BIGINT);
        Domain original = Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 2L, true, 8L, true)), true);
        List<Domain> staticDomains = List.of(original, Domain.all(BIGINT));
        TupleDomain<Integer> dynamic = TupleDomain.withColumnDomains(Map.of(
                0, Domain.multipleValues(INTEGER, List.of(1L, 3L, 7L, 9L)),
                1, Domain.singleValue(BIGINT, 12L, true)));
        List<Domain> narrowed = CudfDomainFilter.narrow(types, staticDomains, dynamic);
        if (!narrowed.equals(List.of(Domain.multipleValues(INTEGER, List.of(3L, 7L)), Domain.singleValue(BIGINT, 12L, true)))) {
            throw new AssertionError("Dynamic domains must intersect the original constraints");
        }
        TupleDomain<Integer> unsafe = TupleDomain.withColumnDomains(Map.of(
                0, Domain.create(ValueSet.ofRanges(Range.lessThan(INTEGER, 4L), Range.greaterThan(INTEGER, 6L)), false),
                1, Domain.singleValue(INTEGER, 1L),
                9, Domain.singleValue(INTEGER, 1L)));
        if (!CudfDomainFilter.narrow(types, staticDomains, unsafe).equals(staticDomains)) {
            throw new AssertionError("Unsupported dynamic domains must preserve static filters");
        }
        if (gpu) {
            try (ColumnVector first = ColumnVector.fromBoxedInts(1, 3, 5, 7, 7, null);
                    ColumnVector second = ColumnVector.fromBoxedLongs(12L, 12L, 12L, null, 10L, 12L);
                    ColumnVector positions = ColumnVector.fromInts(0, 1, 2, 3, 4, 5);
                    Table input = new Table(first, second, positions)) {
                assertPositions(input, CudfDomainFilter.compile(types, staticDomains), 2, new int[] {1, 2, 3, 4, 5});
                assertPositions(input, CudfDomainFilter.compile(types, narrowed), 2, new int[] {1, 3});
            }
        }
    }

    private static void requireSkipped(Type type, Domain domain)
    {
        if (!CudfDomainFilter.compile(List.of(type), List.of(domain)).isEmpty()) {
            throw new AssertionError("Unsafe domain accepted for " + type);
        }
    }

    private static void check(boolean gpu, Type type, Long[] values, Domain domain, int... expected)
    {
        int[] reference = IntStream.range(0, values.length)
                .filter(position -> domain.includesNullableValue(values[position]))
                .toArray();
        if (!Arrays.equals(expected, reference)) {
            throw new AssertionError("Incorrect reference rows for " + domain);
        }
        CudfDomainFilter filter = CudfDomainFilter.compile(List.of(type, INTEGER), List.of(domain, Domain.all(INTEGER)));
        if (filter.isEmpty() != domain.isAll()) {
            throw new AssertionError("Incorrect filter plan for " + domain);
        }
        if (!gpu) {
            return;
        }
        try (ColumnVector column = column(type, values);
                ColumnVector positions = ColumnVector.fromInts(IntStream.range(0, values.length).toArray());
                Table input = new Table(column, positions)) {
            assertPositions(input, filter, 1, reference);
            // A reusable compiled filter must neither close nor mutate the source.
            assertPositions(input, filter, 1, reference);
        }
    }

    private static ColumnVector column(Type type, Long[] values)
    {
        if (type.equals(BIGINT)) {
            return ColumnVector.fromBoxedLongs(values);
        }
        Integer[] ints = Arrays.stream(values)
                .map(value -> value == null ? null : toIntExact(value))
                .toArray(Integer[]::new);
        return type.equals(DATE) ? ColumnVector.timestampDaysFromBoxedInts(ints) : ColumnVector.fromBoxedInts(ints);
    }

    private static void testConjunction()
    {
        try (ColumnVector first = ColumnVector.fromInts(1, 2, 1, 1, 3);
                ColumnVector second = ColumnVector.fromBoxedLongs(null, 8L, 7L, 8L, 8L);
                ColumnVector positions = ColumnVector.fromInts(0, 1, 2, 3, 4);
                Table input = new Table(first, second, positions)) {
            CudfDomainFilter filter = CudfDomainFilter.compile(
                    List.of(INTEGER, BIGINT, INTEGER),
                    List.of(Domain.singleValue(INTEGER, 1L), Domain.singleValue(BIGINT, 8L, true), Domain.all(INTEGER)));
            assertPositions(input, filter, 2, new int[] {0, 3});
            CudfDomainFilter wrongPhysicalType = CudfDomainFilter.compile(
                    List.of(DATE, BIGINT, INTEGER),
                    List.of(Domain.none(DATE), Domain.all(BIGINT), Domain.all(INTEGER)));
            if (wrongPhysicalType.filter(input) != input) {
                throw new AssertionError("Mismatched ORC type was filtered");
            }
        }
    }

    private static void assertPositions(Table input, CudfDomainFilter filter, int channel, int[] expected)
    {
        Table result = filter.filter(input);
        try (Table filtered = result == input ? null : result;
                HostColumnVector positions = result.getColumn(channel).copyToHost()) {
            int[] actual = IntStream.range(0, toIntExact(result.getRowCount())).map(positions::getInt).toArray();
            if (!Arrays.equals(actual, expected)) {
                throw new AssertionError("Expected rows %s, found %s".formatted(Arrays.toString(expected), Arrays.toString(actual)));
            }
        }
    }
}
