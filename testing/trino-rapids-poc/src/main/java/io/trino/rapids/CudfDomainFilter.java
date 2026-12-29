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
import ai.rapids.cudf.DType;
import ai.rapids.cudf.Scalar;
import ai.rapids.cudf.Table;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.toIntExact;

// Hive still enforces the full predicate. Only push down domains with an exact physical representation.
final class CudfDomainFilter
{
    private final List<ColumnFilter> filters;

    private CudfDomainFilter(List<ColumnFilter> filters)
    {
        this.filters = List.copyOf(filters);
    }

    static List<Domain> narrow(List<Type> types, List<Domain> original, TupleDomain<Integer> dynamic)
    {
        if (dynamic.isAll()) {
            return original;
        }
        List<Domain> domains = new ArrayList<>(original);
        dynamic.getDomains().orElseThrow().forEach((channel, candidate) -> {
            if (channel < 0 || channel >= types.size()) {
                return;
            }
            Type type = types.get(channel);
            Domain base = original.get(channel);
            if ((!type.equals(INTEGER) && !type.equals(BIGINT) && !type.equals(DATE)) ||
                    !type.equals(base.getType()) || !type.equals(candidate.getType())) {
                return;
            }
            Domain intersection = base.intersect(candidate);
            ValueSet values = intersection.getValues();
            // An unsupported dynamic domain must not disable a usable static filter.
            if (values.isNone() || values.isAll() || values.isDiscreteSet() || values.getRanges().getRangeCount() == 1) {
                domains.set(channel, intersection);
            }
        });
        return List.copyOf(domains);
    }

    public static CudfDomainFilter compile(List<Type> types, List<Domain> domains)
    {
        if (types.size() != domains.size()) {
            throw new IllegalArgumentException("Expected one domain per ORC column");
        }

        List<ColumnFilter> filters = new ArrayList<>();
        for (int channel = 0; channel < types.size(); channel++) {
            Type type = types.get(channel);
            Domain domain = domains.get(channel);
            if (!type.equals(domain.getType()) || domain.isAll()) {
                continue;
            }
            DType physical;
            if (type.equals(INTEGER)) {
                physical = DType.INT32;
            }
            else if (type.equals(BIGINT)) {
                physical = DType.INT64;
            }
            else if (type.equals(DATE)) {
                physical = DType.TIMESTAMP_DAYS;
            }
            else {
                continue;
            }

            ValueSet values = domain.getValues();
            Mask mask;
            if (domain.isNone()) {
                mask = column -> {
                    try (Scalar reject = Scalar.fromBool(false)) {
                        return ColumnVector.fromScalar(reject, toIntExact(column.getRowCount()));
                    }
                };
            }
            else if (domain.isOnlyNull()) {
                mask = ColumnVector::isNull;
            }
            else if (values.isAll()) {
                mask = ColumnVector::isNotNull;
            }
            else if (values.isSingleValue()) {
                long value = (long) values.getSingleValue();
                mask = withNulls(domain, column -> {
                    try (Scalar scalar = scalar(physical, value)) {
                        return column.equalTo(scalar);
                    }
                });
            }
            else if (values.isDiscreteSet()) {
                mask = withNulls(domain, discrete(physical, values.getDiscreteSet()));
            }
            else if (values.getRanges().getRangeCount() == 1) {
                Range range = values.getRanges().getSpan();
                mask = withNulls(domain, column -> rangeMask(column, range));
            }
            else {
                // A span would also admit the gaps between disjoint ranges.
                continue;
            }
            filters.add(new ColumnFilter(channel, physical, mask));
        }
        return new CudfDomainFilter(filters);
    }

    boolean isEmpty()
    {
        return filters.isEmpty();
    }

    // The caller retains the input and owns a distinct result when a mask was applied.
    public Table filter(Table input)
    {
        if (isEmpty() || input.getRowCount() == 0) {
            return input;
        }
        ColumnVector mask = null;
        try {
            for (ColumnFilter filter : filters) {
                ColumnVector column = input.getColumn(filter.channel());
                if (!column.getType().equals(filter.type())) {
                    continue;
                }
                try (ColumnVector next = filter.mask().apply(column);
                        ColumnVector previous = mask) {
                    mask = null;
                    mask = previous == null ? next.incRefCount() : previous.and(next);
                }
            }
            return mask == null ? input : input.filter(mask);
        }
        finally {
            if (mask != null) {
                mask.close();
            }
        }
    }

    private static Mask withNulls(Domain domain, Mask predicate)
    {
        boolean nullAllowed = domain.isNullAllowed();
        return column -> {
            if (!column.hasValidityVector()) {
                return predicate.apply(column);
            }
            // Membership and comparisons need the same explicit result for null input rows.
            try (ColumnVector valid = column.isNotNull();
                    ColumnVector matches = predicate.apply(column);
                    Scalar onNull = Scalar.fromBool(nullAllowed)) {
                return valid.ifElse(matches, onNull);
            }
        };
    }

    private static Mask discrete(DType type, List<Object> values)
    {
        // Compile the host lookup set once per split. No device buffers outlive a batch.
        if (type.equals(DType.INT64)) {
            long[] keys = values.stream().mapToLong(value -> (long) value).toArray();
            return column -> {
                try (ColumnVector set = ColumnVector.fromLongs(keys)) {
                    return column.contains(set);
                }
            };
        }

        int[] keys = values.stream().mapToInt(value -> toIntExact((long) value)).toArray();
        return column -> {
            try (ColumnVector set = type.equals(DType.INT32) ? ColumnVector.fromInts(keys) : ColumnVector.daysFromInts(keys)) {
                return column.contains(set);
            }
        };
    }

    private static ColumnVector rangeMask(ColumnVector column, Range range)
    {
        try (ColumnVector lower = range.isLowUnbounded() ? null : bound(column, range, true);
                ColumnVector upper = range.isHighUnbounded() ? null : bound(column, range, false)) {
            if (lower == null) {
                return upper.incRefCount();
            }
            if (upper == null) {
                return lower.incRefCount();
            }
            return lower.and(upper);
        }
    }

    private static ColumnVector bound(ColumnVector column, Range range, boolean lower)
    {
        long value = (long) (lower ? range.getLowBoundedValue() : range.getHighBoundedValue());
        try (Scalar scalar = scalar(column.getType(), value)) {
            if (lower) {
                return range.isLowInclusive() ? column.greaterOrEqualTo(scalar) : column.greaterThan(scalar);
            }
            return range.isHighInclusive() ? column.lessOrEqualTo(scalar) : column.lessThan(scalar);
        }
    }

    private static Scalar scalar(DType type, long value)
    {
        if (type.equals(DType.INT64)) {
            return Scalar.fromLong(value);
        }
        return type.equals(DType.INT32) ? Scalar.fromInt(toIntExact(value)) : Scalar.timestampDaysFromInt(toIntExact(value));
    }

    private record ColumnFilter(int channel, DType type, Mask mask) {}

    @FunctionalInterface
    private interface Mask
    {
        ColumnVector apply(ColumnVector column);
    }
}
