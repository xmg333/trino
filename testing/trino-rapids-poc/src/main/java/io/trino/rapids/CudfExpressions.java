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
import io.trino.operator.RapidsExpression;
import io.trino.operator.RapidsExpression.Arithmetic;
import io.trino.operator.RapidsExpression.Conditional;
import io.trino.operator.RapidsExpression.Input;
import io.trino.operator.RapidsExpression.Literal;
import io.trino.operator.RapidsExpression.Scale;
import io.trino.operator.RapidsPipeline;
import io.trino.operator.RapidsPipeline.Predicate;
import io.trino.spi.TrinoException;
import io.trino.spi.type.CharType;

import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.IntFunction;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;

final class CudfExpressions
{
    private final IntFunction<ColumnVector> input;
    private final Function<List<List<Predicate>>, ColumnVector> predicate;
    private final int rows;
    private final ColumnVector active;
    private boolean conditional;

    CudfExpressions(IntFunction<ColumnVector> input, Function<List<List<Predicate>>, ColumnVector> predicate, int rows, ColumnVector active)
    {
        this.input = input;
        this.predicate = predicate;
        this.rows = rows;
        this.active = active;
    }

    static boolean collect(RapidsPipeline plan, RapidsExpression expression, Set<Integer> channels)
    {
        return switch (expression) {
            case Input reference -> {
                channels.add(reference.channel());
                yield true;
            }
            case Literal _ -> true;
            case Scale scale -> collect(plan, scale.input(), channels);
            case Arithmetic arithmetic -> collect(plan, arithmetic.left(), channels) && collect(plan, arithmetic.right(), channels);
            case Conditional choice -> !choice.predicates().isEmpty() && collectPredicates(plan, choice.predicates(), channels) &&
                    collect(plan, choice.whenTrue(), channels) && collect(plan, choice.whenFalse(), channels);
        };
    }

    static boolean collectPredicates(RapidsPipeline plan, List<List<Predicate>> predicates, Set<Integer> channels)
    {
        for (var alternatives : predicates) {
            if (alternatives.isEmpty()) {
                return false;
            }
            for (var predicate : alternatives) {
                if (predicate.value() != null && plan.inputs().get(predicate.channel()) instanceof CharType &&
                        predicate.operator() != EQUAL && predicate.operator() != NOT_EQUAL) {
                    return false;
                }
                channels.add(predicate.channel());
            }
        }
        return true;
    }

    boolean hasConditional()
    {
        return conditional;
    }

    // Every result owns one reference, including aliases of existing input columns.
    ColumnVector evaluate(RapidsExpression expression)
    {
        return switch (expression) {
            case Input reference -> input.apply(reference.channel()).incRefCount();
            case Literal literal -> {
                try (Scalar value = Scalar.fromLong(literal.value())) {
                    yield ColumnVector.fromScalar(value, rows);
                }
            }
            case Scale scale -> {
                if (scale.multiplier() == 1) {
                    yield evaluate(scale.input());
                }
                try (ColumnVector value = evaluate(scale.input());
                        Scalar factor = Scalar.fromLong(scale.multiplier())) {
                    yield value.mul(factor, DType.INT64);
                }
            }
            case Arithmetic arithmetic -> {
                try (ColumnVector left = evaluate(arithmetic.left());
                        ColumnVector right = evaluate(arithmetic.right());
                        ColumnVector result = calculate(arithmetic, left, right)) {
                    if (arithmetic.type().equals(INTEGER)) {
                        checkIntegerRange(result);
                    }
                    yield result.incRefCount();
                }
            }
            case Conditional choice -> {
                conditional = true;
                try (ColumnVector mask = predicate.apply(choice.predicates());
                        Scalar reject = Scalar.fromBool(false);
                        ColumnVector select = mask.hasValidityVector() ? mask.replaceNulls(reject) : mask.incRefCount()) {
                    yield choose(select, choice.whenTrue(), choice.whenFalse());
                }
            }
        };
    }

    // Keep ELSE NULL and indicator values scalar, especially for wide conditional aggregates.
    private ColumnVector choose(ColumnVector select, RapidsExpression whenTrue, RapidsExpression whenFalse)
    {
        if (whenFalse instanceof Literal otherwise) {
            try (Scalar no = Scalar.fromLong(otherwise.value())) {
                if (whenTrue instanceof Literal literal) {
                    try (Scalar yes = Scalar.fromLong(literal.value())) {
                        return select.ifElse(yes, no);
                    }
                }
                try (ColumnVector yes = evaluate(whenTrue)) {
                    return select.ifElse(yes, no);
                }
            }
        }
        try (ColumnVector yes = evaluate(whenTrue);
                ColumnVector no = evaluate(whenFalse)) {
            return select.ifElse(yes, no);
        }
    }

    private static ColumnVector calculate(Arithmetic arithmetic, ColumnVector left, ColumnVector right)
    {
        return switch (arithmetic.operator()) {
            case ADD -> left.add(right, DType.INT64);
            case SUBTRACT -> left.sub(right, DType.INT64);
            case MULTIPLY -> left.mul(right, DType.INT64);
            default -> throw new IllegalArgumentException("Unexpected arithmetic operator " + arithmetic.operator());
        };
    }

    private void checkIntegerRange(ColumnVector result)
    {
        // Ignore masked-out rows: WHERE precedes the projection. Only a single
        // boolean is transferred to the host for a checked INTEGER operation.
        try (Scalar min = Scalar.fromLong(Integer.MIN_VALUE);
                Scalar max = Scalar.fromLong(Integer.MAX_VALUE);
                ColumnVector low = result.lessThan(min);
                ColumnVector high = result.greaterThan(max);
                ColumnVector overflow = low.or(high);
                ColumnVector selected = active == null ? overflow.incRefCount() : overflow.and(active);
                Scalar any = selected.any()) {
            if (any.isValid() && any.getBoolean()) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "integer overflow in GPU projection");
            }
        }
    }
}
