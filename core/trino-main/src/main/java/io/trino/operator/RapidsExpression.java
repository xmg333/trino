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

import io.trino.operator.RapidsPipeline.Predicate;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.metadata.OperatorNameUtil.isOperatorName;
import static io.trino.metadata.OperatorNameUtil.unmangleOperator;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.IntegerType.INTEGER;

// Fixed-point expressions use signed 64-bit unscaled values throughout, including constants.
public sealed interface RapidsExpression
{
    Type type();

    record Input(Type type, int channel)
            implements RapidsExpression {}

    record Literal(Type type, @Nullable Long value)
            implements RapidsExpression {}

    record Scale(Type type, RapidsExpression input, long multiplier)
            implements RapidsExpression {}

    record Arithmetic(Type type, OperatorType operator, RapidsExpression left, RapidsExpression right)
            implements RapidsExpression {}

    record Conditional(List<List<Predicate>> predicates, RapidsExpression whenTrue, RapidsExpression whenFalse)
            implements RapidsExpression
    {
        public Conditional
        {
            predicates = predicates.stream().map(List::copyOf).toList();
        }

        @Override
        public Type type()
        {
            return whenTrue.type();
        }
    }

    // A partial sum of at most Integer.MAX_VALUE such values cannot overflow BIGINT.
    default boolean fitsInteger()
    {
        if (type().equals(INTEGER)) {
            return true;
        }
        return switch (this) {
            case Literal literal -> literal.value() == null || (literal.value() >= Integer.MIN_VALUE && literal.value() <= Integer.MAX_VALUE);
            case Scale scale -> scale.multiplier() == 1 && scale.input().fitsInteger();
            case Conditional condition -> condition.whenTrue().fitsInteger() && condition.whenFalse().fitsInteger();
            default -> false;
        };
    }

    static Optional<RapidsExpression> compile(Expression expression, Map<Symbol, Integer> layout)
    {
        return Optional.ofNullable(lower(expression, layout, 0, false));
    }

    @Nullable
    private static RapidsExpression lower(Expression expression, Map<Symbol, Integer> layout, int depth, boolean conditional)
    {
        Type type = expression.type();
        if (depth > 12 || !(type.equals(INTEGER) || type.equals(BIGINT) || (type instanceof DecimalType decimal && decimal.isShort()))) {
            return null;
        }
        if (expression instanceof Reference reference) {
            return new Input(type, layout.get(Symbol.from(reference)));
        }
        if (expression instanceof Constant constant) {
            return new Literal(type, (Long) constant.value());
        }
        if (expression instanceof Cast cast) {
            RapidsExpression input = lower(cast.expression(), layout, depth + 1, conditional);
            if (input == null || type.equals(input.type())) {
                return input;
            }
            if (type.equals(BIGINT) && scale(input.type()) == 0) {
                return new Scale(type, input, 1);
            }
            // Only lossless casts. In particular, INTEGER needs ten integral digits.
            if (type instanceof DecimalType target && target.getScale() >= scale(input.type()) &&
                    target.getPrecision() - target.getScale() >= integralDigits(input.type())) {
                return new Scale(type, input, longTenToNth(target.getScale() - scale(input.type())));
            }
            return null;
        }
        if (expression instanceof Case(var clauses, var defaultValue) && clauses.size() == 1) {
            var clause = clauses.getFirst();
            var predicates = RapidsPipeline.compilePredicates(Optional.of(clause.operand()), layout);
            if (predicates.isEmpty()) {
                return null;
            }
            RapidsExpression whenTrue = lower(clause.result(), layout, depth + 1, true);
            RapidsExpression whenFalse = lower(defaultValue, layout, depth + 1, true);
            return whenTrue == null || whenFalse == null ? null : new Conditional(predicates.orElseThrow(), whenTrue, whenFalse);
        }
        if (!(expression instanceof Call call) || call.arguments().size() != 2) {
            return null;
        }
        var name = call.function().name();
        if (!isBuiltinFunctionName(name) || !isOperatorName(name.functionName())) {
            return null;
        }
        OperatorType operator = unmangleOperator(name.functionName());
        if (operator != MULTIPLY && operator != ADD && operator != SUBTRACT) {
            return null;
        }
        RapidsExpression left = lower(call.arguments().getFirst(), layout, depth + 1, conditional);
        // A null left operand can short-circuit evaluation of the right operand.
        RapidsExpression right = lower(call.arguments().getLast(), layout, depth + 1, true);
        if (left == null || right == null) {
            return null;
        }
        if (type instanceof DecimalType decimal) {
            // The resolved short output has room for the full product, or the aligned sum
            // including its carry. Decline precision-capped results and rounding.
            int resultScale = operator == MULTIPLY ? scale(left.type()) + scale(right.type()) : Math.max(scale(left.type()), scale(right.type()));
            int digits = operator == MULTIPLY ? integralDigits(left.type()) + integralDigits(right.type()) : Math.max(integralDigits(left.type()), integralDigits(right.type())) + 1;
            if (decimal.getScale() != resultScale || decimal.getPrecision() < resultScale + digits) {
                return null;
            }
            if (operator != MULTIPLY) {
                left = align(left, decimal);
                right = align(right, decimal);
            }
        }
        // INTEGER arithmetic is checked after computing in INT64. Do not speculate
        // potentially throwing operations in unselected CASE branches.
        else if (!left.fitsInteger() || !right.fitsInteger() || (conditional && type.equals(INTEGER))) {
            return null;
        }
        return new Arithmetic(type, operator, left, right);
    }

    private static int scale(Type type)
    {
        return type instanceof DecimalType decimal ? decimal.getScale() : 0;
    }

    private static int integralDigits(Type type)
    {
        return type instanceof DecimalType decimal ? decimal.getPrecision() - decimal.getScale() : type.equals(INTEGER) ? 10 : 19;
    }

    private static RapidsExpression align(RapidsExpression expression, DecimalType target)
    {
        int delta = target.getScale() - scale(expression.type());
        return delta == 0 ? expression : new Scale(target, expression, longTenToNth(delta));
    }
}
