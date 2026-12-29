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

import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.RapidsExpression.Arithmetic;
import io.trino.operator.RapidsExpression.Conditional;
import io.trino.operator.RapidsExpression.Input;
import io.trino.operator.RapidsExpression.Scale;
import io.trino.operator.RapidsPipeline.Measure;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.operator.RapidsPipeline.Function.SUM;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static org.assertj.core.api.Assertions.assertThat;

class TestRapidsExpression
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final Reference QUANTITY = new Reference(INTEGER, "ss_quantity");
    private static final Reference PRICE = new Reference(createDecimalType(7, 2), "ss_sales_price");
    private static final Map<Symbol, Integer> LAYOUT = Map.of(Symbol.from(QUANTITY), 0, Symbol.from(PRICE), 1);
    private static final List<Type> TYPES = List.of(QUANTITY.type(), PRICE.type());

    @Test
    void testPartialSumOfSales()
    {
        var cast = new Cast(QUANTITY, createDecimalType(10, 0));
        var sales = arithmetic(MULTIPLY, cast, PRICE);
        var plan = RapidsPipeline.project(TYPES, Optional.empty(), List.of(sales, QUANTITY, sales), LAYOUT).orElseThrow();
        assertThat(plan.inputs()).isEqualTo(TYPES);
        assertThat(plan.projection()).containsExactly(2, 0, 2);
        assertThat(plan.expressions()).containsExactly(new Arithmetic(
                createDecimalType(17, 2),
                MULTIPLY,
                new Scale(cast.type(), new Input(INTEGER, 0), 1),
                new Input(PRICE.type(), 1)));
        assertThat(plan.outputTypes()).containsExactly(sales.type(), INTEGER, sales.type());

        Symbol key = Symbol.from(QUANTITY);
        Symbol value = new Symbol(sales.type(), "sales");
        var function = FUNCTIONS.resolveFunction("sum", fromTypes(sales.type()));
        var sum = new AggregationNode.Aggregation(function, List.of(value.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty());
        var node = new AggregationNode(
                new PlanNodeId("sum"),
                new ValuesNode(new PlanNodeId("source"), List.of(value, key)),
                Map.of(new Symbol(VARBINARY, "partial"), sum),
                singleGroupingSet(List.of(key)),
                List.of(),
                PARTIAL,
                Optional.empty());
        var aggregate = plan.aggregate(node, Map.of(value, 0, key, 1)).orElseThrow();
        assertThat(aggregate.grouping()).containsExactly(0);
        assertThat(aggregate.expressions()).isEqualTo(plan.expressions());
        assertThat(aggregate.measures()).containsExactly(new Measure(SUM, Optional.of(2), VARBINARY));
        assertThat(aggregate.outputTypes()).containsExactly(INTEGER, VARBINARY);
    }

    @Test
    void testScaleAlignmentAndConditionalSum()
    {
        var discount = new Constant(createDecimalType(3, 1), 9L);
        var net = arithmetic(SUBTRACT, PRICE, discount);
        var expression = new Case(List.of(new WhenClause(new IsNull(QUANTITY), net)), new Constant(net.type(), null));
        Conditional choice = (Conditional) RapidsExpression.compile(expression, LAYOUT).orElseThrow();
        assertThat(choice.predicates().getFirst().getFirst().channel()).isEqualTo(0);
        assertThat(((Scale) ((Arithmetic) choice.whenTrue()).right()).multiplier()).isEqualTo(10);
        assertThat(choice.whenFalse()).isEqualTo(new RapidsExpression.Literal(net.type(), null));
        var count = new Case(List.of(new WhenClause(new IsNull(QUANTITY), new Constant(INTEGER, 0L))), new Constant(INTEGER, 1L));
        assertThat(RapidsExpression.compile(new Cast(count, BIGINT), LAYOUT).orElseThrow().fitsInteger()).isTrue();
        assertThat(RapidsExpression.compile(new Constant(BIGINT, Long.MAX_VALUE), LAYOUT).orElseThrow().fitsInteger()).isFalse();
    }

    @Test
    void testUnsupportedExpressionsDeclineWholeProjection()
    {
        var checked = arithmetic(ADD, QUANTITY, new Constant(INTEGER, 1L));
        assertThat(RapidsExpression.compile(checked, LAYOUT)).isPresent();
        for (Expression expression : List.of(
                new Cast(PRICE, createDecimalType(6, 1)),
                new Cast(QUANTITY, createDecimalType(9, 0)),
                new Cast(PRICE, BIGINT),
                arithmetic(MULTIPLY, PRICE, new Cast(PRICE, createDecimalType(12, 2))),
                arithmetic(DIVIDE, QUANTITY, QUANTITY),
                arithmetic(ADD, new Constant(BIGINT, Long.MAX_VALUE), new Constant(BIGINT, 1L)),
                new Case(List.of(new WhenClause(new IsNull(PRICE), checked)), QUANTITY))) {
            assertThat(RapidsPipeline.project(TYPES, Optional.empty(), List.of(QUANTITY, expression), LAYOUT))
                    .as("%s", expression)
                    .isEmpty();
        }
    }

    private static Call arithmetic(OperatorType operator, Expression left, Expression right)
    {
        return new Call(FUNCTIONS.resolveOperator(operator, List.of(left.type(), right.type())), List.of(left, right));
    }
}
