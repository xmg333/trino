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
import ai.rapids.cudf.Table;
import io.trino.operator.RapidsExpression;
import io.trino.operator.RapidsExpression.Arithmetic;
import io.trino.operator.RapidsExpression.Conditional;
import io.trino.operator.RapidsExpression.Input;
import io.trino.operator.RapidsExpression.Literal;
import io.trino.operator.RapidsExpression.Scale;
import io.trino.operator.RapidsPipeline;
import io.trino.operator.RapidsPipeline.Measure;
import io.trino.operator.RapidsPipeline.Predicate;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateSerializer;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

import static io.trino.operator.RapidsPipeline.Function.COUNT;
import static io.trino.operator.RapidsPipeline.Function.SUM;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;

public final class ExpressionSmoke
{
    private static final Type PRICE = createDecimalType(7, 2);
    private static final Type SALES = createDecimalType(17, 2);
    private static final List<Type> INPUTS = List.of(INTEGER, PRICE);
    private static final List<List<Predicate>> POSITIVE = List.of(List.of(new Predicate(0, GREATER_THAN, 0L)));
    private static final Arithmetic PRODUCT = new Arithmetic(SALES, MULTIPLY, new Scale(createDecimalType(10, 0), new Input(INTEGER, 0), 1), new Input(PRICE, 1));
    private static final List<RapidsExpression> EXPRESSIONS = List.of(
            PRODUCT,
            new Conditional(POSITIVE, PRODUCT, new Literal(SALES, null)),
            new Conditional(POSITIVE, new Literal(BIGINT, 1L), new Literal(BIGINT, -1L)));

    private ExpressionSmoke() {}

    public static void main(String[] args)
    {
        var projection = new RapidsPipeline(INPUTS, List.of(), List.of(2, 0, 3, 4, 2), List.of(), List.of(), EXPRESSIONS);
        var aggregation = new RapidsPipeline(INPUTS, List.of(), projection.projection(), List.of(), List.of(
                new Measure(SUM, Optional.of(2), VARBINARY),
                new Measure(SUM, Optional.of(3), VARBINARY),
                new Measure(COUNT, Optional.of(3), BIGINT),
                new Measure(SUM, Optional.of(4), BIGINT)), EXPRESSIONS);
        var project = CudfPipeline.compile(projection).orElseThrow();
        var aggregate = CudfPipeline.compile(aggregation).orElseThrow();
        var unsafe = new RapidsPipeline(List.of(BIGINT), List.of(), List.of(0), List.of(), List.of(new Measure(SUM, Optional.of(0), BIGINT)));
        if (CudfPipeline.compile(unsafe).isPresent()) {
            throw new AssertionError("Unexpected unbounded BIGINT sum");
        }
        if (List.of(args).equals(List.of("plan"))) {
            System.out.println("PASS expression plans");
            return;
        }
        if (!List.of(args).equals(List.of("gpu")) || !new CudfBackend().available()) {
            throw new IllegalArgumentException("Expected plan or gpu with a working CUDA device");
        }
        try (ColumnVector quantity = ColumnVector.fromBoxedInts(2, null, -3, 4, 0);
                ColumnVector price = ColumnVector.decimalFromBoxedInts(-2, 123, 91, 8, null, 22);
                Table table = new Table(quantity, price);
                var batch = new CudfScanBatch(table, INPUTS, () -> {})) {
            long initialBytes = CudfPipeline.uploaded.sum();
            verifyAggregate(batch.process(aggregation).orElseThrow());
            verifyProjection(batch.process(projection).orElseThrow());
            if (CudfPipeline.uploaded.sum() != initialBytes || CudfPipeline.deviceExpressionRows.sum() != 10 ||
                    CudfPipeline.deviceAggregationRows.sum() != 5 || CudfPipeline.conditionalRows.sum() != 10) {
                throw new AssertionError("Unexpected CPU boundary between device scan, projection and aggregation");
            }
            Page input = batch.getPage();
            verifyProjection(project.apply(input));
            verifyAggregate(aggregate.apply(input));
            verifyOverflow();
        }
        System.out.println("PASS GPU expressions, CASE, decimal sum, overflow and scan fusion");
    }

    private static void verifyProjection(Page output)
    {
        if (output.getPositionCount() != 5 || SALES.getLong(output.getBlock(0), 0) != 246 || !output.getBlock(0).isNull(1) ||
                SALES.getLong(output.getBlock(0), 2) != -24 || !output.getBlock(0).isNull(3) || INTEGER.getLong(output.getBlock(1), 3) != 4 ||
                !output.getBlock(2).isNull(2) || BIGINT.getLong(output.getBlock(3), 1) != -1 || SALES.getLong(output.getBlock(4), 2) != -24) {
            throw new AssertionError("Incorrect mixed projection");
        }
    }

    private static void verifyAggregate(Page output)
    {
        if (output.getPositionCount() != 1 || BIGINT.getLong(output.getBlock(2), 0) != 1 || BIGINT.getLong(output.getBlock(3), 0) != -1) {
            throw new AssertionError("Incorrect conditional COUNT or SUM");
        }
        long[] sums = {222, 246};
        for (int index = 0; index < sums.length; index++) {
            var sum = new LongDecimalWithOverflowStateFactory().createSingleState();
            new LongDecimalWithOverflowStateSerializer().deserialize(output.getBlock(index), 0, sum);
            if (!sum.isNotNull() || sum.getOverflow() != 0 || sum.getDecimalArray()[0] != 0 || sum.getDecimalArray()[1] != sums[index]) {
                throw new AssertionError("Incorrect unscaled sum for measure " + index);
            }
        }
    }

    private static void verifyOverflow()
    {
        var expression = new Arithmetic(INTEGER, ADD, new Input(INTEGER, 0), new Literal(INTEGER, 1L));
        var filtered = new RapidsPipeline(List.of(INTEGER), List.of(List.of(new Predicate(0, LESS_THAN, 0L))), List.of(1), List.of(), List.of(), List.of(expression));
        var checked = new RapidsPipeline(List.of(INTEGER), List.of(), List.of(1), List.of(), List.of(), List.of(expression));
        var builder = INTEGER.createFixedSizeBlockBuilder(3);
        INTEGER.writeLong(builder, Integer.MAX_VALUE);
        INTEGER.writeLong(builder, -2);
        builder.appendNull();
        Page input = new Page(builder.build());
        Page output = CudfPipeline.compile(filtered).orElseThrow().apply(input);
        if (output.getPositionCount() != 1 || INTEGER.getLong(output.getBlock(0), 0) != -1) {
            throw new AssertionError("Masked INTEGER overflow");
        }
        try {
            CudfPipeline.compile(checked).orElseThrow().apply(input);
            throw new AssertionError("Unreported INTEGER overflow");
        }
        catch (TrinoException failure) {
            if (!failure.getErrorCode().equals(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())) {
                throw failure;
            }
        }
    }
}
