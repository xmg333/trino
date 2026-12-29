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

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractDisjuncts;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;

// Derived channels follow the original input channels, including after projection.
public record RapidsPipeline(List<Type> inputs, List<List<Predicate>> predicates, List<Integer> projection, List<Integer> grouping, List<Measure> measures, List<RapidsExpression> expressions)
{
    public RapidsPipeline(List<Type> inputs, List<List<Predicate>> predicates, List<Integer> projection, List<Integer> grouping, List<Measure> measures)
    {
        this(inputs, predicates, projection, grouping, measures, List.of());
    }

    public RapidsPipeline
    {
        inputs = List.copyOf(inputs);
        predicates = predicates.stream().map(List::copyOf).toList();
        projection = List.copyOf(projection);
        grouping = List.copyOf(grouping);
        measures = List.copyOf(measures);
        expressions = List.copyOf(expressions);
    }

    public Type channelType(int channel)
    {
        return channel < inputs.size() ? inputs.get(channel) : expressions.get(channel - inputs.size()).type();
    }

    public List<Type> outputTypes()
    {
        if (measures.isEmpty()) {
            return projection.stream().map(this::channelType).toList();
        }
        return java.util.stream.Stream.concat(grouping.stream().map(this::channelType), measures.stream().map(Measure::stateType)).toList();
    }

    // Each conjunct is a disjunction. With no literal, IDENTICAL means IS NULL and NOT_EQUAL means IS NOT NULL.
    public record Predicate(int channel, ComparisonOperator operator, @Nullable Object value) {}

    public enum Function
    {
        COUNT, MIN, MAX, SUM, AVG
    }

    public record Measure(Function function, Optional<Integer> input, Type stateType) {}

    public static RapidsPipeline input(List<Type> types)
    {
        return new RapidsPipeline(types, List.of(), IntStream.range(0, types.size()).boxed().toList(), List.of(), List.of());
    }

    public static Optional<RapidsPipeline> filter(List<Type> types, Expression filter, List<Expression> outputs, Map<Symbol, Integer> layout)
    {
        return project(types, Optional.of(filter), outputs, layout);
    }

    public static Optional<RapidsPipeline> project(List<Type> types, Optional<Expression> filter, List<Expression> outputs, Map<Symbol, Integer> layout)
    {
        var predicates = compilePredicates(filter, layout);
        if (predicates.isEmpty()) {
            return Optional.empty();
        }
        List<RapidsExpression> expressions = new ArrayList<>();
        ImmutableList.Builder<Integer> projection = ImmutableList.builder();
        for (Expression output : outputs) {
            if (output instanceof Reference reference) {
                projection.add(layout.get(Symbol.from(reference)));
                continue;
            }
            var compiled = RapidsExpression.compile(output, layout);
            if (compiled.isEmpty()) {
                return Optional.empty();
            }
            RapidsExpression expression = compiled.orElseThrow();
            int index = expressions.indexOf(expression);
            if (index < 0) {
                index = expressions.size();
                expressions.add(expression);
            }
            projection.add(types.size() + index);
        }
        return Optional.of(new RapidsPipeline(types, predicates.orElseThrow(), projection.build(), List.of(), List.of(), expressions));
    }

    static Optional<List<List<Predicate>>> compilePredicates(Optional<Expression> filter, Map<Symbol, Integer> layout)
    {
        ImmutableList.Builder<List<Predicate>> predicates = ImmutableList.builder();
        for (Expression conjunct : filter.map(IrUtils::extractConjuncts).orElseGet(List::of)) {
            ImmutableList.Builder<Predicate> alternatives = ImmutableList.builder();
            for (Expression expression : extractDisjuncts(conjunct)) {
                if (expression instanceof IsNull(Reference reference)) {
                    alternatives.add(new Predicate(layout.get(Symbol.from(reference)), ComparisonOperator.IDENTICAL, null));
                    continue;
                }
                if (expression instanceof Call call && call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME)) &&
                        call.arguments().size() == 1 && call.arguments().getFirst() instanceof IsNull(Reference reference)) {
                    alternatives.add(new Predicate(layout.get(Symbol.from(reference)), ComparisonOperator.NOT_EQUAL, null));
                    continue;
                }
                if (expression instanceof In(Reference reference, var values)) {
                    if (values.isEmpty() || values.size() > 32) {
                        return Optional.empty();
                    }
                    for (Expression value : values) {
                        if (!(value instanceof Constant constant) || constant.value() == null || !constant.type().equals(reference.type())) {
                            return Optional.empty();
                        }
                        alternatives.add(new Predicate(layout.get(Symbol.from(reference)), ComparisonOperator.EQUAL, constant.value()));
                    }
                    continue;
                }
                var comparison = matchComparison(expression);
                if (comparison == null || comparison instanceof Comparison.Identical) {
                    return Optional.empty();
                }
                Expression left = comparison.left();
                Expression right = comparison.right();
                ComparisonOperator operator = comparison.operator();
                if (left instanceof Constant) {
                    left = comparison.right();
                    right = comparison.left();
                    operator = operator.flip();
                }
                if (!(left instanceof Reference reference) || !(right instanceof Constant constant) ||
                        !left.type().equals(right.type()) || constant.value() == null) {
                    return Optional.empty();
                }
                alternatives.add(new Predicate(layout.get(Symbol.from(reference)), operator, constant.value()));
            }
            predicates.add(alternatives.build());
        }
        return Optional.of(predicates.build());
    }

    public Optional<RapidsPipeline> aggregate(AggregationNode node, Map<Symbol, Integer> layout)
    {
        if (!measures.isEmpty() || node.getStep() != PARTIAL || node.getGroupingSetCount() != 1 ||
                node.isStreamable() || node.getGroupIdSymbol().isPresent() || node.getAggregations().isEmpty()) {
            return Optional.empty();
        }
        List<Integer> keys = node.getGroupingKeys().stream().map(layout::get).map(projection::get).collect(toImmutableList());
        ImmutableList.Builder<Measure> outputs = ImmutableList.builder();
        for (var entry : node.getAggregations().entrySet()) {
            var aggregate = entry.getValue();
            if (aggregate.isDistinct() || aggregate.getFilter().isPresent() || aggregate.getMask().isPresent() ||
                    aggregate.getOrderingScheme().isPresent() || aggregate.getArguments().size() > 1 ||
                    !aggregate.getArguments().stream().allMatch(Reference.class::isInstance)) {
                return Optional.empty();
            }
            var function = aggregate.getResolvedFunction().name();
            Optional<Function> supported = java.util.Arrays.stream(Function.values())
                    .filter(candidate -> function.equals(builtinFunctionName(candidate.name().toLowerCase(java.util.Locale.ENGLISH))))
                    .findFirst();
            if (supported.isEmpty()) {
                return Optional.empty();
            }
            Optional<Integer> channel = aggregate.getArguments().stream().findFirst().map(Symbol::from).map(layout::get).map(projection::get);
            outputs.add(new Measure(supported.orElseThrow(), channel, entry.getKey().type()));
        }
        return Optional.of(new RapidsPipeline(inputs, predicates, projection, keys, outputs.build(), expressions));
    }

    public record Factory(int id, PlanNodeId nodeId, RapidsPipeline pipeline, UnaryOperator<Page> operation)
            implements OperatorFactory
    {
        @Override
        public Operator createOperator(DriverContext context)
        {
            String type = pipeline.measures().isEmpty() ? "RapidsFilterPipeline" : pipeline.predicates().isEmpty() ? "RapidsAggregationPipeline" : "RapidsFilterAggregationPipeline";
            return new RapidsFilterProjectOperator.Factory(type, id, nodeId, operation, pipeline.inputs()).createOperator(context);
        }

        @Override
        public void noMoreOperators() {}

        @Override
        public OperatorFactory duplicate()
        {
            return new Factory(id, nodeId, pipeline, operation);
        }
    }
}
