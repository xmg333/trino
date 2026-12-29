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

// Channel numbers always refer to the original input, including after projection.
public record RapidsPipeline(List<Type> inputs, List<List<Predicate>> predicates, List<Integer> projection, List<Integer> grouping, List<Measure> measures)
{
    public RapidsPipeline
    {
        inputs = List.copyOf(inputs);
        predicates = predicates.stream().map(List::copyOf).toList();
        projection = List.copyOf(projection);
        grouping = List.copyOf(grouping);
        measures = List.copyOf(measures);
    }

    public List<Type> outputTypes()
    {
        if (measures.isEmpty()) {
            return projection.stream().map(inputs::get).toList();
        }
        return java.util.stream.Stream.concat(grouping.stream().map(inputs::get), measures.stream().map(Measure::stateType)).toList();
    }

    // Each conjunct is a disjunction. A missing literal denotes IS NULL.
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
        if (!outputs.stream().allMatch(Reference.class::isInstance)) {
            return Optional.empty();
        }
        ImmutableList.Builder<List<Predicate>> predicates = ImmutableList.builder();
        for (Expression conjunct : filter.map(IrUtils::extractConjuncts).orElseGet(List::of)) {
            ImmutableList.Builder<Predicate> alternatives = ImmutableList.builder();
            for (Expression expression : extractDisjuncts(conjunct)) {
                if (expression instanceof IsNull(Reference reference)) {
                    alternatives.add(new Predicate(layout.get(Symbol.from(reference)), ComparisonOperator.IDENTICAL, null));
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
        return Optional.of(new RapidsPipeline(types, predicates.build(), outputs.stream().map(Symbol::from).map(layout::get).collect(toImmutableList()), List.of(), List.of()));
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
        return Optional.of(new RapidsPipeline(inputs, predicates, projection, keys, outputs.build()));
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
