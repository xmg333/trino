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

import io.trino.operator.RapidsPipeline.Function;
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.spi.Page;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static java.util.Locale.ENGLISH;

// FINAL consumes one serialized state per measure, even for count(*).
public record RapidsFinalAggregation(List<Type> inputs, List<Integer> grouping, List<Measure> measures)
{
    public RapidsFinalAggregation
    {
        inputs = List.copyOf(inputs);
        grouping = List.copyOf(grouping);
        measures = List.copyOf(measures);
    }

    public record Measure(Function function, int channel, Type outputType) {}

    public List<Type> outputTypes()
    {
        return Stream.concat(grouping.stream().map(inputs::get), measures.stream().map(Measure::outputType)).toList();
    }

    public static Optional<RapidsFinalAggregation> compile(AggregationNode node, List<Type> inputs, Map<Symbol, Integer> layout)
    {
        if (node.getStep() != FINAL || node.getGroupingSetCount() != 1 || node.isStreamable() ||
                node.getGroupIdSymbol().isPresent() || node.getAggregations().isEmpty()) {
            return Optional.empty();
        }

        List<Integer> grouping = node.getGroupingKeys().stream().map(layout::get).toList();
        for (int channel : grouping) {
            Type type = inputs.get(channel);
            if (!integerStorage(type) && !(type instanceof VarcharType) && !(type instanceof CharType)) {
                return Optional.empty();
            }
        }
        List<Measure> measures = new ArrayList<>();
        for (var entry : node.getAggregations().entrySet()) {
            var aggregate = entry.getValue();
            if (aggregate.isDistinct() || aggregate.getFilter().isPresent() || aggregate.getMask().isPresent() ||
                    aggregate.getOrderingScheme().isPresent() || aggregate.getArguments().size() != 1 ||
                    !(aggregate.getArguments().getFirst() instanceof Reference reference)) {
                return Optional.empty();
            }
            var signature = aggregate.getResolvedFunction().signature();
            Optional<Function> function = Arrays.stream(Function.values())
                    .filter(candidate -> signature.getName().equals(builtinFunctionName(candidate.name().toLowerCase(ENGLISH))))
                    .findFirst();
            if (function.isEmpty()) {
                return Optional.empty();
            }
            int channel = layout.get(Symbol.from(reference));
            Type output = entry.getKey().type();
            if (!output.equals(signature.getReturnType()) || !supported(function.orElseThrow(), inputs.get(channel), signature.getArgumentTypes(), output)) {
                return Optional.empty();
            }
            measures.add(new Measure(function.orElseThrow(), channel, output));
        }
        return Optional.of(new RapidsFinalAggregation(inputs, grouping, measures));
    }

    static boolean supported(Function function, Type state, List<Type> arguments, Type output)
    {
        if (function == Function.COUNT) {
            return state.equals(BIGINT) && output.equals(BIGINT) && arguments.size() <= 1;
        }
        if (arguments.size() != 1) {
            return false;
        }
        Type input = arguments.getFirst();
        return switch (function) {
            case COUNT -> throw new AssertionError();
            case MIN, MAX -> integerStorage(input) && state.equals(input) && output.equals(input);
            case SUM -> state.equals(VARBINARY) && input instanceof DecimalType decimal &&
                    output instanceof DecimalType result && result.getPrecision() == 38 && result.getScale() == decimal.getScale();
            case AVG -> (state.equals(VARBINARY) && input instanceof DecimalType && input.equals(output)) ||
                    (input.equals(BIGINT) && output.equals(DOUBLE) && state.equals(AverageState.TYPE));
        };
    }

    private static boolean integerStorage(Type type)
    {
        return type.equals(INTEGER) || type.equals(BIGINT) || type.equals(DATE) ||
                (type instanceof DecimalType decimal && decimal.isShort());
    }

    private static final class AverageState
    {
        private static final Type TYPE = StateCompiler.generateStateSerializer(LongAndDoubleState.class).getSerializedType();
    }

    // The driver owns this state. Reserve additional memory before allocating temporary device tables.
    public interface Accumulator
            extends AutoCloseable
    {
        void addInput(Page page, LongConsumer reserve);

        // Called after all input. Null signals that the final result has been drained.
        @Nullable
        Page getOutput(LongConsumer reserve);

        long retainedBytes();

        default boolean isDeviceOutOfMemory(Throwable failure)
        {
            return false;
        }

        @Override
        void close();
    }

    public static final class Factory
            implements OperatorFactory
    {
        private final int id;
        private final PlanNodeId nodeId;
        private final RapidsFinalAggregation plan;
        private final Supplier<Accumulator> operation;
        private final Optional<OperatorFactory> fallback;
        private boolean closed;

        public Factory(int id, PlanNodeId nodeId, RapidsFinalAggregation plan, Supplier<Accumulator> operation)
        {
            this(id, nodeId, plan, operation, Optional.empty());
        }

        public Factory(int id, PlanNodeId nodeId, RapidsFinalAggregation plan, Supplier<Accumulator> operation, Optional<OperatorFactory> fallback)
        {
            this.id = id;
            this.nodeId = nodeId;
            this.plan = plan;
            this.operation = operation;
            this.fallback = fallback;
        }

        @Override
        public Operator createOperator(DriverContext context)
        {
            if (closed) {
                throw new IllegalStateException("Factory is closed");
            }
            // Materialize the CPU delegate while its factory is open. Hash state is allocated only on addInput.
            var delegate = fallback.map(factory -> factory.createOperator(context));
            String name = fallback.isPresent() ? "AdaptiveFinalAggregationOperator" : "RapidsFinalAggregationOperator";
            return new RapidsFinalAggregationOperator(context.addOperatorContext(id, nodeId, name), plan, operation, delegate);
        }

        @Override
        public void noMoreOperators()
        {
            if (!closed) {
                closed = true;
                fallback.ifPresent(OperatorFactory::noMoreOperators);
            }
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new Factory(id, nodeId, plan, operation, fallback.map(OperatorFactory::duplicate));
        }
    }
}
