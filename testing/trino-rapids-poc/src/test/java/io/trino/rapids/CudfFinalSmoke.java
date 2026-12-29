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

import ai.rapids.cudf.Rmm;
import io.trino.operator.RapidsFinalAggregation;
import io.trino.operator.RapidsFinalAggregation.Measure;
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateSerializer;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateSerializer;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;

import java.math.BigInteger;
import java.util.List;
import java.util.Random;

import static io.trino.operator.RapidsPipeline.Function.AVG;
import static io.trino.operator.RapidsPipeline.Function.COUNT;
import static io.trino.operator.RapidsPipeline.Function.MAX;
import static io.trino.operator.RapidsPipeline.Function.MIN;
import static io.trino.operator.RapidsPipeline.Function.SUM;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.math.BigInteger.ONE;
import static java.math.BigInteger.ZERO;

public final class CudfFinalSmoke
{
    private static final DecimalType DECIMAL = createDecimalType(38, 2);

    private CudfFinalSmoke() {}

    public static void main(String[] args)
    {
        if (args.length != 1 || !List.of("plan", "gpu").contains(args[0])) {
            throw new IllegalArgumentException("Usage: CudfFinalSmoke plan|gpu");
        }
        testDigits();
        if (args[0].equals("gpu")) {
            if (!new CudfBackend().available()) {
                throw new AssertionError("Missing CUDA device");
            }
            long start = Rmm.getTotalBytesAllocated();
            testGroups();
            testCancellation();
            testOverflow();
            testOutputPages();
            if (Rmm.getTotalBytesAllocated() != start) {
                throw new AssertionError("Final aggregation leaked RMM memory");
            }
        }
        System.out.println("PASS CudfFinalSmoke " + args[0]);
    }

    private static void testDigits()
    {
        Random random = new Random(15);
        BigInteger limit = BigInteger.TEN.pow(38);
        for (int index = 0; index < 10_000; index++) {
            long high = random.nextLong();
            long low = random.nextLong();
            BigInteger expected = Int128.valueOf(high, low).toBigInteger();
            try {
                BigInteger actual = CudfFinalDecimal.unscaled(BigInteger.valueOf(low), CudfFinalDecimal.upperDigit(high, low), ZERO, 1, DECIMAL);
                if (!actual.equals(expected) || expected.abs().compareTo(limit) >= 0) {
                    throw new AssertionError("Incorrect decimal reconstruction");
                }
            }
            catch (TrinoException e) {
                if (!e.getErrorCode().equals(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode()) || expected.abs().compareTo(limit) < 0) {
                    throw e;
                }
            }
        }
        if (!CudfFinalDecimal.unscaled(ONE.negate(), ZERO, ZERO, 2, DECIMAL).equals(ONE.negate())) {
            throw new AssertionError("Negative half must round away from zero");
        }
    }

    private static void testGroups()
    {
        var avg = StateCompiler.generateStateSerializer(LongAndDoubleState.class);
        var plan = new RapidsFinalAggregation(
                List.of(BIGINT, BIGINT, VARBINARY, VARBINARY, avg.getSerializedType()),
                List.of(0),
                List.of(new Measure(COUNT, 1, BIGINT),
                        new Measure(MIN, 1, BIGINT),
                        new Measure(MAX, 1, BIGINT),
                        new Measure(SUM, 2, DECIMAL),
                        new Measure(AVG, 3, createDecimalType(7, 2)),
                        new Measure(AVG, 4, DOUBLE)));
        try (var accumulator = new CudfFinalAggregation(plan)) {
            for (int batch = 1; batch <= 3; batch++) {
                var counts = BIGINT.createBlockBuilder(null, 2);
                BIGINT.writeLong(counts, (long) Integer.MAX_VALUE + batch);
                counts.appendNull();
                var keys = BIGINT.createBlockBuilder(null, 2);
                BIGINT.writeLong(keys, 42);
                keys.appendNull();
                var decimal = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
                decimal.setLong(2);
                decimal.getDecimalArray()[0] = -1;
                decimal.getDecimalArray()[1] = -3;
                var averages = VARBINARY.createBlockBuilder(null, 2);
                new LongDecimalWithOverflowAndLongStateSerializer().serialize(decimal, averages);
                averages.appendNull();
                var integers = StateCompiler.generateStateFactory(LongAndDoubleState.class).createSingleState();
                integers.setDouble(5);
                integers.setLong(2);
                var states = avg.getSerializedType().createBlockBuilder(null, 2);
                avg.serialize(integers, states);
                states.appendNull();
                accumulator.addInput(new Page(keys.build(), counts.build(), sum(Int128.valueOf(-batch), 0, true), averages.build(), states.build()), _ -> {});
            }
            Page page = accumulator.getOutput(_ -> {});
            if (page.getPositionCount() != 2 || accumulator.getOutput(_ -> {}) != null || accumulator.retainedBytes() != 0) {
                throw new AssertionError("Wrong number of output groups or leaked state");
            }
            int key = page.getBlock(0).isNull(0) ? 1 : 0;
            if (BIGINT.getLong(page.getBlock(0), key) != 42 ||
                    BIGINT.getLong(page.getBlock(1), key) != 3L * Integer.MAX_VALUE + 6 ||
                    BIGINT.getLong(page.getBlock(2), key) != (long) Integer.MAX_VALUE + 1 ||
                    BIGINT.getLong(page.getBlock(3), key) != (long) Integer.MAX_VALUE + 3 ||
                    !DECIMAL.getObject(page.getBlock(4), key).equals(Int128.valueOf(-6)) ||
                    createDecimalType(7, 2).getLong(page.getBlock(5), key) != -2 ||
                    DOUBLE.getDouble(page.getBlock(6), key) != 2.5 ||
                    BIGINT.getLong(page.getBlock(1), 1 - key) != 0) {
                throw new AssertionError("Incorrect merged value");
            }
            for (int channel = 2; channel < page.getChannelCount(); channel++) {
                if (!page.getBlock(channel).isNull(1 - key)) {
                    throw new AssertionError("Expected a null aggregate");
                }
            }
        }
    }

    private static Block sum(Int128 value, long overflow, boolean withNull)
    {
        var state = new LongDecimalWithOverflowStateFactory().createSingleState();
        state.setNotNull();
        state.getDecimalArray()[0] = value.getHigh();
        state.getDecimalArray()[1] = value.getLow();
        state.setOverflow(overflow);
        var output = VARBINARY.createBlockBuilder(null, 2);
        new LongDecimalWithOverflowStateSerializer().serialize(state, output);
        if (withNull) {
            output.appendNull();
        }
        return output.build();
    }

    private static CudfFinalAggregation globalSum()
    {
        return new CudfFinalAggregation(new RapidsFinalAggregation(List.of(VARBINARY), List.of(), List.of(new Measure(SUM, 0, DECIMAL))));
    }

    private static void testCancellation()
    {
        try (var accumulator = globalSum()) {
            accumulator.addInput(new Page(sum(Int128.valueOf(Long.MAX_VALUE, -1), 1, false)), _ -> {});
            accumulator.addInput(new Page(sum(Int128.valueOf(1), 0, false)), _ -> {});
            accumulator.addInput(new Page(sum(Int128.valueOf(Long.MIN_VALUE, 0), -1, false)), _ -> {});
            if (!DECIMAL.getObject(accumulator.getOutput(_ -> {}).getBlock(0), 0).equals(Int128.valueOf(0))) {
                throw new AssertionError("Wrong sum after cancellation across 128-bit overflow");
            }
        }
    }

    private static void testOverflow()
    {
        try (var accumulator = globalSum()) {
            accumulator.addInput(new Page(sum(Int128.valueOf(BigInteger.TEN.pow(38).subtract(ONE)), 0, false)), _ -> {});
            accumulator.addInput(new Page(sum(Int128.valueOf(1), 0, false)), _ -> {});
            accumulator.getOutput(_ -> {});
            throw new AssertionError("Missing overflow error");
        }
        catch (TrinoException e) {
            if (!e.getErrorCode().equals(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())) {
                throw e;
            }
        }
    }

    private static void testOutputPages()
    {
        int rows = 80_000;
        var input = BIGINT.createBlockBuilder(null, rows);
        for (int i = 0; i < rows; i++) {
            BIGINT.writeLong(input, i);
        }
        try (var accumulator = new CudfFinalAggregation(new RapidsFinalAggregation(List.of(BIGINT), List.of(0), List.of(new Measure(MAX, 0, BIGINT))))) {
            accumulator.addInput(new Page(input.build()), _ -> {});
            int count = 0;
            int pages = 0;
            for (Page page = accumulator.getOutput(_ -> {}); page != null; page = accumulator.getOutput(_ -> {})) {
                pages++;
                count += page.getPositionCount();
                for (int row = 0; row < page.getPositionCount(); row++) {
                    if (BIGINT.getLong(page.getBlock(0), row) != BIGINT.getLong(page.getBlock(1), row)) {
                        throw new AssertionError("Invalid key after page split");
                    }
                }
            }
            if (count != rows || pages < 2) {
                throw new AssertionError("Missing output page");
            }
        }
    }
}
