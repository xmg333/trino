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

import ai.rapids.cudf.CloseableArray;
import ai.rapids.cudf.ColumnVector;
import ai.rapids.cudf.DType;
import ai.rapids.cudf.HostColumnVector;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateSerializer;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateFactory;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowStateSerializer;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;

import java.math.BigDecimal;
import java.math.BigInteger;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static java.math.RoundingMode.HALF_UP;

final class CudfFinalDecimal
{
    private static final DType WIDE = DType.create(DType.DTypeEnum.DECIMAL128, 0);

    private CudfFinalDecimal() {}

    // SUM and AVG encode the wrapped Int128 plus a signed count of overflows. Adding the wrapped
    // values directly in cuDF loses carries. Reduce three independent base-2^64 digits instead.
    // Each digit has magnitude <= 2^63, so even Long.MAX_VALUE partials fit in DECIMAL128.
    static void upload(Block block, boolean average, CloseableArray<ColumnVector> columns, int index)
    {
        int rows = block.getPositionCount();
        var sum = new LongDecimalWithOverflowStateFactory().createSingleState();
        var sumSerializer = new LongDecimalWithOverflowStateSerializer();
        var avg = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
        var avgSerializer = new LongDecimalWithOverflowAndLongStateSerializer();
        try (var low = HostColumnVector.builder(WIDE, rows);
                var high = HostColumnVector.builder(WIDE, rows);
                var overflow = HostColumnVector.builder(WIDE, rows);
                var counts = average ? HostColumnVector.builder(DType.INT64, rows) : null) {
            for (int row = 0; row < rows; row++) {
                if (block.isNull(row)) {
                    low.appendNull();
                    high.appendNull();
                    overflow.appendNull();
                    if (average) {
                        counts.appendNull();
                    }
                    continue;
                }
                long[] decimal;
                long carries;
                if (average) {
                    avgSerializer.deserialize(block, row, avg);
                    decimal = avg.getDecimalArray();
                    carries = avg.getOverflow();
                    counts.append(avg.getLong());
                }
                else {
                    sumSerializer.deserialize(block, row, sum);
                    decimal = sum.getDecimalArray();
                    carries = sum.getOverflow();
                }
                low.appendUnscaledDecimal(BigInteger.valueOf(decimal[1]));
                high.appendUnscaledDecimal(upperDigit(decimal[0], decimal[1]));
                overflow.appendUnscaledDecimal(BigInteger.valueOf(carries));
            }
            columns.set(index, low.buildAndPutOnDevice());
            columns.set(index + 1, high.buildAndPutOnDevice());
            columns.set(index + 2, overflow.buildAndPutOnDevice());
            if (average) {
                columns.set(index + 3, counts.buildAndPutOnDevice());
            }
        }
    }

    static BigInteger upperDigit(long high, long low)
    {
        // The lower word of an Int128 is unsigned. Compensate for uploading a signed digit.
        BigInteger upper = BigInteger.valueOf(high);
        return low < 0 ? upper.add(BigInteger.ONE) : upper;
    }

    static Block download(CloseableArray<HostColumnVector> host, int index, int rows, DecimalType type, boolean average)
    {
        var output = type.createBlockBuilder(null, rows);
        for (int row = 0; row < rows; row++) {
            if (host.get(index).isNull(row)) {
                output.appendNull();
                continue;
            }
            long count = average ? host.get(index + 3).getLong(row) : 1;
            if (count == 0) {
                output.appendNull();
                continue;
            }
            BigInteger value = unscaled(
                    host.get(index).getBigDecimal(row).unscaledValue(),
                    host.get(index + 1).getBigDecimal(row).unscaledValue(),
                    host.get(index + 2).getBigDecimal(row).unscaledValue(),
                    count,
                    type);
            if (type.isShort()) {
                type.writeLong(output, value.longValueExact());
            }
            else {
                type.writeObject(output, Int128.valueOf(value));
            }
        }
        return output.build();
    }

    static BigInteger unscaled(BigInteger low, BigInteger high, BigInteger overflow, long count, DecimalType type)
    {
        BigInteger value = overflow.shiftLeft(128).add(high.shiftLeft(64)).add(low);
        if (count != 1) {
            value = new BigDecimal(value).divide(BigDecimal.valueOf(count), 0, HALF_UP).toBigIntegerExact();
        }
        if (Decimals.overflows(value, type.getPrecision())) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Decimal overflow");
        }
        return value;
    }
}
