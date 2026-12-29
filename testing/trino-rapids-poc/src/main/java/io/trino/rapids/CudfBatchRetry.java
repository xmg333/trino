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

import ai.rapids.cudf.RmmException;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.UnaryOperator;

// Only for row-preserving selection and composable PARTIAL states. All device
// resources from the failed attempt must have been released before we split.
final class CudfBatchRetry
{
    private static final int MAX_DEPTH = 6;
    static final LongAdder splits = new LongAdder();

    private CudfBatchRetry() {}

    static boolean isDeviceOutOfMemory(Throwable failure)
    {
        String message = String.valueOf(failure.getMessage()).toLowerCase(Locale.ENGLISH);
        return message.contains("cudaerrormemoryallocation") || message.contains("out_of_memory") || message.contains("rmm::bad_alloc");
    }

    static Page execute(Page input, List<Type> outputs, UnaryOperator<Page> process)
    {
        return execute(input, outputs, process, 0);
    }

    private static Page execute(Page input, List<Type> outputs, UnaryOperator<Page> process, int depth)
    {
        try {
            return process.apply(input);
        }
        catch (RmmException | OutOfMemoryError failure) {
            if (depth >= MAX_DEPTH || input.getPositionCount() < 2 || !isDeviceOutOfMemory(failure)) {
                throw failure;
            }
        }
        splits.increment();
        int half = input.getPositionCount() / 2;
        Page left = execute(input.getRegion(0, half), outputs, process, depth + 1);
        Page right = execute(input.getRegion(half, input.getPositionCount() - half), outputs, process, depth + 1);
        if (left.getPositionCount() == 0) {
            return right;
        }
        if (right.getPositionCount() == 0) {
            return left;
        }
        int size = Math.addExact(left.getPositionCount(), right.getPositionCount());
        var result = new PageBuilder(size, outputs);
        for (int index = 0; index < outputs.size(); index++) {
            var column = result.getBlockBuilder(index);
            column.appendBlockRange(left.getBlock(index), 0, left.getPositionCount());
            column.appendBlockRange(right.getBlock(index), 0, right.getPositionCount());
        }
        result.declarePositions(size);
        return result.build();
    }
}
