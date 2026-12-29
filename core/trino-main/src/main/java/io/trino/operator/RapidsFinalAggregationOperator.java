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

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.RapidsFinalAggregation.Accumulator;
import io.trino.operator.RapidsPipeline.Function;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;

import java.util.ArrayDeque;
import java.util.Optional;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.addExact;

public final class RapidsFinalAggregationOperator
        implements Operator
{
    public static final LongAdder fallbacks = new LongAdder();
    public static final LongAdder fallbackRows = new LongAdder();

    // AUTO keeps a bounded set of PARTIAL states until the first result is published.
    // STRICT has no delegate and streams batches directly.
    static final int MAX_BUFFERED_ROWS = 524_288;
    static final long MAX_BUFFERED_BYTES = 16L << 20;
    private static final int TARGET_ROWS = 65_536;
    private static final int TARGET_BYTES = 4 << 20;

    private final OperatorContext context;
    private final LocalMemoryContext memory;
    private final RapidsFinalAggregation plan;
    private final Supplier<Accumulator> operation;
    private final Optional<Operator> fallback;
    private ArrayDeque<Page> pending = new ArrayDeque<>();
    private ReplayInput replayInput;
    private long pendingBytes;
    private long pendingRows;
    private Accumulator accumulator;
    private boolean cpu;
    private boolean cpuFinishing;
    private boolean finishing;
    private boolean finished;
    private boolean closed;

    private record ReplayInput(ArrayDeque<Page> pages, long bytes, long rows) {}

    RapidsFinalAggregationOperator(OperatorContext context, RapidsFinalAggregation plan, Supplier<Accumulator> operation, Optional<Operator> fallback)
    {
        this.context = context;
        this.memory = context.localUserMemoryContext();
        this.plan = plan;
        this.operation = operation;
        this.fallback = fallback;
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return context;
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        if (!cpu || closed) {
            return NOT_BLOCKED;
        }
        Operator delegate = fallback.orElseThrow();
        var blocked = delegate.isBlocked();
        return blocked.isDone() ? delegate.getOperatorContext().isWaitingForMemory() : blocked;
    }

    @Override
    public boolean needsInput()
    {
        if (finishing || closed) {
            return false;
        }
        if (!cpu) {
            return true;
        }
        replay();
        return pending.isEmpty() && isBlocked().isDone() && fallback.orElseThrow().needsInput();
    }

    @Override
    public void addInput(Page page)
    {
        checkState(needsInput(), "Operator cannot accept input");
        if (page.getPositionCount() == 0) {
            return;
        }
        if (cpu) {
            fallback.orElseThrow().addInput(page);
            fallbackRows.add(page.getPositionCount());
            return;
        }
        pending.addLast(page);
        pendingRows += page.getPositionCount();
        pendingBytes = addExact(pendingBytes, page.getRetainedSizeInBytes());
        if (fallback.isPresent() && (pendingRows > MAX_BUFFERED_ROWS || pendingBytes > MAX_BUFFERED_BYTES)) {
            cpu = true;
            fallbacks.increment();
            updateMemory();
            replay();
        }
        else if (fallback.isEmpty() && (pendingRows >= TARGET_ROWS || pendingBytes >= TARGET_BYTES)) {
            processBatch();
        }
        else {
            updateMemory();
        }
    }

    private void replay()
    {
        Operator delegate = fallback.orElseThrow();
        while (!pending.isEmpty() && isBlocked().isDone() && delegate.needsInput()) {
            Page page = removeFirst();
            memory.setBytes(pendingBytes);
            delegate.addInput(page);
            fallbackRows.add(page.getPositionCount());
        }
        if (finishing && !cpuFinishing && pending.isEmpty()) {
            cpuFinishing = true;
            delegate.finish();
        }
    }

    private Page removeFirst()
    {
        Page page = pending.removeFirst();
        pendingBytes -= page.getRetainedSizeInBytes();
        pendingRows -= page.getPositionCount();
        return page;
    }

    private void processBatch()
    {
        if (accumulator == null) {
            accumulator = operation.get();
        }
        Page input = removeFirst();
        long retained = retainedInputBytes();
        if (!pending.isEmpty() && input.getPositionCount() < TARGET_ROWS && input.getSizeInBytes() < TARGET_BYTES) {
            PageBuilder batch = PageBuilder.withMaxPageSize(TARGET_BYTES, plan.inputs());
            append(batch, input);
            while (!pending.isEmpty() && !batch.isFull() && batch.getPositionCount() < TARGET_ROWS) {
                append(batch, removeFirst());
            }
            input = batch.build();
            retained = addExact(retainedInputBytes(), input.getRetainedSizeInBytes());
        }
        else if (replayInput == null) {
            retained = addExact(retained, input.getRetainedSizeInBytes());
        }
        long hostBytes = retained;
        accumulator.addInput(input, bytes -> memory.setBytes(addExact(hostBytes, bytes)));
        updateMemory();
    }

    private static void append(PageBuilder batch, Page input)
    {
        for (int channel = 0; channel < input.getChannelCount(); channel++) {
            batch.getBlockBuilder(channel).appendBlockRange(input.getBlock(channel), 0, input.getPositionCount());
        }
        batch.declarePositions(input.getPositionCount());
    }

    private void updateMemory()
    {
        memory.setBytes(addExact(retainedInputBytes(), accumulator == null ? 0 : accumulator.retainedBytes()));
    }

    private long retainedInputBytes()
    {
        // The pending queue and the replay queue share the same pages.
        return replayInput == null ? pendingBytes : replayInput.bytes();
    }

    @Override
    public void finish()
    {
        if (!finishing && !closed) {
            finishing = true;
            if (cpu) {
                replay();
            }
            else if (fallback.isPresent() && !pending.isEmpty()) {
                replayInput = new ReplayInput(new ArrayDeque<>(pending), pendingBytes, pendingRows);
            }
        }
    }

    @Override
    public Page getOutput()
    {
        if (isFinished()) {
            return null;
        }
        if (cpu) {
            replay();
            return isBlocked().isDone() ? fallback.orElseThrow().getOutput() : null;
        }
        if (!finishing) {
            return null;
        }
        try {
            return deviceOutput();
        }
        catch (RuntimeException | OutOfMemoryError failure) {
            if (replayInput == null || accumulator == null || !accumulator.isDeviceOutOfMemory(failure)) {
                throw failure;
            }
            Accumulator failed = accumulator;
            accumulator = null;
            try {
                failed.close();
            }
            catch (RuntimeException | Error cleanup) {
                if (failure != cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
            pending = replayInput.pages();
            pendingBytes = replayInput.bytes();
            pendingRows = replayInput.rows();
            replayInput = null;
            cpu = true;
            fallbacks.increment();
            updateMemory();
            replay();
            return isBlocked().isDone() ? fallback.orElseThrow().getOutput() : null;
        }
    }

    private Page deviceOutput()
    {
        if (!pending.isEmpty()) {
            processBatch();
            if (!pending.isEmpty() || !context.isWaitingForMemory().isDone()) {
                return null;
            }
        }
        if (accumulator == null) {
            return emptyResult();
        }
        Page result = accumulator.getOutput(bytes -> memory.setBytes(addExact(retainedInputBytes(), bytes)));
        // Once any output has escaped, replay would duplicate previously delivered groups.
        replayInput = null;
        updateMemory();
        if (result == null) {
            finished = true;
        }
        return result;
    }

    private Page emptyResult()
    {
        finished = true;
        if (!plan.grouping().isEmpty()) {
            return null;
        }
        PageBuilder empty = new PageBuilder(1, plan.outputTypes());
        empty.declarePosition();
        for (int i = 0; i < plan.measures().size(); i++) {
            if (plan.measures().get(i).function() == Function.COUNT) {
                BIGINT.writeLong(empty.getBlockBuilder(i), 0);
            }
            else {
                empty.getBlockBuilder(i).appendNull();
            }
        }
        return empty.build();
    }

    @Override
    public boolean isFinished()
    {
        return closed || finished || (cpu && cpuFinishing && fallback.orElseThrow().isFinished());
    }

    @Override
    public void close()
            throws Exception
    {
        if (closed) {
            return;
        }
        closed = true;
        pending.clear();
        replayInput = null;
        Operator delegate = fallback.orElse(null);
        try (AutoCloseable destroy = delegate == null ? null : delegate.getOperatorContext()::destroy;
                delegate;
                Accumulator state = accumulator) {
            memory.setBytes(0);
        }
    }
}
