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
package io.trino.operator.join.nonspilling;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverYieldSignal;
import io.trino.operator.OperatorContext;
import io.trino.operator.WorkProcessor;
import io.trino.operator.join.JoinStatisticsCounter;
import io.trino.operator.join.JoinType;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.nonspilling.JoinProbe.JoinProbeFactory;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.io.Closeable;
import java.util.List;

import static com.google.common.base.Verify.verifyNotNull;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.addSuccessCallback;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.WorkProcessor.TransformationState.blocked;
import static io.trino.operator.WorkProcessor.TransformationState.finished;
import static io.trino.operator.WorkProcessor.TransformationState.needsMoreData;
import static io.trino.operator.WorkProcessor.TransformationState.ofResult;
import static io.trino.operator.WorkProcessor.TransformationState.yielded;
import static io.trino.operator.join.JoinType.FULL_OUTER;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.operator.join.RapidsHashJoinProvider.MAX_MATCH_ROWS;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class PageJoiner
        implements WorkProcessor.Transformation<Page, Page>, Closeable
{
    private final JoinProbeFactory joinProbeFactory;
    private final ListenableFuture<LookupSource> lookupSourceFuture;
    private final JoinStatisticsCounter statisticsCounter;
    private final DriverYieldSignal yieldSignal;
    private final LookupJoinPageBuilder pageBuilder;
    private final boolean probeOnOuterSide;
    private final boolean outputSingleMatch;
    private final OperatorContext operatorContext;
    @Nullable
    private final PartitionedLookupSourceFactory payloadSource;
    @Nullable
    private LocalMemoryContext payloadMemory;
    @Nullable
    private RapidsHashJoin hashJoin;
    @Nullable
    private LocalMemoryContext hashMemory;

    @Nullable
    private LookupSource lookupSource;
    @Nullable
    private JoinProbe probe;
    private long joinPosition = -1;
    private int joinSourcePositions;
    private boolean currentProbePositionProducedRow;

    public PageJoiner(
            OperatorContext operatorContext,
            List<Type> buildOutputTypes,
            JoinType joinType,
            boolean outputSingleMatch,
            JoinProbeFactory joinProbeFactory,
            PartitionedLookupSourceFactory lookupSourceFactory,
            ListenableFuture<LookupSource> lookupSource,
            JoinStatisticsCounter statisticsCounter)
    {
        this.joinProbeFactory = requireNonNull(joinProbeFactory, "joinProbeFactory is null");
        this.lookupSourceFuture = requireNonNull(lookupSource, "lookupSource is null");
        this.statisticsCounter = requireNonNull(statisticsCounter, "statisticsCounter is null");
        this.yieldSignal = operatorContext.getDriverContext().getYieldSignal();
        this.pageBuilder = new LookupJoinPageBuilder(buildOutputTypes);
        this.outputSingleMatch = outputSingleMatch;
        this.operatorContext = operatorContext;
        this.payloadSource = joinType == INNER || joinType == PROBE_OUTER ? lookupSourceFactory : null;

        // Cannot use switch case here, because javac will synthesize an inner class and cause IllegalAccessError
        probeOnOuterSide = joinType == PROBE_OUTER || joinType == FULL_OUTER;
    }

    @Override
    public void close()
    {
        pageBuilder.reset();
        if (hashMemory != null) {
            hashMemory.close();
            hashMemory = null;
            hashJoin = null;
            probe = null;
        }
        if (payloadMemory != null) {
            payloadMemory.close();
            payloadMemory = null;
        }
        addSuccessCallback(lookupSourceFuture, LookupSource::close);
    }

    @Override
    public WorkProcessor.TransformationState<Page> process(@Nullable Page probePage)
    {
        boolean finishing = probePage == null;

        if (probe == null && finishing) {
            close();
            return finished();
        }

        if (lookupSource == null) {
            if (!lookupSourceFuture.isDone()) {
                return blocked(asVoid(lookupSourceFuture));
            }

            lookupSource = requireNonNull(getDone(lookupSourceFuture));
            statisticsCounter.updateLookupSourcePositions(lookupSource.getJoinPositionCount());
            if (payloadSource != null) {
                if (!outputSingleMatch) {
                    hashJoin = payloadSource.hashJoin().orElse(null);
                    if (hashJoin != null) {
                        hashMemory = operatorContext.aggregateUserMemoryContext().newLocalMemoryContext("RapidsHashJoin");
                    }
                }
                var payload = payloadSource.payload();
                if (payload.isPresent()) {
                    payloadMemory = operatorContext.aggregateUserMemoryContext().newLocalMemoryContext("JoinPayload");
                    if (payloadMemory.trySetBytes(LookupJoinPageBuilder.PAYLOAD_BUFFER_BYTES)) {
                        pageBuilder.enablePayload(payload.orElseThrow(), lookupSource);
                    }
                }
            }
        }
        if (probe == null) {
            if (hashJoin != null && hashMemory.trySetBytes(2 * sizeOfIntArray(MAX_MATCH_ROWS))) {
                probe = joinProbeFactory.createHashProbe(probePage, hashJoin, probeOnOuterSide).orElse(null);
                hashMemory.setBytes(probe == null ? 0 : 2 * sizeOfIntArray(probe.matchCount()));
            }
            if (probe == null) {
                probe = joinProbeFactory.createJoinProbe(probePage, lookupSource);
            }
            statisticsCounter.recordCreateProbe();
            if (probe.hasHashMatches() && pageBuilder.isEmpty()) {
                var dense = probe.denseOutput(statisticsCounter);
                if (dense.isPresent()) {
                    hashMemory.setBytes(0);
                    probe = null;
                    return ofResult(dense.orElseThrow(), true);
                }
            }
        }

        processProbe(lookupSource);

        if (!probe.isFinished()) {
            // processProbe() returns when pageBuilder is full or yield signal is triggered.

            if (pageBuilder.isFull()) {
                return ofResult(buildOutputPage(), false);
            }

            return yielded();
        }

        if (hashMemory != null) {
            hashMemory.setBytes(0);
        }
        if (!pageBuilder.isEmpty() || finishing) {
            // flush the current page (possibly empty one) and reset probe
            Page outputPage = buildOutputPage();
            probe = null;
            return ofResult(outputPage, !finishing);
        }

        probe = null;
        return needsMoreData();
    }

    private void processProbe(LookupSource lookupSource)
    {
        do {
            if (probe.getPosition() >= 0) {
                if (!joinCurrentPosition(lookupSource, yieldSignal)) {
                    break;
                }
                if (probeOnOuterSide && !outerJoinCurrentPosition()) {
                    break;
                }
                statisticsCounter.recordProbe(joinSourcePositions);
            }

            if (handleRleProbe()) {
                break;
            }

            if (!advanceProbePosition()) {
                break;
            }
        }
        while (!yieldSignal.isSet());
    }

    /**
     * @return true if run length encoded probe has been handled and probe page processing is now finished
     */
    private boolean handleRleProbe()
    {
        if (!probe.areProbeJoinChannelsRunLengthEncoded()) {
            return false;
        }

        if (probe.getPosition() != 0) {
            // RLE probe can be handled only after first row is processed
            return false;
        }

        if (pageBuilder.getPositionCount() == 0) {
            // skip matching of other probe rows since first
            // row from RLE probe did not produce any matches
            probe.finish();
            statisticsCounter.recordRleProbe();
            return true;
        }

        if (pageBuilder.getPositionCount() == 1) {
            // repeat probe join key match
            pageBuilder.repeatBuildRow();
            probe.finish();
            statisticsCounter.recordRleProbe();
            return true;
        }

        // process probe row by row since there are multiple matches per probe join key
        return false;
    }

    /**
     * Produce rows matching join condition for the current probe position. If this method was called previously
     * for the current probe position, calling this again will produce rows that wasn't been produced in previous
     * invocations.
     *
     * @return true if all eligible rows have been produced; false otherwise
     */
    private boolean joinCurrentPosition(LookupSource lookupSource, DriverYieldSignal yieldSignal)
    {
        // while we have a position on lookup side to join against...
        while (joinPosition >= 0) {
            if (probe.hasHashMatches()) {
                pageBuilder.appendHashRow(probe, hashJoin, toIntExact(joinPosition));
                joinSourcePositions++;
                currentProbePositionProducedRow = true;
                joinPosition = probe.getCurrentJoinPosition();
            }
            else {
                if (lookupSource.isJoinPositionEligible(joinPosition, probe.getPosition(), probe.getPage())) {
                    currentProbePositionProducedRow = true;

                    pageBuilder.appendRow(probe, lookupSource, joinPosition);
                    joinSourcePositions++;
                }

                if (outputSingleMatch && currentProbePositionProducedRow) {
                    joinPosition = -1;
                }
                else {
                    // get next position on lookup side for this probe row
                    joinPosition = lookupSource.getNextJoinPosition(joinPosition, probe.getPosition(), probe.getPage());
                }
            }

            if (yieldSignal.isSet() || pageBuilder.isFull()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Produce a row for the current probe position, if it doesn't match any row on lookup side.
     *
     * @return whether pageBuilder can still not fill
     */
    private boolean outerJoinCurrentPosition()
    {
        if (!currentProbePositionProducedRow) {
            currentProbePositionProducedRow = true;
            pageBuilder.appendNullForBuild(probe);
            return !pageBuilder.isFull();
        }
        return true;
    }

    /**
     * @return whether there are more positions on probe side
     */
    private boolean advanceProbePosition()
    {
        if (!probe.advanceNextPosition()) {
            return false;
        }

        // update join position
        joinPosition = probe.getCurrentJoinPosition();
        // reset row join state for next row
        joinSourcePositions = 0;
        currentProbePositionProducedRow = false;
        return true;
    }

    private Page buildOutputPage()
    {
        verifyNotNull(probe);
        Page outputPage = pageBuilder.build(probe);
        pageBuilder.reset();
        return outputPage;
    }

    private static <T> ListenableFuture<Void> asVoid(ListenableFuture<T> future)
    {
        return Futures.transform(future, _ -> null, directExecutor());
    }
}
