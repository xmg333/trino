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
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.split.EmptySplit;
import io.trino.split.PageSourceProvider;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.trino.SystemSessionProperties.isSourcePagesValidationEnabled;
import static java.util.Objects.requireNonNull;

public class TableScanOperator
        implements SourceOperator
{
    public static class TableScanOperatorFactory
            implements SourceOperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final PlanNodeId sourceId;
        private final PageSourceProvider pageSourceProvider;
        private final TableHandle table;
        private final Optional<ConnectorTableCredentials> tableCredentials;
        private final List<ColumnHandle> columns;
        private final List<Type> columnTypes;
        private final DynamicFilter dynamicFilter;
        private boolean closed;
        private Optional<RapidsPipeline.Factory> pipeline = Optional.empty();

        public void fuse(RapidsPipeline.Factory factory)
        {
            checkState(pipeline.isEmpty() && !closed, "Cannot replace an active pipeline");
            pipeline = Optional.of(factory);
        }

        public boolean isFused()
        {
            return pipeline.isPresent();
        }

        public TableScanOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                PlanNodeId sourceId,
                PageSourceProviderFactory pageSourceProvider,
                TableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                List<Type> columnTypes,
                AggregatedMemoryContext pageSourceProviderMemoryContext)
        {
            this(operatorId, planNodeId, sourceId, pageSourceProvider, table, tableCredentials, columns, columnTypes, pageSourceProviderMemoryContext, DynamicFilter.EMPTY);
        }

        public TableScanOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                PlanNodeId sourceId,
                PageSourceProviderFactory pageSourceProvider,
                TableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                List<Type> columnTypes,
                AggregatedMemoryContext pageSourceProviderMemoryContext,
                DynamicFilter dynamicFilter)
        {
            this.dynamicFilter = requireNonNull(dynamicFilter, "dynamicFilter is null");
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.sourceId = requireNonNull(sourceId, "sourceId is null");
            this.table = requireNonNull(table, "table is null");
            this.tableCredentials = requireNonNull(tableCredentials, "tableCredentials is null");
            this.columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
            this.columnTypes = ImmutableList.copyOf(requireNonNull(columnTypes, "columnTypes is null"));
            this.pageSourceProvider = pageSourceProvider.createPageSourceProvider(table.catalogHandle(), pageSourceProviderMemoryContext);
        }

        @Override
        public PlanNodeId getSourceId()
        {
            return sourceId;
        }

        @Override
        public SourceOperator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, Optional.of(sourceId), isFused() ? "RapidsScanPipeline" : TableScanOperator.class.getSimpleName());

            TableScanOperator operator = new TableScanOperator(
                    operatorContext,
                    sourceId,
                    pageSourceProvider,
                    table,
                    tableCredentials,
                    columns);
            operator.pipeline = pipeline;
            operator.dynamicFilter = dynamicFilter;
            pageSourceProvider.retain();

            if (isSourcePagesValidationEnabled(operatorContext.getSession())) {
                return new OutputValidatingSourceOperator(
                        operator,
                        pipeline.map(factory -> factory.pipeline().outputTypes()).orElse(columnTypes),
                        () -> "TableScanOperator(%s); taskId=%s; operatorId=%s".formatted(table, operatorContext.getDriverContext().getTaskId(), operatorContext.getOperatorId()));
            }
            return operator;
        }

        @Override
        public void noMoreOperators()
        {
            if (closed) {
                return;
            }
            closed = true;
            pageSourceProvider.release();
        }
    }

    private final OperatorContext operatorContext;
    private final PlanNodeId sourceId;
    private final PageSourceProvider pageSourceProvider;
    private final TableHandle table;
    private final Optional<ConnectorTableCredentials> tableCredentials;
    private final List<ColumnHandle> columns;
    private final LocalMemoryContext pageSourceMemoryContext;
    private final SettableFuture<Void> blocked = SettableFuture.create();

    @Nullable
    private Split split;
    @Nullable
    private ConnectorPageSource source;

    private Optional<RapidsPipeline.Factory> pipeline = Optional.empty();
    private DynamicFilter dynamicFilter = DynamicFilter.EMPTY;
    private boolean finished;
    private boolean released;

    private long completedBytes;
    private long completedPositions;
    private long readTimeNanos;

    public TableScanOperator(
            OperatorContext operatorContext,
            PlanNodeId sourceId,
            PageSourceProvider pageSourceProvider,
            TableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.sourceId = requireNonNull(sourceId, "planNodeId is null");
        this.pageSourceProvider = requireNonNull(pageSourceProvider, "pageSourceProvider is null");
        this.table = requireNonNull(table, "table is null");
        this.tableCredentials = requireNonNull(tableCredentials, "tableCredentials is null");
        this.columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
        this.pageSourceMemoryContext = operatorContext.newLocalUserMemoryContext(TableScanOperator.class.getSimpleName() + "-ConnectorPageSource");
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public PlanNodeId getSourceId()
    {
        return sourceId;
    }

    @Override
    public void addSplit(Split split)
    {
        requireNonNull(split, "split is null");
        checkState(this.split == null, "Table scan split already set");

        if (finished) {
            return;
        }

        this.split = split;
        blocked.set(null);

        if (split.getConnectorSplit() instanceof EmptySplit) {
            source = new EmptyPageSource();
        }
    }

    @Override
    public void noMoreSplits()
    {
        if (split == null) {
            finished = true;
        }
        blocked.set(null);
    }

    @Override
    public void close()
    {
        try {
            finish();
        }
        finally {
            if (!released) {
                released = true;
                pageSourceProvider.release();
            }
        }
    }

    @Override
    public void finish()
    {
        finished = true;
        blocked.set(null);

        if (source != null) {
            try {
                source.close();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            operatorContext.setLatestConnectorMetrics(source.getMetrics());
        }
    }

    @Override
    public boolean isFinished()
    {
        if (!finished) {
            finished = (source != null) && source.isFinished();
        }

        return finished;
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        if (!blocked.isDone()) {
            return blocked;
        }
        if (source != null) {
            CompletableFuture<?> pageSourceBlocked = source.isBlocked();
            return pageSourceBlocked.isDone() ? NOT_BLOCKED : asVoid(toListenableFuture(pageSourceBlocked));
        }
        return NOT_BLOCKED;
    }

    private static <T> ListenableFuture<Void> asVoid(ListenableFuture<T> future)
    {
        return Futures.transform(future, _ -> null, directExecutor());
    }

    @Override
    public boolean needsInput()
    {
        return false;
    }

    @Override
    public void addInput(Page page)
    {
        throw new UnsupportedOperationException(getClass().getName() + " cannot take input");
    }

    @Override
    public Page getOutput()
    {
        if (split == null) {
            return null;
        }
        if (source == null) {
            if (!dynamicFilter.getCurrentPredicate().isAll()) {
                operatorContext.recordDynamicFilterSplitProcessed(1);
            }
            source = pageSourceProvider.createPageSource(operatorContext.getSession(), split, table, tableCredentials, columns, dynamicFilter, pageSourceMemoryContext::setBytes);
            if (source.isFinished()) {
                return null;
            }
        }

        Page page;
        long positionCount;
        long sizeInBytes;
        if (pipeline.isPresent()) {
            var result = RapidsScan.read(source, pipeline.orElseThrow(), io.trino.SystemSessionProperties.getRapidsMode(operatorContext.getSession()) == io.trino.SystemSessionProperties.RapidsMode.STRICT);
            page = result.output();
            positionCount = result.inputPositions();
            sizeInBytes = result.inputBytes();
        }
        else {
            SourcePage sourcePage = source.getNextSourcePage();
            page = sourcePage == null ? null : sourcePage.getPage();
            positionCount = page == null ? 0 : page.getPositionCount();
            sizeInBytes = page == null ? 0 : page.getSizeInBytes();
        }

        // update operator stats
        long endCompletedBytes = source.getCompletedBytes();
        long endReadTimeNanos = source.getReadTimeNanos();
        long endCompletedPositions = source.getCompletedPositions().orElse(completedPositions + positionCount);
        operatorContext.recordPhysicalInputWithTiming(
                endCompletedBytes - completedBytes,
                endCompletedPositions - completedPositions,
                endReadTimeNanos - readTimeNanos);
        operatorContext.recordProcessedInput(sizeInBytes, positionCount);
        completedBytes = endCompletedBytes;
        completedPositions = endCompletedPositions;
        readTimeNanos = endReadTimeNanos;

        operatorContext.setLatestConnectorMetrics(source.getMetrics());
        return page;
    }
}
