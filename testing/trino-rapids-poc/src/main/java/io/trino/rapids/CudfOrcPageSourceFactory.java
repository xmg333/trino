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

import ai.rapids.cudf.DType;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.Table;
import io.airlift.slice.Slices;
import io.trino.FullConnectorSession;
import io.trino.operator.RapidsScan;
import io.trino.orc.OrcColumn;
import io.trino.orc.OrcDataSource;
import io.trino.orc.metadata.OrcType;
import io.trino.plugin.hive.orc.RapidsOrcPageSourceFactory;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongPredicate;
import java.util.function.Supplier;

import static io.trino.SystemSessionProperties.RapidsMode.AUTO;
import static io.trino.SystemSessionProperties.RapidsMode.STRICT;
import static io.trino.SystemSessionProperties.getRapidsMode;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_CURSOR_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.Chars.truncateToLengthAndTrimSpaces;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.Varchars.truncateToLength;
import static java.lang.Math.toIntExact;
import static java.util.Locale.ENGLISH;

public final class CudfOrcPageSourceFactory
        implements RapidsOrcPageSourceFactory
{
    private static final int BATCH_BYTES = 16 << 20;
    private static final int READ_BYTES = 1 << 20;

    private static final LongAdder SPLITS = new LongAdder();
    private static final LongAdder STRIPES = new LongAdder();
    private static final LongAdder PRUNED = new LongAdder();
    private static final LongAdder DYNAMIC_UPDATES = new LongAdder();
    private static final LongAdder ROWS = new LongAdder();
    private static final LongAdder BYTES = new LongAdder();
    private static final LongAdder DOWNLOADED = new LongAdder();
    private static final Map<Fallback, LongAdder> FALLBACKS = new EnumMap<>(Fallback.class);

    static {
        for (Fallback reason : Fallback.values()) {
            FALLBACKS.put(reason, new LongAdder());
        }
    }

    public static Map<String, Long> counters()
    {
        Map<String, Long> result = new TreeMap<>();
        result.putAll(CudfStripeCache.counters());
        result.put("splitRetries", CudfBatchRetry.splits.sum());
        result.put("splits", SPLITS.sum());
        result.put("stripes", STRIPES.sum());
        result.put("rows", ROWS.sum());
        result.put("pruned", PRUNED.sum());
        result.put("dynamicUpdates", DYNAMIC_UPDATES.sum());
        result.put("bytes", BYTES.sum());
        result.put("downloaded", DOWNLOADED.sum());
        FALLBACKS.forEach((reason, counter) -> result.put("fallback." + reason.name().toLowerCase(ENGLISH), counter.sum()));
        return result;
    }

    // Benchmark harness only, between queries when no scans are active.
    public static void resetCounters()
    {
        List.of(SPLITS, STRIPES, ROWS, PRUNED, DYNAMIC_UPDATES, BYTES, DOWNLOADED).forEach(LongAdder::reset);
        FALLBACKS.values().forEach(LongAdder::reset);
        CudfStripeCache.resetCounters();
        CudfBatchRetry.splits.reset();
    }

    @Override
    public boolean enabled(ConnectorSession session)
    {
        if (!(session instanceof FullConnectorSession fullSession)) {
            return false;
        }
        var mode = getRapidsMode(fullSession.getSession());
        return mode == AUTO || mode == STRICT;
    }

    @Override
    public void fallback(Fallback reason)
    {
        FALLBACKS.get(reason).increment();
    }

    @Override
    public Optional<ConnectorPageSource> create(
            ConnectorSession session,
            OrcDataSource source,
            long start,
            long length,
            List<OrcColumn> columns,
            List<Type> types,
            List<Domain> domains,
            LongPredicate includeStripe,
            MemoryContext memoryContext)
            throws IOException
    {
        for (int i = 0; i < columns.size(); i++) {
            if (!supports(columns.get(i).getColumnType(), types.get(i))) {
                fallback(Fallback.TYPE);
                return Optional.empty();
            }
        }
        if (!new CudfBackend().available()) {
            fallback(Fallback.DEVICE);
            return Optional.empty();
        }

        OrcStripePlan.Input input = new OrcStripePlan.Input(source.getEstimatedSize(), (offset, target) -> {
            while (target.hasRemaining()) {
                int count = Math.min(READ_BYTES, target.remaining());
                target.put(source.readFully(offset, count).toByteBuffer());
                offset += count;
            }
        });
        GpuOrcReader reader;
        try {
            reader = new GpuOrcReader(input, source, start, length, columns.stream().map(OrcColumn::getColumnName).toList(), BATCH_BYTES, includeStripe);
        }
        catch (UnsupportedOperationException _) {
            fallback(Fallback.LAYOUT);
            return Optional.empty();
        }
        if (reader.usesHostDecompression()) {
            fallback(Fallback.ZSTD);
            if (getRapidsMode(((FullConnectorSession) session).getSession()) == STRICT) {
                reader.close();
                throw new TrinoException(NOT_SUPPORTED, "RAPIDS STRICT requires device decompression but ZSTD ORC needs host decompression");
            }
        }
        reader.withStripeLoader((image, decode) -> {
            Optional<String> key = CudfStripeCache.key(image);
            Optional<Table> hit = key.flatMap(CudfStripeCache::get);
            if (hit.isPresent()) {
                return hit.orElseThrow();
            }
            Table decoded = CudfStripeCache.decode(decode);
            try {
                key.ifPresent(value -> CudfStripeCache.put(value, decoded));
                return decoded;
            }
            catch (Throwable failure) {
                try (decoded) {
                    throw failure;
                }
            }
        });
        return Optional.of(new PageSource(reader, source, List.copyOf(types), List.copyOf(domains), memoryContext));
    }

    static boolean supports(OrcType physical, Type type)
    {
        return switch (physical.getOrcTypeKind()) {
            case INT -> type.equals(INTEGER);
            case LONG -> type.equals(BIGINT);
            case DATE -> type.equals(DATE);
            case STRING -> type instanceof VarcharType varchar && varchar.isUnbounded();
            case VARCHAR -> type instanceof VarcharType varchar && physical.getLength().equals(varchar.getLength());
            case CHAR -> type instanceof CharType character && physical.getLength().orElse(-1) == character.getLength();
            case DECIMAL -> type instanceof DecimalType decimal && decimal.isShort() &&
                    physical.getPrecision().orElse(-1) == decimal.getPrecision() && physical.getScale().orElse(-1) == decimal.getScale();
            default -> false;
        };
    }

    private static final class PageSource
            implements DynamicPageSource
    {
        private final GpuOrcReader reader;
        private final OrcDataSource source;
        private final List<Type> types;
        private final List<Domain> originalDomains;
        private List<Domain> activeDomains;
        private CudfDomainFilter filter;
        private Supplier<TupleDomain<Integer>> currentPredicate = TupleDomain::all;
        private TupleDomain<Integer> previousPredicate = TupleDomain.all();
        private final MemoryContext memoryContext;
        private final long reservedBytes;
        private long completedRows;
        private boolean closed;

        private PageSource(GpuOrcReader reader, OrcDataSource source, List<Type> types, List<Domain> domains, MemoryContext memoryContext)
        {
            this.reader = reader;
            this.source = source;
            this.types = types;
            originalDomains = domains;
            activeDomains = domains;
            filter = CudfDomainFilter.compile(types, domains);
            this.memoryContext = memoryContext;
            reservedBytes = reader.metadataSize() + READ_BYTES;
            memoryContext.setBytes(reservedBytes);
            SPLITS.increment();
            STRIPES.add(reader.stripeCount());
        }

        @Override
        public void setDynamicFilter(Supplier<TupleDomain<Integer>> currentPredicate)
        {
            this.currentPredicate = currentPredicate;
        }

        private boolean refreshFilter()
        {
            TupleDomain<Integer> predicate = currentPredicate.get();
            if (predicate.equals(previousPredicate)) {
                return true;
            }
            if (predicate.isNone()) {
                DYNAMIC_UPDATES.increment();
                return false;
            }
            previousPredicate = predicate;
            List<Domain> narrowed = CudfDomainFilter.narrow(types, originalDomains, predicate);
            if (!narrowed.equals(activeDomains)) {
                activeDomains = narrowed;
                filter = CudfDomainFilter.compile(types, narrowed);
                DYNAMIC_UPDATES.increment();
            }
            return true;
        }

        @Override
        public long getCompletedBytes()
        {
            return source.getReadBytes();
        }

        @Override
        public OptionalLong getCompletedPositions()
        {
            return OptionalLong.of(completedRows);
        }

        @Override
        public long getReadTimeNanos()
        {
            return source.getReadTimeNanos();
        }

        @Override
        public Metrics getMetrics()
        {
            return source.getMetrics();
        }

        @Override
        public boolean isFinished()
        {
            return closed;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            if (closed) {
                return null;
            }
            try {
                Optional<Table> chunk = reader.next(bytes -> memoryContext.setBytes(reservedBytes + bytes));
                if (chunk.isEmpty()) {
                    close();
                    return null;
                }
                try (Table input = chunk.orElseThrow()) {
                    memoryContext.setBytes(reservedBytes + reader.bufferSize() + input.getDeviceMemorySize());
                    completedRows += input.getRowCount();
                    ROWS.add(input.getRowCount());
                    // A filter may have arrived while the projected ORC stripes were decoded.
                    if (!refreshFilter()) {
                        PRUNED.add(input.getRowCount());
                        close();
                        return null;
                    }
                    Table table = filter.filter(input);
                    try (Table filtered = table == input ? null : table) {
                        PRUNED.add(input.getRowCount() - table.getRowCount());
                        if (table.getRowCount() == 0) {
                            memoryContext.setBytes(reservedBytes + reader.bufferSize());
                            return null;
                        }
                        if (RapidsScan.active()) {
                            return RapidsScan.retain(new CudfScanBatch(table, types, () -> memoryContext.setBytes(reservedBytes + reader.bufferSize())));
                        }
                        Page page = downloadAndCount(table, types);
                        memoryContext.setBytes(reservedBytes + reader.bufferSize());
                        return SourcePage.create(page);
                    }
                }
            }
            catch (IOException | RuntimeException failure) {
                try {
                    close();
                }
                catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                if (failure instanceof TrinoException trinoException) {
                    throw trinoException;
                }
                throw new TrinoException(HIVE_CURSOR_ERROR, "GPU ORC read failed for " + source.getId(), failure);
            }
        }

        @Override
        public void close()
                throws IOException
        {
            if (!closed) {
                closed = true;
                BYTES.add(getCompletedBytes());
                try (reader) {
                    memoryContext.setBytes(0);
                }
            }
        }
    }

    static Page downloadAndCount(Table table, List<Type> types)
    {
        DOWNLOADED.add(table.getDeviceMemorySize());
        return download(table, types);
    }

    private static Page download(Table table, List<Type> types)
    {
        Block[] blocks = new Block[types.size()];
        for (int column = 0; column < types.size(); column++) {
            try (HostColumnVector host = table.getColumn(column).copyToHost()) {
                blocks[column] = block(host, types.get(column));
            }
        }
        return new Page(toIntExact(table.getRowCount()), blocks);
    }

    static Block block(HostColumnVector host, Type type)
    {
        int rows = toIntExact(host.getRowCount());
        if (rows == 0) {
            return type.createBlockBuilder(null, 0).build();
        }
        DType actual = host.getType();
        if ((type.equals(INTEGER) && actual.equals(DType.INT32)) || (type.equals(DATE) && actual.equals(DType.TIMESTAMP_DAYS))) {
            int[] data = new int[rows];
            host.getData().getInts(data, 0, 0, rows);
            return new IntArrayBlock(rows, validity(host, rows), data);
        }
        if (type instanceof DecimalType decimal && decimal.isShort() && actual.equals(DType.create(DType.DTypeEnum.DECIMAL32, -decimal.getScale()))) {
            int[] values = new int[rows];
            host.getData().getInts(values, 0, 0, rows);
            long[] data = new long[rows];
            for (int row = 0; row < rows; row++) {
                data[row] = values[row];
            }
            return new LongArrayBlock(rows, validity(host, rows), data);
        }
        if ((type.equals(BIGINT) && actual.equals(DType.INT64)) ||
                (type instanceof DecimalType decimal && decimal.isShort() && actual.equals(DType.create(DType.DTypeEnum.DECIMAL64, -decimal.getScale())))) {
            long[] data = new long[rows];
            host.getData().getLongs(data, 0, 0, rows);
            return new LongArrayBlock(rows, validity(host, rows), data);
        }
        if ((type instanceof CharType || type instanceof VarcharType) && actual.equals(DType.STRING)) {
            var builder = type.createBlockBuilder(null, rows);
            for (int row = 0; row < rows; row++) {
                if (host.isNull(row)) {
                    builder.appendNull();
                    continue;
                }
                var value = Slices.wrappedBuffer(host.getUTF8(row));
                type.writeSlice(builder, type instanceof CharType ? truncateToLengthAndTrimSpaces(value, type) : truncateToLength(value, type));
            }
            return builder.build();
        }
        throw new IllegalStateException("Unexpected cuDF ORC type " + actual + " for " + type);
    }

    private static Optional<long[]> validity(HostColumnVector column, int rows)
    {
        if (!column.hasNulls()) {
            return Optional.empty();
        }
        // Both cuDF and Trino represent a valid value by a set bit at the same offset.
        long[] valid = new long[Bitmap.wordsForBits(rows)];
        column.getValidity().getLongs(valid, 0, 0, valid.length);
        return Optional.of(valid);
    }
}
