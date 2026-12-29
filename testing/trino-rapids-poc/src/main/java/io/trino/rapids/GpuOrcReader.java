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

import ai.rapids.cudf.ColumnVector;
import ai.rapids.cudf.HostMemoryBuffer;
import ai.rapids.cudf.ORCChunkedReader;
import ai.rapids.cudf.ORCOptions;
import ai.rapids.cudf.Table;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.function.LongConsumer;
import java.util.function.LongPredicate;

import static java.lang.Math.toIntExact;
import static java.nio.file.StandardOpenOption.READ;
import static java.util.Objects.requireNonNull;

/// Reads an authorized, local Hive file in bounded batches of projected ORC stripes.
/// The caller must validate Hive column mappings, coercions, ACID and split semantics first.
/// Only unsupported layouts reported by open() may fall back to a CPU reader.
/// Device tables returned by next() belong to the caller and must each be closed.
public final class GpuOrcReader
        implements AutoCloseable
{
    @FunctionalInterface
    interface Decode
    {
        Table read()
                throws IOException;
    }

    @FunctionalInterface
    interface StripeLoader
    {
        // The returned table belongs to the reader. A cache must retain a separate reference.
        Table load(OrcStripePlan.Image image, Decode decode)
                throws IOException;
    }

    private final OrcStripePlan.Input file;
    private final Closeable resource;
    private final OrcStripePlan plan;
    private final long batchBytes;
    private final int columnCount;
    private final boolean deviceZstd;
    private boolean closed;
    private int nextStripe;
    private long inputBytes;
    private long remainingRows;
    private HostMemoryBuffer buffer;
    private ORCChunkedReader reader;
    private StripeLoader stripeLoader = (_, decode) -> decode.read();
    private Table decoded;
    private int decodedPosition;

    public static GpuOrcReader open(Path path, long splitOffset, long splitLength, List<String> columns, long batchBytes)
            throws IOException
    {
        return open(path, splitOffset, splitLength, columns, batchBytes, true);
    }

    static GpuOrcReader open(Path path, long splitOffset, long splitLength, List<String> columns, long batchBytes, boolean preferDeviceZstd)
            throws IOException
    {
        if (batchBytes <= 0) {
            throw new IllegalArgumentException("batchBytes must be positive");
        }
        FileChannel file = FileChannel.open(path, READ);
        try {
            return new GpuOrcReader(OrcStripePlan.Input.from(file), file, splitOffset, splitLength, columns, batchBytes, _ -> true, preferDeviceZstd);
        }
        catch (Throwable failure) {
            try {
                file.close();
            }
            catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    GpuOrcReader(OrcStripePlan.Input file, Closeable resource, long splitOffset, long splitLength, List<String> columns, long batchBytes)
            throws IOException
    {
        this(file, resource, splitOffset, splitLength, columns, batchBytes, _ -> true);
    }

    GpuOrcReader(OrcStripePlan.Input file, Closeable resource, long splitOffset, long splitLength, List<String> columns, long batchBytes, LongPredicate includeStripe)
            throws IOException
    {
        this(file, resource, splitOffset, splitLength, columns, batchBytes, includeStripe, true);
    }

    private GpuOrcReader(OrcStripePlan.Input file, Closeable resource, long splitOffset, long splitLength, List<String> columns, long batchBytes, LongPredicate includeStripe, boolean preferDeviceZstd)
            throws IOException
    {
        this.file = file;
        this.resource = resource;
        this.plan = OrcStripePlan.plan(file, splitOffset, splitLength, List.copyOf(columns), includeStripe);
        this.batchBytes = batchBytes;
        deviceZstd = preferDeviceZstd && plan.supportsDeviceZstd();
        columnCount = columns.size();
        inputBytes = plan.metadataBytes();
    }

    GpuOrcReader withStripeLoader(StripeLoader stripeLoader)
    {
        this.stripeLoader = requireNonNull(stripeLoader, "stripeLoader is null");
        return this;
    }

    long metadataSize()
    {
        return plan.stripes().stream().mapToLong(stripe -> stripe.streams().getSerializedSize() + 32L * stripe.ranges().size()).sum();
    }

    long bufferSize()
    {
        if (decoded != null) {
            return decoded.getDeviceMemorySize();
        }
        return buffer == null ? 0 : buffer.getLength();
    }

    public boolean usesHostDecompression()
    {
        return plan.zstd() && !deviceZstd;
    }

    public int stripeCount()
    {
        return plan.stripes().size();
    }

    public long rowCount()
    {
        return plan.stripes().stream().mapToLong(OrcStripePlan.Stripe::rows).sum();
    }

    public long inputBytes()
    {
        return inputBytes;
    }

    public Optional<Table> next()
            throws IOException
    {
        return next(_ -> {});
    }

    Optional<Table> next(LongConsumer reserve)
            throws IOException
    {
        if (closed) {
            throw new IllegalStateException("ORC reader closed");
        }
        try {
            return readNext(reserve);
        }
        catch (Throwable failure) {
            try {
                close();
            }
            catch (Throwable cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private Optional<Table> readNext(LongConsumer reserve)
            throws IOException
    {
        while (true) {
            if (decoded != null) {
                return Optional.of(nextSlice());
            }
            if (reader == null) {
                if (nextStripe == stripeCount()) {
                    return Optional.empty();
                }
                int end = usesHostDecompression() ? nextStripe : plan.batchEnd(nextStripe);
                if (end > nextStripe) {
                    openBatch(plan.stripes().subList(nextStripe, end), reserve);
                    nextStripe = end;
                    continue;
                }
                openChunked(plan.stripes().get(nextStripe++), reserve);
            }
            if (reader.hasNext()) {
                Table chunk = reader.readChunk();
                if (chunk != null) {
                    remainingRows -= chunk.getRowCount();
                    if (remainingRows < 0 || chunk.getNumberOfColumns() != columnCount) {
                        chunk.close();
                        throw new IOException("cuDF chunk does not match ORC stripe dimensions");
                    }
                    if (chunk.getRowCount() > 0) {
                        return Optional.of(chunk);
                    }
                    chunk.close();
                }
            }
            if (remainingRows != 0) {
                throw new IOException("cuDF ended before all ORC stripe rows were returned");
            }
            closeStripe();
        }
    }

    private ORCOptions options()
    {
        return ORCOptions.builder()
                .withNumPyTypes(false)
                .decimal128Column(plan.decimal128Columns().toArray(String[]::new))
                .build();
    }

    private void openBatch(List<OrcStripePlan.Stripe> stripes, LongConsumer reserve)
            throws IOException
    {
        OrcStripePlan.Image image = OrcStripePlan.Image.read(file, stripes, reserve, deviceZstd);
        inputBytes += stripes.stream().mapToLong(OrcStripePlan.Stripe::inputBytes).sum();
        decoded = stripeLoader.load(image, () -> {
            reserve.accept(2L * image.size());
            try (HostMemoryBuffer input = HostMemoryBuffer.allocate(image.size())) {
                image.write(input.asByteBuffer());
                return Table.readORC(options(), input, 0, image.size());
            }
        });
        decodedPosition = 0;
        if (decoded.getRowCount() != stripes.stream().mapToLong(OrcStripePlan.Stripe::rows).sum() || decoded.getNumberOfColumns() != columnCount) {
            throw new IOException("cuDF table does not match projected ORC stripes");
        }
    }

    private Table nextSlice()
    {
        long size = decoded.getDeviceMemorySize();
        if (size <= batchBytes) {
            Table result = decoded;
            decoded = null;
            return result;
        }
        int rows = toIntExact(decoded.getRowCount());
        int count = Math.max(1, toIntExact(batchBytes * rows / size));
        int end = Math.min(rows, decodedPosition + count);
        ColumnVector[] columns = new ColumnVector[columnCount];
        try {
            for (int i = 0; i < columnCount; i++) {
                columns[i] = decoded.getColumn(i).subVector(decodedPosition, end);
            }
            decodedPosition = end;
            if (end == rows) {
                closeStripe();
            }
            return new Table(columns);
        }
        finally {
            for (ColumnVector column : columns) {
                if (column != null) {
                    column.close();
                }
            }
        }
    }

    private void openChunked(OrcStripePlan.Stripe stripe, LongConsumer reserve)
            throws IOException
    {
        OrcStripePlan.Image image = stripe.read(file, reserve, deviceZstd);
        // The in-memory image and the native host buffer coexist while copying.
        reserve.accept(2L * image.size());
        buffer = HostMemoryBuffer.allocate(image.size());
        image.write(buffer.asByteBuffer());
        inputBytes += stripe.inputBytes();
        remainingRows = stripe.rows();
        reader = new ORCChunkedReader(batchBytes, batchBytes, options(), buffer, 0, image.size());
    }

    private void closeStripe()
    {
        // The native reader borrows the buffer until it has been closed.
        try (HostMemoryBuffer ignoredBuffer = buffer;
                ORCChunkedReader ignoredReader = reader;
                Table ignoredTable = decoded) {
            buffer = null;
            reader = null;
            decoded = null;
        }
    }

    @Override
    public void close()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;
        try (resource) {
            closeStripe();
        }
    }
}
