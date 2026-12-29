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

import ai.rapids.cudf.Cuda;
import ai.rapids.cudf.HostMemoryBuffer;
import ai.rapids.cudf.ORCChunkedReader;
import ai.rapids.cudf.ORCOptions;
import ai.rapids.cudf.Rmm;
import ai.rapids.cudf.Table;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static java.util.concurrent.TimeUnit.SECONDS;

/// Time a single trusted local file, including the projected reads, buffer copies, and GPU decode.
/// Use OrcDeviceCheck to verify the selected values independently before timing.
public final class OrcDecodeBenchmark
{
    private static final long BATCH_BYTES = 16L << 20;
    private static final ORCOptions OPTIONS = ORCOptions.builder().withNumPyTypes(false).build();

    private OrcDecodeBenchmark() {}

    private enum Mode
    {
        CHUNKED, TABLE, BATCHED
    }

    public static void main(String[] args)
            throws Exception
    {
        if (args.length != 3 || !new CudfBackend().available()) {
            throw new IllegalArgumentException("Usage on GPU: OrcDecodeBenchmark file first,second iterations");
        }

        Path path = Path.of(args[0]);
        List<String> columns = List.of(args[1].split(","));
        int iterations = Integer.parseInt(args[2]);
        long expected;
        try (GpuOrcReader reader = GpuOrcReader.open(path, 0, Files.size(path), columns, BATCH_BYTES)) {
            if (reader.usesHostDecompression()) {
                throw new IllegalArgumentException("Expected device-decodable ORC");
            }
            expected = reader.rowCount();
        }
        System.out.println("mode,threads,iterations,rows,seconds,million_rows_per_second,peak_device_bytes");
        try (ExecutorService executor = Executors.newFixedThreadPool(16)) {
            for (Mode mode : Mode.values()) {
                if (read(path, columns, mode) != expected) {
                    throw new AssertionError("Incorrect warm-up row count");
                }
                for (int threads : List.of(1, 2, 4, 16)) {
                    var ready = new CyclicBarrier(threads + 1);
                    List<Future<Long>> futures = new ArrayList<>();
                    for (int worker = 0; worker < threads; worker++) {
                        futures.add(executor.submit(() -> {
                            Cuda.setDevice(0);
                            ready.await(30, SECONDS);
                            long rows = 0;
                            for (int iteration = 0; iteration < iterations; iteration++) {
                                rows += read(path, columns, mode);
                            }
                            Cuda.DEFAULT_STREAM.sync();
                            return rows;
                        }));
                    }
                    Rmm.resetScopedMaximumBytesAllocated();
                    long start = System.nanoTime();
                    ready.await(30, SECONDS);
                    long rows = 0;
                    for (Future<Long> future : futures) {
                        rows += future.get();
                    }
                    double seconds = (System.nanoTime() - start) / 1e9;
                    if (rows != expected * threads * iterations) {
                        throw new AssertionError("Incorrect row count");
                    }
                    System.out.printf("%s,%d,%d,%d,%.4f,%.2f,%d%n", mode, threads, iterations, rows, seconds, rows / seconds / 1e6, Rmm.getScopedMaximumBytesAllocated());
                }
            }
        }
    }

    private static long read(Path path, List<String> columns, Mode mode)
            throws IOException
    {
        long rows = 0;
        if (mode == Mode.BATCHED) {
            try (GpuOrcReader reader = GpuOrcReader.open(path, 0, Files.size(path), columns, BATCH_BYTES)) {
                for (var chunk = reader.next(); chunk.isPresent(); chunk = reader.next()) {
                    try (Table table = chunk.orElseThrow()) {
                        rows += table.getRowCount();
                    }
                }
            }
            return rows;
        }

        try (FileChannel file = FileChannel.open(path)) {
            var input = OrcStripePlan.Input.from(file);
            OrcStripePlan plan = OrcStripePlan.plan(input, 0, file.size(), columns);
            for (var stripe : plan.stripes()) {
                OrcStripePlan.Image image = stripe.read(input, _ -> {}, plan.supportsDeviceZstd());
                try (var buffer = HostMemoryBuffer.allocate(image.size())) {
                    image.write(buffer.asByteBuffer());
                    if (mode == Mode.TABLE) {
                        try (Table table = Table.readORC(OPTIONS, buffer, 0, image.size())) {
                            rows += table.getRowCount();
                        }
                    }
                    else {
                        try (var reader = new ORCChunkedReader(BATCH_BYTES, BATCH_BYTES, OPTIONS, buffer, 0, image.size())) {
                            while (reader.hasNext()) {
                                try (Table table = reader.readChunk()) {
                                    if (table != null) {
                                        rows += table.getRowCount();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        return rows;
    }
}
