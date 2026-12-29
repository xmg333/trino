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

import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.Table;
import io.airlift.compress.v3.zstd.ZstdCompressor;
import org.apache.orc.OrcProto.ColumnEncoding;
import org.apache.orc.OrcProto.CompressionKind;
import org.apache.orc.OrcProto.Footer;
import org.apache.orc.OrcProto.PostScript;
import org.apache.orc.OrcProto.Stream;
import org.apache.orc.OrcProto.StripeFooter;
import org.apache.orc.OrcProto.StripeInformation;
import org.apache.orc.OrcProto.Type;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.apache.orc.OrcProto.CompressionKind.NONE;
import static org.apache.orc.OrcProto.CompressionKind.ZSTD;

/// Run with "plan" for CPU-only tests or "gpu" for a device round-trip.
/// An additional path and comma-separated physical column names exercise a real ORC file.
public final class OrcSmoke
{
    private static final List<String> PROJECTION = List.of("last", "first");
    private static final int BATCH_BYTES = 32 << 20;

    private OrcSmoke() {}

    public static void main(String[] args)
            throws Exception
    {
        if ((args.length != 1 && args.length != 3) || !List.of("plan", "gpu").contains(args[0])) {
            throw new IllegalArgumentException("Usage: OrcSmoke plan|gpu [orc-file first,second]");
        }
        boolean gpu = args[0].equals("gpu");
        Path file = Files.createTempFile("trino-gpu-orc", ".orc");
        try {
            for (CompressionKind compression : List.of(NONE, ZSTD)) {
                Files.write(file, fixture(compression, 4096));
                testSplit(file);
                testProjection(file, false);
                if (gpu) {
                    scan(file, PROJECTION, true);
                }
            }
            Files.write(file, fixture(ZSTD, 256 << 10));
            testProjection(file, true);
            if (gpu) {
                scan(file, PROJECTION, true);
            }
            Files.write(file, fixture(CompressionKind.SNAPPY, 4096));
            expectUnsupported(file, PROJECTION);
        }
        finally {
            Files.deleteIfExists(file);
        }
        if (args.length == 3) {
            Path input = Path.of(args[1]);
            List<String> columns = List.of(args[2].split(","));
            if (gpu) {
                scan(input, columns, false);
            }
            else {
                try (GpuOrcReader reader = GpuOrcReader.open(input, 0, Files.size(input), columns, BATCH_BYTES)) {
                    System.out.printf("ORC rows=%d stripes=%d metadata=%d%n", reader.rowCount(), reader.stripeCount(), reader.inputBytes());
                }
            }
        }
        System.out.println("PASS ORC " + args[0]);
    }

    private static void testSplit(Path file)
            throws Exception
    {
        long size = Files.size(file);
        try (GpuOrcReader empty = GpuOrcReader.open(file, 0, 3, PROJECTION, BATCH_BYTES);
                GpuOrcReader first = GpuOrcReader.open(file, 3, 1, PROJECTION, BATCH_BYTES);
                GpuOrcReader second = GpuOrcReader.open(file, 4, size - 4, PROJECTION, BATCH_BYTES)) {
            if (empty.next().isPresent() || first.rowCount() != 3 || first.stripeCount() != 1 || second.rowCount() != 3 || second.stripeCount() != 1) {
                throw new AssertionError("Incorrect stripe ownership");
            }
        }
        expectUnsupported(file, List.of("missing"));
        expectUnsupported(file, List.of("first", "first"));
        expectUnsupported(file, List.of());
    }

    private static void expectUnsupported(Path file, List<String> columns)
            throws Exception
    {
        try (GpuOrcReader ignored = GpuOrcReader.open(file, 0, Files.size(file), columns, BATCH_BYTES)) {
            throw new AssertionError("Unsupported ORC input accepted");
        }
        catch (UnsupportedOperationException expected) {
            // This must happen before allocating any CUDA resources.
        }
    }

    private static void testProjection(Path file, boolean deviceZstd)
            throws Exception
    {
        try (FileChannel channel = FileChannel.open(file)) {
            OrcStripePlan.Input input = OrcStripePlan.Input.from(channel);
            OrcStripePlan plan = OrcStripePlan.plan(input, 0, channel.size(), PROJECTION);
            if (plan.supportsDeviceZstd() != deviceZstd) {
                throw new AssertionError("Incorrect ORC decompression selection");
            }
            OrcStripePlan pruned = OrcStripePlan.plan(input, 0, channel.size(), PROJECTION, offset -> offset != 3);
            if (pruned.stripes().size() != 1 || !pruned.stripes().getFirst().ranges().equals(plan.stripes().getLast().ranges())) {
                throw new AssertionError("Incorrect ORC stripe pruning");
            }
            if (!OrcStripePlan.plan(input, 0, channel.size(), PROJECTION, _ -> false).stripes().isEmpty()) {
                throw new AssertionError("File statistics excluded every stripe");
            }
            for (OrcStripePlan.Stripe stripe : plan.stripes()) {
                if (stripe.ranges().size() != 2) {
                    throw new AssertionError("Unrequested stream retained");
                }
                OrcStripePlan.Image image = stripe.read(input, _ -> {}, deviceZstd);
                ByteBuffer buffer = ByteBuffer.allocate(image.size());
                image.write(buffer);
                if (deviceZstd) {
                    verifyCompressedStreams(input, stripe, buffer.array());
                }
                Path projected = Files.createTempFile("projected", ".orc");
                try {
                    Files.write(projected, buffer.array());
                    try (GpuOrcReader reader = GpuOrcReader.open(projected, 0, image.size(), PROJECTION, BATCH_BYTES)) {
                        if (reader.rowCount() != 3 || reader.stripeCount() != 1) {
                            throw new AssertionError("Incorrect projected footer");
                        }
                    }
                    expectUnsupported(projected, List.of("skip"));
                }
                finally {
                    Files.deleteIfExists(projected);
                }
            }
        }
    }

    private static void verifyCompressedStreams(OrcStripePlan.Input input, OrcStripePlan.Stripe stripe, byte[] image)
            throws Exception
    {
        int end = image.length - 1;
        int start = end - Byte.toUnsignedInt(image[end]);
        PostScript post = PostScript.parseFrom(Arrays.copyOfRange(image, start, end));
        if (post.getCompression() != ZSTD || post.getCompressionBlockSize() != 512 << 10) {
            throw new AssertionError("Incorrect projected ZSTD block bound");
        }
        int position = 3;
        for (OrcStripePlan.Range range : stripe.ranges()) {
            byte[] original = new byte[range.length()];
            input.reader().readFully(range.offset(), ByteBuffer.wrap(original));
            if (!Arrays.equals(original, 0, original.length, image, position, position + original.length)) {
                throw new AssertionError("Compressed stream changed in transit");
            }
            position += original.length;
        }
    }

    private static void scan(Path file, List<String> columns, boolean verifyValues)
            throws Exception
    {
        try (GpuOrcReader reader = GpuOrcReader.open(file, 0, Files.size(file), columns, BATCH_BYTES)) {
            long rows = 0;
            for (var chunk = reader.next(); chunk.isPresent(); chunk = reader.next()) {
                try (Table table = chunk.orElseThrow()) {
                    if (table.getNumberOfColumns() != columns.size()) {
                        throw new AssertionError("Incorrect projected column count");
                    }
                    if (rows == 0) {
                        for (int i = 0; i < columns.size(); i++) {
                            System.out.printf("ORC column=%s cuDF=%s%n", columns.get(i), table.getColumn(i).getType());
                        }
                    }
                    if (verifyValues) {
                        try (HostColumnVector last = table.getColumn(0).copyToHost();
                                HostColumnVector first = table.getColumn(1).copyToHost()) {
                            for (int i = 0; i < table.getRowCount(); i++) {
                                if (first.getInt(i) != rows + i || last.getInt(i) != 20 + rows + i) {
                                    throw new AssertionError("Incorrect ORC projection or row order");
                                }
                            }
                        }
                    }
                    rows += table.getRowCount();
                }
            }
            if (rows != reader.rowCount() || reader.next().isPresent()) {
                throw new AssertionError("Incorrect ORC row count");
            }
            System.out.printf("ORC rows=%d stripes=%d bytes=%d%n", rows, reader.stripeCount(), reader.inputBytes());
        }
    }

    // A flat three-column ORC file. A direct RLEv1 run encodes three consecutive signed integers.
    private static byte[] fixture(CompressionKind compression, int blockSize)
    {
        ByteArrayOutputStream file = new ByteArrayOutputStream();
        file.writeBytes(new byte[] {'O', 'R', 'C'});
        Footer.Builder footer = Footer.newBuilder().setHeaderLength(3).setNumberOfRows(6).setWriter(4)
                .addTypes(Type.newBuilder().setKind(Type.Kind.STRUCT)
                        .addAllFieldNames(List.of("first", "skip", "last")).addAllSubtypes(List.of(1, 2, 3)));
        for (int i = 0; i < 3; i++) {
            footer.addTypes(Type.newBuilder().setKind(Type.Kind.INT));
        }
        for (int start : List.of(0, 3)) {
            int offset = file.size();
            StripeFooter.Builder stripe = StripeFooter.newBuilder().addColumns(ColumnEncoding.newBuilder().setKind(ColumnEncoding.Kind.DIRECT));
            for (int column = 1; column <= 3; column++) {
                byte[] run = encode(compression, new byte[] {0, 1, (byte) (2 * (start + (column - 1) * 10))});
                file.writeBytes(run);
                stripe.addStreams(Stream.newBuilder().setColumn(column).setKind(Stream.Kind.DATA).setLength(run.length));
                stripe.addColumns(ColumnEncoding.newBuilder().setKind(ColumnEncoding.Kind.DIRECT));
            }
            byte[] stripeFooter = encode(compression, stripe.build().toByteArray());
            footer.addStripes(StripeInformation.newBuilder().setOffset(offset).setIndexLength(0)
                    .setDataLength(file.size() - offset).setFooterLength(stripeFooter.length).setNumberOfRows(3));
            file.writeBytes(stripeFooter);
        }
        byte[] footerBytes = encode(compression, footer.setContentLength(file.size() - 3).build().toByteArray());
        file.writeBytes(footerBytes);
        byte[] post = PostScript.newBuilder().setMagic("ORC").setFooterLength(footerBytes.length).setCompression(compression)
                .setCompressionBlockSize(blockSize).setWriterVersion(6).addVersion(0).addVersion(12).build().toByteArray();
        file.writeBytes(post);
        file.write(post.length);
        return file.toByteArray();
    }

    private static byte[] encode(CompressionKind compression, byte[] data)
    {
        if (compression != ZSTD) {
            return data;
        }
        ZstdCompressor compressor = ZstdCompressor.create();
        byte[] encoded = new byte[compressor.maxCompressedLength(data.length)];
        int length = compressor.compress(data, 0, data.length, encoded, 0, encoded.length);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        output.write(length << 1);
        output.write(length >>> 7);
        output.write(length >>> 15);
        output.write(encoded, 0, length);
        return output.toByteArray();
    }
}
