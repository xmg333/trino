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

import io.airlift.compress.v3.MalformedInputException;
import io.airlift.compress.v3.zstd.ZstdDecompressor;
import org.apache.orc.OrcProto.Footer;
import org.apache.orc.OrcProto.PostScript;
import org.apache.orc.OrcProto.Stream;
import org.apache.orc.OrcProto.StripeFooter;
import org.apache.orc.OrcProto.StripeInformation;
import org.apache.orc.OrcProto.Type;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.function.LongConsumer;
import java.util.function.LongPredicate;

import static java.lang.Math.addExact;
import static java.lang.Math.toIntExact;
import static org.apache.orc.OrcProto.CompressionKind.NONE;
import static org.apache.orc.OrcProto.CompressionKind.ZSTD;
import static org.apache.orc.OrcProto.Type.Kind.DECIMAL;
import static org.apache.orc.OrcProto.Type.Kind.STRUCT;

// The cuDF Java chunked reader accepts a complete ORC file in one host buffer.
// The SF100 ZSTD files can produce silently incorrect integer values in cuDF's ORC
// decompressor at the original compression block size. Never rewrite the source file.
record OrcStripePlan(List<Stripe> stripes, List<String> decimal128Columns, long metadataBytes, boolean zstd, boolean supportsDeviceZstd)
{
    private static final byte[] MAGIC = {'O', 'R', 'C'};
    private static final int MAX_METADATA_BYTES = 16 << 20;
    private static final int MAX_INPUT_BYTES = 256 << 20;
    private static final int MAX_COMPRESSION_BLOCK_BYTES = (1 << 23) - 1;
    private static final int DEVICE_BLOCK_BYTES = 512 << 10;
    private static final long MAX_DEVICE_TABLE_BYTES = 256L << 20;
    private static final long MAX_BATCH_INPUT_BYTES = 96L << 20;

    @FunctionalInterface
    interface Read
    {
        void readFully(long offset, ByteBuffer target)
                throws IOException;
    }

    record Input(long size, Read reader)
    {
        static Input from(FileChannel file)
                throws IOException
        {
            return new Input(file.size(), (offset, target) -> {
                while (target.hasRemaining()) {
                    int count = file.read(target, offset);
                    if (count <= 0) {
                        throw new EOFException("Truncated ORC file");
                    }
                    offset += count;
                }
            });
        }
    }

    record Range(long offset, int length) {}

    record Image(List<byte[]> parts, int size)
    {
        void write(ByteBuffer buffer)
        {
            parts.forEach(buffer::put);
        }

        static Image read(Input file, List<Stripe> stripes, LongConsumer reserve, boolean deviceZstd)
                throws IOException
        {
            // Index positions refer to compressed offsets. We decode whole selected stripes
            // and omit those indexes when constructing the in-memory image.
            List<byte[]> parts = new ArrayList<>();
            parts.add(MAGIC);
            Stripe first = stripes.getFirst();
            Footer.Builder footer = first.projected().toBuilder();
            long rows = 0;
            int offset = MAGIC.length;
            for (Stripe stripe : stripes) {
                StripeInformation information = stripe.append(file, offset, parts, reserve, deviceZstd);
                footer.addStripes(information);
                offset += toIntExact(information.getDataLength() + information.getFooterLength());
                rows += stripe.rows();
            }
            byte[] footerBytes = metadata(footer.setNumberOfRows(rows)
                    .setContentLength(offset - MAGIC.length)
                    .build().toByteArray(), deviceZstd);
            // ORC's block size is an upper bound. Keep headroom above the original 256 KiB
            // frames instead of passing cuDF a mixture of full and shorter compressed blocks.
            PostScript post = first.post();
            byte[] postBytes = post.toBuilder()
                    .setCompression(deviceZstd ? ZSTD : NONE)
                    .setCompressionBlockSize(deviceZstd ? DEVICE_BLOCK_BYTES : post.getCompressionBlockSize())
                    .setFooterLength(footerBytes.length)
                    .setMetadataLength(0)
                    .clearStripeStatisticsLength()
                    .build().toByteArray();
            if (postBytes.length > 255) {
                throw new IOException("Projected ORC postscript is too large");
            }
            parts.add(footerBytes);
            parts.add(postBytes);
            parts.add(new byte[] {(byte) postBytes.length});
            return new Image(List.copyOf(parts), offset + footerBytes.length + postBytes.length + 1);
        }

        private static byte[] metadata(byte[] data, boolean compressed)
        {
            if (!compressed) {
                return data;
            }
            // ORC permits raw metadata blocks within a compressed file.
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            for (int offset = 0; offset < data.length; offset += DEVICE_BLOCK_BYTES) {
                int length = Math.min(DEVICE_BLOCK_BYTES, data.length - offset);
                int header = (length << 1) | 1;
                output.write(header);
                output.write(header >>> 8);
                output.write(header >>> 16);
                output.write(data, offset, length);
            }
            return output.toByteArray();
        }
    }

    record Stripe(long rows, List<Range> ranges, PostScript post, Footer projected, StripeFooter streams, int inputBytes)
    {
        Image read(Input file, LongConsumer reserve, boolean deviceZstd)
                throws IOException
        {
            return Image.read(file, List.of(this), reserve, deviceZstd);
        }

        private StripeInformation append(Input file, int offset, List<byte[]> parts, LongConsumer reserve, boolean deviceZstd)
                throws IOException
        {
            StripeFooter.Builder output = streams.toBuilder().clearStreams();
            int bodyLength = 0;
            for (int i = 0; i < ranges.size(); i++) {
                Range range = ranges.get(i);
                long staging = (long) offset + bodyLength + range.length();
                reserve.accept(staging);
                byte[] data = new byte[range.length()];
                file.reader().readFully(range.offset(), ByteBuffer.wrap(data));
                int length;
                if (deviceZstd) {
                    parts.add(data);
                    length = data.length;
                }
                else {
                    length = decode(post, data, parts, MAX_INPUT_BYTES - bodyLength, bytes -> reserve.accept(staging + bytes));
                }
                output.addStreams(streams.getStreams(i).toBuilder().setLength(length));
                bodyLength += length;
            }
            byte[] stripeBytes = Image.metadata(output.build().toByteArray(), deviceZstd);
            parts.add(stripeBytes);
            return StripeInformation.newBuilder()
                    .setOffset(offset)
                    .setIndexLength(0)
                    .setDataLength(bodyLength)
                    .setFooterLength(stripeBytes.length)
                    .setNumberOfRows(rows)
                    .build();
        }
    }

    // Only batch projections whose complete decoded size can be bounded before allocating.
    // Include one byte per column for nulls and account for DECIMAL as at least 64 bits.
    int batchEnd(int start)
    {
        long width = 0;
        Footer schema = stripes.get(start).projected();
        for (int column = 1; column < schema.getTypesCount(); column++) {
            Type type = schema.getTypes(column);
            int bytes = switch (type.getKind()) {
                case BOOLEAN, BYTE, SHORT, INT, FLOAT, DATE -> Integer.BYTES;
                case LONG, DOUBLE -> Long.BYTES;
                case DECIMAL -> type.getPrecision() <= 18 ? Long.BYTES : 2 * Long.BYTES;
                default -> 0;
            };
            if (bytes == 0) {
                return start;
            }
            width += bytes + 1;
        }
        long remainingRows = MAX_DEVICE_TABLE_BYTES / width;
        long remainingBytes = MAX_BATCH_INPUT_BYTES;
        int end = start;
        while (end < stripes.size()) {
            Stripe stripe = stripes.get(end);
            if (stripe.rows() > remainingRows || stripe.inputBytes() > remainingBytes) {
                break;
            }
            remainingRows -= stripe.rows();
            remainingBytes -= stripe.inputBytes();
            end++;
        }
        return end;
    }

    static OrcStripePlan plan(Input file, long splitOffset, long splitLength, List<String> columns)
            throws IOException
    {
        return plan(file, splitOffset, splitLength, columns, _ -> true);
    }

    static OrcStripePlan plan(Input file, long splitOffset, long splitLength, List<String> columns, LongPredicate includeStripe)
            throws IOException
    {
        if (splitOffset < 0 || splitLength < 0) {
            throw new IllegalArgumentException("Negative ORC split range");
        }
        long size = file.size();
        if (size < 4 || !Arrays.equals(MAGIC, read(file, 0, MAGIC.length))) {
            throw new IOException("Missing ORC file header");
        }
        int postLength = Byte.toUnsignedInt(read(file, size - 1, 1)[0]);
        long postOffset = size - 1 - postLength;
        PostScript post = PostScript.parseFrom(read(file, postOffset, postLength));
        if (post.hasMagic() && !post.getMagic().equals("ORC")) {
            throw new IOException("Invalid ORC postscript");
        }
        if (!post.hasCompression() || (post.getCompression() != NONE && post.getCompression() != ZSTD)) {
            throw new UnsupportedOperationException("GPU ORC requires uncompressed or ZSTD streams");
        }
        if (post.getCompression() == ZSTD && (post.getCompressionBlockSize() <= 0 || post.getCompressionBlockSize() > MAX_COMPRESSION_BLOCK_BYTES)) {
            throw new UnsupportedOperationException("Unsupported ORC compression block size");
        }
        long footerOffset = postOffset - post.getFooterLength();
        Footer footer = Footer.parseFrom(decode(post, read(file, footerOffset, post.getFooterLength())));
        if (footer.hasEncryption()) {
            throw new UnsupportedOperationException("Encrypted ORC requires the Hive reader");
        }

        List<Integer> ids = projection(footer, columns);
        List<String> decimals = new ArrayList<>();
        Type.Builder root = Type.newBuilder().setKind(STRUCT);
        for (int i = 0; i < columns.size(); i++) {
            root.addFieldNames(columns.get(i)).addSubtypes(i + 1);
            Type type = footer.getTypes(ids.get(i + 1));
            if (type.getKind() == DECIMAL && type.getPrecision() > 18) {
                decimals.add(columns.get(i));
            }
        }
        Footer.Builder projected = Footer.newBuilder().setHeaderLength(MAGIC.length).setRowIndexStride(0).addTypes(root);
        if (footer.hasCalendar()) {
            projected.setCalendar(footer.getCalendar());
        }
        if (footer.hasWriter()) {
            projected.setWriter(footer.getWriter());
        }
        ids.stream().skip(1).map(footer::getTypes).forEach(projected::addTypes);

        long metadataBytes = MAGIC.length + size - footerOffset;
        long projectedMetadata = 0;
        long end = MAGIC.length;
        long totalRows = 0;
        List<Stripe> selected = new ArrayList<>();
        for (StripeInformation stripe : footer.getStripesList()) {
            long offset = stripe.getOffset();
            long footerPosition = addExact(offset, addExact(stripe.getDataLength(), stripe.getIndexLength()));
            if (stripe.getNumberOfRows() < 0 || stripe.getIndexLength() < 0 || stripe.getDataLength() < 0 || stripe.getFooterLength() < 0 ||
                    offset < end || addExact(footerPosition, stripe.getFooterLength()) > footerOffset - post.getMetadataLength()) {
                throw new IOException("Invalid ORC stripe range");
            }
            totalRows = addExact(totalRows, stripe.getNumberOfRows());
            end = footerPosition + stripe.getFooterLength();
            // Match OrcRecordReader's half-open split ownership, even if a stripe extends past the split.
            if (offset < splitOffset || offset - splitOffset >= splitLength || stripe.getNumberOfRows() == 0 || !includeStripe.test(offset)) {
                continue;
            }
            metadataBytes += stripe.getFooterLength();
            if (metadataBytes > MAX_METADATA_BYTES) {
                throw new UnsupportedOperationException("ORC split metadata exceeds GPU reader budget");
            }
            StripeFooter stripeFooter = StripeFooter.parseFrom(decode(post, read(file, footerPosition, stripe.getFooterLength())));
            Stripe result = projectStripe(post, projected.build(), stripe, stripeFooter, ids);
            projectedMetadata += result.streams().getSerializedSize();
            if (projectedMetadata > MAX_METADATA_BYTES) {
                throw new UnsupportedOperationException("Projected ORC metadata exceeds GPU reader budget");
            }
            selected.add(result);
        }
        if (totalRows != footer.getNumberOfRows()) {
            throw new IOException("ORC stripe rows disagree with file footer");
        }
        boolean zstd = post.getCompression() == ZSTD;
        boolean supportsDeviceZstd = zstd && footer.getWriter() == 4 && post.getWriterVersion() == 6 &&
                post.getVersionList().equals(List.of(0, 12)) && post.getCompressionBlockSize() == 256 << 10;
        return new OrcStripePlan(List.copyOf(selected), List.copyOf(decimals), metadataBytes, zstd, supportsDeviceZstd);
    }

    private static List<Integer> projection(Footer footer, List<String> columns)
    {
        if (columns.isEmpty() || new HashSet<>(columns).size() != columns.size()) {
            throw new UnsupportedOperationException("GPU ORC requires a nonempty projection of distinct columns");
        }
        if (footer.getTypesCount() == 0 || footer.getTypes(0).getKind() != STRUCT) {
            throw new UnsupportedOperationException("GPU ORC requires a top-level struct");
        }
        Type root = footer.getTypes(0);
        if (root.getSubtypesCount() != root.getFieldNamesCount() || root.getSubtypesCount() + 1 != footer.getTypesCount()) {
            throw new UnsupportedOperationException("GPU ORC requires a flat schema");
        }
        List<Integer> ids = new ArrayList<>();
        ids.add(0);
        for (String column : columns) {
            int field = root.getFieldNamesList().indexOf(column);
            if (field < 0 || field != root.getFieldNamesList().lastIndexOf(column)) {
                throw new UnsupportedOperationException("Missing or ambiguous ORC column: " + column);
            }
            int id = root.getSubtypes(field);
            if (id <= 0 || id >= footer.getTypesCount() || ids.contains(id)) {
                throw new UnsupportedOperationException("Unsupported ORC type mapping");
            }
            Type type = footer.getTypes(id);
            boolean supported = type.hasKind() && switch (type.getKind()) {
                case BOOLEAN, BYTE, SHORT, INT, LONG, FLOAT, DOUBLE, STRING, VARCHAR, CHAR, DATE -> true;
                case DECIMAL -> type.getPrecision() > 0 && type.getPrecision() <= 38 && type.getScale() >= 0 && type.getScale() <= type.getPrecision();
                case BINARY, LIST, MAP, STRUCT, UNION, TIMESTAMP, TIMESTAMP_INSTANT, GEOMETRY, GEOGRAPHY -> false;
            };
            if (!supported) {
                throw new UnsupportedOperationException("Unsupported ORC type for " + column + ": " + type.getKind());
            }
            ids.add(id);
        }
        return ids;
    }

    private static Stripe projectStripe(PostScript post, Footer projected, StripeInformation stripe, StripeFooter stripeFooter, List<Integer> ids)
            throws IOException
    {
        if (stripeFooter.getEncryptionCount() != 0 || stripe.hasEncryptStripeId() || stripe.getEncryptedLocalKeysCount() != 0) {
            throw new UnsupportedOperationException("Encrypted ORC stripe");
        }
        StripeFooter.Builder output = stripeFooter.toBuilder().clearColumns().clearStreams();
        for (int id : ids) {
            if (id >= stripeFooter.getColumnsCount()) {
                throw new IOException("Missing ORC column encoding");
            }
            output.addColumns(stripeFooter.getColumns(id));
        }
        List<Range> ranges = new ArrayList<>();
        long position = 0;
        long bodyLength = 0;
        for (Stream stream : stripeFooter.getStreamsList()) {
            long length = stream.getLength();
            if (!stream.hasKind() || !stream.hasColumn() || length < 0 || stream.getColumn() < 0 || stream.getColumn() >= stripeFooter.getColumnsCount()) {
                throw new IOException("Invalid ORC stream");
            }
            int id = ids.indexOf(stream.getColumn());
            if (id >= 0 && position >= stripe.getIndexLength()) {
                bodyLength = addExact(bodyLength, length);
                if (bodyLength > MAX_INPUT_BYTES) {
                    throw new UnsupportedOperationException("Projected ORC stripe exceeds GPU host buffer budget");
                }
                ranges.add(new Range(stripe.getOffset() + position, toIntExact(length)));
                output.addStreams(stream.toBuilder().setColumn(id));
            }
            position = addExact(position, length);
        }
        if (position != stripe.getIndexLength() + stripe.getDataLength()) {
            throw new IOException("ORC stream lengths disagree with stripe footer");
        }

        return new Stripe(stripe.getNumberOfRows(), List.copyOf(ranges), post, projected, output.build(), toIntExact(bodyLength));
    }

    private static byte[] decode(PostScript post, byte[] data)
            throws IOException
    {
        List<byte[]> parts = new ArrayList<>();
        int size = decode(post, data, parts, MAX_METADATA_BYTES, _ -> {});
        ByteArrayOutputStream output = new ByteArrayOutputStream(size);
        parts.forEach(output::writeBytes);
        return output.toByteArray();
    }

    private static int decode(PostScript post, byte[] data, List<byte[]> parts, int limit, LongConsumer reserve)
            throws IOException
    {
        if (post.getCompression() == NONE) {
            parts.add(data);
            return data.length;
        }
        int blockSize = toIntExact(post.getCompressionBlockSize());
        ZstdDecompressor decompressor = ZstdDecompressor.create();
        int written = 0;
        for (int offset = 0; offset < data.length; ) {
            if (data.length - offset < 3) {
                throw new IOException("Missing ORC compression header");
            }
            int header = (data[offset] & 255) | ((data[offset + 1] & 255) << 8) | ((data[offset + 2] & 255) << 16);
            offset += 3;
            int length = header >>> 1;
            if (length == 0 || length > data.length - offset || length > blockSize) {
                throw new IOException("Invalid ORC compression chunk length");
            }
            reserve.accept((long) written + blockSize);
            byte[] chunk;
            if ((header & 1) != 0) {
                chunk = Arrays.copyOfRange(data, offset, offset + length);
            }
            else {
                try {
                    long frameSize = decompressor.getDecompressedSize(data, offset, length);
                    if (frameSize > blockSize) {
                        throw new IOException("ZSTD frame exceeds ORC block size");
                    }
                    byte[] decoded = new byte[frameSize > 0 ? toIntExact(frameSize) : blockSize];
                    int size = decompressor.decompress(data, offset, length, decoded, 0, decoded.length);
                    chunk = size == decoded.length ? decoded : Arrays.copyOf(decoded, size);
                }
                catch (MalformedInputException e) {
                    throw new IOException("Invalid ORC ZSTD stream", e);
                }
            }
            if (chunk.length > limit - written || parts.size() >= 65536) {
                throw new IOException("Decoded ORC stream exceeds the host buffer budget");
            }
            parts.add(chunk);
            written += chunk.length;
            offset += length;
        }
        return written;
    }

    private static byte[] read(Input file, long offset, long length)
            throws IOException
    {
        if (offset < 0 || length < 0 || offset > file.size() - length) {
            throw new IOException("Invalid ORC metadata range");
        }
        if (length > MAX_METADATA_BYTES) {
            throw new UnsupportedOperationException("ORC metadata exceeds GPU reader budget");
        }
        byte[] data = new byte[toIntExact(length)];
        file.reader().readFully(offset, ByteBuffer.wrap(data));
        return data;
    }
}
