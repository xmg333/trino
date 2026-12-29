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

import ai.rapids.cudf.Table;
import io.trino.orc.FileOrcDataSource;
import io.trino.orc.OrcColumn;
import io.trino.orc.OrcPredicate;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.OrcRecordReader;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import org.joda.time.DateTimeZone;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;

/// Compare all projected values and nulls to Trino's CPU ORC reader in physical row order.
/// Input files must be paths to trusted local benchmark data.
public final class OrcDeviceCheck
{
    private OrcDeviceCheck() {}

    public static void main(String[] args)
            throws IOException
    {
        if (args.length < 3 || !List.of("host", "device").contains(args[0])) {
            throw new IllegalArgumentException("Usage: OrcDeviceCheck host|device first,second file [file ...]");
        }
        if (!new CudfBackend().available()) {
            throw new IllegalStateException("GPU required");
        }
        for (String path : Arrays.copyOfRange(args, 2, args.length)) {
            check(Path.of(path), List.of(args[1].split(",")), args[0].equals("device"));
        }
    }

    private static void check(Path file, List<String> names, boolean device)
            throws IOException
    {
        OrcReaderOptions options = new OrcReaderOptions();
        try (FileOrcDataSource source = new FileOrcDataSource(file.toFile(), options);
                GpuOrcReader gpu = GpuOrcReader.open(file, 0, Files.size(file), names, 16L << 20, device)) {
            if (device && gpu.usesHostDecompression()) {
                throw new AssertionError("File cannot use GPU ZSTD: " + file);
            }
            OrcReader reader = OrcReader.createOrcReader(source, options).orElseThrow();
            List<OrcColumn> columns = names.stream()
                    .map(name -> reader.getRootColumn().getNestedColumns().stream().filter(column -> column.getColumnName().equals(name)).findFirst().orElseThrow())
                    .toList();
            List<Type> types = columns.stream().map(OrcDeviceCheck::type).toList();
            try (OrcRecordReader cpu = reader.createRecordReader(
                    columns,
                    types,
                    false,
                    OrcPredicate.TRUE,
                    DateTimeZone.UTC,
                    newSimpleAggregatedMemoryContext(),
                    OrcReader.MAX_BATCH_SIZE,
                    RuntimeException::new)) {
                verify(gpu, cpu, names, types);
            }
            System.out.printf(
                    "PASS file=%s hostDecompression=%s rows=%d stripes=%d columns=%s%n",
                    file,
                    gpu.usesHostDecompression(),
                    gpu.rowCount(),
                    gpu.stripeCount(),
                    names);
        }
    }

    private static void verify(GpuOrcReader gpu, OrcRecordReader cpu, List<String> names, List<Type> types)
            throws IOException
    {
        long rows = 0;
        Page expected = null;
        int index = 0;
        for (var chunk = gpu.next(); chunk.isPresent(); chunk = gpu.next()) {
            try (Table table = chunk.orElseThrow()) {
                Page actual = CudfOrcPageSourceFactory.downloadAndCount(table, types);
                for (int row = 0; row < actual.getPositionCount(); row++) {
                    if (expected == null || index == expected.getPositionCount()) {
                        SourcePage page = cpu.nextPage();
                        if (page == null) {
                            throw new AssertionError("CPU ORC reader ended before row " + rows);
                        }
                        expected = page.getPage();
                        index = 0;
                    }
                    for (int i = 0; i < types.size(); i++) {
                        if (!matches(types.get(i), expected.getBlock(i), index, actual.getBlock(i), row)) {
                            throw new AssertionError("ORC mismatch in " + names.get(i) + " at row " + rows);
                        }
                    }
                    index++;
                    rows++;
                }
            }
        }
        if (rows != gpu.rowCount() || (expected != null && index != expected.getPositionCount()) || cpu.nextPage() != null) {
            throw new AssertionError("GPU ORC reader ended before CPU after " + rows + " rows");
        }
    }

    private static boolean matches(Type type, Block expected, int index, Block actual, int row)
    {
        if (expected.isNull(index) || actual.isNull(row)) {
            return expected.isNull(index) && actual.isNull(row);
        }
        if (type instanceof CharType || type instanceof VarcharType) {
            return type.getSlice(expected, index).equals(type.getSlice(actual, row));
        }
        return type.getLong(expected, index) == type.getLong(actual, row);
    }

    private static Type type(OrcColumn column)
    {
        var type = column.getColumnType();
        return switch (type.getOrcTypeKind()) {
            case INT -> INTEGER;
            case LONG -> BIGINT;
            case DATE -> DATE;
            case STRING -> VarcharType.VARCHAR;
            case VARCHAR -> VarcharType.createVarcharType(type.getLength().orElseThrow());
            case CHAR -> CharType.createCharType(type.getLength().orElseThrow());
            case DECIMAL -> DecimalType.createDecimalType(type.getPrecision().orElseThrow(), type.getScale().orElseThrow());
            default -> throw new IllegalArgumentException("Unsupported column " + column);
        };
    }
}
