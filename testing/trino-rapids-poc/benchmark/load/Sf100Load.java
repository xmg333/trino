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

import io.trino.Session;
import io.trino.orc.FileOrcDataSource;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.metadata.StripeInformation;
import io.trino.plugin.hive.HivePlugin;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.testing.MaterializedResult;
import io.trino.testing.StandaloneQueryRunner;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static io.trino.orc.metadata.CompressionKind.ZSTD;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.stream.Collectors.joining;

public final class Sf100Load
{
    private Sf100Load() {}

    public static void main(String[] args)
            throws Exception
    {
        if (args.length != 3 || !List.of("load", "verify", "smoke").contains(args[0])) {
            throw new IllegalArgumentException("Usage: Sf100Load load|verify|smoke warehouse new-results-directory");
        }
        boolean load = !args[0].equals("verify");
        String schema = args[0].equals("smoke") ? "tiny" : "sf100";
        Path warehouse = Path.of(args[1]).toRealPath();
        Path output = Files.createDirectory(Path.of(args[2]));
        String checksum = Files.readString(Path.of("checksum.sql")).strip();
        Session session = testSessionBuilder()
                .setSystemProperty("task_concurrency", "32")
                .setSystemProperty("task_max_writer_count", "8")
                .setSystemProperty("writer_scaling_min_data_processed", "256MB")
                .build();
        try (var runner = new StandaloneQueryRunner(session, builder -> builder
                .addProperty("task.max-worker-threads", Integer.toString(Runtime.getRuntime().availableProcessors()))
                .addProperty("exchange.max-buffer-size", "64MB"));
                BufferedWriter sql = Files.newBufferedWriter(output.resolve("queries.sql"));
                BufferedWriter manifest = Files.newBufferedWriter(output.resolve("tables.csv"));
                BufferedWriter buckets = Files.newBufferedWriter(output.resolve("checksums.csv"))) {
            runner.installPlugin(new TpcdsPlugin());
            runner.createCatalog("tpcds", "tpcds", Map.of("tpcds.splits-per-node", "32"));
            runner.installPlugin(new HivePlugin());
            runner.createCatalog("hive", "hive", Map.of(
                    "hive.metastore", "file",
                    "hive.metastore.catalog.dir", "local:///metastore",
                    "fs.local.enabled", "true",
                    "local.location", warehouse.toString(),
                    "hive.storage-format", "ORC",
                    "hive.compression-codec", "ZSTD",
                    "hive.target-max-file-size", "384MB",
                    "hive.orc.writer.stripe-max-size", "64MB"));
            List<String> tables = runner.execute(session, "SHOW TABLES FROM tpcds." + schema).getOnlyColumn()
                    .map(Object::toString)
                    .filter(table -> !table.equals("dbgen_version"))
                    .sorted()
                    .toList();
            if (tables.size() != 24) {
                throw new IllegalStateException("Unexpected TPC-DS tables " + tables);
            }
            if (load) {
                execute(runner, session, sql, "CREATE SCHEMA IF NOT EXISTS hive." + schema);
                for (String table : tables) {
                    String name = schema + "." + table;
                    execute(runner, session, sql, "CREATE TABLE IF NOT EXISTS hive.%s WITH (format = 'ORC') AS SELECT * FROM tpcds.%s".formatted(name, name));
                }
            }

            manifest.write("table,rows,files,bytes,stripes,max_stripe_bytes,columns\n");
            buckets.write("table,bucket,rows,checksum\n");
            for (String table : tables) {
                String name = schema + "." + table;
                List<Column> columns = columns(runner, session, "tpcds." + name);
                if (!columns.equals(columns(runner, session, "hive." + name))) {
                    throw new IllegalStateException("Column name, order or type mismatch for " + name);
                }
                Layout layout = inspect(warehouse.resolve("metastore").resolve(schema).resolve(table), columns);
                if (load && !Long.valueOf(layout.rows()).equals(execute(runner, session, sql, "ANALYZE hive." + name).getOnlyValue())) {
                    throw new IllegalStateException("ANALYZE row count mismatch for " + name);
                }
                String query = checksum
                        .replace("${key}", columns.getFirst().name())
                        .replace("${columns}", columns.stream().map(Column::name).collect(joining(", ")));
                var hive = execute(runner, session, sql, query.replace("${table}", "hive." + name)).getMaterializedRows();
                var source = execute(runner, session, sql, query.replace("${table}", "tpcds." + name)).getMaterializedRows();
                if (!hive.equals(source) || hive.stream().mapToLong(row -> (long) row.getField(1)).sum() != layout.rows()) {
                    throw new IllegalStateException("Row count or checksum mismatch for " + name + " Hive " + hive + " source " + source);
                }
                for (var row : hive) {
                    buckets.write("%s,%s,%s,%s%n".formatted(table, row.getField(0), row.getField(1), row.getField(2)));
                }
                buckets.flush();
                manifest.write("%s,%d,%d,%d,%d,%d,%d%n".formatted(table, layout.rows(), layout.files(), layout.bytes(), layout.stripes(), layout.maxStripeBytes(), columns.size()));
                manifest.flush();
                System.out.println("Verified " + name + " " + layout);
            }
        }
    }

    private static MaterializedResult execute(StandaloneQueryRunner runner, Session session, BufferedWriter sql, String query)
            throws IOException
    {
        sql.write(query + ";\n");
        sql.flush();
        return runner.execute(session, query);
    }

    private static List<Column> columns(StandaloneQueryRunner runner, Session session, String name)
    {
        return runner.execute(session, "SHOW COLUMNS FROM " + name).getMaterializedRows().stream()
                .map(row -> new Column((String) row.getField(0), (String) row.getField(1)))
                .toList();
    }

    private static Layout inspect(Path directory, List<Column> columns)
            throws IOException
    {
        long rows = 0;
        long bytes = 0;
        long stripes = 0;
        long maxStripeBytes = 0;
        List<Path> files;
        try (var paths = Files.list(directory)) {
            files = paths.filter(path -> !path.getFileName().toString().matches("[._].*")).toList();
        }
        if (files.isEmpty()) {
            throw new IllegalStateException("No ORC files in " + directory);
        }
        OrcReaderOptions options = new OrcReaderOptions();
        List<String> names = columns.stream().map(Column::name).toList();
        for (Path file : files) {
            try (var source = new FileOrcDataSource(file.toFile(), options)) {
                OrcReader reader = OrcReader.createOrcReader(source, options).orElseThrow();
                if (reader.getCompressionKind() != ZSTD || !reader.getColumnNames().equals(names)) {
                    throw new IllegalStateException("Unexpected compression or columns in " + file);
                }
                var footer = reader.getFooter();
                long stripeRows = footer.getStripes().stream().mapToLong(StripeInformation::getNumberOfRows).sum();
                if (stripeRows != footer.getNumberOfRows()) {
                    throw new IllegalStateException("Stripe row count mismatch in " + file);
                }
                for (StripeInformation stripe : footer.getStripes()) {
                    if (stripe.getOffset() + stripe.getTotalLength() > source.getEstimatedSize()) {
                        throw new IllegalStateException("Stripe outside file " + file);
                    }
                    maxStripeBytes = Math.max(maxStripeBytes, stripe.getTotalLength());
                }
                rows += stripeRows;
                stripes += footer.getStripes().size();
                bytes += source.getEstimatedSize();
            }
        }
        return new Layout(rows, files.size(), bytes, stripes, maxStripeBytes);
    }

    private record Column(String name, String type) {}

    private record Layout(long rows, int files, long bytes, long stripes, long maxStripeBytes) {}
}
