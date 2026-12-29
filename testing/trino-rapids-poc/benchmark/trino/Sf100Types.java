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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.trino.Session;
import io.trino.plugin.hive.HivePlugin;
import io.trino.testing.StandaloneQueryRunner;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.trino.testing.TestingSession.testSessionBuilder;

// Collect the Trino result schema without executing the fact-table scans.
// This lets a cross-engine comparison distinguish output scale from other differences.
public final class Sf100Types
{
    private Sf100Types() {}

    public static void main(String[] args)
            throws Exception
    {
        Path output = Path.of(args[0]);
        Map<String, List<String>> types = new LinkedHashMap<>();
        Session cpu = testSessionBuilder().build();
        try (var runner = new StandaloneQueryRunner(cpu)) {
            runner.installPlugin(new HivePlugin());
            runner.createCatalog("hive", "hive", Map.of(
                    "hive.metastore", "file",
                    "hive.metastore.catalog.dir", "local:///metastore",
                    "fs.local.enabled", "true",
                    "local.location", System.getProperty("warehouse", "/warehouse"),
                    "hive.storage-format", "ORC"));
            for (String name : List.of(args).subList(1, args.length)) {
                String sql = Files.readString(Path.of("templates", name + ".sql"))
                        .replace("${database}", "hive")
                        .replace("${schema}", "sf100");
                var session = Session.builder(cpu).addPreparedStatement("probe", sql).build();
                var result = runner.execute(session, "DESCRIBE OUTPUT probe");
                types.put(name, result.getMaterializedRows().stream()
                        .map(row -> row.getField(4).toString())
                        .toList());
            }
        }
        new ObjectMapper().writeValue(output.toFile(), types);
    }
}
