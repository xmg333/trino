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
package io.trino.plugin.hive.orc;

import io.trino.filesystem.Location;
import io.trino.orc.OrcColumn;
import io.trino.orc.OrcDataSource;
import io.trino.orc.OrcPredicate;
import io.trino.orc.OrcReader;
import io.trino.orc.metadata.StripeInformation;
import io.trino.orc.metadata.statistics.StripeStatistics;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongPredicate;
import java.util.function.Supplier;

import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;

/// Optional ORC decoder for the single-classloader RAPIDS benchmark.
/// A provider may decline a split before it starts returning pages. Only an accepted
/// split transfers ownership of the connector's authorized data source to the provider.
public interface RapidsOrcPageSourceFactory
{
    interface DynamicPageSource
            extends ConnectorPageSource
    {
        void setDynamicFilter(Supplier<TupleDomain<Integer>> currentPredicate);
    }

    enum Fallback
    {
        PATH, PREDICATE, ACID, PROJECTION, TYPE, LAYOUT, DEVICE, ZSTD
    }

    boolean enabled(ConnectorSession session);

    void fallback(Fallback reason);

    Optional<ConnectorPageSource> create(
            ConnectorSession session,
            OrcDataSource source,
            long start,
            long length,
            List<OrcColumn> columns,
            List<Type> types,
            List<Domain> domains,
            LongPredicate includeStripe,
            MemoryContext memoryContext)
            throws IOException;

    static boolean directProjection(List<HiveColumnHandle> columns, List<OrcColumn> physical, List<Type> types)
    {
        if (physical.size() != columns.size() || types.size() != columns.size()) {
            return false;
        }
        for (int channel = 0; channel < columns.size(); channel++) {
            HiveColumnHandle column = columns.get(channel);
            OrcColumn fileColumn = physical.get(channel);
            if (!column.isBaseColumn() || !column.getType().equals(types.get(channel)) ||
                    !column.getBaseColumnName().equals(fileColumn.getColumnName()) ||
                    column.getBaseHiveColumnIndex() + 1 != fileColumn.getColumnId().getId()) {
                return false;
            }
        }
        return true;
    }

    static Optional<RapidsOrcPageSourceFactory> select(
            Optional<RapidsOrcPageSourceFactory> provider,
            ConnectorSession session,
            Location path,
            boolean transactional,
            TupleDomain<HiveColumnHandle> predicate,
            List<HiveColumnHandle> columns)
    {
        if (provider.isEmpty() || !provider.get().enabled(session)) {
            return Optional.empty();
        }

        Fallback reason;
        if (transactional) {
            reason = Fallback.ACID;
        }
        else if (predicate.isNone() || predicate.getDomains().orElseThrow().keySet().stream()
                .anyMatch(column -> column.getColumnType() != REGULAR || !column.isBaseColumn() || !columns.contains(column))) {
            reason = Fallback.PREDICATE;
        }
        else if (!isWarehouseFile(path)) {
            reason = Fallback.PATH;
        }
        else if (columns.isEmpty() || columns.stream().anyMatch(column -> !column.isBaseColumn())) {
            reason = Fallback.PROJECTION;
        }
        else {
            return provider;
        }
        provider.get().fallback(reason);
        return Optional.empty();
    }

    // HiveMetadata.applyFilter leaves regular column domains unenforced. Trino's filter or
    // join applies the exact condition. Apply the same file and stripe pruning as OrcRecordReader.
    // A selected stripe is decoded in full, including row groups that the CPU reader could skip.
    static LongPredicate stripeFilter(OrcReader reader, OrcPredicate predicate)
    {
        var footer = reader.getFooter();
        if (footer.getFileStats().isPresent() && !predicate.matches(footer.getNumberOfRows(), footer.getFileStats().orElseThrow())) {
            return _ -> false;
        }
        List<StripeInformation> stripes = footer.getStripes();
        List<Optional<StripeStatistics>> stats = reader.getMetadata().getStripeStatsList();
        if (stats.size() != stripes.size()) {
            return _ -> true;
        }
        Set<Long> excluded = new HashSet<>();
        for (int i = 0; i < stripes.size(); i++) {
            StripeInformation stripe = stripes.get(i);
            if (stats.get(i).isPresent() && !predicate.matches(stripe.getNumberOfRows(), stats.get(i).orElseThrow().getColumnStatistics())) {
                excluded.add(stripe.getOffset());
            }
        }
        return offset -> !excluded.contains(offset);
    }

    private static boolean isWarehouseFile(Location path)
    {
        if (path.host().isPresent() || path.port().isPresent() || path.userInfo().isPresent()) {
            return false;
        }
        // The local filesystem in the benchmark catalog is rooted at the /warehouse PVC.
        // These are eligibility checks only. Never use the URI to open a local file.
        String prefix = switch (path.scheme().orElse("")) {
            case "file" -> "warehouse/metastore/";
            case "local" -> "metastore/";
            default -> null;
        };
        if (prefix == null || !path.path().startsWith(prefix)) {
            return false;
        }
        String[] parts = path.path().substring(prefix.length()).split("/", -1);
        if (parts.length != 3 || (!parts[0].equals("sf100") && !parts[0].equals("sf10"))) {
            return false;
        }
        for (String component : parts) {
            if (component.isEmpty() || component.startsWith(".") || component.startsWith("_")) {
                return false;
            }
        }
        return true;
    }
}
