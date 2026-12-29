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

import com.google.common.io.Resources;
import io.trino.filesystem.Location;
import io.trino.orc.MemoryOrcDataSource;
import io.trino.orc.OrcColumn;
import io.trino.orc.OrcDataSource;
import io.trino.orc.OrcDataSourceId;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.TupleDomainOrcPredicate;
import io.trino.orc.metadata.StripeInformation;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.orc.RapidsOrcPageSourceFactory.Fallback;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongPredicate;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.orc.RapidsOrcPageSourceFactory.select;
import static io.trino.plugin.hive.orc.RapidsOrcPageSourceFactory.stripeFilter;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static org.assertj.core.api.Assertions.assertThat;

class TestRapidsOrcPageSourceFactory
{
    private static final Location FILE = Location.of("local:///metastore/sf100/store_sales/part");
    private static final List<HiveColumnHandle> COLUMNS = List.of(createBaseColumn("ss_item_sk", 2, HIVE_INT, INTEGER, REGULAR, Optional.empty()));

    @Test
    void testOptIn()
    {
        assertThat(select(Optional.empty(), SESSION, FILE, false, TupleDomain.all(), COLUMNS)).isEmpty();
        assertThat(select(Optional.of(new Provider(false)), SESSION, FILE, false, TupleDomain.all(), COLUMNS)).isEmpty();

        Provider provider = new Provider(true);
        assertThat(select(Optional.of(provider), SESSION, FILE, false, TupleDomain.all(), COLUMNS)).containsSame(provider);
        assertThat(select(Optional.of(provider), SESSION, Location.of("file:///warehouse/metastore/sf10/store_sales/part"), false, TupleDomain.all(), COLUMNS)).containsSame(provider);
        TupleDomain<HiveColumnHandle> regular = TupleDomain.withColumnDomains(Map.of(COLUMNS.getFirst(), Domain.singleValue(INTEGER, 3L)));
        assertThat(select(Optional.of(provider), SESSION, FILE, false, regular, COLUMNS)).containsSame(provider);
        assertThat(provider.reasons).isEmpty();
    }

    @Test
    void testDeclineBeforeOpeningGpuReader()
    {
        Provider provider = new Provider(true);
        assertThat(select(Optional.of(provider), SESSION, FILE, true, TupleDomain.all(), COLUMNS)).isEmpty();
        HiveColumnHandle other = createBaseColumn("ss_customer_sk", 3, HIVE_INT, INTEGER, REGULAR, Optional.empty());
        TupleDomain<HiveColumnHandle> otherPredicate = TupleDomain.withColumnDomains(Map.of(other, Domain.singleValue(INTEGER, 1L)));
        assertThat(select(Optional.of(provider), SESSION, FILE, false, otherPredicate, COLUMNS)).isEmpty();
        HiveColumnHandle partition = createBaseColumn("day", 4, HIVE_INT, INTEGER, PARTITION_KEY, Optional.empty());
        TupleDomain<HiveColumnHandle> partitionPredicate = TupleDomain.withColumnDomains(Map.of(partition, Domain.singleValue(INTEGER, 1L)));
        assertThat(select(Optional.of(provider), SESSION, FILE, false, partitionPredicate, List.of(partition))).isEmpty();
        assertThat(select(Optional.of(provider), SESSION, FILE, false, TupleDomain.all(), List.of())).isEmpty();
        assertThat(provider.reasons).containsExactly(Fallback.ACID, Fallback.PREDICATE, Fallback.PREDICATE, Fallback.PROJECTION);
    }

    @Test
    void testFileAndStripePruning()
            throws IOException
    {
        // Exercise the same sorted ORC statistics used by TestOrcPageSourceFactory.
        byte[] data = Resources.toByteArray(Resources.getResource("nationFile25kRowsSortedOnNationKey/bucket_00000"));
        try (OrcDataSource source = new MemoryOrcDataSource(new OrcDataSourceId("nation"), wrappedBuffer(data))) {
            OrcReader reader = OrcReader.createOrcReader(source, new OrcReaderOptions()).orElseThrow();
            OrcColumn key = reader.getRootColumn().getNestedColumns().getLast().getNestedColumns().getFirst();
            List<StripeInformation> stripes = reader.getFooter().getStripes();
            assertThat(stripes).hasSize(5);

            var matchesOne = TupleDomainOrcPredicate.builder().addColumn(key.getColumnId(), Domain.singleValue(INTEGER, 5L)).build();
            var matchesNone = TupleDomainOrcPredicate.builder().addColumn(key.getColumnId(), Domain.singleValue(INTEGER, 100L)).build();
            assertThat(stripes.stream().mapToLong(StripeInformation::getOffset).filter(stripeFilter(reader, matchesOne))).containsExactly(stripes.get(1).getOffset());
            assertThat(stripes.stream().mapToLong(StripeInformation::getOffset).filter(stripeFilter(reader, matchesNone))).isEmpty();
        }
    }

    @Test
    void testUnsupportedLocation()
    {
        for (String path : List.of(
                "s3://bucket/metastore/sf100/store_sales/part",
                "file:///other/metastore/sf100/store_sales/part",
                "local://host/metastore/sf100/store_sales/part",
                "local:///metastore/sf100/../part",
                "local:///metastore/sf100/store_sales/.trinoSchema",
                "local:///metastore/sf100/store_sales/_SUCCESS",
                "local:///metastore/sf100/store_sales/day=1/part")) {
            Provider provider = new Provider(true);
            assertThat(select(Optional.of(provider), SESSION, Location.of(path), false, TupleDomain.all(), COLUMNS)).isEmpty();
            assertThat(provider.reasons).containsExactly(Fallback.PATH);
        }
    }

    private static final class Provider
            implements RapidsOrcPageSourceFactory
    {
        private final boolean enabled;
        private final List<Fallback> reasons = new ArrayList<>();

        private Provider(boolean enabled)
        {
            this.enabled = enabled;
        }

        @Override
        public boolean enabled(ConnectorSession session)
        {
            return enabled;
        }

        @Override
        public void fallback(Fallback reason)
        {
            reasons.add(reason);
        }

        @Override
        public Optional<ConnectorPageSource> create(ConnectorSession session, OrcDataSource source, long start, long length, List<OrcColumn> columns, List<Type> types, List<Domain> domains, LongPredicate includeStripe, MemoryContext memoryContext)
        {
            throw new AssertionError("Unexpected GPU reader");
        }
    }
}
