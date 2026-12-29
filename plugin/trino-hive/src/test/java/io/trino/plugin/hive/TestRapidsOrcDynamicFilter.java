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
package io.trino.plugin.hive;

import io.trino.plugin.hive.HivePageSourceProvider.ColumnMapping;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.LongStream;

import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HivePageSourceProvider.projectedDynamicFilter;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;

class TestRapidsOrcDynamicFilter
{
    private static final HiveColumnHandle ITEM = createBaseColumn("ss_item_sk", 2, HIVE_INT, INTEGER, REGULAR, Optional.empty());
    private static final HiveColumnHandle DATE = createBaseColumn("ss_sold_date_sk", 0, HIVE_INT, INTEGER, REGULAR, Optional.empty());

    @Test
    void testNarrowAfterSplitCreation()
    {
        UpdatingFilter dynamic = new UpdatingFilter();
        var projected = projectedDynamicFilter(dynamic, List.of(
                ColumnMapping.regular(ITEM, 0, Optional.empty()),
                ColumnMapping.regular(DATE, 1, Optional.empty())));
        assertThat(projected.get().isAll()).isTrue();

        Domain keys = Domain.multipleValues(INTEGER, LongStream.range(0, 8_192).map(value -> value * 2).boxed().toList());
        dynamic.predicate = TupleDomain.withColumnDomains(Map.of(ITEM, keys));
        assertThat(projected.get().getDomains().orElseThrow()).containsExactlyEntriesOf(Map.of(0, keys));

        Domain day = Domain.singleValue(INTEGER, 2_451_000L);
        dynamic.predicate = TupleDomain.withColumnDomains(Map.of(ITEM, keys, DATE, day));
        dynamic.complete = true;
        assertThat(projected.get().getDomains().orElseThrow()).containsExactlyInAnyOrderEntriesOf(Map.of(0, keys, 1, day));
        assertThat(projected.get().getDomains().orElseThrow()).containsExactlyInAnyOrderEntriesOf(Map.of(0, keys, 1, day));
        assertThat(dynamic.reads).isEqualTo(3);
    }

    @Test
    void testUnsafeColumnsAreSkipped()
    {
        HiveColumnHandle partition = createBaseColumn("part", 3, HIVE_INT, INTEGER, PARTITION_KEY, Optional.empty());
        HiveColumnHandle interim = createBaseColumn("interim", 4, HIVE_INT, INTEGER, REGULAR, Optional.empty());
        HiveColumnHandle unprojected = createBaseColumn("not_read", 5, HIVE_INT, INTEGER, REGULAR, Optional.empty());
        UpdatingFilter dynamic = new UpdatingFilter();
        var projected = projectedDynamicFilter(dynamic, List.of(
                ColumnMapping.regular(ITEM, 0, Optional.of(HIVE_LONG)),
                ColumnMapping.regular(DATE, 1, Optional.empty()),
                ColumnMapping.prefilled(partition, NullableValue.of(INTEGER, 1L), Optional.empty()),
                ColumnMapping.interim(interim, 2, Optional.empty())));
        Domain key = Domain.singleValue(INTEGER, 1L);
        dynamic.predicate = TupleDomain.withColumnDomains(Map.of(
                ITEM, key,
                DATE, Domain.singleValue(BIGINT, 1L),
                partition, key,
                interim, key,
                unprojected, key));
        assertThat(projected.get().isAll()).isTrue();

        dynamic.predicate = TupleDomain.none();
        assertThat(projected.get().isNone()).isTrue();
    }

    private static final class UpdatingFilter
            implements DynamicFilter
    {
        private TupleDomain<ColumnHandle> predicate = TupleDomain.all();
        private boolean complete;
        private int reads;

        @Override
        public Set<ColumnHandle> getColumnsCovered()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            throw new AssertionError("The ORC reader should not wait for a dynamic filter");
        }

        @Override
        public boolean isComplete()
        {
            return complete;
        }

        @Override
        public boolean isAwaitable()
        {
            return false;
        }

        @Override
        public TupleDomain<ColumnHandle> getCurrentPredicate()
        {
            reads++;
            return predicate;
        }
    }
}
