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
import ai.rapids.cudf.Table;
import io.trino.operator.RapidsPipeline;
import io.trino.operator.RapidsScan;
import io.trino.plugin.hive.TransformConnectorPageSource.ProjectableSourcePage;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;
import java.util.function.ObjLongConsumer;
import java.util.stream.IntStream;

import static java.lang.Math.toIntExact;

// Retain the cuDF columns only until TableScanOperator has consumed this source page.
// Access via an intervening Hive transformation materializes the normal Trino page.
final class CudfScanBatch
        implements RapidsScan.DevicePage, ProjectableSourcePage
{
    private final Runnable release;
    private Table table;
    private List<Type> types;
    private SourcePage loaded;

    CudfScanBatch(Table input, List<Type> types, Runnable release)
    {
        this.table = new Table(IntStream.range(0, input.getNumberOfColumns()).mapToObj(input::getColumn).toArray(ColumnVector[]::new));
        this.types = types;
        this.release = release;
    }

    @Override
    public SourcePage project(int[] channels)
    {
        if (loaded != null) {
            return SourcePage.create(loaded.getColumns(channels));
        }
        var newTypes = java.util.Arrays.stream(channels).mapToObj(types::get).toList();
        Table projected = new Table(java.util.Arrays.stream(channels).mapToObj(table::getColumn).toArray(ColumnVector[]::new));
        try (Table previous = table) {
            table = projected;
            types = newTypes;
        }
        return this;
    }

    @Override
    public Optional<Page> process(RapidsPipeline plan)
    {
        if (loaded != null || !types.equals(plan.inputs())) {
            return Optional.empty();
        }
        return CudfPipeline.compile(plan).map(operation -> operation.process(table));
    }

    private SourcePage materialize()
    {
        if (loaded == null) {
            loaded = SourcePage.create(CudfOrcPageSourceFactory.downloadAndCount(table, types));
        }
        return loaded;
    }

    @Override
    public int getPositionCount()
    {
        return loaded == null ? toIntExact(table.getRowCount()) : loaded.getPositionCount();
    }

    @Override
    public long getSizeInBytes()
    {
        return loaded == null ? table.getDeviceMemorySize() : loaded.getSizeInBytes();
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return loaded == null ? 0 : loaded.getRetainedSizeInBytes();
    }

    @Override
    public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
    {
        if (loaded != null) {
            loaded.retainedBytesForEachPart(consumer);
        }
    }

    @Override
    public int getChannelCount()
    {
        return types.size();
    }

    @Override
    public Block getBlock(int channel)
    {
        return materialize().getBlock(channel);
    }

    @Override
    public Page getPage()
    {
        return materialize().getPage();
    }

    @Override
    public void selectPositions(int[] positions, int offset, int size)
    {
        materialize().selectPositions(positions, offset, size);
    }

    @Override
    public void close()
    {
        try {
            table.close();
        }
        finally {
            release.run();
        }
    }
}
