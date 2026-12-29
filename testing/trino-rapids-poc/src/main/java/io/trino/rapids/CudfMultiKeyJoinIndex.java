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

import ai.rapids.cudf.CloseableArray;
import ai.rapids.cudf.ColumnVector;
import ai.rapids.cudf.ColumnView;
import ai.rapids.cudf.DistinctHashJoin;
import ai.rapids.cudf.GatherMap;
import ai.rapids.cudf.HostColumnVector;
import ai.rapids.cudf.Table;
import io.trino.operator.RapidsBackend.MultiKeyJoinIndex;

import static com.google.common.base.Preconditions.checkArgument;

final class CudfMultiKeyJoinIndex
        implements MultiKeyJoinIndex
{
    private final DistinctHashJoin index;
    private final int buildRows;
    private final int keyCount;

    CudfMultiKeyJoinIndex(long[][] buildColumns)
    {
        checkArgument(buildColumns.length > 1 && buildColumns[0].length > 0, "Expected non-empty build tuples");
        buildRows = buildColumns[0].length;
        keyCount = buildColumns.length;
        try (Table build = upload(buildColumns)) {
            // DistinctHashJoin retains the device columns until close().
            index = new DistinctHashJoin(build, false);
        }
    }

    @Override
    public int[] probe(long[][] probeColumns)
    {
        checkArgument(probeColumns.length == keyCount, "Mismatched join key counts");
        int[] result = new int[probeColumns[0].length];
        if (result.length == 0) {
            return result;
        }
        try (Table probes = upload(probeColumns);
                GatherMap matches = probes.leftDistinctJoinGatherMap(index);
                ColumnView indices = matches.toColumnView(0, result.length);
                HostColumnVector host = indices.copyToHost()) {
            host.getData().getInts(result, 0, 0, result.length);
        }
        for (int row = 0; row < result.length; row++) {
            if (result[row] < 0 || result[row] >= buildRows) {
                result[row] = -1;
            }
        }
        return result;
    }

    private static Table upload(long[][] columns)
    {
        try (var vectors = CloseableArray.wrap(new ColumnVector[columns.length])) {
            for (int channel = 0; channel < columns.length; channel++) {
                checkArgument(columns[channel].length == columns[0].length, "Mismatched column lengths");
                vectors.set(channel, ColumnVector.fromLongs(columns[channel]));
            }
            return new Table(vectors.getArray());
        }
    }

    @Override
    public void close()
    {
        index.close();
    }
}
