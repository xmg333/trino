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
package io.trino.operator.join;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;

public interface RapidsHashJoinProvider
{
    int MAX_MATCH_ROWS = 1 << 20;

    // All build keys in partition and row order, including duplicates and nulls.
    // The returned index is shared by the probe drivers and owns its device allocations.
    Optional<Index> buildHashJoin(List<Type> keyTypes, List<List<Block>> keyColumns, int rows);

    interface Index
            extends AutoCloseable
    {
        // Called once before the index is published. An implementation may retain device
        // columns only. An empty list of types denotes a probe-only projection.
        default void attachPayload(List<Type> types, List<List<Block>> columns) {}

        // Decline the entire page before producing any output, e.g. on excessive fanout.
        Optional<Matches> probe(Page keys, boolean left);

        @Override
        void close();
    }

    // Ordered by probe row, then descending build row. A LEFT miss has build position -1.
    record Matches(int[] probePositions, int[] buildPositions, Optional<Page> densePayload)
    {
        public Matches(int[] probePositions, int[] buildPositions)
        {
            this(probePositions, buildPositions, Optional.empty());
        }

        public Matches
        {
            checkArgument(densePayload.isEmpty() || densePayload.orElseThrow().getPositionCount() == probePositions.length, "Invalid dense payload");
            checkArgument(probePositions.length == buildPositions.length && probePositions.length <= MAX_MATCH_ROWS, "Invalid join map size");
        }
    }
}
