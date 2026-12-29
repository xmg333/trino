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
package io.trino.operator.join.nonspilling;

import io.trino.operator.join.LookupSource;
import io.trino.operator.join.LookupSourceSupplier;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import jakarta.annotation.Nullable;

import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;

// Supply metadata without creating a CPU hash. If a page is declined, all drivers share
// one fallback build per partition but each receives its own non-thread-safe lookup.
final class RapidsDeferredLookupSource
        implements LookupSourceSupplier
{
    private final int rows;
    private final long reservedBytes;
    private final Supplier<LookupSourceSupplier> factory;
    @Nullable
    private LookupSourceSupplier supplier;
    private boolean released;

    RapidsDeferredLookupSource(int rows, long reservedBytes, Supplier<LookupSourceSupplier> factory)
    {
        this.rows = rows;
        this.reservedBytes = reservedBytes;
        this.factory = factory;
    }

    private synchronized LookupSourceSupplier fallback()
    {
        checkState(!released, "Lookup source released");
        if (supplier == null) {
            supplier = factory.get();
        }
        return supplier;
    }

    @Override
    public long checksum()
    {
        return fallback().checksum();
    }

    @Override
    public synchronized void releaseJoinIndex()
    {
        if (!released) {
            released = true;
            if (supplier != null) {
                supplier.releaseJoinIndex();
            }
        }
    }

    @Override
    public LookupSource get()
    {
        return new LookupSource()
        {
            @Nullable
            private LookupSource delegate;

            private LookupSource lookup()
            {
                if (delegate == null) {
                    delegate = fallback().get();
                }
                return delegate;
            }

            @Override
            public long getInMemorySizeInBytes()
            {
                return reservedBytes;
            }

            @Override
            public long getJoinPositionCount()
            {
                return rows;
            }

            @Override
            public boolean isEmpty()
            {
                return rows == 0;
            }

            @Override
            public long joinPositionWithinPartition(long joinPosition)
            {
                return lookup().joinPositionWithinPartition(joinPosition);
            }

            @Override
            public void getJoinPosition(int[] positions, Page hashChannelsPage, Page allChannelsPage, long[] rawHashes, long[] result)
            {
                if (positions.length > 0) {
                    lookup().getJoinPosition(positions, hashChannelsPage, allChannelsPage, rawHashes, result);
                }
            }

            @Override
            public long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage, long rawHash)
            {
                return lookup().getJoinPosition(position, hashChannelsPage, allChannelsPage, rawHash);
            }

            @Override
            public long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage)
            {
                return lookup().getJoinPosition(position, hashChannelsPage, allChannelsPage);
            }

            @Override
            public long getNextJoinPosition(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
            {
                return lookup().getNextJoinPosition(currentJoinPosition, probePosition, allProbeChannelsPage);
            }

            @Override
            public void appendTo(long position, PageBuilder pageBuilder, int outputChannelOffset)
            {
                lookup().appendTo(position, pageBuilder, outputChannelOffset);
            }

            @Override
            public boolean isJoinPositionEligible(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
            {
                return lookup().isJoinPositionEligible(currentJoinPosition, probePosition, allProbeChannelsPage);
            }

            @Override
            public void close()
            {
                if (delegate != null) {
                    delegate.close();
                }
            }
        };
    }
}
