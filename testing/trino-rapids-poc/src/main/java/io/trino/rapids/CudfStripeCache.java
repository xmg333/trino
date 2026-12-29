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
import ai.rapids.cudf.Cuda;
import ai.rapids.cudf.RmmException;
import ai.rapids.cudf.Table;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import static java.util.Map.entry;
import static java.util.Objects.requireNonNull;

/// Optional process-local cache for complete, unfiltered ORC stripes on the worker's single GPU.
/// A lookup still requires reading the authorized streams and rebuilding the projected image.
public final class CudfStripeCache
{
    private static final long LIMIT_BYTES = Math.max(0, Long.getLong("trino.rapids.stripe-cache-bytes", 0L));

    // Retaining a caller's copy under the same lock as eviction keeps the underlying columns alive.
    private static final LinkedHashMap<String, Entry> ENTRIES = new LinkedHashMap<>(16, 0.75f, true);
    private static volatile long targetBytes = LIMIT_BYTES;
    private static long reclaims;
    private static long retainedBytes;
    private static long hits;
    private static long hitBytes;
    private static long misses;
    private static long puts;
    private static long evictions;
    private static long rejected;

    private CudfStripeCache() {}

    // Only repeat a complete, stateless ORC decode. A chunk reader could have
    // advanced its cursor already and must never retry in place.
    static Table decode(GpuOrcReader.Decode decode)
            throws IOException
    {
        long target = targetBytes;
        try {
            return decode.read();
        }
        catch (RmmException | OutOfMemoryError failure) {
            if (target == 0 || !CudfBatchRetry.isDeviceOutOfMemory(failure) || !reclaim(target)) {
                throw failure;
            }
        }
        return decode.read();
    }

    private static synchronized boolean reclaim(long target)
    {
        // A concurrent decoder observed the same pressure and already freed space.
        if (target != targetBytes) {
            return true;
        }
        if (ENTRIES.isEmpty()) {
            return false;
        }
        evictions += ENTRIES.size();
        clear();
        reclaims++;
        targetBytes = target / 2;
        return true;
    }

    static Optional<String> key(OrcStripePlan.Image image)
    {
        if (targetBytes == 0) {
            return Optional.empty();
        }
        // Hash the exact byte sequence passed to cuDF, including the projected schema and postscript.
        // This work runs outside the cache lock and never allocates a second copy of the stripe.
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        }
        catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
        image.parts().forEach(digest::update);
        return Optional.of(HexFormat.of().formatHex(digest.digest()));
    }

    static synchronized Optional<Table> get(String key)
    {
        if (targetBytes == 0) {
            return Optional.empty();
        }
        Entry entry = ENTRIES.get(requireNonNull(key, "key is null"));
        if (entry == null) {
            misses++;
            return Optional.empty();
        }
        Table result = retain(entry.table());
        hits++;
        hitBytes += entry.bytes();
        return Optional.of(result);
    }

    static synchronized void put(String key, Table table)
    {
        // Concurrent decoders can finish the same stripe. Keep only the first retained reference.
        if (targetBytes == 0 || ENTRIES.get(requireNonNull(key, "key is null")) != null) {
            return;
        }
        long bytes = table.getDeviceMemorySize();
        if (bytes <= 0 || bytes > targetBytes) {
            rejected++;
            return;
        }
        while (retainedBytes > targetBytes - bytes) {
            Entry oldest = ENTRIES.pollFirstEntry().getValue();
            retainedBytes -= oldest.bytes();
            evictions++;
            oldest.table().close();
        }
        // The next lease may be on a different per-thread default CUDA stream.
        Cuda.DEFAULT_STREAM.sync();
        Table retained = retain(table);
        try {
            ENTRIES.put(key, new Entry(retained, bytes));
        }
        catch (Throwable failure) {
            try (retained) {
                throw failure;
            }
        }
        retainedBytes += bytes;
        puts++;
    }

    private static Table retain(Table source)
    {
        ColumnVector[] columns = new ColumnVector[source.getNumberOfColumns()];
        for (int i = 0; i < columns.length; i++) {
            columns[i] = source.getColumn(i);
        }
        // The constructor retains each device column and rolls back on a failed table construction.
        return new Table(columns);
    }

    public static synchronized void clear()
    {
        if (ENTRIES.isEmpty()) {
            return;
        }
        try (var tables = CloseableArray.wrap(ENTRIES.values().stream().map(Entry::table).toArray(Table[]::new))) {
            ENTRIES.clear();
            retainedBytes = 0;
        }
    }

    public static synchronized Map<String, Long> counters()
    {
        return Map.ofEntries(
                entry("cacheLimitBytes", LIMIT_BYTES),
                entry("cacheTargetBytes", targetBytes),
                entry("cacheBytes", retainedBytes),
                entry("cacheEntries", (long) ENTRIES.size()),
                entry("cacheHits", hits),
                entry("cacheHitBytes", hitBytes),
                entry("cacheMisses", misses),
                entry("cachePuts", puts),
                entry("cacheEvictions", evictions),
                entry("cacheRejected", rejected),
                entry("cacheReclaims", reclaims));
    }

    // Reset measurement counters between queries while preserving the warm entries.
    public static synchronized void resetCounters()
    {
        hits = 0;
        hitBytes = 0;
        misses = 0;
        puts = 0;
        evictions = 0;
        rejected = 0;
        reclaims = 0;
    }

    private record Entry(Table table, long bytes) {}
}
