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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.US_ASCII;

/// Run each mode in a fresh JVM. Only "gpu" requires a CUDA device.
public final class StripeCacheSmoke
{
    private static final String LIMIT = "trino.rapids.stripe-cache-bytes";

    private StripeCacheSmoke() {}

    public static void main(String[] args)
            throws Exception
    {
        if (args.length != 1) {
            throw new IllegalArgumentException("Usage: StripeCacheSmoke off|plan|gpu");
        }
        switch (args[0]) {
            case "off" -> {
                if (CudfStripeCache.key(image("abc")).isPresent() || CudfStripeCache.get("unused").isPresent()) {
                    throw new AssertionError("Default GPU cache must be disabled");
                }
                expect("cacheLimitBytes", 0);
                expect("cacheMisses", 0);
            }
            case "plan" -> {
                System.setProperty(LIMIT, "1024");
                testKey();
                expect("cacheLimitBytes", 1024);
            }
            case "gpu" -> testDevice();
            default -> throw new IllegalArgumentException("Unknown mode " + args[0]);
        }
        System.out.println("PASS StripeCacheSmoke " + args[0]);
    }

    private static OrcStripePlan.Image image(String... parts)
    {
        List<byte[]> bytes = java.util.Arrays.stream(parts).map(part -> part.getBytes(US_ASCII)).toList();
        return new OrcStripePlan.Image(bytes, bytes.stream().mapToInt(part -> part.length).sum());
    }

    private static void testKey()
    {
        String key = CudfStripeCache.key(image("a", "bc")).orElseThrow();
        if (!key.equals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad") ||
                !key.equals(CudfStripeCache.key(image("ab", "c")).orElseThrow()) ||
                key.equals(CudfStripeCache.key(image("a", "bd")).orElseThrow())) {
            throw new AssertionError("Cache key must cover all bytes and ignore part boundaries");
        }
        if (CudfStripeCache.get(key).isPresent()) {
            throw new AssertionError("Unexpected cache hit");
        }
        expect("cacheMisses", 1);
        CudfStripeCache.resetCounters();
        expect("cacheMisses", 0);
    }

    private static void testDevice()
            throws Exception
    {
        try (ColumnVector first = ColumnVector.fromInts(1, 2, 3);
                ColumnVector second = ColumnVector.fromInts(4, 5, 6);
                ColumnVector third = ColumnVector.fromInts(7, 8, 9);
                ColumnVector large = ColumnVector.fromInts(new int[16384]);
                Table a = new Table(first);
                Table b = new Table(second);
                Table c = new Table(third);
                Table oversized = new Table(large)) {
            long bytes = a.getDeviceMemorySize();
            System.setProperty(LIMIT, Long.toString(2 * bytes));
            testKey();
            int before = first.getRefCount();
            try {
                CudfStripeCache.put("a", a);
                CudfStripeCache.put("a", a);
                CudfStripeCache.put("b", b);
                expect("cacheBytes", 2 * bytes);
                expect("cachePuts", 2);
                CudfStripeCache.put("large", oversized);
                expect("cacheRejected", 1);
                expect("cacheEvictions", 0);
                try (Table borrowed = CudfStripeCache.get("a").orElseThrow()) {
                    if (borrowed == a || first.getRefCount() != before + 2) {
                        throw new AssertionError("Cache must retain one independent reference per owner");
                    }
                    CudfStripeCache.put("c", c);
                    expect("cacheEvictions", 1);
                    expect("cacheHits", 1);
                    expect("cacheHitBytes", bytes);
                    if (CudfStripeCache.get("b").isPresent()) {
                        throw new AssertionError("Expected least recently used stripe to be evicted");
                    }
                    CudfStripeCache.resetCounters();
                    expect("cacheEntries", 2);
                    expect("cacheBytes", 2 * bytes);
                    expect("cacheHits", 0);
                    expect("cacheHitBytes", 0);
                    CudfStripeCache.clear();
                    CudfStripeCache.clear();
                    expect("cacheBytes", 0);
                    expect("cacheEntries", 0);
                    try (var host = borrowed.getColumn(0).copyToHost()) {
                        if (host.getInt(2) != 3 || first.getRefCount() != before + 1) {
                            throw new AssertionError("Clearing invalidated a borrowed stripe");
                        }
                    }
                }
                testConcurrentAccess(a);
                testDecodeRecovery(a, b, bytes);
            }
            finally {
                CudfStripeCache.clear();
            }
            if (first.getRefCount() != before || second.getRefCount() != before ||
                    third.getRefCount() != before || large.getRefCount() != before) {
                throw new AssertionError("Leaked a cache reference or released the caller's reference");
            }
        }
    }

    private static void testDecodeRecovery(Table a, Table b, long bytes)
            throws IOException
    {
        CudfStripeCache.clear();
        CudfStripeCache.resetCounters();
        expectDecodeFailure(new OutOfMemoryError("out_of_memory"));
        expect("cacheReclaims", 0);
        expect("cacheTargetBytes", 2 * bytes);

        CudfStripeCache.put("a", a);
        CudfStripeCache.put("b", b);
        expectDecodeFailure(new OutOfMemoryError("Java heap space"));
        expect("cacheEntries", 2);
        expect("cacheReclaims", 0);

        AtomicInteger calls = new AtomicInteger();
        try (Table borrowed = CudfStripeCache.get("a").orElseThrow();
                Table decoded = CudfStripeCache.decode(() -> {
                    if (calls.incrementAndGet() == 1) {
                        throw new OutOfMemoryError("out_of_memory");
                    }
                    expect("cacheBytes", 0);
                    expect("cacheEntries", 0);
                    expect("cacheTargetBytes", bytes);
                    return new Table(b.getColumn(0));
                });
                var host = borrowed.getColumn(0).copyToHost()) {
            if (calls.get() != 2 || decoded.getColumn(0) != b.getColumn(0) || host.getInt(2) != 3) {
                throw new AssertionError("Expected one successful retry without invalidating the borrowed stripe");
            }
        }
        expect("cacheReclaims", 1);
        expect("cacheEvictions", 2);

        CudfStripeCache.put("a", a);
        expect("cacheBytes", bytes);
        expectDecodeFailure(new OutOfMemoryError("out_of_memory"), new OutOfMemoryError("out_of_memory"));
        expect("cacheReclaims", 2);
        expect("cacheEvictions", 3);
        expect("cacheTargetBytes", bytes / 2);
        CudfStripeCache.put("a", a);
        expect("cacheRejected", 1);
        expect("cacheBytes", 0);
    }

    private static void expectDecodeFailure(OutOfMemoryError... failures)
            throws IOException
    {
        AtomicInteger calls = new AtomicInteger();
        try (Table ignored = CudfStripeCache.decode(() -> {
            int index = calls.getAndIncrement();
            if (index >= failures.length) {
                throw new AssertionError("Unexpected extra decode attempt");
            }
            throw failures[index];
        })) {
            throw new AssertionError("Expected the decode failure to propagate");
        }
        catch (OutOfMemoryError failure) {
            if (calls.get() != failures.length || failure != failures[failures.length - 1]) {
                throw new AssertionError("Expected the last decode failure after " + failures.length + " attempts", failure);
            }
        }
    }

    private static void testConcurrentAccess(Table input)
            throws Exception
    {
        try (var pool = Executors.newFixedThreadPool(4)) {
            List<Future<?>> tasks = new ArrayList<>();
            for (int thread = 0; thread < 4; thread++) {
                tasks.add(pool.submit(() -> {
                    for (int i = 0; i < 32; i++) {
                        CudfStripeCache.put("stripe", input);
                        try (Table borrowed = CudfStripeCache.get("stripe").orElse(null)) {
                            if (i % 3 == 0) {
                                CudfStripeCache.clear();
                            }
                            if (borrowed != null && borrowed.getColumn(0) != input.getColumn(0)) {
                                throw new AssertionError("Unexpected copy of a cached column");
                            }
                        }
                    }
                }));
            }
            for (Future<?> task : tasks) {
                task.get();
            }
        }
    }

    private static void expect(String name, long expected)
    {
        long actual = CudfStripeCache.counters().get(name);
        if (actual != expected) {
            throw new AssertionError("%s expected %s but got %s".formatted(name, expected, actual));
        }
    }
}
