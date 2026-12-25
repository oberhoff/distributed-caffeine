/*
 * Copyright © 2023-2026 Dr. Andreas Oberhoff (All rights reserved)
 *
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
package io.github.oberhoff.distributedcaffeine;

import com.sun.management.ThreadMXBean;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a hit on a trusted copy allocates, on every way to read one: the path most calls take, whose cost no other test
 * sees, as the answers stay right. The read-through of 2026-12-25 found the key's hash string built on every hit, for a
 * check that rarely needs it. Bytes, not times, so that a busy machine changes nothing; the least of many rounds, which
 * compiled code only lowers.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("JavaPrintToLogpoint") // the bytes measured are part of the result
class InternalHitAllocationTest {

    private static final int HITS = 1_000;
    // measured 2026-12-25: 104 to 192 bytes, with the hash string built on every hit 264 to 328
    private static final long LIMIT = 230;

    @Test
    @SuppressWarnings("FutureReturnValueIgnored") // completed: only what the call allocates counts
    @Covers(operations = Operation.READ)
    void a_hit_builds_no_hash_string() {
        InMemoryDatabase database = new InMemoryDatabase();
        try (DistributedAsyncCache<String, String> cache = DistributedCaffeine
                .newBuilder(InternalCoreTest.<String, String>offered(settings -> database.openStore("cache")))
                .buildAsync()) {
            DistributedCache<String, String> synchronous = cache.synchronous();
            synchronous.put("k", "v");
            Map<String, Consumer<String>> hits = new LinkedHashMap<>();
            hits.put("getIfPresent", synchronous::getIfPresent);
            hits.put("get", key -> synchronous.get(key, k -> "loaded"));
            hits.put("asMap().get", key -> synchronous.asMap().get(key));
            hits.put("async getIfPresent", cache::getIfPresent);
            hits.put("async get", key -> cache.get(key, k -> "loaded"));
            Map<String, Long> bytes = new LinkedHashMap<>();
            hits.forEach((name, hit) -> bytes.put(name, bytesPerHit(hit)));
            System.out.println("HIT BYTES " + bytes);
            assertThat(bytes).allSatisfy((name, allocated) -> assertThat(allocated).as(name).isLessThan(LIMIT));
        }
    }

    private static long bytesPerHit(Consumer<String> hit) {
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long least = Long.MAX_VALUE;
        for (int round = 0; round < 200; round++) {
            long before = threads.getCurrentThreadAllocatedBytes();
            for (int i = 0; i < HITS; i++) {
                hit.accept("k");
            }
            least = Math.min(least, (threads.getCurrentThreadAllocatedBytes() - before) / HITS);
        }
        return least;
    }
}
