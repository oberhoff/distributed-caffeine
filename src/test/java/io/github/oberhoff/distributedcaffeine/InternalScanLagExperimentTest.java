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

import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.LockSupport;

/**
 * What polls on a lagging replica do to a holder (VISION.md, "Weighed and deferred": a read/write-splitting proxy):
 * per lag, whether the holder ends up with the new value, and the silences and gaps on the way, with the production
 * defaults (poll interval, overlap, heartbeat). An experiment ({@code -Dexperiments=true}), printing its findings.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
// every cache is closed at the end of its round; an experiment reports what it measures
@SuppressWarnings({"resource", "java:S2699"})
class InternalScanLagExperimentTest {

    @Test
    void polls_on_a_lagging_replica() {
        for (long lagMillis : new long[] {1_000, 2_500, 4_000, 8_000}) {
            InMemoryDatabase database = new InMemoryDatabase(StoreProfile.JDBC);
            List<DistributedCache<String, String>> caches = new ArrayList<>();
            try {
                DistributedCache<String, String> writer = cache(database, caches);
                DistributedCache<String, String> holder = cache(database, caches);
                writer.put("k", "v1");
                String first = holder.get("k", ignored -> "loaded");
                database.setScanLag(Duration.ofMillis(lagMillis));
                writer.put("k", "v2");
                long start = System.nanoTime();
                long sawNewAt = -1;
                while (System.nanoTime() - start < Duration.ofMillis(lagMillis + 10_000).toNanos()) {
                    String held = holder.policy().getIfPresentQuietly("k");
                    if (sawNewAt < 0 && !"v1".equals(held)) {
                        sawNewAt = (System.nanoTime() - start) / 1_000_000;
                    }
                    LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
                }
                DistributedStats stats = holder.distributedStats();
                System.out.printf("LAG %5d ms: first %s, held at the end %s, the old copy gone after %s ms;"
                                + " silences %d, gaps %d, interruptions %d, state %s%n", lagMillis, first,
                        holder.policy().getIfPresentQuietly("k"), sawNewAt < 0 ? "never" : sawNewAt,
                        stats.silenceCount(), stats.gapCount(), stats.interruptionCount(),
                        holder.distributedPolicy().synchronizationState());
            } finally {
                caches.forEach(DistributedCache::close);
            }
        }
    }

    private static DistributedCache<String, String> cache(InMemoryDatabase database,
                                                          List<DistributedCache<String, String>> caches) {
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(
                        settings -> database.openStore("cache"))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .build();
        caches.add(cache);
        return cache;
    }
}
