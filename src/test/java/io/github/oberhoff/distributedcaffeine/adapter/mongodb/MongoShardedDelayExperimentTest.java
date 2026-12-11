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
package io.github.oberhoff.distributedcaffeine.adapter.mongodb;

import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;

/**
 * How late a change reaches the other instances on a sharded cluster with an idle shard, and how often the heartbeat
 * at its default takes the feed for silent, by the shards' no-op interval (MongoDB's default: 10 s). Only with
 * {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@SuppressWarnings("java:S2699") // an experiment reports what it measures
class MongoShardedDelayExperimentTest {

    private static final int WRITES = 20;

    @ParameterizedTest
    @CsvSource({"mongo:4.4, 10", "mongo:5, 10", "mongo:5, 1", "mongo:6, 10", "mongo:7, 10", "mongo:8, 10",
            "mongo:9, 10"})
    void the_delay_of_a_change_by_the_no_op_interval(String image, int noopSeconds) {
        System.setProperty(MongoTestDatabase.NOOP_SECONDS, Integer.toString(noopSeconds));
        try (MongoTestDatabase database = MongoTestDatabase.start(image, MongoTopology.SHARDED_CLUSTER);
             DistributedCache<String, String> writer = cache(database);
             DistributedCache<String, String> holder = cache(database)) {
            Random random = new Random(1);
            List<Long> delays = new ArrayList<>();
            long began = System.nanoTime();
            for (int i = 0; i < WRITES; i++) {
                writer.put("k", "v" + i);
                String old = holder.get("k", key -> "loaded");
                pause(random.nextInt(3_000)); // at any moment between two no-ops
                long start = System.nanoTime();
                writer.put("k", "w" + i);
                awaitUpTo(() -> !String.valueOf(old).equals(holder.policy().getIfPresentQuietly("k")),
                        Duration.ofSeconds(30), Duration.ofMillis(5));
                delays.add((System.nanoTime() - start) / 1_000_000);
            }
            // then at rest, only the heartbeats
            pause(60_000);
            delays.sort(null);
            System.out.printf("DELAY %s, no-op every %d s: an old copy kept for %d ms (median), %d ms (longest); in"
                            + " %d s: silences %d, gaps %d%n", image, noopSeconds, delays.get(WRITES / 2),
                    delays.get(WRITES - 1), (System.nanoTime() - began) / 1_000_000_000L,
                    holder.distributedStats().silenceCount(), holder.distributedStats().gapCount());
        } finally {
            System.clearProperty(MongoTestDatabase.NOOP_SECONDS);
        }
    }

    private static DistributedCache<String, String> cache(MongoTestDatabase database) {
        return DistributedCaffeine.<String, String>newBuilder(
                        MongoAdapter.newBuilder(database.client, "delay", "cache").build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .build();
    }
}
