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
package io.github.oberhoff.distributedcaffeine.adapter.redis;

import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.StoredValue;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.testing.TestHashes;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static io.github.oberhoff.distributedcaffeine.AdapterConformanceTest.put;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * Two writable primaries (VISION.md, "Fault catalog"): a network split cuts the primary off from its replica and
 * Sentinel, which make the replica the primary, while clients still reach both. On a topology of its own per test, as a
 * split leaves Sentinel with stale entries. Not for a cluster: a primary without the majority of the others stops
 * taking calls after the node timeout, so no two last there.
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
abstract class RedisSplitTests {

    private static final Duration CONVERGENCE = Duration.ofSeconds(60);
    private static final String KEY = "k";

    // the image of the enclosing class
    protected abstract String image();

    // Where an instance's commands go during the split is its client's choice: Lettuce stays, Jedis and Redisson move,
    // and a reader may stay behind. Whichever server they reach, the instance's copies must follow that one, by the
    // heartbeat where the reader stayed (seen with Jedis: silent after about two beats), and once the split is over,
    // every instance follows the one primary left. An instance whose client stays as a whole cannot know of the other
    // primary, and serves what the old one has until then
    @ParameterizedTest
    @EnumSource(RedisOutage.Library.class)
    @Produces(stores = RealStore.REDIS, faults = Fault.SPLIT)
    void with_two_primaries_every_copy_follows_the_server_its_instance_reaches(RedisOutage.Library library)
            throws Exception {
        assumeFalse(image().contains("kvrocks") || image().contains("dragonfly"), "they follow by address");
        String name = RedisTestServer.freshName();
        try (RedisSentinel sentinel = new RedisSentinel(image());
             DistributedCache<String, String> first = cache(sentinel, library, name);
             DistributedCache<String, String> second = cache(sentinel, library, name)) {
            put(first, KEY, "before", CONVERGENCE);
            converges(second, "before");

            sentinel.split();
            // a client connecting now is sent to the new primary
            RedisOutage.Client late = sentinel.ownClient(library);
            try (Store store = RedisAdapter.newBuilder(late.driver(), name).build()
                    .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))) {
                byte[] during = "during".getBytes(StandardCharsets.UTF_8);
                store.write(List.of(Write.value(TestHashes.of(KEY).toHex(), during, during, 1)));
            } finally {
                late.client().close();
            }
            for (DistributedCache<String, String> cache : List.of(first, second)) {
                long[] since = {System.nanoTime()};
                assertThat(awaitUpTo(() -> {
                    if (!followsItsServer(cache)) {
                        since[0] = System.nanoTime();
                    }
                    return System.nanoTime() - since[0] > Duration.ofSeconds(3).toNanos();
                }, CONVERGENCE, Duration.ofMillis(100))).as("follows its server for 3 s on end: "
                        + cache.distributedStats()).isTrue();
            }

            sentinel.heal();
            put(first, KEY, "healed", CONVERGENCE);
            converges(second, "healed");
            converges(first, "healed");
        }
    }

    private static DistributedCache<String, String> cache(RedisSentinel sentinel, RedisOutage.Library library,
                                                          String name) {
        RedisDriver driver = switch (library) {
            case LETTUCE -> LettuceRedis.of(sentinel.client);
            case JEDIS -> JedisRedis.of(sentinel.jedis);
            case REDISSON -> RedissonRedis.of(sentinel.redisson);
        };
        return DistributedCaffeine.<String, String>newBuilder(RedisAdapter.newBuilder(driver, name).build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withHashProvider((key, hasher) -> TestHashes.of(key))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1))
                        .withOperationTimeout(Duration.ofSeconds(2)).withHeartbeatInterval(Duration.ofSeconds(2)))
                .build();
    }

    private static boolean followsItsServer(DistributedCache<String, String> cache) {
        try {
            StoredValue<String> stored = cache.distributedPolicy().store().get(KEY);
            String held = cache.policy().getIfPresentQuietly(KEY);
            return held == null || (stored != null && held.equals(stored.value()));
        } catch (StoreException e) {
            return false;
        }
    }

    private static void converges(DistributedCache<String, String> cache, String value) {
        assertThat(awaitUpTo(() -> {
            try {
                return value.equals(cache.getIfPresent(KEY));
            } catch (StoreException e) {
                return false;
            }
        }, CONVERGENCE, Duration.ofMillis(200))).as("converges on " + value).isTrue();
    }
}
