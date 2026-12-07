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

import io.github.oberhoff.distributedcaffeine.EndToEndBenchmark;
import io.github.oberhoff.distributedcaffeine.GapBenchmark;
import io.github.oberhoff.distributedcaffeine.MissBenchmark;
import io.github.oberhoff.distributedcaffeine.RefillBenchmark;
import io.github.oberhoff.distributedcaffeine.StoreDeadlineBenchmark;
import io.github.oberhoff.distributedcaffeine.experiments.ManyCachesExperiment;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * The end-to-end benchmark (see {@link EndToEndBenchmark}) on Redis 8, through each client library, and on Valkey 9,
 * Dragonfly 2 (on its defaults and with {@code --lock_on_hashtags}) and Kvrocks 2 through Lettuce, each a single
 * server in a local container. Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(1_800)
@SuppressWarnings({"java:S2699", "JavaPrintToLogpoint"}) // an experiment prints what it measures, it asserts nothing
class RedisBenchmarkExperimentTest {

    private static void measure(String image, String label, Function<RedisTestServer, RedisDriver> driver,
                                String... arguments) throws Exception {
        try (RedisTestServer server = new RedisTestServer(image, arguments);
             RedisCacheBackend backend = new RedisCacheBackend(driver.apply(server))) {
            EndToEndBenchmark.run(label, backend);
            // what the server itself spent per command, against what the client waited: the difference is the
            // transport (Docker Desktop stalls requests above a few KB, VISION.md, "Not the library")
            System.out.println("server time per command (INFO commandstats):");
            server.admin.sync().info("commandstats").lines()
                    .filter(line -> line.startsWith("cmdstat_eval") || line.startsWith("cmdstat_xread"))
                    .forEach(line -> System.out.println("  " + line));
        }
    }

    @Test
    void measures_a_deadline_for_store_calls_on_redis_through_jedis() throws Exception {
        try (RedisTestServer server = new RedisTestServer("redis:8")) {
            StoreDeadlineBenchmark.run("Redis 8 through Jedis (single server, local container)",
                    () -> new RedisCacheBackend(JedisRedis.of(server.jedis)));
        }
    }

    @Test
    void measures_a_refill_while_serving_on_redis_through_lettuce() throws Exception {
        try (RedisTestServer server = new RedisTestServer("redis:8");
             RedisCacheBackend backend = new RedisCacheBackend(LettuceRedis.of(server.client))) {
            RefillBenchmark.run("Redis 8 through Lettuce (single server, local container)", backend, 3, 10_000,
                    100_000);
            RefillBenchmark.run("Redis 8 through Lettuce (single server, local container)", backend, 1_024, 10_000,
                    100_000);
        }
    }

    @Test
    void measures_catching_up_after_a_gap() {
        try (RedisTestServer server = new RedisTestServer("redis:8");
             RedisCacheBackend backend = new RedisCacheBackend(LettuceRedis.of(server.client))) {
            GapBenchmark.run("Redis 8 through Lettuce (single server, local container)", backend, 1_024, 10_000,
                    100_000);
        }
    }

    @Test
    void measures_redis_through_lettuce() throws Exception {
        measure("redis:8", "Redis 8 through Lettuce (single server, local container)",
                server -> LettuceRedis.of(server.client));
    }

    @Test
    void measures_redis_through_jedis() throws Exception {
        measure("redis:8", "Redis 8 through Jedis (single server, local container)",
                server -> JedisRedis.of(server.jedis));
    }

    @Test
    void measures_redis_through_redisson() throws Exception {
        measure("redis:8", "Redis 8 through Redisson (single server, local container)",
                server -> RedissonRedis.of(server.redisson));
    }

    @Test
    void measures_valkey_through_lettuce() throws Exception {
        measure("valkey/valkey:9", "Valkey 9 through Lettuce (single server, local container)",
                server -> LettuceRedis.of(server.client));
    }

    @Test
    void measures_dragonfly_through_lettuce() throws Exception {
        measure("docker.dragonflydb.io/dragonflydb/dragonfly:v2.0.2",
                "Dragonfly 2.0.2 through Lettuce (single server, local container)",
                server -> LettuceRedis.of(server.client));
    }

    // as RedisAdapter advises: the cache's keys locked by their hashtag, not one by one across Dragonfly's threads
    @Test
    void measures_dragonfly_locking_on_hashtags_through_lettuce() throws Exception {
        measure("docker.dragonflydb.io/dragonflydb/dragonfly:v2.0.2",
                "Dragonfly 2.0.2 with --lock_on_hashtags through Lettuce (single server, local container)",
                server -> LettuceRedis.of(server.client), "--lock_on_hashtags");
    }

    // on disk (RocksDB), unlike the in-memory servers above
    @Test
    void measures_kvrocks_through_lettuce() throws Exception {
        measure("apache/kvrocks:2.17.0", "Kvrocks 2.17.0 through Lettuce (single server, local container)",
                server -> LettuceRedis.of(server.client));
    }

    @Test
    void measures_a_miss_split_into_its_parts_on_redis_through_lettuce() {
        try (RedisTestServer server = new RedisTestServer("redis:8");
             RedisCacheBackend backend = new RedisCacheBackend(LettuceRedis.of(server.client))) {
            MissBenchmark.run("Redis 8 through Lettuce (single server, local container)", backend);
        }
    }

    // one driver for every cache, so that they share its stream reader; the server's commands, the experiment's own
    // included
    @Test
    @Tag(ManyCachesExperiment.TAG)
    void measures_many_caches_on_one_store_on_redis_through_lettuce() throws Exception {
        try (RedisTestServer server = new RedisTestServer("redis:8")) {
            RedisDriver driver = LettuceRedis.of(server.client);
            String keyspace = RedisTestServer.freshName();
            ManyCachesExperiment.run("Redis 8 through Lettuce (single server, local container)",
                    new ManyCachesExperiment.Backend() {
                        @Override
                        public Adapter<String, String> adapter(String discriminator) {
                            return RedisAdapter.newBuilder(driver, keyspace).withDiscriminator(discriminator).build();
                        }

                        @Override
                        public long serverOperations() {
                            return server.admin.sync().info("stats").lines()
                                    .filter(line -> line.startsWith("total_commands_processed:"))
                                    .mapToLong(line -> Long.parseLong(line.substring(line.indexOf(':') + 1).trim()))
                                    .sum();
                        }

                        // the commands by name; INFO counts those a script runs one by one, so EVALSHA and the
                        // commands inside it both appear
                        @Override
                        public Map<String, Long> serverOperationsByKind() {
                            Map<String, Long> calls = new HashMap<>();
                            server.admin.sync().info("commandstats").lines()
                                    .filter(line -> line.startsWith("cmdstat_"))
                                    .forEach(line -> {
                                        String name = line.substring("cmdstat_".length(), line.indexOf(':'));
                                        String rest = line.substring(line.indexOf("calls=") + "calls=".length());
                                        calls.put(name, Long.parseLong(rest.substring(0, rest.indexOf(','))));
                                    });
                            return calls;
                        }
                    }, 0, 1, 50, 100, 200);
        }
    }
}
