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

import io.github.oberhoff.distributedcaffeine.AdapterOutageTest;
import io.github.oberhoff.distributedcaffeine.CacheBackend;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest;
import io.github.oberhoff.distributedcaffeine.InternalDistributionTest;
import io.github.oberhoff.distributedcaffeine.InternalRecoveryTest;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The suites on a cluster of one Redis, Valkey or Dragonfly image (the subclass names it): both contracts and the
 * failover of a cache's primary through each client library (not on Dragonfly, whose control plane fails over), the
 * cache suites (core, distribution, recovery) through Lettuce; each cache in a keyspace of its own, so on a slot of its
 * own. The cluster is started with the class and stopped after its suites.
 *
 * @author Andreas Oberhoff
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class RedisClusterTests {

    private final RedisCluster cluster;

    RedisClusterTests(String image) {
        this.cluster = new RedisCluster(image);
    }

    RedisClusterTests(String image, RedisCluster.Kind kind) {
        this.cluster = new RedisCluster(image, kind);
    }

    @AfterAll
    void stopCluster() {
        cluster.close();
    }

    // a node refusing a read across hash slots, as a managed service sharding behind one endpoint does, which the
    // feed's fake assumes (RedisFeedExplorationTest; VISION.md, "Phase 4, the work list", item 3): each library,
    // reaching the node as a single server, reports it as the refusal the feed tells apart (REFUSED, naming CROSSSLOT:
    // RedisFeed), so that the feed splits its reader by keyspace. A node that answers instead (no slots enforced) is
    // a single server to the feed, which reads every keyspace at once
    @Test
    void a_node_refusing_a_read_across_hash_slots_is_reported_as_the_refusal_the_feed_tells_apart() throws Exception {
        String url = "redis://127.0.0.1:" + cluster.firstPort();
        io.lettuce.core.RedisClient lettuce = io.lettuce.core.RedisClient.create(url);
        redis.clients.jedis.RedisClient jedis = redis.clients.jedis.RedisClient.create("127.0.0.1",
                cluster.firstPort());
        org.redisson.config.Config config = new org.redisson.config.Config();
        config.useSingleServer().setAddress(url);
        org.redisson.api.RedissonClient redisson = org.redisson.Redisson.create(config);
        Map<String, String> refused = new TreeMap<>();
        try {
            Map<String, RedisDriver> drivers = Map.of("Lettuce", LettuceRedis.of(lettuce), "Jedis",
                    JedisRedis.of(jedis), "Redisson", RedissonRedis.of(redisson));
            for (Map.Entry<String, RedisDriver> driver : drivers.entrySet()) {
                try (RedisSession session = driver.getValue().open(Duration.ofSeconds(5));
                     RedisStreamReader reader = session.openReader()) {
                    try {
                        reader.readAsync(Map.of("{a}:stream", "0-0", "{b}:stream", "0-0"), Duration.ofMillis(100), 10)
                                .get(30, TimeUnit.SECONDS);
                        refused.put(driver.getKey(), "answered");
                    } catch (ExecutionException e) {
                        refused.put(driver.getKey(), e.getCause() instanceof RedisCommandException failure
                                && failure.kind() == RedisCommandException.Kind.REFUSED
                                && String.valueOf(failure.getMessage()).contains("CROSSSLOT") ? "refused"
                                : "failed otherwise: " + e.getCause());
                    }
                }
            }
        } finally {
            redisson.shutdown();
            jedis.close();
            lettuce.shutdown();
        }
        assertThat(refused.values()).as("refused or answered: " + refused)
                .allMatch(outcome -> outcome.equals("refused") || outcome.equals("answered"));
        assertThat(Set.copyOf(refused.values())).as("each library alike: " + refused).hasSize(1);
    }

    // a cluster connection is several, one or more per node, which each cache had anew
    @Test
    void the_caches_of_a_lettuce_cluster_client_share_its_connections() {
        io.lettuce.core.cluster.RedisClusterClient client = cluster.lettuceCounted();
        try (io.lettuce.core.RedisClient lettuce = io.lettuce.core.RedisClient.create()) {
            RedisStoreTests.assertShared(LettuceRedis.of(client), RedisTestServer.freshName(),
                    cluster.ports().stream().map(port -> lettuce.connect(io.lettuce.core.RedisURI.create(
                            "127.0.0.1", port)).sync()).toList());
        } finally {
            client.shutdown();
        }
    }

    @Nested
    class LettuceOutages extends AdapterOutageTest {

        @Override
        protected Outage outage() {
            return new RedisOutage(() -> cluster.ownClient(RedisOutage.Library.LETTUCE), cluster::containers,
                    cluster.losesPrimary() ? cluster::withoutPrimary : null, false, cluster::describe,
                    cluster::awaitSettled);
        }
    }

    @Nested
    class JedisOutages extends AdapterOutageTest {

        @Override
        protected Outage outage() {
            return new RedisOutage(() -> cluster.ownClient(RedisOutage.Library.JEDIS), cluster::containers,
                    cluster.losesPrimary() ? cluster::withoutPrimary : null, true, cluster::describe,
                    cluster::awaitSettled);
        }
    }

    @Nested
    class RedissonOutages extends AdapterOutageTest {

        @Override
        protected Outage outage() {
            return new RedisOutage(() -> cluster.ownClient(RedisOutage.Library.REDISSON), cluster::containers,
                    cluster.losesPrimary() ? cluster::withoutPrimary : null, false, cluster::describe,
                    cluster::awaitSettled);
        }
    }

    @Nested
    class StoreContract extends RedisStoreContractTest {

        @Override
        protected RedisClusterCommands<String, String> admin() {
            return cluster.admin.sync();
        }

        @Override
        protected RedisDriver driver() {
            return LettuceRedis.of(cluster.client);
        }
    }

    @Nested
    class ChangeFeedContract extends RedisChangeFeedContractTest {

        @Override
        protected RedisOutage.Client clientTimingOutAfter(Duration timeout) {
            return cluster.ownClient(RedisOutage.Library.LETTUCE, timeout);
        }

        @Override
        protected RedisClusterCommands<String, String> admin() {
            return cluster.admin.sync();
        }

        @Override
        protected RedisDriver driver() {
            return LettuceRedis.of(cluster.client);
        }
    }

    @Nested
    class Core extends InternalCoreTest {

        @Override
        protected CacheBackend backend() {
            return new RedisCacheBackend(LettuceRedis.of(cluster.client));
        }
    }

    @Nested
    class Distribution extends InternalDistributionTest {

        @Override
        protected CacheBackend backend() {
            return new RedisCacheBackend(LettuceRedis.of(cluster.client));
        }
    }

    @Nested
    class Recovery extends InternalRecoveryTest {

        @Override
        protected CacheBackend backend() {
            return new RedisCacheBackend(LettuceRedis.of(cluster.client));
        }
    }

    @Nested
    class JedisStoreContract extends RedisStoreContractTest {

        @Override
        protected RedisClusterCommands<String, String> admin() {
            return cluster.admin.sync();
        }

        @Override
        protected RedisDriver driver() {
            return JedisRedis.of(cluster.jedis);
        }
    }

    @Nested
    class JedisChangeFeedContract extends RedisChangeFeedContractTest {

        @Override
        protected RedisOutage.Client clientTimingOutAfter(Duration timeout) {
            return cluster.ownClient(RedisOutage.Library.JEDIS, timeout);
        }

        @Override
        protected RedisClusterCommands<String, String> admin() {
            return cluster.admin.sync();
        }

        @Override
        protected RedisDriver driver() {
            return JedisRedis.of(cluster.jedis);
        }
    }

    @Nested
    class RedissonStoreContract extends RedisStoreContractTest {

        @Override
        protected RedisClusterCommands<String, String> admin() {
            return cluster.admin.sync();
        }

        @Override
        protected RedisDriver driver() {
            return RedissonRedis.of(cluster.ownRedisson(getClass()));
        }
    }

    @Nested
    class RedissonChangeFeedContract extends RedisChangeFeedContractTest {

        @Override
        protected RedisOutage.Client clientTimingOutAfter(Duration timeout) {
            return cluster.ownClient(RedisOutage.Library.REDISSON, timeout);
        }

        @Override
        protected RedisClusterCommands<String, String> admin() {
            return cluster.admin.sync();
        }

        @Override
        protected RedisDriver driver() {
            return RedissonRedis.of(cluster.ownRedisson(getClass()));
        }
    }

    @Nested
    class Feed extends RedisFeedTests {

        @Override
        protected RedisClusterCommands<String, String> admin() {
            return cluster.admin.sync();
        }

        @Override
        protected RedisDriver driver() {
            return LettuceRedis.of(cluster.client);
        }
    }

    @Nested
    class LettuceFailover extends RedisFailoverTests {

        @Override
        protected RedisTopology topology() {
            return cluster;
        }

        @Override
        protected RedisDriver driver() {
            return LettuceRedis.of(cluster.client);
        }
    }

    @Nested
    class JedisFailover extends RedisFailoverTests {

        @Override
        protected RedisTopology topology() {
            return cluster;
        }

        @Override
        protected RedisDriver driver() {
            return JedisRedis.of(cluster.jedis);
        }
    }

    @Nested
    class RedissonFailover extends RedisFailoverTests {

        @Override
        protected RedisTopology topology() {
            return cluster;
        }

        @Override
        protected RedisDriver driver() {
            return RedissonRedis.of(cluster.ownRedisson(getClass()));
        }
    }
}
