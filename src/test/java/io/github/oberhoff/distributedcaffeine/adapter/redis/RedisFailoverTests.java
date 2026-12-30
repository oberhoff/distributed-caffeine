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
import io.github.oberhoff.distributedcaffeine.DistributedExpiry;
import io.github.oberhoff.distributedcaffeine.DistributedPolicy;
import io.github.oberhoff.distributedcaffeine.DistributedStats;
import io.github.oberhoff.distributedcaffeine.StoreConfigurer;
import io.github.oberhoff.distributedcaffeine.StoredValue;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.testing.FailoverLoad;
import io.github.oberhoff.distributedcaffeine.testing.TestHashes;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import io.github.oberhoff.distributedcaffeine.testing.VisibilityAcrossFailover;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Redis adapter on a primary with a replica, under Sentinel or in a cluster, while the primary changes (in a
 * cluster also while the slot moves to another primary): two caches (each its own
 * driver, as two applications) keep writing through a failover, and a write the failover loses is dropped by both,
 * never shadowing a later one. A write is lost by running the store's write script with replication switched off
 * ({@code redis.set_repl}): the primary applies and announces it, the replica never gets the row, the entry or the
 * counter, as after a primary failing before it replicated. (Pausing the replica's container does not lose it: the
 * kernel still takes the replication stream, which the replica applies once resumed.)
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
abstract class RedisFailoverTests {

    private static final Duration LONG = Duration.ofHours(1);
    private static final Duration CONVERGENCE = Duration.ofSeconds(60);
    // the one key the tests write, and its hash as the caches' hash provider (TestHashes) gives it, for the test's own
    // writes to the store
    private static final String KEY = "k";
    private static final String HASH = TestHashes.of(KEY).toHex();

    private final RedisTopology topology = topology();
    private final String name = RedisTestServer.freshName();
    // the row of the key, whose primary fails over
    private final String row = new RedisKeys(name, RedisAdapter.DEFAULT_DISCRIMINATOR).row(HASH);
    private final List<AutoCloseable> closeables = new ArrayList<>();

    // the topology of the enclosing image
    protected abstract RedisTopology topology();

    // the binding under test: a new driver of the topology's client of its library, one per cache, as two
    // applications would have
    protected abstract RedisDriver driver();

    @BeforeEach
    void requireFailover() {
        Assumptions.assumeTrue(topology.failsOver(), "the topology fails over only by its control plane");
    }

    @AfterEach
    void closeAll() throws Exception {
        for (int i = closeables.size() - 1; i >= 0; i--) {
            closeables.get(i).close();
        }
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private RedisAdapter<String, String> adapter() {
        return RedisAdapter.newBuilder(driver(), name).build();
    }

    // a cache noticing a silent feed within seconds, and giving up on a paused primary within two; a key is its own
    // hash, so its row can be read directly
    private DistributedCache<String, String> cache() {
        return cache(store -> store.expireEverywhereAfterWrite(LONG));
    }

    private DistributedCache<String, String> cache(UnaryOperator<StoreConfigurer<String, String>> expiry) {
        return track(DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withHashProvider((key, hasher) -> TestHashes.of(key))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> expiry.apply(store).withMaximumSize(10_000)
                        .withOperationTimeout(Duration.ofSeconds(2)).withHeartbeatInterval(Duration.ofSeconds(2)))
                .build());
    }

    // puts the key, until the store takes it: a failover refuses writes for a moment
    private static void put(DistributedCache<String, String> cache, String value) {
        AtomicReference<@Nullable StoreException> last = new AtomicReference<>();
        boolean written = awaitUpTo(() -> {
            try {
                cache.put(KEY, value);
                return true;
            } catch (StoreException e) {
                last.set(e);
                return false;
            }
        }, CONVERGENCE, Duration.ofMillis(200));
        assertThat(written).as(() -> {
            StoreException failure = last.get();
            return "put " + value + " within " + CONVERGENCE + "; last failure: "
                    + (failure == null ? "none" : failure + ", caused by " + failure.getCause());
        }).isTrue();
    }

    private static @Nullable String quietly(DistributedCache<String, String> cache) {
        try {
            return cache.getIfPresent(KEY);
        } catch (StoreException e) {
            return "failed";
        }
    }

    private static void converges(DistributedCache<String, String> cache, String value) {
        assertThat(awaitUpTo(() -> value.equals(quietly(cache)), CONVERGENCE, Duration.ofMillis(200)))
                .as(() -> "converges on " + value + ", last " + quietly(cache) + diagnosis(cache)).isTrue();
    }

    // on a failure only: whether the copy answered is trusted or checked (a read answering what the store lacks was
    // trusted, so no gap reached it, or a check confirmed it against the old primary), what the store holds now, and
    // the cache's gaps, interruptions and revalidations (VISION.md, "Open work": a write lost with a clock ahead)
    private static String diagnosis(DistributedCache<String, String> cache) {
        String stored;
        try {
            StoredValue<String> value = cache.distributedPolicy().store().get(KEY);
            stored = value == null ? "nothing" : value.value();
        } catch (StoreException e) {
            stored = "failed: " + e.getMessage();
        }
        return "; held quietly " + cache.policy().getIfPresentQuietly(KEY) + ", the store " + stored + ", state "
                + cache.distributedPolicy().synchronizationState() + ", " + cache.distributedStats();
    }

    // the store's write script, its writes not replicated
    private static final RedisScript UNREPLICATED = RedisScript.of("unreplicated", RedisScript.Reply.ARRAY,
            "redis.set_repl(redis.REPL_NONE)\n" + RedisScripts.WRITE.source());
    // the same on a primary whose clock runs an hour ahead of its replica's: its versions' floor raised by an hour
    // (the write time and the stream's trimming, which also read the clock, left alone, so the entry is still read)
    private static final String FLOOR = "local floor = math.floor(now / 1000) - tonumber(ARGV[1])";
    private static final RedisScript UNREPLICATED_AHEAD = RedisScript.of("unreplicated-ahead",
            RedisScript.Reply.ARRAY, UNREPLICATED.source().replace(FLOOR, FLOOR + " + 3600000"));

    @Test
    void writing_rides_out_a_failover() {
        DistributedCache<String, String> writer = cache();
        DistributedCache<String, String> holder = cache();
        put(writer, "before");
        assertThat(holder.getIfPresent(KEY)).isEqualTo("before");
        int primary = topology.primary(row);

        topology.failover(row);

        assertThat(topology.primary(row)).as("the replica is primary now").isNotEqualTo(primary);
        put(writer, "after");
        converges(holder, "after");
        converges(writer, "after");
    }

    // a renewal after a read (DistributedExpiry#expireAfterRead) due while the primary dies: it rides out the failover
    // and renews the row, or fails, and the copy falls back to its row's time. Either way, past the value's first time
    // no instance serves a value the store no longer has
    @Test
    void a_renewal_while_the_primary_dies_renews_or_falls_back_never_outliving_the_stored_value() {
        Assumptions.assumeTrue(topology.revives(), "a killed node does not return as a replica here");
        Duration idle = Duration.ofSeconds(5);
        DistributedExpiry<String, String> expiry = DistributedExpiry.accessing((key, value) -> idle);
        DistributedCache<String, String> reader = cache(store -> store.expireEverywhereAfter(expiry));
        put(reader, "v");
        long written = System.nanoTime();
        pause(1_000);
        assertThat(reader.getIfPresent(KEY)).as("read: extended until six seconds after the write").isEqualTo("v");

        try {
            // the renewal is due half the duration before the row's time, two and a half seconds after the write, and
            // goes out at the next check, once a second from the read, about three seconds after the write: the primary
            // dies in between, so that the renewal meets the failover
            pause(Math.max(0, 2_500 - (System.nanoTime() - written) / 1_000_000));
            topology.kill(row);
            pause(Math.max(0, 7_000 - (System.nanoTime() - written) / 1_000_000));

            DistributedStats stats = reader.distributedStats();
            assertThat(stats.renewedCount() + stats.renewalRefusedCount() + stats.renewalFailedCount())
                    .as("the renewal went out").isPositive();
            String held = reader.policy().getIfPresentQuietly(KEY);
            if (held != null) {
                String stored = null;
                boolean read = false;
                long until = System.nanoTime() + CONVERGENCE.toNanos();
                while (!read && System.nanoTime() < until) {
                    try {
                        StoredValue<String> value = reader.distributedPolicy().store().get(KEY);
                        stored = value == null ? null : value.value();
                        read = true;
                    } catch (StoreException e) {
                        pause(200);
                    }
                }
                assertThat(stored).as("a copy past the value's first time is the stored value, " + stats)
                        .isEqualTo(held);
            }
        } finally {
            topology.revive();
        }
    }

    // killed rather than failed over by hand, so that it hands nothing over: the writer's commands fail until the
    // replica took over (Sentinel's or the cluster's view), the readers lose their connection; afterwards both caches
    // read, write and hear each other. The killed node is started again for the next tests
    @Test
    void writing_rides_out_the_primary_dying_abruptly() {
        Assumptions.assumeTrue(topology.revives(), "a killed node does not return as a replica here");
        DistributedCache<String, String> writer = cache();
        DistributedCache<String, String> holder = cache();
        put(writer, "before");
        assertThat(holder.getIfPresent(KEY)).isEqualTo("before");
        int primary = topology.primary(row);

        try {
            topology.kill(row);
            assertThat(topology.primary(row)).as("the replica is primary now").isNotEqualTo(primary);
            put(writer, "after");
            converges(holder, "after");
            converges(writer, "after");
        } finally {
            topology.revive();
        }
        put(writer, "revived");
        converges(holder, "revived");
    }

    // calls in flight on three instances while the primary goes (FailoverLoad)
    @Test
    @SuppressWarnings("java:S2699") // FailoverLoad asserts
    void every_cache_agrees_with_the_store_after_a_failover_under_load() throws Throwable {
        Assumptions.assumeTrue(topology.revives(), "a killed node does not return as a replica here");
        try {
            FailoverLoad.across(List.of(cache(), cache(), cache()), () -> topology.kill(row));
        } finally {
            topology.revive();
        }
    }

    // a message read at once on other connections while the primary goes (VISION.md, "Phase 4, the work list",
    // item 1; VisibilityAcrossFailover)
    @Test
    @SuppressWarnings("java:S2699") // VisibilityAcrossFailover asserts
    void a_message_is_visible_at_once_on_other_connections_across_a_failover() throws Throwable {
        Assumptions.assumeTrue(topology.revives(), "a killed node does not return as a replica here");
        try {
            VisibilityAcrossFailover.across(() -> adapter().createStore(TestStoreSettings.of(Format.BINARY,
                    Format.BINARY)), () -> topology.kill(row));
        } finally {
            topology.revive();
        }
    }

    // a refill across the primary dying (VISION.md, "Refill while serving"): the mark and the fill replicated before,
    // invalidateAllBeforeMark retried until the replica that took over takes it, as an application retries a failed
    // call (it is idempotent); then both caches drop what the refill did not write and keep what it did
    @Test
    void a_refill_rides_out_the_primary_dying_abruptly() {
        Assumptions.assumeTrue(topology.revives(), "a killed node does not return as a replica here");
        DistributedCache<String, String> writer = cache();
        DistributedCache<String, String> holder = cache();
        writer.putAll(Map.of("stale", "old", "fill", "old"));
        assertThat(holder.getIfPresent("stale")).isEqualTo("old");
        pause(50);
        DistributedPolicy.Mark mark = writer.distributedPolicy().store().mark();
        writer.put("fill", "new");
        pause(500); // replicated: the replica taking over has the fill

        try {
            topology.kill(row);
            assertThat(awaitUpTo(() -> {
                try {
                    writer.distributedPolicy().store().invalidateAllBeforeMark(mark);
                    return true;
                } catch (StoreException e) {
                    return false;
                }
            }, CONVERGENCE, Duration.ofMillis(200))).as("invalidated on the new primary").isTrue();
            for (DistributedCache<String, String> cache : List.of(writer, holder)) {
                assertThat(awaitUpTo(() -> quietly(cache, "stale") == null, CONVERGENCE, Duration.ofMillis(200)))
                        .as("the key the refill did not write dropped").isTrue();
                assertThat(awaitUpTo(() -> "new".equals(quietly(cache, "fill")), CONVERGENCE,
                        Duration.ofMillis(200))).as("the refill's write kept").isTrue();
            }
        } finally {
            topology.revive();
        }
    }

    private static @Nullable String quietly(DistributedCache<String, String> cache, String key) {
        try {
            return cache.getIfPresent(key);
        } catch (StoreException e) {
            return "failed";
        }
    }

    // resharding in a cluster: while a writer keeps writing, the slot of the cache's keyspace moves to another primary
    // with every key in it (the stream included, its entries and IDs kept); afterwards both caches still read, write
    // and hear each other
    @Test
    void writing_rides_out_the_slot_moving() throws InterruptedException {
        Assumptions.assumeTrue(topology instanceof RedisCluster, "a slot moves only in a cluster");
        DistributedCache<String, String> writer = cache();
        DistributedCache<String, String> holder = cache();
        put(writer, "before");
        converges(holder, "before");
        int primary = topology.primary(row);
        AtomicBoolean moving = new AtomicBoolean(true);
        AtomicInteger written = new AtomicInteger();
        Thread writing = new Thread(() -> {
            while (moving.get()) {
                try {
                    writer.put(KEY, "during-" + written.incrementAndGet());
                } catch (StoreException e) {
                    // refused while the slot moves (TRYAGAIN, a redirect not yet followed): nothing applied
                }
            }
        }, "writing while the slot moves");
        writing.start();
        try {
            ((RedisCluster) topology).move(row);
        } finally {
            moving.set(false);
            writing.join();
        }

        assertThat(topology.primary(row)).as("another primary owns the slot now").isNotEqualTo(primary);
        put(writer, "after");
        converges(holder, "after");
        converges(writer, "after");
    }

    // what a subscription compares with every heartbeat: the same while a server leads, another after a failover. The
    // old primary killed and started again first where it returns, so that the servers' start times, all Kvrocks tells,
    // lie apart
    @Test
    void the_server_told_changes_with_a_failover_only() {
        assertThat(RedisStore.sameServer("started:100:5", "started:101:5")).as("known to the second").isTrue();
        assertThat(RedisStore.sameServer("started:100:5", "started:102:5")).as("started later").isFalse();
        assertThat(RedisStore.sameServer("started:100:5", "started:100:6")).as("other memory").isFalse();
        put(cache(), "v");
        if (topology.revives()) {
            topology.kill(row);
            topology.revive();
        }
        // opened again while the node just started resets connections, as an application building a cache would (the
        // nightly, 2026-12-30, Kvrocks 2 cluster)
        AtomicReference<@Nullable RedisStore> opened = new AtomicReference<>();
        assertThat(awaitUpTo(() -> {
            try {
                opened.set((RedisStore) track(adapter().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))));
                return true;
            } catch (StoreException e) {
                return false;
            }
        }, CONVERGENCE, Duration.ofMillis(200))).as("a store opened").isTrue();
        RedisStore store = requireNonNull(opened.get());
        AtomicReference<@Nullable String> told = new AtomicReference<>();
        assertThat(awaitUpTo(() -> {
            told.set(store.server());
            return told.get() != null;
        }, CONVERGENCE, Duration.ofMillis(200))).as("the server tells which it is").isTrue();
        String before = String.valueOf(told.get());
        for (int i = 0; i < 8; i++) {
            pause(300); // across the turn of a second
            assertThat(store.server()).satisfies(now -> assertThat(RedisStore.sameServer(before, String.valueOf(now)))
                    .as(before + " and " + now).isTrue());
        }

        topology.failover(row);

        assertThat(awaitUpTo(() -> {
            String now = store.server();
            told.set(now);
            return now != null && !RedisStore.sameServer(before, now);
        }, CONVERGENCE, Duration.ofMillis(200))).as(() -> "another server than " + before + ": " + told.get())
                .isTrue();
    }

    // a write the failover loses that no reader heard of: the primary confirmed it and an instance holds it (read here,
    // as the writer itself would), but its entry never reached the reader, which reads from the replica (Redisson's
    // default) or had not read it yet. Where the replica takes over, the stream goes on without a skipped number, and
    // the reader's connection may never break, so nothing in the feed tells of the failover
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Produces(stores = RealStore.REDIS, faults = {Fault.LOST, Fault.FAILOVER_LOSING_WRITES})
    void a_write_the_failover_lost_unheard_is_dropped_by_the_instance_holding_it(boolean killed) {
        Assumptions.assumeTrue(topology.losesWritesOnDemand(), "no redis.set_repl to keep a write from the replica");
        DistributedCache<String, String> holder = cache();
        put(holder, "kept");
        String unheard = "unheard";
        RedisStore store = (RedisStore) track(adapter().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        topology.awaitInSync(row);
        byte[] lost = "lost".getBytes(StandardCharsets.UTF_8);
        store.write(List.of(Write.value(TestHashes.of(unheard).toHex(), unheard.getBytes(StandardCharsets.UTF_8), lost,
                1)), "unreplicated", UNREPLICATED);
        assertThat(holder.getIfPresent(unheard)).isEqualTo("lost");

        try {
            if (killed) {
                topology.kill(row);
            } else {
                topology.failover(row);
            }
            boolean dropped = awaitUpTo(() -> holder.policy().getIfPresentQuietly(unheard) == null, CONVERGENCE,
                    Duration.ofMillis(20));
            assertThat(dropped).as(() -> "the lost value dropped" + diagnosis(holder) + "; "
                    + topology.describe(row)).isTrue();
        } finally {
            if (killed) {
                topology.revive();
            }
        }
    }

    @Test
    @Produces(stores = RealStore.REDIS, faults = Fault.FAILOVER_LOSING_WRITES)
    void a_write_the_failover_lost_is_dropped_by_every_cache_and_never_shadows_a_later_one() {
        Assumptions.assumeTrue(topology.losesWritesOnDemand(), "no redis.set_repl to keep a write from the replica");
        DistributedCache<String, String> writer = cache();
        DistributedCache<String, String> holder = cache();
        put(writer, "kept");
        assertThat(holder.getIfPresent(KEY)).isEqualTo("kept");
        converges(holder, "kept");
        RedisStore store = (RedisStore) track(adapter().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        // the kept value on the replica too, or the failover loses it as well
        topology.awaitInSync(row);

        // confirmed by the primary, never replicated
        byte[] lostValue = "lost".getBytes(StandardCharsets.UTF_8);
        Write unreplicated = Write.value(HASH, lostValue, lostValue, 1);
        store.write(List.of(unreplicated), "unreplicated", UNREPLICATED);
        converges(writer, "lost");
        converges(holder, "lost");
        String before = topology.describe(row);
        topology.failover(row);

        try {
            converges(writer, "kept");
            converges(holder, "kept");
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "; before the failover: " + before + "after: "
                    + topology.describe(row), e);
        }
        // taken by both caches, whatever its version: where the new primary's clock stands where the old one's stood (a
        // virtual machine resumed, found 2026-11-10) it is the lost write's very version
        byte[] bytes = "later".getBytes(StandardCharsets.UTF_8);
        store.write(List.of(Write.value(HASH, bytes, bytes, 1)));
        converges(writer, "later");
        converges(holder, "later");
    }

    // the clock that matters is the store's: a new primary whose clock is behind the old one's issues versions below
    // those of a write the failover lost. Every cache must still drop the lost value (it held it at a version the
    // store no longer has) and take the later writes, whose versions are lower than the one it dropped
    @Test
    @Produces(stores = RealStore.REDIS, faults = {Fault.STORE_CLOCK_BEHIND, Fault.FAILOVER_LOSING_WRITES})
    void a_write_lost_with_a_clock_ahead_never_shadows_the_later_ones_below_it() {
        Assumptions.assumeTrue(topology.losesWritesOnDemand(), "no redis.set_repl to keep a write from the replica");
        assertThat(UNREPLICATED_AHEAD.source()).as("the write script's floor found and raised").contains(FLOOR + " + ");
        DistributedCache<String, String> writer = cache();
        DistributedCache<String, String> holder = cache();
        put(writer, "kept");
        converges(holder, "kept");
        RedisStore store = (RedisStore) track(adapter().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        topology.awaitInSync(row);

        byte[] lostValue = "lost".getBytes(StandardCharsets.UTF_8);
        Write unreplicated = Write.value(HASH, lostValue, lostValue, 1);
        long lost = store.write(List.of(unreplicated), "unreplicated-ahead", UNREPLICATED_AHEAD)
                .version(unreplicated);
        converges(writer, "lost");
        converges(holder, "lost");
        topology.failover(row);

        converges(writer, "kept");
        converges(holder, "kept");
        put(writer, "later");
        converges(holder, "later");
        converges(writer, "later");
        byte[] bytes = "latest".getBytes(StandardCharsets.UTF_8);
        Write latest = Write.value(HASH, bytes, bytes, 1);
        assertThat(store.write(List.of(latest)).version(latest)).as("below the lost write's version")
                .isLessThan(lost);
        converges(holder, "latest");
        converges(writer, "latest");
    }

    // a version reused for another value (Fault.VERSION_REUSED): a write the failover lost and a later one at its very
    // version, as a new primary whose clock stands where the old one's stood issues it (found 2026-11-10 on Valkey, a
    // virtual machine resumed). Both writes' floor fixed an hour ahead, so that each is assigned exactly that version,
    // the later one right after the failover, as the explorer's model has it (InMemoryDatabase#reuseVersion: the gap,
    // then the later write). Every cache ends with the later value, told apart from the lost one by its content alone
    // (VISION.md, "Phase 4, the work list", item 2)
    @Test
    @Produces(stores = RealStore.REDIS, faults = {Fault.VERSION_REUSED, Fault.FAILOVER_LOSING_WRITES})
    void a_later_write_at_the_very_version_of_a_write_the_failover_lost_replaces_it_everywhere() {
        Assumptions.assumeTrue(topology.losesWritesOnDemand(), "no redis.set_repl to keep a write from the replica");
        DistributedCache<String, String> writer = cache();
        DistributedCache<String, String> holder = cache();
        put(writer, "kept");
        converges(holder, "kept");
        RedisStore store = (RedisStore) track(adapter().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        topology.awaitInSync(row);
        String fixed = "local floor = " + (System.currentTimeMillis() - RedisStore.CORE_EPOCH_MILLIS + 3_600_000);
        assertThat(UNREPLICATED.source()).as("the write script's floor found").contains(FLOOR);
        RedisScript lostAt = RedisScript.of("unreplicated-at", RedisScript.Reply.ARRAY,
                UNREPLICATED.source().replace(FLOOR, fixed));
        RedisScript laterAt = RedisScript.of("at", RedisScript.Reply.ARRAY,
                RedisScripts.WRITE.source().replace(FLOOR, fixed));

        byte[] lostValue = "lost".getBytes(StandardCharsets.UTF_8);
        Write lostWrite = Write.value(HASH, lostValue, lostValue, 1);
        long lost = store.write(List.of(lostWrite), "unreplicated-at", lostAt).version(lostWrite);
        converges(writer, "lost");
        converges(holder, "lost");
        topology.failover(row);

        byte[] laterValue = "later".getBytes(StandardCharsets.UTF_8);
        Write laterWrite = Write.value(HASH, laterValue, laterValue, 1);
        AtomicLong later = new AtomicLong();
        assertThat(awaitUpTo(() -> {
            try {
                later.set(store.write(List.of(laterWrite), "at", laterAt).version(laterWrite));
                return true;
            } catch (StoreException e) {
                return false; // the new primary not taking writes yet
            }
        }, Duration.ofMinutes(1), Duration.ofMillis(100))).as("written on the new primary").isTrue();
        assertThat(later.get()).as("the lost write's very version").isEqualTo(lost);
        converges(writer, "later");
        converges(holder, "later");
    }

    // what the feed's fake assumes of a failover (RedisFeedExplorationTest; VISION.md, "Phase 4, the work list", item
    // 3): the new primary lacks the stream's last entry and the counter's last number alike (a script's effects
    // replicated together, or not at all), is another server (RedisScripts.SERVER), and numbers the next entry after
    // the last it has, so that the lost number recurs. Its clock where the old one's stood (a topology's servers share
    // the host's clock), the next ID is past the lost one's; a clock behind, recurring IDs too, is RedisFeedTests'. No
    // cache on the store, so that no beat adds an entry between the test's
    @Test
    void a_failover_loses_the_streams_last_entry_and_its_counters_number_alike_onto_another_server() {
        Assumptions.assumeTrue(topology.losesWritesOnDemand(), "no redis.set_repl to keep a write from the replica");
        RedisKeys keys = new RedisKeys(name, RedisAdapter.DEFAULT_DISCRIMINATOR);
        RedisStore store = (RedisStore) track(adapter().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        RedisSession session = track(driver().open(Duration.ofSeconds(5)));
        byte[] keptValue = "kept".getBytes(StandardCharsets.UTF_8);
        writtenOnce(store, session, keys, Write.value(HASH, keptValue, keptValue, 1));
        topology.awaitInSync(row);
        Position kept = Position.of(session, keys);
        String before = server(session, keys);

        byte[] lostValue = "lost".getBytes(StandardCharsets.UTF_8);
        store.write(List.of(Write.value(HASH, lostValue, lostValue, 1)), "unreplicated", UNREPLICATED);
        Position lost = Position.of(session, keys);
        assertThat(lost.number()).as("numbered after the kept one").isEqualTo(kept.number() + 1);
        topology.failover(row);

        assertThat(awaitUpTo(() -> {
            try {
                return !before.equals(server(session, keys));
            } catch (RedisCommandException e) {
                return false; // the new primary not answering yet
            }
        }, CONVERGENCE, Duration.ofMillis(200))).as("another server").isTrue();
        assertThat(Position.of(session, keys)).as("the last entry and number lost alike").isEqualTo(kept);
        byte[] laterValue = "later".getBytes(StandardCharsets.UTF_8);
        writtenOnce(store, session, keys, Write.value(HASH, laterValue, laterValue, 1));
        Position later = Position.of(session, keys);
        assertThat(later.number()).as("the lost number again").isEqualTo(lost.number());
        assertThat(RedisFeed.after(later.id(), lost.id())).as(later.id() + " past the lost " + lost.id()).isTrue();
    }

    // a write outside a cache, whose retries it lacks: tried again while the client has not found the cluster's nodes
    // again after a failover (Redisson, "hasn't been discovered yet": the nightly, 2026-12-30, Valkey 8 cluster), but
    // only where the failed one left no entry, as the test counts them
    private static void writtenOnce(RedisStore store, RedisSession session, RedisKeys keys, Write write) {
        Position before = Position.of(session, keys);
        assertThat(awaitUpTo(() -> {
            try {
                if (Position.of(session, keys).equals(before)) {
                    store.write(List.of(write));
                }
                return true;
            } catch (StoreException | RedisCommandException e) {
                return false;
            }
        }, CONVERGENCE, Duration.ofMillis(200))).as("written").isTrue();
    }

    // which server the writes go to, as the feed asks it
    private static String server(RedisSession session, RedisKeys keys) {
        return new String((byte[]) requireNonNull(session.eval(RedisScripts.SERVER, List.of(keys.stream()),
                List.of())), StandardCharsets.UTF_8);
    }

    // the stream's last entry and its number, as a subscription takes them (RedisScripts.POSITION)
    private record Position(String id, long number) {

        static Position of(RedisSession session, RedisKeys keys) {
            List<?> position = (List<?>) requireNonNull(session.eval(RedisScripts.POSITION,
                    List.of(keys.stream(), keys.sequence()), List.of()));
            return new Position(new String((byte[]) position.get(0), StandardCharsets.UTF_8),
                    ((Number) position.get(1)).longValue());
        }
    }
}
