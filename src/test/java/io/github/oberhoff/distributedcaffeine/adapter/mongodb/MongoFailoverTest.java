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

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.DistributedExpiry;
import io.github.oberhoff.distributedcaffeine.DistributedPolicy;
import io.github.oberhoff.distributedcaffeine.DistributedStats;
import io.github.oberhoff.distributedcaffeine.StoredValue;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.FailoverLoad;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import io.github.oberhoff.distributedcaffeine.testing.VisibilityAcrossFailover;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The MongoDB adapter on a replica set of three data-bearing members while members fail: two caches keep writing
 * through a step-down of the primary, a secondary restarting and the primary dying, and every write either succeeds
 * or fails as the store failed; afterwards both caches agree with the store, and no confirmed write is lost. Without
 * a majority, writes fail within the client's timeout instead of waiting, and resume once the members are back.
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
abstract class MongoFailoverTest {

    private static final Duration LONG = Duration.ofHours(1);
    private static final Duration CONVERGENCE = Duration.ofSeconds(60);
    private static final AtomicInteger COLLECTIONS = new AtomicInteger();
    private final MongoReplicaSet replicaSet = MongoTestDatabase.get().replicaSet();

    private final String collection = "failover_" + COLLECTIONS.incrementAndGet();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int index = closeables.size() - 1; index >= 0; index--) {
            closeables.get(index).close();
        }
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    // a client with a timeout (client-side operation timeout): the driver retries an interrupted operation for as
    // long as a failover takes rather than once; without one (null), a write a failover interrupts may fail
    private MongoClient client(@Nullable Duration timeout) {
        return track(MongoClients.create(timeout == null ? replicaSet.settings().build()
                : replicaSet.settings().timeout(timeout.toMillis(), TimeUnit.MILLISECONDS).build()));
    }

    private DistributedCache<String, String> cache(MongoClient client) {
        return cache(client, 10_000, LONG);
    }

    private DistributedCache<String, String> cache(MongoClient client, long maximumSize, Duration maintenance) {
        return track(DistributedCaffeine.<String, String>newBuilder(
                        MongoAdapter.newBuilder(client, "failover", collection).build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(maximumSize)
                        .withMaintenanceInterval(maintenance))
                .build());
    }

    // the store's expiry per entry renewed by reads (DistributedExpiry#accessing), every few seconds without them
    private DistributedCache<String, String> renewing(MongoClient client, Duration idle) {
        return track(DistributedCaffeine.<String, String>newBuilder(
                        MongoAdapter.newBuilder(client, "failover", collection).build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.expireEverywhereAfter(DistributedExpiry.accessing((key, value) -> idle))
                        .withMaximumSize(10_000))
                .build());
    }

    // the cache's values, without the core's reserved rows
    private long values(MongoClient client) {
        try {
            return client.getDatabase("failover").getCollection(collection)
                    .countDocuments(new org.bson.Document("state", "VALUE")
                            .append("_id.h", new org.bson.Document("$not", new org.bson.Document("$regex", "^#"))));
        } catch (com.mongodb.MongoException e) {
            return -1;
        }
    }

    // hands the primary back after the checks even when they fail; a hand back failing then doesn't hide their failure
    private void checkThenHandBack(Executable checks) throws Throwable {
        try {
            checks.execute();
        } catch (Throwable e) {
            try {
                replicaSet.handBack();
            } catch (AssertionError handBack) {
                e.addSuppressed(handBack);
            }
            throw e;
        }
        replicaSet.handBack();
    }

    // failovers and restarts

    @Test
    void writing_rides_out_a_step_down_of_the_primary() throws Exception {
        assertWritingRidesOut(client(Duration.ofSeconds(30)), false, () -> {
            replicaSet.stepDown();
            replicaSet.handBack();
        });
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.FAILS)
    void a_write_a_step_down_makes_fail_leaves_both_caches_consistent() throws Exception {
        // on the client's defaults the driver retries an interrupted write only once, which may still land inside
        // the stepping down: whatever became of such a write, kept or lost, both caches have to agree with the store
        assertWritingRidesOut(client(null), true, () -> {
            replicaSet.stepDown();
            replicaSet.handBack();
        });
    }

    @Test
    void writing_rides_out_a_restart_of_a_secondary() throws Exception {
        // what a rolling update does to every secondary in turn; the two members left are a majority
        assertWritingRidesOut(client(Duration.ofSeconds(30)), false, () -> {
            replicaSet.stop(2);
            pause(1_000);
            replicaSet.start(2);
            replicaSet.awaitHealthy();
        });
    }

    @Test
    void writing_rides_out_the_primary_dying_abruptly() throws Exception {
        // killed rather than stepped down, so that it hands nothing over: the others notice only once its heartbeats
        // stay away for the election timeout, which is the longest a write waits
        assertWritingRidesOut(client(Duration.ofSeconds(30)), false, () -> {
            replicaSet.killPreferred();
            replicaSet.awaitFailover();
            replicaSet.start(0);
            replicaSet.handBack();
        });
    }

    // a write applied, its primary stepping down while it waits for the majority, which the server reports as the write
    // concern's error: counted as certainly not applied, the write would be repeated and refused by its own row, and
    // the remapping run on its own result
    @Test
    void a_write_applied_before_its_primary_steps_down_is_not_applied_twice() {
        MongoClient client = track(MongoClients.create(replicaSet.settings().retryWrites(false).build()));
        DistributedCache<String, String> cache = cache(client);
        cache.put("k", "1");
        failNext(client, "findAndModify", new org.bson.Document("writeConcernError", new org.bson.Document("code",
                11602).append("errmsg", "injected: operation was interrupted by a step-down")));

        // the repeated write meets its own row: recognized where the server took the proposed version, unknown where it
        // assigned another (its clock ahead of the proposal)
        try {
            String merged = cache.asMap().merge("k", "1", (a, b) -> String.valueOf(Integer.parseInt(a)
                    + Integer.parseInt(b)));
            assertThat(merged).isEqualTo("2");
        } catch (StoreException e) {
            assertThat(e.isOutcomeUnknown()).isTrue();
        }

        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("2");
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.OUTCOME_UNKNOWN)
    void a_put_interrupted_by_a_step_down_has_its_outcome_unknown() {
        MongoClient client = track(MongoClients.create(replicaSet.settings().retryWrites(false).build()));
        DistributedCache<String, String> cache = cache(client);
        failNext(client, "findAndModify", new org.bson.Document("writeConcernError", new org.bson.Document("code",
                11602).append("errmsg", "injected: operation was interrupted by a step-down")));
        assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOfSatisfying(StoreException.class,
                e -> assertThat(e.isOutcomeUnknown()).isTrue());

        // a batch: given up on as a whole or after a part of it, which its error does not tell (counted as not applied
        // until 2026-12-11)
        failNext(client, "update", new org.bson.Document("errorCode", 11602));
        assertThatThrownBy(() -> cache.putAll(Map.of("a", "v", "b", "v"))).isInstanceOfSatisfying(StoreException.class,
                e -> assertThat(e.isOutcomeUnknown()).isTrue());
    }

    // the primary's next command of that name failing as given (the members run with enableTestCommands)
    private static void failNext(MongoClient client, String command, org.bson.Document failure) {
        client.getDatabase("admin").runCommand(new org.bson.Document("configureFailPoint", "failCommand")
                .append("mode", new org.bson.Document("times", 1))
                .append("data", failure.append("failCommands", List.of(command))));
    }

    // calls in flight on three instances while the primary goes (FailoverLoad)
    @Test
    @SuppressWarnings({"java:S2699", "resource"}) // FailoverLoad asserts; the client is closed after the test (track)
    void every_cache_agrees_with_the_store_after_a_failover_under_load() throws Throwable {
        MongoClient client = client(Duration.ofSeconds(10));
        checkThenHandBack(() -> FailoverLoad.across(List.of(cache(client), cache(client), cache(client)), () -> {
            replicaSet.killPreferred();
            replicaSet.awaitFailover();
            replicaSet.start(0);
        }));
    }

    // a message read at once on other connections while the primary goes (VISION.md, "Phase 4, the work list",
    // item 1; VisibilityAcrossFailover)
    @Test
    @SuppressWarnings({"java:S2699", "resource"}) // VisibilityAcrossFailover asserts; the client is closed after the test
    void a_message_is_visible_at_once_on_other_connections_across_a_failover() throws Throwable {
        MongoClient client = client(Duration.ofSeconds(10));
        checkThenHandBack(() -> VisibilityAcrossFailover.across(() -> MongoAdapter.newBuilder(client,
                "failover", collection).build().createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY)), () -> {
            replicaSet.killPreferred();
            replicaSet.awaitFailover();
            replicaSet.start(0);
        }));
    }

    // a renewal after a read (DistributedExpiry#expireAfterRead) due while the primary dies: it rides out the failover
    // (the driver retries the bulk write on the new primary) and renews the row, or fails, and the copy falls back to
    // its row's time. Either way, past the value's first time no instance serves a value the store no longer has
    @Test
    void a_renewal_while_the_primary_dies_renews_or_falls_back_never_outliving_the_stored_value() throws Throwable {
        MongoClient client = client(Duration.ofSeconds(30));
        Duration idle = Duration.ofSeconds(5);
        DistributedCache<String, String> reader = renewing(client, idle);
        reader.put("k", "v");
        long written = System.nanoTime();
        pause(1_000);
        assertThat(reader.getIfPresent("k")).as("read: extended until six seconds after the write").isEqualTo("v");

        // the renewal is due half the duration before the row's time, two and a half seconds after the write, and goes
        // out at the next check, once a second from the read, about three seconds after the write: the primary dies
        // in between, so that the renewal meets the failover
        pause(Math.max(0, 2_500 - (System.nanoTime() - written) / 1_000_000));
        replicaSet.killPreferred();
        checkThenHandBack(() -> {
            replicaSet.awaitFailover();
            pause(Math.max(0, 7_000 - (System.nanoTime() - written) / 1_000_000));
            DistributedStats stats = reader.distributedStats();
            assertThat(stats.renewedCount() + stats.renewalRefusedCount() + stats.renewalFailedCount())
                    .as("the renewal went out").isPositive();
            String held = reader.policy().getIfPresentQuietly("k");
            if (held != null) {
                AtomicReference<@Nullable String> stored = new AtomicReference<>();
                assertThat(awaitUpTo(() -> {
                    try {
                        StoredValue<String> value = reader.distributedPolicy().store().get("k");
                        stored.set(value == null ? null : value.value());
                        return true;
                    } catch (StoreException e) {
                        return false;
                    }
                }, CONVERGENCE, Duration.ofMillis(200))).as("the store read").isTrue();
                assertThat(stored.get()).as("a copy past the value's first time is the stored value, " + stats)
                        .isEqualTo(held);
            }
            replicaSet.start(0);
        });
    }

    // a batch cut off by the primary dying: the driver may carry it over to the new primary (a retryable write) or
    // fail it, with its outcome unknown; either way every key ends with its old or its new value in the store, and no
    // cache holds anything else than the store
    @Test
    void a_batch_the_primary_dies_under_leaves_every_key_old_or_new_and_both_caches_consistent() throws Throwable {
        MongoClient client = client(Duration.ofSeconds(30));
        DistributedCache<String, String> writer = cache(client, 100_000, LONG);
        DistributedCache<String, String> holder = cache(client, 100_000, LONG);
        List<String> keys = IntStream.range(0, 20_000).mapToObj(index -> "k" + index).toList();
        writer.putAll(keys.stream().collect(Collectors.toMap(key -> key, key -> "old")));
        // the holder holds every 40th key, so that a message (or its absence) matters for it
        List<String> held = IntStream.range(0, keys.size()).filter(index -> index % 40 == 0).mapToObj(keys::get)
                .toList();
        for (String key : held) {
            assertThat(holder.getIfPresent(key)).isEqualTo("old");
        }

        CompletableFuture<@Nullable Throwable> batch = CompletableFuture.supplyAsync(() -> {
            try {
                writer.putAll(keys.stream().collect(Collectors.toMap(key -> key, key -> "new")));
                return null;
            } catch (RuntimeException e) {
                return e;
            }
        });
        pause(100);
        assertThat(batch).as("the batch still under way when the primary dies").isNotDone();
        try {
            replicaSet.killPreferred();
            replicaSet.awaitFailover();
        } finally {
            // restarted before the batch is awaited: a write the driver is still sending to the killed member fails
            // only once that connection is reset, which the restarted member does (Java sockets have no write timeout,
            // see the README, Timeouts)
            replicaSet.start(0);
        }
        // checked before the primary is handed back: under load the restarted member may take long to catch up with
        // the batch, and a slow hand back must not hide what the checks find
        checkThenHandBack(() -> {
            Throwable failure = batch.get(2, TimeUnit.MINUTES);
            if (failure != null) {
                assertThat(failure).as("failing as the store failed, the outcome unknown").isInstanceOfSatisfying(
                        StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue());
            }
            boolean allNew = failure == null;
            assertThat(awaitUpTo(() -> {
                for (String key : held) {
                    StoredValue<String> stored;
                    try {
                        stored = writer.distributedPolicy().store().get(key);
                    } catch (StoreException e) {
                        return false;
                    }
                    String value = stored == null ? null : stored.value();
                    if (!(allNew ? List.of("new") : List.of("old", "new")).contains(value)) {
                        return false;
                    }
                    for (DistributedCache<String, String> cache : List.of(writer, holder)) {
                        String copy = cache.policy().getIfPresentQuietly(key);
                        if (copy != null && !copy.equals(value)) {
                            return false;
                        }
                    }
                }
                return true;
            }, CONVERGENCE, Duration.ofMillis(500)))
                    .as("every key old or new in the store, both caches agreeing with it"
                            + (allNew ? ", the batch applied in full" : ", the batch failed: " + failure))
                    .isTrue();
        });
    }

    // a refill across the primary dying (VISION.md, "Refill while serving"): the mark and the fill majority-written
    // before, invalidateAllBeforeMark sent while the primary is gone and retried until the new one takes it, as an
    // application retries a failed call (it is idempotent); then both caches drop what the refill did not write and
    // keep what it did
    @Test
    void a_refill_rides_out_the_primary_dying_abruptly() throws Throwable {
        MongoClient client = client(Duration.ofSeconds(5));
        DistributedCache<String, String> writer = cache(client);
        DistributedCache<String, String> holder = cache(client);
        writer.putAll(Map.of("stale", "old", "fill", "old"));
        assertThat(holder.getIfPresent("stale")).isEqualTo("old");
        pause(50);
        DistributedPolicy.Mark mark = writer.distributedPolicy().store().mark();
        writer.put("fill", "new");

        try {
            replicaSet.killPreferred();
            assertThat(awaitUpTo(() -> {
                try {
                    writer.distributedPolicy().store().invalidateAllBeforeMark(mark);
                    return true;
                } catch (StoreException e) {
                    return false;
                }
            }, CONVERGENCE, Duration.ofMillis(250))).as("invalidated on the new primary").isTrue();
        } finally {
            replicaSet.start(0);
        }
        checkThenHandBack(() -> {
            for (DistributedCache<String, String> cache : List.of(writer, holder)) {
                assertThat(awaitUpTo(() -> quietly(cache, "stale") == null, CONVERGENCE, Duration.ofMillis(250)))
                        .as("the key the refill did not write dropped").isTrue();
                assertThat(awaitUpTo(() -> "new".equals(quietly(cache, "fill")), CONVERGENCE,
                        Duration.ofMillis(250))).as("the refill's write kept").isTrue();
            }
        });
    }

    private static @Nullable String quietly(DistributedCache<String, String> cache, String key) {
        try {
            return cache.getIfPresent(key);
        } catch (StoreException e) {
            return "failed";
        }
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = {Fault.FAILS, Fault.SLOWER_THAN_WINDOW})
    void without_a_majority_writes_fail_within_the_timeout_and_resume_once_it_is_back() {
        MongoClient client = client(Duration.ofSeconds(3));
        DistributedCache<String, String> writer = cache(client);
        DistributedCache<String, String> holder = cache(client);
        writer.put("k", "before");
        assertThat(holder.getIfPresent("k")).isEqualTo("before");

        replicaSet.stop(1);
        replicaSet.stop(2);
        try {
            for (int attempt = 0; attempt < 3; attempt++) {
                long started = System.nanoTime();
                String value = "during " + attempt;
                assertThatThrownBy(() -> writer.put("k", value)).isInstanceOf(StoreException.class);
                assertThat(Duration.ofNanos(System.nanoTime() - started)).as("failing rather than waiting")
                        .isLessThan(Duration.ofSeconds(15));
            }
            assertThat(writer.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
        } finally {
            replicaSet.start(1);
            replicaSet.start(2);
            replicaSet.handBack();
        }

        assertThat(awaitUpTo(() -> {
            try {
                writer.put("k", "after");
                return true;
            } catch (StoreException e) {
                return false;
            }
        }, CONVERGENCE, Duration.ofMillis(500))).as("writing again").isTrue();
        await(() -> "after".equals(holder.getIfPresent("k")));
        // awaited, not asserted: the members rejoining can elect again after the first write succeeds, which
        // interrupts the change feed once more for a moment (nightly 2026-11-28: lost and resumed within 30 ms)
        await(() -> writer.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
    }

    @Test
    void a_restart_of_the_whole_replica_set_is_ridden_out_once_it_is_back() {
        MongoClient client = client(Duration.ofSeconds(3));
        DistributedCache<String, String> writer = cache(client);
        DistributedCache<String, String> holder = cache(client);
        // maintenance every 200 ms, pruning to 10 values: it fails while the replica set is down
        cache(client, 10, Duration.ofMillis(200));
        writer.put("k", "before");
        assertThat(holder.getIfPresent("k")).isEqualTo("before");

        replicaSet.stop(2);
        replicaSet.stop(1);
        replicaSet.stop(0);
        try {
            for (int attempt = 0; attempt < 3; attempt++) {
                long started = System.nanoTime();
                String value = "during " + attempt;
                assertThatThrownBy(() -> writer.put("k", value)).isInstanceOf(StoreException.class);
                assertThat(Duration.ofNanos(System.nanoTime() - started)).as("failing rather than waiting")
                        .isLessThan(Duration.ofSeconds(15));
            }
            assertThat(writer.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
            await(() -> holder.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
            assertThat(holder.getIfPresent("k")).as("a hit is served while the store is down").isEqualTo("before");
        } finally {
            replicaSet.start(0);
            replicaSet.start(1);
            replicaSet.start(2);
            replicaSet.handBack();
        }

        assertThat(awaitUpTo(() -> {
            try {
                writer.put("k", "after");
                return true;
            } catch (StoreException e) {
                return false;
            }
        }, CONVERGENCE, Duration.ofMillis(500))).as("writing again").isTrue();
        assertThat(awaitUpTo(() -> holder.distributedPolicy().synchronizationState()
                == SynchronizationState.SYNCHRONIZED, CONVERGENCE, Duration.ofMillis(250))).as("watching again")
                .isTrue();
        await(() -> "after".equals(holder.getIfPresent("k")));
        writer.put("k", "after the resume");
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("after the resume");
        // awaited, as in the test without a majority: an election after the restart interrupts the feed for a moment
        await(() -> writer.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);

        // and maintenance goes on: what is written now is pruned to the maximum again
        for (int index = 0; index < 30; index++) {
            writer.put("p" + index, "v");
        }
        assertThat(awaitUpTo(() -> values(client) == 10, CONVERGENCE, Duration.ofMillis(100))).as("pruned again")
                .isTrue();
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.FAILOVER_LOSING_WRITES)
    void a_write_a_rollback_undoes_is_held_by_no_cache() {
        Assumptions.assumeTrue(replicaSet.resumesReplication(),
                "MongoDB 4.4.0's secondaries may not resume replicating after the fail point (MongoReplicaSet)");
        MongoClient client = client(Duration.ofSeconds(3));
        DistributedCache<String, String> writer = cache(client);
        DistributedCache<String, String> holder = cache(client);
        writer.put("k", "before");
        assertThat(holder.getIfPresent("k")).isEqualTo("before");

        // the secondaries stop replicating: the primary applies a write that no majority acknowledges
        replicaSet.stopReplication(1, true);
        replicaSet.stopReplication(2, true);
        try {
            assertThatThrownBy(() -> writer.put("k", "doomed")).isInstanceOfSatisfying(StoreException.class,
                    e -> assertThat(e.isOutcomeUnknown()).isTrue());
            assertThat(holder.getIfPresent("k")).as("majority reads never see it").isNotEqualTo("doomed");
            // the others elect a primary of their own, without that write; the old one rolls it back on its return
            replicaSet.pausePreferred();
            replicaSet.stopReplication(1, false);
            replicaSet.stopReplication(2, false);
            replicaSet.awaitFailover();
            AtomicReference<@Nullable StoreException> lastFailure = new AtomicReference<>();
            boolean written = awaitUpTo(() -> {
                try {
                    writer.put("k", "after");
                    return true;
                } catch (StoreException e) {
                    lastFailure.set(e);
                    return false;
                }
            }, CONVERGENCE, Duration.ofMillis(500));
            assertThat(written).as(() -> {
                StoreException failure = lastFailure.get();
                return "writing on the new primary; last failure: "
                        + (failure == null ? "none" : failure + " caused by " + failure.getCause()) + "; "
                        + replicaSet.describe();
            }).isTrue();
        } finally {
            replicaSet.unpausePreferred();
        }
        replicaSet.handBack();

        assertThat(replicaSet.preferredLogs()).as("the old primary rolled back").contains("Rollback complete");
        // a cache started now has seen nothing yet; its first read must not be older than the confirmed write either
        DistributedCache<String, String> newcomer = cache(client);
        assertThat(newcomer.getIfPresent("k")).isEqualTo("after");
        assertThat(requireNonNull(writer.distributedPolicy().store().get("k")).value()).isEqualTo("after");
        await(() -> "after".equals(holder.getIfPresent("k")) && "after".equals(writer.getIfPresent("k")));
        for (DistributedCache<String, String> cache : List.of(writer, holder)) {
            assertThat(cache.policy().getIfPresentQuietly("k")).isNotEqualTo("doomed");
        }
        writer.put("k", "after the rollback");
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("after the rollback");
    }

    // the shared change stream

    @Test
    void a_listener_failing_on_a_change_event_leaves_the_others_on_the_stream_undisturbed() {
        MongoClient client = client(Duration.ofSeconds(30));
        AtomicInteger failed = new AtomicInteger();
        Store raw = track(MongoAdapter.newBuilder(client, "failover", collection).build()
                .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        track(((ChangeFeed) raw).subscribe(new ChangeListener() {
            @Override
            public void onChanges(List<Change> messages) {
                failed.incrementAndGet();
                throw new IllegalStateException("a listener failing on purpose");
            }

            @Override
            public void onGap() {
                // nothing held
            }

            @Override
            public void onLost(Throwable cause) {
                // nothing held, and resumed by the caches on the same session
            }
        }));
        DistributedCache<String, String> writer = cache(client);
        DistributedCache<String, String> holder = cache(client);

        for (String value : List.of("first", "second")) {
            writer.put("k", value);
            assertThat(holder.getIfPresent("k")).isEqualTo(value);
            writer.put("k", value + ", replaced");
            await(() -> holder.policy().getIfPresentQuietly("k") == null);
        }
        assertThat(failed).as("the failing listener keeps receiving").hasValueGreaterThanOrEqualTo(2);
        assertThat(holder.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    // two caches writing 100 keys in turn while the disruption runs; a key whose write failed is not written again,
    // so that the failed write stays the last word on it
    private void assertWritingRidesOut(MongoClient client, boolean failuresAllowed, Runnable disruption)
            throws Exception {
        DistributedCache<String, String> first = cache(client);
        DistributedCache<String, String> second = cache(client);
        List<String> keys = IntStream.range(0, 100).mapToObj(index -> "k" + index).toList();
        AtomicBoolean writing = new AtomicBoolean(true);
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicLong longestWriteNanos = new AtomicLong();
        // written by the writer alone and read once it is done
        Map<String, String> lastWritten = new HashMap<>();
        Set<String> inDoubt = new HashSet<>();
        // goes on until the disruption is over and every key was written at least once: under load (found in the full
        // matrix, writes of 50-150 ms) the window alone covered as few as 13 keys, and the check of what the store
        // and the caches agree on never ran
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            for (int index = 0; writing.get() || index < keys.size(); index++) {
                String key = keys.get(index % keys.size());
                if (inDoubt.contains(key)) {
                    continue;
                }
                long started = System.nanoTime();
                try {
                    (index % 2 == 0 ? first : second).put(key, String.valueOf(index));
                    lastWritten.put(key, String.valueOf(index));
                } catch (RuntimeException e) {
                    failures.add(e);
                    inDoubt.add(key);
                }
                longestWriteNanos.accumulateAndGet(System.nanoTime() - started, Math::max);
            }
        });
        try {
            pause(500); // writes under way before the disruption, so that some are caught by it
            disruption.run();
            pause(500); // and writes against the store restored
        } finally {
            writing.set(false);
            writer.get(2, TimeUnit.MINUTES);
        }

        if (!failuresAllowed) {
            assertThat(failures).isEmpty();
            assertThat(Duration.ofNanos(longestWriteNanos.get())).as("paused, never left waiting")
                    .isLessThan(Duration.ofSeconds(30));
        }
        assertThat(failures).as("failing only as the store failed").allSatisfy(failure ->
                assertThat(Stream.iterate(failure, Objects::nonNull, Throwable::getCause))
                        .anyMatch(StoreException.class::isInstance));
        assertThat(lastWritten.size() + inDoubt.size()).as("every key written").isGreaterThanOrEqualTo(keys.size());
        assertThat(awaitUpTo(() -> converged(keys, lastWritten, inDoubt, first, second), CONVERGENCE,
                Duration.ofMillis(200))).as("both caches agree with the store, which kept every confirmed write")
                .isTrue();
    }

    // every confirmed write is in the store, and neither cache holds anything else than the store
    private static boolean converged(List<String> keys, Map<String, String> lastWritten, Set<String> inDoubt,
                                     DistributedCache<String, String> first, DistributedCache<String, String> second) {
        for (String key : keys) {
            StoredValue<String> stored;
            try {
                stored = first.distributedPolicy().store().get(key);
            } catch (StoreException e) {
                return false;
            }
            String value = stored == null ? null : stored.value();
            if (!inDoubt.contains(key) && !Objects.equals(value, lastWritten.get(key))) {
                return false;
            }
            for (DistributedCache<String, String> cache : List.of(first, second)) {
                String held = cache.policy().getIfPresentQuietly(key);
                if (held != null && !held.equals(value)) {
                    return false;
                }
            }
        }
        return true;
    }
}
