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

import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.JacksonSerializer;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.LogCapture;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Revalidation after gaps, the subscription interrupted, the store down (store guard), and maintenance.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
public class InternalRecoveryTest {

    private static final Duration LONG = Duration.ofHours(1);

    private final CacheBackend backend = backend();
    private final List<AutoCloseable> closeables = new ArrayList<>();
    private final AtomicInteger storeCalls = new AtomicInteger();

    // the store under test: the in-memory store here, a real database in the subclasses
    protected CacheBackend backend() {
        return CacheBackend.of(new InMemoryDatabase());
    }

    @AfterEach
    void tearDown() throws Exception {
        InMemoryDatabase database = backend.inMemory();
        if (database != null) {
            database.setDown(false);
        }
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        backend.close();
    }

    // a cache whose store calls are counted
    private DistributedCaffeine<String, String> counted(Duration maximumAge, long maximumSize, Duration maintenance) {
        Adapter<String, String> adapter = settings -> new InternalCoreTest.DelegatingStore(
                backend.open(settings)) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                storeCalls.incrementAndGet();
                return super.read(hashes, maxAge);
            }

            @Override
            public VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
                storeCalls.incrementAndGet();
                return super.readVersions(hashes, maxAge);
            }

            @Override
            public io.github.oberhoff.distributedcaffeine.spi.WriteResult write(
                    Collection<io.github.oberhoff.distributedcaffeine.spi.Write> writes) {
                storeCalls.incrementAndGet();
                return super.write(writes);
            }
        };
        return DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(maximumAge).withMaximumSize(maximumSize)
                        .withMaintenanceInterval(maintenance))
                .withCaffeine(CaffeineConfigurer::recordStats);
    }

    private DistributedCache<String, String> holder() {
        return track(counted(LONG, 1_000, LONG).build());
    }

    private DistributedCache<String, String> other() {
        Adapter<String, String> adapter = backend::open;
        return track(DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000).withMaintenanceInterval(LONG))
                .build());
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private static InternalCore<String, String> core(DistributedCache<String, String> cache) {
        return ((InternalDistributedCache<String, String>) cache).core;
    }

    private static @Nullable String held(DistributedCache<String, String> cache, String key) {
        InternalCore<String, String> core = core(cache);
        CompletableFuture<InternalValue<String>> future = core.l1().asMap().get(core.wrap(key));
        InternalValue<String> value = future == null || !future.isDone() ? null : future.join();
        return value == null ? null : value.value();
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within 10 s");
            }
            pause(5);
        }
    }

    // revalidation after a gap

    // kept by the check against the store (its version and value, InternalCore#stillStored) and trusted again: no
    // further store call for it
    @Test
    @Covers(operations = {Operation.READ, Operation.REVALIDATION}, seams = Seam.FEED, faults = Fault.GAP)
    void after_a_gap_an_unchanged_held_value_is_kept_and_trusted_again() {
        backend.requireFeed();
        DistributedCache<String, String> cache = holder();
        cache.put("k", "v");
        backend.induceGap();
        await(() -> cache.distributedStats().revalidationKeptCount() > 0 && core(cache).isQuiescent());
        int calls = storeCalls.get();

        assertThat(cache.getIfPresent("k")).isEqualTo("v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");

        assertThat(storeCalls.get()).as("trusted again, no further check").isEqualTo(calls);
        assertThat(held(cache, "k")).isEqualTo("v");
    }

    record Item(String name, int count) {
    }

    // a store holding JSON natively returns it in a form of its own (PostgreSQL's jsonb, MongoDB's documents:
    // spacing, key order), here a space ahead of every value read besides: the check compares in the serializer's form
    // too, so that an unchanged copy is kept rather than dropped and loaded again after every gap
    @Test
    @Covers(operations = Operation.REVALIDATION, seams = Seam.FEED, faults = Fault.GAP)
    void after_a_gap_an_unchanged_json_value_the_store_returns_in_another_form_is_kept() {
        backend.requireFeed();
        Adapter<String, Item> adapter = settings -> new InternalCoreTest.DelegatingStore(backend.open(settings)) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                Map<String, Row> rows = new java.util.LinkedHashMap<>();
                super.read(hashes, maxAge).forEach((hash, row) -> {
                    byte[] value = row.value();
                    rows.put(hash, value == null ? row : new Row(hash, row.key(),
                            (" " + new String(value, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8),
                            row.state(), row.version(), row.age()));
                });
                return rows;
            }
        };
        DistributedCache<String, Item> cache = track(DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(new JacksonSerializer<>(Item.class, true)))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000).withMaintenanceInterval(LONG))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .build());
        Item first = new Item("an item", 2);
        Item second = new Item("another item", 3);
        cache.put("k", first);
        cache.put("l", second);
        backend.induceGap();

        await(() -> cache.distributedStats().revalidationKeptCount() == 2);
        assertThat(cache.distributedStats().revalidationDroppedCount()).as("not dropped").isZero();
        assertThat(cache.getIfPresent("k")).isSameAs(first);
        assertThat(cache.getIfPresent("l")).isSameAs(second);
    }

    // the heartbeat: a feed that stops delivering without saying so

    private DistributedCache<String, String> beating(Duration interval) {
        Adapter<String, String> adapter = backend::open;
        return track(DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000).withMaintenanceInterval(LONG)
                        .withHeartbeatInterval(interval))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .build());
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.HEARTBEAT}, seams = Seam.FEED, faults = Fault.LOSS)
    void a_silent_feed_is_noticed_by_the_heartbeat_and_nothing_held_is_trusted_until_it_delivers_again() {
        backend.requireFeed();
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = beating(Duration.ofMillis(200));
        DistributedCache<String, String> other = other();
        other.put("k", "old");
        assertThat(cache.getIfPresent("k")).isEqualTo("old");
        pause(600); // beats delivered: no silence
        assertThat(cache.distributedStats().interruptionCount()).isZero();
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);

        try (LogCapture log = new LogCapture()) {
            // delivery stops without any error: the change is not announced, the copy would be served for good
            faults.pauseDelivery();
            other.put("k", "new");

            await(() -> cache.distributedStats().interruptionCount() == 1);
            assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
            assertThat(cache.getIfPresent("k")).as("checked against the store").isEqualTo("new");
            // logged on the heartbeat's thread right after the count, so awaited as well
            await(() -> log.count("The change feed seems silent") >= 1);
            assertThat(log.count("The change feed seems silent")).as("logged once: " + log.text()).isEqualTo(1);

            // delivering again: the next beat ends the silence with a gap (after those of the resumes while silent)
            long gaps = cache.distributedStats().gapCount();
            faults.resumeDelivery();
            await(() -> cache.distributedStats().gapCount() > gaps);
            await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
            // logged after the count, as above
            await(() -> log.text().contains("Changes may have been missed"));
        }
        assertThat(cache.distributedStats().interruptionCount()).isEqualTo(1);
        assertThat(cache.distributedStats().invalidatedMessageCount()).as("beats are not counted").isZero();
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.FEED, faults = Fault.GAP)
    void after_a_gap_a_change_whose_message_was_lost_is_found_on_read() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = holder();
        DistributedCache<String, String> other = other();
        other.put("k", "old");
        assertThat(cache.getIfPresent("k")).isEqualTo("old");
        faults.pauseDelivery();
        other.put("k", "new");

        faults.gap();
        faults.resumeDelivery();

        await(() -> "new".equals(cache.getIfPresent("k")));
    }

    @Test
    @Covers(operations = Operation.REVALIDATION, seams = Seam.FEED, faults = Fault.GAP)
    void after_a_gap_the_background_pass_drops_what_changed_without_any_read() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = holder();
        DistributedCache<String, String> other = other();
        for (int i = 0; i < 50; i++) {
            other.put("k" + i, "old");
        }
        for (int i = 0; i < 50; i++) {
            assertThat(cache.getIfPresent("k" + i)).isEqualTo("old");
        }
        faults.pauseDelivery();
        for (int i = 0; i < 25; i++) {
            other.put("k" + i, "new");
        }

        faults.gap();
        faults.resumeDelivery();

        // the pass drops in batches in no particular key order: wait for every changed key, not the first and last
        await(() -> IntStream.range(0, 25).allMatch(i -> held(cache, "k" + i) == null));
        for (int i = 25; i < 50; i++) {
            assertThat(held(cache, "k" + i)).isEqualTo("old");
        }
        assertThat(cache.estimatedSize()).isEqualTo(25);
    }

    @Test
    @Covers(operations = Operation.REVALIDATION, seams = Seam.FEED, faults = Fault.GAP)
    void after_a_gap_the_background_pass_in_update_mode_replaces_what_changed_by_what_it_read() {
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = track(counted(LONG, 1_000, LONG)
                .withDistributionMode(DistributionMode.UPDATE).build());
        DistributedCache<String, String> other = other();
        for (int i = 0; i < 50; i++) {
            other.put("k" + i, "old");
        }
        for (int i = 0; i < 50; i++) {
            assertThat(cache.getIfPresent("k" + i)).isEqualTo("old");
        }
        faults.pauseDelivery();
        for (int i = 0; i < 25; i++) {
            other.put("k" + i, "new");
        }
        other.invalidate("k49");

        faults.gap();
        faults.resumeDelivery();

        // as the messages missed would have: the changed copies replaced, the removed one dropped, nothing inserted
        await(() -> IntStream.range(0, 25).allMatch(i -> "new".equals(held(cache, "k" + i)))
                && held(cache, "k49") == null && core(cache).isQuiescent());
        for (int i = 25; i < 49; i++) {
            assertThat(held(cache, "k" + i)).isEqualTo("old");
        }
        assertThat(cache.estimatedSize()).isEqualTo(49);
        int before = storeCalls.get();
        for (int i = 0; i < 25; i++) {
            assertThat(cache.getIfPresent("k" + i)).isEqualTo("new");
        }
        assertThat(storeCalls.get()).as("the replaced copies are trusted: no read").isEqualTo(before);
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD, seams = Seam.FEED, faults = Fault.LOSS)
    void while_the_subscription_is_down_a_batched_check_replaces_changed_copies_in_one_store_read() {
        backend.requireFeed();
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = holder();
        DistributedCache<String, String> other = other();
        other.putAll(Map.of("kept", "old", "changed", "old"));
        assertThat(cache.getAllPresent(List.of("kept", "changed"))).hasSize(2);

        faults.interruptSubscriptions();
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
        other.put("changed", "new");

        int before = storeCalls.get();
        assertThat(cache.getAllPresent(List.of("kept", "changed")))
                .isEqualTo(Map.of("kept", "old", "changed", "new"));
        assertThat(storeCalls.get() - before).as("the check's read answers both keys").isEqualTo(1);
    }

    // the subscription interrupted, the store answering

    @Test
    @Covers(operations = Operation.READ, seams = Seam.FEED, faults = Fault.LOSS)
    void while_the_subscription_is_down_every_access_checks_the_store() {
        backend.requireFeed();
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = holder();
        DistributedCache<String, String> other = other();
        other.put("k", "old");
        assertThat(cache.getIfPresent("k")).isEqualTo("old");

        faults.interruptSubscriptions();
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
        other.put("k", "new");

        assertThat(cache.getIfPresent("k")).as("checked against the store although no message arrived")
                .isEqualTo("new");
        int checks = storeCalls.get();
        assertThat(cache.getIfPresent("k")).isEqualTo("new");
        assertThat(storeCalls.get()).as("checked on every access").isGreaterThan(checks);

        faults.resumeSubscriptions(true);
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED
                && core(cache).isQuiescent());
        int afterResume = storeCalls.get();
        assertThat(cache.getIfPresent("k")).isEqualTo("new");
        assertThat(storeCalls.get()).as("trusted again after the gap's check, no further check")
                .isEqualTo(afterResume);
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.FEED, faults = Fault.LOSS)
    void while_the_subscription_is_down_a_changed_copy_is_replaced_by_its_check_in_one_store_read() {
        backend.requireFeed();
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = holder();
        DistributedCache<String, String> other = other();
        other.putAll(Map.of("changed", "old", "removed", "old"));
        assertThat(cache.getAllPresent(List.of("changed", "removed"))).hasSize(2);

        faults.interruptSubscriptions();
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
        other.put("changed", "new");
        other.invalidate("removed");

        int before = storeCalls.get();
        assertThat(cache.getIfPresent("changed")).isEqualTo("new");
        assertThat(storeCalls.get() - before).as("the check's read answers the access, no second read").isEqualTo(1);
        assertThat(held(cache, "changed")).as("what the check read is held").isEqualTo("new");
        assertThat(cache.distributedStats().revalidationDroppedCount()).isEqualTo(1);
        assertThat(cache.getIfPresent("removed")).as("no value in the store: a miss").isNull();
        assertThat(held(cache, "removed")).isNull();
    }

    @Test
    @Covers(operations = Operation.RESUME, seams = Seam.FEED, faults = Fault.LOSS)
    void a_resume_is_a_gap_also_when_what_was_missed_is_never_delivered() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = holder();
        DistributedCache<String, String> other = other();
        other.put("k", "old");
        assertThat(cache.getIfPresent("k")).isEqualTo("old");
        faults.interruptSubscriptions();
        other.put("k", "new");

        faults.resumeSubscriptions(false);

        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
        await(() -> held(cache, "k") == null || "new".equals(held(cache, "k")));
        assertThat(cache.getIfPresent("k")).isEqualTo("new");
    }

    // the store down

    @Test
    @Covers(operations = {Operation.READ, Operation.LOAD, Operation.WRITE}, seams = Seam.STORE_CALL,
            faults = Fault.FAILS)
    void while_the_store_is_down_hits_are_served_misses_load_from_the_source_and_writes_are_refused() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedLoadingCache<String, String> cache = track(counted(LONG, 1_000, LONG).build(key -> "source-" + key));
        cache.put("held", "v");

        faults.setDown(true);
        for (int i = 0; i < InternalStoreGuard.THRESHOLD; i++) {
            assertThat(cache.get("miss" + i)).isEqualTo("source-miss" + i);
        }
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);

        assertThat(cache.get("held")).isEqualTo("v");
        assertThat(cache.get("another")).isEqualTo("source-another");
        assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOf(StoreException.class);
        assertThatThrownBy(() -> cache.invalidate("held")).isInstanceOf(StoreException.class);
        assertThat(held(cache, "held")).as("dropped locally anyway").isNull();
    }

    @Test
    @Covers(operations = Operation.LOAD, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_value_loaded_while_the_store_was_down_is_never_confirmed_by_a_stored_version() {
        Assumptions.assumeTrue(backend.inMemory() != null, "needs a store numbering its own versions");
        // a store with versions of its own (a sequence): its first row is at version 1, which the version of a value
        // no store confirmed must never equal, or a read or a message would confirm the wrong value
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.POSTGRESQL);
        Adapter<String, String> adapter = settings -> database.openStore("cache");
        DistributedLoadingCache<String, String> cache = track(DistributedCaffeine.newBuilder(
                        InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000).withMaintenanceInterval(LONG))
                .build(key -> "source"));
        Store other = track(database.openStore("cache"));
        database.setDown(true);
        assertThat(cache.get("k")).as("from the source alone, unconfirmed").isEqualTo("source");
        database.setDown(false);

        Write stored = Write.value(new InternalHasher<String>(null).wrap("k").hash(),
                "k".getBytes(StandardCharsets.UTF_8), "stored".getBytes(StandardCharsets.UTF_8), 99);
        WriteResult result = other.write(List.of(stored));

        assertThat(result.version(stored)).as("the store's first version").isOne();
        await(() -> "stored".equals(cache.get("k")));
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE}, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void the_open_guard_refuses_store_calls_without_waiting_for_the_store() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedLoadingCache<String, String> cache = track(counted(LONG, 1_000, LONG).build(key -> "source-" + key));
        faults.setDown(true);
        for (int i = 0; i < InternalStoreGuard.THRESHOLD; i++) {
            assertThat(cache.get("miss" + i)).isEqualTo("source-miss" + i);
        }
        int calls = storeCalls.get();

        for (int i = 0; i < 20; i++) {
            assertThat(cache.get("refused" + i)).isEqualTo("source-refused" + i);
        }

        assertThat(storeCalls.get()).as("refused by the guard, the store is not called").isEqualTo(calls);
    }

    @Test
    @Covers(operations = {Operation.MAINTENANCE, Operation.LOAD}, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void when_the_store_is_back_maintenance_closes_the_guard_and_source_only_values_are_replaced() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = track(counted(LONG, 1_000, Duration.ofMillis(100))
                .build(key -> key + "-" + loads.incrementAndGet()));
        faults.setDown(true);
        for (int i = 0; i < InternalStoreGuard.THRESHOLD; i++) {
            assertThat(cache.get("miss" + i)).isEqualTo("miss" + i + "-" + (i + 1));
        }
        assertThat(cache.get("k")).isEqualTo("k-4");
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);

        faults.setDown(false);

        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
        assertThat(cache.get("k")).as("the source-only value is checked and loaded properly").isEqualTo("k-5");
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("k-5");
    }

    // logging: what happens without a caller, once per incident and its end, not per call

    private static final String NOT_ANSWERING = "The store is not answering";
    private static final String ANSWERS_AGAIN = "The store answers again";
    private static final String MAINTENANCE_FAILED = "Maintenance of the store (expiry, pruning) failed";
    private static final String MAINTENANCE_AGAIN = "Maintenance of the store succeeded again";

    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_store_not_answering_is_logged_once_and_once_more_when_it_answers_again() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedLoadingCache<String, String> cache = track(counted(LONG, 1_000, Duration.ofMillis(50))
                .build(key -> "source-" + key));
        try (LogCapture log = new LogCapture()) {
            faults.setDown(true);
            for (int i = 0; i < 10 * InternalStoreGuard.THRESHOLD; i++) {
                assertThat(cache.get("miss" + i)).isEqualTo("source-miss" + i);
            }
            pause(300); // maintenance runs failing meanwhile

            assertThat(log.count(NOT_ANSWERING)).as("once, not per call\n%s", log.text()).isEqualTo(1);
            assertThat(log.count(MAINTENANCE_FAILED)).as("the guard's warning covers it\n%s", log.text()).isZero();

            faults.setDown(false);
            await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
            await(() -> log.count(ANSWERS_AGAIN) == 1);
            assertThat(log.count(NOT_ANSWERING)).isEqualTo(1);
        }
    }

    @Test
    @Covers(operations = Operation.MAINTENANCE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void maintenance_failing_while_the_store_answers_is_logged_once_and_once_more_when_it_succeeds_again() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        // maintenance every 200 ms, reads every 10 ms: the guard opens only after three failures in a row, so the
        // maintenance runs alone must not come that close together (at 50 ms, a busy CI runner let three of them pass
        // between two reads); the reads go on for a second, several failing runs
        DistributedLoadingCache<String, String> cache = track(counted(Duration.ofMillis(200), 1_000,
                Duration.ofMillis(200)).build(key -> "v"));
        cache.put("k", "v");
        try (LogCapture log = new LogCapture()) {
            faults.failNextWrites(Integer.MAX_VALUE, false); // every write fails, maintenance's too, reads answer
            for (int i = 0; i < 100; i++) {
                cache.distributedPolicy().store().get("k");
                pause(10);
            }

            assertThat(log.count(MAINTENANCE_FAILED)).as("once, not per run\n%s", log.text()).isEqualTo(1);
            assertThat(log.count(NOT_ANSWERING)).as("the store answers\n%s", log.text()).isZero();

            faults.failNextWrites(0, false);
            await(() -> log.count(MAINTENANCE_AGAIN) == 1);
            assertThat(log.count(MAINTENANCE_FAILED)).isEqualTo(1);
        }
    }

    // maintenance

    @Test
    @Covers(operations = Operation.MAINTENANCE)
    void maintenance_expires_values_everywhere() {
        DistributedCache<String, String> writer =
                track(counted(Duration.ofMillis(300), 1_000, Duration.ofMillis(100)).build());
        DistributedCache<String, String> holder = other();
        writer.put("k", "v");
        assertThat(holder.getIfPresent("k")).isEqualTo("v");

        await(() -> held(writer, "k") == null && held(holder, "k") == null);

        Store store = track(backend.open());
        await(() -> {
            Row row = store.read(List.of(new InternalHasher<String>(null).wrap("k").hash()), LONG)
                    .get(new InternalHasher<>(null).wrap("k").hash());
            return row == null || row.state() == State.EXPIRED;
        });
    }

    @Test
    @Covers(operations = Operation.MAINTENANCE)
    @Covers(operations = Operation.MAINTENANCE, seams = Seam.STORE_STATE, faults = Fault.ROW_LOST)
    void maintenance_prunes_the_store_to_its_maximum_size() {
        DistributedCache<String, String> cache = track(counted(LONG, 5, Duration.ofMillis(100)).build());
        for (int i = 0; i < 12; i++) {
            cache.put("k" + i, "v");
            pause(2);
        }

        Store store = track(backend.open());
        List<String> hashes = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            hashes.add(new InternalHasher<String>(null).wrap("k" + i).hash());
        }
        await(() -> store.read(hashes, LONG).size() == 5);
        assertThat(store.read(hashes.subList(7, 12), LONG)).hasSize(5);
    }
}
