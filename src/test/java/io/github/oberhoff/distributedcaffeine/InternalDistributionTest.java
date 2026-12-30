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

import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Expiry;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest.DelegatingStore;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Distribution between instances: messages applied under the version rule, population, loads in flight, and the
 * absences remembered by negative caching.
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
public class InternalDistributionTest {

    private static final Duration LONG = Duration.ofHours(1);

    private final CacheBackend backend = backend();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        backend.close();
    }

    // the store under test: the in-memory store here, a real database in the subclasses
    protected CacheBackend backend() {
        return CacheBackend.of(new InMemoryDatabase());
    }

    private DistributedCaffeine<String, String> builder(Function<Store, Store> wrapping) {
        return builder(backend, wrapping);
    }

    private static DistributedCaffeine<String, String> builder(CacheBackend backend, Function<Store, Store> wrapping) {
        Adapter<String, String> adapter = settings -> wrapping.apply(backend.open(settings));
        return DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000));
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private DistributedCache<String, String> plain() {
        return track(builder(Function.identity()).build());
    }

    private DistributedCache<String, String> populated() {
        return track(builder(Function.identity()).withDistributionMode(DistributionMode.UPDATE).build());
    }

    // what L1 holds for the key, without reading through the store
    private static @Nullable String held(DistributedCache<String, String> cache, String key) {
        InternalCore<String, String> core = ((InternalDistributedCache<String, String>) cache).core;
        CompletableFuture<InternalValue<String>> future = core.l1().asMap().get(core.wrap(key));
        InternalValue<String> value = future == null || !future.isDone() ? null : future.join();
        return value == null ? null : value.value();
    }

    // every write's message delivered and applied: the store's barrier (a feed delivers in order behind it), then every
    // cache tracked quiescent. Not a fixed pause: a sharded MongoDB cluster releases a change only once every shard has
    // reported a later time, an idle one by its no-op every second, so 300 ms fell short there (found 2026-12-10, the
    // first nightly running these suites on sharded clusters)
    private void settle() {
        await(backend::isIdle); // once, then the caches (InternalCoreTest#settle)
        await(() -> closeables.stream().allMatch(closeable ->
                !(closeable instanceof InternalDistributedCache<?, ?> cache) || cache.core.isQuiescent()));
    }

    // Caffeine's executor refusing its tasks: run by the thread that has them, as Caffeine does, also those of a copy
    // dropped under a lock of the core's own, which are handed over after it (the mutation sweep, 2026-12-28)
    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void a_refused_executor_loses_no_removal_event_of_a_message() {
        List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();
        DistributedCache<String, String> writer = plain();
        DistributedCache<String, String> holder = track(builder(Function.identity())
                .withCaffeine(caffeine -> caffeine.executor(task -> {
                    throw new java.util.concurrent.RejectedExecutionException("refused");
                }).removalListener((key, value, cause) -> events.add(key + "=" + value))).build());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        await(() -> events.equals(List.of("k=old")));
        assertThat(holder.getIfPresent("k")).isEqualTo("new");
        holder.invalidate("k");
        await(() -> events.equals(List.of("k=old", "k=new")));
    }

    // a subscription lost while it is being made, before the cache has it to resume: resumed all the same. Else the cache
    // hears nothing, and asks the store on every read, until its heartbeats are missed (the mutation sweep, 2026-12-28)
    @Test
    @Covers(operations = Operation.RESUME, seams = Seam.FEED, faults = Fault.GAP)
    void a_subscription_lost_while_it_is_made_is_resumed() {
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.REDIS);
        CacheBackend feed = CacheBackend.of(database);
        DistributedCache<String, String> writer = track(builder(feed, Function.identity()).build());
        DistributedCache<String, String> holder = track(builder(feed, store -> new InternalCoreTest.DelegatingStore(store) {
            @Override
            public ChangeSubscription subscribe(ChangeListener listener) {
                ChangeSubscription subscription = super.subscribe(listener);
                database.interruptSubscriptions();
                pause(200); // the loss has reached the cache, which has no subscription yet
                database.resumeSubscriptions(true);
                return subscription;
            }
        }).withStore(store -> store.withHeartbeatInterval(Duration.ofMinutes(1))).build());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        await(() -> held(holder, "k") == null);
    }

    @Test
    @Covers(operations = {Operation.APPLY_MESSAGE, Operation.WRITE})
    void a_write_elsewhere_drops_the_held_older_value() {
        DistributedCache<String, String> first = plain();
        DistributedCache<String, String> second = plain();
        first.put("k", "old");
        assertThat(second.getIfPresent("k")).isEqualTo("old");

        first.put("k", "new");

        await(() -> held(second, "k") == null);
        assertThat(second.getIfPresent("k")).isEqualTo("new");
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE)
    void with_population_a_write_elsewhere_replaces_the_held_value_without_access() {
        DistributedCache<String, String> first = populated();
        DistributedCache<String, String> second = populated();
        first.put("k", "old");
        assertThat(second.getIfPresent("k")).isEqualTo("old");

        first.put("k", "new");

        await(() -> "new".equals(held(second, "k")));
    }

    // a message names the key by its hash alone (a lookup key), and Caffeine's replace hands the user's expiry and
    // weigher the key it was called with, not the entry's: the user's key has to come from the held value (found by the
    // nightly 2026-12-13, MySQL 26 parity: applying the message failed with "A lookup key holds no user key", which
    // made it a gap, every copy checked against the store)
    @Test
    @Covers(operations = Operation.APPLY_MESSAGE)
    void with_population_a_users_expiry_and_weigher_are_asked_with_the_users_key() {
        List<String> expiring = new CopyOnWriteArrayList<>();
        List<String> weighing = new CopyOnWriteArrayList<>();
        Expiry<String, String> expiry = Expiry.writing((String key, String value) -> {
            expiring.add(key);
            return LONG;
        });
        Function<DistributedCaffeine<String, String>, DistributedCaffeine<String, String>> configured = builder ->
                builder.withDistributionMode(DistributionMode.UPDATE).withCaffeine(caffeine -> caffeine
                        .expireAfter(expiry).maximumWeight(1_000).weigher((String key, String value) -> {
                            weighing.add(key);
                            return 1;
                        }).recordStats());
        DistributedCache<String, String> first = track(configured.apply(builder(Function.identity())).build());
        DistributedCache<String, String> second = track(configured.apply(builder(Function.identity())).build());
        first.put("k", "old");
        assertThat(second.getIfPresent("k")).isEqualTo("old");
        settle();
        long gaps = second.distributedStats().gapCount();
        expiring.clear();
        weighing.clear();

        first.put("k", "new");

        await(() -> "new".equals(held(second, "k")));
        settle();
        assertThat(second.distributedStats().gapCount()).as("applied as a message, not as a gap").isEqualTo(gaps);
        assertThat(expiring).as("the expiry asked with the user's key").isNotEmpty().containsOnly("k");
        assertThat(weighing).as("the weigher asked with the user's key").isNotEmpty().containsOnly("k");
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_population_read_never_replaces_a_newer_value_that_landed_meanwhile() throws Exception {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        CountDownLatch populating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger readsSeen = new AtomicInteger();
        DistributedCache<String, String> holder = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                Map<String, Row> rows = super.read(hashes, maxAge);
                if (readsSeen.incrementAndGet() == 2) {
                    // the population read: hold it back after it read the older row
                    populating.countDown();
                    try {
                        assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return rows;
            }
        }).withDistributionMode(DistributionMode.UPDATE).build());
        DistributedCache<String, String> writer = populated();
        writer.put("k", "v1");
        assertThat(holder.getIfPresent("k")).isEqualTo("v1");

        writer.put("k", "v2");
        assertThat(populating.await(5, TimeUnit.SECONDS)).isTrue();
        // the echo of v3 would repair a wrong replacement: keep it back while the population read completes
        faults.pauseDelivery();
        holder.put("k", "v3");
        release.countDown();
        // the population read completed; not settle(), which waits for the delivery held back here
        await(((InternalDistributedCache<?, ?>) holder).core::isQuiescent);

        assertThat(held(holder, "k")).isEqualTo("v3");
        faults.resumeDelivery();
    }

    // a load that blocks after it called the source, until released; answers what the source held when called
    private static final class BlockedLoad {
        final CountDownLatch called = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final java.util.concurrent.atomic.AtomicReference<@Nullable String> source =
                new java.util.concurrent.atomic.AtomicReference<>();
        final AtomicInteger calls = new AtomicInteger();

        @Nullable String load() throws InterruptedException {
            String value = source.get();
            if (calls.incrementAndGet() == 1) {
                called.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            }
            return value;
        }
    }

    @Test
    @Covers(operations = {Operation.LOAD, Operation.INVALIDATE_ALL})
    void no_absence_is_recorded_by_a_load_whose_future_was_dropped_by_invalidateAll() throws Exception {
        BlockedLoad blocked = new BlockedLoad();
        DistributedLoadingCache<String, String> loader = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(key -> blocked.load()));
        DistributedCache<String, String> writer = plain();
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> loader.get("k"));
        assertThat(blocked.called.await(5, TimeUnit.SECONDS)).isTrue();

        // drops the load's future: the write's message then finds nothing to mark
        loader.invalidateAll();
        writer.put("k", "v");
        settle();
        blocked.release.countDown();

        assertThat(load.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(loader.getIfPresent("k")).as("no absence hides the value").isEqualTo("v");
    }

    @Test
    @Covers(operations = {Operation.LOAD, Operation.INVALIDATE})
    void no_absence_is_recorded_by_a_load_whose_future_was_dropped_by_an_invalidation() throws Exception {
        BlockedLoad blocked = new BlockedLoad();
        DistributedLoadingCache<String, String> loader = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(key -> blocked.load()));
        DistributedCache<String, String> writer = plain();
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> loader.get("k"));
        assertThat(blocked.called.await(5, TimeUnit.SECONDS)).isTrue();

        // drops the load's future (the epoch stays): the write's message then finds nothing to mark
        loader.invalidate("k");
        writer.put("k", "v");
        settle();
        blocked.release.countDown();

        assertThat(load.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(loader.getIfPresent("k")).as("no absence hides the value").isEqualTo("v");
    }

    @Test
    @Disabled("a load overtaken by invalidateAll is accepted until its repair (VISION.md, \"invalidateAll "
            + "by the store's time, hidden on read\", and \"Open work\")")
    @Covers(operations = {Operation.LOAD, Operation.INVALIDATE_ALL})
    void a_load_of_a_missing_key_overtaken_by_invalidateAll_is_invalidated_everywhere() throws Exception {
        BlockedLoad blocked = new BlockedLoad();
        blocked.source.set("old");
        DistributedLoadingCache<String, String> loader =
                track(builder(Function.identity()).build(key -> blocked.load()));
        DistributedCache<String, String> invalidator = plain();
        DistributedCache<String, String> bystander = plain();
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> loader.get("k"));
        assertThat(blocked.called.await(5, TimeUnit.SECONDS)).isTrue();

        // the source changes, then everything is invalidated, while the load holds the older value
        blocked.source.set("new");
        invalidator.invalidateAll();
        settle();
        blocked.release.countDown();
        // decided under the cut-off it read, before the invalidateAll: refused by a store checking the basis, so
        // loaded again ("new"); or written and hidden by its basis, the load answering its own (Caffeine's order "the
        // load, then invalidateAll"). Either way, every instance agrees
        String loaded = load.get(5, TimeUnit.SECONDS);
        assertThat(loaded).isIn("old", "new");
        String expected = "new".equals(loaded) ? "new" : null;

        assertThat(invalidator.getIfPresent("k")).isEqualTo(expected);
        assertThat(bystander.getIfPresent("k")).isEqualTo(expected);
        assertThat(loader.getIfPresent("k")).as("held at the epoch before the invalidateAll: checked")
                .isEqualTo(expected);
    }

    @Test
    @Disabled("a load overtaken by invalidateAll is accepted until its repair (VISION.md, \"invalidateAll "
            + "by the store's time, hidden on read\", and \"Open work\")")
    @Covers(operations = {Operation.LOAD, Operation.INVALIDATE_ALL})
    void a_load_that_read_a_tombstone_overtaken_by_invalidateAll_is_hidden() throws Exception {
        BlockedLoad blocked = new BlockedLoad();
        blocked.source.set("old");
        DistributedLoadingCache<String, String> loader =
                track(builder(Function.identity()).build(key -> blocked.load()));
        DistributedCache<String, String> invalidator = plain();
        invalidator.invalidate("k");
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> loader.get("k"));
        assertThat(blocked.called.await(5, TimeUnit.SECONDS)).isTrue();

        blocked.source.set("new");
        invalidator.invalidateAll();
        settle();
        blocked.release.countDown();

        // refused and loaded again, or the load's own and hidden by its basis
        String loaded = load.get(5, TimeUnit.SECONDS);
        assertThat(loaded).isIn("old", "new");
        assertThat(invalidator.getIfPresent("k")).isEqualTo("new".equals(loaded) ? "new" : null);
    }

    @Test
    @Covers(operations = Operation.LOAD, seams = Seam.FEED, faults = Fault.GAP)
    void no_absence_is_recorded_by_a_load_overlapping_a_gap() throws Exception {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        BlockedLoad blocked = new BlockedLoad();
        DistributedLoadingCache<String, String> loader = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(key -> blocked.load()));
        DistributedCache<String, String> writer = plain();
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> loader.get("k"));
        assertThat(blocked.called.await(5, TimeUnit.SECONDS)).isTrue();

        // the write's message is lost in a gap
        faults.pauseDelivery();
        writer.put("k", "v");
        faults.gap();
        faults.resumeDelivery();
        await(() -> loader.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
        settle();
        blocked.release.countDown();

        assertThat(load.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(loader.getIfPresent("k")).as("no absence hides the value").isEqualTo("v");
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void extra_keys_are_written_only_where_no_row_exists_and_never_over_a_newer_value() throws Exception {
        java.util.Map<String, String> source =
                new java.util.concurrent.ConcurrentHashMap<>(Map.of("a", "a1", "x", "x1"));
        CountDownLatch called = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> loader = track(builder(Function.identity()).build(new CacheLoader<>() {
            @Override
            public String load(String key) {
                return source.get(key);
            }

            @Override
            public Map<String, String> loadAll(java.util.Set<? extends String> keys) throws InterruptedException {
                Map<String, String> result = Map.of("a", source.get("a"), "x", source.get("x"));
                called.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                return result;
            }
        }));
        DistributedCache<String, String> writer = plain();
        CompletableFuture<Map<String, String>> bulk = CompletableFuture.supplyAsync(() -> loader.getAll(List.of("a")));
        assertThat(called.await(5, TimeUnit.SECONDS)).isTrue();

        // the extra key changes after the loader read it: the source first, then the cache
        source.put("x", "x2");
        writer.invalidate("x");
        settle();
        release.countDown();

        assertThat(bulk.get(5, TimeUnit.SECONDS)).containsExactly(Map.entry("a", "a1"));
        assertThat(writer.distributedPolicy().store().get("x")).as("not written over the tombstone").isNull();
        assertThat(held(loader, "x")).isNull();
    }

    @Test
    @Covers(operations = {Operation.BULK_LOAD, Operation.APPLY_MESSAGE}, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void an_extra_key_held_after_a_newer_write_was_announced_is_dropped_again() {
        DistributedCache<String, String> writer = plain();
        DistributedLoadingCache<String, String> loader = track(builder(store -> new DelegatingStore(store) {
            @Override
            public io.github.oberhoff.distributedcaffeine.spi.WriteResult write(
                    Collection<io.github.oberhoff.distributedcaffeine.spi.Write> writes) {
                io.github.oberhoff.distributedcaffeine.spi.WriteResult conflicts = super.write(writes);
                if (writes.size() == 2 && writes.stream().noneMatch(
                        io.github.oberhoff.distributedcaffeine.spi.Write::isAdvance)) {
                    // after the extra landed, before it is held: a newer write elsewhere, announced at once
                    writer.put("x", "newer");
                    settle();
                }
                return conflicts;
            }
        }).build(new CacheLoader<>() {
            @Override
            public String load(String key) {
                return key + "1";
            }

            @Override
            public Map<String, String> loadAll(java.util.Set<? extends String> keys) {
                return Map.of("a", "a1", "x", "x1");
            }
        }));

        assertThat(loader.getAll(List.of("a"))).isEqualTo(Map.of("a", "a1"));

        assertThat(held(loader, "x")).isNotEqualTo("x1");
        assertThat(loader.getIfPresent("x")).isEqualTo("newer");
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE)
    void population_never_adds_a_key_an_instance_does_not_hold() {
        DistributedCache<String, String> first = populated();
        DistributedCache<String, String> second = populated();

        first.put("k", "v");
        settle();

        assertThat(held(second, "k")).isNull();
        assertThat(second.estimatedSize()).isZero();
    }

    @Test
    @Covers(operations = {Operation.APPLY_MESSAGE, Operation.INVALIDATE})
    void an_invalidation_elsewhere_drops_the_held_value() {
        DistributedCache<String, String> first = populated();
        DistributedCache<String, String> second = populated();
        first.put("k", "v");
        assertThat(second.getIfPresent("k")).isEqualTo("v");

        first.invalidate("k");

        await(() -> held(second, "k") == null);
        assertThat(second.getIfPresent("k")).isNull();
    }

    @Test
    @Covers(operations = {Operation.APPLY_MESSAGE, Operation.WRITE})
    void the_writers_own_message_leaves_its_value_alone() {
        AtomicInteger reads = new AtomicInteger();
        DistributedCache<String, String> writer = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                reads.incrementAndGet();
                return super.read(hashes, maxAge);
            }
        }).withDistributionMode(DistributionMode.UPDATE).build());

        writer.put("k", "v1");
        settle();
        reads.set(0);

        // a second write, so that its echo certainly finds the key held
        writer.put("k", "v2");
        settle();

        assertThat(held(writer, "k")).isEqualTo("v2");
        assertThat(reads).as("no population read for its own echo").hasValue(0);
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.MESSAGE, faults = {Fault.DUPLICATED, Fault.REORDERED})
    void duplicates_and_reordering_across_keys_still_converge() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        faults.setDuplicateProbability(0.5);
        faults.setReorderAcrossKeys(true);
        DistributedCache<String, String> first = populated();
        DistributedCache<String, String> second = populated();
        for (int i = 0; i < 20; i++) {
            first.put("k" + i, "v0");
            assertThat(second.getIfPresent("k" + i)).isEqualTo("v0");
        }

        for (int round = 1; round <= 5; round++) {
            for (int i = 0; i < 20; i++) {
                first.put("k" + i, "v" + round);
            }
        }

        // converged: each key held at the last value, or not held at all. InternalCore#apply checks a message below the
        // held version against the store, which drops the copy if the store has moved on meanwhile. The last value's
        // message, arriving after that, finds nothing held to update, as population never adds a key
        InternalCore<String, String> core = ((InternalDistributedCache<String, String>) second).core;
        await(backend::isIdle); // once, then the cache (InternalCoreTest#settle)
        await(core::isQuiescent);
        for (int i = 0; i < 20; i++) {
            String key = "k" + i;
            assertThat(held(second, key)).as(key).isIn("v5", null);
            assertThat(second.getIfPresent(key)).as(key).isEqualTo("v5");
        }
    }

    @Test
    @Covers(operations = {Operation.INVALIDATE_ALL, Operation.APPLY_MESSAGE})
    void invalidateAll_elsewhere_clears_the_held_values() {
        DistributedCache<String, String> first = plain();
        DistributedCache<String, String> second = plain();
        first.putAll(Map.of("a", "1", "b", "2"));
        assertThat(second.getAllPresent(List.of("a", "b"))).isEqualTo(Map.of("a", "1", "b", "2"));

        first.invalidateAll();

        await(() -> second.estimatedSize() == 0);
    }

    @Test
    @Covers(operations = {Operation.LOAD, Operation.APPLY_MESSAGE})
    void a_load_overtaken_by_a_message_is_not_kept() throws Exception {
        CountDownLatch readDone = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedCache<String, String> first = plain();
        first.put("k", "old");
        DistributedCache<String, String> second = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                Map<String, Row> rows = super.read(hashes, maxAge);
                readDone.countDown();
                try {
                    assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return rows;
            }
        }).build());
        CompletableFuture<@Nullable String> read = CompletableFuture.supplyAsync(() -> second.getIfPresent("k"));
        assertThat(readDone.await(5, TimeUnit.SECONDS)).isTrue();

        first.put("k", "new");
        settle();
        release.countDown();

        assertThat(read.get(5, TimeUnit.SECONDS)).as("the read itself started before the write").isEqualTo("old");
        await(() -> held(second, "k") == null);
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.LOAD})
    void negative_caching_answers_repeated_misses_without_store_or_source() {
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger reads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                reads.incrementAndGet();
                return super.read(hashes, maxAge);
            }
        }).withNegativeCaching(Duration.ofMinutes(1)).build(key -> {
            loads.incrementAndGet();
            return null;
        }));

        assertThat(cache.get("missing")).isNull();
        assertThat(cache.get("missing")).isNull();
        assertThat(cache.getIfPresent("missing")).isNull();
        assertThat(cache.asMap().containsKey("missing")).isFalse();

        assertThat(loads).hasValue(1);
        assertThat(reads).hasValue(1);
        assertThat(cache.distributedPolicy().negativeCaching()).contains(Duration.ofMinutes(1));
        assertThat(plain().distributedPolicy().negativeCaching()).as("not configured").isEmpty();
    }

    @Test
    @Covers(operations = {Operation.WRITE, Operation.APPLY_MESSAGE})
    void a_write_anywhere_ends_an_absence_at_once() {
        AtomicInteger loads = new AtomicInteger();
        CacheLoader<String, String> loader = key -> loads.incrementAndGet() == 1 ? null : "found";
        DistributedLoadingCache<String, String> first = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(loader));
        DistributedCache<String, String> second = plain();
        assertThat(first.get("k")).isNull();

        second.put("k", "written");

        await(() -> "written".equals(first.get("k")));
    }

    @Test
    @Covers(operations = {Operation.WRITE, Operation.LOAD})
    void a_write_here_ends_an_absence_also_once_its_copy_is_gone() {
        // the written copy hides the absence while it is held; once it expired here, the absence must not answer
        DistributedLoadingCache<String, String> cache = track(builder(Function.identity())
                .withCaffeine(caffeine -> caffeine.expireAfterWrite(Duration.ofMillis(100)))
                .withNegativeCaching(Duration.ofMinutes(1)).build(key -> null));
        assertThat(cache.get("k")).isNull();

        cache.put("k", "written");
        pause(150);

        assertThat(cache.get("k")).isEqualTo("written");
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void an_absence_ends_after_its_expiry() {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMillis(100)).build(key -> loads.incrementAndGet() == 1 ? null : "now"));
        assertThat(cache.get("k")).isNull();

        pause(150);

        assertThat(cache.get("k")).isEqualTo("now");
    }

    @Test
    @Covers(operations = {Operation.LOAD, Operation.WRITE})
    void a_write_during_a_load_that_finds_nothing_leaves_no_absence() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> first = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(key -> {
                    if (loads.incrementAndGet() == 1) {
                        loading.countDown();
                        assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                        return null;
                    }
                    return "loaded";
                }));
        DistributedCache<String, String> second = plain();
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> first.get("k"));
        assertThat(loading.await(5, TimeUnit.SECONDS)).isTrue();

        second.put("k", "written");
        settle();
        release.countDown();

        assertThat(load.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(first.get("k")).as("no absence was recorded").isEqualTo("written");
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void getAll_answers_and_remembers_absences_as_get_does() {
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger bulkLoads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(new CacheLoader<>() {
                    @Override
                    public @Nullable String load(String key) {
                        loads.incrementAndGet();
                        return null;
                    }

                    @Override
                    public Map<String, String> loadAll(Set<? extends String> keys) {
                        bulkLoads.incrementAndGet();
                        return Map.of();
                    }
                }));

        assertThat(cache.getAll(List.of("a"))).isEmpty();
        assertThat(cache.getAll(List.of("a"))).as("remembered by getAll").isEmpty();
        assertThat(cache.get("a")).as("remembered by getAll, answered to get").isNull();
        assertThat(cache.get("b")).isNull();
        assertThat(cache.getAll(List.of("b"))).as("remembered by get, answered to getAll").isEmpty();

        assertThat(bulkLoads).hasValue(1);
        assertThat(loads).hasValue(1);
    }

    @Test
    @Covers(operations = Operation.LOAD, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void with_the_store_down_a_miss_is_remembered_as_with_the_store_up() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger bulkLoads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(new CacheLoader<>() {
                    @Override
                    public @Nullable String load(String key) {
                        loads.incrementAndGet();
                        return null;
                    }

                    @Override
                    public Map<String, String> loadAll(Set<? extends String> keys) {
                        bulkLoads.incrementAndGet();
                        return Map.of();
                    }
                }));
        faults.setDown(true);
        try {
            assertThat(cache.get("a")).isNull();
            assertThat(cache.get("a")).isNull();
            assertThat(cache.getAll(List.of("b"))).isEmpty();
            assertThat(cache.getAll(List.of("b"))).isEmpty();

            assertThat(loads).as("the source protected while it is all there is").hasValue(1);
            assertThat(bulkLoads).hasValue(1);
        } finally {
            faults.setDown(false);
        }
    }

    @Test
    @Covers(operations = Operation.LOAD, seams = Seam.FEED, faults = Fault.LOSS)
    void while_the_feed_is_down_an_absence_is_checked_against_the_store_as_a_held_value() {
        // the in-memory store's faults (skipped on a real database before anything is set up), on a store with a feed
        backend.faults();
        InMemoryDatabase faults = new InMemoryDatabase(StoreProfile.POSTGRESQL);
        CacheBackend feed = CacheBackend.of(faults);
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> first = track(builder(feed, Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1)).build(key -> {
                    loads.incrementAndGet();
                    return null;
                }));
        DistributedCache<String, String> second = track(builder(feed, Function.identity()).build());
        track(feed); // closed after the caches
        List<String> keys = List.of("viaGet", "viaGetIfPresent", "viaContainsKey", "viaGetAll", "unwritten");
        keys.forEach(key -> assertThat(first.get(key)).isNull());
        faults.interruptSubscriptions();
        try {
            await(() -> first.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
            // no message can end these absences
            List.of("viaGet", "viaGetIfPresent", "viaContainsKey", "viaGetAll")
                    .forEach(key -> second.put(key, "written"));

            assertThat(first.get("viaGet")).isEqualTo("written");
            assertThat(first.getIfPresent("viaGetIfPresent")).isEqualTo("written");
            assertThat(first.asMap()).containsKey("viaContainsKey");
            assertThat(first.getAll(List.of("viaGetAll"))).containsExactly(Map.entry("viaGetAll", "written"));
            assertThat(first.get("unwritten")).as("confirmed by the store").isNull();
            assertThat(loads).as("a confirmed absence asks no source").hasValue(keys.size());
        } finally {
            faults.resumeSubscriptions(false);
        }
    }

    // an absence only the source found, while the store did not answer and the feed went on delivering (the store's
    // pool exhausted, the listening session apart), is checked against the store once it answers: trusted as one the
    // store confirmed, it hid a value written before, until it expired (the fresh audit, 2026-12-23)
    @Test
    @Covers(operations = {Operation.LOAD, Operation.BULK_LOAD}, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void an_absence_found_while_the_store_failed_is_checked_against_the_store_once_it_answers() {
        DistributedCache<String, String> second = plain();
        second.put("viaGet", "written");
        second.put("viaGetAll", "written");
        AtomicBoolean failing = new AtomicBoolean();
        DistributedLoadingCache<String, String> first = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                if (failing.get()) {
                    throw new StoreException("the store's pool is exhausted", null, false, true);
                }
                return super.read(hashes, maxAge);
            }
        }).withNegativeCaching(Duration.ofMinutes(1)).build(key -> null));
        failing.set(true);
        assertThat(first.get("viaGet")).as("the source alone, while the store fails").isNull();
        assertThat(first.getAll(List.of("viaGetAll"))).isEmpty();
        assertThat(first.distributedPolicy().synchronizationState()).as("the feed delivers")
                .isNotEqualTo(SynchronizationState.DEGRADED);

        failing.set(false);

        await(() -> "written".equals(first.get("viaGet")));
        await(() -> first.getAll(List.of("viaGetAll")).containsKey("viaGetAll"));
    }

    @Test
    @Covers(operations = Operation.REFRESH)
    void a_refresh_asks_the_source_also_for_a_key_remembered_absent() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = track(builder(Function.identity())
                .withNegativeCaching(Duration.ofMinutes(1))
                .build(key -> loads.incrementAndGet() == 1 ? null : "found"));
        assertThat(cache.get("k")).isNull();

        assertThat(cache.refresh("k").get(5, TimeUnit.SECONDS)).isEqualTo("found");

        assertThat(cache.get("k")).isEqualTo("found");
    }

    @Test
    @Covers(operations = {Operation.APPLY_MESSAGE, Operation.MAINTENANCE})
    void an_expiry_elsewhere_drops_the_held_value() {
        DistributedCache<String, String> first = plain();
        first.put("k", "v");
        DistributedCache<String, String> second = plain();
        assertThat(second.getIfPresent("k")).isEqualTo("v");
        Store maintenance = track(backend.open());
        pause(60);

        assertThat(maintenance.expire(Duration.ofMillis(50), new InternalVersion().fresh(), Integer.MAX_VALUE))
                .isEqualTo(1);

        await(() -> held(second, "k") == null && held(first, "k") == null);
    }
}
