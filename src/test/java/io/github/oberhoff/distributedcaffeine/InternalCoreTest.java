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

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import io.github.oberhoff.distributedcaffeine.testing.LogCapture;
import io.github.oberhoff.distributedcaffeine.testing.ScanOnlyStore;
import io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore;
import org.jspecify.annotations.Nullable;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.assumeWithin;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The core's read and write paths against the reference store: several instances of one cache, each with an adapter
 * of its own on the same table. No distribution of messages yet (a later step), so an instance only learns about a
 * change elsewhere through the store.
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
public class InternalCoreTest {

    private static final Duration LONG = Duration.ofHours(1);

    private final CacheBackend backend = backend();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    // the tests' own work in the background, not on the common pool: with few CPUs (2 on GitHub's runners) it has one
    // thread, which a slow load holds, and every other task would wait for it (found: the slow-load tests timing out)
    private final ExecutorService background = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "test-background");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        backend.close();
        background.shutdownNow();
    }

    // the store under test: the in-memory store here, a real database in the subclasses
    protected CacheBackend backend() {
        return CacheBackend.of(new InMemoryDatabase());
    }

    private Adapter<String, String> adapter() {
        return adapter(backend);
    }

    private static Adapter<String, String> adapter(CacheBackend backend) {
        return backend::open;
    }

    private DistributedCaffeine<String, String> builder(Duration maximumAge) {
        return builder(backend, maximumAge);
    }

    private static DistributedCaffeine<String, String> builder(CacheBackend backend, Duration maximumAge) {
        return builder(backend, maximumAge, 1_000);
    }

    private static DistributedCaffeine<String, String> builder(CacheBackend backend, Duration maximumAge,
                                                               long maximumSize) {
        return DistributedCaffeine.newBuilder(adapter(backend))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(maximumAge).withMaximumSize(maximumSize));
    }

    private DistributedLoadingCache<String, String> loading(CacheLoader<String, String> loader) {
        DistributedLoadingCache<String, String> cache = builder(LONG).build(loader);
        closeables.add(cache);
        return cache;
    }

    private DistributedCache<String, String> plain() {
        DistributedCache<String, String> cache = builder(LONG).build();
        closeables.add(cache);
        return cache;
    }

    private Store store() {
        Store store = backend.open();
        closeables.add(store);
        return store;
    }

    private static String hash(String key) {
        return new InternalHasher<String>(null).wrap(key).hash();
    }

    // reading through the store

    // a store without bounds, as a Caffeine cache without its bounds: nothing expires and nothing is pruned, also with
    // a maximum age at or beyond the cap (about 292 years), which every store and the local expiry compute with

    private DistributedCache<String, String> unbounded(@Nullable Duration maximumAge,
                                                       @Nullable Expiry<String, String> expiry) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(caffeine -> expiry == null ? caffeine : caffeine.expireAfter(expiry))
                .withStore(store -> {
                    store.withPollInterval(Duration.ofMillis(10)).withMaintenanceInterval(Duration.ofMillis(50));
                    return maximumAge == null ? store : store.expireEverywhereAfterWrite(maximumAge);
                })
                .build();
        closeables.add(cache);
        return cache;
    }

    @Test
    @Covers(operations = Operation.MAINTENANCE)
    void a_store_without_bounds_keeps_every_value_through_maintenance() {
        DistributedCache<String, String> writer = unbounded(null, null);
        DistributedCache<String, String> reader = unbounded(null, null);
        for (int i = 0; i < 20; i++) {
            writer.put("k" + i, "v" + i);
        }

        pause(300); // several maintenance runs: no expiry, no pruning to a size

        for (int i = 0; i < 20; i++) {
            assertThat(reader.get("k" + i, key -> "loaded")).isEqualTo("v" + i);
        }
        assertThat(requireNonNull(reader.distributedPolicy().store().get("k0")).value()).isEqualTo("v0");
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE})
    void a_maximum_age_beyond_the_cap_works_with_every_store_and_a_local_expiry() {
        DistributedCache<String, String> writer = unbounded(ChronoUnit.FOREVER.getDuration(), null);
        DistributedCache<String, String> reader = unbounded(ChronoUnit.FOREVER.getDuration(),
                Expiry.creating((key, value) -> Duration.ofDays(1)));
        writer.put("k", "v");

        pause(300); // several maintenance runs

        assertThat(reader.get("k", key -> "loaded")).isEqualTo("v");
        assertThat(reader.policy().getIfPresentQuietly("k")).as("held under the local expiry").isEqualTo("v");
        StoredValue<String> stored = requireNonNull(writer.distributedPolicy().store().get("k"));
        assertThat(stored.value()).isEqualTo("v");
        assertThat(stored.age()).isLessThan(Duration.ofMinutes(1));
        writer.put("k", "w");
        await(() -> !"v".equals(reader.policy().getIfPresentQuietly("k")));
    }

    // the scan of the store (entries): every instance's values, read a page at a time, the copies left as they are

    @Test
    @Covers(operations = Operation.READ)
    void entries_stream_every_instances_values_from_the_store_across_pages_without_keeping_them() {
        DistributedCache<String, String> writer = builder(backend, LONG, 50_000).build();
        DistributedCache<String, String> reader = builder(backend, LONG, 50_000).build();
        closeables.add(writer);
        closeables.add(reader);
        Map<String, String> values = new LinkedHashMap<>();
        for (int index = 0; index < 2_345; index++) {
            values.put("k" + index, "v" + index);
        }
        writer.putAll(values);
        writer.invalidate("k7");
        values.remove("k7");

        Map<String, String> scanned = new HashMap<>();
        reader.distributedPolicy().store().entries().forEach(entry -> {
            assertThat(scanned.put(entry.getKey(), entry.getValue().value())).as("once each").isNull();
            assertThat(entry.getValue().age()).isLessThan(Duration.ofMinutes(1));
        });

        assertThat(scanned).isEqualTo(values);
        assertThat(reader.estimatedSize()).as("nothing kept").isZero();
        assertThat(reader.distributedPolicy().store().entries().filter(entry -> entry.getKey().endsWith("99")).count())
                .as("filtered, as for invalidating by a predicate").isEqualTo(23);
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.INVALIDATE_ALL})
    void entries_leave_out_the_values_an_invalidateAll_hid() {
        DistributedCache<String, String> cache = plain();
        cache.putAll(Map.of("a", "1", "b", "2"));
        cache.invalidateAll();
        cache.put("c", "3");

        assertThat(cache.distributedPolicy().store().entries().map(Map.Entry::getKey).toList()).containsExactly("c");
    }

    @Test
    @Covers(operations = Operation.READ)
    void entries_read_one_page_per_store_read_and_only_as_far_as_consumed() {
        DistributedCache<String, String> cache = builder(backend, LONG, 50_000)
                .withCaffeine(CaffeineConfigurer::recordStats).build();
        closeables.add(cache);
        Map<String, String> values = new LinkedHashMap<>();
        for (int index = 0; index < 2_500; index++) {
            values.put("k" + index, "v" + index);
        }
        cache.putAll(values);
        long before = cache.distributedStats().storeReadCount();

        assertThat(cache.distributedPolicy().store().entries().limit(10).count()).isEqualTo(10);
        long one = cache.distributedStats().storeReadCount();
        assertThat(cache.distributedPolicy().store().entries().count()).isEqualTo(2_500);

        assertThat(one - before).as("a page of up to 1,000 for the first ten").isEqualTo(1);
        assertThat(cache.distributedStats().storeReadCount() - one).as("three pages for all").isEqualTo(3);
    }

    @Test
    @Covers(operations = Operation.READ)
    void entries_skip_and_count_the_values_this_instance_cannot_read() {
        // the row written raw beside the cache's: on a real database its formats would have to match the table's
        Assumptions.assumeTrue(backend.inMemory() != null, "the raw row needs the in-memory store");
        DistributedCache<String, Long> cache = DistributedCaffeine.<String, Long>newBuilder(backend::open)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofLong()))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)).expireEverywhereAfterWrite(LONG)
                        .withMaximumSize(1_000))
                .build();
        closeables.add(cache);
        cache.put("number", 42L);
        // a value of another format, as an instance with other serializers would write it
        store().write(List.of(Write.value(hash("text"), "text".getBytes(StandardCharsets.UTF_8),
                "not a number".getBytes(StandardCharsets.UTF_8), new InternalVersion().fresh())));

        assertThat(cache.distributedPolicy().store().entries().map(Map.Entry::getKey).toList())
                .containsExactly("number");
        assertThat(cache.distributedStats().unreadableRowCount()).isEqualTo(1);
    }

    private static long countNow(DistributedCache<String, String> cache) {
        return ((InternalDistributedCache<String, String>) cache).core.countStoreValues();
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.INVALIDATE_ALL})
    void the_stores_count_counts_every_instances_values_but_the_hidden_ones() {
        DistributedCache<String, String> writer = builder(backend, LONG, 50_000).build();
        DistributedCache<String, String> reader = builder(backend, LONG, 50_000).build();
        closeables.add(writer);
        closeables.add(reader);
        assertThat(countNow(reader)).isZero();
        Map<String, String> values = new LinkedHashMap<>();
        for (int index = 0; index < 1_500; index++) {
            values.put("k" + index, "v" + index);
        }
        writer.putAll(values);
        writer.invalidate("k7");

        assertThat(countNow(reader)).isEqualTo(1_499).isEqualTo(reader.distributedPolicy().store().entries().count());
        assertThat(reader.estimatedSize()).as("nothing kept").isZero();
        writer.invalidateAll();
        writer.put("after", "a");
        assertThat(countNow(reader)).as("the values the invalidateAll hid not").isEqualTo(1);
    }

    private static OptionalLong size(DistributedCache<String, String> cache) {
        return cache.distributedPolicy().store().estimatedSize();
    }

    private static boolean sizeIs(DistributedCache<String, String> cache, long expected) {
        return size(cache).equals(OptionalLong.of(expected));
    }

    // the interval of the tests that wait for it, longer than their operation timeout, as the build checks
    private static final Duration SIZE_INTERVAL = Duration.ofSeconds(2);
    private static final Duration SIZE_TIMEOUT = Duration.ofSeconds(1);

    @Test
    @Covers(operations = Operation.READ)
    void the_estimated_size_is_counted_at_the_first_call_and_shared_by_every_instance() {
        DistributedCache<String, String> first = builder(backend, LONG, 1_000).build();
        DistributedCache<String, String> second = builder(backend, LONG, 1_000).build();
        closeables.add(first);
        closeables.add(second);
        first.putAll(Map.of("a", "1", "b", "2"));

        // the first call never waits; nothing is known until the first refresh (a_first_count_that_fails_answers_empty
        // sees that, here the count can be in before the next line looks)
        size(first);
        await(() -> sizeIs(first, 2));
        second.put("c", "3");
        size(second);
        // the count of the first, read from the shared row: a count of its own would find 3
        await(() -> size(second).isPresent());
        assertThat(size(second)).hasValue(2);

        first.invalidateAll();
        assertThat(size(first)).as("0 at once where it was called").hasValue(0);
        // on the other instance once it heard of it
        await(() -> sizeIs(second, 0));
    }

    // as above, on an instance holding nothing: its pass after the message has no copy to check, and still tells the
    // full invalidateAll from the control row; the count from before stayed until the next refresh, a minute later by
    // default (the audit by bug class, 2026-12-14, candidate B: "the size estimate after another's full
    // invalidateAll")
    @Test
    @Covers(operations = {Operation.READ, Operation.INVALIDATE_ALL})
    void an_instance_holding_nothing_learns_the_size_after_another_s_full_invalidateAll() {
        DistributedCache<String, String> first = builder(backend, LONG, 1_000).build();
        DistributedCache<String, String> second = builder(backend, LONG, 1_000).build();
        closeables.add(first);
        closeables.add(second);
        first.putAll(Map.of("a", "1", "b", "2"));
        size(first);
        await(() -> sizeIs(first, 2));
        size(second);
        await(() -> sizeIs(second, 2));
        assertThat(second.estimatedSize()).as("nothing held").isZero();

        first.invalidateAll();

        await(() -> sizeIs(second, 0));
    }

    @Test
    @Covers(operations = Operation.READ)
    void the_estimated_size_now_counts_at_once_and_is_shared() {
        DistributedCache<String, String> first = builder(backend, LONG, 1_000).build();
        DistributedCache<String, String> second = builder(backend, LONG, 1_000).build();
        closeables.add(first);
        closeables.add(second);
        first.putAll(Map.of("a", "1", "b", "2"));

        assertThat(first.distributedPolicy().store().estimatedSizeNow()).isEqualTo(2);
        assertThat(size(first)).as("known here at once, the first call too").hasValue(2);
        second.put("c", "3");
        // read from the shared row: a count of its own would find 3
        await(() -> size(second).isPresent());
        assertThat(size(second)).hasValue(2);
        assertThat(second.distributedPolicy().store().estimatedSizeNow()).as("counted again, now").isEqualTo(3);
    }

    @Test
    @Covers(operations = Operation.READ)
    void calls_at_the_same_time_share_one_count() throws Exception {
        AtomicInteger counts = new AtomicInteger();
        CountDownLatch gate = new CountDownLatch(1);
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean(), new AtomicBoolean(), gate);
        cache.putAll(Map.of("a", "1", "b", "2"));
        ExecutorService callers = Executors.newFixedThreadPool(3);
        try {
            List<Future<Long>> calls = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                calls.add(callers.submit(() -> cache.distributedPolicy().store().estimatedSizeNow()));
            }
            await(() -> counts.get() == 1);
            pause(100); // the other calls arrive and join
            gate.countDown();
            for (Future<Long> call : calls) {
                assertThat(call.get(20, TimeUnit.SECONDS)).isEqualTo(2);
            }
        } finally {
            callers.shutdownNow();
        }
        assertThat(counts).as("one count for all").hasValue(1);
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void the_estimated_size_now_throws_where_the_store_cannot_count() {
        DistributedCache<String, String> cache = counted(new AtomicInteger(), new AtomicBoolean(true));
        cache.put("a", "1");
        DistributedPolicy.Store<String, String> store = cache.distributedPolicy().store();

        assertThatThrownBy(store::estimatedSizeNow).isInstanceOf(StoreException.class);
        assertThat(store.estimatedSize()).as("a failed count answers none, as a failed refresh").isEmpty();
    }

    // a cache whose store fails its counts while failingCounts is set and its reads while failingReads is, counting
    // every count; its own table, no distribution
    private DistributedCache<String, String> counted(AtomicInteger counts, AtomicBoolean failingCounts,
                                                     AtomicBoolean failingReads) {
        return counted(counts, failingCounts, failingReads, new CountDownLatch(0));
    }

    // as above, each count waiting for the gate to open
    private DistributedCache<String, String> counted(AtomicInteger counts, AtomicBoolean failingCounts,
                                                     AtomicBoolean failingReads, CountDownLatch gate) {
        Adapter<String, String> adapter = settings -> new StorageOnlyStore(backend.open(settings)) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                if (failingReads.get()) {
                    throw new StoreException("unreachable", null, false, true);
                }
                return super.read(hashes, maxAge);
            }

            @Override
            public long countValues(Duration maxAge) {
                counts.incrementAndGet();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (failingCounts.get()) {
                    throw new StoreException("timed out", null, false, true);
                }
                return super.countValues(maxAge);
            }
        };
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE)
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000)
                        .withSizeCountInterval(SIZE_INTERVAL).withOperationTimeout(SIZE_TIMEOUT))
                .build();
        closeables.add(cache);
        return cache;
    }

    private DistributedCache<String, String> counted(AtomicInteger counts, AtomicBoolean failingCounts) {
        return counted(counts, failingCounts, new AtomicBoolean());
    }

    @Test
    @Covers(operations = Operation.READ)
    void nothing_is_counted_where_nobody_asks_for_the_size() {
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.put("a", "1");
        pause(SIZE_INTERVAL.toMillis() * 2);

        assertThat(counts).hasValue(0);
    }

    @Test
    @Covers(operations = Operation.READ)
    void nothing_is_counted_between_calls_and_a_call_after_the_interval_gets_the_count_its_previous_call_started() {
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.put("a", "1");
        size(cache);
        // the first count's result, not only its start: a write while a store still counts may be counted (found on
        // Redis Cluster and MongoDB, whose counts take longer than the in-memory store's)
        await(() -> sizeIs(cache, 1));
        cache.put("b", "2");

        pause(SIZE_INTERVAL.toMillis() * 2);
        assertThat(counts).as("no call, no count").hasValue(1);
        // a caller slower than the interval: the count as of its previous call, and a refresh for its next one
        assertThat(size(cache)).hasValue(1);
        await(() -> counts.get() == 2);
        await(() -> sizeIs(cache, 2));
    }

    @Test
    @Covers(operations = Operation.READ)
    void callers_faster_than_the_interval_cause_one_count_per_interval() {
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.put("a", "1");
        size(cache);
        await(() -> sizeIs(cache, 1));
        cache.put("b", "2");

        // calls every few milliseconds, within the interval
        long until = System.nanoTime() + SIZE_INTERVAL.toNanos() / 2;
        while (System.nanoTime() < until) {
            assertThat(size(cache)).as("the count within the interval").hasValue(1);
            pause(10);
        }
        assertThat(counts).as("the interval is the floor").hasValue(1);
        await(() -> sizeIs(cache, 2));
        assertThat(counts).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_refresh_that_fails_is_logged_and_answers_none_until_one_succeeds() {
        AtomicInteger counts = new AtomicInteger();
        AtomicBoolean failing = new AtomicBoolean();
        DistributedCache<String, String> cache = counted(counts, failing);
        cache.put("a", "1");
        size(cache);
        await(() -> sizeIs(cache, 1));
        failing.set(true);
        cache.put("b", "2");

        try (LogCapture log = new LogCapture()) {
            // the calls refresh once the count is older than the interval; the count fails
            await(() -> size(cache).isEmpty());
            assertThat(log.count("could not be refreshed")).isEqualTo(1);
            assertThat(log.text()).contains("withOperationTimeout");
        }
        assertThat(size(cache)).as("not the last count, passing as current").isEmpty();
        failing.set(false);
        await(() -> sizeIs(cache, 2));
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_first_count_that_fails_answers_empty_and_is_logged() {
        AtomicInteger counts = new AtomicInteger();
        AtomicBoolean failing = new AtomicBoolean(true);
        DistributedCache<String, String> cache = counted(counts, failing);
        cache.put("a", "1");

        try (LogCapture log = new LogCapture()) {
            assertThat(size(cache)).isEmpty();
            await(() -> log.count("could not be refreshed") == 1);
        }
        assertThat(size(cache)).as("no count to answer with").isEmpty();
        assertThat(counts).as("tried once an interval, not on every call").hasValue(1);
        failing.set(false);
        await(() -> sizeIs(cache, 1));
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void the_estimated_size_is_none_while_the_store_does_not_answer_and_comes_back_by_itself() {
        AtomicBoolean failingReads = new AtomicBoolean();
        DistributedCache<String, String> cache = counted(new AtomicInteger(), new AtomicBoolean(), failingReads);
        cache.put("a", "1");
        size(cache);
        await(() -> sizeIs(cache, 1));

        failingReads.set(true);
        pause(SIZE_INTERVAL.toMillis());
        assertThat(size(cache)).as("the last count, until a refresh failed").hasValue(1);
        await(() -> size(cache).isEmpty());
        failingReads.set(false);
        await(() -> sizeIs(cache, 1));
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.INVALIDATE_ALL})
    void an_invalidateAll_answers_zero_at_once_counts_nothing_itself_and_is_counted_at_the_next_refresh() {
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.putAll(Map.of("a", "1", "b", "2"));
        size(cache);
        await(() -> sizeIs(cache, 2));

        cache.invalidateAll();
        cache.put("c", "3");
        assertThat(size(cache)).as("0 at once, not the size before").hasValue(0);
        assertThat(counts).as("nothing counted by the invalidateAll").hasValue(1);
        await(() -> sizeIs(cache, 1));
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.REFILL})
    void a_backdated_invalidateAll_answers_the_last_count_not_zero_and_counts_again() {
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.putAll(Map.of("a", "1", "b", "2"));
        size(cache);
        await(() -> sizeIs(cache, 2));
        pause(50); // the count written before the mark, beyond the store clock's allowance
        DistributedPolicy.Mark mark = cache.distributedPolicy().store().mark();
        cache.put("c", "3");

        cache.distributedPolicy().store().invalidateAllBeforeMark(mark);

        assertThat(size(cache)).as("the last count while the values written since stay, not 0").hasValue(2);
        await(() -> sizeIs(cache, 1));
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void the_estimated_size_is_unknown_until_counted_where_the_shared_count_cannot_be_read() {
        Assumptions.assumeTrue(backend.inMemory() != null, "the raw row needs the in-memory store");
        DistributedCache<String, String> cache = plain();
        cache.putAll(Map.of("a", "1", "b", "2"));
        store().write(List.of(Write.value(InternalCore.SIZE_HASH, new byte[0],
                "not a number".getBytes(StandardCharsets.UTF_8), new InternalVersion().fresh())));

        assertThat(size(cache)).isEmpty();
        await(() -> sizeIs(cache, 2));
    }

    @Test
    @Covers(operations = Operation.READ)
    void a_shared_count_younger_than_the_interval_by_its_own_age_is_taken() {
        Assumptions.assumeTrue(backend.inMemory() != null, "the raw row needs the in-memory store");
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.putAll(Map.of("a", "1", "b", "2"));
        // as another instance writes its count, a second old
        store().write(List.of(Write.value(InternalCore.SIZE_HASH, new byte[0],
                "[5,1000]".getBytes(StandardCharsets.UTF_8), new InternalVersion().fresh())));

        size(cache);
        await(() -> sizeIs(cache, 5));
        assertThat(counts).as("taken, not counted").hasValue(0);
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.CLOCK, faults = Fault.STORE_CLOCK_BEHIND)
    void a_shared_count_written_back_fresh_but_old_by_its_own_age_is_a_claim_not_a_count() {
        Assumptions.assumeTrue(backend.inMemory() != null, "the raw row needs the in-memory store");
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.putAll(Map.of("a", "1", "b", "2"));
        // as an instance writes it back before its count, which then fails: the row fresh, the count 10 s old, more
        // than the interval
        store().write(List.of(Write.value(InternalCore.SIZE_HASH, new byte[0],
                "[5,10000]".getBytes(StandardCharsets.UTF_8), new InternalVersion().fresh())));

        assertThat(size(cache)).isEmpty();
        pause(SIZE_TIMEOUT.toMillis() / 2);
        assertThat(size(cache)).as("left to the instance that claimed it").isEmpty();
        assertThat(counts).hasValue(0);
        // counted here once the row turned stale, the old count never answered
        await(() -> sizeIs(cache, 2));
        assertThat(counts).hasValue(1);
    }

    @Test
    @Covers(operations = Operation.READ)
    void a_count_under_way_elsewhere_with_none_known_answers_empty_until_it_is_in() {
        Assumptions.assumeTrue(backend.inMemory() != null, "the raw row needs the in-memory store");
        AtomicInteger counts = new AtomicInteger();
        DistributedCache<String, String> cache = counted(counts, new AtomicBoolean());
        cache.putAll(Map.of("a", "1", "b", "2"));
        // as another instance writes it before its count; that one never finishes here
        store().write(List.of(Write.value(InternalCore.SIZE_HASH, new byte[0],
                "[-1,0]".getBytes(StandardCharsets.UTF_8), new InternalVersion().fresh())));

        assertThat(size(cache)).isEmpty();
        pause(SIZE_TIMEOUT.toMillis() / 2);
        assertThat(size(cache)).as("left to the other instance").isEmpty();
        assertThat(counts).hasValue(0);
        // counted here once the row turned stale
        await(() -> sizeIs(cache, 2));
    }

    @Test
    @Covers(operations = Operation.READ)
    void entries_and_the_estimated_size_of_a_closed_cache_throw() {
        DistributedCache<String, String> cache = plain();
        cache.put("k", "v");
        DistributedPolicy.Store<String, String> store = cache.distributedPolicy().store();
        Stream<Map.Entry<String, StoredValue<String>>> entries = store.entries();
        cache.close();

        assertThatThrownBy(entries::count).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(store::entries).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(store::estimatedSize).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(store::estimatedSizeNow).isInstanceOf(IllegalStateException.class);
    }

    // close()'s contract: every operation throws afterwards but the reads metrics use, also through the views and their
    // iterators (an iterator taken before the close as well); policy() and distributedPolicy() still hand out their
    // views, for the metrics among their reads. The mutation sweep (2026-12-21) found most of these checks unguarded,
    // and the iterators answering after a close
    @Test
    @Covers(operations = Operation.READ)
    @SuppressWarnings({"ResultOfMethodCallIgnored", "RedundantCollectionOperation"}) // each method itself is the point
    void every_operation_of_a_closed_cache_throws_but_the_reads_of_metrics() {
        DistributedLoadingCache<String, String> cache = loading(key -> "loaded");
        cache.put("k", "v");
        Map<String, String> map = cache.asMap();
        Iterator<String> keysBefore = map.keySet().iterator();
        Policy<String, String> policy = cache.policy();
        DistributedPolicy.Store<String, String> store = cache.distributedPolicy().store();
        DistributedPolicy.Mark mark = store.mark();
        cache.close();

        Map<String, ThrowingCallable> operations = new LinkedHashMap<>();
        operations.put("getIfPresent", () -> cache.getIfPresent("k"));
        operations.put("get", () -> cache.get("k"));
        operations.put("get with a function", () -> cache.get("k", key -> "v"));
        operations.put("getAll", () -> cache.getAll(List.of("k")));
        operations.put("getAllPresent", () -> cache.getAllPresent(List.of("k")));
        operations.put("put", () -> cache.put("k", "w"));
        operations.put("putAll", () -> cache.putAll(Map.of("k", "w")));
        operations.put("invalidate", () -> cache.invalidate("k"));
        operations.put("invalidateAll of keys", () -> cache.invalidateAll(List.of("k")));
        operations.put("invalidateAll", cache::invalidateAll);
        operations.put("refresh", () -> cache.refresh("k"));
        operations.put("refreshAll", () -> cache.refreshAll(List.of("k")));
        operations.put("cleanUp", cache::cleanUp);
        operations.put("asMap", cache::asMap);
        operations.put("asMap isEmpty", map::isEmpty);
        operations.put("asMap size", map::size);
        operations.put("asMap containsKey", () -> map.containsKey("k"));
        operations.put("asMap containsValue", () -> map.containsValue("v"));
        operations.put("asMap get", () -> map.get("k"));
        operations.put("asMap put", () -> map.put("k", "w"));
        operations.put("asMap putIfAbsent", () -> map.putIfAbsent("k", "w"));
        operations.put("asMap putAll", () -> map.putAll(Map.of("k", "w")));
        operations.put("asMap remove", () -> map.remove("k"));
        operations.put("asMap remove of a value", () -> map.remove("k", "v"));
        operations.put("asMap replace", () -> map.replace("k", "w"));
        operations.put("asMap compute", () -> map.compute("k", (key, value) -> "w"));
        operations.put("asMap merge", () -> map.merge("k", "w", (old, value) -> value));
        operations.put("asMap clear", map::clear);
        operations.put("keySet iterator", () -> map.keySet().iterator());
        operations.put("keySet iterator taken before", keysBefore::hasNext);
        operations.put("keySet contains", () -> map.keySet().contains("k"));
        operations.put("keySet remove", () -> map.keySet().remove("k"));
        operations.put("values iterator", () -> map.values().iterator());
        operations.put("values contains", () -> map.values().contains("v"));
        operations.put("entrySet iterator", () -> map.entrySet().iterator());
        operations.put("entrySet contains", () -> map.entrySet().contains(Map.entry("k", "v")));
        operations.put("policy getIfPresentQuietly", () -> policy.getIfPresentQuietly("k"));
        operations.put("policy eviction", policy::eviction);
        operations.put("policy expireAfterWrite", policy::expireAfterWrite);
        operations.put("store getAll", () -> store.getAll(List.of("k")));
        operations.put("store entries", store::entries);
        operations.put("store estimatedSize", store::estimatedSize);
        operations.put("store estimatedSizeNow", store::estimatedSizeNow);
        operations.put("store mark", store::mark);
        operations.put("store invalidateAllBeforeMark", () -> store.invalidateAllBeforeMark(mark));
        operations.put("store invalidateAllOlderThan", () -> store.invalidateAllOlderThan(Duration.ofSeconds(1)));
        List<String> notThrowing = new ArrayList<>();
        operations.forEach((name, operation) -> {
            if (!(catchThrowable(operation) instanceof IllegalStateException)) {
                notThrowing.add(name);
            }
        });

        assertThat(notThrowing).as("operations not refused after close").isEmpty();
        // the reads that metrics use
        assertThat(cache.stats()).isNotNull();
        assertThat(cache.estimatedSize()).isZero();
        assertThat(policy.isRecordingStats()).isFalse();
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.CLOSED);
        assertThat(cache.distributedStats()).isNotNull();
    }

    // the maximum age for the store only: a value expires in the store after the maximum age (short here), which
    // answers the misses within it; after it, misses call the source, and the copies stay, also for the atomic methods

    // the maximum age of these tests, the heartbeat at a sixth of it, as short as the store's feed allows: shorter, a
    // beat missed on a loaded machine makes a gap, which drops the copies whose rows expired (as documented), and the
    // copies these tests check are gone
    private Duration storeAge() {
        return backend.shortestHeartbeat().multipliedBy(6);
    }

    // a removal listener run on the calling thread (a direct executor) that writes to the cache, which Caffeine
    // allows: it runs once the operation is done, and the write completes. Run inside the operation, it waited for
    // itself: inside invalidateAll's exclusive hold of the clear lock (a write waits for the shared side), or inside
    // the reservation's compute of the key (the same key's bin: a recursive update) (the fresh audit, 2026-12-23)
    @ParameterizedTest
    @ValueSource(strings = {"invalidateAll", "invalidate", "put"})
    @Covers(operations = {Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.WRITE})
    void a_removal_listener_on_the_calling_thread_may_write_to_the_cache(String operation) throws Exception {
        AtomicReference<@Nullable DistributedCache<String, String>> self = new AtomicReference<>();
        Queue<String> written = new ConcurrentLinkedQueue<>();
        DistributedCache<String, String> cache = builder(LONG)
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run).removalListener((key, value, cause) -> {
                    DistributedCache<String, String> target = self.get();
                    if (target != null && key != null && !key.startsWith("after ")) {
                        if (operation.equals("invalidateAll")) {
                            // inside the call, before it waited out the store clock's allowance: written at the time of
                            // the control row, on a clock counting in milliseconds (Dragonfly's), it would be hidden
                            pause(20);
                        }
                        // an atomic operation, which takes the clear lock's shared side; a plain put does not
                        target.asMap().putIfAbsent("after " + key, cause.name());
                        written.add(key);
                    }
                })).build();
        closeables.add(cache);
        cache.put("k", "v");
        self.set(cache);

        CompletableFuture<Void> done = CompletableFuture.runAsync(() -> {
            switch (operation) {
                case "invalidateAll" -> cache.invalidateAll();
                case "invalidate" -> cache.invalidate("k");
                default -> cache.put("k", "w");
            }
        });

        done.get(10, TimeUnit.SECONDS);
        // the copy's removal may also come from the operation's own message, on the feed's thread, just after the
        // operation returned (seen on PostgreSQL 19, whose notifications arrive within the call)
        await(() -> !written.isEmpty());
        assertThat(written).containsExactly("k");
        assertThat(cache.getIfPresent("after k")).isNotNull();
    }

    // every removal from the local caches of these tests, for a failure to say who removed a copy and why
    private final Queue<String> removals = new ConcurrentLinkedQueue<>();

    private DistributedCaffeine<String, String> storeOnly(Duration maximumAge, long maximumSize) {
        return DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(caffeine -> caffeine.recordStats()
                        .removalListener((key, value, cause) -> removals.add(cause + " " + key + "=" + value)))
                .withStore(store -> store.expireStoreOnlyAfterWrite(maximumAge)
                        .withMaximumSize(maximumSize).withPollInterval(Duration.ofMillis(10))
                        .withHeartbeatInterval(backend.shortestHeartbeat())
                        .withMaintenanceInterval(Duration.ofMillis(50)));
    }

    private DistributedCache<String, String> storeOnlyCache() {
        DistributedCache<String, String> cache = storeOnly(storeAge(), 1_000).build();
        closeables.add(cache);
        return cache;
    }

    private void awaitGone(DistributedCache<String, String> cache) {
        await(() -> cache.distributedPolicy().store().get("k") == null);
        // too old reads as gone before the maintenance has marked or removed the row, which moves its version: an
        // atomic method reading in between would be refused and decide twice (found 2026-12-10). So the row itself is
        // looked at: a pause of 300 ms, though the maintenance is due every 50 ms, fell short on a slow runner (the
        // nightly, 2026-12-30, MySQL 5.7)
        try (Store rows = backend.open()) { // closed before settling, which waits for every open store's polls
            await(() -> {
                Row row = rows.read(List.of(hash("k")), LONG).get(hash("k"));
                return row == null || row.state() != State.VALUE;
            });
        }
        settle(); // the expiry's messages delivered
    }

    // every write's message delivered and applied: the store's barrier (a feed delivers in order behind it), then every
    // cache tracked quiescent. Not a fixed pause: a sharded MongoDB cluster releases a change only once every shard has
    // reported a later time, an idle one by its no-op every second, so 300 ms fell short there (found 2026-12-10). The
    // barrier once, then the caches: asked for together, the messages of the maintenance (every 50 ms) coming with the
    // barrier's kept a cache busy, and each further barrier took a second or more there, past the tests' limit
    // (the nightly, 2026-12-30)
    private void settle() {
        await(backend::isIdle);
        await(() -> closeables.stream().allMatch(closeable ->
                !(closeable instanceof InternalDistributedCache<?, ?> cache) || cache.core.isQuiescent()));
    }

    @Test
    @Timeout(90) // waits out the maximum age (storeAge), 18 s on a sharded MongoDB cluster
    @Covers(operations = {Operation.READ, Operation.MAINTENANCE})
    void the_maximum_age_for_the_store_only_shares_a_value_within_it_and_keeps_the_copies_after_it() {
        DistributedCache<String, String> writer = storeOnlyCache();
        DistributedCache<String, String> reader = storeOnlyCache();
        writer.put("k", "v");
        // read once the put's message is here: a message arriving while the load is about to reserve its key drops
        // the loaded copy on purpose (it is loaded again on the next read), which this test does not look at
        await(() -> reader.distributedStats().writtenMessageCount() >= 1);
        settle(); // and applied: it is counted just before
        assertThat(reader.get("k", key -> "loaded")).as("taken from the store").isEqualTo("v");

        awaitGone(writer);

        assertThat(writer.policy().getIfPresentQuietly("k"))
                .as("not bounded by the store (%s, removals %s)", writer.distributedStats(), removals)
                .isEqualTo("v");
        assertThat(reader.policy().getIfPresentQuietly("k"))
                .as("not bounded by the store (%s, removals %s)", reader.distributedStats(), removals)
                .isEqualTo("v");
        assertThat(reader.getIfPresent("k")).isEqualTo("v");
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> late = storeOnly(storeAge(), 1_000)
                .build(key -> "loaded-" + loads.incrementAndGet());
        closeables.add(late);
        assertThat(late.get("k")).as("a miss after the maximum age calls the source").isEqualTo("loaded-1");
        await(() -> writer.policy().getIfPresentQuietly("k") == null);
        await(() -> reader.policy().getIfPresentQuietly("k") == null);
        assertThat(reader.get("k", key -> "again")).isEqualTo("loaded-1");
        assertThat(loads).hasValue(1);
    }

    @Test
    @Timeout(90) // waits out the maximum age (storeAge), 18 s on a sharded MongoDB cluster
    @Covers(operations = Operation.ATOMIC)
    void the_maximum_age_for_the_store_only_lets_the_atomic_methods_decide_on_a_held_copy_after_it() {
        DistributedCache<String, String> first = storeOnlyCache();
        DistributedCache<String, String> second = storeOnlyCache();
        first.put("k", "1");
        assertThat(second.get("k", key -> "loaded")).isEqualTo("1");
        first.put("gone", "1");
        awaitGone(first);

        AtomicInteger runs = new AtomicInteger();
        assertThat(first.asMap().merge("k", "2", (held, given) -> {
            runs.incrementAndGet();
            return held + given;
        })).as("decided on the held copy (%s)", first.distributedStats()).isEqualTo("12");
        assertThat(runs).as("decided once, on a read (%s, %s)", first.distributedStats(), removals).hasValue(1);
        await(() -> second.policy().getIfPresentQuietly("k") == null);
        assertThat(second.asMap().merge("k", "3", String::concat)).as("within the maximum age again")
                .isEqualTo("123");
        assertThat(first.asMap().computeIfPresent("gone", (key, value) -> value + "x")).isEqualTo("1x");
        assertThat(first.asMap().remove("gone", "1x")).isTrue();
        assertThat(first.asMap().putIfAbsent("gone", "2")).as("the removal left a tombstone").isNull();
        await(() -> "123".equals(first.getIfPresent("k")));
    }

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_STATE, faults = Fault.ROW_LOST)
    void the_maximum_age_for_the_store_only_lets_the_atomic_methods_decide_on_a_held_copy_pruned_to_size() {
        DistributedCache<String, String> cache = storeOnly(LONG, 1).build();
        closeables.add(cache);
        cache.put("k", "1");
        // a later millisecond: a store counting in milliseconds (Dragonfly) would make both equally old, and which one
        // the pruning takes would depend on their hashes
        pause(2);
        cache.put("newer", "1");

        awaitGone(cache); // pruned after the grace

        assertThat(cache.asMap().merge("k", "2", String::concat))
                .as("decided on the held copy (%s)", cache.distributedStats()).isEqualTo("12");
    }

    @Test
    @Covers(operations = Operation.READ)
    void the_maximum_age_for_the_store_only_can_be_set_to_six_heartbeat_intervals_at_least() {
        DistributedPolicy.FixedExpiry age = storeOnlyCache().distributedPolicy().store().expireStoreOnlyAfterWrite()
                .orElseThrow();

        Duration tooShort = storeAge().minusMillis(1);
        assertThatThrownBy(() -> age.setExpiresAfter(tooShort))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("six heartbeat intervals");
        assertThat(age.getExpiresAfter()).isEqualTo(storeAge());
        age.setExpiresAfter(storeAge().multipliedBy(2));
        assertThat(age.getExpiresAfter()).isEqualTo(storeAge().multipliedBy(2));
        age.setExpiresAfter(storeAge());
        assertThat(age.getExpiresAfter()).as("the minimum itself").isEqualTo(storeAge());
    }

    // the maximum age set on one instance only, as while a change reaches the instances one after another: its reads
    // and its maintenance follow it at once, and the values its maintenance expires are gone for every instance
    @Test
    @Covers(operations = {Operation.MAINTENANCE, Operation.READ})
    void a_shorter_maximum_age_set_on_one_instance_expires_the_values_for_every_instance() {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> other = loading(key -> "v" + loads.incrementAndGet());
        DistributedLoadingCache<String, String> shortened = builder(LONG)
                .withStore(store -> store.withMaintenanceInterval(Duration.ofMillis(50)))
                .build(key -> "v" + loads.incrementAndGet());
        closeables.add(shortened);
        assertThat(other.get("k")).isEqualTo("v1");
        assertThat(shortened.get("k")).as("from the store").isEqualTo("v1");

        shortened.distributedPolicy().store().expireEverywhereAfterWrite().orElseThrow()
                .setExpiresAfter(Duration.ofMillis(200));

        await(() -> other.policy().getIfPresentQuietly("k") == null);
        await(() -> shortened.policy().getIfPresentQuietly("k") == null);
        assertThat(shortened.distributedPolicy().store().get("k")).isNull();
        assertThat(other.distributedPolicy().store().get("k")).as("expired in the store").isNull();
        assertThat(other.get("k")).isEqualTo("v2");
        assertThat(loads).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void a_load_writes_the_store_and_another_instance_reads_it_instead_of_the_source() {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> first = builder(LONG).withCaffeine(CaffeineConfigurer::recordStats)
                .build(key -> "v-" + key + "-" + loads.incrementAndGet());
        closeables.add(first);
        DistributedLoadingCache<String, String> second = loading(key -> "v-" + key + "-" + loads.incrementAndGet());

        assertThat(first.get("k")).isEqualTo("v-k-1");
        assertThat(first.get("k")).isEqualTo("v-k-1");
        assertThat(second.get("k")).isEqualTo("v-k-1");

        assertThat(loads).hasValue(1);
        assertThat(first.stats().missCount()).isEqualTo(1);
        assertThat(first.stats().hitCount()).isEqualTo(1);
        assertThat(first.stats().loadSuccessCount()).isEqualTo(1);
    }

    @Test
    @Covers(operations = Operation.READ)
    void getIfPresent_reads_through_the_store_but_never_loads() {
        DistributedCache<String, String> first = plain();
        DistributedCache<String, String> second = plain();
        first.put("k", "v");

        assertThat(second.getIfPresent("k")).isEqualTo("v");
        assertThat(second.getIfPresent("missing")).isNull();
        assertThat(second.estimatedSize()).isEqualTo(1);
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void get_with_a_mapping_function_loads_once_and_writes_through() {
        DistributedCache<String, String> first = plain();
        DistributedCache<String, String> second = plain();
        AtomicInteger calls = new AtomicInteger();

        assertThat(first.get("k", key -> "mapped-" + calls.incrementAndGet())).isEqualTo("mapped-1");
        assertThat(second.get("k", key -> "mapped-" + calls.incrementAndGet())).isEqualTo("mapped-1");
        assertThat(calls).hasValue(1);
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void the_loader_runs_in_the_callers_thread() {
        Thread caller = Thread.currentThread();
        Thread[] loading = new Thread[1];
        DistributedLoadingCache<String, String> cache = loading(key -> {
            loading[0] = Thread.currentThread();
            return "v";
        });

        assertThat(cache.get("k")).isEqualTo("v");

        assertThat(loading[0]).isSameAs(caller);
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void a_null_load_is_neither_cached_nor_written() {
        DistributedLoadingCache<String, String> cache = loading(key -> null);

        assertThat(cache.get("k")).isNull();

        assertThat(cache.estimatedSize()).isZero();
        assertThat(store().read(List.of(hash("k")), LONG)).isEmpty();
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void a_failing_load_propagates_and_caches_nothing() {
        DistributedLoadingCache<String, String> cache = loading(key -> {
            throw new IllegalStateException("source down");
        });

        assertThatThrownBy(() -> cache.get("k")).isInstanceOf(IllegalStateException.class).hasMessage("source down");
        assertThat(cache.estimatedSize()).isZero();
    }

    // the maximum age per entry (StoreConfigurer#expireEverywhereAfter): without distribution, so that only the
    // store's reads and the copies' caps end a value, no message
    private DistributedCache<String, String> perEntry(BiFunction<String, String, Duration> maximumAge) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfter(DistributedExpiry.writing(maximumAge)).withMaximumSize(1_000))
                .build();
        closeables.add(cache);
        return cache;
    }

    // a test reading a value within it says so (assumeWithin): one write of a store stalling for a second is enough to
    // end the value before the read (MySQL 26, nightly 2026-12-28)
    private static final Duration SHORT = Duration.ofSeconds(2);

    // durations by key: "short..." the short one, any other an hour
    private static Duration byKey(String key) {
        return key.startsWith("short") ? SHORT : LONG;
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.MAINTENANCE}, seams = Seam.STORE_CALL,
            faults = Fault.SLOWER_THAN_WINDOW)
    void a_value_with_its_own_maximum_age_expires_at_it_on_every_instance_also_a_copy_read_late() {
        DistributedCache<String, String> writer = perEntry((key, value) -> byKey(key));
        DistributedCache<String, String> reader = perEntry((key, value) -> byKey(key));
        long written = System.nanoTime();
        writer.put("short", "s");
        writer.put("long", "l");
        pause(1_000);
        String read = reader.get("short", key -> "loaded");
        assumeWithin(written, SHORT, "the short value");
        assertThat(read).as("from the store").isEqualTo("s");
        assertThat(reader.get("long", key -> "loaded")).isEqualTo("l");

        // the row's time: two seconds after the write, not after the read (which would be three)
        pause(Math.max(0, Duration.ofMillis(2_500).toMillis() - (System.nanoTime() - written) / 1_000_000));
        assertThat(writer.policy().getIfPresentQuietly("short")).as("the writer's copy, capped").isNull();
        assertThat(reader.policy().getIfPresentQuietly("short")).as("the copy read late, capped at the row's time")
                .isNull();
        assertThat(reader.distributedPolicy().store().get("short")).as("not returned by the store").isNull();
        assertThat(writer.policy().getIfPresentQuietly("long")).isEqualTo("l");
        assertThat(reader.policy().getIfPresentQuietly("long")).isEqualTo("l");
        assertThat(reader.get("short", key -> "loaded")).as("a miss calls the source").isEqualTo("loaded");
    }

    @Test
    @Covers(operations = Operation.WRITE)
    void a_rewrite_renews_the_maximum_age_and_a_creation_time_in_the_value_keeps_it() {
        DistributedCache<String, String> renewed = perEntry((key, value) -> SHORT);
        renewed.put("w", "1");
        // a lifetime from the first write (README, "Store"): the creation time in the value, carried over by compute
        long started = System.nanoTime();
        long start = System.currentTimeMillis();
        DistributedCache<String, String> created = perEntry((key, value) -> Duration.ofMillis(
                Long.parseLong(value.substring(0, value.indexOf('|'))) + SHORT.toMillis()
                        - System.currentTimeMillis()));
        created.asMap().compute("c", (key, old) -> (old == null ? start : Long.parseLong(old.substring(0,
                old.indexOf('|')))) + "|1");
        String held = created.policy().getIfPresentQuietly("c");
        assumeWithin(started, SHORT, "the value created");
        assertThat(held).as("held after the write").isEqualTo(start + "|1");
        pause(1_200);
        long rewritten = System.nanoTime();
        renewed.put("w", "2");
        created.asMap().compute("c", (key, old) -> (old == null ? System.currentTimeMillis() : Long.parseLong(
                old.substring(0, old.indexOf('|')))) + "|2");
        held = created.policy().getIfPresentQuietly("c");
        assumeWithin(started, SHORT, "the value created");
        assertThat(held).as("its creation time carried over").isEqualTo(start + "|2");
        pause(1_200);

        StoredValue<String> stored = renewed.distributedPolicy().store().get("w");
        held = renewed.policy().getIfPresentQuietly("w");
        assumeWithin(rewritten, SHORT, "the value rewritten");
        assertThat(stored).as("renewed by the rewrite").isNotNull();
        assertThat(held).isEqualTo("2");
        assertThat(created.distributedPolicy().store().get("c")).as("at its creation time").isNull();
        assertThat(created.policy().getIfPresentQuietly("c")).as("the copy too").isNull();
    }

    // the store's expiry per entry deciding creation and update (DistributedExpiry), with distribution
    private DistributedCache<String, String> deciding(DistributedExpiry<String, String> expiry) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)).expireEverywhereAfter(expiry)
                        .withMaximumSize(1_000))
                .build();
        closeables.add(cache);
        return cache;
    }

    // what the expiry was asked: "create k" or "update k <currentDuration in ms>"
    private static DistributedExpiry<String, String> recording(List<String> calls, Duration duration) {
        return new DistributedExpiry<>() {
            @Override
            public Duration expireAfterCreate(String key, String value) {
                calls.add("create " + key);
                return duration;
            }

            @Override
            public Duration expireAfterUpdate(String key, String value, Duration currentDuration) {
                calls.add("update " + key + " " + currentDuration.toMillis());
                return currentDuration;
            }

            @Override
            public Duration expireAfterRead(String key, String value, Duration currentDuration) {
                return currentDuration;
            }
        };
    }

    @Test
    @Covers(operations = {Operation.WRITE, Operation.ATOMIC})
    void a_lifetime_from_creation_is_kept_by_updates_through_a_copy_and_through_a_read() {
        DistributedCache<String, String> holder = deciding(DistributedExpiry.creating((key, value) -> SHORT));
        DistributedCache<String, String> other = deciding(DistributedExpiry.creating((key, value) -> SHORT));
        long started = System.nanoTime();
        holder.put("k", "1");
        pause(1_000);
        holder.put("k", "2");
        other.put("k", "3");
        String held = other.policy().getIfPresentQuietly("k");
        assumeWithin(started, SHORT, "the value created");
        assertThat(held).isEqualTo("3");
        pause(1_500);

        assertThat(other.distributedPolicy().store().get("k")).as("ended two seconds after its creation").isNull();
        assertThat(holder.policy().getIfPresentQuietly("k")).as("every copy with it").isNull();
        assertThat(other.policy().getIfPresentQuietly("k")).isNull();
        other.put("k", "4");
        assertThat(other.distributedPolicy().store().get("k")).as("created anew").isNotNull();
    }

    @Test
    @Covers(operations = Operation.WRITE)
    void an_update_is_told_what_is_left_of_the_value_from_a_trusted_copy_or_from_a_read() {
        List<String> calls = new CopyOnWriteArrayList<>();
        DistributedCache<String, String> holder = deciding(recording(calls, LONG));
        DistributedCache<String, String> other = deciding(recording(calls, LONG));
        holder.put("k", "1");
        settle(); // its message delivered to the other
        pause(300); // and aged, so that what is left shows to be less than the whole
        holder.put("k", "2");
        other.put("k", "3");
        other.put("new", "n");

        assertThat(calls).hasSize(4);
        assertThat(calls.get(0)).isEqualTo("create k");
        assertThat(calls.get(3)).isEqualTo("create new");
        for (String update : calls.subList(1, 3)) {
            assertThat(update).startsWith("update k ");
            long left = Long.parseLong(update.substring("update k ".length()));
            assertThat(left).as(update).isBetween(LONG.toMillis() - 5_000, LONG.toMillis() - 250);
        }
    }

    @Test
    @Covers(operations = Operation.WRITE)
    void a_put_reads_first_only_without_a_trusted_copy_and_never_with_an_expiry_by_writing() {
        DistributedCache<String, String> deciding = deciding(DistributedExpiry.creating((key, value) -> LONG));
        // the keys read first, as counted for the expiry: a store may read on its own besides (a cluster's topology)
        deciding.put("k", "1");
        long reads = deciding.distributedStats().expiryReadCount();
        deciding.put("k", "2");
        assertThat(deciding.distributedStats().expiryReadCount()).as("decided on the copy").isEqualTo(reads);
        deciding.put("absent", "a");
        assertThat(deciding.distributedStats().expiryReadCount()).as("read first").isEqualTo(reads + 1);
        deciding.putAll(Map.of("x", "1", "y", "2", "k", "3"));
        assertThat(deciding.distributedStats().expiryReadCount()).as("the keys not held").isEqualTo(reads + 3);

        assertThat(deciding.distributedStats().expiryReadCount()).as("the keys read first, the first put too")
                .isEqualTo(4);
        assertThat(deciding.distributedStats().putCount()).as("decided puts are conditional writes").isZero();
        assertThat(deciding.distributedStats().conditionalWriteCount()).isEqualTo(6);

        DistributedCache<String, String> writing = deciding(DistributedExpiry.writing((key, value) -> LONG));
        writing.put("absent", "a");
        writing.putAll(Map.of("x", "1", "y", "2"));
        assertThat(writing.distributedStats().expiryReadCount()).as("nothing read first").isZero();

        // an update the same as a creation: nothing to decide
        DistributedCache<String, String> accessing = deciding(DistributedExpiry.accessing((key, value) -> LONG));
        accessing.put("absent", "a");
        accessing.putAll(Map.of("x", "1", "y", "2"));
        assertThat(accessing.distributedStats().expiryReadCount()).as("nothing read first, accessing").isZero();
        assertThat(accessing.distributedStats().conditionalWriteCount()).isZero();
    }

    // cache-aside (a miss, the value computed, then put): the put decides "creation" on the miss, without reading
    // again, conditional on the version the miss found; a write elsewhere in between has it refused, read and decided
    // again, an update then
    @Test
    @Covers(operations = Operation.WRITE)
    void a_put_after_a_miss_decides_on_the_miss_and_a_write_elsewhere_in_between_is_caught() {
        List<String> calls = new CopyOnWriteArrayList<>();
        DistributedCache<String, String> cache = deciding(recording(calls, LONG));
        DistributedCache<String, String> other = deciding(DistributedExpiry.creating((key, value) -> LONG));

        assertThat(cache.getIfPresent("k")).isNull();
        long reads = cache.distributedStats().expiryReadCount();
        cache.put("k", "computed");
        assertThat(cache.distributedStats().expiryReadCount()).as("nothing read again").isEqualTo(reads);
        assertThat(cache.distributedStats().conditionalWriteCount()).isEqualTo(1);
        assertThat(cache.distributedStats().conflictCount()).isZero();
        assertThat(other.distributedPolicy().store().get("k")).isNotNull();
        assertThat(calls).containsExactly("create k");

        assertThat(cache.getIfPresent("j")).isNull();
        other.put("j", "elsewhere");
        cache.put("j", "computed");
        assertThat(cache.distributedStats().conflictCount()).as("refused once").isEqualTo(1);
        assertThat(cache.distributedStats().expiryReadCount()).as("then read").isEqualTo(reads + 1);
        assertThat(calls).hasSize(3);
        assertThat(calls.get(1)).isEqualTo("create j");
        assertThat(calls.get(2)).startsWith("update j ");
        assertThat(cache.get("j", key -> "loaded")).isEqualTo("computed");
    }

    // an expiry of the user's may renew a row on reads elsewhere, silently: the time a copy held here counts down falls
    // short of the row's, so an update decides on the row read, also where a trusted copy is held
    @Test
    @Covers(operations = Operation.WRITE)
    void under_an_expiry_of_the_users_a_put_reads_the_rows_time_first_also_with_a_copy_held() {
        List<String> calls = new CopyOnWriteArrayList<>();
        DistributedCache<String, String> cache = deciding(recording(calls, LONG));
        cache.put("k", "1");
        long reads = cache.distributedStats().expiryReadCount();
        assertThat(cache.policy().getIfPresentQuietly("k")).isEqualTo("1");
        cache.put("k", "2");

        assertThat(cache.distributedStats().expiryReadCount()).as("read first, a copy held").isEqualTo(reads + 1);
        assertThat(calls).hasSize(2).first().isEqualTo("create k");
        assertThat(calls.get(1)).startsWith("update k ");
    }

    @Test
    @Covers(operations = Operation.WRITE)
    void a_put_meeting_a_write_elsewhere_is_decided_again_asking_the_expiry_again() {
        List<String> calls = new CopyOnWriteArrayList<>();
        DistributedCache<String, String> other = deciding(DistributedExpiry.creating((key, value) -> LONG));
        AtomicBoolean raced = new AtomicBoolean();
        DistributedCache<String, String> cache = deciding(new DistributedExpiry<>() {
            @Override
            public Duration expireAfterCreate(String key, String value) {
                calls.add("create");
                if (raced.compareAndSet(false, true)) {
                    other.put(key, "elsewhere"); // lands between the decision and the write
                }
                return SHORT;
            }

            @Override
            public Duration expireAfterUpdate(String key, String value, Duration currentDuration) {
                calls.add("update");
                return currentDuration;
            }

            @Override
            public Duration expireAfterRead(String key, String value, Duration currentDuration) {
                return currentDuration;
            }
        });

        cache.put("k", "mine");

        assertThat(calls).containsExactly("create", "update");
        assertThat(valueIn(cache.distributedPolicy().store().get("k"))).isEqualTo("mine");
        assertThat(cache.distributedStats().conflictCount()).isEqualTo(1);
    }

    // without distribution every copy held counts as trusted, also one a write elsewhere left behind: the put decides
    // on it, is refused, and decides again on a read, not on the copy again (found by
    // InternalLinearizabilityDistributedExpiryTest: refused a hundred times, each time on the same copy)
    @Test
    @Covers(operations = Operation.WRITE)
    void a_put_refused_on_a_stale_copy_decides_again_on_a_read() {
        DistributedExpiry<String, String> expiry = DistributedExpiry.creating((key, value) -> LONG);
        DistributedCache<String, String> stale = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withDistributionMode(DistributionMode.NONE)
                .withStore(store -> store.expireEverywhereAfter(expiry))
                .build();
        closeables.add(stale);
        DistributedCache<String, String> other = deciding(expiry);
        stale.put("k", "1");
        other.put("k", "2");
        assertThat(stale.policy().getIfPresentQuietly("k")).as("the copy left behind").isEqualTo("1");

        stale.put("k", "3");

        assertThat(valueIn(stale.distributedPolicy().store().get("k"))).isEqualTo("3");
        assertThat(stale.distributedStats().conflictCount()).as("refused once, on the copy").isEqualTo(1);
    }

    // a refresh writes an update of the copy it started from: the expiry asked with what is left of the copy's time,
    // so that a lifetime from creation is not extended by refreshes either
    @Test
    @Covers(operations = Operation.REFRESH)
    void a_refresh_updates_with_what_is_left_of_its_copy() {
        List<String> calls = new CopyOnWriteArrayList<>();
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(caffeine -> caffeine.refreshAfterWrite(Duration.ofMillis(500)))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfter(recording(calls, LONG)))
                .build(key -> "v" + loads.incrementAndGet());
        closeables.add(cache);
        assertThat(cache.get("k")).isEqualTo("v1");
        pause(800);

        // the old value while the refresh runs, or the new one where it finished first (a store this fast)
        assertThat(cache.get("k")).isIn("v1", "v2");
        await(() -> "v2".equals(cache.policy().getIfPresentQuietly("k")));

        assertThat(calls).hasSize(2);
        assertThat(calls.get(0)).isEqualTo("create k");
        assertThat(calls.get(1)).startsWith("update k ");
        long left = Long.parseLong(calls.get(1).substring("update k ".length()));
        assertThat(left).as("what was left of the copy's time").isBetween(LONG.toMillis() - 5_000,
                LONG.toMillis() - 700);
    }

    // an explicit refresh, which reads the store only for the version to write on (refresh rule 1), writes an update
    // where the row holds a value, on an instance holding no copy as on the one holding it: the expiry asked with what
    // is left of the row's time, so that a lifetime from creation is not restarted (found by the property test's
    // lifetime from creation, which a refresh written as a creation restarted)
    @Test
    @Covers(operations = Operation.REFRESH)
    void an_explicit_refresh_updates_a_value_the_store_holds() {
        List<String> created = new CopyOnWriteArrayList<>();
        List<String> refreshed = new CopyOnWriteArrayList<>();
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> holder = loading(recording(created, LONG), loads);
        DistributedLoadingCache<String, String> other = loading(recording(refreshed, LONG), loads);
        assertThat(holder.get("k")).isEqualTo("v1");
        pause(500);

        assertThat(other.refresh("k").join()).isEqualTo("v2");
        // the holder hears of it first, so that its refresh does not start from v1 and meet v2, which then wins
        await(() -> !"v1".equals(holder.policy().getIfPresentQuietly("k")));
        assertThat(holder.refresh("k").join()).isEqualTo("v3");

        assertThat(created).hasSize(2);
        assertThat(created.get(0)).isEqualTo("create k");
        assertThat(refreshed).hasSize(1);
        for (String call : List.of(refreshed.get(0), created.get(1))) {
            assertThat(call).startsWith("update k ");
            long left = Long.parseLong(call.substring("update k ".length()));
            assertThat(left).as("what was left of the row's time").isBetween(LONG.toMillis() - 5_000,
                    LONG.toMillis() - 400);
        }
    }

    private DistributedLoadingCache<String, String> loading(DistributedExpiry<String, String> expiry,
                                                           AtomicInteger loads) {
        DistributedLoadingCache<String, String> cache = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)).expireEverywhereAfter(expiry))
                .build(key -> "v" + loads.incrementAndGet());
        closeables.add(cache);
        return cache;
    }

    // the asynchronous cache's put decides as the synchronous one does: a creation, then an update keeping the
    // lifetime from creation
    @Test
    @Covers(operations = Operation.ASYNC)
    void an_asynchronous_put_decides_on_creation_and_update_too() {
        List<String> calls = new CopyOnWriteArrayList<>();
        DistributedAsyncCache<String, String> cache = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfter(recording(calls, SHORT)))
                .buildAsync();
        closeables.add(cache);
        long started = System.nanoTime();
        cache.put("k", CompletableFuture.completedFuture("1"));
        await(() -> "1".equals(valueIn(cache.synchronous().distributedPolicy().store().get("k")))
                || System.nanoTime() - started >= SHORT.toNanos());
        pause(1_000);
        cache.put("k", CompletableFuture.completedFuture("2"));
        await(() -> "2".equals(valueIn(cache.synchronous().distributedPolicy().store().get("k")))
                || System.nanoTime() - started >= SHORT.toNanos());
        assumeWithin(started, SHORT, "the value created");

        assertThat(calls).hasSize(2);
        assertThat(calls.get(0)).isEqualTo("create k");
        assertThat(calls.get(1)).startsWith("update k ");
        pause(1_500);
        assertThat(cache.synchronous().distributedPolicy().store().get("k")).as("ended with its creation's time")
                .isNull();
    }

    private static @Nullable String valueIn(@Nullable StoredValue<String> stored) {
        return stored == null ? null : stored.value();
    }

    @Test
    @Covers(operations = {Operation.LOAD, Operation.ATOMIC})
    void loads_create_and_the_atomic_methods_update_with_what_is_left() {
        List<String> calls = new CopyOnWriteArrayList<>();
        DistributedCache<String, String> cache = deciding(recording(calls, LONG));
        assertThat(cache.get("loaded", key -> "l")).isEqualTo("l");
        cache.asMap().compute("loaded", (key, old) -> old + "+");
        cache.asMap().merge("merged", "m", (old, value) -> old + value);
        cache.asMap().merge("merged", "m", (old, value) -> old + value);

        assertThat(calls).hasSize(4);
        assertThat(calls.get(0)).isEqualTo("create loaded");
        assertThat(calls.get(1)).startsWith("update loaded ");
        assertThat(calls.get(2)).isEqualTo("create merged");
        assertThat(calls.get(3)).startsWith("update merged ");
    }

    @Test
    @Covers(operations = {Operation.WRITE, Operation.APPLY_MESSAGE})
    void a_time_of_zero_writes_and_announces_the_value_expired_at_once() {
        // "new" expires at once, as an update here, and as a creation where the row is gone
        DistributedExpiry<String, String> expiry = DistributedExpiry.accessing((key, value) -> value.equals("new")
                ? Duration.ZERO : LONG);
        DistributedCache<String, String> writer = deciding(expiry);
        DistributedCache<String, String> holder = deciding(expiry);
        writer.put("k", "old");
        assertThat(holder.get("k", key -> "loaded")).isEqualTo("old");

        writer.put("k", "new");

        assertThat(writer.distributedPolicy().store().get("k")).as("missing for every reader").isNull();
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(writer.policy().getIfPresentQuietly("k")).isNull();
        holder.put("created", "new");
        assertThat(holder.distributedPolicy().store().get("created")).isNull();
    }

    // a sliding expiration across the cluster (DistributedExpiry#expireAfterRead): reads on one instance keep the value
    // alive for every instance, renewed in the store before its time runs out; without reads it runs out everywhere
    @Test
    @Covers(operations = {Operation.RENEWAL, Operation.READ})
    void reads_on_one_instance_keep_the_value_valid_everywhere_and_it_runs_out_without_them() {
        Duration idle = Duration.ofSeconds(3);
        DistributedCache<String, String> reader = deciding(DistributedExpiry.accessing((key, value) -> idle));
        DistributedCache<String, String> other = deciding(DistributedExpiry.accessing((key, value) -> idle));
        reader.put("k", "v");
        long renewed = 0;
        for (int i = 0; i < 4; i++) {
            pause(1_500);
            String read = reader.getIfPresent("k");
            // the premise: the renewal of the read before landed within the second and a half left. Not landed, the
            // copy ran out as it must (never late): inconclusive, not failed (PostgreSQL 12 with a synchronous
            // standby, whose commit came too late on a slow runner, nightly 2026-12-24)
            long renewedNow = reader.distributedStats().renewedCount();
            Assumptions.assumeTrue(read != null || i == 0 || renewedNow > renewed,
                    "inconclusive, the runner too slow: the renewal of read " + (i - 1) + " had not landed in time");
            renewed = renewedNow;
            assertThat(read).as("read " + i).isEqualTo("v");
        }
        // six seconds after the write, twice its time: renewed by the reads, also in the store
        assertThat(other.distributedPolicy().store().get("k")).as("renewed in the store").isNotNull();
        assertThat(reader.distributedStats().renewedCount()).isPositive();

        pause(idle.plusMillis(1_500).toMillis());
        assertThat(other.distributedPolicy().store().get("k")).as("run out without reads").isNull();
        assertThat(reader.policy().getIfPresentQuietly("k")).isNull();
    }

    // the user's expiry failing on a read (DistributedExpiry#expireAfterRead): the read answers, the value keeps its
    // time, and a warning names the cache; nothing is renewed
    @Test
    @Covers(operations = Operation.READ)
    void an_expiry_failing_on_a_read_keeps_the_values_time() {
        DistributedCache<String, String> reader = deciding(new DistributedExpiry<>() {
            @Override
            public Duration expireAfterCreate(String key, String value) {
                return SHORT;
            }

            @Override
            public Duration expireAfterUpdate(String key, String value, Duration currentDuration) {
                return currentDuration;
            }

            @Override
            public Duration expireAfterRead(String key, String value, Duration currentDuration) {
                throw new IllegalStateException("expiry broken");
            }
        });
        reader.put("k", "v");
        try (LogCapture log = new LogCapture()) {
            assertThat(reader.getIfPresent("k")).isEqualTo("v");
            assertThat(log.count("The DistributedExpiry failed on a read")).isEqualTo(1);
        }
        pause(SHORT.plusMillis(500).toMillis());

        assertThat(reader.policy().getIfPresentQuietly("k")).as("ended at its own time").isNull();
        assertThat(reader.distributedStats().renewedCount()).isZero();
    }

    // the user's expiry failing on a write (DistributedExpiry#expireAfterCreate, #expireAfterUpdate): the exception
    // reaches the caller, as Caffeine's does, before anything is sent; the store and the copy keep what they had, no
    // key stays reserved, and the next write goes through
    @Test
    @Covers(operations = Operation.WRITE)
    void an_expiry_failing_on_a_write_fails_the_write_and_changes_nothing() {
        DistributedExpiry<String, String> breaking = new DistributedExpiry<>() {
            @Override
            public Duration expireAfterCreate(String key, String value) {
                breaksOn(value);
                return LONG;
            }

            @Override
            public Duration expireAfterUpdate(String key, String value, Duration currentDuration) {
                breaksOn(value);
                return currentDuration;
            }

            @Override
            public Duration expireAfterRead(String key, String value, Duration currentDuration) {
                return currentDuration;
            }

            private void breaksOn(String value) {
                if (value.equals("bad")) {
                    throw new IllegalStateException("expiry broken");
                }
            }
        };
        DistributedCache<String, String> writer = deciding(breaking);
        InternalCore<?, ?> core = ((InternalDistributedCache<?, ?>) writer).core;

        assertThat(rootCause(catchThrowable(() -> writer.put("created", "bad")))).as("a creation")
                .hasMessage("expiry broken");
        assertThat(rootCause(catchThrowable(() -> writer.get("loaded", key -> "bad")))).as("a load")
                .hasMessage("expiry broken");
        writer.put("updated", "good");
        assertThat(rootCause(catchThrowable(() -> writer.put("updated", "bad")))).as("an update")
                .hasMessage("expiry broken");

        assertThat(writer.distributedPolicy().store().get("created")).as("nothing created").isNull();
        assertThat(writer.distributedPolicy().store().get("loaded")).as("nothing loaded").isNull();
        StoredValue<String> kept = writer.distributedPolicy().store().get("updated");
        assertThat(kept == null ? null : kept.value()).as("the value before kept").isEqualTo("good");
        assertThat(writer.getIfPresent("updated")).isEqualTo("good");
        assertThat(awaitUpTo(() -> core.reservedKeys() == 0, Duration.ofSeconds(5), Duration.ofMillis(10)))
                .as("no key left reserved").isTrue();
        writer.put("created", "good");
        assertThat(writer.getIfPresent("created")).as("the next write goes through").isEqualTo("good");
    }

    private static Throwable rootCause(@Nullable Throwable thrown) {
        assertThat(thrown).as("thrown").isNotNull();
        Throwable root = requireNonNull(thrown);
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root;
    }

    @Test
    @Covers(operations = Operation.READ)
    void a_shorter_time_on_read_cuts_this_copy_alone() {
        DistributedCache<String, String> reader = deciding(new DistributedExpiry<>() {
            @Override
            public Duration expireAfterCreate(String key, String value) {
                return LONG;
            }

            @Override
            public Duration expireAfterUpdate(String key, String value, Duration currentDuration) {
                return currentDuration;
            }

            @Override
            public Duration expireAfterRead(String key, String value, Duration currentDuration) {
                return Duration.ofMillis(500);
            }
        });
        reader.put("k", "v");
        // the put's own message may replace the copy with an equal one first, which a cut made before does not reach
        pause(300);
        assertThat(reader.getIfPresent("k")).isEqualTo("v");
        pause(300);
        assertThat(reader.getIfPresent("k")).as("a later read cuts it anew, without extending it").isEqualTo("v");
        pause(1_000);

        assertThat(reader.policy().getIfPresentQuietly("k")).as("this copy cut").isNull();
        assertThat(reader.distributedStats().renewedCount() + reader.distributedStats().renewalRefusedCount())
                .as("nothing to renew").isZero();
        assertThat(reader.distributedPolicy().store().get("k")).as("the value kept").isNotNull();
    }

    @Test
    @Covers(operations = Operation.WRITE)
    void a_write_through_the_policy_has_its_own_duration() {
        DistributedCache<String, String> cache = perEntry((key, value) -> LONG);
        assertThat(cache.distributedPolicy().store().expireEverywhereAfterWrite()).as("no fixed expiry").isEmpty();
        cache.distributedPolicy().store().expireEverywhereVariably().orElseThrow().put("k", "v", SHORT);
        cache.put("other", "v");
        assertThat(cache.policy().getIfPresentQuietly("k")).isEqualTo("v");
        pause(SHORT.plusMillis(500).toMillis());

        assertThat(cache.policy().getIfPresentQuietly("k")).isNull();
        assertThat(cache.distributedPolicy().store().get("k")).isNull();
        assertThat(cache.distributedPolicy().store().get("other")).isNotNull();
        assertThat(plain().distributedPolicy().store().expireEverywhereVariably()).as("not with a maximum age for all")
                .isEmpty();
    }

    @Test
    @Covers(operations = {Operation.MAINTENANCE, Operation.APPLY_MESSAGE})
    void maintenance_expires_the_rows_past_their_own_time_and_announces_it() {
        DistributedCache<String, String> writer = DistributedCaffeine.newBuilder(adapter())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfter(DistributedExpiry.writing((key, value) -> byKey(key)))
                        .withMaintenanceInterval(Duration.ofMillis(200)))
                .build();
        closeables.add(writer);
        writer.put("short", "s");
        writer.put("long", "l");

        await(() -> writer.distributedStats().maintenanceExpiredCount() >= 1);
        assertThat(writer.distributedStats().maintenanceExpiredCount()).isEqualTo(1);
        await(() -> writer.policy().getIfPresentQuietly("short") == null);
        assertThat(writer.distributedPolicy().store().get("long")).isNotNull();
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.LOAD})
    void a_value_older_than_the_maximum_age_is_not_served_but_loaded_again() {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> first =
                builder(Duration.ofMillis(100)).build(key -> "v" + loads.incrementAndGet());
        closeables.add(first);
        assertThat(first.get("k")).isEqualTo("v1");
        pause(150);
        // without distribution: the load's own message may drop the copy before the write's answer is processed, once
        // in 400 runs with polling (seen 2026-12-27)
        DistributedLoadingCache<String, String> second = builder(Duration.ofMillis(100))
                .withDistributionMode(DistributionMode.NONE).build(key -> "v" + loads.incrementAndGet());
        closeables.add(second);

        long started = System.nanoTime();
        assertThat(second.get("k")).isEqualTo("v2");
        StoredValue<String> stored = second.distributedPolicy().store().get("k");
        long size = second.estimatedSize();
        assumeWithin(started, Duration.ofMillis(100), "the fresh value");
        assertThat(requireNonNull(stored).value()).as("the fresh value replaced the old row").isEqualTo("v2");
        assertThat(size).isEqualTo(1);
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void an_unreadable_row_is_a_miss_and_the_load_replaces_it() {
        Assumptions.assumeTrue(backend.inMemory() != null, "a real database refuses to store the unreadable bytes");
        store().write(List.of(Write.value(hash("k"), "k".getBytes(StandardCharsets.UTF_8), new byte[]{(byte) 0xff},
                new InternalVersion().fresh())));
        DistributedCache<String, Long> cache = DistributedCaffeine.<String, Long>newBuilder(backend::open)
                .withSerializers(serializers -> serializers.withValueSerializer(StringSerializer.ofLong()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10))
                .build();
        closeables.add(cache);

        assertThat(cache.getIfPresent("k")).isNull();
        assertThat(cache.get("k", key -> 42L)).isEqualTo(42L);
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo(42L);
    }

    // one load per key and JVM

    @Test
    @Covers(operations = Operation.LOAD)
    void concurrent_gets_of_one_key_share_one_load() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> cache = loading(key -> {
            loads.incrementAndGet();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return "v";
        });
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            List<Future<@Nullable String>> futures = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                futures.add(executor.submit(() -> cache.get("k")));
            }
            pause(200);
            release.countDown();
            for (Future<String> future : futures) {
                assertThat(future.get()).isEqualTo("v");
            }
        } finally {
            executor.shutdownNow();
        }
        assertThat(loads).hasValue(1);
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void a_slow_load_does_not_block_other_keys() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> cache = loading(key -> {
            if (key.equals("slow")) {
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            }
            return "v-" + key;
        });
        CompletableFuture<@Nullable String> slow = CompletableFuture.supplyAsync(() -> cache.get("slow"), background);
        pause(100);

        long start = System.nanoTime();
        for (int i = 0; i < 100; i++) {
            assertThat(cache.get("fast" + i)).isEqualTo("v-fast" + i);
        }

        // blocked, the loop would wait out the slow loader's 5 s; the bound leaves room for a slow store (100 loads of
        // a read and a conditional write each: 2.2 s on emulated MySQL 5.7 under the matrix's load)
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
        release.countDown();
        assertThat(slow.get(5, TimeUnit.SECONDS)).isEqualTo("v-slow");
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.LOAD})
    void getIfPresent_answers_null_at_once_while_a_load_is_in_flight() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> cache = loading(key -> {
            loading.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return "v";
        });
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> cache.get("k"), background);
        assertThat(loading.await(5, TimeUnit.SECONDS)).isTrue();

        long start = System.nanoTime();
        assertThat(cache.getIfPresent("k")).as("as in Caffeine: not present yet").isNull();
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(1));

        release.countDown();
        assertThat(load.get(5, TimeUnit.SECONDS)).isEqualTo("v");
    }

    @Test
    @Covers(operations = Operation.LOAD, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_value_loaded_from_the_source_alone_on_a_failed_read_is_checked_on_the_next_read() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = loading(key -> "v" + loads.incrementAndGet());
        faults.failNextReads(1);

        assertThat(cache.get("k")).isEqualTo("v1");
        assertThat(store().read(List.of(hash("k")), LONG)).as("the source-only value was not written").isEmpty();

        assertThat(cache.get("k")).as("not trusted: checked, found missing, loaded properly").isEqualTo("v2");
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("v2");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Covers(operations = Operation.LOAD, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_value_loaded_whose_write_fails_is_returned_held_unconfirmed_and_checked_on_the_next_read(
            boolean outcomeUnknown) {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = loading(key -> "v" + loads.incrementAndGet());
        faults.failNextWrites(InternalStoreGuard.ATTEMPTS, outcomeUnknown); // every attempt of the load's write

        assertThat(cache.get("k")).as("the store's failure does not fail the read").isEqualTo("v1");
        if (!outcomeUnknown) {
            // held, unconfirmed (a write that landed after all may already have dropped it with its own message)
            assertThat(cache.policy().getIfPresentQuietly("k")).isEqualTo("v1");
        }
        faults.failNextWrites(0, false); // the store answers again

        // checked against the store: kept where the failed write landed after all, loaded properly where it did not
        assertThat(cache.get("k")).isEqualTo(outcomeUnknown ? "v1" : "v2");
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value())
                .isEqualTo(outcomeUnknown ? "v1" : "v2");
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void a_loader_requesting_its_own_key_fails_at_once() {
        AtomicReference<@Nullable DistributedLoadingCache<String, String>> self = new AtomicReference<>();
        DistributedLoadingCache<String, String> cache = loading(key -> requireNonNull(self.get()).get(key));
        self.set(cache);

        assertThatThrownBy(() -> cache.get("k")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Recursive load");
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void loads_waiting_for_each_other_across_threads_finish_instead_of_hanging() throws Exception {
        // each load asks for the other key once both loads are under way: whichever waits second would close the
        // cycle, so it loads the other key by itself instead of waiting (as 0.7.x does)
        CountDownLatch bothLoading = new CountDownLatch(2);
        AtomicReference<@Nullable DistributedCache<String, String>> self = new AtomicReference<>();
        Function<String, String> askingForTheOther = key -> {
            bothLoading.countDown();
            try {
                assertThat(bothLoading.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            String other = key.equals("a") ? "b" : "a";
            return "outer " + key + " with " + requireNonNull(self.get()).get(other, inner -> "inner " + inner);
        };
        DistributedCache<String, String> cache = plain();
        self.set(cache);
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try {
            Future<@Nullable String> a = threads.submit(() -> cache.get("a", askingForTheOther));
            Future<@Nullable String> b = threads.submit(() -> cache.get("b", askingForTheOther));

            // the load closing the cycle answers its own value, not nothing
            assertThat(a.get(10, TimeUnit.SECONDS)).startsWith("outer a").doesNotContain("null");
            assertThat(b.get(10, TimeUnit.SECONDS)).startsWith("outer b").doesNotContain("null");
            assertThat(cache.getIfPresent("a")).isNotNull();
            assertThat(cache.getIfPresent("b")).isNotNull();
        } finally {
            threads.shutdownNow();
        }
    }

    // a slow load holds no lock of Caffeine's, on every path (the synchronous get:
    // a_slow_load_does_not_block_other_keys): the function Caffeine runs inside ConcurrentHashMap.compute only installs
    // an empty future, and the store round trips and the user's loader run after it. Otherwise a load would block every
    // key in its hash bin for its whole duration, and every insert once the map resizes (the transfer locks each bin).
    // A hundred other keys, starting from Caffeine's initial table of 16 bins, hit both cases

    private static final int OTHER_KEYS = 100;

    // loads "slow" only once armed, and then waits for the release
    private static CacheLoader<String, String> slowFor(AtomicBoolean armed, CountDownLatch loading,
                                                       CountDownLatch release) {
        return key -> {
            if (key.equals("slow") && armed.get()) {
                loading.countDown();
                assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
            }
            return "loaded " + key;
        };
    }

    // while the slow load waits, every other key is answered; the slow load is released in any case
    private void otherKeysAnsweredDuring(CountDownLatch loading, CountDownLatch release,
                                         Function<String, @Nullable String> get) throws Exception {
        try {
            assertThat(loading.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture.runAsync(() -> {
                for (int i = 0; i < OTHER_KEYS; i++) {
                    assertThat(get.apply("other " + i)).isEqualTo("loaded other " + i);
                }
            }, background).get(10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
        }
    }

    @Test
    @Covers(operations = Operation.LOAD)
    void a_slow_mapping_function_blocks_no_other_key() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CacheLoader<String, String> loader = slowFor(new AtomicBoolean(true), loading, release);
        Function<String, String> function = key -> {
            try {
                return loader.load(key);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };
        DistributedCache<String, String> cache = plain();
        CompletableFuture<@Nullable String> slow = CompletableFuture.supplyAsync(() -> cache.get("slow", function),
                background);

        otherKeysAnsweredDuring(loading, release, key -> cache.get(key, function));

        assertThat(slow.get(5, TimeUnit.SECONDS)).isEqualTo("loaded slow");
    }

    @Test
    @Covers(operations = Operation.ASYNC)
    void a_slow_asynchronous_load_blocks_no_other_key() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedAsyncLoadingCache<String, String> cache = builder(LONG)
                .withCaffeine(caffeine -> caffeine.executor(background)) // the loads too, not on the common pool
                .buildAsync(slowFor(new AtomicBoolean(true), loading, release));
        closeables.add(cache);
        // started from another thread: a regression running the load inside the compute would hold this one
        CompletableFuture<@Nullable String> slow = CompletableFuture.supplyAsync(() -> cache.get("slow").join(),
                background);

        otherKeysAnsweredDuring(loading, release, key -> cache.get(key).join());

        assertThat(slow.get(5, TimeUnit.SECONDS)).isEqualTo("loaded slow");
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void a_slow_bulk_load_blocks_no_other_key() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> cache = loading(slowFor(new AtomicBoolean(true), loading, release));
        CompletableFuture<Map<String, String>> slow = CompletableFuture.supplyAsync(
                () -> cache.getAll(List.of("slow")), background);

        otherKeysAnsweredDuring(loading, release, key -> cache.getAll(List.of(key)).get(key));

        assertThat(slow.get(5, TimeUnit.SECONDS)).containsEntry("slow", "loaded slow");
    }

    @Test
    @Covers(operations = Operation.REFRESH)
    void a_slow_refresh_blocks_no_other_key() throws Exception {
        // Caffeine calls asyncReload inside a computeIfAbsent of its own map of refreshes
        AtomicBoolean armed = new AtomicBoolean();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> cache = loading(slowFor(armed, loading, release));
        assertThat(cache.get("slow")).isEqualTo("loaded slow");
        armed.set(true);
        CompletableFuture<@Nullable String> slow = cache.refresh("slow");

        otherKeysAnsweredDuring(loading, release, cache::get);

        assertThat(slow.get(5, TimeUnit.SECONDS)).isEqualTo("loaded slow");
    }

    // races between a load and a change elsewhere (ordering rule 6)

    @Test
    @Covers(operations = {Operation.LOAD, Operation.WRITE})
    void a_put_elsewhere_during_a_load_wins_over_the_loaded_value() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> first = loading(key -> {
            loading.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return "loaded, possibly outdated";
        });
        DistributedCache<String, String> second = plain();
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> first.get("k"), background);
        assertThat(loading.await(5, TimeUnit.SECONDS)).isTrue();

        second.put("k", "newer");
        release.countDown();

        assertThat(load.get(5, TimeUnit.SECONDS)).isEqualTo("newer");
        assertThat(first.getIfPresent("k")).isEqualTo("newer");
        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("newer");
    }

    @Test
    @Covers(operations = {Operation.LOAD, Operation.INVALIDATE})
    void an_invalidation_elsewhere_during_a_load_makes_it_load_again() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> first = loading(key -> {
            if (loads.incrementAndGet() == 1) {
                loading.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                return "outdated";
            }
            return "fresh";
        });
        DistributedCache<String, String> second = plain();
        CompletableFuture<@Nullable String> load = CompletableFuture.supplyAsync(() -> first.get("k"), background);
        assertThat(loading.await(5, TimeUnit.SECONDS)).isTrue();

        second.invalidate("k");
        release.countDown();

        assertThat(load.get(5, TimeUnit.SECONDS)).isEqualTo("fresh");
        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("fresh");
        assertThat(loads).hasValue(2);
    }

    @Test
    @Covers(operations = {Operation.LOAD, Operation.INVALIDATE})
    void invalidations_on_every_attempt_return_the_last_value_uncached() {
        Store other = store();
        InternalVersion otherClock = new InternalVersion();
        CacheLoader<String, String> invalidatedWhileLoading = key -> {
            // another instance, with a clock of its own: above what it finds, as its write is refused otherwise
            Row row = other.read(List.of(hash(key)), LONG).get(hash(key));
            other.write(List.of(Write.tombstone(hash(key), row == null ? otherClock.fresh()
                    : otherClock.next(row.version()))));
            return "outdated";
        };
        DistributedLoadingCache<String, String> cache = builder(LONG).withCaffeine(CaffeineConfigurer::recordStats)
                .build(invalidatedWhileLoading);
        closeables.add(cache);

        assertThat(cache.get("k")).isEqualTo("outdated");

        assertThat(cache.estimatedSize()).isZero();
        assertThat(cache.distributedStats().uncachedLoadCount()).isOne();
        assertThat(store().read(List.of(hash("k")), LONG).get(hash("k")).state()).isEqualTo(State.TOMBSTONE);
    }

    // writes

    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void put_writes_through_and_a_newer_held_value_is_never_replaced_by_an_older_one() {
        DistributedCache<String, String> first = plain();
        DistributedCache<String, String> second = plain();

        first.put("k", "a");
        second.put("k", "b");

        assertThat(first.getIfPresent("k")).as("its own write until the newer one is announced").isIn("a", "b");
        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("b");
        assertThat(plain().getIfPresent("k")).isEqualTo("b");
    }

    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_slower_put_of_an_older_write_never_replaces_a_newer_held_value() throws Exception {
        CountDownLatch slowWritten = new CountDownLatch(1);
        CountDownLatch fastCommitted = new CountDownLatch(1);
        Adapter<String, String> delaying = settings -> new DelegatingStore(backend.open(settings)) {
            @Override
            public WriteResult write(java.util.Collection<Write> writes) {
                WriteResult conflicts = super.write(writes);
                byte[] value = writes.iterator().next().value();
                if (value != null && new String(value, StandardCharsets.UTF_8).equals("slow")) {
                    slowWritten.countDown();
                    try {
                        assertThat(fastCommitted.await(5, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return conflicts;
            }
        };
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(offered(delaying))
                .withSerializers(serializers -> serializers.withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10)).build();
        closeables.add(cache);

        CompletableFuture<Void> slow = CompletableFuture.runAsync(() -> cache.put("k", "slow"), background);
        assertThat(slowWritten.await(5, TimeUnit.SECONDS)).isTrue();
        cache.put("k", "fast");
        fastCommitted.countDown();
        slow.get(5, TimeUnit.SECONDS);

        assertThat(cache.getIfPresent("k")).as("the store applied fast after slow").isEqualTo("fast");
    }

    @Test
    @Covers(operations = {Operation.INVALIDATE, Operation.WRITE})
    void an_invalidate_never_removes_a_value_written_after_its_tombstone() throws Exception {
        // found by Lincheck (stress): the invalidate removed whatever L1 held at its end, a newer value too, and a
        // slower put written between the tombstone and that newer value installed its older value in the gap
        CountDownLatch tombstoneWritten = new CountDownLatch(1);
        CountDownLatch invalidateGoes = new CountDownLatch(1);
        CountDownLatch slowWritten = new CountDownLatch(1);
        CountDownLatch slowGoes = new CountDownLatch(1);
        Adapter<String, String> pausing = settings -> new DelegatingStore(backend.open(settings)) {
            @Override
            public WriteResult write(java.util.Collection<Write> writes) {
                WriteResult result = super.write(writes);
                Write write = writes.iterator().next();
                byte[] value = write.value();
                if (write.isTombstone() && !write.hash().startsWith("#")) {
                    tombstoneWritten.countDown();
                    awaitQuietly(invalidateGoes);
                } else if (value != null && new String(value, StandardCharsets.UTF_8).equals("slow")) {
                    slowWritten.countDown();
                    awaitQuietly(slowGoes);
                }
                return result;
            }
        };
        // without distribution: no echo of the newer put, which would otherwise raise the slower put's minimum in
        // time, mostly (the race then depends on how fast the echo comes)
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(offered(pausing))
                .withSerializers(serializers -> serializers.withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10)).build();
        closeables.add(cache);

        CompletableFuture<Void> invalidating = CompletableFuture.runAsync(() -> cache.invalidate("k"), background);
        assertThat(tombstoneWritten.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> slow = CompletableFuture.runAsync(() -> cache.put("k", "slow"), background);
        assertThat(slowWritten.await(5, TimeUnit.SECONDS)).as("written after the tombstone").isTrue();
        cache.put("k", "new");
        invalidateGoes.countDown();
        invalidating.get(5, TimeUnit.SECONDS);
        slowGoes.countDown();
        slow.get(5, TimeUnit.SECONDS);

        assertThat(cache.getIfPresent("k")).as("the store applied new last").isEqualTo("new");
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    @Covers(operations = {Operation.WRITE, Operation.BULK_LOAD})
    void putAll_and_getAllPresent() {
        DistributedCache<String, String> first = plain();
        DistributedCache<String, String> second = plain();
        first.putAll(Map.of("a", "1", "b", "2"));

        assertThat(second.getAllPresent(List.of("b", "missing", "a")))
                .containsExactly(Map.entry("b", "2"), Map.entry("a", "1"));
    }

    @Test
    @Covers(operations = {Operation.INVALIDATE, Operation.APPLY_MESSAGE})
    void invalidate_removes_everywhere_through_the_store() {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> first = loading(key -> "v" + loads.incrementAndGet());
        assertThat(first.get("k")).isEqualTo("v1");
        DistributedLoadingCache<String, String> second = loading(key -> "v" + loads.incrementAndGet());

        first.invalidate("k");

        assertThat(second.get("k")).isEqualTo("v2");
    }

    @Test
    @Covers(operations = Operation.INVALIDATE)
    void invalidateAll_tombstones_every_value() {
        DistributedCache<String, String> first = plain();
        first.putAll(Map.of("a", "1", "b", "2"));

        first.invalidateAll();

        assertThat(first.estimatedSize()).isZero();
        assertThat(plain().getAllPresent(List.of("a", "b"))).isEmpty();
    }

    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_put_with_an_unknown_outcome_drops_the_key_and_throws() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = plain();
        cache.put("k", "old");
        faults.failNextWrites(1, true);

        assertThatThrownBy(() -> cache.put("k", "new")).isInstanceOf(StoreException.class);

        assertThat(cache.getIfPresent("k")).as("read through the store again").isEqualTo("new");
    }

    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_put_certainly_not_committed_keeps_the_held_value() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        DistributedCache<String, String> cache = plain();
        cache.put("k", "old");
        faults.failNextWrites(1, false);

        assertThatThrownBy(() -> cache.put("k", "new")).isInstanceOf(StoreException.class);

        assertThat(cache.getIfPresent("k")).isEqualTo("old");
    }

    // several keys

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void getAll_reads_the_store_once_and_loads_the_rest_in_bulk() {
        DistributedCache<String, String> first = plain();
        first.put("stored", "s");
        AtomicInteger bulkCalls = new AtomicInteger();
        Map<String, Set<String>> requested = new ConcurrentHashMap<>();
        DistributedLoadingCache<String, String> second = loading(new CacheLoader<>() {
            @Override
            public String load(String key) {
                throw new AssertionError("loadAll expected");
            }

            @Override
            public Map<String, String> loadAll(Set<? extends String> keys) {
                bulkCalls.incrementAndGet();
                requested.put("keys", Set.copyOf(keys));
                Map<String, String> result = new HashMap<>();
                keys.forEach(key -> result.put(key, "loaded-" + key));
                result.put("extra", "unasked");
                return result;
            }
        });

        Map<String, String> values = second.getAll(List.of("a", "stored", "b"));

        assertThat(values).containsExactly(Map.entry("a", "loaded-a"), Map.entry("stored", "s"),
                Map.entry("b", "loaded-b"));
        assertThat(bulkCalls).hasValue(1);
        assertThat(requested.get("keys")).containsExactlyInAnyOrder("a", "b");
        assertThat(second.getIfPresent("extra")).as("an extra key the store held no value for is kept")
                .isEqualTo("unasked");
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void an_extra_key_never_overwrites_a_value_the_store_holds() {
        DistributedCache<String, String> first = plain();
        first.put("extra", "newer");
        DistributedLoadingCache<String, String> second = loading(new CacheLoader<>() {
            @Override
            public String load(String key) {
                return "loaded-" + key;
            }

            @Override
            public Map<String, String> loadAll(Set<? extends String> keys) {
                Map<String, String> result = new LinkedHashMap<>();
                keys.forEach(key -> result.put(key, "loaded-" + key));
                result.put("extra", "outdated");
                return result;
            }
        });

        assertThat(second.getAll(List.of("a"))).isEqualTo(Map.of("a", "loaded-a"));

        assertThat(requireNonNull(first.distributedPolicy().store().get("extra")).value()).isEqualTo("newer");
        assertThat(second.getIfPresent("extra")).isEqualTo("newer");
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void getAll_without_a_bulk_loader_loads_key_by_key() {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = loading(key -> {
            loads.incrementAndGet();
            return "v-" + key;
        });

        assertThat(cache.getAll(List.of("a", "b", "c"))).hasSize(3);
        assertThat(loads).hasValue(3);
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void getAll_with_a_mapping_function() {
        DistributedCache<String, String> cache = plain();
        Function<Set<? extends String>, Map<String, String>> mapping = keys -> {
            Map<String, String> result = new HashMap<>();
            keys.forEach(key -> result.put(key, "m-" + key));
            return result;
        };

        assertThat(cache.getAll(List.of("a", "b"), mapping))
                .containsExactly(Map.entry("a", "m-a"), Map.entry("b", "m-b"));
        assertThat(plain().getAllPresent(List.of("a", "b"))).hasSize(2);
    }

    @Test
    @Timeout(300) // MongoDB writes one document per round trip, MariaDB and MySQL one row per transaction
    @Covers(operations = {Operation.WRITE, Operation.BULK_LOAD, Operation.INVALIDATE})
    void batches_far_larger_than_one_statement_are_written_read_and_removed_whole() {
        // beyond what one statement may carry (PostgreSQL binds at most 65,535 parameters) and the stores' chunks
        Map<String, String> values = new LinkedHashMap<>();
        for (int index = 0; index < backend.largeBatch(); index++) {
            values.put("k" + index, "v" + index);
        }
        // room for every row: where writing them outlasts the pruning grace (4 s; one row per transaction), the store
        // would otherwise prune the oldest to its maximum size while the rest are still written (found on MariaDB)
        DistributedCache<String, String> writer = builder(backend, LONG, 50_000).build();
        DistributedCache<String, String> reader = builder(backend, LONG, 50_000).build();
        closeables.add(writer);
        closeables.add(reader);

        writer.putAll(values);
        assertThat(reader.getAllPresent(values.keySet())).isEqualTo(values);
        Map<String, String> loaded = reader.getAll(values.keySet(), keys -> Map.of());
        assertThat(loaded).isEqualTo(values);

        writer.invalidateAll(values.keySet());
        assertThat(reader.distributedPolicy().store().getAll(values.keySet())).isEmpty();
    }

    // refresh

    @Test
    @Covers(operations = Operation.REFRESH)
    void refresh_goes_to_the_source_and_writes_conditionally() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = loading(key -> "v" + loads.incrementAndGet());
        assertThat(cache.get("k")).isEqualTo("v1");

        assertThat(cache.refresh("k").get(5, TimeUnit.SECONDS)).isEqualTo("v2");

        // Caffeine completes the refresh future first and updates its map in a callback after it
        await(() -> "v2".equals(cache.getIfPresent("k")));
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("v2");
    }

    @Test
    @Covers(operations = {Operation.REFRESH, Operation.WRITE})
    void a_refresh_overtaken_by_a_put_elsewhere_takes_the_newer_value() throws Exception {
        CountDownLatch reloading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> first = loading(new CacheLoader<>() {
            @Override
            public String load(String key) {
                return "initial";
            }

            @Override
            public String reload(String key, String oldValue) throws Exception {
                reloading.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                return "reloaded, possibly outdated";
            }
        });
        assertThat(first.get("k")).isEqualTo("initial");
        CompletableFuture<@Nullable String> refresh = first.refresh("k");
        assertThat(reloading.await(5, TimeUnit.SECONDS)).isTrue();

        plain().put("k", "newer");
        release.countDown();

        assertThat(refresh.get(5, TimeUnit.SECONDS)).isEqualTo("newer");
        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("newer");
    }

    // read your writes (VISION.md, "Specification"): after its own write returned, an instance answers no older value.
    // A copy held at a version from a clock more than the store's lead ahead (another instance's batch, which MongoDB
    // applies at the proposal) outlived its row (pruned, expired, evicted: no tombstone keeps the version); this
    // instance's own single write then applied below that version (bounded to the lead ahead of the store's time),
    // and the core, keeping the higher version, went on answering the old value after its own put or invalidate
    // (found 2026-12-14 by the specification's checks in the deterministic simulation, MongoDB profile, size pruning)
    // a write committed right after the control row of this instance's own invalidateAll, within the store clock's
    // unit, carries the control row's write time: the store hides it like a row written before, so the copy it
    // installed here is distrusted once the allowance has passed and read again. Without that, this instance answered
    // the hidden value for good while every other one read nothing (found 2026-12-23 by the mutation sweep's triage:
    // no test failed with the distrust taken out). The store's clock stands still from before the call until the write
    // at the seam right after the clear of L1 is done
    @Test
    @Covers(operations = {Operation.INVALIDATE_ALL, Operation.WRITE}, seams = Seam.CLOCK,
            faults = Fault.STORE_CLOCK_BEHIND)
    void a_write_the_control_row_of_an_own_invalidateAll_hides_is_not_held_here() {
        AtomicLong standing = new AtomicLong(-1);
        InMemoryDatabase database = new InMemoryDatabase(() -> {
            long micros = standing.get();
            return micros >= 0 ? micros : TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        }, 1, StoreProfile.MONGODB);
        AtomicReference<@Nullable Runnable> afterClear = new AtomicReference<>();
        InternalEnvironment atTheClear = new TestEnvironment(Duration.ZERO, where -> {
            Runnable step = where.equals("the clear of an invalidateAll") ? afterClear.getAndSet(null) : null;
            if (step != null) {
                step.run();
            }
        });
        DistributedCache<String, String> here = DistributedCaffeine.<String, String>newBuilder(
                        settings -> database.openStore("cache"))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG))
                .withEnvironment(atTheClear)
                .build();
        closeables.add(here);
        DistributedCache<String, String> other = DistributedCaffeine.<String, String>newBuilder(
                        settings -> database.openStore("cache"))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG))
                .build();
        closeables.add(other);
        here.put("k", "before");
        standing.set(TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()));
        afterClear.set(() -> {
            here.put("k", "hidden");
            standing.set(-1);
        });

        here.invalidateAll();

        assertThat(afterClear.get()).as("the write at the seam done").isNull();
        assertThat(other.getIfPresent("k")).as("hidden by the control row").isNull();
        await(() -> here.getIfPresent("k") == null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"put", "invalidate", "compute", "putAll", "invalidateAll", "computeToNothing", "remove"})
    @Covers(operations = {Operation.WRITE, Operation.INVALIDATE, Operation.ATOMIC}, seams = Seam.STORE_STATE,
            faults = Fault.ROW_LOST)
    @Covers(operations = {Operation.WRITE, Operation.INVALIDATE, Operation.ATOMIC}, seams = Seam.CLOCK,
            faults = Fault.INSTANCE_CLOCK_AHEAD)
    void an_own_write_below_a_copy_from_a_clock_ahead_still_replaces_it(String write) {
        Assumptions.assumeTrue(backend.inMemory() != null, "loses a row of the in-memory store");
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.MONGODB);
        CacheBackend mixed = CacheBackend.of(database);
        DistributedCache<String, String> ahead = builder(mixed, LONG).withDistributionMode(DistributionMode.NONE)
                .withEnvironment(new TestEnvironment(Duration.ofSeconds(90))).build();
        DistributedCache<String, String> here = builder(mixed, LONG).withDistributionMode(DistributionMode.NONE)
                .build();
        closeables.add(ahead);
        closeables.add(here);
        ahead.putAll(Map.of("k", "from a clock ahead", "other", "in the same batch"));
        assertThat(here.getIfPresent("k")).isEqualTo("from a clock ahead");
        database.evict(((InternalDistributedCache<String, String>) here).core.hashOf("k"));

        switch (write) {
            case "invalidate" -> {
                here.invalidate("k");
                assertThat(here.getIfPresent("k")).as("after its own invalidate").isNull();
            }
            case "compute" -> {
                // decided on the copy, refused (no row at its version), decided again on the row missing, written
                here.asMap().compute("k", (key, current) -> "computed");
                assertThat(here.getIfPresent("k")).as("after its own compute").isEqualTo("computed");
            }
            case "putAll" -> {
                here.putAll(Map.of("k", "own"));
                assertThat(here.getIfPresent("k")).as("after its own putAll").isEqualTo("own");
            }
            case "invalidateAll" -> {
                here.invalidateAll(List.of("k"));
                assertThat(here.getIfPresent("k")).as("after its own invalidateAll of the key").isNull();
            }
            case "computeToNothing" -> {
                here.asMap().compute("k", (key, current) -> null);
                assertThat(here.getIfPresent("k")).as("after its own compute to nothing").isNull();
            }
            case "remove" -> {
                here.asMap().remove("k");
                assertThat(here.getIfPresent("k")).as("after its own remove").isNull();
            }
            default -> {
                here.put("k", "own");
                assertThat(here.getIfPresent("k")).as("after its own put").isEqualTo("own");
            }
        }
    }

    // an atomic method deciding to write nothing on a newer read than its copy brings the copy up to that read: a later
    // read here answers no older than the method did (without distribution, nothing else would replace the copy)
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Covers(operations = Operation.ATOMIC)
    void an_atomic_method_writing_nothing_brings_the_copy_up_to_what_it_read(boolean removedElsewhere) {
        CacheBackend shared = CacheBackend.of(new InMemoryDatabase());
        DistributedCache<String, String> here = builder(shared, LONG).withDistributionMode(DistributionMode.NONE)
                .build();
        DistributedCache<String, String> other = builder(shared, LONG).withDistributionMode(DistributionMode.NONE)
                .build();
        closeables.add(here);
        closeables.add(other);
        here.put("k", "older");
        String now = removedElsewhere ? null : "newer";
        if (removedElsewhere) {
            other.invalidate("k");
        } else {
            other.put("k", "newer");
        }

        assertThat(here.asMap().computeIfPresent("k", (key, current) -> current)).isEqualTo(now);

        assertThat(here.getIfPresent("k")).as("no older than the method answered").isEqualTo(now);
    }

    // a message below the held version says the row changed under a version the store no longer holds (the row lost,
    // and written again below a copy from a clock ahead); the check that decides fails (the store not answering for a
    // moment): the copy must not stay trusted, or it is served until its expiry while the store holds the newer value
    // (found 2026-12-15 by the specification's convergence check in the deterministic simulation, MongoDB profile with
    // size pruning, seed 13)
    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.STORE_STATE, faults = Fault.ROW_LOST)
    void a_copy_a_message_below_it_announced_as_changed_is_not_kept_when_its_check_fails() {
        Assumptions.assumeTrue(backend.inMemory() != null, "loses a row of the in-memory store");
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.MONGODB);
        CacheBackend mixed = CacheBackend.of(database);
        AtomicBoolean readsFail = new AtomicBoolean();
        Adapter<String, String> failing = settings -> new DelegatingStore(mixed.open(settings)) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                if (readsFail.get()) {
                    throw new StoreException("the store not answering for a moment", null, true, false);
                }
                return super.read(hashes, maxAge);
            }
        };
        DistributedCache<String, String> ahead = builder(mixed, LONG).withDistributionMode(DistributionMode.NONE)
                .withEnvironment(new TestEnvironment(Duration.ofSeconds(90))).build();
        DistributedCache<String, String> holder = DistributedCaffeine.newBuilder(offered(failing))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)).expireEverywhereAfterWrite(LONG))
                .build();
        DistributedCache<String, String> writer = builder(mixed, LONG).build();
        closeables.add(ahead);
        closeables.add(holder);
        closeables.add(writer);
        ahead.putAll(Map.of("k", "from a clock ahead", "other", "in the same batch"));
        assertThat(holder.getIfPresent("k")).isEqualTo("from a clock ahead");
        database.evict(((InternalDistributedCache<String, String>) holder).core.hashOf("k"));

        long written = holder.distributedStats().writtenMessageCount();
        readsFail.set(true);
        writer.put("k", "newer"); // applied below the holder's copy, announced below it
        await(() -> holder.distributedStats().writtenMessageCount() > written);
        pause(100); // the check of the copy tried, and failed
        readsFail.set(false);

        await(() -> !"from a clock ahead".equals(holder.getIfPresent("k")));
        assertThat(holder.getIfPresent("k")).isEqualTo("newer");
    }

    // the real environment with a wall clock ahead by the given time, as another machine's, and a step run at the core's
    // failure points (InternalEnvironment#failurePoint), given their name
    record TestEnvironment(Duration ahead, Consumer<String> atFailurePoint) implements InternalEnvironment {

        private TestEnvironment(Duration ahead) {
            this(ahead, where -> {
            });
        }

        @Override
        public long nanoTime() {
            return InternalEnvironment.REAL.nanoTime();
        }

        @Override
        public long currentTimeMillis() {
            return InternalEnvironment.REAL.currentTimeMillis() + ahead.toMillis();
        }

        @Override
        public void sleep(Duration duration) throws InterruptedException {
            InternalEnvironment.REAL.sleep(duration);
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable task, Duration delay) {
            return InternalEnvironment.REAL.schedule(task, delay);
        }

        @Override
        public long random(long bound) {
            return InternalEnvironment.REAL.random(bound);
        }

        @Override
        public boolean refusedOnOwnThread(Runnable task) {
            return InternalEnvironment.REAL.refusedOnOwnThread(task);
        }

        @Override
        public void failurePoint(String where) {
            atFailurePoint.accept(where);
        }
    }

    // the core's own lookups of L1 (before a put's install, for a message, at a release) are no reads of the user's:
    // past refreshAfterWrite they started a refresh in Caffeine, the source asked once more for every write and
    // message, which plain Caffeine refreshes only on a read (found 2026-12-14 by the review of the paths running
    // under Caffeine's lock: Caffeine's map lookup refreshes, and the reloader then ran under the core's own locks)
    @Test
    @Covers(operations = {Operation.REFRESH, Operation.APPLY_MESSAGE, Operation.WRITE})
    void the_cores_own_lookups_start_no_refresh() {
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger reloads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = builder(LONG)
                .withCaffeine(caffeine -> caffeine.refreshAfterWrite(Duration.ofMillis(100)).recordStats())
                .build(new CacheLoader<>() {
                    @Override
                    public String load(String key) {
                        loads.incrementAndGet();
                        return "loaded";
                    }

                    @Override
                    public String reload(String key, String oldValue) {
                        reloads.incrementAndGet();
                        return "reloaded";
                    }
                });
        closeables.add(cache);
        DistributedCache<String, String> other = plain();
        assertThat(cache.get("remote")).isEqualTo("loaded");
        assertThat(cache.get("local")).isEqualTo("loaded");
        pause(300); // past refreshAfterWrite

        long written = cache.distributedStats().writtenMessageCount();
        other.put("remote", "elsewhere"); // a message for a copy held
        cache.put("local", "put here"); // an install over a copy held
        await(() -> cache.distributedStats().writtenMessageCount() >= written + 2);
        pause(300);

        assertThat(reloads).as("refreshed without a read").hasValue(0);
        assertThat(cache.stats().loadFailureCount()).isZero();
        assertThat(cache.stats().loadSuccessCount()).isEqualTo(2);
    }

    // never late (VISION.md, "Never late before never early"): the copy a refresh leaves held counts its time from
    // when its write was sent, as every copy of a write here does, since the store starts the row's time when it
    // applies the write, before its answer; counted from its install, after a slow answer, it would outlive its row by
    // the answer's way back. The copy held is the one the refresh commits, not the one it hands Caffeine (the audit by
    // bug class, 2026-12-14, candidate A: "a refresh's copy loses its read time", not shown)
    @Test
    @Covers(operations = Operation.REFRESH)
    void a_refreshed_copy_counts_its_time_from_when_its_write_was_sent() {
        AtomicBoolean slowAnswer = new AtomicBoolean();
        AtomicLong sent = new AtomicLong(Long.MAX_VALUE);
        Adapter<String, String> slow = settings -> new DelegatingStore(backend.open(settings)) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                boolean slowly = slowAnswer.getAndSet(false);
                if (slowly) {
                    sent.set(System.nanoTime());
                }
                WriteResult result = super.write(writes);
                if (slowly) {
                    pause(300); // applied, its answer on its way
                }
                return result;
            }
        };
        DistributedLoadingCache<String, String> cache = DistributedCaffeine.newBuilder(offered(slow))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(caffeine -> caffeine.refreshAfterWrite(Duration.ofMillis(100)))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)).expireEverywhereAfterWrite(LONG))
                .build(new CacheLoader<>() {
                    @Override
                    public String load(String key) {
                        return "loaded";
                    }

                    @Override
                    public String reload(String key, String oldValue) {
                        return "reloaded";
                    }
                });
        closeables.add(cache);
        assertThat(cache.get("k")).isEqualTo("loaded");
        pause(200); // past refreshAfterWrite

        slowAnswer.set(true);
        assertThat(cache.get("k")).as("served while the refresh runs").isEqualTo("loaded");
        await(() -> "reloaded".equals(cache.policy().getIfPresentQuietly("k")));

        InternalCore<String, String> core = ((InternalDistributedLoadingCache<String, String>) cache).core;
        InternalValue<String> copy = core.l1().asMap().get(core.wrap("k")).join();
        assertThat(copy.installedAt()).as("its time counted from the write's sending, not from its install")
                .isLessThanOrEqualTo(sent.get());
    }

    // a synchronous reloader runs on the store executor, outside Caffeine's call into the core: with an executor that
    // runs tasks in the caller (a direct one, or CallerRunsPolicy when saturated) it ran with the mark of that call
    // still set, so a read of another cache inside it counted as a store call under Caffeine's lock, which the guard
    // asserts against (the audit by bug class, 2026-12-14, candidate A: "the thread-locals are static and a
    // CallerRunsPolicy executor slips past the invariant")
    @Test
    @Covers(operations = Operation.REFRESH)
    void a_reloader_on_an_executor_running_in_the_caller_reads_another_cache() {
        plain().put("source", "elsewhere");
        DistributedCache<String, String> other = plain(); // holds nothing: its read goes to the store
        DistributedLoadingCache<String, String> cache = builder(LONG)
                .withCaffeine(caffeine -> caffeine.refreshAfterWrite(Duration.ofMillis(100)))
                .withStore(store -> store.withExecutor(Runnable::run))
                .build(new CacheLoader<>() {
                    @Override
                    public String load(String key) {
                        return "loaded";
                    }

                    @Override
                    public @Nullable String reload(String key, String oldValue) {
                        return other.getIfPresent("source");
                    }
                });
        closeables.add(cache);
        assertThat(cache.get("k")).isEqualTo("loaded");
        pause(200); // past refreshAfterWrite

        cache.get("k"); // refreshed, here in the caller
        await(() -> "elsewhere".equals(cache.policy().getIfPresentQuietly("k")));
    }

    // as in Caffeine, getIfPresent leaves a load in flight alone, also where the store holds a removal of the key: it
    // dropped the load's future, so the next get loaded a second time (the audit by bug class, 2026-12-14, candidate
    // A: "a getIfPresent finding no value drops another thread's load in flight")
    @Test
    @Covers(operations = {Operation.READ, Operation.LOAD})
    void a_getIfPresent_finding_a_removal_leaves_a_load_in_flight_alone() throws Exception {
        DistributedCache<String, String> cache = plain();
        cache.put("k", "v");
        cache.invalidate("k"); // a tombstone in the store
        // its message heard of: one arriving while the load runs drops the load on purpose, as it may be older than the
        // removal, and the second get loads again (four nightly jobs and the continuous integration, up to 2026-12-25)
        settle();
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Function<String, String> loader = key -> {
            loads.incrementAndGet();
            loading.countDown();
            await(() -> release.getCount() == 0);
            return "loaded";
        };
        CompletableFuture<String> first = CompletableFuture.supplyAsync(() -> cache.get("k", loader));
        assertThat(loading.await(20, TimeUnit.SECONDS)).isTrue();

        assertThat(cache.getIfPresent("k")).isNull();
        CompletableFuture<String> second = CompletableFuture.supplyAsync(() -> cache.get("k", loader));
        release.countDown();

        assertThat(first.get(20, TimeUnit.SECONDS)).isEqualTo("loaded");
        assertThat(second.get(20, TimeUnit.SECONDS)).isEqualTo("loaded");
        assertThat(loads).as("one load, the second get joining it").hasValue(1);
    }

    // a refresh whose write a newer one elsewhere refused takes what the store holds now, read again; an invalidation
    // arriving while that read is on its way announces a newer version than the read answers, so the value read must
    // not stay (Dragonfly 2, the property test with an expiry renewed by reads, nightly 2026-12-14: an instance kept
    // a value whose removal had arrived during the refresh's second read)
    @ParameterizedTest
    @CsvSource({"false, INVALIDATE", "true, INVALIDATE", "false, UPDATE", "true, UPDATE"})
    @Covers(operations = Operation.REFRESH)
    void a_refresh_reading_again_after_a_conflict_keeps_nothing_invalidated_during_that_read(boolean held,
                                                                                         DistributionMode mode)
            throws Exception {
        AtomicBoolean holdNextRead = new AtomicBoolean();
        AtomicBoolean holdLoader = new AtomicBoolean();
        Thread caller = Thread.currentThread();
        AtomicBoolean loadedInCaller = new AtomicBoolean();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch loaderGoes = new CountDownLatch(1);
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch readGoes = new CountDownLatch(1);
        Adapter<String, String> pausing = settings -> new DelegatingStore(backend.open(settings)) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                Map<String, Row> rows = super.read(hashes, maxAge);
                if (hashes.stream().anyMatch(hash -> !hash.startsWith("#") && !hash.equals(Store.CONTROL_HASH))
                        && holdNextRead.getAndSet(false)) {
                    // read, its answer on its way
                    reading.countDown();
                    awaitQuietly(readGoes);
                }
                return rows;
            }
        };
        DistributedLoadingCache<String, String> cache = DistributedCaffeine.newBuilder(offered(pausing))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(mode)
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10))
                .build(key -> {
                    if (holdLoader.getAndSet(false)) {
                        loadedInCaller.set(Thread.currentThread() == caller);
                        loading.countDown();
                        if (!loadedInCaller.get()) {
                            awaitQuietly(loaderGoes);
                        }
                    }
                    return "loaded";
                });
        closeables.add(cache);
        DistributedCache<String, String> other = plain();
        other.put("k", "first");
        if (held) {
            assertThat(cache.get("k")).isEqualTo("first");
        }

        holdLoader.set(true);
        CompletableFuture<@Nullable String> refresh = cache.refresh("k");
        assertThat(loading.await(5, TimeUnit.SECONDS)).isTrue();
        // run there, the load completed before Caffeine put the refresh's future into L1, under its lock of the key
        assertThat(loadedInCaller).as("the refresh's load ran in the caller").isFalse();
        long written = cache.distributedStats().writtenMessageCount();
        other.put("k", "second"); // refuses the refresh's write
        await(() -> cache.distributedStats().writtenMessageCount() > written);
        holdNextRead.set(true);
        loaderGoes.countDown();
        assertThat(reading.await(5, TimeUnit.SECONDS)).as("read again after the conflict").isTrue();
        long invalidated = cache.distributedStats().invalidatedMessageCount();
        other.invalidate("k");
        await(() -> cache.distributedStats().invalidatedMessageCount() > invalidated);
        readGoes.countDown();
        refresh.get(5, TimeUnit.SECONDS);

        pause(200); // Caffeine installs a refresh's value in a callback after its future
        assertThat(cache.policy().getIfPresentQuietly("k")).as("removed during the read").isNull();
        assertThat(cache.getIfPresent("k")).isNull();
    }

    @Test
    @Covers(operations = {Operation.REFRESH, Operation.READ})
    void a_value_read_from_the_store_at_least_refreshAfterWrite_old_is_served_and_refreshed_in_the_background() {
        // the store's clock moves on alone, so that L1's own refreshAfterWrite never fires during the test
        Assumptions.assumeTrue(backend.inMemory() != null, "moves the in-memory store's clock");
        AtomicLong clockMicros = new AtomicLong(TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()));
        CacheBackend aging = CacheBackend.of(new InMemoryDatabase(clockMicros::get, 1));
        DistributedCache<String, String> writer = builder(aging, LONG).build();
        closeables.add(writer);
        writer.put("viaGet", "stored");
        writer.put("viaGetIfPresent", "stored");
        clockMicros.addAndGet(TimeUnit.MINUTES.toMicros(30));
        writer.put("young", "stored");
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> reader = builder(aging, LONG)
                .withCaffeine(caffeine -> caffeine.refreshAfterWrite(Duration.ofMinutes(1)))
                .build(key -> {
                    loads.incrementAndGet();
                    return "fresh";
                });
        closeables.add(reader);

        assertThat(reader.get("viaGet")).as("served at once").isEqualTo("stored");
        assertThat(reader.getIfPresent("viaGetIfPresent")).as("served at once").isEqualTo("stored");
        assertThat(reader.get("young")).isEqualTo("stored");

        await(() -> "fresh".equals(reader.getIfPresent("viaGet"))
                && "fresh".equals(reader.getIfPresent("viaGetIfPresent")));
        assertThat(requireNonNull(reader.distributedPolicy().store().get("viaGet")).value()).isEqualTo("fresh");
        assertThat(requireNonNull(reader.distributedPolicy().store().get("viaGetIfPresent")).value())
                .isEqualTo("fresh");
        assertThat(reader.getIfPresent("young")).as("younger than refreshAfterWrite").isEqualTo("stored");
        assertThat(loads).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.REFRESH)
    void refreshAll_removes_a_key_the_source_no_longer_has_everywhere() throws Exception {
        DistributedCache<String, String> other = plain();
        other.put("gone", "old");
        other.put("kept", "old");
        DistributedLoadingCache<String, String> cache = loading(key -> "gone".equals(key) ? null : "new");
        assertThat(cache.getAll(List.of("gone", "kept"))).hasSize(2);

        assertThat(cache.refreshAll(List.of("gone", "kept")).get(5, TimeUnit.SECONDS))
                .containsExactly(Map.entry("kept", "new"));

        assertThat(cache.distributedPolicy().store().get("gone")).isNull();
        assertThat(requireNonNull(cache.distributedPolicy().store().get("kept")).value()).isEqualTo("new");
        await(() -> other.getIfPresent("gone") == null); // once the other instance applied the message
        await(() -> cache.estimatedSize() == 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Covers(operations = Operation.REFRESH, seams = Seam.STORE_CALL, faults = {Fault.FAILS, Fault.OUTCOME_UNKNOWN})
    void a_refresh_whose_write_fails_returns_the_source_value_held_unconfirmed(boolean outcomeUnknown)
            throws Exception {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        AtomicInteger loads = new AtomicInteger();
        // the removals, for a failure to say who replaced the copy
        DistributedLoadingCache<String, String> cache = builder(LONG)
                .withCaffeine(caffeine -> caffeine.recordStats()
                        .removalListener((key, value, cause) -> removals.add(cause + " " + key + "=" + value)))
                .build(key -> "v" + loads.incrementAndGet());
        closeables.add(cache);
        assertThat(cache.get("k")).isEqualTo("v1");
        // v1's own echo first: arriving after the refresh, it dropped the unconfirmed v2, which carries the lowest
        // version (CI, 2026-11-16 and 2026-11-18: removals REPLACED v1, EXPLICIT v2)
        await(() -> cache.distributedStats().writtenMessageCount() >= 1);
        faults.failNextWrites(InternalStoreGuard.ATTEMPTS, outcomeUnknown); // every attempt of the refresh's write

        assertThat(cache.refresh("k").get(5, TimeUnit.SECONDS)).as("the store's failure does not fail the refresh")
                .isEqualTo("v2");
        // held, unconfirmed (a write that landed after all may already have dropped it with its own message); with
        // the outcome unknown, the refresh's future completes before Caffeine installs its value: v1 until it is
        // installed or dropped
        BooleanSupplier settled = outcomeUnknown ? () -> !"v1".equals(cache.policy().getIfPresentQuietly("k"))
                : () -> "v2".equals(cache.policy().getIfPresentQuietly("k"));
        assertThat(awaitUpTo(settled, Duration.ofSeconds(20), Duration.ofMillis(5)))
                .as("settled (held %s, loads %s, %s, removals %s)", cache.policy().getIfPresentQuietly("k"), loads,
                        cache.distributedStats(), removals)
                .isTrue();
        faults.failNextWrites(0, false); // the store answers again

        // checked against the store: the refreshed value where the failed write landed after all, the stored one
        // where it did not
        assertThat(cache.get("k")).isEqualTo(outcomeUnknown ? "v2" : "v1");
        assertThat(loads).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.REFRESH, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_refresh_finding_nothing_whose_removal_fails_removes_the_key_here_only() throws Exception {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = loading(key -> loads.incrementAndGet() == 1 ? "v1" : null);
        assertThat(cache.get("k")).isEqualTo("v1");
        faults.failNextWrites(InternalStoreGuard.ATTEMPTS, false); // every attempt of the tombstone's write

        assertThat(cache.refresh("k").get(5, TimeUnit.SECONDS)).isNull();

        await(() -> cache.policy().getIfPresentQuietly("k") == null);
        assertThat(cache.get("k")).as("the store kept its value").isEqualTo("v1");
        assertThat(loads).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.REFRESH, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_refresh_of_a_key_not_held_finding_nothing_whose_removal_fails_answers_absent() throws Exception {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        plain().put("k", "stored");
        DistributedLoadingCache<String, String> cache = loading(key -> null);
        faults.failNextWrites(InternalStoreGuard.ATTEMPTS, false); // every attempt of the tombstone's write

        assertThat(cache.refresh("k").get(5, TimeUnit.SECONDS)).isNull();

        assertThat(cache.policy().getIfPresentQuietly("k")).isNull();
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).as("the store kept its value")
                .isEqualTo("stored");
    }

    @Test
    @Covers(operations = Operation.REFRESH, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void refreshAfterWrite_with_the_store_down_holds_the_source_value_and_calls_the_source_once() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        AtomicLong nanos = new AtomicLong();
        AtomicInteger loads = new AtomicInteger();
        DistributedLoadingCache<String, String> cache = builder(LONG)
                .withCaffeine(caffeine -> caffeine.ticker(nanos::get).refreshAfterWrite(Duration.ofMinutes(1)))
                .build(key -> "v" + loads.incrementAndGet());
        closeables.add(cache);
        assertThat(cache.get("k")).isEqualTo("v1");
        faults.setDown(true);
        nanos.addAndGet(TimeUnit.MINUTES.toNanos(2));

        await(() -> "v2".equals(cache.get("k"))); // the first read starts the refresh
        for (int i = 0; i < 10; i++) {
            assertThat(cache.get("k")).isEqualTo("v2");
        }
        // a failed refresh would keep the old value with its timer: every read would call the source again
        assertThat(loads).as("the refreshed value's timer starts over").hasValue(2);
        faults.setDown(false);
    }

    // guards the core's Loader, which has no bulk path (it does not override asyncLoadAll): should Caffeine ever
    // refresh in bulk, this fails, and the Loader needs a tested bulk path to follow it
    @Test
    @Covers(operations = Operation.REFRESH)
    void caffeine_refreshes_key_by_key_and_never_through_the_bulk_loader() throws Exception {
        AtomicInteger bulkLoads = new AtomicInteger();
        List<String> reloaded = Collections.synchronizedList(new ArrayList<>());
        AsyncLoadingCache<String, String> caffeine = Caffeine.newBuilder().executor(Runnable::run)
                .buildAsync(new AsyncCacheLoader<>() {
                    @Override
                    public CompletableFuture<String> asyncLoad(String key, Executor executor) {
                        return CompletableFuture.completedFuture("loaded");
                    }

                    @Override
                    public CompletableFuture<Map<String, String>> asyncLoadAll(Set<? extends String> keys,
                                                                              Executor executor) {
                        bulkLoads.incrementAndGet();
                        Map<String, String> loaded = new HashMap<>();
                        keys.forEach(key -> loaded.put(key, "bulk"));
                        return CompletableFuture.completedFuture(loaded);
                    }

                    @Override
                    public CompletableFuture<String> asyncReload(String key, String oldValue, Executor executor) {
                        reloaded.add(key);
                        return CompletableFuture.completedFuture("reloaded");
                    }
                });
        caffeine.synchronous().putAll(Map.of("a", "1", "b", "2"));

        assertThat(caffeine.synchronous().refreshAll(List.of("a", "b", "absent")).get(5, TimeUnit.SECONDS))
                .containsOnly(Map.entry("a", "reloaded"), Map.entry("b", "reloaded"), Map.entry("absent", "loaded"));
        assertThat(bulkLoads).hasValue(0);
        assertThat(reloaded).containsExactlyInAnyOrder("a", "b");
    }

    // lifecycle

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE})
    void after_close_every_operation_but_the_reads_of_metrics_throws_and_the_adapter_can_be_used_again() {
        Adapter<String, String> adapter = adapter();
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10)).build();
        cache.put("k", "v");

        DistributedCaffeine<String, String> second = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10));
        assertThatThrownBy(second::build).isInstanceOf(IllegalStateException.class).hasMessageContaining("adapter");

        cache.close();
        cache.close();

        assertThatThrownBy(() -> cache.getIfPresent("k")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(cache::asMap).isInstanceOf(IllegalStateException.class);
        // the policy itself answers (below), its methods check
        Policy<String, String> policy = cache.policy();
        assertThatThrownBy(policy::eviction).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> policy.getIfPresentQuietly("k")).isInstanceOf(IllegalStateException.class);
        // what metrics read on every scrape answers, as long as a registry holds the cache
        assertThat(cache.estimatedSize()).isZero();
        assertThat(cache.stats()).isNotNull();
        assertThat(policy.isRecordingStats()).isFalse();
        assertThat(cache.distributedStats()).isEqualTo(DistributedStats.empty());
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.CLOSED);
        DistributedCache<String, String> again = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10)).build();
        closeables.add(again);
        assertThat(again.getIfPresent("k")).isEqualTo("v");
    }

    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_failing_store_fails_the_build_and_releases_the_adapter() {
        // the in-memory store's faults: skipped on a real database before anything is set up
        InMemoryDatabase faults = backend.faults();
        faults.setDown(true);
        Adapter<String, String> failing = settings -> {
            throw new StoreException("unreachable", false);
        };

        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(failing)
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10));
        assertThatThrownBy(builder::build).isInstanceOf(StoreException.class);
        faults.setDown(false);
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter())
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(10)).build();
        closeables.add(cache);
    }

    @Test
    @Covers(operations = Operation.READ)
    void store_get_returns_value_and_age_without_filling_the_local_level() {
        plain().put("k", "v");
        DistributedCache<String, String> cache = plain();

        StoredValue<String> stored = cache.distributedPolicy().store().get("k");

        assertThat(requireNonNull(stored).value()).isEqualTo("v");
        assertThat(stored.age()).isLessThan(Duration.ofSeconds(5));
        assertThat(cache.estimatedSize()).isZero();
        assertThat(cache.distributedPolicy().store().getAll(List.of("k", "missing"))).containsOnlyKeys("k");
    }

    // a message of the control row received before a gap may come after it (ChangeListener), with the version of an
    // invalidateAll that a failover lost, above those of the new server: the ones after it still count (the review,
    // 2026-12-24)
    @Test
    @Covers(operations = {Operation.INVALIDATE_ALL, Operation.APPLY_MESSAGE})
    void an_invalidateAll_below_one_told_late_after_a_gap_still_counts() {
        AtomicReference<ChangeListener> listener = new AtomicReference<>();
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.MONGODB);
        Adapter<String, String> listening = settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public ChangeSubscription subscribe(ChangeListener told) {
                listener.set(told);
                return super.subscribe(told);
            }
        };
        List<DistributedCache<String, String>> caches = new ArrayList<>();
        Adapter<String, String> plain = settings -> database.openStore("cache");
        for (Adapter<String, String> adapter : List.of(listening, plain)) {
            DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withCaffeine(CaffeineConfigurer::recordStats).build();
            closeables.add(cache);
            caches.add(cache);
        }
        DistributedCache<String, String> holder = caches.get(0);
        long lost = (System.currentTimeMillis() - 1_577_836_800_000L + 30_000) << 20; // half a minute ahead
        // before the late message: a write after it would tell the other instance's clock of its version
        holder.put("k", "v");
        long applied = holder.distributedStats().invalidatedAllMessageCount();
        requireNonNull(listener.get()).onGap();
        listener.get().onChanges(List.of(new Change(Change.Kind.WRITTEN, Store.CONTROL_HASH, lost)));
        await(() -> holder.distributedStats().invalidatedAllMessageCount() > applied);
        pause(300); // the passes it started done, which would check the copy after the next invalidateAll
        assertThat(holder.getIfPresent("k")).isEqualTo("v");

        caches.get(1).invalidateAll();

        await(() -> holder.getIfPresent("k") == null);
    }

    // a load in flight for a key the store holds may only be reading it: containsKey asks the store, as getIfPresent
    // does, instead of denying the key (the review, 2026-12-24)
    @Test
    @Covers(operations = {Operation.READ, Operation.LOAD})
    @SuppressWarnings("java:S5838") // containsKey is the point, not the shorter assertion
    void containsKey_of_a_key_being_read_answers_from_the_store() throws Exception {
        InMemoryDatabase database = new InMemoryDatabase();
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        AtomicBoolean holding = new AtomicBoolean();
        Adapter<String, String> slow = settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                if (holding.compareAndSet(true, false)) {
                    reading.countDown();
                    try {
                        assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                }
                return super.read(hashes, maxAge);
            }
        };
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(offered(slow))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .build();
        closeables.add(cache);
        cache.put("k", "v");
        ((InternalDistributedCache<String, String>) cache).core.l1().synchronous().invalidateAll();
        holding.set(true);
        CompletableFuture<String> load = CompletableFuture.supplyAsync(() -> cache.get("k", key -> "loaded"));
        assertThat(reading.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(cache.asMap().containsKey("k")).isTrue();
        go.countDown();
        assertThat(load.get(10, TimeUnit.SECONDS)).isEqualTo("v");
    }

    // a store that delegates everything, its change feed and its scan too, for wrapping single methods in tests;
    // offered as an adapter would (offered), so that a delegate without a feed is polled through the wrapper
    static class DelegatingStore extends StorageOnlyStore implements ChangeFeed, ChangeScan {

        private final Store delegate;

        DelegatingStore(Store delegate) {
            super(delegate);
            this.delegate = delegate;
        }

        @Override
        public ChangeSubscription subscribe(
                ChangeListener listener) {
            return ((ChangeFeed) delegate).subscribe(listener);
        }

        @Override
        public List<Change> changedWithin(Duration within) {
            return ((ChangeScan) delegate).changedWithin(within);
        }

        @Override
        public void announce(Collection<String> hashes) {
            ((ChangeScan) delegate).announce(hashes);
        }
    }

    // the adapter offering its stores as the store they wrap can serve: a DelegatingStore over a store without a feed
    // (a polled profile, StoreProfile.Changes.SCAN) as storage and scan only, so that the core polls it through the
    // wrapper; anything else as it is
    static <K, V> Adapter<K, V> offered(Adapter<K, V> adapter) {
        return settings -> {
            Store store = adapter.createStore(settings);
            return store instanceof DelegatingStore wrapper && !(wrapper.delegate instanceof ChangeFeed)
                    ? new ScanOnlyStore(wrapper) : store;
        };
    }

    // A load of the key completing at any moment while an older value is held: at the n-th time anybody asks whether
    // it is done, for every n. Completed before it was replaced, its newer value stays: it was taken for a load found
    // empty, and replaced, where it completed between two looks at it (found by InternalOverlapTest in one run of
    // several, and by nothing else: the blind-spot measurement, 2026-12-26). And it was replaced where it completed
    // after the last look (found by this test, 2026-12-27). Completing once it was replaced, its owner holds its value
    // again (completeLoad), which this load without an owner leaves out
    @Test
    @Covers(operations = {Operation.LOAD, Operation.WRITE})
    @SuppressWarnings("ReferenceEquality") // whether L1 holds this very future
    void a_load_completing_between_any_two_looks_at_it_keeps_its_newer_value() {
        int asked = 0;
        List<String> lost = new ArrayList<>();
        boolean completed = true;
        for (int at = 0; completed; at++) {
            InMemoryDatabase database = new InMemoryDatabase();
            Adapter<String, String> adapter = settings -> database.openStore("cache");
            DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withDistributionMode(DistributionMode.NONE).build();
            closeables.add(cache);
            InternalCore<String, String> core = ((InternalDistributedCache<String, String>) cache).core;
            InternalKey<String> key = core.wrap("k");
            InternalValue<String> newer = new InternalValue<>("newer", Long.MAX_VALUE >> 1, 0);
            newer.bind(key);
            CompletesWhenAsked load = new CompletesWhenAsked(newer, future -> core.l1().asMap().get(key) == future);
            core.l1().asMap().put(key, load);
            load.left.set(at);

            cache.put("k", "older");

            completed = load.left.get() < 0;
            load.left.set(-1);
            if (load.completedHeld && !"newer".equals(cache.policy().getIfPresentQuietly("k"))) {
                lost.add("completed at look " + at);
            }
            asked = at;
        }
        assertThat(asked).as("looks").isGreaterThan(2);
        assertThat(lost).isEmpty();
    }

    // A copy replaced by another outdated one at any moment of an invalidate: at the n-th time anybody asks whether its
    // future is done, for every n. None of them stays (the mutation sweep, 2026-12-28)
    @Test
    @Covers(operations = {Operation.INVALIDATE, Operation.WRITE})
    void an_invalidate_leaves_no_outdated_copy_put_in_place_of_the_one_it_found() {
        int asked = 0;
        List<String> left = new ArrayList<>();
        boolean replaced = true;
        for (int at = 0; replaced; at++) {
            InMemoryDatabase database = new InMemoryDatabase();
            DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(
                            (Adapter<String, String>) settings -> database.openStore("cache"))
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withDistributionMode(DistributionMode.NONE).build();
            closeables.add(cache);
            InternalCore<String, String> core = ((InternalDistributedCache<String, String>) cache).core;
            InternalKey<String> key = core.wrap("k");
            cache.put("k", "outdated");
            InternalValue<String> outdated = requireNonNull(core.l1().synchronous().getIfPresent(key));
            cache.put("k", "outdated too");
            CompletableFuture<InternalValue<String>> other = requireNonNull(core.l1().asMap().get(key));
            AtomicInteger looks = new AtomicInteger(Integer.MAX_VALUE);
            CompletableFuture<InternalValue<String>> held = new CompletableFuture<>() {
                @Override
                public boolean isDone() {
                    boolean done = super.isDone();
                    if (looks.getAndDecrement() == 0) {
                        core.l1().asMap().replace(key, this, other);
                    }
                    return done;
                }
            };
            held.complete(outdated);
            core.l1().asMap().put(key, held);
            looks.set(at);

            cache.invalidate("k");

            replaced = looks.get() < 0;
            looks.set(-1);
            String remains = cache.policy().getIfPresentQuietly("k");
            if (remains != null) {
                left.add("replaced at look " + at + ": " + remains);
            }
            asked = at;
        }
        assertThat(asked).as("looks").isGreaterThan(1);
        assertThat(left).isEmpty();
    }

    // a refresh of a key not held writes over a put here that is in the store and not yet in L1, and the put holds its
    // value before the refresh has its answer: dropped then. Without distribution, no message would ever tell it is
    // outdated (the mutation sweep, 2026-12-28)
    @Test
    @Covers(operations = {Operation.REFRESH, Operation.WRITE})
    void a_put_a_refresh_wrote_over_before_it_was_held_is_not_held() {
        InMemoryDatabase database = new InMemoryDatabase();
        CountDownLatch putStored = new CountDownLatch(1);
        CountDownLatch refreshStored = new CountDownLatch(1);
        CountDownLatch putHeld = new CountDownLatch(1);
        AtomicInteger writes = new AtomicInteger();
        Adapter<String, String> adapter = settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public WriteResult write(Collection<Write> written) {
                WriteResult result = super.write(written);
                int nth = writes.incrementAndGet();
                if (nth == 1) {
                    putStored.countDown();
                    awaitQuietly(refreshStored);
                } else if (nth == 2) {
                    refreshStored.countDown();
                    awaitQuietly(putHeld);
                }
                return result;
            }
        };
        DistributedLoadingCache<String, String> cache = DistributedCaffeine.newBuilder(offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE).build(key -> "refreshed");
        closeables.add(cache);
        CompletableFuture<Void> put = CompletableFuture.runAsync(() -> cache.put("k", "put"));
        awaitQuietly(putStored);

        CompletableFuture<String> refresh = cache.refresh("k");
        assertThat(put).succeedsWithin(Duration.ofSeconds(10));
        putHeld.countDown();

        assertThat(refresh).succeedsWithin(Duration.ofSeconds(10)).isEqualTo("refreshed");
        assertThat(cache.getIfPresent("k")).isEqualTo("refreshed");
    }

    // a load's future that completes when it is asked for the n-th time whether it is done, after answering no
    private static final class CompletesWhenAsked extends CompletableFuture<InternalValue<String>> {

        final AtomicInteger left = new AtomicInteger(Integer.MAX_VALUE);
        private final InternalValue<String> value;
        private final Predicate<CompletableFuture<InternalValue<String>>> held;
        private boolean completedHeld;

        CompletesWhenAsked(InternalValue<String> value, Predicate<CompletableFuture<InternalValue<String>>> held) {
            this.value = value;
            this.held = held;
        }

        @Override
        public boolean isDone() {
            boolean done = super.isDone();
            if (!done && left.getAndDecrement() == 0) {
                completedHeld = held.test(this);
                complete(value);
            }
            return done;
        }
    }
}
