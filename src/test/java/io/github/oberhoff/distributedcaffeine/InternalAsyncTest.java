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

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest.DelegatingStore;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.LogCapture;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The asynchronous caches: hits answered at once, misses loaded on the store executor with the user's code on
 * Caffeine's executor, put(key, future), the asynchronous loader, the future-valued asMap(), and the shared core with
 * synchronous().
 *
 * @author Andreas Oberhoff
 */
@Covers(operations = {Operation.ASYNC, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH})
@Timeout(30)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
class InternalAsyncTest {

    private static final Duration LONG = Duration.ofHours(1);

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final List<AutoCloseable> closeables = new ArrayList<>();
    private final ExecutorService userExecutor = Executors.newFixedThreadPool(4, runnable -> {
        Thread thread = new Thread(runnable, "user-executor");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void tearDown() throws Exception {
        database.resumeDelivery();
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        userExecutor.shutdownNow();
    }

    private DistributedCaffeine<String, String> builder(Function<Store, Store> wrapping) {
        return builder(database, wrapping);
    }

    private DistributedCaffeine<String, String> builder(InMemoryDatabase on, Function<Store, Store> wrapping) {
        Adapter<String, String> adapter = settings -> wrapping.apply(on.openStore("cache"));
        return DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withCaffeine(caffeine -> caffeine.executor(userExecutor))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000));
    }

    private DistributedAsyncCache<String, String> cache() {
        return track(builder(Function.identity()).buildAsync());
    }

    private DistributedAsyncLoadingCache<String, String> loading(AsyncCacheLoader<String, String> loader) {
        return track(builder(Function.identity()).buildAsync(loader));
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    // the value this instance holds for "k"
    private static @Nullable String held(DistributedAsyncCache<String, String> cache) {
        InternalCore<String, String> core = ((InternalDistributedAsyncCache<String, String>) cache).core;
        CompletableFuture<InternalValue<String>> future = core.l1().asMap().get(core.wrap("k"));
        InternalValue<String> value = future == null || !future.isDone() || future.isCompletedExceptionally() ? null
                : future.join();
        return value == null ? null : value.value();
    }

    private static @Nullable String stored(DistributedAsyncCache<String, String> cache, String key) {
        StoredValue<String> stored = cache.distributedPolicy().store().get(key);
        return stored == null ? null : stored.value();
    }

    static InternalCore<String, String> core(DistributedAsyncCache<String, String> cache) {
        return ((InternalDistributedAsyncCache<String, String>) cache).core;
    }

    // close()'s contract for the asynchronous cache: every operation throws afterwards, also through its map view and
    // that view's iterators (one taken before the close as well), as InternalCoreTest checks for the synchronous one
    @Test
    @Covers(operations = Operation.READ)
    // each method itself is the point, a future as the map's value too
    @SuppressWarnings({"ResultOfMethodCallIgnored", "RedundantCollectionOperation", "UndefinedEquals"})
    void every_operation_of_a_closed_asynchronous_cache_throws() {
        DistributedAsyncLoadingCache<String, String> cache = loading((key, executor) ->
                CompletableFuture.completedFuture("loaded"));
        cache.put("k", CompletableFuture.completedFuture("v"));
        ConcurrentMap<String, CompletableFuture<String>> map = cache.asMap();
        Iterator<String> keysBefore = map.keySet().iterator();
        cache.close();

        Map<String, ThrowingCallable> operations = new LinkedHashMap<>();
        operations.put("getIfPresent", () -> cache.getIfPresent("k"));
        operations.put("get", () -> cache.get("k"));
        operations.put("get with a function", () -> cache.get("k", key -> "v"));
        operations.put("getAll", () -> cache.getAll(List.of("k")));
        operations.put("put", () -> cache.put("k", CompletableFuture.completedFuture("w")));
        operations.put("asMap", cache::asMap);
        operations.put("synchronous getIfPresent", () -> cache.synchronous().getIfPresent("k"));
        operations.put("asMap isEmpty", map::isEmpty);
        operations.put("asMap size", map::size);
        operations.put("asMap containsKey", () -> map.containsKey("k"));
        operations.put("asMap containsValue", () -> map.containsValue(CompletableFuture.completedFuture("v")));
        operations.put("asMap get", () -> map.get("k"));
        operations.put("asMap put", () -> map.put("k", CompletableFuture.completedFuture("w")));
        operations.put("asMap putIfAbsent", () -> map.putIfAbsent("k", CompletableFuture.completedFuture("w")));
        operations.put("asMap remove", () -> map.remove("k"));
        operations.put("asMap replace", () -> map.replace("k", CompletableFuture.completedFuture("w")));
        operations.put("asMap clear", map::clear);
        operations.put("keySet iterator", () -> map.keySet().iterator());
        operations.put("keySet iterator taken before", keysBefore::hasNext);
        operations.put("keySet contains", () -> map.keySet().contains("k"));
        operations.put("values iterator", () -> map.values().iterator());
        operations.put("entrySet iterator", () -> map.entrySet().iterator());
        List<String> notThrowing = new ArrayList<>();
        operations.forEach((name, operation) -> {
            if (!(catchThrowable(operation) instanceof IllegalStateException)) {
                notThrowing.add(name);
            }
        });

        assertThat(notThrowing).as("operations not refused after close").isEmpty();
    }

    // the store's view, as for a synchronous cache: the same distributed policy

    @Test
    void an_asynchronous_cache_streams_and_counts_the_stores_values() throws Exception {
        DistributedAsyncCache<String, String> writer = cache();
        DistributedAsyncCache<String, String> reader = cache();
        writer.synchronous().put("a", "1");
        writer.put("b", CompletableFuture.completedFuture("2"));
        assertThat(get(writer.get("b", key -> "loaded"))).isEqualTo("2");

        Map<String, String> scanned = new HashMap<>();
        reader.distributedPolicy().store().entries()
                .forEach(entry -> scanned.put(entry.getKey(), entry.getValue().value()));

        assertThat(scanned).isEqualTo(Map.of("a", "1", "b", "2"));
        await(() -> reader.distributedPolicy().store().estimatedSize().equals(OptionalLong.of(2)));
        assertThat(reader.synchronous().estimatedSize()).as("nothing kept").isZero();
    }

    // the reservation registry: empty whenever nothing runs, or it would grow without bound

    @Test
    void a_future_put_that_never_completes_reserves_nothing() {
        DistributedAsyncCache<String, String> cache = cache();

        cache.put("k", new CompletableFuture<>());

        assertThat(core(cache).reservedKeys()).isZero();
    }

    // as in Caffeine: a put whose future is pending is undone by a removal before it completes, its value seen only by
    // a reader that took the future before. Written once it completed, the value came back after the removal, here
    // and on every instance (the audit by bug class, 2026-12-14, candidate A: "a pending AsyncCache.put writes after a
    // later local invalidate, invalidateAll or put")
    @ParameterizedTest
    @ValueSource(strings = {"invalidate", "invalidateAll", "put"})
    void a_pending_put_overtaken_here_before_its_future_completes_writes_nothing(String overtaking) throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        DistributedAsyncCache<String, String> other = cache();
        CompletableFuture<String> pending = new CompletableFuture<>();
        cache.put("k", pending);
        CompletableFuture<@Nullable String> reader = cache.getIfPresent("k");
        switch (overtaking) {
            case "invalidate" -> cache.synchronous().invalidate("k");
            case "invalidateAll" -> cache.synchronous().invalidateAll();
            case "put" -> cache.synchronous().put("k", "later");
            default -> throw new IllegalArgumentException(overtaking);
        }

        pending.complete("pending");

        assertThat(get(reader)).as("a reader of the future before gets its value").isEqualTo("pending");
        await(() -> core(cache).reservedKeys() == 0);
        String expected = overtaking.equals("put") ? "later" : null;
        assertThat(stored(cache, "k")).isEqualTo(expected);
        assertThat(get(cache.getIfPresent("k"))).isEqualTo(expected);
        assertThat(get(other.getIfPresent("k"))).isEqualTo(expected);
    }

    // as above, the future completing while the removal is halfway: its write applied, its copy not yet dropped (the
    // fresh audit, 2026-12-23). The put's write, made then, came after the removal's and stood, here and everywhere
    @ParameterizedTest
    @ValueSource(strings = {"invalidate", "invalidateAll", "put"})
    @Timeout(30)
    @Covers(operations = {Operation.ASYNC, Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.WRITE})
    void a_pending_put_completing_while_a_removal_here_is_halfway_writes_nothing(String overtaking) throws Exception {
        CountDownLatch applied = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        AtomicBoolean holding = new AtomicBoolean(true);
        DistributedAsyncCache<String, String> cache = track(builder(store -> new DelegatingStore(store) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                WriteResult result = super.write(writes);
                // the removal's write only, held once applied
                if (Thread.currentThread().getName().equals("removal") && holding.compareAndSet(true, false)) {
                    applied.countDown();
                    awaitQuietly(go);
                }
                return result;
            }
        }).buildAsync());
        DistributedAsyncCache<String, String> other = cache();
        CompletableFuture<String> pending = new CompletableFuture<>();
        cache.put("k", pending);
        CompletableFuture<@Nullable String> reader = cache.getIfPresent("k");
        CompletableFuture<Void> removal = CompletableFuture.runAsync(() -> {
            switch (overtaking) {
                case "invalidate" -> cache.synchronous().invalidate("k");
                case "invalidateAll" -> cache.synchronous().invalidateAll();
                case "put" -> cache.synchronous().put("k", "later");
                default -> throw new IllegalArgumentException(overtaking);
            }
        }, runnable -> new Thread(runnable, "removal").start());
        assertThat(applied.await(10, TimeUnit.SECONDS)).isTrue();

        pending.complete("pending");
        // completed once its write ran or was skipped; a write waiting for the paused removal to end does not complete
        // it, so the wait is bounded (the paused removal still holds its reservation, and invalidateAll its lock)
        try {
            reader.get(1, TimeUnit.SECONDS);
        } catch (TimeoutException waitingForTheRemoval) {
            // the put's write waits for the removal: nothing to see before it ends
        }
        go.countDown();
        removal.get(10, TimeUnit.SECONDS);
        await(() -> core(cache).reservedKeys() == 0);

        String expected = overtaking.equals("put") ? "later" : null;
        assertThat(stored(cache, "k")).isEqualTo(expected);
        assertThat(get(cache.getIfPresent("k"))).isEqualTo(expected);
        assertThat(get(other.getIfPresent("k"))).isEqualTo(expected);
    }

    // the synchronous reads of a key whose put is pending answer as Caffeine's: from the put's future, its value once
    // completed and nothing before, never the value the put replaced, which the store holds until the put's write ran
    // (the fresh audit, 2026-12-23: getIfPresent, getAllPresent, asMap().get and containsKey read it through the store)
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Covers(operations = {Operation.ASYNC, Operation.READ})
    @SuppressWarnings("java:S5838") // each read method is the point, not the shorter assertion
    void the_synchronous_reads_of_a_pending_put_answer_from_its_future_never_the_value_it_replaced(boolean completed) {
        List<Runnable> held = new CopyOnWriteArrayList<>();
        AtomicBoolean holding = new AtomicBoolean();
        Executor storeExecutor = task -> {
            if (holding.get()) {
                held.add(task);
            } else {
                userExecutor.execute(task);
            }
        };
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(storeExecutor)).buildAsync());
        cache.synchronous().put("k", "before");
        cache.synchronous().put("absent before", "x");
        cache.synchronous().invalidate("absent before");
        holding.set(true);
        CompletableFuture<String> value = completed ? CompletableFuture.completedFuture("after")
                : new CompletableFuture<>();
        cache.put("k", value);
        cache.put("absent before", value);

        String expected = completed ? "after" : null;
        assertThat(stored(cache, "k")).as("the put's write held back").isEqualTo("before");
        assertThat(cache.synchronous().getIfPresent("k")).isEqualTo(expected);
        assertThat(cache.synchronous().asMap().get("k")).isEqualTo(expected);
        assertThat(cache.synchronous().asMap().containsKey("k")).isEqualTo(completed);
        assertThat(cache.synchronous().asMap().containsKey("absent before")).isEqualTo(completed);
        assertThat(cache.synchronous().getAllPresent(List.of("k", "absent before")))
                .isEqualTo(completed ? Map.of("k", "after", "absent before", "after") : Map.of());

        value.complete("after");
        holding.set(false);
        held.forEach(userExecutor::execute);
        await(() -> core(cache).reservedKeys() == 0 && "after".equals(stored(cache, "k")));
        assertThat(cache.synchronous().getIfPresent("k")).isEqualTo("after");
    }

    // the asynchronous map's parity with Caffeine's (the fresh audit, 2026-12-23): its entry set looks quietly, put
    // reports no replacement where Caffeine reports none, and a future completing with null or failing is taken by
    // putIfAbsent and replace as Caffeine takes it, not thrown
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.READ})
    @SuppressWarnings("java:S5838") // the entry set's own contains is the point, not the shorter assertion
    void the_asynchronous_maps_entry_set_looks_quietly() {
        AtomicInteger reads = new AtomicInteger();
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withCaffeine(caffeine -> caffeine.expireAfter(new Expiry<>() {
                    @Override
                    public long expireAfterCreate(String key, String value, long currentTime) {
                        return Long.MAX_VALUE;
                    }

                    @Override
                    public long expireAfterUpdate(String key, String value, long currentTime, long currentDuration) {
                        return currentDuration;
                    }

                    @Override
                    public long expireAfterRead(String key, String value, long currentTime, long currentDuration) {
                        reads.incrementAndGet();
                        return currentDuration;
                    }
                })).buildAsync());
        cache.synchronous().put("k", "v");
        int before = reads.get();

        assertThat(cache.asMap().entrySet().contains(Map.entry("k", CompletableFuture.completedFuture("v"))))
                .isTrue();

        assertThat(reads.get() - before).as("reads of the entry").isZero();
    }

    @Test
    @Covers(operations = {Operation.ASYNC, Operation.WRITE})
    void the_asynchronous_maps_put_of_a_key_held_elsewhere_reports_no_replacement() throws Exception {
        List<RemovalCause> causes = new CopyOnWriteArrayList<>();
        DistributedAsyncCache<String, String> other = cache();
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withCaffeine(caffeine -> caffeine.removalListener((key, value, cause) -> causes.add(cause)))
                .buildAsync());
        other.synchronous().put("k", "before");

        CompletableFuture<String> previous = cache.asMap().put("k", CompletableFuture.completedFuture("after"));

        assertThat(get(requireNonNull(previous))).as("the previous value, from the store").isEqualTo("before");
        await(() -> core(cache).reservedKeys() == 0 && "after".equals(stored(cache, "k")));
        // the listener runs on the user's executor: a moment for an event to arrive
        pause(200);
        assertThat(causes).as("as plain Caffeine: no entry was held here to replace").isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Covers(operations = {Operation.ASYNC, Operation.WRITE})
    void the_asynchronous_maps_conditional_puts_take_a_future_of_nothing_as_caffeine(boolean failed) throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        CompletableFuture<String> nothing = failed ? CompletableFuture.failedFuture(new IllegalStateException("x"))
                : CompletableFuture.completedFuture(null);

        assertThat(cache.asMap().putIfAbsent("absent", nothing)).isNull();
        assertThat(cache.synchronous().getIfPresent("absent")).isNull();
        cache.synchronous().put("k", "v");
        assertThat(get(requireNonNull(cache.asMap().putIfAbsent("k", nothing)))).isEqualTo("v");
        assertThat(get(requireNonNull(cache.asMap().replace("k", nothing)))).as("the value replaced").isEqualTo("v");
        assertThat(cache.synchronous().getIfPresent("k")).as("removed, as Caffeine removes it").isNull();
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // as above for a future completed when put, removed before its write ran: no load counted, as Caffeine counts
    // none for a future completed when put
    @Test
    void a_completed_put_overtaken_before_its_write_counts_no_load() {
        List<Runnable> held = new CopyOnWriteArrayList<>();
        AtomicBoolean holding = new AtomicBoolean();
        Executor storeExecutor = task -> {
            if (holding.get()) {
                held.add(task);
            } else {
                userExecutor.execute(task);
            }
        };
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withStore(store -> store.withExecutor(storeExecutor)).buildAsync());
        holding.set(true);
        cache.put("k", CompletableFuture.completedFuture("v"));
        cache.synchronous().invalidate("k");
        holding.set(false);
        held.forEach(userExecutor::execute);

        await(() -> core(cache).reservedKeys() == 0 && !cache.synchronous().asMap().containsKey("k"));
        assertThat(stored(cache, "k")).isNull();
        assertThat(cache.synchronous().stats().loadCount()).isZero();
    }

    // a put whose write fails counts one load failure and no success, also for a future completed when put, as
    // Caffeine counts one for a future already failed when put: the value is absent, as everywhere (the audit by bug
    // class, 2026-12-14, candidate A: "a completed future's failed put records a load failure", not a gap)
    @Test
    @Covers(operations = Operation.ASYNC, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_put_whose_write_fails_counts_one_load_failure_as_caffeine_counts_a_failed_future() {
        AsyncCache<String, String> plain = Caffeine.newBuilder().executor(Runnable::run).recordStats().buildAsync();
        plain.put("k", CompletableFuture.failedFuture(new IllegalStateException("failed")));
        DistributedAsyncCache<String, String> cache = track(builder(store -> new DelegatingStore(store) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                throw new StoreException("the store refuses the write", false);
            }
        }).withCaffeine(CaffeineConfigurer::recordStats).buildAsync());

        cache.put("k", CompletableFuture.completedFuture("v"));

        await(() -> core(cache).reservedKeys() == 0 && cache.synchronous().stats().loadFailureCount() > 0);
        assertThat(cache.synchronous().getIfPresent("k")).isNull();
        CacheStats expected = plain.synchronous().stats();
        assertThat(expected.loadFailureCount()).isOne();
        assertThat(cache.synchronous().stats().loadFailureCount()).isEqualTo(expected.loadFailureCount());
        assertThat(cache.synchronous().stats().loadSuccessCount()).isEqualTo(expected.loadSuccessCount()).isZero();
    }

    @Test
    void a_store_executor_refusing_tasks_leaks_no_reservation() {
        AtomicBoolean refusing = new AtomicBoolean();
        Executor storeExecutor = task -> {
            if (refusing.get()) {
                throw new RejectedExecutionException("refusing");
            }
            userExecutor.execute(task);
        };
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(storeExecutor)).buildAsync());
        CompletableFuture<String> value = new CompletableFuture<>();
        cache.put("k", value);

        refusing.set(true);
        value.complete("v");

        // reserved only once the write runs, so no reservation says nothing until the store has the value
        await(() -> stored(cache, "k") != null && core(cache).reservedKeys() == 0);
        assertThat(stored(cache, "k")).as("written on a thread of its own").isEqualTo("v");
        assertThat(core(cache).reservedKeys()).isZero();
        refusing.set(false);
    }

    // a refresh's store steps after an asynchronous loader's answer run on the store executor, as every store call of
    // the core: they ran in the thread completing the loader's future, Caffeine's common pool by default, blocking it
    // on the store (found 2026-12-14 by the review of the paths running in the caller or under Caffeine's lock)
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.REFRESH})
    void a_refresh_writes_on_the_store_executor_not_on_the_loaders_thread() throws Exception {
        List<String> writers = new java.util.concurrent.CopyOnWriteArrayList<>();
        ExecutorService loaderThread = Executors.newSingleThreadExecutor(task -> new Thread(task, "the loader's"));
        try {
            DistributedAsyncLoadingCache<String, String> cache = track(builder(store ->
                    new InternalCoreTest.DelegatingStore(store) {
                        @Override
                        public io.github.oberhoff.distributedcaffeine.spi.WriteResult write(
                                java.util.Collection<io.github.oberhoff.distributedcaffeine.spi.Write> writes) {
                            writers.add(Thread.currentThread().getName());
                            return super.write(writes);
                        }
                    }).buildAsync((key, executor) -> CompletableFuture.supplyAsync(() -> {
                        pause(50); // answering after the core attached its next step
                        return "loaded";
                    }, loaderThread)));

            assertThat(cache.synchronous().refresh("k").get(5, TimeUnit.SECONDS)).isEqualTo("loaded");

            assertThat(writers).isNotEmpty().noneMatch("the loader's"::equals);
        } finally {
            loaderThread.shutdown();
        }
    }

    // the steps after the source's answer hop back to the store executor; one shut down by its owner meanwhile refused
    // the hop, which CompletableFuture throws into the thread completing the source's future, and the load's future in
    // L1 never completed: every reader of the key waited for good (found 2026-12-14 by the review of the paths running
    // in the caller or under Caffeine's lock). They hop as every task of the core goes there, on a thread of its own
    @Test
    @Covers(operations = Operation.ASYNC, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void a_load_whose_store_executor_was_shut_down_meanwhile_still_completes() throws Exception {
        ExecutorService storeExecutor = Executors.newSingleThreadExecutor();
        CompletableFuture<String> source = new CompletableFuture<>();
        CountDownLatch asked = new CountDownLatch(1);
        DistributedAsyncLoadingCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(storeExecutor)).buildAsync((key, executor) -> {
                    asked.countDown();
                    return source;
                }));
        CompletableFuture<String> loading = cache.get("k");
        assertThat(asked.await(5, TimeUnit.SECONDS)).isTrue();

        storeExecutor.shutdown();
        try {
            source.complete("v");
        } catch (RejectedExecutionException e) {
            // thrown into this thread by the refused hop: what the test is about, the future then hangs
        }

        assertThat(loading).as("the load completes").succeedsWithin(Duration.ofSeconds(5));
    }

    private static <T extends @Nullable Object> T get(CompletableFuture<T> future) throws Exception {
        return future.get(10, TimeUnit.SECONDS);
    }

    private static void settle() {
        pause(300);
    }

    // reads

    @Test
    void getIfPresent_reads_through_the_store_and_answers_a_miss_with_a_future_of_null() throws Exception {
        DistributedAsyncCache<String, String> writer = cache();
        DistributedAsyncCache<String, String> reader = cache();
        writer.synchronous().put("k", "v");

        assertThat(get(reader.getIfPresent("k"))).isEqualTo("v");
        assertThat(held(reader)).isEqualTo("v");
        CompletableFuture<@Nullable String> miss = reader.getIfPresent("missing");
        assertThat(miss).as("never null: absence is known once the store answered").isNotNull();
        assertThat(get(miss)).isNull();
        assertThat(reader.synchronous().asMap()).doesNotContainKey("missing");
    }

    @Test
    void a_trusted_hit_is_answered_at_once_without_the_store() {
        AtomicInteger reads = new AtomicInteger();
        DistributedAsyncCache<String, String> cache = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                reads.incrementAndGet();
                return super.read(hashes, maxAge);
            }
        }).buildAsync());
        cache.synchronous().put("k", "v");

        CompletableFuture<@Nullable String> hit = cache.get("k", key -> "loaded");
        assertThat(hit).isCompletedWithValue("v");
        assertThat(cache.getIfPresent("k")).isCompletedWithValue("v");
        assertThat(reads).hasValue(0);
    }

    @Test
    void a_slow_load_does_not_block_the_caller_and_runs_once_on_caffeines_executor() throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        List<String> threads = new ArrayList<>();
        Function<String, String> slow = key -> {
            calls.incrementAndGet();
            synchronized (threads) {
                threads.add(Thread.currentThread().getName());
            }
            try {
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "v";
        };

        CompletableFuture<@Nullable String> first = cache.get("k", slow);
        CompletableFuture<@Nullable String> second = cache.get("k", slow);
        assertThat(first).isNotDone();
        assertThat(cache.getIfPresent("k")).as("the load in flight, as in Caffeine").isNotDone();
        release.countDown();

        assertThat(get(first)).isEqualTo("v");
        assertThat(get(second)).isEqualTo("v");
        assertThat(calls).hasValue(1);
        assertThat(threads).containsExactly("user-executor");
        assertThat(stored(cache, "k")).isEqualTo("v");
    }

    @Test
    void an_asynchronous_mapping_function_gets_caffeines_executor() throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        List<Executor> executors = new ArrayList<>();

        String value = get(cache.get("k", (key, executor) -> {
            executors.add(executor);
            return CompletableFuture.supplyAsync(() -> "v", executor);
        }));

        assertThat(value).isEqualTo("v");
        assertThat(executors).containsExactly(userExecutor);
    }

    // the identical instance put again as a completed future replaces nothing to the removal listener, as in Caffeine
    @Test
    void the_identical_value_put_again_is_no_replacement_to_the_listener() {
        List<RemovalCause> caffeineCauses = new CopyOnWriteArrayList<>();
        List<RemovalCause> causes = new CopyOnWriteArrayList<>();
        AsyncCache<String, String> caffeine = Caffeine.newBuilder().executor(Runnable::run)
                .removalListener((String key, String value, RemovalCause cause) -> caffeineCauses.add(cause))
                .buildAsync();
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withCaffeine(c -> c.removalListener(
                        (String key, String value, RemovalCause cause) -> causes.add(cause)))
                .buildAsync());
        String value = "v";
        for (AsyncCache<String, String> side : List.of(caffeine, cache)) {
            side.put("k", CompletableFuture.completedFuture(value));
            await(() -> side.synchronous().policy().getIfPresentQuietly("k") != null);
            side.put("k", CompletableFuture.completedFuture(value));
            side.put("k", CompletableFuture.completedFuture("other"));
            await(() -> "other".equals(side.synchronous().policy().getIfPresentQuietly("k")));
        }

        await(() -> causes.size() >= caffeineCauses.size());
        pause(100);
        assertThat(causes).isEqualTo(caffeineCauses);
    }

    // a completed future put over a completed one is an update to the user's Expiry, told the time the entry had left,
    // as in Caffeine (which updates the entry at once), although the future held here completes after the write
    @Test
    void a_completed_put_over_a_completed_one_is_an_update_to_the_expiry() {
        Expiry<String, String> expiry = new Expiry<>() {
            @Override
            public long expireAfterCreate(String key, String value, long currentTime) {
                return TimeUnit.MINUTES.toNanos(10);
            }

            @Override
            public long expireAfterUpdate(String key, String value, long currentTime, long currentDuration) {
                return currentDuration + TimeUnit.MINUTES.toNanos(1);
            }

            @Override
            public long expireAfterRead(String key, String value, long currentTime, long currentDuration) {
                return currentDuration;
            }
        };
        AsyncCache<String, String> caffeine = Caffeine.newBuilder().expireAfter(expiry).buildAsync();
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withCaffeine(c -> c.expireAfter(expiry)).buildAsync());
        for (AsyncCache<String, String> side : List.of(caffeine, cache)) {
            side.put("k", CompletableFuture.completedFuture("v1"));
            await(() -> side.synchronous().policy().getIfPresentQuietly("k") != null);
            side.put("k", CompletableFuture.completedFuture("v2"));
            await(() -> "v2".equals(side.synchronous().policy().getIfPresentQuietly("k")));
        }

        long expected = caffeine.synchronous().policy().expireVariably().orElseThrow()
                .getExpiresAfter("k", TimeUnit.SECONDS).orElseThrow();
        long actual = cache.synchronous().policy().expireVariably().orElseThrow()
                .getExpiresAfter("k", TimeUnit.SECONDS).orElseThrow();
        assertThat(expected).isBetween(TimeUnit.MINUTES.toSeconds(10), TimeUnit.MINUTES.toSeconds(11));
        assertThat(actual).isCloseTo(expected, within(5L));
    }

    @Test
    // the key set shows what this instance holds, while containsKey asks the store
    @SuppressWarnings("RedundantCollectionOperation")
    void a_failed_load_fails_the_future_with_its_own_exception_and_caches_nothing() {
        DistributedAsyncCache<String, String> cache = cache();
        IllegalStateException failure = new IllegalStateException("source down");

        CompletableFuture<@Nullable String> future =
                cache.get("k", (key, executor) -> CompletableFuture.failedFuture(failure));

        assertThatThrownBy(() -> get(future)).isInstanceOf(ExecutionException.class).hasCause(failure);
        await(() -> !cache.synchronous().asMap().keySet().contains("k"));
        assertThat(stored(cache, "k")).isNull();
    }

    @Test
    void a_load_overtaken_by_a_write_elsewhere_is_not_kept() throws Exception {
        DistributedAsyncCache<String, String> writer = cache();
        DistributedAsyncCache<String, String> loader = cache();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        CompletableFuture<@Nullable String> load = loader.get("k", key -> {
            loading.countDown();
            try {
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "source";
        });
        assertThat(loading.await(5, TimeUnit.SECONDS)).isTrue();
        writer.synchronous().put("k", "newer");
        settle();
        release.countDown();

        assertThat(get(load)).as("its write conflicts: the newer value wins").isEqualTo("newer");
        await(() -> "newer".equals(held(loader)));
    }

    @Test
    void an_untrusted_held_value_is_checked_against_the_store_asynchronously() throws Exception {
        assumeTrue(database.profile().changes() == StoreProfile.Changes.FEED, "interrupts the store's feed");
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        first.synchronous().put("k", "v");
        assertThat(get(second.getIfPresent("k"))).isEqualTo("v");
        database.interruptSubscriptions();
        // the interruption reaches the cache through its delivery queue
        await(() -> second.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
        first.synchronous().invalidate("k");

        assertThat(get(second.getIfPresent("k"))).isNull();
        assertThat(get(second.get("k", key -> "loaded"))).isEqualTo("loaded");
    }

    // a load that finds nothing completes its future in L1 with null, and Caffeine removes that future only after it
    // completed, in a callback on the completing thread; a read in between took it for an answer and skipped the
    // store, so a value written elsewhere while no change arrives went unseen (CI, 2026-12-20, InternalPathParityTest
    // #a_remembered_absence_is_checked_against_the_store_while_changes_stop_arriving). The read here runs in a
    // callback registered after Caffeine's, which a future completing runs before it; the synchronous load and
    // getAllPresent read L1's futures alike
    @ParameterizedTest
    @ValueSource(strings = {"get(key, function)", "synchronous get(key, function)", "synchronous getAllPresent"})
    void a_read_while_a_load_that_found_nothing_is_still_held_reads_the_store(String read) throws Exception {
        DistributedAsyncCache<String, String> reader = cache();
        DistributedAsyncCache<String, String> writer = cache();
        if (database.profile().changes() == StoreProfile.Changes.FEED) {
            database.interruptSubscriptions();
        } else {
            database.setPollsFailing(true);
        }
        await(() -> reader.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
        CompletableFuture<String> nothing = new CompletableFuture<>();
        CompletableFuture<@Nullable String> first = reader.get("k", (key, executor) -> nothing);
        InternalCore<String, String> core = core(reader);
        await(() -> core.l1().asMap().get(core.wrap("k")) != null);
        AtomicReference<CompletableFuture<@Nullable String>> second = new AtomicReference<>();
        CompletableFuture<Void> inWindow = requireNonNull(core.l1().asMap().get(core.wrap("k"))).thenRun(() -> {
            writer.synchronous().put("k", "new");
            second.set(switch (read) {
                case "get(key, function)" -> reader.get("k", key -> null);
                case "synchronous get(key, function)" ->
                        CompletableFuture.completedFuture(reader.synchronous().get("k", key -> null));
                case "synchronous getAllPresent" ->
                        CompletableFuture.completedFuture(reader.synchronous().getAllPresent(List.of("k")).get("k"));
                default -> throw new IllegalArgumentException(read);
            });
        });

        completeWithNull(nothing);

        assertThat(get(first)).isNull();
        get(inWindow);
        assertThat(get(requireNonNull(second.get()))).as("read from the store, not from the load just ended")
                .isEqualTo("new");
    }

    @SuppressWarnings("NullAway") // a mapping function's future completing with null: nothing found
    private static void completeWithNull(CompletableFuture<String> future) {
        future.complete(null);
    }

    @Test
    void a_put_whose_write_fails_leaves_the_key_absent_and_fails_no_reader() throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        CompletableFuture<String> value = new CompletableFuture<>();
        cache.put("k", value);
        CompletableFuture<@Nullable String> reader = cache.getIfPresent("k"); // waits on the put's future
        database.setDown(true);
        try {
            value.complete("v");

            assertThat(get(reader)).as("the write failed, which no reader is to blame for").isNull();
            assertThat(get(cache.getIfPresent("k"))).isNull();
        } finally {
            database.setDown(false);
        }
    }

    @Test
    void getAll_answers_held_keys_at_once_and_loads_the_rest_in_one_call() throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        cache.synchronous().putAll(Map.of("a", "1", "b", "2"));
        List<Set<? extends String>> calls = new ArrayList<>();

        assertThat(cache.getAll(List.of("a", "b"), keys -> {
            calls.add(keys);
            return Map.of();
        })).isCompletedWithValue(Map.of("a", "1", "b", "2"));
        assertThat(calls).isEmpty();

        Map<String, String> all = get(cache.getAll(List.of("a", "c", "d"), keys -> {
            calls.add(Set.copyOf(keys));
            return Map.of("c", "3", "d", "4");
        }));
        assertThat(all).containsExactly(Map.entry("a", "1"), Map.entry("c", "3"), Map.entry("d", "4"));
        assertThat(calls).containsExactly(Set.of("c", "d"));
        assertThat(stored(cache, "d")).isEqualTo("4");
    }

    @Test
    void getAll_checks_untrusted_held_values_instead_of_answering_at_once() throws Exception {
        assumeTrue(database.profile().changes() == StoreProfile.Changes.FEED, "interrupts the store's feed");
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        first.synchronous().putAll(Map.of("a", "1", "b", "2"));
        assertThat(get(second.getAll(List.of("a", "b"), keys -> Map.of()))).hasSize(2);
        database.interruptSubscriptions();
        await(() -> second.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
        first.synchronous().put("a", "changed");

        assertThat(get(second.getAll(List.of("a", "b"), keys -> Map.of())))
                .isEqualTo(Map.of("a", "changed", "b", "2"));
    }

    // non-blocking loads: no store-executor thread waits while the user's future is pending

    // a store executor that counts the tasks running on it
    private static final class CountingExecutor implements Executor {
        private final ExecutorService delegate = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "counted-store");
            thread.setDaemon(true);
            return thread;
        });
        private final AtomicInteger running = new AtomicInteger();

        @Override
        public void execute(Runnable command) {
            delegate.execute(() -> {
                running.incrementAndGet();
                try {
                    command.run();
                } finally {
                    running.decrementAndGet();
                }
            });
        }
    }

    @Test
    void pending_asynchronous_loads_hold_no_store_executor_thread() throws Exception {
        CountingExecutor storeExecutor = new CountingExecutor();
        List<CompletableFuture<String>> sources = new java.util.concurrent.CopyOnWriteArrayList<>();
        DistributedAsyncLoadingCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(storeExecutor))
                .buildAsync((key, executor) -> {
                    CompletableFuture<String> source = new CompletableFuture<>();
                    sources.add(source);
                    return source.thenApply(value -> value + "-" + key);
                }));
        List<CompletableFuture<@Nullable String>> loads = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            loads.add(cache.get("k" + i));
        }

        await(() -> sources.size() == 20);
        // idle once whatever else ran there (the instance's own messages) is done: a pending load holding a thread
        // would keep it from ever being idle
        await(() -> storeExecutor.running.get() == 0);
        assertThat(loads).allMatch(load -> !load.isDone());

        sources.forEach(source -> source.complete("v"));
        for (int i = 0; i < 20; i++) {
            assertThat(get(loads.get(i))).isEqualTo("v-k" + i);
        }
        assertThat(stored(cache, "k7")).as("written after the source answered").isEqualTo("v-k7");
    }

    // a load in flight in the asynchronous map's views, which has no value to compare: removed by its key where the filter
    // takes it, left where a collection cannot name it (the mutation sweep, 2026-12-28)
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.INVALIDATE, Operation.LOAD})
    void a_load_in_flight_is_removed_by_a_filter_and_kept_by_a_collection() {
        CompletableFuture<String> source = new CompletableFuture<>();
        DistributedAsyncLoadingCache<String, String> cache = loading((key, executor) -> source);
        cache.put("held", CompletableFuture.completedFuture("v"));
        await(() -> stored(cache, "held") != null);
        CompletableFuture<@Nullable String> load = cache.get("k");

        List<Map.Entry<String, CompletableFuture<String>>> nothing = List.of();
        assertThat(cache.asMap().entrySet().retainAll(nothing)).as("the held one goes").isTrue();
        assertThat(cache.asMap().keySet()).containsExactly("k");

        assertThat(cache.asMap().entrySet().removeIf(entry -> true)).isTrue();
        assertThat(cache.asMap().keySet()).isEmpty();
        source.complete("loaded");
        assertThat(load).succeedsWithin(Duration.ofSeconds(10));
    }

    // a put whose future L1 lost to an older value meanwhile: its own, newer one is held once written. Without
    // distribution, no message would ever tell the older one is outdated (the mutation sweep, 2026-12-28)
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.WRITE})
    void a_pending_put_replaced_here_by_an_older_value_is_held_once_written() {
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withDistributionMode(DistributionMode.NONE).buildAsync());
        InternalKey<String> key = core(cache).wrap("k");
        cache.synchronous().put("k", "older");
        CompletableFuture<InternalValue<String>> older = requireNonNull(core(cache).l1().asMap().get(key));
        CompletableFuture<String> value = new CompletableFuture<>();
        cache.put("k", value);
        core(cache).l1().asMap().put(key, older);

        value.complete("newer");

        await(() -> "newer".equals(stored(cache, "k")) && core(cache).reservedKeys() == 0);
        assertThat(held(cache)).isEqualTo("newer");
    }

    // a replace by a future not completed is written once it completes, where what it replaces still stands. Hidden
    // meanwhile by an invalidateAll elsewhere, not heard of yet, it does not: the row keeps its version, so only what the
    // read answers tells (the mutation sweep, 2026-12-28)
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC})
    @Covers(operations = Operation.INVALIDATE_ALL, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_replace_by_a_pending_future_gives_way_to_an_invalidate_all_not_heard_of() {
        DistributedAsyncCache<String, String> cache = cache();
        DistributedAsyncCache<String, String> other = cache();
        cache.synchronous().put("k", "old");
        await(() -> database.isIdle() && core(cache).isQuiescent());
        CompletableFuture<String> value = new CompletableFuture<>();
        database.pauseDelivery();
        assertThat(cache.asMap().replace("k", value)).succeedsWithin(Duration.ofSeconds(10)).isEqualTo("old");

        other.synchronous().invalidateAll();
        value.complete("new");

        InternalKey<String> key = core(cache).wrap("k");
        await(() -> {
            CompletableFuture<InternalValue<String>> held = core(cache).l1().asMap().get(key);
            return (held == null || held.isDone()) && core(cache).reservedKeys() == 0;
        });
        assertThat(stored(other, "k")).as("removed by the invalidateAll").isNull();
    }

    // but with the maximum age for the store only, a row the store let go of meanwhile is no removal: written
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC}, seams = Seam.STORE_STATE, faults = Fault.ROW_LOST)
    void a_replace_by_a_pending_future_is_written_where_the_store_let_go_of_the_row(boolean deleted) {
        InMemoryDatabase wall = new InMemoryDatabase(StoreProfile.POSTGRESQL); // whose clock can be moved
        DistributedAsyncCache<String, String> cache = track(DistributedCaffeine.newBuilder(
                        InternalCoreTest.offered((Adapter<String, String>) settings -> wall.openStore("cache")))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireStoreOnlyAfterWrite(LONG)).buildAsync());
        cache.synchronous().put("k", "old");
        CompletableFuture<String> value = new CompletableFuture<>();
        assertThat(cache.asMap().replace("k", value)).succeedsWithin(Duration.ofSeconds(10)).isEqualTo("old");

        if (deleted) {
            wall.evict(core(cache).hashOf("k"));
        } else {
            wall.stepClockForward(LONG.multipliedBy(2));
        }
        value.complete("new");

        await(() -> "new".equals(stored(cache, "k")));
    }

    // a stage on a put's future, attached after the put and so run before the cache's own: a refresh waited for there
    // starts the put's store work itself. Left to the cache's stage, which waits for this one, both waited for good
    @ParameterizedTest
    @ValueSource(strings = {"refresh", "refreshAll", "get", "getAll"})
    @Covers(operations = {Operation.ASYNC, Operation.REFRESH, Operation.READ})
    void a_stage_on_a_pending_puts_future_may_wait_for_the_key(String waiting) {
        DistributedAsyncLoadingCache<String, String> cache = loading((key, executor) ->
                CompletableFuture.completedFuture("loaded"));
        CompletableFuture<String> value = new CompletableFuture<>();
        cache.put("k", value);
        CompletableFuture<@Nullable Object> stage = value.thenApply(completed -> switch (waiting) {
            case "refresh" -> cache.synchronous().refresh("k").join();
            case "refreshAll" -> cache.synchronous().refreshAll(List.of("k")).join();
            case "get" -> cache.get("k").join();
            default -> cache.getAll(List.of("k")).join();
        });

        userExecutor.execute(() -> value.complete("v"));

        assertThat(stage).succeedsWithin(Duration.ofSeconds(10));
    }

    // reads of puts whose futures are not completed: answered with these futures, no thread waiting for one
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.READ})
    void asynchronous_reads_of_pending_puts_hold_no_store_executor_thread() {
        CountingExecutor storeExecutor = new CountingExecutor();
        DistributedAsyncLoadingCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(storeExecutor))
                .buildAsync((key, executor) -> CompletableFuture.completedFuture("loaded")));
        CompletableFuture<String> value = new CompletableFuture<>();
        List<CompletableFuture<?>> reads = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            cache.put("k" + i, value);
            reads.add(cache.get("k" + i));
            reads.add(cache.getIfPresent("k" + i));
            reads.add(cache.getAll(List.of("k" + i)));
        }

        await(() -> storeExecutor.running.get() == 0);
        assertThat(reads).noneMatch(CompletableFuture::isDone);

        value.complete("v");
        assertThat(CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)))
                .succeedsWithin(Duration.ofSeconds(10));
    }

    @Test
    void pending_asynchronous_bulk_loads_and_reloads_hold_no_store_executor_thread() throws Exception {
        CountingExecutor storeExecutor = new CountingExecutor();
        CompletableFuture<Map<String, String>> bulk = new CompletableFuture<>();
        CompletableFuture<String> reload = new CompletableFuture<>();
        DistributedAsyncLoadingCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(storeExecutor))
                .buildAsync(new AsyncCacheLoader<>() {
                    @Override
                    public CompletableFuture<String> asyncLoad(String key, Executor executor) {
                        return CompletableFuture.completedFuture("first");
                    }

                    @Override
                    public CompletableFuture<Map<String, String>> asyncLoadAll(Set<? extends String> keys,
                                                                               Executor executor) {
                        return bulk;
                    }

                    @Override
                    public CompletableFuture<String> asyncReload(String key, String oldValue, Executor executor) {
                        return reload;
                    }
                }));
        assertThat(get(cache.get("r"))).isEqualTo("first");

        CompletableFuture<Map<String, String>> all = cache.getAll(List.of("a", "b"));
        CompletableFuture<@Nullable String> refreshed = cache.synchronous().refresh("r");
        // as above: idle, although the bulk load and the reload are pending
        await(() -> storeExecutor.running.get() == 0);
        assertThat(all).isNotDone();
        assertThat(refreshed).isNotDone();

        bulk.complete(Map.of("a", "1", "b", "2"));
        reload.complete("second");
        assertThat(get(all)).isEqualTo(Map.of("a", "1", "b", "2"));
        assertThat(get(refreshed)).isEqualTo("second");
        assertThat(stored(cache, "b")).isEqualTo("2");
        assertThat(stored(cache, "r")).isEqualTo("second");
    }

    @Test
    void an_asynchronous_load_overtaken_by_an_invalidation_while_its_source_is_pending_loads_again() throws Exception {
        CompletableFuture<String> first = new CompletableFuture<>();
        AtomicInteger calls = new AtomicInteger();
        DistributedAsyncLoadingCache<String, String> cache = loading((key, executor) ->
                calls.incrementAndGet() == 1 ? first : CompletableFuture.completedFuture("fresh"));
        DistributedAsyncCache<String, String> other = cache();

        CompletableFuture<@Nullable String> load = cache.get("k");
        await(() -> calls.get() == 1);
        other.synchronous().invalidate("k");
        first.complete("outdated");

        assertThat(get(load)).as("its write conflicted with the tombstone, the source was asked again")
                .isEqualTo("fresh");
        assertThat(stored(cache, "k")).isEqualTo("fresh");
    }

    // put(key, future)

    @Test
    void put_holds_the_future_at_once_and_writes_the_store_when_it_completes() throws Exception {
        DistributedAsyncCache<String, String> writer = cache();
        DistributedAsyncCache<String, String> reader = cache();
        CompletableFuture<String> value = new CompletableFuture<>();

        writer.put("k", value);
        CompletableFuture<@Nullable String> seen = writer.getIfPresent("k");
        assertThat(seen).as("readers wait on it").isNotDone();
        assertThat(stored(writer, "k")).isNull();

        value.complete("v");
        assertThat(get(seen)).isEqualTo("v");
        await(() -> "v".equals(stored(writer, "k")));
        assertThat(get(reader.getIfPresent("k"))).isEqualTo("v");
    }

    @Test
    // the key set shows what this instance holds, while containsKey asks the store
    @SuppressWarnings("RedundantCollectionOperation")
    void a_failed_or_empty_future_is_removed_and_the_previous_value_is_gone() throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        DistributedAsyncCache<String, String> other = cache();
        cache.synchronous().put("k", "old");
        await(() -> "old".equals(other.getIfPresent("k").join()));

        // as in Caffeine, where the put replaces the previous value at once: a failure leaves no value anywhere
        CompletableFuture<String> failing = new CompletableFuture<>();
        cache.put("k", failing);
        CompletableFuture<@Nullable String> waiting = cache.getIfPresent("k");
        failing.completeExceptionally(new IllegalStateException("failed"));
        assertThatThrownBy(() -> get(waiting)).as("waiters see the failure, as in Caffeine")
                .hasCauseInstanceOf(IllegalStateException.class);
        await(() -> !cache.synchronous().asMap().keySet().contains("k"));
        await(() -> stored(cache, "k") == null);
        await(() -> other.getIfPresent("k").join() == null);

        cache.synchronous().put("k", "again");
        cache.put("k", CompletableFuture.completedFuture(null));
        await(() -> stored(cache, "k") == null);
        assertThat(get(cache.getIfPresent("k"))).isNull();
    }

    // a message arriving while a put's future is pending, before its write starts, announces an older write: the
    // future stays held, and this instance holds the put's value once it completes (it was dropped like a load in
    // flight; found 2026-11-16 as a flake under load, with the instance's own echo of an earlier write). On a feed,
    // so that the message arrives exactly then
    @Test
    void a_message_while_a_put_is_pending_leaves_the_put_held() {
        InMemoryDatabase feed = new InMemoryDatabase(StoreProfile.REDIS);
        DistributedAsyncCache<String, String> cache = track(builder(feed, Function.identity()).buildAsync());
        DistributedAsyncCache<String, String> other = track(builder(feed, Function.identity()).buildAsync());
        feed.pauseDelivery();
        other.synchronous().put("k", "elsewhere");
        CompletableFuture<String> value = new CompletableFuture<>();
        cache.put("k", value);

        feed.resumeDelivery();
        await(() -> feed.isIdle() && core(cache).isQuiescent());
        assertThat(core(cache).l1().asMap().get(core(cache).wrap("k"))).as("still held, pending").isNotNull();
        value.complete("mine");

        await(() -> "mine".equals(stored(cache, "k")));
        await(() -> "mine".equals(held(cache)));
        await(() -> "mine".equals(other.synchronous().getIfPresent("k")));
    }

    // as in Caffeine, the later put wins on its instance, whichever future completes first: the earlier one, replaced
    // while pending, writes nothing (decided with the user 2026-12-21; before, the store's order decided, the earlier
    // put's value written last and kept everywhere). Across instances the store's order decides, as for any writes
    @Test
    void two_puts_whose_futures_complete_in_reverse_order_keep_the_later_put() throws Exception {
        DistributedAsyncCache<String, String> writer = cache();
        DistributedAsyncCache<String, String> reader = cache();
        CompletableFuture<String> slow = new CompletableFuture<>();

        writer.put("k", slow);
        writer.put("k", CompletableFuture.completedFuture("fast"));
        await(() -> "fast".equals(stored(writer, "k")));
        slow.complete("slow");

        await(() -> core(writer).reservedKeys() == 0);
        assertThat(stored(writer, "k")).isEqualTo("fast");
        assertThat(writer.synchronous().getIfPresent("k")).isEqualTo("fast");
        assertThat(get(reader.getIfPresent("k"))).isEqualTo("fast");
    }

    // loading

    @Test
    void the_asynchronous_loader_loads_in_bulk_and_reloads_conditionally() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        List<Set<? extends String>> bulks = new ArrayList<>();
        DistributedAsyncLoadingCache<String, String> cache = loading(new AsyncCacheLoader<>() {
            @Override
            public CompletableFuture<String> asyncLoad(String key, Executor executor) {
                loads.incrementAndGet();
                return CompletableFuture.supplyAsync(() -> "v-" + key, executor);
            }

            @Override
            public CompletableFuture<Map<String, String>> asyncLoadAll(Set<? extends String> keys, Executor executor) {
                bulks.add(Set.copyOf(keys));
                return CompletableFuture.completedFuture(Map.of("a", "bulk-a", "b", "bulk-b", "extra", "x"));
            }

            @Override
            public CompletableFuture<String> asyncReload(String key, String oldValue, Executor executor) {
                return CompletableFuture.completedFuture(oldValue + "+");
            }
        });

        assertThat(get(cache.get("k"))).isEqualTo("v-k");
        assertThat(get(cache.getAll(List.of("a", "b")))).isEqualTo(Map.of("a", "bulk-a", "b", "bulk-b"));
        assertThat(bulks).containsExactly(Set.of("a", "b"));
        assertThat(stored(cache, "extra")).as("extra keys where the store holds nothing").isEqualTo("x");

        assertThat(get(cache.synchronous().refresh("k"))).isEqualTo("v-k+");
        assertThat(stored(cache, "k")).isEqualTo("v-k+");
        assertThat(loads).hasValue(1);
    }

    @Test
    void a_reload_to_null_removes_the_key_everywhere_and_is_left_out_of_refreshAll() throws Exception {
        DistributedAsyncLoadingCache<String, String> cache = track(builder(Function.identity())
                .buildAsync(key -> null));
        cache.synchronous().put("k", "v");

        assertThat(get(cache.synchronous().refreshAll(List.of("k")))).isEmpty();
        // Caffeine completes the refresh future first and updates its map in a callback after it
        await(() -> held(cache) == null);
        assertThat(stored(cache, "k")).isNull();
        assertThat(cache.synchronous().asMap()).isEmpty();
    }

    @Test
    void getAll_without_a_bulk_loader_loads_key_by_key_and_leaves_out_what_the_source_lacks() throws Exception {
        List<String> loaded = Collections.synchronizedList(new ArrayList<>());
        DistributedAsyncLoadingCache<String, String> cache = loading((key, executor) -> {
            loaded.add(key);
            return CompletableFuture.supplyAsync(() -> "none".equals(key) ? null : "v-" + key, executor);
        });

        assertThat(get(cache.getAll(List.of("a", "b", "none")))).isEqualTo(Map.of("a", "v-a", "b", "v-b"));
        assertThat(loaded).containsExactlyInAnyOrder("a", "b", "none");
        assertThat(stored(cache, "a")).isEqualTo("v-a");
        assertThat(stored(cache, "b")).isEqualTo("v-b");
        assertThat(stored(cache, "none")).isNull();
    }

    @Test
    void a_synchronous_loader_runs_on_caffeines_executor_too() throws Exception {
        List<String> threads = new ArrayList<>();
        DistributedAsyncLoadingCache<String, String> cache = track(builder(Function.identity()).buildAsync(key -> {
            synchronized (threads) {
                threads.add(Thread.currentThread().getName());
            }
            return "v";
        }));

        assertThat(get(cache.get("k"))).isEqualTo("v");
        assertThat(threads).containsExactly("user-executor");
    }

    @Test
    void synchronous_shares_the_core() throws Exception {
        DistributedAsyncLoadingCache<String, String> cache = loading((key, executor) ->
                CompletableFuture.completedFuture("loaded"));

        cache.synchronous().put("k", "v");
        assertThat(cache.getIfPresent("k")).isCompletedWithValue("v");
        assertThat(cache.synchronous().get("other")).isEqualTo("loaded");
        assertThat(get(cache.get("other"))).isEqualTo("loaded");
        assertThat(cache.synchronous().distributedPolicy()).isSameAs(cache.distributedPolicy());
    }

    // asMap()

    @Test
    @SuppressWarnings("CollectionUndefinedEquality") // containsValue compares the values, as Caffeine's map does
    void asMap_answers_like_the_synchronous_view_with_futures() throws Exception {
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        first.synchronous().put("k", "v");
        ConcurrentMap<String, CompletableFuture<String>> map = second.asMap();

        assertThat(map.get("missing")).as("absence is answered, as for a map").isNull();
        assertThat(get(map.get("k"))).isEqualTo("v");
        assertThat(map).containsKey("k");
        assertThat(map.putIfAbsent("k", CompletableFuture.completedFuture("other"))).isNotNull();
        assertThat(map.putIfAbsent("new", CompletableFuture.completedFuture("n"))).isNull();
        assertThat(stored(first, "new")).isEqualTo("n");
        assertThat(map.replace("k", CompletableFuture.completedFuture("v"), CompletableFuture.completedFuture("w")))
                .isTrue();
        assertThat(stored(first, "k")).isEqualTo("w");
        assertThat(get(map.remove("k"))).isEqualTo("w");
        assertThat(stored(first, "k")).isNull();
        assertThat(get(map.computeIfAbsent("c", key -> CompletableFuture.completedFuture("computed"))))
                .isEqualTo("computed");
        assertThat(map).containsValue(CompletableFuture.completedFuture("computed"));
    }

    @Test
    void asMap_merge_counts_without_losing_updates_across_instances() throws Exception {
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> results = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                ConcurrentMap<String, CompletableFuture<String>> map = (i % 2 == 0 ? first : second).asMap();
                results.add(executor.submit(() -> {
                    for (int n = 0; n < 25; n++) {
                        map.merge("counter", CompletableFuture.completedFuture("1"), (a, b) ->
                                a.thenCombine(b, (x, y) -> String.valueOf(Integer.parseInt(x) + Integer.parseInt(y))));
                    }
                }));
            }
            for (Future<?> result : results) {
                result.get(20, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
        assertThat(stored(first, "counter")).isEqualTo("100");
    }

    @Test
    @SuppressWarnings("RedundantCollectionOperation") // the views are under test
    void the_asMap_views_include_loads_in_flight_and_removals_invalidate_globally() throws Exception {
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        CompletableFuture<String> pending = new CompletableFuture<>();
        first.synchronous().put("done", "d");
        first.put("pending", pending);

        assertThat(first.asMap()).hasSize(2);
        assertThat(first.asMap().keySet()).containsExactlyInAnyOrder("done", "pending");
        assertThat(get(first.asMap().get("pending").thenApply(value -> value)
                .completeOnTimeout("timeout", 50, TimeUnit.MILLISECONDS))).isEqualTo("timeout");

        first.asMap().keySet().remove("done");
        assertThat(stored(second, "done")).isNull();
        pending.complete("p");
        await(() -> "p".equals(stored(second, "pending")));
    }

    @Test
    void removing_several_through_the_asMap_views_reaches_keys_not_held_here() {
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        first.synchronous().putAll(Map.of("a", "1", "b", "2"));

        assertThat(second.asMap().keySet().removeAll(List.of("a"))).as("not held here").isFalse();
        assertThat(stored(first, "a")).isNull();
        assertThat(second.asMap().entrySet().removeAll(List.of(Map.entry("b",
                CompletableFuture.completedFuture("2"))))).isTrue();
        assertThat(stored(first, "b")).isNull();
    }

    // the futures handed out are derived anew on every access, so the views compare the values, as containsValue does
    @Test
    // the views' own contains is under test, which AssertJ's does not call
    @SuppressWarnings({"UndefinedEquals", "RedundantCollectionOperation", "java:S5838"})
    void the_asMap_views_find_the_futures_they_hand_out() {
        DistributedAsyncCache<String, String> cache = cache();
        cache.synchronous().putAll(Map.of("a", "1", "b", "2"));
        ConcurrentMap<String, CompletableFuture<String>> map = cache.asMap();
        CompletableFuture<String> one = requireNonNull(map.get("a"));

        assertThat(map.values().contains(one)).isTrue();
        assertThat(map.values().contains(CompletableFuture.completedFuture("3"))).isFalse();
        assertThat(map.entrySet().contains(Map.entry("a", one))).isTrue();
        assertThat(map.entrySet().contains(Map.entry("b", one))).isFalse();

        assertThat(map.values().retainAll(List.of(one))).isTrue();
        assertThat(stored(cache, "a")).as("retained").isEqualTo("1");
        assertThat(stored(cache, "b")).isNull();
        assertThat(map.entrySet().retainAll(List.of(Map.entry("a", one)))).isFalse();
        assertThat(map.values().removeAll(List.of(one))).isTrue();
        assertThat(stored(cache, "a")).isNull();
    }

    // asked for again and again until the load ended, the function ran as often
    @Test
    void asMap_replaceAll_leaves_a_load_in_flight_alone() throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        CompletableFuture<String> pending = new CompletableFuture<>();
        cache.synchronous().put("done", "d");
        cache.put("pending", pending);
        AtomicInteger calls = new AtomicInteger();

        CompletableFuture<Void> replaced = CompletableFuture.runAsync(() -> cache.asMap().replaceAll((key, value) -> {
            calls.incrementAndGet();
            return value.thenApply(v -> v + "+");
        }));
        try {
            replaced.get(5, TimeUnit.SECONDS);
        } finally {
            pending.complete("p");
        }

        assertThat(calls).hasValue(1);
        assertThat(stored(cache, "done")).isEqualTo("d+");
        await(() -> "p".equals(stored(cache, "pending")));
    }

    @Test
    void the_asMap_writes_go_through_the_store() throws Exception {
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        ConcurrentMap<String, CompletableFuture<String>> map = second.asMap();

        assertThat(map.put("a", CompletableFuture.completedFuture("1"))).isNull();
        await(() -> "1".equals(stored(first, "a")));
        assertThat(get(requireNonNull(map.put("a", CompletableFuture.completedFuture("2"))))).isEqualTo("1");
        map.putAll(Map.of("b", CompletableFuture.completedFuture("b1"), "c", CompletableFuture.completedFuture("c1")));
        await(() -> "2".equals(stored(first, "a")) && "b1".equals(stored(first, "b"))
                && "c1".equals(stored(first, "c")));

        assertThat(get(requireNonNull(map.replace("a", CompletableFuture.completedFuture("3"))))).isEqualTo("2");
        assertThat(stored(first, "a")).isEqualTo("3");
        assertThat(map.replace("missing", CompletableFuture.completedFuture("x"))).isNull();
        assertThat(stored(first, "missing")).isNull();

        assertThat(map.remove("a", CompletableFuture.completedFuture("other"))).isFalse();
        assertThat(map.remove("a", CompletableFuture.completedFuture("3"))).isTrue();
        assertThat(stored(first, "a")).isNull();

        assertThat(get(requireNonNull(map.computeIfPresent("b", (key, value) -> value.thenApply(v -> v + "+")))))
                .isEqualTo("b1+");
        assertThat(stored(first, "b")).isEqualTo("b1+");
        assertThat(map.computeIfPresent("missing", (key, value) -> CompletableFuture.completedFuture("x"))).isNull();
        assertThat(map.computeIfPresent("b", (key, value) -> null)).isNull();
        assertThat(stored(first, "b")).isNull();

        assertThat(get(requireNonNull(map.compute("d", (key, value) ->
                CompletableFuture.completedFuture(value == null ? "new" : "old"))))).isEqualTo("new");
        assertThat(stored(first, "d")).isEqualTo("new");
        assertThat(map.compute("d", (key, value) -> null)).isNull();
        assertThat(stored(first, "d")).isNull();

        map.clear();
        assertThat(stored(first, "c")).isNull();
        assertThat(map).isEmpty();
    }

    @Test
    @SuppressWarnings("RedundantCollectionOperation") // the views are under test
    void the_asMap_entries_write_through_and_removals_through_the_views_invalidate_globally() throws Exception {
        DistributedAsyncCache<String, String> first = cache();
        DistributedAsyncCache<String, String> second = cache();
        second.synchronous().putAll(Map.of("a", "1", "b", "2", "c", "3"));
        // its own messages delivered first: one arriving while setValue's put is pending, not reserved yet, drops it
        // from L1, as InternalCore#putAsync describes, and the value written would not be held here
        await(() -> database.isIdle() && core(second).isQuiescent());
        ConcurrentMap<String, CompletableFuture<String>> map = second.asMap();

        for (Map.Entry<String, CompletableFuture<String>> entry : map.entrySet()) {
            if ("a".equals(entry.getKey())) {
                entry.setValue(CompletableFuture.completedFuture("1+"));
            }
        }
        await(() -> "1+".equals(stored(first, "a")));

        assertThat(map.entrySet().remove(Map.entry("b", CompletableFuture.completedFuture("2")))).isTrue();
        assertThat(stored(first, "b")).isNull();

        Iterator<CompletableFuture<String>> values = map.values().iterator();
        while (values.hasNext()) {
            if ("3".equals(get(values.next()))) {
                values.remove();
                assertThatThrownBy(values::remove).isInstanceOf(IllegalStateException.class);
            }
        }
        assertThat(stored(first, "c")).isNull();
        assertThat(map.values()).hasSize(1);

        map.values().clear();
        assertThat(stored(first, "a")).isNull();
        assertThat(map).isEmpty();
    }

    @Test
    void every_operation_refuses_after_close() {
        DistributedAsyncLoadingCache<String, String> cache = loading((key, executor) ->
                CompletableFuture.completedFuture("v"));
        ConcurrentMap<String, CompletableFuture<String>> map = cache.asMap();
        cache.close();

        assertThatThrownBy(() -> cache.get("k")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> cache.getIfPresent("k")).isInstanceOf(IllegalStateException.class);
        CompletableFuture<String> value = CompletableFuture.completedFuture("v");
        List<String> keys = List.of("k");
        assertThatThrownBy(() -> cache.put("k", value)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> cache.getAll(keys)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(map::size).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(cache::asMap).isInstanceOf(IllegalStateException.class);
    }

    // the argument edge cases of the asynchronous map, answered as Caffeine answers them: a future not completed is no
    // value held, the entry set holds no other objects, and putIfAbsent over a load in flight answers that load
    @Test
    // the objects of other types are the point, and a future asked for by containsValue (the map compares completed
    // values); the views' own contains is the method under test, which AssertJ's doesNotContain would bypass by
    // iterating (java:S5838)
    @SuppressWarnings({"SuspiciousMethodCalls", "CollectionIncompatibleType", "UndefinedEquals", "java:S5838"})
    void the_async_map_answers_its_edge_cases_as_caffeine() {
        AsyncCache<String, String> caffeine = Caffeine.newBuilder().buildAsync();
        DistributedAsyncCache<String, String> cache = cache();
        for (AsyncCache<String, String> side : List.of(caffeine, cache)) {
            ConcurrentMap<String, CompletableFuture<String>> map = side.asMap();
            side.put("k", CompletableFuture.completedFuture("v"));
            await(() -> side.synchronous().policy().getIfPresentQuietly("k") != null);
            CompletableFuture<String> pending = new CompletableFuture<>();
            assertThat(side.get("loading", (key, executor) -> pending)).isNotDone();

            assertThat(map.containsValue(new CompletableFuture<String>())).isFalse();
            assertThat(map.replace("k", new CompletableFuture<>(), CompletableFuture.completedFuture("w"))).isFalse();
            assertThat(map.entrySet().contains("k")).isFalse();
            assertThat(map.putIfAbsent("loading", CompletableFuture.completedFuture("put"))).isNotNull();
            pending.complete("loaded");
        }
    }

    // the recurring review of 2026-12-24: the puts of AsyncCache against the other operations of their key

    // a store whose next write waits once armed, for the caller to release it
    private static final class Gate {

        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch open = new CountDownLatch(1);
        private final AtomicBoolean armed = new AtomicBoolean();
        private final boolean failing;

        private Gate(boolean failing) {
            this.failing = failing;
        }

        private Store wrap(Store store) {
            return new DelegatingStore(store) {
                @Override
                public WriteResult write(Collection<Write> writes) {
                    if (armed.compareAndSet(true, false)) {
                        reached.countDown();
                        awaitQuietly(open);
                        if (failing) {
                            throw new StoreException("refused", false);
                        }
                    }
                    return super.write(writes);
                }
            };
        }
    }

    // a stage of the user's on the put's future runs in the thread that wrote it: writing the same key there waited for
    // that very write, for good, and every later write of the key and invalidateAll with it
    @ParameterizedTest
    @ValueSource(strings = {"put", "put after a refused write", "invalidate", "invalidateAll", "compute"})
    @Covers(operations = {Operation.ASYNC, Operation.WRITE, Operation.INVALIDATE_ALL})
    void a_stage_on_a_puts_future_may_write_the_same_key(String writing) throws Exception {
        Gate gate = new Gate(writing.contains("refused"));
        DistributedAsyncCache<String, String> cache = track(builder(gate::wrap).buildAsync());
        gate.armed.set(true);
        cache.put("k", CompletableFuture.completedFuture("v"));
        CompletableFuture<Void> stage = requireNonNull(cache.getIfPresent("k")).thenAccept(value -> {
            switch (writing) {
                case "invalidate" -> cache.synchronous().invalidate("k");
                case "invalidateAll" -> cache.synchronous().invalidateAll();
                case "compute" -> cache.synchronous().asMap().compute("k", (key, current) -> current + " computed");
                default -> cache.synchronous().put("k", "from the stage");
            }
        });
        gate.open.countDown();

        stage.get(10, TimeUnit.SECONDS);
        assertThat(stored(cache, "k")).isEqualTo(switch (writing) {
            case "invalidate", "invalidateAll" -> null;
            case "compute" -> "v computed";
            default -> "from the stage";
        });
        cache.synchronous().invalidateAll();
        await(() -> core(cache).reservedKeys() == 0);
    }

    // an atomic method right after a put decides on the put's value, as on a plain map, whether or not the store
    // executor has come to the put's write: on a single thread, waiting for it there would wait for itself
    @ParameterizedTest
    @ValueSource(strings = {"compute", "putIfAbsent", "remove", "replace", "the asynchronous compute"})
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC})
    void an_atomic_method_right_after_a_put_decides_on_its_value(String method) throws Exception {
        List<Runnable> held = new CopyOnWriteArrayList<>();
        AtomicBoolean holding = new AtomicBoolean();
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(task -> {
                    if (holding.get()) {
                        held.add(task);
                    } else {
                        userExecutor.execute(task);
                    }
                })).buildAsync());
        cache.synchronous().put("k", "before");
        holding.set(true);
        cache.put("k", CompletableFuture.completedFuture("put"));

        ConcurrentMap<String, String> map = cache.synchronous().asMap();
        String answer = switch (method) {
            case "compute" -> map.compute("k", (key, value) -> value + " computed");
            case "putIfAbsent" -> map.putIfAbsent("k", "other");
            case "remove" -> map.remove("k");
            case "replace" -> map.replace("k", "replaced");
            default -> cache.asMap().compute("k", (key, value) -> CompletableFuture.completedFuture(
                    (value == null ? null : value.join()) + " computed")).get(10, TimeUnit.SECONDS);
        };
        holding.set(false);
        held.forEach(Runnable::run);

        boolean computes = method.contains("compute");
        assertThat(answer).isEqualTo(computes ? "put computed" : "put");
        await(() -> core(cache).reservedKeys() == 0);
        assertThat(stored(cache, "k")).isEqualTo(computes ? "put computed" : switch (method) {
            case "remove" -> null;
            case "replace" -> "replaced";
            default -> "put";
        });
    }

    // two puts of a key, the first one's write slow: the second one's lands after it, also with a third put between
    // them whose future never completes, and an invalidateAll after them waits for the one on its way
    @ParameterizedTest
    @ValueSource(strings = {"put", "put over a pending one", "invalidateAll over a pending one"})
    @Covers(operations = {Operation.ASYNC, Operation.INVALIDATE_ALL})
    void a_put_whose_write_is_slow_never_lands_after_a_later_write(String later) throws Exception {
        Gate gate = new Gate(false);
        DistributedAsyncCache<String, String> cache = track(builder(gate::wrap).buildAsync());
        gate.armed.set(true);
        cache.put("k", CompletableFuture.completedFuture("first"));
        assertThat(gate.reached.await(10, TimeUnit.SECONDS)).isTrue();
        if (later.contains("pending")) {
            cache.put("k", new CompletableFuture<>());
        }
        CompletableFuture<Void> write = CompletableFuture.runAsync(() -> {
            if (later.startsWith("put")) {
                cache.put("k", CompletableFuture.completedFuture("second"));
                requireNonNull(cache.getIfPresent("k")).join();
            } else {
                cache.synchronous().invalidateAll();
            }
        }, userExecutor);
        pause(200); // long enough for the later write to land first, were it not waiting
        gate.open.countDown();
        write.get(10, TimeUnit.SECONDS);
        await(() -> core(cache).reservedKeys() == 0);

        assertThat(stored(cache, "k")).isEqualTo(later.startsWith("put") ? "second" : null);
    }

    // a put's write done but its future not completed yet, its thread held up right there: what is written or removed
    // here then came after it, and every read from then on answers so, not the put's value (found 2026-12-28)
    @ParameterizedTest
    @CsvSource({"invalidate, true", "invalidate several, true", "invalidateAll, true", "put, true", "putAll, true",
            "async put, true", "remove, true", "replace, true", "merge, true", "compute to nothing, true",
            "invalidate, false", "invalidateAll, false", "put, false", "putAll, false", "async put, false",
            "putIfAbsent, false", "merge, false"})
    @Covers(operations = {Operation.ASYNC, Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE,
            Operation.INVALIDATE_ALL, Operation.READ})
    void a_put_landed_but_not_completed_hides_no_later_write(String later, boolean value) throws Exception {
        CountDownLatch landed = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        AtomicBoolean armed = new AtomicBoolean();
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withEnvironment(new InternalCoreTest.TestEnvironment(Duration.ZERO, where -> {
                    if (where.equals("a put's write done, its future not") && armed.compareAndSet(true, false)) {
                        landed.countDown();
                        awaitQuietly(go);
                    }
                })).buildAsync());
        Cache<String, String> synchronous = cache.synchronous();
        ConcurrentMap<String, String> map = synchronous.asMap();
        synchronous.put("k", "before");
        armed.set(true);
        cache.put("k", CompletableFuture.completedFuture(value ? "first" : null));
        assertThat(landed.await(10, TimeUnit.SECONDS)).isTrue();

        String expected = "second";
        try {
            switch (later) {
                case "invalidate" -> synchronous.invalidate("k");
                case "invalidate several" -> synchronous.invalidateAll(List.of("k", "other"));
                case "invalidateAll" -> synchronous.invalidateAll();
                case "put" -> synchronous.put("k", "second");
                case "putAll" -> synchronous.putAll(Map.of("k", "second", "other", "o"));
                case "async put" -> cache.put("k", CompletableFuture.completedFuture("second"));
                case "remove" -> assertThat(map.remove("k")).isEqualTo("first");
                case "replace" -> assertThat(map.replace("k", "second")).isEqualTo("first");
                case "putIfAbsent" -> assertThat(map.putIfAbsent("k", "second")).isNull();
                case "merge" -> expected = map.merge("k", "second", String::concat);
                case "compute to nothing" -> map.compute("k", (key, held) -> null);
                default -> throw new IllegalArgumentException(later);
            }
            if (later.startsWith("invalidate") || later.equals("remove") || later.equals("compute to nothing")) {
                expected = null;
            } else if (later.equals("merge")) {
                assertThat(expected).isEqualTo(value ? "firstsecond" : "second");
            }
            assertThat(synchronous.getIfPresent("k")).as("read at once").isEqualTo(expected);
            assertThat(cache.getIfPresent("k").get(5, TimeUnit.SECONDS)).as("read asynchronously")
                    .isEqualTo(expected);
            assertThat(synchronous.getAllPresent(List.of("k"))).as("read in bulk")
                    .isEqualTo(expected == null ? Map.of() : Map.of("k", expected));
            assertThat(map.containsKey("k")).as("contained").isEqualTo(expected != null);
        } finally {
            go.countDown();
        }

        await(() -> core(cache).reservedKeys() == 0);
        assertThat(synchronous.getIfPresent("k")).as("once the put completed").isEqualTo(expected);
        assertThat(stored(cache, "k")).isEqualTo(expected);
    }

    // a put's write never waits for an invalidateAll: on a store executor of one thread, that wait held the load up
    // which the invalidateAll waited for, inside an atomic operation
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC, Operation.INVALIDATE_ALL})
    void a_put_beside_an_invalidateAll_waiting_for_an_atomic_method_holds_no_store_thread() throws Exception {
        ExecutorService single = Executors.newSingleThreadExecutor();
        closeables.add(single::shutdownNow);
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(single)).buildAsync());
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        CompletableFuture<?> compute = CompletableFuture.runAsync(() -> cache.asMap().compute("k", (key, value) -> {
            inside.countDown();
            awaitQuietly(go);
            return cache.get("other", other -> "loaded");
        }), userExecutor);
        assertThat(inside.await(10, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<?> clear = CompletableFuture.runAsync(() -> cache.synchronous().invalidateAll(), userExecutor);
        pause(200); // the invalidateAll waits for the compute
        cache.put("z", CompletableFuture.completedFuture("z"));
        pause(200); // the put's write on the only thread
        go.countDown();

        compute.get(10, TimeUnit.SECONDS);
        clear.get(10, TimeUnit.SECONDS);
    }

    // a synchronous put that fails before anything is written leaves a put pending for the key as it is
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.WRITE})
    void a_put_whose_value_cannot_be_serialized_leaves_a_pending_put() {
        Adapter<String, String> adapter = settings -> database.openStore("cache");
        DistributedAsyncCache<String, String> cache = track(DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(new StringSerializer<>() {
                    @Override
                    public String serialize(String value) {
                        if (value.equals("bad")) {
                            throw new IllegalArgumentException(value);
                        }
                        return value;
                    }

                    @Override
                    public String deserialize(String value) {
                        return value;
                    }
                })).buildAsync());
        CompletableFuture<String> pending = new CompletableFuture<>();
        cache.put("k", pending);

        DistributedCache<String, String> synchronous = cache.synchronous();
        Map<String, String> oneBad = Map.of("k", "good", "l", "bad");
        assertThatThrownBy(() -> synchronous.put("k", "bad")).isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> synchronous.putAll(oneBad)).isInstanceOf(RuntimeException.class);
        pending.complete("pending");

        await(() -> "pending".equals(stored(cache, "k")));
        assertThat(cache.synchronous().getIfPresent("k")).isEqualTo("pending");
    }

    // a future failing with an Error is one failing, to the asynchronous map as to Caffeine's; and the key sets leave
    // out a key without a hash, as remove does
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC})
    @SuppressWarnings({"SuspiciousMethodCalls", "CollectionIncompatibleType"}) // the foreign key is the point
    void the_maps_take_an_error_in_a_future_and_a_foreign_key_as_caffeine() {
        AsyncCache<String, String> caffeine = Caffeine.newBuilder().buildAsync();
        DistributedAsyncCache<String, String> cache = cache();
        for (AsyncCache<String, String> side : List.of(caffeine, cache)) {
            side.synchronous().put("k", "v");
            assertThat(side.asMap().compute("k", (key, value) ->
                    CompletableFuture.failedFuture(new AssertionError("failed")))).isCompletedExceptionally();
            assertThat(side.synchronous().getIfPresent("k")).isNull();

            side.synchronous().put("k", "v");
            assertThat(side.synchronous().asMap().keySet().removeAll(List.of("k", new Object()))).isTrue();
            side.synchronous().put("k", "v");
            assertThat(side.asMap().keySet().removeAll(List.of("k", new Object()))).isTrue();
            assertThat(side.synchronous().getIfPresent("k")).isNull();
        }
    }

    // a bulk load whose first step finds no thread (an Error out of the executor, not a refusal): its keys go, as a
    // single load's do; left pending in L1, every later read of them waited for good
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.BULK_LOAD})
    void a_bulk_load_the_store_executor_has_no_thread_for_leaves_nothing_pending() throws Exception {
        AtomicBoolean noThread = new AtomicBoolean();
        DistributedAsyncLoadingCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withExecutor(task -> {
                    if (noThread.compareAndSet(true, false)) {
                        throw new InternalError("no thread");
                    }
                    userExecutor.execute(task);
                })).buildAsync((key, executor) -> CompletableFuture.completedFuture("loaded")));
        noThread.set(true);

        assertThat(catchThrowable(() -> cache.getAll(List.of("k", "l")).get(10, TimeUnit.SECONDS)))
                .hasRootCauseInstanceOf(InternalError.class);

        assertThat(cache.get("k").get(10, TimeUnit.SECONDS)).isEqualTo("loaded");
        assertThat(cache.getAll(List.of("k", "l")).get(10, TimeUnit.SECONDS)).hasSize(2);
        await(() -> core(cache).reservedKeys() == 0);
    }

    // how a synchronous put fails, and whether a put pending for the key is written after it
    enum LaterPut {
        REFUSED, NOT_SENT,
        // it may have applied after all, and the older value would replace it
        UNKNOWN;

        private StoreException failure() {
            return this == REFUSED ? StoreException.refusal("too large", null, false, false)
                    : new StoreException("no answer", this == UNKNOWN);
        }
    }

    // a synchronous put that failed changed nothing, not the put pending for its key either: dropped, that one was lost
    // with nobody told. Where it has to be, a warning tells
    @ParameterizedTest
    @EnumSource(LaterPut.class)
    @Covers(operations = {Operation.ASYNC, Operation.WRITE})
    void a_synchronous_put_that_fails_leaves_a_pending_put_unless_it_may_have_applied(LaterPut later) {
        for (boolean all : new boolean[]{false, true}) {
            AtomicReference<@Nullable StoreException> failing = new AtomicReference<>();
            DistributedAsyncCache<String, String> cache = track(builder(new InMemoryDatabase(),
                    store -> failingOnce(store, failing, () -> {
                    })).buildAsync());
            DistributedCache<String, String> synchronous = cache.synchronous();
            synchronous.put("k", "before");
            CompletableFuture<String> pending = new CompletableFuture<>();
            Map<String, String> values = Map.of("k", "later", "l", "later");
            try (LogCapture log = new LogCapture()) {
                cache.put("k", pending);
                StoreException failure = later.failure();
                failing.set(failure);
                assertThatThrownBy(() -> {
                    if (all) {
                        synchronous.putAll(values);
                    } else {
                        synchronous.put("k", "later");
                    }
                }).isSameAs(failure);
                pending.complete("pending");

                if (later != LaterPut.UNKNOWN) {
                    await(() -> "pending".equals(stored(cache, "k")));
                    assertThat(synchronous.getIfPresent("k")).isEqualTo("pending");
                    assertThat(log.text()).doesNotContain("A pending AsyncCache.put was dropped");
                } else {
                    await(() -> core(cache).reservedKeys() == 0);
                    pause(50);
                    assertThat(stored(cache, "k")).isEqualTo("before");
                    assertThat(log.text()).containsOnlyOnce("A pending AsyncCache.put was dropped");
                }
            }
        }
    }

    // a pending put whose future completes while a later put is failing is skipped by then, and a warning tells; one a
    // third put or an invalidate has replaced meanwhile is not lost, and nothing is told
    @ParameterizedTest
    @ValueSource(strings = {"completed", "put", "invalidate"})
    @Covers(operations = {Operation.ASYNC, Operation.WRITE, Operation.INVALIDATE})
    void a_pending_put_ended_while_a_later_put_fails(String meanwhile) {
        AtomicReference<@Nullable StoreException> failing = new AtomicReference<>();
        AtomicReference<Runnable> during = new AtomicReference<>(() -> {
        });
        DistributedAsyncCache<String, String> cache = track(builder(store ->
                failingOnce(store, failing, () -> during.get().run())).buildAsync());
        DistributedCache<String, String> synchronous = cache.synchronous();
        CompletableFuture<String> pending = new CompletableFuture<>();
        cache.put("k", pending);
        CompletableFuture<String> held = requireNonNull(cache.getIfPresent("k"));
        during.set(() -> {
            switch (meanwhile) {
                case "completed" -> {
                    pending.complete("pending");
                    // the readers that took the future before get its value
                    assertThat(held.join()).isEqualTo("pending");
                }
                case "put" -> synchronous.put("k", "third");
                default -> synchronous.invalidate("k");
            }
        });
        try (LogCapture log = new LogCapture()) {
            failing.set(StoreException.refusal("too large", null, false, false));
            assertThatThrownBy(() -> synchronous.put("k", "later")).isInstanceOf(StoreException.class);
            pending.complete("pending");
            await(() -> core(cache).reservedKeys() == 0);
            pause(50);

            assertThat(stored(cache, "k")).isEqualTo(meanwhile.equals("put") ? "third" : null);
            assertThat(log.text().contains("A pending AsyncCache.put was dropped"))
                    .isEqualTo(meanwhile.equals("completed"));
        }
    }

    // the store's next write, once armed, runs the step and fails without being applied
    private static Store failingOnce(Store store, AtomicReference<@Nullable StoreException> failing, Runnable during) {
        return new DelegatingStore(store) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                StoreException failure = failing.getAndSet(null);
                if (failure != null) {
                    during.run();
                    throw failure;
                }
                return super.write(writes);
            }
        };
    }

    // Caffeine's synchronous view waits for the future of a put pending for the key, for however long; here for the
    // operation timeout at most, and the method then decides on the store's value, its write replacing the put
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC})
    void an_atomic_method_waits_for_a_pending_put_for_the_operation_timeout() {
        DistributedAsyncCache<String, String> cache = track(builder(Function.identity())
                .withStore(store -> store.withOperationTimeout(Duration.ofSeconds(1))).buildAsync());
        ConcurrentMap<String, String> map = cache.synchronous().asMap();
        map.put("k", "before");
        CompletableFuture<String> pending = new CompletableFuture<>();
        cache.put("k", pending);

        long began = System.nanoTime();
        assertThat(map.compute("k", (key, value) -> value + "+")).isEqualTo("before+");
        assertThat(Duration.ofNanos(System.nanoTime() - began)).isBetween(Duration.ofMillis(900), Duration.ofSeconds(8));

        // a put pending for another key holds nobody up
        cache.put("other", new CompletableFuture<>());
        began = System.nanoTime();
        assertThat(map.compute("k", (key, value) -> value + "+")).isEqualTo("before++");
        assertThat(Duration.ofNanos(System.nanoTime() - began)).isLessThan(Duration.ofMillis(900));
        pending.complete("pending");
        await(() -> core(cache).reservedKeys() == 0);
        pause(50);
        assertThat(stored(cache, "k")).isEqualTo("before++");
    }

    // the put an atomic method waits for removed meanwhile: it waits no longer, and decides on the key being absent
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL})
    void an_atomic_method_waits_no_longer_for_a_pending_put_removed() throws Exception {
        DistributedAsyncCache<String, String> cache = cache();
        for (Runnable removal : List.<Runnable>of(() -> cache.synchronous().invalidate("k"),
                () -> cache.synchronous().invalidateAll())) {
            cache.synchronous().put("k", "before");
            cache.put("k", new CompletableFuture<>());
            CompletableFuture<String> merged = CompletableFuture.supplyAsync(() ->
                    cache.synchronous().asMap().merge("k", "new", String::concat), userExecutor);
            pause(100);
            assertThat(merged).isNotDone();
            removal.run();
            assertThat(merged.get(5, TimeUnit.SECONDS)).isIn("new", "beforenew");
            cache.synchronous().invalidateAll();
        }
    }

    // puts of one key made faster than the store writes: those between the one being written and the last are replaced,
    // not written one after the other, and none of them holds a store thread waiting for its turn
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.WRITE})
    void puts_of_one_key_during_a_write_are_written_once_with_the_last_value() throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger writes = new AtomicInteger();
        ExecutorService threads = Executors.newCachedThreadPool();
        closeables.add(threads::shutdownNow);
        AtomicInteger working = new AtomicInteger();
        DistributedAsyncCache<String, String> cache = track(builder(store -> new DelegatingStore(store) {
            @Override
            public WriteResult write(Collection<Write> written) {
                writes.incrementAndGet();
                writing.countDown();
                awaitQuietly(go);
                return super.write(written);
            }
        }).withStore(store -> store.withExecutor(task -> threads.execute(() -> {
            working.incrementAndGet();
            try {
                task.run();
            } finally {
                working.decrementAndGet();
            }
        }))).buildAsync());
        cache.put("k", CompletableFuture.completedFuture("v0"));
        assertThat(writing.await(10, TimeUnit.SECONDS)).isTrue();
        List<CompletableFuture<String>> held = new ArrayList<>();
        for (int put = 1; put <= 20; put++) {
            cache.put("k", CompletableFuture.completedFuture("v" + put));
            held.add(requireNonNull(cache.getIfPresent("k")));
        }
        // the write on its way, the last put's waiting for it, and at most a task of the background now and then
        await(() -> working.get() <= 2);
        pause(100);
        assertThat(working).hasValueLessThanOrEqualTo(3);
        go.countDown();

        await(() -> core(cache).reservedKeys() == 0);
        assertThat(stored(cache, "k")).isEqualTo("v20");
        assertThat(cache.synchronous().getIfPresent("k")).isEqualTo("v20");
        assertThat(writes).hasValue(2);
        // each reader gets the value of the put it read
        for (int put = 1; put <= 20; put++) {
            assertThat(held.get(put - 1).get(10, TimeUnit.SECONDS)).isEqualTo("v" + put);
        }
    }

    // the review, 2026-12-30: a removal elsewhere while the future is pending stays, as the method's contract says
    @ParameterizedTest
    @ValueSource(strings = {"invalidate", "put and invalidate", "invalidateAll", "nothing"})
    void a_pending_putIfAbsent_gives_way_to_a_removal_elsewhere(String elsewhere) {
        DistributedAsyncCache<String, String> cache = cache();
        DistributedAsyncCache<String, String> other = cache();
        CompletableFuture<String> pending = new CompletableFuture<>();
        assertThat(cache.asMap().putIfAbsent("k", pending)).isNull();
        switch (elsewhere) {
            case "invalidate" -> other.synchronous().invalidate("k");
            case "put and invalidate" -> {
                other.synchronous().put("k", "newer");
                other.synchronous().invalidate("k");
            }
            case "invalidateAll" -> {
                // told by a message, as its row does not name the keys
                cache.synchronous().put("held", "v");
                other.synchronous().invalidateAll();
                await(() -> cache.synchronous().policy().getIfPresentQuietly("held") == null);
            }
            default -> {
                // written
            }
        }
        pending.complete("old");
        pause(500);
        assertThat(other.synchronous().getIfPresent("k")).isEqualTo(elsewhere.equals("nothing") ? "old" : null);
    }

    // the review, 2026-12-30: a value type without equals, read anew by each decision, is no conflict
    @ParameterizedTest
    @CsvSource({"compute, false", "computeIfPresent, false", "merge, false",
            "compute, true", "computeIfPresent, true", "merge, true"})
    void a_computed_future_is_waited_for_once_with_values_without_equals(String method, boolean storeOnly) {
        Adapter<String, byte[]> adapter = settings -> database.openStore("cache");
        AtomicInteger calls = new AtomicInteger();
        DistributedAsyncCache<String, byte[]> cache = track(DistributedCaffeine.newBuilder(
                        InternalCoreTest.offered(adapter))
                .withCaffeine(caffeine -> caffeine.executor(userExecutor))
                .withStore(store -> storeOnly
                        ? store.withOperationTimeout(Duration.ofSeconds(2)).expireStoreOnlyAfterWrite(LONG)
                        : store.withOperationTimeout(Duration.ofSeconds(2)).expireEverywhereAfterWrite(LONG))
                .buildAsync());
        cache.synchronous().put("k", new byte[]{1});
        Supplier<CompletableFuture<byte[]>> computed = () -> {
            calls.incrementAndGet();
            return CompletableFuture.supplyAsync(() -> new byte[]{2},
                    CompletableFuture.delayedExecutor(20, TimeUnit.MILLISECONDS));
        };
        ConcurrentMap<String, CompletableFuture<byte[]>> map = cache.asMap();
        Throwable failure = catchThrowable(() -> {
            switch (method) {
                case "compute" -> map.compute("k", (key, current) -> computed.get());
                case "computeIfPresent" -> map.computeIfPresent("k", (key, current) -> computed.get());
                default -> map.merge("k", CompletableFuture.completedFuture(new byte[]{3}),
                        (current, given) -> computed.get());
            }
        });
        assertThat(calls).as("calls, failing with %s", failure).hasValue(1);
        assertThat(cache.synchronous().getIfPresent("k")).containsExactly(2);
    }

    // the store down: an atomic method cannot decide, and says so, the future given pending or not; nothing is held,
    // and once the store is back the same call succeeds
    @ParameterizedTest
    @CsvSource({"putIfAbsent, true", "putIfAbsent, false", "replace, true", "replace, false"})
    void an_atomic_method_given_a_future_fails_while_the_store_is_down(String method, boolean pending)
            throws Exception {
        AtomicBoolean down = new AtomicBoolean();
        DistributedAsyncCache<String, String> cache = failing(down);
        if (method.equals("replace")) {
            cache().synchronous().put("k", "before"); // on another instance, no copy here
        }
        CompletableFuture<String> future = pending ? new CompletableFuture<>()
                : CompletableFuture.completedFuture("v");
        Function<CompletableFuture<String>, @Nullable CompletableFuture<String>> call = given ->
                method.equals("replace") ? cache.asMap().replace("k", given) : cache.asMap().putIfAbsent("k", given);

        down.set(true);
        // the last ones refused by the store guard, without a call
        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> call.apply(future)).as("call %d", i).isInstanceOf(StoreException.class);
        }
        future.complete("v");
        assertThat(cache.synchronous().policy().getIfPresentQuietly("k")).as("held").isNull();

        down.set(false);
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED
                || cache.synchronous().getIfPresent("probe") != null);
        CompletableFuture<String> again = new CompletableFuture<>();
        CompletableFuture<String> present = call.apply(again);
        assertThat(present == null ? null : get(present)).isEqualTo(method.equals("replace") ? "before" : null);
        again.complete("after");
        DistributedAsyncCache<String, String> other = cache();
        await(() -> "after".equals(other.synchronous().getIfPresent("k")));
    }

    // a cache whose store fails every read and write while down is set
    private DistributedAsyncCache<String, String> failing(AtomicBoolean down) {
        return track(builder(store -> new DelegatingStore(store) {
            private void answer() {
                if (down.get()) {
                    throw new StoreException("no answer", null, true, true);
                }
            }

            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                answer();
                return super.read(hashes, maxAge);
            }

            @Override
            public WriteResult write(Collection<Write> writes) {
                answer();
                return super.write(writes);
            }
        }).buildAsync());
    }

    // with a copy held, putIfAbsent has nothing to write and answers it, the store down or not (README, "Failures")
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void putIfAbsent_answers_the_held_copy_while_the_store_is_down(boolean pending) throws Exception {
        AtomicBoolean down = new AtomicBoolean();
        DistributedAsyncCache<String, String> cache = failing(down);
        cache.synchronous().put("k", "held");
        await(() -> "held".equals(cache.synchronous().policy().getIfPresentQuietly("k")));
        CompletableFuture<String> future = pending ? new CompletableFuture<>()
                : CompletableFuture.completedFuture("other");

        down.set(true);
        // the last ones with the store guard open
        for (int i = 0; i < 5; i++) {
            assertThat(get(requireNonNull(cache.asMap().putIfAbsent("k", future)))).as("call %d", i).isEqualTo("held");
            cache.synchronous().getIfPresent("absent " + i);
        }
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
        future.complete("other");
        down.set(false);

        DistributedAsyncCache<String, String> other = cache();
        pause(300);
        assertThat(other.synchronous().getIfPresent("k")).as("nothing written later").isEqualTo("held");
        assertThat(cache.synchronous().getIfPresent("k")).isEqualTo("held");
    }

    // the store's value answered by the read that decided, and held, as get holds it: read a second time for the caller
    // before (2026-12-30)
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_pending_putIfAbsent_reads_the_store_once(boolean present) throws Exception {
        DistributedAsyncCache<String, String> other = cache();
        if (present) {
            other.synchronous().put("k", "there");
        }
        AtomicInteger reads = new AtomicInteger();
        DistributedAsyncCache<String, String> cache = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                if (hashes.contains(core(other).hashOf("k"))) {
                    reads.incrementAndGet();
                }
                return super.read(hashes, maxAge);
            }
        }).buildAsync());

        CompletableFuture<String> found = cache.asMap().putIfAbsent("k", new CompletableFuture<>());

        assertThat(found == null ? null : get(found)).isEqualTo(present ? "there" : null);
        assertThat(reads).hasValue(1);
        assertThat(cache.synchronous().policy().getIfPresentQuietly("k")).isEqualTo(present ? "there" : null);
    }

    // removed elsewhere, and told, between the read and holding what it found: answered, as read before, not held
    @Test
    void a_value_putIfAbsent_read_is_not_held_after_its_removal() throws Exception {
        DistributedAsyncCache<String, String> other = cache();
        other.synchronous().put("k", "there");
        AtomicBoolean removing = new AtomicBoolean();
        DistributedAsyncCache<String, String> cache = track(builder(store -> new DelegatingStore(store) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                Map<String, Row> rows = super.read(hashes, maxAge);
                if (removing.compareAndSet(true, false)) {
                    other.synchronous().invalidate("k");
                    pause(500); // told
                }
                return rows;
            }
        }).buildAsync());

        removing.set(true);
        CompletableFuture<String> found = cache.asMap().putIfAbsent("k", new CompletableFuture<>());

        assertThat(get(requireNonNull(found))).isEqualTo("there");
        assertThat(cache.synchronous().policy().getIfPresentQuietly("k")).isNull();
        assertThat(cache.synchronous().getIfPresent("k")).isNull();
    }
}
