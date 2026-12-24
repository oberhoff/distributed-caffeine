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
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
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
}
