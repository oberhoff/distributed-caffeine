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
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.RemovalCause;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest.DelegatingStore;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CopyOnWriteArrayList;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the audit's second round (2026-12-25) found where two operations meet and {@link InternalOverlapTest} does not
 * reach: a future of the caller's that completes late or never, loaders and listeners using the cache, a write or a
 * count that fails with others waiting for it. Each hung, or answered what plain Caffeine does not.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
class InternalWaitingTest {

    private static final Duration HOUR = Duration.ofHours(1);

    private final InMemoryDatabase database = new InMemoryDatabase();
    // run around each write of the store
    private volatile Consumer<Collection<Write>> before = writes -> {
    };
    private volatile Consumer<Collection<Write>> after = writes -> {
    };

    private DistributedCaffeine<String, String> builder(DistributionMode mode) {
        return builder(mode, settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                before.accept(writes);
                WriteResult result = super.write(writes);
                after.accept(writes);
                return result;
            }
        });
    }

    private static DistributedCaffeine<String, String> builder(DistributionMode mode, Adapter<String, String> adapter) {
        return DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .withOperationTimeout(Duration.ofSeconds(1)))
                .withDistributionMode(mode);
    }

    // the call on a thread of its own, which a hanging one does not keep the tests from ending
    private static <T> CompletableFuture<T> running(Callable<T> call) {
        CompletableFuture<T> result = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                result.complete(call.call());
            } catch (Exception | Error e) {
                result.completeExceptionally(e);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return result;
    }

    private static <T> T ended(CompletableFuture<T> running) throws Exception {
        return running.get(10, TimeUnit.SECONDS);
    }

    private static void hold(CountDownLatch latch) {
        try {
            assertThat(latch.await(20, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // the asynchronous map, given futures not completed

    @Test
    @Covers(operations = Operation.ASYNC)
    void put_if_absent_answers_before_its_future_completes() throws Exception {
        try (DistributedAsyncCache<String, String> cache = builder(DistributionMode.INVALIDATE).buildAsync()) {
            CompletableFuture<String> loading = new CompletableFuture<>();
            assertThat(ended(running(() -> cache.asMap().putIfAbsent("k", loading) == null))).isTrue();
            // the one put is what the next caller gets, the way to load a key once
            CompletableFuture<String> second = cache.asMap().putIfAbsent("k", new CompletableFuture<>());
            assertThat(second).isNotNull().isNotDone();
            loading.complete("v");
            assertThat(ended(second)).isEqualTo("v");
            await(() -> cache.distributedPolicy().store().get("k") != null);
            assertThat(cache.synchronous().getIfPresent("k")).isEqualTo("v");
        }
    }

    @Test
    @Covers(operations = Operation.ASYNC)
    void replace_answers_before_its_future_completes() throws Exception {
        try (DistributedAsyncCache<String, String> cache = builder(DistributionMode.INVALIDATE).buildAsync()) {
            CompletableFuture<String> loading = new CompletableFuture<>();
            assertThat(ended(running(() -> cache.asMap().replace("k", loading) == null))).isTrue();
            cache.synchronous().put("k", "old");
            assertThat(ended(running(() -> cache.asMap().replace("k", CompletableFuture.completedFuture("other"),
                    loading)))).isFalse();
            assertThat(ended(running(() -> cache.asMap().replace("k", CompletableFuture.completedFuture("old"),
                    loading)))).isTrue();
            loading.complete("new");
            await(() -> "new".equals(cache.synchronous().getIfPresent("k")));
        }
    }

    // a replace whose future fails removes the value it replaced, as Caffeine's does, but not one written since
    @Test
    @Covers(operations = Operation.ASYNC)
    void a_replace_whose_future_fails_removes_only_what_it_replaced() {
        try (DistributedAsyncCache<String, String> cache = builder(DistributionMode.INVALIDATE).buildAsync();
             DistributedAsyncCache<String, String> other = builder(DistributionMode.INVALIDATE).buildAsync()) {
            cache.synchronous().put("a", "old");
            cache.synchronous().put("b", "old");
            CompletableFuture<String> failing = new CompletableFuture<>();
            assertThat(cache.asMap().replace("a", failing)).isNotNull();
            assertThat(cache.asMap().replace("b", failing)).isNotNull();
            other.synchronous().put("b", "newer");
            failing.completeExceptionally(new IllegalStateException());
            await(() -> cache.distributedPolicy().store().get("a") == null);
            await(() -> InternalAsyncTest.core(cache).reservedKeys() == 0);
            assertThat(cache.synchronous().getIfPresent("a")).isNull();
            assertThat(cache.synchronous().getIfPresent("b")).isEqualTo("newer");
        }
    }

    @Test
    @SuppressWarnings("FutureReturnValueIgnored") // taken from the future of the call
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC, Operation.INVALIDATE_ALL})
    void a_compute_waiting_for_its_future_holds_no_invalidate_all_and_ends() throws Exception {
        try (DistributedAsyncCache<String, String> cache = builder(DistributionMode.INVALIDATE).buildAsync()) {
            cache.synchronous().put("k", "v");
            CountDownLatch computing = new CountDownLatch(1);
            CompletableFuture<Object> compute = running(() -> cache.asMap().compute("k", (key, held) -> {
                computing.countDown();
                return new CompletableFuture<>();
            }));
            hold(computing);
            long started = System.nanoTime();
            cache.synchronous().asMap().merge("other", "v", String::concat);
            cache.synchronous().invalidateAll(List.of("other"));
            assertThat(System.nanoTime() - started).isLessThan(TimeUnit.MILLISECONDS.toNanos(900));
            assertThat(ended(compute.<Object>handle((result, failure) -> failure)))
                    .isInstanceOf(CompletionException.class)
                    .extracting(failure -> ((Throwable) failure).getCause()).isInstanceOf(TimeoutException.class);
            assertThat(cache.synchronous().getIfPresent("k")).isEqualTo("v");

            CountDownLatch again = new CountDownLatch(1);
            CompletableFuture<String> late = new CompletableFuture<>();
            AtomicInteger runs = new AtomicInteger();
            CompletableFuture<CompletableFuture<String>> second = running(() -> cache.asMap().compute("k",
                    (key, held) -> {
                        runs.incrementAndGet();
                        again.countDown();
                        return late;
                    }));
            hold(again);
            pause(50);
            started = System.nanoTime();
            cache.synchronous().invalidateAll();
            assertThat(System.nanoTime() - started).isLessThan(TimeUnit.MILLISECONDS.toNanos(700));
            late.complete("computed");
            // decided again, as what it was computed from is gone
            assertThat(ended(second)).isCompletedWithValue("computed");
            assertThat(runs).hasValue(2);
            assertThat(cache.synchronous().getIfPresent("k")).isEqualTo("computed");
        }
    }

    // the function's first run, on the copy held, returns a future not completed; the store has another value, so that
    // it runs again before that future is waited for, and returns none: nothing is left to wait for
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    // taken from the future of the call; null where the function returned none
    @SuppressWarnings({"FutureReturnValueIgnored", "DataFlowIssue", "ConstantValue"})
    @Covers(operations = {Operation.ASYNC, Operation.ATOMIC})
    void a_compute_deciding_again_does_not_wait_for_the_future_of_its_first_run(boolean removes) throws Exception {
        try (DistributedAsyncCache<String, String> cache = builder(DistributionMode.NONE).buildAsync();
             DistributedCache<String, String> other = builder(DistributionMode.NONE).build()) {
            cache.synchronous().put("k", "v");
            other.put("k", "elsewhere");
            List<String> seen = new CopyOnWriteArrayList<>();
            CompletableFuture<String> computed = ended(running(() -> cache.asMap().compute("k", (key, held) -> {
                seen.add(held == null ? "none" : held.join());
                if (seen.size() == 1) {
                    return new CompletableFuture<>();
                }
                return removes ? null : held;
            })));
            assertThat(seen).containsExactly("v", "elsewhere");
            if (removes) {
                assertThat(computed).isNull();
            } else {
                assertThat(computed).isCompletedWithValue("elsewhere");
            }
            assertThat(cache.synchronous().getIfPresent("k")).isEqualTo(removes ? null : "elsewhere");
        }
    }

    // asynchronous puts

    @Test
    @Covers(operations = Operation.LOAD, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_load_waiting_for_a_put_that_fails_loads() throws Exception {
        try (DistributedAsyncCache<String, String> cache = builder(DistributionMode.INVALIDATE).buildAsync()) {
            for (String read : List.of("get", "async get", "getAll", "async getAll")) {
                CountDownLatch writing = new CountDownLatch(1);
                CountDownLatch go = new CountDownLatch(1);
                AtomicBoolean first = new AtomicBoolean(true);
                before = writes -> {
                    if (first.compareAndSet(true, false)) {
                        writing.countDown();
                        hold(go);
                        throw new StoreException("refused", false);
                    }
                };
                cache.put("k", CompletableFuture.completedFuture("v"));
                hold(writing);
                CompletableFuture<String> get = running(() -> switch (read) {
                    case "get" -> cache.synchronous().get("k", key -> "loaded");
                    case "async get" -> cache.get("k", key -> "loaded").get();
                    case "getAll" -> cache.synchronous().getAll(List.of("k"), keys -> Map.of("k", "loaded")).get("k");
                    default -> cache.getAll(List.of("k"), keys -> Map.of("k", "loaded")).get().get("k");
                });
                pause(50);
                go.countDown();
                assertThat(ended(get)).as(read).isEqualTo("loaded");
                cache.synchronous().invalidate("k");
            }
        }
    }

    @Test
    @Covers(operations = Operation.ASYNC)
    void puts_replaced_before_their_futures_complete_are_not_kept() {
        try (DistributedAsyncCache<String, String> cache = builder(DistributionMode.INVALIDATE).buildAsync()) {
            for (int put = 0; put < 1_000; put++) {
                cache.put("k", new CompletableFuture<>());
            }
            assertThat(InternalAsyncTest.core(cache).unsettledPuts()).isLessThan(5);
        }
    }

    // loaders using the cache

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void a_loader_of_a_bulk_load_may_ask_for_another_key_of_it() throws Exception {
        AtomicReference<DistributedLoadingCache<String, String>> self = new AtomicReference<>();
        CacheLoader<String, String> loader = key -> switch (key) {
            case "a" -> "a";
            case "b" -> self.get().get("a") + "b";
            default -> self.get().getAll(List.of("a", "b")).get("b") + "c";
        };
        try (DistributedLoadingCache<String, String> cache = builder(DistributionMode.INVALIDATE).build(loader)) {
            self.set(cache);
            assertThat(ended(running(() -> cache.getAll(List.of("a", "b", "c")))))
                    .isEqualTo(Map.of("a", "a", "b", "ab", "c", "abc"));
            assertThat(cache.distributedPolicy().store().get("c")).isNotNull();
        }
    }

    // two threads, each with a bulk load whose loader asks for the other's key
    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void bulk_loads_waiting_for_each_other_end() throws Exception {
        AtomicReference<DistributedLoadingCache<String, String>> self = new AtomicReference<>();
        CyclicBarrier both = new CyclicBarrier(2);
        Map<String, AtomicBoolean> first = Map.of("a", new AtomicBoolean(true), "b", new AtomicBoolean(true));
        CacheLoader<String, String> loader = key -> {
            if (first.get(key).compareAndSet(true, false)) {
                both.await(10, TimeUnit.SECONDS);
                String other = key.equals("a") ? "b" : "a";
                return key + self.get().getAll(List.of(other)).get(other).charAt(0);
            }
            return key;
        };
        try (DistributedLoadingCache<String, String> cache = builder(DistributionMode.INVALIDATE).build(loader)) {
            self.set(cache);
            CompletableFuture<Map<String, String>> one = running(() -> cache.getAll(List.of("a")));
            CompletableFuture<Map<String, String>> two = running(() -> cache.getAll(List.of("b")));
            assertThat(ended(one)).isEqualTo(Map.of("a", "ab"));
            assertThat(ended(two)).isEqualTo(Map.of("b", "ba"));
        }
    }

    @Test
    @Covers(operations = Operation.BULK_LOAD)
    void a_cache_loader_given_as_an_asynchronous_one_loads_in_bulk() throws Exception {
        AsyncCacheLoader<String, String> asynchronous = (CacheLoader<String, String>) key -> "l" + key;
        try (DistributedAsyncLoadingCache<String, String> cache = builder(DistributionMode.INVALIDATE)
                .buildAsync(asynchronous)) {
            assertThat(ended(cache.getAll(List.of("a", "b")))).isEqualTo(Map.of("a", "la", "b", "lb"));
        }
    }

    // listeners using the cache, run by an executor that runs them at once

    @Test
    @Covers(operations = Operation.WRITE)
    void a_removal_listener_run_at_once_may_use_the_cache() throws Exception {
        AtomicReference<DistributedCache<String, String>> self = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (DistributedCache<String, String> cache = builder(DistributionMode.INVALIDATE)
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run)
                        .removalListener((String key, String value, RemovalCause cause) -> {
                            if (key != null && !key.startsWith("removed")) {
                                try {
                                    self.get().put("removed " + key, String.valueOf(value));
                                    self.get().asMap().merge(key, "+", String::concat);
                                } catch (RuntimeException | Error e) {
                                    failure.set(e);
                                }
                            }
                        })).build()) {
            self.set(cache);
            cache.put("k", "v");
            ended(running(() -> {
                cache.invalidate("k");
                return true;
            }));
            assertThat(failure.get()).isNull();
            assertThat(cache.getIfPresent("removed k")).isEqualTo("v");
            assertThat(cache.getIfPresent("k")).isEqualTo("+");
        }
    }

    // others

    // a load that read the store before a put, and found nothing at the source, ends after the put's write
    @Test
    @Covers(operations = {Operation.LOAD, Operation.WRITE})
    void an_absence_is_not_remembered_over_a_put_of_this_instance() throws Exception {
        try (DistributedCache<String, String> cache = builder(DistributionMode.NONE).withNegativeCaching(HOUR)
                .build()) {
            CountDownLatch loading = new CountDownLatch(1);
            CountDownLatch written = new CountDownLatch(1);
            CountDownLatch go = new CountDownLatch(1);
            CompletableFuture<String> load = running(() -> cache.get("k", key -> {
                loading.countDown();
                hold(written);
                return null;
            }));
            hold(loading);
            after = writes -> {
                written.countDown();
                hold(go);
            };
            CompletableFuture<Boolean> put = running(() -> {
                cache.put("k", "v");
                return true;
            });
            ended(load);
            go.countDown();
            ended(put);
            InternalCore<String, String> core = ((InternalDistributedCache<String, String>) cache).core;
            core.l1().asMap().remove(core.wrap("k")); // as evicted
            assertThat(cache.getIfPresent("k")).isEqualTo("v");
        }
    }

    // an expiry of the user's may renew the row on reads elsewhere, which the copy refreshed does not know
    @Test
    @Covers(operations = Operation.REFRESH)
    void a_refresh_keeps_the_time_its_row_has() {
        DistributedExpiry<String, String> expiry = new DistributedExpiry<>() {
            @Override
            public Duration expireAfterCreate(String key, String value) {
                return Duration.ofMinutes(1);
            }

            @Override
            public Duration expireAfterUpdate(String key, String value, Duration currentDuration) {
                return currentDuration;
            }

            @Override
            public Duration expireAfterRead(String key, String value, Duration currentDuration) {
                return currentDuration;
            }
        };
        AtomicReference<Write> stored = new AtomicReference<>();
        after = writes -> writes.forEach(stored::set);
        try (DistributedLoadingCache<String, String> cache = builder(DistributionMode.INVALIDATE)
                .withStore(store -> store.expireEverywhereAfter(expiry)).build(key -> "refreshed");
             Store elsewhere = database.openStore("cache")) {
            cache.put("k", "v");
            Write put = stored.get();
            // at the version the store applied, which may be one of its own (PostgreSQL)
            long version = requireNonNull(elsewhere.read(List.of(put.hash()), HOUR).get(put.hash())).version();
            assertThat(elsewhere.touch(List.of(new Touch(put.hash(), version, HOUR)))).as("renewed").isEqualTo(1);
            cache.refresh("k").join();
            assertThat(cache.getIfPresent("k")).isEqualTo("refreshed");
            assertThat(stored.get().expiresAfter()).isGreaterThan(Duration.ofMinutes(50));
        }
    }

    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void a_count_ending_with_an_error_ends_for_those_that_joined_it() {
        CountDownLatch counting = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        Adapter<String, String> adapter = settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public long countValues(Duration maximumAge) {
                counting.countDown();
                hold(go);
                throw new InternalError("out of heap");
            }
        };
        try (DistributedCache<String, String> cache = builder(DistributionMode.INVALIDATE, adapter).build()) {
            CompletableFuture<Object> first = running(() -> cache.distributedPolicy().store().estimatedSizeNow());
            hold(counting);
            CompletableFuture<Object> joined = running(() -> cache.distributedPolicy().store().estimatedSizeNow());
            pause(100);
            go.countDown();
            assertThatThrownBy(() -> ended(first)).hasRootCauseInstanceOf(InternalError.class);
            assertThatThrownBy(() -> ended(joined)).hasRootCauseInstanceOf(InternalError.class);
        }
    }

    // a count begun before an invalidateAll does not answer one asked for after it
    @Test
    @Covers(operations = Operation.INVALIDATE_ALL)
    void a_size_asked_for_after_an_invalidate_all_is_not_from_before_it() throws Exception {
        CountDownLatch counting = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        Adapter<String, String> adapter = settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public long countValues(Duration maximumAge) {
                long counted = super.countValues(maximumAge);
                if (first.compareAndSet(true, false)) {
                    counting.countDown();
                    hold(go);
                }
                return counted;
            }
        };
        try (DistributedCache<String, String> cache = builder(DistributionMode.INVALIDATE, adapter)
                .withStore(store -> store.withOperationTimeout(Duration.ofSeconds(10))).build()) {
            cache.put("k", "v");
            CompletableFuture<Object> counted = running(() -> cache.distributedPolicy().store().estimatedSizeNow());
            hold(counting);
            cache.invalidateAll();
            assertThat(ended(running(() -> cache.distributedPolicy().store().estimatedSizeNow()))).isZero();
            go.countDown();
            assertThat(ended(counted)).isEqualTo(1L);
        }
    }

    // the map's views

    @Test
    @Covers(operations = Operation.ATOMIC)
    void a_bulk_removal_through_a_view_leaves_a_value_its_predicate_did_not_see() {
        try (DistributedCache<String, String> cache = builder(DistributionMode.INVALIDATE).build()) {
            cache.put("k", "old");
            assertThat(cache.asMap().values().removeIf(value -> {
                cache.put("k", "new");
                return value.equals("old");
            })).isFalse();
            assertThat(cache.getIfPresent("k")).isEqualTo("new");
        }
    }

    @Test
    void a_stream_of_a_view_leaves_out_what_expired() {
        AtomicLong ticker = new AtomicLong();
        try (DistributedCache<String, String> cache = builder(DistributionMode.INVALIDATE)
                .withStore(store -> store.expireEverywhereAfterWrite(HOUR))
                .withCaffeine(caffeine -> caffeine.ticker(ticker::get).expireAfterWrite(Duration.ofMinutes(1)))
                .build()) {
            cache.put("a", "1");
            ticker.addAndGet(Duration.ofSeconds(50).toNanos());
            cache.put("b", "2");
            ticker.addAndGet(Duration.ofSeconds(20).toNanos());
            assertThat(cache.asMap().values().stream().toList()).containsExactly("2");
        }
    }

    @Test
    void a_local_expiry_of_forever_builds() {
        try (DistributedCache<String, String> cache = builder(DistributionMode.INVALIDATE).withCaffeine(caffeine ->
                caffeine.expireAfterWrite(ChronoUnit.FOREVER.getDuration())).build()) {
            cache.put("k", "v");
            assertThat(cache.getIfPresent("k")).isEqualTo("v");
        }
    }
}
