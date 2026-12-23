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
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import io.github.oberhoff.distributedcaffeine.testing.TestHashes;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the cache does in the background, when something there fails that should not: the store executor refusing tasks,
 * as a bounded one does while it is full, an {@code Error} (the heap full for a moment, a value nested too deeply), a
 * loss while the feed is being resumed. A single such failure must not hang a key, end a loop for good or leave the
 * cache trusting copies nobody tells it about. Found by the independent review of 2026-12-11 (VISION.md, the plan's
 * step 9), each shown here before it was fixed.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
@SuppressWarnings("resource") // every cache a test opens is closed after it (@AfterEach)
class InternalBackgroundFailureTest {

    private final List<AutoCloseable> closeables = new ArrayList<>();
    private final AtomicInteger refuse = new AtomicInteger(); // how many tasks the executor refuses next
    private final SimulatedEnvironment environment = new SimulatedEnvironment(42);

    @AfterEach
    void tearDown() throws Exception {
        refuse.set(0);
        for (int i = closeables.size() - 1; i >= 0; i--) {
            closeables.get(i).close();
        }
    }

    // a step that may fail: what matters is what comes after it
    @SuppressWarnings("java:S1181") // an Error is what some of the tests throw
    private static void quietly(Runnable step) {
        try {
            step.run();
        } catch (RuntimeException | Error e) {
            // expected at most: the failure injected
        }
    }

    private Executor refusing(Executor executor) {
        return task -> {
            if (refuse.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new RejectedExecutionException("full");
            }
            executor.execute(task);
        };
    }

    private InMemoryDatabase database(StoreProfile profile) {
        InMemoryDatabase database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000, 42, profile);
        database.simulate(environment.forDatabase());
        return database;
    }

    private DistributedCache<String, String> simulated(Adapter<String, String> adapter) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(s -> s.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1))
                        .withExecutor(refusing(Runnable::run)))
                .withCaffeine(caffeine -> caffeine.recordStats().executor(Runnable::run)
                        .ticker(environment::nanoTime))
                .withEnvironment(environment).build();
        closeables.add(cache);
        return cache;
    }

    private DistributedAsyncCache<String, String> async(InMemoryDatabase database) {
        Adapter<String, String> adapter = settings -> database.openStore("cache");
        DistributedAsyncCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(s -> s.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1))
                        .withExecutor(refusing(ForkJoinPool.commonPool())))
                .buildAsync();
        closeables.add(cache);
        return cache;
    }

    @Test
    @SuppressWarnings("FutureReturnValueIgnored") // whether it fails is not the point
    @Covers(operations = Operation.BULK_LOAD, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void a_bulk_load_the_executor_refuses_leaks_nothing_and_leaves_no_key_hanging() throws Exception {
        DistributedAsyncCache<String, String> cache = async(new InMemoryDatabase());
        refuse.set(1);
        quietly(() -> cache.getAll(List.of("a", "b"), keys -> Map.of("a", "1", "b", "2")));
        refuse.set(0);
        await(() -> InternalAsyncTest.core(cache).reservedKeys() == 0);
        assertThat(cache.get("a", key -> "again").get(5, TimeUnit.SECONDS)).isNotNull();
    }

    @Test
    @SuppressWarnings("FutureReturnValueIgnored") // whether it fails is not the point
    @Covers(operations = Operation.LOAD, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void a_load_the_executor_refuses_leaves_no_key_hanging() throws Exception {
        DistributedAsyncCache<String, String> cache = async(new InMemoryDatabase());
        refuse.set(1);
        quietly(() -> cache.get("a", key -> "1"));
        refuse.set(0);
        assertThat(cache.get("a", key -> "again").get(5, TimeUnit.SECONDS)).isNotNull();
    }

    private Adapter<String, String> counting(InMemoryDatabase database, AtomicInteger beats) {
        return settings -> new InternalCoreTest.DelegatingStore(database.openStore("cache")) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                if (writes.stream().anyMatch(write -> write.hash().equals(InternalHeartbeat.HASH))) {
                    beats.incrementAndGet();
                }
                return super.write(writes);
            }
        };
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void a_heartbeat_the_executor_refuses_is_not_the_last() {
        AtomicInteger beats = new AtomicInteger();
        simulated(counting(database(StoreProfile.POSTGRESQL), beats));
        environment.advance(Duration.ofSeconds(30));
        assertThat(beats.get()).isPositive();
        refuse.set(20);
        for (int i = 0; i < 25 && refuse.get() > 0; i++) {
            quietly(() -> environment.advance(Duration.ofSeconds(1)));
        }
        refuse.set(0);
        int before = beats.get();
        advanceUntil(() -> beats.get() > before, Duration.ofMinutes(5));
        assertThat(beats.get()).isGreaterThan(before);
    }

    // A task the executor refused runs on a thread of its own (InternalExecutors#accepting), a real one outside the
    // simulated time: advanced in one jump, the time passed before that thread had scheduled the next run, which then
    // came only after the jump (seen 2026-12-12 under load, never alone). So in steps of a second, each giving the
    // real threads a moment, until the condition holds or the time is up
    private void advanceUntil(BooleanSupplier condition, Duration within) {
        for (long seconds = 0; seconds < within.toSeconds() && !condition.getAsBoolean(); seconds++) {
            pause(1);
            environment.advance(Duration.ofSeconds(1));
        }
    }

    @Test
    @Covers(operations = Operation.POLL, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void polls_the_executor_refuses_do_not_leave_the_cache_deaf() {
        InMemoryDatabase database = database(StoreProfile.JDBC);
        DistributedCache<String, String> holder = simulated(settings -> database.openStore("cache"));
        DistributedCache<String, String> writer = simulated(settings -> database.openStore("cache"));
        writer.put("k", "old");
        environment.advance(Duration.ofSeconds(3));
        assertThat(holder.getIfPresent("k")).isEqualTo("old");
        refuse.set(20);
        for (int i = 0; i < 25 && refuse.get() > 0; i++) {
            quietly(() -> environment.advance(Duration.ofSeconds(1)));
        }
        refuse.set(0);
        writer.put("k", "new");
        // until the old copy is gone: dropped by the write's message, or replaced
        advanceUntil(() -> !"old".equals(holder.policy().getIfPresentQuietly("k")), Duration.ofMinutes(10));
        assertThat(holder.getIfPresent("k")).as(String.valueOf(holder.distributedPolicy().synchronizationState()))
                .isEqualTo("new");
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.MESSAGE, faults = Fault.ERROR)
    void an_error_while_applying_changes_is_a_gap() {
        List<String> events = new ArrayList<>();
        InternalDelivery delivery = new InternalDelivery("test", Runnable::run, messages -> {
            throw new StackOverflowError("a deeply nested value");
        }, () -> events.add("gap"), () -> events.add("lost"), () -> events.add("resumed"));
        quietly(() -> delivery.onChanges(List.of(new Change(Change.Kind.WRITTEN, "h", 1))));
        quietly(() -> delivery.onChanges(List.of()));
        assertThat(events).contains("gap");
    }

    // the gap itself failing once (an Error, the heap full for a moment) is tried again, as the gap of an overflow
    // already was for an exception: given up, the copies stayed trusted after changes were lost (the audit by bug
    // class, 2026-12-14, candidate B: "an Error in a gap of InternalDelivery")
    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.MESSAGE, faults = Fault.ERROR)
    void a_gap_failing_once_is_tried_again() {
        List<String> events = new ArrayList<>();
        AtomicBoolean failing = new AtomicBoolean(true);
        InternalDelivery delivery = new InternalDelivery("test", Runnable::run, messages -> {
            throw new IllegalStateException("applying failed");
        }, () -> {
            if (failing.getAndSet(false)) {
                throw new OutOfMemoryError("for a moment");
            }
            events.add("gap");
        }, () -> events.add("lost"), () -> events.add("resumed"));
        quietly(() -> delivery.onChanges(List.of(new Change(Change.Kind.WRITTEN, "h", 1))));
        assertThat(events).containsExactly("gap");
    }

    // a store coming back reports its gap at once, often before any call has closed the guard: the gap's pass, which
    // stopped at the open guard, is tried again once the guard lets a probe through, so that the copies it was to check
    // are checked without a read of them (the audit by bug class, 2026-12-14, candidate B: "a gap's pass skips the
    // copies and the control row while the guard is open, and nothing repeats it")
    @Test
    @Covers(operations = Operation.REVALIDATION, seams = Seam.FEED, faults = Fault.GAP)
    void a_gap_while_the_guard_is_open_is_checked_once_the_store_answers() {
        InMemoryDatabase database = database(StoreProfile.POSTGRESQL);
        DistributedCache<String, String> holder = simulated(settings -> database.openStore("cache"));
        DistributedCache<String, String> writer = simulated(settings -> database.openStore("cache"));
        writer.put("k", "old");
        environment.advance(Duration.ofSeconds(3));
        assertThat(holder.getIfPresent("k")).isEqualTo("old");
        database.pauseDelivery();
        writer.put("k", "new"); // its message lost with the store going down
        database.setDown(true);
        for (int i = 0; i < 5; i++) {
            quietly(() -> holder.getIfPresent("other")); // the guard opens
        }

        database.setDown(false); // a gap, the guard still open

        advanceUntil(() -> !"old".equals(holder.policy().getIfPresentQuietly("k")), Duration.ofMinutes(1));
        assertThat(holder.policy().getIfPresentQuietly("k")).as("checked without a read of it").isNotEqualTo("old");
    }

    @Test
    @Covers(operations = {Operation.START_WITHOUT_STORE, Operation.POLL})
    void a_polled_cache_started_without_its_store_does_not_take_its_feed_for_silent() {
        InMemoryDatabase database = database(StoreProfile.JDBC);
        for (int i = 0; i < 4; i++) {
            simulated(settings -> database.openStore("cache"));
        }
        AtomicBoolean reachable = new AtomicBoolean();
        DistributedCache<String, String> started = simulated(settings -> {
            if (!reachable.get()) {
                throw new StoreException("Connection refused", null, false, true);
            }
            return database.openStore("cache");
        });
        reachable.set(true);
        environment.advance(Duration.ofMinutes(2));
        assertThat(started.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
        long before = started.distributedStats().silenceCount();
        environment.advance(Duration.ofMinutes(30));
        assertThat(started.distributedStats().silenceCount() - before).as("silences in 30 minutes").isZero();
    }

    @Test
    @Covers(operations = Operation.RESUME, seams = Seam.FEED, faults = Fault.LOSS)
    void a_loss_while_resuming_is_not_covered_up_by_the_gap_of_the_resume() {
        InMemoryDatabase database = database(StoreProfile.POSTGRESQL);
        AtomicInteger resumes = new AtomicInteger();
        List<ChangeListener> listeners = new ArrayList<>();
        DistributedCache<String, String> cache = simulated(settings -> new InternalCoreTest.DelegatingStore(
                database.openStore("cache")) {
            @Override
            public ChangeSubscription subscribe(ChangeListener listener) {
                listeners.add(listener);
                return new ChangeSubscription() {
                    @Override
                    public void resume() {
                        if (resumes.incrementAndGet() > 1) {
                            throw new StoreException("still down", null, false, true);
                        }
                        listener.onLost(new IllegalStateException("broken again at once"));
                    }

                    @Override
                    public void close() {
                        // nothing to close
                    }
                };
            }
        });
        listeners.get(0).onLost(new IllegalStateException("broken"));
        environment.advance(Duration.ofSeconds(3));
        assertThat(resumes.get()).isGreaterThan(1);
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
    }

    // the connection a silent feed was resumed on goes silent too, before anything arrived on it
    @Test
    @Covers(operations = {Operation.RESUME, Operation.HEARTBEAT}, seams = Seam.FEED, faults = Fault.LOSS)
    void a_feed_silent_again_right_after_its_resume_is_resumed_again() {
        InMemoryDatabase database = database(StoreProfile.POSTGRESQL);
        AtomicInteger resumes = new AtomicInteger();
        AtomicBoolean delivering = new AtomicBoolean(true);
        DistributedCache<String, String> cache = simulated(settings -> new InternalCoreTest.DelegatingStore(
                database.openStore("cache")) {
            @Override
            public ChangeSubscription subscribe(ChangeListener listener) {
                ChangeSubscription subscribed = super.subscribe(new ChangeListener() {
                    @Override
                    public void onChanges(List<Change> changes) {
                        if (delivering.get()) {
                            listener.onChanges(changes);
                        }
                    }

                    @Override
                    public void onGap() {
                        listener.onGap();
                    }

                    @Override
                    public void onLost(Throwable cause) {
                        listener.onLost(cause);
                    }
                });
                return new ChangeSubscription() {
                    @Override
                    public void resume() {
                        subscribed.resume();
                        delivering.set(resumes.incrementAndGet() > 1);
                    }

                    @Override
                    public void close() {
                        subscribed.close();
                    }
                };
            }
        });
        delivering.set(false);

        environment.advance(Duration.ofMinutes(2));

        assertThat(resumes).as("the second resume delivers").hasValue(2);
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
        assertThat(cache.distributedStats().silenceCount()).as("one silence, however many attempts").isEqualTo(1);
    }

    // a copy a read extended, whose row the store holds with an earlier end (a failover lost the renewal), is capped to
    // that end by the check after the gap: counted from when the check's read was sent, not from its answer, which
    // came seconds later here, or the copy outlived its row by that long. Its renewal failing meanwhile, as the store
    // does not answer it, so that none raises it again
    @Test
    @Covers(operations = {Operation.READ, Operation.RENEWAL}, seams = Seam.STORE_CALL,
            faults = Fault.SLOWER_THAN_WINDOW)
    void a_copy_capped_to_its_row_ends_with_the_row_however_long_the_read_took() {
        InMemoryDatabase database = database(StoreProfile.POSTGRESQL);
        AtomicBoolean slowAndShorter = new AtomicBoolean();
        AtomicBoolean renewalsFail = new AtomicBoolean();
        List<ChangeListener> listeners = new ArrayList<>();
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(settings ->
                        new InternalCoreTest.DelegatingStore(database.openStore("cache")) {
                            @Override
                            public ChangeSubscription subscribe(ChangeListener listener) {
                                listeners.add(listener);
                                return super.subscribe(listener);
                            }

                            @Override
                            public int touch(Collection<Touch> touches) {
                                if (renewalsFail.get()) {
                                    throw new StoreException("no answer", null, false, true);
                                }
                                return super.touch(touches);
                            }

                            @Override
                            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                                Map<String, Row> rows = new LinkedHashMap<>(super.read(hashes, maxAge));
                                Row row = rows.get(TestHashes.of("k").toHex());
                                if (row != null && slowAndShorter.getAndSet(false)) {
                                    environment.advance(Duration.ofSeconds(5)); // the answer takes 5 s
                                    rows.put(row.hash(), new Row(row.hash(), row.key(), row.value(), row.state(),
                                            row.version(), row.age(), row.age().plus(Duration.ofSeconds(20))));
                                }
                                return rows;
                            }
                        })
                .withSerializers(s -> s.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withHashProvider((key, hasher) -> TestHashes.of(key))
                .withStore(store -> store.expireEverywhereAfter(DistributedExpiry.accessing((key, value) ->
                        Duration.ofSeconds(60))).withExecutor(Runnable::run))
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime).recordStats())
                .withEnvironment(environment).build();
        closeables.add(cache);
        cache.put("k", "v");
        environment.advance(Duration.ofSeconds(10));
        assertThat(cache.getIfPresent("k")).as("read: the copy extended to 60 s from now").isEqualTo("v");

        slowAndShorter.set(true);
        renewalsFail.set(true);
        listeners.get(0).onGap(); // checked: the row ends 20 s from the check's read, which takes 5 s
        assertThat(slowAndShorter).as("checked").isFalse();

        environment.advance(Duration.ofSeconds(17)); // 22 s after the read was sent, 2 s after the row's end
        long reads = cache.distributedStats().storeReadCount();
        cache.getIfPresent("k");
        assertThat(cache.distributedStats().storeReadCount()).as("the copy ended with its row: read from the store")
                .isGreaterThan(reads);
    }

    @Test
    @Covers(operations = Operation.POLL, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void an_error_in_a_poll_is_not_the_end_of_the_polling() {
        InMemoryDatabase database = database(StoreProfile.JDBC);
        AtomicBoolean exhausted = new AtomicBoolean();
        DistributedCache<String, String> holder = simulated(InternalCoreTest.offered(settings ->
                new InternalCoreTest.DelegatingStore(database.openStore("cache")) {
                    @Override
                    public List<Change> changedWithin(Duration within) {
                        if (exhausted.getAndSet(false)) {
                            throw new OutOfMemoryError("thrown by the test");
                        }
                        return super.changedWithin(within);
                    }
                }));
        DistributedCache<String, String> writer = simulated(settings -> database.openStore("cache"));
        writer.put("k", "old");
        environment.advance(Duration.ofSeconds(3));
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        exhausted.set(true);
        quietly(() -> environment.advance(Duration.ofSeconds(3)));
        assertThat(exhausted).as("a poll met the error").isFalse();
        writer.put("k", "new");
        environment.advance(Duration.ofSeconds(3));

        assertThat(holder.getIfPresent("k")).isEqualTo("new");
    }

    // a value this instance cannot read, its reading ending in an Error rather than an exception, is a miss as any
    // other, and the other changes of its batch are applied
    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void a_value_nested_too_deeply_to_be_read_is_a_miss() {
        InternalSerializer<String> serializer = InternalSerializer.of(new StringSerializer<>() {
            @Override
            public String serialize(String object) {
                return object;
            }

            @Override
            public String deserialize(String value) {
                throw new StackOverflowError("thrown by the test");
            }
        });
        assertThatThrownBy(() -> serializer.deserialize(new byte[]{1}))
                .isInstanceOf(InternalSerializer.SerializationException.class);
    }

    // the wrapper every store executor gets (InternalExecutors#accepting)

    @Test
    @Covers(operations = {Operation.ASYNC, Operation.MAINTENANCE}, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void a_refused_task_runs_on_a_thread_of_its_own() {
        for (Throwable refusal : List.of(new RejectedExecutionException("full"),
                new OutOfMemoryError("unable to create native thread"))) {
            CompletableFuture<Thread> ran = new CompletableFuture<>();
            InternalExecutors.accepting(task -> {
                if (refusal instanceof Error error) {
                    throw error;
                }
                throw (RuntimeException) refusal;
            }).execute(() -> ran.complete(Thread.currentThread()));

            assertThat(ran.orTimeout(10, TimeUnit.SECONDS).join())
                    .as("never in the caller's, which may hold a lock").isNotSameAs(Thread.currentThread());
        }
    }

    @Test
    @Covers(operations = Operation.ASYNC, seams = Seam.EXECUTOR_HOP, faults = Fault.ERROR)
    void a_task_failing_by_itself_is_not_run_twice() {
        AtomicInteger runs = new AtomicInteger();
        Executor direct = InternalExecutors.accepting(Runnable::run);
        assertThatThrownBy(() -> direct.execute(() -> {
            runs.incrementAndGet();
            throw new OutOfMemoryError("thrown by the test");
        })).isInstanceOf(OutOfMemoryError.class);
        pause(100);
        assertThat(runs).hasValue(1);
    }

    @Test
    @Covers(operations = Operation.MAINTENANCE, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void an_executor_shut_down_by_its_owner_refuses_for_good() {
        ExecutorService service = Executors.newSingleThreadExecutor();
        Executor accepting = InternalExecutors.accepting(service);
        assertThat(InternalExecutors.isShutdown(accepting)).isFalse();
        service.shutdown();
        assertThat(InternalExecutors.isShutdown(accepting)).isTrue();
        assertThatThrownBy(() -> accepting.execute(() -> {
        })).isInstanceOf(RejectedExecutionException.class);
        assertThat(accepting).as("caches sharing an executor share their polling")
                .isEqualTo(InternalExecutors.accepting(service));
    }

    @Test
    @Covers(operations = Operation.MAINTENANCE, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void an_error_in_the_maintenance_is_not_its_end() {
        InMemoryDatabase database = database(StoreProfile.POSTGRESQL);
        AtomicInteger runs = new AtomicInteger();
        simulated(settings -> new InternalCoreTest.DelegatingStore(database.openStore("cache")) {
            @Override
            public int expire(Duration maximumAge, long version, int limit) {
                if (runs.incrementAndGet() == 1) {
                    throw new OutOfMemoryError("thrown by the test");
                }
                return super.expire(maximumAge, version, limit);
            }
        });
        for (int i = 0; i < 60; i++) {
            quietly(() -> environment.advance(Duration.ofMinutes(1)));
        }
        assertThat(runs.get()).as("maintenance runs in an hour").isGreaterThan(1);
    }
}
