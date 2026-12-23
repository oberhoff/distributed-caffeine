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
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import io.github.oberhoff.distributedcaffeine.testing.TestHashes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The retries the core owns (VISION.md, "Write retries"): a store classifies its failures and retries nothing; the
 * core repeats what is retryable as far as that is safe, keeps an outcome unknown once it was, and takes anything
 * else a store throws for a store failure.
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
@SuppressWarnings("resource") // every cache a test opens is closed after it (@AfterEach)
class InternalRetryTest {

    // the retries of the store guard alone, as the core's maintenance runs them
    private static final InternalStoreGuard GUARD = new InternalStoreGuard("test", InternalStatsCounter.of(false),
            InternalEnvironment.REAL);

    private static final Duration LONG = Duration.ofHours(1);
    private final StoreException rejected = new StoreException("rejected", null, false, true);
    private final StoreException broken = new StoreException("broken after sending", null, true, true);
    private final StoreException failed = new StoreException("failed for good", null, false, false);

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final List<AutoCloseable> closeables = new ArrayList<>();
    // what the next write calls do: fail before applying, or apply and fail afterwards
    private final Deque<InjectedFault> faults = new ArrayDeque<>();
    private final AtomicInteger puts = new AtomicInteger();
    private final AtomicInteger conditionalWrites = new AtomicInteger();

    private record InjectedFault(RuntimeException failure, boolean applied, Runnable meanwhile) {

        InjectedFault(RuntimeException failure, boolean applied) {
            this(failure, applied, () -> {
            });
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
    }

    @SuppressWarnings("ReturnValueIgnored") // an applied write's result is dropped: the failure is reported anyway
    private <T> T faulty(Supplier<T> write) {
        InjectedFault fault = faults.poll();
        if (fault == null) {
            return write.get();
        }
        if (fault.applied()) {
            write.get();
        }
        fault.meanwhile().run();
        throw fault.failure();
    }

    private DistributedCache<String, String> cache() {
        return cache(database);
    }

    private DistributedCache<String, String> cache(InMemoryDatabase database) {
        Adapter<String, String> adapter = settings -> new InternalCoreTest.DelegatingStore(
                database.openStore("cache")) {
            // the writes of keys, unconditional (put) or conditional; the library's own rows (the heartbeat's) pass
            @Override
            public WriteResult write(Collection<Write> writes) {
                if (writes.stream().allMatch(write -> write.hash().startsWith("#"))) {
                    return super.write(writes);
                }
                if (writes.stream().allMatch(Write::isAdvance)) {
                    puts.incrementAndGet();
                } else {
                    conditionalWrites.incrementAndGet();
                }
                return faulty(() -> super.write(writes));
            }
        };
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .build();
        closeables.add(cache);
        return cache;
    }

    // the decisions, one call at a time

    private static Supplier<String> failing(AtomicInteger calls, RuntimeException... failures) {
        return () -> {
            int call = calls.getAndIncrement();
            if (call < failures.length) {
                throw failures[call];
            }
            return "done";
        };
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE}, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_retryable_failure_is_tried_again_up_to_three_times() {
        AtomicInteger calls = new AtomicInteger();
        assertThat(GUARD.retrying(failing(calls, rejected, rejected), InternalStoreGuard.Operation.PUT))
                .isEqualTo("done");
        assertThat(calls).hasValue(3);

        AtomicInteger exhausted = new AtomicInteger();
        assertThatThrownBy(() -> GUARD.retrying(failing(exhausted, rejected, rejected, rejected),
                InternalStoreGuard.Operation.WRITE)).isInstanceOfSatisfying(StoreException.class,
                        e -> assertThat(e.isOutcomeUnknown()).isFalse())
                .hasMessageContaining("after 3 attempts");
        assertThat(exhausted).hasValue(3);
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE}, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_failure_that_is_not_retryable_is_not_tried_again() {
        AtomicInteger calls = new AtomicInteger();
        assertThatThrownBy(() -> GUARD.retrying(failing(calls, failed), InternalStoreGuard.Operation.READ))
                .isSameAs(failed);
        assertThat(calls).hasValue(1);
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE, Operation.ATOMIC}, seams = Seam.STORE_CALL,
            faults = Fault.OUTCOME_UNKNOWN)
    void an_unknown_outcome_ends_a_put_but_not_a_write_that_may_be_repeated_or_a_read() {
        AtomicInteger put = new AtomicInteger();
        assertThatThrownBy(() -> GUARD.retrying(failing(put, broken), InternalStoreGuard.Operation.PUT))
                .isSameAs(broken);
        assertThat(put).hasValue(1);

        AtomicInteger write = new AtomicInteger();
        assertThat(GUARD.retrying(failing(write, broken), InternalStoreGuard.Operation.WRITE)).isEqualTo("done");
        assertThat(write).hasValue(2);

        AtomicInteger read = new AtomicInteger();
        assertThat(GUARD.retrying(failing(read, broken), InternalStoreGuard.Operation.READ)).isEqualTo("done");
        assertThat(read).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_write_whose_outcome_was_unknown_in_one_attempt_stays_unknown() {
        AtomicInteger calls = new AtomicInteger();
        assertThatThrownBy(() -> GUARD.retrying(failing(calls, broken, failed), InternalStoreGuard.Operation.WRITE))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue())
                .hasMessageContaining("after 2 attempts");

        AtomicInteger read = new AtomicInteger();
        assertThatThrownBy(() -> GUARD.retrying(failing(read, broken, failed), InternalStoreGuard.Operation.READ))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isFalse());
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE}, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void anything_else_a_store_throws_is_a_store_failure_that_is_not_retried() {
        IllegalStateException bug = new IllegalStateException("a driver failing unexpectedly");
        AtomicInteger write = new AtomicInteger();
        assertThatThrownBy(() -> GUARD.retrying(failing(write, bug), InternalStoreGuard.Operation.WRITE))
                .isInstanceOfSatisfying(StoreException.class, e -> {
                    assertThat(e.isOutcomeUnknown()).as("a write may have been applied").isTrue();
                    assertThat(e.isRetryable()).isFalse();
                    assertThat(e).hasCause(bug);
                });
        assertThat(write).hasValue(1);

        AtomicInteger read = new AtomicInteger();
        assertThatThrownBy(() -> GUARD.retrying(failing(read, bug), InternalStoreGuard.Operation.READ))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isFalse());
    }

    // a putAll whose first attempt applied one key and found the other's version taken, its later attempts failing
    // (the read of the refused row, the write after it, or every attempt refused again until none is left): applied in
    // part, so the keys are dropped here. Taken as not applied, this instance kept serving its old copy of the key
    // applied, without distribution until that copy expired
    @ParameterizedTest
    @ValueSource(strings = {"read", "write", "refusedAgain"})
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_putAll_failing_after_a_part_of_it_was_applied_drops_its_keys(String failing) {
        AtomicInteger step = new AtomicInteger();
        Adapter<String, String> adapter = settings -> new InternalCoreTest.DelegatingStore(
                database.openStore("cache")) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                if (step.get() == 1 && writes.size() == 2) {
                    step.set(2);
                    String a = TestHashes.of("a").toHex();
                    Write applied = writes.stream().filter(write -> write.hash().equals(a)).findFirst().orElseThrow();
                    super.write(List.of(applied));
                    return WriteResult.refused(Set.of(TestHashes.of("b").toHex()));
                }
                if (step.get() == 2 && failing.equals("write")) {
                    throw failed;
                }
                if (step.get() == 2 && failing.equals("refusedAgain")) {
                    return WriteResult.refused(Set.of(TestHashes.of("b").toHex()));
                }
                return super.write(writes);
            }

            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                if (step.get() == 2 && failing.equals("read")) {
                    throw failed;
                }
                return super.read(hashes, maxAge);
            }
        };
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withHashProvider((key, hasher) -> TestHashes.of(key))
                .withDistributionMode(DistributionMode.NONE)
                .withStore(store -> store.expireEverywhereAfterWrite(LONG))
                .build();
        closeables.add(cache);
        cache.put("a", "old");
        step.set(1);

        assertThatThrownBy(() -> cache.putAll(Map.of("a", "new", "b", "new")))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue());
        step.set(0);

        assertThat(cache.getIfPresent("a")).as("the value applied, not the old copy").isEqualTo("new");
    }

    // through a cache

    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_put_rejected_twice_is_written_by_the_third_attempt_and_counted_once() {
        DistributedCache<String, String> cache = cache();
        faults.add(new InjectedFault(rejected, false));
        faults.add(new InjectedFault(rejected, false));

        cache.put("k", "v");

        assertThat(puts).hasValue(3);
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("v");
        assertThat(cache.distributedStats().storeFailureCount()).isZero();
    }

    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_put_whose_outcome_is_unknown_is_not_repeated_and_the_caller_is_told() {
        DistributedCache<String, String> cache = cache();
        faults.add(new InjectedFault(broken, true));

        assertThatThrownBy(() -> cache.put("k", "v"))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue());

        assertThat(puts).hasValue(1);
        assertThat(cache.distributedStats().unknownOutcomeCount()).isEqualTo(1);
        assertThat(cache.policy().getIfPresentQuietly("k")).as("not held: whether it was written is unknown")
                .isNull();
    }

    @Test
    @Covers(operations = Operation.LOAD, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_conditional_write_of_a_load_whose_outcome_is_unknown_is_repeated_and_returns_its_value() {
        DistributedCache<String, String> cache = cache();
        // applied, then broken: the repetition conflicts with its own write
        faults.add(new InjectedFault(broken, true));

        // deciding again on its own row returns the value it wrote
        assertThat(cache.get("k", k -> "v")).isEqualTo("v");

        assertThat(conditionalWrites).hasValue(2);
        assertThat(cache.getIfPresent("k")).isEqualTo("v");
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("v");
    }

    // an atomic map method's write is repeated after an unknown outcome; refused then, it is told by its row: its own
    // (the version proposed, the content written) counts as applied, anything else (a version the store chose)
    // throws, its outcome unknown, since
    // deciding again on its own result would apply the remapping twice

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_put_if_absent_whose_answer_was_lost_finds_its_own_row_and_reports_it_absent() {
        DistributedCache<String, String> cache = cache(proposing());
        faults.add(new InjectedFault(broken, true)); // applied, then broken

        assertThat(cache.asMap().putIfAbsent("k", "v")).isNull();

        assertThat(conditionalWrites).hasValue(2);
        assertThat(cache.getIfPresent("k")).isEqualTo("v");
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("v");
    }

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_merge_whose_answer_was_lost_finds_its_own_row_and_is_applied_once() {
        DistributedCache<String, String> cache = cache(proposing());
        cache.put("k", "1");
        faults.add(new InjectedFault(broken, true)); // applied, then broken

        assertThat(cache.asMap().merge("k", "1", InternalRetryTest::sum)).isEqualTo("2");

        assertThat(conditionalWrites).hasValue(2);
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("2");
        assertThat(cache.getIfPresent("k")).isEqualTo("2");
    }

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_remove_whose_answer_was_lost_finds_its_own_tombstone() {
        DistributedCache<String, String> cache = cache(proposing());
        cache.put("k", "v");
        faults.add(new InjectedFault(broken, true)); // applied, then broken

        assertThat(cache.asMap().remove("k", "v")).isTrue();

        assertThat(cache.distributedPolicy().store().get("k")).isNull();
        assertThat(cache.getIfPresent("k")).isNull();
    }

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_merge_whose_lost_write_did_not_land_is_applied_by_the_repetition() {
        DistributedCache<String, String> cache = cache();
        cache.put("k", "1");
        faults.add(new InjectedFault(broken, false)); // broken before applying

        assertThat(cache.asMap().merge("k", "1", InternalRetryTest::sum)).isEqualTo("2");

        assertThat(conditionalWrites).hasValue(2);
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("2");
    }

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_merge_whose_answer_was_lost_on_a_store_assigning_its_own_versions_is_not_applied_twice() {
        DistributedCache<String, String> cache = cache(new InMemoryDatabase(StoreProfile.POSTGRESQL));
        cache.put("k", "1");
        // applied at the store's version, then broken: the row cannot be told
        faults.add(new InjectedFault(broken, true));

        assertThatThrownBy(() -> cache.asMap().merge("k", "1", InternalRetryTest::sum))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue());

        assertThat(conditionalWrites).hasValue(2);
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("2");
        assertThat(cache.policy().getIfPresentQuietly("k")).as("not held: whether it was written is unknown")
                .isNull();
        assertThat(cache.distributedStats().unknownOutcomeCount()).isEqualTo(1);
    }

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_compute_whose_lost_write_did_not_land_but_raced_another_write_is_not_decided_again() {
        DistributedCache<String, String> cache = cache();
        DistributedCache<String, String> other = cache();
        cache.put("k", "a");
        // broken before applying, another instance writing meanwhile: the repetition is refused by a row not its own
        faults.add(new InjectedFault(broken, false, () -> other.put("k", "x")));

        assertThatThrownBy(() -> cache.asMap().compute("k", (k, v) -> v + "b"))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue());

        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("x");
        assertThat(cache.policy().getIfPresentQuietly("k")).isNull();
    }

    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_compute_rejected_before_applying_is_repeated() {
        DistributedCache<String, String> cache = cache();
        cache.put("k", "a");
        faults.add(new InjectedFault(rejected, false));

        assertThat(cache.asMap().compute("k", (k, v) -> v + "b")).isEqualTo("ab");

        assertThat(conditionalWrites).hasValue(2);
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("ab");
    }

    // a store applying the versions the core proposes (an adapter on PrimitiveStore by default), whatever profile the
    // suite runs under
    private static InMemoryDatabase proposing() {
        return new InMemoryDatabase(StoreProfile.PROPOSING);
    }

    private static String sum(String a, String b) {
        return String.valueOf(Integer.parseInt(a) + Integer.parseInt(b));
    }
}
