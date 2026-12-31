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
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The atomic methods deciding on what this instance holds: a removal of a held value, a compute whose future completes
 * later, and a {@code putIfAbsent} or {@code replace} whose future does. Each is run with everything another instance
 * may do to the key, unheard of here, before the call or right before its write, and answers and leaves what it would
 * if it had come after. The version alone does not tell all of it (an {@code invalidateAll}, a failover), so that the
 * reads these methods make are needed.
 *
 * @author Andreas Oberhoff
 */
@Covers(operations = Operation.ATOMIC)
@Timeout(30)
class InternalHeldDecisionTest {

    private static final String KEY = "k";
    private static final String HELD = "held";
    private static final String NEW = "new";
    private static final String OTHER = "other";

    private final InMemoryDatabase database = new InMemoryDatabase(StoreProfile.ofProperty());
    private final DistributedAsyncCache<String, String> elsewhere = cache();
    private final DistributedAsyncCache<String, String> cache = cache();

    private DistributedAsyncCache<String, String> cache() {
        Adapter<String, String> adapter = settings -> database.openStore("cache");
        return DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(Duration.ofHours(1)))
                .buildAsync();
    }

    @BeforeEach
    void hold() {
        cache.synchronous().put(KEY, HELD);
        settle();
        assertThat(held()).isEqualTo(HELD);
        database.pauseDelivery();
    }

    @AfterEach
    void close() {
        cache.close();
        elsewhere.close();
    }

    // what this instance holds, told of nothing: no store call
    private @Nullable String held() {
        return cache.synchronous().policy().getIfPresentQuietly(KEY);
    }

    private void settle() {
        InternalCore<String, String> core = InternalAsyncTest.core(cache);
        await(() -> core.isUnreserved() && core.unsettledPuts() == 0 && core.isQuiescent());
    }

    // what another instance does to the key; present: what the store has of it then, given what it had
    @SuppressWarnings("ImmutableEnumChecker") // functions without a state
    private enum Meanwhile {
        NOTHING(value -> value),
        WRITTEN(value -> OTHER),
        // the same content at another version
        WRITTEN_AGAIN(value -> value),
        REMOVED(value -> null),
        // its row gone without a trace, as one cleaned up
        CLEANED_UP(value -> null);

        private final Function<@Nullable String, @Nullable String> present;

        Meanwhile(Function<@Nullable String, @Nullable String> present) {
            this.present = present;
        }
    }

    private void run(Meanwhile meanwhile) {
        switch (meanwhile) {
            case NOTHING -> {
                // as it was
            }
            case WRITTEN -> elsewhere.synchronous().put(KEY, OTHER);
            case WRITTEN_AGAIN -> {
                // not in the millisecond of the first write: two instances with the same node bits (one pair in
                // 1,024) would propose the same version for the same content, which is one state, not two
                // (InternalCore#advance)
                pause(2);
                elsewhere.synchronous().put(KEY, HELD);
            }
            case REMOVED -> elsewhere.synchronous().invalidate(KEY);
            case CLEANED_UP -> database.evict(InternalAsyncTest.core(cache).hashOf(KEY));
        }
    }

    // a method run; model: what it answers and what is left, of what the store has when it takes effect
    @SuppressWarnings("ImmutableEnumChecker") // functions without a state
    enum Method {
        REMOVE((c, p) -> String.valueOf(c.synchronous().asMap().remove(KEY)), value -> null, String::valueOf),
        REMOVE_VALUE((c, p) -> String.valueOf(c.synchronous().asMap().remove(KEY, HELD)),
                value -> HELD.equals(value) ? null : value, value -> String.valueOf(HELD.equals(value))),
        COMPUTE_TO_NOTHING((c, p) -> String.valueOf(c.synchronous().asMap().compute(KEY, (k, v) -> null)),
                value -> null, value -> "null"),
        COMPUTE_IF_PRESENT_TO_NOTHING((c, p) -> String.valueOf(c.synchronous().asMap().computeIfPresent(KEY,
                (k, v) -> null)), value -> null, value -> "null"),
        MERGE_TO_NOTHING((c, p) -> String.valueOf(c.synchronous().asMap().merge(KEY, NEW, (v, given) -> null)),
                value -> value == null ? NEW : null, value -> value == null ? NEW : "null"),
        ASYNC_REMOVE((c, p) -> answer(c.asMap().remove(KEY)), value -> null, String::valueOf),
        // appends to what it was given
        COMPUTE_LATER((c, p) -> answer(c.asMap().compute(KEY, (k, v) -> CompletableFuture.supplyAsync(
                () -> answer(v) + NEW, CompletableFuture.delayedExecutor(20, TimeUnit.MILLISECONDS)))),
                value -> value + NEW, value -> value + NEW);

        private final BiFunction<DistributedAsyncCache<String, String>, String, String> run;
        private final Function<@Nullable String, @Nullable String> leaves;
        private final Function<@Nullable String, String> answers;

        Method(BiFunction<DistributedAsyncCache<String, String>, String, String> run,
               Function<@Nullable String, @Nullable String> leaves, Function<@Nullable String, String> answers) {
            this.run = run;
            this.leaves = leaves;
            this.answers = answers;
        }

        private static String answer(@Nullable CompletableFuture<String> future) {
            return String.valueOf(future == null ? null : future.join());
        }
    }

    static Stream<Arguments> cases() {
        return Arrays.stream(Method.values()).flatMap(method -> Arrays.stream(Meanwhile.values())
                .flatMap(meanwhile -> Stream.of(Arguments.of(method, meanwhile.name(), true),
                        Arguments.of(method, meanwhile.name(), false))));
    }

    // once, right before the next conditional write
    private void beforeTheWrite(Runnable step) {
        AtomicBoolean due = new AtomicBoolean(true);
        database.setBeforeConditionalWrite(() -> {
            if (due.compareAndSet(true, false)) {
                step.run();
            }
        });
    }

    private void assertLeft(@Nullable String expected) {
        settle();
        assertThat(elsewhere.distributedPolicy().store().get(KEY)).as("in the store").satisfies(stored ->
                assertThat(stored == null ? null : stored.value()).isEqualTo(expected));
        database.resumeDelivery();
        settle();
        await(() -> Objects.equals(cache.synchronous().getIfPresent(KEY), expected)
                && Objects.equals(elsewhere.synchronous().getIfPresent(KEY), expected));
    }

    @ParameterizedTest(name = "{0}, meanwhile {1}, before the call {2}")
    @MethodSource("cases")
    void a_method_deciding_on_a_held_value_comes_after_what_happened_elsewhere(Method method, String name,
                                                                                boolean beforeTheCall) {
        Meanwhile meanwhile = Meanwhile.valueOf(name);
        if (beforeTheCall) {
            run(meanwhile);
        } else {
            beforeTheWrite(() -> run(meanwhile));
        }

        String answer = method.run.apply(cache, KEY);

        String present = meanwhile.present.apply(HELD);
        assertThat(answer).isEqualTo(method.answers.apply(present));
        assertLeft(method.leaves.apply(present));
    }

    static Stream<Arguments> pending() {
        return Stream.of("replace", "replace the value", "putIfAbsent").flatMap(method ->
                Stream.of(NEW, "a failure").flatMap(outcome -> Arrays.stream(Meanwhile.values())
                        .flatMap(meanwhile -> Stream.of(Arguments.of(method, outcome, meanwhile.name(), true),
                                Arguments.of(method, outcome, meanwhile.name(), false)))))
                // nothing put after all, so no write to come before
                .filter(of -> !(of.get()[0].equals("putIfAbsent") && !of.get()[1].equals(NEW)
                        && of.get()[3].equals(false)));
    }

    // decided when called: whatever happened to the key since, it gives way to
    @ParameterizedTest(name = "{0} with {1}, meanwhile {2}, before the future completes {3}")
    @MethodSource("pending")
    void a_put_whose_future_completes_later_gives_way_to_what_happened_elsewhere(String method, String outcome,
                                                                                  String name, boolean before) {
        Meanwhile meanwhile = Meanwhile.valueOf(name);
        String had = HELD;
        if (method.equals("putIfAbsent")) {
            cache.synchronous().invalidate(KEY);
            settle();
            had = null;
        }
        CompletableFuture<String> pending = new CompletableFuture<>();
        String answer = switch (method) {
            case "replace" -> Method.answer(cache.asMap().replace(KEY, pending));
            case "putIfAbsent" -> Method.answer(cache.asMap().putIfAbsent(KEY, pending));
            default -> cache.asMap().replace(KEY, CompletableFuture.completedFuture(HELD), pending) ? HELD : "false";
        };
        assertThat(answer).isEqualTo(String.valueOf(had));
        if (before) {
            run(meanwhile);
        } else {
            beforeTheWrite(() -> run(meanwhile));
        }

        if (outcome.equals(NEW)) {
            pending.complete(NEW);
        } else {
            pending.completeExceptionally(new IllegalStateException(outcome));
        }

        boolean stands = meanwhile == Meanwhile.NOTHING
                // nothing there before, nor now: no removal
                || (had == null && meanwhile == Meanwhile.CLEANED_UP);
        String left = meanwhile == Meanwhile.WRITTEN_AGAIN ? HELD : meanwhile.present.apply(had);
        assertLeft(!stands ? left : outcome.equals(NEW) ? NEW : null);
    }

    // a removal the store did not answer: the copy goes whatever became of it, as with invalidate
    @ParameterizedTest
    @EnumSource(value = Method.class, names = {"COMPUTE_LATER"}, mode = EnumSource.Mode.EXCLUDE)
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_removal_that_fails_drops_the_copy_here(Method method) {
        database.failNextWrites(1_000, false);

        assertThat(catchThrowable(() -> method.run.apply(cache, KEY))).isInstanceOf(StoreException.class);

        assertThat(held()).isNull();
        database.failNextWrites(0, false);
        await(() -> HELD.equals(cache.synchronous().getIfPresent(KEY)));
    }

    // written, but the answer lost: removed, whether the call could tell so or not
    @ParameterizedTest
    @EnumSource(value = Method.class, names = {"COMPUTE_LATER"}, mode = EnumSource.Mode.EXCLUDE)
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_removal_whose_answer_is_lost_leaves_nothing(Method method) {
        database.failNextWrites(1, true);

        Throwable failure = catchThrowable(() -> method.run.apply(cache, KEY));

        if (failure != null) {
            assertThat(failure).isInstanceOfSatisfying(StoreException.class,
                    e -> assertThat(e.isOutcomeUnknown()).isTrue());
        }
        assertLeft(null);
    }

    // cleared elsewhere, whether heard of or not: the value a replace was decided on is hidden at the very version it
    // had, and the new one must not come back in its place
    @Test
    void a_replace_whose_future_completes_after_an_invalidateAll_elsewhere_writes_nothing() {
        CompletableFuture<String> pending = new CompletableFuture<>();
        assertThat(Method.answer(cache.asMap().replace(KEY, pending))).isEqualTo(HELD);
        elsewhere.synchronous().invalidateAll();

        pending.complete(NEW);

        assertLeft(null);
    }

    // cleared elsewhere: the held value is gone at the very version it had, and no method decides on it
    @ParameterizedTest
    @EnumSource(Method.class)
    void a_method_deciding_on_a_held_value_comes_after_an_invalidateAll_elsewhere(Method method) {
        elsewhere.synchronous().invalidateAll();

        String answer = method.run.apply(cache, KEY);

        assertThat(answer).isEqualTo(method.answers.apply(null));
        assertLeft(method.leaves.apply(null));
    }

    // the held value lost in a failover not heard of, and another written at its very version: a removal answers and
    // removes that one, or leaves it where its value does not match
    @ParameterizedTest
    @EnumSource(value = Method.class, names = {"COMPUTE_LATER"}, mode = EnumSource.Mode.EXCLUDE)
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_STATE, faults = Fault.VERSION_REUSED)
    void a_removal_after_a_failover_answers_the_value_written_at_the_very_version(Method method) {
        reuseVersion();

        String answer = method.run.apply(cache, KEY);

        assertThat(answer).isEqualTo(method.answers.apply(OTHER));
        assertLeft(method.leaves.apply(OTHER));
    }

    // a compute whose future completes later is decided again as long as the copy is trusted, so it ends once this
    // instance has heard of the failover
    @Test
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_STATE, faults = Fault.VERSION_REUSED)
    void a_compute_completing_later_ends_once_a_failover_is_heard_of() {
        reuseVersion();
        CompletableFuture<String> answer = CompletableFuture.supplyAsync(
                () -> Method.COMPUTE_LATER.run.apply(cache, KEY));
        pause(200);

        database.resumeDelivery();

        assertThat(answer.join()).isEqualTo(OTHER + NEW);
        assertLeft(OTHER + NEW);
    }

    // a store polled has versions proposed by the instances, which repeat only as two proposals do, and no feed of its
    // own that reports the gap (see InternalPathParityTest)
    private void reuseVersion() {
        Assumptions.assumeTrue(database.profile().changes() == StoreProfile.Changes.FEED,
                "the store's own feed reports the failover's gap");
        assertThat(database.reuseVersion(InternalAsyncTest.core(cache).hashOf(KEY),
                OTHER.getBytes(StandardCharsets.UTF_8))).isTrue();
    }

    // messages may have been lost, an invalidateAll among them: no reason to give the value up, the one replaced
    // staying (found by InternalOverlapTest, 2026-12-31)
    @ParameterizedTest
    @ValueSource(strings = {"replace", "putIfAbsent"})
    @Covers(operations = Operation.ASYNC)
    void a_put_whose_future_completes_after_a_gap_is_written(String method) {
        Assumptions.assumeTrue(database.profile().changes() == StoreProfile.Changes.FEED, "a store polled has no gaps");
        database.resumeDelivery();
        if (method.equals("putIfAbsent")) {
            cache.synchronous().invalidate(KEY);
        }
        settle();
        CompletableFuture<String> pending = new CompletableFuture<>();
        CompletableFuture<String> had = method.equals("replace") ? cache.asMap().replace(KEY, pending)
                : cache.asMap().putIfAbsent(KEY, pending);
        assertThat(Method.answer(had)).isEqualTo(method.equals("replace") ? HELD : "null");
        long gaps = gaps();
        database.gap();
        await(() -> gaps() > gaps);

        pending.complete(NEW);

        assertLeft(NEW);
    }

    private long gaps() {
        return InternalAsyncTest.core(cache).gapsTold();
    }

    // the value a replace was decided on expired before the future completed, its row still there at its version
    @Test
    void a_replace_whose_value_expires_before_its_future_completes_writes_nothing() {
        Adapter<String, String> adapter = settings -> database.openStore("short");
        try (DistributedAsyncCache<String, String> expiring = DistributedCaffeine.newBuilder(
                        InternalCoreTest.offered(adapter))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofMillis(400))).buildAsync()) {
            expiring.synchronous().put(KEY, HELD);
            CompletableFuture<String> pending = new CompletableFuture<>();
            assertThat(Method.answer(expiring.asMap().replace(KEY, pending))).isEqualTo(HELD);
            pause(600);

            pending.complete(NEW);

            InternalCore<String, String> core = InternalAsyncTest.core(expiring);
            await(() -> core.unsettledPuts() == 0 && core.isUnreserved());
            assertThat(expiring.distributedPolicy().store().get(KEY)).isNull();
        }
    }
}
