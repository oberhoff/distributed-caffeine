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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest.DelegatingStore;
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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every operation on a key held at every point where it leaves the core (before and after each store call it makes, in
 * the user's function it runs, while the future it was given is pending), every other operation run meanwhile, on the
 * same instance or on another one: what the two answered, what a read between them answered and what is left must be
 * what one plain Caffeine cache gives for the same calls one after the other, in one of the orders the overlap allows.
 * And both must end.
 * <p>
 * The other oracles do not hold an operation there: the parity tests call one operation after another, the explorers
 * vary the orders of a few chosen ones. The audit's second round (2026-12-25) found by reading a put lost to an atomic
 * method running, an older copy trusted after two overlapping puts, and an old copy served while a compute ran.
 *
 * @author Andreas Oberhoff
 */
@Timeout(1_800)
@SuppressWarnings({"ReferenceEquality", // IDLE, GAP and STORE_FAILED are the very objects
        "resource", // the views of a case's cache, closed with the case
        "SameReturnValue", // done(): no answer, as an operation of its own kind
        "JavaPrintToLogpoint"}) // what was left out is part of the result
class InternalOverlapTest {

    private static final String KEY = "k";
    // of the operations on several keys
    private static final String SECOND = "l";
    private static final List<String> KEYS = List.of(KEY, SECOND);
    // what a refresh loads
    private static final String REFRESHED = "r";
    private static final String FAILED = "the future put failed";
    private static final String SKIPPED = "skipped: ";
    private static final String STORE_FAILED = "the store call failed";
    // an operation that waits for the one held has this long to end by itself, before the other is let go
    private static final long BLOCKED_MILLIS = 60;
    private static final long HANGING_SECONDS = 4;

    enum Where {
        // without distribution, so that no message corrects what the instance got wrong
        SAME_INSTANCE,
        OTHER_INSTANCE
    }

    // what the caches are built with: each keeps other state beside the values (an expiry's times, absences remembered,
    // copies that outlive their rows), which an overlap may get wrong. None of the times is ever over here
    enum Setup {
        PLAIN, LOCAL_EXPIRY, EXPIRY_EVERYWHERE, NEGATIVE_CACHING,
        // an instance told of its own writes
        OWN_MESSAGES,
        // these two need distribution
        EXPIRY_IN_THE_STORE_ONLY, UPDATE;

        private boolean offered(Where where) {
            if (ONLY != null && !name().equals(ONLY)) {
                return false;
            }
            return where == Where.OTHER_INSTANCE ? this != OWN_MESSAGES : (this != EXPIRY_IN_THE_STORE_ONLY && this != UPDATE);
        }

        private DistributionMode mode(Where where) {
            return where == Where.SAME_INSTANCE && this != OWN_MESSAGES ? DistributionMode.NONE
                    : this == UPDATE ? DistributionMode.UPDATE : DistributionMode.INVALIDATE;
        }

        private DistributedCaffeine<String, String> applied(DistributedCaffeine<String, String> builder) {
            Duration hour = Duration.ofHours(1);
            return switch (this) {
                case PLAIN, OWN_MESSAGES, UPDATE -> builder;
                case LOCAL_EXPIRY -> builder.withCaffeine(caffeine -> caffeine.expireAfterWrite(hour)
                        .expireAfterAccess(hour).maximumSize(1_000));
                case EXPIRY_EVERYWHERE -> builder.withStore(store -> store.expireEverywhereAfterWrite(hour));
                case NEGATIVE_CACHING -> builder.withNegativeCaching(hour);
                case EXPIRY_IN_THE_STORE_ONLY -> builder.withStore(store -> store.expireStoreOnlyAfterWrite(hour));
            };
        }
    }

    // what an operation runs with: the value it writes and the hook its user function passes
    private record Context(DistributedAsyncCache<String, String> cache, String value, Runnable inside,
                           CompletableFuture<String> pending, InMemoryDatabase database,
                           AtomicReference<Supplier<@Nullable String>> refreshing) {

        // the caches are built with a loader, for refreshes alone: the operations loading bring their own
        private @Nullable Object refresh(@Nullable String loaded) {
            refreshing.set(() -> {
                inside.run();
                return loaded;
            });
            return ((DistributedLoadingCache<String, String>) cache.synchronous()).refresh(KEY).join();
        }

        private Map<String, String> both() {
            return Map.of(KEY, value, SECOND, value);
        }

        private Map<String, String> loadedFor(Iterable<? extends String> keys) {
            inside.run();
            Map<String, String> loaded = new HashMap<>();
            keys.forEach(key -> loaded.put(key, value));
            return loaded;
        }

        private DistributedCache<String, String> sync() {
            return cache.synchronous();
        }

        private String through(String result) {
            inside.run();
            return result;
        }
    }

    // model: the same call on plain Caffeine, a put of a future as the put of its value: it may take effect at any
    // moment from the call to the future's completion, all of which the other operation overlaps
    // again: the same with what its function answers when it runs again, which the core may have it do; null: the same
    private record Operated(String name, boolean pending, Function<Context, @Nullable Object> real,
                            BiFunction<Cache<String, String>, String, @Nullable Object> model,
                            @Nullable BiFunction<Cache<String, String>, String, @Nullable Object> again) {

        private Operated(String name, boolean pending, Function<Context, @Nullable Object> real,
                         BiFunction<Cache<String, String>, String, @Nullable Object> model) {
            this(name, pending, real, model, null);
        }

        // the other answer alone
        private Operated ranAgain() {
            return new Operated(name, pending, real, requireNonNull(again));
        }
    }

    // what a function given to compute answers in one run
    private enum Answer {
        NOTHING, HELD, DONE, LATER;

        private @Nullable CompletableFuture<String> of(@Nullable CompletableFuture<String> held, String value) {
            return switch (this) {
                case NOTHING -> null;
                case HELD -> held;
                case DONE -> CompletableFuture.completedFuture(value);
                case LATER -> CompletableFuture.supplyAsync(() -> value,
                        CompletableFuture.delayedExecutor(3, TimeUnit.MILLISECONDS));
            };
        }

        private @Nullable String model(@Nullable String held, String value) {
            return switch (this) {
                case NOTHING -> null;
                case HELD -> held;
                case DONE, LATER -> value;
            };
        }
    }

    // a compute whose function answers one thing in its first run and another in every later one. The read-through of
    // 2026-12-25 found one that failed after its write, waiting for the future of a run that no longer counted: the
    // operations above answer the same in every run
    private static Operated computing(Answer first, Answer then) {
        return new Operated("async.map.compute(" + first + " then " + then + ")", false, c -> {
            AtomicInteger runs = new AtomicInteger();
            return valueOf(c.cache().asMap().compute(KEY, (k, held) -> {
                c.inside().run();
                return runs.getAndIncrement() == 0 ? first.of(held, c.value()) : then.of(held, c.value() + "2");
            }));
        }, (m, v) -> m.asMap().compute(KEY, (k, held) -> first.model(held, v)),
                (m, v) -> m.asMap().compute(KEY, (k, held) -> then.model(held, v + "2")));
    }

    private static Operated operated(String name, Function<Context, @Nullable Object> real,
                                     BiFunction<Cache<String, String>, String, @Nullable Object> model) {
        return new Operated(name, false, real, model);
    }

    // on both keys at once. Not atomic across them, in Caffeine neither, so each key is judged by itself, by the model of
    // the call for one key
    private static final List<Operated> OF_SEVERAL_KEYS = List.of(
            operated("getAllPresent(keys)", c -> c.sync().getAllPresent(KEYS), (m, v) -> m.getAllPresent(List.of(KEY))),
            operated("getAll(keys, loader)", c -> c.sync().getAll(KEYS, c::loadedFor),
                    (m, v) -> m.getAll(List.of(KEY), ks -> Map.of(KEY, v))),
            operated("async.getAll(keys, loader)", c -> c.cache().getAll(KEYS, c::loadedFor).join(),
                    (m, v) -> m.getAll(List.of(KEY), ks -> Map.of(KEY, v))),
            operated("putAll(keys)", c -> done(() -> c.sync().putAll(c.both())), (m, v) -> done(() -> m.put(KEY, v))),
            operated("invalidateAll(keys)", c -> done(() -> c.sync().invalidateAll(KEYS)),
                    (m, v) -> done(() -> m.invalidate(KEY))));

    // on every key there is, as the second key sees them: done to it as well, the answer being of both
    private static final Set<String> OF_EVERY_KEY = Set.of("invalidateAll", "values().removeIf(initial)");

    // what an operation on the first key does to the second
    private static final Operated IDLE = operated("-", c -> "-", (m, v) -> "-");

    private static final List<Operated> OPERATIONS = List.of(
            operated("refresh", c -> c.refresh(REFRESHED),
                    (m, v) -> ((LoadingCache<String, String>) m).refresh(KEY).join()),
            // finds nothing at the source, which removes the value
            operated("refresh to nothing", c -> c.refresh(null), (m, v) -> done(() -> m.invalidate(KEY))),
            operated("getIfPresent", c -> c.sync().getIfPresent(KEY), (m, v) -> m.getIfPresent(KEY)),
            operated("get(loader)", c -> c.sync().get(KEY, k -> c.through(c.value())), (m, v) -> m.get(KEY, k -> v)),
            operated("getAll(loader)", c -> c.sync().getAll(List.of(KEY), ks -> Map.of(KEY, c.through(c.value()))),
                    (m, v) -> m.getAll(List.of(KEY), ks -> Map.of(KEY, v))),
            operated("put", c -> done(() -> c.sync().put(KEY, c.value())), (m, v) -> done(() -> m.put(KEY, v))),
            operated("putAll", c -> done(() -> c.sync().putAll(Map.of(KEY, c.value()))),
                    (m, v) -> done(() -> m.put(KEY, v))),
            operated("invalidate", c -> done(() -> c.sync().invalidate(KEY)), (m, v) -> done(() -> m.invalidate(KEY))),
            operated("invalidateAll", c -> done(() -> c.sync().invalidateAll()),
                    (m, v) -> done(m::invalidateAll)),
            operated("map.put", c -> c.sync().asMap().put(KEY, c.value()), (m, v) -> m.asMap().put(KEY, v)),
            operated("map.putIfAbsent", c -> c.sync().asMap().putIfAbsent(KEY, c.value()),
                    (m, v) -> m.asMap().putIfAbsent(KEY, v)),
            operated("map.replace", c -> c.sync().asMap().replace(KEY, c.value()),
                    (m, v) -> m.asMap().replace(KEY, v)),
            operated("map.remove", c -> c.sync().asMap().remove(KEY), (m, v) -> m.asMap().remove(KEY)),
            operated("map.remove(initial)", c -> c.sync().asMap().remove(KEY, "i"),
                    (m, v) -> m.asMap().remove(KEY, "i")),
            operated("map.compute", c -> c.sync().asMap().compute(KEY, (k, old) -> c.through(old + c.value())),
                    (m, v) -> m.asMap().compute(KEY, (k, old) -> old + v)),
            operated("map.computeIfPresent",
                    c -> c.sync().asMap().computeIfPresent(KEY, (k, old) -> c.through(old + c.value())),
                    (m, v) -> m.asMap().computeIfPresent(KEY, (k, old) -> old + v)),
            operated("map.compute to null", c -> c.sync().asMap().compute(KEY, (k, old) -> {
                c.inside().run();
                return null;
            }), (m, v) -> m.asMap().compute(KEY, (k, old) -> null)),
            operated("map.merge", c -> c.sync().asMap().merge(KEY, c.value(), (old, v) -> c.through(old + v)),
                    (m, v) -> m.asMap().merge(KEY, v, String::concat)),
            operated("values().removeIf(initial)", c -> c.sync().asMap().values().removeIf("i"::equals),
                    (m, v) -> m.asMap().values().removeIf("i"::equals)),
            operated("async.get(loader)", c -> c.cache().get(KEY, k -> c.through(c.value())).join(),
                    (m, v) -> m.get(KEY, k -> v)),
            operated("async.put(completed)",
                    c -> done(() -> c.cache().put(KEY, CompletableFuture.completedFuture(c.value()))),
                    (m, v) -> done(() -> m.put(KEY, v))),
            operated("async.put(failed)",
                    c -> done(() -> c.cache().put(KEY, CompletableFuture.failedFuture(
                            new IllegalStateException(FAILED)))),
                    (m, v) -> done(() -> m.invalidate(KEY))),
            new Operated("async.put(pending)", true, c -> done(() -> c.cache().put(KEY, c.pending())),
                    (m, v) -> done(() -> m.put(KEY, v))),
            new Operated("async.map.putIfAbsent(pending)", true,
                    c -> valueOf(c.cache().asMap().putIfAbsent(KEY, c.pending())),
                    (m, v) -> m.asMap().putIfAbsent(KEY, v)),
            new Operated("async.map.replace(pending)", true,
                    c -> valueOf(c.cache().asMap().replace(KEY, c.pending())),
                    (m, v) -> m.asMap().replace(KEY, v)),
            new Operated("async.map.compute(pending)", true,
                    c -> valueOf(c.cache().asMap().compute(KEY, (k, old) -> c.pending())),
                    (m, v) -> m.asMap().compute(KEY, (k, old) -> v)),
            computing(Answer.LATER, Answer.NOTHING),
            computing(Answer.LATER, Answer.HELD),
            computing(Answer.LATER, Answer.DONE),
            computing(Answer.LATER, Answer.LATER),
            computing(Answer.NOTHING, Answer.LATER),
            computing(Answer.HELD, Answer.LATER));

    // not an operation, but as good as one while another is held: messages may have been lost, so that every copy is
    // checked. Nothing of what the caches answer may change by it
    private static final Operated GAP = operated("a gap", c -> done(c.database()::gap), (m, v) -> null);

    private static List<Operated> others(Where where) {
        return Stream.of(OPERATIONS, OF_SEVERAL_KEYS, where == Where.SAME_INSTANCE ? List.<Operated>of() : List.of(GAP))
                .flatMap(List::stream).toList();
    }

    private static @Nullable Object done(Runnable call) {
        call.run();
        return null;
    }

    private static @Nullable Object valueOf(@Nullable CompletableFuture<String> future) {
        return future == null ? null : future.join();
    }

    // the point an operation is held at: the count of points passed since it was armed
    private static final class Gate {

        private final AtomicInteger passed = new AtomicInteger();
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch open = new CountDownLatch(1);
        // -1: not armed
        private volatile int point = -1;
        // whether the store call held at the point fails once let go, and whether one did: told once it went on, which
        // the thread letting it go has to wait for
        private volatile boolean failing;
        // whether what is held at the point is a store call, not the user's function
        private volatile boolean atStore;
        // whether that is a call made while a message is applied, after the held operation itself
        private volatile boolean delivering;
        private final CompletableFuture<Boolean> failed = new CompletableFuture<>();

        // applied: whether the store call held had its effect already, so that its outcome is unknown to the caller
        void passStore(boolean applied) {
            if (held(true) && failing) {
                failed.complete(true);
                throw new StoreException(STORE_FAILED, applied);
            }
        }

        void pass() {
            if (held(false)) {
                failed.complete(false);
            }
        }

        @SuppressWarnings("ResultOfMethodCallIgnored") // opened or not in time, the operation goes on
        private boolean held(boolean store) {
            if (point >= 0 && passed.getAndIncrement() == point) {
                atStore = store;
                delivering = StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                        frame.getClassName().endsWith(".InternalDelivery")));
                reached.countDown();
                try {
                    open.await(HANGING_SECONDS * 2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return true;
            }
            return false;
        }
    }

    // reading: a read by the instance of the held operation, once the other one has ended
    // failing: the store call it is held at fails once let go
    private record Case(Operated held, int point, Operated other, boolean present, boolean reading, boolean failing) {

        // as the second key sees it
        private Case ofSecond() {
            return new Case(ofSecond(held), point, ofSecond(other), present, reading, failing);
        }

        private static Operated ofSecond(Operated operated) {
            return operated == GAP || OF_SEVERAL_KEYS.contains(operated) || OF_EVERY_KEY.contains(operated.name())
                    ? operated : IDLE;
        }

        // with several keys, what an operation on every key answers is not of one of them: whether removeIf removed
        // any. Left to the cases of one key
        private Case unanswered() {
            return new Case(unanswered(held), point, unanswered(other), present, reading, failing);
        }

        @SuppressWarnings("ReturnValueIgnored") // that is what it is about: called, not answered
        private static Operated unanswered(Operated operated) {
            return !OF_EVERY_KEY.contains(operated.name()) ? operated
                    : new Operated(operated.name(), operated.pending(), operated.real(), (m, v) -> {
                        operated.model().apply(m, v);
                        return "-";
                    });
        }

        @Override
        public String toString() {
            return held.name() + " held at " + point + ", " + other.name() + " meanwhile, "
                    + (present ? "present" : "absent") + (reading ? ", then a read" : "")
                    + (failing ? ", failing" : "");
        }
    }

    // more points than any operation passes: a case whose operation ends before its point tells nothing. None is held at
    // the last one, or there may be more
    private static final int POINTS = 14;
    private static final String ENDED_BEFORE = "ended before the point";
    // one setup alone, while working on this test
    private static final @Nullable String ONLY = System.getProperty("tests.overlap.setup");

    static Stream<Arguments> setups() {
        return Arrays.stream(Where.values()).flatMap(where -> Arrays.stream(Setup.values())
                .filter(setup -> setup.offered(where)).map(setup -> Arguments.of(where, setup)));
    }

    @ParameterizedTest
    @MethodSource("setups")
    @Covers(operations = {Operation.ASYNC, Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL})
    void two_overlapping_operations_answer_as_one_after_the_other(Where where, Setup setup) throws Exception {
        runAll(where, setup, false);
    }

    // the store call the held operation is held at fails, before it had its effect or after: the operation fails or
    // answers as it would, it took place or not, and the other one is as good as called alone or after it
    @ParameterizedTest
    @MethodSource("setups")
    @Covers(operations = {Operation.ASYNC, Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL}, seams = Seam.STORE_CALL,
            faults = {Fault.FAILS, Fault.OUTCOME_UNKNOWN})
    void an_operation_whose_store_call_fails_leaves_an_overlapping_one_alone(Where where, Setup setup) throws Exception {
        runAll(where, setup, true);
    }

    private static void runAll(Where where, Setup setup, boolean failing) throws Exception {
        // several per processor: a case mostly waits for what is held (62 s instead of 200, the same cases checked)
        ExecutorService runners = Executors.newFixedThreadPool(4 * Runtime.getRuntime().availableProcessors());
        List<Map.Entry<Case, Future<Ended>>> running = new ArrayList<>();
        // point by point: an operation that reached none of its cases' points passes no further one
        List<Operated> passing = new ArrayList<>(Stream.of(OPERATIONS, OF_SEVERAL_KEYS).flatMap(List::stream).toList());
        for (int point = 0; point < POINTS && !passing.isEmpty(); point++) {
            int before = running.size();
            for (Operated held : passing) {
                for (Operated other : others(where)) {
                    if (documented(new Case(held, point, other, true, true, failing), where)) {
                        continue;
                    }
                    for (boolean present : new boolean[]{true, false}) {
                        for (boolean reading : new boolean[]{false, true}) {
                            Case overlap = new Case(held, point, other, present, reading, failing);
                            if (readsOwnPut(overlap, where)) {
                                continue;
                            }
                            running.add(Map.entry(overlap, runners.submit(() -> run(overlap, where, setup))));
                        }
                    }
                }
            }
            Set<Operated> reached = new HashSet<>();
            running.subList(before, running.size()).forEach(one -> {
                if (!ENDED_BEFORE.equals(outcomeOf(one.getValue()).skipped())) {
                    reached.add(one.getKey().held());
                }
            });
            passing.retainAll(reached);
        }
        Map<String, List<String>> failures = new TreeMap<>();
        Map<String, Integer> skipped = new TreeMap<>();
        Map<String, Integer> checked = new TreeMap<>();
        Map<String, Integer> atStore = new TreeMap<>();
        for (Map.Entry<Case, Future<Ended>> one : running) {
            Case overlap = one.getKey();
            Ended ended = one.getValue().get();
            String pair = overlap.held().name() + " | " + overlap.other().name();
            skipped.merge(String.valueOf(ended.skipped()), 1, Integer::sum);
            checked.merge(pair, ended.skipped() == null ? 1 : 0, Integer::sum);
            atStore.merge(overlap.held().name(), ended.atStore() ? 1 : 0, Integer::sum);
            if (ended.failure() != null) {
                failures.computeIfAbsent(pair, ignored -> new ArrayList<>()).add(overlap + ": " + ended.failure());
            }
        }
        runners.shutdown();
        System.out.println("OVERLAP " + where + " " + setup + (failing ? ", failing: " : ": ") + skipped.remove("null") + " cases, "
                + failures.size() + " pairs failing; skipped: " + skipped);
        System.out.println("OVERLAP held at a store call: " + atStore);
        failures.forEach((pair, all) -> all.forEach(one -> System.out.println("OVERLAP   " + one)));
        assertThat(failures).isEmpty();
        assertThat(running).as("held at the last point, there may be more").noneMatch(one ->
                one.getKey().point() == POINTS - 1 && outcomeOf(one.getValue()).skipped() == null);
        // what was left out shows here, not in a total
        assertThat(atStore).as("cases held at a store call").allSatisfy((name, cases) ->
                assertThat(cases).as(name).isPositive());
        assertThat(checked).as("cases checked").allSatisfy((pair, cases) ->
                assertThat(cases).as(pair).isPositive());
    }

    // where the operations may differ from the orders, as documented
    private static boolean documented(Case overlap, Where where) {
        List<String> names = List.of(overlap.held().name(), overlap.other().name());
        // the views hold the copies of their instance alone, so a bulk removal through one leaves what only others hold
        return where == Where.OTHER_INSTANCE && (overlap.other().name().startsWith("values()")
                // an invalidateAll elsewhere racing a load or an atomic method: decided before it heard, its write
                // lands after (VISION.md, "invalidateAll by the store's time": the race accepted)
                || (names.contains("invalidateAll") && names.stream().anyMatch(name -> name.contains("loader)")
                || name.startsWith("refresh") || name.contains("map."))));
    }

    // a put of AsyncCache whose write has applied, its answer on the way, is read here as the put it is (its future's
    // value, or absent), as in Caffeine, also after a later write elsewhere: its version is not known here yet, so that
    // no message can tell the later one. For the length of one store answer. As well putIfAbsent and replace of a
    // future, while they write
    private static boolean readsOwnPut(Case overlap, Where where) {
        return where == Where.OTHER_INSTANCE && overlap.reading() && (overlap.held().name().startsWith("async.put(")
                || (overlap.point() > 0 && List.of("async.map.putIfAbsent(pending)", "async.map.replace(pending)")
                .contains(overlap.held().name())));
    }

    // what came of a case: checked, its failure if any, or skipped for a reason, none without one: a round once left
    // out every put of a future, thousands of other cases running, and was green (2026-12-25)
    private record Ended(@Nullable String failure, @Nullable String skipped, boolean atStore) {

        private static Ended skipped(String reason) {
            return new Ended(null, reason, false);
        }
    }

    private static Ended outcomeOf(Future<Ended> of) {
        try {
            return of.get();
        } catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Ended run(Case overlap, Where where, Setup setup) throws Exception {
        Gate gate = new Gate();
        String failure = run(overlap, where, setup, gate);
        return failure != null && failure.startsWith(SKIPPED) ? Ended.skipped(failure.substring(SKIPPED.length()))
                : new Ended(failure, null, gate.atStore);
    }

    // null: as one of the orders
    @SuppressWarnings("FutureReturnValueIgnored") // closed in the background
    private static @Nullable String run(Case overlap, Where where, Setup setup, Gate gate)
            throws Exception {
        ExecutorService threads = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "overlap");
            thread.setDaemon(true);
            return thread;
        });
        InMemoryDatabase database = new InMemoryDatabase();
        AtomicReference<Supplier<@Nullable String>> refreshing = new AtomicReference<>(() -> REFRESHED);
        AtomicReference<Supplier<@Nullable String>> refreshingElsewhere = where == Where.SAME_INSTANCE ? refreshing
                : new AtomicReference<>(refreshing.get());
        // the keys to judge: the second as well where an operation touches it
        List<String> judged = OF_SEVERAL_KEYS.contains(overlap.held()) || OF_SEVERAL_KEYS.contains(overlap.other())
                ? KEYS : List.of(KEY);
        DistributedAsyncCache<String, String> one = open(database, gate, setup, where, threads, refreshing);
        DistributedAsyncCache<String, String> two = where == Where.SAME_INSTANCE ? one
                : open(database, new Gate(), setup, where, threads, refreshingElsewhere);
        try {
            if (overlap.present()) {
                judged.forEach(key -> one.synchronous().put(key, "i"));
                atRest(one);
            }
            CompletableFuture<String> heldPending = new CompletableFuture<>();
            CompletableFuture<String> otherPending = new CompletableFuture<>();
            boolean pending = overlap.held().pending();
            // its future not completed at the first point, and at the later ones its store calls, as for the others
            boolean waiting = pending && overlap.point() == 0;
            if (waiting && overlap.failing()) {
                return SKIPPED + "held by its future, no store call to fail";
            }
            gate.failing = overlap.failing();
            gate.point = waiting ? -1 : overlap.point() - (pending ? 1 : 0);
            Future<@Nullable Object> held = threads.submit(() ->
                    overlap.held().real().apply(new Context(one, "a", gate::pass, heldPending, database,
                            refreshing)));
            // decided and returned, its future pending; not where it is held in a store call it decides by
            boolean returned = pending && ended(held);
            if (!waiting) {
                heldPending.complete("a");
                if (!reached(gate, held, one)) {
                    return SKIPPED + ENDED_BEFORE;
                }
            }
            Future<@Nullable Object> other = threads.submit(() ->
                    overlap.other().real().apply(new Context(two, "b", () -> {
                    }, otherPending, database, refreshingElsewhere)));
            boolean read = false;
            Map<String, String> readValues = Map.of();
            boolean otherEnded = ended(other);
            if (overlap.reading()) {
                if (!otherEnded || overlap.other().pending() || overlap.other().name().startsWith("async.put")) {
                    return SKIPPED + "the other operation still running, nothing to read after";
                }
                if (gate.delivering) {
                    // a copy is as old as the message not applied yet, for as long as the store takes to answer; what
                    // is left in the end is checked without the read
                    return SKIPPED + "held while a message is applied, the read before it";
                }
                if (where == Where.OTHER_INSTANCE) {
                    delivered(database, one);
                }
                Future<Map<String, String>> reader = threads.submit(() -> {
                    Map<String, String> values = new HashMap<>();
                    judged.forEach(key -> values.put(key, one.synchronous().getIfPresent(key)));
                    return values;
                });
                read = ended(reader);
                readValues = read ? reader.get() : Map.of();
            }
            gate.open.countDown();
            heldPending.complete("a");
            Object heldAnswer;
            Object otherAnswer;
            try {
                ended(held);
                if (overlap.failing() && !gate.failed.get(HANGING_SECONDS, TimeUnit.SECONDS)) {
                    return SKIPPED + "held in the user's function, no store call to fail";
                }
                // An operation called before the put ends while the put waits for its value: the put came later, so its
                // future stays what the cache holds, for every reader to join. What is left in the end shows nothing
                // of it, the put writing its value all the same (the blind-spot measurement, 2026-12-26: two fixes of
                // it taken out were noticed by no test). Not so an invalidateAll, which clears what is in flight
                String hidden = where == Where.SAME_INSTANCE && !overlap.failing() && held.isDone() && otherEnded
                        && !overlap.reading() && overlap.other().name().equals("async.put(pending)")
                        && !overlap.held().name().equals("invalidateAll") && !stands(one) ? "a put waiting for its value is not what the cache holds" : null;
                otherPending.complete("b");
                if (hidden != null) {
                    return hidden;
                }
                heldAnswer = overlap.failing() ? answerOrFailure(held) : held.get(HANGING_SECONDS, TimeUnit.SECONDS);
                otherAnswer = other.get(HANGING_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                return (held.isDone() ? "the other" : "the held") + " operation hangs";
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() instanceof CompletionException joined ? joined.getCause() : e.getCause();
                if (FAILED.equals(cause.getMessage()) && (overlap.held().name().equals("async.put(failed)")
                        || (overlap.other().name().equals("async.put(failed)") && overlap.held().pending()))) {
                    // a load joining the future put, or who is handed it, fails as that does, in Caffeine too
                    return null;
                }
                return (held.isDone() ? "an" : "the other") + " operation throws " + e.getCause();
            }
            for (String key : judged) {
                Case of = key.equals(KEY) ? overlap : overlap.ofSecond();
                of = judged.size() > 1 ? of.unanswered() : of;
                boolean several = judged.size() > 1;
                String failure = judge(key, of, where, returned, read, new ArrayList<>(Arrays.asList(
                        of(key, of.held(), several, heldAnswer), of(key, of.other(), several, otherAnswer), read ? readValues.get(key) : "-")), one, two);
                if (failure != null) {
                    return (judged.size() > 1 ? "key " + key + ": " : "") + failure;
                }
            }
            return null;
        } finally {
            gate.open.countDown();
            CompletableFuture.runAsync(() -> {
                one.close();
                two.close();
                threads.shutdownNow();
            }, threads);
        }
    }

    // the future of a put, not completed, is held
    private static boolean stands(DistributedAsyncCache<String, String> cache) {
        CompletableFuture<String> held = cache.asMap().get(KEY);
        return held != null && !held.isDone();
    }

    // an operation's answer for one key, as the model of the call for one key gives it
    private static @Nullable Object of(String key, Operated operated, boolean several, @Nullable Object answer) {
        if (operated == IDLE || (several && OF_EVERY_KEY.contains(operated.name()) && answer != STORE_FAILED)) {
            return "-";
        }
        return OF_SEVERAL_KEYS.contains(operated) && answer instanceof Map<?, ?> values
                ? values.containsKey(key) ? Map.of(KEY, values.get(key)) : Map.of() : answer;
    }

    // null: what the two answered for the key, and what is left of it, is as in one of the orders
    private static @Nullable String judge(String key, Case overlap, Where where, boolean returned, boolean read,
                                          List<@Nullable Object> answers,
                                          DistributedAsyncCache<String, String> one,
                                          DistributedAsyncCache<String, String> two) throws Exception {
        Set<List<@Nullable Object>> allowed = allowed(overlap, read);
        givingWay(overlap, allowed);
        if (returned) {
            returnedBefore(overlap, where, allowed);
        }
        missedByAGap(overlap, allowed);
        handedALoad(overlap, allowed);
        refreshGivingWay(overlap, allowed);
        foundNothing(overlap, allowed);
        if (overlap.failing()) {
            failing(overlap, read, allowed);
        }
        if (overlap.held().pending()) {
            // the synchronous view answers a future not completed as absent, in Caffeine too
            boolean several = overlap.other().name().equals("getAllPresent(keys)");
            for (int reader : several || overlap.other().name().equals("getIfPresent") ? new int[]{1, 2}
                    : new int[]{2}) {
                Object nothing = several && reader == 1 ? Map.of() : null;
                if (Objects.equals(answers.get(reader), nothing)) {
                    for (List<@Nullable Object> outcome : List.copyOf(allowed)) {
                        List<@Nullable Object> absent = new ArrayList<>(outcome);
                        absent.set(reader, nothing);
                        allowed.add(absent);
                    }
                }
            }
        }
        // at rest: once a put of a future has written, and with distribution the messages arrived
        List<@Nullable Object> outcome = List.of();
        for (int attempt = 0; attempt < 100; attempt++) {
            atRest(one);
            atRest(two);
            StoredValue<String> stored = one.distributedPolicy().store().get(key);
            String left = stored == null ? null : stored.value();
            String here = one.synchronous().getIfPresent(key);
            String there = two.synchronous().getIfPresent(key);
            outcome = new ArrayList<>(answers);
            outcome.add(Objects.equals(left, here) && Objects.equals(left, there) ? left
                    : "store " + left + ", here " + here + ", there " + there);
            if (allowed.contains(outcome)) {
                return null;
            }
            pause(5);
        }
        return "[held, other, read, left] = " + outcome + ", allowed " + allowed;
    }

    // replace of the asynchronous map onto a load running answers that load's future. Its own value, where it reached
    // the store first, is what the load finds there and answers, as any load gives way to a value written meanwhile, so
    // that replace is handed its own; Caffeine's load answers what it loaded. Seen in one run of several under load
    private static void handedALoad(Case overlap, Set<List<@Nullable Object>> allowed) {
        if (!overlap.present() && (overlap.held().name().endsWith("loader)") || overlap.held().name().startsWith("refresh"))
                && overlap.other().name().equals("async.map.replace(pending)")) {
            Object loaded = overlap.held().name().contains("getAll(") ? Map.of(KEY, "b") : "b";
            allowed.add(new ArrayList<>(Arrays.asList(loaded, "b", "-", "b")));
        }
    }

    // a refresh whose key is written or removed meanwhile answers what is left of that, its own value dropped (Javadoc of
    // DistributedLoadingCache#refresh; Caffeine's answers the value it dropped); one that finds a load or the future of
    // a put running answers what that ends with, as Caffeine's does. Both: as if the refresh had not been
    private static void refreshGivingWay(Case overlap, Set<List<@Nullable Object>> allowed) {
        List<Operated> operations = List.of(overlap.held(), overlap.other());
        for (int refreshing = 0; refreshing < 2; refreshing++) {
            Operated apart = operations.get(1 - refreshing);
            if (!operations.get(refreshing).name().startsWith("refresh")) {
                continue;
            }
            for (Operated writing : answering(apart)) {
                Cache<String, String> model = model(overlap.present());
                @Nullable Object[] answers = {null, null, "-", null};
                answers[1 - refreshing] = writing.model().apply(model, refreshing == 0 ? "b" : "a");
                String left = model.getIfPresent(KEY);
                boolean both = apart.name().startsWith("refresh"); // one future, loaded by either's loader
                if (Objects.equals(left, overlap.present() ? "i" : null) && !apart.name().startsWith("async.")
                        && !both) {
                    continue; // nothing written, so nothing to give way to
                }
                answers[refreshing] = left;
                answers[3] = left;
                allowed.add(new ArrayList<>(Arrays.asList(answers)));
                if (overlap.reading()) {
                    answers[2] = left;
                    allowed.add(new ArrayList<>(Arrays.asList(answers)));
                }
            }
        }
    }

    // a refresh that finds nothing at the source answers that, also where the value written meanwhile stays; who joins
    // its load, the key not held, is answered nothing with it, and replace onto it is handed that. As in Caffeine
    private static void foundNothing(Case overlap, Set<List<@Nullable Object>> allowed) {
        List<Operated> operations = List.of(overlap.held(), overlap.other());
        for (int refreshing = 0; refreshing < 2; refreshing++) {
            if (operations.get(refreshing).name().equals("refresh to nothing")) {
                for (List<@Nullable Object> outcome : List.copyOf(allowed)) {
                    List<@Nullable Object> nothing = new ArrayList<>(outcome);
                    nothing.set(refreshing, null);
                    allowed.add(nothing);
                }
            }
        }
        if (overlap.other().name().startsWith("refresh") && overlap.reading() && overlap.present()) {
            // Caffeine completes the refresh's future before it replaces the value, so that a read right after may still
            // see the one before
            for (List<@Nullable Object> outcome : List.copyOf(allowed)) {
                List<@Nullable Object> early = new ArrayList<>(outcome);
                early.set(2, "i");
                allowed.add(early);
            }
        }
        if (!overlap.held().name().equals("refresh to nothing")) {
            return;
        }
        String name = overlap.other().name();
        if (!overlap.present() && name.endsWith("loader)")) {
            Object joined = name.contains("getAll(") ? Map.of() : null;
            allowed.add(new ArrayList<>(Arrays.asList(null, joined, overlap.reading() ? null : "-", null)));
        }
        if (!overlap.present() && name.equals("async.map.replace(pending)")) {
            allowed.add(new ArrayList<>(Arrays.asList(null, null, "-", "b")));
        }
    }

    // the answer, or that the store call failed
    private static @Nullable Object answerOrFailure(Future<@Nullable Object> held) throws Exception {
        try {
            return held.get(HANGING_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                if (STORE_FAILED.equals(cause.getMessage())) {
                    return STORE_FAILED;
                }
            }
            throw e;
        }
    }

    // besides what the orders give: the held operation took place or not, whichever it answers
    private static void failing(Case overlap, boolean read, Set<List<@Nullable Object>> allowed) {
        Set<@Nullable Object> heldAnswers = new LinkedHashSet<>();
        heldAnswers.add(STORE_FAILED);
        allowed.forEach(outcome -> heldAnswers.add(outcome.get(0)));
        Set<List<@Nullable Object>> others = new LinkedHashSet<>(allowed);
        String name = overlap.held().name();
        boolean put = name.equals("async.put(completed)") || overlap.held().pending();
        boolean seenInFlight = put || name.endsWith("loader)") || name.startsWith("refresh");
        String inFlight = name.equals("refresh") ? REFRESHED : "a";
        // a future that failed takes the value before out of sight at once; where the removal it stands for could not
        // be written, that value is back with the next read of the store. Only for what changes nothing itself
        boolean backAgain = name.equals("async.put(failed)") && overlap.present()
                && List.of("getIfPresent", "getAllPresent(keys)", "values().removeIf(initial)")
                .contains(overlap.other().name());
        boolean otherRefreshes = overlap.other().name().startsWith("refresh");
        if (name.equals("refresh to nothing") && overlap.present() && otherRefreshes) {
            // joined, answered nothing, and the removal not written: the value stays
            allowed.add(new ArrayList<>(Arrays.asList(null, null, "-", "i")));
        }
        for (Operated other : answering(overlap.other())) {
            Cache<String, String> model = model(overlap.present());
            List<@Nullable Object> alone = new ArrayList<>();
            alone.add(null);
            alone.add(other.model().apply(model, "b"));
            alone.add(read ? model.getIfPresent(KEY) : "-");
            alone.add(model.getIfPresent(KEY));
            others.add(alone);
        }
        for (List<@Nullable Object> outcome : others) {
            for (Object heldAnswer : heldAnswers) {
                List<@Nullable Object> answered = new ArrayList<>(outcome);
                answered.set(0, heldAnswer);
                allowed.add(answered);
                if (seenInFlight) {
                    // a value loaded or put as a future is answered before it is written, also to those who joined,
                    // and is gone again where it could not be written (README, "Failures"); the future put, handed out
                    // by the asynchronous map or a refresh, ends with nothing then
                    boolean handedOut = put && "a".equals(outcome.get(1))
                            && ((overlap.other().name().startsWith("async.map.") && overlap.other().pending())
                            || otherRefreshes);
                    List<@Nullable Object> gone = new ArrayList<>(answered);
                    gone.set(1, handedOut ? null : outcome.get(1));
                    allowed.add(new ArrayList<>(gone));
                    if (inFlight.equals(outcome.get(3))) {
                        gone.set(3, overlap.present() ? "i" : null);
                        allowed.add(gone);
                    }
                }
                if (backAgain && outcome.get(3) == null && !Boolean.TRUE.equals(outcome.get(1))) {
                    List<@Nullable Object> back = new ArrayList<>(answered);
                    back.set(3, "i");
                    allowed.add(back);
                }
            }
        }
    }

    // putIfAbsent and replace of a future not completed answer at once, as Caffeine's, and write once the future
    // completed, where what they decided on still stands (InternalCore#putIfAbsentAsync): one that decided first may
    // give way to the other operation, which then leaves what it leaves alone
    private static void givingWay(Case overlap, Set<List<@Nullable Object>> allowed) {
        List<Operated> operations = List.of(overlap.held(), overlap.other());
        for (int deciding = 0; deciding < 2; deciding++) {
            String name = operations.get(deciding).name();
            if (name.equals(overlap.present() ? "async.map.replace(pending)" : "async.map.putIfAbsent(pending)")) {
                Cache<String, String> model = model(overlap.present());
                @Nullable Object[] answers = {null, null, "-", null};
                answers[deciding] = model.getIfPresent(KEY);
                answers[1 - deciding] = operations.get(1 - deciding).model().apply(model, deciding == 0 ? "b" : "a");
                answers[3] = model.getIfPresent(KEY);
                if (Objects.equals(answers[3], overlap.present() ? "i" : null)
                        && !REMOVALS.contains(operations.get(1 - deciding).name())) {
                    continue; // nothing written or removed, so nothing to give way to: the value was lost
                }
                allowed.add(new ArrayList<>(Arrays.asList(answers)));
                if (overlap.reading()) {
                    // the read follows the other operation
                    answers[2] = answers[3];
                    allowed.add(new ArrayList<>(Arrays.asList(answers)));
                }
            }
        }
    }

    // an operation given a future not completed that has returned before the other one began: the other is the later
    // one in any order, and what it left does not go back to the first one's value. Both orders allowed, this test ran
    // the case of putIfAbsent and a removal elsewhere, and accepted the value coming back (the review, 2026-12-30). A
    // put writes once its future completed, in the store's order across instances; here it is superseded, as in
    // Caffeine
    private static void returnedBefore(Case overlap, Where where, Set<List<@Nullable Object>> allowed) {
        String held = overlap.held().name();
        String other = overlap.other().name();
        boolean later = (held.equals("async.map.putIfAbsent(pending)") && !overlap.present()
                && REMOVALS.contains(other))
                || (where == Where.SAME_INSTANCE && (REMOVALS.contains(other) || PUTS.contains(other))
                && RETURNING.contains(held));
        if (later) {
            allowed.removeIf(outcome -> "a".equals(outcome.get(3)));
        }
    }

    private static final Set<String> RETURNING = Set.of("async.put(pending)", "async.map.putIfAbsent(pending)",
            "async.map.replace(pending)");
    // those that write whatever is there, a removal a tombstone also where there was nothing
    private static final Set<String> PUTS = Set.of("put", "putAll", "putAll(keys)", "map.put", "async.put(completed)",
            "async.put(pending)");
    private static final Set<String> REMOVALS = Set.of("invalidate", "invalidateAll", "invalidateAll(keys)",
            "map.remove", "async.put(failed)");

    // a gap may have missed an invalidateAll: what a bulk load loaded meanwhile is answered and not kept, as it would
    // be loaded key by key again otherwise (InternalCore#writeAll), and a refresh of a key held keeps the value held,
    // which the store still has
    private static void missedByAGap(Case overlap, Set<List<@Nullable Object>> allowed) {
        if (overlap.other() != GAP) {
            return;
        }
        boolean bulk = overlap.held().name().contains("getAll(");
        if (bulk && !overlap.present()) {
            allowed.add(new ArrayList<>(Arrays.asList(Map.of(KEY, "a"), null, overlap.reading() ? null : "-", null)));
        } else if (overlap.held().name().equals("refresh") && overlap.present()) {
            allowed.add(new ArrayList<>(Arrays.asList("i", null, overlap.reading() ? "i" : "-", "i")));
        }
    }

    private static DistributedAsyncCache<String, String> open(InMemoryDatabase database, Gate gate,
                                                              Setup setup, Where where, ExecutorService threads,
                                                              AtomicReference<Supplier<@Nullable String>> refreshing) {
        Adapter<String, String> adapter = settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                return held(gate, () -> super.read(hashes, maxAge));
            }

            @Override
            public WriteResult write(Collection<Write> writes) {
                return held(gate, () -> super.write(writes));
            }

            @Override
            public WriteResult writeControl(Write control, Instant before) {
                return held(gate, () -> super.writeControl(control, before));
            }
        };
        return setup.applied(DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter)))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)).withExecutor(threads))
                .withDistributionMode(setup.mode(where))
                .buildAsync(key -> refreshing.get().get());
    }

    private static <T> T held(Gate gate, Supplier<T> call) {
        gate.passStore(false);
        T result = call.get();
        gate.passStore(true);
        return result;
    }

    // whether the operation, or the store work it left, is held at the point
    private static boolean reached(Gate gate, Future<?> held, DistributedAsyncCache<String, String> cache)
            throws Exception {
        for (long waited = 0; waited < HANGING_SECONDS * 1_000; waited++) {
            if (gate.reached.await(1, TimeUnit.MILLISECONDS)) {
                return true;
            }
            if (held.isDone() && InternalAsyncTest.core(cache).reservedKeys() == 0 && waited > 20) {
                return gate.reached.getCount() == 0;
            }
        }
        return false;
    }

    private static boolean ended(Future<?> operation) throws Exception {
        try {
            operation.get(BLOCKED_MILLIS, TimeUnit.MILLISECONDS);
            return true;
        } catch (ExecutionException e) {
            return true; // told where its answer is taken
        } catch (TimeoutException e) {
            return false;
        }
    }

    // what was written so far heard of by the cache: not after a fixed time, which a busy machine takes longer than (80
    // ms fell short in the continuous integration, 2026-12-25). Bounded, as what is held may keep a message waiting
    private static void delivered(InMemoryDatabase database, DistributedAsyncCache<String, String> cache) {
        InternalCore<String, String> core = InternalAsyncTest.core(cache);
        for (int attempt = 0; attempt < 1_000 && !(database.isIdle() && core.isDelivered()); attempt++) {
            pause(1);
        }
    }

    private static void atRest(DistributedAsyncCache<String, String> cache) {
        InternalCore<String, String> core = InternalAsyncTest.core(cache);
        for (int attempt = 0; attempt < 2_000 && core.reservedKeys() > 0; attempt++) {
            pause(1);
        }
    }

    // the outcomes of the orders: the held operation overlaps all, the read follows the other one
    private static Set<List<@Nullable Object>> allowed(Case overlap, boolean read) throws Exception {
        Set<List<@Nullable Object>> allowed = new LinkedHashSet<>();
        for (Operated held : answering(overlap.held())) {
            for (Operated other : answering(overlap.other())) {
                allowed(held, other, overlap.present(), read, allowed);
            }
        }
        return allowed;
    }

    // as called, and as it answers when its function runs again
    private static List<Operated> answering(Operated operated) {
        return operated.again() == null ? List.of(operated) : List.of(operated, operated.ranAgain());
    }

    private static Cache<String, String> model(boolean present) {
        Cache<String, String> model = Caffeine.newBuilder().executor(Runnable::run).build(key -> REFRESHED);
        if (present) {
            model.put(KEY, "i");
        }
        return model;
    }

    private static void allowed(Operated held, Operated other, boolean present, boolean read,
                                Set<List<@Nullable Object>> allowed) throws Exception {
        for (int position = 0; position <= (read ? 2 : 1); position++) {
            Cache<String, String> model = model(present);
            Object[] answers = {null, null, "-"};
            List<Callable<Object>> steps = new ArrayList<>();
            steps.add(() -> answers[1] = other.model().apply(model, "b"));
            if (read) {
                steps.add(() -> answers[2] = model.getIfPresent(KEY));
            }
            steps.add(position, () -> answers[0] = held.model().apply(model, "a"));
            for (Callable<Object> step : steps) {
                step.call();
            }
            List<@Nullable Object> outcome = new ArrayList<>(Arrays.asList(answers));
            outcome.add(model.getIfPresent(KEY));
            allowed.add(outcome);
        }
    }
}
