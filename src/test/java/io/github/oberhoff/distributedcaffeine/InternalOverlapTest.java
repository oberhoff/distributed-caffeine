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
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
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
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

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
@Timeout(900)
@SuppressWarnings({"resource", // the views of a case's cache, closed with the case
        "SameReturnValue", // done(): no answer, as an operation of its own kind
        "JavaPrintToLogpoint"}) // what was left out is part of the result
class InternalOverlapTest {

    private static final String KEY = "k";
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

    // what an operation runs with: the value it writes and the hook its user function passes
    private record Context(DistributedAsyncCache<String, String> cache, String value, Runnable inside,
                           CompletableFuture<String> pending) {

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

    private static final List<Operated> OPERATIONS = List.of(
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

        @Override
        public String toString() {
            return held.name() + " held at " + point + ", " + other.name() + " meanwhile, "
                    + (present ? "present" : "absent") + (reading ? ", then a read" : "")
                    + (failing ? ", failing" : "");
        }
    }

    // more points than any operation passes: a case whose operation ends before its point tells nothing
    private static final int POINTS = 7;

    @ParameterizedTest
    @EnumSource(Where.class)
    @Covers(operations = {Operation.ASYNC, Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL})
    void two_overlapping_operations_answer_as_one_after_the_other(Where where) throws Exception {
        runAll(where, false);
    }

    // the store call the held operation is held at fails, before it had its effect or after: the operation fails or
    // answers as it would, it took place or not, and the other one is as good as called alone or after it
    @ParameterizedTest
    @EnumSource(Where.class)
    @Covers(operations = {Operation.ASYNC, Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL}, seams = Seam.STORE_CALL,
            faults = {Fault.FAILS, Fault.OUTCOME_UNKNOWN})
    void an_operation_whose_store_call_fails_leaves_an_overlapping_one_alone(Where where) throws Exception {
        runAll(where, true);
    }

    private static void runAll(Where where, boolean failing) throws Exception {
        // several per processor: a case mostly waits for what is held (62 s instead of 200, the same cases checked)
        ExecutorService runners = Executors.newFixedThreadPool(4 * Runtime.getRuntime().availableProcessors());
        List<Map.Entry<Case, Future<Ended>>> running = new ArrayList<>();
        for (Operated held : OPERATIONS) {
            for (int point = 0; point < POINTS; point++) {
                for (Operated other : OPERATIONS) {
                    if (documented(new Case(held, point, other, true, true, failing), where)) {
                        continue;
                    }
                    for (boolean present : new boolean[]{true, false}) {
                        for (boolean reading : new boolean[]{false, true}) {
                            Case overlap = new Case(held, point, other, present, reading, failing);
                            if (readsOwnPut(overlap, where)) {
                                continue;
                            }
                            running.add(Map.entry(overlap, runners.submit(() -> run(overlap, where))));
                        }
                    }
                }
            }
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
        System.out.println("OVERLAP " + where + (failing ? ", failing: " : ": ") + skipped.remove("null") + " cases, "
                + failures.size() + " pairs failing; skipped: " + skipped);
        System.out.println("OVERLAP held at a store call: " + atStore);
        failures.forEach((pair, all) -> all.forEach(one -> System.out.println("OVERLAP   " + one)));
        assertThat(failures).isEmpty();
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
                || names.contains("invalidateAll"));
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

    private static Ended run(Case overlap, Where where) throws Exception {
        Gate gate = new Gate();
        String failure = run(overlap, where, gate);
        return failure != null && failure.startsWith(SKIPPED) ? Ended.skipped(failure.substring(SKIPPED.length()))
                : new Ended(failure, null, gate.atStore);
    }

    // null: as one of the orders
    @SuppressWarnings("FutureReturnValueIgnored") // closed in the background
    private static @Nullable String run(Case overlap, Where where, Gate gate) throws Exception {
        ExecutorService threads = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "overlap");
            thread.setDaemon(true);
            return thread;
        });
        InMemoryDatabase database = new InMemoryDatabase();
        DistributionMode mode = where == Where.SAME_INSTANCE ? DistributionMode.NONE : DistributionMode.INVALIDATE;
        DistributedAsyncCache<String, String> one = open(database, gate, mode, threads);
        DistributedAsyncCache<String, String> two = where == Where.SAME_INSTANCE ? one
                : open(database, new Gate(), mode, threads);
        try {
            if (overlap.present()) {
                one.synchronous().put(KEY, "i");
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
                    overlap.held().real().apply(new Context(one, "a", gate::pass, heldPending)));
            if (pending) {
                ended(held);
            }
            if (!waiting) {
                heldPending.complete("a");
                if (!reached(gate, held, one)) {
                    return SKIPPED + "ended before the point";
                }
            }
            Future<@Nullable Object> other = threads.submit(() ->
                    overlap.other().real().apply(new Context(two, "b", () -> {
                    }, otherPending)));
            boolean read = false;
            Object readValue = null;
            boolean otherEnded = ended(other);
            if (overlap.reading()) {
                if (!otherEnded || overlap.other().pending() || overlap.other().name().startsWith("async.put")) {
                    return SKIPPED + "the other operation still running, nothing to read after";
                }
                if (where == Where.OTHER_INSTANCE) {
                    pause(80); // its message delivered
                }
                Future<@Nullable Object> reader = threads.submit(() -> one.synchronous().getIfPresent(KEY));
                read = ended(reader);
                readValue = read ? reader.get() : null;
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
                otherPending.complete("b");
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
            List<@Nullable Object> answers = new ArrayList<>();
            answers.add(heldAnswer);
            answers.add(otherAnswer);
            answers.add(read ? readValue : "-");
            Set<List<@Nullable Object>> allowed = allowed(overlap, read);
            givingWay(overlap, allowed);
            handedALoad(overlap, allowed);
            if (overlap.failing()) {
                failing(overlap, read, allowed);
            }
            if (pending) {
                // the synchronous view answers a future not completed as absent, in Caffeine too
                for (int reader : overlap.other().name().equals("getIfPresent") ? new int[]{1, 2} : new int[]{2}) {
                    if (answers.get(reader) == null) {
                        for (List<@Nullable Object> outcome : List.copyOf(allowed)) {
                            List<@Nullable Object> absent = new ArrayList<>(outcome);
                            absent.set(reader, null);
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
                StoredValue<String> stored = one.distributedPolicy().store().get(KEY);
                String left = stored == null ? null : stored.value();
                String here = one.synchronous().getIfPresent(KEY);
                String there = two.synchronous().getIfPresent(KEY);
                outcome = new ArrayList<>(answers);
                outcome.add(Objects.equals(left, here) && Objects.equals(left, there) ? left
                        : "store " + left + ", here " + here + ", there " + there);
                if (allowed.contains(outcome)) {
                    return null;
                }
                pause(5);
            }
            return "[held, other, read, left] = " + outcome + ", allowed " + allowed;
        } finally {
            gate.open.countDown();
            CompletableFuture.runAsync(() -> {
                one.close();
                two.close();
                threads.shutdownNow();
            }, threads);
        }
    }

    // replace of the asynchronous map onto a load running answers that load's future. Its own value, where it reached
    // the store first, is what the load finds there and answers, as any load gives way to a value written meanwhile, so
    // that replace is handed its own; Caffeine's load answers what it loaded. Seen in one run of several under load
    private static void handedALoad(Case overlap, Set<List<@Nullable Object>> allowed) {
        if (!overlap.present() && overlap.held().name().endsWith("(loader)")
                && overlap.other().name().equals("async.map.replace(pending)")) {
            Object loaded = overlap.held().name().startsWith("getAll") ? Map.of(KEY, "b") : "b";
            allowed.add(new ArrayList<>(Arrays.asList(loaded, "b", "-", "b")));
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
        boolean seenInFlight = put || name.endsWith("(loader)");
        // a future that failed takes the value before out of sight at once; where the removal it stands for could not
        // be written, that value is back with the next read of the store. Only for what changes nothing itself
        boolean backAgain = name.equals("async.put(failed)") && overlap.present()
                && List.of("getIfPresent", "values().removeIf(initial)").contains(overlap.other().name());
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
                    // by the asynchronous map, ends with nothing then
                    boolean handedOut = put && overlap.other().name().startsWith("async.map.")
                            && overlap.other().pending() && "a".equals(outcome.get(1));
                    List<@Nullable Object> gone = new ArrayList<>(answered);
                    gone.set(1, handedOut ? null : outcome.get(1));
                    allowed.add(new ArrayList<>(gone));
                    if ("a".equals(outcome.get(3))) {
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
                allowed.add(new ArrayList<>(Arrays.asList(answers)));
                if (overlap.reading()) {
                    // the read follows the other operation
                    answers[2] = answers[3];
                    allowed.add(new ArrayList<>(Arrays.asList(answers)));
                }
            }
        }
    }

    private static DistributedAsyncCache<String, String> open(InMemoryDatabase database, Gate gate,
                                                              DistributionMode mode, ExecutorService threads) {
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
        return DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)).withExecutor(threads))
                .withDistributionMode(mode)
                .buildAsync();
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
        Cache<String, String> model = Caffeine.newBuilder().executor(Runnable::run).build();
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
