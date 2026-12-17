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
import io.github.oberhoff.distributedcaffeine.spec.AtRest;
import io.github.oberhoff.distributedcaffeine.spec.Parity;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spec.InstanceHistory;
import io.github.oberhoff.distributedcaffeine.spec.Truth;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The explorer (VISION.md, step 9c, phase 3): small scenarios of two instances run in every order of their operations,
 * their hops to the store executor and their deliveries, each order once ({@link ExhaustiveChoices} over
 * {@link SimulatedEnvironment#exploring(Choices)}). Checked by the specification (package {@code spec}): every answer
 * against the store's commits in order ({@link Truth}) and the instance's history ({@link InstanceHistory}: read your
 * writes, monotonic reads), an absence right after the instance's own removal, and at rest no key left reserved and
 * every instance answering what a new instance reads from the store ({@link AtRest}). A violation names its sequence
 * of choices, which replays it.
 *
 * @author Andreas Oberhoff
 */
@Covers(operations = {Operation.READ, Operation.WRITE, Operation.INVALIDATE, Operation.INVALIDATE_ALL,
        Operation.APPLY_MESSAGE})
class InternalExplorationTest {

    // more runs than a scenario of this size should need: reached, the scenario is not explored to its end (the
    // largest so far, an invalidateAll and a write elsewhere: 8,377,462 runs, 26 choices deep, two minutes)
    private static final long MOST_RUNS = 10_000_000;
    private static final String KEY = "k";
    // the most tasks one source may hand over in the rest (three seconds): one per 30 ms on average. Measured
    // 2026-12-16 at most 6 (a resume after an interruption or an outage); a loop with a short pause makes thousands
    private static final long MOST_TASKS_PER_SOURCE_AT_REST = 100;

    private static final String TABLE = "cache";

    // the faults a run may meet, one at most, at any point the choices take it: each with its injection and its end
    // before the checks at rest (VISION.md, "Fault catalog")
    enum Injected {
        WRITE_FAILS, WRITE_OF_UNKNOWN_OUTCOME, READ_FAILS, GAP, INTERRUPTION, STORE_DOWN,
        // an Error (the heap full for a moment) in a call of the store, by either instance, in the foreground or the
        // background: before the call reaches the store, or after it returned (a write applied). Not injected at a
        // point between steps but chosen at every call of the store (StoreErrors), as one operation may call it twice
        ERROR_BEFORE_STORE_CALL, ERROR_AFTER_STORE_CALL;

        boolean atStoreCall() {
            return this == ERROR_BEFORE_STORE_CALL || this == ERROR_AFTER_STORE_CALL;
        }

        void inject(InMemoryDatabase database) {
            switch (this) {
                case WRITE_FAILS -> database.failNextWrites(1, false);
                case WRITE_OF_UNKNOWN_OUTCOME -> database.failNextWrites(1, true);
                case READ_FAILS -> database.failNextReads(1);
                case GAP -> database.gap();
                case INTERRUPTION -> database.interruptSubscriptions();
                case STORE_DOWN -> database.setDown(true);
                case ERROR_BEFORE_STORE_CALL, ERROR_AFTER_STORE_CALL -> {
                    // chosen at the store's calls
                }
            }
        }

        void end(InMemoryDatabase database) {
            switch (this) {
                case WRITE_FAILS, WRITE_OF_UNKNOWN_OUTCOME -> database.failNextWrites(0, false);
                case READ_FAILS -> database.failNextReads(0);
                case GAP -> {
                    // a gap is over once told
                }
                case INTERRUPTION -> database.resumeSubscriptions(false);
                case STORE_DOWN -> database.setDown(false);
                case ERROR_BEFORE_STORE_CALL, ERROR_AFTER_STORE_CALL -> {
                    // disarmed with the operations' end (StoreErrors)
                }
            }
        }
    }

    // an Error in one call of the store: while armed, every call of either instance's store (the feed's subscription
    // and the store's closing excepted) is a choice, failing or not, until one fails; before it reaches the store or
    // after it returned
    static final class StoreErrors {

        private @Nullable Choices choices;
        private @Nullable Boolean afterCall;
        private boolean thrown;
        private final Set<String> hit = new TreeSet<>();

        void arm(Choices choices, boolean after) {
            this.choices = choices;
            this.afterCall = after;
            this.thrown = false;
        }

        void disarm() {
            afterCall = null;
        }

        // whether one was thrown in this run
        boolean thrown() {
            return thrown;
        }

        // the calls the errors hit across the runs, named by the store's method and the core's method calling it
        Set<String> hit() {
            return hit;
        }

        Store wrap(Store store) {
            return (Store) Proxy.newProxyInstance(Store.class.getClassLoader(),
                    new Class<?>[]{Store.class, ChangeFeed.class, ChangeScan.class}, (proxy, method, arguments) -> {
                        boolean storage = method.getDeclaringClass() == Store.class
                                && !method.getName().equals("close") && !method.getName().equals("clockAllowance");
                        Boolean after = (storage && afterCall != null && requireNonNull(choices).next(2) == 1)
                                ? afterCall : null;
                        if (after != null) {
                            afterCall = null;
                            thrown = true;
                            hit.add(method.getName() + " from " + caller());
                        }
                        if (Boolean.FALSE.equals(after)) {
                            throw new SimulatedEnvironment.InjectedError("before " + method.getName());
                        }
                        Object result;
                        try {
                            result = method.invoke(store, arguments);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                        if (Boolean.TRUE.equals(after)) {
                            throw new SimulatedEnvironment.InjectedError("after " + method.getName());
                        }
                        return result;
                    });
        }

        // the core's methods on the stack past the store guard and the executors: the outermost (the API's call, or the
        // background task)
        // and the innermost (the step calling the store)
        private static String caller() {
            List<String> core = StackWalker.getInstance().walk(frames -> frames
                    .filter(frame -> frame.getClassName().startsWith(InternalCore.class.getPackageName() + ".Internal")
                            && !frame.getClassName().startsWith(InternalStoreGuard.class.getName())
                            && !frame.getClassName().startsWith(InternalExecutors.class.getName())
                            && !frame.getClassName().contains("Test"))
                    .map(frame -> frame.getClassName().substring(frame.getClassName().lastIndexOf('.') + 1) + "#"
                            + frame.getMethodName().replaceFirst("^lambda\\$", "").replaceFirst("\\$\\d+$", ""))
                    .toList());
            return core.isEmpty() ? "unknown" : core.get(core.size() - 1) + " via " + core.get(0);
        }
    }

    // the faults of a single operation
    static Stream<Injected> operationFaults() {
        return Stream.of(Injected.WRITE_FAILS, Injected.WRITE_OF_UNKNOWN_OUTCOME, Injected.READ_FAILS);
    }

    // the faults with recovery work of their own
    static Stream<Injected> recoveredFaults() {
        return Stream.of(Injected.GAP, Injected.INTERRUPTION, Injected.STORE_DOWN);
    }

    // the faults of the store's calls ending in an Error, hit by whichever call of either instance comes next
    static Stream<Injected> errorFaults() {
        return Stream.of(Injected.ERROR_BEFORE_STORE_CALL, Injected.ERROR_AFTER_STORE_CALL);
    }

    // one operation of one instance, and what the specification checks right after it
    private record Step(int instance, String name, BiConsumer<DistributedCache<String, String>, Run> run) {

        static Step put(int instance, String value) {
            return new Step(instance, "put " + value, (cache, run) -> {
                if (run.called(instance, false, plain -> {
                    plain.put(KEY, value);
                    return null;
                })) {
                    run.wrote(instance);
                }
                run.read(instance);
            });
        }

        // an atomic write: stored only where the key is absent, everywhere
        static Step putIfAbsent(int instance, String value) {
            return new Step(instance, "putIfAbsent " + value, (cache, run) -> {
                List<@Nullable Object> previous = new ArrayList<>();
                if (run.called(instance, true, plain -> {
                    String answer = plain.asMap().putIfAbsent(KEY, value);
                    previous.add(answer);
                    return answer;
                }) && previous.get(0) == null) {
                    run.wrote(instance);
                }
                run.read(instance);
            });
        }

        static Step invalidate(int instance) {
            return new Step(instance, "invalidate", (cache, run) -> {
                if (run.called(instance, false, plain -> {
                    plain.invalidate(KEY);
                    return null;
                })) {
                    run.wrote(instance);
                    run.readNothing(instance, "invalidated");
                }
            });
        }

        // by the first instance
        static Step invalidateAll() {
            return new Step(0, "invalidateAll", (cache, run) -> {
                if (run.called(0, false, plain -> {
                    plain.invalidateAll();
                    return null;
                })) {
                    run.readNothing(0, "invalidated all");
                }
            });
        }

        static Step read(int instance) {
            return new Step(instance, "read", (cache, run) -> {
                run.called(instance, true, plain -> plain.getIfPresent(KEY));
                run.read(instance);
            });
        }
    }

    @Test
    void a_write_and_a_read_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.put(0, "v2"), Step.read(1)));
    }

    @Test
    void an_invalidation_and_a_read_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(0), Step.read(1)));
    }

    @Test
    void an_invalidation_of_a_value_written_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)));
    }

    // the faults of a single operation: two to three seconds each
    @ParameterizedTest
    @MethodSource("operationFaults")
    void an_invalidation_of_a_value_written_elsewhere_meeting_a_fault_at_every_point(Injected fault) {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)), List.of(fault));
    }

    // An Error (the heap full for a moment) in a call of the store, before it reaches the store or after it returned
    // (a write applied), in every call of every order: the call it hits fails, the API's with the error, and the
    // specification holds as for any failure (Fault.ERROR relaxes nothing). Three to five seconds
    @ParameterizedTest
    @MethodSource("errorFaults")
    @Covers(operations = {Operation.READ, Operation.WRITE, Operation.INVALIDATE, Operation.APPLY_MESSAGE},
            seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void an_invalidation_of_a_value_written_elsewhere_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)), fault,
                new ExhaustiveChoices(), "InternalDistributedCache#getIfPresent", "InternalDistributedCache#put",
                "InternalDistributedCache#invalidate", "InternalDelivery#drain");
    }

    @ParameterizedTest
    @MethodSource("errorFaults")
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void two_instances_putting_if_absent_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.putIfAbsent(0, "v1"), Step.putIfAbsent(1, "v2"), Step.read(1)), fault,
                new ExhaustiveChoices(), "putIfAbsent via InternalCore#readWithControl",
                "putIfAbsent via InternalCore#decide");
    }

    // the errors of two writers hit no call the scenarios above leave out (a put, a read, a message's check): with the
    // model checking only (143,000 and 206,000 runs, 26 seconds for the two)
    @ParameterizedTest
    @MethodSource("errorFaults")
    @EnabledIfSystemProperty(named = "modelchecking", matches = "true")
    void two_instances_writing_the_key_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.put(0, "v1"), Step.put(1, "v2"), Step.read(0), Step.read(1)), fault,
                new ExhaustiveChoices(), "InternalDistributedCache#put");
    }

    // in every order 2.6 and 3.0 million runs (five minutes for the two), so with the model checking only; in every
    // build every run deviating from the default order at most four times (27,000 and 30,000 runs, four seconds)
    @ParameterizedTest
    @MethodSource("errorFaults")
    @Covers(operations = {Operation.INVALIDATE_ALL, Operation.REVALIDATION}, seams = Seam.STORE_CALL,
            faults = Fault.ERROR)
    void an_invalidate_all_of_a_value_read_elsewhere_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidateAll(), Step.read(1)), fault,
                Boolean.getBoolean("modelchecking") ? new ExhaustiveChoices() : ExhaustiveChoices.deviatingAtMost(4),
                "InternalDistributedCache#invalidateAll", "InternalCore#revalidateInBackground");
    }

    // the faults of the feed and the store: their recovery is work of its own, which the choices interleave too (in
    // every order, a gap took more than two million runs even with a step less), so every run deviating from the
    // default order at most four times (about 15 seconds for the three), five with the model checking (70 seconds)
    @ParameterizedTest
    @MethodSource("recoveredFaults")
    void an_invalidation_of_a_value_written_elsewhere_meeting_a_recovered_fault_at_every_point(Injected fault) {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)), List.of(fault),
                ExhaustiveChoices.deviatingAtMost(Boolean.getBoolean("modelchecking") ? 5 : 4));
    }

    @Test
    void two_instances_writing_the_key_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.put(1, "v2"), Step.read(0), Step.read(1)));
    }

    // two minutes: with the model checking (InternalInterleavingTest), not in every build
    @Test
    @EnabledIfSystemProperty(named = "modelchecking", matches = "true")
    void an_invalidate_all_and_a_write_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidateAll(), Step.put(1, "v2")));
    }

    // the core logs every error it meets, with its stack, which in hundreds of thousands of runs would take the test's
    // time: what is logged meanwhile is dropped (the tests' logging writes to the System.err of the moment, LogCapture)
    // The calls hit are checked against the callers given (the API's methods, or the background work), which the
    // scenario's @Covers claims: a coverage claimed but not reached fails
    private static void exploreErrors(List<Step> steps, Injected fault, ExhaustiveChoices choices, String... callers) {
        StoreErrors errors = new StoreErrors();
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try {
            explore(steps, List.of(fault), choices, errors);
        } finally {
            System.setErr(original);
            System.out.println("the errors hit: " + errors.hit());
        }
        for (String caller : callers) {
            assertThat(errors.hit()).as("the calls of the store an error hit").anyMatch(hit -> hit.contains(caller));
        }
    }

    private static void explore(List<Step> steps) {
        explore(steps, List.of());
    }

    private static void explore(List<Step> steps, List<Injected> faults) {
        explore(steps, faults, new ExhaustiveChoices());
    }

    // with the given faults, each at every point of every order the choices take, one per run (and none)
    private static void explore(List<Step> steps, List<Injected> faults, ExhaustiveChoices choices) {
        explore(steps, faults, choices, new StoreErrors());
    }

    private static void explore(List<Step> steps, List<Injected> faults, ExhaustiveChoices choices,
                                StoreErrors errors) {
        List<String> violations = new ArrayList<>();
        long started = System.nanoTime();
        long depth = 0;
        do {
            assertThat(choices.runs()).as("explored to its end within " + MOST_RUNS + " runs").isLessThan(MOST_RUNS);
            List<String> found = new Run(choices, faults, errors).go(steps);
            depth = Math.max(depth, choices.toString().isEmpty() ? 0 : choices.toString().split(" ", -1).length);
            if (!found.isEmpty()) {
                violations.add(found + " (replay: " + choices + ")");
            }
        } while (choices.nextRun() && violations.size() < 3);
        System.out.printf("%s, faults %s: %,d runs, at most %d choices deep, %d ms%n",
                steps.stream().map(step -> step.instance() + " " + step.name()).toList(), faults, choices.runs(), depth,
                (System.nanoTime() - started) / 1_000_000);
        assertThat(violations).as("violations, each with the choices that replay it").isEmpty();
    }

    // one run: its environment, store, instances and the specification's records of them
    private static final class Run {

        private final ExhaustiveChoices choices;
        private final SimulatedEnvironment environment;
        private final InMemoryDatabase database;
        private final Truth truth = new Truth();
        private final List<DistributedCache<String, String>> instances;
        private final List<InstanceHistory> histories = List.of(new InstanceHistory("instance 0"),
                new InstanceHistory("instance 1"));
        private final List<String> violations = new ArrayList<>();
        private final List<Injected> faults;
        private final StoreErrors errors;
        private @Nullable Injected fault;
        // per instance, the highest version delivered to it of each hash, and its removal events
        private final List<Map<String, Long>> announced = List.of(new HashMap<>(), new HashMap<>());
        private final List<List<String>> removals = List.of(new ArrayList<>(), new ArrayList<>());

        Run(ExhaustiveChoices choices, List<Injected> faults, StoreErrors errors) {
            this.choices = choices;
            this.faults = faults;
            this.errors = errors;
            errors.disarm();
            faults.stream().filter(Injected::atStoreCall).findFirst()
                    .ifPresent(injected -> errors.arm(choices, injected == Injected.ERROR_AFTER_STORE_CALL));
            this.environment = SimulatedEnvironment.exploring(choices);
            this.database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000, 1, StoreProfile.REDIS);
            database.simulate(environment.forDatabase());
            database.observeCommits(truth);
            this.instances = List.of(cache(database, environment, errors, announced.get(0), removals.get(0)),
                    cache(database, environment, errors, announced.get(1), removals.get(1)));
        }

        // the steps of each instance in their order, interleaved with each other and with the pending work as the
        // choices take them; then the time moved on until everything is done, and the checks at rest
        List<String> go(List<Step> steps) {
            try {
                List<Deque<Step>> queues = List.of(new ArrayDeque<>(), new ArrayDeque<>());
                steps.forEach(step -> queues.get(step.instance()).add(step));
                while (!queues.get(0).isEmpty() || !queues.get(1).isEmpty() || environment.hasPending()) {
                    // the options: a pending task first (the default order, every deviation from it a race: an
                    // operation overtaking work in flight, or a fault), then each instance's next step
                    List<Runnable> options = new ArrayList<>();
                    if (environment.hasPending()) {
                        options.add(environment::step);
                    }
                    for (int instance = 0; instance < 2; instance++) {
                        Deque<Step> queue = queues.get(instance);
                        DistributedCache<String, String> cache = instances.get(instance);
                        if (!queue.isEmpty()) {
                            options.add(() -> queue.remove().run().accept(cache, this));
                        }
                    }
                    if (fault == null) {
                        faults.stream().filter(injected -> !injected.atStoreCall())
                                .forEach(injected -> options.add(() -> {
                                    fault = injected;
                                    injected.inject(database);
                                }));
                    }
                    try {
                        options.get(options.size() == 1 ? 0 : (int) choices.next(options.size())).run();
                    } catch (SimulatedEnvironment.InjectedError e) {
                        // an error thrown to the caller: the call failed, and nothing of it is checked
                    }
                    invariants();
                }
                removalCauses();
                if (errors.thrown()) {
                    fault = faults.stream().filter(Injected::atStoreCall).findFirst().orElseThrow();
                }
                errors.disarm();
                if (fault != null) {
                    fault.end(database);
                }
                // the rest in one order: the races are the operations' and the fault's (VISION.md, step 9c, phase 3)
                environment.countSources();
                for (int rest = 0; rest < 30; rest++) {
                    environment.settle(Duration.ofMillis(100));
                }
                // liveness per task source (part 5): no source handing over more than its rate allows, which names
                // the loop; the explored part before is bounded by the choices' depth
                environment.sources().forEach((source, count) -> {
                    if (count > MOST_TASKS_PER_SOURCE_AT_REST) {
                        violations.add("liveness: " + source + " handed over " + count + " tasks in the rest of "
                                + "three seconds, more than " + MOST_TASKS_PER_SOURCE_AT_REST + ": a loop");
                    }
                });
                atRest();
            } finally {
                instances.forEach(DistributedCache::close);
            }
            if (!violations.isEmpty() && fault != null) {
                violations.add("with the fault " + fault);
            }
            return violations;
        }

        // the call on the instance, and whether it returned; one that failed (a fault) may have committed or not, so
        // nothing of it is checked as the instance's own write. Where it returned, parity with plain Caffeine (VISION.md,
        // "Specification", part 3): the same call on a Caffeine holding what the instance held gives the same result,
        // map, stats and removal events, except where the model forces a difference: a read of a copy not trusted (it is
        // checked against the store, which may hold another value) or of a key not held (read from the store)
        boolean called(int instance, boolean reads, Function<Cache<String, String>, @Nullable Object> call) {
            InternalCore<String, String> core = core(instance);
            DistributedCache<String, String> cache = instances.get(instance);
            boolean compared = !reads || core.trustedVersion(KEY) != null;
            Map<String, String> before = held(instance);
            List<String> plainRemovals = new ArrayList<>();
            Cache<String, String> plain = Caffeine.newBuilder().recordStats().executor(Runnable::run)
                    .removalListener((String key, String value, RemovalCause cause) ->
                            plainRemovals.add(cause + " " + key + "=" + value))
                    .build();
            plain.putAll(before);
            CacheStats plainStats = plain.stats();
            CacheStats stats = cache.stats();
            int removed = removals.get(instance).size();
            Object result;
            try {
                result = call.apply(cache);
            } catch (RuntimeException e) {
                return false;
            }
            if (compared) {
                String differs = Parity.result(call.apply(plain), result);
                if (differs != null) {
                    violations.add("parity: instance " + instance + ", " + differs);
                }
                List<String> instanceRemovals = removals.get(instance);
                violations.addAll(Parity.state(
                        new Parity.State(plain.asMap(), counts(plain.stats().minus(plainStats)),
                                plainRemovals.stream().sorted().toList(), null),
                        new Parity.State(held(instance), counts(cache.stats().minus(stats)),
                                instanceRemovals.subList(removed, instanceRemovals.size()).stream().sorted().toList(),
                                null)).stream().map(violation -> "parity: instance " + instance + ", " + violation)
                        .toList());
            }
            return true;
        }

        // what the instance holds, read quietly
        private Map<String, String> held(int instance) {
            InternalCore<String, String> core = core(instance);
            InternalValue<String> value = core.l1().synchronous().policy().getIfPresentQuietly(core.wrap(KEY));
            return value == null ? Map.of() : Map.of(KEY, value.value());
        }

        private static List<Long> counts(CacheStats stats) {
            return List.of(stats.hitCount(), stats.missCount(), stats.loadSuccessCount(), stats.loadFailureCount(),
                    stats.evictionCount());
        }

        // the instance's own write returned: the store's last commit of the row is its own, or a later one
        void wrote(int instance) {
            InternalCore<String, String> core = core(instance);
            histories.get(instance).gaps(core.gapsTold());
            histories.get(instance).wrote(KEY, truth.latest(TABLE, core.hashOf(KEY)));
        }

        // an answer of the instance, checked against the commit that wrote it (a copy no store confirmed, a value the
        // source loaded, has no commit to check against)
        void read(int instance) {
            InternalCore<String, String> core = core(instance);
            String answer = instances.get(instance).getIfPresent(KEY);
            if (answer == null) {
                return;
            }
            InternalValue<String> held = core.l1().synchronous().policy().getIfPresentQuietly(core.wrap(KEY));
            if (held == null || held.version() == InternalVersion.UNCONFIRMED || !held.value().equals(answer)) {
                return;
            }
            long commit = truth.sequenceOf(TABLE, core.hashOf(KEY), held.version(), core.serialized(answer));
            if (commit >= 0) {
                histories.get(instance).gaps(core.gapsTold());
                String violation = histories.get(instance).answered(KEY, commit);
                if (violation != null) {
                    violations.add(violation);
                }
            }
        }

        // right after the instance's own removal: nothing to answer
        void readNothing(int instance, String what) {
            String answer = instances.get(instance).getIfPresent(KEY);
            if (answer != null) {
                violations.add("read your writes: instance " + instance + " " + what + ", answers " + answer);
            }
        }

        // the internal invariants at every scheduling point (VISION.md, "Specification", part 7): no key reserved
        // between two points (every operation runs within one, so a reservation left is a leak), and no copy trusted
        // below a version delivered to the instance and processed (a delivery is queued and processed by a task of its
        // own on the store executor: checked where nothing delivered is left to process)
        private void invariants() {
            for (int instance = 0; instance < 2; instance++) {
                InternalCore<String, String> core = core(instance);
                if (core.reservedKeys() != 0) {
                    violatedOnce("reservations: instance " + instance + " holds " + core.reservedKeys()
                            + " between two scheduling points");
                }
                if (!core.isDelivered()) {
                    continue;
                }
                Long trusted = core.trustedVersion(KEY);
                Long delivered = announced.get(instance).get(core.hashOf(KEY));
                if (trusted != null && delivered != null && !InternalVersion.atLeast(trusted, delivered)) {
                    violatedOnce("trusted below announced: instance " + instance + " trusts its copy at " + trusted
                            + ", " + delivered + " was delivered to it");
                }
            }
        }

        // a removal by a message or a check gives the event a local removal gives (part 3): in these scenarios, with no
        // expiry and no size reached, every event is explicit or a replacement
        private void removalCauses() {
            for (int instance = 0; instance < 2; instance++) {
                for (String event : removals.get(instance)) {
                    if (!event.startsWith(RemovalCause.EXPLICIT.name()) && !event.startsWith(RemovalCause.REPLACED.name())) {
                        violatedOnce("removal event: instance " + instance + " reports " + event);
                    }
                }
            }
        }

        // a violation found at one point is seen again at every point after it: reported once
        private void violatedOnce(String violation) {
            if (!violations.contains(violation)) {
                violations.add(violation);
            }
        }

        private void atRest() {
            List<AtRest.Instance> resting = new ArrayList<>();
            for (int instance = 0; instance < 2; instance++) {
                InternalCore<String, String> core = core(instance);
                DistributedCache<String, String> cache = instances.get(instance);
                resting.add(new AtRest.Instance() {
                    @Override
                    public int reservedKeys() {
                        return core.reservedKeys();
                    }

                    @Override
                    public @Nullable String answer(String key) {
                        return cache.getIfPresent(key);
                    }

                    @Override
                    public String held(String key) {
                        return "held: " + core.l1().asMap().get(core.wrap(key));
                    }
                });
            }
            violations.addAll(AtRest.leaks(resting));
            Map<String, @Nullable String> stored = new HashMap<>();
            try (DistributedCache<String, String> fresh = cache(database, environment, errors, new HashMap<>(),
                    new ArrayList<>())) {
                stored.put(KEY, fresh.getIfPresent(KEY));
            }
            violations.addAll(AtRest.divergences(resting, stored, List.of(KEY), (key, answer, inStore) -> false));
        }

        private InternalCore<String, String> core(int instance) {
            return ((InternalDistributedCache<String, String>) instances.get(instance)).core;
        }
    }

    // its store recording the highest version delivered of each hash
    private static DistributedCache<String, String> cache(InMemoryDatabase database, SimulatedEnvironment environment,
                                                          StoreErrors errors, Map<String, Long> announced,
                                                          List<String> removals) {
        return DistributedCaffeine.<String, String>newBuilder(settings -> new InternalCoreTest.DelegatingStore(
                        errors.wrap(database.openStore(TABLE))) {
                    @Override
                    public ChangeSubscription subscribe(ChangeListener listener) {
                        return super.subscribe(new ChangeListener() {
                            @Override
                            public void onChanges(List<Change> changes) {
                                listener.onChanges(changes);
                                changes.forEach(change -> announced.merge(change.hash(), change.version(),
                                        (one, other) -> InternalVersion.atLeast(one, other) ? one : other));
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
                    }
                })
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withExecutor(environment::hop))
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime).recordStats()
                        .removalListener((key, value, cause) -> removals.add(cause + " " + key + "=" + value)))
                .withEnvironment(environment)
                .build();
    }
}
