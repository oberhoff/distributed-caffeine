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
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spec.AtRest;
import io.github.oberhoff.distributedcaffeine.spec.InstanceHistory;
import io.github.oberhoff.distributedcaffeine.spec.Truth;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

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
    private static final String TABLE = "cache";

    // one operation of one instance, and what the specification checks right after it
    private record Step(int instance, String name, BiConsumer<DistributedCache<String, String>, Run> run) {

        static Step put(int instance, String value) {
            return new Step(instance, "put " + value, (cache, run) -> {
                cache.put(KEY, value);
                run.wrote(instance);
                run.read(instance);
            });
        }

        static Step invalidate(int instance) {
            return new Step(instance, "invalidate", (cache, run) -> {
                cache.invalidate(KEY);
                run.wrote(instance);
                run.readNothing(instance, "invalidated");
            });
        }

        // by the first instance
        static Step invalidateAll() {
            return new Step(0, "invalidateAll", (cache, run) -> {
                cache.invalidateAll();
                run.readNothing(0, "invalidated all");
            });
        }

        static Step read(int instance) {
            return new Step(instance, "read", (cache, run) -> run.read(instance));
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

    private static void explore(List<Step> steps) {
        ExhaustiveChoices choices = new ExhaustiveChoices();
        List<String> violations = new ArrayList<>();
        long started = System.nanoTime();
        long depth = 0;
        do {
            assertThat(choices.runs()).as("explored to its end within " + MOST_RUNS + " runs").isLessThan(MOST_RUNS);
            List<String> found = new Run(choices).go(steps);
            depth = Math.max(depth, choices.toString().isEmpty() ? 0 : choices.toString().split(" ", -1).length);
            if (!found.isEmpty()) {
                violations.add(found + " (replay: " + choices + ")");
            }
        } while (choices.nextRun() && violations.size() < 3);
        System.out.printf("%s: %,d runs, at most %d choices deep, %d ms%n",
                steps.stream().map(step -> step.instance() + " " + step.name()).toList(), choices.runs(), depth,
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

        Run(ExhaustiveChoices choices) {
            this.choices = choices;
            this.environment = SimulatedEnvironment.exploring(choices);
            this.database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000, 1, StoreProfile.REDIS);
            database.simulate(environment.forDatabase());
            database.observeCommits(truth);
            this.instances = List.of(cache(database, environment), cache(database, environment));
        }

        // the steps of each instance in their order, interleaved with each other and with the pending work as the
        // choices take them; then the time moved on until everything is done, and the checks at rest
        List<String> go(List<Step> steps) {
            try {
                List<Deque<Step>> queues = List.of(new ArrayDeque<>(), new ArrayDeque<>());
                steps.forEach(step -> queues.get(step.instance()).add(step));
                while (!queues.get(0).isEmpty() || !queues.get(1).isEmpty() || environment.hasPending()) {
                    // the options: each instance's next step, and a pending task
                    List<Runnable> options = new ArrayList<>();
                    for (int instance = 0; instance < 2; instance++) {
                        Deque<Step> queue = queues.get(instance);
                        DistributedCache<String, String> cache = instances.get(instance);
                        if (!queue.isEmpty()) {
                            options.add(() -> queue.remove().run().accept(cache, this));
                        }
                    }
                    if (environment.hasPending()) {
                        options.add(environment::step);
                    }
                    options.get(options.size() == 1 ? 0 : (int) choices.next(options.size())).run();
                }
                for (int rest = 0; rest < 30; rest++) {
                    environment.advance(Duration.ofMillis(100));
                }
                atRest();
            } finally {
                instances.forEach(DistributedCache::close);
            }
            return violations;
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
            try (DistributedCache<String, String> fresh = cache(database, environment)) {
                stored.put(KEY, fresh.getIfPresent(KEY));
            }
            violations.addAll(AtRest.divergences(resting, stored, List.of(KEY), (key, answer, inStore) -> false));
        }

        private InternalCore<String, String> core(int instance) {
            return ((InternalDistributedCache<String, String>) instances.get(instance)).core;
        }
    }

    private static DistributedCache<String, String> cache(InMemoryDatabase database,
                                                          SimulatedEnvironment environment) {
        return DistributedCaffeine.<String, String>newBuilder(settings -> database.openStore(TABLE))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withExecutor(environment::hop))
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime))
                .withEnvironment(environment)
                .build();
    }
}
