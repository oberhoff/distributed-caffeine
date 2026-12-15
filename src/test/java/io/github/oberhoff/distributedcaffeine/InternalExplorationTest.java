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
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The explorer (VISION.md, step 9c, phase 3): small scenarios of two instances run in every order of their operations,
 * their hops to the store executor and their deliveries, each order once ({@link ExhaustiveChoices} over
 * {@link SimulatedEnvironment#exploring(Choices)}). After each write, its instance reads its own write; at rest, every instance
 * answers what a new instance reads from the store. A violation names its sequence of choices, which replays it.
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

    // one operation of one instance; a write names the value its instance must read right after it
    private record Step(int instance, String name, BiConsumer<DistributedCache<String, String>, List<String>> run) {

        static Step put(int instance, String value) {
            return new Step(instance, "put " + value, (cache, violations) -> {
                cache.put(KEY, value);
                String read = cache.getIfPresent(KEY);
                if (!value.equals(read)) {
                    violations.add("read your writes: instance " + instance + " put " + value + ", read " + read);
                }
            });
        }

        static Step invalidate(int instance) {
            return new Step(instance, "invalidate", (cache, violations) -> {
                cache.invalidate(KEY);
                String read = cache.getIfPresent(KEY);
                if (read != null) {
                    violations.add("read your writes: instance " + instance + " invalidated, read " + read);
                }
            });
        }

        // by the first instance
        static Step invalidateAll() {
            return new Step(0, "invalidateAll", (cache, violations) -> {
                cache.invalidateAll();
                String read = cache.getIfPresent(KEY);
                if (read != null) {
                    violations.add("read your writes: instance 0 invalidated all, read " + read);
                }
            });
        }

        static Step read(int instance) {
            return new Step(instance, "read", (cache, violations) -> cache.getIfPresent(KEY));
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

    // two minutes: with the model checking (InternalInterleavingTest), not in every build
    @Test
    @EnabledIfSystemProperty(named = "modelchecking", matches = "true")
    void an_invalidate_all_and_a_write_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidateAll(), Step.put(1, "v2")));
    }

    @Test
    void an_invalidation_of_a_value_written_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)));
    }

    @Test
    void two_instances_writing_the_key_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.put(1, "v2"), Step.read(0), Step.read(1)));
    }

    private static void explore(List<Step> steps) {
        ExhaustiveChoices choices = new ExhaustiveChoices();
        List<String> violations = new ArrayList<>();
        long started = System.nanoTime();
        long depth = 0;
        do {
            assertThat(choices.runs()).as("explored to its end within " + MOST_RUNS + " runs").isLessThan(MOST_RUNS);
            List<String> found = run(choices, steps);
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

    // one run: the steps of each instance in their order, interleaved with each other and with the pending work as the
    // choices take them; then the time moved on until everything is done, and every answer compared with the store's
    private static List<String> run(ExhaustiveChoices choices, List<Step> steps) {
        SimulatedEnvironment environment = SimulatedEnvironment.exploring(choices);
        InMemoryDatabase database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000, 1,
                StoreProfile.REDIS);
        database.simulate(environment.forDatabase());
        List<DistributedCache<String, String>> instances = List.of(cache(database, environment),
                cache(database, environment));
        List<String> violations = new ArrayList<>();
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
                        options.add(() -> queue.remove().run().accept(cache, violations));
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
            try (DistributedCache<String, String> fresh = cache(database, environment)) {
                String stored = fresh.getIfPresent(KEY);
                for (int instance = 0; instance < 2; instance++) {
                    String answer = instances.get(instance).getIfPresent(KEY);
                    if (!Objects.equals(answer, stored)) {
                        violations.add("convergence: instance " + instance + " answers " + answer + ", the store "
                                + "holds " + stored);
                    }
                }
            }
        } finally {
            instances.forEach(DistributedCache::close);
        }
        return violations;
    }

    private static DistributedCache<String, String> cache(InMemoryDatabase database,
                                                          SimulatedEnvironment environment) {
        return DistributedCaffeine.<String, String>newBuilder(settings -> database.openStore("cache"))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withExecutor(environment::hop))
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime))
                .withEnvironment(environment)
                .build();
    }
}
