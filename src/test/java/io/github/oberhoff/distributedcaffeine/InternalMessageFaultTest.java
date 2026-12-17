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
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The faults of a message, after each operation: lost silently (no gap reported), or delivered before its write is
 * visible to a read on another connection. Two instances on the in-memory store, the order of the tasks seeded; the
 * first makes the operation on a key the second holds. Lost: in each run one message of a key, the first in the first
 * run, the next in the next, until a run loses none; the second instance holds the store's state once its copy's
 * maximum age has passed at the latest (a lost message relaxes no guarantee beyond that bound). Before visible: the
 * other connections' reads see a write a while after its message, for several lags and seeds, the second instance
 * reading meanwhile; it holds the store's state once the maximum age has passed (see the test).
 *
 * @author Andreas Oberhoff
 */
class InternalMessageFaultTest {

    private static final String KEY = "k";
    private static final String SOURCE_VALUE = "s";
    private static final Duration MAXIMUM_AGE = Duration.ofMinutes(1);
    // more runs mean messages without end
    private static final int MOST_RUNS = 100;

    // an operation of the first instance on the key the second holds
    record Scenario(String name, StoreProfile profile, boolean async, Consumer<World> operation) {

        @Override
        public String toString() {
            return name;
        }
    }

    static Stream<Scenario> scenarios() {
        return Stream.of(
                new Scenario("write", StoreProfile.POSTGRESQL, false, world -> world.one().put(KEY, "v2")),
                new Scenario("atomic", StoreProfile.POSTGRESQL, false,
                        world -> world.one().asMap().compute(KEY, (key, value) -> value + "+")),
                new Scenario("invalidate", StoreProfile.POSTGRESQL, false, world -> world.one().invalidate(KEY)),
                new Scenario("invalidateAll", StoreProfile.POSTGRESQL, false, world -> world.one().invalidateAll()),
                new Scenario("refill", StoreProfile.POSTGRESQL, false, world -> {
                    DistributedPolicy.Mark mark = world.one().distributedPolicy().store().mark();
                    world.advance(Duration.ofSeconds(1));
                    world.one().distributedPolicy().store().invalidateAllBeforeMark(mark);
                }),
                new Scenario("load", StoreProfile.POSTGRESQL, false, world -> {
                    world.one().invalidate(KEY);
                    world.advance(Duration.ofSeconds(1));
                    world.one().get(KEY);
                }),
                new Scenario("bulk load", StoreProfile.POSTGRESQL, false, world -> {
                    world.one().invalidate(KEY);
                    world.advance(Duration.ofSeconds(1));
                    world.one().getAll(List.of(KEY));
                }),
                new Scenario("refresh", StoreProfile.POSTGRESQL, false, world -> world.one().refresh(KEY)),
                new Scenario("asynchronous write", StoreProfile.POSTGRESQL, true,
                        world -> world.oneAsync().put(KEY, CompletableFuture.completedFuture("v2"))),
                new Scenario("poll", StoreProfile.JDBC, false, world -> world.one().put(KEY, "v2")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    @Covers(operations = {Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.WRITE, Operation.ATOMIC,
            Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.REFILL, Operation.ASYNC, Operation.POLL},
            seams = Seam.MESSAGE, faults = Fault.LOST)
    void a_message_lost_silently_leaves_the_holder_stale_at_most_until_the_maximum_age(Scenario scenario) {
        int runs = 0;
        int lost = 0;
        PrintStream original = quiet();
        try {
            for (int nth = 1; nth <= MOST_RUNS; nth++) {
                runs++;
                try (World world = new World(scenario, 42)) {
                    world.warmUp();
                    // the messages of the key and of the control row (an invalidateAll's), not the heartbeat's
                    world.database.dropNth(nth, hash -> !hash.startsWith("#") || hash.equals(Store.CONTROL_HASH));
                    world.quietly(() -> scenario.operation().accept(world));
                    world.advance(Duration.ofSeconds(5));
                    boolean dropped = world.database.dropped();
                    world.database.dropNth(0, hash -> false);
                    if (!dropped) {
                        break;
                    }
                    lost++;
                    world.advance(MAXIMUM_AGE.plusSeconds(10));
                    world.check("run " + nth);
                }
            }
        } finally {
            System.setErr(original);
        }
        System.out.printf("%s: %d runs, %d with a message lost%n", scenario, runs, lost);
        assertThat(lost).as("messages lost").isPositive();
        assertThat(runs).as("messages without end").isLessThan(MOST_RUNS);
    }

    // Before visible, the holder reading meanwhile: it installs the row it reads, older than the message it processed,
    // and serves it until the maximum age (in every scenario). Not covered but excluded (catalog.Exclusions): the
    // adapters read the primary's latest committed state, which phase 4 checks on the real servers. Kept to show the
    // bound, and to tell when a fix (remembering the version processed per key) makes it strict
    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void a_message_before_its_write_is_visible_leaves_the_holder_stale_at_most_until_the_maximum_age(
            Scenario scenario) {
        PrintStream original = quiet();
        try {
            for (Duration lag : List.of(Duration.ofMillis(200), Duration.ofSeconds(2), Duration.ofSeconds(10))) {
                for (long seed = 1; seed <= 5; seed++) {
                    try (World world = new World(scenario, seed)) {
                        world.database.setReadLag(lag);
                        world.warmUp();
                        world.quietly(() -> scenario.operation().accept(world));
                        // the holder reads meanwhile, its message processed and the write not visible yet
                        for (int i = 0; i < 20; i++) {
                            world.advance(lag.dividedBy(10));
                            world.quietly(() -> world.two.getIfPresent(KEY));
                        }
                        world.database.setReadLag(Duration.ZERO);
                        world.advance(MAXIMUM_AGE.plusSeconds(10));
                        world.check("lag " + lag + ", seed " + seed);
                    }
                }
            }
        } finally {
            System.setErr(original);
        }
    }

    // the core logs what it meets, with stacks: dropped during the runs
    private static PrintStream quiet() {
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        return original;
    }

    // one run: the first instance (synchronous or asynchronous) operating, the second holding the key
    static final class World implements AutoCloseable {

        final SimulatedEnvironment environment;
        final InMemoryDatabase database;
        private final @Nullable DistributedLoadingCache<String, String> one;
        private final @Nullable DistributedAsyncLoadingCache<String, String> oneAsync;
        final DistributedLoadingCache<String, String> two;

        World(Scenario scenario, long seed) {
            environment = new SimulatedEnvironment(seed);
            database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000, seed, scenario.profile());
            database.simulate(environment.forDatabase());
            if (scenario.async()) {
                one = null;
                oneAsync = builder().buildAsync(key -> SOURCE_VALUE);
            } else {
                one = builder().build(key -> SOURCE_VALUE);
                oneAsync = null;
            }
            two = builder().build(key -> SOURCE_VALUE);
        }

        DistributedLoadingCache<String, String> one() {
            assertThat(one).isNotNull();
            return one;
        }

        DistributedAsyncLoadingCache<String, String> oneAsync() {
            assertThat(oneAsync).isNotNull();
            return oneAsync;
        }

        private DistributedCaffeine<String, String> builder() {
            return DistributedCaffeine.<String, String>newBuilder(InternalCoreTest.offered(settings ->
                            new InternalCoreTest.DelegatingStore(database.openStore("cache"))))
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withStore(store -> store.expireEverywhereAfterWrite(MAXIMUM_AGE).withMaximumSize(1_000)
                            .withExecutor(environment::hop))
                    .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime))
                    .withEnvironment(environment);
        }

        // the first instance writes the key, the second holds it
        void warmUp() {
            DistributedLoadingCache<String, String> synchronous = one;
            DistributedAsyncLoadingCache<String, String> asynchronous = oneAsync;
            if (synchronous != null) {
                quietly(() -> synchronous.put(KEY, "v1"));
            } else if (asynchronous != null) {
                quietly(() -> asynchronous.put(KEY, CompletableFuture.completedFuture("v1")));
            }
            advance(Duration.ofSeconds(2));
            quietly(() -> two.get(KEY));
            advance(Duration.ofSeconds(1));
        }

        void advance(Duration duration) {
            quietly(() -> environment.advance(duration));
        }

        // the second instance holds what the store holds, and no reservation is left
        void check(String run) {
            StoredValue<String> stored = two.distributedPolicy().store().get(KEY);
            assertThat(two.getIfPresent(KEY)).as(run + ": the holder's value against the store's")
                    .isEqualTo(stored == null ? null : stored.value());
            InternalCore<String, String> core = ((InternalDistributedLoadingCache<String, String>) two).core;
            assertThat(core.reservedKeys()).as(run + ": reservations left").isZero();
        }

        // a step whose failure is the fault's to decide on: what matters is what comes after it
        @SuppressWarnings("java:S1181") // the test's own assertions pass
        void quietly(Runnable step) {
            try {
                step.run();
            } catch (RuntimeException e) {
                // a failure, as any call may meet
            }
        }

        @Override
        public void close() {
            if (one != null) {
                one.close();
            }
            if (oneAsync != null) {
                oneAsync.close();
            }
            two.close();
        }
    }
}
