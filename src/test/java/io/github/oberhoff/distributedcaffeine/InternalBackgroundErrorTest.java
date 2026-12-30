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

import io.github.oberhoff.distributedcaffeine.InternalExplorationTest.Errors;
import io.github.oberhoff.distributedcaffeine.InternalExplorationTest.Errors.Site;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An {@code Error} in the background work (the heartbeat, the resumes, the polls, the renewals, the maintenance, the
 * connect of a cache started without its store) and in an asynchronous cache's operations: in each run at one call of
 * a site by the work's code, the first call in the first run, the next in the next, until a run makes no more calls.
 * After each, the work goes on (its calls continue), a write reaches the other instance, which held the key, and no
 * reservation is left. The time is simulated and the order of the tasks fixed (seeded): the explorer
 * (InternalExplorationTest) varies the order, this the call the error hits, over minutes of the background's time.
 *
 * @author Andreas Oberhoff
 */
class InternalBackgroundErrorTest {

    private static final String KEY = "k";
    static final String SOURCE_VALUE = "s";
    // more runs mean a site reached more often than any scenario here does: a loop
    private static final int MOST_RUNS = 200;

    // a scenario: its store, the site and the work whose calls the error hits, whether that work goes on by itself
    // (its calls continue after the error), and what the instances do meanwhile
    record Scenario(String name, StoreProfile profile, Site site, String within, boolean goesOn, Kind kind,
                    Consumer<World> activity) {

        @Override
        public String toString() {
            return name + ", " + site + " within " + within;
        }
    }

    // UPDATE: distributing in the mode UPDATE, holders reading the new rows of the messages; AHEAD: the first instance's
    // wall clock ahead by World#aheadMillis (InternalClockTest)
    enum Kind { PLAIN, ASYNC, WITHOUT_STORE, FEED_CALLS, UPDATE, AHEAD }

    static Stream<Arguments> scenarios() {
        List<Scenario> scenarios = new ArrayList<>();
        Consumer<World> idle = world -> world.advance(Duration.ofMinutes(2));
        for (Site site : List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL)) {
            scenarios.add(new Scenario("heartbeat", StoreProfile.POSTGRESQL, site, "InternalCore#heartbeat", true,
                    Kind.PLAIN, idle));
            // the looks at the reserved rows, read for several caches at once, and the maintenance runs after them
            scenarios.add(new Scenario("looks and maintenance", StoreProfile.POSTGRESQL, site,
                    "InternalReservedReads$Group#round", true, Kind.PLAIN,
                    world -> world.advance(Duration.ofMinutes(4))));
        }
        for (Site site : List.of(Site.HOP, Site.HOP_NO_THREAD)) {
            scenarios.add(new Scenario("heartbeat", StoreProfile.POSTGRESQL, site, "InternalCore#scheduleHeartbeat",
                    true, Kind.PLAIN, idle));
            scenarios.add(new Scenario("maintenance", StoreProfile.POSTGRESQL, site,
                    "InternalReservedReads$Group#scheduleLocked", true, Kind.PLAIN,
                    world -> world.advance(Duration.ofMinutes(4))));
        }
        // with nothing written, every message applied is a beat
        scenarios.add(new Scenario("heartbeat", StoreProfile.POSTGRESQL, Site.MESSAGE, "InternalCore#apply", true,
                Kind.PLAIN, idle));
        // the feed lost and resumed: the subscribe and the hops of the attempts
        Consumer<World> interrupted = world -> {
            world.database.interruptSubscriptions();
            world.advance(Duration.ofSeconds(5));
            world.database.resumeSubscriptions(false);
            world.advance(Duration.ofMinutes(1));
        };
        for (Site site : List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL, Site.HOP, Site.HOP_NO_THREAD)) {
            scenarios.add(new Scenario("resume", StoreProfile.POSTGRESQL, site, "InternalCore#attemptResume", false,
                    Kind.FEED_CALLS, interrupted));
        }
        // a store without a feed: written to meanwhile, its polls hop and deliver
        Consumer<World> written = world -> {
            for (int i = 0; i < 3; i++) {
                world.one.put("v" + (i + 2));
                world.advance(Duration.ofSeconds(5));
            }
        };
        scenarios.add(new Scenario("poll", StoreProfile.JDBC, Site.HOP, "InternalPollingStore", true, Kind.PLAIN,
                written));
        scenarios.add(new Scenario("poll", StoreProfile.JDBC, Site.HOP_NO_THREAD, "InternalPollingStore", true,
                Kind.PLAIN, written));
        scenarios.add(new Scenario("poll", StoreProfile.JDBC, Site.MESSAGE, "InternalCore#apply", true, Kind.PLAIN,
                written));
        // read every minute for longer than the rows' ten minutes: renewed by the reads, a call when a row's end nears
        Consumer<World> read = world -> {
            for (int i = 0; i < 15; i++) {
                world.two.read(world);
                world.advance(Duration.ofMinutes(1));
            }
        };
        for (Site site : List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL, Site.HOP, Site.HOP_NO_THREAD)) {
            scenarios.add(new Scenario("renewal", StoreProfile.POSTGRESQL, site,
                    site == Site.HOP || site == Site.HOP_NO_THREAD ? "InternalRenewals#check"
                            : "InternalCore$RenewalHost#touch", false,
                    Kind.PLAIN, read));
        }
        // the second instance started while its store is not reached, reached two seconds later
        Consumer<World> connected = world -> {
            world.advance(Duration.ofSeconds(2));
            world.reachable.set(true);
            world.advance(Duration.ofMinutes(1));
        };
        for (Site site : List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL, Site.HOP, Site.HOP_NO_THREAD)) {
            scenarios.add(new Scenario("start without the store", StoreProfile.POSTGRESQL, site,
                    site == Site.HOP || site == Site.HOP_NO_THREAD ? "InternalCore#scheduleConnect"
                            : "InternalCore#attemptConnect", false, Kind.WITHOUT_STORE, connected));
        }
        // asynchronous caches: writes, loads and reads through futures, at every call of any caller
        Consumer<World> asynchronous = world -> {
            for (int i = 0; i < 2; i++) {
                world.one.put("v" + (i + 2));
                world.advance(Duration.ofSeconds(1));
                world.two.read(world);
                world.two.invalidate();
                world.two.load();
                world.one.loadAll();
                world.advance(Duration.ofSeconds(1));
            }
        };
        for (Site site : List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL, Site.MESSAGE, Site.SOURCE, Site.HOP,
                Site.HOP_NO_THREAD)) {
            scenarios.add(new Scenario("asynchronous", StoreProfile.POSTGRESQL, site, "", false, Kind.ASYNC,
                    asynchronous));
        }
        // the calls the errors must hit where any caller's may (the asynchronous cache's): its loads' hops and source.
        // The others hit only calls with the work's method on their stack (within)
        return scenarios.stream().map(scenario -> Arguments.of(scenario, switch (scenario.kind() == Kind.ASYNC
                ? scenario.site() : Site.BEFORE_STORE_CALL) {
            case HOP, HOP_NO_THREAD -> List.of("execute from InternalDistributedAsyncLoadingCache#get via",
                    "execute from InternalDistributedAsyncLoadingCache#getAll via");
            case SOURCE -> List.of("source from InternalCore#outsideCaffeine via InternalCore#asyncPerKey");
            default -> List.<String>of();
        }));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    @Covers(operations = Operation.HEARTBEAT, seams = {Seam.STORE_CALL, Seam.EXECUTOR_HOP, Seam.MESSAGE},
            faults = Fault.ERROR)
    @Covers(operations = {Operation.MAINTENANCE, Operation.RENEWAL, Operation.LOAD, Operation.BULK_LOAD},
            seams = Seam.EXECUTOR_HOP, faults = Fault.ERROR)
    @Covers(operations = {Operation.RESUME, Operation.START_WITHOUT_STORE}, seams = {Seam.STORE_CALL,
            Seam.EXECUTOR_HOP}, faults = Fault.ERROR)
    @Covers(operations = Operation.POLL, seams = {Seam.EXECUTOR_HOP, Seam.MESSAGE}, faults = Fault.ERROR)
    @Covers(operations = Operation.ASYNC, seams = {Seam.STORE_CALL, Seam.MESSAGE, Seam.CAFFEINE_CALLBACK},
            faults = Fault.ERROR)
    void an_error_at_each_call_of_the_work(Scenario scenario, List<String> hitting) {
        Set<String> calls = new TreeSet<>();
        Set<String> hits = new TreeSet<>();
        int runs = 0;
        int hit = 0;
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try {
            for (int nth = 1; nth <= MOST_RUNS; nth++) {
                runs++;
                try (World world = new World(scenario)) {
                    world.warmUp();
                    world.errors.arm(scenario.site(), scenario.within(), nth);
                    scenario.activity().accept(world);
                    world.errors.disarm();
                    if (nth == 1) {
                        calls.addAll(world.seen);
                    }
                    hits.addAll(world.errors.hit());
                    if (!world.errors.thrown()) {
                        break;
                    }
                    hit++;
                    world.check(nth);
                }
            }
        } finally {
            System.setErr(original);
        }
        System.out.printf("%s: %d runs, %d with an error, hitting %s%n", scenario, runs, hit, hits);
        assertThat(hit).as("calls of the site by the work, of: " + String.join("\n", calls)).isPositive();
        assertThat(runs).as("a site reached without end").isLessThan(MOST_RUNS);
        for (String call : hitting) {
            assertThat(hits).as("the calls the errors hit").anyMatch(found -> found.contains(call));
        }
    }

    // A lost row (evicted, no tombstone) and a lost history (a gap, or what the feed or the polls missed while
    // down, the store intact) in the background work and the asynchronous cache. After each, the same checks as after
    // an Error: synchronized again, a write reaching the holder, no reservation left, every future complete. The
    // explorer covers the API's operations (InternalExplorationTest)
    static Stream<Scenario> lostRowsAndHistories() {
        String keyHash = new InternalHasher<String>(null).wrap(KEY).hash();
        return Stream.of(
                // the heartbeat's own row evicted: the beats go on, no silence taken for one
                new Scenario("heartbeat, its row lost", StoreProfile.POSTGRESQL, Site.BEFORE_STORE_CALL, "-", false,
                        Kind.PLAIN, world -> {
                    world.database.evict("#heartbeat");
                    world.advance(Duration.ofMinutes(2));
                }),
                // the key's row evicted while the holder renews it by reads
                new Scenario("renewal, the row lost", StoreProfile.POSTGRESQL, Site.BEFORE_STORE_CALL, "-", false,
                        Kind.PLAIN, world -> {
                    for (int i = 0; i < 15; i++) {
                        if (i == 4) {
                            world.database.evict(keyHash);
                        }
                        world.two.read(world);
                        world.advance(Duration.ofMinutes(1));
                    }
                }),
                // the key's row evicted, then written again (perhaps below its lost version)
                new Scenario("poll, the row lost", StoreProfile.JDBC, Site.BEFORE_STORE_CALL, "-", false, Kind.PLAIN,
                        world -> {
                    world.database.evict(keyHash);
                    world.advance(Duration.ofSeconds(5));
                    world.one.put("v2");
                    world.advance(Duration.ofSeconds(5));
                    assertThat(world.two.read(world)).as("the write after the loss reached the holder")
                            .isEqualTo("v2");
                }),
                new Scenario("asynchronous, the row lost", StoreProfile.POSTGRESQL, Site.BEFORE_STORE_CALL, "-", false,
                        Kind.ASYNC, world -> {
                    world.database.evict(keyHash);
                    world.advance(Duration.ofSeconds(5));
                    world.one.put("v2");
                    world.advance(Duration.ofSeconds(5));
                    assertThat(world.two.read(world)).as("the write after the loss reached the holder")
                            .isEqualTo("v2");
                }),
                // the messages not delivered lost and a gap reported, the beats going on
                new Scenario("heartbeat, the history lost", StoreProfile.POSTGRESQL, Site.BEFORE_STORE_CALL, "-",
                        false, Kind.PLAIN, world -> {
                    world.database.pauseDelivery();
                    world.one.put("v2");
                    world.advance(Duration.ofSeconds(1));
                    world.database.gap();
                    world.database.resumeDelivery();
                    world.advance(Duration.ofMinutes(2));
                    assertThat(world.two.read(world)).as("the write whose message was lost, after the gap")
                            .isEqualTo("v2");
                }),
                // the feed lost, written meanwhile, resumed without what it missed
                new Scenario("resume, the history lost", StoreProfile.POSTGRESQL, Site.BEFORE_STORE_CALL, "-", false,
                        Kind.PLAIN, world -> {
                    world.database.interruptSubscriptions();
                    world.advance(Duration.ofSeconds(1));
                    world.one.put("v2");
                    world.advance(Duration.ofSeconds(5));
                    world.database.resumeSubscriptions(false);
                    world.advance(Duration.ofMinutes(1));
                    assertThat(world.two.read(world)).as("the write made while the feed was lost").isEqualTo("v2");
                }),
                // the polls failing past the tombstones' retention while the key is removed: its delete unseen by any
                // poll, which reports delivery lost
                new Scenario("poll, the history lost", StoreProfile.JDBC, Site.BEFORE_STORE_CALL, "-", false,
                        Kind.PLAIN, world -> {
                    world.database.setPollsFailing(true);
                    world.advance(Duration.ofSeconds(2));
                    world.one.invalidate();
                    world.advance(InternalMaintenance.TOMBSTONE_RETENTION.plusMinutes(2));
                    world.database.setPollsFailing(false);
                    world.advance(Duration.ofMinutes(1));
                    assertThat(world.two.read(world)).as("the removal no poll reported").isNull();
                }),
                // started without its store, written to by the other meanwhile: what it loaded from the source is
                // checked once it connects
                new Scenario("start without the store, the history lost", StoreProfile.POSTGRESQL,
                        Site.BEFORE_STORE_CALL, "-", false, Kind.WITHOUT_STORE, world -> {
                    world.one.put("v2");
                    world.advance(Duration.ofSeconds(2));
                    world.reachable.set(true);
                    world.advance(Duration.ofMinutes(1));
                    assertThat(world.two.read(world)).as("the write made before the connect").isEqualTo("v2");
                }));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lostRowsAndHistories")
    @Covers(operations = {Operation.ASYNC, Operation.HEARTBEAT, Operation.POLL, Operation.RENEWAL},
            seams = Seam.STORE_STATE, faults = Fault.ROW_LOST)
    @Covers(operations = {Operation.HEARTBEAT, Operation.RESUME, Operation.POLL, Operation.START_WITHOUT_STORE},
            seams = Seam.FEED, faults = Fault.HISTORY_LOST)
    void a_lost_row_or_history_in_the_background(Scenario scenario) {
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try (World world = new World(scenario)) {
            world.warmUp();
            scenario.activity().accept(world);
            world.check(1);
        } finally {
            System.setErr(original);
        }
    }

    // A renewal meeting an Error (InternalRenewals#renew), before or after its call: tried again as after an
    // exception, so that the row a read renewed does not end at its earlier end, early (it ended there, the keys taken
    // lost). Never late either way: a copy is served until its row's confirmed end (InternalExpiry)
    @ParameterizedTest
    @EnumSource(value = Site.class, names = {"BEFORE_STORE_CALL", "AFTER_STORE_CALL"})
    @Covers(operations = Operation.RENEWAL, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void a_renewal_meeting_an_error_is_tried_again(Site site) {
        Scenario scenario = new Scenario("renewal once", StoreProfile.POSTGRESQL, site,
                "InternalCore$RenewalHost#touch", false, Kind.PLAIN, world -> {
        });
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try (World world = new World(scenario)) {
            world.warmUp();
            world.advance(Duration.ofMinutes(5));
            assertThat(world.two.read(world)).as("read: the row renewed by ten minutes").isEqualTo("v1");
            world.errors.arm(scenario.site(), scenario.within(), 1);
            world.advance(Duration.ofMinutes(7));
            assertThat(world.errors.thrown()).as("the renewal met the error").isTrue();
            assertThat(((SyncInstance) world.one).cache().distributedPolicy().store().get(KEY))
                    .as("the row renewed all the same, past its earlier end").isNotNull();
            assertThat(world.two.read(world)).isEqualTo("v1");
        } finally {
            System.setErr(original);
        }
    }

    // one run: two instances on a store, the second the one checked (it holds the key when the first writes it)
    static final class World implements AutoCloseable {

        final Scenario scenario;
        final SimulatedEnvironment environment = new SimulatedEnvironment(42);
        final Errors errors = new Errors();
        final InMemoryDatabase database;
        final AtomicBoolean reachable;
        final Instance one;
        final Instance two;
        final Set<String> seen = errors.recording();
        // the store's clock behind the simulated time by this much, set back while the instances run (a failover onto
        // a clock behind), and the first instance's wall clock ahead by this much (Kind.AHEAD): InternalClockTest
        final AtomicLong storeBehindMillis = new AtomicLong();
        final AtomicLong aheadMillis = new AtomicLong();

        World(Scenario scenario) {
            this.scenario = scenario;
            environment.inject(errors);
            database = new InMemoryDatabase(() -> (environment.currentTimeMillis() - storeBehindMillis.get()) * 1_000,
                    42, scenario.profile());
            database.simulate(environment.forDatabase());
            reachable = new AtomicBoolean(scenario.kind() != Kind.WITHOUT_STORE);
            if (scenario.kind() == Kind.FEED_CALLS) {
                errors.withFeedCalls();
            }
            one = instance(true);
            two = instance(false);
        }

        void warmUp() {
            one.put("v1");
            advance(Duration.ofSeconds(1));
            two.load();
            advance(Duration.ofSeconds(1));
        }

        void advance(Duration duration) {
            quietly(() -> environment.advance(duration));
        }

        // after the error: the work goes on, a write reaches the other instance, no reservation left
        void check(int nth) {
            advance(Duration.ofMinutes(scenario.kind() == Kind.WITHOUT_STORE ? 6 : 1));
            if (scenario.goesOn()) {
                assertThat(errors.after()).as("run %d: the work's calls after the error", nth).isPositive();
            }
            assertThat(two.core().state()).as("run %d: connected, the feed resumed", nth)
                    .isEqualTo(SynchronizationState.SYNCHRONIZED);
            two.load();
            advance(Duration.ofSeconds(1));
            one.put("final");
            advance(Duration.ofSeconds(5));
            assertThat(two.read(this)).as("run %d: the write reached the other instance", nth).isEqualTo("final");
            advance(Duration.ofSeconds(5));
            assertThat(one.core().reservedKeys()).as("run %d: reservations left", nth).isZero();
            assertThat(two.core().reservedKeys()).as("run %d: reservations left", nth).isZero();
            one.settled(nth);
            two.settled(nth);
        }

        private Instance instance(boolean reached) {
            Adapter<String, String> adapter = InternalCoreTest.offered(settings -> {
                if (reached) {
                    return new InternalCoreTest.DelegatingStore(errors.wrap(database.openStore("cache")));
                }
                // the client's creating the store, a call of it too: the connect's in the background
                List<Store> created = new ArrayList<>();
                errors.creating(() -> {
                    if (!reachable.get()) {
                        throw new StoreException("Connection refused", null, false, true);
                    }
                    created.add(new InternalCoreTest.DelegatingStore(errors.wrap(database.openStore("cache"))));
                });
                return created.get(0);
            });
            DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter)
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withStore(store -> store.expireEverywhereAfter(DistributedExpiry.accessing((key, value) ->
                                    Duration.ofMinutes(10))).withMaximumSize(1_000).withExecutor(environment::hop))
                    .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime))
                    .withEnvironment(reached && scenario.kind() == Kind.AHEAD ? ahead() : environment);
            if (scenario.kind() == Kind.UPDATE) {
                builder.withDistributionMode(DistributionMode.UPDATE);
            }
            if (scenario.kind() == Kind.ASYNC) {
                return new AsyncInstance(builder.buildAsync(key -> {
                    errors.source();
                    return SOURCE_VALUE;
                }), new ArrayList<>());
            }
            return new SyncInstance(builder.build(key -> {
                errors.source();
                return SOURCE_VALUE;
            }));
        }

        // the simulated environment with the wall clock ahead by aheadMillis: the versions the instance proposes
        private InternalEnvironment ahead() {
            return new InternalEnvironment() {
                @Override
                public long nanoTime() {
                    return environment.nanoTime();
                }

                @Override
                public long currentTimeMillis() {
                    return environment.currentTimeMillis() + aheadMillis.get();
                }

                @Override
                public void sleep(Duration duration) throws InterruptedException {
                    environment.sleep(duration);
                }

                @Override
                public ScheduledFuture<?> schedule(Runnable task, Duration delay) {
                    return environment.schedule(task, delay);
                }

                @Override
                public long random(long bound) {
                    return environment.random(bound);
                }

                @Override
                public boolean refusedOnOwnThread(Runnable task) {
                    return environment.refusedOnOwnThread(task);
                }

                @Override
                public void failurePoint(String where) {
                    environment.failurePoint(where);
                }
            };
        }

        @Override
        public void close() {
            one.close();
            two.close();
        }
    }

    interface Instance extends AutoCloseable {

        void put(String value);

        void load();

        void loadAll();

        void invalidate();

        @Nullable String read(World world);

        // what the store holds of the key
        @Nullable String stored();

        // every future it returned is complete
        default void settled(int nth) {
        }

        InternalCore<String, String> core();

        @Override
        void close();
    }

    record SyncInstance(DistributedLoadingCache<String, String> cache) implements Instance {

        @Override
        public void put(String value) {
            quietly(() -> cache.put(KEY, value));
        }

        @Override
        public void load() {
            quietly(() -> cache.get(KEY));
        }

        @Override
        public void loadAll() {
            quietly(() -> cache.getAll(List.of(KEY, "m")));
        }

        @Override
        public void invalidate() {
            quietly(() -> cache.invalidate(KEY));
        }

        @Override
        public @Nullable String read(World world) {
            return cache.getIfPresent(KEY);
        }

        @Override
        public @Nullable String stored() {
            StoredValue<String> stored = cache.distributedPolicy().store().get(KEY);
            return stored == null ? null : stored.value();
        }

        @Override
        public InternalCore<String, String> core() {
            return ((InternalDistributedLoadingCache<String, String>) cache).core;
        }

        @Override
        public void close() {
            cache.close();
        }
    }

    record AsyncInstance(DistributedAsyncLoadingCache<String, String> cache, List<CompletableFuture<?>> futures)
            implements Instance {

        @Override
        public void put(String value) {
            quietly(() -> cache.put(KEY, CompletableFuture.completedFuture(value)));
        }

        @Override
        public void load() {
            quietly(() -> futures.add(cache.get(KEY)));
        }

        @Override
        public void loadAll() {
            quietly(() -> futures.add(cache.getAll(List.of(KEY, "m"))));
        }

        @Override
        public void invalidate() {
            quietly(() -> cache.synchronous().invalidate(KEY));
        }

        @Override
        public @Nullable String read(World world) {
            CompletableFuture<String> future = cache.getIfPresent(KEY);
            futures.add(future);
            // a second, longer where a hop runs late (InternalSlowCallTest)
            for (int second = 0; second < 600 && (second == 0 || !future.isDone()); second++) {
                world.advance(Duration.ofSeconds(1));
            }
            assertThat(future).as("completed").isDone();
            return future.isCompletedExceptionally() ? null : future.join();
        }

        @Override
        public @Nullable String stored() {
            StoredValue<String> stored = cache.synchronous().distributedPolicy().store().get(KEY);
            return stored == null ? null : stored.value();
        }

        @Override
        public void settled(int nth) {
            assertThat(futures).as("run %d: every future returned completed", nth).allMatch(CompletableFuture::isDone);
        }

        @Override
        public InternalCore<String, String> core() {
            return ((InternalDistributedAsyncLoadingCache<String, String>) cache).core;
        }

        @Override
        public void close() {
            cache.close();
        }
    }

    // a step that may meet the error: what matters is what comes after it
    @SuppressWarnings("java:S1181") // the Error is what the test throws
    static void quietly(Runnable step) {
        try {
            step.run();
        } catch (RuntimeException | Error e) {
            if (e instanceof AssertionError assertion) {
                throw assertion;
            }
        }
    }

}
