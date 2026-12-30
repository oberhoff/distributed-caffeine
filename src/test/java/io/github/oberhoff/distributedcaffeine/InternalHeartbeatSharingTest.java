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
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.ScanOnlyStore;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The heartbeat shared by the instances of a cache, and the reserved rows read together for the caches of an instance
 * (VISION.md, "One beat per cache", "Reserved rows read together"), on simulated time: how many beats and reads
 * several instances and caches make, and that a feed gone silent is noticed in time, however it went, whoever beats.
 * {@link InternalHeartbeatTest} tests the rules of one instance.
 *
 * @author Andreas Oberhoff
 */
@Timeout(120)
class InternalHeartbeatSharingTest {

    private static final Duration INTERVAL = StoreConfigurer.DEFAULT_HEARTBEAT_INTERVAL;
    // within which a silent feed must be noticed: what the pruning grace relies on (DistributedCaffeine#pruneGrace)
    private static final Duration NOTICED = INTERVAL.multipliedBy(4);
    private static final int SEEDS = 60;

    // how an instance is cut off
    private enum Cut {
        // nothing arrives, its commands still answer
        SILENT,
        // nothing arrives, and its writes are refused (a connection left on a node taking no writes)
        SILENT_WRITES_REFUSED,
        // nothing arrives, and none of its commands on the heartbeat's row answers
        SILENT_COMMANDS_FAIL,
        // its reader follows another primary, whose instances beat on: their beats arrive, no change does
        OTHER_PRIMARY
    }

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int index = closeables.size() - 1; index >= 0; index--) {
            closeables.get(index).close();
        }
    }

    // one instance's store, counting what the heartbeat and the maintenance make of it, and cut off on demand
    private static final class Instance extends InternalCoreTest.DelegatingStore {

        private int beats;
        private int looksAtBeats;
        private int looksAtMaintenance;
        private Cut cut;
        private ChangeListener listener;

        private Instance(Store delegate) {
            super(delegate);
        }

        // a beat of the other primary, as its reader hears it
        private void hearFromTheOtherPrimary(long version) {
            if (cut == Cut.OTHER_PRIMARY) {
                listener.onChanges(List.of(new Change(Change.Kind.INVALIDATED, InternalHeartbeat.HASH, version)));
            }
        }

        @Override
        public WriteResult write(Collection<Write> writes) {
            if (cut == Cut.SILENT_WRITES_REFUSED) {
                throw new StoreException("writes refused here", null, false, true);
            }
            if (writes.stream().anyMatch(write -> InternalHeartbeat.HASH.equals(write.hash()))) {
                if (cut == Cut.SILENT_COMMANDS_FAIL) {
                    throw new StoreException("no answer", null, true, true);
                }
                beats++;
            }
            return super.write(writes);
        }

        @Override
        public ReservedRows readReserved(String hash, Collection<String> discriminators) {
            if (InternalHeartbeat.HASH.equals(hash)) {
                if (cut == Cut.SILENT_COMMANDS_FAIL) {
                    throw new StoreException("no answer", null, true, true);
                }
                looksAtBeats++;
            } else {
                looksAtMaintenance++;
            }
            return super.readReserved(hash, discriminators);
        }

        @Override
        public ChangeSubscription subscribe(ChangeListener given) {
            listener = given;
            return super.subscribe(new ChangeListener() {
                @Override
                public void onChanges(List<Change> changes) {
                    if (cut == null) {
                        given.onChanges(changes);
                    }
                }

                @Override
                public void onGap() {
                    given.onGap();
                }

                @Override
                public void onLost(Throwable cause) {
                    given.onLost(cause);
                }
            });
        }
    }

    private static InMemoryDatabase database(SimulatedEnvironment environment, StoreProfile profile, long seed) {
        InMemoryDatabase database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000, seed, profile);
        database.simulate(environment.forDatabase());
        return database;
    }

    private DistributedCache<String, String> cache(Store store, SimulatedEnvironment environment) {
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(settings -> store)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(builder -> builder.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withExecutor(Runnable::run))
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime))
                .withEnvironment(environment)
                .build();
        closeables.add(cache);
        return cache;
    }

    private Map<Instance, DistributedCache<String, String>> instances(int count, InMemoryDatabase database,
                                                                      SimulatedEnvironment environment) {
        Map<Instance, DistributedCache<String, String>> instances = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            Instance store = new Instance(database.openStore("cache"));
            instances.put(store, cache(store, environment));
        }
        return instances;
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void any_number_of_instances_beat_about_once_per_interval_together() {
        SimulatedEnvironment environment = new SimulatedEnvironment(1);
        Map<Instance, DistributedCache<String, String>> instances =
                instances(20, database(environment, StoreProfile.POSTGRESQL, 1), environment);
        environment.advance(INTERVAL.multipliedBy(3)); // joined: each has beaten once
        assertThat(instances.keySet()).allMatch(store -> store.beats >= 1);
        instances.keySet().forEach(store -> {
            store.beats = 0;
            store.looksAtBeats = 0;
        });

        environment.advance(INTERVAL.multipliedBy(60));

        int beats = instances.keySet().stream().mapToInt(store -> store.beats).sum();
        // the first of the jittered waits is due, at 0.8 of the interval at the earliest
        assertThat(beats).isBetween(50, 80);
        // each instance looks once per interval at most
        assertThat(instances.keySet()).allMatch(store -> store.looksAtBeats <= 76);
        assertThat(instances.values()).allMatch(cache -> cache.distributedStats().silenceCount() == 0
                && cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void polled_instances_share_the_beats_and_look_at_none() {
        SimulatedEnvironment environment = new SimulatedEnvironment(1);
        InMemoryDatabase database = database(environment, StoreProfile.JDBC, 1);
        List<Integer> beats = new ArrayList<>();
        List<DistributedCache<String, String>> caches = new ArrayList<>();
        int[] looks = {0};
        for (int i = 0; i < 10; i++) {
            Store store = new ScanOnlyStore(database.openFeed("cache")) {
                @Override
                public WriteResult write(Collection<Write> writes) {
                    if (writes.stream().anyMatch(write -> InternalHeartbeat.HASH.equals(write.hash()))) {
                        beats.add(1);
                    }
                    return super.write(writes);
                }

                @Override
                public ReservedRows readReserved(String hash, Collection<String> discriminators) {
                    looks[0] += InternalHeartbeat.HASH.equals(hash) ? 1 : 0;
                    return super.readReserved(hash, discriminators);
                }
            };
            caches.add(cache(store, environment));
        }
        environment.advance(INTERVAL.multipliedBy(3));
        beats.clear();

        environment.advance(INTERVAL.multipliedBy(60));

        // a beat is heard at the next poll, up to 1.2 s later: those due meanwhile beat too
        assertThat(beats).hasSizeBetween(50, 300);
        assertThat(looks[0]).as("polled where the commands write").isZero();
        assertThat(caches).allMatch(cache -> cache.distributedStats().silenceCount() == 0);
    }

    // whoever beats may leave at any moment: the next one hears nothing and beats itself, and no feed is taken for
    // silent
    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void an_instance_leaving_costs_the_others_a_wait_and_no_proof() {
        for (int seed = 0; seed < SEEDS; seed++) {
            SimulatedEnvironment environment = new SimulatedEnvironment(seed);
            Map<Instance, DistributedCache<String, String>> instances =
                    instances(4, database(environment, StoreProfile.POSTGRESQL, seed), environment);
            List<Instance> left = new ArrayList<>(instances.keySet());
            environment.advance(INTERVAL.multipliedBy(3));
            while (left.size() > 1) {
                // the one that beat last
                Map<Instance, Integer> before = new LinkedHashMap<>();
                left.forEach(store -> before.put(store, store.beats));
                Instance last = null;
                while (last == null) {
                    environment.advance(Duration.ofMillis(100));
                    last = left.stream().filter(store -> store.beats > before.get(store)).findFirst().orElse(null);
                }
                instances.get(last).close();
                left.remove(last);
                int beats = left.stream().mapToInt(store -> store.beats).sum();
                environment.advance(INTERVAL.multipliedBy(2));
                assertThat(left.stream().mapToInt(store -> store.beats).sum()).as("seed %d", seed)
                        .isGreaterThan(beats);
                assertThat(left).as("seed %d", seed).allMatch(store ->
                        instances.get(store).distributedStats().silenceCount() == 0);
            }
        }
    }

    // an instance cut off notices it before the store removes the first row it missed, however and at whatever moment
    // it was cut off and whoever beats for it until then. The change it missed is not served stale, and the others go
    // on undisturbed
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.LOSS)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.LOST)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_STATE, faults = Fault.SPLIT)
    void an_instance_cut_off_notices_in_time_while_the_others_beat_on() {
        for (Cut cut : Cut.values()) {
            for (int seed = 0; seed < SEEDS; seed++) {
                String run = cut + ", seed " + seed;
                Random random = new Random(seed);
                SimulatedEnvironment environment = new SimulatedEnvironment(seed);
                InMemoryDatabase database = database(environment, StoreProfile.POSTGRESQL, seed);
                Map<Instance, DistributedCache<String, String>> instances = instances(3, database, environment);
                Instance holder = instances.keySet().iterator().next();
                DistributedCache<String, String> held = instances.get(holder);
                List<Instance> others = instances.keySet().stream().filter(store -> store != holder).toList();
                instances.get(others.get(0)).put("k", "before");
                environment.advance(Duration.ofSeconds(30 + random.nextInt(30)).plusMillis(random.nextInt(1_000)));
                assertThat(held.getIfPresent("k")).as(run).isEqualTo("before");

                holder.cut = cut;
                instances.get(others.get(0)).put("k", "after");
                // the other primary's beats: at versions of their own, larger or smaller than this one's
                long there = newest(database) + (random.nextBoolean() ? 1L << 30 : -500);
                Duration passed = Duration.ZERO;
                Duration sinceBeat = Duration.ZERO;
                while (held.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED) {
                    assertThat(passed).as(run).isLessThan(NOTICED);
                    environment.advance(Duration.ofMillis(100));
                    passed = passed.plusMillis(100);
                    sinceBeat = sinceBeat.plusMillis(100);
                    if (sinceBeat.compareTo(Duration.ofSeconds(9)) >= 0) {
                        holder.hearFromTheOtherPrimary(++there);
                        sinceBeat = Duration.ZERO;
                    }
                }

                assertThat(held.getIfPresent("k")).as(run).isEqualTo("after");
                assertThat(others).as(run).allMatch(store ->
                        instances.get(store).distributedStats().silenceCount() == 0);

                holder.cut = null;
                environment.advance(Duration.ofMinutes(2));
                assertThat(held.distributedPolicy().synchronizationState()).as(run)
                        .isEqualTo(SynchronizationState.SYNCHRONIZED);
                instances.values().forEach(DistributedCache::close);
            }
        }
    }

    // a beat heard and not found in the store: the instance beats itself at that moment, not at its next turn, which
    // may be most of an interval away
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_STATE, faults = Fault.SPLIT)
    @SuppressWarnings("resource") // the stores are closed with their caches
    void a_beat_heard_and_not_stored_is_answered_by_an_own_one_at_once() {
        for (int seed = 0; seed < SEEDS; seed++) {
            SimulatedEnvironment environment = new SimulatedEnvironment(seed);
            Map<Instance, DistributedCache<String, String>> instances =
                    instances(2, database(environment, StoreProfile.POSTGRESQL, seed), environment);
            Instance holder = instances.keySet().iterator().next();
            environment.advance(INTERVAL.multipliedBy(3));
            holder.cut = Cut.OTHER_PRIMARY;
            holder.hearFromTheOtherPrimary(Long.MAX_VALUE >> 2);
            int looks = holder.looksAtBeats;
            int beats = holder.beats;

            while (holder.looksAtBeats == looks && holder.beats == beats) {
                environment.advance(Duration.ofMillis(10));
            }

            assertThat(holder.beats).as("seed %d", seed).isGreaterThan(beats);
            instances.values().forEach(DistributedCache::close);
        }
    }

    private static long newest(InMemoryDatabase database) {
        try (Store store = database.openStore("cache")) {
            Row row = store.read(List.of(InternalHeartbeat.HASH), Write.MAX_EXPIRY).get(InternalHeartbeat.HASH);
            return row == null ? 0 : row.version();
        }
    }

    // the caches of one instance on one table: one read per interval for the beats of all, and one per interval for
    // their maintenance, each cache judging its own row
    @Test
    @Covers(operations = {Operation.HEARTBEAT, Operation.MAINTENANCE})
    void the_caches_of_an_instance_read_their_reserved_rows_together() {
        SimulatedEnvironment environment = new SimulatedEnvironment(1);
        InMemoryDatabase database = database(environment, StoreProfile.POSTGRESQL, 1);
        int caches = 30;
        List<List<Instance>> clients = new ArrayList<>();
        List<DistributedCache<String, String>> all = new ArrayList<>();
        for (int client = 0; client < 2; client++) {
            Object identity = new Object();
            List<Instance> stores = new ArrayList<>();
            for (int i = 0; i < caches; i++) {
                Instance store = new Instance(database.openStore("cache " + i, identity));
                stores.add(store);
                all.add(cache(store, environment));
            }
            clients.add(stores);
        }
        environment.advance(Duration.ofMinutes(5));
        clients.forEach(stores -> stores.forEach(store -> {
            store.looksAtBeats = 0;
            store.looksAtMaintenance = 0;
        }));

        environment.advance(Duration.ofMinutes(10));

        for (List<Instance> stores : clients) {
            assertThat(stores.stream().mapToInt(store -> store.looksAtBeats).sum())
                    .as("looks at the beats").isBetween(45, 76);
            assertThat(stores.stream().mapToInt(store -> store.looksAtMaintenance).sum())
                    .as("looks at the maintenance").isBetween(8, 13);
        }
        assertThat(all).allMatch(cache -> cache.distributedStats().silenceCount() == 0);

        // the caches leave one after the other: the ones left are looked after as before, down to the last
        for (int i = 0; i < caches - 1; i++) {
            all.get(i).close();
        }
        Instance last = clients.get(0).get(caches - 1);
        last.looksAtMaintenance = 0;
        environment.advance(Duration.ofMinutes(5));
        assertThat(last.looksAtMaintenance).isBetween(4, 7);
    }

    // several instances of one cache in one JVM on one client are handed the same row: the first one due claims the
    // run, and the claim of the next, conditioned on the row read, is refused, so that one maintains for both
    @Test
    @Covers(operations = Operation.MAINTENANCE)
    void instances_of_one_cache_handed_the_same_row_do_not_both_maintain() {
        SimulatedEnvironment environment = new SimulatedEnvironment(1);
        InMemoryDatabase database = database(environment, StoreProfile.POSTGRESQL, 1);
        Object client = new Object();
        int[] runs = {0};
        for (int i = 0; i < 3; i++) {
            cache(new InternalCoreTest.DelegatingStore(database.openStore("cache", client)) {
                @Override
                public int pruneTombstones(Duration retention, int limit) {
                    runs[0]++;
                    return super.pruneTombstones(retention, limit);
                }
            }, environment);
        }

        environment.advance(Duration.ofMinutes(10));

        assertThat(runs[0]).isBetween(8, 13);
    }

    // a round hands out what it read before the turns began: where the store went down since, a row read while it still
    // answered does not close the guard of a cache whose calls fail (the review, 2026-12-30)
    @Test
    @Covers(operations = Operation.MAINTENANCE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_row_read_before_the_store_went_down_does_not_close_a_guard_opened_since() {
        int handed = 0;
        for (int seed = 0; seed < SEEDS; seed++) {
            SimulatedEnvironment environment = new SimulatedEnvironment(seed);
            InMemoryDatabase database = database(environment, StoreProfile.POSTGRESQL, seed);
            // maintains the second cache elsewhere, so that its row is mostly covered here
            cache(database.openStore("second", new Object()), environment);
            Object client = new Object();
            boolean[] down = {false};
            Runnable[] outage = {null};
            cache(new InternalCoreTest.DelegatingStore(database.openStore("first", client)) {
                @Override
                public int pruneTombstones(Duration retention, int limit) {
                    if (outage[0] != null) {
                        outage[0].run();
                    }
                    return super.pruneTombstones(retention, limit);
                }
            }, environment);
            DistributedCache<String, String> second = cache(new InternalCoreTest.DelegatingStore(
                    database.openStore("second", client)) {
                private void answer() {
                    if (down[0]) {
                        throw new StoreException("no answer", null, true, true);
                    }
                }

                @Override
                public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                    answer();
                    return super.read(hashes, maxAge);
                }

                @Override
                public WriteResult write(Collection<Write> writes) {
                    answer();
                    return super.write(writes);
                }

                @Override
                public int expire(Duration maxAge, long version, int limit) {
                    answer();
                    return super.expire(maxAge, version, limit);
                }

                @Override
                public int pruneToSize(long maximumSize, Duration grace, int limit) {
                    answer();
                    return super.pruneToSize(maximumSize, grace, limit);
                }

                @Override
                public int pruneTombstones(Duration retention, int limit) {
                    answer();
                    return super.pruneTombstones(retention, limit);
                }
            }, environment);
            environment.advance(Duration.ofMinutes(5));
            int[] outages = {0};
            // in the turn of the first cache, after the round's read and before the second one's turn
            outage[0] = () -> {
                outage[0] = null;
                down[0] = true;
                for (int i = 0; i < 5; i++) {
                    second.getIfPresent("k" + i);
                }
                outages[0]++;
            };

            while (outages[0] == 0) {
                environment.advance(Duration.ofMillis(100));
            }
            environment.advance(Duration.ofMillis(100));

            handed += outages[0];
            assertThat(second.distributedPolicy().synchronizationState()).as("seed %d", seed)
                    .isEqualTo(SynchronizationState.DEGRADED);
        }
        assertThat(handed).isEqualTo(SEEDS);
    }
}
