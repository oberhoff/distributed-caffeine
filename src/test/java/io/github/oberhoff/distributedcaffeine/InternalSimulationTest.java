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
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.LogCapture;
import io.github.oberhoff.distributedcaffeine.testing.ScanOnlyStore;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The core on simulated time (VISION.md, "Deterministic simulation", B): {@link SimulatedEnvironment} and the cache's
 * executor direct, so that the paths waiting for time run at the production defaults (polls every second, the
 * heartbeat every 10 s, the polls' grace of about five minutes) in milliseconds, and what depends on randomness repeats
 * with the seed.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
class InternalSimulationTest {

    private static final long SEED = 42;
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int index = closeables.size() - 1; index >= 0; index--) {
            closeables.get(index).close();
        }
    }

    // a cache on the database's table, at the defaults but for its bounds, on simulated time
    private DistributedCache<String, String> cache(InMemoryDatabase database, SimulatedEnvironment environment) {
        return cache(settings -> database.openStore("cache"), environment);
    }

    private DistributedCache<String, String> cache(Adapter<String, String> adapter,
                                                   SimulatedEnvironment environment) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withExecutor(Runnable::run))
                // Caffeine on the simulation too: its executor direct, its clock (L1's expiry) the environment's
                .withCaffeine(caffeine -> caffeine.recordStats().executor(Runnable::run)
                        .ticker(environment::nanoTime))
                .withEnvironment(environment)
                .build();
        closeables.add(cache);
        return cache;
    }

    // polled by the core, as MariaDB and MySQL are; the store's clock (microseconds) from the environment's wall clock,
    // so that ages move with the simulated time
    private static InMemoryDatabase polledDatabase(SimulatedEnvironment environment) {
        return database(environment, StoreProfile.JDBC, SEED);
    }

    // its time and its deliveries on the simulation too
    private static InMemoryDatabase database(SimulatedEnvironment environment, StoreProfile profile, long seed) {
        InMemoryDatabase database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000, seed, profile);
        database.simulate(environment.forDatabase());
        return database;
    }

    // a store polled by the core down for minutes: DEGRADED at once (its polls fail), the delivery lost past the
    // grace, a hit served throughout; back, the cache resumes, and a write elsewhere reaches it again. Real time:
    // the six minutes of the outage would take six minutes
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.POLL, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    @Covers(operations = Operation.POLL, seams = Seam.FEED, faults = Fault.LOSS)
    void a_polled_cache_rides_out_an_outage_of_minutes_at_the_production_defaults() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = polledDatabase(environment);
        DistributedCache<String, String> writer = cache(database, environment);
        DistributedCache<String, String> holder = cache(database, environment);
        writer.put("k", "before");
        environment.advance(Duration.ofSeconds(2));
        assertThat(holder.getIfPresent("k")).isEqualTo("before");
        assertThat(holder.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);

        database.setDown(true);
        environment.advance(Duration.ofSeconds(2));
        assertThat(holder.distributedPolicy().synchronizationState()).as("its polls failing")
                .isEqualTo(SynchronizationState.DEGRADED);
        assertThat(holder.distributedStats().interruptionCount()).as("within the grace").isZero();
        environment.advance(Duration.ofMinutes(6));
        assertThat(holder.distributedStats().interruptionCount()).as("its delivery lost past the grace")
                .isPositive();
        assertThat(holder.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
        assertThat(holder.policy().getIfPresentQuietly("k")).as("still held").isEqualTo("before");

        database.setDown(false);
        environment.advance(Duration.ofMinutes(1));
        assertThat(holder.distributedPolicy().synchronizationState()).as("resumed")
                .isEqualTo(SynchronizationState.SYNCHRONIZED);
        assertThat(holder.distributedStats().gapCount()).as("the resume a gap").isPositive();
        writer.put("k", "after");
        environment.advance(Duration.ofSeconds(2));
        assertThat(holder.getIfPresent("k")).isEqualTo("after");
    }

    // three calls failing in a row open the store guard: calls are refused, also once the store answers again, until
    // its suspension of a second has passed; then a probe goes through and closes it. Real time: the second waited
    @Test
    @SuppressWarnings("resource") // the cache closed after the test
    @Covers(operations = {Operation.READ, Operation.WRITE}, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void the_store_guard_refuses_calls_for_its_suspension_then_lets_a_probe_through() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = polledDatabase(environment);
        DistributedCache<String, String> cache = cache(database, environment);
        cache.put("k", "v");

        DistributedPolicy.Store<String, String> store = cache.distributedPolicy().store();
        database.setDown(true);
        for (int call = 0; call < InternalStoreGuard.THRESHOLD; call++) {
            assertThatThrownBy(() -> store.get("k")).isInstanceOf(StoreException.class);
        }
        database.setDown(false);
        assertThat(cache.distributedStats().guardOpenCount()).isEqualTo(1);
        assertThatThrownBy(() -> store.get("k")).as("refused while suspended")
                .isInstanceOf(StoreException.class).hasMessageContaining("refused");
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);

        environment.advance(Duration.ofNanos(InternalStoreGuard.SUSPENSION_NANOS));
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).as("the probe")
                .isEqualTo("v");
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    // a feed that stops delivering without a word (a scan answering nothing while writes are made): the heartbeat
    // misses its own beat, the held values are no longer trusted (each access checks its version against the store,
    // so a write elsewhere meanwhile is not served stale), and once the feed delivers again the cache resumes with a
    // gap. Real time: the heartbeat's 10 s, twice
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.LOSS)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.LOST)
    void the_heartbeat_finds_a_silent_feed_and_nothing_stale_is_served_meanwhile() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = polledDatabase(environment);
        AtomicBoolean silent = new AtomicBoolean();
        // the holder's feed goes silent, not the writer's
        DistributedCache<String, String> holder = cache(settings -> new ScanOnlyStore(database.openFeed("cache")) {
            @Override
            protected List<Change> scanned(List<Change> changes) {
                return silent.get() ? List.of() : changes;
            }
        }, environment);
        DistributedCache<String, String> writer = cache(database, environment);
        writer.put("k", "before");
        environment.advance(Duration.ofSeconds(2));
        assertThat(holder.getIfPresent("k")).isEqualTo("before");

        silent.set(true);
        writer.put("k", "while silent");
        environment.advance(Duration.ofSeconds(30));
        assertThat(holder.distributedStats().interruptionCount()).as("silenced").isPositive();
        assertThat(holder.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
        assertThat(holder.getIfPresent("k")).as("checked against the store, not served stale")
                .isEqualTo("while silent");

        silent.set(false);
        environment.advance(Duration.ofSeconds(30));
        assertThat(holder.distributedPolicy().synchronizationState()).as("delivering again")
                .isEqualTo(SynchronizationState.SYNCHRONIZED);
        assertThat(holder.distributedStats().gapCount()).isPositive();
    }

    // the same silence, while the holder's writes fail and its reads still answer (a connection left on a node that
    // takes no writes): its beats fail too, so no beat can be missed, and nothing else of the holder writes. A feed
    // whose health cannot be proven is not trusted either: within the heartbeat's two intervals, its held values are
    // checked against the store, and a write elsewhere meanwhile is not served stale (VISION.md, "Open work", the Redis
    // Sentinel item: a started cache serving a value its store had lost for a minute)
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.LOSS)
    void a_silent_feed_is_found_also_while_the_beats_fail() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = polledDatabase(environment);
        AtomicBoolean silent = new AtomicBoolean();
        DistributedCache<String, String> holder = cache(settings -> new ScanOnlyStore(database.openFeed("cache")) {
            @Override
            protected List<Change> scanned(List<Change> changes) {
                return silent.get() ? List.of() : changes;
            }

            @Override
            public WriteResult write(Collection<Write> writes) {
                if (silent.get()) {
                    throw new StoreException("writes refused here", null, false, true);
                }
                return super.write(writes);
            }
        }, environment);
        DistributedCache<String, String> writer = cache(database, environment);
        writer.put("k", "before");
        environment.advance(Duration.ofSeconds(2));
        assertThat(holder.getIfPresent("k")).isEqualTo("before");

        silent.set(true);
        writer.put("k", "while silent");
        environment.advance(Duration.ofSeconds(30));

        assertThat(holder.getIfPresent("k")).as("checked against the store, not served stale")
                .isEqualTo("while silent");
        assertThat(holder.distributedPolicy().synchronizationState()).as("not in step, as it cannot tell")
                .isNotEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    // two writable primaries (VISION.md, "Open work", Robustness, the heartbeat's exact versions): the holder's
    // commands reach the one the writer shares, its reader the other, modeled by what reaches it there: none of this
    // side's writes, only the beats of the instances there, at larger versions than this side's. And a peer's beat
    // stored ahead before each of the holder's, so that every first beat is refused: it is sent once more above the
    // stored one, which it must not count on (it may be the other side's). Within the heartbeat's two intervals the holder
    // finds its feed silent, and the write it missed is not served stale
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_STATE, faults = Fault.SPLIT)
    void with_two_writable_primaries_the_beats_of_the_other_one_do_not_hide_a_silent_feed() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        // a feed of its own and versions proposed by the core, applied only above the stored one: the stores with a
        // feed built in assign their versions, so that a beat is never refused there; an adapter of another store may
        // not (the polled ones keep "or larger", InternalHeartbeat)
        InMemoryDatabase database = database(environment, new StoreProfile("conditional with a feed",
                StoreProfile.Versioning.CONDITIONAL, StoreProfile.Changes.FEED, StoreProfile.JDBC.clock(),
                Duration.ZERO, true, StoreProfile.Batch.ATOMIC, false, false, false, false), SEED);
        AtomicBoolean split = new AtomicBoolean();
        AtomicInteger refused = new AtomicInteger();
        DistributedCache<String, String> holder = cache(settings -> new InternalCoreTest.DelegatingStore(
                database.openStore("cache")) {
            private final Store peer = database.openStore("cache");
            // the simulated instant of the last beat: a second write at the same instant is the beat sent again
            private long lastBeat = -1;

            @Override
            public WriteResult write(Collection<Write> writes) {
                Write first = writes.iterator().next();
                if (writes.size() == 1 && InternalHeartbeat.HASH.equals(first.hash())
                        && environment.nanoTime() != lastBeat) {
                    lastBeat = environment.nanoTime();
                    peer.write(List.of(Write.tombstone(InternalHeartbeat.HASH, first.version() + 1_000_000)));
                    WriteResult result = super.write(writes);
                    if (result.isRefused(first)) {
                        refused.incrementAndGet();
                    }
                    return result;
                }
                return super.write(writes);
            }

            @Override
            public ChangeSubscription subscribe(ChangeListener listener) {
                return super.subscribe(new ChangeListener() {
                    @Override
                    public void onChanges(List<Change> changes) {
                        listener.onChanges(!split.get() ? changes : changes.stream()
                                .filter(change -> InternalHeartbeat.HASH.equals(change.hash()))
                                .map(change -> new Change(change.kind(), change.hash(), change.version() + 1))
                                .toList());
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
        }, environment);
        DistributedCache<String, String> writer = cache(database, environment);
        writer.put("k", "before");
        environment.advance(Duration.ofSeconds(30));
        assertThat(holder.getIfPresent("k")).isEqualTo("before");
        assertThat(refused).as("first beats refused").hasValueGreaterThan(1);
        assertThat(holder.distributedStats().silenceCount()).as("refused beats sent again, echoed").isZero();

        split.set(true);
        writer.put("k", "on this side");
        environment.advance(Duration.ofSeconds(30));

        assertThat(holder.distributedStats().silenceCount()).as("silenced").isPositive();
        assertThat(holder.getIfPresent("k")).as("checked against the store, not served stale")
                .isEqualTo("on this side");
    }

    // a store with a feed of its own, delivering late and twice at random: under one seed, every run sees the same
    // messages at the same simulated instants, so what the holder holds at each step repeats exactly (the goal: a
    // failure replayed from its seed)
    @Test
    void the_same_seed_replays_the_same_run_on_a_feed_with_faults() {
        List<String> first = trace(SEED);
        List<String> second = trace(SEED);

        assertThat(second).isEqualTo(first);
        assertThat(first).as("the holder saw writes arrive, late and in between").contains("v99")
                .contains("absent");
        assertThat(trace(SEED + 1)).as("another seed, another run").isNotEqualTo(first);
    }

    // what the holder holds of the key just written, after a step of random simulated time, for 100 writes
    private List<String> trace(long seed) {
        SimulatedEnvironment environment = new SimulatedEnvironment(seed);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, seed);
        database.setDeliveryDelay(Duration.ofMillis(50));
        database.setDuplicateProbability(0.2);
        Random steps = new Random(seed);
        List<String> trace = new ArrayList<>();
        try (DistributedCache<String, String> writer = cache(database, environment);
             DistributedCache<String, String> holder = cache(database, environment)) {
            for (int write = 0; write < 100; write++) {
                String key = "k" + write % 5;
                holder.getIfPresent(key);
                writer.put(key, "v" + write);
                environment.advance(Duration.ofMillis(steps.nextInt(60)));
                trace.add(String.valueOf(holder.policy().getIfPresentQuietly(key) == null ? "absent"
                        : holder.policy().getIfPresentQuietly(key)));
            }
            environment.advance(Duration.ofSeconds(1));
            trace.add(String.valueOf(holder.getIfPresent("k4")));
            trace.add(holder.distributedStats().toString());
        }
        return trace;
    }

    // invalidateAll on a store whose clock counts in milliseconds: the call waits out the allowance (simulated), so a
    // put after it is stamped after the control row; and an instance that applied the message distrusts what it
    // installed within the allowance afterwards (a write there could carry the control row's time and be hidden): once
    // the allowance has passed, its next read checks the held value against the store. Real time: a millisecond, too
    // short to place a write within
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.INVALIDATE_ALL, seams = Seam.CLOCK, faults = Fault.STORE_CLOCK_BEHIND)
    void invalidate_all_waits_out_the_clock_allowance_and_distrusts_what_was_installed_within_it() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.MONGODB, SEED);
        Duration allowance = StoreProfile.MONGODB.clockAllowance();
        DistributedCache<String, String> writer = cache(database, environment);
        DistributedCache<String, String> holder = cache(database, environment);

        long before = environment.nanoTime();
        writer.invalidateAll();
        assertThat(Duration.ofNanos(environment.nanoTime() - before)).as("waited out")
                .isGreaterThanOrEqualTo(allowance);
        environment.advance(Duration.ZERO); // the message applied by the holder, no time passing
        holder.put("k", "within the allowance");
        assertThat(holder.getIfPresent("k")).isEqualTo("within the allowance");
        long revalidated = holder.distributedStats().revalidatedCount();

        environment.advance(allowance);
        assertThat(holder.getIfPresent("k")).isEqualTo("within the allowance");
        assertThat(holder.distributedStats().revalidatedCount()).as("checked once the allowance passed")
                .isGreaterThan(revalidated);
    }

    // the maximum age (an hour) passing: the holder's copy expires in L1 (Caffeine on the simulated clock), maintenance
    // expires the row in the store and announces it, and a read finds nothing. Real time: an hour
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = {Operation.MAINTENANCE, Operation.READ})
    void a_value_expires_everywhere_at_the_maximum_age() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> writer = cache(database, environment);
        DistributedCache<String, String> holder = cache(database, environment);
        writer.put("k", "v");
        environment.advance(Duration.ofSeconds(1));
        assertThat(holder.getIfPresent("k")).isEqualTo("v");

        environment.advance(Duration.ofMinutes(50));
        assertThat(holder.policy().getIfPresentQuietly("k")).as("held before the maximum age").isEqualTo("v");
        environment.advance(Duration.ofMinutes(20));
        assertThat(holder.policy().getIfPresentQuietly("k")).as("expired in L1").isNull();
        assertThat(holder.distributedPolicy().store().get("k")).as("expired in the store").isNull();
        assertThat(holder.getIfPresent("k")).isNull();
        // announced by maintenance (the copy itself expired in L1 first, so none was dropped by the message)
        assertThat(holder.distributedStats().expiredMessageCount()).as("expired by maintenance").isPositive();
    }

    // a failover onto a server whose clock is ahead while a copy is held: its row then ends earlier on the real clock
    // than the copy counts. The failover is told as a gap, and the read checking the copy caps it to its row's end as
    // read now, so that it ends with its row, before the maintenance has expired and announced it (never late). Found
    // 2026-12-21 with the fault STORE_CLOCK_AHEAD: the copy, kept whole for its version, was served for half an hour
    // past its row's end. Real time: half an hour
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = {Operation.REVALIDATION, Operation.READ}, seams = Seam.CLOCK,
            faults = Fault.STORE_CLOCK_AHEAD)
    void a_copy_ends_with_its_row_after_a_failover_onto_a_clock_ahead() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> writer = cache(database, environment);
        DistributedCache<String, String> holder = cache(database, environment);
        writer.put("k", "v");
        environment.advance(Duration.ofSeconds(1));
        assertThat(holder.getIfPresent("k")).isEqualTo("v");
        environment.advance(Duration.ofMinutes(10));

        // the row's end, an hour after its write by the store's clock, now 30 minutes after it by the real one
        database.stepClockForward(Duration.ofMinutes(30));
        database.failover(Duration.ofMillis(1));
        environment.advance(Duration.ofMinutes(1));
        assertThat(holder.distributedStats().gapCount()).as("the failover told").isPositive();
        assertThat(holder.getIfPresent("k")).as("the row still live, the copy checked").isEqualTo("v");
        // the row ends at minute 30 of the real clock (written at 0, an hour by the store's, 30 minutes ahead); the
        // copy, kept whole, at minute 60
        environment.advance(Duration.ofMinutes(20));

        assertThat(holder.policy().getIfPresentQuietly("k")).as("held past its row's end").isNull();
        assertThat(holder.getIfPresent("k")).isNull();
    }

    // the same, the copy checked by the read itself: the gap's batch check failing (two reads refused, the batch's and
    // its retry's), the copy is still unchecked when the holder reads it, and the read's own check caps it
    // (InternalCore#confirmOrDrop). Real time: half an hour
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = {Operation.REVALIDATION, Operation.READ}, seams = Seam.CLOCK,
            faults = Fault.STORE_CLOCK_AHEAD)
    void a_copy_checked_by_a_read_ends_with_its_row_after_a_failover_onto_a_clock_ahead() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> writer = cache(database, environment);
        DistributedCache<String, String> holder = cache(database, environment);
        writer.put("k", "v");
        environment.advance(Duration.ofSeconds(1));
        assertThat(holder.getIfPresent("k")).isEqualTo("v");
        environment.advance(Duration.ofMinutes(10));

        database.stepClockForward(Duration.ofMinutes(30));
        database.failover(Duration.ofMillis(1));
        database.failNextReads(2);
        environment.advance(Duration.ofMillis(1));
        assertThat(holder.distributedStats().gapCount()).as("the failover told").isPositive();
        assertThat(holder.distributedStats().revalidatedCount()).as("the gap's check failed").isZero();
        assertThat(holder.getIfPresent("k")).as("the row still live, the copy checked").isEqualTo("v");
        environment.advance(Duration.ofMinutes(20));

        assertThat(holder.policy().getIfPresentQuietly("k")).as("held past its row's end").isNull();
        assertThat(holder.getIfPresent("k")).isNull();
    }

    // the clock's random node and the wall clock from the environment: the same seed proposes the same versions
    @Test
    void the_same_seed_proposes_the_same_versions() {
        InternalVersion first = new InternalVersion(new SimulatedEnvironment(SEED), ignored -> {
        });
        InternalVersion second = new InternalVersion(new SimulatedEnvironment(SEED), ignored -> {
        });
        InternalVersion other = new InternalVersion(new SimulatedEnvironment(SEED + 1), ignored -> {
        });

        long version = first.fresh();
        assertThat(second.fresh()).isEqualTo(version);
        assertThat(other.fresh()).as("the node differs with the seed").isNotEqualTo(version);
    }

    // a cache started without its store for an hour (VISION.md, "Starting without the store"): its connect backs off
    // to one attempt every 30 s (about 130 in the hour, not thousands), warns every 5 minutes, and connects within
    // one backoff once the store answers. Real time: an hour
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_cache_started_without_its_store_backs_off_warns_every_few_minutes_and_connects_once_it_answers() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.MONGODB, SEED);
        AtomicBoolean reachable = new AtomicBoolean();
        AtomicInteger attempts = new AtomicInteger();
        Adapter<String, String> adapter = settings -> {
            attempts.incrementAndGet();
            if (!reachable.get()) {
                throw new StoreException("Connection refused", null, false, true);
            }
            return database.openStore("cache");
        };
        try (LogCapture log = new LogCapture();
             DistributedCache<String, String> cache = cache(adapter, environment)) {
            environment.advance(Duration.ofHours(1));

            assertThat(attempts.get()).as("backed off to one attempt every 30 s").isBetween(100, 160);
            assertThat(log.count("The store has still not been available")).as("every 5 minutes").isBetween(10, 13);
            assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);

            reachable.set(true);
            environment.advance(Duration.ofSeconds(40));
            assertThat(cache.distributedPolicy().synchronizationState()).as("connected within one backoff")
                    .isEqualTo(SynchronizationState.SYNCHRONIZED);
            cache.put("k", "v");
            assertThat(cache.getIfPresent("k")).isEqualTo("v");
        }
    }

    // a close while a connect runs (the cache closed by the application as its store came back): the store the
    // connect created is closed, not left open behind a closed cache
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE)
    void a_store_connected_after_the_cache_was_closed_is_closed_again() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.MONGODB, SEED);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        List<DistributedCache<String, String>> built = new ArrayList<>();
        Adapter<String, String> adapter = settings -> {
            if (calls.incrementAndGet() == 1) {
                throw new StoreException("Connection refused", null, false, true);
            }
            built.get(0).close(); // closed while this connect runs
            return new InternalCoreTest.DelegatingStore(database.openStore("cache")) {
                @Override
                public void close() {
                    closed.incrementAndGet();
                    super.close();
                }
            };
        };
        built.add(cache(adapter, environment));
        environment.advance(Duration.ofSeconds(5));

        assertThat(calls.get()).as("one connect after the build").isEqualTo(2);
        assertThat(closed.get()).as("the store connected after the close").isEqualTo(1);
        assertThat(built.get(0).distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.CLOSED);
    }

    // the polling store touches the keys of a write of unknown outcome again two operation timeouts later (20 s), so
    // that a poll finds them; for an invalidateAll that rewrite gives the control row a new write time, which hid every
    // value written since (found 2026-11-12 by the property test in longer runs; VISION.md, "Fixed: the polling
    // store's touch re-stamped the control row"): the rows written after it are rewritten after it now
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = {Operation.RENEWAL, Operation.INVALIDATE_ALL}, seams = Seam.STORE_CALL,
            faults = Fault.SLOWER_THAN_WINDOW)
    void a_late_touch_of_an_invalidate_all_hides_no_value_written_since() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        // a clock in microseconds, as the profile says: the rows rewritten after the control row are stamped one
        // clock allowance (a microsecond) after it, which a clock in whole milliseconds would not show
        InMemoryDatabase database = new InMemoryDatabase(() -> environment.currentTimeMillis() * 1_000
                + environment.nanoTime() / 1_000 % 1_000, SEED, StoreProfile.JDBC);
        database.simulate(environment.forDatabase());
        DistributedCache<String, String> clearing = cache(database, environment);
        DistributedCache<String, String> writer = cache(database, environment);
        database.failNextWrites(1, true); // committed, reported as of unknown outcome
        assertThatThrownBy(clearing::invalidateAll).isInstanceOfSatisfying(StoreException.class,
                e -> assertThat(e.isOutcomeUnknown()).isTrue());
        environment.advance(Duration.ofSeconds(2));
        writer.put("k", "written after the invalidateAll");

        environment.advance(Duration.ofSeconds(30)); // the touch comes 16 to 24 s after the invalidateAll

        StoredValue<String> stored = writer.distributedPolicy().store().get("k");
        assertThat(stored).as("still in the store").isNotNull();
        assertThat(requireNonNull(stored).value()).isEqualTo("written after the invalidateAll");
        assertThat(clearing.getIfPresent("k")).isEqualTo("written after the invalidateAll");
    }

    // the store's expiry per entry renewed by reads (DistributedExpiry#accessing) at the production scale: a session of
    // 30 minutes without reads, on the simulation, so that the deadlines and margins run in milliseconds
    private DistributedCache<String, String> session(InMemoryDatabase database, SimulatedEnvironment environment,
                                                     UnaryOperator<StoreConfigurer<String, String>> bounds) {
        DistributedExpiry<String, String> idle = DistributedExpiry.accessing((key, value) -> Duration.ofMinutes(30));
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(
                        (Adapter<String, String>) settings -> database.openStore("cache"))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> bounds.apply(store.expireEverywhereAfter(idle)).withExecutor(Runnable::run))
                .withCaffeine(caffeine -> caffeine.recordStats().executor(Runnable::run)
                        .ticker(environment::nanoTime))
                .withEnvironment(environment)
                .build();
        closeables.add(cache);
        return cache;
    }

    // a reply taking its time (300 ms between the store measuring the row's age and the copy's install): the copy
    // counts from when the read was sent, so it ends with its row, not 300 ms after (never late)
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_copy_read_with_a_slow_answer_ends_with_its_row() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        AtomicBoolean slow = new AtomicBoolean();
        DistributedCache<String, String> writer = secondLong(database, environment, store -> store);
        DistributedCache<String, String> reader = secondLong(database, environment,
                store -> new InternalCoreTest.DelegatingStore(store) {
                    @Override
                    public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
                        Map<String, Row> rows = super.read(hashes, maxAge);
                        if (slow.get()) {
                            try {
                                environment.sleep(Duration.ofMillis(300)); // the answer on its way
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return rows;
                    }
                });
        writer.put("k", "v");
        environment.advance(Duration.ofMillis(100));
        slow.set(true);
        assertThat(reader.getIfPresent("k")).as("read 100 ms after the write, answered 300 ms later").isEqualTo("v");
        slow.set(false);
        environment.advance(Duration.ofMillis(700));

        assertThat(writer.distributedPolicy().store().get("k")).as("ended in the store a second after its write")
                .isNull();
        assertThat(reader.policy().getIfPresentQuietly("k")).as("the copy with it, not 300 ms later").isNull();
    }

    // a value valid for a second after its write, on a store wrapped as given
    private DistributedCache<String, String> secondLong(InMemoryDatabase database, SimulatedEnvironment environment,
                                                        UnaryOperator<Store> wrapped) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(
                        (Adapter<String, String>) settings -> wrapped.apply(database.openStore("cache")))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfter(DistributedExpiry.writing((key, value) ->
                        Duration.ofSeconds(1))).withExecutor(Runnable::run))
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(environment::nanoTime))
                .withEnvironment(environment)
                .build();
        closeables.add(cache);
        return cache;
    }

    // a failover losing a renewal (the touch undone, the row back at its earlier end): the instance that renewed hears
    // of it as a gap, and its check caps the copy to the row's end, so that it ends with its row as on every other
    // instance, never late (found reasoning about the "never late" invariant, InternalPropertyTest#served)
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.RENEWAL, seams = Seam.STORE_STATE, faults = Fault.FAILOVER_LOSING_WRITES)
    void a_renewal_lost_in_a_failover_ends_the_copy_with_its_row() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> reader = session(database, environment, UnaryOperator.identity());
        DistributedCache<String, String> other = session(database, environment, UnaryOperator.identity());
        reader.put("session", "s");
        environment.advance(Duration.ofMinutes(20));
        assertThat(reader.getIfPresent("session")).as("read: the copy until minute 50").isEqualTo("s");
        // renewed about a minute before minute 30 (the margin), to minute 50
        environment.advance(Duration.ofMinutes(9).plusSeconds(10));
        assertThat(reader.distributedStats().renewedCount()).as("renewed").isEqualTo(1);

        // the last 20 seconds lost, the touch with them
        database.failover(Duration.ofSeconds(20));
        environment.advance(Duration.ofSeconds(10));
        // looked at quietly: a read would extend it again, and renew it before minute 30
        assertThat(reader.policy().getIfPresentQuietly("session")).as("before minute 30 still held").isEqualTo("s");
        environment.advance(Duration.ofMinutes(1));

        assertThat(other.distributedPolicy().store().get("session")).as("ended in the store at minute 30").isNull();
        assertThat(reader.policy().getIfPresentQuietly("session")).as("the reader's copy with it").isNull();
        assertThat(reader.getIfPresent("session")).isNull();
    }

    // reads on one instance every ten minutes keep the session valid on every instance for an hour, renewed once per
    // timeout at most, not per read; without reads it ends thirty minutes after the last one, everywhere
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.RENEWAL)
    void a_session_read_on_one_instance_stays_valid_everywhere_and_ends_thirty_minutes_after_the_last_read() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> reader = session(database, environment, UnaryOperator.identity());
        DistributedCache<String, String> other = session(database, environment, UnaryOperator.identity());
        reader.put("session", "s");
        for (int minute = 10; minute <= 60; minute += 10) {
            environment.advance(Duration.ofMinutes(10));
            assertThat(reader.getIfPresent("session")).as("read at minute " + minute).isEqualTo("s");
        }
        assertThat(other.distributedPolicy().store().get("session")).as("valid everywhere after an hour")
                .isNotNull();
        long renewed = reader.distributedStats().renewedCount();
        assertThat(renewed).as("renewed, but not per read").isBetween(1L, 3L);

        environment.advance(Duration.ofMinutes(29));
        assertThat(other.distributedPolicy().store().get("session")).as("a minute before its end").isNotNull();
        environment.advance(Duration.ofMinutes(2));
        assertThat(other.distributedPolicy().store().get("session")).as("thirty minutes after the last read")
                .isNull();
        assertThat(reader.policy().getIfPresentQuietly("session")).as("the reader's copy too").isNull();
    }

    // the fixed expiry everywhere as the outer bound: reads keep the session alive until two hours after its write,
    // not longer, as a renewal leaves the write time
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.RENEWAL)
    void the_outer_bound_ends_a_session_however_often_it_is_read() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> reader = session(database, environment,
                store -> store.expireEverywhereAfterWrite(Duration.ofHours(2)));
        reader.put("session", "s");
        for (int minute = 10; minute < 120; minute += 10) {
            environment.advance(Duration.ofMinutes(10));
            assertThat(reader.getIfPresent("session")).as("read at minute " + minute).isEqualTo("s");
        }
        environment.advance(Duration.ofMinutes(11));

        assertThat(reader.distributedPolicy().store().get("session")).as("two hours after its write").isNull();
        assertThat(reader.getIfPresent("session")).isNull();
    }

    // a renewal failing (the store down at its deadline): counted, and the copy ends with its row, not at its read
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = Operation.RENEWAL, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_failed_renewal_ends_the_copy_with_its_row() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> reader = session(database, environment, UnaryOperator.identity());
        reader.put("session", "s");
        environment.advance(Duration.ofMinutes(20));
        assertThat(reader.getIfPresent("session")).as("read: extended to minute fifty").isEqualTo("s");

        database.setDown(true);
        environment.advance(Duration.ofMinutes(9).plusSeconds(30));
        assertThat(reader.distributedStats().renewalFailedCount()).as("due a margin before minute thirty")
                .isPositive();
        database.setDown(false);
        environment.advance(Duration.ofMinutes(1));

        assertThat(reader.policy().getIfPresentQuietly("session")).as("ended with its row at minute thirty").isNull();
        assertThat(reader.distributedPolicy().store().get("session")).isNull();
    }

    // a renewal refused because the row was written elsewhere (InternalRenewals#confirm): the store tells only how many
    // renewals applied, so the versions are read, and a copy whose row no longer counts at its version falls back to
    // its row's time. Without distribution no message replaces the copy, so without the check it would be served until
    // its read's time, twenty minutes past its row
    @Test
    @SuppressWarnings("resource") // the caches closed after the test
    @Covers(operations = {Operation.RENEWAL, Operation.WRITE})
    void a_renewal_refused_by_a_write_elsewhere_ends_the_copy_with_its_row_without_distribution() {
        SimulatedEnvironment environment = new SimulatedEnvironment(SEED);
        InMemoryDatabase database = database(environment, StoreProfile.REDIS, SEED);
        DistributedCache<String, String> reader = unannounced(database, environment);
        DistributedCache<String, String> writer = unannounced(database, environment);
        reader.put("session", "first");
        environment.advance(Duration.ofMinutes(20));
        assertThat(reader.getIfPresent("session")).as("read: extended to minute fifty").isEqualTo("first");
        environment.advance(Duration.ofMinutes(5));
        writer.put("session", "second");

        // the renewal due a margin before minute thirty, refused: the row has the writer's version now
        environment.advance(Duration.ofMinutes(4).plusSeconds(30));
        assertThat(reader.distributedStats().renewalRefusedCount()).as("refused by the write elsewhere")
                .isPositive();
        assertThat(reader.policy().getIfPresentQuietly("session")).as("unheard of, until its row's time")
                .isEqualTo("first");
        environment.advance(Duration.ofMinutes(1));

        assertThat(reader.policy().getIfPresentQuietly("session")).as("ended with its row at minute thirty, not at "
                + "fifty").isNull();
        assertThat(reader.getIfPresent("session")).as("read again from the store").isEqualTo("second");
    }

    // a session of thirty minutes without reads (DistributedExpiry#accessing), without distribution: no instance hears
    // of another's writes
    private DistributedCache<String, String> unannounced(InMemoryDatabase database, SimulatedEnvironment environment) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(
                        (Adapter<String, String>) settings -> database.openStore("cache"))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE)
                .withStore(store -> store.expireEverywhereAfter(DistributedExpiry.accessing((key, value) ->
                        Duration.ofMinutes(30))).withExecutor(Runnable::run))
                .withCaffeine(caffeine -> caffeine.recordStats().executor(Runnable::run).ticker(environment::nanoTime))
                .withEnvironment(environment)
                .build();
        closeables.add(cache);
        return cache;
    }
}
