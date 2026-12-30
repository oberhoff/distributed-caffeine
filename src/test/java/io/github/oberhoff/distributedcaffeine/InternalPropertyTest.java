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

import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Guarantee;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.spec.AtRest;
import io.github.oberhoff.distributedcaffeine.spec.InstanceHistory;
import io.github.oberhoff.distributedcaffeine.spec.Liveness;
import io.github.oberhoff.distributedcaffeine.spec.Truth;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.ScanOnlyStore;
import io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * The central property test (see the lessons checklist in VISION.md): several instances, writers and loaders running
 * concurrently, latency in every store call, delivery faults, checked phase by phase against three oracles.
 * <p>
 * The <b>source</b> is modeled: a map of the current value per key. Writers change the source and then the cache,
 * one writer per key at a time (a lock per key, as an application serializes its writes to one record); loaders read
 * the source. Values are unique tokens, so a stale one is recognizable.
 * <ul>
 *     <li><b>Freshness</b> (of L2): after each phase, the store holds for every key either no value or the source's
 *     current one. A stale load that slipped past a write (ordering rules 4 and 6) leaves an old token. Allowed: a
 *     token the source held before an {@code invalidateAll}, which a load that read it before and wrote after leaves
 *     behind (the race accepted since 2026-10-28), also one a later write replaced before the {@code invalidateAll}:
 *     maintenance deletes the rows an {@code invalidateAll} hides at once, so that write's row no longer refuses the
 *     load's write on "missing" (found 2026-11-06, InternalInvalidateAllRaceTest).</li>
 *     <li><b>Presence</b> (of L2): a key whose last confirmed write (put, {@code putAll}, compute, replace) was not
 *     invalidated since holds exactly that value in the store. Freshness allows no value, so a write lost or hidden
 *     (by a filter hiding too much) passes it; writes and {@code invalidateAll} never overlap in this model, so the
 *     last confirmed write is well defined. Not asked for in the variant with size pruning.</li>
 *     <li><b>Convergence</b> (of L1): after each phase, once nothing is left to deliver, every instance answers
 *     {@code getIfPresent} with exactly what the store holds. A held value that a message failed to drop, or an
 *     untrusted one that was not checked, answers differently.</li>
 * </ul>
 * Checking after every phase, not only at the end, matters: a later write of the same key heals a divergence
 * (lesson of 0.7.x). Threads interleave freely, so a run is not exactly reproducible; the seed fixes
 * the operations and faults chosen.
 *
 * @author Andreas Oberhoff
 */
@Timeout(120)
public class InternalPropertyTest {

    private static final Duration LONG = Duration.ofHours(1);
    private static final int KEYS = 8;
    // 40 by default, -Dproperty.phases for longer runs: a touch of the polling store comes twice the operation timeout
    // after a write of unknown outcome (20 s), later than most runs of 40 phases last in simulated time
    private static final int PHASES = Integer.getInteger("property.phases", 40);
    // how long the quiet window after each phase lasts in simulated time: several heartbeats and maintenance runs
    private static final Duration QUIET_WINDOW = Duration.ofSeconds(10);
    // the longest a step of the driver may take in simulated time: each of the store calls a load may make (a read, and
    // per attempt a write and a read again) at its longest through the guard (InternalStoreGuard#longestCall); measured
    // 2026-12-15 at most 60 ms, so a step beyond it hung or looped
    private static final Duration LONGEST_STEP = InternalStoreGuard.longestCall(StoreSettings.DEFAULT_OPERATION_TIMEOUT)
            .multipliedBy(1 + 2L * InternalCore.LOAD_ATTEMPTS);
    private static final int OPERATIONS = 6;
    private static final long STORE_LATENCY_NANOS = TimeUnit.MICROSECONDS.toNanos(200);
    private static final long SOURCE_LATENCY_NANOS = TimeUnit.MICROSECONDS.toNanos(300);

    private final Map<String, String> source = new ConcurrentHashMap<>();
    private final ReentrantLock[] locks = new ReentrantLock[KEYS];
    private final AtomicLong tokens = new AtomicLong();
    // what happened, in order, for the report of a violation
    private final java.util.Queue<String> trace = new java.util.concurrent.ConcurrentLinkedQueue<>();
    private final Map<String, String> keysByHash = new ConcurrentHashMap<>();
    // the presence oracle: per key, the value of the last confirmed write since its last invalidation
    private final Map<String, String> confirmed = new ConcurrentHashMap<>();
    // per key, every value the source held before an invalidateAll: a load that read one before it and writes after it
    // leaves it behind, the race accepted (VISION.md, "invalidateAll by the store's time, hidden on
    // read"), also one a write replaced before the invalidateAll (whose row maintenance then deletes, so that it no
    // longer refuses the load's write on "missing"), so the freshness oracle allows them; tokens are unique, and a
    // later write of the key replaces such a value in the store
    private final Map<String, Set<String>> beforeInvalidateAll = new ConcurrentHashMap<>();
    // per key, every value the source held so far
    private final Map<String, Set<String>> sourceHeld = new ConcurrentHashMap<>();
    // the pruning variant: a maximum size below the number of keys and maintenance every few milliseconds, so that
    // size pruning deletes rows silently while the instances work (presence then cannot be asked for); only rows
    // older than its grace (4 s here), so that no poll misses a write and no load's write on "missing" applies over a
    // newer row pruned meanwhile
    private boolean pruning;
    // the local expiries variant: Caffeine's own expireAfterAccess on the populated instance and expireAfterWrite on
    // the asynchronous one, shorter than the store's, so that copies expire locally while the instances work
    private boolean localExpiring;
    // the retrying variant: store calls failing with retryable failures, before the store (refused) or after a write
    // landed (its answer lost), so that the core's retries run under interleaving (found missing by the oracles'
    // coverage, 2026-12-22: no oracle had a store call retried); its own random, so that the other choices of a seed
    // stay as they were
    private boolean retrying;
    private Random failures = new Random(0);
    // whether the operations of a phase run: only their store calls fail, not the checks' (a check's read refused is
    // a miss by design, and would be taken for an instance not converged)
    private volatile boolean operating;
    // the backlog variant: each instance's bound of pending messages lowered from 100,000 to a few, so that its
    // delivery compacts what is pending (the newest message per key and kind) and drops it for a gap where that is
    // still too many, under interleaving (found unreached by the oracles' coverage, 2026-12-22)
    private boolean backlogged;
    // the copies expired locally in that variant, by the eviction listener: proof that the variant expires any
    private final java.util.concurrent.atomic.AtomicInteger expiredLocally = new java.util.concurrent.atomic.AtomicInteger();
    // the ageing variant: a few times per phase, one instance's maximum age set anew (as a configuration service
    // changes it on the instances one after another), so that the instances disagree while they work and expiry
    // removes rows with maintenance every few milliseconds; all at LONG again before the check, the change complete.
    // An expired confirmed write is gone, so presence cannot be asked for
    private boolean ageing;
    private static final Duration[] AGES = {Duration.ofMillis(50), Duration.ofMillis(200), Duration.ofSeconds(1), LONG};
    // the longest age below LONG set in the phase: a row written under it keeps the end it got then, also once every
    // instance is at LONG again, so the check waits it out (found 2026-12-10: rows expired while the check read, the
    // scan and a copy's message then judged against a store that had moved on)
    private Duration shortAgeSet = Duration.ZERO;
    // taken over by agreeOnAge for the check of the phase
    private Duration shortAgeToOutlast = Duration.ZERO;
    // the expiring variant: the maximum age per entry, a duration per value (most short, so that values expire in the
    // store and their copies are capped while the instances work), set anew by every write; maintenance every few
    // milliseconds. Before the check, the short durations have
    // passed: what is left lives an hour, so that nothing expires while the check reads. An expired confirmed write is
    // gone, so presence cannot be asked for
    private boolean expiring;
    // the expiring variant with the store's expiry deciding creation and update (DistributedExpiry): a time per value
    // set on its creation and kept by updates (creating), or set on every write and every read of a copy, the reads
    // renewing the rows (accessing). The same oracles: a value kept by an update, or renewed by reads, must still be
    // the source's in the store and the same on every instance
    private @Nullable String deciding;
    // the most renewals the instances counted at a check (sent, applied or refused), to tell that reads renewed rows
    private final AtomicLong renewals = new AtomicLong();
    private static final Duration[] DURATIONS = {Duration.ofMillis(30), Duration.ofMillis(100), LONG};
    // the variant renewed by reads: a duration the renewals' checks (once a second, InternalRenewals) can renew while
    // it is read, beside the short ones, which run out between two checks
    private static final Duration[] RENEWABLE_DURATIONS = {Duration.ofMillis(30), Duration.ofMillis(100),
            Duration.ofSeconds(3), LONG};
    private static final Duration SHORTEST_PASSED = Duration.ofMillis(150);
    // the local expiries variant's: within a phase's time, so that copies expire locally while it runs
    private static final Duration LOCAL_ACCESS_EXPIRY = Duration.ofMillis(40);
    // the retrying variant's share of store calls failing, before the store and again after a write landed
    private static final double RETRYABLE_FAILURES = 0.1;
    // the backlog variant's bound of pending messages
    private static final int BACKLOG = 2;
    private static final Duration LOCAL_WRITE_EXPIRY = Duration.ofMillis(70);
    // the restarting variant (VISION.md, "Starting without the store"): in some phases the plain instance is closed and
    // built again while it cannot reach the store (a pod restarted during a partial partition), so it starts without
    // it, loading from the source, while the others write; it reaches the store again within the phase or before the
    // check, which then asks of it what it asks of every instance. Without a writer while it starts so, as its writes
    // would fail (refused until connected), leaving the source ahead of the store in this model
    private boolean restarting;
    // the instances that cannot reach the store now, by label (their adapter refuses, retryable, as a store not
    // reached)
    private final Set<String> unreachable = ConcurrentHashMap.newKeySet();
    // the instance restarted without the store in this phase, which writes nothing in it
    private volatile @Nullable DistributedLoadingCache<String, String> writerless;
    // the deterministic mode (VISION.md, "Deterministic simulation"): one thread, simulated time, choices from the
    // seed; null in the threaded mode
    private @Nullable SimulatedEnvironment simulation;
    // the deterministic mode's store, read directly for "never late" (served); the answers found late, reported by the
    // phase's check
    private @Nullable InMemoryDatabase servingDatabase;
    private final List<String> lateAnswers = java.util.Collections.synchronizedList(new ArrayList<>());
    // the specification's checks of every answer (VISION.md, "Specification"): the store's commits, and per instance
    // what it wrote and answered; in the deterministic mode only, where an answer and the copy it came from are one
    // instant
    private @Nullable Truth truth;
    private final java.util.IdentityHashMap<InternalCore<?, ?>, InstanceHistory> histories =
            new java.util.IdentityHashMap<>();
    // how far past its row's own end an answer may come: the store's clock moves a microsecond per reading and counts
    // in milliseconds under some profiles, so that a row's end and a copy's, both right, differ by up to that
    private static final long LATE_TOLERANCE_MICROS = 2_000;
    private Random choices = new Random(0);
    // the deterministic mode's clock faults: per instance, how far its wall clock is off the store's, in milliseconds
    // (drawn from the seed); the store's clock is the simulated one. Within a minute either way the instances'
    // proposals carry the versions; beyond it the store bounds them (the lead, InternalVersion#WARN_AHEAD_MILLIS)
    private static final long[] SKEWS = {0, -20, 20, -2_000, 2_000, -90_000, 90_000};
    private final Map<String, Long> skews = new ConcurrentHashMap<>();
    // the deterministic mode's split (VISION.md, "Open work", Robustness, the heartbeat's exact versions): two writable
    // primaries, the plain instance's commands on the one all instances share, its reader on another. The other one is
    // modeled by what reaches the reader: no write of the own side, only the beats of the instances there: at the very
    // versions of this side's where the store counted them, as both sides count on from the same number (PostgreSQL's
    // sequence, found 2026-12-29), otherwise at larger ones (each beat here seen one version later, another instance's
    // proposal). Held for three heartbeat intervals at their longest after the phase's operations (12 s each: until the
    // next beat, the look at it and the wait for an own one; with 30 s, a run noticed it a second later, 2026-12-30),
    // then ended without a gap, as when the old primary steps down and the reader is moved: the instance must have
    // noticed the silence by then, or what it missed stays
    private volatile boolean split;
    private Random splits = new Random(0);
    // the deterministic mode's failover (VISION.md, "Fault catalog"): the writes of the last milliseconds lost, on a
    // store assigning versions of its own also its sequence set back, so that later writes, an invalidateAll among
    // them, draw versions at or below the lost ones, which the instances heard. What the store lost is taken as lost:
    // the source follows the store (as for reuseVersion), and the oracles ask the instances to agree with it
    private Random failovers = new Random(0);
    // the store's clock stepping forward beyond its allowance (Fault.STORE_CLOCK_AHEAD): on one server, as an NTP step
    // does, or with a failover onto a server ahead. A row then ends earlier on the real clock than the instances
    // counted when they read it, which never late (VISION.md, rule 9) holds them to: checked by served. A random of its
    // own, so that the other faults of a seed stay as they were
    private Random aheads = new Random(0);
    // the limit stated for a step forward on one server (README, Deployment, Clocks; after a failover onto a server
    // ahead the copies are checked, InternalCore#capToRow, and held strictly): until when (simulated nanoTime) a copy
    // may outlive its row's end by the steps since, the rest of the run, and by how much (the steps, in
    // microseconds); and when the updates under an expiry from creation were last checked (takeLaterEnds): those since
    // may end that much later too, where the window reaches into their phase
    private long aheadUntil = Long.MIN_VALUE;
    private long aheadByMicros;
    // the same after a failover onto a server ahead, until its gap has reached the instances (a moment of delivery):
    // until then they cannot know of it
    private static final Duration FAILOVER_HEARD = Duration.ofMillis(100);
    private long failoverAheadUntil = Long.MIN_VALUE;
    private long failoverAheadByMicros;
    private long laterEndsCheckedAt = Long.MIN_VALUE;
    // until when (simulated nanoTime) the store's clock may stand behind a cut-off written before a failover onto a
    // clock behind (see failover): a write confirmed until then may be stamped before it and hidden for good, and its
    // row purged as any hidden row, the miss accepted
    private long behindUntil = Long.MIN_VALUE;
    private final Set<String> confirmedWhileBehind = new HashSet<>();
    private static final Duration SPLIT_HELD = Duration.ofSeconds(37);

    // a backend's event (PropertyBackend#observe) with the keys' hashes named: "WRITTEN|hash|7" as "WRITTEN k3 @7"
    private String named(String event) {
        Matcher payload = PAYLOAD.matcher(event);
        StringBuilder named = new StringBuilder();
        while (payload.find()) {
            String hash = payload.group(2);
            payload.appendReplacement(named, Matcher.quoteReplacement(payload.group(1) + " "
                    + (Store.CONTROL_HASH.equals(hash) ? "ALL" : keysByHash.getOrDefault(hash, "?")) + " @"
                    + payload.group(3)));
        }
        payload.appendTail(named);
        return named.toString();
    }

    private static final Pattern PAYLOAD = Pattern.compile("([A-Z]+)\\|([^|\\s]+)\\|([0-9]+)");

    private void trace(String event) {
        SimulatedEnvironment simulated = simulation;
        trace.add((simulated == null ? System.nanoTime() : simulated.nanoTime()) + " "
                + Thread.currentThread().getName() + " " + event);
    }

    // a wait between operations: real time in the threaded mode, simulated time (deliveries, polls, maintenance running
    // meanwhile) in the deterministic one
    private void idle(Duration duration) {
        SimulatedEnvironment simulated = simulation;
        if (simulated == null) {
            pause(duration.toMillis());
        } else {
            simulated.advance(duration);
        }
    }

    // a latency within an operation: real in the threaded mode, none in the deterministic one (time moving there would
    // run deliveries inside the operation, on its own thread, which real threads never do)
    private void latency(long maxNanos) {
        if (simulation == null) {
            LockSupport.parkNanos(ThreadLocalRandom.current().nextLong(maxNanos));
        }
    }

    {
        for (int i = 0; i < KEYS; i++) {
            locks[i] = new ReentrantLock();
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
    void the_store_stays_fresh_and_every_instance_converges_on_it(long seed) throws Exception {
        assertThat(run(seed, new InMemoryBackend(seed), PHASES)).as("phases checked").isEqualTo(PHASES);
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_stores_without_a_change_feed_polled_by_the_core(long seed) throws Exception {
        assertThat(run(seed, new InMemoryBackend(seed, true), PHASES)).as("phases checked").isEqualTo(PHASES);
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_stores_not_checking_the_basis(long seed) throws Exception {
        InMemoryBackend backend = new InMemoryBackend(seed);
        assertThat(run(seed, backend, PHASES)).as("phases checked").isEqualTo(PHASES);
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_size_pruning_while_the_instances_work_too(long seed) throws Exception {
        pruning = true;
        assertThat(run(seed, new InMemoryBackend(seed), PHASES)).as("phases checked").isEqualTo(PHASES);
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_an_instance_restarted_while_it_cannot_reach_the_store(long seed) throws Exception {
        restarting = true;
        assertThat(run(seed, new InMemoryBackend(seed), PHASES)).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("restarted without the store").anyMatch(event -> event.contains("RESTART"));
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2})
    void with_an_instance_restarted_while_it_cannot_reach_a_polled_store(long seed) throws Exception {
        restarting = true;
        assertThat(run(seed, new InMemoryBackend(seed, true), PHASES)).as("phases checked").isEqualTo(PHASES);
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_the_maximum_age_changing_while_the_instances_work_too(long seed) throws Exception {
        ageing = true;
        assertThat(run(seed, new InMemoryBackend(seed), PHASES)).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_an_expiry_from_creation_while_the_instances_work_too(long seed) throws Exception {
        expiring = true;
        deciding = "creating";
        assertThat(run(seed, new InMemoryBackend(seed), PHASES)).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_an_expiry_renewed_by_reads_while_the_instances_work_too(long seed) throws Exception {
        expiring = true;
        deciding = "accessing";
        assertThat(run(seed, new InMemoryBackend(seed), PHASES)).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
        assertThat(renewals).as("rows renewed by reads").hasPositiveValue();
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4})
    void with_a_maximum_age_per_entry_while_the_instances_work_too(long seed) throws Exception {
        expiring = true;
        assertThat(run(seed, new InMemoryBackend(seed), PHASES)).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
    }

    // the deterministic mode: the same operations, faults and oracles on one thread and simulated time, every choice
    // from the seed, so that a failure replays from its seed alone; fast enough for many seeds. What happens within an
    // operation, between its threads, is InternalInterleavingTest's
    // every store profile in each run, cheap as it is: the threaded mode takes one per run (-Dinmemory.profile). Polled
    // by the core under jdbc's; a gap or an interruption of a feed under the others' (found: on jdbc's alone, the
    // default, no injected gap had a feed to interrupt, and a gap not revalidating went unnoticed)
    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    // what the simulation injects (InMemoryBackend#fault, failover, reuseVersion, split, the instances' skewed clocks)
    // while every operation runs; a cell exists only where its fault happens at its seam, so one declaration serves
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH,
            Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.REFILL,
            Operation.ASYNC, Operation.APPLY_MESSAGE, Operation.REVALIDATION, Operation.HEARTBEAT, Operation.RESUME,
            Operation.POLL})
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH,
            Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.REFILL,
            Operation.ASYNC, Operation.APPLY_MESSAGE, Operation.REVALIDATION, Operation.HEARTBEAT, Operation.RESUME,
            Operation.POLL}, seams = {Seam.MESSAGE, Seam.FEED, Seam.STORE_CALL, Seam.STORE_STATE, Seam.CLOCK},
            faults = {Fault.DUPLICATED, Fault.REORDERED, Fault.GAP, Fault.LOSS, Fault.FAILS, Fault.OUTCOME_UNKNOWN,
            Fault.FAILOVER_LOSING_WRITES, Fault.VERSION_REUSED, Fault.SPLIT, Fault.STORE_CLOCK_BEHIND,
            Fault.STORE_CLOCK_AHEAD, Fault.INSTANCE_CLOCK_AHEAD})
    void deterministically_the_store_stays_fresh_and_every_instance_converges_on_it(String profile, long seed)
            throws Exception {
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.WRITE, Operation.ATOMIC,
            Operation.INVALIDATE, Operation.APPLY_MESSAGE, Operation.MAINTENANCE}, seams = Seam.STORE_STATE,
            faults = Fault.ROW_LOST)
    @Covers(sampled = true, operations = Operation.MAINTENANCE)
    void deterministically_with_size_pruning_while_the_instances_work_too(String profile, long seed) throws Exception {
        pruning = true;
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
    }

    // Caffeine's local expiries under distribution: a copy expired here is read again from the store, never served past
    // its local time nor taken for another instance's (found missing by the configuration check, 2026-12-22: no
    // consistency oracle combined them with distribution)
    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.WRITE, Operation.ATOMIC,
            Operation.INVALIDATE, Operation.APPLY_MESSAGE})
    void deterministically_with_local_expiries_while_the_instances_work_too(String profile, long seed)
            throws Exception {
        localExpiring = true;
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
        assertThat(expiredLocally).as("copies expired locally while the instances worked").hasPositiveValue();
    }

    // the core's retries under interleaving: a call refused is tried again, a write whose answer was lost is repeated
    // where that is safe and finds its own row (InternalRetryTest for each rule on its own)
    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.WRITE, Operation.ATOMIC,
            Operation.INVALIDATE}, seams = Seam.STORE_CALL, faults = {Fault.FAILS, Fault.OUTCOME_UNKNOWN})
    void deterministically_with_store_calls_failing_and_retried_while_the_instances_work_too(String profile, long seed)
            throws Exception {
        retrying = true;
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("answers lost while the instances worked").anyMatch(event -> event.contains("ANSWER LOST"));
    }

    // a cache fallen behind its feed: what is pending compacted to the newest message per key and kind, or dropped for
    // a gap, never an older message applied after a newer one nor a change lost without a revalidation
    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.WRITE, Operation.ATOMIC,
            Operation.INVALIDATE, Operation.APPLY_MESSAGE})
    void deterministically_with_a_backlog_of_messages_while_the_instances_work_too(String profile, long seed)
            throws Exception {
        backlogged = true;
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    void deterministically_with_the_maximum_age_changing_while_the_instances_work_too(String profile, long seed)
            throws Exception {
        ageing = true;
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.WRITE, Operation.ATOMIC,
            Operation.INVALIDATE, Operation.APPLY_MESSAGE, Operation.MAINTENANCE}, seams = Seam.STORE_STATE,
            faults = Fault.ROW_LOST)
    @Covers(sampled = true, operations = Operation.MAINTENANCE)
    void deterministically_with_a_maximum_age_per_entry_while_the_instances_work_too(String profile, long seed)
            throws Exception {
        expiring = true;
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    void deterministically_with_an_expiry_from_creation_while_the_instances_work_too(String profile, long seed)
            throws Exception {
        expiring = true;
        deciding = "creating";
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    @Covers(sampled = true, operations = {Operation.READ, Operation.LOAD, Operation.WRITE, Operation.ATOMIC,
            Operation.INVALIDATE, Operation.APPLY_MESSAGE, Operation.MAINTENANCE}, seams = Seam.STORE_STATE,
            faults = Fault.ROW_LOST)
    @Covers(sampled = true, operations = Operation.MAINTENANCE)
    @Covers(sampled = true, operations = Operation.RENEWAL)
    void deterministically_with_an_expiry_renewed_by_reads_while_the_instances_work_too(String profile, long seed)
            throws Exception {
        expiring = true;
        deciding = "accessing";
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
        assertThat(trace).as("values expired while the instances worked").anyMatch(event -> event.contains("EXPIRED"));
        assertThat(renewals).as("rows renewed by reads").hasPositiveValue();
    }

    @ParameterizedTest(name = "{0}, seed {1}")
    @MethodSource("profilesAndSeeds")
    @Covers(sampled = true, operations = Operation.START_WITHOUT_STORE)
    @Covers(sampled = true, operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void deterministically_with_an_instance_restarted_while_it_cannot_reach_the_store(String profile, long seed)
            throws Exception {
        restarting = true;
        assertThat(runDeterministically(seed, StoreProfile.of(profile))).as("phases checked").isEqualTo(PHASES);
    }

    // a run replayed: the same seed, the same history, event by event (a profile with a feed of its own, its faults
    // and its deliveries)
    @Test
    void a_deterministic_run_replays_from_its_seed() throws Exception {
        InternalPropertyTest first = new InternalPropertyTest();
        InternalPropertyTest second = new InternalPropertyTest();
        first.runDeterministically(7, StoreProfile.REDIS);
        second.runDeterministically(7, StoreProfile.REDIS);

        assertThat(List.copyOf(second.trace)).isEqualTo(List.copyOf(first.trace));
    }

    // 50 seeds per profile by default, -Dproperty.seeds for more
    static Stream<Arguments> profilesAndSeeds() {
        return StoreProfile.names().stream().flatMap(profile -> LongStream.rangeClosed(1,
                Long.getLong("property.seeds", 50)).mapToObj(seed -> Arguments.of(profile, seed)));
    }

    // the store on the simulation, the caches too, then the phases driven by one thread
    int runDeterministically(long seed, StoreProfile profile) throws Exception {
        SimulatedEnvironment simulated = new SimulatedEnvironment(seed);
        simulation = simulated;
        choices = new Random(seed);
        // randoms of their own, so that the other choices of a seed stay as they were
        splits = new Random(~seed * 17);
        failovers = new Random(~seed * 23);
        aheads = new Random(~seed * 29);
        aheadUntil = Long.MIN_VALUE;
        aheadByMicros = 0;
        failoverAheadUntil = Long.MIN_VALUE;
        failoverAheadByMicros = 0;
        laterEndsCheckedAt = Long.MIN_VALUE;
        behindUntil = Long.MIN_VALUE;
        confirmedWhileBehind.clear();
        Random skew = new Random(~seed);
        for (String label : List.of("plain", "populated", "async")) {
            long millis = SKEWS[skew.nextInt(SKEWS.length)];
            skews.put(label, millis);
            trace("CLOCK " + label + " off by " + millis + " ms");
        }
        InMemoryBackend backend = new InMemoryBackend(seed, profile, simulated);
        servingDatabase = backend.database;
        Truth recorded = new Truth();
        backend.database.observeCommits(recorded);
        truth = recorded;
        return run(seed, backend, PHASES);
    }

    /**
     * Runs the test on a backend (public, so that the adapters' tests run it on their stores).
     *
     * @param seed    the seed of the operations and faults
     * @param backend the store
     * @param phases  the number of phases
     * @return the number of phases checked
     * @throws Exception if the test fails
     */
    // the expiring variant renewed by reads (DistributedExpiry#accessing), for the stores' property tests; returns the
    // renewals counted
    public long runRenewingOnRead(long seed, PropertyBackend backend, int phases) throws Exception {
        expiring = true;
        deciding = "accessing";
        int checked = run(seed, backend, phases);
        if (checked != phases) {
            throw new AssertionError(checked + " of " + phases + " phases checked");
        }
        return renewals.get();
    }

    public int run(long seed, PropertyBackend backend, int phases) throws Exception {
        int checked = 0;
        List<AutoCloseable> closeables = new ArrayList<>();
        ExecutorService threads = Executors.newCachedThreadPool();
        try {
            // a plain instance with a small L1 and bulk loads returning an extra key, one with population and negative
            // caching, and an asynchronous one
            for (int key = 0; key < KEYS; key++) {
                keysByHash.put(new InternalHasher<String>(null).wrap(key(key)).hash(), key(key));
            }
            backend.observe(event -> trace(named(event)));
            // a small L1 in the threaded mode only: Caffeine's admission breaks ties with ThreadLocalRandom, seeded
            // per JVM and thread and not settable, so its evictions would differ between two deterministic runs of one
            // seed (found: the replay failed about one run in four); the threaded mode keeps evicting
            DistributedLoadingCache<String, String> plain = plain(backend);
            DistributedCaffeine<String, String> populatedBuilder = builder(backend, "populated")
                    .withDistributionMode(DistributionMode.UPDATE)
                    .withNegativeCaching(Duration.ofMinutes(1));
            DistributedCaffeine<String, String> asyncBuilder = builder(backend, "async");
            if (localExpiring) {
                RemovalListener<String, String> counting = (key, value, cause) -> {
                    if (cause == RemovalCause.EXPIRED) {
                        expiredLocally.incrementAndGet();
                    }
                };
                populatedBuilder.withCaffeine(caffeine -> caffeine.expireAfterAccess(LOCAL_ACCESS_EXPIRY)
                        .evictionListener(counting));
                asyncBuilder.withCaffeine(caffeine -> caffeine.expireAfterWrite(LOCAL_WRITE_EXPIRY)
                        .evictionListener(counting));
            }
            DistributedLoadingCache<String, String> populated = populatedBuilder.build(new SourceLoader());
            DistributedAsyncLoadingCache<String, String> async = asyncBuilder.buildAsync(new SourceLoader());
            closeables.add(plain);
            closeables.add(populated);
            closeables.add(async);
            List<DistributedLoadingCache<String, String>> instances = new ArrayList<>(
                    List.of(plain, populated, async.synchronous()));

            Random random = new Random(seed);
            // a random of its own, so that the other variants' choices of a seed stay as they were
            Random restarts = new Random(~seed * 31);
            failures = new Random(~seed * 17);
            for (int phase = 0; phase < phases; phase++) {
                SimulatedEnvironment simulated = simulation;
                writerless = null;
                if (restarting && restarts.nextDouble() < 0.3) {
                    restartWithoutStore(backend, instances, closeables);
                }
                if (simulated != null) {
                    runPhase(random, backend, instances, async, simulated);
                    agreeOnAge(instances);
                    reachAgain();
                    backend.heal();
                    if (split) {
                        simulated.advance(SPLIT_HELD);
                        split = false;
                        trace("FAULT split ends, no gap");
                        relaxHistories(false);
                    }
                    awaitQuiescence(backend, instances, simulated);
                    if (expiring) {
                        idle(SHORTEST_PASSED);
                        awaitQuiescence(backend, instances, simulated);
                    }
                    if (outlastShortAges()) {
                        awaitQuiescence(backend, instances, simulated);
                    }
                    check(seed, phase, instances);
                    if (phase == phases - 1) {
                        quietWindow(seed, phase, backend, instances, simulated);
                    }
                    checked++;
                    continue;
                }
                List<Future<?>> running = new ArrayList<>();
                for (DistributedLoadingCache<String, String> cache : instances) {
                    long writerSeed = random.nextLong();
                    long loaderSeed = random.nextLong();
                    if (!Objects.equals(cache, writerless)) {
                        running.add(threads.submit(() -> write(cache, new Random(writerSeed))));
                    }
                    running.add(threads.submit(() -> load(cache, async, new Random(loaderSeed))));
                }
                if (writerless != null && restarts.nextBoolean()) {
                    long after = restarts.nextInt(30);
                    running.add(threads.submit(() -> {
                        pause(after);
                        reachAgain();
                    }));
                }
                long faultSeed = random.nextLong();
                running.add(threads.submit(() -> backend.fault(new Random(faultSeed), this::trace)));
                if (ageing) {
                    long ageSeed = random.nextLong();
                    running.add(threads.submit(() -> age(instances, new Random(ageSeed))));
                }
                for (Future<?> future : running) {
                    future.get(30, TimeUnit.SECONDS);
                }
                agreeOnAge(instances);
                reachAgain();
                backend.heal();
                awaitQuiescence(backend, instances);
                if (expiring) {
                    idle(SHORTEST_PASSED);
                    awaitQuiescence(backend, instances);
                }
                if (outlastShortAges()) {
                    awaitQuiescence(backend, instances);
                }
                check(seed, phase, instances);
                checked++;
            }
            if ("accessing".equals(deciding) && simulation == null) {
                readUntilRenewed(instances.get(1));
            }
        } finally {
            threads.shutdownNow();
            backend.heal();
            for (AutoCloseable closeable : closeables) {
                closeable.close();
            }
            backend.close();
        }
        return checked;
    }

    // the variant renewed by reads, threaded: a row of the renewable duration read until a renewal is counted, so that
    // "rows renewed by reads" does not hang on the phases' timing. A renewal is due at half the row's duration
    // (InternalRenewals), and the phases write their few keys so often that a row is mostly renewed by its next write
    // first (found: PostgreSQL, seed 1, no renewal in 25 phases)
    private void readUntilRenewed(DistributedLoadingCache<String, String> cache) {
        Duration renewable = Duration.ofSeconds(3);
        int index = List.of(RENEWABLE_DURATIONS).indexOf(renewable);
        String value = "renewable";
        for (int suffix = 0; Math.floorMod(value.hashCode(), RENEWABLE_DURATIONS.length) != index; suffix++) {
            value = "renewable-" + suffix;
        }
        String key = "renewed by reads";
        cache.put(key, value);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (cache.distributedStats().renewedCount() == 0 && System.nanoTime() < deadline) {
            cache.getIfPresent(key);
            pause(100);
        }
        renewals.accumulateAndGet(cache.distributedStats().renewedCount(), Math::max);
    }

    // a plain instance with a small L1 and bulk loads returning an extra key
    private DistributedLoadingCache<String, String> plain(PropertyBackend backend) {
        return builder(backend, "plain")
                .withCaffeine(caffeine -> caffeine.maximumSize(simulation == null ? 4 : KEYS * 2))
                .build(new BulkSourceLoader());
    }

    // the restarting variant: the plain instance closed and built again while it cannot reach the store
    private void restartWithoutStore(PropertyBackend backend, List<DistributedLoadingCache<String, String>> instances,
                                     List<AutoCloseable> closeables) {
        trace("RESTART plain without the store");
        instances.get(0).close();
        unreachable.add("plain");
        DistributedLoadingCache<String, String> restarted = plain(backend);
        closeables.add(restarted);
        instances.set(0, restarted);
        writerless = restarted;
    }

    // the store reachable again for every instance (within a phase, or before its check at the latest)
    private void reachAgain() {
        if (!unreachable.isEmpty()) {
            trace("REACHABLE again");
            unreachable.clear();
        }
    }

    private DistributedCaffeine<String, String> builder(PropertyBackend backend, String label) {
        Adapter<String, String> adapter = settings -> {
            if (unreachable.contains(label)) {
                throw new StoreException(label + " cannot reach the store", null, false, true);
            }
            Store opened = backend.open(settings);
            LatencyStore slowed = new LatencyStore(opened, label);
            if (simulation != null && "plain".equals(label) && opened instanceof ChangeFeed) {
                return new SplitStore(slowed);
            }
            // without a change feed: offered as storage and scan only, so that the core polls it
            return opened instanceof ChangeScan scan && !(opened instanceof ChangeFeed)
                    ? new PolledStore(slowed, scan, label) : slowed;
        };
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter);
        SimulatedEnvironment simulated = simulation;
        if (simulated != null) {
            // everything on the simulation: Caffeine's executor direct, Caffeine's clock the simulated. The core's store
            // executor runs a task at once or defers it by a time up to 2 ms, chosen from the seed, so that both orders
            // of a hop and what follows it come up: at once, a task is done before its caller attaches the next step
            // (as a fast thread finishes first); deferred, what it does (a load's steps, a refresh, a release)
            // interleaves with deliveries and other instances' work. Always at once (Runnable::run, before
            // 2026-12-14), no message could arrive between two steps of an operation: a refresh completing before
            // Caffeine had put its future into L1, an invalidation meanwhile lost, was out of reach here and found
            // only by nightlies on slow runners
            builder.withEnvironment(new SkewedEnvironment(simulated, skews.getOrDefault(label, 0L),
                            backlogged ? BACKLOG : InternalDelivery.MAXIMUM_PENDING))
                    .withStore(store -> store.withExecutor(task -> atOnceOrLater(simulated, task)))
                    .withCaffeine(caffeine -> caffeine.executor(Runnable::run).ticker(simulated::nanoTime));
        }
        if (deciding != null) {
            builder.withCaffeine(CaffeineConfigurer::recordStats);
        }
        return builder
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> (expiring ? store.expireEverywhereAfter(distributedExpiry())
                        : store.expireEverywhereAfterWrite(LONG))
                        .withMaximumSize(pruning ? KEYS / 2 : 1_000)
                        .withMaintenanceInterval(pruning || ageing || expiring ? Duration.ofMillis(5)
                                : Duration.ofMinutes(1))
                        .withPollInterval(Duration.ofMillis(10)));
    }

    // the expiring variant's store expiry: by writing, unless a deciding one is asked for
    private DistributedExpiry<String, String> distributedExpiry() {
        if ("creating".equals(deciding)) {
            return DistributedExpiry.creating((key, value) -> ageOf(value));
        }
        if ("accessing".equals(deciding)) {
            return DistributedExpiry.accessing((key, value) -> RENEWABLE_DURATIONS[Math.floorMod(value.hashCode(),
                    RENEWABLE_DURATIONS.length)]);
        }
        return DistributedExpiry.writing((key, value) -> ageOf(value));
    }

    // the expiring variant's maximum age per entry: a duration per value, from its token
    private static Duration ageOf(String value) {
        return DURATIONS[Math.floorMod(value.hashCode(), DURATIONS.length)];
    }

    // the ageing variant's changes in the threaded mode, between the operations
    private void age(List<DistributedLoadingCache<String, String>> instances, Random random) {
        for (int change = 0; change < 3; change++) {
            ageOnce(instances, random);
            idle(Duration.ofMillis(random.nextInt(20)));
        }
    }

    private void ageOnce(List<DistributedLoadingCache<String, String>> instances, Random random) {
        int instance = random.nextInt(instances.size());
        Duration age = AGES[random.nextInt(AGES.length)];
        trace("AGE instance " + instance + " " + age);
        if (age.compareTo(LONG) < 0) {
            synchronized (this) {
                shortAgeSet = shortAgeSet.compareTo(age) < 0 ? age : shortAgeSet;
            }
        }
        instances.get(instance).distributedPolicy().store().expireEverywhereAfterWrite().orElseThrow()
                .setExpiresAfter(age);
    }

    // the change reached every instance: the same maximum age everywhere before the check, long enough that nothing
    // expires while it runs
    private void agreeOnAge(List<DistributedLoadingCache<String, String>> instances) {
        if (ageing) {
            synchronized (this) {
                shortAgeToOutlast = shortAgeSet;
                shortAgeSet = Duration.ZERO;
            }
            trace("AGE all " + LONG);
            for (DistributedLoadingCache<String, String> instance : instances) {
                instance.distributedPolicy().store().expireEverywhereAfterWrite().orElseThrow().setExpiresAfter(LONG);
            }
        }
    }

    // the rows written under a short age of the phase expired before the check (their maintenance runs every few
    // milliseconds), with a margin for the store's clock; true if there was anything to wait for
    private boolean outlastShortAges() {
        Duration outlast;
        synchronized (this) {
            outlast = shortAgeToOutlast;
            shortAgeToOutlast = Duration.ZERO;
        }
        if (outlast.isZero()) {
            return false;
        }
        idle(outlast.plusMillis(50));
        return true;
    }

    // writers: the source first, then the cache, under the key's lock; a failed cache call is retried, as an
    // application would, so that the cache ends where the source is

    private void write(DistributedLoadingCache<String, String> cache, Random random) {
        for (int i = 0; i < OPERATIONS; i++) {
            writeOnce(cache, random);
        }
    }

    // one operation of a writer
    private void writeOnce(DistributedLoadingCache<String, String> cache, Random random) {
        int key = random.nextInt(KEYS);
        double choice = random.nextDouble();
        if (choice < 0.04) {
            // a refill while serving (VISION.md, "Refill while serving"): the source changes broadly, the refill
            // puts every record the source holds and hides the rest. Under every key's lock, as an invalidateAll: a
            // load that read the source before and writes after the mark is the race accepted for it, so the
            // freshness oracle allows what the source held before; every value the refill put is confirmed, so the
            // presence oracle fails if the cut-off hides one of them
            lockAll(() -> {
                sourceHeld.forEach((k, values) -> beforeInvalidateAll
                        .computeIfAbsent(k, ignored -> ConcurrentHashMap.newKeySet()).addAll(values));
                for (int changed = 0; changed < KEYS; changed++) {
                    double change = random.nextDouble();
                    if (change < 0.4) {
                        setSource(key(changed), token(changed));
                    } else if (change < 0.6) {
                        setSource(key(changed), null);
                    }
                }
                AtomicReference<DistributedPolicy.@Nullable Mark> mark = new AtomicReference<>();
                retry(() -> mark.set(cache.distributedPolicy().store().mark()));
                Map<String, String> fill = new java.util.HashMap<>(source);
                if (!fill.isEmpty()) {
                    retry(() -> cache.putAll(fill));
                }
                retry(() -> cache.distributedPolicy().store().invalidateAllBeforeMark(requireNonNull(mark.get())));
                trace("refill " + fill);
                confirmed.clear();
                fill.forEach(this::confirmed);
            });
            return;
        }
        if (choice < 0.08) {
            // under every key's lock: the conditional writes below update the source after the cache, and an
            // invalidateAll in between would let a load put the old source value back
            // the source changes broadly, then everything is invalidated: a load that read the source before
            // must not leave its value behind
            lockAll(() -> {
                sourceHeld.forEach((k, values) -> beforeInvalidateAll
                        .computeIfAbsent(k, ignored -> ConcurrentHashMap.newKeySet()).addAll(values));
                for (int changed = 0; changed < KEYS; changed++) {
                    double change = random.nextDouble();
                    if (change < 0.5) {
                        setSource(key(changed), token(changed));
                    } else if (change < 0.7) {
                        setSource(key(changed), null);
                    }
                }
                retry(cache::invalidateAll);
                confirmed.clear();
            });
            return;
        }
        if (choice < 0.16) {
            int other = (key + 1 + random.nextInt(KEYS - 1)) % KEYS;
            lock(Math.min(key, other), Math.max(key, other), () -> {
                Map<String, String> values = Map.of(key(key), token(key), key(other), token(other));
                values.forEach(this::setSource);
                retry(() -> cache.putAll(values));
                values.forEach(this::confirmed);
            });
            return;
        }
        lock(key, key, () -> {
            String k = key(key);
            if (choice < 0.45) {
                String token = token(key);
                setSource(k, token);
                retry(() -> cache.put(k, token));
                confirmed(k, token);
                wroteOwn(cache, k);
            } else if (choice < 0.70) {
                // the source changes or loses the record, the cache is told by an invalidation
                if (random.nextBoolean()) {
                    setSource(k, token(key));
                } else {
                    setSource(k, null);
                }
                retry(() -> cache.invalidate(k));
                confirmed.remove(k);
                wroteOwn(cache, k);
            } else if (choice < 0.90) {
                // the atomic methods decide in the store; the source changes within the decision, before the
                // store is written: changed after it, a load reading the source in between would put the old
                // value back over the new one (a race of this model, not of the cache). A decision run again
                // after a conflict sets it again. Only compute, which writes in every run: an operation
                // conditional on presence (replace, computeIfPresent) may find the key present in one run and
                // pruned or hidden in the next, leaving the source as the earlier run set it; those are covered
                // by the race and parity tests
                String token = token(key);
                AtomicReference<@Nullable String> decided = new AtomicReference<>();
                java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
                retry(() -> {
                    attempts.incrementAndGet();
                    cache.asMap().compute(k, (ignored, current) -> {
                        decided.set(current);
                        setSource(k, token);
                        return token;
                    });
                });
                confirmed(k, token);
                decidedOn(cache, k, "compute", decided.get(), attempts.get() == 1);
                wroteOwn(cache, k);
            } else {
                setSource(k, null);
                AtomicReference<@Nullable String> removed = new AtomicReference<>();
                java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
                retry(() -> {
                    attempts.incrementAndGet();
                    removed.set(cache.asMap().remove(k));
                });
                confirmed.remove(k);
                decidedOn(cache, k, "remove", removed.get(), attempts.get() == 1);
                wroteOwn(cache, k);
            }
        });
    }

    // loaders: every way of reading; results are not checked here (the phase check decides)

    private void load(DistributedLoadingCache<String, String> cache, DistributedAsyncLoadingCache<String, String> async,
                      Random random) {
        for (int i = 0; i < OPERATIONS; i++) {
            loadOnce(cache, async, random);
        }
    }

    // the simulation's store executor: the task run at once or deferred by up to 2 ms, from the seed (see build)
    @SuppressWarnings("FutureReturnValueIgnored") // a deferred task is never canceled
    private static void atOnceOrLater(SimulatedEnvironment simulated, Runnable task) {
        if (simulated.random(10) < 3) {
            task.run();
        } else {
            simulated.schedule(task, Duration.ofNanos(1 + simulated.random(2_000_000)));
        }
    }

    // the future's result: on threads within 10 s; on the simulation, the time moved on until it is done (its store
    // steps run as tasks of the simulation, deliveries and other work between them), within 10 simulated minutes
    private <T extends @Nullable Object> T awaited(CompletableFuture<T> future) throws Exception {
        SimulatedEnvironment simulated = simulation;
        if (simulated == null) {
            return future.get(10, TimeUnit.SECONDS);
        }
        for (int step = 0; !future.isDone() && step < 600_000; step++) {
            simulated.advance(Duration.ofMillis(1));
        }
        return future.get(0, TimeUnit.SECONDS);
    }

    // one operation of a loader; its results are not checked here (the phase check decides)
    @SuppressWarnings({"CheckReturnValue", "ReturnValueIgnored", "ResultOfMethodCallIgnored"})
    private void loadOnce(DistributedLoadingCache<String, String> cache,
                          DistributedAsyncLoadingCache<String, String> async, Random random) {
        String k = key(random.nextInt(KEYS));
        double choice = random.nextDouble();
        try {
            if (choice < 0.30) {
                served(cache, k, cache.get(k));
            } else if (choice < 0.45) {
                cache.getAll(List.of(k, key(random.nextInt(KEYS)), key(random.nextInt(KEYS))))
                        .forEach((key, value) -> served(cache, key, value));
            } else if (choice < 0.60) {
                served(cache, k, cache.getIfPresent(k));
            } else if (choice < 0.70) {
                awaited(cache.refresh(k));
            } else if (choice < 0.78) {
                cache.asMap().containsKey(k);
            } else if (choice < 0.86) {
                served(cache, k, cache.get(k, ignored -> readSource(k)));
            } else if (choice < 0.93) {
                served(async.synchronous(), k, awaited(async.get(k)));
            } else {
                served(async.synchronous(), k, awaited(async.getIfPresent(k)));
            }
        } catch (StoreException e) {
            // an injected fault; the phase check decides
        } catch (Exception e) {
            if (!(e.getCause() instanceof StoreException)) {
                throw new AssertionError("load failed", e);
            }
        }
    }

    // "never late" (DistributedExpiry, a write's own time): no instance answers from a copy whose row passed its own
    // expiry time, measured on the store's clock at the answer. Only in the deterministic mode, where the time stands
    // still within an operation, so that the answer, the copy held and the measurement are one instant. Only a
    // confirmed copy (a copy of a row): one no store confirmed is a value the source loaded while the store did not
    // answer, a value of its own with the same bytes as a row perhaps, not that row's. Only the row's own time: a value
    // replaced or removed elsewhere may still be answered until its message arrives, which is distribution, not expiry
    private void served(DistributedLoadingCache<String, String> cache, String k, @Nullable String answer) {
        InMemoryDatabase database = servingDatabase;
        if (database == null || answer == null) {
            return;
        }
        InternalCore<String, String> core = ((InternalDistributedLoadingCache<String, String>) cache).core;
        InternalValue<String> held = core.l1().synchronous().policy().getIfPresentQuietly(core.wrap(k));
        if (held == null || held.version() == InternalVersion.UNCONFIRMED || !held.value().equals(answer)) {
            return;
        }
        Truth recorded = truth;
        if (recorded != null) {
            long commit = recorded.sequenceOf("cache", core.hashOf(k), held.version(), core.serialized(answer));
            if (commit >= 0) {
                InstanceHistory history = historyOf(core);
                history.gaps(core.gapsTold());
                String violation = history.answered(k, commit);
                if (violation != null) {
                    lateAnswers.add(violation);
                }
            }
        }
        Long past = database.pastOwnEndMicros("cache", core.hashOf(k), core.serialized(answer));
        // within the bound stated for the store's clock stepping forward, until a heartbeat's check tells it
        boolean withinStep = past != null && past <= aheadAllowedMicros(aheadUntil, failoverAheadUntil,
                simulation == null ? Long.MIN_VALUE : simulation.nanoTime()) + LATE_TOLERANCE_MICROS;
        if (past != null && past > LATE_TOLERANCE_MICROS && !withinStep) {
            // the copy served as this instance counts it, so that a failure shows why it outlived its row
            long now = requireNonNull(simulation).nanoTime();
            lateAnswers.add("never late: an instance answers " + answer + " for " + k + ", " + past
                    + " us after its row's own end (copy: version " + held.version() + ", lifetime "
                    + held.lifetime() / 1_000 + " us, age " + held.age() / 1_000 + " us, installed "
                    + (now - held.installedAt()) / 1_000 + " us ago, row end in "
                    + (InternalExpiry.rowEnd(held) - now) / 1_000 + " us, extended until "
                    + (held.extendedUntil() == 0 ? "-" : (held.extendedUntil() - now) / 1_000 + " us") + ")");
        }
    }

    // an instance's own write of the key returned: the store's last commit of the row now is its own, or later (the
    // specification's read your writes; the deterministic mode only, where nothing else commits meanwhile)
    private void wroteOwn(DistributedLoadingCache<String, String> cache, String k) {
        Truth recorded = truth;
        if (recorded != null) {
            InternalCore<String, String> core = ((InternalDistributedLoadingCache<String, String>) cache).core;
            InstanceHistory history = historyOf(core);
            history.gaps(core.gapsTold());
            history.wrote(k, recorded.latest("cache", core.hashOf(k)));
        }
    }

    // an atomic method returned, deciding on the value given (the remapping's argument, the value removed): it took
    // effect at its own commit, so the row right before held that value (the specification's atomic part: linearizable
    // against the store's commits). Only where the first attempt went through: one of unknown outcome may have landed,
    // and either result is allowed then (part 6). A decision on no value is the store's to judge, which it did by
    // accepting the write; a removal of nothing wrote nothing
    private void decidedOn(DistributedLoadingCache<String, String> cache, String k, String method,
                           @Nullable String decided, boolean firstAttempt) {
        Truth recorded = truth;
        if (recorded == null || decided == null || (!firstAttempt && Fault.OUTCOME_UNKNOWN.relaxes(
                Guarantee.ATOMIC_DECISION)) || (split && Fault.SPLIT.relaxes(Guarantee.ATOMIC_DECISION))) {
            return;
        }
        InternalCore<String, String> core = ((InternalDistributedLoadingCache<String, String>) cache).core;
        String hash = core.hashOf(k);
        Truth.Commit own = recorded.lastChange("cache", hash);
        Truth.Commit before = own == null ? null : recorded.before("cache", hash, own);
        if (before != null && recorded.versionReused("cache", hash, before)
                && Fault.VERSION_REUSED.relaxes(Guarantee.ATOMIC_DECISION)) {
            return; // decided on a copy at a version the store gave other content since (part 6)
        }
        if (before == null || before.state() != State.VALUE
                || !java.util.Arrays.equals(before.value(), core.serialized(decided))) {
            lateAnswers.add("atomic: " + historyOf(core) + " " + method + " decided on " + decided + " for " + k
                    + ", the store held " + (before == null ? "nothing" : before.state() + " "
                    + (before.value() == null ? "" : new String(before.value(), StandardCharsets.UTF_8)))
                    + " right before its commit");
        }
    }

    // at rest after the last phase, every fault healed: the simulated time moves on over a quiet window, and the store's
    // calls meanwhile are only the periodic work (heartbeats, polls, maintenance), never a loop without a pause (the
    // specification's liveness). Once per run, not after every phase: ten simulated seconds of maintenance every 5 ms
    // after each of 40 phases doubled the deterministic runs and timed out CI (2026-12-15). A loop that starts in a
    // phase and stops by itself before the end goes unseen here; the explorer's check per task source covers it
    // (VISION.md, step 9c, phase 3)
    private void quietWindow(long seed, int phase, PropertyBackend backend,
                             List<DistributedLoadingCache<String, String>> instances, SimulatedEnvironment simulated) {
        if (!(backend instanceof InMemoryBackend inMemory)) {
            return;
        }
        long before = inMemory.database.calls();
        simulated.advance(QUIET_WINDOW);
        String busy = Liveness.quiet(inMemory.database.calls() - before, QUIET_WINDOW, quietBudget(instances.size()));
        if (busy != null) {
            fail("seed " + seed + ", phase " + phase + ": " + busy);
        }
    }

    // the most store calls the periodic work makes in the quiet window: per instance its maintenance runs (at most
    // eight calls each: expiry, pruning, tombstones, the size, their rewrites on a polled store), its polls (at most
    // three: the scan, its rewrite, the control row) and its beats (at most four), twice that as the margin; measured
    // 2026-12-15 over every deterministic variant at most about 62 % of it (624 calls per instance and second with
    // maintenance every 5 ms). A loop with a short pause (a read repeated at once on every answer) makes orders more
    private long quietBudget(int instances) {
        double seconds = QUIET_WINDOW.toNanos() / 1e9;
        double maintenance = (pruning || ageing || expiring ? 1 / 0.005 : 1 / 60.0) * 8;
        double polls = 1 / 0.010 * 3;
        double beats = 1 / (double) StoreConfigurer.DEFAULT_HEARTBEAT_INTERVAL.toSeconds() * 4;
        return Math.round(instances * seconds * (maintenance + polls + beats) * 2);
    }

    // an instance as the specification's checks at rest see it; its reservations awaited briefly on threads (a release
    // runs on the store executor right after the last future completed), exact on the simulation
    private AtRest.Instance atRest(DistributedLoadingCache<String, String> cache) {
        InternalCore<String, String> core = ((InternalDistributedLoadingCache<String, String>) cache).core;
        return new AtRest.Instance() {
            @Override
            public int reservedKeys() {
                if (simulation == null) {
                    awaitUpTo(() -> core.reservedKeys() == 0, Duration.ofSeconds(5), Duration.ofMillis(10));
                }
                return core.reservedKeys();
            }

            @Override
            public @Nullable String answer(String key) {
                return cache.getIfPresent(key);
            }

            @Override
            public String held(String key) {
                return "held: " + core.l1().asMap().get(core.wrap(key)) + ", absence remembered: "
                        + core.remembersAbsence(key);
            }
        };
    }

    // a split begins or ends: while it lasts any order of what the instances see is allowed, and what an instance wrote
    // on the other primary is lost at its end without a gap, which the specification allows that fault only (part 6)
    private void relaxHistories(boolean on) {
        synchronized (histories) {
            histories.values().forEach(history -> history.lasting(on ? Fault.SPLIT : null));
        }
    }

    private InstanceHistory historyOf(InternalCore<?, ?> core) {
        synchronized (histories) {
            return histories.computeIfAbsent(core, ignored -> {
                InstanceHistory history = new InstanceHistory("instance " + histories.size());
                history.lasting(split ? Fault.SPLIT : null);
                return history;
            });
        }
    }

    // one phase on one thread: each instance's writer and loader take a step at a time, in an order drawn from the
    // seed, the simulated time moving a little between steps (deliveries, polls, maintenance, resumes run there), and
    // the fault at a step drawn too
    private void runPhase(Random random, PropertyBackend backend,
                          List<DistributedLoadingCache<String, String>> instances,
                          DistributedAsyncLoadingCache<String, String> async, SimulatedEnvironment simulated) {
        operating = true;
        try {
            runSteps(random, backend, instances, async, simulated);
        } finally {
            operating = false;
        }
    }

    private void runSteps(Random random, PropertyBackend backend,
                          List<DistributedLoadingCache<String, String>> instances,
                          DistributedAsyncLoadingCache<String, String> async, SimulatedEnvironment simulated) {
        List<Runnable> steps = new ArrayList<>();
        List<Integer> remaining = new ArrayList<>();
        for (DistributedLoadingCache<String, String> cache : instances) {
            Random writer = new Random(random.nextLong());
            Random loader = new Random(random.nextLong());
            if (!Objects.equals(cache, writerless)) {
                steps.add(() -> writeOnce(cache, writer));
                remaining.add(OPERATIONS);
            }
            steps.add(() -> loadOnce(cache, async, loader));
            remaining.add(OPERATIONS);
        }
        if (ageing) {
            Random ager = new Random(random.nextLong());
            steps.add(() -> ageOnce(instances, ager));
            remaining.add(3);
        }
        Random fault = new Random(random.nextLong());
        Random order = new Random(random.nextLong());
        int total = remaining.stream().mapToInt(Integer::intValue).sum();
        int faultAt = order.nextInt(total);
        int splitAt = splits.nextDouble() < 0.2 ? splits.nextInt(total) : -1;
        for (int step = 0; step < total; step++) {
            int actor;
            do {
                actor = order.nextInt(steps.size());
            } while (remaining.get(actor) == 0);
            remaining.set(actor, remaining.get(actor) - 1);
            long began = simulated.nanoTime();
            steps.get(actor).run();
            String hung = Liveness.ended("a step of the driver", Duration.ofNanos(simulated.nanoTime() - began),
                    LONGEST_STEP);
            if (hung != null) {
                lateAnswers.add(hung);
            }
            if (step == splitAt) {
                trace("FAULT split: plain's commands and reader on two primaries");
                split = true;
                relaxHistories(true);
            }
            // the fault after the step, before the time moves: what the step wrote is still undelivered, so a gap or an
            // interruption loses it (found: injected before a step, after the last advance had delivered everything,
            // a gap lost nothing, and a gap not revalidating went unnoticed)
            if (step == faultAt) {
                if (writerless != null && fault.nextBoolean()) {
                    reachAgain();
                }
                backend.fault(fault, this::trace);
                if (backend instanceof InMemoryBackend inMemory && fault.nextDouble() < 0.3) {
                    reuseVersion(inMemory, fault);
                }
                if (backend instanceof InMemoryBackend inMemory && failovers.nextDouble() < 0.2) {
                    failover(inMemory, failovers);
                }
                if (backend instanceof InMemoryBackend inMemory && aheads.nextDouble() < 0.1) {
                    stepAhead(inMemory, "on one server", false);
                }
            }
            simulated.advance(Duration.ofMillis(order.nextInt(5)));
        }
    }

    // on simulated time: the time moved until everything is delivered and processed, three checks in a row. Steps of
    // 100 ms: a resume after an interruption backs off for simulated seconds, which steps of 10 ms checked a hundred
    // times each (found: half the runs on a feed took two seconds instead of a fifth)
    private static void awaitQuiescence(PropertyBackend backend,
                                        List<DistributedLoadingCache<String, String>> instances,
                                        SimulatedEnvironment simulated) {
        int quiet = 0;
        for (int step = 0; quiet < 3; step++) {
            if (step == 3_000) {
                throw new AssertionError("delivery did not come to rest in 5 simulated minutes");
            }
            simulated.advance(Duration.ofMillis(100));
            boolean idle = instances.stream().allMatch(cache -> cache.distributedPolicy().synchronizationState()
                    == SynchronizationState.SYNCHRONIZED) && backend.isIdle() && instances.stream().allMatch(cache ->
                    ((InternalDistributedLoadingCache<String, String>) cache).core.isQuiescent());
            quiet = idle ? quiet + 1 : 0;
        }
    }

    // what keeps a run from resting: each instance's state and whether it is quiescent, and whether the store is idle
    private static String rest(PropertyBackend backend, List<DistributedLoadingCache<String, String>> instances) {
        StringBuilder rest = new StringBuilder("store idle " + backend.isIdle());
        for (int instance = 0; instance < instances.size(); instance++) {
            DistributedLoadingCache<String, String> cache = instances.get(instance);
            rest.append(", instance ").append(instance).append(' ')
                    .append(cache.distributedPolicy().synchronizationState()).append(" quiescent ")
                    .append(((InternalDistributedLoadingCache<String, String>) cache).core.isQuiescent());
        }
        return rest.toString();
    }

    // the store has delivered everything, every instance has processed it, and every subscription is up again
    private static void awaitQuiescence(PropertyBackend backend,
                                        List<DistributedLoadingCache<String, String>> instances) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        int quiet = 0;
        while (quiet < 3) {
            boolean idle = instances.stream().allMatch(cache -> cache.distributedPolicy().synchronizationState()
                    == SynchronizationState.SYNCHRONIZED) && backend.isIdle() && instances.stream().allMatch(cache ->
                    ((InternalDistributedLoadingCache<String, String>) cache).core.isQuiescent());
            quiet = idle ? quiet + 1 : 0;
            if (System.nanoTime() > deadline) {
                throw new AssertionError("delivery did not come to rest: " + rest(backend, instances));
            }
            pause(2);
        }
    }

    // what a read of each key finds in the store, past L1
    private static Map<String, String> readEach(DistributedLoadingCache<String, String> instance) {
        Map<String, String> read = new TreeMap<>();
        for (int key = 0; key < KEYS; key++) {
            StoredValue<String> stored = instance.distributedPolicy().store().get(key(key));
            if (stored != null) {
                read.put(key(key), stored.value());
            }
        }
        return read;
    }

    private void check(long seed, int phase, List<DistributedLoadingCache<String, String>> instances) {
        long renewed = 0;
        for (DistributedLoadingCache<String, String> instance : instances) {
            renewed += instance.distributedStats().renewedCount() + instance.distributedStats().renewalRefusedCount()
                    + instance.distributedStats().renewalFailedCount();
        }
        renewals.accumulateAndGet(renewed, Math::max);
        List<String> violations = new ArrayList<>(lateAnswers);
        lateAnswers.clear();
        // a lifetime from creation (DistributedExpiry#creating), deterministic mode: no update ends a value later than
        // the value it replaced, which a write decided as a creation where the key held a live value would do, the row
        // and every copy agreeing on the longer time, unseen by the other oracles. Within the clock's resolution, as
        // for "never late"
        InMemoryDatabase judged = servingDatabase;
        if ("creating".equals(deciding) && judged != null) {
            long tolerance = LATE_TOLERANCE_MICROS + aheadAllowedMicros(aheadUntil, failoverAheadUntil,
                    laterEndsCheckedAt);
            laterEndsCheckedAt = simulation != null ? simulation.nanoTime() : Long.MIN_VALUE;
            violations.addAll(judged.takeLaterEnds("cache", tolerance).stream()
                    .map(found -> "a lifetime from creation extended for " + keysByHash.getOrDefault(
                            found.substring(0, found.indexOf(':')), "?") + " " + found).toList());
        }
        // at rest (the specification's part 4): no reservation left
        List<AtRest.Instance> atRest = instances.stream().map(this::atRest).toList();
        violations.addAll(AtRest.leaks(atRest));
        // the scan of the store (entries) at rest: exactly what a read of each key finds, once each, the rows an
        // invalidateAll hid, expired and invalidated ones left out alike
        Map<String, String> read = readEach(instances.get(0));
        List<Map.Entry<String, StoredValue<String>>> scanned =
                instances.get(instances.size() - 1).distributedPolicy().store().entries().toList();
        Map<String, String> scannedValues = new TreeMap<>();
        scanned.forEach(entry -> scannedValues.put(entry.getKey(), entry.getValue().value()));
        // an entry may expire between its read and the scan: then the scan lies between two rounds of reads, with
        // nothing the first did not find and everything the second still finds (equal to both where nothing expires)
        if (scanned.size() != scannedValues.size() || (!scannedValues.equals(read)
                && !(read.entrySet().containsAll(scannedValues.entrySet())
                && scannedValues.entrySet().containsAll(readEach(instances.get(0)).entrySet())))) {
            violations.add("scan: entries() returns " + scanned.size() + " entries " + scannedValues
                    + ", a read of each key " + read);
        }
        // the store's count as well (the one estimatedSize shares); an estimate only for values past their own maximum
        // age (Redis's), so exact here but in the expiring variant
        long counted = ((InternalDistributedCache<?, ?>) instances.get(0)).core.countStoreValues();
        if (!expiring && counted != read.size()) {
            violations.add("count: the store counts " + counted + ", a read of each key finds " + read.size());
        }
        Map<String, @Nullable String> inStores = new java.util.HashMap<>();
        for (int key = 0; key < KEYS; key++) {
            String k = key(key);
            StoredValue<String> stored = instances.get(0).distributedPolicy().store().get(k);
            String inStore = stored == null ? null : stored.value();
            inStores.put(k, inStore);
            String inSource = source.get(k);
            if (inStore != null && !inStore.equals(inSource)
                    && !beforeInvalidateAll.getOrDefault(k, Set.of()).contains(inStore)) {
                violations.add("freshness: the store holds " + inStore + " for " + k + ", the source " + inSource);
            }
            String written = confirmed.get(k);
            // a write stamped before a cut-off the store's clock stood behind (a failover onto a clock behind) is
            // hidden for good: the miss accepted, as for a write racing an invalidateAll (VISION.md, "The clock")
            boolean hiddenByCutoff = inStore == null && confirmedWhileBehind.contains(k);
            if (!pruning && !ageing && !expiring && written != null && !written.equals(inStore) && !hiddenByCutoff) {
                violations.add("presence: the store holds " + inStore + " for " + k + ", the last confirmed write "
                        + written);
            }
        }
        // at rest (the specification's part 4): every instance answers what the store holds; the fault allowed here,
        // size pruning, deletes rows silently, and a held copy stays: still the last value written, the source's, or
        // one a load racing an invalidateAll left behind (allowed by freshness as well)
        List<String> keys = java.util.stream.IntStream.range(0, KEYS).mapToObj(InternalPropertyTest::key).toList();
        violations.addAll(AtRest.divergences(atRest, inStores, keys, (k, answer, inStore) -> pruning
                && Fault.ROW_LOST.relaxes(Guarantee.CONVERGENCE) && inStore == null && answer != null
                && (answer.equals(source.get(k))
                || beforeInvalidateAll.getOrDefault(k, Set.of()).contains(answer))));
        if (!violations.isEmpty()) {
            Matcher found = Pattern.compile(" for (k[0-9]+)").matcher(violations.get(0));
            String key = found.find() ? found.group(1) : "";
            List<String> history = trace.stream().filter(event -> event.contains(key + " ")
                    || event.contains(key + "=") || event.contains(key + "#") || event.contains("ALL")
                    || event.contains("FAULT") || event.contains("AGE") || event.contains("RESTART")
                    || event.contains("LISTENING")
                    || event.contains("REACHABLE")).toList();
            fail("seed " + seed + ", phase " + phase + ":\n  " + String.join("\n  ", violations)
                    + "\nhistory of " + key + ":\n  "
                    + String.join("\n  ", history.subList(Math.max(0, history.size() - 60), history.size())));
        }
    }

    // a write lost in a failover and a later one at its very version (a store assigning versions onto a clock that
    // stands, found 2026-11-10), as one fault: the row gets another value at the version it has, which the source holds
    // and was confirmed, while an instance may still hold the earlier value at that version. Only on a feed of the
    // store's own, which reports the failover's gap; a store polled has versions proposed by the instances (see
    // InternalPathParityTest#holdOldLostToNewAtItsVersion)
    private void reuseVersion(InMemoryBackend backend, Random random) {
        if (backend.database.profile().changes() != StoreProfile.Changes.FEED) {
            return;
        }
        int key = random.nextInt(KEYS);
        String k = key(key);
        String token = token(key);
        if (backend.database.reuseVersion(new InternalHasher<String>(null).wrap(k).hash(),
                token.getBytes(StandardCharsets.UTF_8))) {
            trace("FAULT version of " + k + " reused for " + token);
            setSource(k, token);
            confirmed(k, token);
        }
    }

    // a write confirmed: the store must keep it, unless a failover loses it (see failover) or a cut-off the store's
    // clock stands behind hides it (behindUntil)
    private void confirmed(String k, String token) {
        confirmed.put(k, token);
        if (simulation != null && simulation.nanoTime() <= behindUntil) {
            confirmedWhileBehind.add(k);
        } else {
            confirmedWhileBehind.remove(k);
        }
    }

    // a failover losing the last writes (see failovers). Only on a feed of the store's own, which reports the gap, as
    // for reuseVersion
    private void failover(InMemoryBackend backend, Random random) {
        StoreProfile profile = backend.database.profile();
        if (profile.changes() != StoreProfile.Changes.FEED) {
            return;
        }
        boolean sequenceBack = profile.versioning() == StoreProfile.Versioning.ASSIGNING_OWN;
        Duration window = Duration.ofMillis(1L + random.nextInt(10));
        // the new primary's clock behind the old one's by more than the store's allowance (a failover is not an NTP
        // step, and nothing bounds it): beyond what the allowance covers, where the documented residual is the only
        // damage allowed (VISION.md, "The clock": a write just after an invalidateAll stamped before it, hidden)
        Duration behind = random.nextDouble() < 0.3
                ? profile.clockAllowance().plus(Duration.ofMillis(1L + random.nextInt(200)))
                : Duration.ZERO;
        trace("FAULT failover losing " + window.toMillis() + " ms" + (sequenceBack ? ", sequence set back" : "")
                + (behind.isZero() ? "" : ", clock behind by " + behind.toMillis() + " ms"));
        Map<String, byte @Nullable []> undone = backend.database.failover(window, sequenceBack);
        if (!behind.isZero()) {
            backend.database.stepClockBack(behind);
            behindUntil = requireNonNull(simulation).nanoTime() + behind.plus(profile.clockAllowance()).toNanos();
        } else if (aheads.nextDouble() < 0.3) {
            stepAhead(backend, "onto a server ahead", true);
        }
        // a lost key no longer has a confirmed write the store must keep, and a value the store keeps is the source's
        // again (it may still be hidden by an invalidateAll kept, or expired)
        undone.forEach((hash, value) -> {
            String k = keysByHash.get(hash);
            if (k != null) {
                confirmed.remove(k);
                if (value != null) {
                    setSource(k, new String(value, StandardCharsets.UTF_8));
                }
            }
        });
    }

    // how far past its end a copy may be served at that time (or an update end later, for the phase from then): the
    // steps on one server, and those of a failover until its gap reached the instances
    private long aheadAllowedMicros(long untilOneServer, long untilFailover, long at) {
        return (at <= untilOneServer ? aheadByMicros : 0) + (at <= untilFailover ? failoverAheadByMicros : 0);
    }

    // the store's clock stepped forward beyond its allowance, by up to 200 ms more (Fault.STORE_CLOCK_AHEAD), with a
    // failover (its gap tells it) or without (the limit); no effect on a store whose clock only counts
    // (StoreProfile.Clock.MONOTONIC)
    private void stepAhead(InMemoryBackend backend, String how, boolean failover) {
        StoreProfile profile = backend.database.profile();
        Duration ahead = profile.clockAllowance().plus(Duration.ofMillis(1L + aheads.nextInt(200)));
        trace("FAULT clock steps ahead by " + ahead.toMillis() + " ms, " + how);
        backend.database.stepClockForward(ahead);
        long now = requireNonNull(simulation).nanoTime();
        if (failover) {
            failoverAheadByMicros = (now <= failoverAheadUntil ? failoverAheadByMicros : 0) + ahead.toNanos() / 1_000;
            failoverAheadUntil = now + FAILOVER_HEARD.toNanos();
        } else {
            aheadByMicros += ahead.toNanos() / 1_000;
            aheadUntil = Long.MAX_VALUE;
        }
    }

    // an instance's environment with its wall clock off the simulated one: versions are proposed from it, while the
    // store stamps and assigns by its own clock
    private record SkewedEnvironment(SimulatedEnvironment simulated, long skewMillis, int maximumPending)
            implements InternalEnvironment {

        @Override
        public int maximumPendingMessages() {
            return maximumPending;
        }

        // the simulation's: a real thread here would work beside the one the simulation runs on, its time moving on
        // meanwhile, and no run would be the same twice (CI, 2026-12-28)
        @Override
        public boolean refusedOnOwnThread(Runnable task) {
            return simulated.refusedOnOwnThread(task);
        }

        @Override
        public void failurePoint(String where) {
            simulated.failurePoint(where);
        }

        @Override
        public long nanoTime() {
            return simulated.nanoTime();
        }

        @Override
        public long currentTimeMillis() {
            return simulated.currentTimeMillis() + skewMillis;
        }

        @Override
        public void sleep(Duration duration) throws InterruptedException {
            simulated.sleep(duration);
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable task, Duration delay) {
            return simulated.schedule(task, delay);
        }

        @Override
        public long random(long bound) {
            return simulated.random(bound);
        }
    }

    // helpers

    private void setSource(String key, @Nullable String value) {
        trace("source " + key + " = " + value);
        if (value == null) {
            source.remove(key);
        } else {
            sourceHeld.computeIfAbsent(key, ignored -> ConcurrentHashMap.newKeySet()).add(value);
            source.put(key, value);
        }
    }

    private static String key(int key) {
        return "k" + key;
    }

    private String token(int key) {
        return key(key) + "#" + tokens.incrementAndGet();
    }

    private void lock(int first, int second, Runnable action) {
        locks[first].lock();
        try {
            if (second != first) {
                locks[second].lock();
            }
            try {
                action.run();
            } finally {
                if (second != first) {
                    locks[second].unlock();
                }
            }
        } finally {
            locks[first].unlock();
        }
    }

    private void lockAll(Runnable action) {
        for (ReentrantLock lock : locks) {
            lock.lock();
        }
        try {
            action.run();
        } finally {
            for (ReentrantLock lock : locks) {
                lock.unlock();
            }
        }
    }

    private void retry(Runnable call) {
        for (int attempt = 0; ; attempt++) {
            try {
                call.run();
                return;
            } catch (StoreException e) {
                if (attempt == 20) {
                    throw e;
                }
                // the guard may be open after repeated faults: wait for its probe
                idle(Duration.ofMillis(attempt < 3 ? 1 : 200));
            }
        }
    }

    private @Nullable String readSource(String key) {
        latency(SOURCE_LATENCY_NANOS);
        String value = source.get(key);
        trace("loader reads " + key + " = " + value);
        latency(SOURCE_LATENCY_NANOS);
        return value;
    }

    // a bulk loader over the source (the other instances load key by key): returns one extra key unasked
    // the source key by key; null where it holds nothing
    private final class SourceLoader implements CacheLoader<String, String> {

        @Override
        public @Nullable String load(String key) {
            return readSource(key);
        }
    }

    private final class BulkSourceLoader implements CacheLoader<String, String> {

        @Override
        public @Nullable String load(String key) {
            return readSource(key);
        }

        @Override
        public Map<String, String> loadAll(Set<? extends String> keys) {
            Map<String, String> result = new LinkedHashMap<>();
            for (String key : keys) {
                String value = readSource(key);
                if (value != null) {
                    result.put(key, value);
                }
            }
            String extra = key((simulation == null ? ThreadLocalRandom.current() : choices).nextInt(KEYS));
            String value = readSource(extra);
            if (value != null) {
                result.putIfAbsent(extra, value);
            }
            return result;
        }
    }

    // the reference store with all its faults, under the profile of the system property with its clock (the system's,
    // in its unit), and the faults the profile allows that the oracles hold under: the clock stepping back within its
    // allowance, other writes landing between the rows of a read, batches applied in part. The events that lose what
    // the oracles ask for, an eviction or a message lost silently, are tested on their own in InternalStoreProfileTest.
    // The deterministic mode's faults have the failover, the source following what the store lost; a version reused
    // with another value, see reuseVersion; two writable primaries, see split; and instance clocks off the store's,
    // see SKEWS
    // polling: stores without a change feed, which the core polls (VISION.md, "The polling feed"); idle once every
    // store began two scans after the last heal, the second one after everything written before it
    private static final class InMemoryBackend implements PropertyBackend {

        private final InMemoryDatabase database;
        private final boolean polling;
        // the deterministic mode's simulation, null in the threaded mode
        private final @Nullable SimulatedEnvironment simulation;
        private final List<ScanOnlyStore> scanning = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final Map<ScanOnlyStore, Long> scansAtHeal = new ConcurrentHashMap<>();

        InMemoryBackend(long seed) {
            this(seed, false);
        }

        InMemoryBackend(long seed, boolean polling) {
            this.database = new InMemoryDatabase(() -> ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now()), seed,
                    StoreProfile.ofProperty());
            this.polling = polling;
            this.simulation = null;
        }

        // on the simulation, under the given profile: the store's clock and its deliveries; polled where the profile
        // has no feed. The clock follows the simulated time in microseconds and moves at least a microsecond per
        // reading, as a real one moves between two writes: the simulated time stands still within a step, and writes
        // stamped equal to an invalidateAll's control row would be hidden by it (found: most seeds failed so, a
        // confirmed write hidden). A clock counting in milliseconds moves so only within the simulated millisecond:
        // a thousand readings in one would carry it into the next ones, ahead of the simulated time, so that a write
        // a millisecond after the control row, the allowance waited, was stamped in the control row's millisecond and
        // hidden by it (found 2026-11-12 on the mongodb profile in a long run); a real clock is not moved by reading it
        InMemoryBackend(long seed, StoreProfile profile, SimulatedEnvironment simulation) {
            java.util.concurrent.atomic.AtomicLong last = new java.util.concurrent.atomic.AtomicLong();
            boolean millis = profile.clock() == StoreProfile.Clock.MILLIS;
            this.database = new InMemoryDatabase(() -> last.updateAndGet(previous -> {
                long now = simulation.currentTimeMillis() * 1_000 + simulation.nanoTime() / 1_000 % 1_000;
                long next = Math.max(previous + 1, now);
                return millis ? Math.max(previous, Math.min(next, Math.floorDiv(now, 1_000) * 1_000 + 999)) : next;
            }), seed, profile);
            this.database.simulate(simulation.forDatabase());
            this.polling = false;
            this.simulation = simulation;
        }

        // a fault held a moment: real time in the threaded mode, simulated in the deterministic one
        private void holdBriefly() {
            if (simulation == null) {
                pause(5);
            } else {
                simulation.advance(Duration.ofMillis(5));
            }
        }

        @Override
        public Store open(StoreSettings settings) {
            if (!polling) {
                return database.openStore("cache");
            }
            // forgotten when closed (an instance restarted): a store that no longer scans would keep the run from
            // ever resting
            ScanOnlyStore store = new ScanOnlyStore(database.openFeed("cache")) {
                @Override
                public void close() {
                    scanning.remove(this);
                    scansAtHeal.remove(this);
                    super.close();
                }
            };
            scanning.add(store);
            return store;
        }

        @Override
        public void fault(Random random, java.util.function.Consumer<String> trace) {
            double choice = random.nextDouble();
            database.setReorderAcrossKeys(random.nextBoolean());
            database.setDuplicateProbability(random.nextDouble() < 0.3 ? 0.3 : 0);
            database.setDeliveryDelay(random.nextDouble() < 0.3 ? Duration.ofMillis(2) : Duration.ZERO);
            database.setCommitDelay(random.nextDouble() < 0.3 ? Duration.ofMillis(1) : Duration.ZERO, 0.3);
            StoreProfile profile = database.profile();
            if (simulation == null && random.nextDouble() < 0.1) {
                // a commit far later than its write time, beyond the clock's allowance, as a lock wait holds a real
                // statement for seconds: a write stamped before an invalidateAll and visible after it. Threaded mode
                // only, as the deterministic one parks outside the simulated time (no time passes in the window)
                Duration delay = profile.clockAllowance().plus(Duration.ofMillis(1L + random.nextInt(200)));
                trace.accept("FAULT commits delayed up to " + delay.toMillis() + " ms");
                database.setCommitDelay(delay, 0.1);
            }
            if (!profile.snapshotReads() && simulation == null) {
                // a read row by row: other writes get a chance to land between its rows
                database.setBetweenRows(() -> LockSupport.parkNanos(ThreadLocalRandom.current().nextLong(50_000)));
            }
            // a moment for the instances to go on, in the threaded mode; none in the deterministic one, where the
            // time moving would deliver what the step before wrote, and a gap would then lose nothing (found: a gap
            // not revalidating survived 1,000 seeds)
            int moment = random.nextInt(5);
            if (simulation == null) {
                pause(moment);
            }
            if (!profile.clockStepBack().isZero() && random.nextDouble() < 0.3) {
                // within its allowance, while the instances work: also under writes concurrent with an invalidateAll
                long micros = 1L + random.nextInt((int) (profile.clockStepBack().toNanos() / 1_000));
                trace.accept("FAULT clock steps back " + micros + " us");
                database.stepClockBack(Duration.ofNanos(micros * 1_000));
            }
            if (random.nextDouble() < 0.1) {
                // the reader on a replica, behind the commands' primary (Redisson's default ReadMode reads the stream
                // there): every message late by up to a second
                Duration lag = Duration.ofMillis(1L + random.nextInt(1_000));
                trace.accept("FAULT reader lags up to " + lag.toMillis() + " ms");
                database.setDeliveryDelay(lag);
            }
            if (random.nextDouble() < 0.2) {
                // the polls on a replica behind a read/write-splitting proxy: a row shows there late, stamped at the
                // primary's time (only polled stores scan)
                Duration lag = Duration.ofMillis(1L + random.nextInt(3_000));
                trace.accept("FAULT scans lag " + lag.toMillis() + " ms");
                database.setScanLag(lag);
            }
            if (profile.batch() == StoreProfile.Batch.PER_ROW && random.nextDouble() < 0.2) {
                trace.accept("FAULT next batch applies in part");
                database.failNextWritesPartly(1);
            }
            if (choice < 0.15) {
                trace.accept("FAULT pause delivery");
                database.pauseDelivery();
                holdBriefly();
                database.resumeDelivery();
                trace.accept("FAULT resume delivery");
            } else if (choice < 0.30) {
                trace.accept("FAULT gap");
                database.gap();
            } else if (choice < 0.45) {
                boolean deliverMissed = random.nextBoolean();
                trace.accept("FAULT interrupt");
                database.interruptSubscriptions();
                holdBriefly();
                database.resumeSubscriptions(deliverMissed);
                trace.accept("FAULT resume, missed delivered " + deliverMissed);
            } else if (choice < 0.55) {
                boolean unknown = random.nextBoolean();
                trace.accept("FAULT next write fails, outcome unknown " + unknown);
                database.failNextWrites(1, unknown);
            } else if (choice < 0.65) {
                trace.accept("FAULT next read fails");
                database.failNextReads(1);
            }
        }

        @Override
        public void heal() {
            database.setScanLag(Duration.ZERO);
            scanning.forEach(store -> scansAtHeal.put(store, store.scans()));
            database.failNextWrites(0, false);
            database.failNextReads(0);
            database.failNextWritesPartly(0);
            database.resumeDelivery();
            database.resumeSubscriptions(true);
            database.setDuplicateProbability(0);
            database.setDeliveryDelay(Duration.ZERO);
            database.setCommitDelay(Duration.ZERO, 0);
        }

        @Override
        public boolean isIdle() {
            return database.isIdle() && scanning.stream().allMatch(store ->
                    store.scans() >= scansAtHeal.getOrDefault(store, 0L) + 2);
        }
    }

    // the version of a beat on the other primary, beside one here (see split): a count of the store's own stays far
    // below every version in the core's format, a time in milliseconds above 20 bits
    private static long onTheOtherPrimary(long version) {
        return version < 1L << 40 ? version : version + 1;
    }

    // the plain instance's store during a split: commands as ever, its reader on the other primary (see split)
    private final class SplitStore extends InternalCoreTest.DelegatingStore {

        SplitStore(Store delegate) {
            super(delegate);
        }

        @Override
        public ChangeSubscription subscribe(ChangeListener listener) {
            return super.subscribe(new ChangeListener() {
                @Override
                public void onChanges(List<Change> changes) {
                    if (!split) {
                        listener.onChanges(changes);
                        return;
                    }
                    List<Change> beats = changes.stream()
                            .filter(change -> InternalHeartbeat.HASH.equals(change.hash()))
                            .map(change -> new Change(change.kind(), change.hash(), onTheOtherPrimary(change.version())))
                            .toList();
                    beats.forEach(beat -> trace("plain SPLIT beat seen @" + beat.version()));
                    if (!beats.isEmpty()) {
                        listener.onChanges(beats);
                    }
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
    }

    // latency before and after every call, so that the windows between a store call and what follows it are wide
    // enough to be hit (in memory they are nanoseconds otherwise)
    // storage with latency, and the scan of a store without a change feed, traced
    private final class PolledStore extends StorageOnlyStore implements ChangeScan {

        private final ChangeScan scan;
        private final String label;

        PolledStore(Store storage, ChangeScan scan, String label) {
            super(storage);
            this.scan = scan;
            this.label = label;
        }

        @Override
        public List<Change> changedWithin(Duration within) {
            List<Change> changes = scan.changedWithin(within);
            changes.forEach(change -> trace(label + " POLLED " + change.kind() + " "
                    + (Store.CONTROL_HASH.equals(change.hash()) ? "ALL"
                    : keysByHash.getOrDefault(change.hash(), "?")) + " @"
                    + change.version()));
            return changes;
        }

        @Override
        public void announce(Collection<String> hashes) {
            scan.announce(hashes);
        }
    }

    private final class LatencyStore extends InternalCoreTest.DelegatingStore {

        private final String label;

        LatencyStore(Store delegate, String label) {
            super(delegate);
            this.label = label;
        }

        private <T> T slow(String call, Supplier<T> action) {
            latency(STORE_LATENCY_NANOS);
            if (retrying && operating && failures.nextDouble() < RETRYABLE_FAILURES) {
                trace(label + " " + call + " REFUSED, retryable");
                throw new StoreException(label + ": " + call + " refused, retryable", null, false, true);
            }
            T result;
            try {
                result = action.get();
            } catch (RuntimeException e) {
                trace(label + " " + call + " FAILED " + e.getMessage());
                throw e;
            }
            trace(label + " " + call + " -> " + describe(result));
            latency(STORE_LATENCY_NANOS);
            if (retrying && operating && call.startsWith("write") && failures.nextDouble() < RETRYABLE_FAILURES) {
                trace(label + " " + call + " ANSWER LOST, outcome unknown, retryable");
                throw new StoreException(label + ": " + call + " answer lost", null, true, true);
            }
            return result;
        }

        private String describe(@Nullable Object result) {
            if (result instanceof Map<?, ?> map) {
                List<String> parts = new ArrayList<>();
                map.forEach((hash, value) -> parts.add(keysByHash.getOrDefault(String.valueOf(hash), "?") + "="
                        + (value instanceof Row row ? row.state() + "@" + row.version()
                        + (row.value() == null ? ""
                                : ":" + new String(row.value(), java.nio.charset.StandardCharsets.UTF_8))
                        // the age decides what the control row hides (InternalCore#readRows)
                        + " age " + row.age().toNanos() / 1_000 + "us"
                        : String.valueOf(value))));
                return parts.toString();
            }
            return String.valueOf(result);
        }

        private String keys(Collection<String> hashes) {
            return hashes.stream().map(hash -> keysByHash.getOrDefault(hash, "?") + " ").toList().toString();
        }

        @Override
        public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
            return slow("read " + keys(hashes), () -> super.read(hashes, maxAge));
        }

        @Override
        public VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
            return slow("readVersions " + keys(hashes), () -> super.readVersions(hashes, maxAge));
        }

        @Override
        public WriteResult write(Collection<Write> writes) {
            return slow("write " + writes.stream().map(write -> keysByHash.getOrDefault(write.hash(), "?") + "="
                    + (write.value() == null ? "TOMBSTONE"
                    : new String(write.value(), java.nio.charset.StandardCharsets.UTF_8)) + "@" + write.version()
                    + (write.isAdvance() ? "" : " if " + (write.expectsMissing() ? "missing" : write.expected())))
                    .toList(), () -> super.write(writes));
        }

        // what the instance receives, for the trace
        @Override
        public ChangeSubscription subscribe(
                ChangeListener listener) {
            return super.subscribe(new ChangeListener() {
                @Override
                public void onChanges(List<Change> messages) {
                    for (Change message : messages) {
                        trace(label + " RECEIVED " + message.kind() + " "
                                + (Store.CONTROL_HASH.equals(message.hash()) ? "ALL "
                                : keysByHash.getOrDefault(message.hash(), "?") + " ") + "@" + message.version());
                    }
                    listener.onChanges(messages);
                }

                @Override
                public void onGap() {
                    trace(label + " RECEIVED GAP (ALL)");
                    listener.onGap();
                }

                @Override
                public void onLost(Throwable cause) {
                    trace(label + " RECEIVED LOST (ALL)");
                    listener.onLost(cause);
                }
            });
        }
    }
}
