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
package io.github.oberhoff.distributedcaffeine.testing;

import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * The reference store: an in-memory database that fulfills the SPI contract exactly, shared by several
 * {@link InMemoryStore}s the way several instances share one MongoDB or PostgreSQL database. It exists to test the
 * core quickly and deterministically, without Docker, and to inject the faults the real stores produce only by
 * luck: write failures before or after commit, the store being down, gaps, delivery delays, duplicates and
 * reordering across keys.
 * <p>
 * One table per cache (the table name plays the role of table plus discriminator). Writes are serialized per table,
 * messages are queued on commit in commit order, and every subscription delivers on a thread of its own. How it
 * behaves otherwise (versions, change source, clock, reads, batches) its {@link StoreProfile} says; the events a
 * profile allows (a failover, an eviction, lost messages) are faults triggered here.
 *
 * @author Andreas Oberhoff
 */
public final class InMemoryDatabase {

    private final LongSupplier clockMicros;
    private final Random random;
    private final StoreProfile profile;
    // the store's own sequence (StoreProfile.Versioning.ASSIGNING_OWN), drawn by every write: it runs ahead of every
    // count of a key, so that a new row starts above every version an earlier row of the key had
    private long sequence;
    // the sequence's last draws, each its time and the value before it, for a failover that sets it back
    private final Deque<long[]> draws = new ArrayDeque<>();
    private static final int DRAWS_KEPT = 10_000;
    private final Map<String, InMemoryTable> tables = new ConcurrentHashMap<>();
    final Faults faults = new Faults();
    // the time and the delivery of a simulation (simulate), null for the real ones: System.nanoTime, a thread per
    // subscription
    private volatile @Nullable Simulation simulation;
    private volatile @Nullable CommitObserver commitObserver;
    private final java.util.concurrent.atomic.AtomicLong calls = new java.util.concurrent.atomic.AtomicLong();
    // the write time a delayed write took before it waited (see setCommitDelay), for the thread running it
    private final ThreadLocal<@Nullable Long> commitTime = new ThreadLocal<>();
    // the last write time handed out by a monotonic clock (StoreProfile.Clock.MONOTONIC): write times increase
    // strictly, also within a microsecond, so that the ages of one read order the writes as they happened
    private long lastWriteTime;
    // how far a wall clock was stepped back (stepClockBack), in microseconds; negative where it was stepped forward
    // further (stepClockForward)
    private long stepBackMicros;
    // the stores polled by the core (StoreProfile.Changes.SCAN), with the number of scans each had begun at the last
    // commit: idle once each began two more, the second after everything committed before it
    private final List<ScanOnlyStore> scanning = new CopyOnWriteArrayList<>();
    private final Map<ScanOnlyStore, Long> scansAtCommit = new ConcurrentHashMap<>();

    /**
     * Creates a database on the system clock with a random seed, under the profile of the system property
     * ({@link StoreProfile#ofProperty}).
     */
    public InMemoryDatabase() {
        this(InMemoryDatabase::systemMicros, new Random().nextLong());
    }

    /**
     * Creates a database on the system clock with a random seed, under the given profile.
     *
     * @param profile how the store behaves
     */
    public InMemoryDatabase(StoreProfile profile) {
        this(InMemoryDatabase::systemMicros, new Random().nextLong(), profile);
    }

    /**
     * Creates a database on a clock of the test's, under the profile of the system property with a monotonic clock: a
     * test's clock may stand still or count coarsely, where only a store clock that orders every write keeps the
     * test's outcome independent of the profile.
     *
     * @param clockMicros the store's clock, in microseconds since the epoch
     * @param seed        the seed for the random faults (duplicates, reordering, delays), for reproducible runs
     */
    public InMemoryDatabase(LongSupplier clockMicros, long seed) {
        this(clockMicros, seed, StoreProfile.ofProperty().with(StoreProfile.Clock.MONOTONIC, Duration.ZERO));
    }

    /**
     * Creates a database under the given profile.
     *
     * @param clockMicros the store's clock, in microseconds since the epoch
     * @param seed        the seed for the random faults (duplicates, reordering, delays), for reproducible runs
     * @param profile     how the store behaves
     */
    public InMemoryDatabase(LongSupplier clockMicros, long seed, StoreProfile profile) {
        this.clockMicros = requireNonNull(clockMicros);
        this.random = new Random(seed);
        this.profile = requireNonNull(profile);
    }

    /**
     * Returns how the store behaves.
     *
     * @return the profile
     */
    public StoreProfile profile() {
        return profile;
    }

    /**
     * Opens a store of a cache instance on the given table.
     *
     * @param table the table of the cache
     * @return a new store, as one instance would hold it
     */
    public Store openStore(String table) {
        return openStore(table, new Object());
    }

    /**
     * Opens a store of a cache instance on the given table, whose reserved rows are read together with those of the
     * stores opened for the same client, as the caches of one application on one table.
     *
     * @param table  the table of the cache
     * @param client the client, as the application's data source or client object
     * @return a new store, as one instance would hold it
     */
    public Store openStore(String table, Object client) {
        InMemoryStore store = openFeed(table, client);
        return switch (profile.changes()) {
            case FEED -> store;
            case SCAN -> {
                ScanOnlyStore polled = new ScanOnlyStore(store) {
                    @Override
                    public void close() {
                        scanning.remove(this);
                        scansAtCommit.remove(this);
                        super.close();
                    }
                };
                scanning.add(polled);
                yield polled;
            }
            case NONE -> new StorageOnlyStore(store);
        };
    }

    /**
     * Opens a store of a cache instance on the given table with its feed and its scan, whatever the profile says: for
     * the contract tests of the feed and the scan, and for tests of the feed's faults.
     *
     * @param table the table of the cache
     * @return a new store, as one instance would hold it
     */
    public InMemoryStore openFeed(String table) {
        return openFeed(table, new Object());
    }

    private InMemoryStore openFeed(String table, Object client) {
        return new InMemoryStore(tables.computeIfAbsent(table, name -> new InMemoryTable(this, name)), client);
    }

    // one reserved row of several tables, as a store reads it for the caches of a client
    Map<String, Row> readReserved(String hash, Collection<String> names) {
        Map<String, Row> rows = new HashMap<>();
        for (String name : names) {
            InMemoryTable table = tables.get(name);
            Row row = table == null ? null : table.read(List.of(hash), Write.MAX_EXPIRY).get(hash);
            if (row != null) {
                rows.put(name, row);
            }
        }
        return rows;
    }

    // faults

    /**
     * Makes the next write operations fail. With {@code outcomeUnknown} the write commits (and announces itself)
     * before the failure is reported, as after a timeout once the write was sent; without, nothing commits.
     *
     * @param count          how many write operations fail
     * @param outcomeUnknown whether the failing writes commit
     */
    public void failNextWrites(int count, boolean outcomeUnknown) {
        faults.failNextWrites(count, outcomeUnknown);
    }

    /**
     * Makes the next writes of several rows fail after applying part of them, as an unordered bulk write does
     * (reported with {@link StoreException#afterPartlyApplied()}): the first half of each batch applies and announces
     * itself, the rest does not. Only where the profile writes row by row ({@link StoreProfile.Batch#PER_ROW}); an
     * atomic store fails the batch as a whole, before it commits. A write of one row fails before it commits.
     *
     * @param count how many write operations fail
     */
    public void failNextWritesPartly(int count) {
        faults.failNextWritesPartly(count);
    }

    /**
     * Steps the store's wall clock back, as NTP may: write times and ages follow it, and a later write can be stamped
     * before an earlier one. No effect on a monotonic clock ({@link StoreProfile.Clock#MONOTONIC}).
     *
     * @param amount how far
     */
    public synchronized void stepClockBack(Duration amount) {
        stepBackMicros += amount.toNanos() / 1_000;
    }

    /**
     * Steps the store's wall clock forward, as NTP may, or a failover onto a server whose clock is ahead: rows end
     * earlier on the real clock than when they were read. No effect on a monotonic clock
     * ({@link StoreProfile.Clock#MONOTONIC}).
     *
     * @param amount how far
     */
    public synchronized void stepClockForward(Duration amount) {
        stepBackMicros -= amount.toNanos() / 1_000;
    }

    /**
     * How long ago, on the store's clock, the row of the hash in the table passed its own expiry time
     * ({@code Write#expiresAfter}, as renewed by {@code Store#touch}), where it holds this value: for tests checking
     * that no instance serves a value its row has ended. Negative while the time is still ahead.
     *
     * @param table the table
     * @param hash  the hash of the key
     * @param value the value served, serialized
     * @return the microseconds past the row's own expiry time, or null where the row holds another value, none, or no
     * expiry time of its own
     */
    public @Nullable Long pastOwnEndMicros(String table, String hash, byte[] value) {
        InMemoryTable held = tables.get(table);
        return held == null ? null : held.pastOwnEndMicros(hash, value);
    }

    /**
     * Returns the updates since the last call that replaced a value still live by its own expiry time and ended more
     * than the tolerance later than it, described, for an expiry keeping a value's time on updates
     * ({@code DistributedExpiry#creating}), which never writes one.
     *
     * @param table           the table
     * @param toleranceMicros how much later an update may end: the store's clock's resolution
     * @return the updates found, empty if none
     */
    public List<String> takeLaterEnds(String table, long toleranceMicros) {
        InMemoryTable held = tables.get(table);
        return held == null ? List.of() : held.takeLaterEnds(toleranceMicros);
    }

    /**
     * Fails over to a replica that lacks the writes of the last window, as a store replicating asynchronously does
     * (MongoDB with {@code w:1}, Redis): every row goes back to its state before the window (to older versions, or
     * missing), the messages not delivered yet are lost, and every subscription is told about a gap. The store's own
     * sequence ({@link StoreProfile.Versioning#ASSIGNING_OWN}) is not set back.
     *
     * @param window how long before now the lost writes reach
     */
    public void failover(Duration window) {
        failover(window, false);
    }

    /**
     * Fails over as {@link #failover(Duration)} does, and sets the store's own sequence back to where it stood before
     * the window, as a promoted standby lacking the old primary's last records has it (PostgreSQL with an asynchronous
     * standby): the versions of the lost writes are drawn again, for other writes.
     *
     * @param window       how long before now the lost writes reach
     * @param sequenceBack whether the sequence goes back too
     * @return the rows the failover undid, by hash, each with its value now (null where it is missing or no value)
     */
    public Map<String, byte @Nullable []> failover(Duration window, boolean sequenceBack) {
        long since = nanoTime() - window.toNanos();
        if (sequenceBack) {
            synchronized (this) {
                while (!draws.isEmpty() && draws.peekLast()[0] >= since) {
                    sequence = draws.removeLast()[1];
                }
            }
        }
        Map<String, byte @Nullable []> undone = new HashMap<>();
        tables.values().forEach(table -> undone.putAll(table.undoSince(since)));
        tables.values().forEach(InMemoryTable::gap);
        return undone;
    }

    /**
     * Lets go of what is kept for a failover to undo and for the checks, and of the tombstones, which a store purges
     * once they are old: a test that measures the memory of the caches would measure these.
     */
    public void forgetThePast() {
        synchronized (this) {
            draws.clear();
        }
        tables.values().forEach(InMemoryTable::forgetThePast);
    }

    /**
     * Deletes a row silently, as a store evicting under memory pressure does (Redis with {@code maxmemory}): no
     * tombstone, no message, in every table.
     *
     * @param hash the row's hash
     */
    public void evict(String hash) {
        tables.values().forEach(table -> table.evict(hash));
    }

    /**
     * Loses a value row's write in a failover and writes another value at its very version, as a store assigning
     * versions does onto a new primary whose clock stands where the old one's stood (found 2026-11-10 on Valkey): the
     * version alone no longer tells the two values apart. Every subscription is told about the gap, then the later
     * write is announced. In every table holding the row as a value.
     *
     * @param hash  the row's hash
     * @param value the later value, serialized
     * @return whether a table held the row as a value
     */
    public boolean reuseVersion(String hash, byte[] value) {
        boolean reused = false;
        for (InMemoryTable table : tables.values()) {
            reused |= table.reuseVersion(hash, value);
        }
        return reused;
    }

    /**
     * Sets the probability that a message is lost without a gap reported, as a feed losing messages silently does
     * (Redis pub/sub across a disconnect it did not notice).
     *
     * @param probability between 0 and 1
     */
    public void setDropProbability(double probability) {
        faults.dropProbability = probability;
    }

    /**
     * Loses one message silently, without a gap reported: the nth from now (from 1) of a key the filter takes, counted
     * per subscription and, for the change scans (the polls), once per change, which no later scan reports then either.
     *
     * @param nth    which message, from 1; 0 for none
     * @param hashes the keys' hashes whose messages count
     */
    public void dropNth(int nth, Predicate<String> hashes) {
        faults.dropNth(nth, hashes);
    }

    /**
     * Returns whether the message {@link #dropNth(int, Predicate)} chose was lost.
     *
     * @return whether it was
     */
    public boolean dropped() {
        return faults.dropped();
    }

    /**
     * Has the reads of every connection but the writer's see a write only the given time after it applied, its
     * message delivered meanwhile: a message before its write is visible to a read on another connection (a read from
     * a replica behind the primary, a change stream ahead of a read's snapshot). The scans (the polls) see the rows
     * as they are; the conditional writes decide on them as they are, as a primary does.
     *
     * @param lag the lag, zero for none
     */
    public void setReadLag(Duration lag) {
        faults.readLagNanos = lag.toNanos();
    }

    /**
     * Something told of every change of a row, as it is committed (the specification's truth, {@code spec.Truth}).
     */
    public interface CommitObserver {

        /**
         * A row changed: written, renewed, removed, or put back by a failover.
         *
         * @param table   the table
         * @param hash    the row's hash
         * @param state   its state now, {@code null} where the row is gone
         * @param version its version now (0 where it is gone)
         * @param value   its value now, {@code null} where it holds none
         */
        void committed(String table, String hash, @Nullable State state, long version, byte @Nullable [] value);
    }

    /**
     * Tells the observer of every change of a row from now on, under the table's monitor, in the order of the changes.
     *
     * @param observer the observer, {@code null} for none
     */
    public void observeCommits(@Nullable CommitObserver observer) {
        commitObserver = observer;
    }

    /**
     * Returns how many calls the stores of this database answered or refused so far: every method of the store
     * interface, the subscriptions too (the specification's liveness, VISION.md, "Specification", part 5).
     *
     * @return the count
     */
    public long calls() {
        return calls.get();
    }

    // a call of a store of this database (InMemoryStore)
    void called() {
        calls.incrementAndGet();
    }

    // a row changed (InMemoryTable): the observer told, if any
    void committed(String table, String hash, @Nullable State state, long version, byte @Nullable [] value) {
        CommitObserver observer = commitObserver;
        if (observer != null) {
            observer.committed(table, hash, state, version, value);
        }
    }

    /**
     * Runs a step between two rows of a read of several rows where the profile does not read them at one instant
     * ({@link StoreProfile#snapshotReads()}), outside the table's monitor: a write committed there is seen by the rest
     * of the read, as with MongoDB's {@code $in}.
     *
     * @param step the step, {@code null} for none
     */
    public void setBetweenRows(@Nullable Runnable step) {
        faults.betweenRows = step;
    }

    /**
     * Makes the next read operations ({@code read}, {@code readVersions}) fail, without anything else failing.
     *
     * @param count how many reads fail
     */
    public void failNextReads(int count) {
        faults.failNextReads(count);
    }

    /**
     * Makes the scans the core polls ({@link StoreProfile.Changes#SCAN}) fail, or answer again, while every other
     * operation answers: the polling counterpart of {@link #interruptSubscriptions()}.
     *
     * @param failing whether the polls fail
     */
    public void setPollsFailing(boolean failing) {
        faults.pollsFailing = failing;
    }

    /**
     * Takes the store down or brings it back. While down, every operation fails and nothing is delivered; coming
     * back reports a gap to every subscription.
     *
     * @param down whether the store is down
     */
    public void setDown(boolean down) {
        boolean wasDown = faults.down;
        faults.down = down;
        if (wasDown && !down) {
            tables.values().forEach(table -> table.resume(false));
            tables.values().forEach(InMemoryTable::gap);
        } else if (!wasDown && down) {
            tables.values().forEach(InMemoryTable::dropUndelivered);
            tables.values().forEach(InMemoryTable::interrupt);
        }
    }

    /**
     * Interrupts every subscription while the store keeps answering: listeners get {@code onLost()} at once, messages
     * queue, and {@code resume()} fails until {@link #resumeSubscriptions(boolean)}.
     */
    public void interruptSubscriptions() {
        tables.values().forEach(InMemoryTable::interrupt);
    }

    /**
     * Lets interrupted subscriptions be resumed: the messages queued meanwhile follow, or are lost. Both are allowed
     * by the contract, since the core counts every resume as a gap.
     *
     * @param deliverMissed whether the messages queued meanwhile are delivered
     */
    public void resumeSubscriptions(boolean deliverMissed) {
        tables.values().forEach(table -> table.resume(deliverMissed));
    }

    /**
     * Loses every message not delivered yet and reports a gap to every subscription.
     */
    public void gap() {
        tables.values().forEach(InMemoryTable::gap);
    }

    /**
     * How a simulation runs the database (the core's simulated environment): its monotonic time, and the batches of
     * every subscription as scheduled tasks rather than on threads of their own.
     */
    public interface Simulation {

        /**
         * Returns the simulated monotonic time.
         *
         * @return nanoseconds
         */
        long nanoTime();

        /**
         * Runs the task once, after the delay of simulated time.
         *
         * @param task  the task
         * @param delay the delay
         */
        void runAfter(Runnable task, Duration delay);
    }

    /**
     * Runs the database on a simulation: its time (the journal a failover undoes) and its deliveries, each batch a
     * task after its delay (drawn from the seed, as before), so that a seed decides when messages arrive too. Set
     * before any subscription.
     *
     * @param simulation the simulation
     */
    public void simulate(Simulation simulation) {
        this.simulation = requireNonNull(simulation);
    }

    @Nullable Simulation simulation() {
        return simulation;
    }

    // a fault the database injects, without a stack trace: it says nothing a test needs, and logged on every outage
    // of a simulated run, nested deep on one thread, its traces took most of that run's time (found: 158,000 lines in
    // 30 runs)
    static <T extends Throwable> T injected(T fault) {
        fault.setStackTrace(new StackTraceElement[0]);
        return fault;
    }

    // the monotonic time: the simulation's, or System.nanoTime
    // the connection (InMemoryStore) making the current call: a read lag spares the writer's own reads
    static final ThreadLocal<@Nullable Object> CONNECTION = new ThreadLocal<>();

    long nanoTime() {
        Simulation current = simulation;
        return current == null ? System.nanoTime() : current.nanoTime();
    }

    /**
     * Holds delivery back until {@link #resumeDelivery()}; messages keep queueing.
     */
    public void pauseDelivery() {
        faults.paused = true;
    }

    /**
     * Resumes delivery held back by {@link #pauseDelivery()}.
     */
    public void resumeDelivery() {
        faults.paused = false;
        tables.values().forEach(InMemoryTable::wakeDeliveries);
    }

    /**
     * Returns whether every subscription has handed over everything committed so far (nothing queued, no batch on
     * its way); for tests waiting until the store has nothing left to deliver.
     *
     * @return whether delivery is idle
     */
    public boolean isIdle() {
        return tables.values().stream().allMatch(InMemoryTable::isIdle) && scanning.stream().allMatch(store ->
                store.scans() >= scansAtCommit.getOrDefault(store, 0L) + 2);
    }

    /**
     * Sets the probability that a message is delivered twice.
     *
     * @param probability between 0 and 1
     */
    public void setDuplicateProbability(double probability) {
        faults.duplicateProbability = probability;
    }

    /**
     * Reorders the messages of a delivered batch across keys (per key the commit order stays, and nothing moves
     * across a write of the control row, {@code Store#CONTROL_HASH}).
     *
     * @param reorder whether to reorder
     */
    public void setReorderAcrossKeys(boolean reorder) {
        faults.reorderAcrossKeys = reorder;
    }

    /**
     * Delays every delivered batch by a random duration up to the given one.
     *
     * @param maxDelay the maximum delay, zero for none
     */
    public void setDeliveryDelay(Duration maxDelay) {
        faults.maxDelayNanos = maxDelay.toNanos();
    }

    /**
     * Has the change scans (the polls) see the rows as they were the given time ago: a replica behind a
     * read/write-splitting proxy (ProxySQL, MaxScale), which sends the polls' plain {@code SELECT}s there, showing a
     * row late, stamped at the primary's time. The lag holds until changed, as a replica's does not drop between two
     * polls.
     *
     * @param lag the lag, zero for none
     */
    public void setScanLag(Duration lag) {
        faults.scanLagNanos = lag.toNanos();
        // the scans so far may have missed the latest commits: idle only after two more, as after a commit
        committed();
    }

    /**
     * Delays writes between taking their time and becoming visible, as a real store takes a write's time when the
     * statement runs and makes it visible at commit: a delayed write gets the write time of its start, waits a random
     * duration up to the given one outside the table's monitor, and is applied then. It holds its rows meanwhile, as a
     * real statement holds its row locks until it commits: another write of one of them waits for it (from now on,
     * also once the delay is set back to none), so that writes of a row apply in the order they took its locks.
     * Without, a later write of the row could apply first, and on a store assigning versions when it applies them
     * ({@link StoreProfile.Versioning#ASSIGNING_ADVANCES}) a delayed write would land above it, which no database lets
     * happen (found 2026-12-13: removed keys came back in a parity run with commits delayed).
     *
     * @param maxDelay    the maximum delay, zero for none
     * @param probability the share of writes delayed, between 0 and 1
     */
    public void setCommitDelay(Duration maxDelay, double probability) {
        if (!maxDelay.isZero() && !maxDelay.isNegative() && probability > 0) {
            faults.rowLocking = true;
        }
        faults.commitDelayNanos = maxDelay.toNanos();
        faults.commitDelayProbability = probability;
    }

    /**
     * Runs a step before every batch with a conditional write ({@code Store#write}) is applied, outside the table's
     * monitor: between an operation's read and its write, e.g. to run an {@code invalidateAll} there.
     *
     * @param step the step, {@code null} for none
     */
    public void setBeforeConditionalWrite(@Nullable Runnable step) {
        faults.beforeConditionalWrite = step;
    }

    /**
     * Runs a step after a write of the control row ({@code Store#CONTROL_HASH}, the core's {@code invalidateAll}) took
     * its write time and before it becomes visible, outside the table's monitor: the window between a write's time
     * and its commit, opened on purpose for the control row.
     *
     * @param step the step, {@code null} for none
     */
    public void setBeforeInvalidateAllApplies(@Nullable Runnable step) {
        faults.beforeInvalidateAllApplies = step;
    }

    // a write of the control row: its write time taken first, then the step, then the write at that time
    <T> T invalidating(Supplier<T> write) {
        Runnable step = faults.beforeInvalidateAllApplies;
        if (step == null) {
            return write(write);
        }
        commitTime.set(nextWriteTime());
        try {
            step.run();
            return write.get();
        } finally {
            commitTime.remove();
        }
    }

    // a write, delayed between its time and its effect if the fault says so
    <T> T write(Supplier<T> write) {
        long maxDelay = faults.commitDelayNanos;
        if (maxDelay <= 0 || nextDouble() >= faults.commitDelayProbability) {
            return write.get();
        }
        commitTime.set(nextWriteTime());
        try {
            LockSupport.parkNanos(nextLong(maxDelay));
            return write.get();
        } finally {
            commitTime.remove();
        }
    }

    // a write of the given rows of the table, holding their locks throughout once commits may be delayed
    // (setCommitDelay): a delayed write from before it takes its time until it applies, any other write while it
    // applies, so that a write of a row waits for a delayed one of it. None before, so that tests never delaying
    // commits (the model checking, the simulation) run as they always did
    <T> T write(InMemoryTable table, Collection<String> hashes, Supplier<T> write) {
        if (!faults.rowLocking) {
            return write(write);
        }
        Runnable unlock = table.lockRows(hashes);
        try {
            return write(write);
        } finally {
            unlock.run();
        }
    }

    void beforeConditionalWrite() {
        Runnable step = faults.beforeConditionalWrite;
        if (step != null) {
            step.run();
        }
    }

    // a write committed: the polled stores are idle again only after two more scans
    void committed() {
        scanning.forEach(store -> scansAtCommit.put(store, store.scans()));
    }

    // the store's time now: a monotonic clock never behind a write time handed out, so that no age is negative; a
    // wall clock as it reads, in its unit, where a write after the reading has a negative age
    synchronized long nowMicros() {
        if (profile.clock() == StoreProfile.Clock.MONOTONIC) {
            return Math.max(clockMicros.getAsLong(), lastWriteTime);
        }
        return wallClock();
    }

    // the time of a write (a delayed write keeps the one it took before it waited): a monotonic clock above every
    // earlier write time; a wall clock as it reads, repeats and steps back included
    synchronized long nextWriteTime() {
        Long pinned = commitTime.get();
        if (pinned != null) {
            return pinned;
        }
        if (profile.clock() == StoreProfile.Clock.MONOTONIC) {
            lastWriteTime = Math.max(lastWriteTime + 1, clockMicros.getAsLong());
            return lastWriteTime;
        }
        return wallClock();
    }

    // how far the store's clock is behind the steady one just now by the steps so far (negative: ahead); none for a
    // monotonic clock, which no step moves
    synchronized long behindMicros() {
        return profile.clock() == StoreProfile.Clock.MONOTONIC ? 0 : stepBackMicros;
    }

    private long wallClock() {
        long micros = clockMicros.getAsLong() - stepBackMicros;
        return profile.clock() == StoreProfile.Clock.MILLIS ? Math.floorDiv(micros, 1_000) * 1_000 : micros;
    }

    // the next value of the store's own sequence
    synchronized long nextSequence() {
        draws.addLast(new long[] {nanoTime(), sequence});
        if (draws.size() > DRAWS_KEPT) {
            draws.removeFirst();
        }
        return ++sequence;
    }

    synchronized double nextDouble() {
        return random.nextDouble();
    }

    synchronized int nextInt(int bound) {
        return random.nextInt(bound);
    }

    synchronized long nextLong(long bound) {
        return bound <= 0 ? 0 : random.nextLong(bound);
    }

    private static long systemMicros() {
        return ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now());
    }

    static final class Faults {

        private int failingWrites;
        private int partlyFailingWrites;
        private int failingReads;
        private boolean failingOutcomeUnknown;
        volatile boolean down;
        volatile boolean paused;
        volatile boolean pollsFailing;
        volatile long scanLagNanos;
        volatile double duplicateProbability;
        volatile boolean reorderAcrossKeys;
        volatile long maxDelayNanos;
        volatile long commitDelayNanos;
        // set once commits were ever delayed: writes hold their rows' locks from then on (setCommitDelay)
        volatile boolean rowLocking;
        volatile double commitDelayProbability;
        volatile @Nullable Runnable beforeConditionalWrite;
        volatile @Nullable Runnable beforeInvalidateAllApplies;
        volatile @Nullable Runnable betweenRows;
        volatile double dropProbability;
        volatile long readLagNanos;
        // dropNth: the countdown to the message lost, the keys whose messages count, those seen, and the one lost
        private int dropCountdown;
        private @Nullable Predicate<String> dropHashes;
        private final Set<String> dropSeen = new HashSet<>();
        private @Nullable String droppedMessage;

        synchronized void dropNth(int nth, Predicate<String> hashes) {
            dropCountdown = nth;
            dropHashes = hashes;
            dropSeen.clear();
            droppedMessage = null;
        }

        synchronized boolean dropped() {
            return droppedMessage != null;
        }

        // whether the message, named once per subscription or scan group, is the one lost
        synchronized boolean takeDrop(String message, String hash) {
            Predicate<String> counted = dropHashes;
            if (counted != null && counted.test(hash) && dropSeen.add(message) && --dropCountdown == 0) {
                droppedMessage = message;
            }
            return message.equals(droppedMessage);
        }

        synchronized void failNextWritesPartly(int count) {
            this.partlyFailingWrites = count;
        }

        synchronized boolean takePartialFailure() {
            if (partlyFailingWrites == 0) {
                return false;
            }
            partlyFailingWrites--;
            return true;
        }

        synchronized void failNextWrites(int count, boolean outcomeUnknown) {
            this.failingWrites = count;
            this.failingOutcomeUnknown = outcomeUnknown;
        }

        synchronized void failNextReads(int count) {
            this.failingReads = count;
        }

        synchronized boolean takeReadFailure() {
            if (failingReads == 0) {
                return false;
            }
            failingReads--;
            return true;
        }

        // returns null if the write succeeds, otherwise whether it commits before failing
        synchronized @Nullable Boolean takeWriteFailure() {
            if (failingWrites == 0) {
                return null;
            }
            failingWrites--;
            return failingOutcomeUnknown;
        }
    }
}
