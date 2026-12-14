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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * A store without a change feed of its own but with a ChangeScan, made into one by the core (VISION.md, "The polling
 * feed"). Every poll interval it reads the changes written since its last poll plus an overlap (a write takes its time
 * before it becomes visible), and the control row of invalidateAll in every poll, whatever its write time (a backdated
 * one is stamped before every window: VISION.md, "Refill while serving"). A poll failing for longer than the grace
 * period of tombstones minus the overlap may have missed deletes, so delivery is reported lost. A shorter failure is
 * reported as a gap once a poll succeeds again: the next poll reads from the same point, but a store that failed over
 * meanwhile may have lost writes the caches learned of, which no scan of the new primary can report (a key it has no
 * row of at all), so what is held is checked against the store (found with MySQL's asynchronous replication, VISION.md
 * "MariaDB and MySQL"); a store noticing another server answering fails its scan once for that reason. A write of this
 * instance that may have committed too late for every poll (its call slower than the overlap, or its outcome unknown)
 * is written again: its keys rewritten as they are, conditionally on their version, so that a poll finds them. Every
 * other call passes through.
 * <p>
 * The subscriptions whose scans one call can serve together (ChangeScan#scanGroup, such as the caches of one table of
 * one database) poll together: one schedule and one call per interval for all of them (PollGroup), each still with its
 * own window, its failures and its loss (VISION.md, "One poll per table, not per cache"). A scan without a group polls
 * alone, as a group of one.
 *
 * @author Andreas Oberhoff
 */
final class InternalPollingStore implements Store, ChangeFeed {

    private static final System.Logger LOGGER = System.getLogger(DistributedCaffeine.class.getPackageName());

    static final Duration POLL_OVERLAP = Duration.ofSeconds(2);
    // how often a rewrite that was late itself is repeated (rewrite): enough for a store slow for a moment; a store
    // slower than the overlap for longer than that loses the writes of that time to the polls, as no rewrite lands in
    // time then
    private static final int LATE_REWRITES = 3;
    // how often the check of a rewrite that could not be checked is tried, a timeout apart
    private static final int UNDO_ATTEMPTS = 100;

    // the cache's, for its log messages (Adapter#toString)
    private final String name;
    private final Store store;
    private final ChangeScan scan;
    private final Duration interval;
    private final Duration overlap;
    // how long polls may fail before delivery counts as lost: the grace period of tombstones minus the overlap, after
    // which a delete may have gone unseen
    private final Duration grace;
    private final Duration timeout;
    private final Executor executor;
    private final InternalEnvironment environment;
    // the rewrite of a changed row proposes its version like a cache instance (above the row's, read just before)
    private final InternalVersion clock;

    // environment: the timing of polls and the scheduling of the next one
    // each a setting of its own, all given by the builder: an object would only group them
    @SuppressWarnings("java:S107")
    InternalPollingStore(String name, Store store, ChangeScan scan, Duration interval, Duration overlap,
                         Duration grace, Duration timeout, Executor executor, InternalEnvironment environment) {
        this.name = name;
        this.store = store;
        this.scan = scan;
        this.interval = interval;
        this.overlap = overlap;
        this.grace = grace;
        this.timeout = timeout;
        this.executor = executor;
        this.environment = environment;
        this.clock = new InternalVersion(environment, ignored -> {
        });
    }

    // reads and maintenance without announcements: as they are

    @Override
    public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
        return store.read(hashes, maxAge);
    }

    @Override
    public VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
        return store.readVersions(hashes, maxAge);
    }

    @Override
    public ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
        return store.scan(after, limit, maxAge);
    }

    @Override
    public long countValues(Duration maxAge) {
        return store.countValues(maxAge);
    }

    // silent, so nothing for a poll to miss: passes through
    @Override
    public int touch(Collection<Touch> touches) {
        return store.touch(touches);
    }

    @Override
    public int pruneToSize(long maxSize, Duration minAge, int limit) {
        return store.pruneToSize(maxSize, minAge, limit);
    }

    @Override
    public int pruneTombstones(Duration retention, int limit) {
        return store.pruneTombstones(retention, limit);
    }

    @Override
    public Duration clockAllowance() {
        return store.clockAllowance();
    }

    @Override
    public Instant time() {
        return store.time();
    }

    @Override
    public void close() {
        store.close();
    }

    // writes: timed, and rewritten if a poll may have missed them

    @Override
    public WriteResult write(Collection<Write> writes) {
        long start = environment.nanoTime();
        WriteResult result;
        try {
            result = store.write(writes);
        } catch (StoreException e) {
            if (e.isOutcomeUnknown()) {
                Map<String, Expected> landed = new LinkedHashMap<>();
                writes.forEach(write -> landed.put(write.hash(), new Expected(write.version(), write)));
                rewriteLater(timeout.multipliedBy(2), () -> landed); // by then it has landed or never will
            }
            throw e;
        }
        if (environment.nanoTime() - start <= overlap.toNanos()) {
            return result;
        }
        // returned: committed, but maybe after a poll's window. Rewritten before the write returns, as part of it, not
        // in the background: an invalidateAll its caller issues afterwards then comes after the rewrite, which in the
        // background could rewrite rows after it and bring them back (found on MariaDB and MySQL, a large putAll; see
        // rewriteValues for one running concurrently). Only the rows it applied, at the versions it applied them
        Map<String, Expected> applied = new LinkedHashMap<>();
        writes.stream().filter(write -> !result.isRefused(write))
                .forEach(write -> applied.put(write.hash(), new Expected(result.version(write), null)));
        return asRewritten(writes, result, rewriteNow(applied));
    }

    // the write's result with each row the rewrite repeated at the write's own version reported at the rewrite's: the
    // writer holds its value at the version the store now has, so that the rewrite's message is its own echo. At the
    // write's, the message came above it and was taken for another writer's change: the writer dropped its own copy
    // (INVALIDATE) or read it again (UPDATE). Found 2026-12-14, the parity test on MySQL in the nightlies: a key
    // missing right after its write, slower than the overlap. A row the rewrite read at another version was written
    // again meanwhile and keeps the write's, so that the newer write applies over it; a rewrite repeated later in the
    // background (itself late, rewrite) comes as another writer's change again, the store slow for a while then
    private static WriteResult asRewritten(Collection<Write> writes, WriteResult result, Rewritten rewritten) {
        Map<String, Long> assigned = new HashMap<>(result.assigned());
        for (Write write : writes) {
            Long applied = rewritten.applied().get(write.hash());
            Long read = rewritten.read().get(write.hash());
            if (!result.isRefused(write) && applied != null && read != null && read == result.version(write)) {
                assigned.put(write.hash(), applied);
            }
        }
        return new WriteResult(result.refused(), assigned);
    }

    // never rewritten: every scan reports the control row, whatever its write time (ChangeScan), so a poll finds it
    // however late it commits
    @Override
    public WriteResult writeControl(Write control, Instant before) {
        return store.writeControl(control, before);
    }

    // which rows it expired is not returned: if late, the expired rows of the window are rewritten
    @Override
    public int expire(Duration maxAge, long version, int limit) {
        long start = environment.nanoTime();
        try {
            int expired = store.expire(maxAge, version, limit);
            Duration took = Duration.ofNanos(environment.nanoTime() - start);
            if (took.compareTo(overlap) > 0) {
                rewriteLater(Duration.ZERO, () -> expiredWithin(took.plus(overlap)));
            }
            return expired;
        } catch (StoreException e) {
            if (e.isOutcomeUnknown()) {
                Duration window = timeout.multipliedBy(2).plus(overlap);
                rewriteLater(timeout.multipliedBy(2), () -> expiredWithin(window));
            }
            throw e;
        }
    }

    // the rows expired within the window, each at the version its expiry gave it
    private Map<String, Expected> expiredWithin(Duration window) {
        Map<String, Expected> expired = new LinkedHashMap<>();
        scan.changedWithin(window).stream().filter(change -> change.kind() == Change.Kind.EXPIRED)
                .forEach(change -> expired.put(requireNonNull(change.hash()), new Expected(change.version(), null)));
        return expired;
    }

    // a row as the write a rewrite repeats left it: at the version that write applied, or, where its outcome is
    // unknown, at the version it proposed or with its content (a store applying a version of its own). A row found
    // otherwise was written again since and announced itself: rewritten, its rewrite came above the version its writer
    // holds, which took it for another writer's change and dropped or read again its own copy; so was a row a
    // conditional write was refused by (found 2026-12-14 by the review of an instance's own action taken for another's)
    private record Expected(long version, @Nullable Write write) {

        boolean matches(Row row) {
            if (row.version() == version) {
                return true;
            }
            Write unknown = write;
            if (unknown == null || (row.state() == State.TOMBSTONE) != unknown.isTombstone()) {
                return false;
            }
            return unknown.isTombstone() || Arrays.equals(row.value(), unknown.value());
        }
    }

    // rewrites the keys as they are now, conditionally on their version and at a version above it: a newer write
    // announces itself, a deleted row has nothing to announce, a row hidden by the cut-off stays hidden (rewritten, it
    // would come back); best effort, a failure only leaves what the overlap left. Never the control row: every scan
    // reports it, whatever its write time (ChangeScan), so a poll finds it however late it commits. Rewriting it would
    // give it a new write time and hide every row written since (found 2026-11-12 with the rewrite this replaced)
    private void rewriteLater(Duration delay, Supplier<Map<String, Expected>> hashes) {
        rewriteLater(delay, hashes, LATE_REWRITES);
    }

    @SuppressWarnings("FutureReturnValueIgnored") // the delayed rewrite is scheduled for its effect, never cancelled
    private void rewriteLater(Duration delay, Supplier<Map<String, Expected>> hashes, int lateRewrites) {
        Runnable rewrite = () -> {
            try {
                rewrite(hashes.get(), lateRewrites);
            } catch (RuntimeException e) {
                // the store does not answer: the late write stays unannounced, as it would without the rewrite
            }
        };
        if (delay.isZero()) {
            execute(rewrite);
        } else {
            InternalMaintenance.schedule(environment, () -> execute(rewrite), delay);
        }
    }

    // best effort, as rewriteLater: a store not answering leaves the late write unannounced, as it would without the
    // rewrite
    private Rewritten rewriteNow(Map<String, Expected> hashes) {
        try {
            return rewrite(hashes, LATE_REWRITES);
        } catch (RuntimeException e) {
            // the store does not answer: the late write stays unannounced, as it would without the rewrite
            return Rewritten.NONE;
        }
    }

    // what a rewrite applied: per row the version it read and the one it applied at (none undone); and whether it was
    // late itself
    private record Rewritten(Map<String, Long> read, Map<String, Long> applied, boolean late) {
        static final Rewritten NONE = new Rewritten(Map.of(), Map.of(), false);
    }

    // a rewrite slower than the overlap may have committed too late for every poll, as the write it repeats: then
    // repeated, in the background, up to lateRewrites times (a store slow for a while; found 2026-12-13, an experiment
    // after a nightly whose MySQL was slow: the write and its one rewrite both missed, the other instances kept their
    // copies). Never in normal operation, where a rewrite is as fast as any write
    private Rewritten rewrite(Map<String, Expected> hashes, int lateRewrites) {
        Map<String, Expected> values = new LinkedHashMap<>(hashes);
        values.remove(Store.CONTROL_HASH);
        if (values.isEmpty()) {
            return Rewritten.NONE;
        }
        Rewritten rewritten = rewriteValues(values);
        if (rewritten.late() && lateRewrites > 0) {
            // the rows as this rewrite left them
            Map<String, Expected> again = new LinkedHashMap<>();
            rewritten.applied().forEach((hash, version) -> again.put(hash, new Expected(version, null)));
            rewriteLater(Duration.ZERO, () -> again, lateRewrites - 1);
        }
        return rewritten;
    }

    // value rows and tombstones as they are now; the control row is read only to leave the rows it hides alone. An
    // invalidateAll landing between that read and the rewrite (here or on any instance) would otherwise let the rewrite
    // give rows written before it a write time after it, and bring them back after invalidateAll returned (found by
    // InternalCoreTest on MariaDB and MySQL, a large putAll rewritten while it ran). So the control row is read again
    // after the rewrite, as a load checks the cut-off after its write: if it moved, every row the rewrite applied is
    // invalidated, conditionally on the version it applied, so that a newer write meanwhile stays. Where the new
    // cut-off is a backdated one, which may not have hidden the row, that costs a load of it, never a value that should
    // be gone
    // what it applied, and whether its write was late (slower than the overlap)
    private Rewritten rewriteValues(Map<String, Expected> hashes) {
        List<String> toRead = new ArrayList<>(hashes.keySet());
        toRead.add(Store.CONTROL_HASH);
        Map<String, Row> read = store.read(toRead, Duration.ofNanos(Long.MAX_VALUE));
        Row control = read.get(Store.CONTROL_HASH);
        List<Write> writes = new ArrayList<>();
        Map<String, Long> versionsRead = new HashMap<>();
        read.forEach((hash, row) -> {
            // a row the control row hides stays hidden (rewritten, it would come back)
            Expected expected = hashes.get(hash);
            if (expected != null && expected.matches(row)
                    && (control == null || row.age().compareTo(control.age()) < 0)) {
                writes.add(rewrite(hash, row));
                versionsRead.put(hash, row.version());
            }
        });
        if (writes.isEmpty()) {
            return Rewritten.NONE;
        }
        long start = environment.nanoTime();
        WriteResult result;
        try {
            result = store.write(writes);
        } catch (StoreException e) {
            if (e.isOutcomeUnknown()) {
                // it may have applied, at versions unknown (a store assigning its own applies none proposed)
                Map<String, Landed> unknown = new HashMap<>();
                writes.forEach(write -> unknown.put(write.hash(),
                        new Landed(Landed.UNKNOWN, requireNonNull(versionsRead.get(write.hash())), write)));
                undoLater(control, unknown, UNDO_ATTEMPTS);
            }
            throw e;
        }
        boolean late = environment.nanoTime() - start > overlap.toNanos();
        // per row the version the rewrite applied it at, the refused ones left out
        Map<String, Long> applied = new HashMap<>();
        Map<String, Landed> landed = new HashMap<>();
        writes.stream().filter(write -> !result.isRefused(write)).forEach(write -> {
            applied.put(write.hash(), result.version(write));
            landed.put(write.hash(), new Landed(result.version(write), requireNonNull(versionsRead.get(write.hash())),
                    write));
        });
        try {
            if (!undoIfOvertaken(control, landed)) {
                return new Rewritten(versionsRead, applied, late);
            }
        } catch (RuntimeException e) {
            // the check could not tell: settled in the background, the rewrite reported as none
            undoLater(control, landed, UNDO_ATTEMPTS);
            throw e;
        }
        // undone: the rows invalidated, nothing left to repeat
        return Rewritten.NONE;
    }

    // a row the rewrite wrote: at the version it applied, or, where its outcome is unknown, at a version unknown
    // (UNKNOWN), told by the content it wrote at a version other than the one it read
    private record Landed(long version, long read, Write write) {

        static final long UNKNOWN = -1;
    }

    // whether an invalidateAll overtook the rewrite (the control row moved since it was read before the rewrite): then
    // every row it applied is invalidated, conditionally on the version it applied, so that a newer write meanwhile
    // stays. A row of a rewrite whose outcome is unknown is found by its content: a store assigning its own versions
    // applies none the rewrite proposed (found 2026-12-14, the CI's PostgreSQL profile). A newer write of the same
    // content meanwhile is invalidated as well: a miss, never a value that should be gone
    private boolean undoIfOvertaken(@Nullable Row control, Map<String, Landed> rewritten) {
        Row after = store.read(List.of(Store.CONTROL_HASH), Duration.ofNanos(Long.MAX_VALUE))
                .get(Store.CONTROL_HASH);
        if (after == null || (control != null && after.version() == control.version())) {
            return false;
        }
        List<String> unknown = rewritten.entrySet().stream()
                .filter(entry -> entry.getValue().version() == Landed.UNKNOWN).map(Map.Entry::getKey).toList();
        Map<String, Row> rows = unknown.isEmpty() ? Map.of()
                : store.read(unknown, Duration.ofNanos(Long.MAX_VALUE));
        List<Write> undo = new ArrayList<>();
        rewritten.forEach((hash, landed) -> {
            long version = landed.version();
            if (version == Landed.UNKNOWN) {
                Row row = rows.get(hash);
                version = row != null && row.version() != landed.read() && wrote(row, landed.write())
                        ? row.version() : Landed.UNKNOWN;
            }
            if (version != Landed.UNKNOWN) {
                undo.add(Write.tombstone(hash, clock.next(version)).ifVersion(version));
            }
        });
        if (!undo.isEmpty()) {
            store.write(undo);
        }
        return true;
    }

    // whether the row holds what the write wrote: a tombstone, or its value
    private static boolean wrote(Row row, Write write) {
        return write.isTombstone() ? row.state() != State.VALUE
                : row.state() == State.VALUE && Arrays.equals(row.value(), write.value());
    }

    // the check of a rewrite that may have applied but could not be checked (its write's outcome unknown, or the
    // control row's second read failing), in the background until the store answers: taken for "nothing applied", a
    // row from before an invalidateAll landing meanwhile came back with the rewrite's write time, after the
    // invalidateAll had returned (found 2026-12-14 by the review of state changed before a call that fails)
    @SuppressWarnings("FutureReturnValueIgnored") // scheduled for its effect, never cancelled
    private void undoLater(@Nullable Row control, Map<String, Landed> rewritten, int attempts) {
        if (rewritten.isEmpty() || attempts == 0) {
            return;
        }
        InternalMaintenance.schedule(environment, () -> execute(() -> {
            try {
                undoIfOvertaken(control, rewritten);
            } catch (RuntimeException e) {
                undoLater(control, rewritten, attempts - 1);
            }
        }), timeout);
    }

    // a row written again as it is, at a version above its own and only if it still has that version: a newer write
    // announces itself, a deleted row has nothing to announce. A value's own maximum age goes with it, what was left
    // of it when read (StoreConfigurer#expireEverywhereAfter)
    private Write rewrite(String hash, Row row) {
        long version = clock.next(row.version());
        byte[] value = row.value();
        if (row.state() != State.VALUE || value == null) {
            return Write.tombstone(hash, version).ifVersion(row.version());
        }
        Write write = Write.value(hash, row.key(), value, version).ifVersion(row.version());
        Duration expiresAfter = row.expiresAfter();
        if (expiresAfter == null) {
            return write;
        }
        Duration left = expiresAfter.minus(row.age());
        return write.expiring(left.isNegative() ? Duration.ZERO : left);
    }

    // a rewrite on the store executor; none once it is closed, as the cache is then (its polling group ends there too)
    private void execute(Runnable task) {
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            // shut down with the cache: nothing left to announce; otherwise once a thread is to be had
            if (!InternalExecutors.isShutdown(executor)) {
                InternalMaintenance.scheduleOnce(environment, () -> execute(task), interval);
            }
        }
    }

    // the feed

    @Override
    public ChangeSubscription subscribe(ChangeListener listener) {
        Poller poller = new Poller(listener);
        PollGroup.join(this, poller);
        return poller;
    }

    // the polling groups of the JVM, by what decides when and where a poll runs besides the scans' own group: the
    // interval, the overlap, the store executor and the environment (each by identity but the durations). Caches
    // differing in any of them poll apart, a cache with an executor of its own alone
    @GuardedBy("GROUPS")
    private static final Map<GroupKey, PollGroup> GROUPS = new HashMap<>();

    private record GroupKey(Object scanGroup, Duration interval, Duration overlap, Executor executor,
                            InternalEnvironment environment) {
    }

    // a subscription's place in its group: the group, and its scan there
    private record Membership(PollGroup group, ChangeScan scan) {
    }

    // the subscriptions polled together: one schedule, one call (ChangeScan#changedWithin(Map)) per interval, its
    // changes handed to each member, which keeps everything else of its own (its last poll, its failures, its loss
    // after the grace, what it delivered). Reference-counted by its members: the schedule ends with the last one's close
    private static final class PollGroup {

        private final @Nullable GroupKey key;
        private final Duration interval;
        private final Executor executor;
        private final InternalEnvironment environment;
        // guarded by the lock: the members, by their scan; whether a poll is scheduled or running (the next one is
        // scheduled when it ends); whether the group ended (no member left, or its executor refuses)
        private final ReentrantLock lock = new ReentrantLock();
        @GuardedBy("lock")
        private final Map<ChangeScan, Poller> members = new java.util.LinkedHashMap<>();
        @GuardedBy("lock")
        private boolean active;
        @GuardedBy("lock")
        private boolean ended;
        @GuardedBy("lock")
        private @Nullable ScheduledFuture<?> task;

        private PollGroup(@Nullable GroupKey key, InternalPollingStore store) {
            this.key = key;
            this.interval = store.interval;
            this.executor = store.executor;
            this.environment = store.environment;
        }

        // the poller into the group of its store's scan (a new one, or alone without a scan group), polled from the
        // group's next poll on
        static void join(InternalPollingStore store, Poller poller) {
            Object scanGroup = store.scan.scanGroup();
            if (scanGroup == null) {
                new PollGroup(null, store).add(store.scan, poller);
                return;
            }
            GroupKey key = new GroupKey(scanGroup, store.interval, store.overlap, store.executor, store.environment);
            while (true) {
                PollGroup group;
                synchronized (GROUPS) {
                    group = GROUPS.computeIfAbsent(key, ignored -> new PollGroup(key, store));
                }
                if (group.add(store.scan, poller)) {
                    return;
                }
                // ended meanwhile, its last member gone: a new group
                synchronized (GROUPS) {
                    GROUPS.remove(key, group);
                }
            }
        }

        // the members' scans in one call, each member handed its changes, or the call's failure. Made through a scan
        // polled now, not the one the group was made with: that member may have left, and an adapter may release what
        // its store holds on close, which would fail every later poll of the others. Members are keyed by their scan:
        // the core subscribes each store once (InternalCore, InternalPendingStore)
        @SuppressWarnings("java:S1181") // an error is a failed poll, must not end the polls for good
        private void scanAndHand(long start, Map<ChangeScan, Duration> windows, Map<ChangeScan, Poller> polling) {
            Map<ChangeScan, List<Change>> changes;
            try {
                changes = windows.keySet().iterator().next().changedWithin(windows);
            } catch (RuntimeException | Error e) {
                windows.keySet().forEach(memberScan -> requireNonNull(polling.get(memberScan)).polled(start, null, e));
                return;
            }
            for (ChangeScan memberScan : windows.keySet()) {
                List<Change> found = changes.get(memberScan);
                requireNonNull(polling.get(memberScan)).polled(start, found == null ? List.of() : found, null);
            }
        }

        // false if the group ended before
        private boolean add(ChangeScan memberScan, Poller poller) {
            lock.lock();
            try {
                if (ended) {
                    return false;
                }
                members.put(memberScan, poller);
                poller.membership.set(new Membership(this, memberScan));
                if (!active) {
                    active = true;
                    scheduleLocked();
                }
                return true;
            } finally {
                lock.unlock();
            }
        }

        void remove(ChangeScan memberScan, Poller poller) {
            boolean last;
            lock.lock();
            try {
                members.remove(memberScan, poller);
                last = members.isEmpty();
                if (last) {
                    ended = true;
                    ScheduledFuture<?> scheduled = task;
                    if (scheduled != null) {
                        scheduled.cancel(false);
                    }
                }
            } finally {
                lock.unlock();
            }
            if (last && key != null) {
                synchronized (GROUPS) {
                    GROUPS.remove(key, this);
                }
            }
        }

        @GuardedBy("lock")
        private void scheduleLocked() {
            task = InternalMaintenance.schedule(environment, () -> {
                try {
                    executor.execute(this::poll);
                } catch (RejectedExecutionException e) {
                    if (InternalExecutors.isShutdown(executor)) {
                        // ends the polling with the caches using it
                        end();
                    } else {
                        scheduleNext();
                    }
                }
            }, interval);
        }

        private void end() {
            List<Poller> left;
            lock.lock();
            try {
                ended = true;
                active = false;
                left = new ArrayList<>(members.values());
                members.clear();
            } finally {
                lock.unlock();
            }
            left.forEach(Poller::stop);
            if (key != null) {
                synchronized (GROUPS) {
                    GROUPS.remove(key, this);
                }
            }
        }

        // one poll; then the next one scheduled while a member is left, however this one ended
        private void poll() {
            try {
                pollOnce();
            } finally {
                scheduleNext();
            }
        }

        private void scheduleNext() {
            lock.lock();
            try {
                if (ended || members.isEmpty()) {
                    active = false;
                } else {
                    scheduleLocked();
                }
            } finally {
                lock.unlock();
            }
        }

        // every member that polls (not lost, not closed), each by its own window from the same start, in one call
        private void pollOnce() {
            long start = environment.nanoTime();
            Map<ChangeScan, Poller> polling = new java.util.LinkedHashMap<>();
            lock.lock();
            try {
                polling.putAll(members);
            } finally {
                lock.unlock();
            }
            Map<ChangeScan, Duration> windows = new java.util.LinkedHashMap<>();
            polling.forEach((memberScan, poller) -> {
                Duration window = poller.window(start);
                if (window != null) {
                    windows.put(memberScan, window);
                }
            });
            if (!windows.isEmpty()) {
                scanAndHand(start, windows, polling);
            }
        }
    }

    // what a subscription tells of its polls (InternalCore#feedUp): the poller's own, or a cache's started without its
    // store, passing on its poller's
    interface PollStatus {

        // whether the latest poll failed: changes may be missed until one succeeds
        boolean isFailing();

        // whether changes are polled at all: not for a cache started without a store that has a feed of its own, and
        // not before it is connected
        boolean isPolled();
    }

    // one subscription: polled by its group on the store executor, one poll at a time
    final class Poller implements ChangeSubscription, PollStatus {

        private final ChangeListener listener;
        // the group polling it and its scan there, set as it joins (PollGroup#add)
        private final AtomicReference<@Nullable Membership> membership = new AtomicReference<>();
        // a ReentrantLock rather than the monitor: a poll queries the store under it, and on Java 21 to 23 a virtual
        // thread (the store executor may run on them) blocked inside a monitor pins its carrier (JEP 491 lifted it in
        // 24)
        private final ReentrantLock lock = new ReentrantLock();
        // guarded by the lock: when the last successful poll began (the environment's nanoTime), and whether delivery
        // was reported lost (no further polls until resumed)
        @GuardedBy("lock")
        private long polled;
        @GuardedBy("lock")
        private boolean lost;
        // whether a poll failed since the last successful one (a gap to report): written under the lock, read without
        // it, as every read of the core asks (isFailing), and must not wait for a poll in progress
        private volatile boolean failed;
        // guarded by the lock: the changes delivered while a poll can still report them again (within its overlap), by
        // hash: the version and when the poll began. Each change is delivered once: one reported again carries
        // nothing new, and as a message it would drop an operation in flight on its key (which cannot compare
        // versions yet), and the control row's would make the core look at it again
        @GuardedBy("lock")
        private final Map<String, Delivered> delivered = new HashMap<>();
        private volatile boolean closed;

        Poller(ChangeListener listener) {
            this.listener = listener;
            this.polled = environment.nanoTime();
        }

        // whether the latest poll failed: changes may be missed until one succeeds (and reports the gap); the core
        // trusts no copy meanwhile and shows it as DEGRADED, also on an instance that neither reads nor writes through
        // the store
        @Override
        public boolean isFailing() {
            return failed;
        }

        @Override
        public boolean isPolled() {
            return true;
        }

        // the window of a poll beginning now: since its last successful poll, plus the overlap; null if it does not
        // poll (closed, or lost until resumed)
        @Nullable Duration window(long start) {
            lock.lock();
            try {
                return closed || lost ? null : Duration.ofNanos(start - polled).plus(overlap);
            } finally {
                lock.unlock();
            }
        }

        // the group ended without it (its executor was shut down): it polls no more, which shows as failing polls, so
        // that no copy is trusted
        void stop() {
            closed = true;
            failed = true;
        }

        // what its group's poll found for it: the changes of its scan, or the failure of the call. The control row's
        // change too, which the core takes as an invalidateAll: in every scan, so its entry below is renewed by every
        // poll and each of its versions delivered once. The version found by a subscription's first poll is delivered
        // too, though it may be older than the subscription: nothing tells, and once more is safe (the core applies a
        // version once, and revalidates)
        void polled(long start, @Nullable List<Change> changes, @Nullable Throwable scanFailure) {
            List<Change> messages = new ArrayList<>();
            Throwable failure = null;
            // the failure that began a run of failed polls, logged once, as the poll succeeding again is
            Throwable began = null;
            boolean gap = false;
            lock.lock();
            try {
                if (closed || lost) {
                    return;
                }
                if (scanFailure == null) {
                    messages.addAll(undelivered(start, requireNonNull(changes)));
                    polled = start;
                    gap = failed;
                    failed = false;
                } else {
                    if (!failed) {
                        began = scanFailure;
                    }
                    failed = true;
                    if (Duration.ofNanos(start - polled).compareTo(grace) > 0) {
                        lost = true;
                        failure = scanFailure;
                    }
                }
            } finally {
                lock.unlock();
            }
            if (began != null) {
                LOGGER.log(System.Logger.Level.WARNING, name + ": Polling the store for changes failed; changes may "
                        + "be missed until a poll succeeds: " + began.getMessage());
            }
            if (failure != null) {
                listener.onLost(failure);
                return;
            }
            if (gap) {
                LOGGER.log(System.Logger.Level.INFO, name + ": Polling the store for changes succeeded again");
                listener.onGap();
            }
            if (!messages.isEmpty()) {
                listener.onChanges(messages);
            }
        }

        // the changes not delivered yet, each now remembered as delivered by the poll beginning at start. A change
        // written before the last poll's start minus the overlap is outside every later window (with twice the overlap
        // for the clocks: the window is measured by the store's), so forgotten. Not the control row's, which every
        // scan reports: forgotten over a loss (no poll renewed it), its unchanged version came again after the resume,
        // and the core, which a gap makes take the next control row whatever its version, cleared L1 once more (found
        // 2026-12-14 by the review of an instance's own action taken for another's). A new version still comes
        @GuardedBy("lock")
        private List<Change> undelivered(long start, List<Change> changes) {
            long reportable = polled - overlap.toNanos() * 2;
            delivered.entrySet().removeIf(entry -> !Store.CONTROL_HASH.equals(entry.getKey())
                    && entry.getValue().polled() - reportable < 0);
            List<Change> fresh = new ArrayList<>();
            for (Change change : changes) {
                Delivered before = delivered.put(change.hash(), new Delivered(change.version(), start));
                if (before == null || before.version() != change.version()) {
                    fresh.add(change);
                }
            }
            return fresh;
        }

        // from now on: a resume is a gap anyway; trying once, so that a store still down fails it
        @Override
        public void resume() {
            if (closed) {
                return;
            }
            probe();
            lock.lock();
            try {
                lost = false;
                polled = environment.nanoTime();
            } finally {
                lock.unlock();
            }
        }

        // leaves its group, whose schedule ends with its last member
        @Override
        public void close() {
            closed = true;
            Membership current = membership.get();
            if (current != null) {
                current.group().remove(current.scan(), this);
            }
        }

        // a change delivered: its version, and when the poll that delivered it began (the environment's nanoTime)
        private record Delivered(long version, long polled) {
        }

        // one read of the control row: whether the store answers (it fails otherwise)
        private void probe() {
            store.read(List.of(Store.CONTROL_HASH), Duration.ofNanos(Long.MAX_VALUE));
        }
    }
}
