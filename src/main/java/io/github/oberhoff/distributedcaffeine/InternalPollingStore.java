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
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
 * is announced again (ChangeScan#announce): the next polls report its rows as they are then, nothing of them changed,
 * not their versions nor their write times, so that a row an invalidateAll hid stays hidden and the writer's own copy
 * meets its own version in the message. Every other call passes through.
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
    // how often an announcement that was late itself is repeated by announceLater, enough for a store slow for a
    // moment. A store slower than the overlap for longer than that loses the writes of that time to the polls, as no
    // announcement lands in time then, found 2026-12-13 in an experiment after a nightly whose MySQL was slow
    private static final int LATE_ANNOUNCEMENTS = 3;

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
    // the subscriptions of this store not closed (subscribe), which a scan of its own outside the polls fails for too
    // (expiredSince)
    private final Set<Poller> pollers = ConcurrentHashMap.newKeySet();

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
    }

    // reads and maintenance without announcements: as they are

    @Override
    public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
        return store.read(hashes, maxAge);
    }

    @Override
    public @Nullable Placement placement() {
        return store.placement();
    }

    @Override
    public ReservedRows readReserved(String hash, Collection<String> discriminators) {
        return store.readReserved(hash, discriminators);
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

    // writes: timed, and announced again if a poll may have missed them

    @Override
    @SuppressWarnings("java:S1181") // rethrown as it is
    public WriteResult write(Collection<Write> writes) {
        long start = environment.nanoTime();
        WriteResult result;
        try {
            result = store.write(writes);
        } catch (RuntimeException | Error e) {
            if (isOutcomeUnknown(e)) {
                // by then it has landed or never will
                announceLater(timeout.multipliedBy(2), () -> hashesOf(writes));
            }
            throw e;
        }
        if (environment.nanoTime() - start > overlap.toNanos()) {
            // returned: committed, but maybe after a poll's window. Every row of the write, the refused ones too: an
            // announcement reports a row as it is, so at worst its newer write once more, at the version its writer
            // holds already
            announceLater(Duration.ZERO, () -> hashesOf(writes));
        }
        return result;
    }

    // whether a failed call may have committed: as the store says, and for anything else it cannot have said (an Error,
    // the heap full for a moment while its answer was read; announced by nothing before, found 2026-12-24 by
    // InternalPollingExplorationTest)
    private static boolean isOutcomeUnknown(Throwable failure) {
        return !(failure instanceof StoreException known) || known.isOutcomeUnknown();
    }

    private static List<String> hashesOf(Collection<Write> writes) {
        return writes.stream().map(Write::hash).distinct().toList();
    }

    // never announced: every scan reports the control row, whatever its times (ChangeScan), so a poll finds it however
    // late it commits
    @Override
    public WriteResult writeControl(Write control, Instant before) {
        return store.writeControl(control, before);
    }

    // which rows it expired is not returned: if late, the rows expired since the call began are announced
    @Override
    @SuppressWarnings("java:S1181") // rethrown as it is
    public int expire(Duration maxAge, long version, int limit) {
        long start = environment.nanoTime();
        try {
            int expired = store.expire(maxAge, version, limit);
            if (environment.nanoTime() - start > overlap.toNanos()) {
                announceLater(Duration.ZERO, () -> expiredSince(start));
            }
            return expired;
        } catch (RuntimeException | Error e) {
            if (isOutcomeUnknown(e)) {
                announceLater(timeout.multipliedBy(2), () -> expiredSince(start));
            }
            throw e;
        }
    }

    // the rows expired since the call that began at start (the environment's nanoTime), plus the overlap: measured
    // when the announcement runs. A window fixed when the call ended, twice the timeout plus the overlap, counted back
    // from an announcement that runs twice the timeout after the call failed (later still where the call took its
    // timeout to fail), no longer reached the rows a call of unknown outcome expired once the timeout was longer than
    // about half the overlap: they were announced by no poll and no announcement (found 2026-12-18 by
    // InternalPollingExplorationTest)
    // The only scan outside the polls. A store may fail a scan to tell of another server answering, once, whoever
    // scans (ChangeScan#changedWithin): taken here, that failure reached none of this store's polls, which went on
    // without a gap, the writes the failover lost held, and the announcement was lost too, every other cache
    // missing the rows. So it counts as a failed poll of this store's subscriptions (a gap once one succeeds), and
    // the announcement is tried once more (announceLater). Found 2026-12-18 by InternalPollingExplorationTest, with a
    // store whose subscription was lost (no polls of its own since the failover) expiring rows
    @SuppressWarnings("java:S1181") // an Error is a failed scan as well, rethrown
    private List<String> expiredSince(long start) {
        Duration window = Duration.ofNanos(environment.nanoTime() - start).plus(overlap);
        List<Change> changes;
        try {
            changes = scan.changedWithin(window);
        } catch (RuntimeException | Error e) {
            pollers.forEach(Poller::failedOutsidePolls);
            throw e;
        }
        return changes.stream().filter(change -> change.kind() == Change.Kind.EXPIRED)
                .map(change -> requireNonNull(change.hash())).toList();
    }

    // announces the rows again, in the background (ChangeScan#announce): best effort, a store not answering leaves
    // the late write unannounced, as it would be without it. An announcement slower than the overlap may have become
    // visible too late for every poll itself: then repeated, up to LATE_ANNOUNCEMENTS times (a store slow for a while);
    // never in normal operation, where an announcement is as fast as any write. Nothing of a row changes, so nothing
    // here needs undoing, whatever lands in between
    private void announceLater(Duration delay, Supplier<List<String>> hashes) {
        announceLater(delay, hashes, LATE_ANNOUNCEMENTS, true);
    }

    // scheduled for its effect, never canceled; an Error is a failed announcement as well
    @SuppressWarnings({"FutureReturnValueIgnored", "java:S1181"})
    private void announceLater(Duration delay, Supplier<List<String>> hashes, int lateRepeats, boolean retry) {
        Runnable announce = () -> {
            try {
                List<String> rows = hashes.get();
                if (rows.isEmpty()) {
                    return;
                }
                long start = environment.nanoTime();
                scan.announce(rows);
                if (environment.nanoTime() - start > overlap.toNanos() && lateRepeats > 0) {
                    announceLater(Duration.ZERO, () -> rows, lateRepeats - 1, true);
                }
            } catch (RuntimeException | Error e) {
                // tried once more at once: the failure may only have told of another server (expiredSince), or have
                // been an Error (the heap full for a moment), which ended the announcement, the late write told by
                // nothing (found 2026-12-24 by InternalPollingExplorationTest). A store that does not answer fails
                // again: the late write stays unannounced, as it would without the announcement
                if (retry) {
                    announceLater(Duration.ZERO, hashes, lateRepeats, false);
                }
            }
        };
        if (delay.isZero()) {
            execute(announce);
        } else {
            // not jittered, as maintenance is: the delay is the time by which the write has landed, and an
            // announcement up to a fifth earlier could run before it
            InternalMaintenance.scheduleOnce(environment, () -> execute(announce), delay);
        }
    }

    // an announcement on the store executor; none once it is closed, as the cache is then (its polling group ends there
    // too)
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
        pollers.add(poller);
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
                windows.keySet().forEach(memberScan -> requireNonNull(polling.get(memberScan)).hand(start, start, null,
                        e));
                return;
            }
            long end = environment.nanoTime();
            for (ChangeScan memberScan : windows.keySet()) {
                List<Change> found = changes.get(memberScan);
                requireNonNull(polling.get(memberScan)).hand(start, end, found == null ? List.of() : found, null);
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
        // how much further back than the overlap the next window reaches (nanoseconds): for its statement's wait. A
        // window is a duration the store counts back from when its statement runs, not from the poll's start, so a
        // statement waiting (for a connection of a pool, a lock, a slow server) moves it on by the wait, and the
        // overlap is for commits visible later than their write time. A wait longer than the previous one used the
        // overlap up, and a change committed late just after the previous poll fell in no window, this one's nor any
        // later one's (the audit by bug class, 2026-12-14, candidate C: "a poll's window moved on by its statement's
        // wait"; a growth of the wait by more than the overlap alone, then found by the explorer with a commit late by
        // less than it). So each window reaches back by this allowance too, twice the previous poll's time and at
        // least the overlap, and a poll whose time exceeded it, which may have left such a hole, is reported as a gap:
        // polls taking milliseconds never are, nor a store slow alike at every poll
        @GuardedBy("lock")
        private long slack = overlap.toNanos();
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
                return closed || lost ? null : Duration.ofNanos(start - polled + slack).plus(overlap);
            } finally {
                lock.unlock();
            }
        }

        // a scan of its store outside the polls failed (expiredSince): as a failed poll, a gap once one succeeds
        void failedOutsidePolls() {
            lock.lock();
            try {
                if (!closed && !lost) {
                    failed = true;
                }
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

        // what its group's poll found for it (polled). A listener failing, or an Error on the way (the heap full for a
        // moment), leaves the group's others handed theirs, and counts as a failed poll of this one: it may have missed
        // what it was told, so the next poll that succeeds tells it of a gap.
        // Passed on, its changes, remembered as delivered, came with no later poll and nothing told it so, and the
        // others were not told of a failure that comes once (found 2026-12-24 by InternalPollingExplorationTest)
        @SuppressWarnings("java:S1181")
        void hand(long start, long end, @Nullable List<Change> changes, @Nullable Throwable scanFailure) {
            try {
                polled(start, end, changes, scanFailure);
            } catch (RuntimeException | Error e) {
                LOGGER.log(System.Logger.Level.WARNING, name + ": Its listener failed; it is told of a gap once a poll "
                        + "succeeds", e);
                lock.lock();
                try {
                    if (!closed) {
                        failed = true;
                    }
                } finally {
                    lock.unlock();
                }
            }
        }

        // the changes of its scan, or the failure of the call. The control row's
        // change too, which the core takes as an invalidateAll: in every scan, so its entry below is renewed by every
        // poll and each of its versions delivered once. The version found by a subscription's first poll is delivered
        // too, though it may be older than the subscription: nothing tells, and once more is safe (the core applies a
        // version once, and revalidates)
        private void polled(long start, long end, @Nullable List<Change> changes, @Nullable Throwable scanFailure) {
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
                    long took = end - start;
                    long next = Math.max(2 * took, overlap.toNanos());
                    messages.addAll(undelivered(start, requireNonNull(changes), Math.max(slack, next)));
                    polled = start;
                    gap = failed || took > slack;
                    slack = next;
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
        // written before the last poll's start minus the overlap and the time a window reaches back (slack) is outside
        // every later window (with twice the overlap for the clocks: the window is measured by the store's), so
        // forgotten. Not the control row's, which every
        // scan reports: forgotten over a loss (no poll renewed it), its unchanged version came again after the resume,
        // and the core, which a gap makes take the next control row whatever its version, cleared L1 once more (found
        // 2026-12-14 by the review of an instance's own action taken for another's). A new version still comes
        @GuardedBy("lock")
        private List<Change> undelivered(long start, List<Change> changes, long reachingBack) {
            long reportable = polled - overlap.toNanos() * 2 - reachingBack;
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
            pollers.remove(this);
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
