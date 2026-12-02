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
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.stream.Collectors;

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
 *
 * @author Andreas Oberhoff
 */
final class InternalPollingStore implements Store, ChangeFeed {

    private static final System.Logger LOGGER = System.getLogger(DistributedCaffeine.class.getPackageName());

    static final Duration POLL_OVERLAP = Duration.ofSeconds(2);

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
        Set<String> hashes = new LinkedHashSet<>();
        writes.forEach(write -> hashes.add(write.hash()));
        return rewritingIfLate(hashes, () -> store.write(writes));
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

    private Set<String> expiredWithin(Duration window) {
        return scan.changedWithin(window).stream().filter(change -> change.kind() == Change.Kind.EXPIRED)
                .map(change -> requireNonNull(change.hash())).collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private <T> T rewritingIfLate(Set<String> hashes, Supplier<T> write) {
        long start = environment.nanoTime();
        try {
            T result = write.get();
            if (environment.nanoTime() - start > overlap.toNanos()) {
                // returned: committed, but maybe after a poll's window. Rewritten before the write returns, as part of
                // it, not in the background: an invalidateAll its caller issues afterwards then comes after the
                // rewrite, which in the background could rewrite rows after it and bring them back (found on MariaDB
                // and MySQL, a large putAll; see rewriteValues for one running concurrently)
                rewriteNow(hashes);
            }
            return result;
        } catch (StoreException e) {
            if (e.isOutcomeUnknown()) {
                rewriteLater(timeout.multipliedBy(2), () -> hashes); // by then it has landed or never will
            }
            throw e;
        }
    }

    // rewrites the keys as they are now, conditionally on their version and at a version above it: a newer write
    // announces itself, a deleted row has nothing to announce, a row hidden by the cut-off stays hidden (rewritten, it
    // would come back); best effort, a failure only leaves what the overlap left. Never the control row: every scan
    // reports it, whatever its write time (ChangeScan), so a poll finds it however late it commits. Rewriting it would
    // give it a new write time and hide every row written since (found 2026-11-12 with the rewrite this replaced)
    @SuppressWarnings("FutureReturnValueIgnored") // the delayed rewrite is scheduled for its effect, never cancelled
    private void rewriteLater(Duration delay, Supplier<Set<String>> hashes) {
        Runnable rewrite = () -> {
            try {
                rewrite(hashes.get());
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
    private void rewriteNow(Set<String> hashes) {
        try {
            rewrite(hashes);
        } catch (RuntimeException e) {
            // the store does not answer: the late write stays unannounced, as it would without the rewrite
        }
    }

    private void rewrite(Set<String> hashes) {
        Set<String> values = new LinkedHashSet<>(hashes);
        values.remove(Store.CONTROL_HASH);
        if (!values.isEmpty()) {
            rewriteValues(values);
        }
    }

    // value rows and tombstones as they are now; the control row is read only to leave the rows it hides alone. An
    // invalidateAll landing between that read and the rewrite (here or on any instance) would otherwise let the rewrite
    // give rows written before it a write time after it, and bring them back after invalidateAll returned (found by
    // InternalCoreTest on MariaDB and MySQL, a large putAll rewritten while it ran). So the control row is read again
    // after the rewrite, as a load checks the cut-off after its write: if it moved, every row the rewrite applied is
    // invalidated, conditionally on the version it applied, so that a newer write meanwhile stays. Where the new
    // cut-off is a backdated one, which may not have hidden the row, that costs a load of it, never a value that should
    // be gone
    private void rewriteValues(Set<String> hashes) {
        List<String> toRead = new ArrayList<>(hashes);
        toRead.add(Store.CONTROL_HASH);
        Map<String, Row> read = store.read(toRead, Duration.ofNanos(Long.MAX_VALUE));
        Row control = read.get(Store.CONTROL_HASH);
        List<Write> writes = new ArrayList<>();
        read.forEach((hash, row) -> {
            // a row the control row hides stays hidden (rewritten, it would come back)
            if (!hash.equals(Store.CONTROL_HASH) && (control == null || row.age().compareTo(control.age()) < 0)) {
                writes.add(rewrite(hash, row));
            }
        });
        if (writes.isEmpty()) {
            return;
        }
        WriteResult result = store.write(writes);
        Row after = store.read(List.of(Store.CONTROL_HASH), Duration.ofNanos(Long.MAX_VALUE))
                .get(Store.CONTROL_HASH);
        if (after == null || (control != null && after.version() == control.version())) {
            return;
        }
        List<Write> undo = new ArrayList<>();
        for (Write write : writes) {
            if (!result.isRefused(write)) {
                long applied = result.version(write);
                undo.add(Write.tombstone(write.hash(), clock.next(applied)).ifVersion(applied));
            }
        }
        if (!undo.isEmpty()) {
            store.write(undo);
        }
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

    // a closed executor ends the polling with the cache
    private boolean execute(Runnable task) {
        try {
            executor.execute(task);
            return true;
        } catch (RejectedExecutionException e) {
            return false;
        }
    }

    // the feed

    @Override
    public ChangeSubscription subscribe(ChangeListener listener) {
        Poller poller = new Poller(listener);
        poller.schedule();
        return poller;
    }

    // what a subscription tells of its polls (InternalCore#feedUp): the poller's own, or a cache's started without its
    // store, passing on its poller's
    interface PollStatus {

        // whether the latest poll failed: changes may be missed until one succeeds
        boolean isFailing();
    }

    // one subscription: polls on the store executor, one poll at a time
    final class Poller implements ChangeSubscription, PollStatus {

        private final ChangeListener listener;
        private final AtomicReference<@Nullable ScheduledFuture<?>> task = new AtomicReference<>();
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

        void schedule() {
            if (!closed) {
                task.set(InternalMaintenance.schedule(environment, () -> {
                    if (!execute(this::poll)) {
                        closed = true;
                    }
                }, interval));
            }
        }

        private void poll() {
            List<Change> messages = new ArrayList<>();
            Throwable failure = null;
            // the failure that began a run of failed polls, logged once, as the poll succeeding again is
            RuntimeException began = null;
            boolean gap = false;
            lock.lock();
            try {
                if (closed || lost) {
                    return;
                }
                long start = environment.nanoTime();
                try {
                    // the control row's change too, which the core takes as an invalidateAll: in every scan, so its
                    // entry below is renewed by every poll and each of its versions delivered once. The version found
                    // by a subscription's first poll is delivered too, though it may be older than the subscription:
                    // nothing tells, and once more is safe (the core applies a version once, and revalidates)
                    List<Change> changes = scan.changedWithin(Duration.ofNanos(start - polled).plus(overlap));
                    // a change written before the last poll's start minus the overlap is outside every later window
                    // (with twice the overlap for the clocks: the window is measured by the store's)
                    long reportable = polled - overlap.toNanos() * 2;
                    delivered.values().removeIf(entry -> entry.polled() - reportable < 0);
                    for (Change change : changes) {
                        Delivered before = delivered.put(change.hash(), new Delivered(change.version(), start));
                        if (before == null || before.version() != change.version()) {
                            messages.add(change);
                        }
                    }
                    polled = start;
                    gap = failed;
                    failed = false;
                } catch (RuntimeException e) {
                    if (!failed) {
                        began = e;
                    }
                    failed = true;
                    if (Duration.ofNanos(start - polled).compareTo(grace) > 0) {
                        lost = true;
                        failure = e;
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
            schedule();
        }

        // from now on: a resume is a gap anyway; trying once, so that a store still down fails it
        @Override
        public void resume() {
            if (closed) {
                return;
            }
            probe();
            boolean restart;
            lock.lock();
            try {
                restart = lost;
                lost = false;
                polled = environment.nanoTime();
            } finally {
                lock.unlock();
            }
            if (restart) {
                schedule();
            }
        }

        @Override
        public void close() {
            closed = true;
            ScheduledFuture<?> scheduled = task.get();
            if (scheduled != null) {
                scheduled.cancel(false);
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
