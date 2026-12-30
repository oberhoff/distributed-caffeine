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
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * A cache's subscription: what the store delivers is queued and processed serially on the store executor (one drain at
 * a time, in delivery order), so the store's listening thread never calls into the cache and no thread of its own is
 * needed per cache. A failure while processing counts as a gap, since messages may then have been lost. A cache that
 * falls behind (more messages pending than MAXIMUM_PENDING: its executor busy, its store slow) first compacts what is
 * pending to the newest message per key and kind, which a write storm on few keys shrinks to a handful; only where
 * that many different keys are still pending does it drop them and revalidate instead, as after a gap, rather than
 * letting the queue grow without bound.
 *
 * @author Andreas Oberhoff
 */
final class InternalDelivery implements ChangeListener {

    private static final int MAXIMUM_BATCH = 1_000;
    static final int MAXIMUM_PENDING = 100_000;

    private enum Marker {
        GAP,
        LOST,
        RESUMED
    }

    private final Executor executor;
    private final Consumer<List<Change>> onMessages;
    private final Runnable onGap;
    private static final System.Logger LOGGER = System.getLogger(DistributedCaffeine.class.getPackageName());

    private final Runnable onLost;
    private final Runnable onResumed;
    // how many losses the store reported, counted as they are queued (onResumed)
    @GuardedBy("lock")
    private long losses;
    // the batches and markers in delivery order, and the messages the batches hold: taken by the store's listening
    // thread and the drain alike, each for a moment (a compaction, rare, for a few milliseconds)
    private final ReentrantLock lock = new ReentrantLock();
    @GuardedBy("lock")
    private final Deque<Object> queue = new ArrayDeque<>();
    @GuardedBy("lock")
    private int pending;
    private final AtomicBoolean draining = new AtomicBoolean();
    private final String name;
    // the bound past which pending messages are compacted, then dropped: MAXIMUM_PENDING but in a simulation
    private final int maximumPending;
    // whether pending messages were dropped for a gap since the last drain looked
    private final AtomicBoolean overflowed = new AtomicBoolean();
    private volatile boolean closed;
    private final LongSupplier nanoTime;
    // when the messages being processed were queued (the oldest of them); written by the one drain
    private volatile long queuedAt;

    // messages delivered at once, and when they were queued
    private record Batch(List<Change> changes, long queuedAt) {
    }

    // name: the cache's, for its log messages (Adapter#toString)
    InternalDelivery(String name, Executor executor, Consumer<List<Change>> onMessages, Runnable onGap,
                     Runnable onLost, Runnable onResumed) {
        this(name, executor, onMessages, onGap, onLost, onResumed, MAXIMUM_PENDING, System::nanoTime);
    }

    @SuppressWarnings("java:S107") // one caller beside the tests, which names each part of its own
    InternalDelivery(String name, Executor executor, Consumer<List<Change>> onMessages, Runnable onGap,
                     Runnable onLost, Runnable onResumed, int maximumPending, LongSupplier nanoTime) {
        this.name = name;
        this.maximumPending = maximumPending;
        this.nanoTime = nanoTime;
        this.executor = executor;
        this.onMessages = onMessages;
        this.onGap = onGap;
        this.onLost = onLost;
        this.onResumed = onResumed;
    }

    @Override
    public void onChanges(List<Change> messages) {
        if (closed) {
            return;
        }
        lock.lock();
        try {
            queue.add(new Batch(List.copyOf(messages), nanoTime.getAsLong()));
            pending += messages.size();
            if (pending > maximumPending) {
                compact();
            }
            if (pending > maximumPending) {
                dropMessages();
                overflowed.set(true);
            }
        } finally {
            lock.unlock();
        }
        schedule();
    }

    // a gap the store reports (a history it could no longer resume from, its rows removed at once, a poll after
    // failed ones): logged here, once for every store, whose adapters log the cause where they know it
    @Override
    public void onGap() {
        LOGGER.log(System.Logger.Level.INFO, name + ": Changes may have been missed; what is held is checked against "
                + "the store");
        enqueue(Marker.GAP);
    }

    @Override
    public void onLost(Throwable cause) {
        LOGGER.log(System.Logger.Level.WARNING, name + ": The change feed lost delivery; resuming", cause);
        enqueue(Marker.LOST);
    }

    // when the messages being processed were queued, by the environment's clock: how far this cache is behind
    // (InternalHeartbeat#received). Asked while they are processed
    long queuedAt() {
        return queuedAt;
    }

    // the losses reported so far, to be given to onResumed
    long losses() {
        lock.lock();
        try {
            return losses;
        } finally {
            lock.unlock();
        }
    }

    // the core resumed the feed, having seen that many losses before: queued as a gap that ends them, unless another
    // loss was reported since; false then
    boolean onResumed(long seen) {
        lock.lock();
        try {
            if (losses != seen) {
                return false;
            }
            if (!closed) {
                queue.add(Marker.RESUMED);
            }
        } finally {
            lock.unlock();
        }
        LOGGER.log(System.Logger.Level.INFO, name + ": Changes may have been missed; what is held is checked against "
                + "the store");
        schedule();
        return true;
    }

    private void enqueue(Marker marker) {
        if (closed) {
            return;
        }
        lock.lock();
        try {
            queue.add(marker);
            if (marker == Marker.LOST) {
                losses++;
            }
        } finally {
            lock.unlock();
        }
        schedule();
    }

    // nothing queued and no drain running (tests)
    boolean isIdle() {
        lock.lock();
        try {
            return queue.isEmpty() && !overflowed.get() && !draining.get();
        } finally {
            lock.unlock();
        }
    }

    void close() {
        closed = true;
        lock.lock();
        try {
            queue.clear();
            pending = 0;
        } finally {
            lock.unlock();
        }
    }

    private void schedule() {
        if (!closed && draining.compareAndSet(false, true)) {
            try {
                executor.execute(this::drain);
            } catch (RejectedExecutionException e) {
                // closing: nothing is drained any more; or no thread to be had: drained with the next message, the
                // heartbeat's at the latest
                draining.set(false);
            }
        }
    }

    /**
     * Fallen behind: each run of batches between two markers becomes the newest message per key and kind, in version
     * order, so that pending memory follows the keys changed, not the writes. Applying it does what applying them all
     * does: a message raises the key's minimum and drops older copies (InternalCore#apply), which a newer one of the
     * same kind does at least as far, and every observation is of the newest version (the clock, the control row,
     * applied once per version anyway). The heartbeat's messages stay every one: each instance expects its own beat's
     * exact version (InternalHeartbeat), and there are at most a few per instance and interval. Per kind, not per key,
     * as the kinds differ in effect (an expiry is
     * ignored with the maximum age for the store only, a write read or dropped). Never across a marker, so the order
     * of gaps and losses is kept. Counted messages (DistributedStats) then count the compacted ones.
     */
    @GuardedBy("lock")
    private void compact() {
        Deque<Object> compacted = new ArrayDeque<>();
        Map<String, Change> run = new LinkedHashMap<>();
        int count = 0;
        long oldest = 0; // of the run
        for (Object item : queue) {
            if (item instanceof Batch batch) {
                oldest = run.isEmpty() ? batch.queuedAt() : oldest;
                for (Change change : batch.changes()) {
                    run.merge(slot(change), change, (held, next) -> next.version() >= held.version() ? next : held);
                }
            } else {
                count += flush(run, oldest, compacted);
                compacted.add(item);
            }
        }
        count += flush(run, oldest, compacted);
        queue.clear();
        queue.addAll(compacted);
        pending = count;
    }

    // what a message is compacted with: the newest of its key and kind, a beat with none (see compact)
    private static String slot(Change change) {
        return InternalHeartbeat.HASH.equals(change.hash()) ? change.hash() + '@' + change.version()
                : change.kind().name() + ':' + change.hash();
    }

    // a run compacted, in version order and batches of at most MAXIMUM_BATCH; returns its messages
    private static int flush(Map<String, Change> run, long queuedAt, Deque<Object> into) {
        if (run.isEmpty()) {
            return 0;
        }
        List<Change> changes = new ArrayList<>(run.values());
        run.clear();
        changes.sort(Comparator.comparingLong(Change::version));
        for (int from = 0; from < changes.size(); from += MAXIMUM_BATCH) {
            into.add(new Batch(List.copyOf(changes.subList(from, Math.min(changes.size(), from + MAXIMUM_BATCH))),
                    queuedAt));
        }
        return changes.size();
    }

    // still too many different keys pending: the batches dropped (the markers kept, in order), a gap reported by the
    // drain; the heartbeat's messages kept (see compact), so that falling behind is not taken for a silent feed as well
    @GuardedBy("lock")
    private void dropMessages() {
        int kept = 0;
        Deque<Object> remaining = new ArrayDeque<>();
        for (Object item : queue) {
            if (item instanceof Batch batch) {
                List<Change> beats = batch.changes().stream()
                        .filter(change -> InternalHeartbeat.HASH.equals(change.hash())).toList();
                if (!beats.isEmpty()) {
                    remaining.add(new Batch(beats, batch.queuedAt()));
                    kept += beats.size();
                }
            } else {
                remaining.add(item);
            }
        }
        queue.clear();
        queue.addAll(remaining);
        pending = kept;
    }

    // the next item to deliver, consecutive batches as one (a store may deliver one message at a time, as PostgreSQL
    // does), so that the reads of a batch (population) stay batched; never across a marker, so the order is kept
    private @Nullable Object next() {
        lock.lock();
        try {
            Object item = queue.poll();
            if (!(item instanceof Batch first)) {
                return item;
            }
            pending -= first.changes().size();
            if (!(queue.peek() instanceof Batch)) {
                return first;
            }
            List<Change> merged = new ArrayList<>(first.changes());
            while (merged.size() < MAXIMUM_BATCH && queue.peek() instanceof Batch following) {
                queue.poll();
                pending -= following.changes().size();
                merged.addAll(following.changes());
            }
            return new Batch(merged, first.queuedAt());
        } finally {
            lock.unlock();
        }
    }

    private void drain() {
        try {
            boolean more = true;
            while (!closed && more) {
                more = drainOne();
            }
        } finally {
            draining.set(false);
            if (!closed && (!isEmpty() || overflowed.get())) {
                schedule();
            }
        }
    }

    private boolean isEmpty() {
        lock.lock();
        try {
            return queue.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    // one step of draining: an overflow reported, or one item delivered; false once the queue is empty. A listener
    // failing is reported as a gap
    @SuppressWarnings("java:S1181") // an error must not lose the changes left in the batch
    private boolean drainOne() {
        if (overflowed.getAndSet(false)) {
            LOGGER.log(System.Logger.Level.WARNING, name + ": The cache fell behind the change feed (more than "
                    + maximumPending + " keys with changes pending); they are dropped, and what is held is checked "
                    + "against the store");
            gap();
            return true;
        }
        Object item = next();
        if (item == null) {
            return false;
        }
        try {
            deliver(item);
        } catch (RuntimeException | Error e) {
            // an Error too (the heap full for a moment, a class missing in a value): what was left of the batch was
            // dropped without a trace before (found by the review of 2026-12-11)
            LOGGER.log(System.Logger.Level.WARNING, name + ": Applying changes failed; what is held is checked against "
                    + "the store", e);
            gap();
        }
        return true;
    }

    // a gap told to the core, tried once more where it fails (an Error too, the heap full for a moment): given up, the
    // copies stayed trusted after changes were lost. Failing again, it ends this drain, which goes on with what is
    // left (drain)
    @SuppressWarnings("java:S1181") // an error must not lose the gap
    private void gap() {
        try {
            onGap.run();
        } catch (RuntimeException | Error e) {
            onGap.run();
        }
    }

    private void deliver(Object item) {
        if (item instanceof Marker marker) {
            switch (marker) {
                case GAP -> onGap.run();
                case LOST -> onLost.run();
                case RESUMED -> onResumed.run();
            }
        } else if (item instanceof Batch batch) {
            queuedAt = batch.queuedAt();
            onMessages.accept(batch.changes());
        }
    }
}
