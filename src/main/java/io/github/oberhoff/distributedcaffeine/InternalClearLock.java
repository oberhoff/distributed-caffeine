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
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The lock between the atomic map operations and this instance's own {@code invalidateAll} (VISION.md,
 * "{@code invalidateAll} by the store's time, hidden on read"): an operation holds the shared side from its
 * decision to its commit, {@code invalidateAll} the exclusive side while it writes the control row and clears L1, so
 * that an operation is atomic per key against it, as in Caffeine.
 * <p>
 * Its state in fields, changed under a {@code ReentrantLock} held only for the change, never across the store calls or
 * Caffeine's: rather than {@code ReentrantReadWriteLock}, which Lincheck's model checker reports as hung once more
 * locking happens inside it (Caffeine's own lock in {@code clear}, checked 2026-10-28 with a probe); and rather than
 * the monitor ({@code synchronized} with {@code wait}), which pins a virtual thread's carrier while it waits on Java 21
 * to 23 (JEP 491 lifted it in 24): the operations waiting for an {@code invalidateAll}, each for its store round trip,
 * would each hold a carrier. Shared holds are reentrant per thread (a remapping function may run an atomic operation on
 * another key); an exclusive holder waiting blocks new shared holders, but not a thread already holding the shared
 * side, so neither starves nor deadlocks the other. The exclusive holder is let in again at once, to either side: the
 * user's removal listener on a direct executor runs inside {@code invalidateAll}'s clear of L1, on its thread, and an
 * atomic operation it ran waited for that thread (the fresh audit, 2026-12-23). Waits are not interrupted: an
 * interrupt is kept for the caller.
 *
 * @author Andreas Oberhoff
 */
final class InternalClearLock {

    // the shared holds per thread holding any, so that a thread holding the shared side is let in again at once. An
    // entry only while its thread holds the lock, changed by that thread alone: nothing is left in any thread once an
    // operation ends, as a ThreadLocal kept per thread would leave a value in every pool thread for every cache, closed
    // ones included until the JDK expunged them (and an application server's leak detector warns of)
    private final Map<Thread, Integer> holders = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();
    // signaled whenever the state changes in a way a waiter waits for: one condition for both sides, as the monitor's
    // notifyAll was, so that the fairness between them stays as it was
    private final Condition changed = lock.newCondition();
    @GuardedBy("lock")
    private int readers;
    @GuardedBy("lock")
    private int writersWaiting;
    @GuardedBy("lock")
    private boolean writing;
    // the thread holding the exclusive side, and how often (reentered from inside its own hold)
    @GuardedBy("lock")
    private @Nullable Thread writer;
    @GuardedBy("lock")
    private int writes;

    void lockShared() {
        Thread current = Thread.currentThread();
        if (holders.computeIfPresent(current, (thread, held) -> held + 1) != null) {
            return;
        }
        lock.lock();
        try {
            // the exclusive holder enters at once (see above)
            while (writer != current && (writing || writersWaiting > 0)) {
                changed.awaitUninterruptibly();
            }
            readers++;
        } finally {
            lock.unlock();
        }
        holders.put(current, 1);
    }

    void unlockShared() {
        Thread current = Thread.currentThread();
        Integer held = holders.get(current);
        if (held == null) {
            throw new IllegalStateException("The shared side is not held by this thread");
        }
        if (held > 1) {
            holders.put(current, held - 1);
            return;
        }
        holders.remove(current);
        lock.lock();
        try {
            if (--readers == 0) {
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    // refused inside an atomic operation of the same thread, which would wait for itself (Caffeine likewise forbids
    // changing the cache from inside a remapping function)
    void lockExclusive() {
        if (holders.containsKey(Thread.currentThread())) {
            throw new IllegalStateException("invalidateAll() cannot be called from inside an atomic map operation "
                    + "(compute, merge, replace and similar methods) of the same cache");
        }
        lock.lock();
        try {
            if (writer == Thread.currentThread()) {
                writes++;
                return;
            }
            writersWaiting++;
            try {
                while (writing || readers > 0) {
                    changed.awaitUninterruptibly();
                }
            } finally {
                writersWaiting--;
            }
            writing = true;
            writer = Thread.currentThread();
            writes = 1;
        } finally {
            lock.unlock();
        }
    }

    void unlockExclusive() {
        lock.lock();
        try {
            if (--writes > 0) {
                return;
            }
            writer = null;
            writing = false;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
