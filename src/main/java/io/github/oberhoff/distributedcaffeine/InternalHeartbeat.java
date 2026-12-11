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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongUnaryOperator;

/**
 * The heartbeat of the change feed (VISION.md, "Heartbeat"): a feed can stop delivering without any error (a silent
 * feed), and the cache would believe it is in step while it misses every change. Each instance invalidates a reserved
 * key every interval and expects the announcement of that very beat before its next one: its exact version, which only
 * this beat has, since a key's versions only grow and the store refuses an equal one. A beat missed makes the feed
 * silent: what the cache holds is no longer trusted. "It or a larger version" would not do: with two writable primaries
 * (a split brain, a failover that left the old primary taking writes), an instance's commands may reach one and its
 * reader the other, whose beats of other instances, at larger versions, would pass for its own while it misses every
 * write of its own side (VISION.md, "Heartbeat", and History, 2026-12-09). A polled store keeps "or larger": a poll
 * returns a key's latest version only, read from the commands' own data source, so a later beat there proves the own
 * one was stored where the poll reads. Two beats failing in a row count as a missed one: the feed's health cannot be
 * proven, and the store guard does not see the failures, as a beat bypasses it (a connection left on a node taking no
 * writes, whose reads still answer, while its reader receives nothing). The next announcement of the reserved key ends
 * the silence with a gap, since what was announced meanwhile may be lost.
 *
 * @author Andreas Oberhoff
 */
final class InternalHeartbeat {

    // the hash of the reserved key; the built-in hashes are hex, and a custom hash equal to it is refused
    static final String HASH = "#heartbeat";

    private final InternalVersion clock;
    private final LongUnaryOperator beat;
    private final Runnable silenced;
    private final Runnable resumed;
    // whether only the exact version counts (a feed of its own), or it or a larger one (polled)
    private final BooleanSupplier exact;
    // since the last tick: the largest version announced, polled; the versions announced, with a feed of its own. The
    // own beat's echo may arrive before its version is known here (the store answers after it committed), so arrivals
    // are kept, at most one per beat of each instance in an interval, and cleared when the next beat goes out; so is
    // the largest, as a beat heard before proves nothing about a later one (a beat far ahead, lost in a failover,
    // would otherwise count for every own beat after it)
    private final AtomicLong received = new AtomicLong();
    private final Set<Long> arrived = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean silent = new AtomicBoolean();
    // the version of the last beat sent, 0 if none was (the store did not answer, or the guard was open)
    private volatile long sent;
    // whether the last beat failed (the guard closed, the store refusing or failing it)
    private volatile boolean failed;

    // clock: the cache instance's, which proposes its other versions too; beat: invalidates the reserved key at the
    // proposed version and returns the version it was announced at (the store's, where it assigns one), 0 if the store
    // cannot be asked now or refused it; exact: whether the feed is the store's own (not polled); silenced and resumed:
    // run once when a beat was missed, and once when the feed delivers again
    InternalHeartbeat(InternalVersion clock, LongUnaryOperator beat, BooleanSupplier exact, Runnable silenced,
                      Runnable resumed) {
        this.clock = clock;
        this.exact = exact;
        this.beat = beat;
        this.silenced = silenced;
        this.resumed = resumed;
    }

    // one interval passed: checks the last beat, sends the next. Not run concurrently with itself. A beat the guard did
    // not let through (it returns 0) proves nothing and silences nothing, the store being down the guard's business; a
    // beat failing a second time in a row silences the feed as a missed one would, about as soon (found: a Redis cache
    // left on a demoted node served a value its store had lost for a minute, VISION.md, "Open work")
    @SuppressWarnings("java:S1181") // an error counts as a failed beat
    void tick() {
        long last = sent;
        if (last != 0 && !(exact.getAsBoolean() ? arrived.contains(last) : received.get() >= last)
                && silent.compareAndSet(false, true)) {
            silenced.run();
        }
        // before the next beat goes out, so that its echo is never cleared; one of an earlier beat arriving late is
        // dropped, its beat already counted missed
        arrived.clear();
        received.set(0);
        long sentNow;
        boolean failedNow = false;
        try {
            sentNow = beat.applyAsLong(clock.fresh());
        } catch (RuntimeException | Error e) {
            sentNow = 0;
            failedNow = true;
        }
        if (failedNow && failed && silent.compareAndSet(false, true)) {
            silenced.run();
        }
        failed = failedNow;
        sent = sentNow;
    }

    // the reserved key was announced, by this instance or another
    void received(long version) {
        if (exact.getAsBoolean()) {
            arrived.add(version);
        } else {
            received.accumulateAndGet(version, Math::max);
        }
        if (silent.compareAndSet(true, false)) {
            resumed.run();
        }
    }

    boolean isSilent() {
        return silent.get();
    }
}
