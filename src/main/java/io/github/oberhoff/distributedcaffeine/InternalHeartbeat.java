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

import io.github.oberhoff.distributedcaffeine.spi.Store;

import java.time.Duration;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.function.LongUnaryOperator;

/**
 * The heartbeat of the change feed (VISION.md, "Heartbeat"): a feed can stop delivering without any error (a silent
 * feed), and the cache would believe it is in step while it misses every change. A beat invalidates a reserved key, and
 * its announcement arriving proves the way from the store to this cache. One beat per interval does for every instance
 * of a cache, whichever sends it:
 * <ul>
 * <li><b>Heard:</b> a beat of any instance starts the wait anew, and nothing is sent.</li>
 * <li><b>None heard</b> for an interval: this instance beats itself, and expects the announcement of that very beat
 * within another one.</li>
 * <li><b>The own beat missed:</b> the feed is silent, and what the cache holds is no longer trusted. The next
 * announcement of the reserved key ends the silence with a gap, since what was announced meanwhile may be lost.</li>
 * </ul>
 * No instance speaks for another: whoever hears nothing asks for itself, so an instance leaving, or cut off, costs the
 * others a wait and no proof.
 * <p>
 * <b>Its exact version</b> is expected of the own beat, which only that beat has, since a key's versions only grow and
 * the store refuses an equal one. "It or a larger version" would not do: with two writable primaries (a split brain, a
 * failover that left the old primary taking writes), an instance's commands may reach one and its reader the other,
 * whose beats of other instances, at larger versions, would pass for its own while it misses every write of its own
 * side. A polled store keeps "or larger": a poll returns a key's latest version only, read from the commands' own data
 * source, so a later beat there proves the own one was stored where the poll reads.
 * <p>
 * <b>Beats heard</b> have the same weakness: they prove the way from some server, not from the one written to. So the
 * newest one heard is looked up through the commands once per interval ({@link #asks}, {@link #stored}), one read for
 * many caches ({@link InternalReservedReads}); not where the stored one was heard, the instance beats itself. An own
 * beat needs no such look, nor does a polled store.
 * <p>
 * <b>The instance's own proof is owed</b> ({@link #owed}) when it joins and after its feed was re-established: a beat
 * heard then may have been sent before, and says nothing about what is delivered now, so that no beat of another
 * instance puts the own one off.
 * <p>
 * Two beats failing in a row count as a missed one: the feed's health cannot be proven, and the store guard does not
 * see the failures, as a beat bypasses it (a connection left on a node taking no writes, whose reads still answer,
 * while its reader receives nothing).
 *
 * @author Andreas Oberhoff
 */
final class InternalHeartbeat {

    // the hash of the reserved key; the built-in hashes are hex, and a custom hash equal to it is refused
    static final String HASH = Store.HEARTBEAT_HASH;

    private final InternalEnvironment environment;
    private final Duration interval;
    private final InternalVersion clock;
    private final LongUnaryOperator beat;
    private final Runnable silenced;
    private final Runnable stillSilent;
    private final Runnable resumed;
    private final Runnable due;
    // whether only the exact version counts (a feed of its own), or it or a larger one (polled)
    private final BooleanSupplier exact;
    // the interval in nanoseconds, the longest a beat heard may have been on its way here to count
    private final long behind;

    // Everything below is guarded by this; the callbacks and the beat run outside it. The deadline is when the instance
    // beats, by the environment's clock, moved by every beat that counts
    private long deadline;
    // the beats heard since the last one sent or proven: the own beat's echo may arrive before its version is known
    // here (the store answers after it committed), so arrivals are kept. Cleared when the next beat goes out, as a beat
    // heard before proves nothing about a later one (one far ahead, lost in a failover, would otherwise count for every
    // own beat after it, polled)
    private final TreeSet<Long> heard = new TreeSet<>();
    // the version of the own beat on its way, 0 for none (none sent, or the store did not answer, or the guard open)
    private long awaited;
    // a beat being sent, its version not known yet
    private boolean beating;
    // whether only an own beat counts
    private boolean owed = true;
    private boolean silent;
    // whether the silence was told of (silenced)
    private boolean told;
    // whether the last beat was not sent: the store refusing or failing it, or the guard open
    private boolean failed;
    // counts the times the feed was re-established, and the times the beats heard were forgotten: a beat or a look on
    // its way meanwhile says nothing
    private long established;
    private long forgotten;
    // the look at the stored beat on its way: the newest beat heard before it, 0 for none, and the count forgotten then
    private long asked;
    private long askedAt;

    // interval: how long a beat heard lasts, with the jitter of every regular work, so that mostly one instance is due
    // first and the others hear it. clock: the cache instance's, which proposes its other versions too; beat:
    // invalidates the reserved key at the proposed version and returns the version it was announced at (the store's,
    // where it assigns one), 0 if the store cannot be asked now or refused it; exact: whether the feed is the store's
    // own (not polled); silenced and resumed: run once when a beat was missed, and once when the feed delivers again;
    // stillSilent: for every further beat missed in between; due: the instance is to beat at once (untilDue)
    @SuppressWarnings("java:S107") // one caller, which names each part of its own
    InternalHeartbeat(InternalEnvironment environment, Duration interval, InternalVersion clock,
                      LongUnaryOperator beat, BooleanSupplier exact, Runnable silenced, Runnable stillSilent,
                      Runnable resumed, Runnable due) {
        this.environment = environment;
        this.interval = interval;
        this.clock = clock;
        this.exact = exact;
        this.beat = beat;
        this.silenced = silenced;
        this.stillSilent = stillSilent;
        this.resumed = resumed;
        this.due = due;
        this.behind = InternalMaintenance.nanos(interval);
        this.deadline = later();
    }

    private long later() {
        return environment.nanoTime() + InternalMaintenance.jittered(environment, interval).toNanos();
    }

    // how long until the instance beats, unless it hears a beat before; not positive once it is due
    synchronized Duration untilDue() {
        return Duration.ofNanos(deadline - environment.nanoTime());
    }

    // beats if due: checks the last own beat, sends the next; returns whether it did. Not run concurrently with itself.
    // A beat failing a second time in a row silences the feed as a missed one would, about as soon (found: a Redis
    // cache left on a demoted node served a value its store had lost for a minute). So does one the guard did not let
    // through (it returns 0), but nothing is told of it and nothing re-established, the store being down the guard's
    // business: else the copies were trusted again as soon as the guard closed, on a feed that may have died with the
    // store (the review, 2026-12-30). The next beat tells
    @SuppressWarnings("java:S1181") // an error counts as a failed beat
    boolean tick() {
        boolean missed;
        boolean again;
        long before;
        synchronized (this) {
            if (deadline - environment.nanoTime() > 0) {
                return false;
            }
            missed = awaited != 0;
            again = told;
            silent |= missed;
            told |= missed;
            // before the next beat goes out, so that its echo is never cleared; one of an earlier beat arriving late
            // is dropped, its beat already counted missed
            forget();
            awaited = 0;
            beating = true;
            before = established;
            deadline = later();
        }
        if (missed) {
            // the feed was re-established, or this beat would not count, and is silent again before anything arrived
            // on it: asked for once only, the cache stayed without a feed for good
            (again ? stillSilent : silenced).run();
        }
        long sent = 0;
        boolean failedNow = false;
        try {
            sent = beat.applyAsLong(clock.fresh());
        } catch (RuntimeException | Error e) {
            failedNow = true;
        }
        boolean unproven;
        synchronized (this) {
            beating = false;
            boolean unprovenNow = failedNow || sent == 0;
            silent |= unprovenNow && failed;
            unproven = failedNow && failed && !told;
            told |= unproven;
            failed = unprovenNow;
            // re-established while the beat was on its way: it says nothing
            if (sent != 0 && established == before) {
                awaited = sent;
                owed = true;
                // its echo is given a whole wait from here on: counted from before the call, a store answering slowly
                // was taken for a silent feed (the review, 2026-12-30)
                deadline = later();
                prove();
            }
        }
        if (unproven) {
            silenced.run();
        }
        return true;
    }

    // the own beat arrived: the feed delivers what is written, up to it; a beat of another instance heard since is
    // still to be looked up
    private void prove() {
        if (awaited == 0 || !(exact.getAsBoolean() ? heard.contains(awaited)
                : !heard.isEmpty() && heard.last() >= awaited)) {
            return;
        }
        heard.headSet(awaited, true).clear();
        forgotten++;
        awaited = 0;
        owed = false;
        deadline = later();
    }

    private void forget() {
        heard.clear();
        forgotten++;
    }

    // the feed was re-established, or missed something: the beat on its way may be lost with the rest, as where a store
    // keeps no history (PostgreSQL), and says nothing about the feed there is now. Counted as missed, it made the feed
    // silent again as soon as another instance's beat had ended the silence, so the healthy session was replaced, the
    // beat sent meanwhile lost again, and so on at every beat (found by the review of 2026-12-11). The own proof is
    // owed again
    synchronized void reestablished() {
        established++;
        awaited = 0;
        owed = true;
        forget();
    }

    // the reserved key was announced, by this instance or another. queuedAt: when that reached this instance, whose
    // cache may be behind in processing: a beat older than an interval then neither puts the own one off nor ends a
    // silence, as copies would stay trusted that far behind (a polled store's, whose beats are not looked up; the
    // review, 2026-12-30)
    void received(long version, long queuedAt) {
        boolean ended;
        synchronized (this) {
            boolean late = environment.nanoTime() - queuedAt > behind;
            heard.add(version);
            if (awaited != 0) {
                prove();
            } else if (!owed && !beating && !late) {
                deadline = later();
                failed = false;
            }
            ended = silent && !late;
            if (ended) {
                silent = false;
                told = false;
            }
        }
        if (ended) {
            resumed.run();
        }
    }

    synchronized boolean isSilent() {
        return silent;
    }

    // whether the stored beat is to be looked up now (stored, notStored): beats of other instances were heard since the
    // last proof, and no own one is on its way or owed, which proves more. Noted, to be compared with what the read
    // finds: a beat may arrive during it
    synchronized boolean asks() {
        boolean asking = exact.getAsBoolean() && !owed && !beating && awaited == 0 && !heard.isEmpty();
        asked = asking ? heard.last() : 0;
        askedAt = forgotten;
        return asking;
    }

    // the stored beat's version as read through the commands since asks(), 0 for none. Fine if it was heard, and no
    // larger one before the read: the beats come from the server written to. Otherwise this instance beats itself. A
    // beat just written and not here yet is taken for that too, at the cost of one more beat
    void stored(long version) {
        boolean unproven;
        synchronized (this) {
            if (asked == 0 || askedAt != forgotten) {
                return; // proven or re-established meanwhile
            }
            unproven = version < asked || !heard.contains(version);
            asked = 0;
            if (unproven) {
                beatWithin(0);
            } else {
                heard.headSet(version, true).clear();
                forgotten++;
            }
        }
        if (unproven) {
            due.run();
        }
    }

    // the stored beat asked for could not be read: nothing proven, so the instance beats itself
    void notStored() {
        synchronized (this) {
            if (asked == 0 || askedAt != forgotten) {
                return;
            }
            asked = 0;
            // within a tenth of an interval: the read failed for every cache of the table (InternalReservedReads),
            // whose beats would all go out in the same moment, at a store that struggles
            beatWithin(behind / 10);
        }
        due.run();
    }

    private void beatWithin(long nanos) {
        owed = true;
        deadline = environment.nanoTime() + (nanos == 0 ? 0 : environment.random(nanos));
    }
}
