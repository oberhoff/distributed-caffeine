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
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The regular look at a reserved row of every cache (VISION.md, "Reserved rows read together"): the row of the shared
 * maintenance, and the heartbeat's. The caches whose rows one call reads ({@link Store#placement()}, such as those of
 * one table) take turns together: one schedule and one call per interval for all of them, each then handed its own
 * row, one cache after the other. Read alone, 200 caches on 100 instances cost 333 reads a second for the maintenance
 * by itself. A store without a placement is read alone, as a group of one.
 *
 * @author Andreas Oberhoff
 */
final class InternalReservedReads {

    // a cache taking part, called by the group on the store executor. A turn (read or notRead) may meet the round after
    // it where it was slow (SLOW): the member sees to that
    interface Member {

        // whether its row is to be read in this round, asked right before the read
        boolean reads();

        // its row as read, null where there is none, and the server it came from (Store.ReservedRows), null where the
        // store told none
        void read(@Nullable Row row, @Nullable String server);

        // not read in this round: not asked for, or the read failed
        void notRead();
    }

    // Turns are taken one after the other, gentle on the store and on its connection pool. After one as slow as this
    // the store hardly answers, and the turns left run each on its own: one after the other, 200 caches each waiting
    // out a timeout of 10 s would take half an hour, and the store guards learn from these turns that it is back
    private static final long SLOW_NANOS = Duration.ofSeconds(1).toNanos();

    // the groups of the JVM, by what decides when, where and by what call a round runs (InternalPollingStore's too)
    @GuardedBy("GROUPS")
    private static final Map<Key, Group> GROUPS = new HashMap<>();

    private record Key(Object place, String hash, Duration interval, Executor executor,
                       InternalEnvironment environment) {
    }

    // a cache's place in its group, which leaves it once
    static final class Seat {

        private final Store store;
        private final Member member;
        private final String hash;
        private final Duration interval;
        private final Executor executor;
        private final InternalEnvironment environment;
        // the group it takes part in now; a store without a placement may get one (started without its store, and
        // connected since)
        @GuardedBy("this")
        private @Nullable Group group;
        @GuardedBy("this")
        private boolean left;

        private Seat(Store store, String hash, Duration interval, Executor executor, InternalEnvironment environment,
                     Member member) {
            this.store = store;
            this.hash = hash;
            this.interval = interval;
            this.executor = executor;
            this.environment = environment;
            this.member = member;
        }

        private synchronized void sit() {
            if (left) {
                return;
            }
            Store.Placement placement = store.placement();
            if (placement == null) {
                Group alone = new Group(null, this);
                alone.add(this);
                group = alone;
                return;
            }
            Key key = new Key(placement.group(), hash, interval, executor, environment);
            while (true) {
                Group shared;
                synchronized (GROUPS) {
                    shared = GROUPS.computeIfAbsent(key, ignored -> new Group(key, this));
                }
                if (shared.add(this)) {
                    group = shared;
                    return;
                }
                // ended meanwhile, its last member gone: a new group
                synchronized (GROUPS) {
                    GROUPS.remove(key, shared);
                }
            }
        }

        // no further round for this cache; one running now may still hand it its row
        synchronized void leave() {
            left = true;
            Group current = group;
            if (current != null) {
                current.remove(this);
            }
        }

        private synchronized boolean hasLeft() {
            return left;
        }

        // from a group of one to its place's, once the store has one
        private synchronized void move() {
            Group current = group;
            if (!left && current != null) {
                current.remove(this);
                sit();
            }
        }
    }

    private InternalReservedReads() {
    }

    // takes part from the group's next round on; the first one after an interval at the earliest for a new group
    static Seat join(Store store, String hash, Duration interval, Executor executor, InternalEnvironment environment,
                     Member member) {
        Seat seat = new Seat(store, hash, interval, executor, environment, member);
        seat.sit();
        return seat;
    }

    // what one call found: the rows by seat, and the server
    private record Read(Map<Seat, Row> rows, @Nullable String server) {
    }

    // one schedule for its members, ended with the last one
    private static final class Group {

        private final @Nullable Key key;
        private final String hash;
        private final Duration interval;
        private final Executor executor;
        private final InternalEnvironment environment;
        private final ReentrantLock lock = new ReentrantLock();
        @GuardedBy("lock")
        private final Set<Seat> seats = new LinkedHashSet<>();
        @GuardedBy("lock")
        private boolean ended;
        @GuardedBy("lock")
        private @Nullable ScheduledFuture<?> task;

        private Group(@Nullable Key key, Seat first) {
            this.key = key;
            this.hash = first.hash;
            this.interval = first.interval;
            this.executor = first.executor;
            this.environment = first.environment;
        }

        // false if the group ended before
        private boolean add(Seat seat) {
            lock.lock();
            try {
                if (ended) {
                    return false;
                }
                seats.add(seat);
                if (seats.size() == 1) {
                    scheduleLocked();
                }
                return true;
            } finally {
                lock.unlock();
            }
        }

        private void remove(Seat seat) {
            boolean last;
            lock.lock();
            try {
                last = seats.remove(seat) && seats.isEmpty();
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

        // the next round, scheduled when the one before has ended, so that no two run at once
        private void schedule() {
            lock.lock();
            try {
                if (!ended) {
                    scheduleLocked();
                }
            } finally {
                lock.unlock();
            }
        }

        @GuardedBy("lock")
        private void scheduleLocked() {
            task = InternalMaintenance.schedule(environment, () -> {
                try {
                    executor.execute(this::round);
                } catch (RejectedExecutionException e) {
                    // refused for now: at the next interval; an executor shut down ends the rounds with its caches
                    if (!InternalExecutors.isShutdown(executor)) {
                        schedule();
                    }
                }
            }, interval);
        }

        private List<Seat> seats() {
            lock.lock();
            try {
                return List.copyOf(seats);
            } finally {
                lock.unlock();
            }
        }

        private void round() {
            List<Seat> present = seats();
            try {
                List<Seat> reading = present.stream().filter(seat -> seat.member.reads()).toList();
                Read read = reading.isEmpty() ? null : read(reading);
                boolean slow = false;
                for (Seat seat : present) {
                    Runnable turn = read != null && reading.contains(seat)
                            ? () -> seat.member.read(read.rows().get(seat), read.server()) : seat.member::notRead;
                    long start = environment.nanoTime();
                    hand(turn, slow);
                    slow |= environment.nanoTime() - start >= SLOW_NANOS;
                }
            } finally {
                schedule();
            }
            // read alone so far, by a store that has a place now
            if (key == null) {
                present.stream().filter(seat -> placed(seat.store)).forEach(Seat::move);
            }
        }

        // the rows found, null where the call failed: through the store of a member reading now, tried through another
        // one's only where that cache closed meanwhile. Not where it just does not read any more (its guard opened
        // during the call): each member tried would wait out a timeout of its own, one after the other
        @SuppressWarnings("java:S1181") // an error is a failed read, must not end the rounds for good
        private @Nullable Read read(List<Seat> reading) {
            for (Seat through : reading) {
                try {
                    return read(through, reading);
                } catch (RuntimeException | Error e) {
                    if (!through.hasLeft()) {
                        return null;
                    }
                }
            }
            return null;
        }

        private Read read(Seat through, List<Seat> reading) {
            Map<Seat, Row> rows = new HashMap<>();
            if (key == null) {
                Row row = through.store.read(List.of(hash), Write.MAX_EXPIRY).get(hash);
                if (row != null) {
                    rows.put(through, row);
                }
                return new Read(rows, null);
            }
            // several instances of one cache in a JVM have one discriminator, and are handed the same row
            Map<Seat, String> discriminators = new HashMap<>();
            for (Seat seat : reading) {
                Store.Placement placement = seat.store.placement();
                if (placement != null) {
                    discriminators.put(seat, placement.discriminator());
                }
            }
            Store.ReservedRows found = through.store.readReserved(hash, Set.copyOf(discriminators.values()));
            discriminators.forEach((seat, discriminator) -> {
                Row row = found.rows().get(discriminator);
                if (row != null) {
                    rows.put(seat, row);
                }
            });
            return new Read(rows, found.server());
        }

        // a member's failure is its own: it must not keep the others from their turn, nor end the rounds
        @SuppressWarnings({"java:S1181", "EmptyCatch"}) // each member reports its failures itself
        private void hand(Runnable turn, boolean onItsOwn) {
            try {
                if (onItsOwn) {
                    executor.execute(turn);
                } else {
                    turn.run();
                }
            } catch (RuntimeException | Error e) {
                // the next round tries again
            }
        }

        private static boolean placed(Store store) {
            return store.placement() != null;
        }
    }
}
