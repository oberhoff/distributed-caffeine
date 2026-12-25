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

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Caches racing on one change feed, on real threads: what the feeds' explorers, which run everything on one thread,
 * cannot show (two threads between the same two steps). Each round starts a feed on a fake of its driver and lets
 * three threads subscribe, resume (after a loss, or suspecting silence), close and write at once, while faults come
 * out of the fake and their work goes on without a pause between them. Then the faults are over: what is lost is
 * resumed, as the core does, and the contract of the change feed must hold (ChangeListener, ChangeSubscription): a
 * write reaches every subscription without anything silent, every write after a subscription was delivered or
 * followed by a marker (a gap, a loss, a resume), and per key no version written since the last marker came after a
 * newer one (one written before it may: PostgreSQL's listener hands on what a connection received before it was
 * replaced on that connection's own thread, beside the new one's). A round's choices come from its seed, but not the threads' timing, so a failure need not come again.
 *
 * @author Andreas Oberhoff
 */
public final class FeedRace {

    /** How many caches race on the feed. */
    public static final int CACHES = 3;

    private static final int STEPS = 40;
    private static final int MOST_FAULTS = 4;
    private static final Duration DELIVERED_WITHIN = Duration.ofSeconds(10);
    private static final Duration POLL = Duration.ofMillis(1);

    /**
     * A feed on a fake of its driver, used by several threads at once; no connection of it goes silent.
     */
    public interface Feed {

        /**
         * Subscribes a cache.
         *
         * @param cache    the cache's number, from 0, by which the fake chooses what it subscribes to
         * @param listener the listener
         * @return the subscription
         */
        ChangeSubscription subscribe(int cache, ChangeListener listener);

        /**
         * Commits a write that every cache's subscription covers; one call at a time, in version order.
         *
         * @param hash    the hash
         * @param version the version
         */
        void write(String hash, long version);

        /**
         * Lets one fault come out, now or of a next call.
         *
         * @param random chooses it
         */
        void fault(Random random);

        /**
         * Ends the faults, those not come out yet among them.
         */
        void heal();
    }

    private final Feed feed;
    // the test's order of events: every write's tick is taken before it commits, every marker's as it is told
    private final Object writing = new Object();
    private final Map<Long, Long> writtenAt = new ConcurrentHashMap<>();
    // taken without the lock of the writes: a listener told of something takes one, and a write may tell a listener
    private final AtomicLong ticks = new AtomicLong();
    private final AtomicInteger faults = new AtomicInteger();
    private long version;

    private FeedRace(Feed feed) {
        this.feed = feed;
    }

    /**
     * Runs the rounds, each on a feed of its own.
     *
     * @param rounds how many
     * @param feeds  makes a round's feed
     */
    public static void run(int rounds, Supplier<Feed> feeds) {
        // the feeds log every loss and gap: dropped, as in the explorers
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        ExecutorService threads = Executors.newFixedThreadPool(CACHES, task -> {
            Thread thread = new Thread(task, "feed-race");
            thread.setDaemon(true);
            return thread;
        });
        try {
            for (int round = 0; round < rounds; round++) {
                try {
                    new FeedRace(feeds.get()).round(round, threads);
                } catch (AssertionError | Exception e) {
                    throw new AssertionError("round " + round, e);
                }
            }
        } finally {
            threads.shutdownNow();
            System.setErr(original);
        }
    }

    private void round(long seed, ExecutorService threads) throws Exception {
        List<Cache> caches = new ArrayList<>();
        List<CompletableFuture<Void>> racing = new ArrayList<>();
        CyclicBarrier start = new CyclicBarrier(CACHES);
        for (int index = 0; index < CACHES; index++) {
            Cache cache = new Cache(index, new Random(seed * CACHES + index));
            caches.add(cache);
            racing.add(CompletableFuture.runAsync(() -> {
                try {
                    start.await(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                cache.race();
            }, threads));
        }
        for (CompletableFuture<Void> each : racing) {
            each.get(60, TimeUnit.SECONDS);
        }
        feed.heal();
        try {
            caches.forEach(cache -> cache.settle("beat"));
            // once more: a loss of one may have been told while another settled
            caches.forEach(cache -> cache.settle("last"));
            caches.forEach(Cache::check);
        } finally {
            caches.forEach(Cache::close);
        }
    }

    private long write(String hash) {
        synchronized (writing) {
            long written = ++version;
            writtenAt.put(written, ticks.incrementAndGet());
            feed.write(hash, written);
            return written;
        }
    }

    // one cache, its thread's: the core's part (subscribing, resuming, closing) and what its listener was told, which
    // the feed's threads tell it
    private final class Cache {

        private final int index;
        private final Random random;
        private @Nullable ChangeSubscription subscription;
        private Told told = new Told();

        Cache(int index, Random random) {
            this.index = index;
            this.random = random;
        }

        void race() {
            for (int step = 0; step < STEPS; step++) {
                int roll = random.nextInt(16);
                if (subscription == null) {
                    subscribe();
                } else if (roll < 2 || told.isLost()) {
                    resume();
                } else if (roll == 2) {
                    close();
                } else if (roll == 3 && faults.incrementAndGet() <= MOST_FAULTS) {
                    feed.fault(random);
                } else if (roll < 12) {
                    write(random.nextBoolean() ? "h1" : "h2");
                } else {
                    LockSupport.parkNanos(random.nextInt(200) * 1_000L);
                }
            }
        }

        private void subscribe() {
            told = new Told();
            try {
                subscription = feed.subscribe(index, told);
                told.subscribedAt = ticks.incrementAndGet();
            } catch (StoreException | OutOfMemoryError e) {
                // the core fails to build then, or tries again
            }
        }

        private void resume() {
            ChangeSubscription current = subscription;
            if (current != null) {
                long losses = told.resuming();
                boolean resumed = false;
                try {
                    current.resume();
                    resumed = true;
                } catch (StoreException | OutOfMemoryError e) {
                    // the core tries again after a while
                } finally {
                    told.resumed(resumed, losses);
                }
            }
        }

        void close() {
            ChangeSubscription current = subscription;
            subscription = null;
            if (current != null) {
                current.close();
            }
        }

        // resumed while lost, then a write delivered: not delivered and nothing told is a silent feed
        void settle(String hash) {
            if (subscription == null) {
                subscribe();
                assertThat(subscription).as("cache %d subscribed, the faults over", index).isNotNull();
            }
            for (int attempt = 0; attempt < 10; attempt++) {
                while (told.isLost()) {
                    resume();
                }
                long beat = write(hash);
                // a loss told between the look above and the write is older than the write, and told all the same
                boolean arrived = Awaiting.awaitUpTo(() -> told.has(beat) || told.isMarkedSince(beat)
                        || told.isLost(), DELIVERED_WITHIN, POLL);
                assertThat(arrived).as("cache %d: the write v%d delivered, or a gap or loss told", index, beat)
                        .isTrue();
                if (told.has(beat)) {
                    return;
                }
            }
            throw new AssertionError("cache " + index + " lost again and again, the faults over");
        }

        // the other caches' last writes may still be on their way to this one
        void check() {
            Awaiting.awaitUpTo(() -> told.missing().isEmpty(), DELIVERED_WITHIN, POLL);
            told.check(index);
        }
    }

    private final class Told implements ChangeListener {

        private final Set<Long> delivered = new HashSet<>();
        private final Map<String, Long> newest = new HashMap<>();
        private long lastMarker;
        private boolean lost;
        // a resume that failed, or during which a loss was told, is tried again, as the core does
        private long losses;
        private boolean resuming;
        private volatile long subscribedAt = Long.MAX_VALUE;
        private @Nullable String broken;

        synchronized boolean isLost() {
            return lost;
        }

        synchronized boolean has(long written) {
            return delivered.contains(written);
        }

        synchronized boolean isMarkedSince(long written) {
            return !isWrittenSinceMarker(written);
        }

        private boolean isWrittenSinceMarker(long written) {
            return requireNonNull(writtenAt.get(written)) > lastMarker;
        }

        synchronized long resuming() {
            resuming = true;
            return losses;
        }

        synchronized void resumed(boolean resumed, long before) {
            resuming = false;
            if (resumed && losses == before) {
                lost = false;
                marker();
            } else {
                lost = true;
            }
        }

        private void marker() {
            lastMarker = ticks.incrementAndGet();
            newest.clear();
        }

        @Override
        public synchronized void onChanges(List<Change> changes) {
            for (Change change : changes) {
                Long before = newest.get(change.hash());
                // while it resumes, what was delivered before may come again: a marker follows. What was written before
                // it had subscribed is not promised, and may come late, off a connection replaced meanwhile; nor is
                // an order while it is lost, delivered to on a connection another cache got
                long written = requireNonNull(writtenAt.get(change.version()));
                if (!resuming && !lost && before != null && before > change.version() && broken == null
                        && written > lastMarker && written > subscribedAt) {
                    broken = change + " after v" + before + ", no marker between";
                }
                newest.put(change.hash(), change.version());
                delivered.add(change.version());
            }
        }

        @Override
        public synchronized void onGap() {
            marker();
        }

        @Override
        public synchronized void onLost(Throwable cause) {
            lost = true;
            losses++;
            marker();
        }

        // the versions written since it subscribed that were neither delivered nor followed by a marker
        synchronized List<Long> missing() {
            return writtenAt.entrySet().stream().filter(write -> write.getValue() > subscribedAt
                    && write.getValue() > lastMarker && !delivered.contains(write.getKey())).map(Map.Entry::getKey)
                    .sorted().toList();
        }

        synchronized void check(int index) {
            assertThat(broken).as("cache %d", index).isNull();
            assertThat(missing()).as("cache %d: writes neither delivered nor followed by a marker", index).isEmpty();
        }
    }
}
