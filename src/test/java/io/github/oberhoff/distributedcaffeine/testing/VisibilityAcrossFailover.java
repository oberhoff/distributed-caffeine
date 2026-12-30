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
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.function.Executable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A message's write visible at once to a read on other connections while the store fails over (VISION.md, "Phase 4,
 * the work list", item 1; the cells {@code catalog.Exclusions} holds): each message of a written row read at once
 * through the store it came from, as the core reads it, on the store's connections rather than the feed's, while two
 * more write new rows across the failover. A read that does not show the message's write is allowed where the
 * failover lost the write (the row is older, missing or written again once it is over, so that the read was right), or
 * a gap or a loss followed it, after which the core checks what it holds. Any other is the fault the exclusions assume
 * no adapter shows: a row installed older than the message processed, trusted until its maximum age.
 *
 * <p>Every other message is read through a store of another instance as well, which only counts, as it may rightly
 * miss the write: it never received the message, so it holds nothing newer than what it reads, and a store may order
 * its reads after the messages its own cache received only (MongoDB's causal sessions: on 2026-12-18, on MongoDB
 * 4.4.0 and 5.0.0, the other store's reads around a failover missed writes whose messages had arrived, the subscribed
 * store's never).
 *
 * <p>Every write is of a row of its own, so that what the row holds once the failover is over tells whether the
 * failover lost the write; the contract tests write the same rows over and over, without a failover.
 *
 * @author Andreas Oberhoff
 */
public final class VisibilityAcrossFailover {

    private static final Duration WARM = Duration.ofSeconds(2);
    private static final Duration BACK = Duration.ofMinutes(2);
    private static final Duration DRAIN = Duration.ofSeconds(3);
    // writes on the new primary each writer must have made before the run ends
    private static final int AFTER = 50;
    private static final Duration LONG = Duration.ofHours(1);
    private static final long CORE_EPOCH_MILLIS = 1_577_836_800_000L;

    private record Received(Change change, long at) {
    }

    private record Miss(Change change, long readAt, long seen) {
    }

    private final Supplier<Store> open;
    private final List<Store> stores = new ArrayList<>();
    private final BlockingQueue<Received> received = new LinkedBlockingQueue<>();
    private final Queue<Long> markers = new ConcurrentLinkedQueue<>();
    private final Queue<Miss> misses = new ConcurrentLinkedQueue<>();
    private final AtomicInteger otherMisses = new AtomicInteger();
    private final AtomicInteger checked = new AtomicInteger();
    private final AtomicInteger checkedAfter = new AtomicInteger();
    private final AtomicInteger unread = new AtomicInteger();
    private final AtomicBoolean writing = new AtomicBoolean(true);
    private final AtomicBoolean reading = new AtomicBoolean(true);
    private final AtomicBoolean lost = new AtomicBoolean();
    private final AtomicLong versions = new AtomicLong();
    private final AtomicReference<@Nullable Throwable> unexpected = new AtomicReference<>();
    private volatile boolean failedOver;

    private VisibilityAcrossFailover(Supplier<Store> open) {
        this.open = open;
    }

    /**
     * Runs the writes and the reads at once across the failover and checks every read.
     *
     * @param open     opens a store on the cache, as one more instance would
     * @param failover makes another server the primary; returns once it is, or later
     * @throws Throwable what the failover threw
     */
    public static void across(Supplier<Store> open, Executable failover) throws Throwable {
        VisibilityAcrossFailover run = new VisibilityAcrossFailover(open);
        try {
            run.run(failover);
        } finally {
            run.stores.forEach(Store::close);
        }
    }

    private Store open() {
        Store store = open.get();
        stores.add(store);
        return store;
    }

    private void run(Executable failover) throws Throwable {
        Store subscribed = open();
        Store other = open();
        List<Store> writers = List.of(open(), open());
        List<AtomicInteger> written = List.of(new AtomicInteger(), new AtomicInteger());
        List<Thread> threads = new ArrayList<>();
        Runnable stop = listen(subscribed, threads);
        for (int r = 0; r < 2; r++) {
            int reader = r;
            threads.add(new Thread(() -> read(reader, subscribed, other), "visibility reader " + r));
        }
        List<Thread> writerThreads = new ArrayList<>();
        for (int w = 0; w < writers.size(); w++) {
            int writer = w;
            writerThreads.add(new Thread(() -> write(writer, writers.get(writer), written.get(writer)),
                    "visibility writer " + w));
        }
        threads.forEach(Thread::start);
        writerThreads.forEach(Thread::start);
        try {
            pause(WARM.toMillis());
            assertThat(checked.get()).as("messages read at once before the failover").isPositive();
            failover.execute();
            failedOver = true;
            int[] before = written.stream().mapToInt(AtomicInteger::get).toArray();
            assertThat(awaitUpTo(() -> written.get(0).get() > before[0] + AFTER
                    && written.get(1).get() > before[1] + AFTER, BACK, Duration.ofMillis(100)))
                    .as("every writer writes again on the new primary").isTrue();
            assertThat(awaitUpTo(() -> checkedAfter.get() > AFTER, BACK, Duration.ofMillis(100)))
                    .as("messages read at once after the failover").isTrue();
        } finally {
            writing.set(false);
            for (Thread thread : writerThreads) {
                thread.join(BACK.toMillis());
            }
            pause(DRAIN.toMillis());
            reading.set(false);
            stop.run();
            for (Thread thread : threads) {
                thread.join(BACK.toMillis());
            }
        }
        assertThat(unexpected.get()).as("only the store's failures").isNull();

        List<String> faults = new ArrayList<>();
        int lostWrites = 0;
        int healed = 0;
        for (Miss miss : misses) {
            long now = stored(other, miss.change().hash());
            if (now != miss.change().version()) {
                // the failover lost the write: the read showed the store's state. The row is missing or older, or at a
                // later version: each row is written once, so its client sent that write again to the new primary,
                // which assigned it a version of its own (Redisson; the nightly, 2026-12-30, Valkey 9 Sentinel)
                lostWrites++;
            } else if (markers.stream().anyMatch(at -> at >= miss.readAt())) {
                healed++; // a gap or a loss followed: the core checks what it holds
            } else {
                faults.add(miss.change() + " delivered, a read at once saw " + miss.seen() + ", the row holds " + now
                        + " since");
            }
        }
        String summary = checked + " messages read at once (" + checkedAfter + " after the failover, " + unread
                + " reads failed), " + misses.size() + " reads older: " + lostWrites + " of writes the failover lost, "
                + healed + " followed by a gap or a loss; " + markers.size() + " gaps or losses; " + otherMisses
                + " reads through another instance's store older";
        assertThat(faults).as("messages delivered before their write was visible, after " + summary).isEmpty();
    }

    // subscribes (a feed) or polls (a scan), and resumes a lost subscription as the core does; returns how to stop
    private Runnable listen(Store subscribed, List<Thread> threads) {
        if (subscribed instanceof ChangeFeed feed) {
            //noinspection resource: closed by the caller, through what this returns
            ChangeSubscription subscription = feed.subscribe(new ChangeListener() {
                @Override
                public void onChanges(List<Change> changes) {
                    long at = System.nanoTime();
                    changes.stream().filter(change -> change.kind() == Change.Kind.WRITTEN)
                            .forEach(change -> received.add(new Received(change, at)));
                }

                @Override
                public void onGap() {
                    markers.add(System.nanoTime());
                }

                @Override
                public void onLost(Throwable cause) {
                    markers.add(System.nanoTime());
                    lost.set(true);
                }
            });
            threads.add(new Thread(() -> {
                while (reading.get()) {
                    if (lost.compareAndSet(true, false)) {
                        try {
                            subscription.resume();
                        } catch (RuntimeException e) {
                            lost.set(true); // tried again, as the core does
                        }
                    }
                    pause(200);
                }
            }, "visibility resumer"));
            return subscription::close;
        }
        ChangeScan scan = (ChangeScan) subscribed;
        threads.add(new Thread(() -> {
            while (reading.get()) {
                try {
                    long at = System.nanoTime();
                    scan.changedWithin(Duration.ofSeconds(2)).stream()
                            .filter(change -> change.kind() == Change.Kind.WRITTEN)
                            .forEach(change -> received.add(new Received(change, at)));
                } catch (StoreException e) {
                    markers.add(System.nanoTime()); // a failed poll is a gap to the core
                }
                pause(50);
            }
        }, "visibility poller"));
        return () -> {
        };
    }

    private void read(int reader, Store subscribed, Store other) {
        long n = 0;
        try {
            while (reading.get() || !received.isEmpty()) {
                Received message = received.poll(10, TimeUnit.MILLISECONDS);
                if (message == null) {
                    continue;
                }
                String hash = message.change().hash();
                long readAt = System.nanoTime();
                long seen;
                try {
                    seen = version(subscribed, hash);
                    if ((reader + n++) % 2 == 0 && version(other, hash) < message.change().version()) {
                        otherMisses.incrementAndGet();
                    }
                } catch (StoreException e) {
                    unread.incrementAndGet(); // the core checks again, a read that fails installs nothing
                    continue;
                }
                if (seen < message.change().version()) {
                    misses.add(new Miss(message.change(), readAt, seen));
                }
                checked.incrementAndGet();
                if (failedOver) {
                    checkedAfter.incrementAndGet();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException | Error e) {
            unexpected.compareAndSet(null, e);
        }
    }

    private void write(int writer, Store store, AtomicInteger written) {
        int i = 0;
        while (writing.get()) {
            String hash = "visible-" + writer + "-" + i++;
            Write write = Write.value(hash, hash.getBytes(StandardCharsets.UTF_8),
                    "v".getBytes(StandardCharsets.UTF_8), nextVersion());
            try {
                store.write(List.of(write));
                written.incrementAndGet();
            } catch (StoreException e) {
                pause(5); // while nobody is the primary, or of unknown outcome
            } catch (RuntimeException | Error e) {
                unexpected.compareAndSet(null, e);
                return;
            }
        }
    }

    // the row's version, -1 if missing
    private static long version(Store store, String hash) {
        Row row = store.read(List.of(hash), LONG).get(hash);
        return row == null ? -1 : row.version();
    }

    // the row's version once the failover is over, read until the store answers; -1 if missing
    private static long stored(Store store, String hash) {
        long deadline = System.nanoTime() + BACK.toNanos();
        while (true) {
            try {
                Row row = store.read(List.of(hash), LONG).get(hash);
                return row == null ? -1 : row.version();
            } catch (StoreException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                pause(100);
            }
        }
    }

    // versions as the core proposes them (AbstractContractTest#nextVersion)
    private long nextVersion() {
        long now = ((System.currentTimeMillis() - CORE_EPOCH_MILLIS) << 20) | (1L << 19);
        return versions.updateAndGet(last -> Math.max(now, last + 1));
    }
}
