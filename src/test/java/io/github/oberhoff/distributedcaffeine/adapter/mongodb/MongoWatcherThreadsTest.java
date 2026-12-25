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
package io.github.oberhoff.distributedcaffeine.adapter.mongodb;

import com.mongodb.MongoException;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The change streams' watcher ({@link MongoWatcher}) on threads, as the driver runs it: a watching thread per database,
 * the caches subscribing, resuming and closing on threads of their own. Against a fake of the driver's streams whose
 * opens may be refused or hang, whose reads may fail, and whose events the test appends; no server. The audit by bug
 * class (2026-12-14, candidates of group D) found these by reading; each test failed before its fix.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
class MongoWatcherThreadsTest {

    private static final long VERSION = 2;

    @AfterEach
    void tearDown() {
        await(() -> MongoWatcher.watchedClients() == 0);
    }

    // an Error out of a listener (the heap full for a moment) while the watcher told the caches of a loss ended the
    // watching thread for good: the caches resumed the stream, and nobody read it from then on, every later write
    // undelivered while the caches took themselves for synchronized
    @Test
    void an_error_out_of_a_listener_ends_no_watching_thread() {
        Fake fake = new Fake();
        Recorder failing = new Recorder();
        failing.errorsOnLost.set(1);
        try (ChangeSubscription subscription = fake.subscribe("c", failing)) {
            fake.breakNextRead = true;
            await(() -> failing.losses.get() > 0);

            subscription.resume();
            fake.append();

            await(() -> failing.versions.contains(VERSION));
            assertThat(failing.versions).as("delivered after the resume").containsExactly(VERSION);
        }
    }

    // one cache's listener failing with an Error on a change has a gap, and the stream is not lost: taken for a failed
    // read before, the caches after it never heard of the change, and where a resume had replaced the cursor meanwhile
    // nobody was told anything (the review, 2026-12-24)
    @Test
    void an_error_out_of_a_listener_on_a_change_is_that_caches_gap_alone() {
        Fake fake = new Fake();
        Recorder failing = new Recorder();
        Recorder other = new Recorder();
        try (ChangeSubscription ignored = fake.subscribe("c", failing);
             ChangeSubscription ignoredToo = fake.subscribe("c", other)) {
            failing.errorsOnChanges.set(1);
            fake.append();

            await(() -> failing.gaps.get() > 0 && other.versions.contains(VERSION));
            assertThat(failing.losses.get() + other.losses.get()).as("no loss").isZero();
        }
    }

    // a join whose widening the server refuses: the joining cache waited out the join's timeout, ten seconds, while the
    // watching thread tried the open again at once in every round, without a pause, and told every cache of a loss
    // each time
    @Test
    void a_join_refused_fails_at_once_and_the_watcher_does_not_spin() {
        Fake fake = new Fake();
        Recorder first = new Recorder();
        try (ChangeSubscription ignored = fake.subscribe("c1", first)) {
            fake.refuseOpens = true;
            long start = System.nanoTime();

            StoreException failure = catchThrowableOfType(StoreException.class,
                    () -> fake.subscribe("c2", new Recorder()).close());

            assertThat(failure).as("the join failed").isNotNull();
            assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).as("seconds the join took")
                    .isLessThan(5);
            int opens = fake.opens.get();
            pause(500);
            assertThat(fake.opens.get() - opens).as("opens tried in half a second after the join failed")
                    .isLessThan(10);
            assertThat(first.losses.get()).as("losses told").isLessThan(10);
        }
    }

    // a stream opened afresh starts at the majority snapshot's time, read before: where that read failed (a step-down,
    // a moment of outage) and the open did not, it was opened without it, at the latest applied time, and a write
    // applied before but majority-committed after was in neither the stream nor the reads after a gap (the fresh
    // audit, 2026-12-23). The open fails instead, as one refused, and succeeds once the time is read
    @Test
    void a_stream_is_never_opened_afresh_without_the_majority_time() {
        Fake fake = new Fake();
        fake.majorityUnread = true;

        StoreException failure = catchThrowableOfType(StoreException.class,
                () -> fake.subscribe("c1", new Recorder()).close());

        assertThat(failure).as("the subscription failed").isNotNull();
        assertThat(fake.openedUnstarted).as("a stream opened without a time to start at").isFalse();
        fake.majorityUnread = false;
        try (ChangeSubscription ignored = fake.subscribe("c1", new Recorder())) {
            assertThat(fake.openedUnstarted).isFalse();
        }
    }

    // closing a cache waited for its watcher's lock under the lock of every watcher, and a watcher's lock is held
    // across a reopen: while one database's stream reopened on a server not answering, subscribing a cache on any
    // other database waited for it, up to the operation's timeout
    @Test
    void a_stream_reopening_on_a_server_not_answering_blocks_no_other_database() throws Exception {
        Fake a = new Fake();
        Fake b = new Fake();
        Recorder resumingListener = new Recorder();
        try (ChangeSubscription resuming = a.subscribe("c", resumingListener);
             ChangeSubscription closing = a.subscribe("c", new Recorder())) {
            a.breakNextRead = true;
            await(() -> resumingListener.losses.get() > 0);
            CountDownLatch hang = new CountDownLatch(1);
            a.hang = hang;

            CompletableFuture<@Nullable Void> resume = CompletableFuture.runAsync(resuming::resume);
            assertThat(a.opening.await(10, TimeUnit.SECONDS)).as("the reopen hangs").isTrue();
            CompletableFuture<@Nullable Void> close = CompletableFuture.runAsync(closing::close);
            pause(100); // the close waits for the watcher's lock
            CompletableFuture<ChangeSubscription> elsewhere = CompletableFuture.supplyAsync(
                    () -> b.subscribe("c", new Recorder()));

            try (ChangeSubscription subscribed = elsewhere.get(5, TimeUnit.SECONDS)) {
                assertThat(subscribed).as("a cache on another database subscribed").isNotNull();
            } finally {
                hang.countDown();
                resume.get(10, TimeUnit.SECONDS);
                close.get(10, TimeUnit.SECONDS);
            }
            assertThat(close).isDone();
        }
    }

    // a listener failing on a change has missed it: told of a gap, so that it checks what it holds, rather than left
    // holding a value whose change it never took
    @Test
    void a_listener_failing_on_a_change_is_told_of_a_gap() {
        Fake fake = new Fake();
        Recorder failing = new Recorder();
        failing.failuresOnChanges.set(1);
        Recorder other = new Recorder();
        try (ChangeSubscription ignored = fake.subscribe("c", other)) {
            failingOnTheChange(fake, failing, other);
        }
    }

    // the failing listener subscribed too, and a change
    private static void failingOnTheChange(Fake fake, Recorder failing, Recorder other) {
        try (ChangeSubscription ignored = fake.subscribe("c", failing)) {
            fake.append();

            await(() -> other.versions.contains(VERSION) && failing.gaps.get() > 0);
            assertThat(failing.versions).as("the change it failed on").isEmpty();
            assertThat(failing.gaps).as("gaps told to the failing listener").hasValue(1);
        }
    }

    private static ChangeStreamDocument<BsonDocument> insert(long place) {
        BsonDocument namespace = new BsonDocument("db", new BsonString("db")).append("coll", new BsonString("c"));
        BsonDocument key = new BsonDocument("_id", new BsonDocument("d", new BsonString("d")).append("h",
                new BsonString("h1")));
        BsonDocument full = new BsonDocument("state", new BsonString("VALUE")).append("version",
                new BsonInt64(VERSION));
        return new ChangeStreamDocument<>("insert", token(place), namespace, "collection", null, full, null, key,
                new BsonTimestamp((int) place + 1, 1), null, null, null, null, null, null);
    }

    private static BsonDocument token(long place) {
        return new BsonDocument("_data", new BsonInt64(place));
    }

    // a cache's listener: what it was told, failing as asked
    private static final class Recorder implements ChangeListener {

        final List<Long> versions = new CopyOnWriteArrayList<>();
        final AtomicInteger gaps = new AtomicInteger();
        final AtomicInteger losses = new AtomicInteger();
        // how many of the next calls fail: onLost and onChanges with an Error, onChanges with a RuntimeException
        final AtomicInteger errorsOnLost = new AtomicInteger();
        final AtomicInteger errorsOnChanges = new AtomicInteger();
        final AtomicInteger failuresOnChanges = new AtomicInteger();

        @Override
        public void onChanges(List<Change> changes) {
            if (errorsOnChanges.getAndDecrement() > 0) {
                throw new OutOfMemoryError("simulated: the heap full for a moment");
            }
            if (failuresOnChanges.getAndDecrement() > 0) {
                throw new IllegalStateException("simulated: the listener failed");
            }
            changes.forEach(change -> versions.add(change.version()));
        }

        @Override
        public void onGap() {
            gaps.incrementAndGet();
        }

        @Override
        public void onLost(Throwable cause) {
            losses.incrementAndGet();
            if (errorsOnLost.getAndDecrement() > 0) {
                throw new OutOfMemoryError("simulated: the heap full for a moment");
            }
        }
    }

    // the driver's streams of one database, faked: its own client, a watching thread as the driver's
    // (MongoDriverStreams#start), events the test appends, opens refused or hanging, a read failing
    private static final class Fake implements MongoStreams {

        final Object client = new Object();
        final String database = "db" + System.identityHashCode(client);
        final List<ChangeStreamDocument<BsonDocument>> oplog = new CopyOnWriteArrayList<>();
        final AtomicInteger opens = new AtomicInteger();
        final CountDownLatch opening = new CountDownLatch(1);
        volatile @Nullable CountDownLatch hang;
        volatile boolean refuseOpens;
        volatile boolean breakNextRead;
        volatile boolean majorityUnread;
        // whether a stream was opened without a resume token and without a time to start at
        volatile boolean openedUnstarted;

        ChangeSubscription subscribe(String collection, ChangeListener listener) {
            return MongoWatcher.subscribe(client, new MongoLocation(database, collection, "d", Format.BINARY,
                    Format.BINARY), listener, new MongoClusterTime(), this);
        }

        // a write of the key h1 in the collection c at VERSION
        void append() {
            oplog.add(insert(oplog.size() + 1L));
        }

        @Override
        public @Nullable BsonTimestamp majorityTime(String collection) {
            return majorityUnread ? null : new BsonTimestamp(oplog.size() + 1, 0);
        }

        @Override
        public Cursor open(List<BsonDocument> stages, @Nullable BsonDocument resumeAfter,
                           @Nullable BsonTimestamp startAt) {
            opens.incrementAndGet();
            if (resumeAfter == null && startAt == null) {
                openedUnstarted = true;
            }
            if (refuseOpens) {
                throw new MongoException("simulated: the open refused");
            }
            CountDownLatch waiting = hang;
            if (waiting != null) {
                opening.countDown();
                try {
                    waiting.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            long from = resumeAfter != null ? resumeAfter.getInt64("_data").getValue() : oplog.size();
            return new FakeCursor(from);
        }

        @Override
        public void mark(String collection, String token) {
            throw new UnsupportedOperationException("no barriers here");
        }

        // the driver's loop: round after round, a pause where there was nothing to read, until one ends it; a round
        // throwing ends the thread
        @Override
        public void start(String name, Supplier<Round> round) {
            Thread thread = new Thread(() -> {
                Round done;
                do {
                    done = round.get();
                    if (done == Round.IDLE) {
                        pause(1);
                    }
                } while (done != Round.STOP);
            }, name);
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        public void await(CompletableFuture<?> joined, long seconds) throws InterruptedException,
                ExecutionException, TimeoutException {
            joined.get(seconds, TimeUnit.SECONDS);
        }

        final class FakeCursor implements Cursor {

            // the place of the last event it passed
            final AtomicLong position;
            volatile boolean closed;

            FakeCursor(long position) {
                this.position = new AtomicLong(position);
            }

            @Override
            public @Nullable ChangeStreamDocument<BsonDocument> tryNext() {
                if (closed) {
                    throw new IllegalStateException("the cursor closed");
                }
                if (breakNextRead) {
                    breakNextRead = false;
                    throw new MongoException("simulated: the connection lost");
                }
                if (position.get() < oplog.size()) {
                    return oplog.get((int) position.getAndIncrement());
                }
                pause(1);
                return null;
            }

            @Override
            public BsonDocument resumeToken() {
                return token(position.get());
            }

            @Override
            public void close() {
                closed = true;
            }
        }
    }
}
