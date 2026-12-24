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

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.ServerAddress;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.FeedRace;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Caches racing on one MongoDB change stream, on real threads ({@link FeedRace}), against a fake of the driver's
 * streams and the oplog: cursors broken, the store down for a while, the oplog truncated behind a cursor, the majority
 * time unread, and an {@code Error} out of opening a stream, starting the watching loop or closing a cursor.
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
class MongoWatcherRaceTest {

    private static final int ROUNDS = 500;

    @Test
    void caches_racing_on_a_change_stream_miss_nothing_untold() {
        int watchers = MongoWatcher.watchedClients();
        List<Fake> fakes = new CopyOnWriteArrayList<>();
        FeedRace.run(ROUNDS, () -> {
            Fake fake = new Fake();
            fakes.add(fake);
            return fake;
        });
        assertThat(MongoWatcher.watchedClients()).as("watchers left").isEqualTo(watchers);
        await(() -> fakes.stream().allMatch(fake -> fake.cursors.isEmpty() && fake.watching.isEmpty()));
    }

    // a write, at its place in the oplog (from 1), which is its time too
    private record Event(String collection, String hash, long version) {
    }

    private static final class Fake implements FeedRace.Feed, MongoStreams {

        private enum Point { MAJORITY_UNREAD, OPEN, START, CLOSE }

        final Object client = new Object();
        final List<Event> oplog = new CopyOnWriteArrayList<>();
        final List<FakeCursor> cursors = new CopyOnWriteArrayList<>();
        // the watching loops running, by their thread
        final Set<Thread> watching = ConcurrentHashMap.newKeySet();
        final Set<Point> erring = ConcurrentHashMap.newKeySet();
        // the first place still in the oplog
        volatile long historyStart = 1;
        volatile boolean down;

        private void mayErr(Point point) {
            if (erring.remove(point)) {
                throw new OutOfMemoryError("simulated: at " + point);
            }
        }

        // two collections, so that one joins and leaves the stream
        @Override
        public ChangeSubscription subscribe(int cache, ChangeListener listener) {
            return MongoWatcher.subscribe(client, new MongoLocation("db", "c" + cache % 2, "d", Format.BINARY,
                    Format.BINARY), listener, new MongoClusterTime(), this);
        }

        @Override
        public void write(String hash, long version) {
            // both at once, as the oplog's place is a write's time and a majority time between is none
            oplog.addAll(List.of(new Event("c0", hash, version), new Event("c1", hash, version)));
        }

        @Override
        public void fault(Random random) {
            switch (random.nextInt(5)) {
                case 0 -> cursors.forEach(cursor -> cursor.broken = true);
                case 1 -> {
                    // one more change of another cache lost is as good a fault
                    boolean next = !down;
                    down = next;
                    if (next) {
                        cursors.forEach(cursor -> cursor.broken = true);
                    }
                }
                case 2 -> historyStart = Math.max(1, oplog.size()); // never the last event, as on the server
                default -> erring.add(Point.values()[random.nextInt(Point.values().length)]);
            }
        }

        @Override
        public void heal() {
            down = false;
            erring.clear();
        }

        @Override
        public @Nullable BsonTimestamp majorityTime(String collection) {
            return down || erring.remove(Point.MAJORITY_UNREAD) ? null : new BsonTimestamp(oplog.size(), 1);
        }

        @Override
        public Cursor open(List<BsonDocument> stages, @Nullable BsonDocument resumeAfter,
                           @Nullable BsonTimestamp startAt) {
            if (down) {
                throw new MongoException("simulated: the store down");
            }
            mayErr(Point.OPEN);
            Set<String> collections = new HashSet<>();
            stages.get(0).getDocument("$match").getArray("$or").get(0).asDocument().getDocument("ns.coll")
                    .getArray("$in").forEach(name -> collections.add(name.asString().getValue()));
            // the watcher always gives one of the two; the events at the time are read too
            long position = resumeAfter != null ? resumeAfter.getInt64("_data").getValue()
                    : Math.max(0, startAt == null ? oplog.size() : startAt.getTime() - 1);
            if (resumeAfter != null && position + 1 < historyStart) {
                throw historyLost();
            }
            FakeCursor cursor = new FakeCursor(this, collections, position);
            cursors.add(cursor);
            return cursor;
        }

        @Override
        public void mark(String collection, String token) {
            throw new UnsupportedOperationException("no barriers here");
        }

        @Override
        public void start(String name, Supplier<Round> round) {
            mayErr(Point.START);
            Thread thread = new Thread(() -> {
                try {
                    Round done;
                    do {
                        done = round.get();
                        if (done == Round.IDLE) {
                            pause(1);
                        }
                    } while (done != Round.STOP);
                } finally {
                    watching.remove(Thread.currentThread());
                }
            }, name);
            thread.setDaemon(true);
            watching.add(thread);
            thread.start();
        }

        @Override
        public void await(CompletableFuture<?> joined, long seconds) throws InterruptedException,
                ExecutionException, TimeoutException {
            joined.get(seconds, TimeUnit.SECONDS);
        }
    }

    private static MongoException historyLost() {
        return new MongoCommandException(new BsonDocument("code", new BsonInt32(286)).append("errmsg",
                new BsonString("simulated: the history is lost")), new ServerAddress());
    }

    private static final class FakeCursor implements MongoStreams.Cursor {

        final Fake fake;
        final Set<String> collections;
        // the place of the last event it passed, moved by the watching thread alone
        volatile long position;
        volatile boolean broken;
        volatile boolean closed;

        FakeCursor(Fake fake, Set<String> collections, long position) {
            this.fake = fake;
            this.collections = collections;
            this.position = position;
        }

        @Override
        public @Nullable ChangeStreamDocument<BsonDocument> tryNext() {
            if (closed) {
                throw new IllegalStateException("simulated: the cursor closed");
            }
            if (broken || fake.down) {
                throw new MongoException("simulated: the connection lost");
            }
            if (position + 1 < fake.historyStart) {
                throw historyLost();
            }
            for (long next = position; next < fake.oplog.size(); next++) {
                Event event = fake.oplog.get((int) next);
                if (collections.contains(event.collection())) {
                    position = next + 1;
                    return document(event, position);
                }
            }
            pause(1);
            return null;
        }

        @Override
        public BsonDocument resumeToken() {
            return new BsonDocument("_data", new BsonInt64(position));
        }

        @Override
        public void close() {
            closed = true;
            fake.cursors.remove(this);
            fake.mayErr(Fake.Point.CLOSE);
        }

        private static ChangeStreamDocument<BsonDocument> document(Event event, long place) {
            BsonDocument namespace = new BsonDocument("db", new BsonString("db")).append("coll",
                    new BsonString(event.collection()));
            BsonDocument key = new BsonDocument("_id", new BsonDocument("d", new BsonString("d")).append("h",
                    new BsonString(event.hash())));
            BsonDocument full = new BsonDocument("state", new BsonString("VALUE")).append("version",
                    new BsonInt64(event.version()));
            return new ChangeStreamDocument<>("insert", new BsonDocument("_data", new BsonInt64(place)), namespace,
                    "collection", null, full, null, key, new BsonTimestamp((int) place, 1), null, null, null, null,
                    null, null);
        }
    }
}
