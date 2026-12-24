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
import com.mongodb.client.model.changestream.UpdateDescription;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * MongoDB's change stream watcher (MongoWatcher) run on one thread against a fake of the driver behind MongoStreams,
 * every step chosen by a seeded random (VISION.md, phase 3, step 5): each seed one run, replayed by its seed. The fake
 * holds the database's oplog, each event with its cluster time and resume token; a cursor returns the events of its
 * collections one at a time and moves its token past the others, as a post-batch resume token does, at once or only
 * later, as the run chooses (the real one, at a later answer: MongoStreamsTest). The watcher's
 * rounds, which its thread runs on the driver, run when the run chooses, and a cache joining with a collection not
 * covered yet waits by running them. Faults: the cursors broken (a network failure, a failover) or silent (a network
 * that stopped carrying, which only the core's heartbeat notices, or the read's timeout as it ends), the store down for a while (opens and reads
 * failing, no majority time), the oplog truncated behind a cursor (error 286 on its next read and on a resume from a
 * token behind it), a collection dropped, and a listener failing: an {@code Error} out of its next loss (the heap full
 * for a moment), an exception out of its next change; and faults inside the instance: the majority time unread while
 * the store answers, and an {@code Error} out of reading it, opening a stream, starting the watching loop (a thread
 * that cannot be started, another cache subscribing at that moment), closing a cursor, or a listener told of a gap.
 * Meanwhile writes as inserts and as updates of two
 * collections and two discriminators each, subscriptions opened and closed (a collection joining and leaving reopens
 * the stream from its token), and the core's part: a resume after a loss, and a resume of a subscription that seems
 * silent. The fake's watching loop ends for good on whatever a round throws, as the driver's does.
 * <p>
 * Checked by the contract of the change feed (ChangeListener, ChangeSubscription): per key no version older than one
 * delivered since the subscription's last marker (a gap, a loss, a resume), nothing delivered that was never written to
 * its collection and discriminator or after closing, the store's cluster time at the event's before its message is
 * handed on, no loss told twice without a stream opened in between (the watching thread retrying the open of a
 * lost stream by itself, telling every cache each time); at rest every event after the subscription delivered or followed by a marker, a subscription seeming
 * silent (a write not delivered, nothing told) only where a cursor went silent, and, after one resume of each
 * subscription lost (or whose resume failed) and then one of each that seems silent, a write delivered to every
 * subscription, as a resume returns once every later write is delivered; once every subscription is closed, no
 * watcher or cursor left.
 *
 * @author Andreas Oberhoff
 */
class MongoWatcherExplorationTest {

    private static final int SEEDS = 5_000;
    private static final int STEPS = 120;
    private static final int MOST_FAULTS = 4;
    private static final int MOST_SUBSCRIPTIONS = 3;
    private static final int MOST_AWAIT_ROUNDS = 50;
    private static final List<String> COLLECTIONS = List.of("c1", "c2");
    private static final List<String> DISCRIMINATORS = List.of("d1", "d2");
    private static final List<String> HASHES = List.of("h1", "h2");

    // across the runs: the silent reads that failed by their timeout, and the streams reopened from a token behind
    // events the cursor had passed over
    private static final AtomicInteger SILENT_TIMEOUTS = new AtomicInteger();
    private static final AtomicInteger LAGGING_REOPENS = new AtomicInteger();
    // the faults inside the instance that came out, by where
    private static final Map<Point, Integer> ERRORS = new EnumMap<>(Point.class);

    @Test
    void every_change_reaches_every_subscription_or_a_marker_follows_it() {
        ERRORS.clear();
        SILENT_TIMEOUTS.set(0);
        LAGGING_REOPENS.set(0);
        // The core logs what it meets in every run, such as a gap, a store not answering or an error with its stack.
        // Over tens of thousands of seeds that took the test's time and filled the build's log, so it is dropped
        // meanwhile: the tests' logging writes to the System.err of the moment. A failure still names its seed and
        // its last steps.
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try {
            for (long seed = 0; seed < SEEDS; seed++) {
                Run run = new Run(seed);
                try {
                    run.explore();
                    run.rest();
                    run.closeAll();
                } catch (AssertionError | RuntimeException | OutOfMemoryError e) {
                    // an injected Error where none may come out, too, which JUnit would take for the JVM's own
                    throw new AssertionError("seed " + seed + ", the last steps:\n" + String.join("\n", run.trace), e);
                }
            }
        } finally {
            System.setErr(original);
        }
        assertThat(ERRORS.keySet()).as("where a fault came out").containsExactlyInAnyOrder(Point.values());
        assertThat(SILENT_TIMEOUTS.get()).as("silent reads failed by their timeout").isPositive();
        assertThat(LAGGING_REOPENS.get()).as("streams reopened from a lagging token").isPositive();
    }

    // the faults inside the instance, by where: the majority time unread, or an Error coming out
    private enum Point { MAJORITY_UNREAD, MAJORITY, OPEN, START, CLOSE, GAP }

    // an event of the oplog: its place (from 1), time, collection, and for a write its discriminator, key and version
    // (the event's serial, unique across the run); a drop has none
    private record Event(long place, BsonTimestamp time, String collection, @Nullable String discriminator,
                         @Nullable String hash, long serial) {

        boolean drop() {
            return discriminator == null;
        }
    }

    private static final class Run {

        final Random random;
        final Deque<String> trace = new ArrayDeque<>();
        final Fake fake = new Fake(this);
        final List<Subscriber> subscribers = new ArrayList<>();
        // every write, by serial, with the tick it was made at
        final Map<Long, Event> written = new HashMap<>();
        final Map<Long, Long> writtenAt = new HashMap<>();
        // orders every write and every listener's event
        long tick;
        long serial;
        int faults;
        // the first check a listener found broken
        @Nullable AssertionError broken;
        // the watchers of other clients, of tests before
        final int watchersBefore = MongoWatcher.watchedClients();

        Run(long seed) {
            random = new Random(seed);
        }

        void step(String what) {
            trace.addLast(what);
            if (trace.size() > 60) {
                trace.removeFirst();
            }
        }

        void explore() {
            subscribe();
            for (int step = 0; step < STEPS; step++) {
                List<Runnable> enabled = new ArrayList<>();
                enabled.add(this::write);
                enabled.add(this::write);
                if (!fake.loops.isEmpty()) {
                    enabled.add(this::round);
                    enabled.add(this::round);
                    enabled.add(this::round);
                }
                if (!open().isEmpty()) {
                    enabled.add(this::resume);
                    enabled.add(this::close);
                }
                if (open().size() < MOST_SUBSCRIPTIONS) {
                    enabled.add(this::subscribe);
                }
                if (faults < MOST_FAULTS && random.nextInt(6) == 0) {
                    enabled.add(this::fault);
                }
                enabled.get(random.nextInt(enabled.size())).run();
                checked();
            }
        }

        // what a listener found broken, raised here: thrown into the watcher, it would be handled as a listener's
        // failure
        void checked() {
            if (broken != null) {
                throw broken;
            }
        }

        List<Subscriber> open() {
            return subscribers.stream().filter(subscriber -> subscriber.open).toList();
        }

        void write() {
            write(pick(COLLECTIONS), pick(DISCRIMINATORS), pick(HASHES));
        }

        Event write(String collection, String discriminator, String hash) {
            Event event = fake.append(collection, discriminator, hash, ++serial);
            written.put(event.serial(), event);
            writtenAt.put(event.serial(), ++tick);
            step("write " + event);
            return event;
        }

        void round() {
            step("round");
            fake.round();
        }

        // the core's resume: after a loss, or of a subscription that seems silent
        void resume() {
            Subscriber subscriber = pick(open());
            step("resume " + subscriber.index + (subscriber.lost ? " (lost)" : " (silent)"));
            resume(subscriber);
        }

        void resume(Subscriber subscriber) {
            try {
                subscriber.resumeSubscription();
                subscriber.lost = false;
                subscriber.failed = false;
                subscriber.marker(++tick);
            } catch (StoreException | OutOfMemoryError e) {
                // the core tries again later, after an Error too
                subscriber.failed = true;
                step("resume failed: " + e.getMessage());
            }
        }

        void close() {
            Subscriber subscriber = pick(open());
            step("close " + subscriber.index);
            subscriber.open = false;
            subscriber.closeSubscription();
        }

        void subscribe() {
            Subscriber subscriber = new Subscriber(this, subscribers.size(), pick(COLLECTIONS), pick(DISCRIMINATORS));
            step("subscribe " + subscriber.index + " to " + subscriber.collection + "/" + subscriber.discriminator);
            subscriber.subscribedAt = ++tick;
            // open while it subscribes: the watcher may tell it of a gap or a loss before subscribe returns
            subscriber.open = true;
            try {
                subscriber.subscription = MongoWatcher.subscribe(fake.client, new MongoLocation("db",
                        subscriber.collection, subscriber.discriminator, Format.BINARY, Format.BINARY), subscriber,
                        subscriber.clusterTime, fake);
                subscribers.add(subscriber);
            } catch (StoreException | OutOfMemoryError e) {
                subscriber.open = false;
                step("subscribe failed: " + e.getMessage());
            }
        }

        void fault() {
            faults++;
            switch (random.nextInt(10)) {
                case 7, 8, 9 -> {
                    Point point = pick(List.of(Point.values()));
                    step("a fault to come out of the next " + point);
                    fake.erring.add(point);
                }
                case 0 -> {
                    step("the cursors broken");
                    fake.breakCursors();
                }
                case 4 -> {
                    step("the cursors silent");
                    fake.cursors.forEach(cursor -> cursor.silent = true);
                    fake.silenced = true;
                }
                case 1 -> {
                    fake.down = !fake.down;
                    step(fake.down ? "the store down" : "the store back");
                }
                case 5, 6 -> {
                    List<Subscriber> open = open();
                    if (open.isEmpty()) {
                        step("no listener to fail");
                    } else if (random.nextBoolean()) {
                        Subscriber subscriber = pick(open);
                        subscriber.errorsOnLost++;
                        step("the listener of " + subscriber.index + " to throw an Error on its next loss");
                    } else {
                        Subscriber subscriber = pick(open);
                        subscriber.failuresOnChanges++;
                        step("the listener of " + subscriber.index + " to fail on its next change");
                    }
                }
                case 2 -> {
                    fake.truncate();
                    step("the oplog truncated before " + fake.historyStart);
                }
                default -> {
                    String collection = pick(COLLECTIONS);
                    long at = ++tick;
                    fake.drop(collection);
                    step("collection " + collection + " dropped at " + at);
                }
            }
        }

        <T> T pick(List<T> options) {
            return options.get(random.nextInt(options.size()));
        }

        // the faults over: what is lost (or failed to resume) resumed once, then what seems silent (a write not
        // delivered) resumed once, after which a write reaches every subscription, as a resume returns once every
        // later write is delivered. Only a cursor gone silent may leave one seeming silent: the core's heartbeat is
        // the fallback for a network that stopped carrying, not for a loss the watcher knew of and did not tell
        void rest() {
            step("rest");
            fake.down = false;
            fake.erring.clear();
            subscribers.forEach(subscriber -> {
                subscriber.errorsOnLost = 0;
                subscriber.failuresOnChanges = 0;
            });
            drain();
            open().stream().filter(subscriber -> subscriber.lost || subscriber.failed).toList().forEach(this::resume);
            drain();
            Map<Subscriber, Event> beats = new HashMap<>();
            open().forEach(subscriber -> beats.put(subscriber, write(subscriber.collection, subscriber.discriminator,
                    "beat")));
            drain();
            // missing the write, and told nothing since (a listener failing on it is told of a gap)
            List<Subscriber> silent = open().stream().filter(subscriber -> !subscriber.lost
                    && !subscriber.delivered.contains(beats.get(subscriber).serial())
                    && !subscriber.markedAfter(writtenAt.get(beats.get(subscriber).serial()))).toList();
            assertThat(silent.isEmpty() || fake.silenced).as("subscriptions %s missing a write, told nothing, with no "
                    + "cursor silent", silent.stream().map(subscriber -> subscriber.index).toList()).isTrue();
            open().stream().filter(subscriber -> subscriber.lost || silent.contains(subscriber)).toList()
                    .forEach(this::resume);
            drain();
            checked();
            Map<Subscriber, Event> last = new HashMap<>();
            open().forEach(subscriber -> last.put(subscriber, write(subscriber.collection, subscriber.discriminator,
                    "last")));
            drain();
            checked();
            for (Subscriber subscriber : open()) {
                assertThat(subscriber.lost).as("subscription %d lost at rest", subscriber.index).isFalse();
                assertThat(subscriber.delivered).as("subscription %d: the write after the resumes",
                        subscriber.index).contains(last.get(subscriber).serial());
                for (Event event : written.values()) {
                    long at = writtenAt.get(event.serial());
                    if (at > subscriber.subscribedAt && subscriber.of(event)) {
                        assertThat(subscriber.delivered.contains(event.serial()) || subscriber.markedAfter(at))
                                .as("subscription %d: %s delivered or followed by a marker", subscriber.index, event)
                                .isTrue();
                    }
                }
            }
        }

        // rounds until every cursor has read the oplog to its end, and a few more for the reopens they found asked
        void drain() {
            int quiet = 0;
            for (int rounds = 0; rounds < 10_000 && !fake.loops.isEmpty(); rounds++) {
                fake.round();
                if (fake.cursors.stream().allMatch(cursor -> cursor.silent
                        || cursor.position >= fake.oplog.size())) {
                    if (quiet++ >= 3) {
                        return;
                    }
                } else {
                    quiet = 0;
                }
            }
            if (!fake.loops.isEmpty()) {
                throw new AssertionError("the watcher never came to rest");
            }
        }

        void closeAll() {
            open().forEach(subscriber -> {
                subscriber.open = false;
                subscriber.closeSubscription();
            });
            for (int rounds = 0; rounds < 100 && !fake.loops.isEmpty(); rounds++) {
                fake.round();
            }
            checked();
            assertThat(fake.loops).as("watching loops still running").isEmpty();
            assertThat(MongoWatcher.watchedClients()).as("watchers left").isEqualTo(watchersBefore);
            assertThat(fake.cursors).as("cursors left open").isEmpty();
        }
    }

    // a subscription and what its listener was told
    private static final class Subscriber implements ChangeListener {

        final Run run;
        final int index;
        final String collection;
        final String discriminator;
        final MongoClusterTime clusterTime = new MongoClusterTime();
        @Nullable ChangeSubscription subscription;
        boolean open;
        boolean lost;
        // whether its last resume failed, which the core tries again, as after a loss
        boolean failed;
        long subscribedAt;
        final Set<Long> delivered = new HashSet<>();
        final List<Long> markers = new ArrayList<>();
        // per key the newest version delivered since the last marker
        final Map<String, Long> newest = new HashMap<>();
        // the failures its listener has yet to throw: an Error on a loss, an exception on a change
        int errorsOnLost;
        int failuresOnChanges;
        // the streams the fake had opened when it was last told of a loss, -1 before
        long opensAtLoss = -1;

        Subscriber(Run run, int index, String collection, String discriminator) {
            this.run = run;
            this.index = index;
            this.collection = collection;
            this.discriminator = discriminator;
        }

        boolean of(Event event) {
            return event.collection().equals(collection) && discriminator.equals(event.discriminator());
        }

        void resumeSubscription() {
            if (subscription == null) {
                throw new IllegalStateException("not subscribed");
            }
            subscription.resume();
        }

        void closeSubscription() {
            if (subscription == null) {
                throw new IllegalStateException("not subscribed");
            }
            subscription.close();
        }

        void marker(long at) {
            markers.add(at);
            newest.clear();
        }

        boolean markedAfter(long at) {
            return markers.stream().anyMatch(marker -> marker > at);
        }

        @Override
        public void onChanges(List<Change> changes) {
            if (failuresOnChanges > 0) {
                // failing before it takes them: the changes missed, which a gap must follow
                failuresOnChanges--;
                run.step("  failed on " + changes.stream().map(Change::version).toList() + " at " + index);
                throw new IllegalStateException("simulated: a listener failing");
            }
            try {
                changed(changes);
            } catch (AssertionError e) {
                if (run.broken == null) {
                    run.broken = e;
                }
            }
        }

        private void changed(List<Change> changes) {
            assertThat(open).as("subscription %d delivered to after closing", index).isTrue();
            assertThat(changes).isNotEmpty();
            for (Change change : changes) {
                Event event = run.written.get(change.version());
                assertThat(event).as("subscription %d: %s written", index, change).isNotNull();
                assertThat(of(event)).as("subscription %d: %s of its collection and discriminator", index, event)
                        .isTrue();
                assertThat(event.hash()).isEqualTo(change.hash());
                BsonTimestamp time = clusterTime.get();
                assertThat(time != null && time.compareTo(event.time()) >= 0).as("subscription %d: the cluster time "
                        + "at %s's before its message", index, event).isTrue();
                Long before = newest.get(change.hash());
                assertThat(before == null || before <= change.version()).as("subscription %d: %s after %s, no "
                        + "marker between", index, change, before).isTrue();
                newest.put(change.hash(), change.version());
                delivered.add(change.version());
            }
            run.step("  delivered to " + index + ": " + changes.stream().map(Change::version).toList());
        }

        @Override
        public void onGap() {
            if (!open && run.broken == null) {
                run.broken = new AssertionError("subscription " + index + " told of a gap after closing");
            }
            run.step("  gap to " + index);
            marker(++run.tick);
            run.fake.mayErr(Point.GAP);
        }

        @Override
        public void onLost(Throwable cause) {
            if (!open && run.broken == null) {
                run.broken = new AssertionError("subscription " + index + " told of a loss after closing");
            }
            run.step("  lost to " + index);
            if (opensAtLoss == run.fake.opens && run.broken == null) {
                run.broken = new AssertionError("subscription " + index + " told of a loss again, no stream opened "
                        + "since");
            }
            opensAtLoss = run.fake.opens;
            lost = true;
            marker(++run.tick);
            if (errorsOnLost > 0) {
                errorsOnLost--;
                throw new OutOfMemoryError("simulated: a listener's Error");
            }
        }
    }

    // the database's oplog, its cursors and the watching loops the watcher started
    private static final class Fake implements MongoStreams {

        final Run run;
        final Object client = new Object();
        final List<Event> oplog = new ArrayList<>();
        final List<FakeCursor> cursors = new ArrayList<>();
        final List<Supplier<Round>> loops = new ArrayList<>();
        // the streams opened
        long opens;
        int seconds = 1;
        // the first place still in the oplog
        long historyStart = 1;
        boolean down;
        // whether a cursor went silent in this run
        boolean silenced;

        // the faults inside the instance armed, each coming out once of the next call there
        final Set<Point> erring = EnumSet.noneOf(Point.class);

        Fake(Run run) {
            this.run = run;
        }

        boolean comesOut(Point point) {
            if (!erring.remove(point)) {
                return false;
            }
            run.step("  a fault out of " + point);
            ERRORS.merge(point, 1, Integer::sum);
            return true;
        }

        void mayErr(Point point) {
            if (comesOut(point)) {
                throw new OutOfMemoryError("simulated: at " + point);
            }
        }

        Event append(String collection, String discriminator, String hash, long serial) {
            Event event = new Event(oplog.size() + 1L, new BsonTimestamp(seconds++, 1), collection, discriminator,
                    hash, serial);
            oplog.add(event);
            return event;
        }

        void drop(String collection) {
            oplog.add(new Event(oplog.size() + 1L, new BsonTimestamp(seconds++, 1), collection, null, null, 0));
        }

        // the oplog's oldest events gone: some after the furthest-behind cursor's position, where there are any, or
        // every one not read yet
        void truncate() {
            long behind = cursors.stream().mapToLong(cursor -> cursor.position).min().orElse(oplog.size());
            long cut = run.random.nextBoolean() ? oplog.size() : behind + 1 + run.random.nextInt(3);
            historyStart = Math.max(historyStart, Math.min(oplog.size(), cut));
        }

        void breakCursors() {
            cursors.forEach(cursor -> cursor.broken = true);
        }

        // runs one round of a watching loop, the last one gone once it stops
        void round() {
            Supplier<Round> loop = loops.get(run.random.nextInt(loops.size()));
            try {
                if (loop.get() == Round.STOP) {
                    loops.remove(loop);
                }
            } catch (RuntimeException | Error e) {
                // the driver's loop ends its thread on whatever a round throws (MongoDriverStreams#start); a check
                // failing on the way is raised by the run
                loops.remove(loop);
                run.step("the watching thread ended: " + e);
                if (e instanceof AssertionError failed && run.broken == null) {
                    run.broken = failed;
                }
            }
        }

        static BsonDocument token(long place) {
            return new BsonDocument("_data", new BsonInt64(place));
        }

        static MongoException historyLost() {
            return new MongoCommandException(new BsonDocument("code", new BsonInt32(286)).append("errmsg",
                    new BsonString("the history is lost")), new ServerAddress());
        }

        @Override
        public @Nullable BsonTimestamp majorityTime(String collection) {
            if (down || comesOut(Point.MAJORITY_UNREAD)) {
                return null;
            }
            mayErr(Point.MAJORITY);
            return oplog.isEmpty() ? new BsonTimestamp(0, 0) : oplog.get(oplog.size() - 1).time();
        }

        @Override
        public Cursor open(List<BsonDocument> stages, @Nullable BsonDocument resumeAfter,
                           @Nullable BsonTimestamp startAt) {
            if (down) {
                throw new MongoException("the store down");
            }
            mayErr(Point.OPEN);
            Set<String> collections = new HashSet<>();
            BsonValue names = stages.get(0).getDocument("$match").getArray("$or").get(0).asDocument()
                    .getDocument("ns.coll").getArray("$in");
            names.asArray().forEach(name -> collections.add(name.asString().getValue()));
            long position;
            if (resumeAfter != null) {
                position = resumeAfter.getInt64("_data").getValue();
                long resumed = position;
                if (cursors.stream().anyMatch(cursor -> cursor.position > resumed && cursor.reported == resumed)) {
                    LAGGING_REOPENS.incrementAndGet();
                }
                if (position + 1 < historyStart) {
                    throw historyLost();
                }
            } else if (startAt != null) {
                // inclusive: the events at the time and after it
                position = oplog.stream().filter(event -> event.time().compareTo(startAt) < 0)
                        .mapToLong(Event::place).max().orElse(0);
                if (position + 1 < historyStart) {
                    throw historyLost();
                }
            } else {
                position = oplog.size();
            }
            FakeCursor cursor = new FakeCursor(collections, position);
            cursors.add(cursor);
            opens++;
            return cursor;
        }

        @Override
        public void mark(String collection, String token) {
            throw new UnsupportedOperationException("no barriers here");
        }

        @Override
        public void start(String name, Supplier<Round> round) {
            if (comesOut(Point.START)) {
                // another cache of the database subscribing at that moment: it waits for the watcher's lock and goes
                // on once this one's subscription has failed
                run.subscribe();
                throw new OutOfMemoryError("simulated: at " + Point.START);
            }
            loops.add(round);
        }

        // the watching loop's rounds run until the join is done, as its thread would meanwhile; its failure as the
        // driver's wait reports it (MongoDriverStreams#await)
        @Override
        public void await(CompletableFuture<?> joined, long seconds) throws TimeoutException, ExecutionException,
                InterruptedException {
            for (int rounds = 0; rounds < MOST_AWAIT_ROUNDS && !joined.isDone(); rounds++) {
                if (loops.isEmpty()) {
                    break;
                }
                round();
            }
            if (!joined.isDone()) {
                throw new TimeoutException("not joined within " + MOST_AWAIT_ROUNDS + " rounds");
            }
            joined.get();
        }

        final class FakeCursor implements Cursor {

            final Set<String> collections;
            // the place of the last event it passed
            long position;
            // the place its token reports: that of the last event it returned, or past the other collections' events
            // it passed over since, once a later answer of the server told it (the post-batch resume token, at a time
            // after theirs: MongoStreamsTest), which the run chooses
            long reported;
            boolean broken;
            // a connection the network stopped carrying: no event, no failure, its position standing still
            boolean silent;
            boolean closed;

            FakeCursor(Set<String> collections, long position) {
                this.collections = collections;
                this.position = position;
                this.reported = position;
            }

            @Override
            public @Nullable ChangeStreamDocument<BsonDocument> tryNext() {
                if (closed) {
                    throw new IllegalStateException("the cursor closed");
                }
                if (broken || down) {
                    throw new MongoException("the connection lost");
                }
                if (silent) {
                    // its read waits, and fails once its timeout ends (MongoStreamsTest), or still waits
                    if (run.random.nextInt(4) == 0) {
                        SILENT_TIMEOUTS.incrementAndGet();
                        throw new MongoException("the read timed out");
                    }
                    return null;
                }
                if (position + 1 < historyStart) {
                    throw historyLost();
                }
                while (position < oplog.size()) {
                    Event event = oplog.get((int) position);
                    position++;
                    if (collections.contains(event.collection())) {
                        reported = position;
                        return document(event);
                    }
                }
                return null;
            }

            @Override
            public BsonDocument resumeToken() {
                if (run.random.nextBoolean()) {
                    reported = position;
                }
                return token(reported);
            }

            @Override
            public void close() {
                closed = true;
                cursors.remove(this);
                mayErr(Point.CLOSE);
            }

            // an insert of the whole document, or an update of its version, and its state or the flag of a value
            // written, as the stream's stages leave them
            private ChangeStreamDocument<BsonDocument> document(Event event) {
                BsonDocument namespace = new BsonDocument("db", new BsonString("db")).append("coll",
                        new BsonString(event.collection()));
                if (event.drop()) {
                    return new ChangeStreamDocument<>("drop", token(event.place()), namespace, "collection", null,
                            null, null, null, event.time(), null, null, null, null, null, null);
                }
                // only a drop has neither
                BsonDocument key = new BsonDocument("_id", new BsonDocument("d", new BsonString(
                        Objects.requireNonNull(event.discriminator()))).append("h", new BsonString(
                        Objects.requireNonNull(event.hash()))));
                BsonInt64 version = new BsonInt64(event.serial());
                if (event.serial() % 2 == 0) {
                    BsonDocument fields = new BsonDocument("version", version).append("valueWritten",
                            BsonBoolean.TRUE);
                    return new ChangeStreamDocument<>("update", token(event.place()), namespace, "collection", null,
                            null, null, key, event.time(), new UpdateDescription(List.of(), fields), null, null, null,
                            null, null);
                }
                BsonDocument full = new BsonDocument("state", new BsonString("VALUE")).append("version", version);
                return new ChangeStreamDocument<>("insert", token(event.place()), namespace, "collection", null, full,
                        null, key, event.time(), null, null, null, null, null, null);
            }
        }
    }
}
