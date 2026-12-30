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
package io.github.oberhoff.distributedcaffeine.adapter.redis;

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Redis change feed's concurrent code (RedisFeed) run on one thread against a fake of its driver, every step chosen
 * by a seeded random (VISION.md, phase 3, step 5): each seed one run, replayed by its seed. The fake holds each
 * keyspace's stream with its counter and the server's identity; a read waits until the run answers it (the entries
 * after its positions, or none as a block time ending), fails it (the connection lost), or the server refuses it (a
 * read across hash slots, as a managed service sharding behind one endpoint); the answers are handled by the feed's
 * tasks, which the run starts one at a time. Faults: a read failing, the connections silent (a network that stopped
 * carrying: no answer, no failure, which only the core's heartbeat notices), the store down for a while (its commands
 * and reads failing), and a failover losing the streams' tails onto another server (its run ID another), its clock
 * where it was or back where the lost tail began, the connection broken or kept (Redisson's default, Lettuce healing
 * it), and faults inside the instance: the threads handling the answers refused (a thread that cannot be started), an
 * {@code Error} out of starting a read (which connects), closing a connection, or a listener told of a gap or a loss,
 * and a listener failing on a change.
 * Meanwhile writes to two keyspaces sharing one reader, subscriptions opened and closed, and the core's part: the
 * heartbeat's check after each beat, a resume after a loss, and a resume of a subscription that seems silent.
 * <p>
 * Checked by the contract of the change feed (ChangeListener, ChangeSubscription): per key no version older than one
 * delivered since the subscription's last marker (a gap, a loss, a resume, after which the core checks what it holds),
 * nothing delivered that was never written or after closing; at rest every entry still in the stream delivered or
 * followed by a marker, every entry delivered and then lost in a failover followed by one, a subscription seeming
 * silent (a write not delivered, nothing told) only where a connection went silent, and, after one resume of each
 * subscription lost (or whose resume failed) and then one of each that seems silent, a write delivered to every
 * subscription, as a resume returns once every later write is delivered; once every subscription is closed, no
 * reader, connection or session left.
 *
 * @author Andreas Oberhoff
 */
class RedisFeedExplorationTest {

    private static final int SEEDS = 10_000;
    private static final int STEPS = 120;
    private static final int MOST_FAULTS = 4;
    private static final int MOST_SUBSCRIPTIONS = 3;
    private static final List<String> KEYSPACES = List.of("a", "b");
    private static final List<String> HASHES = List.of("h1", "h2");

    // the faults inside the instance that came out across the runs, by where
    private static final Map<Point, Integer> ERRORS = new EnumMap<>(Point.class);

    @Test
    void every_change_reaches_every_subscription_or_a_marker_follows_it() {
        // The core logs what it meets in every run, such as a gap, a store not answering or an error with its stack.
        // Over tens of thousands of seeds that took the test's time and filled the build's log, so it is dropped
        // meanwhile: the tests' logging writes to the System.err of the moment. A failure still names its seed and
        // its last steps.
        ERRORS.clear();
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
    }

    // the case the exploration found first (seed 65, before the fake broke a connection for good): a subscription has
    // read the stream's last entry when a failover loses it onto a server whose clock stands where the lost entry's
    // time was, the connection kept on the replica (Redisson's default); the heartbeat's check tells of the other
    // server, and the next write gets the lost entry's very ID and number. Read after the old position, it is passed
    // over, and the one after it follows its number: missed without a gap, unless the position is set back first
    @Test
    void a_write_at_the_id_of_an_entry_lost_in_a_failover_reaches_a_subscription_that_read_the_lost_one() {
        Run run = new Run(0);
        run.fake.refusingCrossSlot = false;
        run.steady = true;
        Subscriber subscriber = new Subscriber(run, 0, "a");
        subscriber.subscribedAt = ++run.tick;
        subscriber.subscription = run.stores.get("a").subscribe(subscriber);
        subscriber.open = true;
        run.subscribers.add(subscriber);
        run.write("a", "h1");
        Stored lost = run.write("a", "h2");
        run.drain();
        assertThat(subscriber.delivered).contains(lost.serial());

        long at = ++run.tick;
        run.fake.failover(1, 0, true).forEach(stored -> run.lostAt.put(stored.serial(), at));
        subscriber.checkSubscription();
        run.drain();
        Stored again = run.write("a", "h1");
        assertThat(again.id()).as("the lost entry's ID again").isEqualTo(lost.id());
        assertThat(again.number()).as("and its number").isEqualTo(lost.number());
        run.write("a", "h2");
        run.drain();

        assertThat(subscriber.delivered.contains(again.serial()) || subscriber.markedAfter(run.writtenAt.get(
                again.serial()))).as("the write at the lost entry's ID delivered, or a marker after it").isTrue();
    }

    // the same with the lost entries already read, their answer handled only after the check (seed 18930, against the
    // first fix, which compared the positions before that answer moved the position past the stream's again): the
    // answer is the old server's, and taken it would pass over the later writes at the lost entries' IDs
    @Test
    void entries_read_before_a_failover_that_lost_them_do_not_hide_the_writes_at_their_ids() {
        Run run = new Run(0);
        run.fake.refusingCrossSlot = false;
        run.steady = true;
        Subscriber subscriber = new Subscriber(run, 0, "a");
        subscriber.subscribedAt = ++run.tick;
        subscriber.subscription = run.stores.get("a").subscribe(subscriber);
        subscriber.open = true;
        run.subscribers.add(subscriber);
        run.write("a", "h1");
        run.drain();
        Stored lost = run.write("a", "h2");
        run.write("a", "h1");
        RedisFeedExplorationTest.Fake.Read read = run.fake.pending.remove(0);
        read.future().complete(run.fake.after(read.afterIds()));
        assertThat(run.fake.tasks).as("the answer not handled yet").isNotEmpty();

        long at = ++run.tick;
        run.fake.failover(2, 0, true).forEach(stored -> run.lostAt.put(stored.serial(), at));
        subscriber.checkSubscription();
        run.drain();
        Stored again = run.write("a", "h1");
        assertThat(again.id()).as("the first lost entry's ID again").isEqualTo(lost.id());
        run.write("a", "h2");
        run.drain();

        assertThat(subscriber.delivered.contains(again.serial()) || subscriber.markedAfter(run.writtenAt.get(
                again.serial()))).as("the write at the lost entry's ID delivered, or a marker after it").isTrue();
    }

    // a failover losing the stream's tail right after a subscription read its position: its first check sees another
    // server than the one it started on, and the write at the lost entry's ID reaches it. Read after the position,
    // the server was the new one already, nothing told, and the write was passed over (the fresh audit, 2026-12-23)
    @Test
    void a_failover_while_a_subscription_starts_is_seen_by_its_first_check() {
        Run run = new Run(0);
        run.fake.refusingCrossSlot = false;
        run.steady = true;
        run.write("a", "h1");
        Stored lost = run.write("a", "h2");
        Subscriber subscriber = new Subscriber(run, 0, "a");
        long at = run.tick + 1;
        run.fake.afterPosition = () -> run.fake.failover(1, 0, true)
                .forEach(stored -> run.lostAt.put(stored.serial(), at));
        subscriber.subscribedAt = ++run.tick;
        subscriber.subscription = run.stores.get("a").subscribe(subscriber);
        subscriber.open = true;
        run.subscribers.add(subscriber);
        run.drain();
        subscriber.checkSubscription();
        run.drain();
        Stored again = run.write("a", "h1");
        assertThat(again.id()).as("the lost entry's ID again").isEqualTo(lost.id());
        run.write("a", "h2");
        run.drain();

        assertThat(subscriber.delivered.contains(again.serial()) || subscriber.markedAfter(run.writtenAt.get(
                again.serial()))).as("the write at the lost entry's ID delivered, or a marker after it").isTrue();
    }

    // an Error thrown where a read starts (the heap full for a moment) is told as a loss, and leaves no read in flight:
    // the reader starts the next one on the subscription's resume. Before, it counted the read as in flight for good,
    // no answer coming to release it, and every subscription of the reader stayed silent (the fresh audit, 2026-12-23)
    @Test
    void an_error_starting_a_read_leaves_the_reader_to_read_again_on_a_resume() {
        Run run = new Run(0);
        run.fake.refusingCrossSlot = false;
        run.steady = true;
        Subscriber subscriber = new Subscriber(run, 0, "a");
        subscriber.subscribedAt = ++run.tick;
        subscriber.subscription = run.stores.get("a").subscribe(subscriber);
        subscriber.open = true;
        run.subscribers.add(subscriber);
        run.drain();
        run.fake.erring.add(Point.READ);
        run.write("a", "h1");
        run.drain();
        assertThat(run.fake.erring).as("thrown").isEmpty();
        assertThat(run.fake.pending).as("no read in flight").isEmpty();
        assertThat(subscriber.lost).as("told of the loss").isTrue();

        subscriber.resumeSubscription();
        Stored after = run.write("a", "h2");
        run.drain();

        assertThat(subscriber.delivered).as("read again").contains(after.serial());
    }

    // the faults inside the instance, by where: the handling refused, a listener failing on a change, or an Error coming
    // out
    private enum Point { HANDLING, READ, CLOSE, CHANGE, GAP, LOSS }

    // the reader splits while a lost subscription's resume reads the stream's position: the read is started on the
    // reader it moved to. Started on the one it left, which had ended, it was none, and the subscription, alone on its
    // keyspace's reader, resumed without a read (found 2026-12-24 by reading, after RedisFeedRaceTest had found the
    // split a step earlier)
    @Test
    void a_split_while_a_resume_reads_the_position_leaves_the_subscription_read() {
        Run run = new Run(0);
        run.fake.refusingCrossSlot = true;
        run.steady = true;
        Subscriber lost = run.subscribed("a");
        run.fake.pending.remove(0).fail("the connection lost");
        run.runTask();
        assertThat(lost.lost).isTrue();
        Subscriber closing = run.subscribed("a");
        run.subscribed("b");
        run.fake.pending.remove(0).future().complete(Map.of());
        run.runTask(); // the next read, of both keyspaces, is refused: its answer waits to be handled
        assertThat(run.fake.tasks).hasSize(1);
        closing.open = false;
        closing.closeSubscription();

        run.fake.afterPosition = run::runTask;
        lost.resumeSubscription();
        Stored after = run.write("a", "h1");
        run.drain();

        assertThat(RedisFeed.isSplit(run.fake.driver)).as("split meanwhile").isTrue();
        assertThat(lost.delivered).as("read again").contains(after.serial());
        run.closeAll();
    }

    // two caches lost on one reader; one resumed and reading, its read fails while the other's resume reads the
    // position: the other is still lost, as its resume tells. It returned as resumed instead, with no connection to
    // read from and nobody to tell it, so the cache trusted its copies (the review, 2026-12-24)
    @Test
    void a_loss_while_a_resume_reads_the_position_fails_that_resume() {
        Run run = new Run(0);
        run.steady = true;
        Subscriber lost = run.subscribed("a");
        run.fake.pending.remove(0).fail("the connection lost");
        run.runTask();
        Subscriber reading = run.subscribed("a");

        run.fake.afterPosition = () -> {
            run.fake.pending.remove(0).fail("the connection lost again");
            run.runTask();
        };
        assertThatThrownBy(lost::resumeSubscription).isInstanceOfSatisfying(StoreException.class,
                failure -> assertThat(failure.isRetryable()).isTrue());

        assertThat(reading.lost).as("the other told").isTrue();
        lost.resumeSubscription();
        Stored after = run.write("a", "h1");
        run.drain();
        assertThat(lost.delivered).contains(after.serial());
        reading.closeSubscription();
        lost.closeSubscription();
    }

    // the server unseen when subscribing (that one call failing) and a failover before the first check: nothing tells
    // whether the server the check sees is the one the position came from, so a gap (the review, 2026-12-24)
    @Test
    void a_server_unseen_when_subscribing_is_a_gap_at_the_first_check() {
        Run run = new Run(0);
        run.steady = true;
        run.fake.serverUnseen = true;
        Subscriber subscriber = run.subscribed("a");
        run.fake.serverUnseen = false;
        long before = run.tick;

        subscriber.checkSubscription();
        run.drain();

        assertThat(subscriber.markedAfter(before)).as("a gap told").isTrue();
        subscriber.closeSubscription();
    }

    // an entry of a stream: its stream, ID, number, key and version (the entry's serial, unique across the run)
    private record Stored(String stream, String id, long number, String hash, long serial) {
    }

    private static final class Run {

        final Random random;
        final Deque<String> trace = new ArrayDeque<>();
        final Fake fake = new Fake(this);
        final List<Subscriber> subscribers = new ArrayList<>();
        final Map<String, RedisStore> stores = new LinkedHashMap<>();
        // every entry ever written, by serial, with the tick it was written at
        final Map<Long, Stored> written = new HashMap<>();
        final Map<Long, Long> writtenAt = new HashMap<>();
        // the entries a failover lost, by serial, with the failover's tick
        final Map<Long, Long> lostAt = new HashMap<>();
        // orders every write and every listener's event
        long tick;
        long serial;
        int faults;
        // the first check a listener found broken
        @Nullable AssertionError broken;
        // whether the server's clock stands still between writes, so that a test can place them
        boolean steady;
        // the readers of other drivers, of tests before
        final int readersBefore = RedisFeed.openReaders();

        Run(long seed) {
            random = new Random(seed);
            fake.refusingCrossSlot = random.nextInt(4) == 0;
            for (String keyspace : KEYSPACES) {
                RedisKeys keys = new RedisKeys(keyspace, "d");
                stores.put(keyspace, new RedisStore(fake.driver, fake.driver.open(Duration.ofSeconds(1)), keys,
                        "Redis", Duration.ofSeconds(1)));
                fake.streams.put(keys.stream(), new ArrayList<>());
            }
        }

        Subscriber subscribed(String keyspace) {
            Subscriber subscriber = new Subscriber(this, subscribers.size(), keyspace);
            subscriber.open = true;
            subscriber.subscribedAt = ++tick;
            subscriber.subscription = stores.get(keyspace).subscribe(subscriber);
            subscribers.add(subscriber);
            return subscriber;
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
                if (!fake.tasks.isEmpty()) {
                    enabled.add(this::runTask);
                    enabled.add(this::runTask);
                }
                if (!fake.pending.isEmpty()) {
                    enabled.add(this::answer);
                    enabled.add(this::answer);
                }
                if (!open().isEmpty()) {
                    enabled.add(this::check);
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

        List<Subscriber> open() {
            return subscribers.stream().filter(subscriber -> subscriber.open).toList();
        }

        void write() {
            String keyspace = KEYSPACES.get(random.nextInt(KEYSPACES.size()));
            write(keyspace, HASHES.get(random.nextInt(HASHES.size())));
        }

        Stored write(String keyspace, String hash) {
            Stored stored = fake.append(new RedisKeys(keyspace, "d"), hash, ++serial, steady ? 0 : random.nextInt(3));
            written.put(stored.serial(), stored);
            writtenAt.put(stored.serial(), ++tick);
            step("write " + keyspace + " " + stored);
            return stored;
        }

        void runTask() {
            step("task");
            fake.tasks.removeFirst().run();
        }

        // a read answered: with the entries after its positions, or none (its block time ended); a read on a store
        // down fails, as its connection does
        void answer() {
            Fake.Read read = fake.pending.remove(random.nextInt(fake.pending.size()));
            if (fake.down) {
                step("read failing, the store down");
                read.fail("the store down");
            } else {
                Map<String, List<RedisStreamReader.Entry>> entries = fake.after(read.afterIds());
                step("read answered " + entries.keySet());
                read.future().complete(entries);
            }
        }

        void check() {
            Subscriber subscriber = pick(open());
            step("check " + subscriber.index);
            subscriber.checkSubscription();
        }

        // the core's resume: after a loss, or of a subscription that seems silent
        void resume() {
            Subscriber subscriber = pick(open());
            step("resume " + subscriber.index + (subscriber.lost ? " (lost)" : " (silent)"));
            if (random.nextInt(3) == 0) {
                // while it reads the stream's position, outside the reader's lock, the reader's threads go on: the read
                // of the others answered or failing, an answer handled (the review, 2026-12-24)
                fake.afterPosition = this::meanwhile;
            }
            resume(subscriber);
            fake.afterPosition = null;
        }

        private void meanwhile() {
            for (int events = 1 + random.nextInt(3); events > 0; events--) {
                if (!fake.pending.isEmpty() && random.nextBoolean()) {
                    if (random.nextBoolean()) {
                        step("meanwhile: a read failing");
                        fake.pending.remove(random.nextInt(fake.pending.size())).fail("the connection lost");
                    } else {
                        answer();
                    }
                } else if (!fake.tasks.isEmpty()) {
                    runTask();
                }
            }
        }

        void resume(Subscriber subscriber) {
            try {
                int losses = subscriber.losses;
                subscriber.resumeSubscription();
                if (subscriber.losses != losses) {
                    // lost again meanwhile: not resumed, the core tries again (InternalDelivery#onResumed)
                    step("resume lost again");
                    return;
                }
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
            String keyspace = KEYSPACES.get(random.nextInt(KEYSPACES.size()));
            Subscriber subscriber = new Subscriber(this, subscribers.size(), keyspace);
            step("subscribe " + subscriber.index + " to " + keyspace);
            // open while it subscribes: the reader may tell it of a loss before subscribe returns
            subscriber.open = true;
            try {
                subscriber.subscribedAt = ++tick;
                subscriber.subscription = stores.get(keyspace).subscribe(subscriber);
                subscribers.add(subscriber);
            } catch (StoreException | OutOfMemoryError e) {
                subscriber.open = false;
                step("subscribe failed: " + e.getMessage());
            }
        }

        void fault() {
            faults++;
            switch (random.nextInt(6)) {
                case 4, 5 -> {
                    Point point = pick(List.of(Point.values()));
                    step("a fault to come out of the next " + point);
                    fake.erring.add(point);
                }
                case 3 -> {
                    step("the connections silent");
                    fake.connections.forEach(Fake.Connection::silence);
                    fake.silenced = true;
                }
                case 0 -> {
                    if (fake.pending.isEmpty()) {
                        return;
                    }
                    step("read failing");
                    fake.pending.remove(random.nextInt(fake.pending.size())).fail("the connection lost");
                }
                case 1 -> {
                    fake.down = !fake.down;
                    step(fake.down ? "the store down" : "the store back");
                }
                default -> {
                    int lose = 1 + random.nextInt(3);
                    // the new server's clock where it was, or back where the lost tail began (behind by about the
                    // replication's lag), so that later entries may get the lost ones' IDs
                    long behind = random.nextBoolean() ? -1 : random.nextInt(3);
                    boolean kept = random.nextBoolean();
                    long at = ++tick;
                    List<Stored> lost = fake.failover(lose, behind, kept);
                    lost.forEach(stored -> lostAt.put(stored.serial(), at));
                    step("failover losing " + lost + ", the clock behind " + behind + (kept ? ", kept" : ", broken"));
                }
            }
        }

        <T> T pick(List<T> options) {
            return options.get(random.nextInt(options.size()));
        }

        // the faults over: the core's heartbeat checks, resumes what is lost (or failed to resume) once, then what
        // seems silent (a write not delivered) once, after which a write reaches every subscription, as a resume
        // returns once every later write is delivered. Only a connection gone silent may leave one seeming silent: the
        // core's heartbeat is the fallback for a network that stopped carrying, not for a loss the feed knew of and
        // did not tell
        void rest() {
            step("rest");
            fake.down = false;
            fake.erring.clear();
            open().forEach(Subscriber::checkSubscription);
            drain();
            open().stream().filter(subscriber -> subscriber.lost || subscriber.failed).toList().forEach(this::resume);
            drain();
            Map<String, Stored> beats = new HashMap<>();
            KEYSPACES.forEach(keyspace -> beats.put(keyspace, write(keyspace, "beat")));
            drain();
            checked();
            List<Subscriber> silent = open().stream().filter(subscriber -> !subscriber.lost
                    && !subscriber.delivered.contains(beats.get(subscriber.keyspace).serial())).toList();
            assertThat(silent.isEmpty() || fake.silenced).as("subscriptions %s missing a write, told nothing, with no "
                    + "connection silent", silent.stream().map(subscriber -> subscriber.index).toList()).isTrue();
            open().stream().filter(subscriber -> subscriber.lost || silent.contains(subscriber)).toList()
                    .forEach(this::resume);
            drain();
            Map<String, Stored> last = new HashMap<>();
            KEYSPACES.forEach(keyspace -> last.put(keyspace, write(keyspace, "last")));
            drain();
            checked();
            for (Subscriber subscriber : open()) {
                assertThat(subscriber.lost).as("subscription %d lost at rest", subscriber.index).isFalse();
                assertThat(subscriber.delivered).as("subscription %d: the write after the resumes",
                        subscriber.index).contains(last.get(subscriber.keyspace).serial());
            }
            for (Subscriber subscriber : open()) {
                String stream = new RedisKeys(subscriber.keyspace, "d").stream();
                for (Stored stored : fake.streams.get(stream)) {
                    long at = writtenAt.get(stored.serial());
                    if (at > subscriber.subscribedAt) {
                        assertThat(subscriber.delivered.contains(stored.serial()) || subscriber.markedAfter(at))
                                .as("subscription %d: %s in the stream, delivered or followed by a marker",
                                        subscriber.index, stored).isTrue();
                    }
                }
                for (long delivered : subscriber.delivered) {
                    Long lost = lostAt.get(delivered);
                    if (lost != null) {
                        assertThat(subscriber.markedAfter(lost)).as("subscription %d: %s delivered, lost in a "
                                + "failover, followed by a marker", subscriber.index, written.get(delivered)).isTrue();
                    }
                }
            }
        }

        // runs the tasks and answers the reads with entries; reads waiting for none answered a few times (block times
        // ending), so that every round's work is done
        void drain() {
            int empty = 0;
            for (int steps = 0; steps < 10_000; steps++) {
                if (!fake.tasks.isEmpty()) {
                    fake.tasks.removeFirst().run();
                    continue;
                }
                Fake.Read ready = fake.pending.stream().filter(read -> !fake.after(read.afterIds()).isEmpty())
                        .findFirst().orElse(null);
                if (ready != null) {
                    fake.pending.remove(ready);
                    ready.future().complete(fake.after(ready.afterIds()));
                    continue;
                }
                if (fake.pending.isEmpty() || empty++ >= 3) {
                    return;
                }
                Fake.Read waiting = fake.pending.remove(0);
                waiting.future().complete(Map.of());
            }
            throw new AssertionError("the feed never came to rest");
        }

        // what a listener found broken, raised here: thrown into the feed, it would be handled as a listener's failure
        void checked() {
            if (broken != null) {
                throw broken;
            }
        }

        void closeAll() {
            open().forEach(subscriber -> {
                subscriber.open = false;
                subscriber.closeSubscription();
            });
            while (!fake.tasks.isEmpty()) {
                fake.tasks.removeFirst().run();
            }
            checked();
            assertThat(RedisFeed.openReaders()).as("readers left").isEqualTo(readersBefore);
            assertThat(RedisFeed.isSplit(fake.driver)).as("the driver remembered as split").isFalse();
            assertThat(fake.openConnections).as("connections left open").isZero();
            assertThat(fake.openSessions).as("sessions left open, the stores' own two").isEqualTo(KEYSPACES.size());
        }
    }

    // a subscription and what its listener was told
    private static final class Subscriber implements ChangeListener {

        final Run run;
        final int index;
        final String keyspace;
        @Nullable ChangeSubscription subscription;

        void checkSubscription() {
            if (subscription == null) {
                throw new IllegalStateException("not subscribed");
            }
            subscription.check();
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
        boolean open;
        boolean lost;
        // how often it was told of a loss
        int losses;
        // whether its last resume failed, which the core tries again, as after a loss
        boolean failed;
        long subscribedAt;
        final Set<Long> delivered = new HashSet<>();
        final List<Long> markers = new ArrayList<>();
        // per key the newest version delivered since the last marker
        final Map<String, Long> newest = new HashMap<>();

        Subscriber(Run run, int index, String keyspace) {
            this.run = run;
            this.index = index;
            this.keyspace = keyspace;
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
            if (run.fake.comesOut(Point.CHANGE)) {
                // failing before it takes them: the changes missed, which a marker must follow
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
                Stored stored = run.written.get(change.version());
                assertThat(stored).as("subscription %d: %s written", index, change).isNotNull();
                assertThat(stored.hash()).isEqualTo(change.hash());
                assertThat(stored.stream()).as("of its stream").isEqualTo(new RedisKeys(keyspace, "d").stream());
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
            lost = true;
            losses++;
            marker(++run.tick);
            run.fake.mayErr(Point.LOSS);
        }
    }

    // the driver, its sessions and connections, and the server they reach
    private static final class Fake {

        final Map<String, List<Stored>> streams = new HashMap<>();
        final Map<String, Long> counters = new HashMap<>();
        final List<Read> pending = new ArrayList<>();
        final Deque<Runnable> tasks = new ArrayDeque<>();
        final Driver driver = new Driver();
        long clockMillis = 1_000;
        int server = 1;
        boolean down;
        // whether a connection went silent in this run
        boolean silenced;
        boolean refusingCrossSlot;
        final Run run;
        // the faults inside the instance armed, each coming out once of the next call there
        final Set<Point> erring = EnumSet.noneOf(Point.class);
        // run once right after the next position read: a failover between a subscription's reads
        @Nullable Runnable afterPosition;
        // whether the calls asking for the server fail, and only they
        boolean serverUnseen;
        int openSessions;
        int openConnections;
        int connectionsOpened;
        final List<Connection> connections = new ArrayList<>();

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

        // a read waiting for its answer
        // the connection by its number, which tells it apart
        record Read(int connection, Map<String, String> afterIds,
                    CompletableFuture<Map<String, List<RedisStreamReader.Entry>>> future) {

            void fail(String why) {
                future.completeExceptionally(new RedisCommandException(RedisCommandException.Kind.UNAVAILABLE,
                        "XREAD failed: " + why, new IllegalStateException(why)));
            }
        }

        // an entry added as XADD with an ID of the server's time adds it, numbered by the stream's counter; the
        // server's clock moved on by the given milliseconds first
        Stored append(RedisKeys keys, String hash, long serial, long millis) {
            clockMillis += millis;
            List<Stored> stream = streams.get(keys.stream());
            long[] last = stream.isEmpty() ? new long[]{0, 0} : parts(stream.get(stream.size() - 1).id());
            long time = Math.max(clockMillis, last[0]);
            long sequence = time == last[0] ? last[1] + 1 : 0;
            long number = counters.merge(keys.sequence(), 1L, Long::sum);
            Stored stored = new Stored(keys.stream(), time + "-" + sequence, number, hash, serial);
            stream.add(stored);
            return stored;
        }

        static long[] parts(String id) {
            int dash = id.indexOf('-');
            return new long[]{Long.parseLong(id.substring(0, dash)), Long.parseLong(id.substring(dash + 1))};
        }

        Map<String, List<RedisStreamReader.Entry>> after(Map<String, String> afterIds) {
            Map<String, List<RedisStreamReader.Entry>> entries = new LinkedHashMap<>();
            afterIds.forEach((stream, afterId) -> {
                List<RedisStreamReader.Entry> of = streams.getOrDefault(stream, List.of()).stream()
                        .filter(stored -> RedisFeed.after(stored.id(), afterId))
                        .map(stored -> new RedisStreamReader.Entry(stored.id(), Map.of("n",
                                Long.toString(stored.number()), "c", "W", "h", stored.hash(), "vh", "0", "vl",
                                Long.toString(stored.serial()))))
                        .toList();
                if (!of.isEmpty()) {
                    entries.put(stream, of);
                }
            });
            return entries;
        }

        // onto a replica lacking the streams' last entries (and their counters' last numbers), another server (its run
        // ID another), its clock where it was (behind negative) or that many milliseconds before the oldest lost
        // entry's time; the connections broken, or kept on the replica
        List<Stored> failover(int lose, long behind, boolean kept) {
            List<Stored> lost = new ArrayList<>();
            streams.forEach((stream, entries) -> {
                for (int i = 0; i < lose && !entries.isEmpty(); i++) {
                    lost.add(entries.remove(entries.size() - 1));
                }
                counters.put(counterOf(stream), entries.isEmpty() ? 0 : entries.get(entries.size() - 1).number());
            });
            if (behind >= 0 && !lost.isEmpty()) {
                clockMillis = lost.stream().mapToLong(stored -> parts(stored.id())[0]).min().orElseThrow() - behind;
            }
            server++;
            if (!kept) {
                List.copyOf(connections).forEach(Connection::end);
            }
            return lost;
        }

        String counterOf(String stream) {
            return KEYSPACES.stream().map(keyspace -> new RedisKeys(keyspace, "d"))
                    .filter(keys -> keys.stream().equals(stream)).findFirst().orElseThrow().sequence();
        }

        final class Driver extends RedisDriver {

            Driver() {
                super(new Object());
            }

            @Override
            RedisSession open(Duration timeout) {
                openSessions++;
                return new Session();
            }

            @Override
            Executor handling() {
                return task -> {
                    // a cached pool's thread that cannot be started
                    mayErr(Point.HANDLING);
                    tasks.addLast(task);
                };
            }
        }

        final class Session implements RedisSession {

            private boolean closed;

            @Override
            public Object eval(RedisScript script, List<String> keys, List<byte[]> arguments) {
                if (down) {
                    throw new RedisCommandException(RedisCommandException.Kind.UNAVAILABLE, "the store down",
                            new IllegalStateException("down"));
                }
                if (script.equals(RedisScripts.POSITION)) {
                    List<Stored> stream = streams.get(keys.get(0));
                    String id = stream.isEmpty() ? "0-0" : stream.get(stream.size() - 1).id();
                    List<Object> position = List.of(id.getBytes(StandardCharsets.UTF_8),
                            counters.getOrDefault(keys.get(1), 0L));
                    Runnable after = afterPosition;
                    if (after != null) {
                        afterPosition = null;
                        after.run();
                    }
                    return position;
                }
                if (script.equals(RedisScripts.SERVER)) {
                    if (serverUnseen) {
                        throw new RedisCommandException(RedisCommandException.Kind.UNAVAILABLE, "no answer",
                                new IllegalStateException("no answer"));
                    }
                    return ("server-" + server).getBytes(StandardCharsets.UTF_8);
                }
                throw new UnsupportedOperationException(script.toString());
            }

            @Override
            public RedisServer server() {
                throw new UnsupportedOperationException();
            }

            // opened without a round trip, as the libraries open it: the first read connects
            @Override
            public RedisStreamReader openReader() {
                openConnections++;
                Connection connection = new Connection();
                connections.add(connection);
                return connection;
            }

            @Override
            public void close() {
                if (!closed) {
                    closed = true;
                    openSessions--;
                }
            }
        }

        final class Connection implements RedisStreamReader {

            private final int number = ++connectionsOpened;
            private boolean closed;
            // a connection the network stopped carrying: its reads never answered, never failing, until it is closed
            private boolean silent;
            private final List<Read> held = new ArrayList<>();

            void silence() {
                silent = true;
                List.copyOf(pending).stream().filter(read -> read.connection() == number).forEach(read -> {
                    pending.remove(read);
                    held.add(read);
                });
            }

            @Override
            public Map<String, List<Entry>> read(Map<String, String> afterIds, Duration block, int count) {
                throw new UnsupportedOperationException("read asynchronously");
            }

            @Override
            public CompletableFuture<Map<String, List<Entry>>> readAsync(Map<String, String> afterIds,
                                                                          Duration block, int count) {
                mayErr(Point.READ);
                if (closed) {
                    return CompletableFuture.failedFuture(new RedisCommandException(
                            RedisCommandException.Kind.UNAVAILABLE, "the connection closed",
                            new IllegalStateException("closed")));
                }
                if (refusingCrossSlot && afterIds.size() > 1) {
                    return CompletableFuture.failedFuture(new RedisCommandException(
                            RedisCommandException.Kind.REFUSED,
                            "XREAD failed: CROSSSLOT Keys in request don't hash to the same slot",
                            new IllegalStateException("CROSSSLOT")));
                }
                Read read = new Read(number, Map.copyOf(afterIds), new CompletableFuture<>());
                if (silent) {
                    held.add(read);
                    return read.future();
                }
                pending.add(read);
                return read.future();
            }

            @Override
            public void close() {
                end();
                mayErr(Point.CLOSE);
            }

            // fails the read waiting on it, as closing a connection does, or the server ending it
            void end() {
                if (!closed) {
                    closed = true;
                    openConnections--;
                    connections.remove(this);
                    List.copyOf(pending).stream().filter(read -> read.connection() == number).forEach(read -> {
                        pending.remove(read);
                        read.fail("the connection closed");
                    });
                    held.forEach(read -> read.fail("the connection closed"));
                    held.clear();
                }
            }
        }
    }
}
