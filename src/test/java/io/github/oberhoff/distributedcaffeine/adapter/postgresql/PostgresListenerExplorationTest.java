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
package io.github.oberhoff.distributedcaffeine.adapter.postgresql;

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * PostgreSQL's listener (PostgresListener) run on one thread against a fake of pgjdbc behind PostgresSessions, every
 * step chosen by a seeded random (VISION.md, phase 3, step 5): each seed one run, replayed by its seed. The fake holds
 * the server's notification queue: a notification reaches every connection listening on its channel since before it
 * was queued, in commit order; notifying transactions commit one at a time (a lock each takes before it queues its
 * entry), so at most one write is queued and not committed yet, and a connection listening from then on misses it, as
 * on PostgreSQL up to 12 where the last listener ended meanwhile; a notification of the listener's own waits for it.
 * LISTEN and UNLISTEN are answered through the stream, a write may commit while the listener connects (delivered as
 * pgjdbc's early notifications), and the listener's reading loops run when the run chooses, a wait for an answer or a
 * probe running them. Faults: the connections broken (a network failure), the backends terminated (an ErrorResponse,
 * then the connection closed), the connections silent (a network that stopped carrying, which only the core's
 * heartbeat notices), the store down for a while (connections and notifications failing, the connections broken), and
 * faults inside the instance: an {@code Error} (the heap full for a moment, a thread that cannot be started) out of
 * connecting, starting the reading loop, sending a command, notifying, or a listener told of a gap or a loss, and a
 * listener failing on a change.
 * Meanwhile writes to three channels, subscriptions opened and closed (a channel joining and leaving on the
 * connection), and the core's part: a resume after a loss, and a resume of a subscription that seems silent.
 * <p>
 * Checked by the contract of the change feed (ChangeListener, ChangeSubscription): per key no version older than one
 * delivered since the subscription's last marker (a gap, a loss, a resume), nothing delivered that was never written to
 * its channel or after closing; at rest every write committed after the subscription delivered or followed by a
 * marker, a subscription seeming silent at rest (a write not delivered, nothing told) only where a connection went
 * silent, and, after one resume of each subscription lost (or whose resume failed) and then one of each that seems
 * silent, a write delivered
 * to every subscription, as a resume returns once every later write is delivered; once every subscription is closed,
 * no session, reading loop or connection left.
 * <p>
 * A wait for an answer or a probe runs the loops, but a connection's failure is not read meanwhile: the listener waits
 * for an answer under its session's lock, which the reading thread would wait for to report the loss, so such a wait
 * ends by its timeout instead, as it would where the failure comes after the command.
 *
 * @author Andreas Oberhoff
 */
class PostgresListenerExplorationTest {

    private static final int SEEDS = 20_000;
    private static final int STEPS = 120;
    private static final int MOST_FAULTS = 4;
    private static final int MOST_SUBSCRIPTIONS = 3;
    private static final int MOST_AWAIT_ROUNDS = 50;
    private static final List<String> CHANNELS = List.of("t1.d1", "t1.d2", "t2.d1");
    private static final List<String> HASHES = List.of("h1", "h2");

    // the Errors thrown across the runs, by where: each must have come out somewhere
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
        assertThat(ERRORS.keySet()).as("where an Error came out").containsExactlyInAnyOrder(Point.values());
    }

    // where an Error may come out: of the driver and the threads (PostgresSessions), or of a listener told of a gap or a
    // loss, which it took first
    private enum Point { CONNECT, START, SEND, NOTIFY, GAP, LOSS }

    // a write: its channel, key and version (its serial, unique across the run)
    private record Write(String channel, String hash, long serial) {

        String payload() {
            return (serial % 2 == 0 ? Change.Kind.WRITTEN : Change.Kind.INVALIDATED) + "|" + hash + "|" + serial;
        }
    }

    private static final class Run {

        final Random random;
        final Deque<String> trace = new ArrayDeque<>();
        final Fake fake = new Fake(this);
        final List<Subscriber> subscribers = new ArrayList<>();
        // every write, by serial, with the tick it committed at
        final Map<Long, Write> written = new HashMap<>();
        final Map<Long, Long> committedAt = new HashMap<>();
        // orders every commit and every listener's event
        long tick;
        long serial;
        int faults;
        // the first check a listener found broken
        @Nullable AssertionError broken;
        // the sessions of other data sources, of tests before
        final int sessionsBefore = PostgresListener.openSessions();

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
                if (fake.pending != null) {
                    enabled.add(this::commit);
                }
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

        // what a listener found broken, raised here: thrown into the listener, it would be handled as a listener's
        // failure
        void checked() {
            if (broken != null) {
                throw broken;
            }
        }

        List<Subscriber> open() {
            return subscribers.stream().filter(subscriber -> subscriber.open).toList();
        }

        // a write queued, then committed at once or left committing until the run commits it or a notification waits
        // for it
        void write() {
            Write write = new Write(pick(CHANNELS), pick(HASHES), ++serial);
            written.put(write.serial(), write);
            if (random.nextBoolean()) {
                step("write " + write);
                fake.queue(write);
                fake.commit();
            } else {
                step("write " + write + " committing");
                fake.queue(write);
            }
        }

        Write write(String channel, String hash) {
            Write write = new Write(channel, hash, ++serial);
            written.put(write.serial(), write);
            step("write " + write);
            fake.queue(write);
            fake.commit();
            return write;
        }

        void commit() {
            step("commit");
            fake.commit();
        }

        void committed(Write write) {
            committedAt.put(write.serial(), ++tick);
            step("  committed " + write.serial());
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
            Subscriber subscriber = new Subscriber(this, subscribers.size(), pick(CHANNELS));
            step("subscribe " + subscriber.index + " to " + subscriber.channel);
            // open while it subscribes: the listener may tell it of a gap or a loss before subscribe returns
            subscriber.open = true;
            try {
                subscriber.subscription = PostgresListener.subscribe(fake.listenerDataSource, fake,
                        (channel, payload, timeout) -> fake.pgNotify(channel, payload),
                        subscriber.channel, "cache " + subscriber.index, subscriber);
                // what commits from now on is delivered (contract point 4)
                subscriber.subscribedAt = ++tick;
                subscribers.add(subscriber);
            } catch (StoreException | OutOfMemoryError e) {
                subscriber.open = false;
                step("subscribe failed: " + e.getMessage());
            }
        }

        void fault() {
            faults++;
            switch (random.nextInt(7)) {
                case 4, 5 -> {
                    Point point = pick(List.of(Point.values()));
                    step("an Error to come out of the next " + point);
                    fake.erring.add(point);
                }
                case 6 -> {
                    step("a listener to fail on its next change");
                    fake.failingOnChange = true;
                }
                case 0 -> {
                    step("the connections broken");
                    fake.links.forEach(link -> link.broken = true);
                }
                case 1 -> {
                    step("the backends terminated");
                    fake.links.forEach(FakeLink::terminate);
                }
                case 2 -> {
                    step("the connections silent");
                    fake.links.forEach(link -> link.silent = true);
                    fake.silenced = true;
                }
                default -> {
                    fake.down = !fake.down;
                    if (fake.down) {
                        fake.links.forEach(link -> link.broken = true);
                    }
                    step(fake.down ? "the store down" : "the store back");
                }
            }
        }

        <T> T pick(List<T> options) {
            return options.get(random.nextInt(options.size()));
        }

        // the faults over: what is lost (or failed to resume) resumed once, then what seems silent (a write not
        // delivered) resumed once, after which a write reaches every subscription, as a resume returns once every
        // later write is delivered.
        // Only a connection gone silent may leave one seeming silent: the core's heartbeat is the fallback for a
        // network that stopped carrying, not for a loss the listener knew of and did not tell
        void rest() {
            step("rest");
            fake.down = false;
            fake.erring.clear();
            fake.failingOnChange = false;
            fake.commit();
            drain();
            open().stream().filter(subscriber -> subscriber.lost || subscriber.failed).toList().forEach(this::resume);
            drain();
            Map<Subscriber, Write> beats = new HashMap<>();
            open().forEach(subscriber -> beats.put(subscriber, write(subscriber.channel, "beat")));
            drain();
            List<Subscriber> silent = open().stream().filter(subscriber -> !subscriber.lost
                    && !subscriber.delivered.contains(beats.get(subscriber).serial())).toList();
            assertThat(silent.isEmpty() || fake.silenced).as("subscriptions %s missing a write, told nothing, with no "
                    + "connection silent", silent.stream().map(subscriber -> subscriber.index).toList()).isTrue();
            open().stream().filter(subscriber -> subscriber.lost || silent.contains(subscriber)).toList()
                    .forEach(this::resume);
            drain();
            checked();
            Map<Subscriber, Write> last = new HashMap<>();
            open().forEach(subscriber -> last.put(subscriber, write(subscriber.channel, "last")));
            drain();
            checked();
            for (Subscriber subscriber : open()) {
                assertThat(subscriber.lost).as("subscription %d lost at rest", subscriber.index).isFalse();
                assertThat(subscriber.delivered).as("subscription %d: the write after the resumes",
                        subscriber.index).contains(last.get(subscriber).serial());
                for (Write write : written.values()) {
                    Long at = committedAt.get(write.serial());
                    if (at != null && at > subscriber.subscribedAt && write.channel().equals(subscriber.channel)) {
                        assertThat(subscriber.delivered.contains(write.serial()) || subscriber.markedAfter(at))
                                .as("subscription %d: %s delivered or followed by a marker", subscriber.index, write)
                                .isTrue();
                    }
                }
            }
        }

        // rounds until every connection that carries has handed on what it received, and a few more
        void drain() {
            int quiet = 0;
            for (int rounds = 0; rounds < 10_000 && !fake.loops.isEmpty(); rounds++) {
                fake.round();
                if (fake.links.stream().allMatch(link -> link.silent || (!link.broken && link.inbox.isEmpty()))) {
                    if (quiet++ >= 3) {
                        return;
                    }
                } else {
                    quiet = 0;
                }
            }
            if (!fake.loops.isEmpty()) {
                throw new AssertionError("the listener never came to rest");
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
            assertThat(fake.loops).as("reading loops still running").isEmpty();
            assertThat(PostgresListener.openSessions()).as("sessions left").isEqualTo(sessionsBefore);
            assertThat(fake.links).as("connections not let go of").isEmpty();
        }
    }

    // a subscription and what its listener was told
    private static final class Subscriber implements ChangeListener {

        final Run run;
        final int index;
        final String channel;
        @Nullable ChangeSubscription subscription;
        boolean open;
        boolean lost;
        // whether its last resume failed, which the core tries again, as after a loss
        boolean failed;
        long subscribedAt = Long.MAX_VALUE;
        final Set<Long> delivered = new HashSet<>();
        final List<Long> markers = new ArrayList<>();
        // per key the newest version delivered since the last marker
        final Map<String, Long> newest = new HashMap<>();

        Subscriber(Run run, int index, String channel) {
            this.run = run;
            this.index = index;
            this.channel = channel;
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
            if (run.fake.failingOnChange) {
                // failing before it takes them: the changes missed, which a marker must follow
                run.fake.failingOnChange = false;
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
                Write write = run.written.get(change.version());
                assertThat(write).as("subscription %d: %s written", index, change).isNotNull();
                assertThat(write.channel()).as("subscription %d: %s of its channel", index, write)
                        .isEqualTo(channel);
                assertThat(run.committedAt).as("subscription %d: %s committed", index, write)
                        .containsKey(write.serial());
                assertThat(write.hash()).isEqualTo(change.hash());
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
            marker(++run.tick);
            run.fake.mayErr(Point.LOSS);
        }
    }

    // a connection taken over: the channels it listens on, each since when, and what it received and not read yet
    private static final class FakeLink implements PostgresSessions.Link {

        final Fake fake;
        final int pid;
        final Map<String, Long> listening = new HashMap<>();
        final Deque<PostgresSessions.Message> inbox = new ArrayDeque<>();
        final List<PostgresSessions.Notification> early = new ArrayList<>();
        boolean broken;
        // a connection the network stopped carrying: nothing arrives, nothing is answered, nothing fails
        boolean silent;
        boolean terminated;
        boolean released;

        FakeLink(Fake fake, int pid) {
            this.fake = fake;
            this.pid = pid;
        }

        // the backend ends the session: an ErrorResponse, then the connection closed
        void terminate() {
            if (!broken && !silent && !terminated) {
                terminated = true;
                inbox.add(new PostgresSessions.Failure("terminating connection due to administrator command "
                        + "(SQL state 57P01)"));
            }
        }

        // a notification committed, received where it listens on the channel since before it was queued
        void deliver(String channel, String payload, long queuedAt) {
            Long since = listening.get(channel);
            if (since != null && since < queuedAt && !broken && !silent && !terminated) {
                inbox.add(new PostgresSessions.Notification(fake.serverPid, channel, payload));
            }
        }

        @Override
        public int pid() {
            return pid;
        }

        @Override
        public List<PostgresSessions.Notification> early() {
            return List.copyOf(early);
        }

        @Override
        public PostgresSessions.@Nullable Message receive() throws IOException {
            boolean failing = released || broken || (terminated && inbox.isEmpty())
                    || inbox.peek() instanceof PostgresSessions.Failure;
            if (failing && fake.awaiting) {
                // read once the wait is over (see the class comment)
                return null;
            }
            if (released) {
                throw new IOException("the connection closed");
            }
            if (broken || (terminated && inbox.isEmpty())) {
                throw new IOException("the connection reset");
            }
            if (silent) {
                return null;
            }
            return inbox.poll();
        }

        @Override
        public void send(String sql) throws IOException {
            if (released || broken || terminated) {
                throw new IOException("the connection reset");
            }
            if (fake.run.random.nextBoolean()) {
                fake.mayErr(Point.SEND); // nothing of it sent; or below, all of it
            }
            if (silent) {
                return;
            }
            if (sql.startsWith("LISTEN ")) {
                // a channel listened on already keeps listening as it did
                listening.putIfAbsent(unquote(sql.substring("LISTEN ".length())), ++fake.ticks);
            } else if (sql.startsWith("UNLISTEN ")) {
                listening.remove(unquote(sql.substring("UNLISTEN ".length())));
            } else {
                throw new IllegalArgumentException(sql);
            }
            inbox.add(new PostgresSessions.Ready());
            fake.mayErr(Point.SEND);
        }

        @Override
        public void release() {
            released = true;
            fake.links.remove(this);
        }

        static String unquote(String quoted) {
            return quoted.substring(1, quoted.length() - 1).replace("\"\"", "\"");
        }
    }

    // the server's notification queue, the connections taken over and the reading loops the listener started
    private static final class Fake implements PostgresSessions {

        final Run run;
        final Object listenerDataSource = new Object();
        final List<FakeLink> links = new ArrayList<>();
        final List<Supplier<Round>> loops = new ArrayList<>();
        final int serverPid = 1;
        int pids = 100;
        // orders the queue's entries and the LISTENs
        long ticks;
        // the write queued and not committed yet, and when it was queued
        @Nullable Write pending;
        long pendingAt;
        boolean down;
        // whether a wait for an answer or a probe runs the loops
        boolean awaiting;
        // whether a connection went silent in this run
        boolean silenced;

        // the faults inside the instance armed, each thrown once by the next call there
        final Set<Point> erring = EnumSet.noneOf(Point.class);
        boolean failingOnChange;

        Fake(Run run) {
            this.run = run;
        }

        void mayErr(Point point) {
            if (erring.remove(point)) {
                run.step("  an Error out of " + point);
                ERRORS.merge(point, 1, Integer::sum);
                throw new OutOfMemoryError("simulated: at " + point);
            }
        }

        // queued, the one committing before committed first (it holds the lock this one waits for)
        void queue(Write write) {
            commit();
            pending = write;
            pendingAt = ++ticks;
        }

        void commit() {
            Write write = pending;
            if (write != null) {
                pending = null;
                List.copyOf(links).forEach(link -> link.deliver(write.channel(), write.payload(), pendingAt));
                run.committed(write);
            }
        }

        // a notification through a cache's data source: queued once the one committing has committed, then committed
        void pgNotify(String channel, String payload) {
            if (down) {
                throw new StoreException("the store down", false);
            }
            mayErr(Point.NOTIFY);
            commit();
            long at = ++ticks;
            List.copyOf(links).forEach(link -> link.deliver(channel, payload, at));
        }

        // runs one round of a reading loop, the last one gone once it stops
        void round() {
            Supplier<Round> loop = loops.get(run.random.nextInt(loops.size()));
            try {
                if (loop.get() == Round.STOP) {
                    loops.remove(loop);
                }
            } catch (OutOfMemoryError e) {
                // the driver's loop ends its thread on whatever a round throws (PostgresDriverSessions#start)
                loops.remove(loop);
                run.step("the reading thread ended: " + e);
            }
        }

        @Override
        public Link connect(Collection<String> channels) {
            if (down) {
                throw new StoreException("Connecting the PostgreSQL listener failed: the store down", false);
            }
            mayErr(Point.CONNECT);
            FakeLink link = new FakeLink(this, ++pids);
            for (String channel : channels) {
                link.listening.putIfAbsent(channel, ++ticks);
            }
            links.add(link);
            // a write of another client committing between the LISTENs and the stream taken over: pgjdbc's
            if (pending == null && run.random.nextInt(4) == 0) {
                Write write = new Write(run.pick(CHANNELS), run.pick(HASHES), ++run.serial);
                run.written.put(write.serial(), write);
                run.step("write " + write + " while connecting");
                queue(write);
                commit();
                while (!link.inbox.isEmpty()) {
                    link.early.add((Notification) link.inbox.poll());
                }
            }
            return link;
        }

        @Override
        public void start(String name, Supplier<Round> round) {
            mayErr(Point.START);
            loops.add(round);
        }

        // the reading loops' rounds run until the answer or the probe is there, as their threads would meanwhile
        @Override
        public void await(CompletableFuture<?> answered, Duration timeout) throws InterruptedException,
                ExecutionException, TimeoutException {
            boolean outer = !awaiting;
            awaiting = true;
            try {
                for (int rounds = 0; rounds < MOST_AWAIT_ROUNDS && !answered.isDone(); rounds++) {
                    if (loops.isEmpty()) {
                        break;
                    }
                    round();
                }
            } finally {
                if (outer) {
                    awaiting = false;
                }
            }
            if (!answered.isDone()) {
                throw new TimeoutException("not answered within " + MOST_AWAIT_ROUNDS + " rounds");
            }
            answered.get();
        }
    }
}
