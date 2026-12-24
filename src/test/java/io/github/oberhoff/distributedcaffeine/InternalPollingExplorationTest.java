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

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.PrimitiveStore;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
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
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The core's polling feed (InternalPollingStore) run on the simulated environment against a fake table behind Store and
 * ChangeScan, every step chosen by a seeded random (VISION.md, phase 3, step 5): each seed one run, replayed by its
 * seed. The table keeps per row its state, version, write time and announcement time by the store's clock; a write
 * becomes visible when it commits, later than its write time by the time its call takes, so a call slower than the
 * overlap commits after every poll window that could report it, unless announced; a write whose outcome is unknown
 * commits or not, within twice the timeout; the control row is backdated and reported by every scan; tombstones and
 * expired rows are pruned once older than the grace period plus the overlap, as maintenance does. Three caches on one
 * table (two of one discriminator, one of another) poll as one group. Faults: the store down for a while (writes,
 * scans, announcements and reads failing; longer than the grace period too), and a failover losing the latest commits
 * onto another server, each store's first scan there failing for it (as the JDBC store notices another server),
 * whether a poll makes it or an announcement; and faults inside the instance: the store executor refusing a poll or an
 * announcement, an {@code Error} (the heap full for a moment) out of a scan, an announcement, or a listener told of a
 * gap or a loss, and a listener failing on a change. Meanwhile writes of values
 * and tombstones (fast, slower than the overlap, of unknown outcome), invalidateAll (the control row), expiry runs,
 * subscriptions opened and closed, the time moving on, and the core's part: a resume, after a loss or not.
 * <p>
 * Checked by the contract of the change feed (ChangeListener, ChangeSubscription): per key no version older than one
 * delivered since the subscription's last marker (a gap, a loss, a resume), nothing delivered that never committed to
 * its discriminator or after closing, the control row's version delivered last not delivered again; at rest every
 * commit after the subscription delivered (that version or a later one of its key) or followed by a marker, every
 * commit delivered and then lost in a failover followed by one, and, after the resumes of each subscription lost (or
 * whose resume failed), a write delivered to every subscription; once every subscription is closed, no poll left. An
 * instance without a subscription stands for a cache whose polls stopped (lost, and not resumed yet), which still
 * writes and expires.
 *
 * @author Andreas Oberhoff
 */
class InternalPollingExplorationTest {

    // fewer under mutation testing (the pom's profile "mutation"), where every surviving mutant runs it again
    private static final int SEEDS = Integer.getInteger("exploration.seeds", 30_000);
    private static final int STEPS = 120;
    private static final int MOST_FAULTS = 4;
    private static final Duration INTERVAL = Duration.ofSeconds(1);
    private static final Duration OVERLAP = Duration.ofSeconds(2);
    private static final Duration GRACE = Duration.ofSeconds(10);
    // longer than half the overlap: a write of unknown outcome may land later than every poll window could report it
    private static final Duration TIMEOUT = Duration.ofSeconds(3);
    // as maintenance prunes: the core's grace is the tombstones' minus the overlap. So short (five minutes in the
    // library) that in one run of some hundred thousand, scans waiting inside a call for as long as it, a row is pruned
    // before its late announcement: a limit of this test, met only with many more seeds than it runs
    private static final Duration RETENTION = GRACE.plus(OVERLAP);
    private static final List<String> HASHES = List.of("h1", "h2", "h3");

    // the faults inside the instances that came out across the runs, by where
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

    // the faults inside the instances, by where: the store executor refusing, a listener failing on a change, or an Error
    // coming out
    private enum Point { EXECUTOR, SCAN, ANNOUNCE, CHANGE, GAP, LOSS }

    // a row's state: its kind (as a scan reports it), version, write time and the time it was last announced, by the
    // store's clock (nanoseconds)
    private record State(Change.Kind kind, long version, long writeTime, long announceTime) {

        long changedAt() {
            return Math.max(writeTime, announceTime);
        }
    }

    // a commit: the row, the state before and after (null: no row), and the tick it committed at
    private record Commit(String discriminator, String hash, @Nullable State before, @Nullable State after,
                          long tick) {
    }

    private static final class Run {

        final Random random;
        final Deque<String> trace = new ArrayDeque<>();
        final SimulatedEnvironment environment;
        final Table table;
        final List<Instance> instances = new ArrayList<>();
        // every commit, in order, and the ticks at which a failover lost one (by its place in the list)
        final List<Commit> commits = new ArrayList<>();
        final Map<Integer, Long> lostAt = new HashMap<>();
        // orders every commit and every listener's event
        long tick;
        long serial;
        int faults;
        int subscriptions;
        // the first check a listener found broken
        @Nullable AssertionError broken;

        // the faults inside the instances armed, each coming out once of the next call there
        final Set<Point> erring = EnumSet.noneOf(Point.class);
        // the store executor every instance shares: runs a task at once, whose failure ends its thread and nothing
        // else, or refuses it, as a bounded one while it is full
        final Executor executor = task -> {
            if (comesOut(Point.EXECUTOR)) {
                throw new RejectedExecutionException("simulated: the executor full");
            }
            try {
                task.run();
            } catch (RuntimeException | OutOfMemoryError e) {
                step("  the executor's thread ended: " + e.getMessage());
            }
        };

        boolean comesOut(Point point) {
            if (!erring.remove(point)) {
                return false;
            }
            step("  a fault out of " + point);
            ERRORS.merge(point, 1, Integer::sum);
            return true;
        }

        void mayErr(Point point) {
            if (comesOut(point)) {
                throw new OutOfMemoryError("simulated: at " + point);
            }
        }

        Run(long seed) {
            random = new Random(seed);
            environment = new SimulatedEnvironment(seed);
            table = new Table(this);
            for (String discriminator : List.of("d1", "d1", "d2")) {
                instances.add(new Instance(this, instances.size(), discriminator));
            }
        }

        void step(String what) {
            trace.addLast(String.format("%7d ms %s", environment.nanoTime() / 1_000_000, what));
            if (trace.size() > 80) {
                trace.removeFirst();
            }
        }

        void explore() {
            subscribe(instances.get(0));
            for (int step = 0; step < STEPS; step++) {
                List<Runnable> enabled = new ArrayList<>();
                enabled.add(this::write);
                enabled.add(this::write);
                enabled.add(this::advance);
                enabled.add(this::advance);
                enabled.add(this::advance);
                enabled.add(this::control);
                enabled.add(this::expire);
                if (!open().isEmpty()) {
                    enabled.add(this::resume);
                    enabled.add(this::close);
                }
                if (instances.stream().anyMatch(instance -> instance.subscriber == null)) {
                    enabled.add(this::subscribe);
                }
                if (faults < MOST_FAULTS && random.nextInt(8) == 0) {
                    enabled.add(this::fault);
                }
                enabled.get(random.nextInt(enabled.size())).run();
                checked();
            }
        }

        // what a listener found broken, raised here: thrown into a poll, it would end it as a failure
        void checked() {
            if (broken != null) {
                throw broken;
            }
        }

        List<Subscriber> open() {
            return instances.stream().map(instance -> instance.subscriber).filter(Objects::nonNull).toList();
        }

        <T> T pick(List<T> options) {
            return options.get(random.nextInt(options.size()));
        }

        // how long the next call takes: mostly fast, sometimes slower than the overlap
        long callNanos() {
            int roll = random.nextInt(100);
            if (roll < 70) {
                return random.nextInt(200) * 1_000_000L;
            }
            if (roll < 85) {
                return OVERLAP.toNanos() + 100_000_000L + random.nextInt(4_000) * 1_000_000L;
            }
            return 200_000_000L + random.nextInt(1_800) * 1_000_000L;
        }

        void write() {
            Instance instance = pick(instances);
            String hash = pick(HASHES);
            long version = ++serial;
            Write write = random.nextInt(4) == 0 ? Write.tombstone(hash, version)
                    : Write.value(hash, bytes(hash), bytes("v" + version), version);
            instance.store.unknown = random.nextInt(12) == 0;
            step("write " + instance.discriminator + "/" + hash + " v" + version + (write.value() == null
                    ? " (tombstone)" : "") + " through " + instance.index + (instance.store.unknown
                    ? " (outcome unknown)" : ""));
            try {
                instance.polling.write(List.of(write));
            } catch (StoreException | OutOfMemoryError e) {
                step("  write failed: " + e.getMessage());
            }
        }

        void control() {
            Instance instance = pick(instances);
            long version = ++serial;
            step("invalidateAll " + instance.discriminator + " v" + version + " through " + instance.index);
            try {
                instance.polling.writeControl(Write.value(Store.CONTROL_HASH, bytes("control"), bytes("c"),
                        version), instance.store.time());
            } catch (StoreException e) {
                step("  invalidateAll failed: " + e.getMessage());
            }
        }

        void expire() {
            Instance instance = pick(instances);
            long version = ++serial;
            Duration maxAge = Duration.ofMillis(random.nextInt(6_000));
            instance.store.unknown = random.nextInt(12) == 0;
            instance.store.partly = !instance.store.unknown && random.nextInt(6) == 0;
            step("expire " + instance.discriminator + " older than " + maxAge.toMillis() + " ms at v" + version
                    + " through " + instance.index + (instance.store.unknown ? " (outcome unknown)" : "")
                    + (instance.store.partly ? " (by the primitives, failing after the first)" : ""));
            try {
                instance.polling.expire(maxAge, version, 100);
            } catch (StoreException | OutOfMemoryError e) {
                step("  expire failed: " + e.getMessage());
            }
        }

        void advance() {
            Duration by = Duration.ofMillis(100 + random.nextInt(3_000));
            step("advance " + by.toMillis() + " ms");
            environment.advance(by);
        }

        // the core's resume: after a loss, or not (a heartbeat suspecting its copies)
        void resume() {
            Subscriber subscriber = pick(open());
            step("resume " + subscriber.index + (subscriber.lost ? " (lost)" : ""));
            resume(subscriber);
        }

        @SuppressWarnings("resource") // the subscriber's, closed by close() or closeAll()
        void resume(Subscriber subscriber) {
            try {
                subscriber.subscription().resume();
                subscriber.lost = false;
                subscriber.failed = false;
                subscriber.marker(++tick);
            } catch (StoreException e) {
                // the core tries again later
                subscriber.failed = true;
                step("  resume failed: " + e.getMessage());
            }
        }

        void close() {
            Subscriber subscriber = pick(open());
            step("close " + subscriber.index);
            subscriber.open = false;
            subscriber.instance.subscriber = null;
            subscriber.subscription().close();
        }

        void subscribe() {
            subscribe(pick(instances.stream().filter(instance -> instance.subscriber == null).toList()));
        }

        void subscribe(Instance instance) {
            Subscriber subscriber = new Subscriber(this, ++subscriptions, instance);
            step("subscribe " + subscriber.index + " on " + instance.index + " (" + instance.discriminator + ")");
            subscriber.subscribedAt = ++tick;
            subscriber.subscription = instance.polling.subscribe(subscriber);
            instance.subscriber = subscriber;
        }

        void fault() {
            faults++;
            if (random.nextInt(3) == 0) {
                Point point = pick(List.of(Point.values()));
                step("a fault to come out of the next " + point);
                erring.add(point);
            } else if (random.nextBoolean()) {
                table.down = !table.down;
                step(table.down ? "the store down" : "the store back");
            } else {
                int lost = table.failover(1 + random.nextInt(3));
                step("failover losing the last " + lost + " commits");
            }
        }

        void committed(Commit commit) {
            commits.add(commit);
            step("  committed " + commit.discriminator() + "/" + commit.hash() + " "
                    + (commit.after() == null ? "pruned" : commit.after().kind() + " v" + commit.after().version()));
        }

        // at rest the scans wait no more, as the writes are fast: the store answers again
        boolean resting;

        // the faults over: what is lost (or failed to resume) resumed, the polls catching up, then a write through
        // each instance reaches every subscription of its discriminator
        void rest() {
            step("rest");
            resting = true;
            table.down = false;
            erring.clear();
            // resumed as often as lost, as the core does: a loss may still come once the store is back, a poll after
            // the grace failing once more for another server
            for (int round = 0; round < 3; round++) {
                environment.advance(INTERVAL.multipliedBy(3));
                open().stream().filter(subscriber -> subscriber.lost || subscriber.failed).toList()
                        .forEach(this::resume);
            }
            environment.advance(INTERVAL.multipliedBy(3));
            checked();
            Map<String, Long> last = new HashMap<>();
            for (String discriminator : List.of("d1", "d2")) {
                Instance through = instances.stream().filter(instance -> instance.discriminator.equals(discriminator))
                        .findFirst().orElseThrow();
                long version = ++serial;
                through.store.unknown = false;
                through.store.fast = true;
                step("write " + discriminator + "/h1 v" + version + " (last)");
                through.polling.write(List.of(Write.value("h1", bytes("h1"), bytes("last"), version)));
                last.put(discriminator, version);
            }
            environment.advance(INTERVAL.multipliedBy(3));
            checked();
            for (Subscriber subscriber : open()) {
                String discriminator = subscriber.instance.discriminator;
                assertThat(subscriber.lost).as("subscription %d lost at rest", subscriber.index).isFalse();
                assertThat(subscriber.delivered("h1", last.get(discriminator)))
                        .as("subscription %d: the write after the resumes", subscriber.index).isTrue();
                for (int place = 0; place < commits.size(); place++) {
                    Commit commit = commits.get(place);
                    State after = commit.after();
                    if (!commit.discriminator().equals(discriminator) || commit.tick() < subscriber.subscribedAt
                            || after == null) {
                        continue;
                    }
                    Long lost = lostAt.get(place);
                    if (lost == null) {
                        assertThat(subscriber.delivered(commit.hash(), after.version())
                                || subscriber.markedAfter(commit.tick()))
                                .as("subscription %d: %s/%s v%d delivered or followed by a marker", subscriber.index,
                                        discriminator, commit.hash(), after.version()).isTrue();
                    } else if (subscriber.deliveredExactly(commit.hash(), after.version())) {
                        assertThat(subscriber.markedAfter(lost)).as("subscription %d: %s/%s v%d delivered, lost in "
                                        + "a failover, followed by a marker", subscriber.index, discriminator,
                                commit.hash(), after.version()).isTrue();
                    }
                }
            }
        }

        void closeAll() {
            for (Subscriber subscriber : open()) {
                subscriber.open = false;
                subscriber.instance.subscriber = null;
                subscriber.subscription().close();
            }
            environment.advance(INTERVAL.multipliedBy(3));
            int scans = table.scans;
            environment.advance(INTERVAL.multipliedBy(5));
            checked();
            assertThat(table.scans).as("polls after every subscription closed").isEqualTo(scans);
            assertThat(groupsOf(environment)).as("polling groups left").isZero();
        }
    }

    // the polling groups left of a run's environment (InternalPollingStore.GROUPS)
    // on the map itself, as InternalPollingStore guards it
    @SuppressWarnings({"unchecked", "java:S3011", "SynchronizationOnLocalVariableOrMethodParameter"})
    static long groupsOf(InternalEnvironment environment) {
        try {
            Field field = InternalPollingStore.class.getDeclaredField("GROUPS");
            field.setAccessible(true);
            Map<Object, Object> groups = (Map<Object, Object>) field.get(null);
            synchronized (groups) {
                return groups.keySet().stream().filter(key -> key.toString().contains(environment.toString()))
                        .count();
            }
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    // a cache instance: its store on the table, the core's polling store on it, its subscription if any
    private static final class Instance {

        final int index;
        final String discriminator;
        final FakeStore store;
        final InternalPollingStore polling;
        @Nullable Subscriber subscriber;

        Instance(Run run, int index, String discriminator) {
            this.index = index;
            this.discriminator = discriminator;
            this.store = new FakeStore(run, discriminator);
            this.polling = new InternalPollingStore("cache " + index, store, store, INTERVAL, OVERLAP, GRACE,
                    TIMEOUT, run.executor, run.environment);
        }
    }

    // a subscription and what its listener was told
    private static final class Subscriber implements ChangeListener {

        final Run run;
        final int index;
        final Instance instance;
        @Nullable ChangeSubscription subscription;
        boolean open = true;
        boolean lost;
        // whether its last resume failed, which the core tries again, as after a loss
        boolean failed;
        long subscribedAt;
        // per key the versions delivered
        final Map<String, Set<Long>> delivered = new HashMap<>();
        final List<Long> markers = new ArrayList<>();
        // per key the newest version delivered since the last marker
        final Map<String, Long> newest = new HashMap<>();
        // the control row's version delivered last; not known once the listener failed, as the changes it failed on, or
        // those after a gap it failed on, were handed out and may have held one it did not see
        @Nullable Long lastControl;

        Subscriber(Run run, int index, Instance instance) {
            this.run = run;
            this.index = index;
            this.instance = instance;
        }

        ChangeSubscription subscription() {
            if (subscription == null) {
                throw new IllegalStateException("not subscribed");
            }
            return subscription;
        }

        boolean delivered(String hash, long version) {
            return delivered.getOrDefault(hash, Set.of()).stream().anyMatch(each -> each >= version);
        }

        boolean deliveredExactly(String hash, long version) {
            return delivered.getOrDefault(hash, Set.of()).contains(version);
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
            if (run.comesOut(Point.CHANGE)) {
                // failing before it takes them: the changes missed, which a marker must follow
                lastControl = null;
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
            String discriminator = instance.discriminator;
            for (Change change : changes) {
                assertThat(run.commits.stream().anyMatch(commit -> commit.discriminator().equals(discriminator)
                        && commit.hash().equals(change.hash()) && commit.after() != null
                        && commit.after().version() == change.version() && commit.after().kind() == change.kind()))
                        .as("subscription %d: %s committed to %s", index, change, discriminator).isTrue();
                Long before = newest.get(change.hash());
                assertThat(before == null || before <= change.version()).as("subscription %d: %s after v%s, no "
                        + "marker between", index, change, before).isTrue();
                if (Store.CONTROL_HASH.equals(change.hash())) {
                    // the version delivered last not again (taken for another invalidateAll, after a gap); an older
                    // one the row went back to in a failover is a change
                    assertThat(lastControl == null || lastControl != change.version()).as("subscription %d: the "
                            + "control row's v%d delivered once", index, change.version()).isTrue();
                    lastControl = change.version();
                }
                newest.put(change.hash(), change.version());
                delivered.computeIfAbsent(change.hash(), ignored -> new HashSet<>()).add(change.version());
            }
            run.step("  delivered to " + index + ": " + changes.stream().map(change -> change.hash() + " v"
                    + change.version()).toList());
        }

        @Override
        public void onGap() {
            if (!open && run.broken == null) {
                run.broken = new AssertionError("subscription " + index + " told of a gap after closing");
            }
            run.step("  gap to " + index);
            marker(++run.tick);
            if (run.erring.contains(Point.GAP)) {
                lastControl = null;
            }
            run.mayErr(Point.GAP);
        }

        @Override
        public void onLost(Throwable cause) {
            if (!open && run.broken == null) {
                run.broken = new AssertionError("subscription " + index + " told of a loss after closing");
            }
            run.step("  lost to " + index);
            lost = true;
            marker(++run.tick);
            run.mayErr(Point.LOSS);
        }
    }

    // the table every instance shares: rows by discriminator and hash, the store's state
    private static final class Table {

        final Run run;
        final Map<String, State> rows = new HashMap<>();
        boolean down;
        // the server answering, which a failover changes
        int server;
        int scans;

        Table(Run run) {
            this.run = run;
        }

        static String key(String discriminator, String hash) {
            return discriminator + "/" + hash;
        }

        long now() {
            return run.environment.nanoTime();
        }

        void requireUp() {
            if (down) {
                throw new StoreException("the store down", false);
            }
        }

        // an advancing write (Write#ADVANCE): applied only where no row exists or the row's version is smaller
        void advance(String discriminator, String hash, State after) {
            State now = rows.get(key(discriminator, hash));
            if (now == null || now.version() < after.version()) {
                commit(discriminator, hash, after);
            } else {
                run.step("  refused " + discriminator + "/" + hash + " v" + after.version() + ", the row at v"
                        + now.version());
            }
        }

        void commit(String discriminator, String hash, @Nullable State after) {
            String key = key(discriminator, hash);
            State before = after == null ? rows.remove(key) : rows.put(key, after);
            run.committed(new Commit(discriminator, hash, before, after, ++run.tick));
        }

        // the latest commits lost, their rows as before them; the next scan fails for it
        int failover(int count) {
            int lost = 0;
            for (int place = run.commits.size() - 1; place >= 0; place--) {
                if (lost == count) {
                    break;
                }
                if (run.lostAt.containsKey(place)) {
                    continue;
                }
                Commit commit = run.commits.get(place);
                String key = key(commit.discriminator(), commit.hash());
                if (commit.before() == null) {
                    rows.remove(key);
                } else {
                    rows.put(key, commit.before());
                }
                run.lostAt.put(place, ++run.tick);
                lost++;
            }
            server++;
            return lost;
        }

        // maintenance: tombstones and expired rows pruned once older than the retention
        void prune() {
            long oldest = now() - RETENTION.toNanos();
            for (Map.Entry<String, State> entry : List.copyOf(rows.entrySet())) {
                State state = entry.getValue();
                String[] parts = entry.getKey().split("/", 2);
                if (state.kind() != Change.Kind.WRITTEN && state.changedAt() < oldest) {
                    commit(parts[0], parts[1], null);
                }
            }
        }
    }

    // one instance's store on the table: its discriminator's rows; a call takes its time (the time moving on meanwhile,
    // the polls running), and commits at its end
    private static final class FakeStore implements Store, ChangeScan {

        final Run run;
        final Table table;
        final String discriminator;
        // the next write or expiry: its outcome unknown (committed or not, within twice the timeout), or fast
        boolean unknown;
        boolean fast;
        // the next expiry: by PrimitiveStore's own loop (primitives)
        boolean partly;
        // the server its last scan reached: a scan reaching another fails once, as the JDBC store's does (each store
        // on its own), whoever made it, a poll or an announcement
        int server;

        FakeStore(Run run, String discriminator) {
            this.run = run;
            this.table = run.table;
            this.discriminator = discriminator;
        }

        // the call's time passing: the polls due meanwhile run, its commit not visible to them yet
        private void taking(long nanos) {
            run.environment.advance(Duration.ofNanos(nanos));
        }

        // an outcome unknown: committed or not, within twice the timeout of the call's start, the call failing at its
        // timeout or earlier
        @SuppressWarnings("FutureReturnValueIgnored") // a commit landing is never canceled
        private void unknownOutcome(long start, Runnable commit) {
            boolean commits = run.random.nextBoolean();
            long landsAt = start + run.random.nextInt((int) (TIMEOUT.toMillis() * 2 - 1)) * 1_000_000L;
            run.step("  outcome unknown: " + (commits ? "commits at " + landsAt / 1_000_000 + " ms" : "never "
                    + "commits"));
            if (commits) {
                long delay = Math.max(1, landsAt - table.now());
                run.environment.schedule(commit, Duration.ofNanos(delay));
            }
            // failing at its timeout, or earlier (a connection reset while it commits), the commit landing after
            long failsIn = 1 + run.random.nextInt((int) TIMEOUT.toMillis()) * 1_000_000L;
            taking(run.random.nextBoolean() ? TIMEOUT.toNanos() : failsIn);
            if (run.random.nextInt(4) == 0) {
                // an Error after the call was sent (the heap full for a moment, reading its answer), as unknown
                throw new OutOfMemoryError("simulated: reading the answer");
            }
            throw new StoreException("the call's outcome is unknown", true);
        }

        @Override
        public WriteResult write(Collection<Write> writes) {
            table.requireUp();
            long start = table.now();
            Runnable commit = () -> {
                for (Write write : writes) {
                    table.advance(discriminator, write.hash(), new State(write.value() == null
                            ? Change.Kind.INVALIDATED : Change.Kind.WRITTEN, write.version(), start, Long.MIN_VALUE));
                }
            };
            if (unknown) {
                unknown = false;
                unknownOutcome(start, commit);
            }
            taking(fast ? 1_000_000L : run.callNanos());
            fast = false;
            commit.run();
            return WriteResult.allApplied();
        }

        // the table behind PrimitiveStore's primitives, as an adapter built on it (for expiry alone): each row its own
        // call, taking its time and committing at its end with the write time of its start, the connection lost
        // after the first row, the failure's outcome known. PrimitiveStore's loop reports such a failure as partly
        // applied, so that the polling store announces what committed late; reported as applying nothing, a row whose
        // call took longer than the overlap was never delivered (the audit by bug class, 2026-12-14, candidate C: "a
        // rewrite of unknown outcome reported as none", then found by this with the fix taken back)
        private PrimitiveStore primitives(long scanned) {
            return new PrimitiveStore() {

                private int calls;

                @Override
                protected List<Head> scanRows() {
                    List<Head> heads = new ArrayList<>();
                    table.rows.forEach((key, state) -> {
                        String[] parts = key.split("/", 2);
                        if (parts[0].equals(discriminator)) {
                            heads.add(new Head(parts[1], switch (state.kind()) {
                                case WRITTEN -> io.github.oberhoff.distributedcaffeine.spi.State.VALUE;
                                case INVALIDATED -> io.github.oberhoff.distributedcaffeine.spi.State.TOMBSTONE;
                                case EXPIRED -> io.github.oberhoff.distributedcaffeine.spi.State.EXPIRED;
                            }, state.version(), Duration.ofNanos(scanned - state.writeTime()), null));
                        }
                    });
                    return heads;
                }

                @Override
                protected boolean replaceRow(String hash, long expected, long version, byte @Nullable [] key,
                                             byte @Nullable [] value, io.github.oberhoff.distributedcaffeine.spi.State state,
                                             @Nullable Duration expiresAfter) {
                    if (calls++ > 0) {
                        throw new StoreException("the connection lost", false);
                    }
                    table.requireUp();
                    long start = table.now();
                    State now = table.rows.get(Table.key(discriminator, hash));
                    if (now == null || now.version() != expected) {
                        return false;
                    }
                    // within its timeout, as the adapters bound each call: longer, the announcement twice the timeout
                    // later came after the row was pruned, the retention being short here (five minutes in the library)
                    taking(Math.min(run.callNanos(), TIMEOUT.toNanos()));
                    table.commit(discriminator, hash, new State(Change.Kind.EXPIRED, version, start, Long.MIN_VALUE));
                    return true;
                }

                @Override
                protected Map<String, Row> readRows(Collection<String> hashes) {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected boolean insertRow(String hash, long version, byte @Nullable [] key,
                                            byte @Nullable [] value, io.github.oberhoff.distributedcaffeine.spi.State state,
                                            @Nullable Duration expiresAfter) {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected boolean touchRow(String hash, long version, Duration expiresAfter) {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected boolean deleteRow(String hash, long version) {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected List<Head> scanRowsChangedWithin(Duration within) {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected void announceRow(String hash) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Instant time() {
                    return FakeStore.this.time();
                }

                @Override
                public void close() {
                    // nothing held
                }
            };
        }

        // backdated: the write time the last instant before the given time, reported by every scan whatever it is
        @Override
        public WriteResult writeControl(Write control, Instant before) {
            table.requireUp();
            long writeTime = toNanos(before) - 1;
            taking(run.callNanos());
            table.advance(discriminator, Store.CONTROL_HASH, new State(Change.Kind.WRITTEN, control.version(),
                    writeTime, Long.MIN_VALUE));
            return WriteResult.allApplied();
        }

        @Override
        public int expire(Duration maxAge, long version, int limit) {
            table.requireUp();
            long start = table.now();
            if (partly) {
                partly = false;
                try (PrimitiveStore primitives = primitives(start)) {
                    return primitives.expire(maxAge, version, limit);
                }
            }
            List<String> expiring = table.rows.entrySet().stream().filter(entry -> entry.getKey().startsWith(
                    discriminator + "/") && !entry.getKey().endsWith(Store.CONTROL_HASH)
                    && entry.getValue().kind() == Change.Kind.WRITTEN && entry.getValue().version() < version
                    && start - entry.getValue().writeTime() >= maxAge.toNanos())
                    .map(entry -> entry.getKey().split("/", 2)[1]).toList();
            Runnable commit = () -> expiring.forEach(hash -> {
                State now = table.rows.get(Table.key(discriminator, hash));
                if (now != null && now.kind() == Change.Kind.WRITTEN && now.version() < version) {
                    table.commit(discriminator, hash, new State(Change.Kind.EXPIRED, version, start,
                            Long.MIN_VALUE));
                }
            });
            if (unknown) {
                unknown = false;
                unknownOutcome(start, commit);
            }
            taking(run.callNanos());
            commit.run();
            return expiring.size();
        }

        @Override
        public List<Change> changedWithin(Duration within) {
            table.requireUp();
            run.mayErr(Point.SCAN);
            table.scans++;
            if (server != table.server) {
                server = table.server;
                throw new StoreException("another server answers since the last scan", false);
            }
            return changes(within);
        }

        // the group's scans in one statement, as the JDBC store reads them: every member's server noted, the call
        // failing once where any was another
        @Override
        public Map<ChangeScan, List<Change>> changedWithin(Map<ChangeScan, Duration> scans) {
            table.requireUp();
            run.mayErr(Point.SCAN);
            table.scans++;
            boolean another = false;
            for (ChangeScan member : scans.keySet()) {
                FakeStore store = (FakeStore) member;
                another |= store.server != table.server;
                store.server = table.server;
            }
            if (another) {
                throw new StoreException("another server answers since the last scan", false);
            }
            // the statement waiting before it runs (a connection of a pool, a lock, a slow server), the windows
            // counted back from when it runs: a wait longer than the previous one by more than the overlap left the
            // changes just after the previous poll in no window, told by nothing (the audit by bug class, 2026-12-14,
            // candidate C, found by this wait with the fix taken back)
            if (!run.resting) {
                long waits = run.callNanos();
                run.step("  the scan waits " + waits / 1_000_000 + " ms");
                taking(waits);
            }
            Map<ChangeScan, List<Change>> changes = new HashMap<>();
            scans.forEach((member, within) -> changes.put(member, ((FakeStore) member).changes(within)));
            return changes;
        }

        private List<Change> changes(Duration within) {
            table.prune();
            long from = table.now() - within.toNanos();
            List<Change> changes = new ArrayList<>();
            table.rows.forEach((key, state) -> {
                String[] parts = key.split("/", 2);
                if (parts[0].equals(discriminator) && (Store.CONTROL_HASH.equals(parts[1])
                        || state.changedAt() >= from)) {
                    changes.add(new Change(state.kind(), parts[1], state.version()));
                }
            });
            return changes;
        }

        // the rows' announcement time now, nothing else of them changed; a missing row skipped
        @Override
        public void announce(Collection<String> hashes) {
            table.requireUp();
            run.mayErr(Point.ANNOUNCE);
            long now = table.now();
            run.step("  announced " + discriminator + " " + hashes);
            for (String hash : hashes) {
                String key = Table.key(discriminator, hash);
                State state = table.rows.get(key);
                if (state != null) {
                    table.rows.put(key, new State(state.kind(), state.version(), state.writeTime(), now));
                }
            }
        }

        @Override
        public Object scanGroup() {
            return table;
        }

        // the probe of a resume
        @Override
        public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
            table.requireUp();
            return Map.of();
        }

        @Override
        public Instant time() {
            return Instant.EPOCH.plusNanos(table.now());
        }

        static long toNanos(Instant instant) {
            return Duration.between(Instant.EPOCH, instant).toNanos();
        }

        @Override
        public VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long countValues(Duration maxAge) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int touch(Collection<Touch> touches) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int pruneToSize(long maxSize, Duration minAge, int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int pruneTombstones(Duration retention, int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            // nothing held
        }
    }
}
