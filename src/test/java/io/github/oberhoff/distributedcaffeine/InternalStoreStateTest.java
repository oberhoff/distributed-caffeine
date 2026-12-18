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

import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.Instance;
import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.Kind;
import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.Scenario;
import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.World;
import io.github.oberhoff.distributedcaffeine.InternalExplorationTest.Errors.Site;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The store's state and its feed failing the background work. The renewals of rows expiring ten minutes after their
 * last access, read every minute by both instances, and the maintenance while the key is written, invalidated and
 * loaded again every minute, each meeting at one minute (every minute across the runs) a version reused for another
 * value, a failover losing the last 90 seconds' writes (the store's own sequence set back with them, or not), or two
 * writable primaries for two minutes: the instances' commands on the old one, their feeds on the new one, where none of
 * their writes arrive, the old one's writes lost when the split ends. Every minute outside the split each answer is the
 * store's value or none, and the store holds what the last step wrote; a reused version relaxes no presence, so a row
 * renewed by the reads outlives them. And a cache started without its store meeting a gap (messages lost, then a gap
 * reported) or the feed's loss (resumed with what was missed or without it) at each call of its connect, while the
 * other instance writes. At rest every answer is the store's value or none, then the checks after an error
 * (InternalBackgroundErrorTest).
 *
 * @author Andreas Oberhoff
 */
class InternalStoreStateTest {

    private static final String KEY_HASH = new InternalHasher<String>(null).wrap("k").hash();
    private static final String REUSED = "reused";
    private static final Duration LOST_WINDOW = Duration.ofSeconds(90);
    private static final int SPLIT_MINUTES = 2;
    private static final int RENEWAL_MINUTES = 24;
    // the renewals' faults from minute two (one before would lose the warm-up's row with the 90 seconds, leaving
    // nothing to renew), with room after each for a row's ten minutes and its renewal
    private static final int FIRST_RENEWAL_FAULT = 2;
    private static final int RENEWAL_ROOM = 11;
    private static final int MAINTENANCE_MINUTES = 12;
    private static final int MOST_RUNS = 50;
    // the calls of a cache started without its store: the connect's creating the store, and the calls through the
    // store standing in for it until reached, its feed's subscribe and the first work, the check of what is held
    // among it
    private static final String CONNECT = "InternalCore#attemptConnect|InternalPendingStore";

    // the fault of the store's state, the catalog's and how it is done
    enum StoreState {
        VERSION_REUSED(Fault.VERSION_REUSED), FAILOVER(Fault.FAILOVER_LOSING_WRITES),
        FAILOVER_SEQUENCE_BACK(Fault.FAILOVER_LOSING_WRITES), SPLIT(Fault.SPLIT);

        final Fault fault;

        StoreState(Fault fault) {
            this.fault = fault;
        }

        @Override
        public String toString() {
            return name() + " (" + fault + ")";
        }
    }

    static Stream<Arguments> storeStates() {
        return Stream.of("renewal", "maintenance").flatMap(work -> Stream.of(StoreState.values()).flatMap(state -> {
            IntStream minutes = work.equals("renewal")
                    ? IntStream.range(FIRST_RENEWAL_FAULT, RENEWAL_MINUTES - RENEWAL_ROOM)
                    : IntStream.range(0, MAINTENANCE_MINUTES - SPLIT_MINUTES);
            return minutes.mapToObj(minute -> Arguments.of(work, state, minute));
        }));
    }

    @ParameterizedTest(name = "{0}, {1} at minute {2}")
    @MethodSource("storeStates")
    @Covers(operations = {Operation.MAINTENANCE, Operation.RENEWAL}, seams = Seam.STORE_STATE,
            faults = {Fault.VERSION_REUSED, Fault.FAILOVER_LOSING_WRITES, Fault.SPLIT})
    void the_background_work_meeting_a_fault_of_the_store_state(String work, StoreState state, int minute) {
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try (World world = new World(new Scenario(work, StoreProfile.POSTGRESQL, Site.BEFORE_STORE_CALL, "-", false,
                Kind.PLAIN, ignored -> {
        }))) {
            world.warmUp();
            Faulted faulted = new Faulted(world, state, minute);
            if (work.equals("renewal")) {
                renewals(faulted);
            } else {
                maintenance(faulted);
            }
            assertThat(world.seen).as("the work's store calls").anyMatch(call -> call.contains(
                    work.equals("renewal") ? "touch from" : "pruneTombstones from"));
            InternalSlowCallTest.converged(world, Duration.ZERO, 1);
            world.check(1);
        } finally {
            System.setErr(original);
        }
    }

    // the world, the fault and its minute, and the split's end while split
    private static final class Faulted {

        final World world;
        final StoreState state;
        final int at;
        long splitSince = -1;

        Faulted(World world, StoreState state, int at) {
            this.world = world;
            this.state = state;
            this.at = at;
        }

        // the split ended at the minute, before its work: the feed's new primary the one, the old one's writes lost,
        // a gap reported
        void end(int minute) {
            if (splitSince >= 0 && minute == at + SPLIT_MINUTES) {
                world.database.setDropProbability(0);
                world.database.failover(Duration.ofNanos(world.environment.nanoTime() - splitSince));
                splitSince = -1;
            }
        }

        // the fault begun at the minute: whether a value was written at the reused version
        boolean begin(int minute) {
            if (minute != at) {
                return false;
            }
            switch (state) {
                case VERSION_REUSED -> {
                    assertThat(world.database.reuseVersion(KEY_HASH, REUSED.getBytes(StandardCharsets.UTF_8)))
                            .as("a value row to reuse the version of").isTrue();
                    return true;
                }
                case FAILOVER -> world.database.failover(LOST_WINDOW);
                case FAILOVER_SEQUENCE_BACK -> world.database.failover(LOST_WINDOW, true);
                case SPLIT -> {
                    // none of the instances' writes on the feed's primary: none of their messages
                    world.database.setDropProbability(1);
                    splitSince = world.environment.nanoTime();
                }
            }
            return false;
        }

        // the answers checked: outside the split, which relaxes every guarantee until it ends
        boolean checked() {
            return splitSince < 0;
        }
    }

    // read every minute by both, for longer than the rows' ten minutes: renewed by the reads
    private static void renewals(Faulted faulted) {
        World world = faulted.world;
        for (int minute = 0; minute < RENEWAL_MINUTES; minute++) {
            faulted.end(minute);
            faulted.begin(minute);
            world.advance(Duration.ofSeconds(1));
            world.one.read(world);
            world.two.read(world);
            if (faulted.checked()) {
                answers(world, minute);
            }
            world.advance(Duration.ofSeconds(59));
        }
        if (faulted.state == StoreState.VERSION_REUSED) {
            assertThat(world.one.stored()).as("the row renewed by the reads, presence not relaxed").isEqualTo(REUSED);
        }
    }

    // written, invalidated and loaded again every minute while the maintenance prunes the tombstones (kept five
    // minutes) and the rows past their end: the store holds what the last step wrote, the reused version's value where
    // reused right after the write, what the failover left right after a failover
    private static void maintenance(Faulted faulted) {
        World world = faulted.world;
        for (int minute = 0; minute < MAINTENANCE_MINUTES; minute++) {
            faulted.end(minute);
            String value = "v" + (minute + 2);
            world.one.put(value);
            boolean reused = faulted.begin(minute);
            boolean lost = minute == faulted.at && (faulted.state == StoreState.FAILOVER
                    || faulted.state == StoreState.FAILOVER_SEQUENCE_BACK);
            settled(faulted, lost ? world.one.stored() : reused ? REUSED : value, minute);
            world.one.invalidate();
            settled(faulted, null, minute);
            world.two.load();
            settled(faulted, InternalBackgroundErrorTest.SOURCE_VALUE, minute);
            world.advance(Duration.ofSeconds(57));
        }
    }

    private static void settled(Faulted faulted, @Nullable String expected, int minute) {
        World world = faulted.world;
        world.advance(Duration.ofSeconds(1));
        assertThat(world.one.stored()).as("minute %d: what the last step wrote", minute).isEqualTo(expected);
        if (faulted.checked()) {
            answers(world, minute);
        }
    }

    // each answer the store's value or none
    private static void answers(World world, int minute) {
        String stored = world.one.stored();
        for (Instance instance : List.of(world.one, world.two)) {
            String answer = instance.read(world);
            if (answer != null) {
                assertThat(answer).as("minute %d: an answer, the store holding %s", minute, stored).isEqualTo(stored);
            }
        }
    }

    static Stream<Arguments> feedFaults() {
        return Stream.of(Fault.GAP, Fault.LOSS).flatMap(fault -> Stream.of(Site.BEFORE_STORE_CALL,
                Site.AFTER_STORE_CALL).map(site -> Arguments.of(fault, site)));
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("feedFaults")
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.FEED, faults = {Fault.GAP, Fault.LOSS})
    void starting_without_the_store_meeting_a_fault_of_the_feed_at_each_call_of_the_connect(Fault fault, Site site) {
        Set<String> hits = new TreeSet<>();
        int runs = 0;
        int hit = 0;
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try {
            for (int nth = 1; nth <= MOST_RUNS; nth++) {
                runs++;
                FeedFault feedFault = new FeedFault(fault, nth % 2 == 0);
                try (World world = new World(new Scenario("start without the store", StoreProfile.POSTGRESQL, site,
                        CONNECT, false, Kind.WITHOUT_STORE, ignored -> {
                }))) {
                    world.warmUp();
                    world.errors.withFeedCalls();
                    feedFault.world = world;
                    world.errors.acting(feedFault::begin);
                    world.errors.arm(site, CONNECT, nth);
                    // reached two seconds later, holding the key and the other instance writing it, once a second
                    world.advance(Duration.ofSeconds(2));
                    world.reachable.set(true);
                    for (int second = 0; second < 8; second++) {
                        world.advance(Duration.ofSeconds(1));
                        feedFault.tick();
                        world.two.load();
                        world.one.put("w" + second);
                        feedFault.written();
                    }
                    world.advance(Duration.ofMinutes(1));
                    world.errors.disarm();
                    feedFault.end();
                    hits.addAll(world.errors.hit());
                    if (!world.errors.thrown()) {
                        break;
                    }
                    hit++;
                    InternalSlowCallTest.converged(world, Duration.ZERO, nth);
                    world.check(nth);
                }
            }
        } finally {
            System.setErr(original);
        }
        System.out.printf("%s at %s: %d runs, %d faulted, hitting %s%n", fault, site, runs, hit, hits);
        assertThat(hit).as("calls of the connect").isPositive();
        assertThat(runs).as("a call reached without end").isLessThan(MOST_RUNS);
    }

    // a gap (the next write's message lost, a gap reported right after it, before its delivery, the heartbeat's
    // echoes going on) or the feed's loss (resumed three seconds later with what was missed, or without), begun at
    // the targeted call
    private static final class FeedFault {

        final Fault fault;
        final boolean deliverMissed;
        @Nullable World world;
        int remaining = -1;

        FeedFault(Fault fault, boolean deliverMissed) {
            this.fault = fault;
            this.deliverMissed = deliverMissed;
        }

        void begin() {
            if (fault == Fault.LOSS) {
                requireNonNull(world).database.interruptSubscriptions();
            }
            remaining = 3;
        }

        // after a write by the other instance
        void written() {
            if (fault == Fault.GAP && remaining > 0) {
                remaining = -1;
                requireNonNull(world).database.gap();
            }
        }

        void tick() {
            if (fault == Fault.LOSS && remaining > 0 && --remaining == 0) {
                end();
            }
        }

        // the loss ended where it lasted past the work
        void end() {
            if (fault == Fault.LOSS && remaining >= 0) {
                remaining = -1;
                requireNonNull(world).database.resumeSubscriptions(deliverMissed);
            }
        }
    }
}
