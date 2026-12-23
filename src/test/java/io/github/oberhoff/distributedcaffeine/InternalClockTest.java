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
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The clocks in the background work: the store's clock set back while the instances run (a failover onto a clock
 * behind, by 30 seconds or 10 minutes), or forward (a failover onto a clock ahead, told as a gap, by 30 seconds or 5
 * minutes; a step on one server is the stated limit, InternalPropertyTest), and the writer's wall clock ahead (by 90 seconds or a day, beyond the store's
 * lead), stepped there three minutes in. Through the renewals of rows expiring ten minutes after their last access,
 * read every minute by both instances, and through the maintenance's pruning of tombstones while the key is written,
 * invalidated and loaded again every minute. Every minute each answer is the store's value or none, and the store holds
 * what the last step wrote; at the end the checks after an error. A clock behind relaxes presence only: a row may end
 * early, as with the store's clock ahead, so a renewed row must outlive the reads only with the writer's clock ahead
 * (Fault#relaxed).
 *
 * @author Andreas Oberhoff
 */
class InternalClockTest {

    private static final Duration STEP_AT = Duration.ofMinutes(3);

    // the fault: the store's clock set back or forward, or the writer's ahead, by the amount
    record Clock(Fault fault, Duration by) {

        void step(World world) {
            if (fault == Fault.STORE_CLOCK_BEHIND) {
                world.storeBehindMillis.set(by.toMillis());
            } else if (fault == Fault.STORE_CLOCK_AHEAD) {
                world.database.failover(Duration.ofMillis(1));
                world.storeBehindMillis.set(-by.toMillis());
            } else {
                world.aheadMillis.set(by.toMillis());
            }
        }

        @Override
        public String toString() {
            return fault + " by " + by;
        }
    }

    static Stream<Arguments> clocks() {
        List<Clock> clocks = List.of(new Clock(Fault.STORE_CLOCK_BEHIND, Duration.ofSeconds(30)),
                new Clock(Fault.STORE_CLOCK_BEHIND, Duration.ofMinutes(10)),
                new Clock(Fault.STORE_CLOCK_AHEAD, Duration.ofSeconds(30)),
                new Clock(Fault.STORE_CLOCK_AHEAD, Duration.ofMinutes(5)),
                new Clock(Fault.INSTANCE_CLOCK_AHEAD, Duration.ofSeconds(90)),
                new Clock(Fault.INSTANCE_CLOCK_AHEAD, Duration.ofDays(1)));
        return Stream.of("renewal", "maintenance").flatMap(work -> clocks.stream().map(clock -> Arguments.of(work,
                clock)));
    }

    @ParameterizedTest(name = "{0}, {1}")
    @MethodSource("clocks")
    @Covers(operations = {Operation.MAINTENANCE, Operation.RENEWAL}, seams = Seam.CLOCK,
            faults = {Fault.STORE_CLOCK_BEHIND, Fault.STORE_CLOCK_AHEAD, Fault.INSTANCE_CLOCK_AHEAD})
    void the_background_work_with_a_clock_off(String work, Clock clock) {
        Consumer<World> activity = work.equals("renewal") ? world -> renewals(world, clock)
                : world -> maintenance(world, clock);
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try (World world = new World(new Scenario(work, StoreProfile.POSTGRESQL, Site.BEFORE_STORE_CALL, "-", false,
                Kind.AHEAD, activity))) {
            world.warmUp();
            world.scenario.activity().accept(world);
            assertThat(world.seen).as("the work's store calls").anyMatch(call -> call.contains(
                    work.equals("renewal") ? "touch from" : "pruneTombstones from"));
            world.check(1);
        } finally {
            System.setErr(original);
        }
    }

    // read every minute by both, for longer than the rows' ten minutes: renewed by the reads
    private static void renewals(World world, Clock clock) {
        for (int minute = 0; minute < 15; minute++) {
            if (minute == STEP_AT.toMinutes()) {
                clock.step(world);
            }
            world.one.read(world);
            world.two.read(world);
            answers(world, minute);
            world.advance(Duration.ofMinutes(1));
        }
        if (clock.fault() == Fault.INSTANCE_CLOCK_AHEAD) {
            assertThat(world.one.stored()).as("the row renewed by the reads, nothing relaxed").isEqualTo("v1");
        }
    }

    // written, invalidated and loaded again every minute while the maintenance prunes the tombstones (kept five
    // minutes): the store holds what the last step wrote
    private static void maintenance(World world, Clock clock) {
        for (int minute = 0; minute < 12; minute++) {
            if (minute == STEP_AT.toMinutes()) {
                clock.step(world);
            }
            String value = "v" + (minute + 2);
            world.one.put(value);
            settled(world, value, minute);
            world.one.invalidate();
            settled(world, null, minute);
            world.two.load();
            settled(world, InternalBackgroundErrorTest.SOURCE_VALUE, minute);
            world.advance(Duration.ofSeconds(57));
        }
    }

    private static void settled(World world, @Nullable String expected, int minute) {
        world.advance(Duration.ofSeconds(1));
        assertThat(world.one.stored()).as("minute %d: what the last step wrote", minute).isEqualTo(expected);
        answers(world, minute);
    }

    // each answer the store's value or none
    private static void answers(World world, int minute) {
        String stored = world.one.stored();
        for (InternalBackgroundErrorTest.Instance instance : List.of(world.one, world.two)) {
            String answer = instance.read(world);
            if (answer != null) {
                assertThat(answer).as("minute %d: an answer, the store holding %s", minute, stored).isEqualTo(stored);
            }
        }
    }
}
