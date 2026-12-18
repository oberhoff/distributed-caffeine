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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A write of the background work of unknown outcome: applied, its answer lost, reported as a StoreException of unknown
 * outcome. In each run at one write of the work, the first in the first run, the next in the next: the maintenance's
 * pruning and expiry while the key is written and invalidated every minute, the renewals' touches, the connect of a
 * cache started without its store, and the heartbeat's beats. After each, every answer at rest is the store's value or
 * none (the fault relaxes nothing), then the checks after an error (InternalBackgroundErrorTest).
 *
 * @author Andreas Oberhoff
 */
class InternalUnknownOutcomeTest {

    private static final int MOST_RUNS = 200;

    static Stream<Scenario> scenarios() {
        Stream<Scenario> background = InternalBackgroundErrorTest.scenarios()
                .map(arguments -> (Scenario) arguments.get()[0])
                .filter(scenario -> scenario.site() == Site.AFTER_STORE_CALL && scenario.kind() != Kind.ASYNC
                        && scenario.kind() != Kind.FEED_CALLS);
        Scenario maintenance = new Scenario("maintenance", StoreProfile.POSTGRESQL, Site.AFTER_STORE_CALL,
                "InternalCore#maintain", false, Kind.PLAIN, world -> {
            for (int minute = 0; minute < 8; minute++) {
                world.one.put("v" + (minute + 2));
                world.advance(Duration.ofSeconds(1));
                world.one.invalidate();
                world.advance(Duration.ofSeconds(59));
            }
        });
        return Stream.concat(background, Stream.of(maintenance));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    @Covers(operations = {Operation.MAINTENANCE, Operation.RENEWAL, Operation.START_WITHOUT_STORE},
            seams = Seam.STORE_CALL, faults = Fault.OUTCOME_UNKNOWN)
    void a_write_of_unknown_outcome_at_each_write_of_the_work(Scenario scenario) {
        Set<String> hits = new TreeSet<>();
        Set<String> calls = new TreeSet<>();
        int runs = 0;
        int hit = 0;
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try {
            for (int nth = 1; nth <= MOST_RUNS; nth++) {
                runs++;
                try (World world = new World(scenario)) {
                    world.warmUp();
                    world.errors.unknownOutcome();
                    world.errors.arm(scenario.site(), scenario.within(), nth);
                    scenario.activity().accept(world);
                    world.errors.disarm();
                    if (nth == 1) {
                        calls.addAll(world.seen);
                    }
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
        System.out.printf("%s: %d runs, %d of unknown outcome, hitting %s%n", scenario, runs, hit, hits);
        assertThat(hit).as("writes of the work, of: " + String.join("\n", calls)).isPositive();
        assertThat(runs).as("a write reached without end").isLessThan(MOST_RUNS);
    }
}
