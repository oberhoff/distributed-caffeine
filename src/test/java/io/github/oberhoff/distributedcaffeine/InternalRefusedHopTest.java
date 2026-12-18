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

import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.Scenario;
import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.World;
import io.github.oberhoff.distributedcaffeine.InternalExplorationTest.Errors.Site;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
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
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A hop to the store executor refused (a bounded executor full, a RejectedExecutionException): in each run at one hop
 * of the work, the first in the first run, the next in the next. Where the fallback's thread of its own starts, the
 * task runs on it; where that fails too, the hop is refused for good, and the work must go on by itself all the same.
 * The background work and the asynchronous cache as for the errors (InternalBackgroundErrorTest), a refresh and a
 * revalidation as for the slow calls (InternalSlowCallTest); after each, the same checks: every answer at rest the
 * store's value or none (a refusal relaxes nothing), synchronized, a write reaching the holder, no reservation left,
 * every future complete.
 *
 * @author Andreas Oberhoff
 */
class InternalRefusedHopTest {

    private static final int MOST_RUNS = 200;

    static Stream<Arguments> scenarios() {
        Stream<Arguments> background = InternalBackgroundErrorTest.scenarios()
                .filter(arguments -> hops(((Scenario) arguments.get()[0]).site()));
        // the operations whose own hops the background work does not make, both ways a hop is refused
        Stream<Arguments> foreground = InternalSlowCallTest.scenarios()
                .map(arguments -> (Scenario) arguments.get()[0])
                .filter(scenario -> scenario.site() == Site.HOP
                        && (scenario.name().equals("refresh") || scenario.name().equals("revalidation")))
                .distinct()
                .flatMap(scenario -> Stream.of(Site.HOP, Site.HOP_NO_THREAD).map(site -> Arguments.of(
                        new Scenario(scenario.name(), scenario.profile(), site, scenario.within(), scenario.goesOn(),
                                scenario.kind(), scenario.activity()),
                        List.of(scenario.name().equals("refresh") ? "from InternalDistributedLoadingCache#refresh"
                                : "via InternalCore#revalidateInBackground"))));
        return Stream.concat(background, foreground);
    }

    private static boolean hops(Site site) {
        return site == Site.HOP || site == Site.HOP_NO_THREAD;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    @Covers(operations = {Operation.REFRESH, Operation.REVALIDATION, Operation.RESUME, Operation.RENEWAL,
            Operation.START_WITHOUT_STORE}, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void a_refusal_at_each_hop_of_the_work(Scenario scenario, List<String> hitting) {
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
                    world.errors.refusing();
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
        System.out.printf("%s: %d runs, %d refused, hitting %s%n", scenario, runs, hit, hits);
        assertThat(hit).as("hops of the work, of: " + String.join("\n", calls)).isPositive();
        assertThat(runs).as("a hop reached without end").isLessThan(MOST_RUNS);
        for (String call : hitting) {
            assertThat(hits).as("the hops refused").anyMatch(found -> found.contains(call));
        }
    }
}
