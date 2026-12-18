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
import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.SyncInstance;
import io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.World;
import io.github.oberhoff.distributedcaffeine.InternalExplorationTest.Errors.Site;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.InternalBackgroundErrorTest.quietly;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A call of the store or a hop to the store executor slower than a window it has to fit: in each run one call of the
 * work, the first in the first run, the next in the next, takes longer by one of the durations, past the polls'
 * overlap (3 s), past the heartbeat's silence and the operation timeout (25 s), past the tombstones' retention (6
 * min). A slow call is a request arriving late or an answer arriving late, a slow hop a task starting late; the
 * simulated world goes on meanwhile, a write of the other instance among it. The fault relaxes nothing: afterwards
 * every answer is the store's value or none, the instances synchronized, a write reaches the other one, no reservation
 * left (the checks of InternalBackgroundErrorTest).
 *
 * @author Andreas Oberhoff
 */
class InternalSlowCallTest {

    private static final String KEY = "k";
    private static final int MOST_RUNS = 200;
    private static final List<Duration> DURATIONS = List.of(Duration.ofSeconds(3), Duration.ofSeconds(25),
            Duration.ofMinutes(6));

    static Stream<Arguments> scenarios() {
        List<Arguments> scenarios = new ArrayList<>();
        // the background work and the asynchronous cache, as for the errors, with the calls they must hit
        InternalBackgroundErrorTest.scenarios().filter(arguments -> {
            Site site = ((Scenario) arguments.get()[0]).site();
            return site == Site.BEFORE_STORE_CALL || site == Site.AFTER_STORE_CALL || site == Site.HOP;
        }).forEach(scenarios::add);
        // the operations, by the second instance, which holds the key, while the first writes it meanwhile
        List<Foreground> operations = List.of(
                new Foreground("load", "InternalDistributedLoadingCache#get", cache -> {
                    cache.invalidate(KEY);
                    cache.get(KEY);
                }),
                new Foreground("bulk load", "InternalDistributedLoadingCache#getAll",
                        cache -> cache.getAll(List.of(KEY, "m", "n"))),
                new Foreground("refresh", "", cache -> cache.refresh(KEY)),
                new Foreground("atomic", "", cache -> cache.asMap().compute(KEY,
                        (key, value) -> value == null ? "computed" : value + "!")),
                new Foreground("invalidate", "", cache -> cache.invalidate(KEY)),
                new Foreground("refill", "", cache -> {
                    DistributedPolicy.Mark mark = cache.distributedPolicy().store().mark();
                    cache.put("m", "refilled");
                    cache.distributedPolicy().store().invalidateAllBeforeMark(mark);
                }));
        for (Foreground operation : operations) {
            // a synchronous load hops nowhere: its hops are the asynchronous cache's
            List<Site> sites = operation.within().isEmpty()
                    ? List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL, Site.HOP)
                    : List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL);
            for (Site site : sites) {
                scenarios.add(Arguments.of(new Scenario(operation.name(), StoreProfile.POSTGRESQL, site,
                        operation.within(), false, Kind.PLAIN, world -> {
                    writeConcurrently(world);
                    quietly(() -> operation.call().accept(((SyncInstance) world.two).cache()));
                    world.advance(Duration.ofSeconds(2));
                }), List.of()));
            }
        }
        // the messages applied by the holder, reading the new rows (UPDATE), and its revalidation after a gap
        for (Site site : List.of(Site.BEFORE_STORE_CALL, Site.AFTER_STORE_CALL, Site.HOP)) {
            // the delivery's hop the one to apply the messages on
            scenarios.add(Arguments.of(new Scenario("apply", StoreProfile.POSTGRESQL, site,
                    site == Site.HOP ? "InternalDelivery" : "InternalCore#apply", false,
                    Kind.UPDATE, world -> {
                world.one.put("v2");
                world.advance(Duration.ofSeconds(1));
                world.one.invalidate();
                world.advance(Duration.ofSeconds(2));
            }), List.of()));
            scenarios.add(Arguments.of(new Scenario("revalidation", StoreProfile.POSTGRESQL, site,
                    "InternalCore#revalidate", false, Kind.PLAIN, world -> {
                world.database.pauseDelivery();
                world.one.put("v2");
                world.advance(Duration.ofMillis(500));
                world.database.gap();
                world.database.resumeDelivery();
                writeConcurrently(world);
                world.advance(Duration.ofSeconds(3));
            }), List.of()));
        }
        return scenarios.stream().flatMap(arguments -> DURATIONS.stream()
                .map(slow -> Arguments.of(arguments.get()[0], slow, arguments.get()[1])));
    }

    // an operation of the holder and the work its calls are targeted by ("": any caller)
    record Foreground(String name, String within, Consumer<DistributedLoadingCache<String, String>> call) {
    }

    @ParameterizedTest(name = "{0}, {1}")
    @MethodSource("scenarios")
    @Covers(operations = {Operation.BULK_LOAD, Operation.REFRESH, Operation.ATOMIC, Operation.INVALIDATE,
            Operation.REFILL, Operation.ASYNC, Operation.APPLY_MESSAGE, Operation.REVALIDATION}, seams = Seam.STORE_CALL,
            faults = Fault.SLOWER_THAN_WINDOW)
    @Covers(operations = {Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.ASYNC,
            Operation.APPLY_MESSAGE, Operation.REVALIDATION, Operation.MAINTENANCE, Operation.HEARTBEAT,
            Operation.RESUME, Operation.POLL, Operation.RENEWAL, Operation.START_WITHOUT_STORE},
            seams = Seam.EXECUTOR_HOP, faults = Fault.SLOWER_THAN_WINDOW)
    void a_call_or_hop_slower_than_its_window(Scenario scenario, Duration slow, List<String> hitting) {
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
                    world.errors.slowing(world.environment, slow);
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
                    converged(world, slow, nth);
                    world.check(nth);
                }
            }
        } finally {
            System.setErr(original);
        }
        System.out.printf("%s, %s: %d runs, %d slowed, hitting %s%n", scenario, slow, runs, hit, hits);
        assertThat(hit).as("calls of the site by the work, of: " + String.join("\n", calls)).isPositive();
        assertThat(runs).as("a site reached without end").isLessThan(MOST_RUNS);
        for (String call : hitting) {
            assertThat(hits).as("the calls slowed").anyMatch(found -> found.contains(call));
        }
    }

    // the first instance's write a second from now, while a slow call may be waiting
    @SuppressWarnings("FutureReturnValueIgnored") // a task of the simulation, never canceled
    private static void writeConcurrently(World world) {
        world.environment.schedule(() -> world.one.put("concurrent"), Duration.ofSeconds(1));
    }

    // at rest after the slow call: each instance answers the store's value or nothing, nothing relaxed
    private static void converged(World world, Duration slow, int nth) {
        world.advance(slow.plusMinutes(1)); // a hop late by the duration runs meanwhile
        String stored = world.one.stored();
        for (InternalBackgroundErrorTest.Instance instance : List.of(world.one, world.two)) {
            String answer = instance.read(world);
            if (answer != null) {
                assertThat(answer).as("run %d: an answer at rest, the store holding %s", nth, stored)
                        .isEqualTo(stored);
            }
        }
    }
}
