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
package io.github.oberhoff.distributedcaffeine.testing;

import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedStats;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import org.jspecify.annotations.NullMarked;

import java.time.Duration;
import java.util.List;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether a fault is over for good: several instances on one store, back in step, stay so. A cache that is right again
 * after a fault can still go on recovering from its own recovery, the data correct and every other check passing: on
 * PostgreSQL an instance replaced its healthy listening session at every heartbeat, for hours, but only where another
 * instance's beats ended its silence in between (VISION.md, the plan's step 9). So at least three instances, observed
 * over several heartbeats in which nothing may happen any more: no interruption, no gap, no state but
 * {@code SYNCHRONIZED}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
public final class Calm {

    /** The heartbeat of the instances observed: above the delivery delay of every topology tested. */
    public static final Duration HEARTBEAT = Duration.ofSeconds(3);
    // enough that a fault repeating with every beat, or every other one, cannot miss them by chance
    private static final int BEATS = 6;
    private static final Duration SAMPLE = Duration.ofMillis(50);

    private Calm() {
    }

    /**
     * Asserts that the instances come to rest: within the given time, a period of several heartbeats begins in which
     * nothing happens to any of them. One late interruption of the recovery (a second election, a connection of the
     * pool found broken) only starts the period again.
     *
     * @param caches the instances, recording statistics, at {@link #HEARTBEAT}
     * @param within how long after the fault the period may begin
     * @param state  the store's state, read only on a failure; empty where there is nothing to add
     */
    public static void returnsTo(List<? extends DistributedCache<?, ?>> caches, Duration within,
                                 Supplier<String> state) {
        assertThat(caches).as("enough instances for one's beats to end the silence of another")
                .hasSizeGreaterThanOrEqualTo(3);
        long deadline = System.nanoTime() + within.toNanos();
        List<Long> events = events(caches);
        long since = System.nanoTime();
        while (System.nanoTime() - since < HEARTBEAT.multipliedBy(BEATS).toNanos()) {
            Awaiting.pause(SAMPLE.toMillis());
            List<Long> now = events(caches);
            if (!now.equals(events) || !caches.stream().allMatch(Calm::inStep)) {
                events = now;
                since = System.nanoTime();
                assertThat(since).as(() -> "calm for " + BEATS + " heartbeats, begun within " + within + ": "
                        + caches.stream().map(cache -> cache.distributedPolicy().synchronizationState() + " "
                        + cache.distributedStats()).toList() + "; the store: " + state.get())
                        .isLessThan(deadline);
            }
        }
    }

    private static boolean inStep(DistributedCache<?, ?> cache) {
        return cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED;
    }

    // what must not go on happening, per instance: the delivery interrupted, a gap
    private static List<Long> events(List<? extends DistributedCache<?, ?>> caches) {
        return caches.stream().map(cache -> {
            DistributedStats stats = cache.distributedStats();
            return stats.interruptionCount() + stats.gapCount();
        }).toList();
    }
}
