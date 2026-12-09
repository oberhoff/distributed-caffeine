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

import org.junit.jupiter.api.Assumptions;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/**
 * Waiting for a condition in tests.
 *
 * @author Andreas Oberhoff
 */
public final class Awaiting {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final Duration POLL = Duration.ofMillis(5);

    private Awaiting() {
    }

    /**
     * Polls the condition until it holds, failing after 20 seconds.
     *
     * @param condition the condition
     */
    public static void await(BooleanSupplier condition) {
        if (!awaitUpTo(condition, TIMEOUT, POLL)) {
            throw new AssertionError("condition not met within " + TIMEOUT.toSeconds() + " s");
        }
    }

    /**
     * Lets time pass: an age or an expiry to reach, or a quiet period in which nothing may happen, which no condition
     * can be waited for. An interrupt ends the pause early, with the interrupt flag set again.
     *
     * @param millis how long
     */
    @SuppressWarnings("java:S2925") // time passing is the point, there is nothing to poll
    public static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Ends the test as inconclusive (aborted, reported as skipped) if the given time has passed since the start: a test
     * whose premise is that something stays young through a few calls (a row younger than a threshold until the call
     * that judges it) cannot tell anything when the runner stalled that long, and widening the margins once more only
     * makes the false failure rarer (found: nightly runs on loaded runners, 2026-11 and 12). Measured from before the
     * young thing was written, so at least as long as its age in the store.
     *
     * @param startedNanos {@link System#nanoTime()} before the young thing was written
     * @param bound        how young it must have stayed
     * @param premise      what stayed young, for the report
     */
    public static void assumeWithin(long startedNanos, Duration bound, String premise) {
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedNanos);
        if (elapsed.compareTo(bound) >= 0) {
            Assumptions.abort("inconclusive, the runner too slow: " + premise + " had to stay younger than "
                    + bound.toMillis() + " ms, " + elapsed.toMillis() + " ms passed");
        }
    }

    /**
     * Polls the condition until it holds or the timeout passes.
     *
     * @param condition the condition
     * @param timeout   how long to wait at most
     * @param poll      the pause between two checks
     * @return whether the condition holds
     */
    public static boolean awaitUpTo(BooleanSupplier condition, Duration timeout, Duration poll) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            pause(poll.toMillis());
            if (Thread.currentThread().isInterrupted()) {
                throw new AssertionError("interrupted while waiting");
            }
        }
        return true;
    }
}
