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
package io.github.oberhoff.distributedcaffeine.spec;

import org.jspecify.annotations.Nullable;

import java.time.Duration;

/**
 * Liveness (VISION.md, "Specification", part 5): every operation ends within its bound, and at rest nothing runs but
 * the periodic work, no loop without a pause. A loop without any pause, which in a simulation never lets the time move,
 * is caught where the simulation runs its tasks; this checks what can be measured after the fact.
 *
 * @author Andreas Oberhoff
 */
public final class Liveness {

    private Liveness() {
    }

    /**
     * Returns the violation of an operation that took longer than its bound, {@code null} where it did not.
     *
     * @param what  the operation
     * @param took  how long it took
     * @param bound the longest it may take
     * @return the violation, or {@code null}
     */
    public static @Nullable String ended(String what, Duration took, Duration bound) {
        return took.compareTo(bound) <= 0 ? null
                : "liveness: " + what + " took " + took + ", longer than its bound " + bound;
    }

    /**
     * Returns the violation of more store calls in a window at rest than the periodic work makes, {@code null} where
     * they stayed within it.
     *
     * @param calls  the store's calls in the window
     * @param window the window
     * @param budget the most calls the periodic work makes in it, with its margin
     * @return the violation, or {@code null}
     */
    public static @Nullable String quiet(long calls, Duration window, long budget) {
        return calls <= budget ? null
                : "liveness: " + calls + " store calls in " + window + " at rest, more than the periodic work's "
                + budget + ": a loop without a pause";
    }
}
