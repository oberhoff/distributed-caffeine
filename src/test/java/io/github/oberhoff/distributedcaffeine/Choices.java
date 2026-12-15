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

import java.util.Random;

/**
 * Where the simulation's choices come from (VISION.md, step 9c, phase 3): which of several options it takes at a point
 * where more than one may happen (a task deferred or not, how long, which fault). Seeded, as every deterministic run
 * so far, a run is one sequence of many; exhaustive ({@link ExhaustiveChoices}), every sequence within the options, one
 * run each.
 *
 * @author Andreas Oberhoff
 */
@FunctionalInterface
interface Choices {

    /**
     * Returns one of the options.
     *
     * @param options how many there are, at least one
     * @return the one taken, from 0 to {@code options - 1}
     */
    long next(long options);

    /**
     * Returns the choices a seed gives: the values of {@code new Random(seed).nextLong(options)} in turn, so that every
     * seed runs as it did before the choices came from here.
     *
     * @param seed the seed
     * @return the choices
     */
    static Choices seeded(long seed) {
        Random random = new Random(seed);
        return options -> {
            synchronized (random) {
                return random.nextLong(options);
            }
        };
    }
}
