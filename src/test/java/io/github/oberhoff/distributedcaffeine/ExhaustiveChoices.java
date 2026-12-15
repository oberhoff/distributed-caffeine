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

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Every sequence of choices within the options, one run each (VISION.md, step 9c, phase 3): stateless model checking,
 * depth first. A run takes the first option at every point it reaches for the first time; {@link #nextRun()} then
 * moves the deepest point with an option left to its next one and forgets everything below it, so that the next run
 * replays the same choices up to there and goes on from there. The run must be deterministic given its choices: a point
 * offering another number of options than the run before at the same depth fails at once, since what was explored
 * would no longer be what runs. A sequence is printed ({@link #toString()}) and given back ({@link #replaying}) to
 * replay one run, as a seed replays a seeded one.
 * <p>
 * Bounded ({@link #deviatingAtMost}), a run deviates from the first option at most so many times: delay bounding, as
 * CHESS does it. The first option is the default order, every other one a deviation; the runs grow with the depth to
 * the power of the bound, not exponentially, and every run reaching a violation with at most so many deviations is among
 * them.
 *
 * @author Andreas Oberhoff
 */
final class ExhaustiveChoices implements Choices {

    // more options at one point than any run can go through: a continuous choice (a delay in nanoseconds), not to be
    // explored but made discrete first
    static final long MOST_OPTIONS = 1_000;

    // the points of the current path, each its option taken and how many it had
    private final List<long[]> path = new ArrayList<>();
    private int depth;
    private long runs = 1;

    // replaying: every choice given, none explored beyond
    private final boolean replaying;
    private final int mostDeviations;

    ExhaustiveChoices() {
        this(Integer.MAX_VALUE);
    }

    private ExhaustiveChoices(int mostDeviations) {
        this.replaying = false;
        this.mostDeviations = mostDeviations;
    }

    private ExhaustiveChoices(List<long[]> path) {
        this.path.addAll(path);
        this.replaying = true;
        this.mostDeviations = Integer.MAX_VALUE;
    }

    /**
     * Returns the choices of every run deviating from the first option at most the given number of times.
     *
     * @param mostDeviations the most choices of another option than the first in one run
     * @return the choices, bounded
     */
    static ExhaustiveChoices deviatingAtMost(int mostDeviations) {
        return new ExhaustiveChoices(mostDeviations);
    }

    /**
     * Returns the choices of one run, as {@link #toString()} printed them.
     *
     * @param sequence the options taken and how many each point had, as {@code "0/2 1/3"}
     * @return the choices, replaying that run
     */
    static ExhaustiveChoices replaying(String sequence) {
        List<long[]> path = sequence.isBlank() ? List.of() : Stream.of(sequence.trim().split(" ", -1))
                .map(point -> point.split("/", -1))
                .map(parts -> new long[]{Long.parseLong(parts[0]), Long.parseLong(parts[1])})
                .toList();
        return new ExhaustiveChoices(path);
    }

    @Override
    public synchronized long next(long options) {
        if (options < 1 || options > MOST_OPTIONS) {
            throw new IllegalArgumentException("a point of " + options + " options cannot be explored (at most "
                    + MOST_OPTIONS + ")");
        }
        if (depth < path.size()) {
            long[] point = path.get(depth++);
            if (point[1] != options) {
                throw new IllegalStateException("the run is not deterministic given its choices: point " + depth
                        + " offered " + point[1] + " options before and " + options + " now (" + this + ")");
            }
            return point[0];
        }
        if (replaying) {
            throw new IllegalStateException("the run goes beyond the sequence replayed (" + this + ")");
        }
        path.add(new long[]{0, options});
        depth++;
        return 0;
    }

    /**
     * Prepares the next run: the deepest point with an option left moves on to it, every point below it is forgotten.
     *
     * @return whether there is a next run; false once every sequence ran
     */
    synchronized boolean nextRun() {
        if (replaying) {
            return false;
        }
        depth = 0;
        long deviations = path.stream().filter(point -> point[0] != 0).count();
        while (!path.isEmpty()) {
            long[] last = path.get(path.size() - 1);
            // a point at its first option deviates once it moves on: only within the bound
            if (last[0] + 1 < last[1] && (last[0] != 0 || deviations < mostDeviations)) {
                last[0]++;
                runs++;
                return true;
            }
            if (last[0] != 0) {
                deviations--;
            }
            path.remove(path.size() - 1);
        }
        return false;
    }

    /**
     * Returns how many runs were begun, this one included.
     *
     * @return the runs
     */
    synchronized long runs() {
        return runs;
    }

    @Override
    public synchronized String toString() {
        return path.subList(0, depth).stream()
                .map(point -> point[0] + "/" + point[1]).collect(Collectors.joining(" "));
    }
}
