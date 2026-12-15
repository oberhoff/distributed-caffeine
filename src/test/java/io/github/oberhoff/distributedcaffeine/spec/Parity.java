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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Parity with Caffeine, per instance (VISION.md, "Specification", part 3): for the same calls, an instance answers what
 * plain Caffeine answers, and shows the same map, the same {@code stats()}, the same removal events (a removal caused
 * by a message gives the event a local removal gives) and, where time is compared, the same policy. Across instances
 * only what the model forces differs, which the caller does not compare.
 *
 * @author Andreas Oberhoff
 */
public final class Parity {

    private Parity() {
    }

    /**
     * What a cache shows after a call, as far as it is compared.
     *
     * @param map      its map
     * @param stats    its {@code stats()}, as numbers in a fixed order
     * @param removals its removal events since the call began, in a fixed order
     * @param policy   what its policy shows of the keys' times, {@code null} where time is not compared
     */
    public record State(Map<String, String> map, List<Long> stats, List<String> removals, @Nullable Object policy) {
    }

    /**
     * Returns the difference of a call's results, {@code null} where they agree.
     *
     * @param caffeine plain Caffeine's result (a value or the type of its exception)
     * @param instance the instance's
     * @return the violation, or {@code null}
     */
    public static @Nullable String result(@Nullable Object caffeine, @Nullable Object instance) {
        return Objects.equals(caffeine, instance) ? null
                : "result: Caffeine gives " + caffeine + ", the instance " + instance;
    }

    /**
     * Returns where an instance's state after a call differs from plain Caffeine's.
     *
     * @param caffeine plain Caffeine's
     * @param instance the instance's
     * @return the violations, empty where they agree
     */
    public static List<String> state(State caffeine, State instance) {
        List<String> violations = new ArrayList<>();
        if (!caffeine.map().equals(instance.map())) {
            violations.add("map: Caffeine holds " + caffeine.map() + ", the instance " + instance.map());
        }
        if (!caffeine.stats().equals(instance.stats())) {
            violations.add("stats: Caffeine counts " + caffeine.stats() + ", the instance " + instance.stats());
        }
        if (!caffeine.removals().equals(instance.removals())) {
            violations.add("removal events: Caffeine reports " + caffeine.removals() + ", the instance "
                    + instance.removals());
        }
        if (!Objects.equals(caffeine.policy(), instance.policy())) {
            violations.add("policy: Caffeine shows " + caffeine.policy() + ", the instance " + instance.policy());
        }
        return violations;
    }
}
