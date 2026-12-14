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
 * The cache at rest (VISION.md, "Specification", part 4): with nothing in flight, everything delivered and no fault
 * pending, no instance holds a reservation, and every instance answers for each key what the store holds. What a
 * fault allows instead (part 6) is passed as an {@link Allowance}, named by the caller, never assumed here.
 *
 * @author Andreas Oberhoff
 */
public final class AtRest {

    private AtRest() {
    }

    /**
     * One instance, as the checks see it.
     */
    public interface Instance {

        /**
         * Returns the number of keys the instance still reserves, once its releases had their moment to run.
         *
         * @return the count
         */
        int reservedKeys();

        /**
         * Returns what the instance answers for the key ({@code getIfPresent}).
         *
         * @param key the key
         * @return the answer, {@code null} for none
         */
        @Nullable String answer(String key);

        /**
         * Returns what the instance holds for the key and remembers of it, for a violation's message.
         *
         * @param key the key
         * @return the description
         */
        String held(String key);
    }

    /**
     * An answer other than the store's that a fault allows (part 6).
     */
    @FunctionalInterface
    public interface Allowance {

        /**
         * Returns whether the answer is allowed for the key, the store holding the value given.
         *
         * @param key    the key
         * @param answer the instance's answer
         * @param stored what the store holds, {@code null} for nothing
         * @return whether it is allowed
         */
        boolean allows(String key, @Nullable String answer, @Nullable String stored);
    }

    /**
     * Returns the instances' leaks: reservations left with nothing running, which would grow without bound.
     *
     * @param instances the instances, in order (named by their index)
     * @return the violations
     */
    public static List<String> leaks(List<? extends Instance> instances) {
        List<String> violations = new ArrayList<>();
        for (Instance instance : instances) {
            int reserved = instance.reservedKeys();
            if (reserved != 0) {
                violations.add("leak: " + reserved + " keys still reserved with nothing running");
            }
        }
        return violations;
    }

    /**
     * Returns where an instance answers other than the store holds, beyond what the allowance allows.
     *
     * @param instances the instances, in order (named by their index)
     * @param stored    what the store holds per key, a key holding nothing left out or mapped to {@code null}
     * @param keys      the keys
     * @param allowance what a fault allows
     * @return the violations
     */
    public static List<String> divergences(List<? extends Instance> instances, Map<String, @Nullable String> stored,
                                           List<String> keys, Allowance allowance) {
        List<String> violations = new ArrayList<>();
        for (String key : keys) {
            String inStore = stored.get(key);
            for (int index = 0; index < instances.size(); index++) {
                Instance instance = instances.get(index);
                String answer = instance.answer(key);
                if (!Objects.equals(answer, inStore) && !allowance.allows(key, answer, inStore)) {
                    violations.add("convergence: instance " + index + " answers " + answer + " for " + key
                            + ", the store holds " + inStore + " (" + instance.held(key) + ")");
                }
            }
        }
        return violations;
    }
}
