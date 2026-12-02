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

import java.time.Duration;
import java.util.function.BiFunction;

import static java.util.Objects.requireNonNull;

/**
 * The factories of {@link DistributedExpiry}, known to the core by their types: {@link Writing} needs nothing of the
 * row and is written at once, without reading the store first (VISION.md, "Maximum age per entry", "The form, final").
 *
 * @author Andreas Oberhoff
 */
final class InternalDistributedExpiry {

    private static final String FUNCTION_NULL = "function cannot be null";

    private InternalDistributedExpiry() {
    }

    // the time on creation, kept on updates and reads (Caffeine's Expiry.creating)
    record Creating<K, V>(BiFunction<? super K, ? super V, Duration> function) implements DistributedExpiry<K, V> {

        Creating {
            requireNonNull(function, FUNCTION_NULL);
        }

        @Override
        public Duration expireAfterCreate(K key, V value) {
            return duration(function, key, value);
        }

        @Override
        public Duration expireAfterUpdate(K key, V value, Duration currentDuration) {
            return currentDuration;
        }

        @Override
        public Duration expireAfterRead(K key, V value, Duration currentDuration) {
            return currentDuration;
        }
    }

    // the time on every write, kept on reads (Caffeine's Expiry.writing)
    record Writing<K, V>(BiFunction<? super K, ? super V, Duration> function) implements DistributedExpiry<K, V> {

        Writing {
            requireNonNull(function, FUNCTION_NULL);
        }

        @Override
        public Duration expireAfterCreate(K key, V value) {
            return duration(function, key, value);
        }

        @Override
        public Duration expireAfterUpdate(K key, V value, Duration currentDuration) {
            return duration(function, key, value);
        }

        @Override
        public Duration expireAfterRead(K key, V value, Duration currentDuration) {
            return currentDuration;
        }
    }

    // the time on every write and read (Caffeine's Expiry.accessing)
    record Accessing<K, V>(BiFunction<? super K, ? super V, Duration> function) implements DistributedExpiry<K, V> {

        Accessing {
            requireNonNull(function, FUNCTION_NULL);
        }

        @Override
        public Duration expireAfterCreate(K key, V value) {
            return duration(function, key, value);
        }

        @Override
        public Duration expireAfterUpdate(K key, V value, Duration currentDuration) {
            return duration(function, key, value);
        }

        @Override
        public Duration expireAfterRead(K key, V value, Duration currentDuration) {
            return duration(function, key, value);
        }
    }

    private static <K, V> Duration duration(BiFunction<? super K, ? super V, Duration> function, K key, V value) {
        return requireNonNull(function.apply(key, value), "the expiry's function returned null");
    }
}
