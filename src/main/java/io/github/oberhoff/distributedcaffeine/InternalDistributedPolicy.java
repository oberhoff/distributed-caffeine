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

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;

/**
 * @author Andreas Oberhoff
 */
final class InternalDistributedPolicy<K, V> implements DistributedPolicy<K, V> {

    private final InternalCore<K, V> core;
    private final Store<K, V> store;

    InternalDistributedPolicy(InternalCore<K, V> core) {
        this.core = core;
        this.store = new StoreView();
    }

    @Override
    public SynchronizationState synchronizationState() {
        return core.state();
    }

    @Override
    public DistributionMode distributionMode() {
        core.checkOpen();
        return core.distributionMode();
    }

    @Override
    public Optional<Duration> negativeCaching() {
        core.checkOpen();
        return Optional.ofNullable(core.negativeCaching());
    }

    @Override
    public Store<K, V> store() {
        return store;
    }

    private final class StoreView implements Store<K, V> {

        // present if the cache was built with the bound
        private final @Nullable FixedExpiry everywhere = core.hasMaximumAge() && !core.maximumAgeForStoreOnly()
                ? new FixedExpiryView() : null;
        private final @Nullable FixedExpiry storeOnly = core.hasMaximumAge() && core.maximumAgeForStoreOnly()
                ? new FixedExpiryView() : null;
        private final @Nullable VariableExpiry<K, V> variably = core.hasMaximumAgePerEntry()
                ? (key, value, duration) -> core.put(key, value, requireNonNull(duration, "duration cannot be null"))
                : null;
        private final @Nullable MaximumSize maximumSize = core.hasMaximumSize() ? new MaximumSizeView() : null;

        @Override
        public @Nullable StoredValue<V> get(K key) {
            return core.getFromStore(key);
        }

        @Override
        public Map<K, StoredValue<V>> getAll(Iterable<? extends K> keys) {
            return core.getAllFromStore(keys);
        }

        @Override
        public Stream<Map.Entry<K, StoredValue<V>>> entries() {
            return core.entriesFromStore();
        }

        @Override
        public OptionalLong estimatedSize() {
            return core.estimatedStoreSize();
        }

        @Override
        public long estimatedSizeNow() {
            return core.estimatedStoreSizeNow();
        }

        @Override
        public Optional<FixedExpiry> expireEverywhereAfterWrite() {
            return Optional.ofNullable(everywhere);
        }

        @Override
        public Optional<FixedExpiry> expireStoreOnlyAfterWrite() {
            return Optional.ofNullable(storeOnly);
        }

        @Override
        public Optional<VariableExpiry<K, V>> expireEverywhereVariably() {
            return Optional.ofNullable(variably);
        }

        @Override
        public Optional<MaximumSize> maximumSize() {
            return Optional.ofNullable(maximumSize);
        }

        @Override
        public Mark mark() {
            return core.markStore();
        }

        @Override
        public void invalidateAllBeforeMark(Mark mark) {
            core.invalidateAllBeforeMark(mark);
        }

        @Override
        public void invalidateAllOlderThan(Duration olderThan) {
            core.invalidateAllOlderThan(olderThan);
        }
    }

    // the settings' views refuse after close as every other method but synchronizationState() (found by
    // InternalCloseContractTest, 2026-12-22: a view taken before the close answered, and its setters changed the
    // closed cache's settings)
    private final class FixedExpiryView implements FixedExpiry {

        @Override
        public Duration getExpiresAfter() {
            core.checkOpen();
            return core.maximumAge();
        }

        @Override
        public void setExpiresAfter(Duration duration) {
            core.checkOpen();
            core.maximumAge(duration);
        }
    }

    private final class MaximumSizeView implements MaximumSize {

        @Override
        public long getMaximumSize() {
            core.checkOpen();
            return core.maximumSize();
        }

        @Override
        public void setMaximumSize(long maximumSize) {
            core.checkOpen();
            core.maximumSize(maximumSize);
        }
    }
}
