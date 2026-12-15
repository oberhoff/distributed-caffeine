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
package io.github.oberhoff.distributedcaffeine.catalog;

import java.util.EnumSet;
import java.util.Set;

import static io.github.oberhoff.distributedcaffeine.catalog.Seam.CAFFEINE_CALLBACK;
import static io.github.oberhoff.distributedcaffeine.catalog.Seam.CLOCK;
import static io.github.oberhoff.distributedcaffeine.catalog.Seam.EXECUTOR_HOP;
import static io.github.oberhoff.distributedcaffeine.catalog.Seam.FEED;
import static io.github.oberhoff.distributedcaffeine.catalog.Seam.MESSAGE;
import static io.github.oberhoff.distributedcaffeine.catalog.Seam.STORE_CALL;
import static io.github.oberhoff.distributedcaffeine.catalog.Seam.STORE_STATE;

/**
 * What the cache does, grouped (decided with the user 2026-12-15): the API's operations, and the background work. Each
 * reaches the seams where an order or a fault can change it; per method the parity test and the explorer cover what
 * the groups leave out.
 *
 * @author Andreas Oberhoff
 */
public enum Operation {
    /**
     * A read: answered from L1, or through the store ({@code getIfPresent}, {@code asMap().get}, the views).
     */
    READ,
    /**
     * A load of a key missing ({@code get} with a loader), the source and the store.
     */
    LOAD,
    /**
     * A bulk read or load ({@code getAll}, {@code getAllPresent}).
     */
    BULK_LOAD,
    /**
     * A refresh ({@code refresh}, {@code refreshAll}, {@code refreshAfterWrite}).
     */
    REFRESH,
    /**
     * A write ({@code put}, {@code putAll}).
     */
    WRITE,
    /**
     * An atomic method ({@code compute}, {@code merge}, {@code putIfAbsent}, {@code replace}, {@code remove(k, v)}).
     */
    ATOMIC,
    /**
     * A removal of keys ({@code invalidate}, {@code invalidateAll(keys)}).
     */
    INVALIDATE,
    /**
     * A removal of every key ({@code invalidateAll()}), by the store's time.
     */
    INVALIDATE_ALL,
    /**
     * A refill ({@code mark}, {@code invalidateAllBeforeMark}, {@code invalidateAllOlderThan}).
     */
    REFILL,
    /**
     * An asynchronous cache's operations ({@code AsyncCache}: its futures, puts and loads on the store executor).
     */
    ASYNC,
    /**
     * A message applied to L1: dropped, replaced, checked, populated.
     */
    APPLY_MESSAGE,
    /**
     * The pass over the copies after a gap or an {@code invalidateAll}.
     */
    REVALIDATION,
    /**
     * Maintenance: expiry, pruning to size, tombstones, the size.
     */
    MAINTENANCE,
    /**
     * The heartbeat: a beat written, its arrival awaited, a silence found.
     */
    HEARTBEAT,
    /**
     * The supervision of the feed: resumes after a loss or a silence.
     */
    RESUME,
    /**
     * A poll of a store without a feed, and the rewrite of a late write.
     */
    POLL,
    /**
     * A renewal of a row's expiry by reads.
     */
    RENEWAL,
    /**
     * A cache started without its store, connecting in the background.
     */
    START_WITHOUT_STORE;

    /**
     * Returns the seams it reaches.
     *
     * @return the seams
     */
    public Set<Seam> seams() {
        return switch (this) {
            case READ, INVALIDATE_ALL -> EnumSet.of(STORE_CALL, MESSAGE, CLOCK, FEED, STORE_STATE);
            case APPLY_MESSAGE, POLL, BULK_LOAD, HEARTBEAT -> EnumSet.of(STORE_CALL, EXECUTOR_HOP, MESSAGE, CLOCK, FEED,
                    STORE_STATE);
            case LOAD, REFRESH -> EnumSet.of(STORE_CALL, EXECUTOR_HOP, CAFFEINE_CALLBACK, MESSAGE, CLOCK, FEED,
                    STORE_STATE);
            case WRITE, ATOMIC, INVALIDATE -> EnumSet.of(STORE_CALL, MESSAGE, CLOCK, STORE_STATE);
            case REFILL -> EnumSet.of(STORE_CALL, MESSAGE, CLOCK, FEED);
            case ASYNC -> EnumSet.of(STORE_CALL, EXECUTOR_HOP, CAFFEINE_CALLBACK, MESSAGE, CLOCK, STORE_STATE);
            case REVALIDATION -> EnumSet.of(STORE_CALL, EXECUTOR_HOP, CLOCK, FEED);
            case MAINTENANCE, RENEWAL -> EnumSet.of(STORE_CALL, EXECUTOR_HOP, CLOCK, STORE_STATE);
            case RESUME, START_WITHOUT_STORE -> EnumSet.of(STORE_CALL, EXECUTOR_HOP, FEED);
        };
    }
}
