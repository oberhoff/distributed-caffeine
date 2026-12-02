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

import com.google.errorprone.annotations.CheckReturnValue;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

/**
 * The distributed side of a cache instance, as Caffeine's {@code policy()} is the local side: the instance's
 * synchronization state, and a view of the store it shares with the other instances. The distributed stats are the
 * cache's own ({@link DistributedCache#distributedStats()}), as Caffeine's stats are.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @author Andreas Oberhoff
 */
public interface DistributedPolicy<K, V> {

    /**
     * Returns the state of this instance's synchronization with the store; also after {@code close()}.
     *
     * @return the state
     */
    SynchronizationState synchronizationState();

    /**
     * Returns the view of the store this instance shares with the other instances of the cache.
     *
     * @return the store
     */
    Store<K, V> store();

    /**
     * The store a cache's instances share, as one instance sees it: its contents, its bounds, and invalidation by
     * time.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @author Andreas Oberhoff
     */
    interface Store<K, V> {

        /**
         * Reads the key's value from the store, never from this instance's copy, and keeps nothing it reads.
         * Values older than the store's maximum age are not returned, nor values this instance cannot read (counted as
         * {@code unreadableRowCount}), which every read treats as missing.
         *
         * @param key the key
         * @return the stored value, or {@code null} if the store holds none
         */
        @Nullable StoredValue<V> get(K key);

        /**
         * Reads the keys' values from the store, never from this instance's copies, and keeps nothing it reads.
         * Values older than the store's maximum age are not returned, nor values this instance cannot read (counted as
         * {@code unreadableRowCount}), which every read treats as missing.
         *
         * @param keys the keys
         * @return the stored values found, by key
         */
        Map<K, StoredValue<V>> getAll(Iterable<? extends K> keys);

        /**
         * Reads every value the store holds for this cache as the stream is consumed, never from this instance's
         * copies, and keeps nothing it reads. Values older than the store's maximum age are not returned, nor values
         * this instance cannot read (counted as {@code unreadableRowCount}), which every read treats as missing.
         * <p>
         * Weakly consistent: a value stored while the stream runs is returned once, or at least once where the
         * adapter's documentation says so (a key written again meanwhile can come again). A value written, invalidated
         * or expired meanwhile may or may not be returned. The order is unspecified. The stream reads in pages, one
         * short store call each, and holds nothing open, so it never needs closing, even when left unconsumed.
         *
         * @return the stored values, by key
         * @throws StoreException while the stream is consumed, if the store does not answer
         */
        Stream<Entry<K, StoredValue<V>>> entries();

        /**
         * Returns the number of values the store holds for this cache, an estimate, as Caffeine's
         * {@code estimatedSize()} counts this instance's copies. The call answers from memory and never waits, so it
         * suits a metric. For the number now, use {@link #estimatedSizeNow()}.
         * <p>
         * Where the count is older than the size count interval
         * ({@link StoreConfigurer#withSizeCountInterval(Duration)}), a call refreshes it in the background for the next
         * call, from another instance's count or by counting. So the calls set the pace, and the store counts at most
         * once per interval for all instances together, and not at all while nobody calls. The answer is the count as
         * of about the previous call anywhere in the cluster. It is empty at the first call on this instance and while
         * the last refresh failed (logged), never 0 for lack of a count. After an {@code invalidateAll()} it is 0 until
         * the next count; after {@link #invalidateAllBeforeMark(Mark)} and {@link #invalidateAllOlderThan(Duration)},
         * which keep the values written since, the last count.
         * <p>
         * Values older than the store's maximum age are not counted. A count is an estimate still: values written or
         * removed while it runs may or may not be in it, and a value past its own maximum age
         * ({@link #maximumAgePerEntry()}) may be counted until the store's maintenance expires it.
         *
         * @return the number of values, an estimate, or empty if this instance has no count yet or its last refresh
         *         failed
         * @throws IllegalStateException if the cache is closed
         */
        OptionalLong estimatedSize();

        /**
         * Counts the values the store holds for this cache now, on the calling thread, an estimate as
         * {@link #estimatedSize()} answers it. For a caller that needs the number once, not for a metric: the store
         * counts every value, for up to the operation timeout ({@link StoreConfigurer#withOperationTimeout(Duration)}).
         * Calls at the same time on this instance share one count, also with a refresh of {@link #estimatedSize()},
         * which then answers it, on the other instances from their next refresh.
         *
         * @return the number of values, an estimate
         * @throws StoreException if the store does not answer, or the count does not finish within the operation
         *                        timeout; {@link #estimatedSize()} then answers empty until a refresh succeeds
         * @throws IllegalStateException if the cache is closed
         */
        long estimatedSizeNow();

        /**
         * Returns access to the store's maximum age as this instance applies it, if the cache was built with one
         * ({@link StoreConfigurer#withMaximumAge(Duration)}), as Caffeine's {@code policy().expireAfterWrite()} gives
         * access to the local expiry.
         *
         * @return the maximum age, or empty if the cache was built without one
         */
        Optional<MaximumAge> maximumAge();

        /**
         * Returns access to the store's maximum age per entry, if the cache was built with it
         * ({@link StoreConfigurer#withMaximumAgePerEntry(java.util.function.BiFunction)}), as Caffeine's
         * {@code policy().expireVariably()} gives access to the local variable expiry.
         *
         * @return the maximum age per entry, or empty if the cache was built without it
         */
        Optional<MaximumAgePerEntry<K, V>> maximumAgePerEntry();

        /**
         * Returns access to the store's maximum size as this instance applies it, if the cache was built with one
         * ({@link StoreConfigurer#withMaximumSize(long)}), as Caffeine's {@code policy().eviction()} gives access to
         * the local maximum size.
         *
         * @return the maximum size, or empty if the cache was built without one
         */
        Optional<MaximumSize> maximumSize();

        /**
         * Reads the store's time, as the mark for {@link #invalidateAllBeforeMark(Mark)}: take it before the first
         * write of a refill.
         *
         * @return the mark, for this instance only
         * @throws StoreException if the store cannot be read
         */
        @CheckReturnValue // a mark nobody keeps cannot be used
        Mark mark();

        /**
         * Invalidates every value written to the store before the mark, on every instance, and keeps every value
         * written since, by whichever instance: the end of a refill while serving. Call it once every write of the
         * refill has succeeded; a key the refill could not write is missing afterwards. Unlike {@code invalidateAll()},
         * copies are not dropped but checked against the store, so that the caches stay hot.
         *
         * @param mark the mark of {@link #mark()}, taken on this instance
         * @throws IllegalArgumentException if the mark was taken on another instance
         * @throws StoreException if the store cannot be written
         */
        void invalidateAllBeforeMark(Mark mark);

        /**
         * Invalidates every value written to the store longer ago than the duration, by the store's clock, and keeps
         * every value written since, as {@link #invalidateAllBeforeMark(Mark)} does with a mark taken now and moved
         * back by the duration: a one-off maximum age, also for a cache built without one.
         *
         * @param olderThan how long ago a value must have been written to be invalidated (not negative)
         * @throws IllegalArgumentException if the duration is negative
         * @throws StoreException if the store cannot be read or written
         */
        void invalidateAllOlderThan(Duration olderThan);
    }

    /**
     * A time of the store's clock, taken by {@link Store#mark()}: opaque, so that it is never compared with another
     * clock.
     *
     * @author Andreas Oberhoff
     */
    interface Mark {
    }

    /**
     * The store's maximum age as an instance applies it. The instances of a cache need the same maximum age: set it on
     * every instance, for example from a configuration service. While they differ, as while a change reaches them,
     * values stay consistent: the shortest age expires values in the store for every instance, which then load them
     * again, and each instance bounds its own copies by its own age.
     *
     * @author Andreas Oberhoff
     */
    interface MaximumAge {
        /**
         * Returns the maximum age this instance applies.
         *
         * @return the maximum age
         */
        Duration getMaximumAge();

        /**
         * Sets the maximum age this instance applies, at once: its reads count values at least as old as missing, its
         * maintenance expires them in the store, and its copies expire at the new maximum age after their value's
         * write at the latest (not with {@link StoreConfigurer#withMaximumAgeForStoreOnly()}). A longer maximum age
         * lengthens the copies held as far as their local expiry allows, except under an {@code expireAfter} expiry,
         * whose copies keep what is left of them.
         *
         * @param maximumAge the maximum age (positive; with {@link StoreConfigurer#withMaximumAgeForStoreOnly()}, at
         *                   least five heartbeat intervals)
         * @throws IllegalArgumentException if the maximum age is not positive, or, with
         *                                  {@link StoreConfigurer#withMaximumAgeForStoreOnly()}, shorter than five
         *                                  heartbeat intervals
         */
        void setMaximumAge(Duration maximumAge);
    }

    /**
     * The store's maximum age per entry, for writes with a maximum age of their own.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @author Andreas Oberhoff
     */
    interface MaximumAgePerEntry<K, V> {

        /**
         * Writes the value as {@code put} does, with the given maximum age instead of the one the function computes.
         *
         * @param key        the key
         * @param value      the value
         * @param maximumAge how long the value is valid after this write (taken as at least zero, at most
         *                   {@code ChronoUnit.FOREVER.getDuration()}, which never expires)
         * @throws StoreException if the store cannot be written
         */
        void put(K key, V value, Duration maximumAge);
    }

    /**
     * The store's maximum size as an instance applies it. The instances of a cache need the same maximum size: set it
     * on every instance, for example from a configuration service. While they differ, the store is pruned to the
     * smallest.
     *
     * @author Andreas Oberhoff
     */
    interface MaximumSize {

        /**
         * Returns the maximum size this instance's maintenance prunes the store to.
         *
         * @return the maximum number of values
         */
        long getMaximumSize();

        /**
         * Sets the maximum size this instance's maintenance prunes the store to, from its next run on.
         *
         * @param maximumSize the maximum number of values (positive)
         * @throws IllegalArgumentException if the maximum size is not positive
         */
        void setMaximumSize(long maximumSize);
    }
}
