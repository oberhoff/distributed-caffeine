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


/**
 * How long each value is valid everywhere, the store and every instance's copies, decided per entry on its creation,
 * its updates and its reads: Caffeine's {@code Expiry} for the distributed cache, with its method names, for
 * {@link StoreConfigurer#expireEverywhereAfter(DistributedExpiry)}. Where Caffeine's {@code Expiry} decides how long
 * this instance keeps a copy, this one decides how long the value is valid on every instance: the store serves it no
 * longer, and every instance drops its copy then at the latest.
 * <p>
 * When the methods are called differs from Caffeine's:
 * <ul>
 *     <li><b>Once per write decided,</b> on the instance that writes, and the one result applies to the store and to
 *     that instance's copy: {@link #expireAfterCreate} where the key holds no value (missing, removed, expired, or
 *     cleared by {@code invalidateAll()}), {@link #expireAfterUpdate} where it does, with what is left of the value's
 *     time. A write that meets another one made elsewhere meanwhile is decided again, and the method called again, as
 *     for a remapping function.</li>
 *     <li><b>Never for a value read from the store,</b> whether written elsewhere or read again after this instance
 *     evicted it: that is no creation, and the copy takes what is left of the value's time.</li>
 *     <li><b>On a read of a held copy,</b> {@link #expireAfterRead}: a longer time is carried to the store shortly
 *     before the value's time there runs out, so that a value read anywhere stays valid everywhere (a sliding
 *     expiration across the cluster); the copy follows once the store has it, so that no instance serves a value its
 *     store has ended. A shorter one applies to the copy only. The renewal goes out once the value's time in the store
 *     has the smaller of half the read's duration and a margin left, the margin covering a slow store: a second, plus
 *     twice three attempts of the operation timeout ({@link StoreConfigurer#withOperationTimeout(Duration)}), about a
 *     minute by default. So a key read again and again is written at most twice per duration, and from about twice the
 *     margin on, the renewal lands in time, also while the store is slow. A shorter duration has half itself as the
 *     lead, which a stall of the store longer than that misses; a renewal late or failed ends the value early on every
 *     instance, at its time in the store, never late. The keys due are collected once a second, so a renewal lands in
 *     time only where half the duration covers that second and the call: durations under about two seconds can end
 *     early between two renewals. A shorter operation timeout shortens the margin. Each instance remembers every key
 *     read since its last renewal until that renewal, also after evicting its copy (about 200 bytes and the key, never
 *     the value): the memory follows the distinct keys read per duration.</li>
 * </ul>
 * A duration of zero or less expires the value at once: it is still written, so that every instance drops what it
 * held, and every read finds the key missing. A duration is taken as at most {@code ChronoUnit.FOREVER.getDuration()},
 * which never expires. A method that throws fails a write with its exception before anything is sent, as Caffeine's
 * does, and one returning {@code null} with a {@code NullPointerException}: the caller of the write or the load gets
 * it, and the store and the copies keep what they had. On a read, the read answers, the failure is logged, and the
 * value keeps its time.
 * <p>
 * Unlike Caffeine's, the methods are not told a current time: one instance's clock ({@code System.nanoTime()}, or the
 * cache's ticker) means nothing on another, while the result applies to every instance. The duration returned is
 * counted by the cache from the write or read it decides. A fixed point in time, such as a token's end, is turned
 * into a duration with a clock of your own: {@code Duration.between(clock.instant(), end)}.
 * <p>
 * Where creation and update need the same time, {@link #writing(BiFunction)} and {@link #accessing(BiFunction)} write
 * each value at once. {@link #creating(BiFunction)} needs to know whether the key holds a value and for how long: a
 * write of a key this instance holds a current copy of decides on the copy, one of a key a read here found missing in
 * the last seconds (a computed value put after a miss) decides on that, and any other write reads the store first (one
 * round trip more). An expiry of your own reads the store first also where a copy is held: a read on another instance
 * may have renewed the value there, unseen by this instance's copy.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @author Andreas Oberhoff
 */
public interface DistributedExpiry<K, V> {

    /**
     * Returns how long a value is valid after its creation: its write where the key held no value.
     *
     * @param key   the key
     * @param value the value
     * @return how long the value is valid from now
     */
    Duration expireAfterCreate(K key, V value);

    /**
     * Returns how long a value is valid after an update: its write where the key held a value. Returning
     * {@code currentDuration} keeps the time the value had.
     *
     * @param key             the key
     * @param value           the new value
     * @param currentDuration what is left of the time of the value replaced
     * @return how long the value is valid from now
     */
    Duration expireAfterUpdate(K key, V value, Duration currentDuration);

    /**
     * Returns how long a value is valid after a read of this instance's copy. Returning {@code currentDuration} keeps
     * the time the value has; a longer one is carried to the store before the value's time there runs out (see the
     * class comment for when).
     *
     * @param key             the key
     * @param value           the value read
     * @param currentDuration what is left of the value's time
     * @return how long the value is valid from now
     */
    Duration expireAfterRead(K key, V value, Duration currentDuration);

    /**
     * Returns an expiry setting the time on a value's creation and keeping it on updates and reads, as Caffeine's
     * {@code Expiry.creating}: a lifetime from creation, however often the value is updated.
     *
     * @param function the time of a value created, from its key and value
     * @param <K>      the key type
     * @param <V>      the value type
     * @return the expiry
     */
    static <K, V> DistributedExpiry<K, V> creating(BiFunction<? super K, ? super V, Duration> function) {
        return new InternalDistributedExpiry.Creating<>(function);
    }

    /**
     * Returns an expiry setting the time on every write, creation or update alike, and keeping it on reads, as
     * Caffeine's {@code Expiry.writing}. Written at once, without reading the store first.
     *
     * @param function the time of a value written, from its key and value
     * @param <K>      the key type
     * @param <V>      the value type
     * @return the expiry
     */
    static <K, V> DistributedExpiry<K, V> writing(BiFunction<? super K, ? super V, Duration> function) {
        return new InternalDistributedExpiry.Writing<>(function);
    }

    /**
     * Returns an expiry setting the time on every write and every read, as Caffeine's {@code Expiry.accessing}: a value
     * valid until it was neither written nor read anywhere for its time. Written at once, without reading the store
     * first.
     *
     * @param function the time of a value written or read, from its key and value
     * @param <K>      the key type
     * @param <V>      the value type
     * @return the expiry
     */
    static <K, V> DistributedExpiry<K, V> accessing(BiFunction<? super K, ? super V, Duration> function) {
        return new InternalDistributedExpiry.Accessing<>(function);
    }
}
