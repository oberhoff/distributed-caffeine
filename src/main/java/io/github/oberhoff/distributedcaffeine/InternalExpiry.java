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

import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import com.github.benmanes.caffeine.cache.Policy.CacheEntry;
import com.github.benmanes.caffeine.cache.Policy.VarExpiration;
import com.github.benmanes.caffeine.cache.Ticker;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The expiry of the local level (CaffeineConfigurer#caffeine), on its wrapped keys and values: the user's Expiry, or
 * else the fixed durations of expireAfterWrite and expireAfterAccess, which Caffeine cannot combine with a variable
 * expiry and which are therefore emulated here (InternalPolicy offers them as Caffeine's fixed policies would). Either
 * way, a copy goes at the store's maximum age after the write of the row it was read from at the latest: its install
 * plus what was left of that age then (InternalValue#age). Counted from the install alone, a copy of a row read when
 * already old would live up to twice the maximum age after the write, and with DistributionMode.NONE, or a message lost
 * unnoticed, that copy is served all along. A read never lengthens a copy beyond. The bound is late by the time between
 * the store's read and the install, a round trip at most. A row with a maximum age of its own
 * (StoreConfigurer#expireEverywhereAfter) caps its copies the same way at it (InternalValue#lifetime).
 *
 * @author Andreas Oberhoff
 */
final class InternalExpiry<K, V> implements Expiry<InternalKey<K>, InternalValue<V>> {

    // no fixed duration set
    static final long NONE = -1;

    private final @Nullable Expiry<? super K, ? super V> expiry;
    private final long configuredMaximumAge;
    private final long configuredUnconfirmedMaximumAge;
    private final Ticker ticker;
    private final long configuredAfterWrite;
    private final long configuredAfterAccess;
    // the store's maximum age, changed through the distributed policy (InternalCore#maximumAge), and the fixed
    // durations, changed through InternalPolicy (as Caffeine's fixed policies change theirs); all reset for every cache
    // built (see reset). expireAfterWrite is kept as set and lowered to the maximum age where it is read, so that a
    // longer maximum age set later lifts it again, up to what was set
    private volatile long maximumAge;
    // the store's maximum age for copies no store confirmed (InternalVersion.UNCONFIRMED: loaded from the source while
    // the store did not answer): the same as maximumAge, except with the maximum age for the store only, which leaves
    // the other copies unbounded by it. Their staleness is bounded by messages, which a copy no store confirmed was
    // never checked against; a cache that does not reach its store, started without it, would hold them for good
    // otherwise (VISION.md, "Starting without the store", design step 5)
    private volatile long unconfirmedMaximumAge;
    private volatile long afterWrite;
    private volatile long afterAccess;
    // the store's expiry per entry on reads of a copy (InternalCore#accessed), set by the core once built; null without
    private final AtomicReference<@Nullable Access<K, V>> reads = new AtomicReference<>();

    // a read of a copy, told to the store's expiry per entry (DistributedExpiry#expireAfterRead), which may extend or
    // cut it
    @FunctionalInterface
    interface Access<K, V> {
        void read(InternalKey<K> key, InternalValue<V> value, long currentTime);
    }

    // the user's Expiry
    InternalExpiry(Expiry<? super K, ? super V> expiry, Duration maximumAge, Duration unconfirmedMaximumAge,
                   Ticker ticker) {
        this(expiry, maximumAge, unconfirmedMaximumAge, ticker, NONE, NONE);
    }

    // the fixed durations (expireAfterAccess NONE: not set), expireAfterWrite lowered to the maximum age
    // (Long.MAX_VALUE: the maximum age, following it)
    InternalExpiry(Duration maximumAge, Duration unconfirmedMaximumAge, Ticker ticker, long afterWrite,
                   long afterAccess) {
        this(null, maximumAge, unconfirmedMaximumAge, ticker, afterWrite, afterAccess);
    }

    private InternalExpiry(@Nullable Expiry<? super K, ? super V> expiry, Duration maximumAge,
                           Duration unconfirmedMaximumAge, Ticker ticker, long afterWrite, long afterAccess) {
        this.expiry = expiry;
        this.configuredMaximumAge = maximumAge.toNanos();
        this.configuredUnconfirmedMaximumAge = unconfirmedMaximumAge.toNanos();
        this.ticker = ticker;
        this.configuredAfterWrite = afterWrite;
        this.configuredAfterAccess = afterAccess;
        reset();
    }

    // a cache built (again) starts with the durations configured, as one Caffeine builds does
    void reset() {
        maximumAge = configuredMaximumAge;
        unconfirmedMaximumAge = configuredUnconfirmedMaximumAge;
        afterWrite = configuredAfterWrite;
        afterAccess = configuredAfterAccess;
    }

    // whether the user's Expiry decides, rather than the fixed durations
    boolean isVariable() {
        return expiry != null;
    }

    // expireAfterWrite as it applies: lowered to the maximum age. Without one set, it is the maximum age, or NONE where
    // there is none either. Then nothing bounds the copies' age, and the policy shows no expireAfterWrite, as Caffeine's
    // without one does; one set at the start stays shown, raised to the longest since or not. NONE is told apart from one set as long as nanoseconds hold, which Caffeine shows
    long afterWrite() {
        long write = afterWrite;
        if (write == NONE) {
            return maximumAge == Long.MAX_VALUE && configuredMaximumAge == Long.MAX_VALUE ? NONE : maximumAge;
        }
        return Math.min(write, maximumAge);
    }

    long afterAccess() {
        return afterAccess;
    }

    // as Caffeine's FixedExpiration#setExpiresAfter: the held copies follow it (reapply)
    void afterWrite(long nanos) {
        afterWrite = nanos;
    }

    void afterAccess(long nanos) {
        afterAccess = nanos;
    }

    // the store's maximum age set at runtime (InternalCore#maximumAge): the held copies follow it (reapply)
    void maximumAge(long nanos) {
        maximumAge = nanos;
        unconfirmedMaximumAge = nanos;
    }

    // the same with the maximum age for the store only: only the copies no store confirmed follow it
    void unconfirmedMaximumAge(long nanos) {
        unconfirmedMaximumAge = nanos;
    }

    // every held copy's expiry computed again, after a duration or the maximum age changed, as Caffeine's fixed policy
    // applies a new duration to the held copies at once. Each computation reads the durations and the age as they are
    // then, so concurrent changes end with the last one applied. A copy replaced meanwhile computed its own already,
    // but this may have overwritten it with its predecessor's: done again for the new one. Under the user's Expiry,
    // whose durations cannot be computed again, a copy keeps what is left of it, lowered to its new latest expiry: a
    // longer maximum age lengthens no copy held, only those installed after
    void reapply(Policy<InternalKey<K>, InternalValue<V>> policy) {
        VarExpiration<InternalKey<K>, InternalValue<V>> variable = policy.expireVariably().orElseThrow();
        for (InternalKey<K> internalKey : variable.oldest(stream -> stream.map(CacheEntry::getKey).toList())) {
            InternalValue<V> held = policy.getIfPresentQuietly(internalKey);
            while (held != null) {
                long currentTime = now();
                if (expiry == null) {
                    variable.setExpiresAfter(internalKey, left(held, currentTime), TimeUnit.NANOSECONDS);
                } else {
                    OptionalLong remaining = variable.getExpiresAfter(internalKey, TimeUnit.NANOSECONDS);
                    if (remaining.isPresent()) {
                        variable.setExpiresAfter(internalKey, capped(held, currentTime, remaining.getAsLong()),
                                TimeUnit.NANOSECONDS);
                    }
                }
                InternalValue<V> now = policy.getIfPresentQuietly(internalKey);
                held = now == held ? null : now;
            }
        }
    }

    long now() {
        return ticker.read();
    }

    void access(Access<K, V> access) {
        reads.set(access);
    }

    // when the copy's row ends by its own time, as read or renewed here (Long.MAX_VALUE: none of its own)
    static long rowEnd(InternalValue<?> value) {
        InternalValue.Extension extension = value.extension();
        return extension != null ? extension.rowEnd() : baseEnd(value);
    }

    // the same as read or written, before any renewal here
    static long baseEnd(InternalValue<?> value) {
        long lifetime = value.lifetime();
        if (lifetime == InternalValue.NONE) {
            return Long.MAX_VALUE;
        }
        return plus(value.installedAt(), Math.max(0, lifetime - value.age()));
    }

    // when the value ends by its own time: its row's, or a read's extension pending its renewal, the later
    // (Long.MAX_VALUE: none of its own). What a read extends beyond
    static long validEnd(InternalValue<?> value) {
        long end = rowEnd(value);
        return end == Long.MAX_VALUE ? end : Math.max(end, value.extendedUntil());
    }

    // the same, cut by a shorter read: when this copy goes by the value's own time
    static long ownEnd(InternalValue<?> value) {
        return Math.min(validEnd(value), value.cutAt());
    }

    // when this copy may be served until by the value's own time: its row's end as read, written or renewed, cut by a
    // shorter read, never a read's extension still pending, which the store may not have yet (never late: a renewal
    // late or lost ends the copy with its row, early; one applied raises it, InternalCore.RenewalHost#renewed)
    static long servingEnd(InternalValue<?> value) {
        return Math.min(rowEnd(value), value.cutAt());
    }

    // what is left of the value's time from now without a cut, the row's or a pending extension's: what a write of the
    // key decides on, as a cut is this copy's alone (Long.MAX_VALUE: none of its own)
    static long validLeft(InternalValue<?> value, long currentTime) {
        return from(currentTime, validEnd(value));
    }

    @Override
    public long expireAfterCreate(InternalKey<K> key, InternalValue<V> value, long currentTime) {
        value.installed(currentTime);
        // a held future completing (Caffeine times its entry then as a create) for a put that Caffeine would have
        // counted as an update of the entry it replaced (InternalValue#updating)
        long updatedFrom = value.takeUpdatedFrom();
        if (expiry == null) {
            return left(value, currentTime);
        }
        return capped(value, currentTime, updatedFrom >= 0
                ? expiry.expireAfterUpdate(key.userKey(value), value.value(), currentTime, updatedFrom)
                : expiry.expireAfterCreate(key.userKey(value), value.value(), currentTime));
    }

    @Override
    public long expireAfterUpdate(InternalKey<K> key, InternalValue<V> value, long currentTime, long currentDuration) {
        value.installed(currentTime);
        return expiry == null ? left(value, currentTime) : capped(value, currentTime,
                expiry.expireAfterUpdate(key.userKey(value), value.value(), currentTime, currentDuration));
    }

    @Override
    public long expireAfterRead(InternalKey<K> key, InternalValue<V> value, long currentTime, long currentDuration) {
        if (InternalCore.peeking()) {
            // the core's own lookup (InternalCore#peek): no read of the copy, its times as they are
            return currentDuration;
        }
        Access<K, V> told = reads.get();
        if (told != null) {
            told.read(key, value, currentTime);
        }
        if (expiry != null) {
            return capped(value, currentTime,
                    expiry.expireAfterRead(key.userKey(value), value.value(), currentTime, currentDuration));
        }
        if (afterAccess != NONE) {
            value.accessed(currentTime);
        }
        return left(value, currentTime);
    }

    // the nanoseconds from now until the copy may stay after its renewal applied (InternalCore.RenewalHost#renewed), or
    // -1 where the user's Expiry decides the copy's time, which this cannot ask again without a read: the copy then
    // ends at the time that Expiry gave it, early at worst
    long raised(InternalValue<?> value, long currentTime) {
        if (expiry != null) {
            return -1;
        }
        @SuppressWarnings("unchecked")
        InternalValue<V> typed = (InternalValue<V>) value;
        return left(typed, currentTime);
    }

    // the nanoseconds from now until the copy must go at the latest
    long untilLatest(InternalValue<?> value, long currentTime) {
        @SuppressWarnings("unchecked")
        InternalValue<V> typed = (InternalValue<V>) value;
        return from(currentTime, latestExpiry(typed));
    }

    // a duration from now, at most until the copy must go
    long capped(InternalValue<V> value, long currentTime, long duration) {
        return Math.min(duration, from(currentTime, latestExpiry(value)));
    }

    // what is left of a copy under the fixed durations, from now: Caffeine's expireAfterWrite counts from the install,
    // its expireAfterAccess from the last read or install, and the earlier one applies
    long left(InternalValue<V> value, long currentTime) {
        long until = latestExpiry(value);
        long write = afterWrite();
        if (write != NONE) {
            until = Math.min(until, plus(value.writtenAt(), write));
        }
        long access = afterAccess;
        if (access != NONE) {
            until = Math.min(until, plus(value.accessedAt(), access));
        }
        return from(currentTime, until);
    }

    // when a copy must go at the latest: the store's maximum age after its row's write, or the value's own time if
    // earlier (its row's as read, written or renewed, or cut by a shorter read: servingEnd), that is its
    // install plus what was left of them then. Computed from the age as it is now, not kept from the install, so that
    // a maximum age set later applies to the copies held too
    private long latestExpiry(InternalValue<V> value) {
        long age = value.version() == InternalVersion.UNCONFIRMED ? Math.min(maximumAge, unconfirmedMaximumAge)
                : maximumAge;
        return Math.min(plus(value.installedAt(), Math.max(0, age - value.age())), servingEnd(value));
    }

    // the nanoseconds from now until then (none if passed); a saturated time stays unbounded, as Caffeine's ticker may
    // read negative, which would overflow the difference
    private static long from(long currentTime, long until) {
        return until == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(0, until - currentTime);
    }

    // a duration in nanoseconds, saturated as Caffeine does
    static long nanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException e) {
            return duration.isNegative() ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }

    // a time that many nanoseconds after the ticks, saturated (InternalCore#capToRow)
    static long after(long ticks, long nanos) {
        return plus(ticks, nanos);
    }

    // saturated, as an unbounded maximum age is Long.MAX_VALUE nanoseconds
    private static long plus(long ticks, long nanos) {
        long sum = ticks + nanos;
        return sum < ticks ? Long.MAX_VALUE : sum;
    }
}
