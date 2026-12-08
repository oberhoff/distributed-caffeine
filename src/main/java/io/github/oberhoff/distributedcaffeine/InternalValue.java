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

import io.github.oberhoff.distributedcaffeine.spi.Write;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import static java.util.Objects.requireNonNull;

/**
 * A value in L1, with the version the store assigned to its write (compared under the ordering rules) and the epoch
 * at which it was last confirmed (see "States and recovery": a held value is trusted only if its epoch is current).
 * <p>
 * The value and version never change; confirming only moves the epoch forward, in place, because replacing the
 * value in Caffeine would count as a write and restart its expiry.
 *
 * @param <V> the value type
 * @author Andreas Oberhoff
 */
final class InternalValue<V> {

    private final V value;
    private final long version;
    private volatile int epoch;
    // no REPLACED event for this wrapper: replaced in L1 by a wrapper of the identical value instance (as in Caffeine),
    // or a refresh result installed by the core, which Caffeine then discards as overtaken
    private volatile boolean replacementSilent;
    // no event at all for this wrapper: dropped by close(), which empties L1 only to free its memory
    private volatile boolean removalSilent;
    // the user key of the entry holding this value: Caffeine's unbounded cache reports a removal with the key the
    // caller passed, which for a message is a lookup key holding the hash only
    private final AtomicReference<@Nullable Object> key = new AtomicReference<>();
    // how old the store's row was when it was read (Row#age, in nanoseconds, never negative): 0 for a value written
    // here, so that a copy goes at the store's maximum age after the write, not after its install (InternalExpiry)
    private final long age;
    // when this copy was installed and last read, by Caffeine's ticker: the fixed expiry InternalExpiry emulates, and
    // the store's time counted from the install (its age then)
    private volatile long installedAt;
    // when it was last written in Caffeine's sense (expireAfterWrite): its install, or later a compute that returned it
    // unchanged, which Caffeine counts as an update (InternalCore#touch). Apart from installedAt, from which the store's
    // maximum age counts: a write that reached no store moves no store time
    private volatile long writtenAt;
    // a rewrite asked for (rewriting): the next install by Caffeine (an update of the same copy) moves writtenAt
    private volatile boolean rewriting;
    // the copy this one replaces with the same value (succeeding), whose times in Caffeine's sense it takes over at its
    // install: the same entry to Caffeine, only confirmed at another version
    private volatile @Nullable InternalValue<?> predecessor;
    // an update in Caffeine's sense though installed as a create (updating): the time the replaced entry had left, in
    // nanoseconds, for the variable Expiry's expireAfterUpdate; -1 for none
    private volatile long updatedFrom = -1;
    // when the store call it came from was sent, a write of this instance's (written) or the read that found it
    // (readSince), from which its time counts: the store measures the row at or after it, so the copy ends no later
    // than its row however long the answer and the install took; set before the copy is shared
    private long sentAt = Long.MAX_VALUE;
    private volatile long accessedAt;
    // the row's own maximum age (Row#expiresAfter, in nanoseconds), counted from its write like the age: the copy goes
    // when the age reaches it, as the store's maximum age caps every copy (InternalExpiry); NONE for a row without
    // one. For a copy of this instance's own write, the one the write carried (Write#expiresAfter), which the store
    // applies whatever the row held
    private final long lifetime;
    // the store's expiry per entry on reads (DistributedExpiry#expireAfterRead), by L1's ticker (InternalExpiry): the
    // extension reads made and its renewal (null until the first read extends this copy), and until when a shorter
    // read cut this copy alone, Long.MAX_VALUE where none did
    // published once, by compare-and-set (extending), and thread-safe itself (its fields volatile, raised by
    // compare-and-set): the reference volatile is all it needs, which Sonar's rule cannot see
    @SuppressWarnings("java:S3077")
    private volatile @Nullable Extension extension;
    // field updaters rather than VarHandles, which Lincheck's model checker does not support
    @SuppressWarnings("rawtypes") // the class literal names no type argument
    private static final AtomicReferenceFieldUpdater<InternalValue, @Nullable Extension> EXTENSION_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(InternalValue.class, Extension.class, "extension");
    private volatile long cutAt = Long.MAX_VALUE;

    /**
     * A copy's extension by reads and its renewal in the store (DistributedExpiry#expireAfterRead), apart from the
     * value: a renewal pending for a copy evicted since its read keeps this, a few dozen bytes, not the value
     * (InternalRenewals). The version and the row's end as read or written are the copy's; until when this instance
     * renewed the row (0: never), and until when reads extended the copy with its renewal pending (0: none, and past
     * the row's time only while it is pending), by L1's ticker.
     */
    static final class Extension {

        private static final AtomicLongFieldUpdater<Extension> EXTENDED_UNTIL =
                AtomicLongFieldUpdater.newUpdater(Extension.class, "extendedUntil");

        private final long version;
        private final long baseEnd;
        private volatile long renewedUntil;
        private volatile long extendedUntil;
        // the row's end as a check read it, where that was earlier than this copy counted on (cap): a renewal of its
        // own lost in a failover; Long.MAX_VALUE where none, and lifted by the next renewal applied
        private volatile long cappedAt = Long.MAX_VALUE;

        Extension(long version, long baseEnd) {
            this.version = version;
            this.baseEnd = baseEnd;
        }

        long version() {
            return version;
        }

        long renewedUntil() {
            return renewedUntil;
        }

        long extendedUntil() {
            return extendedUntil;
        }

        // when the row ends by its own time, as read or written, or renewed here (Long.MAX_VALUE: none of its own)
        long rowEnd() {
            long end = baseEnd == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(baseEnd, renewedUntil);
            return Math.min(end, cappedAt);
        }

        // a read extended the copy until then, its renewal pending; never shortened by a later, shorter one.
        // Lock-free, as every read of a hot key extends it: raised to the later of the two by compare-and-set
        void extend(long until) {
            long current = EXTENDED_UNTIL.get(this);
            while (until > current && !EXTENDED_UNTIL.compareAndSet(this, current, until)) {
                current = EXTENDED_UNTIL.get(this);
            }
        }

        // the row renewed until then: the extension made good. One writer, the renewal call in flight
        // (InternalRenewals has one at a time), so no compare-and-set
        void renewed(long until) {
            if (until > renewedUntil) {
                renewedUntil = until;
            }
            cappedAt = Long.MAX_VALUE;
        }

        // the row read ends earlier than this copy counts on: a renewal the store no longer has (a failover lost the
        // touch). The copy capped to the row's end; an extension already renewed goes with it (its renewal was the
        // one lost), one still pending stays, its renewal to come. A cap read before a renewal applied after it only
        // makes the copy end early
        void cap(long rowEnd) {
            if (extendedUntil <= renewedUntil) {
                extendedUntil = 0;
            }
            cappedAt = rowEnd;
        }

        // the renewal failed: the copy back to its row's time
        void fallBack() {
            extendedUntil = 0;
        }
    }

    InternalValue(V value, long version, int epoch) {
        this(value, version, epoch, Duration.ZERO);
    }

    InternalValue(V value, long version, int epoch, Duration age) {
        this(value, version, epoch, age, null);
    }

    // a copy of a row read, with the row's own expiry (Row#expiresAfter)
    InternalValue(V value, long version, int epoch, Duration age, @Nullable Duration expiresAfter) {
        this(value, version, epoch, age, expiresAfter == null ? NONE : InternalExpiry.nanos(expiresAfter));
    }

    private InternalValue(V value, long version, int epoch, Duration age, long lifetime) {
        this.value = requireNonNull(value, "value cannot be null");
        if (version < 0) {
            throw new IllegalArgumentException("version cannot be negative (0: unconfirmed)");
        }
        this.version = version;
        this.epoch = epoch;
        // a row written after the read's instant has a negative age (Store#read): as young as can be
        this.age = age.isNegative() ? 0 : InternalExpiry.nanos(age);
        this.lifetime = lifetime;
    }

    // no expiry of the row's own: only the store's maximum age caps the copy
    static final long NONE = -1;

    // a copy of this instance's write of the value, with the maximum age of its own the write carried (see lifetime),
    // its time counted from when the write was sent (sentAt, this instance's clock): the store starts the row's time
    // when it applies the write, after that, so the copy ends no later than its row, however long the answer took
    static <V> InternalValue<V> written(V value, long version, int epoch, Write write, long sentAt) {
        InternalValue<V> written = new InternalValue<>(value, version, epoch, Duration.ZERO, write.expiresAfter());
        written.sentAt = sentAt;
        return written;
    }

    // a copy of a row read: its time counted from when the read was sent (see sentAt)
    InternalValue<V> readSince(long sentAt) {
        this.sentAt = sentAt;
        return this;
    }

    // the same value with another version and epoch, its expiry kept (a refresh confirming the copy held)
    InternalValue<V> as(long version, int epoch) {
        return new InternalValue<>(value, version, epoch, Duration.ofNanos(age), lifetime);
    }

    // the user's value of a value that may be absent
    static <V> @Nullable V valueOrNull(@Nullable InternalValue<V> value) {
        return value == null ? null : value.value();
    }

    // a future of L1 as the user's: completing with null where nothing was found, as Caffeine's futures do, which its
    // types cannot express for a value type that is not nullable
    static <V> CompletableFuture<V> valuesOf(CompletableFuture<InternalValue<V>> future) {
        return future.thenApply(InternalValue::valueOrNull);
    }

    V value() {
        return value;
    }

    long version() {
        return version;
    }

    int epoch() {
        return epoch;
    }

    /**
     * Marks the value as confirmed at the given epoch; never moves the epoch backwards.
     *
     * @param confirmedEpoch the epoch at which the store confirmed the value
     */
    void confirm(int confirmedEpoch) {
        synchronized (this) {
            if (confirmedEpoch > epoch) {
                epoch = confirmedEpoch;
            }
        }
    }

    long age() {
        return age;
    }

    long lifetime() {
        return lifetime;
    }

    long installedAt() {
        return installedAt;
    }

    long accessedAt() {
        return accessedAt;
    }

    long writtenAt() {
        return writtenAt;
    }

    void installed(long ticks) {
        installedAt = Math.min(ticks, sentAt);
        InternalValue<?> replaced = predecessor;
        predecessor = null;
        if (replaced != null) {
            writtenAt = replaced.writtenAt;
            accessedAt = replaced.accessedAt;
            return;
        }
        writtenAt = rewriting ? ticks : installedAt;
        rewriting = false;
        accessedAt = ticks;
    }

    // installed in place of the provisional copy of the same value (InternalCore#installNow: a load or write here,
    // confirmed at the version the store gave it): no write nor read of the entry in Caffeine's sense, so its times
    // stay; null: none
    void succeeding(@Nullable InternalValue<?> replaced) {
        this.predecessor = replaced;
    }

    // Caffeine's update of this copy by itself that follows is a write of it (InternalCore#touch); false: none came
    void rewriting(boolean rewriting) {
        this.rewriting = rewriting;
    }

    // installed in L1 as a new entry (a held future completing: InternalCore#putAsync) where Caffeine would update the
    // entry it replaced, which had the given time left: its Expiry is asked for an update (InternalExpiry)
    InternalValue<V> updating(long left) {
        this.updatedFrom = left;
        return this;
    }

    // the time the replaced entry had left, once; -1 for none (a create)
    long takeUpdatedFrom() {
        long left = updatedFrom;
        updatedFrom = -1;
        return left;
    }

    void accessed(long ticks) {
        accessedAt = ticks;
    }

    long renewedUntil() {
        Extension current = extension;
        return current == null ? 0 : current.renewedUntil();
    }

    long extendedUntil() {
        Extension current = extension;
        return current == null ? 0 : current.extendedUntil();
    }

    @Nullable Extension extension() {
        return extension;
    }

    // the extension, made by the first read extending this copy: after its install, so the row's end is known
    Extension extending() {
        Extension current = extension;
        if (current == null) {
            EXTENSION_UPDATER.compareAndSet(this, null, new Extension(version, InternalExpiry.baseEnd(this)));
            current = requireNonNull(extension);
        }
        return current;
    }

    long cutAt() {
        return cutAt;
    }

    // a read extended this copy until then (Extension#extend), any cut lifted
    void extend(long until) {
        extending().extend(until);
        cutAt = Long.MAX_VALUE;
    }

    // a shorter read: this copy alone goes then
    void cut(long until) {
        cutAt = until;
    }


    // binds the user key of the entry this value is held under; a lookup key binds nothing
    InternalValue<V> bind(InternalKey<?> internalKey) {
        if (internalKey.hasKey()) {
            key.set(internalKey.key());
        }
        return this;
    }

    void bindLike(InternalValue<?> other) {
        key.compareAndSet(null, other.key.get());
    }

    @Nullable Object key() {
        return key.get();
    }

    boolean isReplacementSilent() {
        return replacementSilent;
    }

    void replacementSilent(boolean silent) {
        this.replacementSilent = silent;
    }

    boolean isRemovalSilent() {
        return removalSilent;
    }

    void removalSilent() {
        this.removalSilent = true;
    }

    @Override
    public String toString() {
        return String.valueOf(value);
    }
}
