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
import io.github.oberhoff.distributedcaffeine.spi.Touch;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;

/**
 * The renewal of rows whose copies a read extended (DistributedExpiry#expireAfterRead; VISION.md, "Maximum age per
 * entry", renewed at its deadline). The other instances notice a row's time only when it runs out, so it need not
 * follow each read: a key read since its last renewal is renewed to its last read plus that read's duration by a silent
 * touch (Store#touch) once its row has little time left; a key not read since is left to run out.
 * <p>
 * When: a key is due once its row has at most the lead left, the smaller of the margin and half the read's duration.
 * The margin is what a renewal may need in the worst case: a check's interval to be noticed, a call in flight to
 * finish (the store guard's attempts, each up to the operation timeout, and its back-offs), and its own call. So from
 * twice the margin on (about two minutes with the default timeout of ten seconds), a renewal lands before the row's
 * end or fails visibly before it, also while the store is slow. Below, half the duration is the lead: at most two
 * touches per duration and key however often it is read, with half the duration for a touch to land, which a stall
 * longer than that misses (the value then ends early on every instance, never late). A shorter operation timeout
 * shortens the margin.
 * <p>
 * How: a check once a second, scheduled while anything is pending, only collects the keys due; one renewal call at a
 * time, the keys due meanwhile waiting for the next, so a slow store gets larger batches, not more calls at once. A
 * call touches at most a batch (the stores' chunk, so that it stays within the margin), the keys whose rows end first
 * first. Pending: one entry per key, the copy and the read's duration; the copy holds how far its reads extended it, so
 * a hot key's reads raise that alone (lock-free) and add an entry only when the key is not pending yet, once per
 * renewal. A renewal applied makes the copy's extension good. One that failed fast (the guard open, a connection
 * refused) is tried again by a later check while another call can still finish before the row's end, so a short hiccup
 * costs no value; after that, or a failure that took its time, the copies fall back to their rows' time. The store
 * tells only how many were applied: where some were refused (a write elsewhere, or a row expired before its renewal
 * landed), the versions are read, and a copy whose row no longer counts at its version falls back too, so that no copy
 * serves a value its row no longer has. The checks and the calls run on the store executor: a saturated one delays them
 * (StoreConfigurer#withExecutor says so); moving the checks to the scheduler's thread was weighed and left, as the call
 * needs the executor anyway, and a check scans every pending key, which the thread every cache shares should not do.
 * The scan itself: to measure first (VISION.md, Performance).
 *
 * @author Andreas Oberhoff
 */
final class InternalRenewals<K> {

    // how often the pending renewals are checked for the ones due
    static final Duration BUCKET = Duration.ofSeconds(1);
    // the most keys one renewal call touches: the stores' chunk (a statement or a script each, every one bounded by the
    // operation timeout), so that a call stays within the margin; a backlog goes out in further calls, the most urgent
    // first
    static final int BATCH = 1_000;

    // what the core lends: the touch through its guard, the copy's fallback in L1, its clock and executor, its counts
    interface Host<K> {
        int touch(List<Touch> touches);

        // the versions of the value rows that count now (not expired, not hidden by an invalidateAll), by hash
        Map<String, Long> liveVersions(Collection<String> hashes);

        // the renewal applied: the copy held with this extension, if still held, served until its row's new end
        void renewed(InternalKey<K> key, InternalValue.Extension extension);

        // the renewal failed: the copy held with this extension, if still held, back to its row's time
        void fellBack(InternalKey<K> key, InternalValue.Extension extension);

        // whether a newer copy of the key is held (a write here or elsewhere), which carried the time: the renewal of
        // the older one would only be refused. Not a copy evicted or expired here since: the read happened, so the row
        // is renewed all the same (a sliding expiration across the cluster), and a removal leaves a tombstone, which
        // no touch applies to
        boolean superseded(InternalKey<K> key, InternalValue.Extension extension);

        long now();

        void schedule(Runnable task, Duration delay);

        void execute(Runnable task);

        void counted(int renewed, int refused, int failed);
    }

    // a key read since its last renewal: the extension its reads made (which holds how far, raised by every read
    // without touching this map, and not the value, so that a copy evicted since is not kept) and the read's duration,
    // for the lead
    private record Pending(InternalValue.Extension extension, long duration) {
    }

    private final Host<K> host;
    // the margin (see the class comment), and the longest a renewal call takes, in nanoseconds
    private final long margin;
    private final long longestCall;

    // read since their last renewal, not due yet; due, waiting for the call in flight
    private final Map<InternalKey<K>, Pending> pending = new ConcurrentHashMap<>();
    private final Map<InternalKey<K>, Pending> due = new ConcurrentHashMap<>();
    private final AtomicBoolean scheduled = new AtomicBoolean();
    private final AtomicBoolean calling = new AtomicBoolean();
    private volatile boolean closed;

    // operationTimeout: the store's (StoreConfigurer#withOperationTimeout), which bounds every attempt of a call. The
    // keys awaiting renewal are not bounded by the cache's size (a copy evicted after its read is renewed all the same,
    // the read happened) nor otherwise: their memory, about 200 bytes each besides the key and no value (Extension),
    // follows the distinct keys read per duration, each a renewal the store makes anyway; a bound would have to ignore
    // reads beyond it (decided with the user, VISION.md History)
    InternalRenewals(Host<K> host, Duration operationTimeout) {
        this.host = host;
        this.longestCall = InternalStoreGuard.longestCall(operationTimeout).toNanos();
        this.margin = BUCKET.toNanos() + 2 * longestCall;
    }

    // a read extending the copy until then by a duration: the copy extended, and its row renewed once it has little
    // time left. A key pending already for this copy needs nothing more, the copy carrying the read's end: a hot key
    // costs a map read per read, no write. A newer copy replaces the older one's entry. Never sent from here: a key
    // read again and again is renewed by the checks, at most once per its lead. Not once closed: the copy is not
    // extended then either, so that it does not outlive its row, which no renewal would extend. Extended before the
    // entry is added, so that a check taking the entry sees the read's end
    void extended(InternalKey<K> key, InternalValue<?> copy, long until, long duration) {
        if (closed) {
            return;
        }
        InternalValue.Extension extension = copy.extending();
        // before the entry is looked up as well: one found is sent later, and with this read's end then; the other way
        // round it could have been sent in between, without it (the audit's second round, 2026-12-25)
        copy.extend(until);
        Pending current = pending.get(key);
        Pending waiting = due.get(key);
        if ((current != null && current.extension() == extension && current.duration() >= duration)
                || (waiting != null && waiting.extension() == extension && waiting.duration() >= duration)) {
            return;
        }
        pending.merge(key, new Pending(extension, duration), InternalRenewals::newer);
        schedule();
    }

    // of two entries of a key: the newer copy's, or for one copy the longer duration (the larger lead)
    private static Pending newer(Pending old, Pending read) {
        return old.extension() == read.extension() && old.duration() >= read.duration() ? old : read;
    }

    // how long before its row's end a key is due: the margin, at most half the read's duration
    long lead(long duration) {
        return Math.min(margin, duration / 2);
    }

    void close() {
        closed = true;
        pending.clear();
        due.clear();
    }

    private void schedule() {
        if (!closed && scheduled.compareAndSet(false, true)) {
            host.schedule(this::check, BUCKET);
        }
    }

    // once a second while anything is pending: the keys due move on, and a call is started unless one is in flight;
    // the next check is scheduled here, whatever the call takes, so that the checks keep their rate
    private void check() {
        scheduled.set(false);
        if (closed) {
            return;
        }
        long now = host.now();
        pending.forEach((key, read) -> {
            if (read.extension().rowEnd() - lead(read.duration()) <= now && pending.remove(key, read)) {
                due.merge(key, read, InternalRenewals::newer);
            }
        });
        if (!due.isEmpty() && calling.compareAndSet(false, true)) {
            host.execute(this::call);
        }
        if (!pending.isEmpty()) {
            schedule();
        }
    }

    // the renewal calls, one at a time: the keys due go out in one batch, and those due meanwhile in the next, until
    // none is left
    private void call() {
        try {
            while (!closed && !due.isEmpty()) {
                renew(takeDue());
            }
        } finally {
            calling.set(false);
        }
        // due while the last call ended: started again here, not left for a check that may not come
        if (!closed && !due.isEmpty() && calling.compareAndSet(false, true)) {
            host.execute(this::call);
        }
    }

    // the keys due for the next call, taken out: at most a batch, those whose rows end first, so that a backlog delays
    // the keys with the most time left. A read whose extension lapsed already (the store too slow to renew it in time)
    // renews nothing, nor does a copy no store confirmed, nor one superseded by a newer copy here (the write carrying
    // the time, so its renewal would only be refused and confirmed by a read): taken, but left out
    private Map<InternalKey<K>, Pending> takeDue() {
        long now = host.now();
        List<Map.Entry<InternalKey<K>, Pending>> urgent = new ArrayList<>(due.entrySet());
        urgent.sort(Comparator.comparingLong(entry -> entry.getValue().extension().rowEnd()));
        Map<InternalKey<K>, Pending> taken = new LinkedHashMap<>();
        for (Map.Entry<InternalKey<K>, Pending> entry : urgent) {
            if (taken.size() == BATCH) {
                break;
            }
            Pending read = entry.getValue();
            if (due.remove(entry.getKey(), read) && read.extension().extendedUntil() > now
                    && read.extension().version() > InternalVersion.UNCONFIRMED
                    && !host.superseded(entry.getKey(), read.extension())) {
                taken.put(entry.getKey(), read);
            }
        }
        return taken;
    }

    @SuppressWarnings("java:S1181") // an Error must not lose the keys taken (see the catch)
    private void renew(Map<InternalKey<K>, Pending> renewing) {
        if (renewing.isEmpty()) {
            return;
        }
        long now = host.now();
        List<Touch> touches = new ArrayList<>();
        // each to the end its copy holds now, the latest read's
        Map<InternalKey<K>, Long> until = new LinkedHashMap<>();
        renewing.forEach((key, read) -> {
            long end = read.extension().extendedUntil();
            until.put(key, end);
            touches.add(new Touch(key.hash(), read.extension().version(), Duration.ofNanos(Math.max(0, end - now))));
        });
        int applied;
        try {
            applied = host.touch(touches);
        } catch (RuntimeException | Error e) {
            // a StoreException, or the store failing otherwise: tried again by a later check where another call can
            // still finish before the row's end (a failure that came fast: the guard open, a connection refused),
            // otherwise the copies cannot count on their renewal. An Error too, passed on afterwards: the keys taken
            // were otherwise lost, their rows ending unrenewed although read, early (found by
            // InternalBackgroundErrorTest)
            host.counted(0, 0, touches.size());
            long failedAt = host.now();
            renewing.forEach((key, read) -> {
                if (failedAt + longestCall < read.extension().rowEnd()) {
                    pending.merge(key, read, InternalRenewals::newer);
                    schedule();
                } else {
                    fellBack(key, read);
                }
            });
            if (e instanceof Error error) {
                throw error;
            }
            return;
        }
        host.counted(applied, touches.size() - applied, 0);
        if (applied == touches.size()) {
            renewing.forEach((key, read) -> {
                read.extension().renewed(requireNonNull(until.get(key)));
                host.renewed(key, read.extension());
            });
        } else {
            confirm(renewing, until);
        }
    }

    // some touches refused, and the store tells only how many: which ones is read. A row that counts at the copy's
    // version took its touch (a touch refuses only rows that do not); any other copy falls back to its row's time. A
    // refusal for a write elsewhere needs it least (the write's message replaces the copy), one for a row expired
    // already (a renewal landing late) most: no message reaches an instance without distribution, which would serve
    // the copy past its row's end. Read only where some were refused, which is rare; a read failing falls back too
    private void confirm(Map<InternalKey<K>, Pending> renewing, Map<InternalKey<K>, Long> until) {
        Map<String, Long> live;
        try {
            live = host.liveVersions(renewing.keySet().stream().map(InternalKey::hash).toList());
        } catch (RuntimeException e) {
            renewing.forEach(this::fellBack);
            return;
        }
        renewing.forEach((key, read) -> {
            Long version = live.get(key.hash());
            if (version != null && version == read.extension().version()) {
                read.extension().renewed(requireNonNull(until.get(key)));
                host.renewed(key, read.extension());
            } else {
                fellBack(key, read);
            }
        });
    }

    private void fellBack(InternalKey<K> key, Pending read) {
        read.extension().fallBack();
        host.fellBack(key, read.extension());
    }
}
