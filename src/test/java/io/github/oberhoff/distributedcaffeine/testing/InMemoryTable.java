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
package io.github.oberhoff.distributedcaffeine.testing;

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * One cache's rows and subscriptions. Every operation holds the table's monitor, so writes are serialized per table and
 * their messages are queued in commit order. The control row (Store#CONTROL_HASH) is an ordinary row here, as in any
 * store; only maintenance knows it: reserved rows ('#') are never expired or pruned, and the rows it hides (written at
 * or before it) are neither expired nor counted for the size, but deleted with the old tombstones.
 *
 * @author Andreas Oberhoff
 */
final class InMemoryTable {

    private static final byte[] NO_KEY = new byte[0];
    // the shared row of the core's maintenance (InternalCore#MAINTENANCE_HASH). Injected failures spare its reads and
    // writes: read and written every few milliseconds by a short maintenance interval, it would take each failure meant
    // for the calls under test, and hide it, as the core maintains without the row then. So do the heartbeat's reads,
    // which come at times of their own
    private static final String MAINTENANCE = "#maintenance";
    // the core's version format (InternalVersion): milliseconds since 2020 above 20 bits of counter and node
    private static final long CORE_EPOCH_MILLIS = 1_577_836_800_000L;
    private static final int CORE_TIME_SHIFT = 20;
    // how far ahead of the store's time an assigning store takes a proposal (MongoStore, InternalVersion)
    private static final long PROPOSAL_AHEAD_MILLIS = 60_000;

    private final InMemoryDatabase database;
    private final String name;
    private final Map<String, StoredRow> rows = new HashMap<>();
    // the rows' locks, as a database's row locks (InMemoryDatabase#setCommitDelay); taken outside the monitor only
    private final Map<String, ReentrantLock> rowLocks = new ConcurrentHashMap<>();
    // the latest own expiry time of a row that held a value, by hash and value, kept past the row (pastOwnEndMicros)
    private final Map<String, Long> ownEnds = new HashMap<>();
    // writes that replaced a value still live by its own time and moved its own end later (takeLaterEnds): an update
    // ending later than the value it replaced, which an expiry keeping the time on updates (DistributedExpiry#creating)
    // never writes; each as {its own end before, after, the write time before, after, the control row's write time or
    // -1}, by hash, until taken
    private final List<Map.Entry<String, long[]>> laterEnds = new ArrayList<>();
    // by hash, how far the store's clock was behind the steady one when the row's own end was set (noteLaterEnd)
    private final Map<String, Long> behindAtEnd = new HashMap<>();
    // two clocks right to the millisecond may differ by this much on whether a value has ended
    private static final long CLOCK_RESOLUTION_MICROS = 2_000;
    // an own time this long or longer ends practically never (Write#MAX_EXPIRY, kept less a read's age by an update, or
    // a row written without one, as InternalPropertyTest's version fault does): no later end extends it
    private static final long NEVER_MICROS = Write.MAX_EXPIRY.toNanos() / 1_000 / 2;
    // every change of a row in the last seconds, oldest first, for a failover to undo (InMemoryDatabase#failover)
    private final Deque<Undo> journal = new ArrayDeque<>();
    private static final long JOURNAL_NANOS = 30_000_000_000L;
    private final List<InMemoryDelivery> deliveries = new CopyOnWriteArrayList<>();

    String name() {
        return name;
    }

    InMemoryTable(InMemoryDatabase database, String name) {
        this.database = database;
        this.name = name;
    }

    InMemoryDatabase database() {
        return database;
    }

    @SuppressWarnings("ArrayRecordComponent") // never compared or hashed, only held by hash
    // expiresAtMicros: the value's own expiry time (Write#expiresAfter), on the store's clock; null for none.
    // announceMicros: when the row last counts as changed for the scans (ChangeScan#announce), its write time unless
    // announced since
    private record StoredRow(byte[] key, byte @Nullable [] value, State state, long version, long writeTimeMicros,
                             @Nullable Long expiresAtMicros, long announceMicros) {

        StoredRow(byte[] key, byte @Nullable [] value, State state, long version, long writeTimeMicros) {
            this(key, value, state, version, writeTimeMicros, null);
        }

        StoredRow(byte[] key, byte @Nullable [] value, State state, long version, long writeTimeMicros,
                  @Nullable Long expiresAtMicros) {
            this(key, value, state, version, writeTimeMicros, expiresAtMicros, writeTimeMicros);
        }

        // the same row, announced at the given time
        StoredRow announcedAt(long micros) {
            return new StoredRow(key, value, state, version, writeTimeMicros, expiresAtMicros, micros);
        }

        // a value that counts at the given time: younger than the maximum age and its own expiry time
        boolean live(Duration maxAge, long nowMicros) {
            return state == State.VALUE && younger(this, maxAge, nowMicros)
                    && (expiresAtMicros == null || nowMicros < expiresAtMicros);
        }

        @Nullable Duration expiresAfter() {
            // at most MAX_EXPIRY, as the adapters read it back: a touch to it keeps a later expiry time than its write,
            // which in nanoseconds overflowed and read back long expired (found by contract7, 2026-12-23)
            if (expiresAtMicros == null) {
                return null;
            }
            long micros = expiresAtMicros - writeTimeMicros;
            return micros >= Write.MAX_EXPIRY.toNanos() / 1_000 ? Write.MAX_EXPIRY : Duration.ofNanos(micros * 1_000);
        }
    }

    // a row as it was before a change (null: missing), and when the change happened
    // writer: the connection that made the change (InMemoryDatabase#connection), null for the store's own
    private record Undo(long nanoTime, String hash, @Nullable StoredRow previous, @Nullable Object writer) {
    }

    // reads: every age of one read measured at the same instant; the rows at that instant too (one snapshot), or
    // each as it is when it is read (StoreProfile#snapshotReads, MongoDB's $in), the step between rows run outside
    // the monitor, where a write committed then is seen by the rest of the read

    Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
        Map<String, Row> result = new LinkedHashMap<>();
        reading(hashes, (hash, row, now) -> {
            Row read = asRead(hash, row, maxAge, now);
            if (read != null) {
                result.put(hash, read);
            }
        });
        return result;
    }

    VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
        Map<String, Long> versions = new LinkedHashMap<>();
        Map<String, Duration> ages = new LinkedHashMap<>();
        reading(hashes, (hash, row, now) -> {
            if (row != null && row.live(maxAge, now)) {
                versions.put(hash, row.version);
                ages.put(hash, age(row, now));
            }
        });
        return new VersionsResult(versions, ages);
    }

    // a page of the scan (Store#scan), by hash as the SQL stores page: the hashes of the live value rows after the
    // cursor, one more than the limit to tell whether another page follows, then those rows and the control row as one
    // read takes them (its faults, and on a profile without snapshot reads its steps between rows, included)
    ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        List<String> hashes;
        synchronized (this) {
            checkUp();
            checkRead();
            long now = database.nowMicros();
            hashes = rows.entrySet().stream()
                    .filter(entry -> !entry.getKey().startsWith("#") && entry.getValue().live(maxAge, now)
                            && (after == null || entry.getKey().compareTo(after) > 0))
                    .map(Map.Entry::getKey).sorted().limit(limit + 1L).toList();
        }
        String next = null;
        if (hashes.size() > limit) {
            hashes = hashes.subList(0, limit);
            next = hashes.get(limit - 1);
        }
        List<String> withControl = new ArrayList<>(hashes);
        withControl.add(Store.CONTROL_HASH);
        Map<String, Row> read = read(withControl, maxAge);
        List<Row> page = new ArrayList<>(hashes.size());
        for (String hash : hashes) {
            Row row = read.get(hash);
            if (row != null && row.state() == State.VALUE) {
                page.add(row);
            }
        }
        return new ScanPage(page, read.get(Store.CONTROL_HASH), next);
    }

    // the count of values (Store#countValues), exact: every live value row written after the control row, as a read
    // of each would show it
    synchronized long countValues(Duration maxAge) {
        checkUp();
        checkRead();
        long now = database.nowMicros();
        StoredRow control = rows.get(Store.CONTROL_HASH);
        return rows.entrySet().stream()
                .filter(entry -> !entry.getKey().startsWith("#") && entry.getValue().live(maxAge, now)
                        && (control == null || entry.getValue().writeTimeMicros > control.writeTimeMicros))
                .count();
    }

    // how long ago, on the store's clock, the latest row of the hash holding this value passed its own expiry time
    // (negative: still ahead): the row now, or one replaced, expired, removed or undone since (ownEnds); null where no
    // row held it with an expiry time of its own, or the row now holds it without one. The latest of them, so that a
    // copy of any is judged by the longest: never a false "late". For tests checking that no copy outlives its row
    synchronized @Nullable Long pastOwnEndMicros(String hash, byte[] value) {
        StoredRow row = rows.get(hash);
        Long end = ownEnds.get(ownEndKey(hash, value));
        if (row != null && row.state() == State.VALUE && Arrays.equals(row.value(), value)) {
            if (row.expiresAtMicros() == null) {
                return null;
            }
            end = end == null ? row.expiresAtMicros() : Math.max(end, row.expiresAtMicros());
        }
        return end == null ? null : database.nowMicros() - end;
    }

    // a value written over a row that still holds a value live by its own time (not past it, not hidden by an
    // invalidateAll; a maximum age for all is not known here, and the variant checked sets none): an update, noted
    // where it ends later than the value it replaced, none counting as unbounded. Live by the steady clock too, which
    // the instances count by: a value ended there is rightly created anew, also where the store's clock, set back by
    // a failover since, still takes it for live
    private void noteLaterEnd(String hash, @Nullable StoredRow replaced, @Nullable Long end, long writeTime) {
        if (replaced != null && replaced.state == State.VALUE && replaced.expiresAtMicros != null && !hidden(replaced)
                && replaced.expiresAtMicros - replaced.writeTimeMicros < NEVER_MICROS
                && writeTime < replaced.expiresAtMicros
                && writeTime + database.behindMicros() < replaced.expiresAtMicros - CLOCK_RESOLUTION_MICROS
                        + behindAtEnd.getOrDefault(hash, 0L)
                && (end == null || end > replaced.expiresAtMicros)) {
            StoredRow control = rows.get(Store.CONTROL_HASH);
            laterEnds.add(Map.entry(hash, new long[] {replaced.expiresAtMicros, end == null ? Long.MAX_VALUE : end,
                    replaced.writeTimeMicros, writeTime, control == null ? -1 : control.writeTimeMicros}));
        }
    }

    // the updates noted since the last call that ended later than the value they replaced by more than the tolerance,
    // described; the notes cleared
    synchronized List<String> takeLaterEnds(long toleranceMicros) {
        List<String> found = new ArrayList<>();
        for (Map.Entry<String, long[]> noted : laterEnds) {
            long[] ends = noted.getValue();
            if (ends[1] - ends[0] > toleranceMicros) {
                found.add(noted.getKey() + ": an update ended at " + ends[1] + " µs, the value it replaced at "
                        + ends[0] + " µs (written at " + ends[3] + " and " + ends[2] + " µs, the control row at "
                        + ends[4] + " µs)");
            }
        }
        laterEnds.clear();
        return found;
    }

    // a value row about to be replaced (by a write, a renewal, an expiry, a removal, an undo): its own end kept for
    // pastOwnEndMicros, as an expiry drops the value and the time
    private void remember(String hash, @Nullable StoredRow replaced) {
        if (replaced != null && replaced.state() == State.VALUE && replaced.value() != null
                && replaced.expiresAtMicros() != null) {
            ownEnds.merge(ownEndKey(hash, replaced.value()), replaced.expiresAtMicros(), Math::max);
        }
    }

    private static String ownEndKey(String hash, byte[] value) {
        return hash + ':' + java.util.HexFormat.of().formatHex(value);
    }

    // the store's time (Store#time), as a read takes it: failed by the faults of reads
    synchronized Instant time() {
        checkUp();
        checkRead();
        return Instant.EPOCH.plus(database.nowMicros(), ChronoUnit.MICROS);
    }

    private interface RowReader {
        void accept(String hash, @Nullable StoredRow row, long nowMicros);
    }

    private void reading(Collection<String> hashes, RowReader reader) {
        long now;
        synchronized (this) {
            checkUp();
            if (!hashes.stream().allMatch(hash -> hash.equals(MAINTENANCE) || hash.equals(Store.HEARTBEAT_HASH))) {
                checkRead();
            }
            now = database.nowMicros();
            if (database.profile().snapshotReads()) {
                hashes.forEach(hash -> reader.accept(hash, visible(hash), now));
                return;
            }
        }
        boolean first = true;
        for (String hash : hashes) {
            Runnable step = database.faults.betweenRows;
            if (!first && step != null) {
                step.run();
            }
            first = false;
            StoredRow row;
            synchronized (this) {
                row = visible(hash);
            }
            reader.accept(hash, row, now);
        }
    }

    // the row as the current connection's read sees it: as it is, or, under a read lag (InMemoryDatabase#setReadLag),
    // without the changes of other connections younger than the lag, back to the reader's own latest change
    // under the table's monitor
    private @Nullable StoredRow visible(String hash) {
        StoredRow row = rows.get(hash);
        long lag = database.faults.readLagNanos;
        if (lag <= 0) {
            return row;
        }
        Object reader = InMemoryDatabase.CONNECTION.get();
        long since = database.nanoTime() - lag;
        for (Iterator<Undo> undos = journal.descendingIterator(); undos.hasNext(); ) {
            Undo undo = undos.next();
            if (undo.nanoTime < since) {
                break;
            }
            if (undo.hash.equals(hash)) {
                if (undo.writer != null && undo.writer.equals(reader)) {
                    break;
                }
                row = undo.previous;
            }
        }
        return row;
    }

    // writes

    // values and tombstones, each under its condition, at the version proposed or, where the profile assigns, at one
    // the store chooses (StoreProfile.Versioning)
    // locks the rows, in the order of their hashes, so that two writes of the same rows never wait for each other;
    // never while holding the monitor, which a write takes inside them. Returns the unlocking, in the same thread
    Runnable lockRows(Collection<String> hashes) {
        List<ReentrantLock> locks = new TreeSet<>(hashes).stream()
                .map(hash -> rowLocks.computeIfAbsent(hash, any -> new ReentrantLock())).toList();
        locks.forEach(ReentrantLock::lock);
        return () -> {
            for (int i = locks.size() - 1; i >= 0; i--) {
                locks.get(i).unlock();
            }
        };
    }

    synchronized WriteResult write(Collection<Write> writes) {
        return write(writes, null);
    }

    // the control row backdated (Store#writeControl): the last tick of the profile's clock before the given time, and
    // the row's own write time if later
    synchronized WriteResult writeControl(Write control, Instant before) {
        long micros = ChronoUnit.MICROS.between(Instant.EPOCH, before) - 1;
        long cutoff = database.profile().clock() == StoreProfile.Clock.MILLIS ? Math.floorDiv(micros, 1_000) * 1_000
                : micros;
        return write(List.of(control), cutoff);
    }

    // backdated: the write time of a backdated control row, else null (the clock's)
    private WriteResult write(Collection<Write> writes, @Nullable Long backdated) {
        boolean assigns = database.profile().assigns(writes.size());
        // conditional writes assigned too, unless only advances are (MariaDB, MySQL)
        boolean assignsConditions = assigns
                && database.profile().versioning() != StoreProfile.Versioning.ASSIGNING_ADVANCES;
        // a batch failing part way (InMemoryDatabase#failNextWritesPartly): where the store writes row by row, the
        // first half applies, the rest does not; otherwise nothing does
        boolean partly = writes.size() > 1 && database.faults.takePartialFailure();
        if (partly && database.profile().batch() == StoreProfile.Batch.ATOMIC) {
            checkUp();
            throw InMemoryDatabase.injected(
                    new StoreException("injected failure of an atomic batch, not committed", false));
        }
        int applying = partly ? writes.size() / 2 : writes.size();
        return committing(!writes.stream().allMatch(write -> write.hash().equals(MAINTENANCE)), () -> {
            Set<String> conflicts = new LinkedHashSet<>();
            Map<String, Long> assigned = new LinkedHashMap<>();
            List<Change> messages = new ArrayList<>();
            int index = 0;
            for (Write write : writes) {
                if (index++ == applying) {
                    return new Outcome<>(null, messages, new StoreException(
                            "injected failure of a batch written row by row", false).afterPartlyApplied());
                }
                StoredRow current = rows.get(write.hash());
                boolean matches;
                if (write.isAdvance()) {
                    // assigned: always above the stored version; proposed: the version only grows, applied over a
                    // smaller one or where no row is
                    matches = assigns || current == null || current.version < write.version();
                } else if (write.expectsMissing()) {
                    matches = current == null;
                } else {
                    matches = current != null && current.version == write.expected();
                }
                if (!matches) {
                    conflicts.add(write.hash());
                    if (current == null && !write.isAdvance() && !write.expectsMissing() && writes.size() > 1
                            && database.profile().tombstoneOnPurgedRow()) {
                        // the row was purged since it was read: the store's upsert of a batch inserts, and writes a
                        // tombstone so that no value from a failed condition is visible (MongoDB's bulk write, step
                        // 5; its single write does not upsert there)
                        store(write.hash(), NO_KEY, State.TOMBSTONE, write.version());
                        messages.add(new Change(Change.Kind.INVALIDATED, write.hash(), write.version()));
                    }
                    continue;
                }
                long version = (write.isAdvance() ? assigns : assignsConditions) ? assign(write.hash(), current, write.version())
                        : write.version();
                if (version != write.version()) {
                    assigned.put(write.hash(), version);
                }
                if (write.isTombstone()) {
                    store(write.hash(), current == null ? NO_KEY : current.key, State.TOMBSTONE, version);
                    messages.add(new Change(Change.Kind.INVALIDATED, write.hash(), version));
                } else if (backdated != null) {
                    long writeTime = current == null ? backdated : Math.max(current.writeTimeMicros, backdated);
                    journal(write.hash(), rows.put(write.hash(), new StoredRow(requireNonNull(write.key()),
                            write.value(), State.VALUE, version, writeTime)));
                    messages.add(new Change(Change.Kind.WRITTEN, write.hash(), version));
                } else {
                    long writeTime = database.nextWriteTime();
                    Long end = expiresAt(write, writeTime);
                    noteLaterEnd(write.hash(), current, end, writeTime);
                    behindAtEnd.put(write.hash(), database.behindMicros());
                    journal(write.hash(), rows.put(write.hash(), new StoredRow(requireNonNull(write.key()),
                            write.value(), State.VALUE, version, writeTime, end)));
                    messages.add(new Change(Change.Kind.WRITTEN, write.hash(), version));
                }
            }
            return new Outcome<>(new WriteResult(conflicts, assigned), messages, null);
        });
    }

    // the silent renewal (Store#touch): the expiry time moved to the later of its own and now plus the duration, where
    // the row still has the version and holds a value not past its expiry time; nothing else changes, nothing is
    // announced. A row without an expiry time keeps none. Atomic as a whole here, under the monitor
    synchronized int touch(Collection<Touch> touches) {
        return committing(() -> {
            long now = database.nowMicros();
            int applied = 0;
            for (Touch touch : touches) {
                StoredRow current = rows.get(touch.hash());
                if (current == null || current.version != touch.version() || current.state != State.VALUE
                        || (current.expiresAtMicros != null && now >= current.expiresAtMicros)) {
                    continue;
                }
                applied++;
                if (current.expiresAtMicros != null) {
                    long renewed = now + touch.expiresAfter().toNanos() / 1_000;
                    if (renewed > current.expiresAtMicros) {
                        behindAtEnd.put(touch.hash(), database.behindMicros());
                        journal(touch.hash(), rows.put(touch.hash(), new StoredRow(current.key, current.value,
                                current.state, current.version, current.writeTimeMicros, renewed,
                                current.announceMicros)));
                    }
                }
            }
            return new Outcome<>(applied, List.of(), null);
        });
    }

    // an announcement for the polls (ChangeScan#announce): each row found announced now, nothing else of it changed,
    // a missing one left missing. No message: a feed announces nothing. A commit for the polled stores all the same,
    // which are idle again only after two more scans (InMemoryDatabase#committed)
    synchronized void announce(Collection<String> hashes) {
        committing(() -> {
            long now = database.nextWriteTime();
            for (String hash : hashes) {
                StoredRow current = rows.get(hash);
                if (current != null) {
                    journal(hash, rows.put(hash, current.announcedAt(now)));
                }
            }
            return new Outcome<>(Boolean.TRUE, List.of(), null);
        });
        database.committed();
    }

    // the value's own expiry time (Write#expiresAfter): its write time plus its own maximum age, none without one
    private static @Nullable Long expiresAt(Write write, long writeTime) {
        Duration expiresAfter = write.expiresAfter();
        return expiresAfter == null ? null : writeTime + expiresAfter.toNanos() / 1_000;
    }

    // the version an assigning store chooses: its own domain (a new row at the sequence, which every write draws, an
    // existing one one above), or the core's (the largest of one above the stored version, the proposal, and the
    // store's time in the core's format, the floor; the proposal bounded to a minute ahead of it, so that no instance's
    // clock far ahead carries the key's versions with it). The heartbeat's row never in a domain of the store's own
    // (Store#HEARTBEAT_HASH)
    private long assign(String hash, @Nullable StoredRow current, long proposed) {
        if (database.profile().versioning() == StoreProfile.Versioning.ASSIGNING_ADVANCES
                || (database.profile().versioning() == StoreProfile.Versioning.ASSIGNING_OWN
                && Store.HEARTBEAT_HASH.equals(hash))) {
            return current == null ? proposed : Math.max(current.version + 1, proposed);
        }
        long sequence = database.nextSequence();
        if (database.profile().versioning() == StoreProfile.Versioning.ASSIGNING_OWN) {
            return current == null ? sequence : current.version + 1;
        }
        long floor = Math.max(0, database.nowMicros() / 1_000 - CORE_EPOCH_MILLIS) << CORE_TIME_SHIFT;
        long bounded = Math.min(proposed, floor + (PROPOSAL_AHEAD_MILLIS << CORE_TIME_SHIFT));
        return Math.max(current == null ? 0 : current.version + 1, Math.max(bounded, floor));
    }

    // maintenance: never a reserved row; rows the control row hides are neither expired nor counted

    // each at most the limit
    synchronized int expire(Duration maxAge, long version, int limit) {
        return committing(() -> {
            long now = database.nowMicros();
            List<Change> messages = new ArrayList<>();
            for (String hash : List.copyOf(rows.keySet())) {
                if (messages.size() >= limit) {
                    break;
                }
                StoredRow current = rows.get(hash);
                // an assigning store assigns every expiry too, the given version a proposal (or nothing, in a domain
                // of the store's own); a conditional one expires only below it
                boolean assigning = database.profile().versioning() != StoreProfile.Versioning.CONDITIONAL
                        && database.profile().versioning() != StoreProfile.Versioning.ASSIGNING_ADVANCES;
                if (maintained(hash) && current.state == State.VALUE && !hidden(current)
                        && !current.live(maxAge, now) && (assigning || current.version < version)) {
                    long expired = assigning ? assign(hash, current, version) : version;
                    // the write time of the expiry: its grace period before pruning counts from now
                    store(hash, current.key, State.EXPIRED, expired);
                    messages.add(new Change(Change.Kind.EXPIRED, hash, expired));
                }
            }
            return new Outcome<>(messages.size(), messages, null);
        });
    }

    synchronized int pruneToSize(long maxSize, Duration minAge, int limit) {
        checkUp();
        long now = database.nowMicros();
        List<Map.Entry<String, StoredRow>> values = rows.entrySet().stream()
                .filter(entry -> maintained(entry.getKey()) && entry.getValue().state == State.VALUE
                        && !hidden(entry.getValue()))
                // oldest first; among equally old ones the higher hash goes first, so the lowest is kept
                .sorted(Comparator.<Map.Entry<String, StoredRow>>comparingLong(
                                entry -> entry.getValue().writeTimeMicros)
                        .thenComparing(Map.Entry::getKey, Comparator.reverseOrder()))
                .toList();
        // beyond the rank, but none younger than the minimum age
        int excess = (int) Math.max(0, values.size() - maxSize);
        int pruned = 0;
        for (int i = 0; i < excess && pruned < limit; i++) {
            if (!younger(values.get(i).getValue(), minAge, now)) {
                remove(values.get(i).getKey());
                pruned++;
            }
        }
        return pruned;
    }

    synchronized int pruneTombstones(Duration retention, int limit) {
        checkUp();
        long now = database.nowMicros();
        List<String> deleted = rows.entrySet().stream()
                .filter(entry -> maintained(entry.getKey()) && (hidden(entry.getValue())
                        || (entry.getValue().state != State.VALUE && !younger(entry.getValue(), retention, now))))
                .map(Map.Entry::getKey)
                .limit(limit)
                .toList();
        deleted.forEach(this::remove);
        return deleted.size();
    }

    // the changes written or announced within the window, by the store's clock: the latest state of each row, without
    // values. Not
    // failed by an injected read failure, which is meant for reads only (InMemoryDatabase#failNextReads): a poll every
    // few milliseconds would otherwise take it before the read a test aims it at
    synchronized List<Change> changedWithin(Duration within) {
        checkUp();
        if (database.faults.pollsFailing) {
            throw InMemoryDatabase.injected(new StoreException("injected: the polls fail", false));
        }
        long now = database.nowMicros();
        long micros = within.toNanos() / 1_000;
        List<Change> changes = new ArrayList<>();
        lagged().forEach((hash, row) -> {
            // the control row whatever its times (ChangeScan)
            Change.Kind kind = switch (row.state) {
                case VALUE -> Change.Kind.WRITTEN;
                case TOMBSTONE -> Change.Kind.INVALIDATED;
                case EXPIRED -> Change.Kind.EXPIRED;
            };
            // a change lost (InMemoryDatabase#dropNth): by no scan of the group reported
            if ((now - row.announceMicros <= micros || hash.equals(Store.CONTROL_HASH))
                    && !database.faults.takeDrop("scan " + hash + "@" + row.version + " " + kind, hash)) {
                changes.add(new Change(kind, hash, row.version));
            }
        });
        return changes;
    }

    // the rows as a scan sees them: as they are, or, under a scan lag (InMemoryDatabase#setScanLag), as they were
    // that long ago, the journal's later changes undone in a copy
    private Map<String, StoredRow> lagged() {
        long lag = database.faults.scanLagNanos;
        if (lag <= 0) {
            return rows;
        }
        long since = database.nanoTime() - lag;
        Map<String, StoredRow> view = new HashMap<>(rows);
        for (Iterator<Undo> undos = journal.descendingIterator(); undos.hasNext(); ) {
            Undo undo = undos.next();
            if (undo.nanoTime < since) {
                break;
            }
            if (undo.previous == null) {
                view.remove(undo.hash);
            } else {
                view.put(undo.hash, undo.previous);
            }
        }
        return view;
    }

    // faults: a failover undoing the changes since a time, an eviction

    // returns the rows undone, each with its value now (null where it is missing or no value)
    synchronized Map<String, byte @Nullable []> undoSince(long nanoTime) {
        Map<String, byte @Nullable []> undone = new HashMap<>();
        while (!journal.isEmpty() && journal.peekLast().nanoTime >= nanoTime) {
            Undo undo = journal.pollLast();
            remember(undo.hash, rows.get(undo.hash));
            if (undo.previous == null) {
                rows.remove(undo.hash);
            } else {
                rows.put(undo.hash, undo.previous);
            }
            StoredRow now = undo.previous;
            committed(undo.hash);
            undone.put(undo.hash, now != null && now.state == State.VALUE ? now.value : null);
        }
        deliveries.forEach(InMemoryDelivery::dropUndelivered);
        return undone;
    }

    synchronized void evict(String hash) {
        remove(hash);
    }

    // a value row's write lost in a failover and another value written at its very version: every subscription told
    // about the gap, then the later write announced, valid as long as the lost one was, as the same cache writing it
    // would have it; nothing where the row is no value (false)
    synchronized boolean reuseVersion(String hash, byte[] value) {
        StoredRow lost = rows.get(hash);
        if (lost == null || lost.state != State.VALUE) {
            return false;
        }
        deliveries.forEach(InMemoryDelivery::gap);
        long writeTime = database.nextWriteTime();
        Duration expiresAfter = lost.expiresAfter();
        journal(hash, rows.put(hash, new StoredRow(lost.key, value, State.VALUE, lost.version, writeTime,
                expiresAfter == null ? null : writeTime + expiresAfter.toNanos() / 1_000)));
        List<Change> messages = List.of(new Change(Change.Kind.WRITTEN, hash, lost.version));
        deliveries.forEach(delivery -> delivery.enqueue(messages));
        database.committed();
        return true;
    }

    // subscriptions

    synchronized InMemoryDelivery subscribe(ChangeListener listener) {
        checkUp();
        InMemoryDelivery delivery = new InMemoryDelivery(database, listener, deliveries::remove);
        deliveries.add(delivery);
        return delivery;
    }

    synchronized void gap() {
        deliveries.forEach(InMemoryDelivery::gap);
    }

    synchronized void dropUndelivered() {
        deliveries.forEach(InMemoryDelivery::dropUndelivered);
    }

    void interrupt() {
        deliveries.forEach(InMemoryDelivery::interrupt);
    }

    void resume(boolean deliverMissed) {
        deliveries.forEach(delivery -> delivery.allowResume(deliverMissed));
    }

    void wakeDeliveries() {
        deliveries.forEach(InMemoryDelivery::wake);
    }

    boolean isIdle() {
        return deliveries.stream().allMatch(InMemoryDelivery::isIdle);
    }

    // internals

    // what a write did: its result, or the failure it ended with after its messages' part applied
    private record Outcome<T>(@Nullable T result, List<Change> messages, @Nullable StoreException failure) {
    }

    // runs a write under the table's monitor (held by the caller), with the injected failures: before commit
    // nothing happens; after commit the write and its messages stand, and the failure is reported anyway
    private <T> T committing(Supplier<Outcome<T>> write) {
        return committing(true, write);
    }

    // faulty: whether an injected failure may meet the write
    private <T> T committing(boolean faulty, Supplier<Outcome<T>> write) {
        checkUp();
        Boolean failure = faulty ? database.faults.takeWriteFailure() : null;
        if (Boolean.FALSE.equals(failure)) {
            throw InMemoryDatabase.injected(new StoreException("injected failure, not committed", false));
        }
        Outcome<T> outcome = write.get();
        if (!outcome.messages.isEmpty()) {
            deliveries.forEach(delivery -> delivery.enqueue(outcome.messages));
            // not for the maintenance's shared row, which nobody waits for: written every few milliseconds by a short
            // maintenance interval, it would keep a polled store from ever being idle
            if (!outcome.messages.stream().allMatch(message -> message.hash().equals(MAINTENANCE))) {
                database.committed();
            }
        }
        if (Boolean.TRUE.equals(failure)) {
            throw InMemoryDatabase.injected(new StoreException("injected failure, outcome unknown", true));
        }
        if (outcome.failure != null) {
            throw outcome.failure;
        }
        return requireNonNull(outcome.result);
    }

    // a row without a value (a tombstone, an expired row) at the version as the core chose it: stored, never computed
    // here
    private void store(String hash, byte[] key, State state, long version) {
        journal(hash, rows.put(hash, new StoredRow(key, null, state, version, database.nextWriteTime())));
    }

    private void remove(String hash) {
        StoredRow removed = rows.remove(hash);
        if (removed != null) {
            journal(hash, removed);
        }
    }

    // what the tests alone need (InMemoryDatabase#forgetThePast)
    synchronized void forgetThePast() {
        journal.clear();
        ownEnds.clear();
        rows.entrySet().removeIf(row -> maintained(row.getKey()) && row.getValue().state == State.TOMBSTONE);
    }

    private void journal(String hash, @Nullable StoredRow previous) {
        committed(hash);
        remember(hash, previous);
        long now = database.nanoTime();
        journal.addLast(new Undo(now, hash, previous, InMemoryDatabase.CONNECTION.get()));
        while (!journal.isEmpty() && now - journal.peekFirst().nanoTime > JOURNAL_NANOS) {
            journal.pollFirst();
        }
    }

    // the row as it is now, told to the database's observer of commits (the specification's truth)
    private void committed(String hash) {
        StoredRow now = rows.get(hash);
        database.committed(name, hash, now == null ? null : now.state, now == null ? 0 : now.version,
                now == null ? null : now.value);
    }

    // an ordinary row: maintenance leaves reserved rows ('#') alone
    private static boolean maintained(String hash) {
        return !hash.startsWith("#");
    }

    // written at or before the control row: counted as missing by the core
    private boolean hidden(StoredRow row) {
        StoredRow control = rows.get(Store.CONTROL_HASH);
        return control != null && row.writeTimeMicros <= control.writeTimeMicros;
    }

    // negative for a row written after the read's instant (a read row by row, a wall clock stepping back): the ages of
    // one read compare as the write times do (Store#read)
    private static Duration age(StoredRow row, long nowMicros) {
        return Duration.ofNanos((nowMicros - row.writeTimeMicros) * 1_000);
    }

    private static boolean younger(StoredRow row, Duration maxAge, long nowMicros) {
        return nowMicros - row.writeTimeMicros < maxAge.toNanos() / 1_000;
    }

    // a value row at least as old as the maximum age reads as expired, without its value but with its version
    private static @Nullable Row asRead(String hash, @Nullable StoredRow row, Duration maxAge, long nowMicros) {
        if (row == null) {
            return null;
        }
        Duration age = age(row, nowMicros);
        if (row.state == State.VALUE && !row.live(maxAge, nowMicros)) {
            return new Row(hash, row.key, null, State.EXPIRED, row.version, age);
        }
        return new Row(hash, row.key, row.value, row.state, row.version, age, row.expiresAfter());
    }

    private void checkRead() {
        if (database.faults.takeReadFailure()) {
            throw InMemoryDatabase.injected(new StoreException("injected read failure", false));
        }
    }

    private void checkUp() {
        if (database.faults.down) {
            throw InMemoryDatabase.injected(new StoreException("injected: the store is down", false));
        }
    }
}
