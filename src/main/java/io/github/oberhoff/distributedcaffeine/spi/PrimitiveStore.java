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
package io.github.oberhoff.distributedcaffeine.spi;

import com.google.errorprone.annotations.ForOverride;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * A {@link Store}, and a {@link ChangeScan} for the core to poll, built on a few primitives that nearly every store
 * offers (VISION.md, "Design study: portable store primitives", "Two levels"): a plain SQL database through JDBC, a
 * key-value or document store. An adapter implements the primitives (the abstract methods below, and for advancing
 * writes one of two pairs: {@link #advanceRow} with {@link #advanceControl}, or {@link #assignRow} with
 * {@link #assignControl} where the store can return a version its write computed) and has a distributed
 * cache; it may override any operation of {@link Store} with a native one later (a batch in one round
 * trip, say), one at a time. As built here: one primitive per key and operation, maintenance by scans of the cache's
 * rows without values. The {@link Store#CONTROL_HASH control row} is an ordinary row to the primitives; only
 * maintenance knows it, comparing the ages of one scan: a row at least as old as it is hidden (VISION.md,
 * "{@code invalidateAll} by the store's time, hidden on read").
 * Every primitive concerns the rows of the store's own cache only, and runs atomically per row.
 * <p>
 * The contract, checked through {@code StoreContractTest} and {@code ChangeScanContractTest} on the
 * implementation:
 * <ol>
 *     <li><b>Versions by the core:</b> every write stores the version it is given, and a row's version only grows:
 *     an advancing write applies only over a smaller one; conditions compare the stored version with the expected one
 *     for equality (no {@code +1}, no start value). <b>Or assigned, for advancing writes only:</b> a store that can
 *     return a version its write computed implements {@link #assignRow} and {@link #assignControl}, both, instead of
 *     {@link #advanceRow} and {@link #advanceControl}: each such write at the larger of the stored version plus one
 *     and the given one, never refused, the version returned in the same call. That saves the refusal, and its round
 *     trips, where another instance's clock runs ahead or two instances write a key at once.</li>
 *     <li><b>Write time by the store:</b> every write sets the row's write time on the store's clock; a read or a
 *     scan returns every row's age measured at one instant, so that the ages of one read or scan compare like the
 *     times of the writes.</li>
 *     <li><b>Announce time, for polling only:</b> every write sets the row's announce time to its write time, and
 *     an announcement ({@link #announceRow}) sets it alone, on the store's clock, nothing else of the row; the scan
 *     the core polls ({@link #scanRowsChangedWithin}) selects by it. A store keeps it apart from the write time (a
 *     column with an index of its own), which the control row's cut-off and the maximum age read.</li>
 *     <li><b>Own maximum age by the store:</b> a write of a value with a maximum age of its own keeps an expiry time
 *     on the store's clock, its write time plus it; every other write clears it. A read or a scan returns it as the
 *     duration from the row's write time ({@link Row#expiresAfter()}).</li>
 *     <li><b>Atomic per row:</b> a conditional write or delete decides and writes in one step: of concurrent ones on
 *     one version, one wins; of concurrent inserts of one id, one wins. A write that is not applied changes
 *     nothing.</li>
 *     <li><b>Visibility and durability:</b> a read, on any instance of the cache, reflects every write that was
 *     confirmed (returned to its writer) before the read began: its version, or a later one. A confirmed write is not
 *     lost later, unless in an event (a crash, a failover) that every subscription of the change feed sees as a loss
 *     or a gap.</li>
 *     <li><b>Bytes:</b> keys and values come back byte for byte.</li>
 *     <li><b>Failures:</b> a store reports a failure only as {@link StoreException}, classified (applied or not,
 *     retryable or not, a refusal of this call alone or not); a write applied in part reports its outcome unknown
 *     ({@link StoreException#afterPartlyApplied()}); a store does not retry, the core decides. Anything else it
 *     throws counts as a failure that is not retryable, with the outcome of a write unknown.</li>
 *     <li><b>Settings:</b> a store applies the {@link StoreSettings} it was created with: no operation waits longer
 *     than the timeout for the store.</li>
 * </ol>
 *
 * @author Andreas Oberhoff
 */
public abstract class PrimitiveStore implements Store, ChangeScan {

    // what applied answers for a write its condition refused: no version is negative
    private static final long REFUSED = -1;

    /**
     * Constructs the store, for a subclass that implements the primitives.
     */
    protected PrimitiveStore() {
    }

    // the primitives

    /**
     * Reads rows by hash, with their ages by the store's clock, all measured at one instant of the read.
     *
     * @param hashes the hashes
     * @return the rows found, by hash
     */
    @ForOverride
    protected abstract Map<String, Row> readRows(Collection<String> hashes);

    /**
     * Writes a row only if none exists or its version is smaller than the given one (the version only grows). To be
     * implemented, with {@link #advanceControl}, unless the store assigns ({@link #assignRow}); not called then.
     *
     * @param hash    the hash
     * @param key     the key, as written; {@code null} keeps the row's key (a tombstone), or stores none for a new row
     * @param value   the value, {@code null} unless the state is {@link State#VALUE}
     * @param state   the state
     * @param version the version the row gets
     * @param expiresAfter the value's own maximum age, {@code null} for none
     * @return whether it was written; {@code false} if the row has a version at least as large
     */
    @ForOverride
    protected boolean advanceRow(String hash, byte @Nullable [] key, byte @Nullable [] value, State state,
                                 long version, @Nullable Duration expiresAfter) {
        throw new UnsupportedOperationException("implement advanceRow, or assignRow for a store assigning versions");
    }

    /**
     * Writes the {@link Store#CONTROL_HASH control row} as {@link #advanceRow} writes a value, but backdated: with the
     * write time the later of the row's current one and the last instant of the store's resolution before
     * {@code before}, a new row with that instant ({@link Store#writeControl}). To be implemented with
     * {@link #advanceRow}, unless the store assigns ({@link #assignControl}).
     *
     * @param key     the key, as written
     * @param value   the value
     * @param version the version the row gets
     * @param before  the earliest write time that stays visible
     * @return whether it was written; {@code false} if the row has a version at least as large
     */
    @ForOverride
    protected boolean advanceControl(byte[] key, byte[] value, long version, Instant before) {
        throw new UnsupportedOperationException("implement advanceControl, or assignControl for a store assigning "
                + "versions");
    }

    /**
     * Optional, for a store that can return a version its write computed: writes a row as {@link #advanceRow} does,
     * but whatever the version stored, at the larger of the stored version plus one and the given one (the given one
     * for a new row), and returns it, all in one atomic step. Never refused. Implemented together with
     * {@link #assignControl}. The default does not assign, and {@link #advanceRow} applies the write.
     *
     * @param hash         the hash
     * @param key          the key, as written; {@code null} keeps the row's key (a tombstone), or stores none for a new
     *                     row
     * @param value        the value, {@code null} unless the state is {@link State#VALUE}
     * @param state        the state
     * @param version      the version proposed
     * @param expiresAfter the value's own maximum age, {@code null} for none
     * @return the version the row got, or empty where the store does not assign
     */
    @ForOverride
    protected OptionalLong assignRow(String hash, byte @Nullable [] key, byte @Nullable [] value, State state,
                                     long version, @Nullable Duration expiresAfter) {
        return OptionalLong.empty();
    }

    /**
     * Optional, as {@link #assignRow}: writes the {@link Store#CONTROL_HASH control row} as {@link #advanceControl}
     * does, backdated, at the version {@link #assignRow} would choose, and returns it.
     *
     * @param key     the key, as written
     * @param value   the value
     * @param version the version proposed
     * @param before  the earliest write time that stays visible
     * @return the version the row got, or empty where the store does not assign
     */
    @ForOverride
    protected OptionalLong assignControl(byte[] key, byte[] value, long version, Instant before) {
        return OptionalLong.empty();
    }

    /**
     * Writes a row only if it still has the expected version.
     *
     * @param hash     the hash
     * @param expected the version it must still have
     * @param version  the version the row gets
     * @param key      the key, as written; {@code null} keeps the row's key
     * @param value    the value, {@code null} unless the state is {@link State#VALUE}
     * @param state    the state
     * @param expiresAfter the value's own maximum age, {@code null} for none
     * @return whether it was written: {@code false} if the row has another version or none
     */
    @ForOverride
    protected abstract boolean replaceRow(String hash, long expected, long version, byte @Nullable [] key,
                                          byte @Nullable [] value, State state, @Nullable Duration expiresAfter);

    /**
     * Writes a row only if none exists for the hash.
     *
     * @param hash    the hash
     * @param version the version the row gets
     * @param key     the key, as written; {@code null} stores none (a tombstone)
     * @param value   the value, {@code null} unless the state is {@link State#VALUE}
     * @param state   the state
     * @param expiresAfter the value's own maximum age, {@code null} for none
     * @return whether it was written: {@code false} if a row exists
     */
    @ForOverride
    protected abstract boolean insertRow(String hash, long version, byte @Nullable [] key, byte @Nullable [] value,
                                         State state, @Nullable Duration expiresAfter);

    /**
     * Renews a value row's expiry time, silently ({@link Store#touch}): only if the row still has the given version,
     * holds a value and is not past its expiry time, its expiry time becomes the later of its own and the store's time
     * now plus the duration; nothing else changes, not the write time either. A row without an expiry time keeps none.
     *
     * @param hash         the hash
     * @param version      the version it must still have
     * @param expiresAfter how long from now the value is valid at least
     * @return whether the condition held (the expiry time moved, or was later already, or there is none)
     */
    @ForOverride
    protected abstract boolean touchRow(String hash, long version, Duration expiresAfter);

    /**
     * Deletes a row only if it still has the given version.
     *
     * @param hash    the hash
     * @param version the version it must still have
     * @return whether it was deleted
     */
    @ForOverride
    protected abstract boolean deleteRow(String hash, long version);

    /**
     * Returns every row of the cache, without key and value, with their ages and own expiries measured at one instant
     * of the scan (maintenance).
     *
     * @return the rows
     */
    @ForOverride
    protected abstract List<Head> scanRows();

    /**
     * Returns the rows of the cache written or announced within the given duration before the scan (by their announce
     * time, on the store's clock), without key and value ({@link ChangeScan}), and the
     * {@link Store#CONTROL_HASH control row} whatever its times; rows changed earlier may be returned too.
     *
     * @param within how far back
     * @return the rows
     */
    @ForOverride
    protected abstract List<Head> scanRowsChangedWithin(Duration within);

    /**
     * Sets a row's announce time to now, on the store's clock, and nothing else: not its state, value, version, write
     * time nor expiry time ({@link ChangeScan#announce}). A missing row is left missing.
     *
     * @param hash the hash
     */
    @ForOverride
    protected abstract void announceRow(String hash);

    // reads: every row as it is; which ones the control row hides is the core's to decide

    @Override
    @SuppressWarnings("java:S4449") // the value is a nullable array (byte @Nullable []), which Sonar does not read
    public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
        Map<String, Row> found = readRows(hashes);
        Map<String, Row> result = new LinkedHashMap<>();
        for (String hash : hashes) {
            Row row = found.get(hash);
            if (row == null) {
                continue;
            }
            // a value too old to count: reported as expired, at its version, so that a write can be conditioned on it
            result.put(hash, row.state() != State.VALUE || live(row.age(), row.expiresAfter(), maxAge) ? row
                    : new Row(hash, row.key(), null, State.EXPIRED, row.version(), row.age()));
        }
        return result;
    }

    @Override
    public VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
        Map<String, Row> found = readRows(hashes);
        Map<String, Long> versions = new LinkedHashMap<>();
        Map<String, Duration> ages = new LinkedHashMap<>();
        for (String hash : hashes) {
            Row row = found.get(hash);
            if (row != null && row.state() == State.VALUE && live(row.age(), row.expiresAfter(), maxAge)) {
                versions.put(hash, row.version());
                ages.put(hash, row.age());
            }
        }
        return new VersionsResult(versions, ages);
    }

    // writes: one primitive per key, in the order of their hashes; a batch failing after a part was written has its
    // outcome unknown

    @Override
    public WriteResult write(Collection<Write> writes) {
        List<Write> ordered = new ArrayList<>(writes);
        ordered.sort(Comparator.comparing(Write::hash));
        Set<String> conflicts = new LinkedHashSet<>();
        Map<String, Long> assigned = new LinkedHashMap<>();
        for (int i = 0; i < ordered.size(); i++) {
            Write write = ordered.get(i);
            try {
                long version = applied(write);
                if (version == REFUSED) {
                    conflicts.add(write.hash());
                } else if (version != write.version()) {
                    assigned.put(write.hash(), version);
                }
            } catch (StoreException e) {
                throw i == 0 ? e : e.afterPartlyApplied();
            }
        }
        return new WriteResult(conflicts, assigned);
    }

    // one primitive per touch, as write loops; a touch is silent and idempotent, so a failure part way needs nothing
    // reported beyond the failure: the core renews again or lets the copies fall back to their rows' time
    @Override
    public int touch(Collection<Touch> touches) {
        int applied = 0;
        for (Touch touch : touches) {
            if (touchRow(touch.hash(), touch.version(), touch.expiresAfter())) {
                applied++;
            }
        }
        return applied;
    }

    // one primitive per row, as touch loops; idempotent, so a failure part way needs nothing reported beyond it
    @Override
    public void announce(Collection<String> hashes) {
        hashes.forEach(this::announceRow);
    }

    @Override
    public WriteResult writeControl(Write control, Instant before) {
        if (!CONTROL_HASH.equals(control.hash()) || !control.isAdvance() || control.isTombstone()) {
            throw new IllegalArgumentException("control must be an advancing value write of the control row");
        }
        byte[] key = requireNonNull(control.key());
        byte[] value = requireNonNull(control.value());
        requireNonNull(before, "before cannot be null");
        OptionalLong assigned = assignControl(key, value, control.version(), before);
        if (assigned.isPresent()) {
            return assigned.getAsLong() == control.version() ? WriteResult.allApplied()
                    : new WriteResult(Set.of(), Map.of(CONTROL_HASH, assigned.getAsLong()));
        }
        boolean applied = advanceControl(key, value, control.version(), before);
        return WriteResult.refused(applied ? Set.of() : Set.of(CONTROL_HASH));
    }

    // one write by the primitive of its condition: the version applied, REFUSED where its condition refused it. An
    // advance assigned where the store assigns, else applied over a smaller version
    private long applied(Write write) {
        State state = write.isTombstone() ? State.TOMBSTONE : State.VALUE;
        boolean applied;
        if (write.isAdvance()) {
            OptionalLong assigned = assignRow(write.hash(), write.key(), write.value(), state, write.version(),
                    write.expiresAfter());
            if (assigned.isPresent()) {
                return assigned.getAsLong();
            }
            applied = advanceRow(write.hash(), write.key(), write.value(), state, write.version(),
                    write.expiresAfter());
        } else if (write.expectsMissing()) {
            applied = insertRow(write.hash(), write.version(), write.key(), write.value(), state,
                    write.expiresAfter());
        } else {
            applied = replaceRow(write.hash(), write.expected(), write.version(), write.key(), write.value(), state,
                    write.expiresAfter());
        }
        return applied ? write.version() : REFUSED;
    }

    // maintenance: one scan each, so that every age compares with the control row's; every change conditional on the
    // version scanned, so instances running it at once change each row once. Reserved rows are never touched. The
    // limit is not kept: every change here is a primitive of its own already (no statement grows with the cache), and
    // stopping at it would scan every row again for each batch. A primitive failing after others changed rows fails
    // the call with its outcome unknown, as write does: reported as not applied, the rows expired before were
    // announced by nobody where their commit came late (the audit by bug class, 2026-12-14, candidate C: "a rewrite of
    // unknown outcome reported as none")

    @Override
    public int expire(Duration maxAge, long version, int limit) {
        List<Head> heads = scanRows();
        Duration cutoff = cutoff(heads);
        int expired = 0;
        try {
            for (Head head : heads) {
                if (head.state() == State.VALUE && maintained(head) && !hidden(head, cutoff)
                        && !live(head.age(), head.expiresAfter(), maxAge) && head.version() < version
                        && replaceRow(head.hash(), head.version(), version, null, null, State.EXPIRED, null)) {
                    expired++;
                }
            }
        } catch (StoreException e) {
            throw expired == 0 ? e : e.afterPartlyApplied();
        }
        return expired;
    }

    // keeps the newest maxSize values not hidden (ties by id); the rows beyond that rank are the same for every
    // instance pruning at once; of those, the ones younger than the minimum age stay
    @Override
    public int pruneToSize(long maxSize, Duration minAge, int limit) {
        List<Head> heads = scanRows();
        Duration cutoff = cutoff(heads);
        List<Head> values = heads.stream()
                .filter(head -> head.state() == State.VALUE && maintained(head) && !hidden(head, cutoff))
                .sorted(Comparator.comparing(Head::age).thenComparing(Head::hash)).toList();
        int pruned = 0;
        try {
            for (int i = (int) Math.min(Integer.MAX_VALUE, maxSize); i < values.size(); i++) {
                if (younger(values.get(i).age(), minAge)) {
                    continue;
                }
                if (deleteRow(values.get(i).hash(), values.get(i).version())) {
                    pruned++;
                }
            }
        } catch (StoreException e) {
            throw pruned == 0 ? e : e.afterPartlyApplied();
        }
        return pruned;
    }

    // rows hidden by the control row go at once, without a grace period: they count as missing already
    @Override
    public int pruneTombstones(Duration retention, int limit) {
        List<Head> heads = scanRows();
        Duration cutoff = cutoff(heads);
        int pruned = 0;
        try {
            for (Head head : heads) {
                boolean doomed = hidden(head, cutoff)
                        || (head.state() != State.VALUE && !younger(head.age(), retention));
                if (maintained(head) && doomed && deleteRow(head.hash(), head.version())) {
                    pruned++;
                }
            }
        } catch (StoreException e) {
            throw pruned == 0 ? e : e.afterPartlyApplied();
        }
        return pruned;
    }

    // the scan of all value rows, by hash: the hashes from the heads, then the rows with the control row in one read,
    // so that their ages compare (contract point 2); a row changed between the two is judged as read

    @Override
    public ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        List<String> hashes = new ArrayList<>(scanValueHashesAfter(after, limit + 1));
        // one more than the limit tells whether another page follows, without a call that finds nothing
        String next = null;
        if (hashes.size() > limit) {
            hashes = hashes.subList(0, limit);
            next = hashes.get(limit - 1);
        }
        List<String> withControl = new ArrayList<>(hashes);
        withControl.add(CONTROL_HASH);
        Map<String, Row> read = read(withControl, maxAge);
        List<Row> rows = new ArrayList<>(hashes.size());
        for (String hash : hashes) {
            Row row = read.get(hash);
            if (row != null && row.state() == State.VALUE) {
                rows.add(row);
            }
        }
        return new ScanPage(rows, read.get(CONTROL_HASH), next);
    }

    // the count from the heads, every row's at one instant, judged as maintenance judges them: an adapter with an
    // index by write time overrides it with a count in the store

    @Override
    public long countValues(Duration maxAge) {
        List<Head> heads = scanRows();
        Duration cutoff = cutoff(heads);
        return heads.stream().filter(head -> head.state() == State.VALUE && maintained(head) && !hidden(head, cutoff)
                && live(head.age(), head.expiresAfter(), maxAge)).count();
    }

    /**
     * Returns the hashes of value rows after the given one, in the hashes' natural order, at most the given number;
     * reserved rows are left out. As built here from {@link #scanRows()}, every row's head on every page: an adapter
     * with an index by hash overrides it with a range read.
     *
     * @param after the hash the previous page ended with, or {@code null} for the first page
     * @param limit how many hashes to return at most
     * @return the hashes, in order
     */
    @ForOverride
    protected List<String> scanValueHashesAfter(@Nullable String after, int limit) {
        return scanRows().stream()
                .filter(head -> head.state() == State.VALUE && maintained(head)
                        && (after == null || head.hash().compareTo(after) > 0))
                .map(Head::hash)
                .sorted()
                .limit(limit)
                .toList();
    }

    // the scan the core polls: every row, reserved ones included (the control row's change is invalidateAll's)

    @Override
    public List<Change> changedWithin(Duration within) {
        return changes(scanRowsChangedWithin(within));
    }

    /**
     * Returns the changes the given rows announce, as {@link #changedWithin(Duration)} reports them: a value row as
     * written, a tombstone as invalidated, an expired row as expired, each at its version. For an adapter scanning
     * several caches at once ({@link ChangeScan#changedWithin(Map)}).
     *
     * @param heads the rows
     * @return their changes, in the same order
     */
    protected static List<Change> changes(List<Head> heads) {
        return heads.stream().map(head -> new Change(switch (head.state()) {
            case VALUE -> Change.Kind.WRITTEN;
            case TOMBSTONE -> Change.Kind.INVALIDATED;
            case EXPIRED -> Change.Kind.EXPIRED;
        }, head.hash(), head.version())).toList();
    }

    // helpers

    // the control row's age in the scan, null if there is none (no invalidateAll yet)
    private static @Nullable Duration cutoff(List<Head> heads) {
        for (Head head : heads) {
            if (CONTROL_HASH.equals(head.hash())) {
                return head.age();
            }
        }
        return null;
    }

    // written at or before the control row: at least as old as it, by the same scan's clock
    private static boolean hidden(Head head, @Nullable Duration cutoff) {
        return cutoff != null && maintained(head) && head.age().compareTo(cutoff) >= 0;
    }

    // an ordinary row: maintenance leaves reserved rows ('#') alone
    private static boolean maintained(Head head) {
        return !head.hash().startsWith("#");
    }

    private static boolean younger(Duration age, Duration maxAge) {
        return age.compareTo(maxAge) < 0;
    }

    // a value that counts: younger than the maximum age and its own expiry, if it has one
    private static boolean live(Duration age, @Nullable Duration expiresAfter, Duration maxAge) {
        return younger(age, maxAge) && (expiresAfter == null || younger(age, expiresAfter));
    }

    /**
     * A row as a scan of {@link PrimitiveStore} returns it: without key and value.
     *
     * @param hash    the hash of the row's key, or a reserved one of the library's own rows
     * @param state   the state of the row
     * @param version the version of the row's last write
     * @param age     how long ago the row was written, by the store's clock at the scan
     * @param expiresAfter the row's own maximum age, counted from its write like the age; {@code null} for none
     */
    public record Head(String hash, State state, long version, Duration age, @Nullable Duration expiresAfter) {

        /**
         * Constructs a Head, checking its components.
         *
         * @param hash    the hash of the row's key, or a reserved one of the library's own rows
         * @param state   the state of the row
         * @param version the version of the row's last write
         * @param age     how long ago the row was written, by the store's clock at the scan
         * @param expiresAfter the row's own maximum age, counted from its write like the age; {@code null} for none
         */
        public Head {
            requireNonNull(hash, "hash cannot be null");
            requireNonNull(state, "state cannot be null");
            requireNonNull(age, "age cannot be null");
        }
    }
}
