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

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What a store without a change feed of its own offers so that the core can poll it (VISION.md, "The polling feed"):
 * the changes of its cache within a recent window. A store implementing {@link ChangeFeed} needs none; one
 * implementing neither supports only {@code DistributionMode.NONE}. The core polls every poll interval, reading back
 * an overlap further than its last poll (a write takes its time before it becomes visible), and turns a poll that
 * failed for longer than the grace period of tombstones into a loss; nothing of that is the store's. A write that may
 * have become visible later than the overlap (its call slower than it, or its outcome unknown) the core announces
 * again ({@link #announce}), so that the next polls report it: a store with a change feed of its own never needs
 * that, as nothing of this interface is called on it.
 * <p>
 * The contract, checked by {@code ChangeScanContractTest}:
 * <ol>
 *     <li><b>Within the window:</b> every row of the cache written or announced ({@link #announce}) within the given
 *     duration before the scan, by the store's clock, is reported with its latest version: a value row as
 *     {@link Change.Kind#WRITTEN}, a tombstone as {@link Change.Kind#INVALIDATED}, an expired row as
 *     {@link Change.Kind#EXPIRED}. Rows written earlier may be reported too. Reserved rows are reported like any
 *     other.</li>
 *     <li><b>The control row always:</b> the {@link Store#CONTROL_HASH control row} is reported by every scan,
 *     whatever its write time: {@link Store#writeControl} stamps it before every window (VISION.md, "Refill while
 *     serving").</li>
 *     <li><b>Announced, unchanged:</b> an announcement changes nothing of a row but the time it counts as changed for
 *     the scans: not its state, its value, its version nor its write time ({@link Row#age()}), so that a row the
 *     control row hides stays hidden and a value's own maximum age stays where it was. A row missing is not created.
 *     </li>
 *     <li><b>No deletes:</b> deleted rows report nothing ({@link Store#pruneToSize}, {@link Store#pruneTombstones}),
 *     as in a change feed.</li>
 *     <li><b>Own cache only:</b> the rows of the store's own cache, none of another cache's, also where several caches
 *     share a table or collection.</li>
 * </ol>
 * <p>
 * Several caches on one table may be polled in one call ({@link #scanGroup()}, {@link #changedWithin(Map)}): the core
 * then polls the caches of a group on one schedule, one call per interval, and hands each its own changes. Each gets
 * what it would get polled alone, by the same contract; only the calls change.
 *
 * @author Andreas Oberhoff
 */
public interface ChangeScan {

    /**
     * Returns the changes of the cache's rows written within the given duration before the scan, by the store's
     * clock: per row its latest state and version, without values.
     *
     * @param within how far back, by the store's clock
     * @return the changes, in no particular order
     * @throws StoreException if the store cannot be read now; the core polls again, and once a poll succeeds treats
     *                        changes as possibly missed (a gap: what the caches hold is checked against the store). A
     *                        store may fail a scan for that purpose alone, when it notices that writes may have been
     *                        lost (another server answering after a failover)
     */
    List<Change> changedWithin(Duration within);

    /**
     * Announces the given rows again: the scans from now on report each, at its state and version then, as one
     * written now (the contract above, "Announced, unchanged"). The core calls it, for polling only, for the rows of a
     * write that may have become visible too late for every poll; a row written again meanwhile is announced at its
     * newer state, which is as correct, and a missing one is skipped. A store keeps the time of the announcement apart
     * from the write time, as a column of its own with an index for the scans (the JDBC adapter's
     * {@code announce_time}), which exists for polling only.
     *
     * @param hashes the rows' hashes
     * @throws StoreException if the store cannot be written now: best effort, the rows then stay as unannounced as
     *                        they were
     */
    void announce(Collection<String> hashes);

    /**
     * Returns what the scans that one call can serve together have in common, such as the database and table they
     * read: scans returning equal groups are polled together through {@link #changedWithin(Map)}. The default,
     * {@code null}, polls this scan alone.
     *
     * @return the group, compared by {@code equals}, or {@code null} to be polled alone
     */
    default @Nullable Object scanGroup() {
        return null;
    }

    /**
     * Returns the changes of several scans of this one's group ({@link #scanGroup()}), each within its own duration, as
     * {@link #changedWithin(Duration)} of each would. A failure fails the call as a whole: the core treats it as a
     * failed poll of every scan in it. The default calls each scan in turn; a store that can read them together, in
     * one statement or command, overrides it, and scans any scan it cannot serve together on its own, through that
     * scan's {@link #changedWithin(Duration)}: a store wrapping one of its own passes its group on, so that wrappers of
     * one table are polled together, and is then handed to it as it is.
     *
     * @param scans the scans, this one among them, each with how far back, by the store's clock
     * @return per scan its changes, in no particular order
     * @throws StoreException as {@link #changedWithin(Duration)}, for the call as a whole
     */
    default Map<ChangeScan, List<Change>> changedWithin(Map<ChangeScan, Duration> scans) {
        Map<ChangeScan, List<Change>> changes = new LinkedHashMap<>();
        scans.forEach((scan, within) -> changes.put(scan, scan.changedWithin(within)));
        return changes;
    }
}
