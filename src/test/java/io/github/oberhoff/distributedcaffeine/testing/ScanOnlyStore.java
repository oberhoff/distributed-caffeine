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
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.Store;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.Objects.requireNonNull;

/**
 * A store forwarding its storage and its change scan to another and offering no change feed, as an adapter for a
 * plain SQL or key-value store without notifications would: the core polls it (VISION.md, "The polling feed"). Counts
 * its scans, so that a test can wait for a poll that began after its last write.
 *
 * @author Andreas Oberhoff
 */
public class ScanOnlyStore extends StorageOnlyStore implements ChangeScan {

    private final ChangeScan scan;
    private final AtomicLong scans = new AtomicLong();

    public <S extends Store & ChangeScan> ScanOnlyStore(S delegate) {
        super(delegate);
        this.scan = delegate;
    }

    @Override
    public List<Change> changedWithin(Duration within) {
        beforeScan();
        return scanned(scan.changedWithin(within));
    }

    @Override
    public void announce(Collection<String> hashes) {
        scan.announce(hashes);
    }

    /**
     * What a scan of this store reports, alone or in its group's call: as found. A subclass may change it (a feed made
     * silent), in place of overriding the scan, which its group's call does not go through.
     *
     * @param changes the changes found
     * @return the changes reported
     */
    protected List<Change> scanned(List<Change> changes) {
        return changes;
    }

    /**
     * Called before each scan of this store, alone or in its group's call: counts it. A subclass may fail it.
     */
    protected void beforeScan() {
        scans.incrementAndGet();
    }

    // polled with the other stores of its delegate's group
    @Override
    public @Nullable Object scanGroup() {
        return scan.scanGroup();
    }

    // the group's call made by the delegates (one statement where the store has one), each scan counted first
    @Override
    public Map<ChangeScan, List<Change>> changedWithin(Map<ChangeScan, Duration> scans) {
        Map<ChangeScan, Duration> delegated = new LinkedHashMap<>();
        Map<ChangeScan, ScanOnlyStore> wrappers = new HashMap<>();
        Map<ChangeScan, List<Change>> changes = new LinkedHashMap<>();
        scans.forEach((member, within) -> {
            if (member instanceof ScanOnlyStore wrapper) {
                wrapper.beforeScan();
                delegated.put(wrapper.scan, within);
                wrappers.put(wrapper.scan, wrapper);
            } else {
                // another kind of scan: on its own, as ChangeScan says
                changes.put(member, member.changedWithin(within));
            }
        });
        scan.changedWithin(delegated).forEach((delegate, found) -> {
            ScanOnlyStore wrapper = requireNonNull(wrappers.get(delegate));
            changes.put(wrapper, wrapper.scanned(found));
        });
        return changes;
    }

    /**
     * Returns how many scans began so far.
     *
     * @return the number of scans
     */
    public long scans() {
        return scans.get();
    }
}
