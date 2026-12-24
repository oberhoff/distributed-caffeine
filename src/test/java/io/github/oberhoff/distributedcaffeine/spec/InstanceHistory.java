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
package io.github.oberhoff.distributedcaffeine.spec;

import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Guarantee;
import org.jspecify.annotations.Nullable;

import java.util.HashMap;
import java.util.Map;

/**
 * What one instance has learned of each key and answered for it, against which its next answers are checked
 * (VISION.md, "Specification", part 2, answers from L1): **read your writes**, never a value committed before its own
 * last write of the key; **monotonic reads**, never a value committed before one it answered already. Both measured by
 * the store's commits ({@link Truth}), not by versions. A gap the instance was told of starts both anew: a failover
 * may have lost what it wrote or answered (part 6, the faults' relaxations), and the gap is how it is told. Not
 * thread-safe: for one thread driving the instances (the deterministic simulation).
 *
 * @author Andreas Oberhoff
 */
public final class InstanceHistory {

    private final String name;
    private final Map<String, Long> written = new HashMap<>();
    private final Map<String, Long> answered = new HashMap<>();
    private long gaps;
    private @Nullable Fault lasting;

    /**
     * Creates the history of one instance.
     *
     * @param name the instance's name, for the violations
     */
    public InstanceHistory(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }

    /**
     * Notes how many gaps the instance was told of so far: a new one starts the history anew.
     *
     * @param told the count
     */
    public void gaps(long told) {
        if (told != gaps && Fault.GAP.relaxes(Guarantee.READ_YOUR_WRITES)) {
            gaps = told;
            written.clear();
            answered.clear();
        }
    }

    /**
     * Notes a fault lasting from now on ({@code null}: none any more): the checks of the guarantees it relaxes are
     * suspended while it lasts (part 6; a split, two writable primaries, relaxes both: "consistency, until the split
     * ends", VISION.md, "Weighed and deferred"), and the history starts anew at either end, as what the instance wrote
     * on the old primary is lost when a split ends.
     *
     * @param fault the fault, {@code null} where it ended
     */
    public void lasting(@Nullable Fault fault) {
        lasting = fault;
        written.clear();
        answered.clear();
    }

    private boolean relaxed(Guarantee guarantee) {
        Fault fault = lasting;
        return fault != null && fault.relaxes(guarantee);
    }

    /**
     * Notes the instance's own write of the key, returned: the store's last commit of the row then.
     *
     * @param key    the key
     * @param commit the commit's number
     */
    public void wrote(String key, long commit) {
        if (relaxed(Guarantee.READ_YOUR_WRITES)) {
            return;
        }
        written.merge(key, commit, Math::max);
    }

    /**
     * Checks an answer of the instance for the key, a value committed by the given commit, and notes it.
     *
     * @param key    the key
     * @param commit the number of the commit that wrote the value answered
     * @return the violation, {@code null} where there is none
     */
    public @Nullable String answered(String key, long commit) {
        String violation = readFromStore(key, commit);
        answered.merge(key, commit, Math::max);
        return violation;
    }

    /**
     * Checks an answer read from the store past the instance's copies ({@code distributedPolicy().store()}), as
     * {@link #answered}, without noting it: it keeps nothing it reads (its contract), so the instance's own reads may
     * answer an older copy until the message of the newer value arrives.
     *
     * @param key    the key
     * @param commit the number of the commit that wrote the value read
     * @return the violation, {@code null} where there is none
     */
    public @Nullable String readFromStore(String key, long commit) {
        Long ownWrite = written.get(key);
        Long before = answered.get(key);
        if (ownWrite != null && commit < ownWrite && !relaxed(Guarantee.READ_YOUR_WRITES)) {
            return "read your writes: " + name + " answers for " + key + " a value of commit " + commit
                    + ", committed before its own write (commit " + ownWrite + ")";
        }
        if (before != null && commit < before && !relaxed(Guarantee.MONOTONIC_READS)) {
            return "monotonic reads: " + name + " answers for " + key + " a value of commit " + commit
                    + ", older than one it answered before (commit " + before + ")";
        }
        return null;
    }
}
