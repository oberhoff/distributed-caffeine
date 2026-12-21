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
package io.github.oberhoff.distributedcaffeine.catalog;

import java.util.EnumSet;
import java.util.Set;

/**
 * What can go wrong at a seam, and which guarantees it may relax (VISION.md, "Specification", part 6): only these, and
 * only while it lasts or as far as it says.
 *
 * @author Andreas Oberhoff
 */
public enum Fault {
    /**
     * Nothing: normal operation.
     */
    NONE,
    /**
     * A call fails, its outcome known (not applied), retryable or not.
     */
    FAILS,
    /**
     * A write's outcome unknown: it may have applied; either result is allowed, and the instance assumes neither.
     */
    OUTCOME_UNKNOWN,
    /**
     * A call or a task slower than a window it has to fit (a poll's overlap, a timeout, a grace).
     */
    SLOWER_THAN_WINDOW,
    /**
     * An {@code Error} (the heap full for a moment) where a {@code RuntimeException} is expected.
     */
    ERROR,
    /**
     * An executor refusing a task (full, shut down, no thread left).
     */
    REFUSED,
    /**
     * A message lost without a gap reported.
     */
    LOST,
    /**
     * A message delivered twice.
     */
    DUPLICATED,
    /**
     * Messages delivered out of order (across keys, or late).
     */
    REORDERED,
    /**
     * A message delivered before its write is visible to a read on another connection.
     */
    BEFORE_VISIBLE,
    /**
     * A gap reported: messages may have been missed.
     */
    GAP,
    /**
     * Delivery lost until resumed (an interruption), with or without what was missed delivered on resuming.
     */
    LOSS,
    /**
     * The feed's history lost (an oplog rolled over, a stream trimmed past a reader).
     */
    HISTORY_LOST,
    /**
     * A row deleted without a tombstone (pruned to size, expired, evicted): its version lost, a later write may apply
     * below it. Size pruning keeps a held copy: convergence relaxed for a key with no row.
     */
    ROW_LOST,
    /**
     * A version reused for another value (a write lost and a later one at its very version).
     */
    VERSION_REUSED,
    /**
     * A failover losing acknowledged writes, told as a gap.
     */
    FAILOVER_LOSING_WRITES,
    /**
     * Two writable primaries: an instance's commands and reader on different ones until the split ends, its writes on
     * the old one lost then ("consistency, until the split ends").
     */
    SPLIT,
    /**
     * The store's clock stepping back or behind a cut-off written before (a failover onto it): a write stamped then
     * hidden, a miss, never a value its writer serves alone.
     */
    STORE_CLOCK_BEHIND,
    /**
     * The store's clock stepping forward beyond its allowance (an NTP step, or a failover onto a server ahead): a row
     * ending earlier on the real clock than its instances counted, a miss, never a copy served past its row's end.
     */
    STORE_CLOCK_AHEAD,
    /**
     * An instance's clock ahead of the store's or of the others' (up to a day, beyond the store's lead).
     */
    INSTANCE_CLOCK_AHEAD;

    /**
     * Returns the seams where it can happen.
     *
     * @return the seams
     */
    public Set<Seam> seams() {
        return switch (this) {
            case NONE -> Set.of(Seam.ANY);
            case FAILS, OUTCOME_UNKNOWN -> Set.of(Seam.STORE_CALL);
            case SLOWER_THAN_WINDOW -> Set.of(Seam.STORE_CALL, Seam.EXECUTOR_HOP);
            case ERROR -> Set.of(Seam.STORE_CALL, Seam.EXECUTOR_HOP, Seam.MESSAGE, Seam.CAFFEINE_CALLBACK);
            case REFUSED -> Set.of(Seam.EXECUTOR_HOP);
            case LOST, DUPLICATED, REORDERED, BEFORE_VISIBLE -> Set.of(Seam.MESSAGE);
            case GAP, LOSS, HISTORY_LOST -> Set.of(Seam.FEED);
            case ROW_LOST, VERSION_REUSED, FAILOVER_LOSING_WRITES, SPLIT -> Set.of(Seam.STORE_STATE);
            case STORE_CLOCK_BEHIND, STORE_CLOCK_AHEAD, INSTANCE_CLOCK_AHEAD -> Set.of(Seam.CLOCK);
        };
    }

    /**
     * Returns whether it may relax the guarantee.
     *
     * @param guarantee the guarantee
     * @return whether it may
     */
    public boolean relaxes(Guarantee guarantee) {
        return relaxed().contains(guarantee);
    }

    private Set<Guarantee> relaxed() {
        return switch (this) {
            case OUTCOME_UNKNOWN, VERSION_REUSED -> Set.of(Guarantee.ATOMIC_DECISION);
            case GAP -> Set.of(Guarantee.READ_YOUR_WRITES, Guarantee.MONOTONIC_READS);
            case ROW_LOST -> Set.of(Guarantee.CONVERGENCE, Guarantee.PRESENCE);
            case FAILOVER_LOSING_WRITES, STORE_CLOCK_BEHIND, STORE_CLOCK_AHEAD -> Set.of(Guarantee.PRESENCE);
            case SPLIT -> EnumSet.of(Guarantee.READ_YOUR_WRITES, Guarantee.MONOTONIC_READS,
                    Guarantee.ATOMIC_DECISION, Guarantee.CONVERGENCE, Guarantee.PRESENCE);
            case NONE, FAILS, SLOWER_THAN_WINDOW, ERROR, REFUSED, LOST, DUPLICATED, REORDERED, BEFORE_VISIBLE, LOSS,
                    HISTORY_LOST, INSTANCE_CLOCK_AHEAD -> Set.of();
        };
    }
}
