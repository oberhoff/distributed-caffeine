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
 * The real stores the catalog's faults are checked on (VISION.md, "Phase 4, the work list", item 2), one per kind of
 * feed: the explorer injects a fault into its in-memory store, and a test on each real store shows the fault as that
 * store produces it ({@link Produces}), or a reason says why the store does not ({@code Exclusions.NOT_PRODUCED}).
 *
 * @author Andreas Oberhoff
 */
public enum RealStore {
    /**
     * Redis, Valkey, Dragonfly and Kvrocks: a stream read by the adapter.
     */
    REDIS,
    /**
     * MongoDB: a change stream.
     */
    MONGODB,
    /**
     * PostgreSQL: {@code LISTEN} and {@code NOTIFY}.
     */
    POSTGRESQL,
    /**
     * MariaDB and MySQL: no feed, the core's polls.
     */
    JDBC;

    /**
     * Returns the faults a store can produce: those at the store's call, its messages, its feed, its state and its
     * clock, as the core meets them. Not an {@code Error}, an executor's refusal or an instance's clock, which are the
     * instance's own.
     *
     * @return the faults
     */
    public static Set<Fault> faults() {
        Set<Fault> faults = EnumSet.noneOf(Fault.class);
        for (Fault fault : Fault.values()) {
            if (fault != Fault.NONE && fault != Fault.ERROR && fault != Fault.INSTANCE_CLOCK_AHEAD
                    && (fault.seams().contains(Seam.STORE_CALL) || fault.seams().contains(Seam.MESSAGE)
                    || fault.seams().contains(Seam.FEED) || fault.seams().contains(Seam.STORE_STATE)
                    || fault.seams().contains(Seam.CLOCK))) {
                faults.add(fault);
            }
        }
        return faults;
    }
}
