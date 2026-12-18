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

import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Cells no test covers on purpose, each with its reason (a cell that cannot happen in the core, or one an adapter's
 * suite covers instead). One without a reason fails the catalog's test.
 *
 * @author Andreas Oberhoff
 */
final class Exclusions {

    private Exclusions() {
    }

    // a message before its write is visible to a read on another connection: the adapters read the primary's latest
    // committed state (VISION.md, area 2 of the assumption hunt), so it takes a store misconfigured against the
    // README. Its effect measured (InternalMessageFaultTest: the holder stale at most until the maximum age): bounded,
    // not strict, unlike a covered cell. Phase 4 decides (decided with the user 2026-12-18): its conformance tests
    // check each adapter on the real servers; an adapter showing it brings back the fix weighed, and the cells become
    // covered
    private static final String BEFORE_VISIBLE = "the adapters read the primary's latest committed state (VISION.md, "
            + "area 2); bounded, not strict: the holder stale at most until the maximum age "
            + "(InternalMessageFaultTest); phase 4 checks each adapter, and one showing it brings back the fix";

    static final Map<Cell, String> CELLS = Stream.of(Operation.READ, Operation.LOAD, Operation.BULK_LOAD,
                    Operation.REFRESH, Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL,
                    Operation.REFILL, Operation.ASYNC, Operation.APPLY_MESSAGE, Operation.HEARTBEAT, Operation.POLL)
            .collect(Collectors.toUnmodifiableMap(operation -> new Cell(operation, Seam.MESSAGE,
                    Fault.BEFORE_VISIBLE), operation -> BEFORE_VISIBLE));
}
