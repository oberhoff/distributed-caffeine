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

    // a message before its write is visible to a read on another connection: no adapter shows it on the real servers
    // (phase 4, checked 2026-12-18 on every topology of the matrix): a message received, its row read at once on the
    // store's other connections, by ChangeFeedContractTest#contract6_a_read_at_once_on_other_connections_reflects_the_
    // announced_write and ChangeScanContractTest#contract1_a_reported_row_is_visible_at_once_on_other_connections, and
    // across a failover by each adapter's failover test (a_message_is_visible_at_once_on_other_connections_across_a_
    // failover, JDBC's a_reported_row_is_visible_…). The core reads through the store whose feed delivered the
    // message, which MongoDB needs: its causal session follows the cluster time its feed delivered, and another
    // instance's store may still miss the write (VisibilityAcrossFailover). Only a store misconfigured against the
    // README shows it, and then bounded, not strict: the holder stale at most until the maximum age
    // (InternalMessageFaultTest)
    private static final String BEFORE_VISIBLE = "no adapter shows it on the real servers (phase 4: the feed's and "
            + "the scan's contracts and every adapter's failover test read a message's row at once); on a store "
            + "misconfigured against the README it is bounded, not strict: the holder stale at most until the maximum "
            + "age (InternalMessageFaultTest)";

    static final Map<Cell, String> CELLS = Stream.of(Operation.READ, Operation.LOAD, Operation.BULK_LOAD,
                    Operation.REFRESH, Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL,
                    Operation.REFILL, Operation.ASYNC, Operation.APPLY_MESSAGE, Operation.HEARTBEAT, Operation.POLL)
            .collect(Collectors.toUnmodifiableMap(operation -> new Cell(operation, Seam.MESSAGE,
                    Fault.BEFORE_VISIBLE), operation -> BEFORE_VISIBLE));
}
