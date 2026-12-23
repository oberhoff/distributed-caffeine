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

    // the faults a real store does not produce (VISION.md, "Phase 4, the work list", item 2), each with its reason;
    // every other one a test makes it produce on the real server (Produces)
    private static final String SHARED_CLOCK = "the servers of a topology share the host's clock, so no failover "
            + "lands on a clock behind: shown on Redis, whose write script can be given a floor of its own "
            + "(RedisFailoverTests), the core's path the same for every store";
    private static final String CLOCK_AHEAD = "the servers of a topology share the host's clock, which no test may "
            + "step, so none lands on a clock ahead: every store reports a row's age and lifetime on its own clock, "
            + "and the core anchors them to the instance's alike, shown on the in-memory store stepping its clock "
            + "(InternalPropertyTest, InternalClockTest)";
    private static final String REUSED = "a version again only where a new primary's clock stands where the old "
            + "one's stood (versions carry the store's time), which a shared clock cannot show: shown on Redis "
            + "(RedisFailoverTests#a_later_write_at_the_very_version_of_a_write_the_failover_lost_replaces_it_"
            + "everywhere), the core's path the same for every store";
    private static final String VISIBLE = "checked, none shows it: ChangeFeedContractTest#contract6_a_read_at_once_"
            + "on_other_connections_reflects_the_announced_write, ChangeScanContractTest#contract1_a_reported_row_is_"
            + "visible_at_once_on_other_connections and each adapter's failover test (VisibilityAcrossFailover)";
    private static final String NO_SPLIT = "no failover of its own: two writable primaries take an operator "
            + "promoting a standby while the old primary still takes writes; the core's handling shown on Redis "
            + "behind Sentinel (RedisSplitTests) and explored (InternalPropertyTest, the split)";

    static final Map<Produced, String> NOT_PRODUCED = Map.ofEntries(
            Map.entry(new Produced(RealStore.REDIS, Fault.DUPLICATED), "the reader reads after the last entry it "
                    + "delivered; a read sent again (Lettuce after a reset) after the same one, its lost answer "
                    + "never delivered (RedisStoreTests#a_reset_of_the_feeds_connection_loses_nothing_as_lettuce_"
                    + "sends_the_read_again)"),
            Map.entry(new Produced(RealStore.REDIS, Fault.BEFORE_VISIBLE), VISIBLE),
            Map.entry(new Produced(RealStore.REDIS, Fault.STORE_CLOCK_AHEAD), CLOCK_AHEAD),
            Map.entry(new Produced(RealStore.MONGODB, Fault.STORE_CLOCK_AHEAD), CLOCK_AHEAD),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.STORE_CLOCK_AHEAD), CLOCK_AHEAD),
            Map.entry(new Produced(RealStore.JDBC, Fault.STORE_CLOCK_AHEAD), CLOCK_AHEAD),
            Map.entry(new Produced(RealStore.MONGODB, Fault.DUPLICATED), "a change stream resumes after the "
                    + "token of the last event delivered, a reopen for a cache joining or leaving too "
                    + "(MongoAdapterTest#caches_joining_the_shared_stream_with_other_collections_lose_no_event)"),
            Map.entry(new Produced(RealStore.MONGODB, Fault.REORDERED), "a change stream returns the events in "
                    + "cluster-time order, on a sharded cluster merged so by the router (MongoShardedTest); an idle "
                    + "shard delays them all, in order (MongoShardedDelayExperimentTest)"),
            Map.entry(new Produced(RealStore.MONGODB, Fault.BEFORE_VISIBLE), VISIBLE),
            Map.entry(new Produced(RealStore.MONGODB, Fault.VERSION_REUSED), REUSED),
            Map.entry(new Produced(RealStore.MONGODB, Fault.SPLIT), "a change stream returns majority-committed "
                    + "events only, so a reader on a deposed primary falls silent (the heartbeat) instead of "
                    + "following a second history; what that primary took alone is rolled back "
                    + "(MongoFailoverTest#a_write_a_rollback_undoes_is_held_by_no_cache)"),
            Map.entry(new Produced(RealStore.MONGODB, Fault.STORE_CLOCK_BEHIND), SHARED_CLOCK),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.DUPLICATED), "one notification per committed "
                    + "transaction to each listening session; a new session after a reconnect is told nothing of "
                    + "the old one's"),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.REORDERED), "notifications in commit order "
                    + "(ChangeFeedContractTest#contract3_every_write_arrives_per_key_in_commit_order), one session "
                    + "for every cache of a database"),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.BEFORE_VISIBLE), VISIBLE),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.HISTORY_LOST), "NOTIFY keeps no history to lose: "
                    + "a session gone loses what was sent meanwhile, a loss (PostgresAdapterTest#a_broken_listening_"
                    + "session_degrades_reconnects_and_revalidates)"),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.VERSION_REUSED), "versions from the table's "
                    + "sequence, WAL-logged ahead of the values it hands out; a value again only where the failover "
                    + "loses the sequence's record with the writes, which the topologies' replication does not show "
                    + "on demand: shown on Redis, the core's path the same for every store"),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.SPLIT), NO_SPLIT),
            Map.entry(new Produced(RealStore.POSTGRESQL, Fault.STORE_CLOCK_BEHIND), SHARED_CLOCK),
            Map.entry(new Produced(RealStore.JDBC, Fault.LOST), "a poll misses a row only where its commit lags "
                    + "its write time by more than the polls' overlap (2 s), a lock wait that long; a poll on a "
                    + "replica is refused (JdbcAdapterTest#polls_reaching_a_read_only_server_degrade_the_cache_"
                    + "until_they_reach_the_primary). The bound is item 6's to check on the servers"),
            Map.entry(new Produced(RealStore.JDBC, Fault.REORDERED), "a poll reports the rows written within its "
                    + "window, by write time; a row reported after a later one only where its commit lags its "
                    + "write time, the bound item 6 checks on the servers"),
            Map.entry(new Produced(RealStore.JDBC, Fault.BEFORE_VISIBLE), VISIBLE),
            Map.entry(new Produced(RealStore.JDBC, Fault.HISTORY_LOST), "a polled store's history is the table: "
                    + "a tombstone pruned before a poll reported it, which the retention (5 minutes) prevents, a "
                    + "poller silent for three of its intervals counting a gap first (InternalMaintenance)"),
            Map.entry(new Produced(RealStore.JDBC, Fault.VERSION_REUSED), "an advance is assigned above the "
                    + "stored version or at the instance's proposal; after a failover lost a row, the next "
                    + "proposal comes from the instance's clock, past the lost one: equal only within one "
                    + "millisecond and node, which the core tells apart by content (JdbcRetryTest#a_batch_at_the_"
                    + "versions_of_another_instances_rows_gets_versions_of_its_own)"),
            Map.entry(new Produced(RealStore.JDBC, Fault.SPLIT), NO_SPLIT),
            Map.entry(new Produced(RealStore.JDBC, Fault.STORE_CLOCK_BEHIND), SHARED_CLOCK));

    /**
     * A fault as one real store produces it.
     *
     * @param store the store
     * @param fault the fault
     */
    record Produced(RealStore store, Fault fault) implements Comparable<Produced> {

        @Override
        public int compareTo(Produced other) {
            int byStore = store.compareTo(other.store);
            return byStore != 0 ? byStore : fault.compareTo(other.fault);
        }
    }

    static final Map<Cell, String> CELLS = Stream.of(Operation.READ, Operation.LOAD, Operation.BULK_LOAD,
                    Operation.REFRESH, Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL,
                    Operation.REFILL, Operation.ASYNC, Operation.APPLY_MESSAGE, Operation.HEARTBEAT, Operation.POLL)
            .collect(Collectors.toUnmodifiableMap(operation -> new Cell(operation, Seam.MESSAGE,
                    Fault.BEFORE_VISIBLE), operation -> BEFORE_VISIBLE));
}
