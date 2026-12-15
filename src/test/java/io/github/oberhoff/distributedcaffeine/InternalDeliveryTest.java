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
package io.github.oberhoff.distributedcaffeine;

import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A cache's delivery queue: in order, batched, and bounded; a cache that falls too far behind revalidates instead
 * of queueing without bound.
 *
 * @author Andreas Oberhoff
 */
class InternalDeliveryTest {

    // runs what is handed to it only when asked: a store executor too busy to drain meanwhile
    private static final class HeldExecutor implements Executor {

        private final Queue<Runnable> held = new ArrayDeque<>();

        @Override
        public void execute(Runnable command) {
            held.add(command);
        }

        void runAll() {
            Runnable next;
            while ((next = held.poll()) != null) {
                next.run();
            }
        }
    }

    private final HeldExecutor executor = new HeldExecutor();
    private final List<String> events = new ArrayList<>();
    private final InternalDelivery delivery = new InternalDelivery("test", executor,
            messages -> events.add("messages " + messages.size()), () -> events.add("gap"),
            () -> events.add("lost"), () -> events.add("resumed"));

    private static Change written(int index) {
        return new Change(Change.Kind.WRITTEN, "h" + index, index + 1L);
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE)
    void messages_are_delivered_in_order_merged_into_batches_and_never_across_a_marker() {
        delivery.onChanges(List.of(written(1)));
        delivery.onChanges(List.of(written(2), written(3)));
        delivery.onLost(new IllegalStateException("lost"));
        delivery.onChanges(List.of(written(4)));
        delivery.onGap();

        executor.runAll();

        assertThat(events).containsExactly("messages 3", "lost", "messages 1", "gap");
        assertThat(delivery.isIdle()).isTrue();
    }

    @Test
    @Covers(operations = {Operation.APPLY_MESSAGE, Operation.REVALIDATION}, seams = Seam.FEED, faults = Fault.GAP)
    void a_cache_fallen_too_far_behind_drops_what_is_pending_and_revalidates() {
        delivery.onLost(new IllegalStateException("lost"));
        for (int index = 0; index <= InternalDelivery.MAXIMUM_PENDING; index++) {
            delivery.onChanges(List.of(written(index)));
        }
        delivery.onGap();

        executor.runAll();

        assertThat(events).as("the markers kept in order, the messages replaced by a gap")
                .containsExactly("gap", "lost", "gap");
        assertThat(delivery.isIdle()).isTrue();

        // and it goes on as usual
        delivery.onChanges(List.of(written(1)));
        executor.runAll();
        assertThat(events).endsWith("messages 1");
    }

    // a write storm on few keys: compacted to the newest message per key and kind, nothing dropped, no gap; never
    // across a marker, and a key's kinds kept apart (an expiry may be ignored where a write is not)
    @Test
    @Covers(operations = Operation.APPLY_MESSAGE)
    void a_cache_behind_on_few_keys_compacts_to_the_newest_message_per_key_and_kind() {
        List<List<Change>> delivered = new ArrayList<>();
        InternalDelivery compacting = new InternalDelivery("test", executor, delivered::add,
                () -> events.add("gap"), () -> events.add("lost"), () -> events.add("resumed"));
        compacting.onChanges(List.of(new Change(Change.Kind.EXPIRED, "h0", 1)));
        for (int index = 0; index <= InternalDelivery.MAXIMUM_PENDING / 2; index++) {
            compacting.onChanges(List.of(new Change(Change.Kind.WRITTEN, "h" + index % 10, index + 2L)));
        }
        compacting.onLost(new IllegalStateException("lost"));
        for (int index = 0; index <= InternalDelivery.MAXIMUM_PENDING / 2; index++) {
            compacting.onChanges(List.of(new Change(Change.Kind.WRITTEN, "h" + index % 10, 1_000_000L + index)));
        }

        executor.runAll();

        assertThat(events).as("no gap, the marker kept").containsExactly("lost");
        assertThat(delivered).hasSize(2);
        List<Change> before = delivered.get(0);
        assertThat(before).as("ten keys written, one expired, before the marker").hasSize(11);
        assertThat(before.get(0)).isEqualTo(new Change(Change.Kind.EXPIRED, "h0", 1));
        assertThat(before).as("in version order").isSortedAccordingTo(
                java.util.Comparator.comparingLong(Change::version));
        assertThat(before.get(10).version()).as("the newest write")
                .isEqualTo(InternalDelivery.MAXIMUM_PENDING / 2 + 2L);
        // compacted once past the bound: the newest per key, and the two arriving after it as they came
        assertThat(delivered.get(1)).as("after the marker").hasSize(12)
                .allMatch(change -> change.version() >= 1_000_000L)
                .contains(new Change(Change.Kind.WRITTEN, "h0", 1_000_000L + InternalDelivery.MAXIMUM_PENDING / 2));
        assertThat(compacting.isIdle()).isTrue();
    }

    // the heartbeat's messages stay every one, compacted or dropped: each instance expects its own beat's exact
    // version (InternalHeartbeat), which the newest beat of another would hide, and falling behind is a gap, not a
    // silent feed as well
    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void a_cache_behind_keeps_every_beat_compacted_or_dropped() {
        List<Change> delivered = new ArrayList<>();
        InternalDelivery behind = new InternalDelivery("test", executor, delivered::addAll,
                () -> events.add("gap"), () -> events.add("lost"), () -> events.add("resumed"));
        List<Change> beats = List.of(new Change(Change.Kind.INVALIDATED, InternalHeartbeat.HASH, 5),
                new Change(Change.Kind.INVALIDATED, InternalHeartbeat.HASH, 6),
                new Change(Change.Kind.INVALIDATED, InternalHeartbeat.HASH, 7));
        behind.onChanges(beats.subList(0, 2));
        for (int index = 0; index <= InternalDelivery.MAXIMUM_PENDING; index++) {
            behind.onChanges(List.of(new Change(Change.Kind.WRITTEN, "h" + index % 10, index + 10L)));
        }
        behind.onChanges(beats.subList(2, 3));

        executor.runAll();
        assertThat(delivered).as("compacted").containsAll(beats);

        delivered.clear();
        behind.onChanges(beats);
        for (int index = 0; index <= InternalDelivery.MAXIMUM_PENDING; index++) {
            behind.onChanges(List.of(written(index)));
        }

        executor.runAll();
        assertThat(delivered).as("dropped, but for the beats and what arrived after the drop").startsWith(
                beats.toArray(Change[]::new)).hasSizeLessThan(10);
        assertThat(events).containsExactly("gap");
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.EXECUTOR_HOP, faults = Fault.REFUSED)
    void an_executor_refusing_the_drain_does_not_fail_the_stores_listening_thread() {
        Executor refusing = command -> {
            throw new RejectedExecutionException("shut down");
        };
        List<String> received = new ArrayList<>();
        InternalDelivery refused = new InternalDelivery("test", refusing, messages -> received.add("messages"), () -> {
        }, () -> {
        }, () -> {
        });

        // the cache is closing; the store's thread delivering to it must not fail with it
        refused.onChanges(List.of(written(1)));
        refused.onGap();

        assertThat(received).isEmpty();
    }
}
