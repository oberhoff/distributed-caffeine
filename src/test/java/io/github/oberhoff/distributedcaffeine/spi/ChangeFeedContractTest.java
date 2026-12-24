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

import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.assumeWithin;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The change feed contract ({@link ChangeFeed}), run against every store that announces its writes: the reference
 * store and each adapter able to distribute. The storage itself is checked by the {@link StoreContractTest}.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("resource") // every store a test opens is closed after it (@AfterEach)
public abstract class ChangeFeedContractTest extends AbstractContractTest {

    private final List<ChangeSubscription> subscriptions = new ArrayList<>();

    // before the stores: closing a store leaves its subscriptions to whoever subscribed
    @AfterEach
    void closeSubscriptions() {
        subscriptions.forEach(ChangeSubscription::close);
    }

    // subscribes to the announcements of the store's cache; a store under this contract must offer a change feed
    protected ChangeSubscription subscribe(Store store, ChangeListener listener) {
        assertThat(store).as("a store with a change feed").isInstanceOf(ChangeFeed.class);
        ChangeSubscription subscription = ((ChangeFeed) store).subscribe(listener);
        subscriptions.add(subscription);
        return subscription;
    }

    // contract point 1: a message exists exactly when a write committed, and only for what each write announces

    @Test
    void contract1_a_committed_put_is_announced_with_its_version() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        long version = written(writer, entry("h1", "v1"));

        List<Change> messages = observer.await(m -> !m.isEmpty(), TIMEOUT);
        assertThat(messages).isNotEmpty().allMatch(m -> m.equals(new Change(Change.Kind.WRITTEN, "h1", version)));
    }

    @Test
    void contract1_an_overwritten_value_is_announced_as_written() {
        Store writer = open();
        writer.write(List.of(entry("h1", "v1")));
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        long version = written(writer, entry("h1", "v2"));

        observer.await(m -> !m.isEmpty(), TIMEOUT);
        assertThat(observer.settle(QUIET)).allMatch(m -> m.equals(new Change(Change.Kind.WRITTEN, "h1", version)));
    }

    @Test
    void contract1_every_entry_of_a_batch_is_announced() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        List<Write> writes = List.of(entry("a", "1"), entry("b", "2"), entry("c", "3"));
        WriteResult result = writer.write(writes);
        Map<String, Long> versions = writes.stream().collect(Collectors.toMap(Write::hash, result::version));

        observer.await(m -> m.stream().map(Change::hash).collect(Collectors.toSet()).size() == 3, TIMEOUT);
        assertThat(observer.settle(QUIET)).allMatch(m ->
                m.kind() == Change.Kind.WRITTEN && versions.get(m.hash()) == m.version());
    }

    @Test
    void contract1_reads_and_conflicts_announce_nothing() {
        Store writer = open();
        long version = written(writer, entry("h1", "v1"));
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        writer.read(List.of("h1"), LONG);
        writer.readVersions(List.of("h1"), LONG);
        assertThat(writer.write(List.of(ifMissing(entry("h1", "v2")))).refused()).containsExactly("h1");
        // a version the row does not have
        assertThat(writer.write(List.of(ifVersion(tombstone("h1"), version + 1))).refused()).containsExactly("h1");

        assertThat(observer.settle(QUIET)).isEmpty();
    }

    @Test
    void contract1_a_touch_announces_nothing() {
        Store writer = open();
        long version = written(writer, entry("h1", "v1").expiring(Duration.ofMinutes(1)));
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        assertThat(writer.touch(List.of(new Touch("h1", version, Duration.ofHours(1))))).isEqualTo(1);
        assertThat(writer.touch(List.of(new Touch("h1", version + 1, Duration.ofHours(1))))).as("refused").isZero();

        assertThat(observer.settle(QUIET)).isEmpty();
        long next = written(writer, ifVersion(entry("h1", "v2"), version));
        assertThat(observer.await(messages -> !messages.isEmpty(), TIMEOUT)).as("the next write, as usual")
                .containsExactly(new Change(Change.Kind.WRITTEN, "h1", next));
    }

    @Test
    @Produces(stores = {RealStore.REDIS, RealStore.MONGODB, RealStore.POSTGRESQL}, faults = Fault.ROW_LOST)
    void contract1_pruning_deletes_silently() {
        Store writer = open();
        for (int i = 0; i < 10; i++) {
            writer.write(List.of(entry("v" + i, "v")));
            writer.write(List.of(tombstone("t" + i)));
        }
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);
        pause(5);

        assertThat(writer.pruneToSize(3, Duration.ZERO, ALL)).isEqualTo(7);
        assertThat(writer.pruneTombstones(Duration.ZERO, ALL)).isEqualTo(10);

        assertThat(observer.settle(QUIET)).isEmpty();
    }

    @Test
    void contract1_invalidate_announces_the_tombstone_also_of_a_missing_row() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        long version = written(writer, tombstone("missing"));

        observer.await(m -> m.contains(new Change(Change.Kind.INVALIDATED, "missing", version)), TIMEOUT);
        assertThat(observer.settle(QUIET))
                .allMatch(m -> m.equals(new Change(Change.Kind.INVALIDATED, "missing", version)));
    }

    @Test
    void contract1_conditional_tombstones_announce_only_those_written() {
        Store writer = open();
        long a = written(writer, entry("a", "1"));
        long b = written(writer, entry("b", "1"));
        writer.write(List.of(entry("b", "2")));
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        Write onA = ifVersion(tombstone("a"), a);
        Write onMissing = ifVersion(tombstone("missing"), a);
        WriteResult result = writer.write(List.of(onA, ifVersion(tombstone("b"), b), onMissing));
        assertThat(result.refused()).containsExactlyInAnyOrder("b", "missing");

        // the write on a version that found no row may announce the tombstone it left (Store#write)
        observer.await(m -> !m.isEmpty(), TIMEOUT);
        assertThat(observer.settle(QUIET)).allMatch(m -> m.equals(new Change(Change.Kind.INVALIDATED, "a",
                result.version(onA))) || m.equals(new Change(Change.Kind.INVALIDATED, "missing",
                onMissing.version())));
    }

    @Test
    void contract1_a_write_of_the_control_row_is_announced_like_any_write_and_nothing_per_row() {
        Store writer = open();
        writer.write(List.of(entry("a", "1"), entry("b", "2")));
        writer.write(List.of(tombstone("tombstone")));
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        long control = written(writer, control());

        observer.await(m -> m.stream().anyMatch(message -> Store.CONTROL_HASH.equals(message.hash())), TIMEOUT);
        assertThat(observer.settle(QUIET))
                .containsExactly(new Change(Change.Kind.WRITTEN, Store.CONTROL_HASH, control));
    }

    @Test
    void contract1_a_backdated_write_of_the_control_row_is_announced_like_any_write() {
        Store writer = open();
        writer.write(List.of(entry("a", "1")));
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        long control = writtenControl(writer, writer.time().minus(Duration.ofHours(1)));

        observer.await(m -> m.stream().anyMatch(message -> Store.CONTROL_HASH.equals(message.hash())), TIMEOUT);
        assertThat(observer.settle(QUIET))
                .containsExactly(new Change(Change.Kind.WRITTEN, Store.CONTROL_HASH, control));
    }

    @Test
    void contract1_expire_announces_only_the_rows_it_expired() {
        Store writer = open();
        // opened and subscribed before the writes: opening a store, and subscribing on a sharded MongoDB cluster, take
        // long enough on a slow runner to age the young row between its write and the expiry (failed so with the
        // subscription in between, nightly 2026-12-09); its messages for the writes are left out below
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);
        writer.write(List.of(entry("old", "o")));
        pause(1_500);
        long started = System.nanoTime();
        writer.write(List.of(entry("young", "y")));

        // wide margins on both sides (failed under load with 400 ms and 300 ms); inconclusive if the young row aged
        // past the threshold all the same
        int expired = writer.expire(Duration.ofSeconds(1), nextVersion(), ALL);
        assumeWithin(started, Duration.ofSeconds(1), "the young row");
        assertThat(expired).isEqualTo(1);
        // at the version given, or at one of the store's own
        long version = writer.read(List.of("old"), LONG).get("old").version();

        observer.await(m -> m.stream().anyMatch(x -> x.kind() == Change.Kind.EXPIRED && "old".equals(x.hash())),
                TIMEOUT);
        assertThat(observer.settle(QUIET)).filteredOn(m -> m.kind() != Change.Kind.WRITTEN)
                .as("at the version it was expired at")
                .allMatch(m -> m.equals(new Change(Change.Kind.EXPIRED, "old", version)));
    }

    @Test
    void contract1_concurrent_expiry_announces_every_row_once() throws Exception {
        Store writer = open();
        for (int i = 0; i < 50; i++) {
            writer.write(List.of(entry("h" + i, "v")));
        }
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);
        pause(100);

        race(4, store -> store.expire(Duration.ofMillis(50), nextVersion(), ALL));

        List<Change> messages = observer.await(m -> m.stream().map(Change::hash).distinct().count() == 50, TIMEOUT);
        Map<String, Set<Long>> versionsPerHash = messages.stream().collect(Collectors.groupingBy(
                message -> requireNonNull(message.hash()), Collectors.mapping(Change::version, Collectors.toSet())));
        assertThat(messages).isNotEmpty().allMatch(m -> m.kind() == Change.Kind.EXPIRED);
        assertThat(versionsPerHash.values()).isNotEmpty().allMatch(versions -> versions.size() == 1);
    }

    // contract point 2: a message carries the version the write carried

    @Test
    void contract2_every_kind_of_write_announces_the_version_it_carried() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        long put = written(writer, entry("p", "v"));
        long conditional = written(writer, ifMissing(entry("c", "v")));
        long invalidated = written(writer, tombstone("i"));
        long removed = written(writer, ifVersion(tombstone("p"), put));

        Set<Change> expected = Set.of(new Change(Change.Kind.WRITTEN, "p", put),
                new Change(Change.Kind.WRITTEN, "c", conditional),
                new Change(Change.Kind.INVALIDATED, "i", invalidated),
                new Change(Change.Kind.INVALIDATED, "p", removed));
        observer.await(m -> m.containsAll(expected), TIMEOUT);
        assertThat(observer.settle(QUIET)).allMatch(expected::contains);
    }

    // contract point 3: while subscribed every message arrives at least once, per key in commit order

    @Test
    void contract3_every_write_arrives_per_key_in_commit_order() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        Map<String, List<Long>> committed = new HashMap<>();
        for (int i = 0; i < 300; i++) {
            String hash = "h" + (i % 20);
            long version = written(writer, entry(hash, "v" + i));
            committed.computeIfAbsent(hash, h -> new ArrayList<>()).add(version);
        }

        // by key and version: versions from a millisecond clock (MongoDB) repeat across keys
        List<Change> messages = observer.await(m -> committed.entrySet().stream().allMatch(entry -> m.stream()
                .filter(message -> entry.getKey().equals(message.hash())).map(Change::version)
                .collect(Collectors.toSet()).containsAll(entry.getValue())), TIMEOUT);
        committed.forEach((hash, versions) -> {
            List<Long> received = messages.stream().filter(m -> hash.equals(m.hash())).map(Change::version)
                    .distinct().toList();
            assertThat(received).as("per key in commit order: " + hash).isEqualTo(versions);
        });
    }

    @Test
    @Produces(stores = {RealStore.REDIS, RealStore.MONGODB, RealStore.POSTGRESQL}, faults = Fault.GAP)
    void contract3_lost_continuity_is_reported_as_a_gap() {
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);
        assumeTrue(fixture.induceGap(), "the fixture cannot induce a gap");

        assertThat(observer.awaitGaps(1, TIMEOUT)).isPositive();
    }

    // contract point 4: a subscription receives every write committed after subscribing, nothing after closing

    @Test
    void contract4_a_subscription_receives_every_write_committed_after_subscribing() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);
        long version = written(writer, entry("h1", "v1"));

        assertThat(observer.await(m -> m.stream().anyMatch(x -> x.version() == version), TIMEOUT))
                .anyMatch(x -> x.version() == version);
    }

    // the same at its edge, again and again: a write the instance makes the moment subscribe returns, on a store of
    // its own and on another, each round on a subscription of its own (found 2026-12-18 by the read at once of contract
    // point 6: a write right after subscribing missed now and then on MongoDB)
    @Test
    void contract4_a_write_right_after_subscribing_is_delivered_every_time() {
        Store writer = open();
        Store subscribed = open();
        List<String> missed = new ArrayList<>();
        for (int round = 0; round < 50; round++) {
            RecordingListener observer = new RecordingListener();
            ChangeSubscription subscription = subscribe(subscribed, observer);
            long own = written(subscribed, entry("own" + round, "v"));
            long other = written(writer, entry("other" + round, "v"));
            long marker = written(writer, entry("marker" + round, "v"));
            List<Change> messages = observer.await(m -> m.stream().anyMatch(x -> x.version() == marker), TIMEOUT);
            if (messages.stream().noneMatch(x -> x.version() == own)) {
                missed.add("own" + round);
            }
            if (messages.stream().noneMatch(x -> x.version() == other)) {
                missed.add("other" + round);
            }
            subscription.close();
        }
        assertThat(missed).as("writes right after subscribing never delivered, of 50 rounds").isEmpty();
    }

    @Test
    void contract4_a_closed_subscription_receives_nothing() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        ChangeSubscription subscription = subscribe(open(), observer);
        subscription.close();

        writer.write(List.of(entry("h1", "v1")));

        assertThat(observer.settle(QUIET)).isEmpty();
    }

    // contract point 5: a lost delivery is reported and restored by resume(), from then on (what was written meanwhile
    // may be missed: the core counts every resume as a gap)

    // resumes until it succeeds (a feed may need a moment to reach its store again)
    private static void resume(ChangeSubscription subscription) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (true) {
            try {
                subscription.resume();
                return;
            } catch (StoreException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                pause(100);
            }
        }
    }

    @Test
    @Produces(stores = {RealStore.REDIS, RealStore.MONGODB, RealStore.POSTGRESQL}, faults = Fault.LOSS)
    void contract5_a_lost_delivery_is_reported_and_resume_restores_it() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        ChangeSubscription subscription = subscribe(open(), observer);
        assumeTrue(fixture.induceLoss(), "the fixture cannot induce a loss");
        assertThat(observer.awaitLosses(1, TIMEOUT)).as("the loss reported").isPositive();
        writer.write(List.of(entry("h1", "while lost")));

        resume(subscription);

        long after = written(writer, entry("h1", "after"));
        assertThat(observer.await(m -> m.stream().anyMatch(x -> x.version() == after), TIMEOUT))
                .as("delivered again").extracting(Change::version).contains(after);
    }

    @Test
    void contract5_resuming_a_delivery_that_seems_alive_keeps_it_delivering() {
        Store writer = open();
        RecordingListener observer = new RecordingListener();
        ChangeSubscription subscription = subscribe(open(), observer);
        writer.write(List.of(entry("h1", "before")));

        resume(subscription);

        long after = written(writer, entry("h1", "after"));
        assertThat(observer.await(m -> m.stream().anyMatch(x -> x.version() == after), TIMEOUT))
                .as("still delivered").extracting(Change::version).contains(after);
    }

    // a subscription suspecting its delivery silent may resume it while it still delivers (the core's heartbeat): the
    // others on the same feed may be told of a gap, never of a loss (a stream reopened by the resume was reported lost
    // when the read of the stream it replaced failed, found 2026-10-31 on MongoDB)
    @Test
    void contract5_resuming_a_delivery_that_seems_alive_tells_no_one_of_a_loss() {
        Store writer = open();
        RecordingListener resuming = new RecordingListener();
        RecordingListener other = new RecordingListener();
        ChangeSubscription subscription = subscribe(open(), resuming);
        subscribe(open(), other);

        for (int round = 0; round < 10; round++) {
            resume(subscription);
            pause(150); // the feed waits on its connection again
        }

        long after = written(writer, entry("h1", "after"));
        resuming.await(m -> m.stream().anyMatch(x -> x.version() == after), TIMEOUT);
        other.await(m -> m.stream().anyMatch(x -> x.version() == after), TIMEOUT);
        assertThat(resuming.losses()).as("the resuming subscription").isZero();
        assertThat(other.losses()).as("another subscription on the feed").isZero();
    }

    // contract point 6: once a message was delivered, a read through the subscribed store reflects its write

    @Test
    void contract6_a_read_after_a_message_reflects_the_announced_write() {
        Store writer = open();
        Store subscribed = open();
        RecordingListener observer = new RecordingListener();
        subscribe(subscribed, observer);

        for (int round = 0; round < 20; round++) {
            String hash = "h" + round;
            long version = written(writer, entry(hash, "v"));
            observer.await(m -> m.stream().anyMatch(x -> hash.equals(x.hash()) && x.version() == version), TIMEOUT);

            assertThat(subscribed.read(List.of(hash), LONG).get(hash).version()).isEqualTo(version);
        }
    }

    // contract point 6 held to the real server (VISION.md, "Phase 4, the work list", item 1): a message read at once
    // through the store it came from, as the core reads it, on the store's connections rather than the feed's, under
    // concurrent writes to the same keys. A store delivering a message before its write is visible to such a read
    // fails it; the cells catalog.Exclusions holds for that stay excluded only while no adapter does. Not through a
    // store of another instance: one that never received the message holds nothing newer than what it reads, and a
    // store may order its reads after the messages its own cache received only (MongoDB's causal sessions)
    @Test
    void contract6_a_read_at_once_on_other_connections_reflects_the_announced_write() throws Exception {
        Store subscribed = open();
        List<Store> writers = List.of(open(), open());
        BlockingQueue<Change> received = new LinkedBlockingQueue<>();
        // every value written and every message, by hash and version, so that the readers stop only once all arrived
        // (a sharded cluster's stream delivers a second or more after the write). Of any kind: a write leaving the
        // value as it was may be announced as invalidated (MongoDB's, without a value among the changed fields), which
        // the holder drops rather than reads, and the core takes any message of the control row for invalidateAll
        Map<String, String> announced = new ConcurrentHashMap<>(); // how each was written, for a failure
        Set<String> delivered = ConcurrentHashMap.newKeySet();
        AtomicInteger toRead = new AtomicInteger();
        AtomicInteger markers = new AtomicInteger();
        subscribe(subscribed, new ChangeListener() {
            @Override
            public void onChanges(List<Change> changes) {
                for (Change change : changes) {
                    delivered.add(change.hash() + "@" + change.version());
                    if (change.kind() == Change.Kind.WRITTEN) {
                        toRead.incrementAndGet();
                        received.add(change);
                    }
                }
            }

            @Override
            public void onGap() {
                markers.incrementAndGet();
            }

            @Override
            public void onLost(Throwable cause) {
                markers.incrementAndGet();
            }
        });
        // values only on "v…", so that readVersions (value rows only) must show them; tombstones too on "t…"
        long subscribedAt = System.nanoTime();
        List<String> hashes = List.of("v0", "v1", "v2", "v3", "t0", "t1", Store.CONTROL_HASH);
        int writesEach = 300;
        Queue<String> violations = new ConcurrentLinkedQueue<>();
        AtomicInteger checked = new AtomicInteger();
        AtomicBoolean writing = new AtomicBoolean(true);
        ExecutorService pool = Executors.newFixedThreadPool(writers.size() + 4);
        try {
            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < 4; r++) {
                int reader = r;
                readers.add(pool.submit(() -> {
                    long n = 0;
                    while (writing.get() || !received.isEmpty()) {
                        Change change = received.poll(10, TimeUnit.MILLISECONDS);
                        if (change == null) {
                            continue;
                        }
                        String hash = change.hash();
                        long seen;
                        String how;
                        if (hash.startsWith("v") && (reader + n) % 3 == 0) {
                            Long version = subscribed.readVersions(List.of(hash), LONG).versions().get(hash);
                            seen = version == null ? -1 : version;
                            how = "readVersions";
                        } else {
                            Row row = subscribed.read(List.of(hash), LONG).get(hash);
                            seen = row == null ? -1 : row.version();
                            how = "read";
                        }
                        if (seen < change.version()) {
                            violations.add(change + " delivered, " + how + " saw " + seen);
                        }
                        checked.incrementAndGet();
                        n++;
                    }
                    return null;
                }));
            }
            List<Future<?>> writes = new ArrayList<>();
            for (int w = 0; w < writers.size(); w++) {
                Store writer = writers.get(w);
                int writerIndex = w;
                writes.add(pool.submit(() -> {
                    ThreadLocalRandom random = ThreadLocalRandom.current();
                    for (int i = 0; i < writesEach; i++) {
                        String hash = hashes.get(random.nextInt(hashes.size()));
                        Write write = hash.equals(Store.CONTROL_HASH) ? control()
                                : hash.startsWith("t") && random.nextBoolean() ? tombstone(hash)
                                : entry(hash, "w" + i);
                        long start = System.nanoTime() - subscribedAt;
                        WriteResult result = writer.write(List.of(write));
                        // a refused write announces nothing (an assigning store refuses no advance: the store
                        // contract's point 4 checks that)
                        if (!write.isTombstone() && !result.isRefused(write)) {
                            announced.put(hash + "@" + result.version(write), "writer " + writerIndex + "'s write "
                                    + i + ", from " + start / 1_000_000 + " ms after subscribing to "
                                    + (System.nanoTime() - subscribedAt) / 1_000_000 + " ms");
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> write : writes) {
                write.get(2, TimeUnit.MINUTES);
            }
            // the messages still arriving read too
            long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
            while (System.nanoTime() < deadline && !delivered.containsAll(announced.keySet())) {
                pause(10);
            }
            writing.set(false);
            for (Future<?> reader : readers) {
                reader.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            }
        } finally {
            writing.set(false);
            pool.shutdownNow();
        }

        Map<String, String> missing = new TreeMap<>(announced);
        missing.keySet().removeAll(delivered);
        assertThat(missing).as("values written but not delivered, of " + announced.size() + " (" + markers
                + " gaps or losses)").isEmpty();
        assertThat(checked.get()).as("every message of a written row read at once").isEqualTo(toRead.get())
                .isPositive();
        assertThat(violations).as("messages whose write a read at once did not show (" + checked + " checked, "
                + markers + " gaps or losses)").isEmpty();
    }

    // contract point 7: the writes of its own cache only

    @Test
    void contract7_a_subscription_receives_nothing_of_another_cache() {
        Store ours = open();
        Store theirs = openOther();
        RecordingListener observer = new RecordingListener();
        subscribe(open(), observer);

        theirs.write(List.of(entry("theirs", "v")));
        theirs.write(List.of(tombstone("theirs")));
        theirs.write(List.of(control()));
        long marker = written(ours, entry("ours", "v"));

        // per key in commit order only, so give the other cache's messages time to show up, should they
        observer.await(m -> m.stream().anyMatch(x -> x.version() == marker), TIMEOUT);
        assertThat(observer.settle(QUIET)).allMatch(m -> "ours".equals(m.hash()));
    }

    // the same for names a feed could cut, fold or join (AbstractContractTest#openNamed): each hears its own write only
    @Test
    void contract7_caches_of_unusual_names_hear_their_own_changes_only() {
        Map<String, Store> named = openNamed();
        Map<String, RecordingListener> observers = new java.util.LinkedHashMap<>();
        named.forEach((name, store) -> {
            RecordingListener observer = new RecordingListener();
            subscribe(store, observer);
            observers.put(name, observer);
        });
        Map<String, Change> written = new java.util.LinkedHashMap<>();
        named.forEach((name, store) -> written.put(name,
                new Change(Change.Kind.WRITTEN, "h", written(store, entry("h", "v")))));

        written.forEach((name, change) -> {
            observers.get(name).await(messages -> !messages.isEmpty(), TIMEOUT);
            assertThat(observers.get(name).settle(QUIET)).as(shown(name)).isNotEmpty().allMatch(change::equals);
        });
    }
}
