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
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.RecordingListener;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryStore;
import io.github.oberhoff.distributedcaffeine.testing.ScanOnlyStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The polling feed of the core (VISION.md, "The polling feed"): a store without a change feed of its own but with a
 * change scan is polled, its writes reach other instances within a poll interval, an {@code invalidateAll} through
 * the cut-off; writes that may have committed too late for every poll are announced again; polls failing longer than
 * the grace period report a loss.
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
class InternalPollingTest {

    private static final Duration LONG = Duration.ofHours(1);
    private static final Duration POLL = Duration.ofMillis(20);

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final List<AutoCloseable> closeables = new ArrayList<>();
    // the rows the polling stores asked to announce (ChangeScan#announce), call by call, a failed call too
    private final List<List<String>> announced = new CopyOnWriteArrayList<>();
    // run after each announcement, e.g. to end a commit delay
    private volatile Runnable afterAnnouncement = () -> {
    };
    // run before each scan, e.g. to have it wait as a statement waits for a connection
    private volatile Runnable beforeScan = () -> {
    };

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        executor.shutdownNow();
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private DistributedCache<String, String> polled() {
        Adapter<String, String> adapter = settings -> new ScanOnlyStore(database.openFeed("cache"));
        return track(DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000)
                        .withPollInterval(POLL))
                .build());
    }

    // a polling store as the core builds it, on a given store, with a short overlap and grace period
    private InternalPollingStore polling(Store storage, Duration grace) {
        InMemoryStore scanned = track(database.openFeed("cache"));
        ChangeScan recorded = new ChangeScan() {
            @Override
            public List<Change> changedWithin(Duration within) {
                beforeScan.run();
                return scanned.changedWithin(within);
            }

            @Override
            public void announce(Collection<String> hashes) {
                announced.add(List.copyOf(hashes));
                try {
                    scanned.announce(hashes);
                } finally {
                    afterAnnouncement.run();
                }
            }
        };
        return track(new InternalPollingStore("test", storage, recorded, POLL, Duration.ofMillis(20), grace,
                Duration.ofMillis(20), executor, InternalEnvironment.REAL));
    }

    // whether the one key the tests write was announced
    private boolean announcedTheKey() {
        return announced.stream().anyMatch(hashes -> hashes.contains("h1"));
    }

    // the writer's clock: one instance writing, each version above its last
    private static final InternalVersion CLOCK = new InternalVersion();

    // an unconditional write of a value at a new version, as the core writes a put
    private static Write entry(String hash, String value) {
        return Write.value(hash, hash.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8),
                CLOCK.fresh());
    }

    // writes the one key the tests write, returns its version
    private static long put(Store store) {
        Write write = entry("h1", "v");
        // the version it was applied at: the store's, where it assigns one
        return store.write(List.of(write)).version(write);
    }

    // the version of the one key the touch tests write
    private long version() {
        try (InMemoryStore store = database.openFeed("cache")) {
            return store.read(List.of("h1"), LONG).get("h1").version();
        }
    }

    // distribution through polls

    @Test
    void a_write_elsewhere_reaches_a_holder_through_a_poll() {
        DistributedCache<String, String> writer = polled();
        DistributedCache<String, String> holder = polled();
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("new");
        assertThat(holder.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    @Test
    void an_invalidate_all_reaches_a_holder_through_the_cut_off() {
        DistributedCache<String, String> writer = polled();
        DistributedCache<String, String> holder = polled();
        writer.put("k", "v");
        assertThat(holder.getIfPresent("k")).isEqualTo("v");

        writer.invalidateAll();

        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isNull();
    }

    @Test
    void an_expiry_reaches_a_holder_although_the_value_is_older_than_a_polls_window() {
        java.util.function.Supplier<DistributedCache<String, String>> expiring = () -> {
            Adapter<String, String> adapter = settings -> new ScanOnlyStore(database.openFeed("cache"));
            return track(DistributedCaffeine.newBuilder(adapter)
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    // older than the window of interval and overlap when it expires: found only by the expiry's own
                    // write time
                    .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofSeconds(3)).withMaximumSize(1_000)
                            .withPollInterval(POLL).withMaintenanceInterval(Duration.ofMillis(100)))
                    .withCaffeine(CaffeineConfigurer::recordStats)
                    .build());
        };
        DistributedCache<String, String> writer = expiring.get();
        DistributedCache<String, String> holder = expiring.get();
        writer.put("k", "v");
        assertThat(holder.getIfPresent("k")).isEqualTo("v");

        // the expiry's message arrives (the copy may have expired locally before it, at the same maximum age)
        // counted before it is applied
        await(() -> holder.distributedStats().expiredMessageCount() > 0
                && holder.policy().getIfPresentQuietly("k") == null);
    }

    @Test
    void a_poll_interval_above_half_the_heartbeat_interval_is_refused() {
        Adapter<String, String> adapter = settings -> new ScanOnlyStore(database.openFeed("cache"));
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000)
                        .withPollInterval(Duration.ofSeconds(6)).withHeartbeatInterval(Duration.ofSeconds(10)));

        assertThatThrownBy(builder::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("half the heartbeat interval");
    }

    // writes that may have committed too late for every poll: announced again, nothing of the row changed

    @Test
    void a_write_slower_than_the_overlap_is_announced_again_as_it_is() {
        Store slow = new io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore(track(database.openStore(
                "cache"))) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                WriteResult conflicts = super.write(writes);
                pause(60);
                return conflicts;
            }
        };
        InternalPollingStore store = polling(slow, LONG);

        long written = put(store);

        await(this::announcedTheKey);
        assertThat(version()).as("its version as written").isEqualTo(written);
    }

    // the store slow for a while: a write committing later than the overlap after its write time, and the
    // announcement that makes it visible to the polls late too. Announced again while the announcement was late, so
    // that a poll finds the row once the store is fast again; else no instance would hear of the write, and every other
    // copy of the key stayed (found 2026-12-13, an experiment after a nightly whose MySQL was slow, with the rewrite
    // the announcement replaced)
    @Test
    void a_write_and_its_announcement_both_committing_late_reach_the_polls() {
        Store slow = new io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore(track(database.openStore(
                "cache"))) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                // the put and the first announcement committing up to 100 ms after their times
                database.setCommitDelay(Duration.ofMillis(100), 1);
                return super.write(writes);
            }
        };
        afterAnnouncement = () -> database.setCommitDelay(Duration.ZERO, 0);
        InternalPollingStore store = polling(slow, LONG);
        RecordingListener observer = new RecordingListener();
        track(store.subscribe(observer));

        put(store);

        assertThat(observer.await(messages -> messages.stream().anyMatch(message -> "h1".equals(message.hash())),
                Duration.ofSeconds(5))).as("a poll delivered the row").anyMatch(message -> "h1".equals(message.hash()));
    }

    // the writer's own write announced again (slower than the overlap): the announcement's message is at the write's
    // own version, so the writer's copy meets its own echo. A rewrite at a version of its own came above it and was
    // taken for another writer's change: the copy dropped (INVALIDATE) or read again (UPDATE, an extra REPLACED), found
    // 2026-12-14 by the parity test on MySQL (nightlies), a key missing right after its write
    @ParameterizedTest
    @EnumSource(value = DistributionMode.class, names = {"INVALIDATE", "UPDATE"})
    @Covers(operations = {Operation.POLL, Operation.WRITE}, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_writer_keeps_its_own_copy_after_a_write_slower_than_the_overlap(DistributionMode mode) {
        AtomicBoolean slow = new AtomicBoolean();
        List<String> removals = new CopyOnWriteArrayList<>();
        Adapter<String, String> adapter = settings -> new ScanOnlyStore(database.openFeed("cache")) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                // the put of the key answered later than the overlap, once (not a background write, a beat, in
                // between): announced again, as a poll may have missed it
                WriteResult result = super.write(writes);
                if (writes.stream().anyMatch(write -> write.key() != null
                        && "k".equals(new String(write.key(), StandardCharsets.UTF_8))) && slow.getAndSet(false)) {
                    pause(InternalPollingStore.POLL_OVERLAP.plusMillis(200).toMillis());
                }
                return result;
            }
        };
        DistributedCache<String, String> writer = track(DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000)
                        .withPollInterval(POLL))
                .withDistributionMode(mode)
                .withCaffeine(configurer -> configurer.recordStats().executor(Runnable::run)
                        .removalListener((key, value, cause) -> removals.add(cause + " " + key + "=" + value)))
                .build());
        DistributedCache<String, String> holder = polled();
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        slow.set(true);
        writer.put("k", "new");

        await(() -> "new".equals(holder.getIfPresent("k")));
        pause(POLL.multipliedBy(10).toMillis()); // the polls of the writer over the announcement
        assertThat(writer.policy().getIfPresentQuietly("k")).isEqualTo("new");
        assertThat(writer.distributedStats().invalidatedCount() + writer.distributedStats().replacedCount())
                .as("the writer's copy taken for another writer's change").isZero();
        assertThat(removals).as("as Caffeine's").containsExactly("REPLACED k=old");
    }

    @Test
    void a_write_with_its_outcome_unknown_is_announced_again_after_twice_the_timeout() {
        InternalPollingStore store = polling(track(database.openStore("cache")), LONG);
        store.write(List.of(entry("h1", "before")));
        long before = version();
        database.failNextWrites(1, true);

        List<Write> writes = List.of(entry("h1", "v"));
        assertThatThrownBy(() -> store.write(writes)).isInstanceOf(StoreException.class);
        long landed = version();

        assertThat(landed).as("it landed").isNotEqualTo(before);
        await(this::announcedTheKey);
        assertThat(version()).as("its version as it landed").isEqualTo(landed);
    }

    // an invalidateAll landing after a late write, before its announcement: the row stays hidden, as the announcement
    // keeps its write time, whether the write was slow, of unknown outcome, or the announcement fails. Replaces the
    // tests of the rewrite this replaced, which gave the row a write time after the cut-off and brought it back unless
    // a check undid it (a_rewrite_overtaken_by_an_invalidate_all_brings_nothing_back_when_its_check_fails, found
    // 2026-12-14 by the review of state changed before a call that fails;
    // a_row_touched_while_an_invalidate_all_lands_does_not_come_back, found on MariaDB and MySQL, a large putAll)
    @ParameterizedTest
    @ValueSource(strings = {"slow", "unknown", "announcement fails"})
    @Covers(operations = {Operation.POLL, Operation.INVALIDATE_ALL}, seams = Seam.STORE_CALL,
            faults = {Fault.FAILS, Fault.OUTCOME_UNKNOWN, Fault.SLOWER_THAN_WINDOW})
    void an_invalidate_all_before_the_announcement_of_a_late_write_keeps_its_row_hidden(String how) {
        InMemoryStore other = track(database.openFeed("cache"));
        AtomicBoolean first = new AtomicBoolean(true);
        Store slow = new io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore(track(database.openStore(
                "cache"))) {
            @Override
            public WriteResult write(Collection<Write> batch) {
                WriteResult result = super.write(batch);
                if (first.getAndSet(false)) {
                    // the core's invalidateAll, after the write and before its announcement
                    other.write(List.of(Write.value(Store.CONTROL_HASH, new byte[0], new byte[0], 1L << 41)));
                    if ("unknown".equals(how)) {
                        throw new StoreException("the write's answer lost", null, true, true);
                    }
                    pause(60); // later than the overlap
                    if ("announcement fails".equals(how)) {
                        database.failNextWrites(1, false);
                    }
                }
                return result;
            }
        };
        InternalPollingStore store = polling(slow, LONG);

        try {
            put(store);
        } catch (StoreException e) {
            assertThat(how).isEqualTo("unknown");
        }
        await(() -> !announced.isEmpty());
        pause(50);

        assertThat(hiddenOrGone(other)).as("the row from before the invalidateAll hidden or gone").isTrue();
    }

    // whether the one key's row is gone, no value, or hidden by the control row (at least as old)
    private static boolean hiddenOrGone(InMemoryStore store) {
        Map<String, Row> read = store.read(List.of("h1", Store.CONTROL_HASH), LONG);
        Row row = read.get("h1");
        return row == null || row.state() != State.VALUE
                || row.age().compareTo(read.get(Store.CONTROL_HASH).age()) >= 0;
    }

    @Test
    @Covers(operations = {Operation.POLL, Operation.WRITE}, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_late_write_refused_by_a_newer_row_leaves_that_row_alone() {
        InMemoryStore other = track(database.openFeed("cache"));
        Store slow = new io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore(track(database.openStore(
                "cache"))) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                WriteResult result = super.write(writes);
                pause(60); // later than the overlap
                return result;
            }
        };
        InternalPollingStore store = polling(slow, LONG);
        long first = put(other);
        long newer = put(other);

        WriteResult result = store.write(List.of(entry("h1", "decided on the first").ifVersion(first)));

        assertThat(result.refused()).as("refused by the newer row").isNotEmpty();
        pause(100);
        assertThat(version()).as("the newer row as its writer wrote it").isEqualTo(newer);
        assertThat(announcedTheKey()).as("announced as it is, at the version its writer holds").isTrue();
    }

    @Test
    @Covers(operations = {Operation.POLL, Operation.INVALIDATE_ALL}, seams = Seam.STORE_CALL,
            faults = Fault.SLOWER_THAN_WINDOW)
    void a_row_hidden_by_the_cut_off_stays_hidden_when_announced() {
        InMemoryStore other = track(database.openFeed("cache"));
        Store slow = new io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore(track(database.openStore(
                "cache"))) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                WriteResult conflicts = super.write(writes);
                // the core's invalidateAll: the write is before the control row, its call returns after it
                other.write(List.of(Write.value(Store.CONTROL_HASH, new byte[0], new byte[0], 1L << 41)));
                pause(60);
                return conflicts;
            }
        };
        InternalPollingStore store = polling(slow, LONG);

        long written = put(store);
        await(this::announcedTheKey);

        Map<String, Row> read = other.read(List.of("h1", Store.CONTROL_HASH), LONG);
        assertThat(read.get("h1").version()).as("its version as written").isEqualTo(written);
        assertThat(read.get("h1").age()).as("hidden by the control row")
                .isGreaterThanOrEqualTo(read.get(Store.CONTROL_HASH).age());
    }

    // a scan counts its window back from when its statement runs: two polls waiting longer than the one before them
    // by more than the overlap (a pool's connections all taken at once) left a write just after that poll in no
    // window, and nothing told (the audit by bug class, 2026-12-14, candidate C: "a poll's window moved on by its
    // statement's wait"). Reported as a gap now, the copies checked; a store slow alike at every poll causes none
    @Test
    @Covers(operations = Operation.POLL, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_poll_waiting_longer_than_the_one_before_by_more_than_the_overlap_misses_nothing_untold() {
        InternalPollingStore store = polling(track(database.openStore("cache")), Duration.ofSeconds(10));
        RecordingListener observer = new RecordingListener();
        track(store.subscribe(observer));
        pause(100);
        AtomicInteger slowPolls = new AtomicInteger();
        CountDownLatch slowStarted = new CountDownLatch(1);
        beforeScan = () -> {
            if (slowPolls.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                slowStarted.countDown();
                pause(200);
            }
        };

        slowPolls.set(2);
        await(() -> slowStarted.getCount() == 0);
        put(track(database.openStore("cache")));
        await(() -> slowPolls.get() == 0);
        observer.settle(Duration.ofMillis(300));

        assertThat(observer.gaps() > 0 || observer.messages().stream().anyMatch(change -> "h1".equals(change.hash())))
                .as("the write delivered, or a gap told").isTrue();
    }

    @Test
    void polls_alike_slow_cause_no_gap() {
        InternalPollingStore store = polling(track(database.openStore("cache")), Duration.ofSeconds(10));
        RecordingListener observer = new RecordingListener();
        track(store.subscribe(observer));
        beforeScan = () -> pause(100); // five times the overlap, at every poll
        pause(300);
        int before = observer.gaps();

        put(track(database.openStore("cache")));

        observer.await(messages -> messages.stream().anyMatch(change -> "h1".equals(change.hash())),
                Duration.ofSeconds(5));
        assertThat(observer.gaps()).as("no gap after the first slow poll").isEqualTo(before);
    }

    // polls failing

    @Test
    void polls_failing_shorter_than_the_grace_period_lose_nothing_longer_report_a_loss() {
        InternalPollingStore store = polling(track(database.openStore("cache")), Duration.ofMillis(300));
        RecordingListener observer = new RecordingListener();
        ChangeSubscription subscription = track(store.subscribe(observer));

        database.setDown(true);
        pause(100);
        database.setDown(false);
        store.write(List.of(entry("h1", "after a short failure")));
        observer.await(messages -> messages.stream().anyMatch(message -> "h1".equals(message.hash())),
                Duration.ofSeconds(5));
        assertThat(observer.awaitLosses(0, Duration.ZERO)).isZero();

        database.setDown(true);
        observer.awaitLosses(1, Duration.ofSeconds(5));
        database.setDown(false);
        subscription.resume();
        store.write(List.of(entry("h2", "after the resume")));

        List<Change> messages = observer.await(received -> received.stream()
                .anyMatch(message -> "h2".equals(message.hash())), Duration.ofSeconds(5));
        assertThat(messages).anyMatch(message -> message.kind() == Change.Kind.WRITTEN && "h2".equals(message.hash()));
    }

    // the control row is in every scan, and each of its versions delivered once, also over a loss: forgotten while the
    // polls failed, its unchanged version was delivered again after the resume, which the core, its record of the
    // control row cleared by the resume's gap, took for a new invalidateAll and dropped every copy confirmed by that gap
    // (found 2026-12-14 by the review of an instance's own action taken for another's)
    @Test
    @Covers(operations = Operation.POLL, seams = Seam.FEED, faults = Fault.LOSS)
    void the_control_row_is_not_delivered_again_after_a_loss() {
        InternalPollingStore store = polling(track(database.openStore("cache")), Duration.ofMillis(300));
        RecordingListener observer = new RecordingListener();
        ChangeSubscription subscription = track(store.subscribe(observer));
        store.writeControl(Write.value(Store.CONTROL_HASH, new byte[0], new byte[0], CLOCK.fresh()), Instant.now());
        observer.await(messages -> messages.stream().anyMatch(message -> Store.CONTROL_HASH.equals(message.hash())),
                Duration.ofSeconds(5));

        database.setDown(true);
        observer.awaitLosses(1, Duration.ofSeconds(5));
        pause(200); // past twice the overlap: what the polls delivered before is forgotten
        database.setDown(false);
        subscription.resume();
        store.write(List.of(entry("h1", "after the resume")));
        observer.await(received -> received.stream().anyMatch(message -> "h1".equals(message.hash())),
                Duration.ofSeconds(5));
        pause(100);

        assertThat(observer.messages()).filteredOn(message -> Store.CONTROL_HASH.equals(message.hash()))
                .as("the control row's one version").hasSize(1);
    }

    // polling together (VISION.md, "One poll per table, not per cache"): the stores of one table, one call per poll

    // the scan of one store of the table, counting the group's calls made through it and the single scans
    private final class Counted implements ChangeScan {

        private final InMemoryStore delegate = track(database.openFeed("cache"));
        private final AtomicInteger groupCalls;
        private final AtomicInteger scans;
        private final AtomicBoolean failNext;
        // as an adapter releasing what its store holds on close: every call refused from then on
        private final AtomicBoolean released = new AtomicBoolean();

        Counted(AtomicInteger groupCalls, AtomicInteger scans, AtomicBoolean failNext) {
            this.groupCalls = groupCalls;
            this.scans = scans;
            this.failNext = failNext;
        }

        @Override
        public List<Change> changedWithin(Duration within) {
            refuseIfReleased();
            scans.incrementAndGet();
            return delegate.changedWithin(within);
        }

        @Override
        public void announce(Collection<String> hashes) {
            refuseIfReleased();
            delegate.announce(hashes);
        }

        void release() {
            released.set(true);
        }

        private void refuseIfReleased() {
            if (released.get()) {
                throw new IllegalStateException("released");
            }
        }

        @Override
        public Object scanGroup() {
            return delegate.scanGroup();
        }

        @Override
        public Map<ChangeScan, List<Change>> changedWithin(Map<ChangeScan, Duration> scanned) {
            refuseIfReleased();
            groupCalls.incrementAndGet();
            if (failNext.getAndSet(false)) {
                throw new StoreException("A group scan failed, induced by the test", null, false, true);
            }
            return ChangeScan.super.changedWithin(scanned);
        }
    }

    private InternalPollingStore pollingTogether(AtomicInteger groupCalls, AtomicInteger scans,
                                                 AtomicBoolean failNext) {
        return pollingThrough(new Counted(groupCalls, scans, failNext));
    }

    private InternalPollingStore pollingThrough(Counted scan) {
        return track(new InternalPollingStore("test", track(database.openStore("cache")), scan, POLL,
                Duration.ofMillis(20), LONG, Duration.ofMillis(20), executor, InternalEnvironment.REAL));
    }

    // the group's call goes through a member polled now, not the scan the group was made with: an adapter may release
    // what its store holds on close, which would fail every later poll of the others (found reviewing 2026-12-09)
    @Test
    void a_group_outlives_the_store_it_was_made_with() {
        AtomicInteger groupCalls = new AtomicInteger();
        AtomicInteger scans = new AtomicInteger();
        AtomicBoolean failNext = new AtomicBoolean();
        Counted firstScan = new Counted(groupCalls, scans, failNext);
        InternalPollingStore first = pollingThrough(firstScan);
        InternalPollingStore second = pollingTogether(groupCalls, scans, failNext);
        RecordingListener secondObserver = new RecordingListener();
        ChangeSubscription firstSubscription = first.subscribe(new RecordingListener());
        track(second.subscribe(secondObserver));

        firstSubscription.close();
        firstScan.release();
        second.write(List.of(entry("h1", "v")));

        assertThat(secondObserver.await(messages -> messages.stream().anyMatch(message -> "h1".equals(message.hash())),
                Duration.ofSeconds(5))).anyMatch(message -> "h1".equals(message.hash()));
    }

    @Test
    void the_stores_of_one_table_are_polled_in_one_call_each_getting_its_own_changes() {
        AtomicInteger groupCalls = new AtomicInteger();
        AtomicInteger scans = new AtomicInteger();
        AtomicBoolean failNext = new AtomicBoolean();
        InternalPollingStore first = pollingTogether(groupCalls, scans, failNext);
        InternalPollingStore second = pollingTogether(groupCalls, scans, failNext);
        RecordingListener firstObserver = new RecordingListener();
        RecordingListener secondObserver = new RecordingListener();
        ChangeSubscription firstSubscription = first.subscribe(firstObserver);
        ChangeSubscription secondSubscription = second.subscribe(secondObserver);

        first.write(List.of(entry("h1", "v")));

        firstObserver.await(messages -> messages.stream().anyMatch(message -> "h1".equals(message.hash())),
                Duration.ofSeconds(5));
        secondObserver.await(messages -> messages.stream().anyMatch(message -> "h1".equals(message.hash())),
                Duration.ofSeconds(5));
        pause(200);
        firstSubscription.close();
        secondSubscription.close();
        pause(100); // a poll in progress ends
        int calls = groupCalls.get();
        assertThat(calls).as("polled at all").isPositive();
        assertThat(scans.get()).as("each call scans both stores, no store polled on its own")
                .isEqualTo(2 * calls);
        pause(200);
        assertThat(groupCalls.get()).as("no poll after the last close").isEqualTo(calls);
    }

    @Test
    void a_store_joining_later_is_polled_in_the_same_call_and_one_leaving_does_not_stop_the_others() {
        AtomicInteger groupCalls = new AtomicInteger();
        AtomicInteger scans = new AtomicInteger();
        AtomicBoolean failNext = new AtomicBoolean();
        InternalPollingStore first = pollingTogether(groupCalls, scans, failNext);
        InternalPollingStore second = pollingTogether(groupCalls, scans, failNext);
        RecordingListener firstObserver = new RecordingListener();
        RecordingListener secondObserver = new RecordingListener();
        ChangeSubscription firstSubscription = first.subscribe(firstObserver);
        pause(100);
        track(second.subscribe(secondObserver));

        first.write(List.of(entry("h1", "v")));
        secondObserver.await(messages -> messages.stream().anyMatch(message -> "h1".equals(message.hash())),
                Duration.ofSeconds(5));
        firstSubscription.close();
        first.write(List.of(entry("h2", "v")));

        secondObserver.await(messages -> messages.stream().anyMatch(message -> "h2".equals(message.hash())),
                Duration.ofSeconds(5));
        assertThat(firstObserver.messages()).noneMatch(message -> "h2".equals(message.hash()));
    }

    @Test
    void a_failed_group_scan_is_a_gap_for_every_member() {
        AtomicInteger groupCalls = new AtomicInteger();
        AtomicInteger scans = new AtomicInteger();
        AtomicBoolean failNext = new AtomicBoolean();
        InternalPollingStore first = pollingTogether(groupCalls, scans, failNext);
        InternalPollingStore second = pollingTogether(groupCalls, scans, failNext);
        RecordingListener firstObserver = new RecordingListener();
        RecordingListener secondObserver = new RecordingListener();
        track(first.subscribe(firstObserver));
        track(second.subscribe(secondObserver));

        failNext.set(true);

        assertThat(firstObserver.awaitGaps(1, Duration.ofSeconds(5))).isEqualTo(1);
        assertThat(secondObserver.awaitGaps(1, Duration.ofSeconds(5))).isEqualTo(1);
    }
}
