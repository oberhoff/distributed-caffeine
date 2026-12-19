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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.assumeWithin;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The contract of {@link ChangeScan}, one test (or more) per point, named after it ({@code contractN_...}); run by
 * every store that offers a scan, against the fixture's stores.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("resource") // every store a test opens is closed after it (@AfterEach)
public abstract class ChangeScanContractTest extends AbstractContractTest {

    private ChangeScan scanning(Store store) {
        assumeTrue(store instanceof ChangeScan, "the store offers no change scan");
        return (ChangeScan) store;
    }

    private static Map<String, Change> byHash(List<Change> changes) {
        return changes.stream().collect(Collectors.toMap(Change::hash, Function.identity()));
    }

    // contract point 1: every row written within the window, with its latest state and version

    @Test
    @Produces(stores = RealStore.JDBC, faults = Fault.DUPLICATED)
    void contract1_every_row_written_within_the_window_is_reported_with_its_latest_state_and_version() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        writer.write(List.of(entry("expired", "e")));
        pause(60);
        writer.expire(Duration.ofMillis(50), nextVersion(), ALL);
        // at the version given, or at one of the store's own
        long expired = writer.read(List.of("expired"), LONG).get("expired").version();
        writer.write(List.of(entry("value", "v1")));
        long value = written(writer, entry("value", "v2"));
        long tombstone = written(writer, tombstone("tombstone"));

        Map<String, Change> changes = byHash(scan.changedWithin(Duration.ofSeconds(10)));

        assertThat(changes).containsEntry("value", new Change(Change.Kind.WRITTEN, "value", value))
                .containsEntry("tombstone", new Change(Change.Kind.INVALIDATED, "tombstone", tombstone))
                .containsEntry("expired", new Change(Change.Kind.EXPIRED, "expired", expired));
    }

    @Test
    void contract1_a_row_written_before_the_window_may_be_left_out_and_one_after_it_is_not() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        writer.write(List.of(entry("before", "v")));
        pause(1_500);
        long started = System.nanoTime();
        writer.write(List.of(entry("within", "v")));

        // wide margins on both sides; inconclusive if the later row left the window all the same
        Map<String, Change> changes = byHash(scan.changedWithin(Duration.ofSeconds(1)));
        assumeWithin(started, Duration.ofSeconds(1), "the row within the window");

        assertThat(changes).containsKey("within").doesNotContainKey("before");
    }

    @Test
    void contract1_a_touch_is_not_reported() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        long version = written(writer, entry("touched", "v").expiring(Duration.ofMinutes(1)));
        pause(1_500);
        assertThat(writer.touch(List.of(new Touch("touched", version, Duration.ofHours(1))))).isEqualTo(1);

        // wide margins, as for a row written before the window
        assertThat(byHash(scan.changedWithin(Duration.ofSeconds(1)))).doesNotContainKey("touched");
    }

    @Test
    void contract1_a_write_of_the_control_row_is_reported_like_any_row() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        long control = written(writer, control());

        assertThat(byHash(scan.changedWithin(Duration.ofSeconds(10))))
                .containsEntry(Store.CONTROL_HASH, new Change(Change.Kind.WRITTEN, Store.CONTROL_HASH, control));
    }

    // contract point 2: the control row in every scan, whatever its write time

    @Test
    void contract2_the_control_row_is_reported_whatever_its_write_time() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        long control = writtenControl(writer, writer.time().minus(Duration.ofHours(1)));
        pause(1_500);

        assertThat(byHash(scan.changedWithin(Duration.ofSeconds(1))))
                .containsEntry(Store.CONTROL_HASH, new Change(Change.Kind.WRITTEN, Store.CONTROL_HASH, control));
    }

    // contract point 3: an announced row reported again, nothing of it changed

    @Test
    void contract3_an_announced_row_is_reported_again_with_nothing_of_it_changed() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        long version = written(writer, entry("announced", "v").expiring(Duration.ofHours(1)));
        pause(1_500);
        Row before = writer.read(List.of("announced"), LONG).get("announced");

        scan.announce(List.of("announced"));

        // wide margins, as for a row written before the window
        assertThat(byHash(scan.changedWithin(Duration.ofSeconds(1))))
                .containsEntry("announced", new Change(Change.Kind.WRITTEN, "announced", version));
        Row after = writer.read(List.of("announced"), LONG).get("announced");
        assertThat(after.version()).as("its version").isEqualTo(version);
        assertThat(after.value()).as("its value").isEqualTo(before.value());
        assertThat(after.age()).as("its write time: as old as before, or older").isGreaterThanOrEqualTo(before.age());
        assertThat(after.expiresAfter()).as("its own maximum age, from its write time")
                .isEqualTo(before.expiresAfter());
    }

    @Test
    void contract3_an_announced_row_the_control_row_hides_stays_hidden() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        writer.write(List.of(entry("hidden", "v")));
        pause(2);
        writer.write(List.of(control()));

        scan.announce(List.of("hidden"));

        Map<String, Row> read = writer.read(List.of("hidden", Store.CONTROL_HASH), LONG);
        assertThat(read.get("hidden").age()).as("written at or before the control row still")
                .isGreaterThanOrEqualTo(read.get(Store.CONTROL_HASH).age());
    }

    @Test
    void contract3_announcing_a_missing_row_creates_none() {
        Store writer = open();
        ChangeScan scan = scanning(open());

        scan.announce(List.of("missing"));

        assertThat(writer.read(List.of("missing"), LONG)).isEmpty();
        assertThat(byHash(scan.changedWithin(Duration.ofSeconds(10)))).doesNotContainKey("missing");
    }

    // contract point 4: deletes report nothing

    @Test
    void contract4_deleted_rows_report_nothing() {
        Store writer = open();
        ChangeScan scan = scanning(open());
        writer.write(List.of(entry("pruned", "v")));
        pause(2);
        writer.write(List.of(entry("kept", "v")));
        writer.write(List.of(tombstone("tombstone")));
        assertThat(writer.pruneToSize(1, Duration.ZERO, ALL)).isEqualTo(1);
        assertThat(writer.pruneTombstones(Duration.ZERO, ALL)).isEqualTo(1);

        assertThat(byHash(scan.changedWithin(Duration.ofSeconds(10)))).containsOnlyKeys("kept");
    }

    // a reported row visible at once on other connections (VISION.md, "Phase 4, the work list", item 1): each row a
    // scan reports as written read at once through the scanning store, as the core reads it, under concurrent writes
    // to the same rows. A store reporting a row before such a read shows it fails it; the cells catalog.Exclusions
    // holds for that stay excluded only while no adapter does
    @Test
    void contract1_a_reported_row_is_visible_at_once_on_other_connections() throws Exception {
        Store scanning = open();
        ChangeScan scan = scanning(scanning);
        List<Store> writers = List.of(open(), open());
        List<String> hashes = List.of("v0", "v1", "v2", "v3", Store.CONTROL_HASH);
        Queue<String> violations = new ConcurrentLinkedQueue<>();
        AtomicInteger checked = new AtomicInteger();
        boolean writing = true;
        ExecutorService pool = Executors.newFixedThreadPool(writers.size());
        try {
            List<Future<?>> writes = new ArrayList<>();
            for (Store writer : writers) {
                writes.add(pool.submit(() -> {
                    ThreadLocalRandom random = ThreadLocalRandom.current();
                    for (int i = 0; i < 300; i++) {
                        String hash = hashes.get(random.nextInt(hashes.size()));
                        writer.write(List.of(hash.equals(Store.CONTROL_HASH) ? control() : entry(hash, "w" + i)));
                    }
                    return null;
                }));
            }
            while (writing) {
                writing = writes.stream().anyMatch(write -> !write.isDone());
                for (Change change : scan.changedWithin(Duration.ofSeconds(2))) {
                    if (change.kind() != Change.Kind.WRITTEN) {
                        continue;
                    }
                    Row row = scanning.read(List.of(change.hash()), LONG).get(change.hash());
                    long seen = row == null ? -1 : row.version();
                    if (seen < change.version()) {
                        violations.add(change + " reported, a read saw " + seen);
                    }
                    checked.incrementAndGet();
                }
            }
            for (Future<?> write : writes) {
                write.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(checked.get()).as("rows read at once").isGreaterThan(hashes.size());
        assertThat(violations).as("reported rows a read at once did not show (" + checked + " checked)").isEmpty();
    }

    // contract point 5: the own cache's rows only

    @Test
    void contract5_a_scan_reports_nothing_of_another_cache() {
        Store theirs = openOther();
        ChangeScan scan = scanning(open());
        theirs.write(List.of(entry("h1", "theirs")));
        theirs.write(List.of(tombstone("h2")));

        assertThat(scan.changedWithin(Duration.ofSeconds(10))).isEmpty();
    }

    // the group call (scanGroup, changedWithin(Map)): each scan gets what it gets alone

    @Test
    void a_group_scan_reports_each_scan_its_own_rows_by_its_own_window() {
        Store mineWriter = open();
        Store theirsWriter = openOther();
        ChangeScan mine = scanning(open());
        ChangeScan theirs = scanning(openOther());
        assumeTrue(Objects.equals(mine.scanGroup(), theirs.scanGroup()), "the two caches are not scanned together");
        mineWriter.write(List.of(entry("before", "v")));
        long control = writtenControl(mineWriter, mineWriter.time().minus(Duration.ofHours(1)));
        theirsWriter.write(List.of(entry("theirs-before", "v")));
        pause(1_500);
        mineWriter.write(List.of(entry("within", "v")));
        theirsWriter.write(List.of(entry("theirs-within", "v")));
        Map<ChangeScan, Duration> windows = new LinkedHashMap<>();
        windows.put(mine, Duration.ofSeconds(1));
        windows.put(theirs, Duration.ofSeconds(10));

        Map<ChangeScan, List<Change>> changes = mine.changedWithin(windows);

        // the control row whatever its write time, as alone (contract point 2); the other cache's rows by its window
        assertThat(byHash(changes.get(mine))).containsKey("within")
                .containsEntry(Store.CONTROL_HASH, new Change(Change.Kind.WRITTEN, Store.CONTROL_HASH, control))
                .doesNotContainKeys("before", "theirs-before", "theirs-within");
        assertThat(byHash(changes.get(theirs))).containsKeys("theirs-before", "theirs-within")
                .doesNotContainKeys("before", "within", Store.CONTROL_HASH);
    }

    @Test
    void a_group_scan_reports_what_the_scans_report_alone() {
        Store writer = open();
        Store theirsWriter = openOther();
        ChangeScan mine = scanning(open());
        ChangeScan theirs = scanning(openOther());
        assumeTrue(Objects.equals(mine.scanGroup(), theirs.scanGroup()), "the two caches are not scanned together");
        long value = written(writer, entry("value", "v"));
        long tombstone = written(writer, tombstone("tombstone"));
        long theirsValue = written(theirsWriter, entry("value", "theirs"));
        Map<ChangeScan, Duration> windows = new LinkedHashMap<>();
        windows.put(mine, Duration.ofSeconds(10));
        windows.put(theirs, Duration.ofSeconds(10));

        Map<ChangeScan, List<Change>> changes = theirs.changedWithin(windows);

        assertThat(byHash(changes.get(mine))).containsOnly(
                Map.entry("value", new Change(Change.Kind.WRITTEN, "value", value)),
                Map.entry("tombstone", new Change(Change.Kind.INVALIDATED, "tombstone", tombstone)));
        assertThat(byHash(changes.get(theirs)))
                .containsOnly(Map.entry("value", new Change(Change.Kind.WRITTEN, "value", theirsValue)));
        assertThat(byHash(changes.get(mine))).isEqualTo(byHash(mine.changedWithin(Duration.ofSeconds(10))));
    }

    // a store wrapping one of the group's, its group passed on (a decorator forwarding every method): scanned on its
    // own, through itself, never refused (a refusal failed every poll of the wrapped cache: found 2026-12-08 by
    // ManyCachesExperiment's counting wrapper)
    @Test
    void a_group_scan_scans_a_wrapping_scan_through_itself() {
        Store writer = open();
        Store theirsWriter = openOther();
        ChangeScan mine = scanning(open());
        ChangeScan theirs = scanning(openOther());
        AtomicInteger throughWrapper = new AtomicInteger();
        ChangeScan wrapper = new ChangeScan() {
            @Override
            public List<Change> changedWithin(Duration within) {
                throughWrapper.incrementAndGet();
                return mine.changedWithin(within);
            }

            @Override
            public void announce(Collection<String> hashes) {
                mine.announce(hashes);
            }

            @Override
            public @Nullable Object scanGroup() {
                return mine.scanGroup();
            }
        };
        long value = written(writer, entry("value", "v"));
        long theirsValue = written(theirsWriter, entry("value", "theirs"));
        Map<ChangeScan, Duration> windows = new LinkedHashMap<>();
        windows.put(wrapper, Duration.ofSeconds(10));
        windows.put(theirs, Duration.ofSeconds(10));

        Map<ChangeScan, List<Change>> changes = theirs.changedWithin(windows);

        assertThat(byHash(changes.get(wrapper)))
                .containsOnly(Map.entry("value", new Change(Change.Kind.WRITTEN, "value", value)));
        assertThat(byHash(changes.get(theirs)))
                .containsOnly(Map.entry("value", new Change(Change.Kind.WRITTEN, "value", theirsValue)));
        assertThat(throughWrapper).hasValue(1);
    }
}
