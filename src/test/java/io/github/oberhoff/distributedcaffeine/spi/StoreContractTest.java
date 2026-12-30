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
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.assumeWithin;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The storage contract ({@link Store}), run against every store implementation, with or without a change feed: the
 * reference store, a store offering only storage, and each adapter.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("resource") // every store a test opens is closed after it (@AfterEach)
public abstract class StoreContractTest extends AbstractContractTest {

    // contract point 1: the version is the one the write carried, stored as given; the store only compares it

    @Test
    void contract1_an_advancing_write_applies_only_above_the_stored_version() {
        assumeFalse(fixture.assigns(1), "an assigning store refuses no advance: see the test below");
        Store writer = open();
        Store reader = open();
        long[][] steps = {{900, 900}, {5, 900}, {1L << 50, 1L << 50}, {6, 1L << 50}, {(1L << 50) + 1, (1L << 50) + 1}};
        for (long[] step : steps) {
            Set<String> refused =
                    writer.write(List.of(Write.value("h1", new byte[]{1}, new byte[]{1}, step[0]))).refused();
            assertThat(refused).as("version " + step[0]).isEqualTo(step[0] == step[1] ? Set.of() : Set.of("h1"));
            assertThat(reader.read(List.of("h1"), LONG).get("h1").version()).as("only grows").isEqualTo(step[1]);
            assertThat(reader.readVersions(List.of("h1"), LONG).versions()).containsEntry("h1", step[1]);
        }
        assertThat(writer.write(List.of(Write.tombstone("h1", 3))).refused()).as("a tombstone below")
                .containsExactly("h1");
        writer.write(List.of(Write.tombstone("h1", 1L << 51)));
        assertThat(reader.read(List.of("h1"), LONG).get("h1").version()).as("a tombstone above").isEqualTo(1L << 51);
        assertThat(writer.write(List.of(Write.tombstone("h1", 1L << 51))).refused()).as("an equal one")
                .containsExactly("h1");
    }

    // a batch of advances, as putAll writes one: each refused or applied as by itself (stores may write a batch other
    // than one key at a time, the JDBC store in one statement)
    @Test
    void contract1_a_batch_of_advances_applies_each_only_above_its_stored_version() {
        assumeFalse(fixture.assigns(5), "an assigning store refuses no advance");
        Store writer = open();
        Store reader = open();
        long base = nextVersion();
        writer.write(List.of(Write.value("below", bytes("kb"), bytes("b0"), base),
                Write.value("equal", bytes("ke"), bytes("e0"), base),
                Write.value("above", bytes("ka"), bytes("a0"), base + 100),
                Write.value("removed", bytes("kr"), bytes("r0"), base)));

        Set<String> refused = writer.write(List.of(
                Write.value("below", bytes("kb"), bytes("b1"), base + 10),
                Write.value("equal", bytes("ke"), bytes("e1"), base),
                Write.value("above", bytes("ka"), bytes("a1"), base + 10),
                Write.value("new", bytes("kn"), bytes("n1"), base + 10),
                Write.tombstone("removed", base + 10))).refused();

        assertThat(refused).containsExactlyInAnyOrder("equal", "above");
        Map<String, Row> rows = reader.read(List.of("below", "equal", "above", "new", "removed"), LONG);
        assertThat(value(rows.get("below"))).isEqualTo("b1");
        assertThat(rows.get("below").version()).isEqualTo(base + 10);
        assertThat(value(rows.get("equal"))).as("untouched").isEqualTo("e0");
        assertThat(value(rows.get("above"))).as("untouched").isEqualTo("a0");
        assertThat(rows.get("above").version()).isEqualTo(base + 100);
        assertThat(value(rows.get("new"))).isEqualTo("n1");
        assertThat(rows.get("removed").state()).isEqualTo(State.TOMBSTONE);
        assertThat(rows.get("removed").version()).isEqualTo(base + 10);
    }

    // a batch larger than a store's chunks, by count and by bytes (3 MB of values), refused per key across them
    @Test
    void contract1_a_large_batch_of_advances_applies_each_only_above_its_stored_version() {
        assumeFalse(fixture.assigns(1_500), "an assigning store refuses no advance");
        Store writer = open();
        byte[] large = new byte[2_048];
        long base = nextVersion();
        List<Write> first = new ArrayList<>();
        for (int i = 0; i < 1_500; i++) {
            first.add(Write.value("h" + i, bytes("k" + i), large, base + 2L * i));
        }
        assertThat(writer.write(first).refused()).isEmpty();

        // every third key below its stored version, the others above
        List<Write> second = new ArrayList<>();
        Set<String> below = new java.util.HashSet<>();
        for (int i = 0; i < 1_500; i++) {
            boolean refusedOne = i % 3 == 0;
            if (refusedOne) {
                below.add("h" + i);
            }
            second.add(Write.value("h" + i, bytes("k" + i), bytes("v" + i), base + 2L * i + (refusedOne ? -1 : 1)));
        }
        assertThat(writer.write(second).refused()).isEqualTo(below);

        Map<String, Row> rows = writer.read(second.stream().map(Write::hash).toList(), LONG);
        for (Write write : second) {
            Row row = rows.get(write.hash());
            boolean refusedOne = below.contains(write.hash());
            assertThat(row.version()).as(write.hash()).isEqualTo(write.version() + (refusedOne ? 1 : 0));
            assertThat(row.value()).as(write.hash()).isEqualTo(refusedOne ? large : write.value());
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void contract1_an_assigning_store_applies_every_advance_above_the_stored_version() {
        assumeTrue(fixture.assigns(1), "a store applying advances conditionally: see the test above");
        Store writer = open();
        Store reader = open();
        long stored = 0;
        for (long proposed : new long[]{nextVersion(), 5, nextVersion() + (1L << 40), 6}) {
            Write write = Write.value("h1", new byte[]{1}, new byte[]{1}, proposed);
            WriteResult result = writer.write(List.of(write));
            assertThat(result.refused()).as("proposed " + proposed).isEmpty();
            long version = result.version(write);
            assertThat(version).as("above the stored version").isGreaterThan(stored);
            assertThat(reader.read(List.of("h1"), LONG).get("h1").version()).as("as reported").isEqualTo(version);
            stored = version;
        }
        Write tombstone = Write.tombstone("h1", 3);
        WriteResult result = writer.write(List.of(tombstone));
        assertThat(result.refused()).as("a tombstone below too").isEmpty();
        assertThat(result.version(tombstone)).isGreaterThan(stored);
    }

    // a beat's version tells it from one on another primary, whatever that one's store counted (Store#HEARTBEAT_HASH):
    // from the proposal, never from a count of the store's own
    @Test
    void contract1_a_beat_is_applied_at_the_version_proposed_or_above() {
        Store writer = open();
        Store reader = open();
        // a counting store has counted some already
        writer.write(List.of(Write.value("h1", new byte[]{1}, new byte[]{1}, nextVersion())));
        for (int beat = 0; beat < 3; beat++) {
            Write write = Write.tombstone(Store.HEARTBEAT_HASH, nextVersion());
            WriteResult result = writer.write(List.of(write));
            assertThat(result.isRefused(write)).isFalse();
            assertThat(result.version(write)).as("beat " + beat).isGreaterThanOrEqualTo(write.version());
            assertThat(reader.read(List.of(Store.HEARTBEAT_HASH), LONG).get(Store.HEARTBEAT_HASH).version())
                    .as("as reported").isEqualTo(result.version(write));
        }
        // one proposed below the stored version (an instance whose clock is behind): above the stored one where assigned
        Row stored = reader.read(List.of(Store.HEARTBEAT_HASH), LONG).get(Store.HEARTBEAT_HASH);
        Write below = Write.tombstone(Store.HEARTBEAT_HASH, stored.version() - 1);
        WriteResult result = writer.write(List.of(below));
        assertThat(result.isRefused(below)).isEqualTo(!fixture.assigns(1));
        if (fixture.assigns(1)) {
            assertThat(result.version(below)).isGreaterThan(stored.version());
        }
    }

    @Test
    void contract1_a_conditional_write_compares_versions_for_equality_only() {
        Store writer = open();
        long stored = written(writer, Write.value("h1", new byte[]{1}, new byte[]{1}, nextVersion()));

        if (stored > 1) {
            assertThat(applied(writer, ifVersion(Write.value("h1", new byte[]{1}, new byte[]{2}, nextVersion()),
                    stored - 1))).as("a lower version").isFalse();
        }
        assertThat(applied(writer, ifVersion(Write.value("h1", new byte[]{1}, new byte[]{2}, nextVersion()),
                stored + 1))).as("a higher version").isFalse();
        long applied = written(writer, ifVersion(Write.value("h1", new byte[]{1}, new byte[]{2}, nextVersion()),
                stored));
        assertThat(writer.read(List.of("h1"), LONG).get("h1").version()).as("the same version").isEqualTo(applied);
    }

    // contract point 2: the age of a row comes from the store's clock; the ages of one read compare like the writes

    @Test
    void contract2_the_age_grows_with_the_store_clock() {
        Store writer = open();
        writer.write(List.of(entry("h1", "v1")));

        Duration first = writer.read(List.of("h1"), LONG).get("h1").age();
        pause(250);
        Duration second = writer.read(List.of("h1"), LONG).get("h1").age();

        assertThat(first).isBetween(Duration.ZERO, Duration.ofSeconds(5));
        assertThat(second.minus(first)).isBetween(Duration.ofMillis(200), Duration.ofSeconds(5));
    }

    @Test
    void contract2_the_ages_of_one_read_order_the_writes_as_they_happened() {
        Store writer = open();
        Store reader = open();
        writer.write(List.of(entry("a", "1")));
        pause(5);
        writer.write(List.of(control()));
        pause(5);
        writer.write(List.of(entry("c", "3")));

        Map<String, Row> rows = reader.read(List.of("a", Store.CONTROL_HASH, "c"), LONG);
        assertThat(rows.get("a").age()).as("written before the control row").isGreaterThan(
                rows.get(Store.CONTROL_HASH).age());
        assertThat(rows.get("c").age()).as("written after it").isLessThan(rows.get(Store.CONTROL_HASH).age());
        Map<String, Duration> ages = reader.readVersions(List.of("a", Store.CONTROL_HASH, "c"), LONG).ages();
        assertThat(ages.get("a")).as("and from a read of versions").isGreaterThan(ages.get(Store.CONTROL_HASH));
        assertThat(ages.get("c")).isLessThan(ages.get(Store.CONTROL_HASH));
    }

    @Test
    void contract2_time_reads_the_clock_of_the_write_times() {
        Store writer = open();
        writer.write(List.of(entry("before", "1")));
        pause(5);
        Instant mark = writer.time();
        writer.write(List.of(entry("after", "2")));
        pause(5);
        Instant later = writer.time();

        Map<String, Row> rows = writer.read(List.of("before", "after"), LONG);
        // the ages and the times from separate readings of the clock: compared with a margin for the reads between
        Duration sinceMark = Duration.between(mark, later);
        assertThat(rows.get("before").age()).as("written before the mark").isGreaterThan(sinceMark);
        assertThat(rows.get("after").age()).as("written after it").isLessThanOrEqualTo(
                sinceMark.plus(Duration.ofSeconds(5)));
        assertThat(sinceMark).as("the clock goes forward").isPositive();
    }

    // contract point 3: a read reflects every write confirmed before it began, on any instance

    @Test
    void contract3_a_read_on_another_instance_reflects_every_confirmed_write() {
        Store writer = open();
        Store reader = open();
        for (int round = 0; round < 20; round++) {
            long put = written(writer, entry("p", "v" + round));
            assertThat(reader.read(List.of("p"), LONG).get("p").version()).as("unconditional").isEqualTo(put);
            assertThat(reader.readVersions(List.of("p"), LONG).versions()).as("versions").containsEntry("p", put);

            long conditional = written(writer, ifVersion(entry("p", "c" + round), put));
            assertThat(reader.read(List.of("p"), LONG).get("p").version()).as("conditional")
                    .isEqualTo(conditional);

            long removed = written(writer, ifVersion(tombstone("p"), conditional));
            Row row = reader.read(List.of("p"), LONG).get("p");
            assertThat(row.version()).as("a tombstone").isEqualTo(removed);
            assertThat(row.state()).isEqualTo(State.TOMBSTONE);
        }
    }

    @Test
    void contract3_a_read_on_another_instance_reflects_a_confirmed_write_of_the_control_row() {
        Store writer = open();
        Store reader = open();
        writer.write(List.of(entry("a", "1"), entry("b", "2")));
        pause(5);

        long control = written(writer, control());

        Map<String, Row> rows = reader.read(List.of("a", "b", Store.CONTROL_HASH), LONG);
        assertThat(rows.get(Store.CONTROL_HASH).version()).isEqualTo(control);
        assertThat(rows.get(Store.CONTROL_HASH).state()).isEqualTo(State.VALUE);
        assertThat(rows.values()).as("rows before it are returned as they are, the core decides").hasSize(3)
                .allMatch(row -> row.state() == State.VALUE);
        assertThat(rows.get("a").age()).isGreaterThan(rows.get(Store.CONTROL_HASH).age());
    }

    // contract point 4: conditional writes are atomic per key

    @Test
    void contract4_concurrent_conditional_writes_on_one_version_have_one_winner() throws Exception {
        Store writer = open();
        long version = written(writer, entry("h1", "base"));

        int winners = race(8, store -> applied(store, ifVersion(entry("h1", "racer"), version)) ? 1 : 0);

        assertThat(winners).isEqualTo(1);
    }

    @Test
    void contract4_concurrent_creations_of_a_missing_row_have_one_winner() throws Exception {
        int winners = race(8, store -> applied(store, ifMissing(entry("h1", "creator"))) ? 1 : 0);

        assertThat(winners).isEqualTo(1);
    }

    // advances racing to create one row, on a store that assigns: none refused, each told a version of its own, the
    // row at the largest (found 2026-12-18 by the read at once of the change feed contract, point 6: on MongoDB 4.4 an
    // advance losing the race to insert was refused)
    @Test
    void contract4_concurrent_advances_creating_one_row_on_an_assigning_store_are_all_applied() throws Exception {
        assumeTrue(fixture.assigns(1), "a store applying advances conditionally refuses those below the stored one");
        for (int round = 0; round < 10; round++) {
            String hash = "h" + round;
            Set<Long> versions = java.util.concurrent.ConcurrentHashMap.newKeySet();
            int refused = race(8, store -> {
                Write write = entry(hash, "racer");
                WriteResult result = store.write(List.of(write));
                if (result.isRefused(write)) {
                    return 1;
                }
                versions.add(result.version(write));
                return 0;
            });
            assertThat(refused).as(hash + ": advances refused").isZero();
            assertThat(versions).as(hash + ": a version each").hasSize(8);
            assertThat(open().read(List.of(hash), LONG).get(hash).version()).as(hash + ": the largest")
                    .isEqualTo(java.util.Collections.max(versions));
        }
    }

    // batches of advances racing to create the same rows: an advance is refused only below the stored version, so
    // each row ends at the largest version written, and the batch that wrote it was told so (found 2026-12-18 with
    // the test above: MongoDB's batch refused an advance whose insert lost the race, whatever the winner's version).
    // On a store assigning batches' versions nothing is refused, and the row holds the last version assigned
    @Test
    void contract4_concurrent_batches_creating_the_same_rows_refuse_only_below_the_stored_version() throws Exception {
        for (int round = 0; round < 10; round++) {
            List<String> hashes = List.of("a" + round, "b" + round);
            Map<String, Long> largest = new java.util.concurrent.ConcurrentHashMap<>();
            Map<String, Long> confirmed = new java.util.concurrent.ConcurrentHashMap<>();
            java.util.concurrent.atomic.AtomicInteger refusals = new java.util.concurrent.atomic.AtomicInteger();
            race(8, store -> {
                List<Write> batch = new ArrayList<>();
                for (String hash : hashes) {
                    long version = nextVersion();
                    largest.merge(hash, version, Math::max);
                    batch.add(Write.value(hash, bytes("k-" + hash), bytes(Long.toString(version)), version));
                }
                WriteResult result = resultRetrying(store, batch);
                for (Write write : batch) {
                    if (result.isRefused(write)) {
                        refusals.incrementAndGet();
                    } else {
                        confirmed.merge(write.hash(), result.version(write), Math::max);
                    }
                }
                return 0;
            });
            Map<String, Row> rows = open().read(hashes, LONG);
            for (String hash : hashes) {
                long stored = rows.get(hash).version();
                if (fixture.assigns(hashes.size())) {
                    assertThat(refusals.get()).as(hash + ": advances refused").isZero();
                } else {
                    assertThat(stored).as(hash + ": at least the largest version proposed")
                            .isGreaterThanOrEqualTo(largest.get(hash));
                }
                assertThat(confirmed).as(hash + ": its writer told so").containsEntry(hash, stored);
            }
        }
    }

    @Test
    void contract4_concurrent_conditional_tombstones_on_one_version_have_one_winner() throws Exception {
        Store writer = open();
        long version = written(writer, entry("h1", "base"));

        int winners = race(8, store -> applied(store, ifVersion(tombstone("h1"), version)) ? 1 : 0);

        assertThat(winners).isEqualTo(1);
    }

    // concurrent batches of advances on the same keys, each at versions of its own, in an order of its own: every key
    // ends at the largest version written, and the batch that wrote it was told so. A store may reject a batch as a
    // whole (a deadlock between them, certainly not applied, retryable): it is tried again, as the core does
    @Test
    void contract4_concurrent_batches_of_advances_on_the_same_keys_end_at_the_largest_version() throws Exception {
        assumeFalse(fixture.assigns(20), "an assigning store refuses no advance");
        List<String> hashes = IntStream.range(0, 20).mapToObj(i -> "h" + i).toList();
        Map<String, Long> largest = new java.util.concurrent.ConcurrentHashMap<>();
        Map<String, Long> confirmed = new java.util.concurrent.ConcurrentHashMap<>();
        race(6, store -> {
            List<Write> batch = new ArrayList<>();
            List<String> order = new ArrayList<>(hashes);
            java.util.Collections.shuffle(order);
            for (String hash : order) {
                long version = nextVersion();
                largest.merge(hash, version, Math::max);
                batch.add(Write.value(hash, bytes("k-" + hash), bytes(Long.toString(version)), version));
            }
            for (int round = 0; round < 3; round++) {
                // a few rounds, each racer above the others' earlier ones now and then
                Set<String> refused = writeRetrying(store, batch);
                for (Write write : batch) {
                    if (!refused.contains(write.hash())) {
                        confirmed.merge(write.hash(), write.version(), Math::max);
                    }
                }
            }
            return 0;
        });

        Map<String, Row> rows = open().read(hashes, LONG);
        for (String hash : hashes) {
            assertThat(rows.get(hash).version()).as(hash + ": the largest version").isEqualTo(largest.get(hash));
            assertThat(value(rows.get(hash))).as(hash).isEqualTo(Long.toString(largest.get(hash)));
            assertThat(confirmed).as(hash + ": its writer told so").containsEntry(hash, largest.get(hash));
        }
    }

    private static Set<String> writeRetrying(Store store, List<Write> batch) {
        return resultRetrying(store, batch).refused();
    }

    // a batch written, a rejection as a whole tried again, as the core does
    private static WriteResult resultRetrying(Store store, List<Write> batch) {
        for (int attempt = 1; ; attempt++) {
            try {
                return store.write(batch);
            } catch (StoreException e) {
                if (!e.isRetryable() || e.isOutcomeUnknown() || attempt == 20) {
                    throw e;
                }
            }
        }
    }

    // contract point 5: maintenance is idempotent when run on several instances concurrently

    @Test
    void contract5_concurrent_expiry_expires_every_row_once() throws Exception {
        Store writer = open();
        Set<String> all = IntStream.range(0, 50).mapToObj(i -> "h" + i).collect(Collectors.toSet());
        for (String hash : all) {
            writer.write(List.of(entry(hash, "v")));
        }
        pause(100);

        int expired = race(4, store -> store.expire(Duration.ofMillis(50), nextVersion(), ALL));

        assertThat(expired).isEqualTo(50);
        assertThat(writer.read(all, LONG).values()).hasSize(50).allMatch(row -> row.state() == State.EXPIRED);
    }

    @Test
    void contract5_concurrent_expiry_expires_every_row_past_its_own_expiry_once() throws Exception {
        Store writer = open();
        Set<String> all = IntStream.range(0, 50).mapToObj(i -> "h" + i).collect(Collectors.toSet());
        for (String hash : all) {
            writer.write(List.of(entry(hash, "v").expiring(Duration.ofMillis(50))));
        }
        pause(100);

        int expired = race(4, store -> store.expire(LONG, nextVersion(), ALL));

        assertThat(expired).isEqualTo(50);
        assertThat(writer.read(all, LONG).values()).hasSize(50).allMatch(row -> row.state() == State.EXPIRED);
    }

    @Test
    void contract5_concurrent_size_pruning_keeps_exactly_the_maximum() throws Exception {
        Store writer = open();
        for (int i = 0; i < 40; i++) {
            writer.write(List.of(entry("h" + i, "v")));
        }

        int pruned = race(4, store -> store.pruneToSize(10, Duration.ZERO, ALL));

        assertThat(pruned).isEqualTo(30);
        Set<String> all = IntStream.range(0, 40).mapToObj(i -> "h" + i).collect(Collectors.toSet());
        assertThat(writer.read(all, LONG)).hasSize(10);
    }

    // contract point 6: keys and values byte for byte; only the store's own cache

    private static byte[] allBytes(int offset) {
        byte[] bytes = new byte[256];
        for (int index = 0; index < bytes.length; index++) {
            bytes[index] = (byte) (index + offset);
        }
        return bytes;
    }

    @Test
    void contract6_keys_and_values_come_back_byte_for_byte() {
        Store writer = open();
        byte[] key = allBytes(0);
        byte[] value = allBytes(7);

        long version = written(writer, Write.value("h1", key, value, nextVersion()));

        Row row = open().read(List.of("h1"), LONG).get("h1");
        assertThat(row.key()).isEqualTo(key);
        assertThat(row.value()).isEqualTo(value);
        writer.write(List.of(ifVersion(tombstone("h1"), version)));
        assertThat(open().read(List.of("h1"), LONG).get("h1").key()).as("a tombstone keeps the key")
                .isEqualTo(key);
    }

    @Test
    void contract6_a_store_touches_only_its_own_caches_rows() {
        Store ours = open();
        Store theirs = openOther();
        long version = written(ours, entry("h1", "ours"));
        theirs.write(List.of(entry("h1", "theirs"), entry("h2", "theirs")));
        pause(60);

        theirs.write(List.of(control()));
        theirs.expire(Duration.ofMillis(50), nextVersion(), ALL);
        theirs.pruneToSize(0, Duration.ZERO, ALL);
        theirs.pruneTombstones(Duration.ZERO, ALL);
        assertThat(theirs.write(List.of(ifVersion(tombstone("h1"), version))).refused()).as("not our row")
                .containsExactly("h1");

        Map<String, Row> rows = ours.read(List.of("h1", "h2"), LONG);
        assertThat(rows).containsOnlyKeys("h1");
        assertThat(value(rows.get("h1"))).isEqualTo("ours");
        assertThat(rows.get("h1").state()).as("not expired, not invalidated").isEqualTo(State.VALUE);
        assertThat(rows.get("h1").version()).isEqualTo(version);
    }

    // contract point 7: the semantics of every method

    @Test
    void contract7_read_returns_values_tombstones_and_expired_rows_and_omits_missing_ones() {
        Store writer = open();
        writer.write(List.of(entry("value", "v"), entry("expired", "v")));
        writer.write(List.of(tombstone("tombstone")));
        pause(60);
        writer.expire(Duration.ofMillis(50), nextVersion(), ALL);
        writer.write(List.of(entry("fresh", "f")));

        Map<String, Row> rows = writer.read(List.of("value", "expired", "tombstone", "fresh", "missing"), LONG);

        // "value" was expired together with "expired"; "fresh" was written after
        assertThat(rows.keySet()).containsExactlyInAnyOrder("value", "expired", "tombstone", "fresh");
        assertThat(rows.get("fresh").state()).isEqualTo(State.VALUE);
        assertThat(value(rows.get("fresh"))).isEqualTo("f");
        assertThat(rows.get("expired").state()).isEqualTo(State.EXPIRED);
        assertThat(rows.get("expired").value()).isNull();
        assertThat(rows.get("tombstone").state()).isEqualTo(State.TOMBSTONE);
        assertThat(rows.get("tombstone").value()).isNull();
    }

    @Test
    void contract7_read_returns_value_rows_older_than_the_maximum_age_as_expired_with_their_version() {
        Store writer = open();
        long old = written(writer, entry("old", "o"));
        pause(1_500);
        long young = written(writer, entry("young", "y"));

        // wide margins on both sides: a slow runner may take hundreds of milliseconds between two calls (found on
        // GitHub with 100 ms and 60 ms)
        Duration maxAge = Duration.ofSeconds(1);
        Map<String, Row> rows = writer.read(List.of("old", "young"), maxAge);
        assertThat(rows.get("old").state()).isEqualTo(State.EXPIRED);
        assertThat(rows.get("old").value()).isNull();
        assertThat(rows.get("old").version()).as("so that a write can be conditioned on it").isEqualTo(old);
        assertThat(rows.get("young").state()).isEqualTo(State.VALUE);
        assertThat(rows.get("young").version()).isEqualTo(young);
        assertThat(writer.readVersions(List.of("old", "young"), maxAge).versions().keySet()).containsExactly("young");
        assertThat(writer.read(List.of("old", "young"), LONG).values()).hasSize(2)
                .allMatch(row -> row.state() == State.VALUE);
        assertThat(applied(writer, ifVersion(entry("old", "n"), old))).as("replaced at its version").isTrue();
    }

    // a row's own expiry as written, from its write time: exact up to the store clock's resolution (milliseconds on
    // Redis and MongoDB)
    private static void assertExpiresAfter(Row row, Duration expected) {
        assertThat(row.expiresAfter()).as(row.hash() + ": its own expiry").isNotNull();
        assertThat(row.expiresAfter()).as(row.hash() + ": its own expiry")
                .isBetween(expected.minusMillis(2), expected.plusMillis(2));
    }

    @Test
    void contract7_read_returns_value_rows_past_their_own_expiry_as_expired_with_their_version() {
        Store writer = open();
        long soon = written(writer, entry("soon", "s").expiring(Duration.ofSeconds(1)));
        written(writer, entry("later", "l").expiring(Duration.ofHours(1)));
        written(writer, entry("none", "n"));

        Map<String, Row> fresh = writer.read(List.of("soon", "later", "none"), LONG);
        assertThat(fresh.values()).allMatch(row -> row.state() == State.VALUE);
        assertExpiresAfter(fresh.get("soon"), Duration.ofSeconds(1));
        assertExpiresAfter(fresh.get("later"), Duration.ofHours(1));
        assertThat(fresh.get("none").expiresAfter()).as("none of its own").isNull();
        pause(1_500);

        // wide margins, as for the maximum age above
        Map<String, Row> rows = writer.read(List.of("soon", "later", "none"), LONG);
        assertThat(rows.get("soon").state()).isEqualTo(State.EXPIRED);
        assertThat(rows.get("soon").value()).isNull();
        assertThat(rows.get("soon").version()).as("so that a write can be conditioned on it").isEqualTo(soon);
        assertThat(rows.get("later").state()).isEqualTo(State.VALUE);
        assertThat(rows.get("none").state()).isEqualTo(State.VALUE);
        assertThat(writer.readVersions(List.of("soon", "later", "none"), LONG).versions().keySet())
                .containsExactlyInAnyOrder("later", "none");
        assertThat(applied(writer, ifVersion(entry("soon", "n"), soon))).as("replaced at its version").isTrue();
    }

    // the largest own maximum age a write takes (Write.MAX_EXPIRY, a value that never expires on its own) and a touch
    // to it read back at most it and live, never past it: stores computing in doubles round its microseconds, above
    // 2^53, and a touch keeps a later expiry time than its write's. Before, Redis and PostgreSQL before 14 read it
    // back overflowed, as long expired, in about every second write (the fresh audit, 2026-12-23). Twenty rows, written
    // one after another, so that the store clock's parity, which decides the rounding, varies
    @Test
    void contract7_the_largest_own_maximum_age_reads_back_live_and_at_most_itself() {
        Store writer = open();
        List<String> hashes = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            hashes.add("forever" + i);
            written(writer, entry("forever" + i, "v").expiring(Write.MAX_EXPIRY));
        }
        long touched = written(writer, entry("touched", "v").expiring(Duration.ofHours(1)));
        pause(5);
        assertThat(writer.touch(List.of(new Touch("touched", touched, Write.MAX_EXPIRY)))).isEqualTo(1);
        hashes.add("touched");

        Map<String, Row> rows = writer.read(hashes, LONG);
        assertThat(rows.values()).hasSize(hashes.size()).allSatisfy(row -> {
            assertThat(row.state()).as(row.hash()).isEqualTo(State.VALUE);
            assertThat(row.expiresAfter()).as(row.hash() + ": its own expiry").isNotNull()
                    .isLessThanOrEqualTo(Write.MAX_EXPIRY).isGreaterThan(Write.MAX_EXPIRY.minusDays(1));
        });
        assertThat(writer.readVersions(hashes, LONG).versions().keySet()).containsExactlyInAnyOrderElementsOf(hashes);
    }

    @Test
    void contract7_every_write_sets_the_rows_own_maximum_age_anew_or_clears_it() {
        Store writer = open();
        written(writer, entry("k", "1").expiring(Duration.ofHours(1)));
        assertExpiresAfter(writer.read(List.of("k"), LONG).get("k"), Duration.ofHours(1));

        long second = written(writer, entry("k", "2").expiring(Duration.ofMinutes(3)));
        assertExpiresAfter(writer.read(List.of("k"), LONG).get("k"), Duration.ofMinutes(3));

        written(writer, ifVersion(entry("k", "3"), second).expiring(Duration.ofHours(2)));
        assertExpiresAfter(writer.read(List.of("k"), LONG).get("k"), Duration.ofHours(2));

        written(writer, tombstone("k"));
        assertThat(writer.read(List.of("k"), LONG).get("k").expiresAfter()).as("a tombstone has none").isNull();
        written(writer, entry("k", "4").expiring(Duration.ofMinutes(30)));
        assertExpiresAfter(writer.read(List.of("k"), LONG).get("k"), Duration.ofMinutes(30));

        written(writer, entry("k", "5"));
        assertThat(writer.read(List.of("k"), LONG).get("k").expiresAfter()).as("a write without one clears it")
                .isNull();

        written(writer, ifMissing(entry("new", "n")).expiring(Duration.ofMinutes(7)));
        assertExpiresAfter(writer.read(List.of("new"), LONG).get("new"), Duration.ofMinutes(7));
    }

    @Test
    void contract7_expire_marks_value_rows_past_their_own_expiry() {
        Store writer = open();
        written(writer, entry("soon", "s").expiring(Duration.ofSeconds(1)));
        written(writer, entry("later", "l").expiring(Duration.ofHours(1)));
        written(writer, entry("none", "n"));
        pause(1_500);

        assertThat(writer.expire(LONG, nextVersion(), ALL)).isEqualTo(1);

        Map<String, Row> rows = writer.read(List.of("soon", "later", "none"), LONG);
        assertThat(rows.get("soon").state()).isEqualTo(State.EXPIRED);
        assertThat(rows.get("soon").expiresAfter()).as("an expired row has none").isNull();
        assertThat(rows.get("later").state()).isEqualTo(State.VALUE);
        assertThat(rows.get("none").state()).isEqualTo(State.VALUE);
        assertThat(writer.expire(LONG, nextVersion(), ALL)).as("once").isZero();
    }

    @Test
    void contract7_readVersions_returns_value_rows_only() {
        Store writer = open();
        long version = written(writer, entry("value", "v"));
        writer.write(List.of(tombstone("tombstone")));

        assertThat(writer.readVersions(List.of("value", "tombstone", "missing"), LONG).versions())
                .containsExactly(Map.entry("value", version));
    }

    @Test
    void contract7_write_unconditionally_never_conflicts() {
        Store writer = open();
        writer.write(List.of(entry("value", "v"), tombstone("tombstone")));

        Write value = entry("value", "w");
        Write overTombstone = entry("tombstone", "w");
        Write tombstone = tombstone("missing");
        WriteResult result = writer.write(List.of(value, overTombstone, tombstone));
        assertThat(result.refused()).isEmpty();

        Map<String, Row> rows = writer.read(List.of("value", "tombstone", "missing"), LONG);
        assertThat(rows.get("value").version()).isEqualTo(result.version(value));
        assertThat(value(rows.get("value"))).isEqualTo("w");
        assertThat(rows.get("tombstone").version()).isEqualTo(result.version(overTombstone));
        assertThat(rows.get("tombstone").state()).isEqualTo(State.VALUE);
        assertThat(rows.get("missing").version()).isEqualTo(result.version(tombstone));
        assertThat(rows.get("missing").state()).as("created where no row existed").isEqualTo(State.TOMBSTONE);
    }

    @Test
    void contract7_write_if_missing_writes_only_where_no_row_exists() {
        Store writer = open();
        writer.write(List.of(entry("expired", "v")));
        pause(60);
        writer.expire(Duration.ofMillis(50), nextVersion(), ALL);
        long tombstone = written(writer, tombstone("tombstone"));
        long value = written(writer, entry("value", "v"));

        Set<String> conflicts = writer.write(List.of(
                ifMissing(entry("missing", "1")),
                ifMissing(entry("tombstone", "2")),
                ifMissing(entry("value", "3")),
                ifMissing(entry("expired", "4")))).refused();

        assertThat(conflicts).containsExactlyInAnyOrder("tombstone", "value", "expired");
        Map<String, Row> rows = writer.read(List.of("missing", "tombstone", "value"), LONG);
        assertThat(value(rows.get("missing"))).isEqualTo("1");
        assertThat(rows.get("tombstone").version()).as("unchanged").isEqualTo(tombstone);
        assertThat(rows.get("value").version()).as("unchanged").isEqualTo(value);
    }

    @Test
    void contract7_write_with_a_version_writes_only_over_that_version_whatever_the_state() {
        Store writer = open();
        long first = written(writer, entry("h1", "a"));
        long second = written(writer, entry("h1", "b"));
        long tombstone = written(writer, tombstone("t"));

        assertThat(applied(writer, ifVersion(entry("h1", "x"), first))).as("an earlier version").isFalse();
        long current = written(writer, ifVersion(entry("h1", "y"), second));
        assertThat(applied(writer, ifVersion(entry("t", "z"), tombstone))).as("over a tombstone").isTrue();
        Write onMissing = ifVersion(entry("missing", "m"), first);
        assertThat(applied(writer, onMissing)).as("no row").isFalse();

        Row row = writer.read(List.of("h1"), LONG).get("h1");
        assertThat(value(row)).isEqualTo("y");
        assertThat(row.version()).isEqualTo(current);
        assertNothingOrItsTombstone(writer.read(List.of("missing"), LONG), onMissing);
    }

    @Test
    void contract7_a_conditional_tombstone_matches_values_tombstones_and_missing_rows() {
        Store writer = open();
        long a = written(writer, entry("a", "1"));
        long b = written(writer, entry("b", "1"));
        writer.write(List.of(entry("b", "2")));
        long t = written(writer, tombstone("t"));
        writer.write(List.of(entry("present", "1")));

        Write onA = ifVersion(tombstone("a"), a);
        Write onT = ifVersion(tombstone("t"), t);
        Write onGone = ifVersion(tombstone("gone"), a);
        WriteResult result = writer.write(List.of(onA, ifVersion(tombstone("b"), b), onT, onGone,
                ifMissing(tombstone("missing")), ifMissing(tombstone("present"))));

        assertThat(result.refused()).containsExactlyInAnyOrder("b", "gone", "present");
        Map<String, Row> rows = writer.read(List.of("a", "b", "t", "gone", "missing", "present"), LONG);
        assertThat(rows.get("a").state()).isEqualTo(State.TOMBSTONE);
        assertThat(rows.get("a").version()).isEqualTo(result.version(onA));
        assertThat(rows.get("t").version()).isEqualTo(result.version(onT));
        assertThat(rows.get("b").state()).isEqualTo(State.VALUE);
        assertThat(rows.get("missing").state()).isEqualTo(State.TOMBSTONE);
        assertThat(rows.get("present").state()).isEqualTo(State.VALUE);
        assertNothingOrItsTombstone(rows, onGone);
    }

    @Test
    void contract7_a_batch_mixes_conditions_and_kinds_with_a_result_per_key() {
        Store writer = open();
        long existing = written(writer, entry("existing", "e"));
        Write stale = ifVersion(entry("stale", "s"), existing);

        Set<String> conflicts = writer.write(List.of(
                entry("put", "p"),
                ifMissing(entry("created", "c")),
                ifMissing(entry("existing", "x")),
                stale,
                tombstone("removed"))).refused();

        assertThat(conflicts).containsExactlyInAnyOrder("existing", "stale");
        Map<String, Row> rows = writer.read(List.of("put", "created", "existing", "stale", "removed"), LONG);
        assertThat(rows).containsKeys("put", "created", "existing", "removed");
        assertThat(value(rows.get("existing"))).as("untouched").isEqualTo("e");
        assertNothingOrItsTombstone(rows, stale);
    }

    @Test
    void contract7_expire_and_pruneToSize_ignore_the_rows_the_control_row_hides() {
        Store writer = open();
        long a = written(writer, entry("a", "1"));
        long b = written(writer, entry("b", "2"));
        pause(60);
        long control = written(writer, control());
        pause(5);
        writer.write(List.of(entry("c", "3")));
        pause(60);

        assertThat(writer.expire(Duration.ofMillis(50), nextVersion(), ALL)).as("only the row after the control row")
                .isEqualTo(1);
        assertThat(writer.pruneToSize(0, Duration.ZERO, ALL)).as("none left that counts").isZero();

        Map<String, Row> rows = writer.read(List.of("a", "b", "c", Store.CONTROL_HASH), LONG);
        assertThat(rows.get("a").state()).as("left as it was").isEqualTo(State.VALUE);
        assertThat(rows.get("a").version()).isEqualTo(a);
        assertThat(rows.get("b").version()).isEqualTo(b);
        assertThat(rows.get("c").state()).isEqualTo(State.EXPIRED);
        assertThat(rows.get(Store.CONTROL_HASH).version()).isEqualTo(control);
        assertThat(rows.get(Store.CONTROL_HASH).state()).isEqualTo(State.VALUE);
    }

    @Test
    void contract7_pruneTombstones_deletes_every_row_the_control_row_hides_without_a_grace_period() {
        Store writer = open();
        writer.write(List.of(entry("a", "1")));
        writer.write(List.of(tombstone("t")));
        pause(5);
        writer.write(List.of(control()));
        pause(5);
        writer.write(List.of(entry("after", "v")));
        writer.write(List.of(tombstone("young")));

        assertThat(writer.pruneTombstones(LONG, ALL)).as("the rows before it, without a grace period").isEqualTo(2);

        assertThat(writer.read(List.of("a", "t", "after", "young", Store.CONTROL_HASH), LONG))
                .containsOnlyKeys("after", "young", Store.CONTROL_HASH);
    }

    @Test
    void contract7_writeControl_hides_the_rows_written_before_the_given_time_and_no_later_one() {
        Store writer = open();
        Store reader = open();
        writer.write(List.of(entry("old", "1"), entry("older", "0")));
        pause(5);
        Instant mark = writer.time();
        writer.write(List.of(entry("fill", "2")));
        pause(5);
        writer.write(List.of(entry("late", "3")));

        long control = writtenControl(writer, mark);

        Map<String, Row> rows = reader.read(List.of("old", "older", "fill", "late", Store.CONTROL_HASH), LONG);
        Duration cutoff = rows.get(Store.CONTROL_HASH).age();
        assertThat(rows.get(Store.CONTROL_HASH).version()).isEqualTo(control);
        assertThat(rows.get(Store.CONTROL_HASH).state()).isEqualTo(State.VALUE);
        assertThat(rows.get("old").age()).as("written before the mark: hidden").isGreaterThanOrEqualTo(cutoff);
        assertThat(rows.get("older").age()).isGreaterThanOrEqualTo(cutoff);
        assertThat(rows.get("fill").age()).as("written after it, even at its very tick: kept").isLessThan(cutoff);
        assertThat(rows.get("late").age()).isLessThan(cutoff);
        assertThat(writer.pruneTombstones(LONG, ALL)).as("pruned as rows the control row hides").isEqualTo(2);
    }

    @Test
    void contract7_writeControl_never_moves_the_cut_off_back() {
        Store writer = open();
        Instant early = writer.time();
        pause(5);
        writer.write(List.of(entry("a", "1")));
        pause(5);
        long full = written(writer, control());
        pause(5);

        long backdated = writtenControl(writer, early);

        Map<String, Row> rows = writer.read(List.of("a", Store.CONTROL_HASH), LONG);
        assertThat(rows.get(Store.CONTROL_HASH).version()).as("advanced, as any write").isGreaterThan(full)
                .isEqualTo(backdated);
        assertThat(rows.get("a").age()).as("still hidden by the later cut-off")
                .isGreaterThanOrEqualTo(rows.get(Store.CONTROL_HASH).age());
    }

    @Test
    void contract7_writeControl_creates_the_control_row_backdated() {
        Store writer = open();
        writer.write(List.of(entry("a", "1")));
        pause(5);
        Instant mark = writer.time();

        writtenControl(writer, mark);

        Map<String, Row> rows = writer.read(List.of("a", Store.CONTROL_HASH), LONG);
        assertThat(rows.get(Store.CONTROL_HASH).age()).as("before the mark, so older than nothing written since")
                .isLessThanOrEqualTo(rows.get("a").age())
                .isPositive();
    }

    @Test
    void contract7_reserved_rows_are_never_expired_or_pruned() {
        Store writer = open();
        writer.write(List.of(Write.tombstone("#reserved", nextVersion())));
        pause(5);
        writer.write(List.of(control()));
        pause(5);
        writer.write(List.of(entry("v", "1")));
        pause(60);

        assertThat(writer.expire(Duration.ofMillis(50), nextVersion(), ALL)).as("not the control row").isEqualTo(1);
        assertThat(writer.pruneToSize(0, Duration.ZERO, ALL)).isZero();
        assertThat(writer.pruneTombstones(Duration.ZERO, ALL))
                .as("the expired row, not the reserved tombstone, though older than the control row").isEqualTo(1);

        Map<String, Row> rows = writer.read(List.of("#reserved", Store.CONTROL_HASH, "v"), LONG);
        assertThat(rows).containsOnlyKeys("#reserved", Store.CONTROL_HASH);
        assertThat(rows.get("#reserved").state()).isEqualTo(State.TOMBSTONE);
        assertThat(rows.get(Store.CONTROL_HASH).state()).isEqualTo(State.VALUE);
    }

    // the reserved rows of several caches in one call (Store#placement, Store#readReserved): each cache's own row, as a
    // read of it alone returns it
    @Test
    void contract7_reserved_rows_of_several_caches_are_read_together_each_as_alone() {
        Store mine = open();
        Store theirs = openOther();
        Store.Placement here = mine.placement();
        Store.Placement there = theirs.placement();
        assumeTrue(here != null && there != null, "the store reads no reserved rows together");
        assertThat(here.discriminator()).isNotEqualTo(there.discriminator());
        assertThat(open().placement()).as("one more instance of the cache").satisfies(another ->
                assertThat(requireNonNull(another).discriminator()).isEqualTo(here.discriminator()));
        List<String> both = List.of(here.discriminator(), there.discriminator());
        assertThat(mine.readReserved("#reserved", both).rows()).isEmpty();

        mine.write(List.of(Write.value("#reserved", bytes("k"), bytes("mine"), nextVersion()),
                Write.tombstone("#another", nextVersion()), entry("h1", "v")));
        assertThat(mine.readReserved("#reserved", both).rows()).containsOnlyKeys(here.discriminator());
        theirs.write(List.of(Write.tombstone("#reserved", nextVersion())));
        pause(20);

        Map<String, Row> rows = mine.readReserved("#reserved", both).rows();

        assertThat(rows).containsOnlyKeys(both);
        for (Map.Entry<String, Store> cache : Map.of(here.discriminator(), mine, there.discriminator(), theirs)
                .entrySet()) {
            Row alone = cache.getValue().read(List.of("#reserved"), Write.MAX_EXPIRY).get("#reserved");
            Row together = rows.get(cache.getKey());
            assertThat(together.hash()).isEqualTo("#reserved");
            assertThat(together.version()).isEqualTo(alone.version());
            assertThat(together.state()).isEqualTo(alone.state());
            assertThat(together.value()).isEqualTo(alone.value());
            assertThat(together.age()).isBetween(Duration.ZERO, alone.age().plusMillis(1));
        }
        assertThat(mine.readReserved("#reserved", List.of(there.discriminator())).rows())
                .as("only the caches asked for").containsOnlyKeys(there.discriminator());
    }

    @Test
    void contract7_expire_marks_rows_at_least_the_maximum_age_old_at_the_given_version() {
        Store writer = open();
        long written = written(writer, entry("old", "o"));
        pause(1_500);
        long young = written(writer, entry("young", "y"));
        long version = nextVersion();

        // wide margins on both sides, so that a slow runner leaves the young row young
        assertThat(writer.expire(Duration.ofSeconds(1), version, ALL)).isEqualTo(1);

        Row old = writer.read(List.of("old"), LONG).get("old");
        assertThat(old.state()).isEqualTo(State.EXPIRED);
        if (fixture.ownVersions() || fixture.assigns(1)) {
            assertThat(old.version()).as("assigned, above the value's").isGreaterThan(written);
        } else {
            assertThat(old.version()).isEqualTo(version);
        }
        Row kept = writer.read(List.of("young"), LONG).get("young");
        assertThat(kept.state()).isEqualTo(State.VALUE);
        assertThat(kept.version()).isEqualTo(young);
    }

    @Test
    void contract7_an_expired_row_is_kept_for_the_grace_period_from_its_expiry() {
        Store writer = open();
        writer.write(List.of(entry("h1", "v")));
        pause(1_500);
        long started = System.nanoTime();
        assertThat(writer.expire(Duration.ofSeconds(1), nextVersion(), ALL)).isEqualTo(1);

        // wide margins on both sides; inconclusive if the expiry aged past the threshold all the same
        int pruned = writer.pruneTombstones(Duration.ofSeconds(1), ALL);
        assumeWithin(started, Duration.ofSeconds(1), "the expiry");
        assertThat(pruned).as("its value was older, the expiry is not").isZero();
        assertThat(writer.read(List.of("h1"), LONG).get("h1").state()).isEqualTo(State.EXPIRED);
        pause(1_500);
        assertThat(writer.pruneTombstones(Duration.ofSeconds(1), ALL)).isEqualTo(1);
    }

    @Test
    @Produces(faults = Fault.ROW_LOST)
    void contract7_pruneToSize_deletes_the_oldest_values() {
        Store writer = open();
        for (int i = 0; i < 5; i++) {
            writer.write(List.of(entry("h" + i, "v")));
            pause(2);
        }

        assertThat(writer.pruneToSize(2, Duration.ZERO, ALL)).isEqualTo(3);

        assertThat(writer.read(List.of("h0", "h1", "h2", "h3", "h4"), LONG).keySet())
                .containsExactlyInAnyOrder("h3", "h4");
    }

    // a maintenance call changes at most the limit, and calls repeated work off everything due (Store, maintenance)
    @Test
    void contract7_each_maintenance_call_changes_at_most_its_limit() {
        Store writer = open();
        for (int i = 0; i < 5; i++) {
            writer.write(List.of(entry("h" + i, "v")));
        }
        pause(100);
        assertThat(calls(() -> writer.expire(Duration.ofMillis(50), nextVersion(), 2))).as("expired")
                .isEqualTo(5);
        assertThat(calls(() -> writer.pruneTombstones(Duration.ZERO, 2))).as("pruned as expired").isEqualTo(5);
        for (int i = 0; i < 5; i++) {
            writer.write(List.of(entry("h" + i, "v")));
        }
        assertThat(calls(() -> writer.pruneToSize(1, Duration.ZERO, 2))).as("pruned beyond the rank").isEqualTo(4);
        assertThat(writer.read(List.of("h0", "h1", "h2", "h3", "h4"), LONG)).hasSize(1);
    }

    // calls until one changes nothing; the total. Each at most 2 where the store keeps the limit, the first exactly
    private int calls(IntSupplier call) {
        int total = 0;
        boolean first = true;
        for (int changed = call.getAsInt(); changed > 0; changed = call.getAsInt()) {
            if (fixture.keepsLimit()) {
                assertThat(changed).as("one call").isLessThanOrEqualTo(2);
                if (first) {
                    assertThat(changed).as("the first call, with more due").isEqualTo(2);
                }
            }
            first = false;
            total += changed;
        }
        return total;
    }

    // the rank counts every value, the deleting spares the young ones beyond it: the maximum size exceeded until they
    // are old enough (Store#pruneToSize)
    @Test
    void contract7_pruneToSize_spares_values_younger_than_the_minimum_age() {
        Store writer = open();
        for (int i = 0; i < 3; i++) {
            writer.write(List.of(entry("old" + i, "v")));
        }
        pause(1_500);
        long started = System.nanoTime();
        for (int i = 0; i < 3; i++) {
            writer.write(List.of(entry("young" + i, "v")));
        }

        // wide margins on both sides (failed under load with 300 ms and 150 ms); inconclusive if the young rows aged
        // past the minimum age all the same
        int pruned = writer.pruneToSize(1, Duration.ofSeconds(1), ALL);
        assumeWithin(started, Duration.ofSeconds(1), "the young rows");
        assertThat(pruned).as("the old ones beyond the rank").isEqualTo(3);
        assertThat(writer.read(List.of("old0", "old1", "old2", "young0", "young1", "young2"), LONG).keySet())
                .containsExactlyInAnyOrder("young0", "young1", "young2");

        pause(1_500);
        assertThat(writer.pruneToSize(1, Duration.ofSeconds(1), ALL)).as("old enough now").isEqualTo(2);
    }

    @Test
    void contract7_pruneTombstones_keeps_values_and_young_tombstones() {
        Store writer = open();
        writer.write(List.of(entry("value", "v")));
        writer.write(List.of(tombstone("old")));
        pause(1_500);
        long started = System.nanoTime();
        writer.write(List.of(tombstone("young")));

        // wide margins on both sides, as above (found on GitHub with 600 ms and 300 ms)
        int pruned = writer.pruneTombstones(Duration.ofSeconds(1), ALL);
        assumeWithin(started, Duration.ofSeconds(1), "the young tombstone");
        assertThat(pruned).isEqualTo(1);

        assertThat(writer.read(List.of("value", "old", "young"), LONG).keySet())
                .containsExactlyInAnyOrder("value", "young");
    }

    // contract point 7, the scan (Store#scan): every live value row, paged, weakly consistent

    // every row of a scan to its end, each page checked against the limit
    private static List<Row> scanAll(Store store, int limit, Duration maxAge) {
        List<Row> rows = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            ScanPage page = store.scan(cursor, limit, maxAge);
            assertThat(page.rows()).as("page %d within the limit", pages).hasSizeLessThanOrEqualTo(limit);
            rows.addAll(page.rows());
            cursor = page.next();
            pages++;
            assertThat(pages).as("a scan comes to its end").isLessThan(10_000);
        } while (cursor != null);
        return rows;
    }

    private static List<String> hashes(List<Row> rows) {
        return rows.stream().map(Row::hash).toList();
    }

    @Test
    void contract7_scan_returns_every_live_value_row_once_with_key_and_value_in_pages() {
        Store writer = open();
        List<String> expected = IntStream.range(0, 25).mapToObj("s%02d"::formatted).toList();
        writer.write(expected.stream().map(hash -> entry(hash, "v-" + hash)).toList());

        for (int limit : new int[]{1, 7, 25, 100}) {
            List<Row> rows = scanAll(open(), limit, LONG);
            assertThat(hashes(rows)).as("limit " + limit).containsExactlyInAnyOrderElementsOf(expected);
            for (Row row : rows) {
                assertThat(row.state()).isEqualTo(State.VALUE);
                assertThat(value(row)).isEqualTo("v-" + row.hash());
                assertThat(row.key()).isEqualTo(("key-" + row.hash()).getBytes(StandardCharsets.UTF_8));
            }
        }
    }

    @Test
    void contract7_scan_of_an_empty_cache_returns_one_empty_page() {
        ScanPage page = open().scan(null, 10, LONG);

        assertThat(page.rows()).isEmpty();
        assertThat(page.next()).isNull();
        assertThat(page.control()).isNull();
    }

    @Test
    void contract7_scan_leaves_out_tombstones_expired_and_reserved_rows() {
        Store writer = open();
        writer.write(List.of(entry("old", "o"), entry("gone", "g"), entry("soon", "s").expiring(Duration.ofMillis(50))));
        writer.write(List.of(Write.value("#reserved", new byte[0], new byte[0], nextVersion())));
        // wide margins: "fresh" must stay younger than the maximum age through both scans, also on a loaded machine
        pause(600);
        long started = System.nanoTime();
        writer.write(List.of(tombstone("gone"), entry("fresh", "f")));

        List<Row> scanned = scanAll(writer, 2, Duration.ofMillis(500));
        assumeWithin(started, Duration.ofMillis(500), "the fresh row");
        assertThat(hashes(scanned))
                .as("past the maximum age (old), past its own (soon), a tombstone, reserved: left out")
                .containsExactlyInAnyOrder("fresh");
        assertThat(hashes(scanAll(writer, 2, LONG))).as("the maximum age the scan is given")
                .containsExactlyInAnyOrder("old", "fresh");

        writer.expire(Duration.ofMillis(500), nextVersion(), ALL);
        assumeWithin(started, Duration.ofMillis(500), "the fresh row, not to be expired");
        assertThat(hashes(scanAll(writer, 2, LONG))).as("an expired row left out").containsExactlyInAnyOrder("fresh");
    }

    @Test
    void contract7_scan_returns_the_control_row_with_every_page_measured_at_its_instant() {
        Store writer = open();
        writer.write(List.of(entry("before", "b")));
        pause(5);
        long control = written(writer, control());
        pause(5);
        writer.write(List.of(entry("after", "a")));

        ScanPage page = open().scan(null, 10, LONG);

        assertThat(hashes(page.rows())).as("hidden rows too: the core decides")
                .containsExactlyInAnyOrder("before", "after");
        Row controlRow = page.control();
        assertThat(controlRow).isNotNull();
        assertThat(controlRow.version()).isEqualTo(control);
        Map<String, Row> byHash = page.rows().stream().collect(Collectors.toMap(Row::hash, row -> row));
        assertThat(byHash.get("before").age()).as("written before the control row: at least as old")
                .isGreaterThanOrEqualTo(controlRow.age());
        assertThat(byHash.get("after").age()).as("written after it: younger").isLessThan(controlRow.age());
        assertThat(scanAll(open(), 1, LONG)).as("on every page, a page of one").hasSize(2);
    }

    @Test
    void contract7_scan_continues_after_its_cursor_while_rows_change() {
        Store writer = open();
        List<String> stable = IntStream.range(0, 12).mapToObj("c%02d"::formatted).toList();
        writer.write(stable.stream().map(hash -> entry(hash, "v")).toList());
        writer.write(List.of(entry("removed", "r")));

        Store scanner = open();
        ScanPage first = scanner.scan(null, 4, LONG);
        List<Row> rows = new ArrayList<>(first.rows());
        // meanwhile: a row of the first page rewritten, one of the cache removed, one added
        String rewritten = first.rows().get(0).hash();
        writer.write(List.of(entry(rewritten, "again"), tombstone("removed"), entry("added", "a")));
        String cursor = first.next();
        while (cursor != null) {
            ScanPage page = scanner.scan(cursor, 4, LONG);
            rows.addAll(page.rows());
            cursor = page.next();
        }

        List<String> seen = hashes(rows);
        assertThat(seen).as("every row that stayed, whatever page it was on; one added or removed meanwhile may come "
                + "or not; nothing else").containsAll(stable).isSubsetOf(
                Stream.concat(stable.stream(), Stream.of("removed", "added"))
                        .toList());
        if (fixture.scansOnce()) {
            assertThat(seen).as("once each, by an order that writes do not change").doesNotHaveDuplicates();
        } else {
            assertThat(seen.stream().filter(hash -> !hash.equals(rewritten)).toList())
                    .as("only a row rewritten meanwhile may come twice").doesNotHaveDuplicates();
        }
    }

    @Test
    void contract6_a_scan_reads_only_its_own_caches_rows() {
        Store ours = open();
        Store theirs = openOther();
        ours.write(List.of(entry("h1", "ours")));
        theirs.write(List.of(entry("h1", "theirs"), entry("h2", "theirs"), control()));

        ScanPage page = ours.scan(null, 10, LONG);

        assertThat(hashes(page.rows())).containsExactly("h1");
        assertThat(value(page.rows().get(0))).isEqualTo("ours");
        assertThat(page.control()).as("not their control row").isNull();
    }

    // contract point 7, the count (Store#countValues): the values a read shows, counted in the store

    @Test
    void contract7_countValues_counts_the_values_a_read_shows() {
        Store writer = open();
        assertThat(writer.countValues(LONG)).as("an empty cache").isZero();
        writer.write(List.of(entry("hidden", "h")));
        pause(5);
        writer.write(List.of(control()));
        pause(5);
        writer.write(List.of(entry("old", "o"), entry("gone", "g")));
        writer.write(List.of(Write.value("#reserved", new byte[0], new byte[0], nextVersion())));
        // wide margins, as for the scan above
        pause(600);
        writer.write(List.of(tombstone("gone"), entry("fresh", "f"), entry("lasting", "l").expiring(LONG)));

        assertThat(writer.countValues(LONG)).as("not hidden, a tombstone or reserved").isEqualTo(3);
        assertThat(open().countValues(Duration.ofMillis(500))).as("the maximum age it is given, on any instance")
                .isEqualTo(2);
        writer.expire(Duration.ofMillis(500), nextVersion(), ALL);
        assertThat(writer.countValues(LONG)).as("an expired row not").isEqualTo(2);
    }

    @Test
    void contract7_countValues_leaves_out_values_past_their_own_expiry_written_since_the_bound() {
        Store writer = open();
        writer.write(List.of(entry("soon", "s").expiring(Duration.ofMillis(50)), entry("later", "l")));
        pause(60);

        // past its own expiry, not yet marked by maintenance: the one case a store may estimate, but not this one, a
        // value written within the maximum age the count is given
        assertThat(writer.countValues(LONG)).isEqualTo(1);
    }

    @Test
    void contract6_countValues_counts_only_its_own_caches_values() {
        Store ours = open();
        Store theirs = openOther();
        ours.write(List.of(entry("h1", "ours")));
        theirs.write(List.of(entry("h1", "theirs"), entry("h2", "theirs")));

        assertThat(ours.countValues(LONG)).isEqualTo(1);
        theirs.write(List.of(control()));
        assertThat(ours.countValues(LONG)).as("not hidden by their control row").isEqualTo(1);
    }

    // contract point 7, the silent renewal (Store#touch)

    @Test
    void contract7_touch_moves_the_expiry_time_to_the_later_of_its_own_and_now_plus_the_duration() {
        Store writer = open();
        Store reader = open();
        long version = written(writer, entry("k", "v").expiring(Duration.ofSeconds(30)));
        pause(200);
        Duration before = reader.read(List.of("k"), LONG).get("k").age();

        assertThat(writer.touch(List.of(new Touch("k", version, Duration.ofHours(1))))).isEqualTo(1);

        Row touched = reader.read(List.of("k"), LONG).get("k");
        assertThat(touched.state()).isEqualTo(State.VALUE);
        assertThat(value(touched)).as("the value kept").isEqualTo("v");
        assertThat(touched.version()).as("the version kept").isEqualTo(version);
        assertThat(touched.age()).as("the write time kept").isGreaterThanOrEqualTo(before);
        // counted from the write time: the age at the touch plus the duration, by the store's clock (milliseconds on
        // Redis and MongoDB, a duration rounded up on MongoDB)
        assertThat(touched.expiresAfter()).isNotNull();
        assertThat(touched.expiresAfter()).isBetween(Duration.ofHours(1).plus(before).minusMillis(2),
                Duration.ofHours(1).plus(touched.age()).plusMillis(2));

        assertThat(writer.touch(List.of(new Touch("k", version, Duration.ofMinutes(1))))).as("applied, but shorter")
                .isEqualTo(1);
        assertThat(reader.read(List.of("k"), LONG).get("k").expiresAfter()).as("the later of the two kept")
                .isEqualTo(touched.expiresAfter());
        assertThat(applied(writer, ifVersion(entry("k", "w"), version))).as("a write on the same version still")
                .isTrue();
    }

    @Test
    void contract7_touch_is_refused_on_another_version_a_tombstone_an_expired_or_a_missing_row() {
        Store writer = open();
        long other = written(writer, entry("other", "o").expiring(LONG));
        long gone = written(writer, entry("gone", "g").expiring(LONG));
        long removed = written(writer, ifVersion(tombstone("gone"), gone));
        long expired = written(writer, entry("expired", "e").expiring(Duration.ofMillis(300)));
        pause(500);
        Map<String, Row> before = writer.read(List.of("other", "gone", "expired"), LONG);

        assertThat(writer.touch(List.of(new Touch("other", other + 1, LONG), new Touch("gone", removed, LONG),
                new Touch("expired", expired, LONG), new Touch("missing", nextVersion(), LONG)))).isZero();

        Map<String, Row> after = writer.read(List.of("other", "gone", "expired", "missing"), LONG);
        assertThat(after.get("other").expiresAfter()).as("another version").isEqualTo(before.get("other")
                .expiresAfter());
        assertThat(after.get("gone").state()).as("a tombstone").isEqualTo(State.TOMBSTONE);
        assertThat(after.get("expired").state()).as("an expired value does not come back").isEqualTo(State.EXPIRED);
        assertThat(after).as("nothing created").doesNotContainKey("missing");
        assertThat(writer.expire(LONG, nextVersion(), ALL)).as("the expired row expires all the same").isEqualTo(1);
    }

    @Test
    void contract7_touch_leaves_a_row_without_its_own_expiry_without_one_and_counts_it() {
        Store writer = open();
        long version = written(writer, entry("lasting", "l"));

        assertThat(writer.touch(List.of(new Touch("lasting", version, Duration.ofMinutes(1))))).isEqualTo(1);

        Row row = writer.read(List.of("lasting"), LONG).get("lasting");
        assertThat(row.state()).isEqualTo(State.VALUE);
        assertThat(row.expiresAfter()).as("never expires on its own, as before").isNull();
    }

    @Test
    void contract7_touch_renews_a_batch_beyond_a_chunk_counting_each_applied() {
        Store writer = open();
        int keys = 1_200;
        List<Write> writes = new ArrayList<>();
        for (int i = 0; i < keys; i++) {
            writes.add(entry("k" + i, "v").expiring(Duration.ofMinutes(1)));
        }
        writer.write(writes);
        Map<String, Row> rows = writer.read(writes.stream().map(Write::hash).toList(), LONG);
        List<Touch> touches = new ArrayList<>();
        for (int i = 0; i < keys; i++) {
            long version = rows.get("k" + i).version();
            // every third on a version the row does not have
            touches.add(new Touch("k" + i, i % 3 == 0 ? version + 1 : version, Duration.ofHours(2)));
        }

        assertThat(writer.touch(touches)).isEqualTo(keys - keys / 3);

        Map<String, Row> after = writer.read(writes.stream().map(Write::hash).toList(), LONG);
        for (int i = 0; i < keys; i++) {
            Duration expiresAfter = after.get("k" + i).expiresAfter();
            assertThat(expiresAfter).as("k" + i).isNotNull();
            if (i % 3 == 0) {
                assertThat(expiresAfter).as("k" + i + " refused").isLessThan(Duration.ofMinutes(2));
            } else {
                assertThat(expiresAfter).as("k" + i + " renewed").isGreaterThan(Duration.ofHours(1));
            }
        }
    }

    @Test
    void contract6_touch_renews_only_its_own_caches_rows() {
        Store ours = open();
        Store theirs = openOther();
        long version = written(theirs, entry("h1", "theirs").expiring(Duration.ofMinutes(1)));

        assertThat(ours.touch(List.of(new Touch("h1", version, Duration.ofHours(2))))).isZero();

        assertThat(theirs.read(List.of("h1"), LONG).get("h1").expiresAfter()).isLessThan(Duration.ofMinutes(2));
    }

    // edge values, back exactly from every server (the fresh audit's extension 4, 2026-12-24)

    // versions no double tells from their neighbors, up to the end of the range: written, read, matched and touched
    // exactly
    @Test
    void contract1_the_largest_versions_are_told_from_their_neighbors() {
        Store writer = open();
        Store reader = open();
        for (long proposed : new long[]{1, (1L << 53) + 1, (1L << 62) + 1, Long.MAX_VALUE - 2}) {
            String hash = "v" + proposed;
            long first = written(writer, ifMissing(Write.value(hash, bytes("k"), bytes("1"), proposed)));
            assertVersion(reader, hash, first);
            assertThat(applied(writer, ifVersion(Write.value(hash, bytes("k"), bytes("x"), proposed + 1), first + 1)))
                    .as(hash + ": on the version above").isFalse();
            assertThat(writer.touch(List.of(new Touch(hash, first + 1, LONG)))).as(hash + ": touch above").isZero();
            assertThat(writer.touch(List.of(new Touch(hash, first, LONG)))).as(hash + ": touch").isEqualTo(1);

            long second = written(writer, ifVersion(Write.value(hash, bytes("k"), bytes("2"), proposed + 1), first));
            assertThat(second).as(hash + ": above").isGreaterThan(first);
            assertVersion(reader, hash, second);
            assertThat(applied(writer, ifVersion(Write.tombstone(hash, proposed + 1), first)))
                    .as(hash + ": on the version below").isFalse();
            assertThat(value(reader.read(List.of(hash), LONG).get(hash))).as(hash).isEqualTo("2");
        }
    }

    private static void assertVersion(Store reader, String hash, long version) {
        assertThat(reader.read(List.of(hash), LONG).get(hash).version()).as(hash).isEqualTo(version);
        assertThat(reader.readVersions(List.of(hash), LONG).versions()).as(hash).containsEntry(hash, version);
        assertThat(reader.scan(null, 100, LONG).rows()).as(hash + ": scanned")
                .anyMatch(row -> row.hash().equals(hash) && row.version() == version);
    }

    @Test
    void contract6_empty_and_large_keys_and_values_come_back_byte_for_byte() {
        Store writer = open();
        byte[] empty = new byte[0];
        // together below half of MySQL 5.7's packet of 4 MB, as a driver may count a value twice (the adapter's README)
        byte[] largeKey = new byte[1 << 18];
        byte[] large = new byte[1 << 20];
        new java.util.Random(1).nextBytes(largeKey);
        new java.util.Random(2).nextBytes(large);
        writer.write(List.of(Write.value("empty", empty, empty, nextVersion())));
        writer.write(List.of(Write.value("large", largeKey, large, nextVersion())));

        Store reader = open();
        Map<String, Row> read = reader.read(List.of("empty", "large"), LONG);
        Map<String, Row> scanned = reader.scan(null, 10, LONG).rows().stream()
                .collect(Collectors.toMap(Row::hash, row -> row));
        for (Map<String, Row> rows : List.of(read, scanned)) {
            assertThat(rows).containsOnlyKeys("empty", "large");
            assertThat(rows.get("empty").key()).isEqualTo(empty);
            assertThat(rows.get("empty").value()).isEqualTo(empty);
            assertThat(rows.get("large").key()).isEqualTo(largeKey);
            assertThat(rows.get("large").value()).isEqualTo(large);
        }
    }

    @Test
    void contract7_a_duration_of_zero_expires_at_once_and_a_touch_with_it_shortens_nothing() {
        Store writer = open();
        long expired = written(writer, entry("zero", "v").expiring(Duration.ZERO));
        long live = written(writer, entry("live", "v").expiring(LONG));

        Map<String, Row> rows = writer.read(List.of("zero", "live"), Write.MAX_EXPIRY);
        assertThat(rows.get("zero").state()).isEqualTo(State.EXPIRED);
        assertThat(rows.get("zero").version()).isEqualTo(expired);
        assertThat(writer.readVersions(List.of("zero", "live"), Write.MAX_EXPIRY).versions()).containsOnlyKeys("live");
        assertThat(writer.touch(List.of(new Touch("zero", expired, LONG)))).as("too late").isZero();
        assertThat(writer.touch(List.of(new Touch("live", live, Duration.ZERO)))).as("applied").isEqualTo(1);
        assertExpiresAfter(writer.read(List.of("live"), LONG).get("live"), LONG);
        assertThat(writer.read(List.of("live"), Duration.ZERO).get("live").state()).as("a maximum age of zero")
                .isEqualTo(State.EXPIRED);

        assertThat(writer.expire(Write.MAX_EXPIRY, nextVersion(), ALL)).as("the one past its own time").isEqualTo(1);
        assertThat(writer.read(List.of("live"), LONG).get("live").state()).isEqualTo(State.VALUE);
    }

    // the bounds the core passes where none is set or the user's is larger than any (Write.MAX_EXPIRY), and the cut-off
    // of an invalidateAllOlderThan of centuries: just before the epoch
    @Test
    void contract7_the_largest_bounds_remove_and_hide_nothing() {
        Store writer = open();
        writer.write(List.of(entry("a", "1"), entry("b", "2")));
        writer.write(List.of(tombstone("a-tombstone")));
        pause(5);

        writtenControl(writer, Instant.EPOCH.minus(writer.clockAllowance()));

        assertThat(writer.expire(Write.MAX_EXPIRY, nextVersion(), ALL)).as("expired").isZero();
        assertThat(writer.pruneToSize(Long.MAX_VALUE, Duration.ZERO, ALL)).as("beyond the size").isZero();
        assertThat(writer.pruneToSize(0, Write.MAX_EXPIRY, ALL)).as("older than the minimum age").isZero();
        assertThat(writer.pruneTombstones(Write.MAX_EXPIRY, ALL)).as("tombstones").isZero();
        Map<String, Row> rows = open().read(List.of("a", "b", "a-tombstone", Store.CONTROL_HASH), Write.MAX_EXPIRY);
        assertThat(rows).hasSize(4);
        assertThat(rows.get("a").state()).isEqualTo(State.VALUE);
        assertThat(rows.get(Store.CONTROL_HASH).age()).as("the control row before them")
                .isGreaterThan(rows.get("a").age());
        assertThat(writer.countValues(Write.MAX_EXPIRY)).isEqualTo(2);
        assertThat(writer.scan(null, 10, Write.MAX_EXPIRY).rows()).extracting(Row::hash).contains("a", "b");
    }

    // every name of a cache the adapter takes works and is its own: not cut, folded or replaced on the way to the
    // server, by whichever call; a name the server cannot keep is refused when the adapter is built, not at a write
    @Test
    void contract6_caches_of_unusual_names_work_and_stay_apart() {
        Map<String, Store> named = openNamed();
        List<String> wrong = new ArrayList<>();
        Map<String, Long> versions = new java.util.HashMap<>();
        named.forEach((name, store) -> {
            try {
                versions.put(name, written(store, ifMissing(entry("h", "v" + name.hashCode() + name.length()))));
            } catch (RuntimeException | AssertionError e) {
                wrong.add(shown(name) + ": the write: " + e);
            }
        });
        named.forEach((name, store) -> {
            if (versions.containsKey(name)) {
                try {
                    Row row = store.read(List.of("h"), LONG).get("h");
                    if (row == null || !value(row).equals("v" + name.hashCode() + name.length())) {
                        wrong.add(shown(name) + ": read " + (row == null ? null : value(row)));
                    }
                    if (store.countValues(LONG) != 1 || store.scan(null, 10, LONG).rows().size() != 1) {
                        wrong.add(shown(name) + ": more or less than its one value");
                    }
                } catch (RuntimeException e) {
                    wrong.add(shown(name) + ": the reads: " + e);
                }
            }
        });
        assertThat(wrong).as("names failing or shared").isEmpty();

        // one emptied, each of the others still whole
        for (String name : named.keySet()) {
            pause(2);
            assertThat(named.get(name).pruneToSize(0, Duration.ZERO, ALL)).as(shown(name)).isEqualTo(1);
        }
    }
}
