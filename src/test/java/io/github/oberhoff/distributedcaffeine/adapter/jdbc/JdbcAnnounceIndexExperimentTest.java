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
package io.github.oberhoff.distributedcaffeine.adapter.jdbc;

import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * What the index of the announce time costs the writes (VISION.md, step 9c, phase 2: polled stores announce a late
 * write again, the poll reads by that time): the same writes on two tables of one MySQL 26 server, one with both
 * indexes, one without the announce time's, in alternating rounds, each table holding the same rows. Single rows and
 * batches, updates of rows held and inserts of new ones. Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(1_800)
@SuppressWarnings("java:S2699") // an experiment reports what it measures, it asserts nothing
class JdbcAnnounceIndexExperimentTest {

    private static final int ROWS = 50_000;
    private static final int ROUNDS = 7;
    private static final int SINGLE_WRITES = 2_000;
    private static final int BATCHES = 100;
    private static final int BATCH = 100;
    private static final byte[] VALUE = "a value of about the size of a small entity, some sixty bytes long"
            .getBytes(StandardCharsets.UTF_8);
    // versions above every earlier one, as the core's clock gives them
    private final AtomicLong versions = new AtomicLong(1L << 50);

    @Test
    void measures_the_writes_with_and_without_the_announce_index_on_mysql() throws Exception {
        try (JdbcTestDatabase ignored = JdbcTestDatabase.start("mysql:26", JdbcTestDatabase.MYSQL_CONNECTOR_J)) {
            String with = JdbcTestDatabase.freshTable();
            String without = JdbcTestDatabase.freshTable();
            Store withIndex = JdbcTestDatabase.open(with, "default");
            Store withoutIndex = JdbcTestDatabase.open(without, "default");
            dropAnnounceIndex(without);
            fill(withIndex);
            fill(withoutIndex);
            long[][] single = new long[2][ROUNDS];
            long[][] batch = new long[2][ROUNDS];
            long[][] insert = new long[2][ROUNDS];
            for (int round = 0; round < ROUNDS; round++) {
                // alternating which table goes first, so that a drift of the server weighs on both alike
                int first = round % 2;
                for (int i = 0; i < 2; i++) {
                    int table = (first + i) % 2;
                    Store store = table == 0 ? withIndex : withoutIndex;
                    single[table][round] = singleUpdates(store);
                    batch[table][round] = batchUpdates(store);
                    insert[table][round] = inserts(store, round);
                }
            }
            System.out.printf("%nannounce index on MySQL 26, %,d rows held, median of %d rounds (µs per row)%n", ROWS,
                    ROUNDS);
            report("single-row update", single, SINGLE_WRITES);
            report("batch update (" + BATCH + " rows)", batch, BATCHES * BATCH);
            report("single-row insert", insert, SINGLE_WRITES);
            withIndex.close();
            withoutIndex.close();
        }
    }

    private static void dropAnnounceIndex(String table) throws SQLException {
        try (Connection connection = JdbcTestDatabase.dataSource().getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP INDEX " + table + "_announced ON " + table);
        }
    }

    private void fill(Store store) {
        for (int from = 0; from < ROWS; from += 1_000) {
            List<Write> writes = new ArrayList<>();
            for (int i = from; i < from + 1_000; i++) {
                writes.add(write("k" + i));
            }
            store.write(writes);
        }
    }

    private Write write(String key) {
        return Write.value(key, key.getBytes(StandardCharsets.UTF_8), VALUE, versions.incrementAndGet());
    }

    private long singleUpdates(Store store) {
        long start = System.nanoTime();
        for (int i = 0; i < SINGLE_WRITES; i++) {
            store.write(List.of(write("k" + (i * 7919 % ROWS))));
        }
        return System.nanoTime() - start;
    }

    private long batchUpdates(Store store) {
        long start = System.nanoTime();
        for (int b = 0; b < BATCHES; b++) {
            List<Write> writes = new ArrayList<>();
            for (int i = 0; i < BATCH; i++) {
                writes.add(write("k" + ((b * BATCH + i) * 104_729 % ROWS)));
            }
            store.write(writes);
        }
        return System.nanoTime() - start;
    }

    // new keys, the same ones on both tables
    private long inserts(Store store, int round) {
        long start = System.nanoTime();
        for (int i = 0; i < SINGLE_WRITES; i++) {
            store.write(List.of(write("n" + round + "-" + i)));
        }
        return System.nanoTime() - start;
    }

    private static void report(String what, long[][] nanos, int rows) {
        double with = median(nanos[0]) / 1_000.0 / rows;
        double without = median(nanos[1]) / 1_000.0 / rows;
        System.out.printf("  %-28s with %8.1f   without %8.1f   %+5.1f %%%n", what, with, without,
                (with - without) / without * 100);
    }

    private static long median(long[] values) {
        long[] sorted = values.clone();
        Arrays.sort(sorted);
        return sorted[sorted.length / 2];
    }
}
