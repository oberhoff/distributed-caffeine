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
package io.github.oberhoff.distributedcaffeine.adapter.postgresql;

import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;

/**
 * The plans and times of the scan ({@link Store#scan}) and the count ({@link Store#countValues}) on a table of a million
 * rows, a tenth of them tombstones, in PostgreSQL 18 (a single server in a container): {@code EXPLAIN (ANALYZE,
 * BUFFERS)} of the first page, a page in the middle and the count, the statements as the store runs them, then a whole
 * scan in pages of 1,000 and the count, timed. Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(1_800)
// an experiment reports what it measures, it asserts nothing; the SQL runs against a test container, unknown to the IDE
@SuppressWarnings({"java:S2699", "SqlNoDataSourceInspection", "SqlResolve"})
class PostgresScanExperimentTest {

    private static final int ROWS = 1_000_000;
    private static final int PAGE = 1_000;
    private static final long LONG_MICROS = Duration.ofDays(1).toNanos() / 1_000;

    @Test
    void explains_and_times_the_scan_and_the_count() throws Exception {
        try (PostgresTestDatabase database = PostgresTestDatabase.start("postgres:18",
                PostgresTopology.SINGLE_SERVER)) {
            String table = PostgresTestDatabase.freshTable();
            try (Store created = PostgresAdapter.newBuilder(database.dataSource, "suite", table)
                    .withListenerDataSource(database.listener).build()
                    .createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY))) {
                PostgresStore store = (PostgresStore) created;
                String qualified = "suite." + table;
                try (Connection connection = database.dataSource.getConnection()) {
                    fill(connection, qualified);
                    String middle = middleId(connection, qualified);
                    explain(connection, "the first page", store.scanSql(), "");
                    explain(connection, "a page in the middle", store.scanSql(), middle);
                    explainCount(connection, store.countSql());
                }
                time(store);
            }
        }
    }

    // a million rows written a microsecond apart, every tenth a tombstone, then the statistics updated
    private static void fill(Connection connection, String qualified) throws SQLException {
        long start = System.nanoTime();
        try (Statement statement = connection.createStatement()) {
            statement.execute("""
                    INSERT INTO %s (discriminator, id, key, value, state, version, write_time)
                    SELECT 'default', md5(i::text), convert_to('key-' || i, 'UTF8'),
                        CASE WHEN i %% 10 = 0 THEN NULL ELSE convert_to('value-' || i, 'UTF8') END,
                        CASE WHEN i %% 10 = 0 THEN 'TOMBSTONE' ELSE 'VALUE' END, i,
                        now() - (%d - i) * interval '1 microsecond'
                    FROM generate_series(1, %d) AS i""".formatted(qualified, ROWS, ROWS));
            statement.execute("ANALYZE " + qualified);
        }
        System.out.printf("filled %,d rows in %d ms%n", ROWS, (System.nanoTime() - start) / 1_000_000);
    }

    private static String middleId(Connection connection, String qualified) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(
                     "SELECT id FROM %s ORDER BY id OFFSET %d LIMIT 1".formatted(qualified, ROWS / 2))) {
            resultSet.next();
            return resultSet.getString(1);
        }
    }

    // the binds of PostgresStore#scan: discriminator, cursor, maximum age, limit, maximum age, discriminator
    private static void explain(Connection connection, String what, String sql, String after) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("EXPLAIN (ANALYZE, BUFFERS) " + sql)) {
            statement.setString(1, "default");
            statement.setString(2, after);
            statement.setLong(3, LONG_MICROS);
            statement.setInt(4, PAGE + 1);
            statement.setLong(5, LONG_MICROS);
            statement.setString(6, "default");
            print(what, statement);
        }
    }

    // the binds of PostgresStore#countValues: discriminator, maximum age, discriminator
    private static void explainCount(Connection connection, String sql) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("EXPLAIN (ANALYZE, BUFFERS) " + sql)) {
            statement.setString(1, "default");
            statement.setLong(2, LONG_MICROS);
            statement.setString(3, "default");
            print("the count", statement);
        }
    }

    private static void print(String what, PreparedStatement statement) throws SQLException {
        //noinspection JavaPrintToLogpoint
        System.out.println("--- " + what);
        try (ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                System.out.println(resultSet.getString(1));
            }
        }
    }

    private static void time(Store store) {
        long start = System.nanoTime();
        long rows = 0;
        int pages = 0;
        @Nullable String cursor = null;
        do {
            ScanPage page = store.scan(cursor, PAGE, Duration.ofDays(1));
            rows += page.rows().size();
            pages++;
            cursor = page.next();
        } while (cursor != null);
        System.out.printf("whole scan: %,d rows in %,d pages, %d ms%n", rows, pages,
                (System.nanoTime() - start) / 1_000_000);
        for (int run = 1; run <= 5; run++) {
            long counting = System.nanoTime();
            long count = store.countValues(Duration.ofDays(1));
            System.out.printf("count %d: %,d values in %d ms%n", run, count, (System.nanoTime() - counting) / 1_000_000);
        }
    }
}
