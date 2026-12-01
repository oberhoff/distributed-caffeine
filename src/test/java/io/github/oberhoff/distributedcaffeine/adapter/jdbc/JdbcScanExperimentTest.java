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

import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * The plan and time of the count ({@link Store#countValues}) and the time of a whole scan ({@link Store#scan}) on a
 * table of a million rows, a tenth of them tombstones, in MySQL 9 and MariaDB 13 (a single server in a container):
 * {@code EXPLAIN} of the count as the store runs it, then a whole scan in pages of 1,000 and the count, timed. Run with
 * {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(3_600)
// an experiment reports what it measures, it asserts nothing; the SQL runs against a test container, unknown to the IDE
@SuppressWarnings({"java:S2699", "SqlNoDataSourceInspection", "SqlResolve"})
class JdbcScanExperimentTest {

    private static final int ROWS = 1_000_000;

    @Test
    void explains_and_times_the_count_and_the_scan_on_mysql_9() throws Exception {
        run("mysql:9", JdbcTestDatabase.MYSQL_CONNECTOR_J, true);
    }

    @Test
    void explains_and_times_the_count_and_the_scan_on_mariadb_13() throws Exception {
        run("mariadb:13", JdbcTestDatabase.MARIADB_CONNECTOR_J, false);
    }

    private static void run(String image, String driver, boolean mysql) throws Exception {
        //noinspection JavaPrintToLogpoint
        System.out.println("=== " + image);
        try (JdbcTestDatabase ignored = JdbcTestDatabase.start(image, driver)) {
            DataSource dataSource = JdbcTestDatabase.dataSource();
            String table = JdbcTestDatabase.freshTable();
            Adapter<String, String> adapter = JdbcTestDatabase.adapter(mysql, dataSource, table, "default");
            try (Store created = adapter.createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY))) {
                JdbcStore store = (JdbcStore) created;
                try (Connection connection = dataSource.getConnection()) {
                    fill(connection, table, mysql);
                    explain(connection, "the count", store.countSql(), true);
                }
                time(store);
                // the candidate indexes, added by hand: the store's count as it is, then split into what the first
                // index answers alone (the hash is in every secondary index of InnoDB) and the values past their own
                // expiry, which the second answers
                try (Connection connection = dataSource.getConnection();
                     Statement statement = connection.createStatement()) {
                    long start = System.nanoTime();
                    statement.execute("CREATE INDEX %1$s_state ON %1$s (discriminator, state, write_time)"
                            .formatted(table));
                    statement.execute("CREATE INDEX %1$s_own ON %1$s (discriminator, expire_time)".formatted(table));
                    statement.execute("ANALYZE TABLE " + table);
                    System.out.printf("indexes added in %d ms%n", (System.nanoTime() - start) / 1_000_000);
                    explain(connection, "the count, with the indexes", store.countSql(), true);
                    timeCounts("the count, with the indexes", () -> store.countValues(Duration.ofDays(1)));
                    explain(connection, "the split count, values", VALUES_SQL.formatted(table), false);
                    explain(connection, "the split count, past their own expiry", PAST_SQL.formatted(table), true);
                    timeCounts("the split count, with the indexes", () -> split(connection, table));
                }
            }
        }
    }

    // a million rows written a microsecond apart, every tenth a tombstone, then the statistics updated
    private static void fill(Connection connection, String table, boolean mysql) throws SQLException {
        long start = System.nanoTime();
        try (Statement statement = connection.createStatement()) {
            String numbers;
            if (mysql) {
                statement.execute("SET SESSION cte_max_recursion_depth = " + (ROWS + 1));
                numbers = "WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d) "
                        .formatted(ROWS);
            } else {
                numbers = "";
            }
            String from = mysql ? "FROM n" : "FROM (SELECT seq AS i FROM seq_1_to_%d) AS n".formatted(ROWS);
            statement.execute(("INSERT INTO %s (discriminator, id, k, v, state, version, write_time) %s"
                    + "SELECT 'default', LEFT(SHA2(i, 256), 32), CONCAT('key-', i), "
                    + "IF(i %% 10 = 0, NULL, CONCAT('value-', i)), IF(i %% 10 = 0, 'TOMBSTONE', 'VALUE'), i, "
                    + "TIMESTAMPADD(MICROSECOND, CAST(i AS SIGNED) - %d, UTC_TIMESTAMP(6)) %s")
                    .formatted(table, numbers, ROWS, from));
            statement.execute("ANALYZE TABLE " + table);
        }
        System.out.printf("filled %,d rows in %d ms%n", ROWS, (System.nanoTime() - start) / 1_000_000);
    }

    // the count split as an index answers it: the value rows from the bound, the hash covered by the secondary index
    private static final String VALUES_SQL = "SELECT COUNT(*) FROM %s WHERE discriminator = ? AND state = 'VALUE' "
            + "AND write_time > ? AND id NOT LIKE '#%%'";
    // and those of them past their own expiry, by the index of expiry times
    private static final String PAST_SQL = "SELECT COUNT(*) FROM %s WHERE discriminator = ? AND expire_time <= ? "
            + "AND state = 'VALUE' AND write_time > ?";

    private interface Count {
        long count() throws SQLException;
    }

    private static long split(Connection connection, String table) throws SQLException {
        LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC);
        long values;
        try (PreparedStatement statement = connection.prepareStatement(VALUES_SQL.formatted(table))) {
            statement.setString(1, "default");
            statement.setObject(2, now.minusDays(1));
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                values = resultSet.getLong(1);
            }
        }
        try (PreparedStatement statement = connection.prepareStatement(PAST_SQL.formatted(table))) {
            statement.setString(1, "default");
            statement.setObject(2, now);
            statement.setObject(3, now.minusDays(1));
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                return values - resultSet.getLong(1);
            }
        }
    }

    private static void timeCounts(String what, Count count) throws SQLException {
        for (int run = 1; run <= 5; run++) {
            long counting = System.nanoTime();
            long counted = count.count();
            System.out.printf("%s %d: %,d values in %d ms%n", what, run, counted,
                    (System.nanoTime() - counting) / 1_000_000);
        }
    }

    // the binds: discriminator, then the lower bound (a day back) and, with now, the time now; for the past ones the
    // time now comes first
    private static void explain(Connection connection, String what, String sql, boolean withNow) throws SQLException {
        LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC);
        try (PreparedStatement statement = connection.prepareStatement("EXPLAIN " + sql)) {
            statement.setString(1, "default");
            boolean pastFirst = sql.contains("expire_time <= ?");
            statement.setObject(2, pastFirst ? now : now.minusDays(1));
            if (withNow) {
                statement.setObject(3, pastFirst ? now.minusDays(1) : now);
            }
            //noinspection JavaPrintToLogpoint
            System.out.println("--- " + what);
            try (ResultSet resultSet = statement.executeQuery()) {
                ResultSetMetaData meta = resultSet.getMetaData();
                while (resultSet.next()) {
                    StringBuilder line = new StringBuilder();
                    for (int column = 1; column <= meta.getColumnCount(); column++) {
                        line.append(meta.getColumnLabel(column)).append('=').append(resultSet.getString(column))
                                .append(' ');
                    }
                    System.out.println(line);
                }
            }
        }
    }

    private static void time(Store store) {
        long start = System.nanoTime();
        long rows = 0;
        int pages = 0;
        @Nullable String cursor = null;
        do {
            ScanPage page = store.scan(cursor, 1_000, Duration.ofDays(1));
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
