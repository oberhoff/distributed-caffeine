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

import com.zaxxer.hikari.HikariDataSource;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.testing.LogCapture;
import io.github.oberhoff.distributedcaffeine.testing.SilencingProxy;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Map;
import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The plain JDBC adapter itself, on MariaDB: its schema, its discriminators, and caches distributing through the core's
 * polls only.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
@SuppressWarnings("resource") // every cache a test opens is closed after it (@AfterEach)
abstract class JdbcAdapterTest {

    private final String table = JdbcTestDatabase.freshTable();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
    }

    private DistributedCache<String, String> cache(String discriminator) {
        return cache(JdbcTestDatabase.dataSource(), table, discriminator);
    }

    private DistributedCache<String, String> cache(DataSource dataSource, String tableName, String discriminator) {
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(
                        JdbcTestDatabase.adapter(dataSource, tableName, discriminator))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withPollInterval(Duration.ofMillis(50)))
                .build();
        closeables.add(cache);
        return cache;
    }

    @Test
    void the_table_and_its_index_are_created_once() throws SQLException {
        try (LogCapture log = new LogCapture()) {
            cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
            cache("another");
            assertThat(log.count("Created the table")).as("once, by the first: " + log.text()).isEqualTo(1);
            assertThat(log.text()).as("named as the cache")
                    .containsPattern("(MariaDB|MySQL) \\S+/\\S+: Created the table");
        }

        // whatever case the database keeps names in (MySQL on Linux: as created, case-sensitive)
        try (Connection connection = JdbcTestDatabase.dataSource().getConnection();
             ResultSet tables = connection.getMetaData().getTables(connection.getCatalog(), null, null, null)) {
            boolean found = false;
            while (tables.next()) {
                found |= tables.getString("TABLE_NAME").equalsIgnoreCase(table);
            }
            assertThat(found).as("the table " + table).isTrue();
        }
    }

    @Test
    void a_table_without_the_schema_marker_is_refused_naming_the_remedy_and_the_ddl() throws SQLException {
        // the layout of a pre-release version (stamp and basis columns), without a marker
        try (Connection connection = JdbcTestDatabase.dataSource().getConnection();
             java.sql.Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + table + " (discriminator VARCHAR(200) NOT NULL, "
                    + "id VARCHAR(200) NOT NULL, stamp BIGINT NOT NULL, basis BIGINT NOT NULL, "
                    + "PRIMARY KEY (discriminator, id))");
        }

        assertThatThrownBy(() -> cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR)).isInstanceOf(StoreException.class)
                .hasMessageContaining("without the schema marker").hasMessageContaining("drop it")
                .hasMessageContaining("COMMENT='" + JdbcStore.MARKER + "'");
    }

    @Test
    void without_the_right_to_create_the_table_the_start_fails_with_the_ddl() throws SQLException {
        try (HikariDataSource reader = JdbcTestDatabase.readerDataSource()) {
            DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(
                    JdbcTestDatabase.adapter(reader, table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR));
            assertThatThrownBy(builder::build)
                    .isInstanceOf(StoreException.class).hasMessageContaining("create it with")
                    .hasMessageContaining("COMMENT='" + JdbcStore.MARKER + "'");
        }
    }

    // the rights the README names, on a table another user created (JdbcTestDatabase#readerDataSource: SELECT, INSERT,
    // UPDATE, DELETE)
    @Test
    void a_user_with_the_documented_rights_on_an_existing_table_uses_the_cache() throws SQLException {
        DistributedCache<String, String> other = cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
        try (HikariDataSource restricted = JdbcTestDatabase.readerDataSource();
             DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(
                             JdbcTestDatabase.adapter(restricted, table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR))
                     .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                             .withValueSerializer(StringSerializer.ofString()))
                     .withStore(store -> store.withPollInterval(Duration.ofMillis(100))
                             .withMaintenanceInterval(Duration.ofMillis(200)))
                     .build()) {
            assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
            cache.putAll(Map.of("a", "1", "b", "2"));
            assertThat(other.getIfPresent("a")).isEqualTo("1");
            other.put("a", "3");
            await(() -> "3".equals(cache.getIfPresent("a")));
            cache.invalidate("a");
            assertThat(cache.distributedPolicy().store().get("b")).isNotNull();
            cache.invalidateAll();
            await(() -> other.getIfPresent("b") == null);
            assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
        }
    }

    @Test
    void a_table_of_this_layout_is_refused_without_its_marker_and_used_with_it() throws SQLException {
        cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR).close();
        comment("");
        assertThatThrownBy(() -> cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR)).isInstanceOf(StoreException.class)
                .hasMessageContaining("without the schema marker");
        comment("distributed-caffeine schema 2");
        assertThatThrownBy(() -> cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR)).isInstanceOf(StoreException.class)
                .hasMessageContaining("later version").hasMessageContaining("schema 2");

        comment(JdbcStore.MARKER); // as the DDL in the message creates it by hand
        DistributedCache<String, String> cache = cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
        cache.put("k", "v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");
    }

    private void comment(String comment) throws SQLException {
        try (Connection connection = JdbcTestDatabase.dataSource().getConnection();
             java.sql.Statement statement = connection.createStatement()) {
            statement.execute("ALTER TABLE " + table + " COMMENT='" + comment + "'");
        }
    }

    // found by ranges of the indexes, not by reading the cache's rows: with the scan, each call read all of them
    @Test
    @SuppressWarnings("SuspiciousInvocationHandlerImplementation") // asked for these methods only
    void maintenance_with_nothing_to_do_reads_next_to_nothing() throws Exception {
        int rows = 5_000;
        cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR); // creates the table
        try (Store store = JdbcTestDatabase.open(table, "large")) {
            List<Write> writes = new ArrayList<>();
            for (int i = 0; i < rows; i++) {
                writes.add(Write.value("h" + i, new byte[]{1}, new byte[]{2}, i + 1));
            }
            store.write(writes);
        }
        try (Connection connection = JdbcTestDatabase.dataSource().getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("ANALYZE TABLE " + table);
            // every call of the store on this one connection, whose session counts the rows read
            Connection kept = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class}, (proxy, method, arguments) ->
                            method.getName().equals("close") ? null : invoke(connection, method, arguments));
            DataSource single = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                    new Class<?>[]{DataSource.class}, (proxy, method, arguments) ->
                            method.getName().equals("getConnection") ? kept : null);
            try (Store store = JdbcTestDatabase.adapter(single, table, "large")
                    .createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY))) {
                long before = rowsRead(statement);

                assertThat(store.expire(Duration.ofHours(1), Long.MAX_VALUE, 1_000)).isZero();
                assertThat(store.pruneTombstones(Duration.ofMinutes(5), 1_000)).isZero();

                assertThat(rowsRead(statement) - before).as("rows read of " + rows).isLessThan(rows / 4);
            }
        }
    }

    private static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    // the rows the session read so far, by index or by scan, the reading of this very answer included (some hundred)
    private static long rowsRead(Statement statement) throws SQLException {
        long read = 0;
        try (ResultSet status = statement.executeQuery("SHOW SESSION STATUS LIKE 'Handler_read%'")) {
            while (status.next()) {
                read += status.getLong(2);
            }
        }
        return read;
    }

    @Test
    void a_table_without_its_indexes_is_used_and_each_is_warned_of_with_the_statement() throws Exception {
        cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR).close();
        List<String> created = indexes();
        assertThat(created).contains(table + "_state", table + "_expiring", table + "_announced");
        for (String index : List.of("_state", "_expiring", "_announced")) {
            sql("DROP INDEX " + table + index + " ON " + table);
        }

        String warnings;
        try (LogCapture log = new LogCapture()) {
            DistributedCache<String, String> cache = cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
            cache.put("k", "v");

            assertThat(cache.getIfPresent("k")).isEqualTo("v");
            assertThat(log.count("has no index on")).as(log.text()).isEqualTo(3);
            warnings = log.text();
        }
        // the statements as logged
        Matcher statement = Pattern.compile("CREATE INDEX \\S+ ON \\S+ \\([^)]+\\)").matcher(warnings);
        while (statement.find()) {
            sql(statement.group());
        }
        assertThat(indexes()).isEqualTo(created);
        try (LogCapture log = new LogCapture()) {
            cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
            assertThat(log.count("has no index on")).as("nothing missing any more").isZero();
        }
    }

    private static void sql(String sql) throws SQLException {
        try (Connection connection = JdbcTestDatabase.dataSource().getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private List<String> indexes() throws SQLException {
        List<String> names = new ArrayList<>();
        try (Connection connection = JdbcTestDatabase.dataSource().getConnection();
             java.sql.Statement statement = connection.createStatement();
             ResultSet found = statement.executeQuery("SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                     + "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '" + table + "' ORDER BY 1")) {
            while (found.next()) {
                names.add(found.getString(1));
            }
        }
        return names;
    }

    @Test
    void a_table_with_its_index_is_not_warned_of() {
        cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
        try (LogCapture log = new LogCapture()) {
            cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
            assertThat(log.count("has no index")).as(log.text()).isZero();
        }
    }

    @Test
    void a_table_name_other_than_an_identifier_is_refused() {
        DataSource dataSource = JdbcTestDatabase.dataSource();
        assertThatThrownBy(() -> MariaDbAdapter.newBuilder(dataSource, "cache; DROP TABLE x"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MySqlAdapter.newBuilder(dataSource, "cache; DROP TABLE x"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // either driver reaches either server: the product is told by the server's version, and the adapter of the
    // other one refused, naming the right one
    @Test
    void a_read_only_server_is_refused_as_retryable_naming_the_primary() throws SQLException {
        Adapter<String, String> adapter = JdbcTestDatabase.adapter(JdbcTestDatabase.dataSource(), table,
                JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
        StoreSettings settings = TestStoreSettings.of(Format.TEXT, Format.TEXT);
        DistributedCache<String, String> cache;
        JdbcTestDatabase.asRoot("SET GLOBAL read_only = ON");
        try {
            assertThatThrownBy(() -> adapter.createStore(settings))
                    .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isRetryable()).isTrue())
                    .hasMessageContaining("read-only").hasMessageContaining("needs the primary");
            // retryable, as a failover in progress: the cache starts without its store (VISION.md, "Starting without
            // the store") and connects once the server takes writes
            cache = cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
            assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
        } finally {
            JdbcTestDatabase.asRoot("SET GLOBAL read_only = OFF");
        }
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
        cache.put("k", "v");
    }

    // polls reaching a read-only server once the cache runs, while its writes reach the primary, as a
    // read/write-splitting proxy (ProxySQL, MaxScale) sends plain SELECTs to a replica, whose rows show late and would be
    // missed for good (JdbcStore#requireWritable): the cache is degraded instead, and back in step once the polls reach
    // the primary again
    @Test
    @Produces(stores = RealStore.JDBC, faults = {Fault.GAP, Fault.LOSS})
    void polls_reaching_a_read_only_server_degrade_the_cache_until_they_reach_the_primary() {
        AtomicBoolean replica = new AtomicBoolean();
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(
                        JdbcTestDatabase.adapter(pollsOnReplica(replica), table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withPollInterval(Duration.ofMillis(50)))
                .build();
        closeables.add(cache);
        cache.put("k", "v");
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);

        replica.set(true);
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.DEGRADED);
        cache.put("k", "written meanwhile"); // the writes still reach the primary
        replica.set(false);
        await(() -> cache.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
        assertThat(cache.getIfPresent("k")).isEqualTo("written meanwhile");
    }

    // the test database's data source, its polls answered as by a replica while the flag is set: a poll's reading of
    // read_only (the last row of its one statement) answers 1, everything else reaches the server as it is
    private static DataSource pollsOnReplica(AtomicBoolean replica) {
        DataSource real = JdbcTestDatabase.dataSource();
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, arguments) -> {
                    Object result;
                    try {
                        result = method.invoke(real, arguments);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    if (!(result instanceof Connection connection)) {
                        return result;
                    }
                    return Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                            (connectionProxy, connectionMethod, connectionArguments) -> {
                                Object[] passed = connectionArguments;
                                if (replica.get() && connectionMethod.getName().equals("prepareStatement")
                                        && passed != null && passed[0] instanceof String sql
                                        && sql.contains("UNION ALL") && sql.contains("@@read_only")) {
                                    passed = passed.clone();
                                    passed[0] = sql.replace("CAST(@@read_only AS CHAR)", "'1'");
                                }
                                try {
                                    return connectionMethod.invoke(connection, passed);
                                } catch (InvocationTargetException e) {
                                    throw e.getCause();
                                }
                            });
                });
    }

    @Test
    void the_other_products_adapter_is_refused_naming_the_right_one() {
        String right = JdbcTestDatabase.mysql() ? "MySqlAdapter" : "MariaDbAdapter";
        Adapter<String, String> other = JdbcTestDatabase.otherAdapter(table);
        StoreSettings settings = TestStoreSettings.of(Format.TEXT, Format.TEXT);
        assertThatThrownBy(() -> other.createStore(settings))
                .isInstanceOf(StoreException.class).hasMessageContaining("use " + right);
    }

    // neither Oracle nor MariaDB supports MySQL Connector/J on MariaDB: where it connects, it is refused; on MariaDB
    // 11.0 it does not even connect (it takes the version for MySQL 8's and asks for transaction_isolation, which
    // MariaDB has from 11.1 on)
    @Test
    void mysql_connector_j_is_refused_on_mariadb_naming_the_right_driver() {
        assumeFalse(JdbcTestDatabase.mysql(), "MariaDB only");
        HikariDataSource connectorJ = JdbcTestDatabase.throughConnectorJ();
        closeables.add(connectorJ);

        Adapter<String, String> adapter =
                JdbcTestDatabase.adapter(connectorJ, table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
        StoreSettings settings = TestStoreSettings.of(Format.TEXT, Format.TEXT);
        assertThatThrownBy(() -> adapter.createStore(settings))
                .isInstanceOf(StoreException.class)
                .hasMessageMatching("(?s).*(use MariaDB Connector/J|Creating the table " + table + " failed).*");
    }

    // by the error codes both products share and the SQLState classes, whatever exception class the driver chose
    @Test
    void failures_are_classified_by_the_servers_error_whatever_the_driver() {
        assertThat(JdbcStore.rejected(new SQLException("deadlock", "40001", 1213))).isTrue();
        assertThat(JdbcStore.rejected(new SQLException("lock wait timeout", "HY000", 1205))).isTrue();
        assertThat(JdbcStore.rejected(new SQLException("read only", "HY000", 1290))).isTrue();
        assertThat(JdbcStore.rejected(new SQLException("serialization", "40001", 0))).isTrue();
        assertThat(JdbcStore.rejected(new SQLException("syntax", "42000", 1064))).isFalse();
        assertThat(JdbcStore.refusedAlone(new SQLException("data too long", "22001", 1406))).isTrue();
        assertThat(JdbcStore.refusedAlone(new SQLException("the table is full", "HY000", 1114))).isTrue();
        assertThat(JdbcStore.refusedAlone(new SQLException("syntax", "42000", 1064))).isFalse();
        assertThat(JdbcStore.refusedAlone(new SQLException("read only", "HY000", 1290))).isFalse();
        assertThat(JdbcStore.connectionLost(new SQLException("link failure", "08S01", 0))).isTrue();
        assertThat(JdbcStore.connectionLost(new SQLException("lock wait timeout", "HY000", 1205))).isFalse();
    }

    @Test
    void the_product_and_its_floor_are_told_by_the_servers_version() {
        assertThat(JdbcStore.Dialect.of("11.8.2-MariaDB-ubu2404")).isEqualTo(JdbcStore.Dialect.MARIADB);
        assertThat(JdbcStore.Dialect.of("8.0.36-28")).isEqualTo(JdbcStore.Dialect.MYSQL);
        assertThat(JdbcStore.Dialect.MARIADB.supports("10.2.6-MariaDB")).isTrue();
        assertThat(JdbcStore.Dialect.MARIADB.supports("10.1.48-MariaDB")).isFalse();
        assertThat(JdbcStore.Dialect.MARIADB.supports("13.0.2-MariaDB")).isTrue();
        assertThat(JdbcStore.Dialect.MYSQL.supports("5.7.9-log")).isTrue();
        assertThat(JdbcStore.Dialect.MYSQL.supports("5.6.51")).isFalse();
        assertThat(JdbcStore.Dialect.MYSQL.supports("26.10.0")).isTrue();
    }

    @Test
    void caches_distribute_through_the_cores_polls() {
        DistributedCache<String, String> writer = cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
        DistributedCache<String, String> holder = cache(JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("new");

        writer.invalidateAll();
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isNull();
        assertThat(holder.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    @Test
    void discriminators_keep_caches_in_one_table_apart() {
        DistributedCache<String, String> orders = cache("orders");
        DistributedCache<String, String> users = cache("users");

        orders.put("k", "order");
        users.put("k", "user");
        users.invalidateAll();

        assertThat(orders.distributedPolicy().store().get("k")).isNotNull();
        assertThat(users.distributedPolicy().store().get("k")).isNull();
    }

    // discriminators that differ only where MariaDB's and MySQL's default collations see no difference (case, accents,
    // trailing spaces) are two caches all the same: compared as their default collation compares, they shared their
    // rows (found 2026-12-21 by the hunt of area 3, shown 2026-12-23)
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"users|Users", "resume|résumé", "users|'users '"})
    void discriminators_differing_only_in_case_accents_or_trailing_spaces_keep_caches_apart(String one,
                                                                                            String other) {
        DistributedCache<String, String> first = cache(one);
        DistributedCache<String, String> second = cache(other);

        first.put("k", "first");
        second.put("k", "second");

        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("first");
        assertThat(requireNonNull(second.distributedPolicy().store().get("k")).value()).isEqualTo("second");
        second.invalidateAll();
        assertThat(first.distributedPolicy().store().get("k")).as("not cleared by the other").isNotNull();
    }

    // the discriminator as bytes, whatever the connection's character set: passed as text, a connection encoding in one
    // that lacks a character turned it into '?', so two discriminators differing in such characters shared their rows
    // (the fresh audit, 2026-12-23). MySQL only: MySQL Connector/J encodes text as the connection says, MariaDB
    // Connector/J always in UTF-8
    @Test
    void discriminators_stay_apart_whatever_the_connections_character_set() {
        assumeTrue(JdbcTestDatabase.mysql(), "MySQL only");
        HikariDataSource latin1 = JdbcTestDatabase.throughConnectorJLatin1();
        closeables.add(latin1);
        DistributedCache<String, String> first = cache(latin1, table, "cache ő");
        DistributedCache<String, String> second = cache(latin1, table, "cache ű");

        first.put("k", "first");
        second.put("k", "second");

        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("first");
        assertThat(requireNonNull(second.distributedPolicy().store().get("k")).value()).isEqualTo("second");
    }

    // a table name is compared as the server compares it, in both lookups of the schema check: on a server where the
    // case of table names counts (lower_case_table_names 0, as in the images here), a table differing only in case is
    // another table. Before, the check for the table ignored the case, took Cache for cache, and refused cache as
    // lacking the marker (the fresh audit, 2026-12-23)
    @Test
    void a_table_differing_only_in_case_is_another_table_where_the_server_counts_case() throws Exception {
        int folding;
        try (Connection root = JdbcTestDatabase.root();
             Statement statement = root.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT @@lower_case_table_names")) {
            resultSet.next();
            folding = resultSet.getInt(1);
        }
        assumeTrue(folding == 0, "a server where the case of table names counts");
        String upper = "Case_" + table;
        String lower = "case_" + table;
        DistributedCache<String, String> first = cache(JdbcTestDatabase.dataSource(), upper, "d");
        DistributedCache<String, String> second = cache(JdbcTestDatabase.dataSource(), lower, "d");

        first.put("k", "first");
        second.put("k", "second");

        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("first");
        assertThat(requireNonNull(second.distributedPolicy().store().get("k")).value()).isEqualTo("second");
    }

    // a data source that does not reset its connections: one connection, handed out again, closed by nobody
    private static DataSource sharing(Connection shared) {
        Connection unclosable = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("close")) {
                        return null;
                    }
                    try {
                        return method.invoke(shared, arguments);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, arguments) -> method.getName().equals("getConnection") ? unclosable
                        : method.invoke(JdbcTestDatabase.dataSource(), arguments));
    }

    @Test
    void a_connection_goes_back_to_the_data_source_as_it_came() throws SQLException {
        try (Connection shared = JdbcTestDatabase.dataSource().getConnection();
             Store store = JdbcTestDatabase.<String, String>adapter(sharing(shared), table,
                     JdbcTestDatabase.DEFAULT_DISCRIMINATOR)
                     .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))) {
            store.write(List.of(write(1)));
            assertThat(shared.getAutoCommit()).as("written in a transaction, then auto-commit again").isTrue();

            shared.setAutoCommit(false);
            store.write(List.of(write(2)));
            assertThat(shared.getAutoCommit()).as("came without auto-commit, goes back without").isFalse();
            assertThat(store.read(List.of("h"), Duration.ofHours(1))).containsKey("h");
        }
    }

    // an unconditional write of one key; versions are the core's to choose, any positive one does here
    // a data source the network silently stops carrying: the query timeout alone would not end the wait, MariaDB's
    // driver enforces it in the database (max_statement_time), which never receives the statement

    @Test
    @Produces(stores = RealStore.JDBC, faults = Fault.SLOWER_THAN_WINDOW)
    void an_operation_on_a_silent_connection_fails_within_the_timeout_instead_of_hanging() throws Exception {
        SilencingProxy proxy = new SilencingProxy(JdbcTestDatabase.host(), JdbcTestDatabase.port());
        closeables.add(proxy);
        HikariDataSource pool = JdbcTestDatabase.through(proxy.port());
        closeables.add(pool);
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(
                        JdbcTestDatabase.adapter(pool, table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000)
                        .withOperationTimeout(Duration.ofSeconds(2)))
                .withDistributionMode(DistributionMode.NONE) // no polls taking the pool's only connection
                .build();
        closeables.add(cache);
        cache.put("k", "before");

        // a write: failing with its outcome unknown, and not retried. At once after silencing, so that the pool hands
        // the silenced connection out again without checking it first
        proxy.silenceOpenConnections();
        long started = System.nanoTime();
        assertThatThrownBy(() -> cache.put("k", "during"))
                .isInstanceOfSatisfying(StoreException.class, e -> {
                    assertThat(e.getMessage()).contains("got no answer within"); // a timeout, not a connection lost
                    assertThat(e.isOutcomeUnknown()).isTrue();
                });
        assertThat(Duration.ofNanos(System.nanoTime() - started)).as("failing after the timeout, not hanging")
                .isLessThan(Duration.ofSeconds(6));

        // the broken connection is gone from the pool; a new one is carried
        cache.put("k", "after");

        // a read: failing, its outcome no question
        proxy.silenceOpenConnections();
        started = System.nanoTime();
        assertThatThrownBy(() -> cache.distributedPolicy().store().get("k"))
                .isInstanceOfSatisfying(StoreException.class, e -> {
                    assertThat(e.getMessage()).contains("got no answer within");
                    assertThat(e.isOutcomeUnknown()).isFalse();
                });
        assertThat(Duration.ofNanos(System.nanoTime() - started)).as("failing after the timeout, not hanging")
                .isLessThan(Duration.ofSeconds(6));

        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("after");
    }

    private static Write write(long version) {
        return Write.value("h", "k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8), version);
    }
}
