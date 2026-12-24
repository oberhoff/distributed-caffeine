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
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.SilencingProxy;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How the MariaDB and MySQL store classifies failures for the core's retries (VISION.md, "Write retries", and "MariaDB
 * and MySQL", step 4). With injected failures: a rejected statement or a connection that cannot be obtained is
 * retryable and certainly not applied, a broken connection retryable with a write's outcome unknown, other errors not
 * retryable, a batch failing after a part of it was written of unknown outcome; and the retries through a cache: the
 * store tries once, the core again. With the server's own failures, through the driver under test (the drivers report
 * the same error differently, which the classification must not depend on): a deadlock, a lock wait timeout, and the
 * session of a write killed while it waits.
 *
 * @author Andreas Oberhoff
 */
@Timeout(120)
// the SQL runs against the test database, unknown to the IDE
@SuppressWarnings("SqlNoDataSourceInspection")
abstract class JdbcRetryTest {

    private static final Duration LONG = Duration.ofHours(1);
    // an unconditional write; versions are the core's, any positive one does here
    private static final Write WRITE = write("h", "v", 1);
    // the operation timeout of the writes cut off from the client
    private static final Duration CUT_OFF_TIMEOUT = Duration.ofSeconds(2);

    private final AtomicInteger passingStatements = new AtomicInteger();
    private final AtomicInteger failingStatements = new AtomicInteger();
    private final AtomicInteger failingConnections = new AtomicInteger();
    private volatile SQLException connectionFailure = new SQLException("injected: cannot connect", "08001");
    private final AtomicInteger executions = new AtomicInteger();
    // what happens elsewhere right before the statement of that number (counted as executions), once
    private final AtomicReference<@Nullable Runnable> meanwhile = new AtomicReference<>();
    private volatile int meanwhileBefore;
    private volatile SQLException injected = deadlock();

    private static Write write(String hash, String value, long version) {
        return Write.value(hash, hash.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8),
                version);
    }

    // as the server reports them (SQLState, error code), not as a driver may have mapped them to exception classes
    private static SQLException deadlock() {
        return new SQLException("injected: Deadlock found when trying to get lock", "40001", 1213);
    }

    private static SQLException linkFailure() {
        return new SQLException("injected: Communications link failure", "08S01", 0);
    }

    private static SQLException syntaxError() {
        return new SQLException("injected: You have an error in your SQL syntax", "42000", 1064);
    }

    // the database's data source, with the next statements reading or writing rows failing; not the polls' scans
    // (which a cache runs meanwhile) nor the schema's check
    private DataSource faulty() {
        DataSource real = JdbcTestDatabase.dataSource();
        return (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getConnection")) {
                        if (failingConnections.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                            throw connectionFailure;
                        }
                        return connection((Connection) invoke(real, method, args));
                    }
                    return invoke(real, method, args);
                });
    }

    private Connection connection(Connection real) {
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    Object result = invoke(real, method, args);
                    if (method.getName().equals("prepareStatement") && ((String) args[0]).contains("discriminator")
                            && !((String) args[0]).contains("write_time >")) {
                        return statement((PreparedStatement) result);
                    }
                    return result;
                });
    }

    private PreparedStatement statement(PreparedStatement real) {
        InvocationHandler handler = (proxy, method, args) -> {
            if (method.getName().startsWith("execute")) {
                if (executions.incrementAndGet() == meanwhileBefore) {
                    Runnable elsewhere = meanwhile.getAndSet(null);
                    if (elsewhere != null) {
                        elsewhere.run();
                    }
                }
                if (passingStatements.getAndUpdate(n -> Math.max(0, n - 1)) == 0
                        && failingStatements.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    throw injected;
                }
            }
            return invoke(real, method, args);
        };
        return (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, handler);
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    // counting starts after the schema's check
    private Store store() {
        Store store = JdbcTestDatabase.adapter(faulty(), JdbcTestDatabase.freshTable(),
                JdbcTestDatabase.DEFAULT_DISCRIMINATOR).createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT));
        executions.set(0);
        return store;
    }

    private static Store store(DataSource dataSource, String table) {
        return JdbcTestDatabase.adapter(dataSource, table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR)
                .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT));
    }

    // no maintenance meanwhile, which would run statements of its own
    private DistributedCache<String, String> cache() {
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(
                        JdbcTestDatabase.adapter(faulty(), JdbcTestDatabase.freshTable(),
                                JdbcTestDatabase.DEFAULT_DISCRIMINATOR))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(10_000)
                        .withMaintenanceInterval(LONG))
                .build();
        executions.set(0);
        return cache;
    }

    private static void assertFailure(Runnable call, boolean outcomeUnknown, boolean retryable) {
        assertThatThrownBy(call::run).isInstanceOfSatisfying(StoreException.class, e -> {
            assertThat(e.isOutcomeUnknown()).as("outcome unknown: " + e.getMessage()).isEqualTo(outcomeUnknown);
            assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isEqualTo(retryable);
        });
    }

    // the store: one attempt, classified

    @Test
    @Produces(stores = RealStore.JDBC, faults = Fault.FAILS)
    void a_rejected_statement_is_retryable_and_certainly_not_applied() {
        try (Store store = store()) {
            failingStatements.set(1);
            injected = deadlock();

            assertFailure(() -> store.write(List.of(WRITE)), false, true);
            assertThat(executions).as("tried once").hasValue(1);
        }
    }

    @Test
    void a_connection_that_cannot_be_obtained_is_retryable_and_certainly_not_applied() {
        try (Store store = store()) {
            failingConnections.set(1);

            assertFailure(() -> store.write(List.of(WRITE)), false, true);
        }
    }

    // a pool that found no connection has waited its whole timeout (HikariCP: 30 s by default), which three attempts
    // would triple for the caller
    @Test
    void a_pool_that_waited_for_a_connection_in_vain_is_not_retryable() {
        try (Store store = store()) {
            connectionFailure = new SQLTransientConnectionException("injected: Connection is not available, request "
                    + "timed out after 30000ms");
            failingConnections.set(1);

            assertFailure(() -> store.write(List.of(WRITE)), false, false);
        }
    }

    @Test
    @Produces(stores = RealStore.JDBC, faults = Fault.OUTCOME_UNKNOWN)
    void a_broken_connection_is_retryable_with_a_writes_outcome_unknown() {
        try (Store store = store()) {
            injected = linkFailure();
            failingStatements.set(1);
            assertFailure(() -> store.write(List.of(WRITE)), true, true);
            failingStatements.set(1);
            assertFailure(() -> store.read(List.of("h"), LONG), false, true);
        }
    }

    @Test
    void other_errors_are_not_retryable() {
        try (Store store = store()) {
            failingStatements.set(1);
            injected = syntaxError();

            assertFailure(() -> store.write(List.of(WRITE)), false, false);
        }
    }

    // conditional writes go row by row, each committed by itself: a later row failing leaves the earlier ones written
    @Test
    void a_batch_failing_after_a_part_of_it_was_written_has_its_outcome_unknown() {
        try (Store store = store()) {
            passingStatements.set(1); // the first row's INSERT, then the second's fails
            failingStatements.set(1);
            injected = deadlock();

            assertThatThrownBy(() -> store.write(List.of(write("a", "v", 1).ifMissing(),
                    write("b", "v", 1).ifMissing())))
                    .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue())
                    .hasMessageContaining("part of the write");
        }
    }

    // a batch of advances is a transaction per chunk (JdbcStore#write): a statement failing in it rolls it back whole
    @Test
    void a_batch_of_advances_failing_within_a_chunk_is_not_applied() {
        try (Store store = store()) {
            passingStatements.set(1); // its upsert, then the read in the same transaction fails
            failingStatements.set(1);
            injected = deadlock();

            assertFailure(() -> store.write(List.of(write("a", "v", 1), write("b", "v", 1))), false, true);
            assertThat(store.read(List.of("a", "b"), LONG)).as("rolled back").isEmpty();
        }
    }

    // a chunk committed before a later one failed: the batch's outcome is unknown, the first chunk's rows written
    @Test
    void a_batch_of_advances_failing_after_a_chunk_was_committed_has_its_outcome_unknown() {
        try (Store store = store()) {
            List<Write> writes = new ArrayList<>();
            for (int i = 0; i < 1_001; i++) {
                writes.add(write(String.format("h%04d", i), "v", 1));
            }
            // the first chunk of 1,000: its upsert and the read after it; then the second's upsert fails
            passingStatements.set(2);
            failingStatements.set(1);
            injected = deadlock();

            assertThatThrownBy(() -> store.write(writes))
                    .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue())
                    .hasMessageContaining("part of the write");
            assertThat(store.read(List.of("h0000", "h0999", "h1000"), LONG)).containsOnlyKeys("h0000", "h0999");
        }
    }

    // an advancing write in one statement, which assigns its version and returns it: an UPDATE finding no row and an
    // INSERT after it took two for a new key, and a refusal (another instance's clock ahead) a read and a write more
    @Test
    void an_advancing_write_is_one_statement_new_key_or_not_and_never_refused() {
        try (Store store = store()) {
            Write first = write("a", "v", 100);
            WriteResult created = store.write(List.of(first));
            assertThat(executions).as("a new key").hasValue(1);

            executions.set(0);
            Write below = write("a", "w", 50);
            WriteResult raised = store.write(List.of(below));
            assertThat(executions).as("a key there, the proposal below its version").hasValue(1);
            assertThat(raised.refused()).isEmpty();
            assertThat(raised.version(below)).as("above the stored version").isGreaterThan(created.version(first));
            assertThat(requireNonNull(store.read(List.of("a"), LONG).get("a")).version())
                    .isEqualTo(raised.version(below));
        }
    }

    // a read in several statements, each with a time of its own

    @Test
    void the_ages_of_a_read_in_several_statements_compare_like_the_write_times() {
        try (Store store = store()) {
            store.write(List.of(write("a", "v", 1)));
            store.write(List.of(write(Store.CONTROL_HASH, "v", 1)));
            List<String> hashes = new ArrayList<>(List.of("a"));
            for (int i = 0; i < 1_000; i++) {
                hashes.add(String.format("missing%04d", i));
            }
            hashes.add(Store.CONTROL_HASH);
            executions.set(0);
            meanwhileBefore = 2;
            meanwhile.set(() -> pause(200)); // before the second statement, which reads the control row

            Map<String, Row> read = store.read(hashes, LONG);

            assertThat(executions).as("in two statements").hasValue(2);
            assertThat(requireNonNull(read.get("a")).age())
                    .as("written before the control row, so older, and hidden by it")
                    .isGreaterThanOrEqualTo(requireNonNull(read.get(Store.CONTROL_HASH)).age());
        }
    }

    // two instances drawing the same node bits propose the same version in the same millisecond (InternalVersion): the
    // batch coming second gets versions of its own above the first one's, each row its value, never another's at the
    // same version (before the store assigned, it read the rows back with a checksum of their values to tell them apart)
    @Test
    void a_batch_at_the_versions_of_another_instances_rows_gets_versions_of_its_own() {
        String table = JdbcTestDatabase.freshTable();
        try (Store store = store(faulty(), table); Store other = store(JdbcTestDatabase.dataSource(), table)) {
            executions.set(0);
            meanwhileBefore = 1; // before the upsert
            meanwhile.set(() -> other.write(List.of(write("a", "theirs", 7), write("b", "same", 7),
                    Write.tombstone("c", 7))));
            List<Write> mine = List.of(write("a", "mine", 7), write("b", "same", 7), write("c", "mine", 7));

            WriteResult result = store.write(mine);

            assertThat(result.refused()).isEmpty();
            Map<String, Row> rows = store.read(List.of("a", "b", "c"), LONG);
            for (Write write : mine) {
                assertThat(result.version(write)).as(write.hash() + " above the other's").isGreaterThan(7);
                Row row = requireNonNull(rows.get(write.hash()));
                assertThat(row.version()).isEqualTo(result.version(write));
                assertThat(row.value()).isEqualTo(write.value());
            }
        }
    }

    // through a cache: the core retries

    @Test
    void a_rejected_put_is_written_by_the_cores_next_attempt() {
        try (DistributedCache<String, String> cache = cache()) {
            failingStatements.set(2);
            injected = deadlock();

            cache.put("k", "v");

            assertThat(executions.get()).as("two rejected, then the third attempt").isGreaterThanOrEqualTo(3);
            assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("v");
        }
    }

    @Test
    void a_put_on_a_broken_connection_is_not_repeated_but_a_conditional_write_is() {
        try (DistributedCache<String, String> cache = cache()) {
            injected = linkFailure();
            failingStatements.set(1);
            assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOfSatisfying(StoreException.class,
                    e -> assertThat(e.isOutcomeUnknown()).isTrue());
            assertThat(executions).hasValue(1);

            executions.set(0);
            failingStatements.set(1);
            assertThat(cache.asMap().putIfAbsent("other", "v")).isNull();
            assertThat(executions.get()).as("broken, then repeated").isGreaterThanOrEqualTo(2);
        }
    }

    @Test
    void exhausted_retries_fail_after_three_attempts() {
        try (DistributedCache<String, String> cache = cache()) {
            failingStatements.set(5);
            injected = deadlock();

            assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOfSatisfying(StoreException.class,
                    e -> assertThat(e.isOutcomeUnknown()).isFalse()).hasMessageContaining("after 3 attempts");
            assertThat(executions).hasValue(3);
        }
    }

    // the server's own failures, through the driver under test

    @Test
    @Produces(stores = RealStore.JDBC, faults = Fault.FAILS)
    void a_real_deadlock_is_retryable_and_certainly_not_applied() throws Exception {
        String table = JdbcTestDatabase.freshTable() + "_deadlock";
        try (Connection setup = JdbcTestDatabase.dataSource().getConnection();
             Statement statement = setup.createStatement()) {
            statement.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, v INT)");
            statement.execute("INSERT INTO " + table + " VALUES (1, 0), (2, 0)");
        }
        try (HikariDataSource pool = JdbcTestDatabase.pool(2, null);
             Connection first = pool.getConnection(); Connection second = pool.getConnection()) {
            long waiter = id(first);
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            update(first, table, 1);
            update(second, table, 2);
            // each then waits for the other's row: the server picks one as the victim
            CompletableFuture<@Nullable SQLException> waiting = CompletableFuture.supplyAsync(() -> {
                try {
                    update(first, table, 2);
                    return null;
                } catch (SQLException e) {
                    return e;
                }
            });
            assertThat(awaitUpTo(() -> busy(waiter), Duration.ofSeconds(10), Duration.ofMillis(50)))
                    .as("the first session waiting").isTrue();
            SQLException victim = null;
            try {
                update(second, table, 1);
            } catch (SQLException e) {
                victim = e;
            }
            second.rollback();
            SQLException other = waiting.get(30, TimeUnit.SECONDS);
            first.rollback();
            SQLException deadlock = requireNonNull(victim != null ? victim : other, "no session was the victim");

            assertThat(deadlock.getErrorCode()).as(deadlock.toString()).isEqualTo(1213);
            assertThat(JdbcStore.rejected(deadlock)).as("rejected: " + deadlock).isTrue();
            assertThat(JdbcStore.connectionLost(deadlock)).as("not a lost connection: " + deadlock).isFalse();
        }
    }

    private static void update(Connection connection, String table, int id) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE " + table + " SET v = v + 1 WHERE id = " + id);
        }
    }

    // the session's id on the server
    private static long id(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT CONNECTION_ID()")) {
            resultSet.next();
            return resultSet.getLong(1);
        }
    }

    // whether the session runs a statement now (waiting for a lock, here), by the process list as the administrator
    // sees it: every session, whatever user and driver
    private static boolean busy(long session) {
        try (Connection root = JdbcTestDatabase.root();
             PreparedStatement statement = root.prepareStatement(
                     "SELECT COMMAND FROM information_schema.PROCESSLIST WHERE ID = ?")) {
            statement.setLong(1, session);
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next() && !"Sleep".equals(resultSet.getString(1));
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // a row locked by another session for longer than the store's sessions wait for a lock (1 s here): the server
    // gives up the store's statement (1205), whose transaction the store rolls back
    @Test
    void a_real_lock_wait_timeout_is_retryable_and_certainly_not_applied() throws SQLException {
        String table = JdbcTestDatabase.freshTable();
        try (HikariDataSource pool = JdbcTestDatabase.pool(2, "SET SESSION innodb_lock_wait_timeout = 1");
             Store store = store(pool, table)) {
            store.write(List.of(WRITE));
            try (Connection locker = JdbcTestDatabase.dataSource().getConnection()) {
                lock(locker, table);
                try {
                    assertFailure(() -> store.write(List.of(write("h", "w", 2))), false, true);
                } finally {
                    locker.rollback();
                    locker.setAutoCommit(true);
                }
            }

            Row row = requireNonNull(store.read(List.of("h"), LONG).get("h"));
            assertThat(row.version()).as("not applied").isEqualTo(1);
        }
    }

    // the session of a write waiting for a lock killed (as a server restarting, or an administrator, does it): the
    // connection breaks mid-statement, and whether the write applied is unknown to the store
    @Test
    @Produces(stores = RealStore.JDBC, faults = Fault.OUTCOME_UNKNOWN)
    void a_write_whose_session_is_killed_has_its_outcome_unknown() throws Exception {
        String table = JdbcTestDatabase.freshTable();
        // one connection: the store's session is the one whose id is read here
        try (HikariDataSource pool = JdbcTestDatabase.pool(1, null); Store store = store(pool, table)) {
            store.write(List.of(WRITE));
            long session;
            try (Connection connection = pool.getConnection()) {
                session = id(connection);
            }
            try (Connection locker = JdbcTestDatabase.dataSource().getConnection()) {
                lock(locker, table);
                try {
                    CompletableFuture<Void> writing = CompletableFuture.runAsync(
                            () -> store.write(List.of(write("h", "w", 2))));
                    assertThat(awaitUpTo(() -> busy(session), Duration.ofSeconds(10), Duration.ofMillis(50)))
                            .as("the write waiting").isTrue();
                    try (Connection root = JdbcTestDatabase.root(); Statement statement = root.createStatement()) {
                        statement.execute("KILL CONNECTION " + session);
                    }

                    assertThatThrownBy(() -> writing.get(30, TimeUnit.SECONDS)).cause()
                            .isInstanceOfSatisfying(StoreException.class, e -> {
                                assertThat(e.isOutcomeUnknown()).as("outcome unknown: " + e.getMessage()).isTrue();
                                assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isTrue();
                            });
                } finally {
                    locker.rollback();
                    locker.setAutoCommit(true);
                }
            }
        }
    }

    // a write whose call failed by its timeout lands within twice the timeout, if at all, as the store settings require
    // and the core's announcement waits for. Cut off from the client while it waits for a row lock, its statement and
    // the client's cancel alike, as a network failing does, it must not commit once the lock is released after three
    // timeouts. It did on every MySQL version and through either driver, where the client cancels a statement over a
    // second connection, as found in phase 4, item 6; MariaDB Connector/J cancels it on the server
    @Test
    void an_unconditional_write_cut_off_while_waiting_for_a_lock_does_not_land_after_its_bound() throws Exception {
        assertThat(versionAfterCutOff(write("h", "w", 2), CUT_OFF_TIMEOUT.multipliedBy(3))).as("not applied")
                .isEqualTo(1);
    }

    @Test
    void a_conditional_write_cut_off_while_waiting_for_a_lock_does_not_land_after_its_bound() throws Exception {
        assertThat(versionAfterCutOff(write("h", "w", 2).ifVersion(1), CUT_OFF_TIMEOUT.multipliedBy(3)))
                .as("not applied").isEqualTo(1);
    }

    // the same lock released within the timeout: the write lands, although its call fails, the client cut off
    @Test
    void a_write_cut_off_while_waiting_for_a_lock_released_in_time_lands() throws Exception {
        assertThat(versionAfterCutOff(write("h", "w", 2), CUT_OFF_TIMEOUT.dividedBy(2))).as("applied")
                .isEqualTo(2);
    }

    // the same for a new key, its insert waiting for a lock before any of its expressions run, so that the statement's
    // own check (JdbcStore#fresh) never sees it: another session's gap lock on the key, held for three timeouts and
    // rolled back. It landed then up to innodb_lock_wait_timeout after its start (the fresh audit, 2026-12-23).
    // Bounded per statement on MariaDB; on MySQL by the session's setting, the pool's initial SQL, as the adapter's
    // README tells
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void an_insert_of_a_new_key_cut_off_while_waiting_for_a_lock_does_not_land_after_its_bound(boolean ifMissing)
            throws Exception {
        Write write = write("n", "w", 2);
        assertThat(landedAfterCutOff(ifMissing ? write.ifMissing() : write)).as("not applied").isFalse();
    }

    // whether a write of the new key "n" through a proxy, waiting for a gap lock on it, was cut off there, its call
    // failed, and it landed after the lock was rolled back three timeouts after it began
    private static boolean landedAfterCutOff(Write write) throws Exception {
        String table = JdbcTestDatabase.freshTable();
        try (SilencingProxy proxy = new SilencingProxy(JdbcTestDatabase.host(), JdbcTestDatabase.port());
             HikariDataSource pool = JdbcTestDatabase.mysql()
                     ? JdbcTestDatabase.through(proxy.port(), "SET SESSION innodb_lock_wait_timeout = "
                     + JdbcStore.lockWaitSeconds(CUT_OFF_TIMEOUT))
                     : JdbcTestDatabase.through(proxy.port());
             Store store = JdbcTestDatabase.adapter(pool, table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR)
                     .createStore(new StoreSettings(Format.TEXT, Format.TEXT, CUT_OFF_TIMEOUT));
             Store direct = store(JdbcTestDatabase.dataSource(), table)) {
            store.write(List.of(WRITE));
            long session;
            try (Connection connection = pool.getConnection()) {
                session = id(connection);
            }
            try (Connection locker = JdbcTestDatabase.dataSource().getConnection()) {
                locker.setAutoCommit(false);
                try (PreparedStatement statement = locker.prepareStatement("SELECT id FROM " + table
                        + " WHERE discriminator = ? AND id = 'n' FOR UPDATE")) {
                    statement.setBytes(1, JdbcTestDatabase.DEFAULT_DISCRIMINATOR.getBytes(StandardCharsets.UTF_8));
                    try (ResultSet resultSet = statement.executeQuery()) {
                        assertThat(resultSet.next()).as("no row: a gap lock").isFalse();
                    }
                }
                long start = System.nanoTime();
                try {
                    CompletableFuture<WriteResult> writing = CompletableFuture.supplyAsync(
                            () -> store.write(List.of(write)));
                    assertThat(awaitUpTo(() -> busy(session), Duration.ofSeconds(10), Duration.ofMillis(10)))
                            .as("the write waiting").isTrue();
                    proxy.silenceOpenConnections();
                    proxy.silenceNewConnections(true);
                    assertThatThrownBy(() -> writing.get(30, TimeUnit.SECONDS)).cause()
                            .isInstanceOf(StoreException.class);
                    pauseUntil(start + CUT_OFF_TIMEOUT.multipliedBy(3).toNanos());
                } finally {
                    locker.rollback();
                    locker.setAutoCommit(true);
                }
            }
            // whatever was still waiting has run by then
            pauseUntil(System.nanoTime() + Duration.ofSeconds(1).toNanos());
            return direct.read(List.of("n"), LONG).get("n") != null;
        }
    }

    // what the polling's fake assumes (InternalPollingExplorationTest; VISION.md, phase 4, item 6): a write becomes
    // visible to scans when it commits, not before, dated by its statement's start, so a write held up longer than a
    // scan's window commits after every window that could report it (which the core's announcement covers)
    @Test
    void a_write_held_up_by_a_lock_is_visible_once_it_commits_dated_by_its_start() throws Exception {
        String table = JdbcTestDatabase.freshTable();
        try (Store store = store(JdbcTestDatabase.dataSource(), table)) {
            ChangeScan scan = (ChangeScan) store;
            store.write(List.of(WRITE));
            pauseUntil(System.nanoTime() + Duration.ofSeconds(2).toNanos());
            long held;
            try (Connection locker = JdbcTestDatabase.dataSource().getConnection()) {
                lock(locker, table);
                long start = System.nanoTime();
                CompletableFuture<WriteResult> writing = CompletableFuture.supplyAsync(
                        () -> store.write(List.of(write("h", "w", 2))));
                pauseUntil(start + Duration.ofSeconds(1).toNanos());
                assertThat(scan.changedWithin(Duration.ofMinutes(1))).as("not visible before it commits")
                        .extracting(Change::version).containsExactly(1L);
                pauseUntil(start + Duration.ofSeconds(3).toNanos());
                locker.commit();
                locker.setAutoCommit(true);
                writing.get(30, TimeUnit.SECONDS);
                held = System.nanoTime() - start;
            }
            assertThat(scan.changedWithin(Duration.ofSeconds(1))).as("dated by its start, " + held / 1_000_000
                    + " ms before its commit: outside a shorter window").isEmpty();
            assertThat(scan.changedWithin(Duration.ofNanos(held).plusSeconds(1))).as("inside a longer one")
                    .extracting(Change::version).containsExactly(2L);
        }
    }

    // the row's version once a write through a proxy, waiting for the row's lock, was cut off there, its call failed
    // with its outcome unknown, and the lock released the given time after the write began
    private static long versionAfterCutOff(Write write, Duration releaseAfter) throws Exception {
        String table = JdbcTestDatabase.freshTable();
        try (SilencingProxy proxy = new SilencingProxy(JdbcTestDatabase.host(), JdbcTestDatabase.port());
             HikariDataSource pool = JdbcTestDatabase.through(proxy.port());
             Store store = JdbcTestDatabase.adapter(pool, table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR)
                     .createStore(new StoreSettings(Format.TEXT, Format.TEXT, CUT_OFF_TIMEOUT));
             Store direct = store(JdbcTestDatabase.dataSource(), table)) {
            store.write(List.of(WRITE));
            long session;
            try (Connection connection = pool.getConnection()) {
                session = id(connection);
            }
            try (Connection locker = JdbcTestDatabase.dataSource().getConnection()) {
                lock(locker, table);
                long start = System.nanoTime();
                try {
                    CompletableFuture<WriteResult> writing = CompletableFuture.supplyAsync(
                            () -> store.write(List.of(write)));
                    assertThat(awaitUpTo(() -> busy(session), Duration.ofSeconds(10), Duration.ofMillis(10)))
                            .as("the write waiting").isTrue();
                    proxy.silenceOpenConnections();
                    proxy.silenceNewConnections(true);
                    if (releaseAfter.compareTo(CUT_OFF_TIMEOUT) < 0) {
                        pauseUntil(start + releaseAfter.toNanos());
                        locker.commit();
                    }
                    assertThatThrownBy(() -> writing.get(30, TimeUnit.SECONDS)).cause()
                            .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown())
                                    .as("outcome unknown: " + e.getMessage()).isTrue());
                    pauseUntil(start + releaseAfter.toNanos());
                } finally {
                    locker.rollback();
                    locker.setAutoCommit(true);
                }
            }
            // whatever was still waiting has run by then
            pauseUntil(System.nanoTime() + Duration.ofSeconds(1).toNanos());
            return requireNonNull(direct.read(List.of("h"), LONG).get("h")).version();
        }
    }

    @SuppressWarnings("java:S2925") // time passing is the point, there is nothing to poll
    private static void pauseUntil(long nanoTime) throws InterruptedException {
        long left = nanoTime - System.nanoTime();
        if (left > 0) {
            TimeUnit.NANOSECONDS.sleep(left);
        }
    }

    private static void lock(Connection connection, String table) throws SQLException {
        connection.setAutoCommit(false);
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT id FROM " + table + " WHERE id = 'h' FOR UPDATE")) {
            assertThat(resultSet.next()).as("the row locked").isTrue();
        }
    }
}
