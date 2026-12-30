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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedAsyncLoadingCache;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.JacksonSerializer;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.RecordingListener;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.testing.LogCapture;
import io.github.oberhoff.distributedcaffeine.testing.TestPools;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The PostgreSQL adapter end to end: caches distributing through it in every mode and format, the schema checks on
 * start, and recovery when the listening session breaks.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
abstract class PostgresAdapterTest {

    private static final Duration LONG = Duration.ofHours(1);
    // the connection of a transaction bound to the thread, as Spring binds one (transactionAware)
    private static final ThreadLocal<@Nullable Connection> BOUND = new ThreadLocal<>();

    private final PostgresTestDatabase database = PostgresTestDatabase.get();
    private final String table = PostgresTestDatabase.freshTable();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        // every cache closed: the shared registry is empty again (a leak would grow with every cache opened)
        assertThat(PostgresListener.openSessions()).as("no listening session left").isZero();
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private PostgresAdapter.Builder adapter() {
        return PostgresAdapter.newBuilder(database.dataSource, "adapter", table)
                .withListenerDataSource(database.listener);
    }

    private DistributedCaffeine<String, String> strings(PostgresAdapter<String, String> adapter) {
        return DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000));
    }

    private DistributedCache<String, String> cache(Function<DistributedCaffeine<String, String>,
            DistributedCaffeine<String, String>> configuration) {
        return track(configuration.apply(strings(adapter().build())).build());
    }

    // a data source handing out the caller's connection inside the caller's transaction, as a transaction-aware one
    // does (Spring's TransactionAwareDataSourceProxy): the cache refuses that connection rather than commit the
    // caller's transaction along with its own work, which a put used to do, leaving the caller's rows written before it
    // committed though the caller rolled back (VISION.md, "A deadline of the core's own")
    @Test
    void a_connection_inside_the_callers_transaction_is_refused_and_the_transaction_left_alone() throws Exception {
        String rows = table + "_app";
        try (Connection connection = database.dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE adapter." + rows + " (id text PRIMARY KEY)");
        }
        DataSource transactionAware = transactionAware(database.dataSource);
        DistributedCache<String, String> cache = track(strings(PostgresAdapter.newBuilder(transactionAware, "adapter",
                table).withListenerDataSource(database.listener).build()).build());

        try (Connection transaction = database.dataSource.getConnection()) {
            transaction.setAutoCommit(false);
            try (Statement statement = transaction.createStatement()) {
                statement.execute("INSERT INTO adapter." + rows + " VALUES ('before the put')");
            }
            BOUND.set(transaction);
            try {
                assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOf(StoreException.class)
                        .hasMessageContaining("inside a transaction");
            } finally {
                BOUND.remove();
                transaction.rollback();
                transaction.setAutoCommit(true);
            }
        }

        try (Connection connection = database.dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM adapter." + rows)) {
            resultSet.next();
            assertThat(resultSet.getLong(1)).as("the caller's rollback undid its row").isZero();
        }
        assertThat(cache.distributedPolicy().store().get("k")).as("nothing written in the caller's transaction")
                .isNull();
        cache.put("k", "v");
        assertThat(cache.distributedPolicy().store().get("k")).as("outside it, as before").isNotNull();
    }

    // the rights the README names, on a table another user created: everything a cache does with them, listening and
    // maintenance included
    @Test
    void a_user_with_the_documented_rights_on_an_existing_table_uses_the_cache() {
        cache(configuration -> configuration).close();
        database.execute("DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'user_of_it') THEN "
                + "CREATE ROLE user_of_it LOGIN PASSWORD 'user_of_it'; END IF; END $$");
        database.execute("GRANT USAGE ON SCHEMA adapter TO user_of_it");
        database.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON adapter.\"" + table + "\" TO user_of_it");
        database.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA adapter TO user_of_it");
        PGSimpleDataSource restricted = new PGSimpleDataSource();
        restricted.setUrl(database.jdbcUrl());
        restricted.setUser("user_of_it");
        restricted.setPassword("user_of_it");
        DistributedCache<String, String> cache = track(strings(PostgresAdapter.newBuilder(restricted, "adapter", table)
                .build()).withStore(store -> store.withMaintenanceInterval(Duration.ofMillis(200))).build());
        DistributedCache<String, String> other = cache(configuration -> configuration);

        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
        cache.putAll(Map.of("a", "1", "b", "2"));
        assertThat(other.getIfPresent("a")).isEqualTo("1");
        other.put("a", "3");
        await(() -> "3".equals(cache.getIfPresent("a")));
        cache.invalidate("a");
        assertThat(cache.distributedPolicy().store().get("b")).isNotNull();
        cache.invalidateAll();
        await(() -> other.getIfPresent("b") == null);
        pause(500); // maintenance runs
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    // a pool handing out connections with auto-commit off (HikariCP's auto-commit=false, common with Spring and JPA),
    // for everything the cache does: the schema, the listener's check that its messages arrive, writes and reads. After
    // a pause, as the pool then checks the connection before it hands it out, which must not count as a transaction
    @Test
    void a_pool_without_auto_commit_serves_the_cache_like_any_other() {
        HikariConfig config = TestPools.postgresqlConfig();
        config.setDataSource(database.listener); // connects directly
        config.setMaximumPoolSize(2);
        config.setAutoCommit(false);
        HikariDataSource pool = track(new HikariDataSource(config));
        DistributedCache<String, String> cache = track(strings(PostgresAdapter.newBuilder(pool, "adapter", table)
                .build()).build());
        DistributedCache<String, String> other = cache(configuration -> configuration);

        cache.put("k", "first");
        assertThat(other.getIfPresent("k")).isEqualTo("first");
        pause(700); // HikariCP checks a connection idle for more than 500 ms
        cache.put("k", "second");

        await(() -> "second".equals(other.getIfPresent("k")));
        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    // the pool's connections, but inside a transaction bound to the thread its connection, closing it left to its owner
    private static DataSource transactionAware(DataSource pool) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, arguments) -> {
                    Connection inTransaction = BOUND.get();
                    if (method.getName().equals("getConnection") && inTransaction != null) {
                        return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                                new Class<?>[]{Connection.class}, (connection, call, parameters) ->
                                        call.getName().equals("close") ? null : invoked(call, inTransaction,
                                                parameters));
                    }
                    return invoked(method, pool, arguments);
                });
    }

    private static @Nullable Object invoked(Method method, Object target, @Nullable Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    // maintenance

    // the rows to prune are chosen first and deleted then: one written in between is the newest, whatever it was before
    @Test
    @Produces(stores = RealStore.POSTGRESQL, faults = Fault.ROW_LOST)
    void a_value_written_while_it_is_being_pruned_stays() throws Exception {
        Store store = track(adapter().build().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        for (String hash : List.of("a", "b", "c")) {
            byte[] bytes = hash.getBytes(StandardCharsets.UTF_8);
            store.write(List.of(Write.value(hash, bytes, bytes, 1)));
            pause(20);
        }

        try (Connection writer = database.dataSource.getConnection()) {
            writer.setAutoCommit(false);
            try (Statement statement = writer.createStatement()) {
                statement.execute("UPDATE adapter." + table + " SET version = 2, write_time = clock_timestamp() "
                        + "WHERE id = 'a'");
                CompletableFuture<Integer> pruned = CompletableFuture.supplyAsync(() ->
                        store.pruneToSize(1, Duration.ofMillis(1), 100));
                await(() -> blocked(table)); // it chose the row, and waits for the write to delete it
                writer.commit();
                assertThat(pruned.get(20, TimeUnit.SECONDS)).as("b only, the write of a being the newest").isEqualTo(1);
            } finally {
                writer.rollback();
                writer.setAutoCommit(true);
            }
        }

        assertThat(store.read(List.of("a", "b", "c"), LONG)).containsOnlyKeys("a", "c");
    }

    // whether a statement on the table waits for another transaction
    private boolean blocked(String name) {
        try (Connection connection = database.dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM pg_stat_activity WHERE "
                     + "wait_event_type = 'Lock' AND query LIKE '%DELETE FROM%" + name + "%'")) {
            resultSet.next();
            return resultSet.getLong(1) > 0;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // distribution

    @Test
    void a_write_elsewhere_drops_the_held_copy() {
        DistributedCache<String, String> writer = cache(Function.identity());
        DistributedCache<String, String> holder = cache(Function.identity());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("new");
        holder.invalidate("k");
        await(() -> writer.policy().getIfPresentQuietly("k") == null);
        assertThat(writer.getIfPresent("k")).isNull();
    }

    @Test
    void with_population_a_write_elsewhere_replaces_the_held_copy() {
        DistributedCache<String, String> writer = cache(Function.identity());
        DistributedCache<String, String> holder = cache(builder ->
                builder.withDistributionMode(DistributionMode.UPDATE));
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        await(() -> "new".equals(holder.policy().getIfPresentQuietly("k")));
    }

    @Test
    void invalidateAll_reaches_every_instance_and_the_store() {
        DistributedCache<String, String> first = cache(Function.identity());
        DistributedCache<String, String> second = cache(Function.identity());
        first.putAll(Map.of("a", "1", "b", "2"));
        assertThat(second.getAllPresent(List.of("a", "b"))).isEqualTo(Map.of("a", "1", "b", "2"));

        first.invalidateAll();

        await(() -> second.asMap().isEmpty());
        assertThat(second.getAllPresent(List.of("a", "b"))).isEmpty();
    }

    @Test
    void caches_in_one_table_are_told_apart_by_their_discriminator() {
        DistributedCache<String, String> orders = track(strings(adapter().withDiscriminator("orders").build()).build());
        DistributedCache<String, String> users = track(strings(adapter().withDiscriminator("users").build()).build());

        orders.put("k", "order");
        users.put("k", "user");
        users.invalidateAll();

        assertThat(requireNonNull(orders.distributedPolicy().store().get("k")).value()).isEqualTo("order");
        assertThat(users.distributedPolicy().store().get("k")).isNull();
        assertThat(orders.getIfPresent("k")).isEqualTo("order");
    }

    // names holding dots keep their caches apart on the change feed too: joined by dots alone, (t.a, b) and (t, a.b)
    // met on one channel, and each cache took the other's changes, its invalidateAll included (the fresh audit,
    // 2026-12-23). Names without a dot keep the channel they always had, so instances of an earlier version still hear
    // them
    @Test
    void names_holding_dots_keep_caches_apart_on_the_change_feed() {
        assertThat(PostgresTable.channelName("adapter", table, "d")).isEqualTo("dc_adapter." + table + ".d");
        assertThat(PostgresTable.channelName("adapter", table + ".a", "b"))
                .isNotEqualTo(PostgresTable.channelName("adapter", table, "a.b"));
        assertThat(PostgresTable.channelName("a.b", "c", "d")).isNotEqualTo(PostgresTable.channelName("a", "b.c", "d"));
        AtomicInteger removals = new AtomicInteger();
        DistributedCache<String, String> first = track(strings(PostgresAdapter.newBuilder(database.dataSource,
                "adapter", table + ".a").withDiscriminator("b").withListenerDataSource(database.listener).build())
                .withCaffeine(caffeine -> caffeine.removalListener((key, value, cause) -> removals.incrementAndGet()))
                .build());
        DistributedCache<String, String> second = track(strings(adapter().withDiscriminator("a.b").build()).build());
        first.put("k", "first");
        assertThat(first.asMap()).containsKey("k");

        second.put("k", "second");
        second.invalidateAll();
        pause(1_000);

        assertThat(removals).as("the other cache's changes reach no copy here").hasValue(0);
        assertThat(first.getIfPresent("k")).isEqualTo("first");
    }

    record Order(String id, int amount) {
    }

    @Test
    void every_format_round_trips() {
        // BINARY (Fory, the default)
        DistributedCache<String, Order> binary = track(DistributedCaffeine.newBuilder(
                        PostgresAdapter.newBuilder(database.dataSource, "adapter", table + "_binary")
                                .withListenerDataSource(database.listener).<String, Order>build())
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(100)).build());
        binary.put("k", new Order("o1", 3));
        assertThat(requireNonNull(binary.distributedPolicy().store().get("k")).value()).isEqualTo(new Order("o1", 3));

        // JSON (jsonb)
        DistributedCache<String, Order> json = track(DistributedCaffeine.newBuilder(
                        PostgresAdapter.newBuilder(database.dataSource, "adapter", table + "_json")
                                .withListenerDataSource(database.listener).<String, Order>build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(new JacksonSerializer<>(Order.class, true)))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(100)).build());
        json.put("k", new Order("o2", 5));
        assertThat(requireNonNull(json.distributedPolicy().store().get("k")).value()).isEqualTo(new Order("o2", 5));
        assertThat(columnType(table + "_json", "value")).isEqualTo("jsonb");

        // TEXT
        DistributedCache<String, String> text = cache(Function.identity());
        text.put("k", "ünïcödé");
        assertThat(requireNonNull(text.distributedPolicy().store().get("k")).value()).isEqualTo("ünïcödé");
        assertThat(columnType(table, "value")).isEqualTo("text");
    }

    @Test
    void an_asynchronous_loading_cache_loads_through_the_store() throws Exception {
        DistributedAsyncLoadingCache<String, String> loading = track(strings(adapter().build())
                .buildAsync((key, executor) -> CompletableFuture.completedFuture("loaded-" + key)));
        DistributedCache<String, String> reader = cache(Function.identity());

        assertThat(loading.get("k").get(10, TimeUnit.SECONDS)).isEqualTo("loaded-k");
        assertThat(reader.getIfPresent("k")).isEqualTo("loaded-k");
    }

    @Test
    void listening_holds_one_connection_of_the_data_source_for_all_caches_and_gives_it_back_as_broken() {
        String application = "dc-adapter-" + table;
        HikariConfig config = TestPools.postgresqlConfig();
        config.setJdbcUrl(database.jdbcUrl());
        config.setUsername(PostgresTestDatabase.USER);
        config.setPassword(PostgresTestDatabase.PASSWORD);
        config.addDataSourceProperty("ApplicationName", application);
        // one connection for listening, one for everything else: a connection taken over and not given back, or
        // given back and handed out again, would leave nothing to reconnect with
        config.setMaximumPoolSize(2);
        config.setConnectionTimeout(2_000);
        HikariDataSource pool = track(new HikariDataSource(config));
        DistributedCache<String, String> writer = track(strings(PostgresAdapter.newBuilder(pool, "adapter", table)
                .build()).withDistributionMode(DistributionMode.NONE).build());
        writer.put("k", "old");
        assertThat(listening(application)).as("nothing listens without distribution").isZero();

        DistributedCache<String, String> first = track(strings(PostgresAdapter.newBuilder(pool, "adapter", table)
                .build()).build());
        DistributedCache<String, String> second = track(strings(PostgresAdapter.newBuilder(pool, "adapter", table)
                .build()).build());
        assertThat(listening(application)).as("one session for both").isEqualTo(1);
        for (int round = 0; round < 3; round++) {
            String value = "round " + round;
            assertThat(first.getIfPresent("k")).isNotNull();
            assertThat(second.getIfPresent("k")).isNotNull();
            writer.put("k", value);
            await(() -> first.policy().getIfPresentQuietly("k") == null
                    && second.policy().getIfPresentQuietly("k") == null);
            assertThat(first.getIfPresent("k")).isEqualTo(value);

            String terminated = requireNonNull(listener(application));
            database.execute("SELECT pg_terminate_backend(" + terminated + ")");
            await(() -> listening(application) == 1 && !terminated.equals(listener(application))
                    && first.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED
                    && second.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
        }
        writer.put("k", "after the reconnects");
        await(() -> first.policy().getIfPresentQuietly("k") == null
                && second.policy().getIfPresentQuietly("k") == null);
    }

    // the process id of the session listening for an application, null if none listens (reconnecting)
    private @Nullable String listener(String application) {
        try {
            return query("SELECT pid FROM pg_stat_activity WHERE application_name = '" + application
                    + "' AND query LIKE 'LISTEN%'");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // the sessions of an application whose last statement was a LISTEN: those listening
    private int listening(String application) {
        try {
            return Integer.parseInt(requireNonNull(query("SELECT count(*) FROM pg_stat_activity WHERE "
                    + "application_name = '" + application + "' AND query LIKE 'LISTEN%'")));
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void a_row_of_no_cache_fails_as_the_store() {
        cache(Function.identity()).put("k", "v");
        database.execute("INSERT INTO adapter.\"" + table + "\" (discriminator, id, state, version, write_time) "
                + "VALUES ('" + PostgresAdapter.DEFAULT_DISCRIMINATOR + "', 'foreign', 'UNKNOWN', 5, now())");

        try (var store = adapter().build().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))) {
            List<String> foreign = List.of("foreign");
            assertThatThrownBy(() -> store.read(foreign, LONG)).isInstanceOf(StoreException.class)
                    .hasMessageContaining("UNKNOWN");
        }
    }

    @Test
    void a_table_dropped_while_caches_use_it_fails_clearly_and_is_created_when_a_cache_is_built_again() {
        DistributedCache<String, String> cache = cache(Function.identity());
        cache.put("a", "1");

        database.execute("DROP TABLE adapter.\"" + table + "\"");

        assertThatThrownBy(() -> cache.put("a", "2")).isInstanceOfSatisfying(StoreException.class,
                e -> assertThat(e.isRetryable()).isFalse()).hasMessageContaining("does not exist");
        DistributedCache<String, String> rebuilt = cache(Function.identity());
        rebuilt.put("a", "3");
        assertThat(rebuilt.getIfPresent("a")).isEqualTo("3");
    }

    // recovery

    @Test
    @Produces(stores = RealStore.POSTGRESQL, faults = Fault.LOSS)
    void a_broken_listening_session_degrades_reconnects_and_revalidates() {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder =
                cache(builder -> builder.withCaffeine(CaffeineConfigurer::recordStats));
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        long interruptions = holder.distributedStats().interruptionCount();
        long gaps = holder.distributedStats().gapCount();
        database.terminateListeners();
        // degraded from the loss until the resume, which is attempted at once: as short as a reconnect, so seen by
        // its count (beyond the ones of the cache's start), not by polling the state
        await(() -> holder.distributedStats().interruptionCount() > interruptions);
        writer.put("k", "written while the session was down");

        await(() -> holder.distributedStats().gapCount() > gaps
                && holder.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
        // awaited, not read once: a reconnect quicker than the write (found on GitHub) checks "old" after the gap, and
        // the write then arrives as a message, delivered asynchronously. Missed by both, "old" would stay for good
        await(() -> "written while the session was down".equals(holder.getIfPresent("k")));
    }

    // a write committed around a reconnect of the listening session reaches every instance, by its message or by the
    // check after the gap, never by neither (watched since the property test on PostgreSQL 9 and 12, nightly
    // 2026-12-09, seed 4: a write committed after the gap's check reached no instance, which kept its copy trusted).
    // The session broken again and again, at varying moments, while a writer writes one key all along; a copy that
    // missed both would stay, and the round would time out on it
    @Test
    void a_write_around_a_reconnect_reaches_every_instance() throws Exception {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> updating =
                cache(builder -> builder.withDistributionMode(DistributionMode.UPDATE));
        DistributedCache<String, String> invalidating = cache(Function.identity());
        // what the listening session did in the round (its connections, each notification and its sender), for a
        // failure to tell whether PostgreSQL sent the write's notification and it was lost here, or none arrived
        List<String> trace = new CopyOnWriteArrayList<>();
        PostgresListener.observe(database.listener, event -> trace.add(System.nanoTime() / 1_000 + " " + event));
        try {
            for (int round = 0; round < 30; round++) {
                trace.clear();
                aroundAReconnect(round, writer, updating, invalidating, trace);
            }
        } finally {
            PostgresListener.observe(database.listener, null);
        }
    }

    // the race behind the test above, made certain: PostgreSQL queues a write's notification just before it commits. If
    // the only listening session ends then, PostgreSQL up to 12 moves its queue past that entry, the next session
    // starts behind it, and the check after the gap reads before the commit: the write reached no instance, which kept
    // its copy for good (found 2026-12-10 on GitHub, whose commits are slow). The commit held up here by waiting for a
    // synchronous standby that does not exist
    @Test
    @Produces(stores = RealStore.POSTGRESQL, faults = Fault.LOST)
    void a_write_still_committing_while_the_session_reconnects_reaches_every_instance() throws Exception {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder = cache(Function.identity());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");
        CompletableFuture<Void> write;
        String written;
        setSynchronousStandby("nobody");
        try {
            // a session open before the reload takes the setting when PostgreSQL signals it, which may come after the
            // new sessions see it already (setSynchronousStandby waits for those): a write committing before that is not
            // held up, and the next one is (found 2026-12-23 on GitHub, a Dependabot pull request's run)
            int attempt = 0;
            do {
                attempt++;
                written = "new " + attempt;
                String value = written;
                write = CompletableFuture.runAsync(() -> writer.put("k", value));
                pause(500); // until it waits in its commit, which PostgreSQL 9.6 does not show (pg_stat_activity)
            } while (write.isDone() && attempt < 5);
            assertThat(write).as("held up in its commit, after %d attempts", attempt).isNotDone();

            database.terminateListeners();
            pause(1_000); // the new session listens, and what is held is checked, as far as it can be meanwhile
        } finally {
            setSynchronousStandby("");
        }
        write.get(20, TimeUnit.SECONDS);

        String last = written;
        await(() -> last.equals(holder.getIfPresent("k")));
    }

    // a cache suspecting the session silent lets go of it; where no new one can be connected, the others on it, which
    // suspect nothing, hear nothing from then on: told of a loss at once, rather than trusting their copies until their
    // own heartbeat fails (found by the review of 2026-12-11), so each resumes by itself, which is a gap
    @Test
    void a_session_let_go_of_and_not_replaced_is_a_loss_for_the_other_caches_on_it() {
        AtomicBoolean refusing = new AtomicBoolean();
        DataSource listening = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, method, arguments) -> {
                    if (refusing.get() && method.getName().equals("getConnection")) {
                        throw new SQLException("refused by the test");
                    }
                    return invoked(method, database.listener, arguments);
                });
        RecordingListener other = new RecordingListener();
        ChangeSubscription suspecting = subscribe(listening, new RecordingListener());
        ChangeSubscription unsuspecting = subscribe(listening, other);

        refusing.set(true);
        assertThatThrownBy(suspecting::resume).isInstanceOf(StoreException.class).hasMessageContaining("refused");

        assertThat(other.awaitLosses(1, Duration.ofSeconds(5))).isEqualTo(1);
        assertThatThrownBy(unsuspecting::resume).isInstanceOf(StoreException.class);
        assertThatThrownBy(suspecting::resume).isInstanceOf(StoreException.class);
        refusing.set(false);
        suspecting.resume();
        unsuspecting.resume();
        assertThat(other.losses()).as("told once").isEqualTo(1);
    }

    private ChangeSubscription subscribe(DataSource listening, RecordingListener listener) {
        Store store = track(PostgresAdapter.newBuilder(database.dataSource, "adapter", table)
                .withListenerDataSource(listening).build()
                .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        return track(((ChangeFeed) store).subscribe(listener));
    }

    private void setSynchronousStandby(String name) {
        database.execute("ALTER SYSTEM SET synchronous_standby_names = '" + name + "'");
        database.execute("SELECT pg_reload_conf()");
        await(() -> name.equals(synchronousStandby()));
    }

    private @Nullable String synchronousStandby() {
        try {
            return query("SHOW synchronous_standby_names");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private void aroundAReconnect(int round, DistributedCache<String, String> writer,
                                  DistributedCache<String, String> updating,
                                  DistributedCache<String, String> invalidating, List<String> trace)
            throws InterruptedException {
        String prefix = "round " + round + ", write ";
        writer.put("k", prefix + "before");
        // both holding it (its message arrives asynchronously, after the previous round's value)
        await(() -> (prefix + "before").equals(updating.getIfPresent("k")));
        await(() -> (prefix + "before").equals(invalidating.getIfPresent("k")));

        AtomicBoolean writing = new AtomicBoolean(true);
        Thread writes = new Thread(() -> {
            for (int i = 0; writing.get(); i++) {
                writer.put("k", prefix + i);
            }
        });
        writes.start();
        pause(round % 10 * 3L); // the break at varying moments of the writes
        database.terminateListeners();
        pause(50); // writes go on through the loss, the reconnect and the check after the gap
        writing.set(false);
        writes.join();

        var row = requireNonNull(writer.distributedPolicy().store().get("k"));
        String last = row.value();
        try {
            // the updating one holds the last value; the invalidating one holds it or nothing, never an older one
            await(() -> last.equals(updating.getIfPresent("k")));
            await(() -> {
                String held = invalidating.policy().getIfPresentQuietly("k");
                return held == null || held.equals(last);
            });
        } catch (AssertionError e) {
            throw new AssertionError(prefix + "last: the store holds " + row + "; the updating one holds "
                    + updating.policy().getIfPresentQuietly("k") + ", the invalidating one "
                    + invalidating.policy().getIfPresentQuietly("k") + "; the updating one is "
                    + updating.distributedPolicy().synchronizationState() + " with " + updating.distributedStats()
                    + "; the listening session:\n"
                    + String.join("\n", trace), e);
        }
        assertThat(updating.getIfPresent("k")).as(prefix + "last").isEqualTo(last);
    }

    // schema

    @Test
    void the_table_is_created_with_marker_index_and_columns_and_reused() throws SQLException {
        try (LogCapture log = new LogCapture()) {
            cache(Function.identity()).put("k", "v");
            cache(Function.identity());
            assertThat(log.count("Created the table")).as("once, by the first: " + log.text()).isEqualTo(1);
            assertThat(log.text()).as("named as the cache")
                    .containsPattern("PostgreSQL \\S+/\\S+: Created the table");
        }

        assertThat(query("SELECT obj_description(to_regclass('adapter.\"" + table + "\"')::oid, 'pg_class')"))
                .isEqualTo(PostgresTable.MARKER);
        assertThat(query("SELECT count(*) FROM pg_indexes WHERE schemaname = 'adapter' AND tablename = '" + table
                + "' AND indexdef LIKE '%(discriminator, state, write_time)%'")).isEqualTo("1");
        assertThat(columnType(table, "key")).isEqualTo("text");
        assertThat(columnType(table, "version")).isEqualTo("bigint");
        assertThat(columnType(table, "stamp")).as("no stamp since step 3: ages decide").isNull();
        assertThat(columnType(table, "basis")).isNull();
        assertThat(query("SELECT to_regclass('adapter.\"" + table + "_versions\"') IS NOT NULL"))
                .as("the version sequence").isEqualTo("t");
    }

    @Test
    void a_table_without_its_indexes_is_used_and_each_is_warned_of_with_the_statement() throws SQLException {
        cache(Function.identity()).close();
        String indexes = "SELECT string_agg(indexname, ',' ORDER BY indexname) FROM pg_indexes WHERE schemaname = "
                + "'adapter' AND tablename = '" + table + "' AND indexname NOT LIKE '%_pkey'";
        String created = requireNonNull(query(indexes));
        assertThat(created.split(",", -1)).as("the maintenance and the expiry index").hasSize(2);
        for (String index : created.split(",", -1)) {
            database.execute("DROP INDEX adapter.\"" + index + "\"");
        }

        String warnings;
        try (LogCapture log = new LogCapture()) {
            DistributedCache<String, String> cache = cache(Function.identity());
            cache.put("k", "v");
            assertThat(cache.getIfPresent("k")).isEqualTo("v");
            assertThat(log.count("has no index on (discriminator, state, write_time)")).as(log.text()).isEqualTo(1);
            assertThat(log.count("has no index on (discriminator, expire_time)")).as(log.text()).isEqualTo(1);
            warnings = log.text();
        }
        // the statements as logged
        warnings.lines().filter(line -> line.contains("Create it with: "))
                .map(line -> line.substring(line.indexOf("CREATE INDEX"))).forEach(database::execute);
        assertThat(query(indexes)).isEqualTo(created);
        try (LogCapture log = new LogCapture()) {
            cache(Function.identity());
            assertThat(log.count("has no index on")).as("nothing missing any more").isZero();
        }
    }

    @Test
    void a_table_without_the_marker_is_refused_unless_it_is_reset() {
        database.execute("CREATE SCHEMA IF NOT EXISTS adapter");
        database.execute("CREATE TABLE adapter.\"" + table + "\" (id text, cache_entry bytea)");

        Function<DistributedCaffeine<String, String>, DistributedCaffeine<String, String>> unchanged =
                Function.identity();
        assertThatThrownBy(() -> cache(unchanged)).isInstanceOf(StoreException.class)
                .hasMessageContaining("withSchemaReset");

        DistributedCache<String, String> reset = track(strings(adapter().withSchemaReset().build()).build());
        reset.put("k", "v");
        assertThat(reset.getIfPresent("k")).isEqualTo("v");
    }

    @Test
    void a_reset_drops_a_table_of_distributed_caffeine_0_x_with_rows() {
        database.execute("CREATE SCHEMA IF NOT EXISTS adapter");
        database.execute("CREATE TABLE adapter.\"" + table + "\" (discriminator text, hash text, operation text, "
                + "status text, timestamp timestamptz, PRIMARY KEY (discriminator, hash))");
        database.execute("INSERT INTO adapter.\"" + table + "\" VALUES ('', '1', null, 'CACHED', now())");

        DistributedCache<String, String> reset = track(strings(adapter().withSchemaReset().build()).build());
        reset.put("k", "v");
        assertThat(reset.getIfPresent("k")).isEqualTo("v");
    }

    @Test
    void a_reset_never_drops_a_foreign_table_with_rows_or_a_table_of_another_version() throws SQLException {
        database.execute("CREATE SCHEMA IF NOT EXISTS adapter");
        database.execute("CREATE TABLE adapter.\"" + table + "\" (id text)");
        database.execute("INSERT INTO adapter.\"" + table + "\" VALUES ('foreign')");
        DistributedCaffeine<String, String> resetting = strings(adapter().withSchemaReset().build());
        assertThatThrownBy(resetting::build)
                .isInstanceOf(StoreException.class).hasMessageContaining("not distributed-caffeine's");
        assertThat(query("SELECT count(*) FROM adapter.\"" + table + "\"")).as("kept").isEqualTo("1");

        database.execute("COMMENT ON TABLE adapter.\"" + table + "\" IS 'distributed-caffeine schema 2'");
        for (boolean reset : new boolean[] {false, true}) {
            DistributedCaffeine<String, String> builder = strings((reset ? adapter().withSchemaReset() : adapter())
                    .build());
            assertThatThrownBy(builder::build).isInstanceOf(StoreException.class)
                    .hasMessageContaining("later version").hasMessageContaining("schema 2");
        }
        assertThat(query("SELECT count(*) FROM adapter.\"" + table + "\"")).as("kept").isEqualTo("1");
    }

    @Test
    void a_table_of_an_earlier_version_is_refused_unless_it_is_reset() throws SQLException {
        // a table of 0.8 or 0.9: the same layout, the marker without the hash format
        DistributedCache<String, String> earlier = cache(Function.identity());
        earlier.put("k", "earlier");
        earlier.close();
        database.execute("COMMENT ON TABLE adapter.\"" + table + "\" IS 'distributed-caffeine schema 1'");

        DistributedCaffeine<String, String> unchanged = strings(adapter().build());
        assertThatThrownBy(unchanged::build).isInstanceOf(StoreException.class)
                .hasMessageContaining("earlier version").hasMessageContaining("withSchemaReset");
        assertThat(query("SELECT count(*) FROM adapter.\"" + table + "\"")).as("kept").isNotEqualTo("0");

        DistributedCache<String, String> reset = track(strings(adapter().withSchemaReset().build()).build());
        assertThat(reset.getIfPresent("k")).as("dropped with its rows").isNull();
        reset.put("k", "v");
        assertThat(reset.getIfPresent("k")).isEqualTo("v");
        assertThat(query("SELECT obj_description(to_regclass('adapter.\"" + table + "\"'))"))
                .isEqualTo(PostgresTable.MARKER);
    }

    @Test
    void a_reset_never_drops_a_table_of_a_later_hash_format_revision() {
        cache(Function.identity()).close();
        database.execute("COMMENT ON TABLE adapter.\"" + table
                + "\" IS 'distributed-caffeine schema=1 hash=xxh3-128/2'");

        for (boolean reset : new boolean[] {false, true}) {
            DistributedCaffeine<String, String> builder = strings((reset ? adapter().withSchemaReset() : adapter())
                    .build());
            assertThatThrownBy(builder::build).isInstanceOf(StoreException.class)
                    .hasMessageContaining("later version").hasMessageContaining("xxh3-128/2");
        }
    }

    @Test
    void a_table_created_for_other_serializers_is_refused() {
        cache(Function.identity());

        DistributedCaffeine<String, byte[]> binary = DistributedCaffeine.newBuilder(PostgresAdapter.newBuilder(
                        database.dataSource, "adapter", table).withListenerDataSource(database.listener)
                        .<String, byte[]>build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(100));
        assertThatThrownBy(binary::build)
                .isInstanceOf(StoreException.class).hasMessageContaining("column value is text, expected bytea");
    }

    @Test
    void without_the_right_to_create_the_table_the_start_fails_with_the_ddl() {
        database.execute("DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'reader') THEN "
                + "CREATE ROLE reader LOGIN PASSWORD 'reader'; END IF; END $$");
        database.execute("CREATE SCHEMA IF NOT EXISTS adapter");
        database.execute("GRANT USAGE ON SCHEMA adapter TO reader");
        HikariConfig config = TestPools.postgresqlConfig();
        config.setJdbcUrl(database.jdbcUrl());
        config.setUsername("reader");
        config.setPassword("reader");
        try (HikariDataSource reader = new HikariDataSource(config)) {
            DistributedCaffeine<String, String> builder = strings(PostgresAdapter.newBuilder(reader, "adapter", table)
                    .build()).withDistributionMode(DistributionMode.NONE);
            assertThatThrownBy(builder::build)
                    .isInstanceOf(StoreException.class)
                    .hasMessageContaining("cannot be created")
                    .hasMessageContaining("CREATE TABLE \"adapter\".\"" + table + "\"");
        }
    }

    @Test
    void names_over_63_bytes_are_rejected_and_derived_names_shortened() {
        String long64 = "x".repeat(64);
        assertThatThrownBy(() -> PostgresAdapter.newBuilder(database.dataSource, "adapter", long64))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("63 bytes");
        assertThatThrownBy(() -> PostgresAdapter.newBuilder(database.dataSource, long64, "t"))
                .isInstanceOf(IllegalArgumentException.class);

        PostgresTable longest = new PostgresTable("s".repeat(63), "t".repeat(63), "d".repeat(100), Format.TEXT,
                Format.TEXT);
        assertThat(longest.channel.getBytes(java.nio.charset.StandardCharsets.UTF_8)).hasSizeLessThanOrEqualTo(63);
        assertThat(longest.indexName.getBytes(java.nio.charset.StandardCharsets.UTF_8)).hasSizeLessThanOrEqualTo(63);
        assertThat(new PostgresTable("s".repeat(63), "t".repeat(63), "e".repeat(100), Format.TEXT, Format.TEXT).channel)
                .as("distinct caches, distinct channels").isNotEqualTo(longest.channel);

        // a mixed-case name survives as given
        DistributedCache<String, String> mixed = track(strings(PostgresAdapter.newBuilder(database.dataSource,
                "Adapter", "Mixed" + table).withListenerDataSource(database.listener).build()).build());
        mixed.put("k", "v");
        assertThat(mixed.getIfPresent("k")).isEqualTo("v");
    }

    // null if there is no such column
    private @Nullable String columnType(String tableName, String column) {
        try {
            return query("SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = to_regclass("
                    + "'adapter.\"" + tableName + "\"') AND attname = '" + column + "'");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // the first column of the first row; null if there is no row
    private @Nullable String query(String sql) throws SQLException {
        DataSource dataSource = database.dataSource;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet resultSet = statement.executeQuery()) {
            return resultSet.next() ? resultSet.getString(1) : null;
        }
    }
}
