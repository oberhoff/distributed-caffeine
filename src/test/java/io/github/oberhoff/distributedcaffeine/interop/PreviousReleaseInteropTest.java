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
package io.github.oberhoff.distributedcaffeine.interop;

import com.mongodb.client.MongoClients;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.oberhoff.distributedcaffeine.testing.TestPools;
import io.lettuce.core.RedisClient;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.mariadb.MariaDBContainer;
import org.testcontainers.mongodb.MongoDBContainer;
import org.testcontainers.mysql.MySQLContainer;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A rolling upgrade: instances of the previous release and of the current state on one cache at the same time
 * (VISION.md, the plan's hunt area 3). Runs where the released jar is given: {@code -Dinterop.jar=<path>}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "interop.jar", matches = ".+")
@SuppressWarnings("resource") // the container, the client and every cache are closed after the tests (Mixed)
class PreviousReleaseInteropTest {

    @Nested
    class PostgreSql extends Mixed {

        @Override
        String store() {
            return "PostgreSQL";
        }

        @Override
        GenericContainer<?> container() {
            return new GenericContainer<>("postgres:19").withEnv("POSTGRES_USER", "test")
                    .withEnv("POSTGRES_PASSWORD", "test").withEnv("POSTGRES_DB", "test").withExposedPorts(5432)
                    .waitingFor(Wait.forLogMessage(".*ready to accept connections.*", 2));
        }

        @Override
        AutoCloseable connect(GenericContainer<?> server) {
            return pool("jdbc:postgresql://" + server.getHost() + ":" + server.getMappedPort(5432) + "/test");
        }
    }

    @Nested
    class MariaDb extends Mixed {

        @Override
        String store() {
            return "MariaDB";
        }

        @Override
        GenericContainer<?> container() {
            assumeTrue(currentJdbcLayout(), OLD_JDBC_LAYOUT);
            return new MariaDBContainer("mariadb:13").withCommand("--character-set-server=utf8mb4");
        }

        @Override
        AutoCloseable connect(GenericContainer<?> server) {
            return pool("jdbc:mariadb://" + server.getHost() + ":" + server.getMappedPort(3306) + "/test");
        }
    }

    @Nested
    class MySql extends Mixed {

        @Override
        String store() {
            return "MySQL";
        }

        @Override
        GenericContainer<?> container() {
            assumeTrue(currentJdbcLayout(), OLD_JDBC_LAYOUT);
            return new MySQLContainer("mysql:26").withCommand("--character-set-server=utf8mb4");
        }

        @Override
        AutoCloseable connect(GenericContainer<?> server) {
            return pool("jdbc:mysql://" + server.getHost() + ":" + server.getMappedPort(3306)
                    + "/test?allowPublicKeyRetrieval=true&sslMode=DISABLED");
        }
    }

    // the JDBC table gained the announcement's column on 2026-12-15, without a migration (the adapter had no users),
    // so 0.10.0 cannot write into a table of the current state; the release after it shares the layout again
    static final String OLD_JDBC_LAYOUT = "0.10.0 predates the JDBC table's current layout: upgrade on a new place";

    static boolean currentJdbcLayout() {
        String jar = System.getProperty("interop.jar", "");
        if (jar.isEmpty()) {
            return false;
        }
        try (JarFile file = new JarFile(jar)) {
            for (JarEntry entry : Collections.list(file.entries())) {
                if (entry.getName().startsWith("META-INF/maven/") && entry.getName().endsWith("/pom.properties")) {
                    Properties properties = new Properties();
                    try (InputStream in = file.getInputStream(entry)) {
                        properties.load(in);
                    }
                    return !"0.10.0".equals(properties.getProperty("version"));
                }
            }
            throw new IllegalStateException("No version in " + jar);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static HikariDataSource pool(String url) {
        HikariConfig config = url.startsWith("jdbc:postgresql:") ? TestPools.postgresqlConfig()
                : TestPools.mysqlConfig();
        config.setJdbcUrl(url);
        config.setUsername("test");
        config.setPassword("test");
        config.setMaximumPoolSize(20);
        return new HikariDataSource(config);
    }

    @Nested
    class MongoDb extends Mixed {

        @Override
        String store() {
            return "MongoDB";
        }

        @Override
        GenericContainer<?> container() {
            return new MongoDBContainer("mongo:9").withReplicaSet();
        }

        @Override
        AutoCloseable connect(GenericContainer<?> server) {
            return MongoClients.create(((MongoDBContainer) server).getConnectionString());
        }
    }

    @Nested
    class Redis extends Mixed {

        @Override
        String store() {
            return "Redis";
        }

        @Override
        GenericContainer<?> container() {
            return new GenericContainer<>("redis:8").withExposedPorts(6379)
                    .waitingFor(Wait.forLogMessage("(?is).*ready to accept connections.*", 1));
        }

        @Override
        AutoCloseable connect(GenericContainer<?> server) {
            return RedisClient.create("redis://" + server.getHost() + ":" + server.getMappedPort(6379));
        }
    }

    /**
     * The scenarios, on one store: "old" is the released jar, "now" the current classes.
     */
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    @Timeout(120)
    abstract static class Mixed {

        private static final Path JAR = Path.of(System.getProperty("interop.jar", ""));
        private static final AtomicInteger NAMES = new AtomicInteger();
        private static final Duration LONG = Duration.ofHours(1);
        private static final long UNBOUNDED = 100_000;
        private static final Duration BEAT = Duration.ofMillis(500);

        private final List<InteropCache> open = new ArrayList<>();
        private String name = "";
        private @Nullable GenericContainer<?> container;
        private @Nullable AutoCloseable client;
        private @Nullable InteropLoader released;

        abstract String store();

        abstract GenericContainer<?> container();

        abstract AutoCloseable connect(GenericContainer<?> server);

        @BeforeAll
        void start() throws Exception {
            GenericContainer<?> server = container();
            container = server;
            server.start();
            client = connect(server);
            released = new InteropLoader(JAR);
        }

        @AfterAll
        void stop() throws Exception {
            if (client != null) {
                client.close();
            }
            if (released != null) {
                released.close();
            }
            if (container != null) {
                container.stop();
            }
        }

        @AfterEach
        void closeCaches() {
            open.forEach(InteropCache::close);
            open.clear();
            name = "";
        }

        private InteropCache cache(boolean old, String mode, long size) throws Exception {
            if (name.isEmpty()) {
                name = "interop_" + NAMES.incrementAndGet();
            }
            InteropCache cache = new InteropCache(old ? requireNonNull(released) : getClass().getClassLoader(),
                    store(), requireNonNull(client), name, mode, LONG, size, BEAT);
            open.add(cache);
            assertThat(cache.source().endsWith(JAR.getFileName().toString())).as(cache.source()).isEqualTo(old);
            return cache;
        }

        // each version creating the place, the other joining it; each writing what the other reads, replaces, removes
        @ParameterizedTest(name = "created by the previous release: {0}, {1}")
        @CsvSource({"true, INVALIDATE", "true, UPDATE", "false, INVALIDATE", "false, UPDATE"})
        void each_reads_replaces_and_removes_what_the_other_wrote(boolean oldFirst, String mode) throws Exception {
            InteropCache first = cache(oldFirst, mode, UNBOUNDED);
            InteropCache second = cache(!oldFirst, mode, UNBOUNDED);
            for (InteropCache[] pair : new InteropCache[][] {{first, second}, {second, first}}) {
                InteropCache writer = pair[0];
                InteropCache reader = pair[1];
                writer.put("k", "1 ü€😀");
                assertThat(reader.get("k")).isEqualTo("1 ü€😀");
                writer.put("k", "2");
                // replaced, not only dropped, in UPDATE mode: the message and its population read across the versions
                await(() -> "UPDATE".equals(mode) ? "2".equals(reader.held("k")) : reader.held("k") == null);
                assertThat(reader.get("k")).isEqualTo("2");

                writer.invalidate("k");
                await(() -> reader.held("k") == null);
                assertThat(reader.get("k")).isNull();

                writer.putAll(Map.of("a", "1", "b", "2"));
                assertThat(reader.get("a")).isEqualTo("1");
                assertThat(reader.get("b")).isEqualTo("2");
                writer.invalidateAll();
                await(() -> reader.held("a") == null && reader.held("b") == null);
                assertThat(reader.get("a")).isNull();
                reader.put("a", "after the invalidateAll");
                assertThat(writer.get("a")).isEqualTo("after the invalidateAll");
                writer.invalidate("a");
            }
        }

        // the atomic map methods of both versions on one key: no update lost
        @Test
        void atomic_updates_of_both_versions_lose_none() throws Exception {
            List<InteropCache> caches = List.of(cache(true, "INVALIDATE", UNBOUNDED),
                    cache(false, "INVALIDATE", UNBOUNDED));
            atOnce(caches, (instance, cache) -> {
                for (int i = 0; i < 100; i++) {
                    cache.lengthen();
                }
            });
            for (InteropCache cache : caches) {
                await(() -> requireNonNull(cache.get("k")).length() == 200);
            }
        }

        // writes, removals and invalidateAlls of two instances of each version at once: at rest, every instance
        // answers what the store holds
        @ParameterizedTest
        @ValueSource(strings = {"INVALIDATE", "UPDATE"})
        void instances_of_both_versions_converge(String mode) throws Exception {
            List<InteropCache> caches = List.of(cache(true, mode, UNBOUNDED), cache(false, mode, UNBOUNDED),
                    cache(true, mode, UNBOUNDED), cache(false, mode, UNBOUNDED));
            atOnce(caches, Mixed::workAtRandom);
            // instances without copies, so that they answer from the store
            InteropCache oldFresh = cache(true, "NONE", UNBOUNDED);
            InteropCache nowFresh = cache(false, "NONE", UNBOUNDED);
            for (int i = 0; i < 8; i++) {
                String key = "k" + i;
                String stored = nowFresh.get(key);
                assertThat(oldFresh.get(key)).as("both read the same row of " + key).isEqualTo(stored);
                for (InteropCache cache : caches) {
                    await(() -> Objects.equals(cache.get(key), stored));
                }
            }
        }

        private static void workAtRandom(int instance, InteropCache cache) {
            Random random = new Random(instance);
            for (int step = 0; step < 500; step++) {
                String key = "k" + random.nextInt(8);
                double choice = random.nextDouble();
                if (choice < 0.4) {
                    cache.put(key, instance + "/" + step);
                } else if (choice < 0.5) {
                    cache.invalidate(key);
                } else if (choice < 0.51) {
                    cache.invalidateAll();
                } else {
                    cache.get(key);
                }
            }
        }

        // the work on every cache in a thread of its own, none of them failing
        private static void atOnce(List<InteropCache> caches, BiConsumer<Integer, InteropCache> work) {
            List<CompletableFuture<Void>> running = new ArrayList<>();
            for (int i = 0; i < caches.size(); i++) {
                int instance = i;
                running.add(CompletableFuture.runAsync(() -> work.accept(instance, caches.get(instance)),
                        task -> new Thread(task).start()));
            }
            running.forEach(CompletableFuture::join);
        }

        // the reserved row of the heartbeat written by both versions: no instance takes its feed for silent
        @Test
        void the_heartbeats_of_both_versions_do_not_silence_each_other() throws Exception {
            List<InteropCache> caches = List.of(cache(true, "INVALIDATE", UNBOUNDED),
                    cache(false, "INVALIDATE", UNBOUNDED), cache(true, "INVALIDATE", UNBOUNDED),
                    cache(false, "INVALIDATE", UNBOUNDED));
            await(() -> caches.stream().allMatch(cache -> "SYNCHRONIZED".equals(cache.state())));
            List<Long> gaps = caches.stream().map(InteropCache::gaps).toList();

            for (int look = 0; look < 100; look++) {
                assertThat(caches).allSatisfy(cache -> assertThat(cache.state()).isEqualTo("SYNCHRONIZED"));
                pause(BEAT.toMillis() / 5);
            }

            assertThat(caches.stream().map(InteropCache::gaps).toList()).as("no gap in 20 beats").isEqualTo(gaps);
        }

        // the maintenance of both versions over the shared size's reserved row, which 0.10.0 does not know: pruned to
        // the maximum size, and the size still answered
        @Test
        void the_shared_size_survives_the_maintenance_of_the_previous_release() throws Exception {
            InteropCache old = cache(true, "INVALIDATE", 10);
            InteropCache now = cache(false, "INVALIDATE", 10);
            for (int i = 0; i < 30; i++) {
                (i % 2 == 0 ? old : now).put("k" + i, "v" + i);
            }
            await(() -> now.storeSize() != null); // the reserved row written

            assertThat(awaitUpTo(() -> count(now) <= 10, Duration.ofSeconds(60), Duration.ofMillis(200)))
                    .as("pruned to the maximum size: " + count(now)).isTrue();
            pause(1_000); // a few more maintenance runs of both
            assertThat(count(now)).as("no further than the maximum size").isEqualTo(10);
            assertThat(now.storeSize()).as("the size still answered").isNotNull();
        }

        // the entries left, read one by one through the store by an instance holding none
        private static long count(InteropCache cache) {
            long present = 0;
            for (int i = 0; i < 30; i++) {
                present += cache.stored("k" + i) ? 1 : 0;
            }
            return present;
        }
    }
}
