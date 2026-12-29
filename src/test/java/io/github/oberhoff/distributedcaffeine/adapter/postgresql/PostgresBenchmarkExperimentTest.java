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

import io.github.oberhoff.distributedcaffeine.EndToEndBenchmark;
import io.github.oberhoff.distributedcaffeine.GapBenchmark;
import io.github.oberhoff.distributedcaffeine.MissBenchmark;
import io.github.oberhoff.distributedcaffeine.RefillBenchmark;
import io.github.oberhoff.distributedcaffeine.StoreDeadlineBenchmark;
import io.github.oberhoff.distributedcaffeine.experiments.ManyCachesExperiment;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import javax.sql.DataSource;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The end-to-end benchmark (see {@link EndToEndBenchmark}) on PostgreSQL 19, a single server in a container. Run
 * with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(1_800)
@SuppressWarnings("java:S2699") // an experiment reports what it measures, it asserts nothing
class PostgresBenchmarkExperimentTest {

    @Test
    void measures_the_operations_end_to_end() throws Exception {
        try (PostgresTestDatabase ignored = PostgresTestDatabase.start("postgres:19", PostgresTopology.SINGLE_SERVER);
             PostgresCacheBackend backend = new PostgresCacheBackend()) {
            EndToEndBenchmark.run("PostgreSQL 19 (single server, local container)", backend);
        }
    }

    @Test
    void measures_a_deadline_for_store_calls() throws Exception {
        try (PostgresTestDatabase ignored = PostgresTestDatabase.start("postgres:19", PostgresTopology.SINGLE_SERVER)) {
            StoreDeadlineBenchmark.run("PostgreSQL 19 (single server, local container)", PostgresCacheBackend::new);
        }
    }

    @Test
    void measures_a_refill_while_serving() throws Exception {
        try (PostgresTestDatabase ignored = PostgresTestDatabase.start("postgres:19", PostgresTopology.SINGLE_SERVER);
             PostgresCacheBackend backend = new PostgresCacheBackend()) {
            RefillBenchmark.run("PostgreSQL 19 (single server, local container)", backend, 3, 10_000, 100_000);
            RefillBenchmark.run("PostgreSQL 19 (single server, local container)", backend, 1_024, 10_000,
                    100_000);
        }
    }

    @Test
    void measures_catching_up_after_a_gap() {
        try (PostgresTestDatabase ignored = PostgresTestDatabase.start("postgres:19", PostgresTopology.SINGLE_SERVER);
             PostgresCacheBackend backend = new PostgresCacheBackend()) {
            GapBenchmark.run("PostgreSQL 19 (single server, local container)", backend, 1_024, 10_000, 100_000);
        }
    }

    @Test
    void measures_a_miss_split_into_its_parts() {
        try (PostgresTestDatabase ignored = PostgresTestDatabase.start("postgres:19", PostgresTopology.SINGLE_SERVER);
             PostgresCacheBackend backend = new PostgresCacheBackend()) {
            MissBenchmark.run("PostgreSQL 19 (single server, local container)", backend);
        }
    }

    // the server's transactions: every statement of the caches is one, the listener's reads are none
    private static ManyCachesExperiment.Backend manyCaches(PostgresTestDatabase database) {
        String table = PostgresTestDatabase.freshTable();
        Map<Integer, DataSource> listeners = new ConcurrentHashMap<>();
        return new ManyCachesExperiment.Backend() {
            @Override
            public Adapter<String, String> adapter(String discriminator) {
                return adapter(discriminator, 0);
            }

            // the listening session is shared by the listener data source's identity: one per instance
            @Override
            public Adapter<String, String> adapter(String discriminator, int instance) {
                DataSource listener = listeners.computeIfAbsent(instance, index -> database.direct(
                        PostgresTestDatabase.HOST, database.port(), PostgresTestDatabase.DATABASE, "instance" + index));
                return PostgresAdapter.newBuilder(database.dataSource, "suite", table)
                        .withListenerDataSource(listener).withDiscriminator(discriminator).build();
            }

            @Override
            public long serverOperations() {
                return ManyCachesExperiment.queryLong(database.dataSource,
                        "SELECT sum(xact_commit + xact_rollback) FROM pg_stat_database");
            }

            @Override
            public long serverCpuMicros() {
                return ManyCachesExperiment.cgroupCpuMicros(database.allContainers().get(0));
            }
        };
    }

    @Test
    @Tag(ManyCachesExperiment.TAG)
    void measures_many_caches_on_one_store() throws Exception {
        try (PostgresTestDatabase database =
                PostgresTestDatabase.start("postgres:19", PostgresTopology.SINGLE_SERVER)) {
            ManyCachesExperiment.run("PostgreSQL 19 (single server, local container)", manyCaches(database),
                    0, 1, 50, 100, 200);
        }
    }

    @Test
    @Tag(ManyCachesExperiment.TAG)
    void measures_many_caches_on_several_instances() throws Exception {
        try (PostgresTestDatabase database =
                PostgresTestDatabase.start("postgres:19", PostgresTopology.SINGLE_SERVER)) {
            ManyCachesExperiment.runInstances("PostgreSQL 19 (single server, local container)", manyCaches(database),
                    ManyCachesExperiment.sizes());
        }
    }
}
