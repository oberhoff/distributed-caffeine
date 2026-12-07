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

import io.github.oberhoff.distributedcaffeine.EndToEndBenchmark;
import io.github.oberhoff.distributedcaffeine.MissBenchmark;
import io.github.oberhoff.distributedcaffeine.StoreDeadlineBenchmark;
import io.github.oberhoff.distributedcaffeine.experiments.ManyCachesExperiment;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The end-to-end benchmark (see {@link EndToEndBenchmark}) on MariaDB 13 and MySQL 26, a single server each in a
 * container, through each product's own driver; changes polled. Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(1_800)
@SuppressWarnings("java:S2699") // an experiment reports what it measures, it asserts nothing
class JdbcBenchmarkExperimentTest {

    @Test
    void measures_the_operations_end_to_end_on_mariadb() throws Exception {
        measure("MariaDB 13 (single server, local container)", "mariadb:13", JdbcTestDatabase.MARIADB_CONNECTOR_J);
    }

    @Test
    void measures_the_operations_end_to_end_on_mysql() throws Exception {
        measure("MySQL 26 (single server, local container)", "mysql:26", JdbcTestDatabase.MYSQL_CONNECTOR_J);
    }

    @Test
    void measures_a_deadline_for_store_calls_on_mariadb() throws Exception {
        try (JdbcTestDatabase ignored = JdbcTestDatabase.start("mariadb:13", JdbcTestDatabase.MARIADB_CONNECTOR_J)) {
            StoreDeadlineBenchmark.run("MariaDB 13 (single server, local container)", JdbcCacheBackend::new);
        }
    }

    private static void measure(String label, String image, String driver) throws Exception {
        try (JdbcTestDatabase ignored = JdbcTestDatabase.start(image, driver);
             JdbcCacheBackend backend = new JdbcCacheBackend()) {
            EndToEndBenchmark.run(label, backend);
        }
    }

    @Test
    void measures_a_miss_split_into_its_parts_on_mariadb() {
        try (JdbcTestDatabase ignored = JdbcTestDatabase.start("mariadb:13", JdbcTestDatabase.MARIADB_CONNECTOR_J);
             JdbcCacheBackend backend = new JdbcCacheBackend()) {
            MissBenchmark.run("MariaDB 13 (single server, local container)", backend);
        }
    }

    // polled: every cache scans on its own; the server's statements (Questions), the experiment's own included
    @Test
    @Tag(ManyCachesExperiment.TAG)
    void measures_many_caches_on_one_store_on_mariadb() throws Exception {
        try (JdbcTestDatabase ignored = JdbcTestDatabase.start("mariadb:13", JdbcTestDatabase.MARIADB_CONNECTOR_J)) {
            String table = JdbcTestDatabase.freshTable();
            ManyCachesExperiment.run("MariaDB 13 (single server, local container, polled)",
                    new ManyCachesExperiment.Backend() {
                        @Override
                        public Adapter<String, String> adapter(String discriminator) {
                            return JdbcTestDatabase.adapter(JdbcTestDatabase.dataSource(), table, discriminator);
                        }

                        @Override
                        public long serverOperations() {
                            return ManyCachesExperiment.queryLong(JdbcTestDatabase.dataSource(),
                                    "SELECT VARIABLE_VALUE FROM information_schema.GLOBAL_STATUS "
                                            + "WHERE VARIABLE_NAME = 'QUESTIONS'");
                        }

                        @Override
                        public long serverCpuMicros() {
                            return ManyCachesExperiment.cgroupCpuMicros(JdbcTestDatabase.container());
                        }
                    }, 0, 1, 50, 100, 200);
        }
    }
}
