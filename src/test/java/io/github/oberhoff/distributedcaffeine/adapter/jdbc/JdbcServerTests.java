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

import io.github.oberhoff.distributedcaffeine.AdapterConformanceTest;
import io.github.oberhoff.distributedcaffeine.AdapterOutageTest;
import io.github.oberhoff.distributedcaffeine.CacheBackend;
import io.github.oberhoff.distributedcaffeine.CaffeineParityTest;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest;
import io.github.oberhoff.distributedcaffeine.InternalDistributionTest;
import io.github.oberhoff.distributedcaffeine.InternalRecoveryTest;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.TestInstance;

/**
 * Every suite on one MariaDB or MySQL image through one driver (the subclass names both): the storage and change scan
 * contracts, the conformance, the adapters' own tests (schema, refusals, connections, timeouts), the outages, the
 * property test, the classification of failures for retries, a restart of the server, and the cache suites (core,
 * distribution, recovery, Caffeine parity), polled. The database is started with the class and stopped after its
 * suites.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class JdbcServerTests {

    private final String image;
    private final String driver;
    private @Nullable JdbcTestDatabase database;

    // driver: the URL scheme (JdbcTestDatabase.MARIADB_CONNECTOR_J, MYSQL_CONNECTOR_J)
    JdbcServerTests(String image, String driver) {
        this.image = image;
        this.driver = driver;
    }

    @BeforeAll
    void startDatabase() {
        database = JdbcTestDatabase.start(image, driver);
    }

    @AfterAll
    void stopDatabase() {
        if (database != null) {
            database.close();
        }
    }

    @Nested
    class StoreContract extends JdbcStoreContractTest {
    }

    @Nested
    class ChangeScanContract extends JdbcChangeScanContractTest {
    }

    @Nested
    class Conformance extends AdapterConformanceTest {

        @Override
        protected AdapterConformance conformance() {
            return new JdbcConformance();
        }
    }

    @Nested
    class Adapter extends JdbcAdapterTest {
    }

    @Nested
    class Outages extends AdapterOutageTest {

        @Override
        protected Outage outage() {
            return new JdbcOutage();
        }
    }

    @Nested
    class Property extends JdbcPropertyTest {
    }

    @Nested
    class Retry extends JdbcRetryTest {
    }

    // the server back before it ends, for the suites after it
    @Nested
    class Restart extends JdbcRestartTest {
    }

    @Nested
    class Core extends InternalCoreTest {

        @Override
        protected CacheBackend backend() {
            return new JdbcCacheBackend();
        }
    }

    @Nested
    class Distribution extends InternalDistributionTest {

        @Override
        protected CacheBackend backend() {
            return new JdbcCacheBackend();
        }
    }

    @Nested
    class Recovery extends InternalRecoveryTest {

        @Override
        protected CacheBackend backend() {
            return new JdbcCacheBackend();
        }
    }

    @Nested
    class CaffeineParity extends CaffeineParityTest {

        @Override
        protected CacheBackend backend() {
            return new JdbcCacheBackend();
        }
    }
}
