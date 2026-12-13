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
package io.github.oberhoff.distributedcaffeine.testing;

import com.zaxxer.hikari.HikariConfig;

/**
 * HikariCP configurations for the tests' pools, each with the transaction isolation set to its database's default.
 * <p>
 * Set, so that HikariCP never detects it. HikariCP 7.1.0 asks the first connection of a pool for its isolation once,
 * and a connection error then (SQL state 08, the server stopped or cut off by an outage test at that moment) is
 * logged and swallowed, the check marked done: the isolation stays -1, which every later connection is set to and
 * which the driver refuses ("Transaction isolation level -1 not supported"). The pool never yields a connection
 * again, and every later test on it fails (PostgreSQL 15, nightly 2026-12-13: the shared pool of a topology, rebuilt
 * after one outage test and cut off by the next while it opened its first connection). Only a pool started without
 * connecting ({@code initializationFailTimeout} below zero, as the tests' shared pools are) is left so: by default the
 * first connection is opened at the pool's start, which such a failure fails, and the next start is a new pool. The
 * defaults keep the isolation the tests ran under, as every connection is set to it.
 *
 * @author Andreas Oberhoff
 */
public final class TestPools {

    private TestPools() {
    }

    /**
     * Returns a configuration for a PostgreSQL pool: read committed, PostgreSQL's default.
     *
     * @return the configuration
     */
    public static HikariConfig postgresqlConfig() {
        return withIsolation("TRANSACTION_READ_COMMITTED");
    }

    /**
     * Returns a configuration for a MySQL or MariaDB pool: repeatable read, their default.
     *
     * @return the configuration
     */
    public static HikariConfig mysqlConfig() {
        return withIsolation("TRANSACTION_REPEATABLE_READ");
    }

    private static HikariConfig withIsolation(String isolation) {
        HikariConfig config = new HikariConfig();
        config.setTransactionIsolation(isolation);
        return config;
    }
}
