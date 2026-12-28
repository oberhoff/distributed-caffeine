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

import io.github.oberhoff.distributedcaffeine.spi.DriverErrorContractTest;
import io.github.oberhoff.distributedcaffeine.spi.Store;

import javax.sql.DataSource;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;

/**
 * The errors of MariaDB and MySQL, as the servers number them and the drivers report them.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("resource") // nothing real is connected
class JdbcDriverErrorTest extends DriverErrorContractTest {

    @Override
    protected void errors() {
        reported(Situation.ROLLED_BACK, sql("Deadlock found when trying to get lock", "40001", 1213),
                sql("Lock wait timeout exceeded", "HY000", 1205),
                sql("Record has changed since last read", "HY000", 1020));
        // 1290: read_only; 1836: read-only mode; 1792: a session or transaction made read-only
        reported(Situation.DEMOTED, sql("The server is running with the --read-only option", "HY000", 1290),
                sql("Running in read-only mode", "HY000", 1836),
                sql("Cannot execute statement in a READ ONLY transaction", "25006", 1792));
        reported(Situation.RESTARTING, sql("Server shutdown in progress", "08S01", 1053));
        // 1927: MariaDB, 4031: MySQL, neither with a state of its own for it
        reported(Situation.CONNECTION_LOST, sql("Communications link failure", "08S01", 0),
                new SQLNonTransientConnectionException("Connection is closed"),
                sql("Connection was killed", "70100", 1927),
                sql("The client was disconnected by the server because of inactivity", "HY000", 4031));
        reported(Situation.NOT_CONNECTED, sql("Connection refused", "08001", 0),
                sql("Too many connections", "08004", 1040));
        reported(Situation.POOL_EXHAUSTED, new SQLTransientConnectionException("Connection is not available"));
        reported(Situation.NO_ANSWER, new SQLTimeoutException("Query timed out"),
                new SQLNonTransientConnectionException("Socket error", "08000", 0,
                        new SocketTimeoutException("Read timed out")));
        reported(Situation.VALUE_REFUSED, sql("Data too long for column", "22001", 1406),
                sql("Incorrect string value", "HY000", 1366), sql("CONSTRAINT failed", "23000", 4025),
                sql("Row size too large", "42000", 1118),
                sql("Got a packet bigger than 'max_allowed_packet' bytes", "08S01", 1153));
        reported(Situation.NO_ROOM, sql("The table is full", "HY000", 1114), sql("Disk full", "HY000", 1021));
        reported(Situation.UNUSABLE, sql("Table doesn't exist", "42S02", 1146), sql("syntax error", "42000", 1064),
                sql("INSERT command denied to user", "42000", 1142));
        never(Situation.CREDENTIALS_REFUSED, "told on connecting, checked as a cache is built; later it is "
                + "NOT_CONNECTED, as a password is changed while instances run");
        reported(Situation.DRIVER_FAILS, new IllegalStateException("a bug of the driver"));
    }

    private static SQLException sql(String message, String state, int code) {
        return new SQLException(message, state, code);
    }

    @Override
    protected Store failing(Situation situation, Exception error) {
        return new JdbcStore(dataSource(situation, error), JdbcStore.Dialect.MARIADB,
                new JdbcStore.Server("1", "11.4.2-MariaDB", true), "cache", "d", Duration.ofSeconds(5));
    }

    @Override
    protected Runnable opening(Situation situation, Exception error) {
        return () -> JdbcStore.ensure(dataSource(situation, error), JdbcStore.Dialect.MARIADB, "cache", "d",
                Duration.ofSeconds(5));
    }

    @Override
    protected List<Exception> refusedOnConnecting() {
        return List.of(sql("Access denied for user", "28000", 1045), sql("Unknown database", "42000", 1049),
                new SQLTransientConnectionException("Connection is not available", "08001",
                        sql("Access denied for user", "28000", 1045)));
    }

    @Override
    protected long networkTimeout(Duration operationTimeout) {
        AtomicInteger set = new AtomicInteger();
        try {
            JdbcStore.bound(fake(Connection.class, (method, arguments) -> {
                if (method.equals("setNetworkTimeout")) {
                    set.set((int) requireNonNull(arguments[1]));
                }
                return null;
            }), operationTimeout);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return set.get();
    }

    private DataSource dataSource(Situation situation, Exception error) {
        boolean connecting = situation == Situation.NOT_CONNECTED || situation == Situation.POOL_EXHAUSTED;
        Connection connection = fake(Connection.class, (method, arguments) -> method.equals("isValid")
                ? situation != Situation.CONNECTION_LOST : session(method, arguments, error));
        return fake(DataSource.class, (method, arguments) -> {
            if (connecting && method.equals("getConnection")) {
                throw error;
            }
            return method.equals("getConnection") ? connection : null;
        });
    }
}
