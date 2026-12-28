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

import io.github.oberhoff.distributedcaffeine.spi.DriverErrorContractTest;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import javax.sql.DataSource;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;

/**
 * The errors of PostgreSQL, as its driver reports them.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("resource") // nothing real is connected
class PostgresDriverErrorTest extends DriverErrorContractTest {

    @Override
    protected void errors() {
        reported(Situation.ROLLED_BACK, sql("deadlock detected", "40P01"), sql("could not serialize access", "40001"),
                sql("canceling statement due to lock timeout", "55P03"));
        reported(Situation.DEMOTED, sql("cannot execute INSERT in a read-only transaction", "25006"));
        reported(Situation.RESTARTING, sql("terminating connection due to administrator command", "57P01"),
                sql("terminating connection because of crash of another server process", "57P02"),
                sql("the database system is starting up", "57P03"),
                sql("terminating connection due to idle-session timeout", "57P05"));
        reported(Situation.CONNECTION_LOST, sql("An I/O error occurred while sending to the backend.", "08006"),
                sql("This connection has been closed.", "08003"));
        reported(Situation.NOT_CONNECTED, sql("Connection refused", "08001"), sql("sorry, too many clients", "53300"),
                sql("the database system is starting up", "57P03"));
        reported(Situation.POOL_EXHAUSTED, new SQLTransientConnectionException("Connection is not available"));
        reported(Situation.NO_ANSWER, new PSQLException("An I/O error occurred while sending to the backend.",
                PSQLState.CONNECTION_FAILURE, new SocketTimeoutException("Read timed out")));
        reported(Situation.VALUE_REFUSED, sql("invalid byte sequence for encoding \"UTF8\": 0x00", "22021"),
                sql("violates check constraint", "23514"), sql("row is too big", "54000"));
        reported(Situation.NO_ROOM, sql("could not extend file: No space left on device", "53100"));
        reported(Situation.UNUSABLE, sql("relation does not exist", "42P01"), sql("syntax error", "42601"),
                sql("permission denied for table", "42501"));
        never(Situation.CREDENTIALS_REFUSED, "told on connecting, checked as a cache is built; later it is "
                + "NOT_CONNECTED, as a password is changed while instances run");
        reported(Situation.DRIVER_FAILS, new IllegalStateException("a bug of the driver"));
    }

    private static SQLException sql(String message, String state) {
        return new SQLException(message, state);
    }

    @Override
    protected Store failing(Situation situation, Exception error) {
        DataSource dataSource = dataSource(situation, error);
        return new PostgresStore(dataSource, dataSource, table(), Duration.ofSeconds(5));
    }

    @Override
    protected Runnable opening(Situation situation, Exception error) {
        return () -> PostgresSchema.ensure(dataSource(situation, error), table(), false, Duration.ofSeconds(5));
    }

    @Override
    protected List<Exception> refusedOnConnecting() {
        return List.of(sql("password authentication failed for user", "28P01"), sql("database does not exist", "3D000"),
                new SQLTransientConnectionException("Connection is not available", "08001",
                        sql("password authentication failed for user", "28P01")));
    }

    @Override
    protected long networkTimeout(Duration operationTimeout) {
        AtomicInteger set = new AtomicInteger();
        try {
            PostgresStore.bound(fake(Connection.class, (method, arguments) -> {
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

    private static PostgresTable table() {
        return new PostgresTable("public", "cache", "d", Format.TEXT, Format.TEXT);
    }

    private DataSource dataSource(Situation situation, Exception error) {
        boolean connecting = situation == Situation.NOT_CONNECTED || situation == Situation.POOL_EXHAUSTED;
        Connection connection = fake(Connection.class, (method, arguments) ->
                method.equals("isValid") ? true : session(method, arguments, error));
        return fake(DataSource.class, (method, arguments) -> {
            if (connecting && method.equals("getConnection")) {
                throw error;
            }
            return method.equals("getConnection") ? connection : null;
        });
    }
}
