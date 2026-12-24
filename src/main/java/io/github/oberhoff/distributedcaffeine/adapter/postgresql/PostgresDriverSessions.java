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

import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.PGStream;
import org.postgresql.core.QueryExecutorBase;
import org.postgresql.util.DriverInfo;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * The listening sessions of one listener data source on pgjdbc: a connection whose stream is taken over once pgjdbc
 * has connected it (with whatever authentication and TLS the data source is configured for) and run its first
 * {@code LISTEN}s, read on a daemon thread of its own, notifications parsed and every other message skipped.
 *
 * @author Andreas Oberhoff
 */
// the SQL runs against the user's database, unknown to the IDE; what is formatted into it are quoted channel names
@SuppressWarnings({"SqlNoDataSourceInspection", "java:S2077", "SqlSourceToSinkFlow"})
final class PostgresDriverSessions implements PostgresSessions {

    private static final long PAUSE_MILLIS = 10;
    // pgjdbc's stream behind a connection: protected, with no getter; null if this pgjdbc does not have it
    private static final @Nullable Field PG_STREAM = pgStreamField();

    private final DataSource listenerDataSource;

    PostgresDriverSessions(DataSource listenerDataSource) {
        this.listenerDataSource = listenerDataSource;
    }

    // fails at the first subscription where this pgjdbc's stream cannot be reached
    static void requireStream() {
        if (PG_STREAM == null) {
            throw new StoreException("Listening on PostgreSQL reads pgjdbc's stream, reached through the field "
                    + "QueryExecutorBase.pgStream, which pgjdbc " + DriverInfo.DRIVER_VERSION + " does not have or "
                    + "does not let be reached; use a pgjdbc version this library supports", false);
        }
    }

    // notifications sent through a cache's data source, each in a transaction of its own
    static Notifier notifier(DataSource dataSource) {
        return (channel, payload, timeout) -> {
            try (Connection jdbc = dataSource.getConnection()) {
                PostgresStore.requireNoTransaction(jdbc, "The PostgreSQL listener");
                int previousTimeout = PostgresStore.bound(jdbc, timeout);
                try (PreparedStatement statement = jdbc.prepareStatement("SELECT pg_notify(?, ?)")) {
                    statement.setString(1, channel);
                    statement.setString(2, payload);
                    statement.executeQuery().close();
                    if (!jdbc.getAutoCommit()) {
                        jdbc.commit(); // sent at the commit, which a pool without auto-commit leaves to its user
                    }
                } finally {
                    PostgresStore.unbound(jdbc, previousTimeout);
                }
            } catch (SQLException | RuntimeException e) {
                throw e instanceof StoreException storeException ? storeException
                        : new StoreException("Notifying through the cache's data source failed: " + e.getMessage(),
                        e, false);
            }
        };
    }

    // the message and SQL state of an ErrorResponse's body: fields of a type byte and a string each, ended by a zero
    // byte (pgjdbc sets client_encoding to UTF8)
    static String error(byte[] body) {
        String message = "";
        String state = "";
        int at = 0;
        while (at < body.length && body[at] != 0) {
            byte field = body[at++];
            int end = at;
            while (end < body.length && body[end] != 0) {
                end++;
            }
            String value = new String(body, at, end - at, StandardCharsets.UTF_8);
            if (field == 'M') {
                message = value;
            } else if (field == 'C') {
                state = value;
            }
            at = end + 1;
        }
        return message + " (SQL state " + state + ")";
    }

    // InaccessibleObjectException (a module not opening it) and SecurityException are RuntimeExceptions
    // QueryExecutorBase.pgStream is protected, with no getter: reflection on this one field is what reading pgjdbc's
    // stream takes. A pgjdbc release could rename or retype it; the first subscription then fails with a clear message
    @SuppressWarnings("java:S3011")
    private static @Nullable Field pgStreamField() {
        try {
            Field field = QueryExecutorBase.class.getDeclaredField("pgStream");
            if (field.getType() != PGStream.class) {
                return null;
            }
            field.setAccessible(true);
            return field;
        } catch (NoSuchFieldException | RuntimeException e) {
            return null;
        }
    }

    private static Field streamField() {
        Field field = PG_STREAM;
        if (field == null) {
            throw new IllegalStateException("checked when subscribing");
        }
        return field;
    }

    // the connection is held until the listener lets go of it (release); LISTEN one channel at a time, so that a
    // failure is the channel's own, not a batch's
    @Override
    @SuppressWarnings({"java:S2095", "java:S6912", "java:S1181"})
    public Link connect(Collection<String> channels) {
        Connection connection;
        try {
            connection = listenerDataSource.getConnection();
        } catch (SQLException | RuntimeException e) {
            throw new StoreException("Connecting the PostgreSQL listener failed: " + e.getMessage(), e, false);
        }
        try {
            if (!connection.isWrapperFor(BaseConnection.class)) {
                throw new StoreException("The listener's data source must hand out pgjdbc connections "
                        + "(org.postgresql), not " + connection.getClass().getName(), false);
            }
            // LISTEN takes effect at its commit
            connection.setAutoCommit(true);
            PostgresStore.bound(connection, PostgresListener.COMMAND_TIMEOUT);
            try (Statement statement = connection.createStatement()) {
                for (String channel : channels) {
                    statement.execute("LISTEN " + PostgresTable.quote(channel));
                }
            }
            // what pgjdbc received meanwhile, read without waiting; then nothing is left in its hands
            PGNotification[] received = connection.unwrap(PGConnection.class).getNotifications();
            List<Notification> early = new ArrayList<>();
            if (received != null) {
                for (PGNotification notification : received) {
                    early.add(new Notification(notification.getPID(), notification.getName(),
                            notification.getParameter()));
                }
            }
            // the session idles between notifications: no read timeout (a silent one is the core's heartbeat's to
            // find)
            connection.setNetworkTimeout(Runnable::run, 0);
            PGStream stream = (PGStream) streamField().get(
                    connection.unwrap(BaseConnection.class).getQueryExecutor());
            return new DriverLink(connection, stream, connection.unwrap(PGConnection.class).getBackendPID(),
                    List.copyOf(early));
        } catch (SQLException | ReflectiveOperationException | RuntimeException e) {
            release(connection);
            throw e instanceof StoreException storeException ? storeException
                    : new StoreException("Listening on PostgreSQL failed: " + e.getMessage(), e, false);
        } catch (Error e) {
            // as above, and rethrown as it is: the connection would stay out of the pool for good
            release(connection);
            throw e;
        }
    }

    @Override
    public void start(String name, Supplier<Round> round) {
        Thread thread = new Thread(() -> {
            Round done;
            do {
                done = round.get();
                if (done == Round.IDLE) {
                    pause();
                }
            } while (done != Round.STOP);
        }, name);
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public void await(CompletableFuture<?> answered, Duration timeout) throws InterruptedException,
            ExecutionException, TimeoutException {
        answered.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void pause() {
        try {
            Thread.sleep(PAUSE_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // aborted, not closed: the stream was taken over, so the connection must never be used again, and a pool must
    // not hand it out again. Closed after that, which hands it back to a pool as broken (HikariCP evicts it, failing
    // to reset its state). On a thread of its own: a broken connection must hold nothing up, and is released under
    // the listener's lock. Never fails (PostgresSessions.Link#release): where no thread can be started, on the calling
    // one, which an abort holds up least. The Error passed on instead, a loss was reported to no cache and the
    // connection kept open (the fresh audit's faults inside the adapters, 2026-12-24)
    private static void release(Connection connection) {
        release(connection, closing -> {
            Thread closer = new Thread(closing, "distributed-caffeine-postgresql-release");
            closer.setDaemon(true);
            closer.start();
        });
    }

    @SuppressWarnings({"java:S1166", "java:S1181"}) // a connection being let go of fails as it pleases
    static void release(Connection connection, Executor closer) {
        Runnable closing = () -> {
            try {
                connection.abort(Runnable::run);
            } catch (SQLException | RuntimeException ignored) {
                // closed already
            }
            try {
                connection.close();
            } catch (SQLException | RuntimeException ignored) {
                // a pool finding it broken
            }
        };
        try {
            closer.execute(closing);
        } catch (Error e) {
            closing.run();
        }
    }

    // pgjdbc's stream read by its type byte and length (which counts itself): NotificationResponse ('A'),
    // ReadyForQuery ('Z') and ErrorResponse ('E') handed on, everything else skipped. A simple query ('Q') written
    private record DriverLink(Connection connection, PGStream stream, int pid, List<Notification> early)
            implements Link {

        @Override
        public Message receive() throws IOException {
            for (; ; ) {
                int type = stream.receiveChar();
                int length = stream.receiveInteger4();
                if (length < 4) {
                    throw new IOException("a backend message of type " + type + " with length " + length);
                }
                switch (type) {
                    case 'A' -> {
                        int sender = stream.receiveInteger4(); // the notifying backend's process id
                        String channel = stream.receiveCanonicalString();
                        return new Notification(sender, channel, stream.receiveString());
                    }
                    case 'Z' -> {
                        stream.skip(length - 4);
                        return new Ready();
                    }
                    case 'E' -> {
                        return new Failure(error(stream.receive(length - 4)));
                    }
                    default -> stream.skip(length - 4);
                }
            }
        }

        @Override
        public void send(String sql) throws IOException {
            byte[] text = stream.getEncoding().encode(sql);
            stream.sendChar('Q');
            stream.sendInteger4(4 + text.length + 1);
            stream.send(text);
            stream.sendChar(0);
            stream.flush();
        }

        @Override
        public void release() {
            PostgresDriverSessions.release(connection);
        }
    }
}
