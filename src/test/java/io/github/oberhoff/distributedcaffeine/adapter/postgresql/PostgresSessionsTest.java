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

import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Failure;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Link;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Message;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Notification;
import io.github.oberhoff.distributedcaffeine.testing.SilencingProxy;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the listener's fake (PostgresListenerExplorationTest) assumes of pgjdbc and the server, checked on the real ones
 * at the same seam ({@link PostgresDriverSessions}; VISION.md, phase 4, item 5): notifications reach a connection
 * listening since before they were queued, in commit order, and not one committed before it listened; a backend
 * terminated sends an ErrorResponse, then the connection closes; a notification arriving while the listener connects
 * is one of pgjdbc's early ones, and not read again from the stream; a connection the network stopped carrying
 * neither receives nor fails, until it is let go of. A connection listening while a notifying transaction commits
 * missing it (up to PostgreSQL 12) cannot be provoked on demand: PostgresListenRaceExperimentTest measures it.
 *
 * @author Andreas Oberhoff
 */
@Timeout(120)
// SQL runs against the test container
@SuppressWarnings("SqlNoDataSourceInspection")
abstract class PostgresSessionsTest {

    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final AtomicInteger NAMES = new AtomicInteger();

    private final PostgresTestDatabase database = PostgresTestDatabase.get();
    private final String channel = "sessions_" + NAMES.incrementAndGet();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int index = closeables.size() - 1; index >= 0; index--) {
            closeables.get(index).close();
        }
    }

    private DataSource direct(String host, int port) {
        return database.direct(host, port, PostgresTestDatabase.DATABASE, "dc-sessions-" + NAMES.incrementAndGet());
    }

    private Link connect(DataSource listener, String... channels) {
        PostgresDriverSessions.requireStream();
        Link link = new PostgresDriverSessions(listener).connect(List.of(channels));
        closeables.add(link::release);
        return link;
    }

    private Link connect(String... channels) {
        return connect(direct(PostgresTestDatabase.HOST, database.port()), channels);
    }

    // the link's next message, read on a thread of its own, as the listener's reading loop does
    private static CompletableFuture<Message> receiving(Link link) {
        CompletableFuture<Message> message = new CompletableFuture<>();
        Thread reader = new Thread(() -> {
            try {
                message.complete(link.receive());
            } catch (IOException | RuntimeException e) {
                message.completeExceptionally(e);
            }
        }, "sessions-test-reader");
        reader.setDaemon(true);
        reader.start();
        return message;
    }

    private static Message receive(Link link) throws Exception {
        return receiving(link).get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    // the payloads of the next notifications, the given number of them
    private static List<String> payloads(Link link, int count) throws Exception {
        List<String> payloads = new ArrayList<>();
        while (payloads.size() < count) {
            if (receive(link) instanceof Notification notification) {
                payloads.add(notification.channel() + ":" + notification.payload());
            }
        }
        return payloads;
    }

    private void notifyCommitted(String on, String payload) {
        database.execute("SELECT pg_notify('" + on + "', '" + payload + "')");
    }

    @Test
    void notifications_reach_a_connection_listening_since_before_they_were_queued_in_commit_order() throws Exception {
        notifyCommitted(channel, "before listening");
        Link link = connect(channel);
        assertThat(link.early()).as("nothing committed before it listened").isEmpty();

        // two notifying transactions, the one notifying first committing last
        try (Connection first = database.dataSource.getConnection();
             Connection second = database.dataSource.getConnection()) {
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            try (Statement statement = first.createStatement()) {
                statement.execute("SELECT pg_notify('" + channel + "', 'notified first')");
            }
            try (Statement statement = second.createStatement()) {
                statement.execute("SELECT pg_notify('" + channel + "', 'notified second')");
            }
            second.commit();
            first.commit();
        }
        notifyCommitted(channel, "last");
        assertThat(payloads(link, 3)).as("in commit order, and nothing from before it listened")
                .containsExactly(channel + ":notified second", channel + ":notified first", channel + ":last");
    }

    @Test
    void a_terminated_backend_sends_an_error_response_and_then_the_connection_closes() throws Exception {
        Link link = connect(channel);
        database.execute("SELECT pg_terminate_backend(" + link.pid() + ")");
        Message message = receive(link);
        assertThat(message).as("an ErrorResponse first").isInstanceOfSatisfying(Failure.class,
                failure -> assertThat(failure.error()).contains("57P01"));
        assertThatThrownBy(() -> receive(link)).as("then the connection closed")
                .isInstanceOf(ExecutionException.class).cause().isInstanceOf(IOException.class);
    }

    // a notification committed between the LISTENs, which pgjdbc reads with the next LISTEN's answer: one of its early
    // ones, handed on at connecting, and not read from the stream again; one committed once connected comes from it
    @Test
    void a_notification_arriving_while_connecting_is_an_early_one_and_not_read_again() throws Exception {
        String other = channel + "_other";
        AtomicBoolean notified = new AtomicBoolean();
        DataSource listener = afterFirstListen(direct(PostgresTestDatabase.HOST, database.port()), () -> {
            if (notified.compareAndSet(false, true)) {
                notifyCommitted(channel, "while connecting");
                pause(500); // sent to the idle listening backend, which passes it on at once
            }
        });
        Link link = connect(listener, channel, other);
        assertThat(notified).isTrue();
        assertThat(link.early()).as("pgjdbc's early ones").extracting(Notification::payload)
                .containsExactly("while connecting");

        notifyCommitted(channel, "once connected");
        assertThat(payloads(link, 1)).as("the stream's next, not the early one again")
                .containsExactly(channel + ":once connected");
    }

    @Test
    void a_connection_the_network_stopped_carrying_neither_receives_nor_fails_until_let_go_of() throws Exception {
        SilencingProxy proxy = new SilencingProxy(PostgresTestDatabase.HOST, database.port());
        closeables.add(proxy);
        Link link = connect(direct("127.0.0.1", proxy.port()), channel);
        proxy.silenceOpenConnections();
        notifyCommitted(channel, "while silent");

        CompletableFuture<Message> waiting = receiving(link);
        assertThatThrownBy(() -> waiting.get(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("still waiting")
                .isInstanceOf(TimeoutException.class);
        link.release();
        assertThatThrownBy(() -> waiting.get(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("failed once let go of")
                .isInstanceOf(ExecutionException.class).cause().isInstanceOf(IOException.class);
    }

    // a data source whose connections' statements run the hook after each LISTEN they execute
    private static DataSource afterFirstListen(DataSource target, Runnable hook) {
        return delegating(DataSource.class, target, (method, result) -> result instanceof Connection connection
                ? delegating(Connection.class, connection, (made, statement) -> statement instanceof Statement created
                ? delegating(Statement.class, created, (executed, outcome) -> {
                    if (executed.getName().equals("execute")) {
                        hook.run();
                    }
                    return outcome;
                }) : statement) : result);
    }

    // a proxy of the interface: every call made on the target, its result mapped
    private static <T> T delegating(Class<T> type, T target,
                                    BiFunction<Method, @Nullable Object, @Nullable Object> mapper) {
        InvocationHandler handler = (ignored, method, args) -> {
            try {
                return mapper.apply(method, method.invoke(target, args));
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
