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
package io.github.oberhoff.distributedcaffeine.adapter.redis;

import io.github.oberhoff.distributedcaffeine.adapter.redis.RedisCommandException.Kind;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.api.StatefulRedisConnection;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The connection the caches of one Lettuce client share ({@link LettuceConnections}), without a server: one for all of
 * them, and what one cache meets on it kept from the others.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
@SuppressWarnings("resource") // every session is closed after the test (@AfterEach)
class LettuceConnectionsTest {

    private static final Duration LONG = Duration.ofSeconds(30);
    private static final Duration SHORT = Duration.ofMillis(100);

    private final Object client = new Object();
    private final List<Opened> opened = new CopyOnWriteArrayList<>();
    private final List<LettuceConnection> sessions = new ArrayList<>();
    private final ExecutorService threads = Executors.newCachedThreadPool();

    // a connection made by the client, whether it was closed
    private static final class Opened {

        private volatile boolean closed;
        private final StatefulConnection<byte[], byte[]> connection = fake(StatefulRedisConnection.class,
                (method, arguments) -> {
                    if (method.equals("closeAsync") || method.equals("close")) {
                        closed = true;
                    }
                    return method.equals("closeAsync") ? CompletableFuture.completedFuture(null) : null;
                });
    }

    @SuppressWarnings({"unchecked", "TypeParameterUnusedInFormals"}) // the interface with its type arguments
    private static <T> T fake(Class<?> type, BiFunction<String, Object[], @Nullable Object> answers) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, arguments) -> answers.apply(method.getName(), arguments));
    }

    private StatefulConnection<byte[], byte[]> open() {
        Opened one = new Opened();
        opened.add(one);
        return one.connection;
    }

    private LettuceConnection session(Duration timeout) {
        return session(timeout, this::open);
    }

    private LettuceConnection session(Duration timeout, Supplier<StatefulConnection<byte[], byte[]>> opener) {
        LettuceConnection session = LettuceConnection.shared(client, opener, timeout);
        sessions.add(session);
        return session;
    }

    // a command answered when the future is
    private static String run(LettuceConnection session, CompletableFuture<String> answer) {
        return session.run("a command", commands -> answeredBy(answer));
    }

    private static RedisFuture<String> answeredBy(CompletableFuture<String> answer) {
        return fake(RedisFuture.class, (method, arguments) -> switch (method) {
            case "get" -> getOrThrow(answer, (long) arguments[0]);
            case "cancel" -> answer.cancel((boolean) arguments[0]);
            default -> null;
        });
    }

    private static final class Sneaky {

        @SuppressWarnings("unchecked")
        private static <E extends Throwable> RuntimeException thrown(Throwable e) throws E {
            throw (E) e;
        }
    }

    private static String getOrThrow(CompletableFuture<String> answer, long nanos) {
        try {
            return answer.get(nanos, TimeUnit.NANOSECONDS);
        } catch (Exception e) {
            throw Sneaky.thrown(e);
        }
    }

    private static CompletableFuture<String> answered() {
        return CompletableFuture.completedFuture("answer");
    }

    @AfterEach
    void close() {
        sessions.forEach(LettuceConnection::close);
        threads.shutdownNow();
    }

    @Test
    void the_sessions_of_a_client_share_one_connection_and_the_last_one_closes_it() {
        LettuceConnection first = session(LONG);
        LettuceConnection second = session(LONG);
        assertThat(opened).as("opened when first needed").isEmpty();
        assertThat(run(first, answered())).isEqualTo("answer");
        assertThat(run(second, answered())).isEqualTo("answer");
        assertThat(opened).hasSize(1);

        first.close();
        first.close();
        assertThat(opened.get(0).closed).as("closed twice, left once: the other still uses it").isFalse();
        assertThat(run(second, answered())).isEqualTo("answer");
        CompletableFuture<String> answer = answered();
        assertThatThrownBy(() -> run(first, answer)).isInstanceOf(IllegalStateException.class);
        second.close();
        assertThat(opened.get(0).closed).isTrue();

        assertThat(run(session(LONG), answered())).as("a session after the last one").isEqualTo("answer");
        assertThat(opened).hasSize(2);
    }

    @Test
    void another_client_and_a_reader_have_connections_of_their_own() {
        run(session(LONG), answered());
        LettuceConnection other = LettuceConnection.shared(new Object(), this::open, LONG);
        LettuceConnection reader = LettuceConnection.own(this::open, LONG);
        sessions.addAll(List.of(other, reader));
        run(other, answered());
        run(reader, answered());
        assertThat(opened).hasSize(3);
    }

    // closed at once, the timeout of one cache would fail what the others wait for, their writes' outcome unknown
    @Test
    void a_timeout_of_one_cache_leaves_the_commands_of_the_others_to_their_answers() throws Exception {
        LettuceConnection impatient = session(SHORT);
        LettuceConnection patient = session(LONG);
        run(patient, answered());
        CompletableFuture<String> late = new CompletableFuture<>();
        Future<String> waiting = threads.submit(() -> run(patient, late));
        pause(50);

        for (int i = 0; i < 2; i++) {
            CompletableFuture<String> givenUp = new CompletableFuture<>();
            assertThatThrownBy(() -> run(impatient, givenUp))
                    .isInstanceOfSatisfying(RedisCommandException.class,
                            e -> assertThat(e.kind()).isEqualTo(Kind.TIMEOUT));
            assertThat(givenUp).as("not sent again").isCancelled();
        }
        assertThat(late).as("another cache's").isNotCancelled();
        assertThat(opened).as("replaced once per timeout on a current one").hasSize(2);
        assertThat(opened.get(0).closed).as("still waited on").isFalse();
        assertThat(opened.get(1).closed).as("nobody waits on it").isTrue();

        late.complete("late");
        assertThat(waiting.get(10, TimeUnit.SECONDS)).isEqualTo("late");
        await(() -> opened.get(0).closed);
        run(patient, answered());
        assertThat(opened).hasSize(3);
        assertThat(opened.get(2).closed).isFalse();
    }

    // a silent connection: every command on it times out, and it is replaced once, not once per cache
    @Test
    void a_connection_failing_for_many_caches_at_once_is_replaced_once() throws Exception {
        List<Future<?>> failing = new ArrayList<>();
        CountDownLatch all = new CountDownLatch(20);
        run(session(LONG), answered());
        for (int i = 0; i < 20; i++) {
            LettuceConnection session = session(Duration.ofMillis(500));
            failing.add(threads.submit(() -> session.run("a command", commands -> {
                all.countDown();
                return answeredBy(new CompletableFuture<>());
            })));
        }
        assertThat(all.await(10, TimeUnit.SECONDS)).isTrue();
        for (Future<?> one : failing) {
            assertThatThrownBy(() -> one.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(RedisCommandException.class);
        }
        for (LettuceConnection session : sessions) {
            run(session, answered());
        }
        assertThat(opened).hasSize(2);
        assertThat(opened.get(0).closed).isTrue();
    }

    // one after another, each would wait out the client's connect timeout
    @Test
    void commands_without_a_connection_share_one_attempt_and_its_failure_each_within_its_own_timeout() {
        CountDownLatch refused = new CountDownLatch(1);
        List<Thread> attempts = new CopyOnWriteArrayList<>();
        Supplier<StatefulConnection<byte[], byte[]>> unreachable = () -> {
            attempts.add(Thread.currentThread());
            try {
                refused.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new io.lettuce.core.RedisConnectionException("Unable to connect");
        };
        List<Future<String>> waiting = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            LettuceConnection session = session(LONG, unreachable);
            waiting.add(threads.submit(() -> run(session, answered())));
        }
        await(() -> !attempts.isEmpty());
        assertThatThrownBy(() -> run(session(SHORT, unreachable), answered()))
                .isInstanceOfSatisfying(RedisCommandException.class,
                        e -> assertThat(e.kind()).isEqualTo(Kind.CONNECTION))
                .hasMessageContaining("no connection in time");
        refused.countDown();
        for (Future<String> one : waiting) {
            assertThatThrownBy(() -> one.get(10, TimeUnit.SECONDS)).cause()
                    .isInstanceOfSatisfying(RedisCommandException.class,
                            e -> assertThat(e.kind()).isEqualTo(Kind.CONNECTION))
                    .hasMessageContaining("Unable to connect");
        }
        assertThat(attempts).hasSize(1);
    }

    @Test
    void a_connection_opened_while_the_last_session_closes_is_closed() throws Exception {
        CountDownLatch connecting = new CountDownLatch(1);
        CountDownLatch connected = new CountDownLatch(1);
        LettuceConnection session = session(LONG, () -> {
            connecting.countDown();
            try {
                connected.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return open();
        });
        Future<String> command = threads.submit(() -> run(session, answered()));
        assertThat(connecting.await(10, TimeUnit.SECONDS)).isTrue();
        session.close();
        connected.countDown();
        assertThatThrownBy(() -> command.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(IllegalStateException.class);
        assertThat(opened).hasSize(1);
        assertThat(opened.get(0).closed).isTrue();
    }

    // an Error too (no thread to be had), or the others would wait for an attempt nobody makes
    @Test
    void an_error_while_connecting_ends_the_attempt_and_the_next_command_connects() {
        List<Error> once = new ArrayList<>(List.of(new OutOfMemoryError("injected")));
        LettuceConnection session = session(LONG, () -> {
            if (!once.isEmpty()) {
                throw once.remove(0);
            }
            return open();
        });
        CompletableFuture<String> answer = answered();
        assertThatThrownBy(() -> run(session, answer)).isInstanceOf(OutOfMemoryError.class);
        assertThat(run(session, answer)).isEqualTo("answer");
    }
}
