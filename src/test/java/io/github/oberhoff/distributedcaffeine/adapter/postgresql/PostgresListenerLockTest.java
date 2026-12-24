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

import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.RecordingListener;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import io.github.oberhoff.distributedcaffeine.testing.Awaiting;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The listener's locks against a server that does not answer (PostgresListener): a session waiting for a connection
 * holds its own lock only, so caches on other databases go on subscribing and closing meanwhile. Run on a fake of
 * pgjdbc with real threads, no server needed.
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
class PostgresListenerLockTest {

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int i = closeables.size() - 1; i >= 0; i--) {
            closeables.get(i).close();
        }
    }

    // closing a cache waited for its session's lock under the lock of every session, and the session's lock is held
    // for a whole connect: while one database's listener reconnected to a server not answering, building or closing a
    // cache on any other database waited for it, up to the connect's timeout (the audit by bug class, 2026-12-14,
    // candidate C: "PostgreSQL's listener blocking under the global session lock")
    @Test
    void a_session_reconnecting_to_a_server_not_answering_blocks_no_other_database() throws Exception {
        Fake a = new Fake();
        Fake b = new Fake();
        try (ChangeSubscription resuming = a.subscribe("c1"); ChangeSubscription closing = a.subscribe("c2")) {
            a.breakLinks(); // both told of the loss
            CountDownLatch hang = new CountDownLatch(1);
            a.hang = hang;
            CompletableFuture<@Nullable Void> resume = CompletableFuture.runAsync(() -> {
                try {
                    resuming.resume();
                } catch (StoreException e) {
                    // the connect fails once released: expected
                }
            });
            await(() -> a.connecting.getCount() == 0); // the resume holds A's session lock, connecting
            CompletableFuture<@Nullable Void> close = CompletableFuture.runAsync(closing::close);
            CompletableFuture<ChangeSubscription> elsewhere = CompletableFuture.supplyAsync(() -> b.subscribe("c3"));

            try {
                assertThat(elsewhere.get(5, TimeUnit.SECONDS)).as("a cache on another database subscribed")
                        .isNotNull();
            } finally {
                hang.countDown();
                resume.get(10, TimeUnit.SECONDS);
                close.get(10, TimeUnit.SECONDS);
            }
            assertThat(close).isDone();
        }
    }

    @Test
    void the_last_cache_closing_ends_the_session_and_a_new_subscription_opens_another() {
        Fake a = new Fake();
        ChangeSubscription first = a.subscribe("c1");
        first.close();
        closeables.remove(first);
        assertThat(PostgresListener.openSessions()).isZero();

        try (ChangeSubscription second = a.subscribe("c1")) {
            assertThat(second).isNotNull();
            assertThat(PostgresListener.openSessions()).isEqualTo(1);
        }
    }

    // a connection is let go of on a thread of its own; where none can be started, on the calling one, and nothing comes
    // out: a loss is told after it, and an Error passed on told no cache (2026-12-24)
    @Test
    @SuppressWarnings("SuspiciousInvocationHandlerImplementation") // called for abort and close alone
    void a_connection_is_let_go_of_where_no_thread_can_be_started() {
        List<String> calls = new ArrayList<>();
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> {
                    calls.add(method.getName());
                    return null;
                });

        PostgresDriverSessions.release(connection, closing -> {
            throw new OutOfMemoryError("simulated: unable to create native thread");
        });

        assertThat(calls).as("aborted, then handed back to its pool").containsExactly("abort", "close");
    }

    // a fake of pgjdbc behind PostgresSessions: links whose commands are answered at once and notifications delivered
    // to every link of the fake listening, reading loops on threads of their own; a connect that may hang
    private final class Fake implements PostgresSessions {

        final Object listenerDataSource = new Object();
        final List<FakeLink> links = new CopyOnWriteArrayList<>();
        volatile @Nullable CountDownLatch hang;
        final CountDownLatch connecting = new CountDownLatch(1);
        int pids = 100;

        ChangeSubscription subscribe(String channel) {
            ChangeSubscription subscription = PostgresListener.subscribe(listenerDataSource, this, (channel1, payload, timeout) -> pgNotify(channel1, payload),
                    channel, "cache " + channel, new RecordingListener());
            closeables.add(subscription);
            return subscription;
        }

        void pgNotify(String channel, String payload) {
            links.forEach(link -> link.inbox.add(new Notification(1, channel, payload)));
        }

        void breakLinks() {
            links.forEach(link -> link.broken = true);
            Awaiting.await(() -> links.stream().allMatch(link -> link.ended));
        }

        @Override
        public Link connect(Collection<String> channels) {
            CountDownLatch gate = hang;
            if (gate != null) {
                connecting.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new StoreException("Connecting the PostgreSQL listener failed: the server does not answer",
                        false);
            }
            FakeLink link = new FakeLink(++pids);
            links.add(link);
            return link;
        }

        @Override
        public void start(String name, Supplier<Round> round) {
            Thread thread = new Thread(() -> {
                while (round.get() != Round.STOP) {
                    Thread.onSpinWait();
                }
            }, name);
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        public void await(CompletableFuture<?> answered, Duration timeout)
                throws InterruptedException, ExecutionException, TimeoutException {
            answered.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private static final class FakeLink implements PostgresSessions.Link {

        final int pid;
        final BlockingQueue<PostgresSessions.Message> inbox = new LinkedBlockingQueue<>();
        volatile boolean broken;
        volatile boolean released;
        volatile boolean ended;

        FakeLink(int pid) {
            this.pid = pid;
        }

        @Override
        public int pid() {
            return pid;
        }

        @Override
        public List<PostgresSessions.Notification> early() {
            return List.of();
        }

        @Override
        public PostgresSessions.@Nullable Message receive() throws IOException {
            if (broken || released) {
                ended = true;
                throw new IOException(released ? "released" : "connection broken");
            }
            try {
                return inbox.poll(10, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        @Override
        public void send(String sql) {
            inbox.add(new PostgresSessions.Ready());
        }

        @Override
        public void release() {
            released = true;
        }
    }
}
