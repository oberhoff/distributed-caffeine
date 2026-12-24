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

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.testing.FeedRace;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Caches racing on one PostgreSQL listener, on real threads ({@link FeedRace}), against a fake of pgjdbc and the
 * server: connections broken, the backends terminated, connects refused for a while, and an {@code Error} out of
 * connecting, starting the reading loop, sending a command or notifying.
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
class PostgresListenerRaceTest {

    private static final int ROUNDS = 100;

    @Test
    void caches_racing_on_a_listener_miss_nothing_untold() {
        int sessions = PostgresListener.openSessions();
        List<Fake> fakes = new CopyOnWriteArrayList<>();
        FeedRace.run(ROUNDS, () -> {
            Fake fake = new Fake();
            fakes.add(fake);
            return fake;
        });
        assertThat(PostgresListener.openSessions()).as("sessions left").isEqualTo(sessions);
        await(() -> fakes.stream().allMatch(fake -> fake.links.isEmpty() && fake.reading.isEmpty()));
    }

    private static final class Fake implements FeedRace.Feed, PostgresSessions {

        private enum Point { CONNECT, START, SEND, NOTIFY }

        final Object listenerDataSource = new Object();
        final List<FakeLink> links = new CopyOnWriteArrayList<>();
        // the reading loops running, by their thread
        final Set<Thread> reading = ConcurrentHashMap.newKeySet();
        final Set<Point> erring = ConcurrentHashMap.newKeySet();
        volatile boolean down;

        private void mayErr(Point point) {
            if (erring.remove(point)) {
                throw new OutOfMemoryError("simulated: at " + point);
            }
        }

        // two channels, so that one joins and leaves on the connection
        private static String channel(int cache) {
            return "c" + cache % 2;
        }

        @Override
        public ChangeSubscription subscribe(int cache, ChangeListener listener) {
            return PostgresListener.subscribe(listenerDataSource, this, (channel, payload, timeout) -> {
                if (down) {
                    throw new StoreException("simulated: the store down", false);
                }
                mayErr(Point.NOTIFY);
                notify(channel, payload);
            }, channel(cache), "cache " + cache, listener);
        }

        // under one lock with every LISTEN: what is notified after one committed reaches it, in one order everywhere
        private synchronized void notify(String channel, String payload) {
            links.forEach(link -> {
                if (link.listening.contains(channel)) {
                    link.inbox.add(new Notification(1, channel, payload));
                }
            });
        }

        @Override
        public synchronized void write(String hash, long version) {
            notify("c0", Change.Kind.WRITTEN + "|" + hash + "|" + version);
            notify("c1", Change.Kind.WRITTEN + "|" + hash + "|" + version);
        }

        @Override
        public void fault(Random random) {
            switch (random.nextInt(5)) {
                case 0 -> links.forEach(link -> link.broken = true);
                case 1 -> links.forEach(link -> link.inbox.add(new Failure("simulated: terminated")));
                case 2 -> {
                    // one more change of another cache lost is as good a fault
                    boolean next = !down;
                    down = next;
                    if (next) {
                        links.forEach(link -> link.broken = true);
                    }
                }
                default -> erring.add(Point.values()[random.nextInt(Point.values().length)]);
            }
        }

        @Override
        public void heal() {
            down = false;
            erring.clear();
        }

        @Override
        public synchronized Link connect(Collection<String> channels) {
            if (down) {
                throw new StoreException("simulated: the store down", false);
            }
            mayErr(Point.CONNECT);
            FakeLink link = new FakeLink(this);
            link.listening.addAll(channels);
            links.add(link);
            return link;
        }

        @Override
        public void start(String name, Supplier<Round> round) {
            mayErr(Point.START);
            Thread thread = new Thread(() -> {
                try {
                    while (round.get() != Round.STOP) {
                        Thread.onSpinWait();
                    }
                } finally {
                    reading.remove(Thread.currentThread());
                }
            }, name);
            thread.setDaemon(true);
            reading.add(thread);
            thread.start();
        }

        // shorter than the driver's: a connection broken while a command waits is noticed by its timeout only, the
        // reading thread waiting for the lock the command is sent under
        @Override
        public void await(CompletableFuture<?> answered, Duration timeout) throws InterruptedException,
                ExecutionException, TimeoutException {
            answered.get(200, TimeUnit.MILLISECONDS);
        }
    }

    private static final class FakeLink implements PostgresSessions.Link {

        final Fake fake;
        final Set<String> listening = ConcurrentHashMap.newKeySet();
        final BlockingQueue<PostgresSessions.Message> inbox = new LinkedBlockingQueue<>();
        volatile boolean broken;
        volatile boolean released;

        FakeLink(Fake fake) {
            this.fake = fake;
        }

        @Override
        public int pid() {
            return 2;
        }

        @Override
        public List<PostgresSessions.Notification> early() {
            return List.of();
        }

        @Override
        public PostgresSessions.@Nullable Message receive() throws IOException {
            if (broken || released) {
                throw new IOException("simulated: the connection reset");
            }
            try {
                return inbox.poll(2, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        @Override
        public void send(String sql) throws IOException {
            if (broken || released) {
                throw new IOException("simulated: the connection reset");
            }
            fake.mayErr(Fake.Point.SEND);
            String channel = sql.substring(sql.indexOf('"') + 1, sql.length() - 1);
            synchronized (fake) {
                if (sql.startsWith("LISTEN ")) {
                    listening.add(channel);
                } else {
                    listening.remove(channel);
                }
                inbox.add(new PostgresSessions.Ready());
            }
        }

        @Override
        public void release() {
            released = true;
            fake.links.remove(this);
        }
    }
}
