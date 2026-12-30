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

import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.testing.FeedRace;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Caches racing on one Redis reader, on real threads ({@link FeedRace}), against a fake of the driver and the server's
 * streams, whose reads are answered on the writer's thread or a timer's, as a client library answers on its own: reads
 * failing, the store down for a while, the shared read refused across hash slots, the threads handling the answers
 * refused, and an {@code Error} out of starting a read or closing a connection.
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
class RedisFeedRaceTest {

    private static final int ROUNDS = 500;

    @Test
    void caches_racing_on_a_reader_miss_nothing_untold() {
        int readers = RedisFeed.openReaders();
        List<Fake> fakes = new CopyOnWriteArrayList<>();
        AtomicInteger made = new AtomicInteger();
        FeedRace.run(ROUNDS, () -> {
            Fake fake = new Fake(made.getAndIncrement() % 4 == 0);
            fakes.add(fake);
            return fake;
        });
        assertThat(RedisFeed.openReaders()).as("readers left").isEqualTo(readers);
        await(() -> fakes.stream().allMatch(fake -> fake.connections.isEmpty()));
        assertThat(fakes).as("sessions left open, the stores' own two").isNotEmpty()
                .allMatch(fake -> fake.sessions.get() == Fake.KEYSPACES.size());
    }

    // an entry of a stream: the number is its ID too
    private record Stored(long number, String hash, long version) {
    }

    private static final class Fake implements FeedRace.Feed {

        private static final List<String> KEYSPACES = List.of("a", "b");

        private enum Point { HANDLING, READ, CLOSE }

        // guarded by this, as the reads waiting
        final Map<String, List<Stored>> streams = new HashMap<>();
        final List<Connection> connections = new CopyOnWriteArrayList<>();
        final AtomicInteger sessions = new AtomicInteger();
        final Set<Point> erring = ConcurrentHashMap.newKeySet();
        final Map<String, RedisStore> stores = new LinkedHashMap<>();
        final boolean refusingCrossSlot;
        volatile boolean down;

        Fake(boolean refusingCrossSlot) {
            this.refusingCrossSlot = refusingCrossSlot;
            Driver driver = new Driver(this);
            for (String keyspace : KEYSPACES) {
                RedisKeys keys = new RedisKeys(keyspace, "d");
                streams.put(keys.stream(), new ArrayList<>());
                stores.put(keyspace, new RedisStore(driver, driver.open(Duration.ofSeconds(1)), keys, "Redis",
                        Duration.ofSeconds(1)));
            }
        }

        private void mayErr(Point point) {
            if (erring.remove(point)) {
                throw new OutOfMemoryError("simulated: at " + point);
            }
        }

        private static RedisCommandException unavailable(String why) {
            return new RedisCommandException(RedisCommandException.Kind.UNAVAILABLE, why,
                    new IllegalStateException(why));
        }

        // two keyspaces, so that a stream joins and leaves the reader
        @Override
        public ChangeSubscription subscribe(int cache, ChangeListener listener) {
            RedisStore store = stores.get(KEYSPACES.get(cache % KEYSPACES.size()));
            return store.subscribe(listener);
        }

        @Override
        public void write(String hash, long version) {
            synchronized (this) {
                streams.values().forEach(stream -> stream.add(new Stored(stream.size() + 1L, hash, version)));
            }
            connections.forEach(Connection::answerWithEntries);
        }

        private synchronized Map<String, List<RedisStreamReader.Entry>> after(Map<String, String> afterIds) {
            Map<String, List<RedisStreamReader.Entry>> entries = new LinkedHashMap<>();
            afterIds.forEach((name, id) -> {
                List<Stored> stream = streams.get(name);
                long read = Long.parseLong(id.substring(0, id.indexOf('-')));
                if (read < stream.size()) {
                    entries.put(name, stream.subList((int) read, stream.size()).stream()
                            .map(stored -> new RedisStreamReader.Entry(stored.number() + "-0", Map.of("n",
                                    Long.toString(stored.number()), "c", "W", "h", stored.hash(), "vh", "0", "vl",
                                    Long.toString(stored.version())))).toList());
                }
            });
            return entries;
        }

        @Override
        public void fault(Random random) {
            switch (random.nextInt(4)) {
                case 0 -> connections.forEach(connection -> connection.fail("simulated: the connection lost"));
                case 1 -> {
                    // one more change of another cache lost is as good a fault
                    boolean next = !down;
                    down = next;
                    if (next) {
                        connections.forEach(connection -> connection.fail("simulated: the store down"));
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
    }

    private static final class Driver extends RedisDriver {

        private final Fake fake;

        Driver(Fake fake) {
            super(new Object());
            this.fake = fake;
        }

        @Override
        RedisSession open(Duration timeout) {
            fake.sessions.incrementAndGet();
            return new Session(fake);
        }

        // the feed's own threads, one of which cannot be started
        @Override
        Executor handling() {
            return task -> {
                fake.mayErr(Fake.Point.HANDLING);
                RedisFeed.HANDLING.execute(task);
            };
        }
    }

    private record Session(Fake fake) implements RedisSession {

        @Override
        public Object eval(RedisScript script, List<String> keys, List<byte[]> arguments) {
            if (fake.down) {
                throw Fake.unavailable("simulated: the store down");
            }
            if (script.equals(RedisScripts.POSITION)) {
                synchronized (fake) {
                    long last = fake.streams.get(keys.get(0)).size();
                    return List.of((last + "-0").getBytes(StandardCharsets.UTF_8), last);
                }
            }
            if (script.equals(RedisScripts.SERVER)) {
                return "server".getBytes(StandardCharsets.UTF_8);
            }
            throw new UnsupportedOperationException(script.toString());
        }

        @Override
        public RedisServer server() {
            throw new UnsupportedOperationException();
        }

        @Override
        public RedisStreamReader openReader() {
            Connection connection = new Connection(fake);
            fake.connections.add(connection);
            return connection;
        }

        @Override
        public void close() {
            fake.sessions.decrementAndGet();
        }
    }

    // a connection with at most one read waiting, answered by a write, or by its block time ending (short, so that a
    // stream joining is read soon)
    private static final class Connection implements RedisStreamReader {

        private record Read(Map<String, String> afterIds,
                            CompletableFuture<Map<String, List<Entry>>> answer) {
        }

        private final Fake fake;
        private volatile @Nullable Read waiting;
        private volatile boolean closed;

        Connection(Fake fake) {
            this.fake = fake;
        }

        @Override
        public Map<String, List<Entry>> read(Map<String, String> afterIds, Duration block, int count) {
            throw new UnsupportedOperationException("read asynchronously");
        }

        @Override
        public CompletableFuture<Map<String, List<Entry>>> readAsync(Map<String, String> afterIds, Duration block,
                                                                     int count) {
            fake.mayErr(Fake.Point.READ);
            if (closed || fake.down) {
                return CompletableFuture.failedFuture(Fake.unavailable("simulated: no connection"));
            }
            if (fake.refusingCrossSlot && afterIds.size() > 1) {
                return CompletableFuture.failedFuture(new RedisCommandException(RedisCommandException.Kind.REFUSED,
                        "XREAD failed: CROSSSLOT Keys in request don't hash to the same slot",
                        new IllegalStateException("CROSSSLOT")));
            }
            Read read = new Read(Map.copyOf(afterIds), new CompletableFuture<Map<String, List<Entry>>>()
                    .completeOnTimeout(Map.of(), 2, TimeUnit.MILLISECONDS));
            waiting = read;
            if (closed) {
                fail("simulated: the connection closed");
            }
            answerWithEntries(); // written before it waited
            return read.answer();
        }

        void answerWithEntries() {
            Read read = waiting;
            if (read != null) {
                Map<String, List<Entry>> entries = fake.after(read.afterIds());
                if (!entries.isEmpty()) {
                    read.answer().complete(entries);
                }
            }
        }

        void fail(String why) {
            Read read = waiting;
            if (read != null) {
                read.answer().completeExceptionally(Fake.unavailable(why));
            }
        }

        @Override
        public void close() {
            closed = true;
            fake.connections.remove(this);
            fail("simulated: the connection closed");
            fake.mayErr(Fake.Point.CLOSE);
        }
    }
}
