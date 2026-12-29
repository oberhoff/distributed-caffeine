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

import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether one call can tell that a reader misses one of its 200 streams (VISION.md, "Heartbeat per connection"): the
 * numbers of the streams' last entries, read through the commands at one check, must have been read by the reader at
 * the next. While every stream is written to, a sound one must never be told, and the stream left out of the reads
 * must be, at the second check. Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(300)
@SuppressWarnings("java:S106") // it prints what it measures
class RedisStreamCheckExperimentTest {

    private static final int STREAMS = 200;
    private static final int LEFT_OUT = 7;
    private static final Duration INTERVAL = Duration.ofSeconds(1);
    private static final RedisScript NUMBERS = RedisScript.of("numbers", RedisScript.Reply.ARRAY, """
            local out = {}
            for i = 1, #KEYS do
              out[i] = tonumber(redis.call('GET', KEYS[i]) or '0')
            end
            return out
            """);

    private final Map<String, Long> read = new ConcurrentHashMap<>();
    private final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());

    @ParameterizedTest
    @ValueSource(strings = {"redis:6.2", "redis:8", "valkey/valkey:9", "apache/kvrocks:2.17.0",
            "docker.dragonflydb.io/dragonflydb/dragonfly:latest"})
    void the_numbers_of_the_streams_tell_the_one_not_read(String image) throws Exception {
        try (RedisTestServer server = new RedisTestServer(image)) {
            RedisDriver driver = LettuceRedis.of(server.client);
            String keyspace = RedisTestServer.freshName();
            List<Store> stores = new ArrayList<>();
            List<RedisKeys> keys = new ArrayList<>();
            for (int i = 0; i < STREAMS; i++) {
                stores.add(RedisAdapter.newBuilder(driver, keyspace).withDiscriminator("c" + i).build()
                        .createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY)));
                keys.add(new RedisKeys(keyspace, "c" + i));
            }
            AtomicBoolean running = new AtomicBoolean(true);
            AtomicLong writes = new AtomicLong();
            try (RedisSession session = driver.open(Duration.ofSeconds(5));
                 RedisStreamReader reader = session.openReader()) {
                Thread reading = new Thread(() -> readAll(reader, keys, running));
                Thread writing = new Thread(() -> {
                    for (int i = 0; running.get(); i = (i + 1) % STREAMS) {
                        stores.get(i).write(List.of(Write.value("h", new byte[]{1}, new byte[100], 1)));
                        writes.incrementAndGet();
                    }
                });
                reading.start();
                writing.start();
                List<Long> took = new ArrayList<>();
                List<Long> before = numbers(session, keys, took);
                int told = 0;
                for (int check = 0; check < 10; check++) {
                    pause(INTERVAL.toMillis());
                    TreeSet<Integer> behind = new TreeSet<>();
                    for (int i = 0; i < STREAMS; i++) {
                        if (read.getOrDefault(keys.get(i).stream(), 0L) < before.get(i)) {
                            behind.add(i);
                        }
                    }
                    assertThat(failures).isEmpty();
                    assertThat(behind).as("only the stream left out, check " + check).isSubsetOf(LEFT_OUT);
                    told += behind.size();
                    before = numbers(session, keys, took);
                }
                running.set(false);
                writing.join();
                reading.join();
                assertThat(told).as("the stream left out, at every check but perhaps the first").isGreaterThan(8);
                took.clear();
                for (int i = 0; i < 200; i++) {
                    numbers(session, keys, took);
                }
                Collections.sort(took);
                System.out.printf(Locale.ROOT, "STREAMS %-52s %d writes, left out told at %d of 10 checks, no other; "
                                + "a call for %d streams idle p50 %.2f ms p99 %.2f ms%n", image, writes.get(), told,
                        STREAMS, took.get(100) / 1e6, took.get(197) / 1e6);
            } finally {
                running.set(false);
                stores.forEach(Store::close);
            }
        }
    }

    private void readAll(RedisStreamReader reader, List<RedisKeys> keys, AtomicBoolean running) {
        try {
            Map<String, String> after = new LinkedHashMap<>();
            for (int i = 0; i < STREAMS; i++) {
                if (i != LEFT_OUT) {
                    after.put(keys.get(i).stream(), "0-0");
                }
            }
            while (running.get()) {
                reader.read(after, Duration.ofMillis(200), 1_000).forEach((stream, entries) -> {
                    RedisStreamReader.Entry last = entries.get(entries.size() - 1);
                    after.put(stream, last.id());
                    read.put(stream, Long.parseLong(requireNonNull(last.fields().get("n"))));
                });
            }
        } catch (RuntimeException e) {
            failures.add(e);
        }
    }

    private static List<Long> numbers(RedisSession session, List<RedisKeys> keys, List<Long> took) {
        long start = System.nanoTime();
        List<?> numbers = (List<?>) requireNonNull(session.eval(NUMBERS, keys.stream().map(RedisKeys::sequence)
                .toList(), List.of()));
        took.add(System.nanoTime() - start);
        return numbers.stream().map(number -> (Long) requireNonNull(number)).toList();
    }
}
