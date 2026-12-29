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
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Ready;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether the listener's session can be asked, on the stream the listener took over, which of its 200 channels it
 * listens on (VISION.md, "Heartbeat per connection"): asked all the time while notifications come in, none of them lost
 * or out of order, every question answered, no channel missing; then one channel lost, and only it reported. The
 * answer comes as notifications of the session to itself, on a channel of its own, none where nothing is missing. Run
 * with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(300)
@SuppressWarnings({"SqlNoDataSourceInspection", "SqlSourceToSinkFlow", "java:S106"}) // it prints what it measures
class PostgresChannelCheckExperimentTest {

    private static final int CHANNELS = 200;
    private static final String ANSWERS = "dc_probe_check";

    private final BlockingQueue<Long> answered = new LinkedBlockingQueue<>();
    private final BlockingQueue<String> missing = new LinkedBlockingQueue<>();
    private final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, List<Long>> received = new ConcurrentHashMap<>();
    private final AtomicBoolean ending = new AtomicBoolean();

    private static String question(List<String> channels) {
        return "SELECT pg_notify('" + ANSWERS + "', c) FROM (SELECT unnest(ARRAY[" + channels.stream()
                .map(channel -> "'" + channel + "'").collect(Collectors.joining(",")) + "]::text[]) AS c "
                + "EXCEPT SELECT pg_listening_channels()) AS missing";
    }

    private void read(Link link) {
        try {
            while (true) {
                Message message = requireNonNull(link.receive());
                if (message instanceof Notification notification) {
                    if (notification.channel().equals(ANSWERS)) {
                        missing.add(requireNonNull(notification.payload()));
                    } else {
                        received.computeIfAbsent(notification.channel(), any -> Collections.synchronizedList(
                                new ArrayList<>())).add(Long.parseLong(requireNonNull(notification.payload())));
                    }
                } else if (message instanceof Ready) {
                    answered.add(System.nanoTime());
                } else if (message instanceof Failure failure) {
                    throw new IOException(failure.error());
                }
            }
        } catch (IOException | RuntimeException e) {
            if (!ending.get()) {
                failures.add(e);
            }
        }
    }

    private long ask(Link link, String question) throws Exception {
        long start = System.nanoTime();
        link.send(question);
        Long at = answered.poll(10, TimeUnit.SECONDS);
        assertThat(failures).isEmpty();
        assertThat(at).as("answered").isNotNull();
        return at - start;
    }

    @ParameterizedTest
    @ValueSource(strings = {"postgres:9.6.5", "postgres:14", "postgres:18", "postgres:19"})
    void the_listening_session_tells_a_lost_channel(String image) throws Exception {
        List<String> channels = IntStream.range(0, CHANNELS).mapToObj(i -> "dc_cache_" + i).toList();
        List<String> listened = new ArrayList<>(channels);
        listened.add(ANSWERS);
        String question = question(channels);
        try (PostgresTestDatabase database = PostgresTestDatabase.start(image, PostgresTopology.SINGLE_SERVER)) {
            Link link = new PostgresDriverSessions(database.listener).connect(listened);
            Thread reader = new Thread(() -> read(link));
            reader.start();
            AtomicBoolean writing = new AtomicBoolean(true);
            long[] sent = new long[CHANNELS];
            Thread writer = new Thread(() -> {
                try (Connection connection = database.dataSource.getConnection();
                     PreparedStatement notify = connection.prepareStatement("SELECT pg_notify(?, ?)")) {
                    for (int i = 0; writing.get(); i = (i + 1) % CHANNELS) {
                        notify.setString(1, channels.get(i));
                        notify.setString(2, Long.toString(sent[i]));
                        notify.executeQuery().close();
                        sent[i]++;
                    }
                } catch (Exception e) {
                    failures.add(e);
                }
            });
            writer.start();
            List<Long> busy = new ArrayList<>();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < until) {
                busy.add(ask(link, question));
            }
            writing.set(false);
            writer.join();
            pause(500);
            assertThat(missing).as("nothing missing while asked").isEmpty();
            long total = 0;
            for (int i = 0; i < CHANNELS; i++) {
                assertThat(received.get(channels.get(i))).as("notifications of channel " + i)
                        .containsExactlyElementsOf(IntStream.range(0, (int) sent[i]).mapToObj(n -> (long) n).toList());
                total += sent[i];
            }
            List<Long> idle = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                idle.add(ask(link, question));
            }
            // the loss: the session goes on without one of its channels
            ask(link, "UNLISTEN dc_cache_7");
            ask(link, question);
            assertThat(missing.poll(5, TimeUnit.SECONDS)).isEqualTo("dc_cache_7");
            pause(200);
            assertThat(missing).as("only that one").isEmpty();
            ask(link, "LISTEN dc_cache_7");
            ask(link, question);
            pause(200);
            assertThat(missing).as("listened on again").isEmpty();
            ending.set(true);
            link.release();
            reader.join(10_000);
            System.out.printf(Locale.ROOT, "CHANNELS %-15s %d notifications complete and in order beside %d questions, "
                            + "p50 %.2f ms; idle p50 %.2f ms p99 %.2f ms%n", image, total, busy.size(),
                    percentile(busy, 50), percentile(idle, 50), percentile(idle, 99));
        }
    }

    private static double percentile(List<Long> times, int percent) {
        List<Long> sorted = times.stream().sorted().toList();
        return sorted.get((sorted.size() - 1) * percent / 100) / 1e6;
    }
}
