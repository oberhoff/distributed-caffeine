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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

/**
 * What the caches of one Lettuce client cost each other (VISION.md, "Connection sharing"): 16 caches, one thread
 * reading 100-byte values from each, alone and while two more caches read values of 1 MB or 10 MB; the reads per
 * second, their times, and the server's connections. Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(600)
@SuppressWarnings({"java:S2699", "java:S2925", "java:S106"}) // a measurement: it prints
class LettuceSharingExperimentTest {

    private static final int CACHES = 16;
    private static final Duration LONG = Duration.ofHours(1);
    private static final Duration WINDOW = Duration.ofSeconds(8);

    @Test
    void measures_small_reads_beside_large_ones() throws Exception {
        try (RedisTestServer server = new RedisTestServer("redis:8")) {
            RedisDriver driver = LettuceRedis.of(server.client);
            String keyspace = RedisTestServer.freshName();
            List<Store> stores = new ArrayList<>();
            try {
                for (int i = 0; i < CACHES + 2; i++) {
                    Store store = RedisAdapter.newBuilder(driver, keyspace).withDiscriminator("c" + i).build()
                            .createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY));
                    stores.add(store);
                    store.write(List.of(Write.value("small", new byte[]{1}, new byte[100], 1),
                            Write.value("large1", new byte[]{1}, new byte[1_000_000], 1),
                            Write.value("large10", new byte[]{1}, new byte[10_000_000], 1)));
                }
                System.out.println("SHARING connections: " + server.admin.sync().info("clients").lines()
                        .filter(line -> line.startsWith("connected_clients")).findFirst().orElse("?"));
                for (String large : new String[]{"small", null, "large1", "large10"}) {
                    // the first round warms up
                    measure(stores, "small".equals(large) ? null : large, "small".equals(large));
                }
            } finally {
                for (Store store : stores) {
                    store.close();
                }
            }
        }
    }

    private static void measure(List<Store> stores, @Nullable String large, boolean warmUp)
            throws InterruptedException {
        AtomicBoolean running = new AtomicBoolean(true);
        List<long[]> times = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        LongAdder largeReads = new LongAdder();
        for (int i = 0; i < stores.size(); i++) {
            Store store = stores.get(i);
            if (i < CACHES) {
                threads.add(new Thread(() -> {
                    long[] taken = new long[2_000_000];
                    int n = 0;
                    while (running.get() && n < taken.length) {
                        long start = System.nanoTime();
                        store.read(List.of("small"), LONG);
                        taken[n++] = System.nanoTime() - start;
                    }
                    synchronized (times) {
                        times.add(Arrays.copyOf(taken, n));
                    }
                }));
            } else if (large != null) {
                threads.add(new Thread(() -> {
                    while (running.get()) {
                        store.read(List.of(large), LONG);
                        largeReads.increment();
                    }
                }));
            }
        }
        threads.forEach(Thread::start);
        Thread.sleep(WINDOW.toMillis());
        running.set(false);
        for (Thread thread : threads) {
            thread.join();
        }
        if (!warmUp) {
            long[] all = times.stream().flatMapToLong(Arrays::stream).sorted().toArray();
            System.out.printf(Locale.ROOT, "SHARING beside %-8s small reads/s %7.0f  p50 %6.2f ms  p99 %7.2f ms  "
                            + "max %7.1f ms  large reads/s %5.0f%n", large == null ? "nothing" : large,
                    all.length / (double) WINDOW.toSeconds(), all[all.length / 2] / 1e6,
                    all[(int) (all.length * 0.99)] / 1e6, all[all.length - 1] / 1e6,
                    largeReads.sum() / (double) WINDOW.toSeconds());
        }
    }
}
