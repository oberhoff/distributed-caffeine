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
package io.github.oberhoff.distributedcaffeine;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The cache on virtual threads (Java 21 and later; skipped on older ones, the tests compiled for Java 17): the atomic
 * map operations waiting for an {@code invalidateAll}, each across a store round trip, must neither hang nor pin a
 * carrier (InternalClearLock: a {@code ReentrantLock}, as the monitor's {@code wait} pins on Java 21 to 23). JFR
 * reports pinning as {@code jdk.VirtualThreadPinned}, from any cause, on every version that has virtual threads.
 *
 * @author Andreas Oberhoff
 */
@Timeout(120)
class InternalVirtualThreadsTest {

    // Executors.newVirtualThreadPerTaskExecutor() through reflection, absent before Java 21
    private static ExecutorService virtualThreads() {
        try {
            return (ExecutorService) Executors.class.getMethod("newVirtualThreadPerTaskExecutor").invoke(null);
        } catch (ReflectiveOperationException e) {
            assumeTrue(false, "virtual threads need Java 21 or later");
            throw new IllegalStateException(e);
        }
    }

    @Test
    @SuppressWarnings("resource") // ExecutorService is AutoCloseable from Java 19 only: shut down in the finally
    @Covers(operations = {Operation.ATOMIC, Operation.INVALIDATE_ALL})
    void atomic_operations_racing_invalidateAll_on_virtual_threads_finish_and_pin_no_carrier() throws Exception {
        ExecutorService virtual = virtualThreads();
        try {
            InMemoryDatabase database = new InMemoryDatabase();
            // every write a round trip that unmounts the virtual thread, unless it is pinned
            database.setCommitDelay(Duration.ofMillis(20), 1.0);
            try (DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(
                            (Adapter<String, String>) settings -> database.openStore("cache"))
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withExecutor(virtual))
                    .build();
                 RecordingStream pinning = new RecordingStream()) {
                // warmed up first, every class of the calls below loaded
                virtual.submit(() -> cache.asMap().merge("warm", "1", String::concat)).get(10, TimeUnit.SECONDS);
                virtual.submit((Runnable) cache::invalidateAll).get(10, TimeUnit.SECONDS);
                Queue<String> pinnedIn = new ConcurrentLinkedQueue<>();
                // pinned for a store's round trip (the writes take up to 20 ms here) is what the test is about; a
                // class loaded on a virtual thread pins it for microseconds, on every version, also a JDK class loaded
                // through the bootstrap loader without a ClassLoader frame (found: the stats counter's first
                // contention), so shorter pins are left out
                pinning.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ofMillis(5)).withStackTrace();
                pinning.onEvent("jdk.VirtualThreadPinned", event -> {
                    if (event.getStackTrace() == null) {
                        return;
                    }
                    List<String> frames = event.getStackTrace().getFrames().stream().map(RecordedFrame::getMethod)
                            .map(method -> method.getType().getName() + "#" + method.getName()).toList();
                    // a class loaded on a virtual thread pins it while the JVM loads it, on every version: not the
                    // cache's doing (the classes are loaded before the recording, and any later one left out)
                    if (frames.stream().noneMatch(frame -> frame.startsWith("java.lang.ClassLoader#loadClass"))) {
                        frames.stream().filter(name -> name.startsWith("io.github.oberhoff.distributedcaffeine"))
                                .findFirst().ifPresent(pinnedIn::add);
                    }
                });
                pinning.startAsync();

                List<Future<?>> calls = new ArrayList<>();
                for (int i = 0; i < 200; i++) {
                    String key = "k" + i % 10;
                    calls.add(virtual.submit(() -> cache.asMap().merge(key, "1", String::concat)));
                    if (i % 40 == 20) {
                        calls.add(virtual.submit((Runnable) cache::invalidateAll));
                    }
                }
                for (Future<?> call : calls) {
                    call.get(60, TimeUnit.SECONDS);
                }
                // JFR hands events to the stream about once a second: waited out before reading (RecordingStream#stop,
                // which flushes, is not in the Java 17 the tests are compiled for)
                pause(2_500);

                assertThat(pinnedIn).as("carriers pinned in the cache's code").isEmpty();
                assertThat(cache.asMap().merge("k0", "1", String::concat)).as("the cache works on").isNotNull();
            }
        } finally {
            virtual.shutdownNow();
        }
    }
}
