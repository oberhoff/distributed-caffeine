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

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest.DelegatingStore;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every method of the caches and their maps right after {@code AsyncCache.put} of the same key by the same instance,
 * the put's write not done yet: answered as Caffeine answers it, which holds the value at once, and at rest the store
 * holding what Caffeine holds. The parity test calls one method after another as fast as the store answers, and the
 * exploration of every method races it with writes elsewhere, so that neither met a put on its way (the review of
 * 2026-12-24 found five bugs there by reading).
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
class InternalPendingPutParityTest {

    private static final String KEY = "k0";

    // where the put's write is when the method is called
    enum PutsWrite {
        // not begun: queued on a store executor whose thread is busy until the method has returned, or for a moment
        // where it waits for the put, as a read of the future does
        QUEUED,
        // on its way in the store, for some milliseconds more
        ON_ITS_WAY,
        // the method called by a stage on the put's own future, in the thread that wrote it
        CALLING,
        // the future put not completed when the method is called, but a moment later
        NOT_COMPLETED
    }

    // a refresh joins the put on its way, as one of a key loading joins the load, and answers its value: Caffeine takes
    // the future put for the value it holds already and loads anew. Weighed (VISION.md, "Weighed and deferred")
    private static final List<String> JOINING = List.of("refresh(", "refreshAll(");

    private record Side(LoadingCache<String, String> sync, AsyncLoadingCache<String, String> async)
            implements CaffeineParityTest.Side {

        @Override
        public boolean ticking() {
            return false;
        }
    }

    @ParameterizedTest
    @EnumSource(PutsWrite.class)
    @Covers(operations = {Operation.ASYNC, Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL})
    void every_method_right_after_a_put_answers_as_caffeine(PutsWrite write) throws Exception {
        List<String> differing = new ArrayList<>();
        for (Map.Entry<String, CaffeineParityTest.Call> method : methods().entrySet()) {
            String difference = difference(method.getValue(), write,
                    method.getKey().endsWith(CaffeineParityTest.IN_FLIGHT));
            if (difference != null && JOINING.stream().noneMatch(method.getKey()::startsWith)) {
                differing.add(method.getKey() + ": " + difference);
            }
        }
        assertThat(differing).as("methods answering unlike Caffeine").isEmpty();
    }

    // the parity test's operations for one key, each description once
    private static Map<String, CaffeineParityTest.Call> methods() {
        Map<String, CaffeineParityTest.Call> methods = new LinkedHashMap<>();
        Random random = new CaffeineParityTest.OfOneKey(1, KEY);
        List<CaffeineParityTest.Step> operations = new ArrayList<>(CaffeineParityTest.asyncOperations(false));
        operations.addAll(CaffeineParityTest.syncOperations(false));
        for (CaffeineParityTest.Step operation : operations) {
            for (int draw = 0; draw < 10; draw++) {
                CaffeineParityTest.Named named = operation.draw().apply(random);
                methods.putIfAbsent(named.description(), named.call());
            }
        }
        return methods;
    }

    // how the method differs from Caffeine's, or null. withoutMessages: held back until it answered, as in the parity
    // test: the instance's own may drop the load the method reads during, which costs a second one, as documented
    // (the nightly of 2026-12-28, on a store with a feed)
    private static @Nullable String difference(CaffeineParityTest.Call method, PutsWrite write,
                                               boolean withoutMessages) throws Exception {
        AsyncLoadingCache<String, String> caffeine = Caffeine.newBuilder().executor(Runnable::run)
                .expireAfterWrite(Duration.ofHours(1)).buildAsync(key -> "loaded " + key);
        caffeine.synchronous().put(KEY, "before");
        CompletableFuture<String> caffeinePut = new CompletableFuture<>();
        if (write != PutsWrite.NOT_COMPLETED) {
            caffeinePut.complete("put");
        }
        caffeine.put(KEY, caffeinePut);
        CompletableFuture<?> completing = CompletableFuture.runAsync(() -> {
            pause(30);
            caffeinePut.complete("put");
        });
        Object expected = CaffeineParityTest.outcome(method, new Side(caffeine.synchronous(), caffeine));
        completing.join();
        String remaining = caffeine.synchronous().policy().getIfPresentQuietly(KEY);

        ExecutorService threads = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "pending-put");
            thread.setDaemon(true);
            return thread;
        });
        AtomicBoolean holding = new AtomicBoolean();
        AtomicBoolean slow = new AtomicBoolean();
        List<Runnable> held = new CopyOnWriteArrayList<>();
        InMemoryDatabase database = new InMemoryDatabase();
        Adapter<String, String> adapter = settings -> new DelegatingStore(database.openStore("cache")) {
            @Override
            public WriteResult write(Collection<Write> writes) {
                if (slow.compareAndSet(true, false)) {
                    pause(20);
                }
                return super.write(writes);
            }
        };
        try (DistributedAsyncLoadingCache<String, String> cache = DistributedCaffeine
                .newBuilder(InternalCoreTest.offered(adapter))
                .withCaffeine(configurer -> configurer.executor(Runnable::run))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(Duration.ofHours(1)).withExecutor(task -> {
                            // the first task from then on, the put's write
                            if (holding.compareAndSet(true, false)) {
                                held.add(task);
                            } else {
                                threads.execute(task);
                            }
                        }))
                .buildAsync(key -> "loaded " + key)) {
            InternalCore<String, String> core =
                    ((InternalDistributedAsyncLoadingCache<String, String>) cache).core;
            cache.synchronous().put(KEY, "before");
            await(() -> core.reservedKeys() == 0);
            if (withoutMessages) {
                await(database::isIdle);
                database.pauseDelivery();
            }
            slow.set(write == PutsWrite.ON_ITS_WAY || write == PutsWrite.CALLING);
            holding.set(write == PutsWrite.QUEUED);
            CompletableFuture<Object> answer;
            CompletableFuture<String> put = new CompletableFuture<>();
            if (write != PutsWrite.NOT_COMPLETED) {
                put.complete("put");
            }
            cache.put(KEY, put);
            Side side = new Side(cache.synchronous(), cache);
            if (write == PutsWrite.CALLING) {
                answer = cache.getIfPresent(KEY).thenApply(value -> CaffeineParityTest.outcome(method, side));
            } else {
                if (write == PutsWrite.ON_ITS_WAY) {
                    await(() -> !slow.get());
                }
                answer = CompletableFuture.supplyAsync(() -> CaffeineParityTest.outcome(method, side), threads);
            }
            Object answered;
            try {
                await(() -> write != PutsWrite.QUEUED || !held.isEmpty());
                CompletableFuture.anyOf(answer, CompletableFuture.runAsync(() -> pause(50), threads)).join();
                put.complete("put");
                held.forEach(threads::execute);
                answered = answer.get(5, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                return "no answer within 5 s";
            } finally {
                database.resumeDelivery();
            }
            if (!answered.equals(expected)) {
                return "answered " + answered + ", Caffeine " + expected;
            }
            // at rest, once an asynchronous write of the method's own is done too
            String left = null;
            for (int attempt = 0; attempt < 100; attempt++) {
                pause(5);
                StoredValue<String> stored = cache.distributedPolicy().store().get(KEY);
                left = stored == null ? null : stored.value();
                if (core.reservedKeys() == 0 && Objects.equals(left, remaining)
                        && Objects.equals(cache.synchronous().getIfPresent(KEY), remaining)) {
                    return null;
                }
            }
            return "left " + left + " in the store and " + cache.synchronous().getIfPresent(KEY) + " here, Caffeine "
                    + remaining;
        } finally {
            threads.shutdownNow();
        }
    }
}
