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

import com.github.benmanes.caffeine.cache.Cache;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest.DelegatingStore;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.ref.Reference;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Nothing piles up: two instances run every operation on keys used once, from several threads at a time, some of the
 * store's calls and of the loaders failing, over and over. Once at rest and emptied, whatever the library keeps (every
 * map and collection of its objects and classes, found by reflection, so that one added later is watched as well) holds
 * no more than after the first round, and the heap is no larger. {@code -Dendurance.rounds} makes it longer.
 * <p>
 * Not among the operations: a future never completed, put and then invalidated, which is kept until the next put of its
 * key.
 *
 * @author Andreas Oberhoff
 */
@Timeout(3_600)
@SuppressWarnings({"FutureReturnValueIgnored", // an operation's outcome is not what this is about
        "ResultOfMethodCallIgnored", // likewise
        "resource", // the threads of a round are shut down at its end
        "java:S2925", // the garbage collection is given its time, there is nothing to wait for
        "JavaPrintToLogpoint"}) // what is kept is part of the result
class InternalEnduranceTest {

    private static final int ROUNDS = Integer.getInteger("endurance.rounds", 60);
    private static final int KEYS = 40;
    private static final int THREADS = 8;
    // what may be held at one look and not at another (the messages just delivered): what piles up does so every round
    private static final int SOME = 10;
    private static final long MEGABYTE = 1024 * 1024;

    private static final List<BiConsumer<DistributedAsyncCache<String, String>, String>> OPERATIONS = List.of(
            (c, k) -> c.synchronous().getIfPresent(k),
            (c, k) -> c.synchronous().get(k, x -> "loaded"),
            (c, k) -> c.synchronous().get(k, x -> null),
            (c, k) -> c.synchronous().get(k, x -> {
                throw new IllegalStateException("the loader fails");
            }),
            (c, k) -> c.synchronous().getAll(List.of(k, k + "2"), ks -> Map.of(k, "loaded")),
            (c, k) -> c.synchronous().getAllPresent(List.of(k)),
            (c, k) -> c.synchronous().put(k, "put"),
            (c, k) -> c.synchronous().putAll(Map.of(k, "put", k + "2", "put")),
            (c, k) -> c.synchronous().invalidate(k),
            (c, k) -> c.synchronous().invalidateAll(List.of(k, k + "2")),
            (c, k) -> c.synchronous().asMap().putIfAbsent(k, "put"),
            (c, k) -> c.synchronous().asMap().replace(k, "replaced"),
            (c, k) -> c.synchronous().asMap().remove(k),
            (c, k) -> c.synchronous().asMap().compute(k, (x, old) -> old + "c"),
            (c, k) -> c.synchronous().asMap().compute(k, (x, old) -> null),
            (c, k) -> c.synchronous().asMap().merge(k, "m", String::concat),
            (c, k) -> c.synchronous().asMap().containsKey(k),
            (c, k) -> c.get(k, x -> "loaded").join(),
            (c, k) -> c.get(k, (x, executor) -> CompletableFuture.failedFuture(new IllegalStateException("fails"))).join(),
            (c, k) -> c.put(k, CompletableFuture.completedFuture("put")),
            (c, k) -> c.put(k, CompletableFuture.failedFuture(new IllegalStateException("fails"))),
            (c, k) -> c.put(k, CompletableFuture.supplyAsync(() -> "later",
                    CompletableFuture.delayedExecutor(2, TimeUnit.MILLISECONDS))),
            (c, k) -> c.asMap().putIfAbsent(k, CompletableFuture.supplyAsync(() -> "later",
                    CompletableFuture.delayedExecutor(2, TimeUnit.MILLISECONDS))),
            (c, k) -> c.asMap().compute(k, (x, old) -> CompletableFuture.completedFuture("computed")),
            (c, k) -> ((DistributedLoadingCache<String, String>) c.synchronous()).refresh(k).join());

    @ParameterizedTest
    @EnumSource(value = DistributionMode.class, names = {"NONE", "INVALIDATE", "UPDATE"})
    @Covers(operations = {Operation.ASYNC, Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE}, seams = Seam.STORE_CALL, faults = {Fault.NONE, Fault.FAILS})
    void nothing_is_kept_once_at_rest(DistributionMode mode) throws Exception {
        InMemoryDatabase database = new InMemoryDatabase();
        AtomicBoolean failing = new AtomicBoolean();
        try (DistributedAsyncCache<String, String> one = open(database, failing, mode);
             DistributedAsyncCache<String, String> two = open(database, failing, mode)) {
            List<DistributedAsyncCache<String, String>> caches = List.of(one, two);
            round(caches, failing, 0);
            Map<String, Integer> before = atRest(caches, null);
            assertThat(before).as("found by reflection").hasSizeGreaterThan(10)
                    .containsKeys("InternalCore.reservations", "InternalCore.pendingPuts", "InternalCore.loadOwners");
            long heapHalfway = 0;
            for (int round = 1; round <= ROUNDS; round++) {
                round(caches, failing, round);
                // what a cache leaves behind in the classes once closed
                try (DistributedAsyncCache<String, String> brief = open(database, failing, mode)) {
                    brief.synchronous().put("brief", "value");
                }
                if (round == ROUNDS / 2) {
                    atRest(caches, before);
                    database.forgetThePast();
                    heapHalfway = heap();
                }
            }
            Map<String, Integer> after = atRest(caches, before);
            database.forgetThePast();
            long grown = heap() - heapHalfway;
            System.out.println("ENDURANCE " + mode + ": " + ROUNDS + " rounds of " + 4 * KEYS * OPERATIONS.size()
                    + " calls, kept " + after + ", heap grown by " + grown / 1024 + " KB in the second half");
            assertThat(after).as("kept at rest, by what holds it").allSatisfy((where, size) ->
                    assertThat(size).as(where).isLessThanOrEqualTo(before.getOrDefault(where, 0) + SOME));
            assertThat(grown).as("heap grown in the second half").isLessThan(3 * MEGABYTE);
        }
    }

    // every operation on keys of the round's own, on both instances and in both orders at the same time
    private static void round(List<DistributedAsyncCache<String, String>> caches, AtomicBoolean failing, int round)
            throws Exception {
        // threads of its own each round, so that what is kept by thread piles up as well
        ExecutorService threads = Executors.newFixedThreadPool(THREADS);
        List<Future<?>> running = new ArrayList<>();
        for (int key = 0; key < KEYS; key++) {
            String name = "k" + round + "-" + key;
            // two threads on each instance, so that one waits for what the other has under way
            for (int worker = 0; worker < 2 * caches.size(); worker++) {
                DistributedAsyncCache<String, String> on = caches.get(worker % caches.size());
                List<BiConsumer<DistributedAsyncCache<String, String>, String>> order = new ArrayList<>(OPERATIONS);
                Collections.rotate(order, key);
                if (worker >= caches.size()) {
                    Collections.reverse(order);
                }
                running.add(threads.submit(() -> order.forEach(operation -> {
                    try {
                        operation.accept(on, name);
                    } catch (RuntimeException e) {
                        // a loader or the store failing, as told to
                    }
                })));
            }
            if (key == KEYS / 2) {
                failing.set(true);
            } else if (key == KEYS * 3 / 4) {
                failing.set(false);
            }
        }
        for (Future<?> future : running) {
            future.get();
        }
        threads.shutdown();
        failing.set(false);
    }

    // emptied, and waited for until nothing is kept beyond what was before, or as long as it may take
    private static Map<String, Integer> atRest(List<DistributedAsyncCache<String, String>> caches,
                                               @Nullable Map<String, Integer> before) {
        Map<String, Integer> kept = new TreeMap<>();
        boolean settled = awaitUpTo(() -> {
            caches.forEach(cache -> {
                try {
                    cache.synchronous().invalidateAll();
                    cache.synchronous().cleanUp();
                } catch (StoreException e) {
                    // the guard is still open: again
                }
            });
            kept.clear();
            try {
                caches.forEach(cache -> kept(cache).forEach((where, size) -> kept.merge(where, size, Integer::sum)));
            } catch (ConcurrentModificationException e) {
                return false; // the polling, which goes on, changed what is looked at without its lock: again
            }
            return before == null ? kept.values().stream().mapToInt(Integer::intValue).sum() < KEYS
                    : kept.entrySet().stream().allMatch(entry ->
                    entry.getValue() <= before.getOrDefault(entry.getKey(), 0) + SOME);
        }, Duration.ofSeconds(20), Duration.ofMillis(100));
        if (!settled) { // whether it matters is the caller's to check
            System.out.println("ENDURANCE not at rest in time: " + kept);
        }
        return new TreeMap<>(kept);
    }

    private static long heap() throws InterruptedException {
        long least = Long.MAX_VALUE;
        for (int i = 0; i < 5; i++) {
            System.gc();
            TimeUnit.MILLISECONDS.sleep(100);
            least = Math.min(least, Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory());
        }
        return least;
    }

    // the size of every map, collection and cache held by the library's objects reachable from the root and by their
    // classes, by the field holding it
    private static Map<String, Integer> kept(Object root) {
        Map<String, Integer> sizes = new TreeMap<>();
        Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<Class<?>> classes = Collections.newSetFromMap(new IdentityHashMap<>());
        Deque<Object> open = new ArrayDeque<>(List.of(root));
        while (!open.isEmpty()) {
            Object object = open.pop();
            if (!seen.add(object)) {
                continue;
            }
            for (Class<?> type = object.getClass(); type != null && isOurs(type); type = type.getSuperclass()) {
                boolean first = classes.add(type);
                for (Field field : type.getDeclaredFields()) {
                    boolean ofClass = Modifier.isStatic(field.getModifiers());
                    if (field.getType().isPrimitive() || (ofClass && !first)) {
                        continue;
                    }
                    Object value = value(field, object);
                    String where = type.getSimpleName() + "." + field.getName();
                    if (value instanceof Reference<?> reference) {
                        value = reference.get();
                    }
                    if (value instanceof java.util.concurrent.atomic.AtomicReference<?> reference) {
                        value = reference.get();
                    }
                    if (value instanceof Cache<?, ?> cache) {
                        cache.cleanUp();
                        sizes.merge(where, Math.toIntExact(cache.estimatedSize()), Integer::sum);
                    } else if (value != null && isOurs(value.getClass())) {
                        open.push(value);
                    } else if (value instanceof Map<?, ?> map) {
                        sizes.merge(where, map.size(), Integer::sum);
                        map.values().stream().filter(held -> held != null && isOurs(held.getClass()))
                                .forEach(open::push);
                    } else if (value instanceof Collection<?> collection) {
                        sizes.merge(where, collection.size(), Integer::sum);
                    }
                }
            }
        }
        return sizes;
    }

    // the library's own, not the tests' (the store in memory keeps the rows)
    private static boolean isOurs(Class<?> type) {
        return type.getName().startsWith("io.github.oberhoff.distributedcaffeine.")
                && !type.getName().contains(".testing.") && !type.getName().contains("Test") && !type.isEnum();
    }

    private static @Nullable Object value(Field field, Object object) {
        try {
            field.setAccessible(true);
            return field.get(object);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static DistributedAsyncCache<String, String> open(InMemoryDatabase database, AtomicBoolean failing,
                                                              DistributionMode mode) {
        return DistributedCaffeine.newBuilder(InternalCoreTest.<String, String>offered(settings ->
                        new DelegatingStore(database.openStore("cache")) {
                            @Override
                            public WriteResult write(Collection<Write> writes) {
                                if (failing.get() && System.nanoTime() % 3 == 0) {
                                    throw new StoreException("the store fails", null, true, true);
                                }
                                return super.write(writes);
                            }
                        }))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)))
                .withCaffeine(caffeine -> caffeine.expireAfterAccess(Duration.ofMinutes(5)).maximumSize(100_000))
                .withNegativeCaching(Duration.ofMillis(200))
                .withDistributionMode(mode)
                .buildAsync(key -> "refreshed");
    }
}
