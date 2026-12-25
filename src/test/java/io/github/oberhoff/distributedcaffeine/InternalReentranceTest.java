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

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every call ends: each function of the user's a cache runs (a loader, a remapping, a listener, what follows a future put)
 * uses the cache itself, by each operation in turn, on the same key and on another. Where plain Caffeine ends such a
 * call, the cache ends it as well, with the same answer or a failure of the same type; where Caffeine waits for itself
 * for good, nothing is asked.
 *
 * @author Andreas Oberhoff
 */
@Timeout(900)
@SuppressWarnings({"resource", // the threads are shut down at the end
        "FutureReturnValueIgnored", // a cache is closed aside, which nobody waits for
        "SameParameterValue", // the value stands beside the call it is the answer of
        "SameReturnValue", // done(): no answer, as an operation of its own kind
        "JavaPrintToLogpoint"}) // what differs is part of the result
class InternalReentranceTest {

    private static final String KEY = "k";
    private static final String OTHER = "o";
    private static final long ENDS_WITHIN_SECONDS = 5;
    private static final String HANGS = "hangs";

    // what runs the user's function, handed the call it makes
    private record Outer(String name, boolean listening, BiFunction<Subject, Runnable, @Nullable Object> call) {
    }

    private record Inner(String name, BiFunction<AsyncCache<String, String>, String, @Nullable Object> call) {
    }

    // a cache, plain or distributed, whose loader and removal listener run what they are told to
    private record Subject(AsyncCache<String, String> cache, AtomicReference<Runnable> loading,
                           AtomicReference<Runnable> listening) {

        private String through(Runnable inside, String value) {
            inside.run();
            return value;
        }

        private LoadingCache<String, String> loadingCache() {
            return ((AsyncLoadingCache<String, String>) cache).synchronous();
        }
    }

    private static final List<Outer> OUTER = List.of(
            new Outer("get(loader)", false, (s, in) -> s.cache().synchronous().get(KEY, k -> s.through(in, "a"))),
            new Outer("getAll(loader)", false, (s, in) -> s.cache().synchronous().getAll(List.of(KEY),
                    ks -> Map.of(KEY, s.through(in, "a")))),
            new Outer("async.get(loader)", false, (s, in) -> s.cache().get(KEY, k -> s.through(in, "a")).join()),
            new Outer("async.getAll(loader)", false, (s, in) -> s.cache().getAll(List.of(KEY),
                    ks -> Map.of(KEY, s.through(in, "a"))).join()),
            new Outer("loading.get", false, (s, in) -> {
                s.loading().set(in);
                return s.loadingCache().get(KEY);
            }),
            new Outer("refresh", false, (s, in) -> {
                s.loading().set(in);
                return s.loadingCache().refresh(KEY).join();
            }),
            new Outer("map.compute", false, (s, in) -> s.cache().synchronous().asMap().compute(KEY,
                    (k, old) -> s.through(in, "a"))),
            new Outer("map.computeIfAbsent", false, (s, in) -> s.cache().synchronous().asMap().computeIfAbsent(KEY,
                    k -> s.through(in, "a"))),
            new Outer("map.computeIfPresent", false, (s, in) -> s.cache().synchronous().asMap().computeIfPresent(KEY,
                    (k, old) -> s.through(in, "a"))),
            new Outer("map.merge", false, (s, in) -> s.cache().synchronous().asMap().merge(KEY, "a",
                    (old, value) -> s.through(in, "a"))),
            new Outer("async.map.compute", false, (s, in) -> s.cache().asMap().compute(KEY,
                    (k, old) -> CompletableFuture.completedFuture(s.through(in, "a"))).join()),
            new Outer("async.put, its future run on", false, (s, in) -> {
                CompletableFuture<String> pending = new CompletableFuture<>();
                CompletableFuture<Void> after = pending.thenRun(in);
                s.cache().put(KEY, pending);
                CompletableFuture<Void> afterPut = pending.thenRun(in);
                pending.complete("a");
                after.join();
                afterPut.join();
                return null;
            }),
            new Outer("invalidate, heard of by a listener", true, (s, in) -> {
                s.listening().set(in);
                s.cache().synchronous().invalidate(KEY);
                return null;
            }),
            new Outer("put, heard of by a listener", true, (s, in) -> {
                s.listening().set(in);
                s.cache().synchronous().put(KEY, "a");
                return null;
            }));

    private static final List<Inner> INNER = List.of(
            new Inner("getIfPresent", (c, k) -> c.synchronous().getIfPresent(k)),
            new Inner("get(loader)", (c, k) -> c.synchronous().get(k, x -> "b")),
            new Inner("getAll(loader)", (c, k) -> c.synchronous().getAll(List.of(k), ks -> Map.of(k, "b"))),
            new Inner("async.get(loader)", (c, k) -> c.get(k, x -> "b").join()),
            new Inner("put", (c, k) -> done(() -> c.synchronous().put(k, "b"))),
            new Inner("async.put", (c, k) -> done(() -> c.put(k, CompletableFuture.completedFuture("b")))),
            new Inner("putAll", (c, k) -> done(() -> c.synchronous().putAll(Map.of(k, "b")))),
            new Inner("invalidate", (c, k) -> done(() -> c.synchronous().invalidate(k))),
            new Inner("invalidateAll(keys)", (c, k) -> done(() -> c.synchronous().invalidateAll(List.of(k)))),
            new Inner("invalidateAll", (c, k) -> done(() -> c.synchronous().invalidateAll())),
            new Inner("refresh", (c, k) -> ((AsyncLoadingCache<String, String>) c).synchronous().refresh(k).join()),
            new Inner("map.putIfAbsent", (c, k) -> c.synchronous().asMap().putIfAbsent(k, "b")),
            new Inner("map.replace", (c, k) -> c.synchronous().asMap().replace(k, "b")),
            new Inner("map.remove", (c, k) -> c.synchronous().asMap().remove(k)),
            new Inner("map.compute", (c, k) -> c.synchronous().asMap().compute(k, (x, old) -> "b")),
            new Inner("map.merge", (c, k) -> c.synchronous().asMap().merge(k, "b", (old, value) -> "b")),
            new Inner("async.map.compute", (c, k) -> c.asMap().compute(k,
                    (x, old) -> CompletableFuture.completedFuture("b")).join()),
            new Inner("map.size", (c, k) -> c.synchronous().asMap().containsKey(k)),
            new Inner("cleanUp", (c, k) -> done(() -> c.synchronous().cleanUp())));

    private static @Nullable Object done(Runnable call) {
        call.run();
        return null;
    }

    private record Case(Outer outer, Inner inner, boolean sameKey, boolean present) {

        @Override
        public String toString() {
            return outer.name() + " running " + inner.name() + " on " + (sameKey ? "the same key" : "another key")
                    + (present ? ", present" : ", absent");
        }
    }

    @ParameterizedTest
    @EnumSource(value = DistributionMode.class, names = {"NONE", "INVALIDATE", "UPDATE"})
    @Covers(operations = {Operation.ASYNC, Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL})
    void a_function_using_the_cache_itself_ends_where_caffeines_does(DistributionMode mode) throws Exception {
        ExecutorService runners = Executors.newFixedThreadPool(4 * Runtime.getRuntime().availableProcessors());
        Map<Case, Future<List<String>>> running = new java.util.LinkedHashMap<>();
        for (Outer outer : OUTER) {
            for (Inner inner : INNER) {
                for (boolean sameKey : new boolean[]{true, false}) {
                    for (boolean present : new boolean[]{true, false}) {
                        Case one = new Case(outer, inner, sameKey, present);
                        running.put(one, runners.submit(() -> List.of(run(one, plain()), run(one, distributed(mode)))));
                    }
                }
            }
        }
        List<String> wrong = new ArrayList<>();
        Map<String, Integer> outcomes = new TreeMap<>();
        for (Map.Entry<Case, Future<List<String>>> one : running.entrySet()) {
            String plain = one.getValue().get().get(0);
            String distributed = one.getValue().get().get(1);
            outcomes.merge(plain.startsWith(HANGS) ? "Caffeine hangs" : plain.startsWith("fails") ? "Caffeine fails"
                    : "Caffeine answers", 1, Integer::sum);
            if (distributed.startsWith(HANGS) ? !plain.startsWith(HANGS) && !waitsForItself(one.getKey())
                    : plain.startsWith("answers") && !plain.equals(distributed)
                    && !documented(one.getKey(), plain, distributed)) {
                wrong.add(one.getKey() + ": Caffeine " + plain + ", here " + distributed);
            }
        }
        runners.shutdownNow();
        System.out.println("REENTRANT " + mode + ": " + running.size() + " cases, " + outcomes + ", " + wrong.size()
                + " differing");
        wrong.forEach(one -> System.out.println("REENTRANT   " + one));
        assertThat(wrong).isEmpty();
    }

    // where the answers differ as documented; what the call inside answers does not, but for the two first
    private static boolean documented(Case one, String plain, String distributed) {
        String outer = one.outer().name();
        String inner = one.inner().name();
        String inside = plain.substring(plain.indexOf(", inside "));
        if (inner.equals("invalidateAll") && (outer.contains("map.compute") || outer.equals("map.merge"))) {
            // the clear lock refuses it inside an atomic operation, as it would wait for that one
            return distributed.equals("fails with IllegalStateException, inside fails with IllegalStateException");
        }
        if (outer.startsWith("async.put") && inner.equals("refresh") && one.sameKey()) {
            // the put's write still on its way, a refresh finds it running and joins it
            return distributed.equals("answers null, inside a");
        }
        if (!distributed.endsWith(inside) || !(one.sameKey() || inner.equals("invalidateAll"))) {
            return false;
        }
        String answered = distributed.substring(0, distributed.length() - inside.length());
        if (outer.endsWith("loader)") || outer.equals("loading.get")) {
            // a load gives way to a value written while it loads
            return answered.equals(outer.contains("getAll") ? "answers {k=b}" : "answers b");
        }
        if (outer.equals("refresh")) {
            // a refresh does as well, to a removal too
            return answered.equals("answers b") || answered.equals("answers null");
        }
        // a function deciding on a value removed meanwhile decides again
        return outer.equals("map.computeIfPresent") && answered.equals("answers null");
    }

    // the function waits for the load it runs in, through a future the cache cannot tell is waited for: as in Caffeine
    // with get, whose computeIfAbsent refuses it
    private static boolean waitsForItself(Case one) {
        return one.outer().name().equals("map.computeIfAbsent") && one.sameKey() && !one.present()
                && List.of("async.get(loader)", "refresh").contains(one.inner().name());
    }

    private static Subject plain() {
        AtomicReference<Runnable> loading = new AtomicReference<>(() -> {
        });
        AtomicReference<Runnable> listening = new AtomicReference<>(() -> {
        });
        return new Subject(Caffeine.newBuilder().removalListener((key, value, cause) -> listening.get().run())
                .buildAsync(loader(loading)), loading, listening);
    }

    private static Subject distributed(DistributionMode mode) {
        InMemoryDatabase database = new InMemoryDatabase();
        AtomicReference<Runnable> loading = new AtomicReference<>(() -> {
        });
        AtomicReference<Runnable> listening = new AtomicReference<>(() -> {
        });
        return new Subject(DistributedCaffeine
                .newBuilder(InternalCoreTest.<String, String>offered(settings -> database.openStore("cache")))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)))
                .withCaffeine(caffeine -> caffeine.removalListener((key, value, cause) -> listening.get().run()))
                .withDistributionMode(mode)
                .buildAsync(loader(loading)), loading, listening);
    }

    private static CacheLoader<String, String> loader(AtomicReference<Runnable> loading) {
        return key -> {
            // once: a load the function itself starts runs none
            loading.getAndSet(() -> {
            }).run();
            return "l";
        };
    }

    // what the call and the one inside it answer
    private static String run(Case one, Subject subject) {
        if (one.present()) {
            subject.cache().synchronous().putAll(Map.of(KEY, "i", OTHER, "i"));
        }
        AtomicReference<String> inside = new AtomicReference<>("not run");
        CompletableFuture<Void> heard = new CompletableFuture<>();
        AtomicInteger runs = new AtomicInteger();
        Function<Thread, String> where = thread -> {
            for (StackTraceElement element : thread.getStackTrace()) {
                if (element.getClassName().startsWith("io.github.oberhoff")) {
                    return " at " + element;
                }
            }
            return "";
        };
        Runnable inner = () -> {
            if (runs.getAndIncrement() > 0) {
                return; // a listener hears of what the call inside did as well
            }
            try {
                inside.set(String.valueOf(one.inner().call().apply(subject.cache(), one.sameKey() ? KEY : OTHER)));
            } catch (RuntimeException | Error e) {
                inside.set(failure(e));
                throw e;
            } finally {
                heard.complete(null);
            }
        };
        CompletableFuture<String> outcome = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            String answer;
            try {
                answer = "answers " + one.outer().call().apply(subject, inner);
                if (one.outer().listening() && one.present()) {
                    heard.get(ENDS_WITHIN_SECONDS, TimeUnit.SECONDS);
                }
            } catch (TimeoutException e) {
                answer = HANGS + " in the listener";
            } catch (InterruptedException | ExecutionException | RuntimeException | Error e) {
                answer = failure(e);
            }
            outcome.complete(answer + ", inside " + inside.get());
        }, "reentrant");
        thread.setDaemon(true);
        thread.start();
        try {
            return outcome.get(2 * ENDS_WITHIN_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            return HANGS + where.apply(thread);
        } catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException(e);
        } finally {
            if (subject.cache() instanceof AutoCloseable closeable) {
                CompletableFuture.runAsync(() -> {
                    try {
                        closeable.close();
                    } catch (Exception e) {
                        // the case is over
                    }
                });
            }
        }
    }

    private static String failure(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return "fails with " + cause.getClass().getSimpleName();
    }
}
