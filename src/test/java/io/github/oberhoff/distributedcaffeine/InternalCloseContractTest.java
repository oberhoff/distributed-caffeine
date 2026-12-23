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
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code close()}'s contract, found by reflection rather than listed: every public method of every cache type and of
 * everything it hands out (maps, views, iterators and entries taken before the close, the policy and its views, the
 * distributed policy, its store and the store's views) throws {@link IllegalStateException} once the cache is closed,
 * except the reads named in {@link #ANSWERING_AFTER_CLOSE}, each with its reason. A method added later is checked
 * without a test changed; the hand-written lists of {@code InternalCoreTest} and {@code InternalAsyncTest} missed the
 * iterators (found by the mutation sweep, 2026-12-21).
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
class InternalCloseContractTest {

    // the methods that answer after close, by the interface declaring them, each with its reason
    private static final Map<String, String> ANSWERING_AFTER_CLOSE = Map.ofEntries(
            Map.entry("Cache.stats()", "a metric, read after close by metrics registries"),
            Map.entry("Cache.estimatedSize()", "a metric"),
            Map.entry("DistributedCache.stats()", "as Cache's"),
            Map.entry("DistributedCache.estimatedSize()", "as Cache's"),
            Map.entry("Cache.policy()", "hands out the policy, whose isRecordingStats() metrics read"),
            Map.entry("Policy.isRecordingStats()", "a metric"),
            Map.entry("DistributedCache.distributedPolicy()", "hands out synchronizationState(), CLOSED"),
            Map.entry("DistributedAsyncCache.distributedPolicy()", "as the synchronous cache's"),
            Map.entry("DistributedCache.distributedStats()", "a metric"),
            Map.entry("DistributedPolicy.synchronizationState()", "tells CLOSED"),
            Map.entry("AsyncCache.synchronous()", "hands out the synchronous view, whose metrics answer"),
            Map.entry("DistributedAsyncCache.synchronous()", "as AsyncCache's"),
            Map.entry("DistributedAsyncLoadingCache.synchronous()", "as AsyncCache's"),
            Map.entry("AsyncLoadingCache.synchronous()", "as AsyncCache's"),
            Map.entry("DistributedCache.close()", "closing again does nothing"),
            Map.entry("DistributedAsyncCache.close()", "as the synchronous cache's"),
            Map.entry("AutoCloseable.close()", "as the cache's"),
            Map.entry("Entry.getKey()", "an entry handed out before the close is a snapshot"),
            Map.entry("Entry.getValue()", "as getKey()"));

    // what a surface may hand out: followed through every method without arguments returning one of these
    private static final List<Class<?>> SURFACES = List.of(Cache.class, AsyncCache.class, Map.class,
            Collection.class, Iterator.class, Map.Entry.class, Policy.class, Policy.Eviction.class,
            Policy.FixedExpiration.class, Policy.VarExpiration.class, Policy.FixedRefresh.class,
            DistributedPolicy.class, DistributedPolicy.Store.class, DistributedPolicy.FixedExpiry.class,
            DistributedPolicy.VariableExpiry.class, DistributedPolicy.MaximumSize.class);

    // a mark of the store, taken before any close, for invalidateAllBeforeMark
    private static DistributedPolicy.@Nullable Mark MARK;

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
    }

    private DistributedCaffeine<String, String> builder(
            Configurer<StoreConfigurer<String, String>> store, Configurer<CaffeineConfigurer<String, String>> caffeine) {
        Adapter<String, String> adapter = settings -> database.openStore("cache");
        return DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(configurer -> store.apply(configurer.withPollInterval(Duration.ofMillis(10))
                        .withMaximumSize(1_000)))
                .withCaffeine(caffeine);
    }

    // every cache type, configured so that each policy view and each store view is handed out by one of them
    private Map<String, Object> caches() {
        Configurer<StoreConfigurer<String, String>> fixedStore = store -> store.expireEverywhereAfterWrite(
                Duration.ofHours(1));
        Configurer<CaffeineConfigurer<String, String>> fixed = caffeine -> caffeine.maximumSize(100)
                .expireAfterAccess(Duration.ofMinutes(10)).refreshAfterWrite(Duration.ofMinutes(1));
        Configurer<StoreConfigurer<String, String>> variableStore = store -> store.expireEverywhereAfter(
                DistributedExpiry.creating((key, value) -> Duration.ofHours(1)));
        Configurer<CaffeineConfigurer<String, String>> variable = caffeine -> caffeine
                .expireAfter(Expiry.writing((String key, String value) -> Duration.ofMinutes(5)));
        Map<String, Object> caches = new LinkedHashMap<>();
        caches.put("loading", track(builder(fixedStore, fixed).build(key -> "loaded")));
        caches.put("async loading", track(builder(fixedStore, fixed).buildAsync(key -> "loaded")));
        caches.put("plain", track(builder(variableStore, variable).build()));
        caches.put("async plain", track(builder(store -> store.expireStoreOnlyAfterWrite(Duration.ofHours(1)), caffeine -> caffeine.maximumWeight(1_000).weigher((key, value) -> 1))
                .buildAsync()));
        return caches;
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    // a surface: what hands it out, the interface it was handed out as, and the object
    private record Surface(String role, Class<?> type, Object target) {
    }

    @Test
    @Covers(operations = Operation.READ)
    void every_method_of_a_closed_cache_and_of_what_it_handed_out_throws_but_the_named_reads() throws Exception {
        List<String> answering = new ArrayList<>();
        List<String> unarguable = new ArrayList<>();
        int checked = 0;
        for (Map.Entry<String, Object> cache : caches().entrySet()) {
            Object target = cache.getValue();
            put(target);
            MARK = store(target).mark();
            List<Surface> surfaces = surfaces(new Surface(cache.getKey(), rootType(target), target));
            ((AutoCloseable) target).close();
            for (Surface surface : surfaces) {
                for (Method method : surface.type().getMethods()) {
                    if (Modifier.isStatic(method.getModifiers()) || method.isSynthetic()) {
                        continue;
                    }
                    String name = method.getDeclaringClass().getSimpleName() + "." + method.getName()
                            + Arrays.stream(method.getParameterTypes()).map(Class::getSimpleName)
                            .collect(Collectors.joining(", ", "(", ")"));
                    // handing out a view is no operation: what it hands out is checked itself, taken before the close
                    if (ANSWERING_AFTER_CLOSE.containsKey(name) || isObjectMethod(method)
                            || (method.getParameterCount() == 0 && handedOutType(method) != null)) {
                        continue;
                    }
                    @Nullable Object[] arguments = arguments(method, surface);
                    if (arguments == null) {
                        unarguable.add(surface.role() + " " + name);
                        continue;
                    }
                    checked++;
                    Throwable thrown = invoked(surface.target(), method, arguments);
                    if (!(thrown instanceof IllegalStateException
                            || (thrown instanceof UnsupportedOperationException && method.getName().startsWith("add")))) {
                        answering.add(surface.role() + " " + name + ": "
                                + (thrown == null ? "answered" : thrown.getClass().getSimpleName()));
                    }
                }
            }
        }

        assertThat(unarguable).as("methods with an argument type not provided").isEmpty();
        assertThat(checked).as("methods checked").isGreaterThan(300);
        assertThat(answering).as("answering after close, not named").isEmpty();
    }

    // an entry to iterate and to hand out; through the synchronous view for an asynchronous cache
    @SuppressWarnings("unchecked")
    private static void put(Object cache) {
        if (cache instanceof DistributedAsyncCache<?, ?> async) {
            ((DistributedAsyncCache<String, String>) async).synchronous().put("k", "v");
        } else {
            ((DistributedCache<String, String>) cache).put("k", "v");
        }
    }

    @SuppressWarnings("unchecked")
    private static DistributedPolicy.Store<String, String> store(Object cache) {
        DistributedPolicy<?, ?> policy = cache instanceof DistributedAsyncCache<?, ?> async ? async.distributedPolicy()
                : ((DistributedCache<?, ?>) cache).distributedPolicy();
        return (DistributedPolicy.Store<String, String>) policy.store();
    }

    private static Class<?> rootType(Object cache) {
        return Arrays.stream(new Class<?>[] {DistributedAsyncLoadingCache.class, DistributedAsyncCache.class,
                DistributedLoadingCache.class, DistributedCache.class}).filter(type -> type.isInstance(cache))
                .findFirst().orElseThrow();
    }

    // the surface and everything handed out from it through methods without arguments, before the close; an
    // iterator's next() gives the entry of an entry set
    private static List<Surface> surfaces(Surface root) throws Exception {
        List<Surface> found = new ArrayList<>();
        List<Surface> pending = new ArrayList<>(List.of(root));
        while (!pending.isEmpty()) {
            Surface surface = pending.remove(0);
            found.add(surface);
            if (found.size() > 200) {
                throw new AssertionError("surfaces without end: " + found);
            }
            for (Method method : surface.type().getMethods()) {
                if (method.getParameterCount() != 0 || Modifier.isStatic(method.getModifiers())) {
                    continue;
                }
                Class<?> handedOut = handedOutType(method);
                boolean entry = method.getName().equals("next") && surface.role().endsWith("entrySet().iterator()");
                if ((handedOut == null && !entry) || (method.getName().equals("synchronous") && depth(surface) > 0)) {
                    continue;
                }
                if (entry && !((Iterator<?>) surface.target()).hasNext()) {
                    continue;
                }
                Object result = method.invoke(surface.target());
                if (result instanceof Optional<?> optional) {
                    result = optional.orElse(null);
                }
                // what this library hands out, not the JDK's snapshots (a policy's oldest(), an unmodifiable map)
                if (result != null && result.getClass().getName().startsWith("io.github.oberhoff")
                        && found.stream().noneMatch(seen -> sameObject(seen.target(), surface.target())
                        && seen.role().equals(surface.role() + "." + method.getName() + "()"))) {
                    pending.add(new Surface(surface.role() + "." + method.getName() + "()",
                            entry ? Map.Entry.class : handedOut, result));
                }
            }
        }
        return found;
    }

    private static int depth(Surface surface) {
        return (int) surface.role().chars().filter(character -> character == '.').count();
    }

    // the interface a method hands out, if one of SURFACES (an Optional's content too), else null
    private static @Nullable Class<?> handedOutType(Method method) {
        Class<?> returned = method.getReturnType();
        if (returned == Optional.class && method.getGenericReturnType() instanceof ParameterizedType parameterized) {
            Type content = parameterized.getActualTypeArguments()[0];
            returned = content instanceof ParameterizedType inner ? (Class<?>) inner.getRawType()
                    : content instanceof Class<?> plain ? plain : Object.class;
        }
        Class<?> type = returned;
        return SURFACES.stream().anyMatch(surface -> surface.isAssignableFrom(type)) ? type : null;
    }

    private static boolean isObjectMethod(Method method) {
        return switch (method.getName()) {
            case "equals", "hashCode", "toString" -> method.getParameterCount() == (method.getName()
                    .equals("equals") ? 1 : 0);
            default -> false;
        };
    }

    // the exception the call threw, its lazy result (a stream, a spliterator) consumed first; null if it answered
    private static @Nullable Throwable invoked(Object target, Method method, @Nullable Object[] arguments) {
        try {
            Object result = method.invoke(target, arguments);
            if (result instanceof Stream<?> stream) {
                stream.forEach(element -> { });
            } else if (result instanceof Spliterator<?> spliterator) {
                spliterator.tryAdvance(element -> { });
            } else if (result instanceof CompletableFuture<?> future) {
                future.join();
            }
            return null;
        } catch (InvocationTargetException e) {
            return e.getCause();
        } catch (RuntimeException | IllegalAccessException e) {
            return e instanceof java.util.concurrent.CompletionException ? e.getCause() : e;
        }
    }

    // a value of the surface's cache: a future for the asynchronous map and its views
    private static Object value(Surface surface) {
        boolean asynchronous = surface.role().startsWith("async") && !surface.role().contains("synchronous()");
        return asynchronous ? CompletableFuture.completedFuture("v") : "v";
    }

    // what a surface's elements are: entries of an entry set, values of a values view, else keys
    private static Object element(Surface surface) {
        if (surface.role().endsWith("next()")) {
            return value(surface); // an entry's setValue
        }
        if (surface.role().contains("entrySet()")) {
            return Map.entry("k", value(surface));
        }
        return surface.role().endsWith("values()") ? value(surface) : "k";
    }

    // an argument for every parameter, or null where a type has none here: an Object is an element first, a value
    // after (a map's put(key, value)), and collections hold elements, maps values
    private static @Nullable Object @Nullable [] arguments(Method method, Surface surface) {
        Class<?>[] types = method.getParameterTypes();
        Object[] arguments = new Object[types.length];
        for (int i = 0; i < types.length; i++) {
            Object argument = types[i] == Object.class ? (i == 0 ? element(surface) : value(surface))
                    : types[i] == Map.class ? Map.of("k", value(surface))
                    : types[i] == Set.class ? Set.of(element(surface))
                    : types[i] == Collection.class || types[i] == List.class || types[i] == Iterable.class
                    ? List.of(element(surface)) : argument(types[i]);
            if (argument == null) {
                return null;
            }
            arguments[i] = argument;
        }
        return arguments;
    }

    private static @Nullable Object argument(Class<?> type) {
        if (type == Object.class || type == String.class) {
            return "k";
        }
        if (type == long.class) {
            return 1L;
        }
        if (type == int.class) {
            return 1;
        }
        if (type == boolean.class) {
            return false;
        }
        Map<Class<?>, Object> provided = new LinkedHashMap<>();
        provided.put(TimeUnit.class, TimeUnit.SECONDS);
        provided.put(Duration.class, Duration.ofMinutes(1));
        provided.put(Set.class, Set.of("k"));
        provided.put(List.class, List.of("k"));
        provided.put(Collection.class, List.of("k"));
        provided.put(Iterable.class, List.of("k"));
        provided.put(Map.class, Map.of("k", "v"));
        provided.put(CompletableFuture.class, CompletableFuture.completedFuture("v"));
        provided.put(Function.class, (Function<Object, Object>) key -> "v");
        provided.put(java.util.function.BiFunction.class,
                (java.util.function.BiFunction<Object, Object, Object>) (first, second) -> second);
        provided.put(java.util.function.Predicate.class, (java.util.function.Predicate<Object>) element -> true);
        provided.put(java.util.function.Consumer.class, (java.util.function.Consumer<Object>) element -> { });
        provided.put(java.util.function.BiConsumer.class,
                (java.util.function.BiConsumer<Object, Object>) (first, second) -> { });
        provided.put(java.util.function.IntFunction.class, (java.util.function.IntFunction<Object[]>) Object[]::new);
        provided.put(Object[].class, new Object[0]);
        provided.put(java.util.concurrent.Executor.class, (java.util.concurrent.Executor) Runnable::run);
        provided.put(DistributedPolicy.Mark.class, MARK);
        return provided.get(type);
    }

    // one object, not an equal one: two views of one cache compare equal by their content
    @SuppressWarnings("ReferenceEquality")
    private static boolean sameObject(Object first, Object second) {
        return first == second;
    }
}
