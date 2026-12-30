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

import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy.VarExpiration;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest.DelegatingStore;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What every method of the caches costs: the calls to the store it makes for a key held here, a key only the store has,
 * and a key there is nothing for, compared with the table in {@code store-calls.txt}. The other tests judge answers,
 * and an additional read answers the same: one came in with a fix, noticed by nobody but a reader of the code
 * (2026-12-30). A change of the table is a decision, not a repair of this test.
 *
 * @author Andreas Oberhoff
 */
@Covers(operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.WRITE,
        Operation.ATOMIC, Operation.INVALIDATE, Operation.ASYNC})
@Timeout(120)
@SuppressWarnings("resource") // the caches are closed by the case that opened them
class InternalStoreCallsTest {

    private static final Duration LONG = Duration.ofHours(1);
    private static final String KEY = "k";
    private static final String SECOND = "k2";
    private static final List<String> BOTH = List.of(KEY, SECOND);
    private static final String VALUE = "v";
    private static final String OTHER = "other";

    // the columns of the table
    private enum State {
        HELD, STORED, ABSENT
    }

    // the sections of the table
    enum Configuration {
        // the defaults: a maximum age everywhere, distribution
        DEFAULT,
        // the maximum age for the store only, where the atomic methods do not decide on a copy held
        STORE_ONLY,
        // an absence is remembered, as it is in the last column
        NEGATIVE_CACHING,
        // the changes bring the values
        UPDATE,
        // no distribution
        NONE;

        private DistributedCaffeine<String, String> applied(DistributedCaffeine<String, String> builder) {
            return switch (this) {
                case DEFAULT -> builder.withStore(store -> store.expireEverywhereAfterWrite(LONG));
                case STORE_ONLY -> builder.withStore(store -> store.expireStoreOnlyAfterWrite(LONG));
                case NEGATIVE_CACHING -> builder.withStore(store -> store.expireEverywhereAfterWrite(LONG))
                        .withNegativeCaching(LONG);
                case UPDATE -> builder.withDistributionMode(DistributionMode.UPDATE)
                        .withStore(store -> store.expireEverywhereAfterWrite(LONG));
                case NONE -> builder.withDistributionMode(DistributionMode.NONE)
                        .withStore(store -> store.expireEverywhereAfterWrite(LONG));
            };
        }
    }

    // pending: given to the methods taking a future, completed once they returned
    private record Context(DistributedAsyncLoadingCache<String, String> async, CompletableFuture<String> pending) {

        private DistributedLoadingCache<String, String> cache() {
            return async.synchronous();
        }

        private ConcurrentMap<String, String> map() {
            return cache().asMap();
        }

        private ConcurrentMap<String, CompletableFuture<String>> futures() {
            return async.asMap();
        }

        private VarExpiration<String, String> variable() {
            return cache().policy().expireVariably().orElseThrow();
        }
    }

    private static CompletableFuture<String> done(String value) {
        return CompletableFuture.completedFuture(value);
    }

    private static Map<String, String> loaded(Iterable<? extends String> keys) {
        Map<String, String> loaded = new HashMap<>();
        keys.forEach(key -> loaded.put(key, OTHER));
        return loaded;
    }

    // the name of the method, after "cache." (and "asMap()."), "async." or "store()."; a variant in brackets
    private static final Map<String, Consumer<Context>> METHODS = methods();

    @SuppressWarnings({"ResultOfMethodCallIgnored", "UndefinedEquals"}) // what the call costs is the point
    private static Map<String, Consumer<Context>> methods() {
        Map<String, Consumer<Context>> all = new LinkedHashMap<>();
        all.put("cache.getIfPresent", c -> c.cache().getIfPresent(KEY));
        all.put("cache.get [loader]", c -> c.cache().get(KEY));
        all.put("cache.get [function]", c -> c.cache().get(KEY, key -> OTHER));
        all.put("cache.getAllPresent [2 keys]", c -> c.cache().getAllPresent(BOTH));
        all.put("cache.getAll [loader, 2 keys]", c -> c.cache().getAll(BOTH));
        all.put("cache.getAll [function, 2 keys]", c -> c.cache().getAll(BOTH, InternalStoreCallsTest::loaded));
        all.put("cache.put", c -> c.cache().put(KEY, OTHER));
        all.put("cache.put [equal value]", c -> c.cache().put(KEY, VALUE));
        all.put("cache.putAll [2 keys]", c -> c.cache().putAll(Map.of(KEY, OTHER, SECOND, OTHER)));
        all.put("cache.invalidate", c -> c.cache().invalidate(KEY));
        all.put("cache.invalidateAll [2 keys]", c -> c.cache().invalidateAll(BOTH));
        all.put("cache.invalidateAll", c -> c.cache().invalidateAll());
        all.put("cache.refresh", c -> c.cache().refresh(KEY).join());
        all.put("cache.refreshAll [2 keys]", c -> c.cache().refreshAll(BOTH).join());
        all.put("cache.stats", c -> c.cache().stats());
        all.put("cache.cleanUp", c -> c.cache().cleanUp());

        all.put("asMap().get", c -> c.map().get(KEY));
        all.put("asMap().getOrDefault", c -> c.map().getOrDefault(KEY, OTHER));
        all.put("asMap().containsKey", c -> c.map().containsKey(KEY));
        all.put("asMap().containsValue", c -> c.map().containsValue(VALUE));
        all.put("asMap().size", c -> c.map().size());
        all.put("asMap().isEmpty", c -> c.map().isEmpty());
        all.put("asMap().forEach", c -> c.map().forEach((key, value) -> {
        }));
        all.put("asMap().put", c -> c.map().put(KEY, OTHER));
        all.put("asMap().put [equal value]", c -> c.map().put(KEY, VALUE));
        all.put("asMap().putAll [2 keys]", c -> c.map().putAll(Map.of(KEY, OTHER, SECOND, OTHER)));
        all.put("asMap().putIfAbsent", c -> c.map().putIfAbsent(KEY, OTHER));
        all.put("asMap().computeIfAbsent", c -> c.map().computeIfAbsent(KEY, key -> OTHER));
        all.put("asMap().computeIfAbsent [to nothing]", c -> c.map().computeIfAbsent(KEY, key -> null));
        all.put("asMap().computeIfPresent", c -> c.map().computeIfPresent(KEY, (key, value) -> OTHER));
        all.put("asMap().computeIfPresent [same]", c -> c.map().computeIfPresent(KEY, (key, value) -> value));
        all.put("asMap().computeIfPresent [to nothing]", c -> c.map().computeIfPresent(KEY, (key, value) -> null));
        all.put("asMap().compute", c -> c.map().compute(KEY, (key, value) -> OTHER));
        all.put("asMap().compute [same]", c -> c.map().compute(KEY, (key, value) -> value));
        all.put("asMap().compute [to nothing]", c -> c.map().compute(KEY, (key, value) -> null));
        all.put("asMap().merge", c -> c.map().merge(KEY, OTHER, String::concat));
        all.put("asMap().merge [to nothing]", c -> c.map().merge(KEY, OTHER, (value, other) -> null));
        all.put("asMap().replace", c -> c.map().replace(KEY, OTHER));
        all.put("asMap().replace [old matches]", c -> c.map().replace(KEY, VALUE, OTHER));
        all.put("asMap().replace [old differs]", c -> c.map().replace(KEY, "x", OTHER));
        all.put("asMap().replaceAll", c -> c.map().replaceAll((key, value) -> OTHER));
        all.put("asMap().remove", c -> c.map().remove(KEY));
        all.put("asMap().remove [value matches]", c -> c.map().remove(KEY, VALUE));
        all.put("asMap().remove [value differs]", c -> c.map().remove(KEY, "x"));
        all.put("asMap().clear", c -> c.map().clear());
        all.put("asMap().keySet [remove]", c -> {
            Set<String> keys = c.map().keySet();
            keys.remove(KEY);
        });
        all.put("asMap().values [remove]", c -> c.map().values().remove(VALUE));
        all.put("asMap().values [removeIf]", c -> c.map().values().removeIf(VALUE::equals));
        all.put("asMap().entrySet [remove]", c -> c.map().entrySet().remove(Map.entry(KEY, VALUE)));
        all.put("asMap().entrySet [setValue]", c -> c.map().entrySet().forEach(entry -> entry.setValue(OTHER)));

        all.put("async.getIfPresent", c -> joined(c.async().getIfPresent(KEY)));
        all.put("async.get [loader]", c -> joined(c.async().get(KEY)));
        all.put("async.get [function]", c -> joined(c.async().get(KEY, key -> OTHER)));
        all.put("async.get [future]", c -> joined(c.async().get(KEY, (key, executor) -> done(OTHER))));
        all.put("async.getAll [loader, 2 keys]", c -> joined(c.async().getAll(BOTH)));
        all.put("async.getAll [function, 2 keys]", c -> joined(c.async().getAll(BOTH,
                InternalStoreCallsTest::loaded)));
        all.put("async.put [completed]", c -> c.async().put(KEY, done(OTHER)));
        all.put("async.put [pending]", c -> c.async().put(KEY, c.pending()));
        all.put("async.asMap().get", c -> joined(c.futures().get(KEY)));
        all.put("async.asMap().getOrDefault", c -> joined(c.futures().getOrDefault(KEY, done(OTHER))));
        all.put("async.asMap().containsKey", c -> c.futures().containsKey(KEY));
        all.put("async.asMap().put [completed]", c -> joined(c.futures().put(KEY, done(OTHER))));
        all.put("async.asMap().put [pending]", c -> joined(c.futures().put(KEY, c.pending())));
        all.put("async.asMap().putAll [pending]", c -> {
            Map<String, CompletableFuture<String>> given = Map.of(KEY, c.pending());
            c.futures().putAll(given);
        });
        all.put("async.asMap().putIfAbsent [completed]", c -> joined(c.futures().putIfAbsent(KEY, done(OTHER))));
        all.put("async.asMap().putIfAbsent [pending]", c -> joined(c.futures().putIfAbsent(KEY, c.pending())));
        all.put("async.asMap().computeIfAbsent", c -> joined(c.futures().computeIfAbsent(KEY, key -> done(OTHER))));
        all.put("async.asMap().computeIfPresent", c -> joined(c.futures().computeIfPresent(KEY,
                (key, value) -> done(OTHER))));
        all.put("async.asMap().compute", c -> joined(c.futures().compute(KEY, (key, value) -> done(OTHER))));
        all.put("async.asMap().compute [later]", c -> joined(c.futures().compute(KEY,
                (key, value) -> CompletableFuture.supplyAsync(() -> OTHER,
                        CompletableFuture.delayedExecutor(20, TimeUnit.MILLISECONDS)))));
        all.put("async.asMap().compute [same]", c -> joined(c.futures().compute(KEY, (key, value) -> value)));
        all.put("async.asMap().compute [to nothing]", c -> joined(c.futures().compute(KEY, (key, value) -> null)));
        all.put("async.asMap().merge", c -> joined(c.futures().merge(KEY, done(OTHER),
                (value, other) -> done(OTHER))));
        all.put("async.asMap().replace [completed]", c -> joined(c.futures().replace(KEY, done(OTHER))));
        all.put("async.asMap().replace [pending]", c -> joined(c.futures().replace(KEY, c.pending())));
        all.put("async.asMap().replace [old matches]", c -> c.futures().replace(KEY, done(VALUE), done(OTHER)));
        all.put("async.asMap().replace [old matches, pending]",
                c -> c.futures().replace(KEY, done(VALUE), c.pending()));
        all.put("async.asMap().remove", c -> joined(c.futures().remove(KEY)));
        all.put("async.asMap().remove [value matches]", c -> c.futures().remove(KEY, done(VALUE)));

        all.put("async.asMap().containsValue", c -> c.futures().containsValue(done(VALUE)));
        all.put("async.asMap().size", c -> c.futures().size());
        all.put("async.asMap().isEmpty", c -> c.futures().isEmpty());
        all.put("async.asMap().forEach", c -> c.futures().forEach((key, value) -> joined(value)));
        all.put("async.asMap().replaceAll", c -> c.futures().replaceAll((key, value) -> done(OTHER)));
        all.put("async.asMap().clear", c -> c.futures().clear());
        all.put("async.asMap().keySet [remove]", c -> {
            Set<String> keys = c.futures().keySet();
            keys.remove(KEY);
        });
        all.put("async.asMap().values [removeIf]", c -> c.futures().values().removeIf(CompletableFuture::isDone));
        all.put("async.asMap().entrySet [removeIf]",
                c -> c.futures().entrySet().removeIf(entry -> entry.getKey().equals(KEY)));
        all.put("async.asMap().entrySet [setValue]",
                c -> c.futures().entrySet().forEach(entry -> entry.setValue(done(OTHER))));

        // on a cache with a local expiry of its own per entry, which offers them
        all.put("expireVariably().put", c -> c.variable().put(KEY, OTHER, LONG));
        all.put("expireVariably().putIfAbsent", c -> c.variable().putIfAbsent(KEY, OTHER, LONG));
        all.put("expireVariably().compute", c -> c.variable().compute(KEY, (key, value) -> OTHER, LONG));
        all.put("expireVariably().compute [to nothing]",
                c -> c.variable().compute(KEY, (key, value) -> null, LONG));
        all.put("expireVariably().setExpiresAfter", c -> c.variable().setExpiresAfter(KEY, LONG));

        all.put("store().mark", c -> c.cache().distributedPolicy().store().mark());
        all.put("store().invalidateAllBeforeMark", c -> {
            DistributedPolicy.Store<String, String> store = c.cache().distributedPolicy().store();
            store.invalidateAllBeforeMark(store.mark());
        });
        all.put("store().invalidateAllOlderThan",
                c -> c.cache().distributedPolicy().store().invalidateAllOlderThan(Duration.ZERO));
        all.put("store().get", c -> c.cache().distributedPolicy().store().get(KEY));
        all.put("store().getAll [2 keys]", c -> c.cache().distributedPolicy().store().getAll(BOTH));
        all.put("store().entries", c -> {
            try (Stream<?> entries = c.cache().distributedPolicy().store().entries()) {
                assertThat(entries.count()).isLessThanOrEqualTo(2);
            }
        });
        all.put("store().estimatedSizeNow", c -> c.cache().distributedPolicy().store().estimatedSizeNow());
        return all;
    }

    private static void joined(@Nullable CompletableFuture<?> future) {
        if (future != null) {
            future.join();
        }
    }

    // the calls for the test's keys, in their order, by a letter: Read, Versions read, Write, Touch; with
    // the number of keys where more than one. And of any key: Invalidate all, Scan, Count, the store's time (Now)
    private static final class Counting extends DelegatingStore {

        private final List<String> calls;
        private final Set<String> hashes;

        private Counting(Store store, List<String> calls, Set<String> hashes) {
            super(store);
            this.calls = calls;
            this.hashes = hashes;
        }

        private void count(String call, Collection<String> of) {
            long keys = of.stream().filter(hashes::contains).count();
            if (keys > 0) {
                calls.add(keys == 1 ? call : call + keys);
            }
        }

        @Override
        public Map<String, Row> read(Collection<String> of, Duration maxAge) {
            count("R", of);
            return super.read(of, maxAge);
        }

        @Override
        public VersionsResult readVersions(Collection<String> of, Duration maxAge) {
            count("V", of);
            return super.readVersions(of, maxAge);
        }

        @Override
        public WriteResult write(Collection<Write> writes) {
            List<String> of = writes.stream().map(Write::hash).toList();
            if (of.contains(Store.CONTROL_HASH)) {
                calls.add("I");
            }
            count("W", of);
            return super.write(writes);
        }

        @Override
        public int touch(Collection<Touch> touches) {
            count("T", touches.stream().map(Touch::hash).toList());
            return super.touch(touches);
        }

        @Override
        public WriteResult writeControl(Write control, Instant before) {
            calls.add("I");
            return super.writeControl(control, before);
        }

        @Override
        public Instant time() {
            calls.add("N");
            return super.time();
        }

        @Override
        public ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
            calls.add("S");
            return super.scan(after, limit, maxAge);
        }

        @Override
        public long countValues(Duration maxAge) {
            calls.add("C");
            return super.countValues(maxAge);
        }
    }

    private static DistributedAsyncLoadingCache<String, String> open(InMemoryDatabase database,
                                                                     Configuration configuration, boolean variable,
                                                                     List<String> calls, Set<String> hashes) {
        CacheLoader<String, String> loader = new CacheLoader<>() {
            @Override
            public String load(String key) {
                return OTHER;
            }

            @Override
            public Map<String, String> loadAll(Set<? extends String> keys) {
                return loaded(keys);
            }
        };
        Adapter<String, String> adapter = settings -> new Counting(database.openStore("cache"), calls, hashes);
        return configuration.applied(DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                        .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                                .withValueSerializer(StringSerializer.ofString())))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10)))
                .withCaffeine(caffeine -> variable
                        ? caffeine.expireAfter(Expiry.writing((String key, String value) -> LONG)) : caffeine)
                .buildAsync((AsyncCacheLoader<String, String>) loader);
    }

    // the calls until the method returned, and after a ">" those once the future it was given completed
    private static String calls(Configuration configuration, State state, String name,
                                Consumer<Context> method) {
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.JDBC);
        boolean variable = name.startsWith("expireVariably()");
        List<String> calls = Collections.synchronizedList(new ArrayList<>());
        Set<String> hashes = ConcurrentHashMap.newKeySet();
        try (DistributedAsyncLoadingCache<String, String> other = open(database, configuration, variable,
                new ArrayList<>(), Set.of());
             DistributedAsyncLoadingCache<String, String> cache = open(database, configuration, variable,
                     calls, hashes)) {
            InternalCore<String, String> core = InternalAsyncTest.core(cache);
            BOTH.forEach(key -> hashes.add(core.hashOf(key)));
            if (state != State.ABSENT) {
                (state == State.HELD ? cache : other).synchronous().putAll(Map.of(KEY, VALUE, SECOND, VALUE));
            }
            if (state == State.ABSENT && configuration == Configuration.NEGATIVE_CACHING) {
                cache.synchronous().getAllPresent(BOTH);
            }
            settle(core, false);
            calls.clear();
            Context context = new Context(cache, new CompletableFuture<>());
            method.accept(context);
            settle(core, name.contains("pending"));
            if (name.contains("refreshAll")) {
                calls.sort(null); // each key by itself, at the same time
            }
            String returned = String.join(" ", calls);
            calls.clear();
            context.pending().complete(OTHER);
            settle(core, false);
            String later = String.join(" ", calls);
            return returned.isEmpty() && later.isEmpty() ? "-"
                    : (returned.isEmpty() ? "-" : returned) + (later.isEmpty() ? "" : " > " + later);
        }
    }

    // nothing left to do, but for a put whose future has not completed where the method was given one
    private static void settle(InternalCore<String, String> core, boolean pending) {
        await(() -> core.isQuiescent() && core.isUnreserved() && (pending || core.unsettledPuts() == 0));
    }

    private static String line(String method, List<String> cells) {
        return "%-48s | %-10s | %-10s | %-10s".formatted(method, cells.get(0), cells.get(1), cells.get(2))
                .stripTrailing();
    }

    // the lines of the table's section
    private static List<String> table(Configuration configuration) {
        try (InputStream table = requireNonNull(InternalStoreCallsTest.class.getResourceAsStream("/store-calls.txt"))) {
            List<String> lines = new String(table.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
            return lines.stream().skip(lines.indexOf("[" + configuration + "]") + 1L)
                    .takeWhile(line -> !line.startsWith("[")).filter(line -> !line.isBlank()).toList();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String method(String line) {
        return line.substring(0, line.indexOf('|')).strip();
    }

    // the section of the defaults names every method, the others only those that differ from it
    private static List<String> expected(Configuration configuration) {
        Map<String, String> differing = table(configuration).stream()
                .collect(Collectors.toMap(InternalStoreCallsTest::method, Function.identity()));
        return table(Configuration.DEFAULT).stream().map(line -> differing.getOrDefault(method(line), line)).toList();
    }

    @ParameterizedTest
    @EnumSource
    void every_method_makes_the_store_calls_of_the_table(Configuration configuration) {
        List<String> actual = new ArrayList<>();
        METHODS.forEach((name, method) -> actual.add(line(name, Arrays.stream(State.values())
                .map(state -> calls(configuration, state, name, method)).toList())));
        List<String> expected = expected(configuration);
        assertThat(actual.stream().filter(line -> !expected.contains(line)).toList())
                .as("not in the table, held | stored | absent").isEmpty();
        assertThat(expected).as("a method without a test").hasSameSizeAs(actual);
    }

    // what makes no store call of its own: settings, copies of this instance, the views the methods above go through,
    // and an estimate the caches of a table share, counted in the background. policy() has local methods alone, but for
    // expireVariably()
    private static final Set<String> WITHOUT = Set.of("cache.asMap", "cache.policy", "cache.estimatedSize",
            "cache.distributedPolicy", "cache.distributedStats", "cache.close", "async.synchronous", "async.asMap",
            "async.distributedPolicy", "async.close", "asMap().equals", "asMap().hashCode", "async.asMap().equals",
            "async.asMap().hashCode", "expireVariably().getExpiresAfter", "expireVariably().oldest",
            "expireVariably().youngest", "store().estimatedSize", "store().expireEverywhereAfterWrite",
            "store().expireEverywhereVariably", "store().expireStoreOnlyAfterWrite", "store().maximumSize");

    // a new method has a line too
    @Test
    void every_method_is_in_the_table() {
        Set<String> named = METHODS.keySet().stream()
                .map(name -> name.contains(" ") ? name.substring(0, name.indexOf(' ')) : name)
                .collect(Collectors.toCollection(TreeSet::new));
        named.addAll(WITHOUT);
        assertThat(named).containsAll(names("cache.", DistributedLoadingCache.class))
                .containsAll(names("async.", DistributedAsyncLoadingCache.class))
                .containsAll(names("asMap().", ConcurrentMap.class))
                .containsAll(names("async.asMap().", ConcurrentMap.class))
                .containsAll(names("expireVariably().", VarExpiration.class))
                .containsAll(names("store().", DistributedPolicy.Store.class));
    }

    private static Set<String> names(String prefix, Class<?> type) {
        return Arrays.stream(type.getMethods()).filter(method -> !Modifier.isStatic(method.getModifiers()))
                .map(Method::getName).map(prefix::concat).collect(Collectors.toCollection(TreeSet::new));
    }
}
