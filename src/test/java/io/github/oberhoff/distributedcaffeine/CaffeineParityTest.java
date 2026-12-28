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
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Policy;
import com.github.benmanes.caffeine.cache.Ticker;
import com.github.benmanes.caffeine.cache.Weigher;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spec.Parity;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Serial;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Feature parity with Caffeine (VISION.md), differentially: the same random sequence of calls goes to a plain Caffeine
 * cache and to distributed caches built with the same settings, and after every call the results are compared (value
 * or exception type), and for a single instance also the map, the size, {@code stats()} and the removal events. Each
 * side has its own loader, whose values count its calls per key, so a load one side makes and the other does not shows
 * up as a different value.
 * <p>
 * Variants: a synchronous loading cache (with and without a bulk loader), an asynchronous one (its own methods and
 * its {@code synchronous()} view), and two instances answering for one Caffeine cache, calls going to either at
 * random, with the delivery settled in between (in both distribution modes); there only the global methods are
 * compared, since views, sizes and stats are local (documented).
 * <p>
 * The policy variants put both sides on one ticker with {@code expireAfterWrite} and {@code expireAfterAccess}, time
 * passing between the steps but never as far as an expiry, and compare after every step what the policy shows of each
 * key as well: its ages and its place in the order of either expiry. Meanwhile the cache's own background work runs
 * between and across the steps, which Caffeine has none of and which must change none of it: the echoes of its
 * writes held back until after the next call, a revalidation of every copy, and a gap.
 * <p>
 * Not compared: size eviction (Caffeine's admission is randomized, so its victims are not reproducible) and expiry
 * itself (L1 expires on Caffeine's ticker, L2 on the store's clock); the documented deviations are normalized where
 * they apply: an {@code AsyncCache.getIfPresent} future completing with {@code null} counts as Caffeine's
 * {@code null}.
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
@Covers(operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.WRITE,
        Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.ASYNC})
public class CaffeineParityTest {

    // the description of the step inducing a gap (background), which never runs with its delivery held
    private static final String GAP = "[a gap]";
    private static final String REVALIDATION = "[a revalidation of every copy]";
    private static final int STEPS = 150;
    private static final int SEEDS = Integer.getInteger("parity.seeds", 12); // more: -Dparity.seeds=100
    // "nul" loads null, "err" fails to load
    private static final List<String> KEYS = List.of("a", "b", "c", "nul", "err");
    // a key or value of another type, for the methods taking any object: answered as absent, unequal or unchanged
    // (the fresh audit, 2026-12-23: no operation handed one, and the distributed views threw where Caffeine answers)
    private static final Object FOREIGN = 7;
    private static final List<String> VALUES = List.of("v0", "v1", "v2");
    // the policy variants' expiries, longer than a run's time (STEPS steps of at most STEP_MILLIS): nothing expires.
    // Each step at least a second: Caffeine leaves an entry's time as it is if it moved by less (its EXPIRE_TOLERANCE),
    // so that shorter steps compare that optimization rather than what a call counts as
    private static final Duration WRITE_EXPIRY = Duration.ofMinutes(30);
    private static final Duration ACCESS_EXPIRY = Duration.ofMinutes(20);
    private static final int STEP_MILLIS = 3_000;
    private static final int MINIMUM_STEP_MILLIS = 1_001;

    // how the policy variants time the entries: Caffeine's fixed expiries, or a variable Expiry whose three answers
    // differ, so that each key's time left tells which of them was asked last, and when. On the fixed expiries also:
    // the store's maximum age for the store only (the copies emulate the fixed expiries, bounded only where no store
    // confirmed them), no maximum age at all (the copies expire by Caffeine's own fixed expiries, not emulated),
    // a weight bound or a size bound that nothing reaches (the eviction view, weighted or not, and its order; which entry goes is Caffeine's random
    // admission over hashes of other keys, so a bound reached would compare chance), and a refresh after write
    // shorter than a run, so that reads refresh
    enum Timing {
        NONE, PLAIN, FIXED, VARIABLE, STORE_ONLY, UNBOUNDED, SIZED, COUNTED, REFRESHING;

        // without a ticker: the store's maximum age alone (NONE), or no expiry at all (PLAIN), where Caffeine holds its
        // entries in another map (UnboundedLocalCache), whose refreshes fail where the other's skip over it
        boolean timeless() {
            return this == NONE || this == PLAIN;
        }

        boolean fixed() {
            return !timeless() && this != VARIABLE;
        }
    }

    private static final long MAXIMUM_WEIGHT = 10_000;
    private static final Weigher<String, String> WEIGHER = (key, value) -> value.length();
    private static final Duration REFRESH = Duration.ofMinutes(2);

    private static final Expiry<String, String> VARIABLE_EXPIRY = new Expiry<>() {
        @Override
        public long expireAfterCreate(String key, String value, long currentTime) {
            return Duration.ofMinutes(20).toNanos();
        }

        @Override
        public long expireAfterUpdate(String key, String value, long currentTime, long currentDuration) {
            return Duration.ofMinutes(25).toNanos();
        }

        @Override
        public long expireAfterRead(String key, String value, long currentTime, long currentDuration) {
            return Duration.ofMinutes(15).toNanos();
        }
    };

    // ---------------------------------------------------------------------------------------------------------------
    // the variants

    // the store under test: the in-memory store here, a real database in the subclasses; a fresh one per seed
    protected CacheBackend backend() {
        return CacheBackend.of(new InMemoryDatabase());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_loading_cache_behaves_as_caffeine(boolean bulkLoader) {
        for (int seed = 0; seed < SEEDS; seed++) {
            try (Pair pair = new Pair(backend(), bulkLoader, 1, DistributionMode.INVALIDATE, false)) {
                pair.run(seed, syncOperations(true), true);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void an_async_loading_cache_behaves_as_caffeine(boolean bulkLoader) {
        for (int seed = 0; seed < SEEDS; seed++) {
            try (Pair pair = new Pair(backend(), bulkLoader, 1, DistributionMode.INVALIDATE, true)) {
                List<Step> operations = new ArrayList<>(asyncOperations(true));
                operations.addAll(syncOperations(true)); // through synchronous()
                pair.run(seed, operations, true);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALIDATE", "UPDATE"})
    void two_instances_behave_as_one_caffeine_cache(String mode) {
        for (int seed = 0; seed < SEEDS; seed++) {
            try (Pair pair = new Pair(backend(), true, 2, DistributionMode.valueOf(mode), false)) {
                pair.run(seed, syncOperations(false), false);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALIDATE", "UPDATE"})
    void two_async_instances_behave_as_one_caffeine_cache(String mode) {
        for (int seed = 0; seed < SEEDS; seed++) {
            try (Pair pair = new Pair(backend(), true, 2, DistributionMode.valueOf(mode), true)) {
                List<Step> operations = new ArrayList<>(asyncOperations(false));
                operations.addAll(syncOperations(false));
                pair.run(seed, operations, false);
            }
        }
    }

    // every operation from every state, not only as often as chance draws it: of some 150 operations, a random run comes
    // to a view's retainAll about twice, mostly with too little held to tell its answer from a wrong one (the mutation
    // run, 2026-12-27: views answering false for a change they made, noticed by no test)
    // Also with a store executor running its tasks in the submitting thread, as Caffeine's executor may be: a refresh
    // failed there as a recursive update, or hung, its load run under Caffeine's lock
    @ParameterizedTest
    @CsvSource({"false, NONE, false", "true, NONE, false", "true, PLAIN, true"})
    void every_operation_behaves_as_caffeines_from_every_state(boolean async, Timing timing, boolean direct) {
        List<Step> operations = new ArrayList<>(async ? asyncOperations(true) : List.of());
        operations.addAll(syncOperations(true));
        for (int i = 0; i < operations.size(); i++) {
            try (Pair pair = new Pair(backend(), true, 1, DistributionMode.INVALIDATE, async, false, timing,
                    direct)) {
                pair.runFromEachState(i, operations.get(i));
            }
        }
    }

    // the same with the store's expiry deciding creation and update (DistributedExpiry): every put through its decision
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_cache_with_a_deciding_store_expiry_behaves_as_caffeine(boolean async) {
        for (int seed = 0; seed < SEEDS; seed++) {
            try (Pair pair = new Pair(backend(), true, 1, DistributionMode.INVALIDATE, async, true)) {
                List<Step> operations = new ArrayList<>(async ? asyncOperations(true) : List.of());
                operations.addAll(syncOperations(true));
                pair.run(seed, operations, true);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALIDATE", "UPDATE"})
    void two_instances_with_a_deciding_store_expiry_behave_as_one_caffeine_cache(String mode) {
        for (int seed = 0; seed < SEEDS; seed++) {
            try (Pair pair = new Pair(backend(), true, 2, DistributionMode.valueOf(mode), false, true)) {
                pair.run(seed, syncOperations(false), false);
            }
        }
    }

    // the policy as Caffeine's, with the cache's background work in between (found 2026-12-08: a late echo of the
    // cache's own write, applied after a later read, counted as an access of its copy and reordered the policy)
    @ParameterizedTest
    @ValueSource(strings = {"sync INVALIDATE FIXED", "sync UPDATE FIXED", "async INVALIDATE FIXED",
            "async UPDATE FIXED", "sync INVALIDATE VARIABLE", "sync UPDATE VARIABLE", "async INVALIDATE VARIABLE",
            "async UPDATE VARIABLE", "sync INVALIDATE STORE_ONLY", "async UPDATE STORE_ONLY", "sync UPDATE UNBOUNDED", "async INVALIDATE UNBOUNDED", "sync UPDATE SIZED",
            "async INVALIDATE SIZED", "sync INVALIDATE COUNTED", "async UPDATE COUNTED", "sync INVALIDATE REFRESHING", "async UPDATE REFRESHING"})
    @Covers(operations = {Operation.REVALIDATION, Operation.APPLY_MESSAGE})
    @Covers(operations = {Operation.READ, Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE,
            Operation.APPLY_MESSAGE}, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    @Covers(operations = Operation.REVALIDATION, seams = Seam.FEED, faults = Fault.GAP)
    void the_policy_behaves_as_caffeines_with_the_background_work_in_between(String variant) {
        String[] parts = variant.split(" ", -1);
        boolean async = parts[0].equals("async");
        DistributionMode mode = DistributionMode.valueOf(parts[1]);
        Timing timing = Timing.valueOf(parts[2]);
        for (int seed = 0; seed < SEEDS; seed++) {
            try (Pair pair = new Pair(backend(), true, 1, mode, async, false, timing)) {
                List<Step> operations = new ArrayList<>(async ? asyncOperations(true) : List.of());
                operations.addAll(syncOperations(true));
                pair.run(seed, operations, true);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the operations: each draws its arguments, then runs on either side; also run by the explorer
    // (InternalExplorationTest, every_method_of_the_api...), against writes elsewhere

    interface Call {
        @Nullable Object apply(Side side);
    }

    // local: views, sizes, quiet reads; compared for a single instance only
    record Step(String name, boolean local, Function<Random, Named> draw) {
    }

    // emptying: hands a future failing or completing with null, by which Caffeine replaces a value (REPLACED) and then
    // removes it, where the instance removes the value (EXPLICIT): weighed in VISION.md, the two causes compared alike
    // expiring: a key whose value was written to expire at once. The duration is the local copy's (DistributedPolicy),
    // the store's row stays, so it is removed after the step, for the next steps to find the key absent on both sides
    record Named(String description, Call call, boolean emptying, @Nullable String expiring) {

        Named(String description, Call call) {
            this(description, call, false);
        }

        Named(String description, Call call, boolean emptying) {
            this(description, call, emptying, null);
        }
    }

    // the first keys of the eviction's order: which ones where all are asked for, else only how many. Keys written or
    // read in one call (replaceAll, putAll) come in the order of the map's iteration, which differs, so that a part
    // of them compared chance (seed 59 of 60, 2026-12-27)
    private static Object ordered(Collection<String> first, int limit) {
        return limit == KEYS.size() ? List.copyOf(first) : first.size();
    }

    // an entry of a cache bounded by its number of entries weighs one
    private static long weightOf(Map<String, String> entries, boolean weighted) {
        return !weighted ? entries.size() : entries.entrySet().stream().mapToLong(entry -> WEIGHER.weigh(entry.getKey(), entry.getValue())).sum();
    }

    // a step reading while its own load is in flight, during which messages are to be held back (run)
    static final String IN_FLIGHT = " in flight";

    private static Step global(String name, Function<Random, Named> draw) {
        return new Step(name, false, draw);
    }

    private static Step local(String name, Function<Random, Named> draw) {
        return new Step(name, true, draw);
    }

    // what is held before an operation: nothing, one key, one value per key, and one value under two keys
    private static final List<Map<String, String>> STATES = List.of(Map.of(), Map.of("a", "v0"),
            Map.of("a", "v0", "b", "v1", "c", "v2"), Map.of("a", "v0", "b", "v0", "c", "v1"));
    // the arguments drawn per operation and state
    private static final int DRAWS = 12;

    // a step of its own before the state is put: the instance's own message of the invalidateAll may arrive after the put
    // and drop the new copies, which costs a read of the store, documented, but is no state to start from
    private static final Step EMPTIED = global("emptied", random -> new Named("[emptied]", side -> {
        side.sync().invalidateAll();
        return null;
    }));

    private static Step held(Map<String, String> state) {
        return global("held", random -> new Named("[held " + new TreeMap<>(state) + "]", side -> {
            side.sync().putAll(state);
            return null;
        }));
    }

    // draws one key only, for the explorer's scenarios of a single key
    static final class OfOneKey extends Random {

        @Serial
        private static final long serialVersionUID = 1L;

        private final String key;

        OfOneKey(long seed, String key) {
            super(seed);
            this.key = key;
        }
    }

    private static String key(Random random) {
        return random instanceof OfOneKey one ? one.key : KEYS.get(random.nextInt(KEYS.size()));
    }

    private static String value(Random random) {
        return VALUES.get(random.nextInt(VALUES.size()));
    }

    private static List<String> keys(Random random) {
        List<String> keys = new ArrayList<>();
        int count = 1 + random.nextInt(3);
        for (int i = 0; i < count; i++) {
            String key = key(random);
            if (!keys.contains(key)) {
                keys.add(key);
            }
        }
        return keys;
    }

    // a mapping function: a value, null, or a failure
    private static Function<String, @Nullable String> mapping(int kind) {
        return switch (kind) {
            case 0 -> key -> "f-" + key;
            case 1 -> key -> null;
            default -> key -> {
                throw new IllegalArgumentException("mapping failed");
            };
        };
    }

    // the null arguments and results are the point (both sides reject or skip them), and so are the views' own methods
    // (keySet().remove, entrySet().removeAll with a list) and the keys and values of another type (FOREIGN), each
    // compared as it is called
    @SuppressWarnings({"NullArgumentForNonNullParameter", "DataFlowIssue", "RedundantCollectionOperation",
            "SlowAbstractSetRemoveAll", "SuspiciousMethodCalls"})
    static List<Step> syncOperations(boolean withLocal) {
        List<Step> operations = new ArrayList<>(List.of(
                // Cache / LoadingCache
                global("getIfPresent", random -> {
                    String key = key(random);
                    return new Named("getIfPresent(" + key + ")", side -> side.sync().getIfPresent(key));
                }),
                global("get", random -> {
                    String key = key(random);
                    return new Named("get(" + key + ")", side -> side.sync().get(key));
                }),
                global("getWithFunction", random -> {
                    String key = key(random);
                    int kind = random.nextInt(3);
                    return new Named("get(" + key + ", f" + kind + ")", side -> side.sync().get(key, mapping(kind)));
                }),
                global("getAll", random -> {
                    List<String> keys = keys(random);
                    return new Named("getAll(" + keys + ")", side -> side.sync().getAll(keys));
                }),
                global("getAllWithFunction", random -> {
                    List<String> keys = keys(random);
                    boolean fail = random.nextInt(4) == 0;
                    return new Named("getAll(" + keys + ", fail " + fail + ")", side -> side.sync().getAll(keys,
                            requested -> {
                                if (fail) {
                                    throw new IllegalArgumentException("bulk mapping failed");
                                }
                                Map<String, String> found = new LinkedHashMap<>();
                                requested.forEach(key -> {
                                    if (!key.equals("nul")) {
                                        found.put(key, "bulk-" + key);
                                    }
                                });
                                return found;
                            }));
                }),
                global("getAllPresent", random -> {
                    List<String> keys = keys(random);
                    return new Named("getAllPresent(" + keys + ")", side -> side.sync().getAllPresent(keys));
                }),
                global("put", random -> {
                    String key = key(random);
                    String value = value(random);
                    return new Named("put(" + key + ", " + value + ")", side -> {
                        side.sync().put(key, value);
                        return null;
                    });
                }),
                global("putAll", random -> {
                    Map<String, String> map = new LinkedHashMap<>();
                    keys(random).forEach(key -> map.put(key, value(random)));
                    return new Named("putAll(" + map + ")", side -> {
                        side.sync().putAll(map);
                        return null;
                    });
                }),
                global("invalidate", random -> {
                    String key = key(random);
                    return new Named("invalidate(" + key + ")", side -> {
                        side.sync().invalidate(key);
                        return null;
                    });
                }),
                global("invalidateAllKeys", random -> {
                    List<String> keys = keys(random);
                    return new Named("invalidateAll(" + keys + ")", side -> {
                        side.sync().invalidateAll(keys);
                        return null;
                    });
                }),
                global("invalidateAll", random -> new Named("invalidateAll()", side -> {
                    side.sync().invalidateAll();
                    return null;
                })),
                global("refresh", random -> {
                    String key = key(random);
                    return new Named("refresh(" + key + ")", side -> side.sync().refresh(key));
                }),
                global("refreshAll", random -> {
                    List<String> keys = keys(random);
                    return new Named("refreshAll(" + keys + ")", side -> side.sync().refreshAll(keys));
                }),
                global("nullArguments", random -> {
                    int which = random.nextInt(6);
                    return new Named("null argument " + which, side -> switch (which) {
                        case 0 -> side.sync().getIfPresent(null);
                        case 1 -> side.sync().get(null);
                        case 2 -> {
                            side.sync().put("a", null);
                            yield null;
                        }
                        case 3 -> side.sync().asMap().put(null, "v0");
                        case 4 -> side.sync().getAll(java.util.Arrays.asList("a", null));
                        default -> side.sync().asMap().merge("a", null, (a, b) -> a);
                    });
                }),
                // asMap(): one key
                global("map.get", random -> {
                    String key = key(random);
                    return new Named("asMap().get(" + key + ")", side -> side.sync().asMap().get(key));
                }),
                global("map.getOrDefault", random -> {
                    String key = key(random);
                    return new Named("asMap().getOrDefault(" + key + ")",
                            side -> side.sync().asMap().getOrDefault(key, "default"));
                }),
                global("map.containsKey", random -> {
                    String key = key(random);
                    return new Named("asMap().containsKey(" + key + ")", side -> side.sync().asMap().containsKey(key));
                }),
                global("map.put", random -> {
                    String key = key(random);
                    String value = value(random);
                    return new Named("asMap().put(" + key + ", " + value + ")",
                            side -> side.sync().asMap().put(key, value));
                }),
                global("map.putIfAbsent", random -> {
                    String key = key(random);
                    String value = value(random);
                    return new Named("asMap().putIfAbsent(" + key + ", " + value + ")",
                            side -> side.sync().asMap().putIfAbsent(key, value));
                }),
                global("map.remove", random -> {
                    String key = key(random);
                    return new Named("asMap().remove(" + key + ")", side -> side.sync().asMap().remove(key));
                }),
                global("map.removeValue", random -> {
                    String key = key(random);
                    String value = value(random);
                    return new Named("asMap().remove(" + key + ", " + value + ")",
                            side -> side.sync().asMap().remove(key, value));
                }),
                global("map.foreign", random -> {
                    int method = random.nextInt(6);
                    String key = key(random);
                    return new Named("asMap() method " + method + " with a foreign key or value for " + key, side -> {
                        Map<String, String> map = side.sync().asMap();
                        return switch (method) {
                            case 0 -> map.get(FOREIGN);
                            case 1 -> map.containsKey(FOREIGN);
                            case 2 -> map.remove(FOREIGN);
                            case 3 -> map.remove(FOREIGN, FOREIGN);
                            case 4 -> map.remove(key, FOREIGN);
                            default -> map.getOrDefault(FOREIGN, "default");
                        };
                    });
                }),
                global("map.replace", random -> {
                    String key = key(random);
                    String value = value(random);
                    return new Named("asMap().replace(" + key + ", " + value + ")",
                            side -> side.sync().asMap().replace(key, value));
                }),
                global("map.replaceValue", random -> {
                    String key = key(random);
                    String expected = value(random);
                    String value = value(random);
                    return new Named("asMap().replace(" + key + ", " + expected + ", " + value + ")",
                            side -> side.sync().asMap().replace(key, expected, value));
                }),
                global("map.computeIfAbsent", random -> {
                    String key = key(random);
                    int kind = random.nextInt(3);
                    return new Named("asMap().computeIfAbsent(" + key + ", f" + kind + ")",
                            side -> side.sync().asMap().computeIfAbsent(key, mapping(kind)));
                }),
                global("map.computeIfPresent", random -> {
                    String key = key(random);
                    boolean remove = random.nextBoolean();
                    return new Named("asMap().computeIfPresent(" + key + ", remove " + remove + ")",
                            side -> side.sync().asMap().computeIfPresent(key, (k, v) -> remove ? null : v + "+"));
                }),
                global("map.compute", random -> {
                    String key = key(random);
                    int kind = random.nextInt(4);
                    return new Named("asMap().compute(" + key + ", r" + kind + ")",
                            side -> side.sync().asMap().compute(key, (k, v) -> switch (kind) {
                                case 0 -> v == null ? "new" : v + "+";
                                case 1 -> null;
                                case 2 -> v; // unchanged
                                default -> throw new IllegalArgumentException("remapping failed");
                            }));
                }),
                global("map.merge", random -> {
                    String key = key(random);
                    String value = value(random);
                    boolean remove = random.nextInt(3) == 0;
                    return new Named("asMap().merge(" + key + ", " + value + ", remove " + remove + ")",
                            side -> side.sync().asMap().merge(key, value, (a, b) -> remove ? null : a + b));
                }),
                global("map.putAll", random -> {
                    Map<String, String> map = new LinkedHashMap<>();
                    keys(random).forEach(key -> map.put(key, value(random)));
                    return new Named("asMap().putAll(" + map + ")", side -> {
                        side.sync().asMap().putAll(map);
                        return null;
                    });
                }),
                global("map.clear", random -> new Named("asMap().clear()", side -> {
                    side.sync().asMap().clear();
                    return null;
                })),
                global("map.containsKeyNull", random -> new Named("asMap().containsKey(null)",
                        side -> side.sync().asMap().containsKey(null)))));
        if (withLocal) {
            operations.addAll(List.of(
                    local("map.views.foreign", random -> {
                        int method = random.nextInt(9);
                        String key = key(random);
                        return new Named("asMap() view method " + method + " with a foreign element for " + key,
                                side -> foreignInViews(side.sync().asMap(), method, side.sync().policy()
                                        .getEntryIfPresentQuietly(key)));
                    }),
                    local("estimatedSize", random -> new Named("estimatedSize()", side -> {
                        side.sync().cleanUp();
                        return side.sync().estimatedSize();
                    })),
                    local("map.size", random -> new Named("asMap().size()", side -> side.sync().asMap().size())),
                    local("map.isEmpty", random -> new Named("asMap().isEmpty()",
                            side -> side.sync().asMap().isEmpty())),
                    local("map.containsValue", random -> {
                        String value = value(random);
                        return new Named("asMap().containsValue(" + value + ")",
                                side -> side.sync().asMap().containsValue(value));
                    }),
                    local("map.views", random -> new Named("asMap() views", side -> List.of(
                            new TreeMap<>(side.sync().asMap()), Set.copyOf(side.sync().asMap().keySet()),
                            sorted(side.sync().asMap().values()), entries(side.sync().asMap().entrySet())))),
                    local("map.keySet.remove", random -> {
                        String key = key(random);
                        return new Named("asMap().keySet().remove(" + key + ")",
                                side -> side.sync().asMap().keySet().remove(key));
                    }),
                    local("map.values.removeIf", random -> {
                        String value = value(random);
                        return new Named("asMap().values().removeIf(" + value + ")",
                                side -> side.sync().asMap().values().removeIf(value::equals));
                    }),
                    local("map.entrySet.removeIf", random -> {
                        String value = value(random);
                        return new Named("asMap().entrySet().removeIf(" + value + ")",
                                side -> side.sync().asMap().entrySet().removeIf(entry -> value.equals(entry.getValue())));
                    }),
                    local("map.streams", random -> new Named("asMap() views as streams", side -> List.of(
                            sorted(streamed(side.sync().asMap().keySet())),
                            sorted(streamed(side.sync().asMap().values())),
                            entries(streamed(side.sync().asMap().entrySet()))))),
                    local("map.entrySet.remove", random -> {
                        String key = key(random);
                        String value = value(random);
                        return new Named("asMap().entrySet().remove(" + key + "=" + value + ")",
                                side -> side.sync().asMap().entrySet().remove(Map.entry(key, value)));
                    }),
                    local("map.keySet.retainAll", random -> {
                        List<String> keys = keys(random);
                        return new Named("asMap().keySet().retainAll(" + keys + ")",
                                side -> side.sync().asMap().keySet().retainAll(keys));
                    }),
                    local("map.iterator.remove", random -> {
                        String key = key(random);
                        return new Named("asMap().entrySet().iterator() remove " + key, side -> {
                            Iterator<Map.Entry<String, String>> iterator = side.sync().asMap().entrySet().iterator();
                            while (iterator.hasNext()) {
                                if (iterator.next().getKey().equals(key)) {
                                    iterator.remove();
                                    return true;
                                }
                            }
                            return false;
                        });
                    }),
                    local("map.entry.setValue", random -> {
                        String key = key(random);
                        String value = value(random);
                        return new Named("asMap() entry " + key + " setValue(" + value + ")", side -> {
                            for (Map.Entry<String, String> entry : side.sync().asMap().entrySet()) {
                                if (entry.getKey().equals(key)) {
                                    return entry.setValue(value);
                                }
                            }
                            return "not held";
                        });
                    }),
                    // the views' remaining methods (found by the mutation sweep, 2026-12-21: each could answer
                    // wrongly, or do nothing, with no test failing)
                    local("map.entrySet.contains", random -> {
                        String key = key(random);
                        String value = value(random);
                        return new Named("asMap().entrySet().contains(" + key + "=" + value + ")",
                                side -> side.sync().asMap().entrySet().contains(Map.entry(key, value)));
                    }),
                    local("map.entrySet.removeAll", random -> {
                        List<String> keys = keys(random);
                        String value = value(random);
                        List<Map.Entry<String, String>> entries = keys.stream()
                                .map(key -> Map.entry(key, value)).toList();
                        return new Named("asMap().entrySet().removeAll(" + entries + ")",
                                side -> side.sync().asMap().entrySet().removeAll(entries));
                    }),
                    local("map.entrySet.retainAll", random -> {
                        List<String> keys = keys(random);
                        String value = value(random);
                        List<Map.Entry<String, String>> entries = keys.stream()
                                .map(key -> Map.entry(key, value)).toList();
                        return new Named("asMap().entrySet().retainAll(" + entries + ")",
                                side -> side.sync().asMap().entrySet().retainAll(entries));
                    }),
                    local("map.keySet.contains", random -> {
                        String key = key(random);
                        return new Named("asMap().keySet().contains(" + key + ")",
                                side -> side.sync().asMap().keySet().contains(key));
                    }),
                    local("map.keySet.removeAll", random -> {
                        List<String> keys = keys(random);
                        return new Named("asMap().keySet().removeAll(" + keys + ")",
                                side -> side.sync().asMap().keySet().removeAll(keys));
                    }),
                    local("map.values.contains", random -> {
                        String value = value(random);
                        return new Named("asMap().values().contains(" + value + ")",
                                side -> side.sync().asMap().values().contains(value));
                    }),
                    local("map.values.remove", random -> {
                        String value = value(random);
                        // which of two entries with the value goes depends on the iteration order, which neither
                        // map defines: removed only where one entry at most holds it
                        return new Named("asMap().values().remove(" + value + ")", side -> {
                            long holding = side.sync().asMap().values().stream().filter(value::equals).count();
                            return holding > 1 ? "held twice" : side.sync().asMap().values().remove(value);
                        });
                    }),
                    local("map.values.removeAll", random -> {
                        String value = value(random);
                        return new Named("asMap().values().removeAll(" + value + ")",
                                side -> side.sync().asMap().values().removeAll(List.of(value)));
                    }),
                    local("map.values.retainAll", random -> {
                        String value = value(random);
                        return new Named("asMap().values().retainAll(" + value + ")",
                                side -> side.sync().asMap().values().retainAll(List.of(value)));
                    }),
                    local("map.view.clear", random -> {
                        int view = random.nextInt(3);
                        return new Named("asMap() view " + view + " clear()", side -> {
                            switch (view) {
                                case 0 -> side.sync().asMap().keySet().clear();
                                case 1 -> side.sync().asMap().values().clear();
                                default -> side.sync().asMap().entrySet().clear();
                            }
                            return null;
                        });
                    }),
                    // the rest of what the instance implements (every_method_the_instance_implements_is_called...)
                    local("map.replaceAll", random -> new Named("asMap().replaceAll(v0 -> v1)", side -> {
                        side.sync().asMap().replaceAll((key, value) -> value.equals("v0") ? "v1" : value);
                        return null;
                    })),
                    local("map.view.sizes", random -> new Named("asMap() views' sizes", side -> List.of(
                            side.sync().asMap().keySet().size(), side.sync().asMap().values().size(),
                            side.sync().asMap().entrySet().size()))),
                    local("map.values.iterator", random -> {
                        String value = value(random);
                        return new Named("asMap().values().iterator() remove " + value, side -> {
                            // which of two entries with the value goes depends on the iteration order, which neither
                            // map defines: removed only where one entry at most holds it
                            boolean once = side.sync().asMap().values().stream().filter(value::equals).count() <= 1;
                            List<String> seen = new ArrayList<>();
                            Iterator<String> iterator = side.sync().asMap().values().iterator();
                            while (iterator.hasNext()) {
                                String next = iterator.next();
                                seen.add(next);
                                if (once && next.equals(value)) {
                                    iterator.remove();
                                }
                            }
                            return sorted(seen);
                        });
                    }),
                    local("map.keySet.iterator.remove", random -> {
                        String key = key(random);
                        return new Named("asMap().keySet().iterator() remove " + key, side -> {
                            Iterator<String> iterator = side.sync().asMap().keySet().iterator();
                            while (iterator.hasNext()) {
                                if (iterator.next().equals(key)) {
                                    iterator.remove();
                                    return true;
                                }
                            }
                            return false;
                        });
                    }),
                    local("policy.fixed", random -> {
                        boolean write = random.nextBoolean();
                        String key = key(random);
                        int method = random.nextInt(7);
                        long minutes = 20L + random.nextInt(21);
                        return new Named("policy() " + (write ? "expireAfterWrite" : "expireAfterAccess") + " method "
                                + method + " for " + key + ", " + minutes + " min", side -> {
                            Policy<String, String> policy = side.sync().policy();
                            return (write ? policy.expireAfterWrite() : policy.expireAfterAccess())
                                    .map(expiration -> switch (method) {
                                        case 0 -> expiration.ageOf(key, TimeUnit.SECONDS);
                                        case 1 -> expiration.getExpiresAfter(TimeUnit.SECONDS);
                                        case 2 -> expiration.oldest(entries -> entries.map(Map.Entry::getKey)
                                                .sorted().toList());
                                        case 3 -> expiration.youngest(entries -> entries.map(Map.Entry::getKey)
                                                .sorted().toList());
                                        // sorted: keys of one age have no order to compare (policyOf)
                                        case 4 -> sorted(expiration.oldest(KEYS.size()).keySet());
                                        case 5 -> sorted(expiration.youngest(KEYS.size()).keySet());
                                        default -> {
                                            expiration.setExpiresAfter(minutes, TimeUnit.MINUTES);
                                            yield "set";
                                        }
                                    }).orElse("absent");
                        });
                    }),
                    local("policy.variable", random -> {
                        String key = key(random);
                        String value = value(random);
                        int method = random.nextInt(9);
                        long minutes = 20L + random.nextInt(21);
                        // on the shared ticker only: on real time, when the entry is evicted is not compared (run)
                        boolean zero = method == 4 && minutes % 4 == 0;
                        return new Named("policy().expireVariably() method " + method + " for " + key + "=" + value
                                + ", " + (zero ? "zero where ticking, else " : "") + minutes + " min", side -> side.sync().policy().expireVariably()
                                .map(variable -> switch (method) {
                                    // in minutes: the pairs without a shared ticker (deciding) read on real time, the
                                    // two sides moments apart; the ticker variants compare exact times in policyOf
                                    case 0 -> variable.getExpiresAfter(key, TimeUnit.MINUTES);
                                    case 1 -> {
                                        variable.setExpiresAfter(key, minutes, TimeUnit.MINUTES);
                                        yield "set";
                                    }
                                    case 2 -> String.valueOf(variable.put(key, value, minutes, TimeUnit.MINUTES));
                                    case 3 -> String.valueOf(variable.putIfAbsent(key, value, minutes,
                                            TimeUnit.MINUTES));
                                    case 4 -> String.valueOf(variable.compute(key, (k, current) ->
                                            current == null ? value : null, zero && side.ticking() ? Duration.ZERO
                                                    : Duration.ofMinutes(minutes)));
                                    case 5 -> variable.oldest(entries -> entries.map(Map.Entry::getKey)
                                            .sorted().toList());
                                    case 6 -> variable.youngest(entries -> entries.map(Map.Entry::getKey)
                                            .sorted().toList());
                                    // sorted: the order within a bucket of the timer wheel is not compared (policyOf)
                                    case 7 -> sorted(variable.oldest(KEYS.size()).keySet());
                                    default -> sorted(variable.youngest(KEYS.size()).keySet());
                                }).orElse("absent"), false, zero ? key : null);
                    }),
                    local("policy.eviction", random -> {
                        String key = key(random);
                        int method = random.nextInt(12);
                        int limit = 1 + random.nextInt(KEYS.size());
                        long maximum = MAXIMUM_WEIGHT / 2 + random.nextInt((int) MAXIMUM_WEIGHT);
                        return new Named("policy().eviction() method " + method + " for " + key + ", " + limit + ", "
                                + maximum, side -> side.sync().policy().eviction().map(eviction -> switch (method) {
                                    case 0 -> eviction.isWeighted();
                                    case 1 -> eviction.weightOf(key);
                                    case 2 -> eviction.weightedSize();
                                    case 3 -> eviction.getMaximum();
                                    case 4 -> {
                                        eviction.setMaximum(maximum);
                                        yield "set";
                                    }
                                    case 5 -> ordered(eviction.coldest(limit).keySet(), limit);
                                    case 6 -> weightOf(eviction.coldestWeighted(limit * 2L), eviction.isWeighted()) <= limit * 2L;
                                    case 7 -> ordered(eviction.coldest(entries -> entries.limit(limit)
                                            .map(Map.Entry::getKey).toList()), limit);
                                    case 8 -> ordered(eviction.hottest(limit).keySet(), limit);
                                    case 9 -> weightOf(eviction.hottestWeighted(limit * 2L), eviction.isWeighted()) <= limit * 2L;
                                    case 10 -> ordered(eviction.hottest(entries -> entries.limit(limit)
                                            .map(Map.Entry::getKey).toList()), limit);
                                    default -> eviction.weightedSize().orElse(-1) <= eviction.getMaximum();
                                }).orElse("absent"));
                    }),
                    local("policy.refreshAfterWrite", random -> {
                        String key = key(random);
                        int method = random.nextInt(5);
                        long minutes = 1L + random.nextInt(4);
                        return new Named("policy().refreshAfterWrite() method " + method + " for " + key + ", "
                                + minutes + " min", side -> side.sync().policy().refreshAfterWrite()
                                .map(refresh -> switch (method) {
                                    case 0 -> refresh.ageOf(key, TimeUnit.SECONDS);
                                    case 1 -> refresh.ageOf(key).map(Duration::toString).orElse("-");
                                    case 2 -> refresh.getRefreshesAfter(TimeUnit.SECONDS);
                                    case 3 -> refresh.getRefreshesAfter().toString();
                                    default -> {
                                        refresh.setRefreshesAfter(minutes, TimeUnit.MINUTES);
                                        yield "set";
                                    }
                                }).orElse("absent"));
                    }),
                    local("policy.refreshes", random -> new Named("policy().refreshes()",
                            side -> side.sync().policy().refreshes().keySet().stream().sorted().toList())),
                    local("policy.getIfPresentQuietly", random -> {
                        String key = key(random);
                        return new Named("policy().getIfPresentQuietly(" + key + ")",
                                side -> side.sync().policy().getIfPresentQuietly(key));
                    }),
                    local("policy.getEntryIfPresentQuietly", random -> {
                        String key = key(random);
                        int method = random.nextInt(7);
                        return new Named("policy().getEntryIfPresentQuietly(" + key + ") method " + method, side -> {
                            var entry = side.sync().policy().getEntryIfPresentQuietly(key);
                            if (entry == null) {
                                return null;
                            }
                            // Map.Entry's contract: equal to any entry of the same key and value, hashed by those
                            return switch (method) {
                                case 0 -> entry.getKey() + "=" + entry.getValue();
                                case 1 -> List.of(entry.equals(Map.entry(entry.getKey(), entry.getValue())),
                                        entry.hashCode() == Map.entry(entry.getKey(), entry.getValue()).hashCode());
                                case 2 -> {
                                    try {
                                        yield entry.setValue("set");
                                    } catch (UnsupportedOperationException e) {
                                        yield "unsupported";
                                    }
                                }
                                case 3 -> entry.weight();
                                case 4 -> comparable(side, entry.expiresAt());
                                case 5 -> comparable(side, entry.refreshableAt());
                                default -> comparable(side, entry.snapshotAt());
                            };
                        });
                    }),
                    local("policy.flags", random -> new Named("policy() flags", side -> List.of(
                            side.sync().policy().isRecordingStats(), side.sync().policy().eviction().isPresent(),
                            side.sync().policy().expireAfterWrite().isPresent(),
                            side.sync().policy().refreshAfterWrite().isPresent())))));
        }
        return operations;
    }

    // the futures are returned to outcome(), which waits for them; the null results are the point, as above, and so are
    // the views' own methods (values().size(), putAll with one entry), and so are futures compared by equality: the
    // asynchronous map's values are futures, matched by identity in Caffeine's views as in ours; keys and values of
    // another type (FOREIGN) as above
    @SuppressWarnings({"FutureReturnValueIgnored", "RedundantCollectionOperation", "UndefinedEquals",
            "SuspiciousMethodCalls"})
    static List<Step> asyncOperations(boolean withLocal) {
        List<Step> operations = new ArrayList<>(List.of(
                global("async.getIfPresent", random -> {
                    String key = key(random);
                    return new Named("async getIfPresent(" + key + ")", side -> side.async().getIfPresent(key));
                }),
                global("async.get", random -> {
                    String key = key(random);
                    return new Named("async get(" + key + ")", side -> side.async().get(key));
                }),
                global("async.getWithFunction", random -> {
                    String key = key(random);
                    int kind = random.nextInt(3);
                    return new Named("async get(" + key + ", f" + kind + ")",
                            side -> side.async().get(key, mapping(kind)));
                }),
                global("async.getWithAsyncFunction", random -> {
                    String key = key(random);
                    boolean fail = random.nextBoolean();
                    return new Named("async get(" + key + ", async fail " + fail + ")",
                            side -> side.async().get(key, (k, executor) -> fail
                                    ? CompletableFuture.failedFuture(new IllegalArgumentException("async failed"))
                                    : CompletableFuture.completedFuture("af-" + k)));
                }),
                // answered while the load is in flight: each a hit, by the future held
                global("async.getInFlight", random -> {
                    String key = key(random);
                    boolean all = random.nextBoolean();
                    return new Named("async " + (all ? "getAll" : "getIfPresent") + "(" + key + ")" + IN_FLIGHT, side -> {
                        side.sync().invalidate(key);
                        CompletableFuture<String> loading = new CompletableFuture<>();
                        CompletableFuture<String> first = side.async().get(key, (k, executor) -> loading);
                        CompletableFuture<?> second = all ? side.async().getAll(List.of(key))
                                : side.async().getIfPresent(key);
                        loading.complete("loaded " + key);
                        // not waited for here: the explorer runs the work behind them in this very thread
                        return second == null ? first.thenApply(value -> List.of(String.valueOf(value), "none"))
                                : first.thenCombine(second, (one, other) ->
                                List.of(String.valueOf(one), String.valueOf(other)));
                    });
                }),
                global("async.getAll", random -> {
                    List<String> keys = keys(random);
                    return new Named("async getAll(" + keys + ")", side -> side.async().getAll(keys));
                }),
                global("async.put", random -> {
                    String key = key(random);
                    String value = value(random);
                    // a future failed, completed, completed with null, or pending at the call and completed before the
                    // step ends
                    int kind = random.nextInt(6);
                    return new Named("async put(" + key + ", " + futureKind(kind, value) + ")", side -> {
                        CompletableFuture<String> future = future(kind, value);
                        side.async().put(key, future);
                        future.complete(value);
                        return null;
                    });
                }),
                global("async.map.get", random -> {
                    String key = key(random);
                    return new Named("async asMap().get(" + key + ")", side -> side.async().asMap().get(key));
                }),
                global("async.map.foreign", random -> {
                    int method = random.nextInt(4);
                    String key = key(random);
                    return new Named("async asMap() method " + method + " with a foreign key or value for " + key,
                            side -> {
                                Map<String, CompletableFuture<String>> map = side.async().asMap();
                                return switch (method) {
                                    case 0 -> map.get(FOREIGN);
                                    case 1 -> map.remove(FOREIGN);
                                    case 2 -> map.remove(FOREIGN, FOREIGN);
                                    default -> map.remove(key, FOREIGN);
                                };
                            });
                }),
                global("async.map.remove", random -> {
                    String key = key(random);
                    return new Named("async asMap().remove(" + key + ")", side -> side.async().asMap().remove(key));
                }),
                global("async.map.putIfAbsent", random -> {
                    String key = key(random);
                    String value = value(random);
                    int kind = random.nextInt(6);
                    return new Named("async asMap().putIfAbsent(" + key + ", " + futureKind(kind, value) + ")",
                            side -> withFuture(side, key, kind, value, false,
                                    future -> side.async().asMap().putIfAbsent(key, future)), kind < 2);
                }),
                global("async.map.computeIfAbsent", random -> {
                    String key = key(random);
                    String value = value(random);
                    return new Named("async asMap().computeIfAbsent(" + key + ", " + value + ")",
                            side -> side.async().asMap().computeIfAbsent(key,
                                    k -> CompletableFuture.completedFuture(value)));
                })));
        if (withLocal) {
            operations.add(local("async.map.views.foreign", random -> {
                int method = random.nextInt(9);
                return new Named("async asMap() view method " + method + " with a foreign element",
                        side -> foreignInViews(side.async().asMap(), method, null));
            }));
            operations.add(local("async.map.views", random -> new Named("async asMap() views", side -> {
                Map<String, Object> joined = new TreeMap<>();
                side.async().asMap().forEach((key, future) -> joined.put(key, normalize(future)));
                return List.of(joined, side.async().asMap().size());
            })));
            // the rest of the asynchronous map and its views (found by the mutation sweep, 2026-12-21: each could
            // answer wrongly, or do nothing, with no test failing). Where a future is compared, the map's own is handed
            // back, or for a key not held one whose value no entry holds: Caffeine compares the futures by identity,
            // the instance by their values (its futures are derived anew on every access, InternalAsyncConcurrentMap),
            // and the two agree on these
            operations.addAll(List.of(
                    local("async.map.containsKey", random -> {
                        String key = key(random);
                        return new Named("async asMap().containsKey(" + key + ")",
                                side -> side.async().asMap().containsKey(key));
                    }),
                    local("async.map.isEmpty", random -> new Named("async asMap().isEmpty()",
                            side -> side.async().asMap().isEmpty())),
                    local("async.map.containsValue", random -> {
                        String key = key(random);
                        return new Named("async asMap().containsValue(the future of " + key + ")",
                                side -> side.async().asMap().containsValue(future(side, key)));
                    }),
                    local("async.map.replace", random -> {
                        String key = key(random);
                        String value = value(random);
                        int kind = random.nextInt(6);
                        // the future expected: mostly the map's own, else one no entry holds, of each kind
                        int expected = random.nextInt(8);
                        return new Named("async asMap().replace(" + key + ", "
                                + (expected < 3 ? "a future " + futureKind(expected, "none") : "its future") + ", "
                                + futureKind(kind, value) + ")",
                                side -> withFuture(side, key, kind, value, false, future -> side.async().asMap().replace(key,
                                        expected < 3 ? future(expected, "none") : future(side, key), future)),
                                kind < 2);
                    }),
                    local("async.map.replacePresent", random -> {
                        String key = key(random);
                        String value = value(random);
                        int kind = random.nextInt(6);
                        return new Named("async asMap().replace(" + key + ", " + futureKind(kind, value) + ")",
                                side -> withFuture(side, key, kind, value, false,
                                        future -> side.async().asMap().replace(key, future)), kind < 2);
                    }),
                    local("async.map.merge", random -> {
                        String key = key(random);
                        String value = value(random);
                        boolean remove = random.nextBoolean();
                        int kind = random.nextInt(6);
                        return new Named("async asMap().merge(" + key + ", " + futureKind(kind, value) + ", remove "
                                + remove + ")", side -> withFuture(side, key, kind, value, true,
                                future -> side.async().asMap().merge(key, future,
                                        (current, next) -> remove ? null : next)), kind < 2);
                    }),
                    local("async.map.compute", random -> {
                        String key = key(random);
                        String value = value(random);
                        int kind = random.nextInt(6);
                        // a future of null or failed: the value removed (Named#emptying)
                        return new Named("async asMap().compute(" + key + ", r" + kind + ")",
                                side -> withFuture(side, key, kind - 2, value, true, computed -> side.async()
                                        .asMap().compute(key, (k, current) -> switch (kind) {
                                            case 0 -> null;
                                            case 1 -> current; // unchanged
                                            default -> computed;
                                        })), kind == 2 || kind == 3);
                    }),
                    local("async.map.computeIfPresent", random -> {
                        String key = key(random);
                        String value = value(random);
                        boolean remove = random.nextBoolean();
                        return new Named("async asMap().computeIfPresent(" + key + ", remove " + remove + ")",
                                side -> side.async().asMap().computeIfPresent(key, (k, current) -> remove ? null
                                        : CompletableFuture.completedFuture(value)));
                    }),
                    local("async.getAllWithFunction", random -> {
                        List<String> keys = keys(random);
                        boolean asynchronous = random.nextBoolean();
                        return new Named("async getAll(" + keys + ", " + (asynchronous ? "async f" : "f") + ")",
                                side -> asynchronous
                                        ? side.async().getAll(keys, (missing, executor) ->
                                        CompletableFuture.completedFuture(loadedFor(missing)))
                                        : side.async().getAll(keys, CaffeineParityTest::loadedFor));
                    }),
                    local("async.synchronous", random -> {
                        String key = key(random);
                        return new Named("async synchronous().getIfPresent(" + key + ")",
                                side -> side.async().synchronous().getIfPresent(key));
                    }),
                    local("async.map.clear", random -> new Named("async asMap().clear()", side -> {
                        side.async().asMap().clear();
                        return null;
                    })),
                    local("async.map.putAll", random -> {
                        String key = key(random);
                        String value = value(random);
                        return new Named("async asMap().putAll(" + key + "=" + value + ")", side -> {
                            side.async().asMap().putAll(Map.of(key, CompletableFuture.completedFuture(value)));
                            return null;
                        });
                    }),
                    local("async.map.removeIf", random -> {
                        String value = value(random);
                        boolean entries = random.nextBoolean();
                        return new Named("async asMap()." + (entries ? "entrySet" : "values") + "().removeIf(" + value
                                + ")", side -> entries
                                ? side.async().asMap().entrySet().removeIf(entry ->
                                        value.equals(InternalCore.completedValue(entry.getValue())))
                                : side.async().asMap().values().removeIf(future ->
                                        value.equals(InternalCore.completedValue(future))));
                    }),
                    local("async.map.streams", random -> new Named("async asMap() views as streams", side -> List.of(
                            sorted(streamed(side.async().asMap().keySet())),
                            streamed(side.async().asMap().values()).size(),
                            streamed(side.async().asMap().entrySet()).size()))),
                    local("async.map.removeIfFuture", random -> {
                        String key = key(random);
                        return new Named("async asMap().remove(" + key + ", its future)",
                                side -> side.async().asMap().remove(key, future(side, key)));
                    }),
                    local("async.map.replaceAll", random -> new Named("async asMap().replaceAll(v0 -> v1)", side -> {
                        side.async().asMap().replaceAll((key, future) ->
                                future.thenApply(value -> "v0".equals(value) ? "v1" : value));
                        return null;
                    })),
                    local("async.map.iterators", random -> {
                        String key = key(random);
                        int view = random.nextInt(3);
                        return new Named("async asMap() view " + view + " iterator, remove " + key, side -> {
                            Iterator<?> iterator = switch (view) {
                                case 0 -> side.async().asMap().entrySet().iterator();
                                case 1 -> side.async().asMap().keySet().iterator();
                                default -> side.async().asMap().values().iterator();
                            };
                            CompletableFuture<String> held = side.async().asMap().get(key);
                            Object removeValue = held == null ? null : normalize(held);
                            List<String> seen = new ArrayList<>();
                            boolean removed = false;
                            while (iterator.hasNext()) {
                                Object next = iterator.next();
                                String shown = next instanceof Map.Entry<?, ?> entry
                                        ? entry.getKey() + "=" + normalize(entry.getValue())
                                        : String.valueOf(normalize(next));
                                seen.add(shown);
                                boolean match = switch (view) {
                                    case 0 -> shown.startsWith(key + "=");
                                    case 1 -> shown.equals(key);
                                    // by value, as the view compares: only where no other entry holds it
                                    default -> removeValue != null && shown.equals(String.valueOf(removeValue))
                                            && side.async().asMap().values().stream()
                                            .filter(future -> String.valueOf(normalize(future)).equals(shown))
                                            .count() == 1;
                                };
                                if (!removed && match) {
                                    iterator.remove();
                                    removed = true;
                                }
                            }
                            return List.of(sorted(seen), removed, side.async().asMap().values().size());
                        });
                    }),
                    local("async.map.values.clear", random -> new Named("async asMap().values().clear()", side -> {
                        side.async().asMap().values().clear();
                        return null;
                    })),
                    local("async.map.entrySet", random -> {
                        String key = key(random);
                        int method = random.nextInt(6);
                        return new Named("async asMap().entrySet() method " + method + " for " + key, side -> {
                            Set<Map.Entry<String, CompletableFuture<String>>> entries = side.async().asMap().entrySet();
                            Map.Entry<String, CompletableFuture<String>> entry = Map.entry(key, future(side, key));
                            return switch (method) {
                                case 0 -> entries.size();
                                case 1 -> entries.contains(entry);
                                case 2 -> entries.remove(entry);
                                case 3 -> entries.removeAll(List.of(entry));
                                case 4 -> entries.retainAll(List.of(entry));
                                default -> {
                                    entries.clear();
                                    yield null;
                                }
                            };
                        });
                    }),
                    local("async.map.keySet", random -> {
                        String key = key(random);
                        int method = random.nextInt(5);
                        return new Named("async asMap().keySet() method " + method + " for " + key, side -> {
                            Set<String> keys = side.async().asMap().keySet();
                            return switch (method) {
                                case 0 -> keys.size();
                                case 1 -> keys.contains(key);
                                case 2 -> keys.remove(key);
                                case 3 -> keys.removeAll(List.of(key));
                                default -> {
                                    keys.clear();
                                    yield null;
                                }
                            };
                        });
                    }),
                    local("async.map.values", random -> {
                        String key = key(random);
                        int method = random.nextInt(4);
                        return new Named("async asMap().values() method " + method + " for " + key, side -> {
                            Collection<CompletableFuture<String>> values = side.async().asMap().values();
                            CompletableFuture<String> future = future(side, key);
                            // compared by value here, by identity in Caffeine: the same only where no other entry
                            // holds the value
                            Object value = settled(future) ? future.join() : null;
                            if (value != null && side.sync().asMap().values().stream().filter(value::equals).count() > 1) {
                                return "held twice";
                            }
                            return switch (method) {
                                case 0 -> values.contains(future);
                                case 1 -> values.remove(future);
                                case 2 -> values.removeAll(List.of(future));
                                default -> values.retainAll(List.of(future));
                            };
                        });
                    })));
        }
        return operations;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the operations' reach

    // every method the instance implements for Caffeine's interfaces (the caches, their maps and views, the policy) is
    // called by an operation or by a step's comparison, or named in NEEDS_NO_OPERATION with the reason: a method no
    // operation calls is compared with nothing (found by the mutation sweep, 2026-12-21: forty methods of the maps and
    // their views could answer wrongly, or do nothing, with no test failing). What a view inherits from the JDK
    // (AbstractSet's toArray, stream, containsAll...) is built on what it implements, so only its own methods count.
    // Recorded behind proxies on one instance, in seconds; fails where an operation is removed or a method added
    @org.junit.jupiter.api.Test
    void every_method_the_instance_implements_is_called_by_an_operation() throws Exception {
        Recorder recorder = new Recorder();
        // one generator for every draw: generators of consecutive small seeds start alike, and missed variants
        Random random = new Random(0);
        for (Timing timing : java.util.EnumSet.complementOf(java.util.EnumSet.of(Timing.NONE, Timing.PLAIN))) {
            try (Pair pair = new Pair(backend(), true, 1, DistributionMode.INVALIDATE, true, false, timing)) {
                DistributedSide instance = pair.instances.get(0);
                // the proxies implement the interfaces they are recorded as
                @SuppressWarnings("unchecked")
                Side side = new RecordedSide(
                        (LoadingCache<String, String>) recorder.recorded("sync", LoadingCache.class, instance.sync()),
                        (AsyncLoadingCache<String, String>) recorder.recorded("async", AsyncLoadingCache.class,
                                instance.async()));
                List<Step> operations = new ArrayList<>(asyncOperations(true));
                operations.addAll(syncOperations(true));
                for (Step operation : operations) {
                    for (int draw = 0; draw < 60; draw++) {
                        // entries to work on, put behind the proxies: an empty view asked isEmpty() calls no more
                        instance.sync().putAll(Map.of("a", "v0", "b", "v1", "c", "v2"));
                        outcome(operation.draw.apply(random).call, side);
                        // a step's comparison (run)
                        statsOf(side.sync().stats());
                        new TreeMap<>(side.sync().asMap());
                        policyOf(side.sync(), timing);
                    }
                }
            }
        }
        assertThat(recorder.unseen()).as("implementing, never handed out to an operation").isEmpty();
        assertThat(recorder.uncalled()).as("implemented, called by no operation").isEmpty();
        assertThat(recorder.undrawn()).as("an argument's class no operation draws").isEmpty();
    }

    // the methods no operation needs to call, each with the reason
    private static final Map<String, String> NEEDS_NO_OPERATION = Map.of();

    // the implementing classes no operation needs, each with the reason
    private static final Map<String, String> NEVER_HANDED_OUT = Map.of(
            "io.github.oberhoff.distributedcaffeine.InternalCore$1", "the store's pages as one iterator, inside the core");

    // a parity side whose caches record every call, theirs and their views'
    record RecordedSide(LoadingCache<String, String> sync, AsyncLoadingCache<String, String> async)
            implements Side {

        @Override
        public boolean ticking() {
            return true;
        }
    }

    // wraps a cache and every view it hands out in a proxy that records each method called on it, by the view's role
    // (the path that handed it out), and the classes behind each role
    static final class Recorder {

        // the views recorded: the role of each by the method handing it out from its parent's role, and its interface
        private static final Map<String, Class<?>> ROLES = new LinkedHashMap<>();

        static {
            for (String cache : List.of("sync", "async")) {
                String map = cache + ".asMap()";
                ROLES.put(map, java.util.concurrent.ConcurrentMap.class);
                ROLES.put(map + ".keySet()", Set.class);
                ROLES.put(map + ".values()", Collection.class);
                ROLES.put(map + ".entrySet()", Set.class);
                for (String view : List.of(".keySet()", ".values()", ".entrySet()")) {
                    ROLES.put(map + view + ".iterator()", Iterator.class);
                }
                ROLES.put(map + ".entrySet().iterator().next()", Map.Entry.class);
            }
            ROLES.put("sync.policy()", Policy.class);
            ROLES.put("sync.policy().expireAfterWrite()", Policy.FixedExpiration.class);
            ROLES.put("sync.policy().expireAfterAccess()", Policy.FixedExpiration.class);
            ROLES.put("sync.policy().expireVariably()", Policy.VarExpiration.class);
            ROLES.put("sync.policy().eviction()", Policy.Eviction.class);
            ROLES.put("sync.policy().refreshAfterWrite()", Policy.FixedRefresh.class);
            ROLES.put("sync.policy().getEntryIfPresentQuietly()", Policy.CacheEntry.class);
            // what Caffeine has none of, recorded by the explorer only
            String store = "sync.distributedPolicy().store()";
            ROLES.put("sync.distributedPolicy()", DistributedPolicy.class);
            ROLES.put(store, DistributedPolicy.Store.class);
            ROLES.put(store + ".expireEverywhereAfterWrite()", DistributedPolicy.FixedExpiry.class);
            ROLES.put(store + ".expireStoreOnlyAfterWrite()", DistributedPolicy.FixedExpiry.class);
            ROLES.put(store + ".expireEverywhereVariably()", DistributedPolicy.VariableExpiry.class);
            ROLES.put(store + ".maximumSize()", DistributedPolicy.MaximumSize.class);
        }

        // what the instance can hand out: the caches and the interfaces of the roles
        private static final List<Class<?>> IMPLEMENTED = List.of(com.github.benmanes.caffeine.cache.Cache.class,
                com.github.benmanes.caffeine.cache.AsyncCache.class, java.util.concurrent.ConcurrentMap.class,
                Policy.CacheEntry.class,
                Collection.class, Iterator.class, Map.Entry.class, Policy.class, Policy.Eviction.class,
                Policy.FixedExpiration.class, Policy.VarExpiration.class, Policy.FixedRefresh.class);

        private final Set<String> called = ConcurrentHashMap.newKeySet();
        // per method and parameter of a type with classes of arguments (PARTITIONS), the classes drawn
        private final Map<String, Set<String>> drawn = new ConcurrentHashMap<>();

        // the classes of arguments a parameter's declared type requires: what tells apart how an implementation
        // must answer (the fresh audit, 2026-12-23: every method was called, but no key of another type, no future
        // pending, completing with null or failed, so that seven findings had no operation to show them)
        private static final Map<Class<?>, Set<String>> PARTITIONS = Map.of(
                Object.class, Set.of("own", "foreign"),
                CompletableFuture.class, Set.of("completed", "pending", "null", "failed"),
                Duration.class, Set.of("zero", "positive"));

        private static @Nullable String partition(Class<?> declared, @Nullable Object argument) {
            if (argument == null || !PARTITIONS.containsKey(declared)) {
                return null;
            }
            if (declared == Object.class) {
                return argument instanceof String || argument instanceof CompletableFuture<?>
                        || argument instanceof Map.Entry<?, ?> ? "own" : "foreign";
            }
            if (argument instanceof CompletableFuture<?> future) {
                if (!future.isDone()) {
                    return "pending";
                }
                if (future.isCompletedExceptionally()) {
                    return "failed";
                }
                return future.join() == null ? "null" : "completed";
            }
            return ((Duration) argument).isZero() ? "zero" : "positive";
        }

        // a parameter's declared type as written: a type variable (K, V) is no Object, which erasure makes it, and
        // takes no argument of another type without heap pollution
        static Class<?> declaredType(String role, java.lang.reflect.Type type) {
            // the asynchronous map's values are futures: its V is CompletableFuture
            if (type instanceof java.lang.reflect.TypeVariable<?> variable && variable.getName().equals("V")
                    && role.equals("async.asMap()")) {
                return CompletableFuture.class;
            }
            if (type instanceof Class<?> plain) {
                return plain;
            }
            if (type instanceof java.lang.reflect.ParameterizedType parameterized
                    && parameterized.getRawType() instanceof Class<?> raw) {
                return raw;
            }
            return Void.class;
        }

        private void draw(String role, java.lang.reflect.Method method, Object @Nullable [] arguments) {
            Class<?>[] declared = java.util.Arrays.stream(method.getGenericParameterTypes())
                    .map(parameter -> declaredType(role, parameter)).toArray(Class<?>[]::new);
            for (int i = 0; arguments != null && i < arguments.length; i++) {
                String drawnClass = partition(declared[i], arguments[i]);
                if (drawnClass != null) {
                    drawn.computeIfAbsent(role + " " + signature(method) + " #" + i,
                            ignored -> ConcurrentHashMap.newKeySet()).add(drawnClass);
                }
            }
        }

        // how much is recorded so far: a call that raises it reached something no call before it did
        int reached() {
            return called.size() + drawn.values().stream().mapToInt(Set::size).sum();
        }

        // the views no operation was handed
        List<String> unrecorded() {
            return ROLES.keySet().stream().filter(role -> !interfaces.containsKey(role)).sorted().toList();
        }

        // whether a view of the type is recorded
        static boolean records(Class<?> type) {
            return ROLES.containsValue(type);
        }

        // per method and parameter called, the classes of its type no operation drew
        List<String> undrawn() {
            List<String> undrawn = new ArrayList<>();
            drawn.forEach((parameter, drawnClasses) -> {
                java.util.Optional<Set<String>> required = PARTITIONS.entrySet().stream()
                        .filter(entry -> parameterType(parameter) == entry.getKey()).map(Map.Entry::getValue)
                        .findFirst();
                required.ifPresent(classesRequired -> classesRequired.stream().filter(c -> !drawnClasses.contains(c))
                        .sorted().forEach(c -> undrawn.add(parameter + " " + c)));
            });
            return undrawn.stream().sorted().toList();
        }

        private final Map<String, Class<?>> parameterTypes = new ConcurrentHashMap<>();

        private Class<?> parameterType(String parameter) {
            return parameterTypes.get(parameter);
        }
        // each role's interface and the classes found behind it
        private final Map<String, Class<?>> interfaces = new ConcurrentHashMap<>();
        private final Map<String, Set<Class<?>>> classes = new ConcurrentHashMap<>();

        private static String signature(java.lang.reflect.Method method) {
            return method.getName() + java.util.Arrays.stream(method.getParameterTypes()).map(Class::getSimpleName)
                    .collect(java.util.stream.Collectors.joining(", ", "(", ")"));
        }

        Object recorded(String role, Class<?> type, Object target) {
            interfaces.put(role, type);
            classes.computeIfAbsent(role, ignored -> ConcurrentHashMap.newKeySet()).add(target.getClass());
            return java.lang.reflect.Proxy.newProxyInstance(CaffeineParityTest.class.getClassLoader(),
                    new Class<?>[] {type}, (proxy, method, arguments) -> {
                        called.add(role + " " + signature(method));
                        Class<?>[] declared = java.util.Arrays.stream(method.getGenericParameterTypes())
                                .map(parameter -> declaredType(role, parameter)).toArray(Class<?>[]::new);
                        for (int i = 0; i < declared.length; i++) {
                            if (PARTITIONS.containsKey(declared[i])) {
                                parameterTypes.put(role + " " + signature(method) + " #" + i, declared[i]);
                                drawn.computeIfAbsent(role + " " + signature(method) + " #" + i,
                                        ignored -> ConcurrentHashMap.newKeySet());
                            }
                        }
                        draw(role, method, arguments);
                        Object result;
                        try {
                            result = method.invoke(target, arguments);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                        return wrapped(role, method, result);
                    });
        }

        // a view handed out, recorded in its role; anything else as it is
        private @Nullable Object wrapped(String role, java.lang.reflect.Method method, @Nullable Object result) {
            String child = role + "." + method.getName() + "()";
            Class<?> type = ROLES.get(child);
            if (result == null || type == null) {
                return result;
            }
            if (result instanceof java.util.Optional<?> optional) {
                return optional.map(present -> recorded(child, type, present));
            }
            return type.isInstance(result) ? recorded(child, type, result) : result;
        }

        // the classes of this library implementing what the instance hands out, found among its compiled classes, that
        // no operation was handed: their methods are not looked at by uncalled(), so a view built only under a setting
        // no pair uses would go unseen
        List<String> unseen() throws Exception {
            Set<Class<?>> seen = new HashSet<>();
            classes.values().forEach(seen::addAll);
            java.nio.file.Path folder = java.nio.file.Path.of(InternalPolicy.class.getProtectionDomain().getCodeSource()
                    .getLocation().toURI()).resolve(InternalPolicy.class.getPackageName().replace('.', '/'));
            List<String> unseen = new ArrayList<>();
            try (Stream<java.nio.file.Path> files = java.nio.file.Files.list(folder)) {
                for (java.nio.file.Path file : files.toList()) {
                    String name = file.getFileName().toString();
                    if (!name.endsWith(".class")) {
                        continue;
                    }
                    Class<?> type = Class.forName(InternalPolicy.class.getPackageName() + "."
                            + name.substring(0, name.length() - ".class".length()));
                    if (!type.isInterface() && !java.lang.reflect.Modifier.isAbstract(type.getModifiers())
                            && IMPLEMENTED.stream().anyMatch(implemented -> implemented.isAssignableFrom(type))
                            && seen.stream().noneMatch(type::isAssignableFrom)
                            && !NEVER_HANDED_OUT.containsKey(type.getName())) {
                        unseen.add(type.getName());
                    }
                }
            }
            return unseen.stream().sorted().toList();
        }

        // the methods of each role's interface that a class of this library behind it declares, never called
        List<String> uncalled() {
            List<String> uncalled = new ArrayList<>();
            interfaces.forEach((role, type) -> {
                for (java.lang.reflect.Method method : type.getMethods()) {
                    String name = role + " " + signature(method);
                    if (!java.lang.reflect.Modifier.isStatic(method.getModifiers()) && !called.contains(name)
                            && !NEEDS_NO_OPERATION.containsKey(name) && declaredHere(role, method)) {
                        uncalled.add(name);
                    }
                }
            });
            return uncalled.stream().sorted().distinct().toList();
        }

        // whether a class of this library behind the role implements the method itself
        private boolean declaredHere(String role, java.lang.reflect.Method method) {
            for (Class<?> behind : classes.get(role)) {
                for (Class<?> type = behind; type != null
                        && type.getPackageName().startsWith("io.github.oberhoff"); type = type.getSuperclass()) {
                    try {
                        java.lang.reflect.Method declared = type.getDeclaredMethod(method.getName(),
                                method.getParameterTypes());
                        if (!declared.isSynthetic() && !declared.isBridge()) {
                            return true;
                        }
                    } catch (NoSuchMethodException e) {
                        // not declared by this class: inherited, from a superclass of this library or the JDK
                    }
                }
            }
            return false;
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the two sides

    // the loader of one side: values count its calls per key
    private static final class Loader implements CacheLoader<String, String> {

        private final boolean bulk;
        private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();

        Loader(boolean bulk) {
            this.bulk = bulk;
        }

        @Override
        public @Nullable String load(String key) {
            int call = calls.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
            return switch (key) {
                case "nul" -> null;
                case "err" -> throw new IllegalStateException("load failed");
                default -> "L-" + key + "#" + call;
            };
        }

        @Override
        public Map<? extends String, ? extends String> loadAll(Set<? extends String> keys) throws Exception {
            if (!bulk) {
                return CacheLoader.super.loadAll(keys); // unsupported: Caffeine loads one by one
            }
            if (keys.contains("err")) {
                throw new IllegalStateException("bulk load failed");
            }
            Map<String, String> loaded = new LinkedHashMap<>();
            for (String key : keys) {
                int call = calls.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
                if (!key.equals("nul")) {
                    loaded.put(key, "B-" + key + "#" + call);
                }
            }
            return loaded;
        }
    }

    // a side's loader as an AsyncCacheLoader, its futures completed at once, as the pairs run on the caller's thread,
    // with asyncLoadAll only for a bulk loader, as the builders bulk load only where it is overridden
    private static class AsyncLoader implements AsyncCacheLoader<String, String> {

        final Loader loader;

        AsyncLoader(Loader loader) {
            this.loader = loader;
        }

        static AsyncLoader of(Loader loader, boolean bulk) {
            return bulk ? new BulkAsyncLoader(loader) : new AsyncLoader(loader);
        }

        @Override
        public CompletableFuture<? extends @Nullable String> asyncLoad(String key, Executor executor) {
            try {
                return CompletableFuture.completedFuture(loader.load(key));
            } catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
        }
    }

    private static final class BulkAsyncLoader extends AsyncLoader {

        BulkAsyncLoader(Loader loader) {
            super(loader);
        }

        @Override
        public CompletableFuture<? extends Map<? extends String, ? extends String>> asyncLoadAll(
                Set<? extends String> keys, Executor executor) {
            try {
                return CompletableFuture.completedFuture(loader.loadAll(keys));
            } catch (Exception e) {
                return CompletableFuture.failedFuture(e);
            }
        }
    }

    // completed with a value: what a cache keeps of a future
    private static boolean settled(CompletableFuture<?> future) {
        return future.isDone() && !future.isCompletedExceptionally() && future.join() != null;
    }

    interface Side {
        LoadingCache<String, String> sync();

        AsyncLoadingCache<String, String> async();

        // runs the completion of a future handed over pending, from another thread, while the call waits for it
        default void soon(Runnable completion) {
            CompletableFuture.delayedExecutor(20, TimeUnit.MILLISECONDS).execute(completion);
        }

        // on the ticker both sides share, where times are compared exactly
        @SuppressWarnings("SameReturnValue") // the records' components answer false without one, unseen by the check
        boolean ticking();
    }

    // removal events as the removal listeners report them, from any thread
    private static final class Removals {

        private final List<String> events = new ArrayList<>();

        synchronized void add(String event) {
            events.add(event);
        }

        synchronized int size() {
            return events.size();
        }

        // every event, sorted
        List<String> sorted() {
            return sortedFrom(0, false);
        }

        // the events from the index on, sorted; after an emptying operation (Named) a replacement compared as a removal
        synchronized List<String> sortedFrom(int from, boolean emptied) {
            return events.subList(from, events.size()).stream()
                    .map(event -> emptied ? event.replaceFirst("^REPLACED ", "EXPLICIT ") : event).sorted().toList();
        }
    }

    private record CaffeineSide(LoadingCache<String, String> sync,
                                @Nullable AsyncLoadingCache<String, String> asyncCache,
                                Removals removals, boolean ticking) implements Side {

        @Override
        public AsyncLoadingCache<String, String> async() {
            return java.util.Objects.requireNonNull(asyncCache);
        }
    }

    record DistributedSide(LoadingCache<String, String> sync,
                                   @Nullable AsyncLoadingCache<String, String> asyncCache,
                                   InternalCore<String, String> core, AutoCloseable cache,
                                   boolean ticking) implements Side {

        @Override
        public AsyncLoadingCache<String, String> async() {
            return java.util.Objects.requireNonNull(asyncCache);
        }
    }

    static final class Pair implements AutoCloseable {

        private final CacheBackend backend;
        private final CaffeineSide caffeine;
        final List<DistributedSide> instances = new ArrayList<>();
        private final Removals distributedRemovals = new Removals();
        // the policy variants' ticker, both sides', in nanoseconds; null in the others
        private final @Nullable AtomicLong ticker;
        private final Timing timing;

        Pair(CacheBackend backend, boolean bulkLoader, int instanceCount, DistributionMode mode, boolean async) {
            this(backend, bulkLoader, instanceCount, mode, async, false);
        }

        Pair(CacheBackend backend, boolean bulkLoader, int instanceCount, DistributionMode mode, boolean async,
             boolean deciding) {
            this(backend, bulkLoader, instanceCount, mode, async, deciding, Timing.NONE);
        }

        // deciding: the store's expiry per entry deciding creation and update (DistributedExpiry#creating), an hour, so
        // that every put is decided on a trusted copy or read first and written conditionally; nothing expires
        // meanwhile
        // timing: both sides on one ticker, with expireAfterWrite and expireAfterAccess or a variable Expiry (the
        // policy variants)
        Pair(CacheBackend backend, boolean bulkLoader, int instanceCount, DistributionMode mode, boolean async,
             boolean deciding, Timing timing) {
            this(backend, bulkLoader, instanceCount, mode, async, deciding, timing, false);
        }

        // direct: the store executor runs its tasks in the submitting thread
        Pair(CacheBackend backend, boolean bulkLoader, int instanceCount, DistributionMode mode, boolean async,
             boolean deciding, Timing timing, boolean direct) {
            this.backend = backend;
            this.timing = timing;
            this.ticker = timing.timeless() ? null : new AtomicLong();
            AtomicLong time = ticker;
            Removals caffeineRemovals = new Removals();
            // expiring at the store's maximum age, as every copy of a distributed cache does (no step lasts that long)
            Caffeine<String, String> builder = Caffeine.newBuilder().recordStats().executor(Runnable::run)
                    .removalListener((key, value, cause) ->
                            caffeineRemovals.add(cause + " " + key + "=" + value));
            if (timing == Timing.VARIABLE) {
                builder.expireAfter(VARIABLE_EXPIRY);
            } else if (deciding) {
                // the store's expiry per entry, as Caffeine's equivalent: a lifetime from creation
                builder.expireAfter(Expiry.creating((String key, String value) -> Duration.ofHours(1)));
            } else if (timing != Timing.PLAIN) {
                builder.expireAfterWrite(timing.fixed() ? WRITE_EXPIRY : Duration.ofHours(1));
            }
            if (timing.fixed()) {
                builder.expireAfterAccess(ACCESS_EXPIRY);
            }
            if (timing == Timing.SIZED) {
                builder.maximumWeight(MAXIMUM_WEIGHT).weigher(WEIGHER);
            }
            if (timing == Timing.COUNTED) {
                builder.maximumSize(MAXIMUM_WEIGHT);
            }
            if (timing == Timing.REFRESHING) {
                builder.refreshAfterWrite(REFRESH);
            }
            if (time != null) {
                builder.ticker(time::get);
            }
            Loader caffeineLoader = new Loader(bulkLoader);
            // the policy variants' asynchronous pairs built from an AsyncCacheLoader, the others from a CacheLoader, so
            // that both of the builder's ways are compared (the first found unreached by the oracles' coverage,
            // 2026-12-22)
            boolean fromAsync = async && !timing.timeless();
            if (async) {
                AsyncLoadingCache<String, String> cache = fromAsync
                        ? builder.buildAsync(AsyncLoader.of(caffeineLoader, bulkLoader))
                        : builder.buildAsync(caffeineLoader);
                caffeine = new CaffeineSide(cache.synchronous(), cache, caffeineRemovals, ticker != null);
            } else {
                caffeine = new CaffeineSide(builder.build(caffeineLoader), null, caffeineRemovals, ticker != null);
            }
            Loader distributedLoader = new Loader(bulkLoader); // shared by the instances, as one source
            for (int i = 0; i < instanceCount; i++) {
                Adapter<String, String> adapter = backend::open;
                DistributedCaffeine<String, String> distributed = DistributedCaffeine.newBuilder(adapter)
                        .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                                .withValueSerializer(StringSerializer.ofString()))
                        .withStore(store -> stored(store, timing, deciding).withPollInterval(Duration.ofMillis(10))
                                .withMaximumSize(10_000))
                        .withStore(store -> direct ? store.withExecutor(Runnable::run) : store)
                        .withDistributionMode(mode)
                        .withCaffeine(configurer -> {
                            CaffeineConfigurer<String, String> configured = configurer.recordStats()
                                    .executor(Runnable::run).removalListener((key, value, cause) ->
                                            distributedRemovals.add(cause + " " + key + "=" + value));
                            return timed(configured, timing, time == null ? null : time::get);
                        });
                if (async) {
                    DistributedAsyncLoadingCache<String, String> cache = fromAsync
                            ? distributed.buildAsync(AsyncLoader.of(distributedLoader, bulkLoader))
                            : distributed.buildAsync(distributedLoader);
                    instances.add(new DistributedSide(cache.synchronous(), cache,
                            ((InternalDistributedAsyncLoadingCache<String, String>) cache).core, cache,
                            ticker != null));
                } else {
                    DistributedLoadingCache<String, String> cache = distributed.build(distributedLoader);
                    instances.add(new DistributedSide(cache, null,
                            ((InternalDistributedLoadingCache<String, String>) cache).core, cache,
                            ticker != null));
                }
            }
        }

        void run(int seed, List<Step> operations, boolean compareLocal) {
            List<Step> drawn = new ArrayList<>(operations);
            if (ticker != null) {
                drawn.addAll(background());
            }
            run(seed, STEPS, (step, random) -> drawn.get(random.nextInt(drawn.size())), compareLocal);
        }

        // the operation from each state in turn, with arguments drawn anew each time
        void runFromEachState(int seed, Step operation) {
            // on a real database once per state: what the operations do is the core's, the same on each, and each step waits
            // for the database's messages (12 draws took over five minutes a variant, 2026-12-27)
            int draws = backend.inMemory() == null ? 1 : DRAWS;
            run(seed, 3 * draws * STATES.size(), (step, random) -> switch (step % 3) {
                case 0 -> EMPTIED;
                case 1 -> held(STATES.get(step / 3 % STATES.size()));
                default -> operation;
            }, true);
        }

        private void run(int seed, int steps, BiFunction<Integer, Random, Step> next, boolean compareLocal) {
            Random random = new Random(seed);
            List<String> history = new ArrayList<>();
            // delivery held back over the step before (policy variants): its comparisons wait for this step's
            boolean held = false;
            boolean emptied = false;
            int caffeineRemovalCount = 0;
            int distributedRemovalCount = 0;
            for (int step = 0; step < steps; step++) {
                boolean hold = false;
                if (ticker != null) {
                    ticker.addAndGet(TimeUnit.MILLISECONDS.toNanos(MINIMUM_STEP_MILLIS
                            + random.nextInt(STEP_MILLIS - MINIMUM_STEP_MILLIS + 1)));
                    // the echoes of this step's writes held back until after the next step's call, on a feed of the
                    // in-memory store: applied after a later call, as messages may be
                    hold = !held && backend.inMemory() != null && random.nextInt(5) == 0;
                }
                Step operation = next.apply(step, random);
                Named named = operation.draw.apply(random);
                if (named.description.endsWith(IN_FLIGHT) && backend.inMemory() == null) {
                    continue; // a database's messages cannot be held back (during)
                }
                boolean expires = timing == Timing.VARIABLE && named.expiring != null;
                if (named.description.equals(GAP) || named.description.equals(REVALIDATION) || expires) {
                    // a gap waits until the instance has counted it, which a held delivery would never let happen
                    // (found 2026-12-10: every policy variant on a feed profile hung there): it holds nothing, and a
                    // delivery still held from the step before goes on first; so does a value expiring at once, removed
                    // at the end of its step; and so does a revalidation, done before the next step: where its check of
                    // a copy meets that step's write, in the store and not yet here, it drops the copy, and the write
                    // is a create for Caffeine: EXPLICIT for REPLACED, and the lifetime of a create (found 2026-12-27)
                    hold = false;
                    if (held) {
                        java.util.Objects.requireNonNull(backend.inMemory()).resumeDelivery();
                        held = false;
                    }
                }
                DistributedSide instance = instances.get(random.nextInt(instances.size()));
                history.add((instances.size() > 1 ? "instance " + instances.indexOf(instance) + ": " : "")
                        + (hold ? "[delivery held] " : "") + named.description);
                String where = "seed " + seed + ", step " + step + ": " + named.description
                        + "\nhistory:\n  " + String.join("\n  ", history);

                if (!held) {
                    caffeineRemovalCount = caffeine.removals.size();
                    distributedRemovalCount = distributedRemovals.size();
                    emptied = false;
                }
                emptied |= named.emptying;
                refreshToNothing();
                // the messages of a step that reads while its own load is in flight wait until it is done: the load's
                // own one, or the removal's before it, may drop the load from L1 before the read finds it there, which
                // costs a second load, as documented
                boolean during = named.description.endsWith(IN_FLIGHT) && backend.inMemory() != null && !held;
                if (hold || during) {
                    java.util.Objects.requireNonNull(backend.inMemory()).pauseDelivery();
                }
                Object expected = outcome(named.call, caffeine);
                Object actual = outcome(named.call, instance);
                if (during && !hold) {
                    java.util.Objects.requireNonNull(backend.inMemory()).resumeDelivery();
                }
                String differs = Parity.result(expected, actual);
                if (differs != null) {
                    fail(differs + "\n" + where);
                }
                if (hold) {
                    held = true;
                    settleLocally();
                    continue;
                }
                if (held) {
                    java.util.Objects.requireNonNull(backend.inMemory()).resumeDelivery();
                    held = false;
                }
                settle();
                if (!compareLocal) {
                    continue;
                }
                if (timing == Timing.VARIABLE) {
                    // Caffeine's timer wheel moves in steps of about a second: an entry whose time is lowered to now
                    // in the step of the maintenance before (the instance's write, then its duration) is evicted by
                    // the next one after it, an entry written with that duration at once. Expired for every read
                    // alike; the event compared once both had that maintenance
                    java.util.Objects.requireNonNull(ticker).addAndGet(TimeUnit.SECONDS.toNanos(2));
                    caffeine.sync().cleanUp();
                    instance.sync().cleanUp();
                }
                if (expires) {
                    instance.sync().invalidate(java.util.Objects.requireNonNull(named.expiring));
                    settle();
                }
                // Caffeine records a refresh's load in a callback on its future, which may run just after the future
                // completes for the caller (in Caffeine too, with an asynchronous executor): equal within a second
                List<Long> expectedStats = statsOf(caffeine.sync().stats());
                awaitQuietly(() -> statsOf(instance.sync().stats()).equals(expectedStats));
                List<String> differences = Parity.state(
                        new Parity.State(new TreeMap<>(caffeine.sync().asMap()), expectedStats,
                                caffeine.removals.sortedFrom(caffeineRemovalCount, emptied),
                                ticker == null ? null : policyOf(caffeine.sync(), timing)),
                        new Parity.State(new TreeMap<>(instance.sync().asMap()), statsOf(instance.sync().stats()),
                                distributedRemovals.sortedFrom(distributedRemovalCount, emptied),
                                ticker == null ? null : policyOf(instance.sync(), timing)));
                if (!differences.isEmpty()) {
                    fail(String.join("\n", differences) + "\n" + where + "\nall distributed events: "
                            + distributedRemovals.sorted() + "\nall caffeine events: "
                            + caffeine.removals.sorted());
                }
            }
        }

        // the background work of the cache (the policy variants), nothing on Caffeine's side: a revalidation of every
        // copy (an invalidateAll that keeps every value, as no row is an hour old), and a gap where the store has a feed
        private List<Step> background() {
            return List.of(
                    global("background.revalidation", random -> new Named(REVALIDATION,
                            side -> {
                                if (side instanceof DistributedSide distributed) {
                                    distributed.core().invalidateAllOlderThan(Duration.ofHours(1));
                                }
                                return null;
                            })),
                    global("background.gap", random -> new Named(GAP, side -> {
                        if (side instanceof DistributedSide distributed && reportsGaps()) {
                            // until the instance has reported it: induced, a gap may be reported a poll later, then in
                            // the middle of a later step, whose atomic operation decides again (its function counted
                            // again, as documented)
                            long before = distributed.core().stats().gapCount();
                            backend.induceGap();
                            await(() -> distributed.core().stats().gapCount() > before);
                        }
                        return null;
                    })));
        }

        // no refresh in flight in L1: Caffeine installs or removes a refresh's result in its own callback, which may
        // run after the caller's future completed (a future runs its dependents latest first)
        private static boolean refreshed(DistributedSide instance) {
            return instance.core.l1().synchronous().policy().refreshes().isEmpty();
        }

        // whether the store reports an induced gap: every one but the in-memory store polled (no feed to lose
        // anything)
        private boolean reportsGaps() {
            InMemoryDatabase database = backend.inMemory();
            return database == null || database.profile().changes() != StoreProfile.Changes.SCAN;
        }

        // The refresh of the key the source has no value for, once due, run before the step. Started by the step's own
        // read, it removes the key while the step decides: an atomic method decides on the store after its read, so
        // that putIfAbsent found the value or, the refresh being faster, nothing and put its own. Both are orders of
        // the two, where Caffeine decides in the read itself (seed 59, 2026-12-27)
        private void refreshToNothing() {
            boolean due = caffeine.sync().policy().refreshAfterWrite().map(refresh -> refresh.ageOf("nul")
                    .filter(age -> age.compareTo(refresh.getRefreshesAfter()) >= 0).isPresent()).orElse(false);
            if (due) {
                Call read = side -> side.sync().getIfPresent("nul");
                outcome(read, caffeine);
                instances.forEach(instance -> outcome(read, instance));
                settleLocally();
            }
        }

        // a step whose delivery is held back: every future of L1 settled and timed by Caffeine (the store's
        // deliveries wait)
        private void settleLocally() {
            await(() -> instances.stream().allMatch(instance -> instance.core.isUnreserved() && refreshed(instance)
                    && instance.core.l1().asMap().values().stream().allMatch(CaffeineParityTest::settled))
                    && (caffeine.asyncCache() == null
                    || caffeine.asyncCache().asMap().values().stream().allMatch(CaffeineParityTest::settled)));
        }

        // waits until every write has landed (an async put writes once its future completes), the store has delivered
        // everything and every instance has applied it. Also until a failed or empty future has left each cache:
        // Caffeine removes it in a callback that may run after its caller was woken, so a get right after it may
        // still be answered with it, in Caffeine as in the instances (about one in a hundred, measured); the step
        // after would then compare two outcomes of that race
        private void settle() {
            await(() -> instances.stream().allMatch(instance -> instance.core.l1().asMap().values().stream()
                    .allMatch(CaffeineParityTest::settled)) && backend.isIdle()
                    && instances.stream().allMatch(instance -> instance.core.isQuiescent()
                    && instance.core.isUnreserved() && refreshed(instance))
                    && (caffeine.asyncCache() == null
                    || caffeine.asyncCache().asMap().values().stream().allMatch(CaffeineParityTest::settled)));
        }

        @Override
        public void close() {
            for (DistributedSide instance : instances) {
                try {
                    instance.cache.close();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
            backend.close();
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // comparing

    static Object outcome(Call call, Side side) {
        try {
            return normalize(call.apply(side));
        } catch (RuntimeException e) {
            return "threw " + unwrap(e).getClass().getSimpleName();
        }
    }

    private static Object normalize(@Nullable Object result) {
        if (result == null) {
            return "null";
        }
        if (result instanceof CompletableFuture<?> future) {
            try {
                return normalize(future.get(10, TimeUnit.SECONDS)); // a future of null is Caffeine's null
            } catch (java.util.concurrent.ExecutionException e) {
                return "failed " + unwrap(e.getCause()).getClass().getSimpleName();
            } catch (Exception e) {
                throw new AssertionError("future not completed", e);
            }
        }
        if (result instanceof Map<?, ?> map) {
            Map<String, Object> normalized = new TreeMap<>();
            map.forEach((key, value) -> normalized.put(String.valueOf(key), normalize(value)));
            return normalized;
        }
        if (result instanceof Collection<?> collection) {
            return collection.stream().map(CaffeineParityTest::normalize).map(String::valueOf).sorted().toList();
        }
        return result;
    }

    // a time in nanoseconds: exact on the shared ticker, else in minutes, as the two sides are asked moments apart
    private static long comparable(Side side, long nanos) {
        return side.ticking() ? nanos : TimeUnit.NANOSECONDS.toMinutes(nanos);
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    // what the policy shows of the keys: per expiry its duration, every key's age, and the keys from the oldest and
    // from the youngest, grouped by age (keys of one age, written or read in one call, have no order to compare); the
    // eviction's weight, bound and orders, and the refresh's duration and ages, where configured
    private static List<Object> policyOf(LoadingCache<String, String> cache, Timing timing) {
        List<Object> shown = new ArrayList<>(expirationsOf(cache, timing));
        cache.policy().eviction().ifPresent(eviction -> shown.add(List.of(eviction.weightedSize(),
                eviction.getMaximum(), eviction.coldest(KEYS.size()).keySet(), eviction.hottest(KEYS.size()).keySet())));
        cache.policy().refreshAfterWrite().ifPresent(refresh -> {
            Map<String, String> ages = new TreeMap<>();
            KEYS.forEach(key -> ages.put(key, refresh.ageOf(key).map(Duration::toString).orElse("-")));
            shown.add(List.of(refresh.getRefreshesAfter(), ages));
        });
        return shown;
    }

    // the distributed side's settings of the variants, for the store: its maximum age
    static StoreConfigurer<String, String> stored(StoreConfigurer<String, String> store, Timing timing,
                                                  boolean deciding) {
        if (deciding) {
            return store.expireEverywhereAfter(DistributedExpiry.creating((key, value) -> Duration.ofHours(1)));
        }
        return switch (timing) {
            case STORE_ONLY -> store.expireStoreOnlyAfterWrite(Duration.ofHours(1));
            case UNBOUNDED, PLAIN -> store;
            default -> store.expireEverywhereAfterWrite(Duration.ofHours(1));
        };
    }

    // and for Caffeine: its expiries on the ticker given, its bounds and its refresh
    static CaffeineConfigurer<String, String> timed(CaffeineConfigurer<String, String> configurer, Timing timing,
                                                    @Nullable Ticker ticker) {
        if (timing.timeless()) {
            return configurer;
        }
        CaffeineConfigurer<String, String> ticking = configurer.ticker(java.util.Objects.requireNonNull(ticker));
        if (timing == Timing.VARIABLE) {
            return ticking.expireAfter(VARIABLE_EXPIRY);
        }
        CaffeineConfigurer<String, String> fixed = ticking.expireAfterWrite(WRITE_EXPIRY)
                .expireAfterAccess(ACCESS_EXPIRY);
        return switch (timing) {
            case SIZED -> fixed.maximumWeight(MAXIMUM_WEIGHT).weigher(WEIGHER);
            case COUNTED -> fixed.maximumSize(MAXIMUM_WEIGHT);
            case REFRESHING -> fixed.refreshAfterWrite(REFRESH);
            default -> fixed;
        };
    }

    private static List<Object> expirationsOf(LoadingCache<String, String> cache, Timing timing) {
        if (timing == Timing.VARIABLE) {
            Policy.VarExpiration<String, String> variable = cache.policy().expireVariably().orElseThrow();
            Map<String, String> left = new TreeMap<>();
            KEYS.forEach(key -> left.put(key, variable.getExpiresAfter(key).map(Duration::toString).orElse("-")));
            // ordered by the times shown, not by oldest(): with a variable expiry Caffeine reads its timer wheel,
            // whose buckets (about a minute wide here) keep the order of the last scheduling, not of the time, so a
            // copy scheduled once more at the same time moves within its bucket (found 2026-12-22: Caffeine listed a key
            // 5 s younger first). The times themselves are compared exactly above
            // one snapshot with each entry's time, as a key listed may be gone by a later look
            List<String> byLeft = variable.oldest(entries -> entries
                    .sorted(java.util.Comparator.comparingLong(Policy.CacheEntry::expiresAt))
                    .map(Map.Entry::getKey).toList());
            List<String> byLeftReversed = new ArrayList<>(byLeft);
            java.util.Collections.reverse(byLeftReversed);
            return List.of(left, byTime(byLeft, variable), byTime(byLeftReversed, variable));
        }
        return List.of(expirationOf(cache.policy().expireAfterWrite().orElseThrow()),
                expirationOf(cache.policy().expireAfterAccess().orElseThrow()));
    }

    // the keys in the given order, consecutive ones with the same time left in one sorted group
    private static List<List<String>> byTime(Collection<String> ordered, Policy.VarExpiration<String, String> variable) {
        List<List<String>> groups = new ArrayList<>();
        Duration groupTime = null;
        for (String key : ordered) {
            Duration left = variable.getExpiresAfter(key).orElse(null);
            if (groups.isEmpty() || !java.util.Objects.equals(left, groupTime)) {
                groups.add(new ArrayList<>());
                groupTime = left;
            }
            groups.get(groups.size() - 1).add(key);
        }
        groups.forEach(group -> group.sort(null));
        return groups;
    }

    private static Map<String, Object> expirationOf(Policy.FixedExpiration<String, String> expiration) {
        Map<String, Object> shown = new LinkedHashMap<>();
        shown.put("expiresAfter", expiration.getExpiresAfter());
        Map<String, String> ages = new TreeMap<>();
        KEYS.forEach(key -> ages.put(key, expiration.ageOf(key).map(Duration::toString).orElse("-")));
        shown.put("ages", ages);
        shown.put("oldest", byAge(expiration.oldest(KEYS.size()).keySet(), expiration));
        shown.put("youngest", byAge(expiration.youngest(KEYS.size()).keySet(), expiration));
        return shown;
    }

    // the keys in the given order, consecutive ones of the same age in one sorted group
    private static List<List<String>> byAge(Collection<String> ordered, Policy.FixedExpiration<String, String> expiration) {
        List<List<String>> groups = new ArrayList<>();
        Duration groupAge = null;
        for (String key : ordered) {
            Duration age = expiration.ageOf(key).orElse(null);
            if (groups.isEmpty() || !java.util.Objects.equals(age, groupAge)) {
                groups.add(new ArrayList<>());
                groupAge = age;
            }
            groups.get(groups.size() - 1).add(key);
        }
        groups.forEach(group -> group.sort(null));
        return groups;
    }

    private static List<Long> statsOf(CacheStats stats) {
        return List.of(stats.hitCount(), stats.missCount(), stats.loadSuccessCount(), stats.loadFailureCount(),
                stats.evictionCount());
    }

    // what the operations' bulk functions load: a value for every key asked
    private static Map<String, String> loadedFor(Set<? extends String> keys) {
        Map<String, String> loaded = new LinkedHashMap<>();
        keys.forEach(key -> loaded.put(key, "g-" + key));
        return loaded;
    }

    // a future of the given kind (0 failed, 1 completed with null, 2 pending: completed by the caller after the call,
    // else completed with the value)
    private static CompletableFuture<String> future(int kind, String value) {
        return switch (kind) {
            case 0 -> CompletableFuture.failedFuture(new IllegalArgumentException("failed value"));
            case 1 -> CompletableFuture.completedFuture(null);
            case 2 -> new CompletableFuture<>();
            default -> CompletableFuture.completedFuture(value);
        };
    }

    private static String futureKind(int kind, String value) {
        return switch (kind) {
            case 0 -> "failed";
            case 1 -> "null";
            case 2 -> "pending " + value;
            default -> value;
        };
    }

    // a view method handed a foreign element (FOREIGN), and an entry compared with it
    @SuppressWarnings({"SuspiciousMethodCalls", "RedundantCollectionOperation"}) // each view's own method, as called
    private static Object foreignInViews(Map<String, ?> map, int method,
                                                   Policy.@Nullable CacheEntry<String, String> entry) {
        return switch (method) {
            case 0 -> map.containsValue(FOREIGN);
            case 1 -> map.keySet().contains(FOREIGN);
            case 2 -> map.keySet().remove(FOREIGN);
            case 3 -> map.values().contains(FOREIGN);
            case 4 -> map.values().remove(FOREIGN);
            case 5 -> map.entrySet().contains(FOREIGN);
            case 6 -> map.entrySet().remove(FOREIGN);
            case 7 -> map.containsKey(FOREIGN);
            default -> entry != null && entry.equals(FOREIGN);
        };
    }

    // hands a future of the given kind to the map's atomic operations. A pending one completes once the call returned,
    // or, for compute and merge, from another thread, as the instance waits for it (the store decides), where Caffeine
    // returns at once (documented). None pending over a
    // held value under a variable expiry: Caffeine asks expireAfterCreate for the value it completes with, as the
    // future it held had no time yet, the instance expireAfterUpdate, as it replaces a value (weighed in VISION.md)
    private static @Nullable Object withFuture(Side side, String key, int kind, String value, boolean waitedFor,
                                               Function<CompletableFuture<String>, @Nullable Object> operation) {
        boolean updatesVariably = side.sync().policy().expireVariably().isPresent()
                && side.sync().policy().getIfPresentQuietly(key) != null;
        CompletableFuture<String> handed = future(kind == 2 && updatesVariably ? 3 : kind, value);
        if (!handed.isDone() && waitedFor) {
            side.soon(() -> handed.complete(value));
        }
        Object result = operation.apply(handed);
        handed.complete(value);
        handed.exceptionally(failure -> null).join();
        return result;
    }

    // the future the asynchronous map holds for the key, or one whose value no entry holds where nothing is held
    private static CompletableFuture<String> future(Side side, String key) {
        CompletableFuture<String> held = side.async().asMap().get(key);
        return held != null ? held : CompletableFuture.completedFuture("held by no entry");
    }

    // through the spliterator, as a stream reads a view
    @SuppressWarnings("SimplifyStreamApiCallChains") // the spliterator is what is compared
    private static <T> List<T> streamed(Collection<T> view) {
        return StreamSupport.stream(view.spliterator(), false).toList();
    }

    private static List<String> sorted(Collection<String> values) {
        return values.stream().sorted().toList();
    }

    private static List<String> entries(Collection<Map.Entry<String, String>> entries) {
        return entries.stream().map(entry -> entry.getKey() + "=" + entry.getValue()).sorted().toList();
    }

    // up to a second
    private static void awaitQuietly(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
    }

}
