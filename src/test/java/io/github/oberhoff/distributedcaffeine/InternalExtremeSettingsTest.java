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

import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every option taking a duration, a size or a count, at the ends of its range (negative, nothing, the least, below a
 * millisecond, what nanoseconds hold, more than that), alone and with every other one: either the builder refuses it,
 * saying why, or the cache built works: it answers what was put, computed and loaded, or nothing where that may have
 * expired, within a bound, and closes. The options are found by reflection, so one added later is tried as well.
 * <p>
 * The audit's second round (2026-12-25) found four by reading, as every other test sets ordinary values: an expiry or an
 * interval of forever overflowing at the build, a timeout below a millisecond taken for none.
 *
 * @author Andreas Oberhoff
 */
@Timeout(900)
class InternalExtremeSettingsTest {

    private static final long ENDS_WITHIN_SECONDS = 20;
    private static final List<Duration> DURATIONS = List.of(Duration.ofNanos(-1), Duration.ZERO, Duration.ofNanos(1),
            Duration.ofNanos(999_999), Duration.ofNanos(Long.MAX_VALUE), Duration.ofNanos(Long.MAX_VALUE).plusNanos(1),
            Duration.ofSeconds(Long.MAX_VALUE, 999_999_999));
    private static final List<Long> LONGS = List.of(-1L, 0L, 1L, Long.MAX_VALUE);
    // a capacity is allocated at once, so none beyond a small one, as with Caffeine
    private static final List<Integer> INTS = List.of(-1, 0, 1);

    // an option at a value; where: the builder itself, or the part of it the option belongs to
    private record Setting(Method option, Object value) {

        private void set(DistributedCaffeine<String, String> builder) throws Throwable {
            if (option.getDeclaringClass() == DistributedCaffeine.class) {
                invoke(builder);
                return;
            }
            Throwable[] failure = new Throwable[1];
            if (option.getDeclaringClass() == StoreConfigurer.class) {
                builder.withStore(store -> {
                    failure[0] = failureOf(store);
                    return store;
                });
            } else {
                builder.withCaffeine(caffeine -> {
                    failure[0] = failureOf(caffeine);
                    // a maximum weight is refused without one, as with Caffeine
                    return option.getName().equals("maximumWeight") && failure[0] == null
                            ? caffeine.weigher((key, value) -> 1) : caffeine;
                });
            }
            if (failure[0] != null) {
                throw failure[0];
            }
        }

        private @Nullable Throwable failureOf(Object target) {
            try {
                invoke(target);
                return null;
            } catch (Throwable e) {
                return e;
            }
        }

        private void invoke(Object target) throws Throwable {
            try {
                option.invoke(target, value);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        @Override
        public String toString() {
            return option.getName() + "(" + value + ")";
        }
    }

    private static List<List<Setting>> options() {
        List<List<Setting>> options = new ArrayList<>();
        for (Class<?> type : List.of(DistributedCaffeine.class, StoreConfigurer.class, CaffeineConfigurer.class)) {
            Arrays.stream(type.getDeclaredMethods())
                    .filter(method -> Modifier.isPublic(method.getModifiers()) && method.getParameterCount() == 1)
                    .sorted(Comparator.comparing(Method::toString))
                    .forEach(method -> {
                        List<?> values = Map.of(Duration.class, DURATIONS, long.class, LONGS, int.class, INTS)
                                .getOrDefault(method.getParameterTypes()[0], List.of());
                        if (!values.isEmpty()) {
                            options.add(values.stream().map(value -> new Setting(method, value)).toList());
                        }
                    });
        }
        return options;
    }

    @ParameterizedTest
    @ValueSource(strings = {"mongodb", "jdbc"}) // a store with a change feed, and one polled
    @Covers(operations = {Operation.READ, Operation.LOAD, Operation.WRITE, Operation.ATOMIC})
    @SuppressWarnings({"resource", // shut down at the end
            "JavaPrintToLogpoint"}) // what was refused is part of the result
    void every_extreme_value_is_refused_or_works(String profile) throws Exception {
        List<List<Setting>> cases = new ArrayList<>();
        List<List<Setting>> options = options();
        for (int one = 0; one < options.size(); one++) {
            options.get(one).forEach(setting -> cases.add(List.of(setting)));
            for (int other = one + 1; other < options.size(); other++) {
                for (Setting first : options.get(one)) {
                    options.get(other).forEach(second -> cases.add(List.of(first, second)));
                }
            }
        }
        ExecutorService runners = Executors.newFixedThreadPool(2 * Runtime.getRuntime().availableProcessors());
        Map<String, List<String>> failures = new TreeMap<>();
        Map<String, Integer> working = new TreeMap<>();
        Map<String, Integer> refused = new TreeMap<>();
        try {
            for (DistributionMode mode : new DistributionMode[]{DistributionMode.NONE, DistributionMode.INVALIDATE}) {
                List<Future<String>> outcomes = cases.stream()
                        .map(settings -> runners.submit(() -> run(settings, profile, mode))).toList();
                for (int i = 0; i < cases.size(); i++) {
                    String outcome = outcomes.get(i).get();
                    for (Setting setting : cases.get(i)) {
                        working.merge(setting.option().getName(), outcome.equals("works") ? 1 : 0, Integer::sum);
                        refused.merge(setting.option().getName(), outcome.equals("refused") ? 1 : 0, Integer::sum);
                    }
                    if (!outcome.equals("works") && !outcome.equals("refused")) {
                        failures.computeIfAbsent(outcome, ignored -> new ArrayList<>()).add(mode + " " + cases.get(i));
                    }
                }
            }
        } finally {
            runners.shutdownNow();
        }
        System.out.println("EXTREME " + profile + ": " + 2 * cases.size() + " cases, " + failures.size()
                + " kinds of failure; working " + working + "; refused " + refused);
        failures.forEach((failure, of) -> System.out.println("EXTREME   " + of.size() + " x " + failure + ": "
                + of.subList(0, Math.min(3, of.size()))));
        assertThat(failures).isEmpty();
        // each option was both used and refused at some value
        assertThat(working).as("working").allSatisfy((name, count) -> assertThat(count).as(name).isPositive());
        assertThat(refused).as("refused").allSatisfy((name, count) -> assertThat(count).as(name).isPositive());
    }

    // an option of Caffeine's alone is refused where plain Caffeine refuses it, and nowhere else: in the test above a
    // value refused for no reason passes (an expiry of forever was, until the audit's second round)
    @Test
    @Covers(operations = Operation.WRITE)
    void an_option_of_caffeine_is_refused_where_caffeine_refuses_it() throws Exception {
        int compared = 0;
        for (List<Setting> settings : options()) {
            for (Setting setting : settings) {
                if (setting.option().getDeclaringClass() == CaffeineConfigurer.class) {
                    Caffeine<Object, Object> plain = Caffeine.newBuilder();
                    String expected = "works";
                    try {
                        plain.getClass().getMethod(setting.option().getName(), setting.option().getParameterTypes())
                                .invoke(plain, setting.value());
                    } catch (InvocationTargetException e) {
                        expected = "refused";
                    }
                    assertThat(run(List.of(setting), "mongodb", DistributionMode.INVALIDATE)).as(setting.toString())
                            .isEqualTo(expected);
                    compared++;
                }
            }
        }
        assertThat(compared).isGreaterThan(20);
    }

    // what a long interval turns into: beyond 73 years the jitter overflowed, a negative delay, so that the task meant to
    // run never ran without a pause; no answer of a cache shows that
    @ParameterizedTest
    @ValueSource(longs = {1, 1_000, 60_000_000_000L, Long.MAX_VALUE / 5, Long.MAX_VALUE / 4, Long.MAX_VALUE / 3,
            Long.MAX_VALUE / 2, Long.MAX_VALUE})
    @Covers(operations = Operation.WRITE)
    @SuppressWarnings({"SuspiciousInvocationHandlerImplementation", // asked for these two methods only
            "FutureReturnValueIgnored"}) // it schedules nothing, only takes the interval
    void an_interval_of_any_length_is_kept_within_its_jitter(long nanos) {
        for (long random : new long[]{0, Long.MAX_VALUE}) { // the least, and the most
            AtomicReference<Duration> scheduled = new AtomicReference<>();
            InternalEnvironment environment = (InternalEnvironment) Proxy.newProxyInstance(
                    InternalEnvironment.class.getClassLoader(), new Class<?>[]{InternalEnvironment.class},
                    (proxy, method, arguments) -> {
                        if (method.getName().equals("random")) {
                            return Math.min(random, (long) arguments[0] - 1);
                        }
                        scheduled.set((Duration) arguments[1]);
                        return null;
                    });
            InternalMaintenance.schedule(environment, () -> {
            }, Duration.ofNanos(nanos));
            // an interval cut to 73 years is long enough
            double interval = (double) Math.min(nanos, Long.MAX_VALUE / 4);
            assertThat((double) scheduled.get().toNanos()).isBetween(Math.floor(interval * 0.79), interval * 1.21);
        }
    }

    private static String run(List<Setting> settings, String profile, DistributionMode mode) {
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.of(profile));
        DistributedCaffeine<String, String> builder = DistributedCaffeine
                .newBuilder(InternalCoreTest.<String, String>offered(ignored -> database.openStore("cache")))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(mode);
        CompletableFuture<String> outcome = new CompletableFuture<>();
        Thread thread = new Thread(() -> outcome.complete(outcome(settings, builder)), "extreme");
        thread.setDaemon(true);
        thread.start();
        try {
            return outcome.get(ENDS_WITHIN_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            StackTraceElement[] stack = thread.getStackTrace();
            return "hangs at " + (stack.length == 0 ? "?" : Arrays.stream(stack)
                    .filter(element -> element.getClassName().contains("distributedcaffeine")).findFirst()
                    .map(String::valueOf).orElse(stack[0].toString()));
        } catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String outcome(List<Setting> settings, DistributedCaffeine<String, String> builder) {
        DistributedLoadingCache<String, String> cache;
        try {
            for (Setting setting : settings) {
                setting.set(builder);
            }
            cache = builder.build(key -> "loaded");
        } catch (IllegalArgumentException | IllegalStateException | UnsupportedOperationException e) {
            // refused, by us or as Caffeine refuses it, which does not always say why
            return "refused";
        } catch (Throwable e) {
            return "the build fails with " + e + at(e);
        }
        try (cache) {
            cache.put("k", "v");
            String wrong = unlessOneOf("getIfPresent", cache.getIfPresent("k"), "v", "loaded", null);
            wrong = wrong != null ? wrong : unlessOneOf("get", cache.get("k"), "v", "loaded");
            wrong = wrong != null ? wrong : unlessOneOf("get of another", cache.get("l"), "loaded");
            wrong = wrong != null ? wrong : unlessOneOf("compute", cache.asMap().compute("k", (k, old) -> old + "c"),
                    "vc", "loadedc", "nullc");
            cache.invalidate("k");
            // a refresh running meanwhile may find the removal in the store, ask the source after it, and write what
            // the source has by then (14 times in 1,200,000 with an interval of a nanosecond, 2026-12-31)
            boolean refreshes = settings.stream().anyMatch(setting -> setting.option().getName()
                    .equals("refreshAfterWrite"));
            wrong = wrong != null ? wrong : unlessOneOf("getIfPresent once removed", cache.getIfPresent("k"),
                    null, refreshes ? "loaded" : null);
            cache.putAll(Map.of("m", "v"));
            cache.invalidateAll();
            cache.cleanUp();
            return wrong != null ? wrong : "works";
        } catch (StoreException e) {
            return "a call fails with " + e;
        } catch (RuntimeException | Error e) {
            return "a call fails with " + e + at(e);
        }
    }

    private static String at(Throwable failure) {
        return Arrays.stream(failure.getStackTrace())
                .filter(element -> element.getClassName().contains("distributedcaffeine")).findFirst()
                .map(element -> " at " + element).orElse("");
    }

    private static @Nullable String unlessOneOf(String call, @Nullable String answer, @Nullable String... allowed) {
        return Arrays.asList(allowed).contains(answer) ? null : call + " answers " + answer;
    }
}
