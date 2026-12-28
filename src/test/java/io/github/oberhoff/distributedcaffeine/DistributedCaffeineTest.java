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

import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StorageOnlyStore;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.UnaryOperator;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author Andreas Oberhoff
 */
class DistributedCaffeineTest {

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final Adapter<String, String> adapter = settings -> database.openStore("cache");

    @Test
    void the_configuration_reaches_the_builder() {
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter)
                .withCaffeine(caffeine -> caffeine.maximumSize(10))
                .withCaffeine(caffeine -> caffeine.expireAfterWrite(Duration.ofMinutes(1)))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100)
                        .withMaintenanceInterval(Duration.ofSeconds(30)).withHeartbeatInterval(Duration.ofSeconds(5))
                        .withSizeCountInterval(Duration.ofSeconds(20)).withOperationTimeout(Duration.ofSeconds(3)))
                .withDistributionMode(DistributionMode.UPDATE)
                .withNegativeCaching(Duration.ofSeconds(10));

        assertThat(builder.store().maximumAge()).isEqualTo(Duration.ofHours(1));
        assertThat(builder.store().maximumSize()).isEqualTo(100);
        assertThat(builder.store().maintenanceInterval()).isEqualTo(Duration.ofSeconds(30));
        assertThat(builder.store().heartbeatInterval()).isEqualTo(Duration.ofSeconds(5));
        assertThat(builder.store().sizeCountInterval()).isEqualTo(Duration.ofSeconds(20));
        assertThat(DistributedCaffeine.newBuilder(adapter).store().sizeCountInterval()).as("by default")
                .isEqualTo(Duration.ofMinutes(1));
        assertThatThrownBy(() -> builder.withStore(store -> store.withSizeCountInterval(Duration.ZERO)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sizeCountInterval");
        assertThat(builder.store().operationTimeout()).isEqualTo(Duration.ofSeconds(3));
        assertThat(builder.distributionMode()).isEqualTo(DistributionMode.UPDATE);
        assertThat(builder.negativeCachingExpiry()).isEqualTo(Duration.ofSeconds(10));
        assertThat(builder.caffeine().toString()).contains("maximumSize=10");
    }

    @Test
    void a_size_count_interval_not_longer_than_the_operation_timeout_is_refused_at_build() {
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100)
                        .withSizeCountInterval(Duration.ofSeconds(5)).withOperationTimeout(Duration.ofSeconds(5)));

        assertThatThrownBy(builder::build).isInstanceOf(IllegalStateException.class)
                .hasMessage("The size count interval PT5S must be longer than the operation timeout PT5S, or a count "
                        + "that takes the timeout overlaps the next one");
    }

    @Test
    void the_adapter_is_released_on_close_and_on_a_failed_build() {
        Adapter<String, String> open = settings -> database.openStore("cache");
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(open)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100))
                .build();
        assertThat(InternalClaims.isClaimed(open)).isTrue();
        cache.close();
        assertThat(InternalClaims.isClaimed(open)).as("released on close").isFalse();

        Adapter<String, String> failing = settings -> {
            throw new IllegalStateException("cannot open");
        };
        DistributedCaffeine<String, String> failingBuilder = DistributedCaffeine.newBuilder(failing)
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100));
        assertThatThrownBy(failingBuilder::build).isInstanceOf(RuntimeException.class);
        assertThat(InternalClaims.isClaimed(failing)).as("released on a failed build").isFalse();
    }

    @Test
    void closing_empties_the_local_cache_without_notifying_the_removal_listener() {
        java.util.List<String> removed = new java.util.concurrent.CopyOnWriteArrayList<>();
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter)
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run)
                        .removalListener((key, value, cause) -> removed.add(key + "=" + value + ":" + cause)))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100));
        DistributedCache<String, String> cache = builder.build();
        cache.put("k1", "v1");
        cache.put("k2", "v2");
        cache.invalidate("k1");
        // told by the thread that removed the copy: on a store with a feed maybe the one applying the invalidation's
        // own message, still at it when the call returns
        await(() -> !removed.isEmpty());
        assertThat(removed).containsExactly("k1=v1:EXPLICIT");

        cache.close();

        assertThat(removed).as("nothing reported for the copies close() drops").containsExactly("k1=v1:EXPLICIT");
        // the mark belongs to the dropped copies, not to the builder: a cache built again reports as usual
        try (DistributedCache<String, String> again = builder.build()) {
            assertThat(again.get("k2", key -> "loaded")).isEqualTo("v2");
            again.invalidate("k2");
            await(() -> removed.size() > 1);
            assertThat(removed).containsExactly("k1=v1:EXPLICIT", "k2=v2:EXPLICIT");
        }
    }

    @Test
    void defaults() {
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter);

        assertThat(builder.store().maximumAge()).isEqualTo(StoreConfigurer.UNBOUNDED_AGE);
        assertThat(builder.store().maximumSize()).isEqualTo(StoreConfigurer.UNBOUNDED_SIZE);
        assertThat(builder.store().maintenanceInterval()).isEqualTo(Duration.ofMinutes(1));
        assertThat(builder.store().heartbeatInterval()).isEqualTo(Duration.ofSeconds(10));
        assertThat(builder.store().operationTimeout()).isEqualTo(Duration.ofSeconds(10));
        assertThat(builder.distributionMode()).isEqualTo(DistributionMode.INVALIDATE);
        assertThat(builder.negativeCachingExpiry()).isNull();
        assertThat(builder.store().executor()).isNull();
        assertThat(builder.hashProvider()).isNull();
    }

    @Test
    void the_store_bounds_are_optional_and_an_age_beyond_the_cap_is_taken_as_unbounded() {
        DistributedCaffeine<String, String> forever = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.expireEverywhereAfterWrite(ChronoUnit.FOREVER.getDuration()));
        DistributedCaffeine<String, String> atTheCap = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.expireEverywhereAfterWrite(StoreConfigurer.UNBOUNDED_AGE));

        assertThat(forever.store().maximumAge()).isEqualTo(StoreConfigurer.UNBOUNDED_AGE);
        assertThat(atTheCap.store().maximumAge()).isEqualTo(Duration.ofNanos(Long.MAX_VALUE));
        assertThat(StoreConfigurer.UNBOUNDED_AGE.toDays()).as("about 292 years").isEqualTo(106_751);
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .build();
        cache.put("k", "v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");
        cache.close();
    }

    @Test
    void the_store_expiries_are_refused_together_but_for_the_outer_bound_and_each_once() {
        BiFunction<String, String, Duration> perEntry = (key, value) -> Duration.ofMinutes(1);
        Duration hour = Duration.ofHours(1);
        List<UnaryOperator<StoreConfigurer<String, String>>> expiries = List.of(
                store -> store.expireEverywhereAfterWrite(hour),
                store -> store.expireStoreOnlyAfterWrite(hour),
                store -> store.expireEverywhereAfter(DistributedExpiry.writing(perEntry)));
        List<String> names = List.of("expireEverywhereAfterWrite", "expireStoreOnlyAfterWrite",
                "expireEverywhereAfter");
        for (int first = 0; first < expiries.size(); first++) {
            for (int second = 0; second < expiries.size(); second++) {
                UnaryOperator<StoreConfigurer<String, String>> set = expiries.get(first);
                UnaryOperator<StoreConfigurer<String, String>> then = expiries.get(second);
                DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter);
                // the expiry per entry and the one everywhere go together, the latter as the outer bound
                if (first != second && first != 1 && second != 1) {
                    builder.withStore(store -> then.apply(set.apply(store)));
                    continue;
                }
                String expected = first == second ? names.get(second) + " was already set"
                        : names.get(second) + " may not be used with " + names.get(first);
                assertThatThrownBy(() -> builder.withStore(store -> then.apply(set.apply(store))))
                        .isInstanceOf(IllegalStateException.class).hasMessage(expected);
            }
        }
    }

    @Test
    void the_expiry_in_the_store_only_requires_distribution_and_a_short_heartbeat() {
        DistributedCaffeine<String, String> none = DistributedCaffeine.newBuilder(adapter)
                .withDistributionMode(DistributionMode.NONE)
                .withStore(store -> store.expireStoreOnlyAfterWrite(Duration.ofHours(1)));
        assertThatThrownBy(none::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("DistributionMode.NONE");
        DistributedCaffeine<String, String> fifth = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.expireStoreOnlyAfterWrite(Duration.ofSeconds(30)));
        assertThatThrownBy(fifth::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("duration of at least five heartbeat intervals (PT50S), not PT30S");
        // a shorter heartbeat allows a shorter duration; five default intervals are enough
        DistributedCaffeine<String, String> shorter = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireStoreOnlyAfterWrite(Duration.ofSeconds(30))
                        .withHeartbeatInterval(Duration.ofSeconds(6)));
        shorter.build().close();
        DistributedCaffeine<String, String> exact = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireStoreOnlyAfterWrite(Duration.ofSeconds(50)));
        exact.build().close();
        DistributedCaffeine<String, String> minute = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.expireStoreOnlyAfterWrite(Duration.ofHours(1))
                        .withHeartbeatInterval(Duration.ofMinutes(2)));
        assertThatThrownBy(minute::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("heartbeat interval of at most PT1M");
    }

    @Test
    void the_maximum_age_for_the_store_only_spares_three_heartbeat_intervals_from_size_pruning() {
        DistributedCaffeine<String, String> storeOnly = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.expireStoreOnlyAfterWrite(Duration.ofHours(1))
                        .withHeartbeatInterval(Duration.ofSeconds(5)));
        DistributedCaffeine<String, String> usual = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1))
                        .withHeartbeatInterval(Duration.ofSeconds(5)));

        assertThat(storeOnly.pruneGrace(false)).isEqualTo(Duration.ofSeconds(15));
        assertThat(usual.pruneGrace(false)).isEqualTo(InternalMaintenance.PRUNE_GRACE);
    }

    @Test
    void refresh_requires_a_loading_cache() {
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter)
                .withCaffeine(caffeine -> caffeine.refreshAfterWrite(1, TimeUnit.MINUTES))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100));

        assertThatThrownBy(builder::build).isInstanceOf(IllegalStateException.class).hasMessageContaining("refresh");
        assertThatThrownBy(builder::buildAsync).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void invalid_settings_are_rejected_at_once() {
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter);

        assertThatThrownBy(() -> builder.withStore(store -> store.expireEverywhereAfterWrite(Duration.ZERO)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.withStore(store -> store.withMaximumSize(0)))
                .isInstanceOf(IllegalArgumentException.class);
        Duration negative = Duration.ofSeconds(-1);
        assertThatThrownBy(() -> builder.withNegativeCaching(negative))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.withStore(store -> store.expireEverywhereAfterWrite(Duration.ofMinutes(1))
                .expireEverywhereAfterWrite(Duration.ofMinutes(2)))).isInstanceOf(IllegalStateException.class);
        DistributedCaffeine<String, String> withProvider =
                builder.withHashProvider((key, hasher) -> hasher.get().putString("a").getHash());
        assertThatThrownBy(() -> withProvider.withHashProvider((key, hasher) -> hasher.get().putString("b").getHash()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void every_variant_builds() throws Exception {
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter)
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100));

        try (DistributedCache<String, String> cache = builder.build()) {
            assertThat(cache).isNotInstanceOf(DistributedLoadingCache.class);
        }
        try (DistributedLoadingCache<String, String> cache = builder.build(key -> "v")) {
            assertThat(cache.get("k")).isEqualTo("v");
        }
        try (DistributedAsyncCache<String, String> cache = builder.buildAsync()) {
            assertThat(cache).isNotInstanceOf(DistributedAsyncLoadingCache.class);
        }
        try (DistributedAsyncLoadingCache<String, String> cache = builder.buildAsync(key -> "v")) {
            assertThat(cache.get("k").get()).isEqualTo("v");
        }
        try (DistributedAsyncLoadingCache<String, String> cache = builder.buildAsync(
                (key, executor) -> CompletableFuture.completedFuture("async"))) {
            assertThat(cache.get("k").get()).isEqualTo("v");
            assertThat(cache.get("other").get()).isEqualTo("async");
        }
    }

    // an adapter for a store without notifications: storage only, so no distribution

    @Test
    void a_store_without_a_change_feed_serves_a_cache_without_distribution() {
        // an adapter per cache
        try (DistributedCache<String, String> first = storageOnly(
                settings -> new StorageOnlyStore(database.openStore("cache")), DistributionMode.NONE)
                .build();
             DistributedCache<String, String> second = storageOnly(
                     settings -> new StorageOnlyStore(database.openStore("cache")),
                     DistributionMode.NONE).build()) {
            first.put("k", "v");

            assertThat(second.getIfPresent("k")).as("through the store").isEqualTo("v");
        }
    }

    @Test
    void a_store_without_a_change_feed_fails_a_build_with_distribution_and_is_closed() {
        AtomicBoolean closed = new AtomicBoolean();
        Adapter<String, String> storageOnly = settings ->
                new StorageOnlyStore(database.openStore("cache")) {
                    @Override
                    public void close() {
                        closed.set(true);
                        super.close();
                    }
                };

        for (DistributionMode mode : new DistributionMode[]{DistributionMode.INVALIDATE, DistributionMode.UPDATE}) {
            closed.set(false);
            DistributedCaffeine<String, String> builder = storageOnly(storageOnly, mode);

            assertThatThrownBy(builder::build).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("no change feed").hasMessageContaining("DistributionMode.NONE");
            assertThat(closed).isTrue();
        }
    }

    // each call a build makes to its store failing in turn, and the close it leads to failing as well: what the caller
    // is told is why the build failed, the close's failure with it, not instead of it (no test noticed the difference:
    // the blind-spot measurement, 2026-12-26)
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_build_failing_at_any_store_call_tells_why_also_where_the_close_fails(boolean error) {
        int failedBuilds = 0;
        for (int failing = 0; ; failing++) {
            FailingCalls calls = new FailingCalls(failing, error ? new OutOfMemoryError("why") : new StoreException("why", false));
            Adapter<String, String> failingStore = settings -> calls.of(new InMemoryDatabase().openStore("cache"));
            DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(failingStore)
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withStore(store -> store.withExecutor(Runnable::run));
            DistributedCache<String, String> built;
            try {
                built = builder.build();
            } catch (RuntimeException | Error e) {
                failedBuilds++;
                assertThat(e).as("at call " + failing).isSameAs(calls.why);
                assertThat(e.getSuppressed()).as("at call " + failing).containsExactly(calls.closing);
                continue;
            }
            calls.over = true;
            built.close();
            if (!calls.failed) {
                break; // the build makes no further call
            }
        }
        assertThat(failedBuilds).as("builds failed").isPositive();
    }

    private static Class<?>[] interfaces(Object object) {
        List<Class<?>> interfaces = new ArrayList<>();
        for (Class<?> type = object.getClass(); type != null; type = type.getSuperclass()) {
            interfaces.addAll(List.of(type.getInterfaces()));
        }
        return interfaces.stream().distinct().toArray(Class<?>[]::new);
    }

    // a store one of whose calls fails, and its close as well, until over
    private static final class FailingCalls {

        final Throwable why;
        final StoreException closing = new StoreException("the close failed", false);
        final AtomicInteger left;
        volatile boolean failed;
        volatile boolean over;

        FailingCalls(int failing, Throwable why) {
            this.left = new AtomicInteger(failing);
            this.why = why;
        }

        Store of(Store store) {
            return (Store) Proxy.newProxyInstance(Store.class.getClassLoader(),
                    interfaces(store), (proxy, method, arguments) -> {
                        boolean close = method.getName().equals("close") && method.getParameterCount() == 0;
                        if (!over && !close && method.getDeclaringClass() != Object.class && left.getAndDecrement() == 0) {
                            failed = true;
                            throw why;
                        }
                        Object result;
                        try {
                            result = method.invoke(store, arguments);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                        if (close && !over) {
                            throw closing;
                        }
                        return result;
                    });
        }
    }

    private static DistributedCaffeine<String, String> storageOnly(Adapter<String, String> adapter,
                                                                    DistributionMode mode) {
        return DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100))
                .withDistributionMode(mode);
    }

    // the store's settings are the cache's: the adapter receives them

    @Test
    void the_store_is_created_with_the_formats_and_the_operation_timeout_the_cache_configured() {
        AtomicReference<@Nullable StoreSettings> received = new AtomicReference<>();
        Adapter<String, String> recording = settings -> {
            received.set(settings);
            return database.openStore("cache");
        };
        try (DistributedCache<String, String> ignored = DistributedCaffeine.newBuilder(recording)
                // keys as text, values with Fory (the default), as bytes
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(100)
                        .withOperationTimeout(Duration.ofSeconds(7)))
                .build()) {
            assertThat(received.get()).isEqualTo(new StoreSettings(Format.TEXT, Format.BINARY, Duration.ofSeconds(7)));
        }
    }

    @Test
    void the_operation_timeout_must_be_positive() {
        DistributedCaffeine<String, String> builder = DistributedCaffeine.newBuilder(adapter);

        assertThatThrownBy(() -> builder.withStore(store -> store.withOperationTimeout(Duration.ZERO)))
                .isInstanceOf(IllegalArgumentException.class);
        Duration negative = Duration.ofSeconds(-1);
        assertThatThrownBy(() -> new StoreSettings(Format.TEXT, Format.TEXT, negative))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
