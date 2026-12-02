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
package io.github.oberhoff.distributedcaffeine.integration.micrometer;

import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedAsyncCache;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.DistributedExpiry;
import io.github.oberhoff.distributedcaffeine.DistributedStats;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.micrometer.core.instrument.FunctionTimer;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.within;

/**
 * The combined binder on the in-memory store: Micrometer's Caffeine meters and the distributed ones, under one name and
 * the same tags, read from the cache's stats.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@Timeout(30)
class DistributedCaffeineMetricsTest {

    // Micrometer's own meters for a Caffeine cache that is not a LoadingCache
    private static final Set<String> LOCAL = Set.of("cache.gets", "cache.puts", "cache.evictions",
            "cache.eviction.weight", "cache.size");

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        registry.close();
    }

    private DistributedCaffeine<String, String> builder(UnaryOperator<CaffeineConfigurer<String, String>> caffeine) {
        return DistributedCaffeine.<String, String>newBuilder(settings -> database.openStore("cache"))
                .withCaffeine(caffeine::apply)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(Duration.ofHours(1)).withMaximumSize(1_000));
    }

    private DistributedCache<String, String> cache() {
        return track(builder(CaffeineConfigurer::recordStats).build());
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private double count(String name, String... tags) {
        return registry.get(name).tags("cache", "products").tags(tags).functionCounter().count();
    }

    private double state(String state) {
        return registry.get("cache.synchronization.state").tags("cache", "products", "state", state).gauge().value();
    }

    @Test
    void binds_the_local_and_the_distributed_meters_under_one_name_and_the_same_tags() {
        DistributedCache<String, String> cache = cache();
        DistributedCache<String, String> other = cache();

        DistributedCaffeineMetrics.monitor(registry, cache, "products", "region", "eu");
        other.put("k", "v");
        await(() -> cache.distributedStats().writtenMessageCount() >= 1);
        assertThat(cache.get("k", key -> "loaded")).isEqualTo("v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");

        // Micrometer's Caffeine meters, as for a plain Caffeine cache: the value from the store a miss there
        assertThat(registry.get("cache.gets").tags("cache", "products", "region", "eu", "result", "hit")
                .functionCounter().count()).isEqualTo(1);
        assertThat(registry.get("cache.gets").tags("cache", "products", "result", "miss").functionCounter().count())
                .isEqualTo(1);
        assertThat(registry.get("cache.size").tags("cache", "products").gauge().value()).isEqualTo(1);
        // the distributed ones beside them
        assertThat(count("cache.store.gets", "result", "hit", "region", "eu")).isEqualTo(1);
        assertThat(count("cache.store.gets", "result", "miss")).isZero();
        assertThat(count("cache.source.loads", "kind", "load")).isZero();
        assertThat(count("cache.messages", "kind", "written")).isGreaterThanOrEqualTo(1);
        FunctionTimer reads = registry.get("cache.store.reads").tags("cache", "products").functionTimer();
        assertThat(reads.count()).isEqualTo((double) cache.distributedStats().storeReadCount()).isPositive();
        assertThat(reads.totalTime(TimeUnit.NANOSECONDS))
                // nanoseconds through Micrometer's base unit, seconds, and back: equal up to rounding
                .isCloseTo((double) cache.distributedStats().totalStoreReadTime(), within(1.0));
        assertThat(state("synchronized")).isEqualTo(1);
        assertThat(state("degraded")).isZero();
        assertThat(state("closed")).isZero();
        // every meter carries the cache's name and the tags given
        assertThat(registry.getMeters()).allSatisfy(meter -> assertThat(meter.getId().getTags())
                .containsAll(Tags.of("cache", "products", "region", "eu")));
    }

    // what a dashboard or an alert watches, bound always (with recorded stats)
    private static final Set<String> ALWAYS = Set.of("cache.synchronization.state", "cache.store.size",
            "cache.store.reads", "cache.store.writes", "cache.store.gets", "cache.source.loads", "cache.store.failures",
            "cache.store.guard.opens", "cache.store.unreadable.rows", "cache.clock.ahead");
    // the features' meters, bound where the cache was built with them
    private static final Set<String> FEATURES = Set.of("cache.messages", "cache.copies.dropped", "cache.gaps",
            "cache.interruptions", "cache.population.reads", "cache.negative.hits", "cache.store.maintenance",
            "cache.store.renewals", "cache.store.expiry.reads");
    // the counts behind the meters, and those deliberately without one (diagnosis, read from distributedStats())
    private static final Set<String> METERED = Set.of("storeReadCount", "totalStoreReadTime", "storeWriteCount",
            "totalStoreWriteTime", "storeHitCount", "storeMissCount", "sourceLoadCount", "sourceReloadCount",
            "storeFailureCount", "guardOpenCount", "unreadableRowCount", "clockAheadCount", "writtenMessageCount",
            "invalidatedMessageCount", "expiredMessageCount", "invalidatedAllMessageCount", "replacedCount",
            "invalidatedCount", "expiredCount", "gapCount", "interruptionCount", "silenceCount", "populationReadCount",
            "negativeHitCount", "maintenanceExpiredCount", "maintenancePrunedCount", "renewedCount",
            "renewalRefusedCount", "renewalFailedCount", "expiryReadCount");
    private static final Set<String> WITHOUT_METER = Set.of("putCount", "conditionalWriteCount", "conflictCount",
            "versionRefusalCount", "unknownOutcomeCount", "refusedCount", "ignoredMessageCount", "revalidatedCount",
            "revalidationKeptCount", "revalidationDroppedCount", "uncachedLoadCount");

    private Set<String> distributedMeters() {
        return registry.getMeters().stream().map(meter -> meter.getId().getName())
                .filter(name -> !LOCAL.contains(name)).collect(Collectors.toSet());
    }

    // a cache using none of the features: the meters watched always, none of a feature that would stay zero
    @Test
    void without_the_features_binds_only_the_meters_watched_always() {
        DistributedCache<String, String> cache = track(DistributedCaffeine.<String, String>newBuilder(
                        settings -> database.openStore("cache"))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE)
                .build());

        DistributedCaffeineMetrics.monitor(registry, cache, "products");

        assertThat(distributedMeters()).isEqualTo(ALWAYS);
    }

    // a cache using every feature: the meters of each beside them, interruptions by cause
    @Test
    void with_every_feature_binds_its_meters_too() {
        DistributedCache<String, String> cache = track(DistributedCaffeine.<String, String>newBuilder(
                        settings -> database.openStore("cache"))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.UPDATE)
                .withNegativeCaching(Duration.ofMinutes(1))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfter(DistributedExpiry.accessing((key, value) -> Duration.ofHours(1)))
                        .expireEverywhereAfterWrite(Duration.ofHours(2)).withMaximumSize(1_000))
                .build());

        DistributedCaffeineMetrics.monitor(registry, cache, "products");

        Set<String> expected = new HashSet<>(ALWAYS);
        expected.addAll(FEATURES);
        assertThat(distributedMeters()).isEqualTo(expected);
        assertThat(count("cache.interruptions", "cause", "lost")).isZero();
        assertThat(count("cache.interruptions", "cause", "silent")).isZero();
        assertThat(count("cache.store.maintenance", "kind", "expired")).isZero();
        assertThat(count("cache.store.maintenance", "kind", "pruned")).isZero();
    }

    // every count is decided: behind a meter, or explaining what happened and read from distributedStats() without
    // one, so that a new count is not left out by accident
    @Test
    void every_count_has_a_meter_or_is_kept_for_diagnosis() {
        Set<String> counts = Arrays.stream(DistributedStats.class.getMethods())
                .filter(method -> method.getReturnType() == long.class && method.getParameterCount() == 0)
                .map(Method::getName).collect(Collectors.toSet());

        Set<String> decided = new HashSet<>(METERED);
        decided.addAll(WITHOUT_METER);
        assertThat(counts).isEqualTo(decided);
        assertThat(METERED).doesNotContainAnyElementsOf(WITHOUT_METER);
    }

    @Test
    void without_recorded_stats_binds_the_state_and_the_stores_size_of_the_distributed_meters_only() {
        DistributedCache<String, String> cache = track(builder(caffeine -> caffeine).build());

        DistributedCaffeineMetrics.monitor(registry, cache, "products");

        // Micrometer's own as it binds them for any Caffeine cache without stats, which differs by its version
        assertThat(registry.getMeters()).extracting(meter -> meter.getId().getName())
                .filteredOn(name -> !LOCAL.contains(name))
                .containsOnly("cache.synchronization.state", "cache.store.size");
    }

    @Test
    void the_meters_answer_after_close_with_the_last_counts() {
        DistributedCache<String, String> cache = cache();
        DistributedCaffeineMetrics.monitor(registry, cache, "products");
        cache.put("k", "v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");
        double writes = writes();

        cache.close();

        // a scrape reads every meter: none may throw, or the scrape of the whole registry fails
        for (Meter meter : registry.getMeters()) {
            assertThatCode(meter::measure).as(meter.getId().toString()).doesNotThrowAnyException();
        }
        assertThat(state("closed")).isEqualTo(1);
        assertThat(state("synchronized")).isZero();
        assertThat(writes()).as("the last count, the put among them").isEqualTo(writes).isPositive();
        assertThat(registry.get("cache.gets").tags("cache", "products", "result", "hit").functionCounter().count())
                .isEqualTo(1);
    }

    @Test
    void binds_an_asynchronous_cache_through_its_synchronous_view() {
        DistributedAsyncCache<String, String> cache = track(builder(CaffeineConfigurer::recordStats).buildAsync());

        assertThat(DistributedCaffeineMetrics.monitor(registry, cache, "products")).isSameAs(cache);
        cache.synchronous().put("k", "v");

        assertThat(writes()).as("the put").isPositive();
        assertThat(state("synchronized")).isEqualTo(1);
    }

    // the write calls that reached the store (a put, and the heartbeat's beats)
    private double writes() {
        return registry.get("cache.store.writes").tags("cache", "products").functionTimer().count();
    }

    @Test
    void the_stores_size_is_the_shared_count_none_at_first_and_none_once_closed() {
        DistributedCache<String, String> cache = cache();
        DistributedCache<String, String> other = cache();
        cache.putAll(Map.of("a", "1", "b", "2"));
        DistributedCaffeineMetrics.monitor(registry, cache, "products");
        Gauge size = registry.get("cache.store.size").tags("cache", "products").gauge();

        assertThat(size.value()).as("none at the first scrape, which never waits").isNaN();
        await(() -> size.value() == 2);
        other.put("c", "3");
        assertThat(size.value()).as("the count shared for a minute").isEqualTo(2);
        await(() -> other.distributedPolicy().store().estimatedSize().isPresent());
        assertThat(other.distributedPolicy().store().estimatedSize()).as("the same on every instance").hasValue(2);
        cache.close();
        assertThat(size.value()).as("no count of a closed cache").isNaN();
    }
}
