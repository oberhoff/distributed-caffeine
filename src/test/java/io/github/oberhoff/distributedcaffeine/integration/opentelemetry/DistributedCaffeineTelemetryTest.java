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
package io.github.oberhoff.distributedcaffeine.integration.opentelemetry;

import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedAsyncCache;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.DistributedExpiry;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.DoublePointData;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.PointData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The integration on the in-memory store, collected by OpenTelemetry's SDK: the local and the distributed instruments,
 * under one name and the same attributes, read from the cache's stats.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@Timeout(30)
class DistributedCaffeineTelemetryTest {

    // every name in the library's namespace: the test names them without it
    private static final String NAMESPACE = "distributed_caffeine.";
    private static final AttributeKey<String> CACHE = AttributeKey.stringKey(NAMESPACE + "cache.name");
    private static final AttributeKey<String> REGION = AttributeKey.stringKey("region");

    // the local instruments, from Caffeine's stats, and the size
    private static final Set<String> LOCAL = Set.of("cache.gets", "cache.loads", "cache.load.time",
            "cache.evictions", "cache.eviction.weight", "cache.size");
    // what a dashboard or an alert watches, registered always (with recorded stats): the Micrometer integration's
    // meters, with the store calls' time as instruments of their own
    private static final Set<String> ALWAYS = Set.of("synchronization.state", "store.size",
            "store.reads", "store.read.time", "store.writes", "store.write.time",
            "store.gets", "source.loads", "store.failures", "store.guard.opens",
            "store.unreadable.rows", "clock.ahead");
    // the features' instruments, registered where the cache was built with them: the Micrometer integration's
    private static final Set<String> FEATURES = Set.of("messages", "copy.drops", "gaps",
            "interruptions", "population.reads", "negative.hits", "store.maintenance",
            "store.renewals", "store.expiry.reads");

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final InMemoryMetricReader reader = InMemoryMetricReader.create();
    private final SdkMeterProvider meterProvider = SdkMeterProvider.builder().registerMetricReader(reader).build();
    private final OpenTelemetrySdk openTelemetry = OpenTelemetrySdk.builder().setMeterProvider(meterProvider).build();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        meterProvider.close();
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

    private Collection<MetricData> collect() {
        return reader.collectAllMetrics();
    }

    private Set<String> names(Collection<MetricData> metrics) {
        return metrics.stream().map(MetricData::getName)
                .map(name -> name.startsWith(NAMESPACE) ? name.substring(NAMESPACE.length()) : name)
                .collect(Collectors.toSet());
    }

    // the points of an instrument whose attributes hold the ones given, the cache's name among them
    private static List<PointData> points(Collection<MetricData> metrics, String name, String... attributes) {
        Map<AttributeKey<String>, String> wanted = new HashMap<>();
        wanted.put(CACHE, "products");
        for (int i = 0; i < attributes.length; i += 2) {
            // the given attributes are the cache's own, the others the library's
            String key = attributes[i].equals("region") ? attributes[i] : NAMESPACE + attributes[i];
            wanted.put(AttributeKey.stringKey(key), attributes[i + 1]);
        }
        return metrics.stream().filter(metric -> metric.getName().equals(NAMESPACE + name))
                .flatMap(metric -> Stream.concat(
                        Stream.<PointData>concat(metric.getLongSumData().getPoints().stream(),
                                metric.getLongGaugeData().getPoints().stream()),
                        metric.getDoubleSumData().getPoints().stream()))
                .filter(point -> wanted.entrySet().stream()
                        .allMatch(entry -> entry.getValue().equals(point.getAttributes().get(entry.getKey()))))
                .toList();
    }

    private static double value(Collection<MetricData> metrics, String name, String... attributes) {
        List<PointData> points = points(metrics, name, attributes);
        assertThat(points).as(name + " " + List.of(attributes)).hasSize(1);
        PointData point = points.get(0);
        if (point instanceof LongPointData longPoint) {
            return (double) longPoint.getValue();
        }
        return ((DoublePointData) point).getValue();
    }

    @Test
    void reports_the_local_and_the_distributed_counts_side_by_side() {
        DistributedCache<String, String> cache = cache();
        DistributedCache<String, String> other = track(builder(CaffeineConfigurer::recordStats).build());

        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products", Attributes.of(REGION, "eu")));
        other.put("k", "v");
        await(() -> cache.distributedStats().writtenMessageCount() >= 1);
        assertThat(cache.get("k", key -> "loaded")).isEqualTo("v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");
        Collection<MetricData> metrics = collect();

        // the local counts, as Caffeine's stats have them: the value from the store a miss there, and a load
        assertThat(value(metrics, "cache.gets", "result", "hit", "region", "eu")).isEqualTo(1);
        assertThat(value(metrics, "cache.gets", "result", "miss")).isEqualTo(1);
        assertThat(value(metrics, "cache.loads", "result", "success")).isEqualTo(1);
        assertThat(value(metrics, "cache.size")).isEqualTo(1);
        // the distributed ones beside them
        assertThat(value(metrics, "store.gets", "result", "hit", "region", "eu")).isEqualTo(1);
        assertThat(value(metrics, "messages", "kind", "written")).isGreaterThanOrEqualTo(1);
        assertThat(value(metrics, "store.reads")).isPositive();
        // in seconds, as of the collection: the store's calls in the background go on since
        assertThat(value(metrics, "store.read.time")).as("in seconds").isPositive()
                .isLessThanOrEqualTo(cache.distributedStats().totalStoreReadTime() / 1e9);
        assertThat(value(metrics, "synchronization.state", "synchronization.state", "synchronized")).isEqualTo(1);
    }

    @Test
    void every_instrument_is_in_the_librarys_scope_with_the_caches_name_and_the_attributes_given() {
        DistributedCache<String, String> cache = cache();
        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products", Attributes.of(REGION, "eu")));
        cache.put("k", "v");

        Collection<MetricData> metrics = collect();

        assertThat(names(metrics)).containsAll(LOCAL);
        assertThat(metrics).allSatisfy(metric -> {
            assertThat(metric.getName()).startsWith(NAMESPACE);
            assertThat(metric.getInstrumentationScopeInfo().getName())
                    .isEqualTo(DistributedCaffeineTelemetry.INSTRUMENTATION_SCOPE);
            assertThat(metric.getInstrumentationScopeInfo().getVersion()).as("as the jar's manifest names it")
                    .isEqualTo(DistributedCaffeineTelemetry.class.getPackage().getImplementationVersion());
            assertThat(metric.getData().getPoints()).allSatisfy(point -> {
                assertThat(point.getAttributes().get(CACHE)).isEqualTo("products");
                assertThat(point.getAttributes().asMap().keySet()).allSatisfy(key -> assertThat(key.getKey())
                        .satisfiesAnyOf(name -> assertThat(name).startsWith(NAMESPACE),
                                name -> assertThat(name).isEqualTo("region")));
                assertThat(point.getAttributes().get(REGION)).isEqualTo("eu");
            });
        });
        // what adds up across instances an up-down counter, the store's size, the same on each, a gauge
        assertThat(metrics).filteredOn(metric -> Set.of(NAMESPACE + "synchronization.state", NAMESPACE + "cache.size")
                        .contains(metric.getName()))
                .hasSize(2).allSatisfy(metric -> assertThat(metric.getLongSumData().isMonotonic()).isFalse());
        assertThat(metrics).filteredOn(metric -> metric.getName().equals(NAMESPACE + "store.size"))
                .allSatisfy(metric -> assertThat(metric.getLongGaugeData().getPoints()).isNotEmpty());
        assertThat(metrics).filteredOn(metric -> metric.getName().endsWith(".time"))
                .allSatisfy(metric -> assertThat(metric.getUnit()).isEqualTo("s"));
    }

    // a cache using none of the features: the instruments watched always, none of a feature that would stay zero
    @Test
    void without_the_features_registers_only_the_instruments_watched_always() {
        DistributedCache<String, String> cache = track(DistributedCaffeine.<String, String>newBuilder(
                        settings -> database.openStore("cache"))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE)
                .build());
        cache.put("k", "v");

        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products"));

        // the store's size once counted: a collection reports none before
        await(() -> !points(collect(), "store.size").isEmpty());
        Set<String> expected = new HashSet<>(LOCAL);
        expected.addAll(ALWAYS);
        assertThat(names(collect())).isEqualTo(expected);
    }

    // a cache using every feature: the instruments of each beside them, interruptions by cause
    @Test
    void with_every_feature_registers_its_instruments_too() {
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

        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products"));

        await(() -> !points(collect(), "store.size").isEmpty());
        Collection<MetricData> metrics = collect();
        Set<String> expected = new HashSet<>(LOCAL);
        expected.addAll(ALWAYS);
        expected.addAll(FEATURES);
        assertThat(names(metrics)).isEqualTo(expected);
        assertThat(value(metrics, "interruptions", "cause", "lost")).isZero();
        assertThat(value(metrics, "interruptions", "cause", "silent")).isZero();
        assertThat(value(metrics, "store.maintenance", "kind", "expired")).isZero();
        assertThat(value(metrics, "store.maintenance", "kind", "pruned")).isZero();
        assertThat(value(metrics, "store.renewals", "result", "failed")).isZero();
    }

    @Test
    void without_recorded_stats_registers_the_sizes_and_the_state_only() {
        DistributedCache<String, String> cache = track(builder(caffeine -> caffeine).build());
        cache.put("k", "v");

        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products"));

        await(() -> !points(collect(), "store.size").isEmpty());
        assertThat(names(collect())).containsExactlyInAnyOrder("cache.size", "synchronization.state",
                "store.size");
    }

    @Test
    void the_instruments_answer_after_close_with_the_last_counts() {
        DistributedCache<String, String> cache = cache();
        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products"));
        cache.put("k", "v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");

        cache.close();

        // the close's own writes among them (the heartbeat's last beat)
        double writes = (double) cache.distributedStats().storeWriteCount();
        Collection<MetricData> metrics = collect();
        assertThat(value(metrics, "synchronization.state", "synchronization.state", "closed")).isEqualTo(1);
        assertThat(value(metrics, "synchronization.state", "synchronization.state", "synchronized")).isZero();
        assertThat(value(metrics, "store.writes")).as("the last count, the put among them")
                .isEqualTo(writes).isPositive();
        assertThat(value(metrics, "cache.gets", "result", "hit")).isEqualTo(1);
        assertThat(points(metrics, "store.size")).as("no count of a closed cache").isEmpty();
    }

    // the registration closed: no instrument reported, the cache untouched; closing again does nothing
    @Test
    void close_unregisters_the_instruments_and_leaves_the_cache() {
        DistributedCache<String, String> cache = cache();
        DistributedCaffeineTelemetry telemetry = DistributedCaffeineTelemetry.monitor(openTelemetry, cache,
                "products");
        DistributedCache<String, String> another = cache();
        track(DistributedCaffeineTelemetry.monitor(openTelemetry, another, "orders"));
        assertThat(points(collect(), "store.writes")).hasSize(1);

        telemetry.close();
        telemetry.close();

        Collection<MetricData> metrics = collect();
        assertThat(points(metrics, "store.writes")).as("none for the cache unregistered").isEmpty();
        assertThat(metrics).as("the other cache's still there").isNotEmpty();
        cache.put("k", "v");
        assertThat(cache.getIfPresent("k")).isEqualTo("v");
    }

    @Test
    void registers_an_asynchronous_cache_through_its_synchronous_view() {
        DistributedAsyncCache<String, String> cache = track(builder(CaffeineConfigurer::recordStats).buildAsync());

        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products"));
        cache.synchronous().put("k", "v");

        Collection<MetricData> metrics = collect();
        assertThat(value(metrics, "store.writes")).as("the put").isPositive();
        assertThat(value(metrics, "synchronization.state", "synchronization.state", "synchronized")).isEqualTo(1);
    }

    @Test
    void the_stores_size_is_the_shared_count_none_at_first_and_none_once_closed() {
        DistributedCache<String, String> cache = cache();
        DistributedCache<String, String> other = track(builder(CaffeineConfigurer::recordStats).build());
        cache.putAll(Map.of("a", "1", "b", "2"));
        track(DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products"));

        assertThat(points(collect(), "store.size")).as("none at the first collection, which never waits")
                .isEmpty();
        await(() -> points(collect(), "store.size").size() == 1
                && value(collect(), "store.size") == 2);
        other.put("c", "3");
        assertThat(value(collect(), "store.size")).as("the count shared for a minute").isEqualTo(2);
        cache.close();
        assertThat(points(collect(), "store.size")).as("no count of a closed cache").isEmpty();
    }
}
