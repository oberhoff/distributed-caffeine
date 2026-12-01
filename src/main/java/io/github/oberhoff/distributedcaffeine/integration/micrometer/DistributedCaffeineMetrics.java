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

import io.github.oberhoff.distributedcaffeine.DistributedAsyncCache;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedStats;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.FunctionTimer;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;

import java.util.Locale;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;

import static java.util.Objects.requireNonNull;

/**
 * Binds all of a cache instance's metrics to a Micrometer registry, local and distributed, under one cache name and the
 * same tags:
 * <pre>{@code
 * DistributedCaffeineMetrics.monitor(registry, cache, "products", "region", "eu");
 * }</pre>
 * The local metrics are Micrometer's own for Caffeine ({@link CaffeineCacheMetrics}: {@code cache.gets},
 * {@code cache.puts}, {@code cache.evictions}, {@code cache.size} and the others), with their usual meaning: a value
 * found in the store counts as a miss and a load there. The distributed metrics count from
 * {@link DistributedCache#distributedStats()}, each named in the list below:
 * <ul>
 *     <li>{@code cache.store.reads} and {@code cache.store.writes}: the store calls and their time
 *     ({@code storeReadCount} with {@code totalStoreReadTime}, {@code storeWriteCount} with
 *     {@code totalStoreWriteTime});</li>
 *     <li>{@code cache.store.gets}: the keys a load found in the store or not, tagged {@code result} {@code hit}
 *     ({@code storeHitCount}) or {@code miss} ({@code storeMissCount});</li>
 *     <li>{@code cache.source.loads}: the keys loaded from the source, tagged {@code kind} {@code load}
 *     ({@code sourceLoadCount}) or {@code reload} ({@code sourceReloadCount});</li>
 *     <li>{@code cache.store.puts} ({@code putCount}), {@code cache.store.conditional.writes}
 *     ({@code conditionalWriteCount}), {@code cache.store.conflicts} ({@code conflictCount}) and
 *     {@code cache.store.version.refusals} ({@code versionRefusalCount});</li>
 *     <li>{@code cache.store.failures} ({@code storeFailureCount}), {@code cache.store.unknown.outcomes}
 *     ({@code unknownOutcomeCount}), {@code cache.store.calls.refused} ({@code refusedCount}) and
 *     {@code cache.store.guard.opens} ({@code guardOpenCount});</li>
 *     <li>{@code cache.store.unreadable.rows} ({@code unreadableRowCount});</li>
 *     <li>{@code cache.messages}: the messages received, tagged {@code kind} {@code written}, {@code invalidated},
 *     {@code expired} or {@code invalidated_all} ({@code writtenMessageCount} and the others), and
 *     {@code cache.messages.ignored} ({@code ignoredMessageCount});</li>
 *     <li>{@code cache.copies.dropped}: the copies dropped for a change elsewhere, tagged {@code cause}
 *     {@code written} ({@code replacedCount}), {@code invalidated} ({@code invalidatedCount}) or {@code expired}
 *     ({@code expiredCount}), and {@code cache.population.reads} ({@code populationReadCount});</li>
 *     <li>{@code cache.gaps} ({@code gapCount}), {@code cache.interruptions} ({@code interruptionCount}) and
 *     {@code cache.revalidations}, tagged {@code result} {@code kept} ({@code revalidationKeptCount}) or
 *     {@code dropped} ({@code revalidationDroppedCount});</li>
 *     <li>{@code cache.negative.hits} ({@code negativeHitCount}), {@code cache.loads.uncached}
 *     ({@code uncachedLoadCount}) and {@code cache.clock.ahead} ({@code clockAheadCount});</li>
 *     <li>{@code cache.store.maintenance}: the values this instance's maintenance removed from the store, tagged
 *     {@code kind} {@code expired} ({@code maintenanceExpiredCount}) or {@code pruned}
 *     ({@code maintenancePrunedCount}).</li>
 * </ul>
 * Beside them, {@code cache.synchronization.state} is a gauge per state, tagged {@code state} {@code synchronized},
 * {@code degraded} or {@code closed}: 1 for the instance's current state ({@code synchronizationState()}), 0 for the
 * others.
 * {@code cache.store.size} is the estimated number of values in the store ({@code store().estimatedSize()}). A scrape
 * takes the last count from memory, so it never waits for the store, and refreshes it in the background for the next
 * scrape. So a scrape reports the count as of about the previous one, and the store counts at most once per size count
 * interval ({@code withSizeCountInterval}, a minute by default) for all instances together. It is NaN at the first
 * scrape, while the last refresh failed because the store does not answer or the count fails (logged), and once the
 * cache is closed.
 * <p>
 * As with Caffeine, the counts are recorded only if the cache records stats ({@code recordStats()}); otherwise the
 * distributed counts are not bound, only the synchronization state and the store's size, and Micrometer logs a warning
 * about its own meters.
 * Every meter carries the tag {@code cache} with the cache's name. The meters hold the cache weakly and keep answering
 * after it is closed, with its last counts. Requires {@code io.micrometer:micrometer-core}.
 *
 * @author Andreas Oberhoff
 */
public final class DistributedCaffeineMetrics implements MeterBinder {

    // the tags partitioning a count, and the names and values used more than once
    private static final String RESULT = "result";
    private static final String KIND = "kind";
    private static final String CAUSE = "cause";
    private static final String EXPIRED = "expired";
    private static final String MESSAGES = "cache.messages";
    private static final String COPIES_DROPPED = "cache.copies.dropped";

    private final DistributedCache<?, ?> cache;
    private final String cacheName;
    private final Iterable<Tag> tags;

    /**
     * Constructs a binder of a cache's metrics; {@link #bindTo(MeterRegistry)} registers them.
     *
     * @param cache     the cache
     * @param cacheName the cache's name, the value of the tag {@code cache}
     * @param tags      the tags every meter carries besides it
     */
    public DistributedCaffeineMetrics(DistributedCache<?, ?> cache, String cacheName, Iterable<Tag> tags) {
        this.cache = requireNonNull(cache, "cache cannot be null");
        this.cacheName = requireNonNull(cacheName, "cacheName cannot be null");
        this.tags = requireNonNull(tags, "tags cannot be null");
    }

    /**
     * Binds all of a cache's metrics to a registry.
     *
     * @param registry  the registry
     * @param cache     the cache
     * @param cacheName the cache's name, the value of the tag {@code cache}
     * @param tags      the tags every meter carries besides it, as key-value pairs
     * @param <C>       the cache's type
     * @return the cache
     */
    public static <C extends DistributedCache<?, ?>> C monitor(MeterRegistry registry, C cache, String cacheName,
                                                               String... tags) {
        return monitor(registry, cache, cacheName, Tags.of(tags));
    }

    /**
     * Binds all of a cache's metrics to a registry.
     *
     * @param registry  the registry
     * @param cache     the cache
     * @param cacheName the cache's name, the value of the tag {@code cache}
     * @param tags      the tags every meter carries besides it
     * @param <C>       the cache's type
     * @return the cache
     */
    public static <C extends DistributedCache<?, ?>> C monitor(MeterRegistry registry, C cache, String cacheName,
                                                               Iterable<Tag> tags) {
        new DistributedCaffeineMetrics(cache, cacheName, tags).bindTo(registry);
        return cache;
    }

    /**
     * Binds all of an asynchronous cache's metrics to a registry, those of its synchronous view.
     *
     * @param registry  the registry
     * @param cache     the cache
     * @param cacheName the cache's name, the value of the tag {@code cache}
     * @param tags      the tags every meter carries besides it, as key-value pairs
     * @param <C>       the cache's type
     * @return the cache
     */
    public static <C extends DistributedAsyncCache<?, ?>> C monitor(MeterRegistry registry, C cache, String cacheName,
                                                                    String... tags) {
        return monitor(registry, cache, cacheName, Tags.of(tags));
    }

    /**
     * Binds all of an asynchronous cache's metrics to a registry, those of its synchronous view.
     *
     * @param registry  the registry
     * @param cache     the cache
     * @param cacheName the cache's name, the value of the tag {@code cache}
     * @param tags      the tags every meter carries besides it
     * @param <C>       the cache's type
     * @return the cache
     */
    public static <C extends DistributedAsyncCache<?, ?>> C monitor(MeterRegistry registry, C cache, String cacheName,
                                                                    Iterable<Tag> tags) {
        monitor(registry, cache.synchronous(), cacheName, tags);
        return cache;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        // the local part is Micrometer's own, so dashboards built for Caffeine read it unchanged; it adds the tag
        // cache itself, as every meter below does
        bindLocal(cache, registry);
        Tags all = Tags.concat(tags, "cache", cacheName);
        for (SynchronizationState state : SynchronizationState.values()) {
            Gauge.builder("cache.synchronization.state", cache,
                            c -> c.distributedPolicy().synchronizationState() == state ? 1 : 0)
                    .tags(all).tag("state", state.name().toLowerCase(Locale.ROOT))
                    .description("1 for the instance's current synchronization state, 0 for the others")
                    .register(registry);
        }
        // a size, not a count of the stats: bound whether the cache records stats or not, as Caffeine's cache.size
        Gauge.builder("cache.store.size", cache, DistributedCaffeineMetrics::storeSize).tags(all)
                .description("The estimated number of values in the store, as of about the previous scrape")
                .register(registry);
        // not recording, every count stays zero: left out, as Micrometer's Caffeine metrics leave theirs out
        if (!cache.policy().isRecordingStats()) {
            return;
        }
        Meters meters = new Meters(registry, all);
        meters.timer("cache.store.reads", "Read calls that reached the store",
                DistributedStats::storeReadCount, DistributedStats::totalStoreReadTime);
        meters.timer("cache.store.writes", "Write calls that reached the store",
                DistributedStats::storeWriteCount, DistributedStats::totalStoreWriteTime);
        meters.counter("cache.store.gets", RESULT, "hit", "Keys a load found in the store",
                DistributedStats::storeHitCount);
        meters.counter("cache.store.gets", RESULT, "miss", "Keys a load did not find in the store",
                DistributedStats::storeMissCount);
        meters.counter("cache.source.loads", KIND, "load", "Keys loaded from the source",
                DistributedStats::sourceLoadCount);
        meters.counter("cache.source.loads", KIND, "reload", "Keys reloaded from the source",
                DistributedStats::sourceReloadCount);
        meters.counter("cache.store.puts", "Keys written to the store unconditionally",
                DistributedStats::putCount);
        meters.counter("cache.store.conditional.writes",
                "Keys written or removed conditionally on the version read",
                DistributedStats::conditionalWriteCount);
        meters.counter("cache.store.conflicts", "Conditional writes and removals that found another version",
                DistributedStats::conflictCount);
        meters.counter("cache.store.version.refusals",
                "Unconditional writes the store refused for a newer version, written again",
                DistributedStats::versionRefusalCount);
        meters.counter("cache.store.failures", "Store calls that failed", DistributedStats::storeFailureCount);
        meters.counter("cache.store.unknown.outcomes", "Failed write calls whose outcome is unknown",
                DistributedStats::unknownOutcomeCount);
        meters.counter("cache.store.calls.refused", "Store calls refused at once after repeated failures",
                DistributedStats::refusedCount);
        meters.counter("cache.store.guard.opens", "Times repeated failures stopped the calls to the store",
                DistributedStats::guardOpenCount);
        meters.counter("cache.store.unreadable.rows", "Rows whose value could not be deserialized",
                DistributedStats::unreadableRowCount);
        meters.counter(MESSAGES, KIND, "written", "Messages received for keys written anywhere",
                DistributedStats::writtenMessageCount);
        meters.counter(MESSAGES, KIND, "invalidated", "Messages received for keys invalidated anywhere",
                DistributedStats::invalidatedMessageCount);
        meters.counter(MESSAGES, KIND, EXPIRED,
                "Messages received for keys that reached the maximum age", DistributedStats::expiredMessageCount);
        meters.counter(MESSAGES, KIND, "invalidated_all",
                "Messages received for invalidateAll anywhere", DistributedStats::invalidatedAllMessageCount);
        meters.counter("cache.messages.ignored", "Messages for a held key not newer than the copy held",
                DistributedStats::ignoredMessageCount);
        meters.counter(COPIES_DROPPED, CAUSE, "written",
                "Copies dropped, or replaced, because the key was written elsewhere",
                DistributedStats::replacedCount);
        meters.counter(COPIES_DROPPED, CAUSE, "invalidated",
                "Copies dropped because the key was invalidated elsewhere", DistributedStats::invalidatedCount);
        meters.counter(COPIES_DROPPED, CAUSE, EXPIRED,
                "Copies dropped because the key reached the maximum age in the store",
                DistributedStats::expiredCount);
        meters.counter("cache.population.reads", "Keys read from the store to replace a copy written elsewhere",
                DistributedStats::populationReadCount);
        meters.counter("cache.gaps", "Times messages may have been missed, so that the copies were checked",
                DistributedStats::gapCount);
        meters.counter("cache.interruptions", "Times the arrival of messages was interrupted",
                DistributedStats::interruptionCount);
        meters.counter("cache.revalidations", RESULT, "kept", "Copies checked against the store and kept",
                DistributedStats::revalidationKeptCount);
        meters.counter("cache.revalidations", RESULT, "dropped", "Copies checked against the store and dropped",
                DistributedStats::revalidationDroppedCount);
        meters.counter("cache.negative.hits", "Loads answered by negative caching",
                DistributedStats::negativeHitCount);
        meters.counter("cache.loads.uncached", "Loads that returned their value without caching it",
                DistributedStats::uncachedLoadCount);
        meters.counter("cache.clock.ahead", "Versions seen more than a minute ahead of this instance's clock",
                DistributedStats::clockAheadCount);
        meters.counter("cache.store.maintenance", KIND, EXPIRED,
                "Values this instance's maintenance expired in the store", DistributedStats::maintenanceExpiredCount);
        meters.counter("cache.store.maintenance", KIND, "pruned",
                "Values this instance's maintenance removed to keep the store within its maximum size",
                DistributedStats::maintenancePrunedCount);
    }

    // the store's size for cache.store.size, from memory: the count every instance shares, refreshed in the
    // background by the calls (store().estimatedSize()), so a scrape never waits for the store. NaN while there is
    // none (the first scrape, a failed refresh), and for a closed cache rather than an exception, which would fail the
    // scrape of every meter
    @SuppressWarnings("java:S1905") // the cast documents the long's possible precision loss, as java:S9395 asks
    private static double storeSize(DistributedCache<?, ?> cache) {
        if (cache.distributedPolicy().synchronizationState() == SynchronizationState.CLOSED) {
            return Double.NaN;
        }
        try {
            OptionalLong size = cache.distributedPolicy().store().estimatedSize();
            // exact up to 2^53 values
            return size.isPresent() ? (double) size.getAsLong() : Double.NaN;
        } catch (IllegalStateException e) {
            return Double.NaN; // closed meanwhile
        }
    }

    // captures the cache's key and value types, which Micrometer's binder names
    private <K, V> void bindLocal(DistributedCache<K, V> distributed, MeterRegistry registry) {
        new CaffeineCacheMetrics<>(distributed, cacheName, tags).bindTo(registry);
    }

    // the function meters over one snapshot each: distributedStats() sums every counter, cheap at a scrape's pace.
    // Micrometer holds the cache weakly, so binding it keeps no closed or dropped cache alive
    private final class Meters {

        private final MeterRegistry registry;
        private final Tags all;

        Meters(MeterRegistry registry, Tags all) {
            this.registry = registry;
            this.all = all;
        }

        void counter(String name, String description, ToLongFunction<DistributedStats> count) {
            FunctionCounter.builder(name, cache, c -> count.applyAsLong(c.distributedStats()))
                    .tags(all).description(description).register(registry);
        }

        void counter(String name, String tagKey, String tagValue, String description,
                     ToLongFunction<DistributedStats> count) {
            FunctionCounter.builder(name, cache, c -> count.applyAsLong(c.distributedStats()))
                    .tags(all).tag(tagKey, tagValue).description(description).register(registry);
        }

        void timer(String name, String description, ToLongFunction<DistributedStats> count,
                   ToLongFunction<DistributedStats> totalNanos) {
            FunctionTimer.builder(name, cache, c -> count.applyAsLong(c.distributedStats()),
                            c -> totalNanos.applyAsLong(c.distributedStats()), TimeUnit.NANOSECONDS)
                    .tags(all).description(description).register(registry);
        }
    }
}
