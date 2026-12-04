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

import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.github.oberhoff.distributedcaffeine.DistributedAsyncCache;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedPolicy;
import io.github.oberhoff.distributedcaffeine.DistributedStats;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.BatchCallback;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.MeterBuilder;
import io.opentelemetry.api.metrics.ObservableDoubleMeasurement;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;
import io.opentelemetry.api.metrics.ObservableMeasurement;
import org.jspecify.annotations.Nullable;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.ToDoubleFunction;

import static java.util.Objects.requireNonNull;

/**
 * Registers all of a cache instance's metrics with OpenTelemetry, local and distributed, under one cache name and the
 * same attributes:
 * <pre>{@code
 * DistributedCaffeineTelemetry telemetry = DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products",
 *         Attributes.of(AttributeKey.stringKey("region"), "eu"));
 * }</pre>
 * {@link #close()} unregisters them, for a cache closed before the application ends. The instruments are asynchronous:
 * one callback reads them all at a collection, from one snapshot of the counts, so that they agree with each other, and
 * none is recorded on the cache's own path. Every name is in the library's own namespace,
 * {@code distributed_caffeine.}, as OpenTelemetry's naming guidelines ask of names outside its semantic conventions.
 * The local metrics count from Caffeine's {@code stats()} and {@code estimatedSize()}, with their usual meaning: a
 * value found in the store counts as a miss and a load there.
 * <ul>
 *     <li>{@code distributed_caffeine.cache.gets}: the lookups, with the attribute {@code distributed_caffeine.result}
 *     {@code hit} ({@code hitCount}) or {@code miss} ({@code missCount});</li>
 *     <li>{@code distributed_caffeine.cache.loads} and {@code distributed_caffeine.cache.load.time}: the loads, with
 *     the attribute {@code distributed_caffeine.result} {@code success} ({@code loadSuccessCount}) or {@code failure}
 *     ({@code loadFailureCount}), and their time in seconds ({@code totalLoadTime});</li>
 *     <li>{@code distributed_caffeine.cache.evictions} ({@code evictionCount}) and
 *     {@code distributed_caffeine.cache.eviction.weight} ({@code evictionWeight});</li>
 *     <li>{@code distributed_caffeine.cache.size}: the number of copies this instance holds ({@code estimatedSize()}),
 *     an up-down counter, as it adds up across instances.</li>
 * </ul>
 * The distributed metrics count from {@link DistributedCache#distributedStats()}, in the tiers of the Micrometer
 * integration's meters, each named in the lists below. Always:
 * <ul>
 *     <li>{@code distributed_caffeine.store.reads} and {@code distributed_caffeine.store.writes}: the store calls
 *     ({@code storeReadCount}, {@code storeWriteCount}), and {@code distributed_caffeine.store.read.time} and
 *     {@code distributed_caffeine.store.write.time} their time in seconds ({@code totalStoreReadTime},
 *     {@code totalStoreWriteTime});</li>
 *     <li>{@code distributed_caffeine.store.gets}: the keys a load found in the store or not, with the attribute
 *     {@code distributed_caffeine.result} {@code hit} ({@code storeHitCount}) or {@code miss}
 *     ({@code storeMissCount});</li>
 *     <li>{@code distributed_caffeine.source.loads}: the keys loaded from the source, with the attribute
 *     {@code distributed_caffeine.kind} {@code load} ({@code sourceLoadCount}) or {@code reload}
 *     ({@code sourceReloadCount});</li>
 *     <li>{@code distributed_caffeine.store.failures} ({@code storeFailureCount}) and
 *     {@code distributed_caffeine.store.guard.opens} ({@code guardOpenCount});</li>
 *     <li>{@code distributed_caffeine.store.unreadable.rows} ({@code unreadableRowCount}) and
 *     {@code distributed_caffeine.clock.ahead} ({@code clockAheadCount}).</li>
 * </ul>
 * Only where the cache was built with the feature they count, so that none stays zero for good:
 * <ul>
 *     <li>with distribution (not {@code DistributionMode.NONE}): {@code distributed_caffeine.messages}, the messages
 *     received, with the attribute {@code distributed_caffeine.kind} {@code written}, {@code invalidated},
 *     {@code expired} or {@code invalidated_all} ({@code writtenMessageCount} and the others);
 *     {@code distributed_caffeine.copy.drops}, the copies dropped for a change elsewhere, with the attribute
 *     {@code distributed_caffeine.cause} {@code written} ({@code replacedCount}), {@code invalidated}
 *     ({@code invalidatedCount}) or {@code expired} ({@code expiredCount}); {@code distributed_caffeine.gaps}
 *     ({@code gapCount}); and {@code distributed_caffeine.interruptions}, with the attribute
 *     {@code distributed_caffeine.cause} {@code lost}, as the feed reported it, or {@code silent}, as the heartbeat
 *     found it ({@code interruptionCount} less {@code silenceCount}, and {@code silenceCount});</li>
 *     <li>in {@code DistributionMode.UPDATE}: {@code distributed_caffeine.population.reads}
 *     ({@code populationReadCount});</li>
 *     <li>with negative caching: {@code distributed_caffeine.negative.hits} ({@code negativeHitCount});</li>
 *     <li>{@code distributed_caffeine.store.maintenance}: the values this instance's maintenance removed from the
 *     store, with the attribute {@code distributed_caffeine.kind} {@code expired} with an expiry
 *     ({@code maintenanceExpiredCount}) or {@code pruned} with a maximum size ({@code maintenancePrunedCount});</li>
 *     <li>with a {@code DistributedExpiry}: {@code distributed_caffeine.store.renewals}, the renewals of values' times
 *     after reads, with the attribute {@code distributed_caffeine.result} {@code renewed} ({@code renewedCount}),
 *     {@code refused} ({@code renewalRefusedCount}) or {@code failed} ({@code renewalFailedCount}), and
 *     {@code distributed_caffeine.store.expiry.reads} ({@code expiryReadCount}).</li>
 * </ul>
 * The other counts explain what happened rather than show it, and have no instrument: read them from
 * {@code distributedStats()} where needed ({@code putCount}, {@code conditionalWriteCount}, {@code conflictCount},
 * {@code versionRefusalCount}, {@code unknownOutcomeCount}, {@code refusedCount}, {@code ignoredMessageCount},
 * {@code revalidationKeptCount}, {@code revalidationDroppedCount} and {@code uncachedLoadCount}).
 * <p>
 * Beside them, {@code distributed_caffeine.synchronization.state} is an up-down counter with the attribute
 * {@code distributed_caffeine.synchronization.state} {@code synchronized}, {@code degraded} or {@code closed}: 1 for
 * the instance's current state ({@code synchronizationState()}), 0 for the others, so that the sum across instances
 * counts the instances in each state. {@code distributed_caffeine.store.size} is a gauge of the estimated number of
 * values in the store ({@code store().estimatedSize()}). A collection takes the last count from memory, so it never
 * waits for the store, and refreshes it in the background for the next collection. So a collection reports the count as
 * of about the previous one, and the store counts at most once per size count interval ({@code withSizeCountInterval},
 * a minute by default) for all instances together. It has no value at the first collection, while the last refresh
 * failed because the store does not answer or the count fails (logged), and once the cache is closed.
 * <p>
 * As with Caffeine, the counts are recorded only if the cache records stats ({@code recordStats()}); otherwise only
 * {@code distributed_caffeine.cache.size}, the synchronization state and the store's size are registered. Every value
 * carries the attribute {@code distributed_caffeine.cache.name} with the cache's name. Every instrument belongs to the
 * instrumentation scope {@code io.github.oberhoff.distributed-caffeine}, with the library's version, and counts with a
 * unit ({@code {call}}, {@code {key}}, {@code s} and the others). The instruments hold the cache weakly and keep
 * answering after it is closed, with its last counts, until {@link #close()} unregisters them; once the cache is
 * garbage collected, they report nothing. Register a cache once, under a name of its own or with attributes of its own:
 * OpenTelemetry takes values with the same attributes from two registrations as duplicates. Requires
 * {@code io.opentelemetry:opentelemetry-api}.
 *
 * @author Andreas Oberhoff
 */
public final class DistributedCaffeineTelemetry implements AutoCloseable {

    /**
     * The instrumentation scope of every instrument: the library's name, as its Maven group names it.
     */
    public static final String INSTRUMENTATION_SCOPE = "io.github.oberhoff.distributed-caffeine";

    // the library's namespace for every name, metrics and attributes, as names outside OpenTelemetry's semantic
    // conventions start with their system's name (VISION.md, "OpenTelemetry")
    private static final String NAMESPACE = "distributed_caffeine.";
    // the attributes partitioning a count, and the names, values and units used more than once
    private static final AttributeKey<String> RESULT = AttributeKey.stringKey(NAMESPACE + "result");
    private static final AttributeKey<String> KIND = AttributeKey.stringKey(NAMESPACE + "kind");
    // named after its metric, as the Kubernetes conventions name k8s.pod.status.phase's attribute
    private static final AttributeKey<String> STATE =
            AttributeKey.stringKey(NAMESPACE + "synchronization.state");
    private static final AttributeKey<String> CAUSE = AttributeKey.stringKey(NAMESPACE + "cause");
    private static final String EXPIRED = "expired";
    private static final String WRITTEN = "written";
    private static final String INVALIDATED = "invalidated";
    private static final String CALLS = "{call}";
    private static final String KEYS = "{key}";
    private static final String VALUES = "{value}";
    private static final String COPIES = "{copy}";
    private static final String SECONDS = "s";
    private static final double NANOS_PER_SECOND = 1e9;

    private final WeakReference<DistributedCache<?, ?>> reference;
    private final Attributes attributes;
    // the instruments, and what each observes of a snapshot, gathered while registering; read by the one callback
    private final List<ObservableMeasurement> instruments = new ArrayList<>();
    private final List<Consumer<Snapshot>> observations = new ArrayList<>();
    private boolean recording;
    private @Nullable BatchCallback callback;
    // closed once by close(): OpenTelemetry logs a second close
    private final AtomicBoolean closed = new AtomicBoolean();

    private DistributedCaffeineTelemetry(DistributedCache<?, ?> cache, String cacheName, Attributes attributes) {
        requireNonNull(cache, "cache cannot be null");
        requireNonNull(cacheName, "cacheName cannot be null");
        requireNonNull(attributes, "attributes cannot be null");
        this.reference = new WeakReference<>(cache);
        this.attributes = attributes.toBuilder().put(NAMESPACE + "cache.name", cacheName).build();
    }

    /**
     * Registers all of a cache's metrics with OpenTelemetry.
     *
     * @param openTelemetry the OpenTelemetry instance, whose meter provider takes the instruments
     * @param cache         the cache
     * @param cacheName     the cache's name, the value of the attribute {@code distributed_caffeine.cache.name}
     * @return the registration, whose {@link #close()} unregisters the instruments
     */
    public static DistributedCaffeineTelemetry monitor(OpenTelemetry openTelemetry, DistributedCache<?, ?> cache,
                                                       String cacheName) {
        return monitor(openTelemetry, cache, cacheName, Attributes.empty());
    }

    /**
     * Registers all of a cache's metrics with OpenTelemetry.
     *
     * @param openTelemetry the OpenTelemetry instance, whose meter provider takes the instruments
     * @param cache         the cache
     * @param cacheName     the cache's name, the value of the attribute {@code distributed_caffeine.cache.name}
     * @param attributes    the attributes every instrument's values carry besides it
     * @return the registration, whose {@link #close()} unregisters the instruments
     */
    public static DistributedCaffeineTelemetry monitor(OpenTelemetry openTelemetry, DistributedCache<?, ?> cache,
                                                       String cacheName, Attributes attributes) {
        requireNonNull(openTelemetry, "openTelemetry cannot be null");
        DistributedCaffeineTelemetry telemetry = new DistributedCaffeineTelemetry(cache, cacheName, attributes);
        telemetry.register(meter(openTelemetry), cache);
        return telemetry;
    }

    /**
     * Registers all of an asynchronous cache's metrics with OpenTelemetry, those of its synchronous view.
     *
     * @param openTelemetry the OpenTelemetry instance, whose meter provider takes the instruments
     * @param cache         the cache
     * @param cacheName     the cache's name, the value of the attribute {@code distributed_caffeine.cache.name}
     * @return the registration, whose {@link #close()} unregisters the instruments
     */
    public static DistributedCaffeineTelemetry monitor(OpenTelemetry openTelemetry,
                                                       DistributedAsyncCache<?, ?> cache, String cacheName) {
        return monitor(openTelemetry, cache, cacheName, Attributes.empty());
    }

    /**
     * Registers all of an asynchronous cache's metrics with OpenTelemetry, those of its synchronous view.
     *
     * @param openTelemetry the OpenTelemetry instance, whose meter provider takes the instruments
     * @param cache         the cache
     * @param cacheName     the cache's name, the value of the attribute {@code distributed_caffeine.cache.name}
     * @param attributes    the attributes every instrument's values carry besides it
     * @return the registration, whose {@link #close()} unregisters the instruments
     */
    public static DistributedCaffeineTelemetry monitor(OpenTelemetry openTelemetry,
                                                       DistributedAsyncCache<?, ?> cache, String cacheName,
                                                       Attributes attributes) {
        return monitor(openTelemetry, cache.synchronous(), cacheName, attributes);
    }

    /**
     * Unregisters the instruments: a collection reports none of them from then on. Closing again does nothing. The
     * cache stays as it is; its {@code close()} does not call this.
     */
    @Override
    public void close() {
        BatchCallback registered = callback;
        if (registered != null && closed.compareAndSet(false, true)) {
            registered.close();
        }
    }

    // the library's meter, with its version where the jar's manifest names it (not when run from the classes)
    private static Meter meter(OpenTelemetry openTelemetry) {
        MeterBuilder builder = openTelemetry.meterBuilder(INSTRUMENTATION_SCOPE);
        String version = DistributedCaffeineTelemetry.class.getPackage().getImplementationVersion();
        return version == null ? builder.build() : builder.setInstrumentationVersion(version).build();
    }

    // one callback for every instrument, as OpenTelemetry's own pool metrics register theirs: one snapshot per
    // collection, so that related values agree (a call count and its time), and one registration to close. It holds
    // the cache weakly, as Micrometer's function meters do, so registering it keeps no closed or dropped cache alive;
    // the cache is only read here, to decide which instruments to register
    private void register(Meter meter, DistributedCache<?, ?> cache) {
        Registrar registrar = new Registrar(meter);
        registerGauges(meter, registrar);
        // not recording, every count stays zero: left out, as zeros would read as idle
        recording = cache.policy().isRecordingStats();
        if (recording) {
            registerLocal(registrar);
            registerAlways(registrar);
            // the features' instruments only where the cache was built with them, so that none stays zero for good
            registerFeatures(registrar, cache.distributedPolicy());
        }
        callback = meter.batchCallback(this::observe, instruments.get(0),
                instruments.subList(1, instruments.size()).toArray(ObservableMeasurement[]::new));
    }

    // a collection: one snapshot of the cache, observed by every instrument; nothing once the cache is collected
    private void observe() {
        DistributedCache<?, ?> cache = reference.get();
        if (cache != null) {
            Snapshot snapshot = new Snapshot(cache.distributedPolicy().synchronizationState(), cache.estimatedSize(),
                    storeSize(cache), recording ? cache.distributedStats() : null, recording ? cache.stats() : null);
            for (Consumer<Snapshot> observation : observations) {
                observation.accept(snapshot);
            }
        }
    }

    // the state and the sizes, not counts of the stats: registered whether the cache records stats or not. The state
    // and the copies add up across instances (up-down registrar), the store's size, the same on each, does not (gauge)
    private void registerGauges(Meter meter, Registrar registrar) {
        registrar.observe(meter.upDownCounterBuilder(named("synchronization.state"))
                        .setUnit("{instance}")
                        .setDescription("1 for the instance's current synchronization state, 0 for the others")
                        .buildObserver(),
                (snapshot, measurement) -> {
                    SynchronizationState now = snapshot.state();
                    for (SynchronizationState state : SynchronizationState.values()) {
                        measurement.record(now == state ? 1 : 0, with(STATE, state.name().toLowerCase(Locale.ROOT)));
                    }
                });
        registrar.observe(meter.upDownCounterBuilder(named("cache.size")).setUnit(COPIES)
                        .setDescription("The number of copies this instance holds").buildObserver(),
                (snapshot, measurement) -> measurement.record(snapshot.size(), attributes));
        registrar.observe(meter.gaugeBuilder(named("store.size")).ofLongs().setUnit(VALUES)
                        .setDescription("The estimated number of values in the store, as of about the previous "
                                + "collection").buildObserver(),
                (snapshot, measurement) -> {
                    OptionalLong size = snapshot.storeSize();
                    if (size.isPresent()) {
                        measurement.record(size.getAsLong(), attributes);
                    }
                });
    }

    private void registerAlways(Registrar registrar) {
        // what a dashboard or an alert watches: the store's calls, hits and failures, the source's load, and the
        // health of the values (rows unreadable, clocks ahead). The counts explaining why (conditional writes,
        // conflicts, refusals, unknown outcomes, ignored messages, revalidations, uncached loads) stay in
        // distributedStats() without an instrument (VISION.md, "The metrics as users expect them")
        registrar.count("store.reads", CALLS, "Read calls that reached the store",
                (stats, measurement) -> measurement.record(stats.storeReadCount(), attributes));
        registrar.seconds("store.read.time", "The time of the read calls that reached the store",
                snapshot -> distributedOf(snapshot).totalStoreReadTime());
        registrar.count("store.writes", CALLS, "Write calls that reached the store",
                (stats, measurement) -> measurement.record(stats.storeWriteCount(), attributes));
        registrar.seconds("store.write.time", "The time of the write calls that reached the store",
                snapshot -> distributedOf(snapshot).totalStoreWriteTime());
        registrar.count("store.gets", KEYS, "Keys a load found in the store (hit) or not (miss)",
                (stats, measurement) -> {
                    measurement.record(stats.storeHitCount(), with(RESULT, "hit"));
                    measurement.record(stats.storeMissCount(), with(RESULT, "miss"));
                });
        registrar.count("source.loads", KEYS, "Keys loaded (load) or reloaded (reload) from the source",
                (stats, measurement) -> {
                    measurement.record(stats.sourceLoadCount(), with(KIND, "load"));
                    measurement.record(stats.sourceReloadCount(), with(KIND, "reload"));
                });
        registrar.count("store.failures", CALLS, "Store calls that failed",
                (stats, measurement) -> measurement.record(stats.storeFailureCount(), attributes));
        registrar.count("store.guard.opens", "{open}", "Times repeated failures stopped the calls to the store",
                (stats, measurement) -> measurement.record(stats.guardOpenCount(), attributes));
        registrar.count("store.unreadable.rows", "{row}", "Rows whose value could not be deserialized",
                (stats, measurement) -> measurement.record(stats.unreadableRowCount(), attributes));
        registrar.count("clock.ahead", "{version}",
                "Versions seen more than a minute ahead of this instance's clock",
                (stats, measurement) -> measurement.record(stats.clockAheadCount(), attributes));
    }

    private void registerFeatures(Registrar registrar, DistributedPolicy<?, ?> policy) {
        DistributionMode mode = policy.distributionMode();
        if (mode != DistributionMode.NONE) {
            registerDistribution(registrar, mode);
        }
        if (policy.negativeCaching().isPresent()) {
            registrar.count("negative.hits", KEYS, "Loads answered by negative caching",
                    (stats, measurement) -> measurement.record(stats.negativeHitCount(), attributes));
        }
        DistributedPolicy.Store<?, ?> store = policy.store();
        boolean expiring = store.expireEverywhereAfterWrite().isPresent()
                || store.expireStoreOnlyAfterWrite().isPresent() || store.expireEverywhereVariably().isPresent();
        boolean bounded = store.maximumSize().isPresent();
        if (expiring || bounded) {
            registrar.count("store.maintenance", VALUES,
                    "Values this instance's maintenance expired (expired) or removed to keep the store within its "
                            + "maximum size (pruned)",
                    (stats, measurement) -> {
                        if (expiring) {
                            measurement.record(stats.maintenanceExpiredCount(), with(KIND, EXPIRED));
                        }
                        if (bounded) {
                            measurement.record(stats.maintenancePrunedCount(), with(KIND, "pruned"));
                        }
                    });
        }
        if (store.expireEverywhereVariably().isPresent()) {
            registrar.count("store.renewals", "{renewal}",
                    "Renewals of values' times after reads: renewed, refused (written elsewhere since, or expired), "
                            + "or failed (the copies fall back to their values' time)",
                    (stats, measurement) -> {
                        measurement.record(stats.renewedCount(), with(RESULT, "renewed"));
                        measurement.record(stats.renewalRefusedCount(), with(RESULT, "refused"));
                        measurement.record(stats.renewalFailedCount(), with(RESULT, "failed"));
                    });
            registrar.count("store.expiry.reads", KEYS,
                    "Keys a put read first to tell a creation from an update for the DistributedExpiry",
                    (stats, measurement) -> measurement.record(stats.expiryReadCount(), attributes));
        }
    }

    // with distribution: the messages, the copies they dropped, and the feed's health (gaps, interruptions by cause:
    // lost, as the feed reported it, or silent, as the heartbeat found it); the population's reads in UPDATE mode
    private void registerDistribution(Registrar registrar, DistributionMode mode) {
        registrar.count("messages", "{message}",
                "Messages received for keys written, invalidated or expired anywhere, or for invalidateAll",
                (stats, measurement) -> {
                    measurement.record(stats.writtenMessageCount(), with(KIND, WRITTEN));
                    measurement.record(stats.invalidatedMessageCount(), with(KIND, INVALIDATED));
                    measurement.record(stats.expiredMessageCount(), with(KIND, EXPIRED));
                    measurement.record(stats.invalidatedAllMessageCount(), with(KIND, "invalidated_all"));
                });
        registrar.count("copy.drops", COPIES,
                "Copies dropped, or replaced, because the key was written, invalidated or expired elsewhere",
                (stats, measurement) -> {
                    measurement.record(stats.replacedCount(), with(CAUSE, WRITTEN));
                    measurement.record(stats.invalidatedCount(), with(CAUSE, INVALIDATED));
                    measurement.record(stats.expiredCount(), with(CAUSE, EXPIRED));
                });
        registrar.count("gaps", "{gap}", "Times messages may have been missed, so that the copies were checked",
                (stats, measurement) -> measurement.record(stats.gapCount(), attributes));
        registrar.count("interruptions", "{interruption}",
                "Times the feed reported the arrival of messages lost (lost), or the heartbeat found it silent or its "
                        + "checks refused (silent)",
                (stats, measurement) -> {
                    measurement.record(stats.interruptionCount() - stats.silenceCount(), with(CAUSE, "lost"));
                    measurement.record(stats.silenceCount(), with(CAUSE, "silent"));
                });
        if (mode == DistributionMode.UPDATE) {
            registrar.count("population.reads", KEYS,
                    "Keys read from the store to replace a copy written elsewhere",
                    (stats, measurement) -> measurement.record(stats.populationReadCount(), attributes));
        }
    }

    // the local counts from Caffeine's stats, as OpenTelemetry has no instrumentation of Caffeine of its own
    private void registerLocal(Registrar registrar) {
        registrar.local("cache.gets", "{lookup}", "Lookups that found a copy (hit) or not (miss)",
                (stats, measurement) -> {
                    measurement.record(stats.hitCount(), with(RESULT, "hit"));
                    measurement.record(stats.missCount(), with(RESULT, "miss"));
                });
        registrar.local("cache.loads", "{load}", "Loads that succeeded (success) or failed (failure)",
                (stats, measurement) -> {
                    measurement.record(stats.loadSuccessCount(), with(RESULT, "success"));
                    measurement.record(stats.loadFailureCount(), with(RESULT, "failure"));
                });
        registrar.seconds("cache.load.time", "The time of the loads",
                snapshot -> localOf(snapshot).totalLoadTime());
        registrar.local("cache.evictions", COPIES, "Copies evicted",
                (stats, measurement) -> measurement.record(stats.evictionCount(), attributes));
        registrar.local("cache.eviction.weight", "{weight}", "The weight of the copies evicted",
                (stats, measurement) -> measurement.record(stats.evictionWeight(), attributes));
    }

    // a metric's name in the library's namespace
    private static String named(String name) {
        return NAMESPACE + name;
    }

    private Attributes with(AttributeKey<String> key, String value) {
        return attributes.toBuilder().put(key, value).build();
    }

    // the store's size for distributed_caffeine.store.size, from memory: the count every instance shares, refreshed
    // in the background by the calls (store().estimatedSize()), so a collection never waits for the store. None while
    // there is none (the first collection, a failed refresh), and none for a closed cache rather than an exception
    private static OptionalLong storeSize(DistributedCache<?, ?> cache) {
        if (cache.distributedPolicy().synchronizationState() == SynchronizationState.CLOSED) {
            return OptionalLong.empty();
        }
        try {
            return cache.distributedPolicy().store().estimatedSize();
        } catch (IllegalStateException e) {
            return OptionalLong.empty(); // closed meanwhile
        }
    }

    // the stats of a snapshot, there wherever an instrument reading them is registered: only with recordStats()
    private static DistributedStats distributedOf(Snapshot snapshot) {
        return requireNonNull(snapshot.distributed(), "registered only with recorded stats");
    }

    private static CacheStats localOf(Snapshot snapshot) {
        return requireNonNull(snapshot.local(), "registered only with recorded stats");
    }

    // one collection's view of the cache: its state and sizes, and the distributed and the local stats each summed
    // once, if recorded
    private record Snapshot(SynchronizationState state, long size, OptionalLong storeSize,
                            @Nullable DistributedStats distributed, @Nullable CacheStats local) {
    }

    // a recorder of one or more values of an instrument from one snapshot of the distributed stats
    @FunctionalInterface
    private interface Recorder {
        void observe(DistributedStats stats, ObservableLongMeasurement measurement);
    }

    // the instruments, each with what it observes of a snapshot, gathered for the one callback
    private final class Registrar {

        private final Meter meter;

        Registrar(Meter meter) {
            this.meter = meter;
        }

        <M extends ObservableMeasurement> void observe(M instrument, BiConsumer<Snapshot, M> observation) {
            instruments.add(instrument);
            observations.add(snapshot -> observation.accept(snapshot, instrument));
        }

        void count(String name, String unit, String description, Recorder recorder) {
            observe(meter.counterBuilder(named(name)).setUnit(unit).setDescription(description).buildObserver(),
                    (snapshot, measurement) -> recorder.observe(distributedOf(snapshot), measurement));
        }

        void local(String name, String unit, String description,
                   BiConsumer<CacheStats, ObservableLongMeasurement> recorder) {
            observe(meter.counterBuilder(named(name)).setUnit(unit).setDescription(description).buildObserver(),
                    (snapshot, measurement) -> recorder.accept(localOf(snapshot), measurement));
        }

        void seconds(String name, String description, ToDoubleFunction<Snapshot> totalNanos) {
            ObservableDoubleMeasurement instrument = meter.counterBuilder(named(name)).ofDoubles().setUnit(SECONDS)
                    .setDescription(description).buildObserver();
            observe(instrument, (snapshot, measurement) -> measurement.record(
                    totalNanos.applyAsDouble(snapshot) / NANOS_PER_SECOND, attributes));
        }
    }
}
