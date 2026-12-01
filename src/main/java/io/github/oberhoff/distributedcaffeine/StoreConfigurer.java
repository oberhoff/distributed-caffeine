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

import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;

import static java.util.Objects.requireNonNull;

/**
 * The bounds of the shared store and how the cache works with it. Every setting is optional: without a maximum age or
 * a maximum size the store is unbounded in that respect, as a Caffeine cache is without its bounds; every other setting
 * has a default that suits most uses.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @author Andreas Oberhoff
 */
public final class StoreConfigurer<K, V> {

    static final Duration DEFAULT_MAINTENANCE_INTERVAL = Duration.ofMinutes(1);
    static final Duration DEFAULT_SIZE_COUNT_INTERVAL = Duration.ofMinutes(1);
    static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(10);
    static final Duration DEFAULT_POLL_INTERVAL = Duration.ofSeconds(1);
    // the maximum age without one set, and the largest one taken (a larger one is lowered to it): the largest duration
    // in nanoseconds a long holds, about 292 years, which the core and the stores compute with (Duration#toNanos)
    static final Duration UNBOUNDED_AGE = Duration.ofNanos(Long.MAX_VALUE);
    // the maximum size without one set: no size pruning
    static final long UNBOUNDED_SIZE = -1;

    private @Nullable Duration maximumAge;
    private @Nullable BiFunction<K, V, Duration> maximumAgePerEntry;
    private long maximumSize = UNBOUNDED_SIZE;
    private boolean maximumAgeForStoreOnly;
    private Duration operationTimeout = StoreSettings.DEFAULT_OPERATION_TIMEOUT;
    private @Nullable Executor executor;
    private Duration maintenanceInterval = DEFAULT_MAINTENANCE_INTERVAL;
    private Duration sizeCountInterval = DEFAULT_SIZE_COUNT_INTERVAL;
    private Duration heartbeatInterval = DEFAULT_HEARTBEAT_INTERVAL;
    private Duration pollInterval = DEFAULT_POLL_INTERVAL;
    private boolean failFast;

    StoreConfigurer() {
    }

    /**
     * Sets how long a value is valid, counted from its write by the store's clock: the time after which a read calls
     * the source again. The store never returns an older value, and every instance drops its copy of it at that age,
     * however its own expiry is set and whatever the distribution mode, also if a change never reaches the instance, so
     * an outdated copy is served no longer than that (unless {@link #withMaximumAgeForStoreOnly()}). A local
     * {@code expireAfterWrite} or {@code expireAfterAccess} longer than it fails the build. Maintenance removes the
     * value from the store within about one maintenance interval after. Without a local expiry set
     * ({@code expireAfterWrite} or {@code expireAfter}), the local copies expire at the maximum age, and
     * {@code policy().expireAfterWrite()} shows it. Adjustable at runtime through
     * {@link DistributedPolicy.Store#maximumAge()}.
     * May not be combined with {@link #withMaximumAgePerEntry(BiFunction)}.
     * Optional: unbounded by default, as with {@code ChronoUnit.FOREVER.getDuration()}.
     *
     * @param maximumAge the maximum age (positive)
     * @return this configurer
     */
    public StoreConfigurer<K, V> withMaximumAge(Duration maximumAge) {
        requireNonNull(maximumAge, "maximumAge cannot be null");
        if (maximumAge.isNegative() || maximumAge.isZero()) {
            throw new IllegalArgumentException("maximumAge must be positive");
        }
        if (this.maximumAge != null) {
            throw new IllegalStateException("maximumAge was already set to " + this.maximumAge);
        }
        if (maximumAgePerEntry != null) {
            throw new IllegalStateException("maximumAge may not be used with maximumAgePerEntry");
        }
        this.maximumAge = maximumAge.compareTo(UNBOUNDED_AGE) > 0 ? UNBOUNDED_AGE : maximumAge;
        return this;
    }

    /**
     * Sets how long each value is valid, computed from its key and value on every write and counted from that write by
     * the store's clock, as Caffeine's {@code expireAfter(Expiry.writing(...))} is for the local copies. As with
     * {@link #withMaximumAge(Duration)}, the store never returns an older value, and every instance drops its copy at
     * the value's maximum age after its write at the latest, whatever the distribution mode; maintenance removes it from
     * the store within about one maintenance interval after. Every write sets the age anew, whatever the key held
     * before; a function changed later applies to later writes. A duration is taken as at least zero (expired at once)
     * and at most {@code ChronoUnit.FOREVER.getDuration()}, which never expires. The function runs in the writing
     * thread on every write of a value ({@code put}, a load, the atomic {@code asMap()} methods, a refresh) and should
     * be fast. A lifetime counted from a value's first write rather than its last is kept in the value: its creation
     * time, carried over by {@code asMap().compute(...)}, and the function returning what is left of it. May not be
     * combined with {@link #withMaximumAge(Duration)} or {@link #withMaximumAgeForStoreOnly()}.
     * Optional: none by default.
     *
     * @param maximumAge the maximum age of a key's value
     * @return this configurer
     * @throws IllegalStateException if it or a maximum age for all values was set already
     */
    public StoreConfigurer<K, V> withMaximumAgePerEntry(
            BiFunction<? super K, ? super V, Duration> maximumAge) {
        requireNonNull(maximumAge, "maximumAge cannot be null");
        if (maximumAgePerEntry != null) {
            throw new IllegalStateException("maximumAgePerEntry was already set");
        }
        if (this.maximumAge != null) {
            throw new IllegalStateException("maximumAgePerEntry may not be used with maximumAge");
        }
        maximumAgePerEntry = maximumAge::apply;
        return this;
    }

    /**
     * Sets how many values the store keeps for this cache. Beyond it, the oldest writes are removed periodically,
     * without notifying the instances, which may keep their copies. Values younger than a few seconds are kept (three
     * heartbeat intervals with {@link #withMaximumAgeForStoreOnly()}), so a cache that replaces its whole size faster
     * than that briefly holds more. Optional: unbounded by default.
     *
     * @param maximumSize the maximum number of values (positive)
     * @return this configurer
     */
    public StoreConfigurer<K, V> withMaximumSize(long maximumSize) {
        if (maximumSize <= 0) {
            throw new IllegalArgumentException("maximumSize must be positive");
        }
        if (this.maximumSize != UNBOUNDED_SIZE) {
            throw new IllegalStateException("maximumSize was already set to " + this.maximumSize);
        }
        this.maximumSize = maximumSize;
        return this;
    }

    /**
     * Applies the maximum age to the store only: a value expires in the store as set, but the local copies expire as
     * their Caffeine expiry says, not bounded by it, and the store's expiry does not drop them. A miss reads the store
     * as before, so a value written or loaded elsewhere within the maximum age is taken from it; later, a miss calls
     * the source. For local copies meant to live longer than the store should keep values. Nothing bounds how long a
     * copy is served if a change never reaches its instance and the loss goes unnoticed; once a loss is noticed, copies
     * whose values expired in the store are dropped. The atomic {@code asMap()} methods stay atomic across instances,
     * at one read more. Requires distribution (not {@link DistributionMode#NONE}) and a maximum age ({@link
     * #withMaximumAge(Duration)}, not one per entry) of at least five heartbeat intervals: 50 seconds with the default
     * interval, shorter with a shorter one. Values written in the last three heartbeat intervals are kept beyond the
     * maximum size.
     *
     * @return this configurer
     */
    public StoreConfigurer<K, V> withMaximumAgeForStoreOnly() {
        maximumAgeForStoreOnly = true;
        return this;
    }

    /**
     * Sets how long an operation waits for the store before it fails; without a bound, a network that silently stops
     * carrying would block callers for good. It bounds every call that reaches the store (a local miss, a write, a load
     * writing its value) and the checks when the cache is built. A read that times out fails. A write that times out
     * has an unknown outcome: {@code put} fails, while the atomic {@code asMap()} methods, loads and refreshes repeat
     * it and fail only if they cannot recognize their own write. With a JDBC connection pool, set the pool's wait for a
     * connection (such as HikariCP's {@code connectionTimeout}, 30 seconds by default) no higher, or an exhausted pool
     * keeps callers waiting longer. One wait it does not bound: a driver writing through a blocking socket (the JDBC
     * drivers, MongoDB's default transport, Jedis) has no timeout for sending, so a write too large for the socket's
     * buffer, such as a large {@code putAll}, sent to a server that vanished without closing the connection, waits
     * until the operating system gives up (about 15 minutes on Linux, {@code net.ipv4.tcp_retries2}).
     * Optional: 10 seconds by default.
     *
     * @param operationTimeout the timeout (positive)
     * @return this configurer
     */
    public StoreConfigurer<K, V> withOperationTimeout(Duration operationTimeout) {
        requireNonNull(operationTimeout, "operationTimeout cannot be null");
        if (operationTimeout.isNegative() || operationTimeout.isZero()) {
            throw new IllegalArgumentException("operationTimeout must be positive");
        }
        this.operationTimeout = operationTimeout;
        return this;
    }

    /**
     * Makes building fail when the store cannot be reached, instead of starting without it. By default, a cache whose
     * store does not answer when it is built (the connection refused, the host unknown, no answer within the operation
     * timeout) starts as during an outage and connects in the background: misses load from the source, writes fail,
     * and {@link DistributedPolicy#synchronizationState()} is {@code DEGRADED} until the store is reached; values
     * loaded meanwhile are checked against the store then. So an application restarted while its store is down still
     * starts. With this setting the build throws instead, as does every build for a store that answers but cannot be
     * used (a schema that does not match, missing rights): for applications that should not start while their store is
     * out of reach, rather than run {@code DEGRADED} until it is reached. Optional: off by default.
     *
     * @return this configurer
     */
    public StoreConfigurer<K, V> withFailFast() {
        failFast = true;
        return this;
    }

    /**
     * Sets the executor for the cache's blocking store calls, such as virtual threads on Java 21 or later. It must run
     * each task on another thread than the submitting one (not {@code Runnable::run}). Owned and closed by the caller.
     * Optional: a pool of daemon threads by default. Once {@code distributedPolicy().store().estimatedSize()} was
     * called, the count of the store's values runs on it too, one at a time, for up to the operation timeout
     * ({@link #withOperationTimeout(Duration)}): an executor with very few threads waits for it meanwhile.
     *
     * @param executor the executor
     * @return this configurer
     */
    public StoreConfigurer<K, V> withExecutor(Executor executor) {
        this.executor = requireNonNull(executor, "executor cannot be null");
        return this;
    }

    /**
     * Sets how often values beyond the maximum age or size are removed from the store, with ±20 % jitter.
     * Optional: 1 minute by default.
     *
     * @param maintenanceInterval the interval (positive)
     * @return this configurer
     */
    public StoreConfigurer<K, V> withMaintenanceInterval(Duration maintenanceInterval) {
        requireNonNull(maintenanceInterval, "maintenanceInterval cannot be null");
        if (maintenanceInterval.isNegative() || maintenanceInterval.isZero()) {
            throw new IllegalArgumentException("maintenanceInterval must be positive");
        }
        this.maintenanceInterval = maintenanceInterval;
        return this;
    }

    /**
     * Sets how often the store counts its values for {@code distributedPolicy().store().estimatedSize()} at most, for
     * all instances together: a floor, as the calls set the pace, and nothing is counted while nobody calls. Longer
     * than the operation timeout ({@link #withOperationTimeout(Duration)}), checked when the cache is built. Optional:
     * 1 minute by default.
     *
     * @param sizeCountInterval the interval (positive)
     * @return this configurer
     */
    public StoreConfigurer<K, V> withSizeCountInterval(Duration sizeCountInterval) {
        requireNonNull(sizeCountInterval, "sizeCountInterval cannot be null");
        if (sizeCountInterval.isNegative() || sizeCountInterval.isZero()) {
            throw new IllegalArgumentException("sizeCountInterval must be positive");
        }
        this.sizeCountInterval = sizeCountInterval;
        return this;
    }

    /**
     * Sets how often each instance checks that it still receives the changes made elsewhere, with ±20 % jitter. Changes
     * can stop arriving without any error; such a silence is noticed within about two intervals, and until the changes
     * arrive again, every read checks its copy against the store. Ignored without distribution. At most a minute with
     * {@link #withMaximumAgeForStoreOnly()}. Optional: 10 seconds by default.
     *
     * @param heartbeatInterval the interval (positive)
     * @return this configurer
     */
    public StoreConfigurer<K, V> withHeartbeatInterval(Duration heartbeatInterval) {
        requireNonNull(heartbeatInterval, "heartbeatInterval cannot be null");
        if (heartbeatInterval.isNegative() || heartbeatInterval.isZero()) {
            throw new IllegalArgumentException("heartbeatInterval must be positive");
        }
        this.heartbeatInterval = heartbeatInterval;
        return this;
    }

    /**
     * Sets how often each instance asks the store for changes, for stores that cannot announce them (MariaDB, MySQL):
     * changes made elsewhere arrive within about an interval, at one query per interval and instance. Ignored by the
     * other adapters and without distribution. At most half the heartbeat interval. Optional: 1 second by default.
     *
     * @param pollInterval the interval (positive)
     * @return this configurer
     */
    public StoreConfigurer<K, V> withPollInterval(Duration pollInterval) {
        requireNonNull(pollInterval, "pollInterval cannot be null");
        if (pollInterval.isNegative() || pollInterval.isZero()) {
            throw new IllegalArgumentException("pollInterval must be positive");
        }
        this.pollInterval = pollInterval;
        return this;
    }

    Duration maximumAge() {
        return maximumAge != null ? maximumAge : UNBOUNDED_AGE;
    }

    @Nullable BiFunction<K, V, Duration> maximumAgePerEntry() {
        return maximumAgePerEntry;
    }

    boolean maximumAgeForStoreOnly() {
        return maximumAgeForStoreOnly;
    }

    // whether no maximum age was set (maximumAge() then returns the unbounded one)
    boolean unboundedAge() {
        return maximumAge == null;
    }

    long maximumSize() {
        return maximumSize;
    }

    Duration operationTimeout() {
        return operationTimeout;
    }

    @Nullable Executor executor() {
        return executor;
    }

    Duration maintenanceInterval() {
        return maintenanceInterval;
    }

    Duration sizeCountInterval() {
        return sizeCountInterval;
    }

    Duration heartbeatInterval() {
        return heartbeatInterval;
    }

    Duration pollInterval() {
        return pollInterval;
    }

    boolean failFast() {
        return failFast;
    }
}
