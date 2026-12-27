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

import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.Awaiting;
import io.github.oberhoff.distributedcaffeine.testing.Calm;
import io.github.oberhoff.distributedcaffeine.testing.SilencingProxy;
import io.github.oberhoff.distributedcaffeine.testing.TestHashes;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The same situations on every adapter, with the same outcome: the exception, its flags and the gist of its message,
 * so that the adapters cannot drift apart again (the situation matrix of 2026-11-08). What only one store has stays in
 * its own tests.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("resource") // every cache and hook a test opens is closed after it (@AfterEach)
public abstract class AdapterConformanceTest {

    // fewer places to cut a connection at, for the CI (-Dconformance.quick=true); all of them in the nightly. Redisson
    // sends a call again after 1.5 s: with all of them its cuts alone took six minutes, and the Redis groups of the CI
    // passed their 30 (2026-12-27)
    private static final boolean QUICK = Boolean.getBoolean("conformance.quick");
    private static final Duration SHORT = Duration.ofSeconds(2);
    // at least twice the polled stores' poll interval (1 s), checked at build time
    private static final Duration BEAT = Duration.ofSeconds(2);
    // the connect's backoff grows to 30 s, plus a check of the store bounded by the operation timeout
    private static final Duration CONNECT = Duration.ofSeconds(60);
    // an outage spanning several of the connect's attempts (the backoff starts at 250 ms and doubles)
    private static final Duration LONG_OUTAGE = Duration.ofSeconds(6);
    // a build that cannot reach the store: a few checks, each bounded by the operation timeout, but Redisson with lazy
    // initialization connects inside its first command, synchronously and with its own retries (four by default,
    // about 16 s against a server that is out)
    private static final Duration BUILD = Duration.ofSeconds(30);

    private final List<AutoCloseable> closeables = new ArrayList<>();

    /**
     * Returns the store's side of the situations, on a fresh place.
     *
     * @return the store's hooks
     */
    protected abstract AdapterConformance conformance();

    @AfterEach
    void closeAll() throws Exception {
        for (int i = closeables.size() - 1; i >= 0; i--) {
            closeables.get(i).close();
        }
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private DistributedCache<String, String> build(Adapter<String, String> adapter) {
        return build(adapter, false);
    }

    private DistributedCache<String, String> build(Adapter<String, String> adapter, boolean failFast) {
        DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> failFast ? store.withOperationTimeout(SHORT).withFailFast()
                        : store.withOperationTimeout(SHORT))
                .build();
        closeables.add(cache);
        return cache;
    }

    // retryable is what starts a cache without its store (VISION.md, "Starting without the store"), so an adapter
    // must classify a server it cannot reach so
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_store_that_cannot_be_reached_fails_the_build_as_retryable_with_fail_fast() {
        AdapterConformance store = track(conformance());
        assertThatThrownBy(() -> build(store.unreachable(), true))
                .isInstanceOfSatisfying(StoreException.class, e -> {
                    assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isTrue();
                    assertThat(e.isOutcomeUnknown()).as("nothing written").isFalse();
                });
    }

    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_store_that_cannot_be_reached_starts_the_cache_without_it() {
        AdapterConformance store = track(conformance());
        DistributedCache<String, String> cache = build(store.unreachable());

        assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
        assertThat(cache.get("k", key -> "source")).isEqualTo("source");
    }

    // a server reached through a proxy (SilencingProxy), so that a test can pause it or stop it without touching it
    private SilencingProxy proxy(AdapterConformance store) throws IOException {
        InetSocketAddress server = store.server();
        assumeTrue(server != null, "the store is not reached through one address");
        return track(new SilencingProxy(server.getHostString(), server.getPort()));
    }

    /**
     * Asserts a cache started without its store, as an outage while running is held to (InternalRecoveryTest):
     * {@code DEGRADED}, a miss loaded from the source and a write refused, each at once.
     *
     * @param started the cache
     */
    public static void startsDegraded(DistributedCache<String, String> started) {
        assertThat(started.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
        long before = System.nanoTime();
        assertThat(started.get("held", key -> "source")).as("a miss loads from the source").isEqualTo("source");
        assertThatThrownBy(() -> started.put("refused", "while out")).as("a write is refused")
                .isInstanceOf(StoreException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - before)).as("waiting for no store")
                .isLessThan(Duration.ofMillis(500));
    }

    /**
     * Asserts a cache started without its store recovering once connected, with another instance on the same place
     * that stored {@code "stored"} under {@code "held"} before: the value loaded meanwhile gives way to the stored
     * one, and changes travel both ways. Writes are repeated until the store takes them, as in the restart suites: a
     * store back from a restart may fail a first write with its outcome unknown (a pooler's stale connection).
     *
     * @param other   the other instance
     * @param started the cache started without its store
     * @param within  how long the connect may take
     */
    public static void recovers(DistributedCache<String, String> other, DistributedCache<String, String> started,
                                Duration within) {
        recovers(other, started, within, () -> "");
    }

    /**
     * Asserts the same as {@link #recovers(DistributedCache, DistributedCache, Duration)}, a failure describing the
     * store's state as well: for a topology of several servers, what each one is and holds of {@code "held"} (two
     * servers both taking writes as primaries leave each cache in step with its own, which no cache can notice).
     *
     * @param other   the other instance
     * @param started the cache started without its store
     * @param within  how long the connect may take
     * @param state   the store's state, read only on a failure; empty where there is nothing to add
     */
    public static void recovers(DistributedCache<String, String> other, DistributedCache<String, String> started,
                                Duration within, Supplier<String> state) {
        assertThat(Awaiting.awaitUpTo(() -> started.distributedPolicy().synchronizationState()
                == SynchronizationState.SYNCHRONIZED, within, Duration.ofMillis(50)))
                .as(described("connected", state)).isTrue();
        assertThat(Awaiting.awaitUpTo(() -> "stored".equals(started.getIfPresent("held")), within,
                Duration.ofMillis(50))).as(described(() -> "the value loaded meanwhile gave way to the stored one: "
                + started.getIfPresent("held"), state)).isTrue();
        assertThat(Awaiting.awaitUpTo(() -> other.distributedPolicy().synchronizationState()
                == SynchronizationState.SYNCHRONIZED, within, Duration.ofMillis(50)))
                .as(described("the other one too", state)).isTrue();
        put(other, "held", "from the other", within);
        assertThat(Awaiting.awaitUpTo(() -> "from the other".equals(started.getIfPresent("held")), within,
                Duration.ofMillis(50))).as(described(() -> "a change of the other one reaches the started one: "
                + started.getIfPresent("held"), state)).isTrue();
        put(started, "held", "from the started", within);
        assertThat(Awaiting.awaitUpTo(() -> "from the started".equals(other.getIfPresent("held")), within,
                Duration.ofMillis(50))).as(described(() -> "a change of the started one reaches the other one: "
                + other.getIfPresent("held"), state)).isTrue();
    }

    // a failure's description with the store's state appended, both read only when the assertion fails
    private static Supplier<String> described(String what, Supplier<String> state) {
        return described(() -> what, state);
    }

    private static Supplier<String> described(Supplier<String> what, Supplier<String> state) {
        return () -> {
            String described = state.get();
            return described.isEmpty() ? what.get() : what.get() + "; the store: " + described;
        };
    }

    /**
     * Puts a value, repeated until the store takes it.
     *
     * @param cache  the cache
     * @param key    the key
     * @param value  the value
     * @param within how long it may take
     */
    public static void put(DistributedCache<String, String> cache, String key, String value, Duration within) {
        assertThat(Awaiting.awaitUpTo(() -> {
            try {
                cache.put(key, value);
                return true;
            } catch (StoreException e) {
                return false;
            }
        }, within, Duration.ofMillis(100))).as("put " + value).isTrue();
    }

    // built while the store is out: within a bound, not hanging on a check without a timeout of its own (MongoDB's
    // deployment check once held the build for good)
    private DistributedCache<String, String> buildWithout(Adapter<String, String> adapter) {
        long before = System.nanoTime();
        DistributedCache<String, String> started = build(adapter);
        assertThat(Duration.ofNanos(System.nanoTime() - before)).as("the build waits a bounded time")
                .isLessThan(BUILD);
        return started;
    }

    // the other instance, reaching the store directly, with a value stored
    private DistributedCache<String, String> other(AdapterConformance store) {
        DistributedCache<String, String> other = build(store.adapter("default"));
        put(other, "held", "stored", CONNECT);
        return other;
    }

    // a server paused, or a network dropping everything, at the build: not reached within the operation timeout,
    // retryable, so the cache starts without it (VISION.md, "Starting without the store") and connects once it answers
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_paused_store_starts_the_cache_without_it_which_connects_once_it_answers() throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        DistributedCache<String, String> other = other(store);
        proxy.silenceNewConnections(true);
        DistributedCache<String, String> started = buildWithout(store.through("127.0.0.1", proxy.port()));
        startsDegraded(started);
        other.put("meanwhile", "written");

        proxy.silenceNewConnections(false);
        recovers(other, started, CONNECT);
        assertThat(started.getIfPresent("meanwhile")).as("written meanwhile").isEqualTo("written");
    }

    // silent for several of the connect's attempts, each bounded by the operation timeout: none hangs (a check
    // without a timeout of its own would hold the connect for good, as MongoDB's deployment check did), misses go on
    // loading from the source at once, and the cache connects once the store answers
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_store_silent_for_several_attempts_starts_the_cache_without_it_which_connects_once_it_answers()
            throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        DistributedCache<String, String> other = other(store);
        proxy.silenceNewConnections(true);
        DistributedCache<String, String> started = buildWithout(store.through("127.0.0.1", proxy.port()));
        startsDegraded(started);

        long end = System.nanoTime() + LONG_OUTAGE.toNanos();
        for (int i = 0; System.nanoTime() < end; i++) {
            long before = System.nanoTime();
            assertThat(started.get("miss " + i, key -> "source")).isEqualTo("source");
            assertThat(Duration.ofNanos(System.nanoTime() - before)).as("a miss waits for no store")
                    .isLessThan(Duration.ofMillis(500));
            assertThat(started.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.DEGRADED);
            Awaiting.pause(250);
        }

        proxy.silenceNewConnections(false);
        recovers(other, started, CONNECT);
    }

    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_paused_store_fails_the_build_as_retryable_with_fail_fast() throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        proxy.silenceNewConnections(true);

        assertThatThrownBy(() -> build(store.through("127.0.0.1", proxy.port()), true))
                .isInstanceOfSatisfying(StoreException.class, e -> {
                    assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isTrue();
                    assertThat(e.isOutcomeUnknown()).as("nothing written").isFalse();
                });
    }

    // a server stopped behind its address, then started again
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_stopped_store_starts_the_cache_without_it_which_connects_once_it_is_back() throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        InetSocketAddress server = requireNonNull(store.server());
        DistributedCache<String, String> other = other(store);
        proxy.retarget("127.0.0.1", 1);
        DistributedCache<String, String> started = buildWithout(store.through("127.0.0.1", proxy.port()));
        startsDegraded(started);

        proxy.retarget(server.getHostString(), server.getPort());
        recovers(other, started, CONNECT);
    }

    // caches sharing a client, built one after another while the store does not answer: the first waits for it, the
    // others start without it at once rather than each waiting (Adapter#client), and all connect once it answers
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void caches_sharing_a_client_built_while_the_store_is_silent_wait_for_it_once() throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        proxy.silenceNewConnections(true);
        List<Adapter<String, String>> adapters = store.sharingThrough("127.0.0.1", proxy.port(), 4);
        List<DistributedCache<String, String>> started = new ArrayList<>();
        started.add(buildWithout(adapters.get(0)));
        for (Adapter<String, String> adapter : adapters.subList(1, adapters.size())) {
            long before = System.nanoTime();
            started.add(build(adapter));
            assertThat(Duration.ofNanos(System.nanoTime() - before)).as("built without waiting for the store again")
                    .isLessThan(Duration.ofMillis(500));
        }
        started.forEach(AdapterConformanceTest::startsDegraded);

        proxy.silenceNewConnections(false);
        for (DistributedCache<String, String> cache : started) {
            assertThat(Awaiting.awaitUpTo(() -> cache.distributedPolicy().synchronizationState()
                    == SynchronizationState.SYNCHRONIZED, CONNECT, Duration.ofMillis(100))).as("connected").isTrue();
            put(cache, "written", "after", CONNECT);
        }
    }

    // a name that does not resolve: a DNS entry not there yet (a service starting) or gone, retryable as well
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_host_that_does_not_resolve_fails_the_build_as_retryable_with_fail_fast() throws IOException {
        AdapterConformance store = track(conformance());
        proxy(store); // only where the store is reached through one address

        assertThatThrownBy(() -> build(store.through("unresolvable.invalid", 1), true))
                .isInstanceOfSatisfying(StoreException.class,
                        e -> assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isTrue());
    }

    // a server that answers and refuses the credentials: a configuration error, never a start without the store
    @Test
    @Covers(operations = Operation.START_WITHOUT_STORE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void wrong_credentials_fail_the_build_for_good() {
        AdapterConformance store = track(conformance());
        Adapter<String, String> wrong = store.wrongCredentials();
        assumeTrue(wrong != null, "the server checks no credentials");

        assertThatThrownBy(() -> build(wrong))
                .isInstanceOfSatisfying(StoreException.class,
                        e -> assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isFalse());
    }

    @Test
    void a_place_of_another_version_is_refused_for_good_naming_it() {
        AdapterConformance store = track(conformance());
        build(store.adapter("default")).close();
        store.markOtherVersion();

        assertThatThrownBy(() -> build(store.adapter("default")))
                .isInstanceOfSatisfying(StoreException.class,
                        e -> assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isFalse())
                // the marker of a later version: never dropped by this one
                .hasMessageContaining("later version");
    }

    @Test
    void a_place_holding_foreign_data_is_refused_for_good() {
        AdapterConformance store = track(conformance());
        assumeTrue(store.putForeignData(), "the store keeps the cache's data apart by itself");

        assertThatThrownBy(() -> build(store.adapter("default")))
                .isInstanceOfSatisfying(StoreException.class,
                        e -> assertThat(e.isRetryable()).as("retryable: " + e.getMessage()).isFalse())
                .hasMessageContaining("without the schema marker");
    }

    @Test
    void a_blank_discriminator_is_rejected() {
        AdapterConformance store = track(conformance());
        assertThatThrownBy(() -> store.adapter("  ")).isInstanceOf(IllegalArgumentException.class);
    }

    // a store that answers, refusing what one call carries, is not a store that does not answer: the cache goes on
    // calling it for the other keys (VISION.md, the plan's hunt area 4)
    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    @Produces(faults = Fault.FAILS)
    void a_value_the_store_refuses_does_not_shut_the_store_for_the_other_keys() {
        AdapterConformance store = track(conformance());
        DistributedCache<String, String> cache = build(store.refusing());
        // on a slow machine the first connection may take longer than its pool waits, and the cache then starts without
        // its store
        assertThat(Awaiting.awaitUpTo(() -> cache.distributedPolicy().synchronizationState()
                == SynchronizationState.SYNCHRONIZED, CONNECT, Duration.ofMillis(100))).as("connected").isTrue();
        cache.put("good", "v");
        // read once before: Valkey 9 out of memory refuses to load a script, but runs those it has
        assertThat(cache.distributedPolicy().store().get("good")).isNotNull();
        String refused = store.refusedValue();
        assumeTrue(refused != null, "the store cannot be made to refuse a value here");

        for (int i = 0; i < 5; i++) { // more than the guard's threshold
            assertThatThrownBy(() -> cache.put("bad", refused)).isInstanceOfSatisfying(StoreException.class,
                    e -> assertThat(e.isRefusal()).as("refusal: " + e).isTrue());
            assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
            assertThat(cache.distributedPolicy().store().get("good")).isNotNull();
        }
    }

    // the heartbeat counts an instance's own beat only at the exact version its write was applied at (VISION.md,
    // "Heartbeat"): a feed announcing a write at another version than the write reported would make every instance
    // find its feed silent, again and again, while it delivers. Three instances beating meanwhile, so that each also
    // receives the others' beats around its own
    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void every_instance_receives_its_own_beats_at_the_versions_its_writes_reported() {
        AdapterConformance store = track(conformance());
        List<DistributedCache<String, String>> caches = new ArrayList<>();
        for (int instance = 0; instance < 3; instance++) {
            DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(store.adapter("beats"))
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withStore(settings -> settings.withOperationTimeout(SHORT).withHeartbeatInterval(BEAT))
                    .withCaffeine(CaffeineConfigurer::recordStats)
                    .build();
            closeables.add(cache);
            caches.add(cache);
        }

        pause(BEAT.multipliedBy(5).toMillis());

        for (DistributedCache<String, String> cache : caches) {
            assertThat(cache.distributedStats().silenceCount()).as("silent: " + cache.distributedStats()).isZero();
            assertThat(cache.distributedPolicy().synchronizationState())
                    .isEqualTo(SynchronizationState.SYNCHRONIZED);
        }
    }

    // one of three instances cut off by a network that drops what its open connections carry, the others going on: its
    // feed is silent, found by the heartbeat and re-established, once (Calm): the others' beats must not make it start
    // over at every beat
    @Test
    @Covers(operations = {Operation.HEARTBEAT, Operation.RESUME}, seams = Seam.FEED, faults = Fault.LOSS)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.LOST)
    @Produces(faults = Fault.LOSS)
    @Produces(stores = {RealStore.REDIS, RealStore.MONGODB, RealStore.POSTGRESQL}, faults = Fault.LOST)
    void an_instance_whose_connections_went_silent_is_calm_once_it_is_back() throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy silenced = proxy(store);
        SilencingProxy others = proxy(store);
        List<DistributedCache<String, String>> caches = new ArrayList<>();
        for (SilencingProxy proxy : List.of(silenced, others, others)) {
            caches.add(track(DistributedCaffeine.newBuilder(store.running("127.0.0.1", proxy.port()))
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withStore(settings -> settings.withOperationTimeout(SHORT)
                            .withHeartbeatInterval(Calm.HEARTBEAT))
                    .withCaffeine(CaffeineConfigurer::recordStats)
                    .build()));
        }
        put(caches.get(1), "held", "stored", CONNECT);

        silenced.silenceOpenConnections();
        pause(Calm.HEARTBEAT.multipliedBy(3).toMillis()); // noticed

        Calm.returnsTo(caches, CONNECT, () -> "");
        put(caches.get(1), "held", "new", CONNECT);
        assertThat(Awaiting.awaitUpTo(() -> "new".equals(caches.get(0).getIfPresent("held")), CONNECT,
                Duration.ofMillis(50))).as("a change reaches it again").isTrue();
    }

    // The same while connections open: an instance reconnecting as the network stops carrying anything, at any point of
    // logging in and of what the driver asks a new session. Whoever opens the connection (the adapter, the driver, a
    // pool) must give it up, or no other is ever opened (found 2026-12-26 by a nightly: MySQL Connector/J without a
    // socket timeout, HikariCP waiting for it for good)
    @Test
    @Covers(operations = {Operation.HEARTBEAT, Operation.RESUME}, seams = Seam.FEED, faults = Fault.LOSS)
    @Produces(faults = Fault.LOSS)
    void an_instance_whose_new_connections_went_silent_is_calm_once_they_are_carried() throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        SilencingProxy others = proxy(store);
        List<DistributedCache<String, String>> caches = new ArrayList<>();
        for (SilencingProxy through : List.of(proxy, others, others)) {
            caches.add(track(DistributedCaffeine.newBuilder(store.running("127.0.0.1", through.port()))
                    .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                            .withValueSerializer(StringSerializer.ofString()))
                    .withStore(settings -> settings.withOperationTimeout(SHORT)
                            .withHeartbeatInterval(Calm.HEARTBEAT))
                    .withCaffeine(CaffeineConfigurer::recordStats)
                    .build()));
        }
        DistributedCache<String, String> cache = caches.get(0);
        put(cache, "held", "stored", CONNECT);

        for (int bytes : QUICK ? List.of(0, 250) : List.of(0, 60, 250, 500, 1_000, 2_000)) {
            proxy.silenceNewConnectionsAfter(bytes);
            proxy.closeOpenConnections();
            pause(1_000); // new ones begun
            proxy.silenceNewConnections(false);

            // it writes and hears of a change again
            put(cache, "held", "own " + bytes, CONNECT);
            put(caches.get(1), "held", "after " + bytes, CONNECT);
            assertThat(Awaiting.awaitUpTo(() -> ("after " + bytes).equals(cache.getIfPresent("held")), CONNECT,
                    Duration.ofMillis(50))).as("silent after " + bytes + " bytes").isTrue();
        }
        Calm.returnsTo(caches, CONNECT, () -> "");
    }

    // a write answered later than its timeout (a network or a server slow for a moment), its request reaching the
    // server after the timeout too: its outcome unknown, as the explorer's write applied and its answer lost (VISION.md,
    // "Phase 4, the work list", item 2), and once the delay is over every cache agrees with the store, whichever value
    // it holds. Or certainly not applied, where the write waited for a connection held by the delayed calls (a pool of
    // one connection, as MariaDB's and MySQL's here, a poll holding it; not retryable, as a pool that waited in vain
    // is: JdbcRetryTest): then the store keeps the value before
    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL,
            faults = {Fault.OUTCOME_UNKNOWN, Fault.SLOWER_THAN_WINDOW})
    @Produces(faults = Fault.SLOWER_THAN_WINDOW)
    @Produces(stores = {RealStore.REDIS, RealStore.MONGODB, RealStore.POSTGRESQL}, faults = Fault.OUTCOME_UNKNOWN)
    void a_write_answered_later_than_its_timeout_has_its_outcome_unknown_and_the_caches_agree_once_it_is_over()
            throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        DistributedCache<String, String> other = other(store);
        DistributedCache<String, String> writer = build(store.running("127.0.0.1", proxy.port()));
        put(writer, "held", "before", CONNECT);
        assertThat(Awaiting.awaitUpTo(() -> "before".equals(other.getIfPresent("held")), CONNECT,
                Duration.ofMillis(50))).as("held by the other").isTrue();

        proxy.delay(SHORT.multipliedBy(2));
        StoreException failure = catchThrowableOfType(StoreException.class, () -> writer.put("held", "late"));
        proxy.delay(Duration.ZERO);
        assertThat(failure).as("the write failed").isNotNull();
        boolean waitedForAConnection = !failure.isOutcomeUnknown();

        assertThat(Awaiting.awaitUpTo(() -> {
            StoredValue<String> row = other.distributedPolicy().store().get("held");
            String stored = row == null ? null : row.value();
            return stored != null && stored.equals(other.getIfPresent("held"))
                    && stored.equals(writer.getIfPresent("held"));
        }, CONNECT, Duration.ofMillis(100))).as("both caches as the store").isTrue();
        if (waitedForAConnection) {
            assertThat(other.getIfPresent("held")).as("not applied: " + failure).isEqualTo("before");
        }
    }

    // a store call, and the rows it needs before
    private record Cut(String name, List<Write> before, List<Write> writes) {

        // conditional on the versions the rows before were written at, some stores' own
        private Cut on(WriteResult result) {
            Map<String, Long> versions = new HashMap<>();
            before.forEach(write -> versions.put(write.hash(), result.version(write)));
            return new Cut(name, before, writes.stream().map(write -> {
                Long version = versions.get(write.hash());
                return write.isAdvance() || version == null ? write : write.at(version + 1).ifVersion(version);
            }).toList());
        }
    }

    private static String hash(String key) {
        return TestHashes.of(key).toHex();
    }

    private static Write value(String hash, String value, long version) {
        return Write.value(hash, hash.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8), version);
    }

    // how much of the message cut the client still reads: nothing, an answer's first characters (where the values it
    // announces are still missing), some of its values, all but its last byte
    private static final List<Integer> PORTIONS = QUICK ? List.of(0, 8)
            : List.of(0, 4, 8, 13, 21, 34, Integer.MAX_VALUE);

    // the kinds of writes, each on keys of its own
    private static List<Cut> cuts(int step) {
        String a = hash("a" + step);
        String b = hash("b" + step);
        String c = hash("c" + step);
        List<Write> before = List.of(value(a, "before", 1), value(b, "before", 1));
        return List.of(new Cut("a write", List.of(), List.of(value(a, "after", 2))),
                new Cut("a write over a value", before, List.of(value(a, "after", 2))),
                new Cut("a write if missing", List.of(), List.of(value(a, "after", 2).ifMissing())),
                new Cut("a write on a version", before, List.of(value(a, "after", 2).ifVersion(1))),
                new Cut("a removal", before, List.of(Write.tombstone(a, 2))),
                new Cut("a removal on a version", before, List.of(Write.tombstone(a, 2).ifVersion(1))),
                new Cut("a batch", before, List.of(value(a, "after", 2), value(b, "after", 2), value(c, "after", 2))),
                new Cut("a batch on versions", before, List.of(value(a, "after", 2).ifVersion(1),
                        value(b, "after", 2).ifVersion(1), value(c, "after", 2).ifMissing())));
    }

    // The store opened on a connection that is there already and whose server answers nothing any more: it ends, however
    // short the timeout (one below a millisecond is none to a driver told 0, and the call would wait for good), and
    // tells that another attempt is worth it, or a cache built at that moment would never start (that nothing noticed
    // either was found by the blind-spot measurement, 2026-12-27)
    @ParameterizedTest
    @ValueSource(longs = {1, 1_000_000_000})
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_store_opened_on_a_connection_gone_silent_ends_and_is_worth_another_attempt(long nanos) throws Exception {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        Adapter<String, String> adapter = store.through("127.0.0.1", proxy.port());
        try (Store open = adapter.createStore(new StoreSettings(Format.TEXT, Format.TEXT,
                StoreSettings.DEFAULT_OPERATION_TIMEOUT))) {
            // used a moment ago, so that a pool hands the connection out again without asking it first
            open.read(List.of(hash("silent")), Duration.ofHours(1));
            proxy.silenceOpenConnections();
            AtomicBoolean opened = new AtomicBoolean();
            CompletableFuture<@Nullable Throwable> ended = CompletableFuture.supplyAsync(() -> catchThrowable(() -> {
                try (Store second = adapter.createStore(new StoreSettings(Format.TEXT, Format.TEXT,
                        Duration.ofNanos(nanos)))) {
                    opened.set(true);
                    second.read(List.of(hash("silent")), Duration.ofHours(1));
                }
            }), task -> {
                Thread thread = new Thread(task, "opening");
                thread.setDaemon(true);
                thread.start();
            });
            Throwable failure = ended.get(60, TimeUnit.SECONDS);
            // no failure where the driver opened another connection in time
            if (failure != null) {
                assertThat(failure).isInstanceOfSatisfying(StoreException.class, told -> assertThat(
                        opened.get() || told.isRetryable()).as("worth another attempt: " + told).isTrue());
            }
        } finally {
            proxy.closeOpenConnections();
        }
    }

    // The connection closed at each message of each kind of store call in turn, from the first until the call ends
    // before the one to cut, before the message and inside it (PORTIONS): whatever the driver made of it (reported it, or
    // sent the call again itself, the beginning of an answer already read), the call tells
    // what became of the write. Applied where it says so; not applied where it says that, or that the write was refused
    // (nobody else writes); and worth another attempt where it failed. Once, which a driver may make good for by sending
    // the call again, and from then on, so that it fails as well
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Covers(operations = {Operation.READ, Operation.WRITE, Operation.ATOMIC, Operation.INVALIDATE},
            seams = Seam.STORE_CALL, faults = {Fault.FAILS, Fault.OUTCOME_UNKNOWN})
    @SuppressWarnings("JavaPrintToLogpoint") // how many messages were cut is part of the result
    void a_store_call_cut_off_at_any_message_tells_what_became_of_it(boolean on) throws Exception {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        // once: time for a driver to send the call again (Redisson: after 1.5 s)
        StoreSettings settings = new StoreSettings(Format.TEXT, Format.TEXT,
                on ? SHORT : StoreSettings.DEFAULT_OPERATION_TIMEOUT);
        // the same rows past the proxy
        InetSocketAddress server = requireNonNull(store.server());
        Store direct = track(store.through(server.getHostString(), server.getPort()).createStore(settings));
        // cut from then on, every call waits its whole time, and no second answer follows the one begun
        List<Integer> portions = on ? QUICK ? List.of(0) : List.of(0, 8) : PORTIONS;
        List<String> wrong = new ArrayList<>();
        Map<String, Integer> cutOff = new TreeMap<>();
        Map<String, Integer> outcomes = new TreeMap<>();
        try (Store cut = store.through("127.0.0.1", proxy.port()).createStore(settings)) {
            int kinds = cuts(0).size();
            for (int at = 0; at < kinds * portions.size(); at++) {
                int kind = at / portions.size();
                int portion = portions.get(at % portions.size());
                boolean cutting = true;
                for (int message = 0; cutting; message++) {
                    assertThat(message).as("messages of one call").isLessThan(60);
                    Cut call = cuts(1_000 * at + message).get(kind);
                    if (!call.before().isEmpty()) {
                        call = call.on(direct.write(call.before()));
                    }
                    // a connection cut by the case before is replaced first, not part of this case
                    settled(cut);
                    proxy.cutAfter(message, portion, on);
                    List<Write> writes = call.writes();
                    List<String> told = told(writes, () -> cut.write(writes), on);
                    told.forEach(what -> outcomes.merge(what, 1, Integer::sum));
                    cutting = proxy.stopCutting();
                    cutOff.merge(call.name(), cutting ? 1 : 0, Integer::sum);
                    String what = call.name() + " cut off at message " + message + ", " + portion + " bytes of it read: "
                            + told;
                    if (told.get(0).startsWith("wrong")) {
                        wrong.add(what);
                    }
                    // where nothing was cut, everything applies: the case tells something
                    if (!cutting && !told.stream().allMatch("applied"::equals)) {
                        wrong.add(what + " without a cut");
                    }
                    Map<String, Row> rows = direct.read(writes.stream().map(Write::hash).toList(),
                            Duration.ofHours(1));
                    for (int index = 0; index < writes.size(); index++) {
                        Write write = writes.get(index);
                        String of = told.get(index);
                        Row row = rows.get(write.hash());
                        boolean applied = row != null && (write.isTombstone() ? row.value() == null
                                : Arrays.equals(row.value(), write.value()));
                        if (of.equals(applied ? "not applied" : "applied")) {
                            wrong.add(what + ", but the write " + index + " " + (applied ? "applied" : "not applied"));
                        }
                    }
                }
            }
            direct.write(List.of(value(hash("read"), "stored", 1)));
            Row stored = requireNonNull(direct.read(List.of(hash("read")), Duration.ofHours(1)).get(hash("read")));
            for (int portion : portions) {
                boolean cutting = true;
                for (int message = 0; cutting; message++) {
                    settled(cut);
                    proxy.cutAfter(message, portion, on);
                    String what = "a read cut off at message " + message + ", " + portion + " bytes of it read";
                    try {
                        Row row = cut.read(List.of(hash("read")), Duration.ofHours(1)).get(hash("read"));
                        if (row == null || !Arrays.equals("stored".getBytes(StandardCharsets.UTF_8), row.value())
                                || row.version() != stored.version()) {
                            wrong.add(what + " finds " + row);
                        }
                    } catch (StoreException e) {
                        if (e.isOutcomeUnknown() || (!on && !e.isRetryable()) || e.isRefusal()) {
                            wrong.add(what + ": " + e);
                        }
                    } catch (RuntimeException e) {
                        wrong.add(what + ", no store failure: " + e);
                    }
                    cutting = proxy.stopCutting();
                    cutOff.merge("a read", cutting ? 1 : 0, Integer::sum);
                }
            }
        }
        System.out.println("CUT " + (on ? "from then on " : "once ") + cutOff + ", writes " + outcomes);
        assertThat(wrong).isEmpty();
        if (on) {
            assertThat(outcomes).as("a write whose answer never came").containsKey("unknown");
        }
        assertThat(cutOff).as("messages cut").allSatisfy((name, cut) -> assertThat(cut).as(name).isPositive());
    }

    // of each write
    private static List<String> told(List<Write> writes, Supplier<WriteResult> call, boolean on) {
        String failed;
        try {
            WriteResult result = call.get();
            return writes.stream().map(write -> result.isRefused(write) ? "not applied" : "applied").toList();
        } catch (StoreException e) {
            // cut off again and again, a driver may have waited its whole time, which is not worth another attempt
            failed = (!on && !e.isRetryable()) || e.isRefusal() ? "wrong, not worth another attempt: " + e
                    : e.isOutcomeUnknown() ? "unknown" : "not applied";
        } catch (RuntimeException e) {
            failed = "wrong, no store failure: " + e;
        }
        return Collections.nCopies(writes.size(), failed);
    }

    // The same inside what arrives by itself: a connection of the reading instance cut at a message on the way to it (a
    // change, or whatever its adapter sends or asks for meanwhile), its beginning read already. The instance ends with
    // the value written, delivered again or found by the check after a gap or a loss, and never with an older one or
    // anything misread
    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.MESSAGE, faults = {Fault.LOST, Fault.LOSS})
    void a_change_cut_off_in_the_middle_reaches_the_instance_all_the_same() throws IOException {
        AdapterConformance store = track(conformance());
        SilencingProxy proxy = proxy(store);
        DistributedCache<String, String> writer = other(store);
        DistributedCache<String, String> reader = build(store.running("127.0.0.1", proxy.port()));
        put(writer, "held", "start", CONNECT);
        assertThat(Awaiting.awaitUpTo(() -> "start".equals(reader.get("held", key -> "start")), CONNECT,
                Duration.ofMillis(20))).as("held").isTrue();

        List<String> wrong = new ArrayList<>();
        for (int message = 0; message < 4; message++) {
            for (int portion : PORTIONS) {
                String value = "value " + message + " " + portion;
                proxy.cutAfter(message, portion, false);
                put(writer, "held", value, CONNECT);
                boolean arrived = Awaiting.awaitUpTo(() -> {
                    try {
                        // loaded where it was dropped: from the store, which has it
                        return value.equals(reader.get("held", key -> "loaded"));
                    } catch (StoreException e) {
                        return false; // the call's own connection cut
                    }
                }, CONNECT, Duration.ofMillis(20));
                if (!arrived) {
                    wrong.add(value + ": " + reader.getIfPresent("held"));
                }
            }
        }
        proxy.stopCutting();
        assertThat(wrong).isEmpty();
    }

    // calls answer again
    private static void settled(Store store) {
        assertThat(Awaiting.awaitUpTo(() -> {
            try {
                store.read(List.of(hash("settled")), Duration.ofHours(1));
                return true;
            } catch (StoreException e) {
                return false;
            }
        }, CONNECT, Duration.ofMillis(20))).as("the store answers again").isTrue();
    }

    @Test
    void the_adapter_is_named_by_its_product_place_and_discriminator() {
        AdapterConformance store = track(conformance());
        Adapter<String, String> adapter = store.adapter("orders");
        build(adapter);

        assertThat(adapter.toString())
                .matches(Pattern.quote(store.product()) + " \\S+/orders")
                .doesNotContain("://").doesNotContain("password");
    }

    /**
     * What a store contributes to the situations; each method works on the one fresh place of a test.
     *
     * @author Andreas Oberhoff
     */
    public interface AdapterConformance extends AutoCloseable {

        /**
         * Returns an adapter on the test's place.
         *
         * @param discriminator the discriminator
         * @return the adapter
         */
        Adapter<String, String> adapter(String discriminator);

        /**
         * Returns an adapter on the test's place whose server refuses the {@link #refusedValue()}.
         *
         * @return the adapter
         */
        default Adapter<String, String> refusing() {
            return adapter("refusing");
        }

        /**
         * Returns a value the server refuses to write from now on, while it goes on answering reads.
         *
         * @return the value, or {@code null} where the server cannot be made to refuse one
         */
        @Nullable String refusedValue();

        /**
         * Marks the place, created by a cache built before, as written by another version of the library.
         */
        void markOtherVersion();

        /**
         * Fills the place, not created yet, with data of someone else.
         *
         * @return {@code false} where the store keeps the cache's data apart by itself, so that this cannot happen
         */
        boolean putForeignData();

        /**
         * Returns an adapter on a server that cannot be reached.
         *
         * @return the adapter
         */
        Adapter<String, String> unreachable();

        /**
         * Returns the address of the server the test's place is on, so that a proxy can stand in front of it.
         *
         * @return the address, or {@code null} where the store is not reached through one address (a replica set
         * whose client finds its members itself)
         */
        default @Nullable InetSocketAddress server() {
            return null;
        }

        /**
         * Returns an adapter on the test's place reached at the given address, with a client of its own that
         * {@link #close()} closes. Called only where {@link #server()} is not {@code null}.
         *
         * @param host the host
         * @param port the port
         * @return the adapter
         */
        default Adapter<String, String> through(String host, int port) {
            throw new UnsupportedOperationException("not reached through one address");
        }

        /**
         * Returns an adapter as {@link #through(String, int)} does, for an instance that runs, as an application has
         * it: its commands on connections open already, so that they are faster than a feed connecting anew. A beat
         * overtaking the session that should hear it shows only so.
         *
         * @param host the host
         * @param port the port
         * @return the adapter
         */
        default Adapter<String, String> running(String host, int port) {
            return through(host, port);
        }

        /**
         * Returns adapters of caches sharing one client of its own, reaching the store at the given address, each with
         * a discriminator of its own; {@link #close()} closes the client. Called only where {@link #server()} is not
         * {@code null}.
         *
         * @param host  the host
         * @param port  the port
         * @param count how many
         * @return the adapters
         */
        default List<Adapter<String, String>> sharingThrough(String host, int port, int count) {
            throw new UnsupportedOperationException("not reached through one address");
        }

        /**
         * Returns an adapter on the test's place whose credentials the server refuses.
         *
         * @return the adapter, or {@code null} where the server checks no credentials
         */
        default @Nullable Adapter<String, String> wrongCredentials() {
            return null;
        }

        /**
         * Returns the product the adapter names itself by once it was built.
         *
         * @return the product
         */
        String product();

        /**
         * Releases what the hooks opened, such as the client of the unreachable server.
         */
        @Override
        default void close() {
        }
    }
}
