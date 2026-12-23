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
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.ShardedScenarios;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import io.github.oberhoff.distributedcaffeine.testing.TestHashes;
import org.jetbrains.lincheck.Lincheck;
import org.jetbrains.lincheck.LincheckSettings;
import org.jetbrains.lincheck.LincheckSettings.TestingStrategy.ModelChecking;
import org.jetbrains.lincheck.LincheckSettings.TestingStrategy.Stress;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.Validate;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Linearizability of one instance (Lincheck): the operations of the cache, run from several threads, must give results
 * that some sequential order of them on a plain map gives too; the subclasses choose the keys and operations. Model
 * checking explores the interleavings systematically (and reports a failing one step by step), the stress test runs
 * them on real threads. The instance runs without background threads (no distribution, the store's and Caffeine's
 * tasks on the caller), which model checking needs; distribution and the store's faults are the property test's.
 *
 * @author Andreas Oberhoff
 */
@Param(name = "key", gen = IntGen.class, conf = "1:3")
@Param(name = "value", gen = IntGen.class, conf = "1:3")
@SuppressWarnings("unused") // the operations and the model's methods are called by Lincheck, through reflection
public abstract class AbstractLinearizabilityTest {

    // fewer under mutation testing (the pom's profile "mutation"), where every surviving mutant runs it again and a
    // mutant that breaks the cache makes each invocation's check search long for an order that explains it
    private static final int STRESS_SCENARIOS = Integer.getInteger("lincheck.stress.scenarios", 50);
    private static final int STRESS_INVOCATIONS = Integer.getInteger("lincheck.stress.invocations", 1_000);

    private static final Duration LONG = Duration.ofHours(1);

    // Lincheck creates an instance per invocation and never closes it: the previous one is closed by the next
    private static @Nullable DistributedLoadingCache<String, String> previous;

    protected final DistributedLoadingCache<String, String> cache;

    // more than the operations of a scenario (threads x actors, before and after included)
    private static final int LOAD_ATTEMPTS = 32;

    // The store of every model-checked test (also AbstractTwoInstanceLinearizabilityTest). It applies the versions
    // the core proposes, so its refusals are where the interleavings of the advances show (the equal versions of two
    // instances were found so). Its clock is monotonic, which makes the clock allowance zero: with any allowance,
    // even the microsecond of a clock that never steps back, invalidateAll() sleeps it out and schedules the epoch's
    // next move on the JVM's shared scheduler (InternalEnvironment.Real), whose thread Lincheck does not control.
    // That thread changes the scheduler's queue between invocations, and Lincheck 4.0 then fails restoring a value it
    // never recorded (a NullPointerException in SnapshotTracker.restoreValues, in every run of the invalidateAll
    // shards 2 and 3, nightly 2026-12-12). Model checking could not explore that thread's steps anyway. The
    // allowance's handling is tested where time is the test's: the property tests on the wall-clock profiles, and the
    // simulation.
    static final StoreProfile STORE_PROFILE = StoreProfile.PROPOSING.with(StoreProfile.Clock.MONOTONIC,
            Duration.ZERO);

    @SuppressWarnings("StaticAssignmentInConstructor") // Lincheck owns the instances: only so is the last one closed
    protected AbstractLinearizabilityTest() {
        closePrevious();
        InMemoryDatabase database = new InMemoryDatabase(STORE_PROFILE);
        Adapter<String, String> adapter = settings -> database.openStore("cache");
        cache = DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                // a hash without hash4j: it reads bytes through VarHandles, which model checking does not support
                .withHashProvider((key, hasher) -> TestHashes.of(key))
                .withDistributionMode(DistributionMode.NONE)
                // in the calling thread, against the store executor's contract (tasks on other threads): model checking
                // needs every step in the threads it controls. Safe here, as no operation refreshes a key not held, the
                // one load Caffeine starts under its lock of the key (InternalCore.Loader#asyncLoad)
                .withStore(store -> store.withExecutor(Runnable::run))
                .withCaffeine(caffeine -> caffeine.executor(Runnable::run))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(LONG).withMaximumSize(1_000).withMaintenanceInterval(LONG))
                // above the writes a scenario holds, so that no load runs out of attempts: a load met by a removal on
                // every attempt returns its value uncached (DistributedLoadingCache#get), the one documented
                // exception, which a sequential map cannot express; it is tested on its own (InternalCoreTest)
                .withLoadAttempts(LOAD_ATTEMPTS)
                .build(AbstractLinearizabilityTest::load);
        previous = cache;
    }

    // on a thread of its own: an invocation the model checker aborted may have left a lock of the previous instance
    // held (Caffeine's own), and closing it would then wait for good while Lincheck collects a failure's trace
    @AfterAll
    static void closePrevious() {
        DistributedLoadingCache<String, String> open = previous;
        previous = null;
        if (open != null) {
            Thread closer = new Thread(open::close, "lincheck-close-previous");
            closer.setDaemon(true);
            closer.start();
        }
    }

    private static String load(String key) {
        return "loaded" + key;
    }

    // the key an operation acts on: a subclass may map several to one
    protected String key(int key) {
        return "k" + key;
    }

    // the sequential specification of the subclass
    protected Class<? extends Model> model() {
        return Model.class;
    }

    private static String value(int value) {
        return "v" + value;
    }

    @Operation
    public @Nullable String get(@Param(name = "key") int key) {
        return cache.get(key(key));
    }

    @Operation
    public @Nullable String getIfPresent(@Param(name = "key") int key) {
        return cache.getIfPresent(key(key));
    }

    @Operation
    public void put(@Param(name = "key") int key, @Param(name = "value") int value) {
        cache.put(key(key), value(value));
    }

    @Operation
    public @Nullable String putReturning(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().put(key(key), value(value));
    }

    @Operation
    public @Nullable String putIfAbsent(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().putIfAbsent(key(key), value(value));
    }

    @Operation
    public @Nullable String remove(@Param(name = "key") int key) {
        return cache.asMap().remove(key(key));
    }

    @Operation
    public boolean removeValue(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().remove(key(key), value(value));
    }

    @Operation
    public @Nullable String replace(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().replace(key(key), value(value));
    }

    @Operation
    public boolean replaceValue(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().replace(key(key), value(value), value(value + 1));
    }

    @Operation
    public @Nullable String compute(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().compute(key(key), (k, current) -> current == null ? value(value) : current + value);
    }

    @Operation
    public @Nullable String computeIfPresent(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().computeIfPresent(key(key), (k, current) -> current + value);
    }

    @Operation
    public @Nullable String merge(@Param(name = "key") int key, @Param(name = "value") int value) {
        return cache.asMap().merge(key(key), value(value), String::concat);
    }

    @Operation
    public void invalidate(@Param(name = "key") int key) {
        cache.invalidate(key(key));
    }

    // after every invocation, all its operations done: no reservation left behind (a leak would grow without bound)
    @Validate
    public void noReservationLeft() {
        int reserved = ((InternalDistributedCache<?, ?>) cache).core.reservedKeys();
        if (reserved != 0) {
            throw new IllegalStateException(reserved + " keys still reserved with nothing running");
        }
    }

    // minutes, as every invocation builds an instance through instrumented code: run on request (-Dmodelchecking=true)
    @Test
    @EnabledIfSystemProperty(named = "modelchecking", matches = "true")
    void model_checking() {
        // more on request, to hunt a rare interleaving (-Dlincheck.iterations=…), and a shard of them, to check them
        // in parallel jobs (-Dlincheck.shard=k/n)
        LincheckSettings settings = new LincheckSettings().strategy(new ModelChecking());
        settings.getScenarioGeneration().invocationsPerScenario(500).threads(3).operationsPerThread(3)
                .sequentialSpecification(model());
        Lincheck.runConcurrentTest(ShardedScenarios.shard(settings, Integer.getInteger("lincheck.iterations", 10)),
                getClass());
    }

    @Test
    void stress() {
        LincheckSettings settings = new LincheckSettings().strategy(new Stress());
        settings.getScenarioGeneration().randomScenarios(STRESS_SCENARIOS).invocationsPerScenario(STRESS_INVOCATIONS)
                .threads(3).operationsPerThread(3).sequentialSpecification(model());
        Lincheck.runConcurrentTest(settings, getClass());
    }

    /**
     * The sequential specification: what a plain map with a loader does (with every operation of every subclass).
     */
    public static class Model {

        private final Map<String, String> map = new HashMap<>();

        protected String key(int key) {
            return "k" + key;
        }

        public @Nullable String get(int key) {
            return map.computeIfAbsent(key(key), AbstractLinearizabilityTest::load);
        }

        public @Nullable String getIfPresent(int key) {
            return map.get(key(key));
        }

        public void put(int key, int value) {
            map.put(key(key), value(value));
        }

        public @Nullable String putReturning(int key, int value) {
            return map.put(key(key), value(value));
        }

        public @Nullable String putIfAbsent(int key, int value) {
            return map.putIfAbsent(key(key), value(value));
        }

        public @Nullable String remove(int key) {
            return map.remove(key(key));
        }

        public boolean removeValue(int key, int value) {
            return map.remove(key(key), value(value));
        }

        public @Nullable String replace(int key, int value) {
            return map.replace(key(key), value(value));
        }

        public boolean replaceValue(int key, int value) {
            return map.replace(key(key), value(value), value(value + 1));
        }

        public @Nullable String compute(int key, int value) {
            return map.compute(key(key), (k, current) -> current == null ? value(value) : current + value);
        }

        public @Nullable String computeIfPresent(int key, int value) {
            return map.computeIfPresent(key(key), (k, current) -> current + value);
        }

        public @Nullable String merge(int key, int value) {
            return map.merge(key(key), value(value), String::concat);
        }

        public void invalidate(int key) {
            map.remove(key(key));
        }

        public void invalidateAll() {
            map.clear();
        }
    }
}
