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

import io.github.oberhoff.distributedcaffeine.CaffeineParityTest.Timing;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spec.AtRest;
import io.github.oberhoff.distributedcaffeine.spec.Parity;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spec.InstanceHistory;
import io.github.oberhoff.distributedcaffeine.spec.Truth;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The explorer (VISION.md, step 9c, phase 3): small scenarios of two instances run in every order of their operations,
 * their hops to the store executor and their deliveries, each order once ({@link ExhaustiveChoices} over
 * {@link SimulatedEnvironment#exploring(Choices)}). Checked by the specification (package {@code spec}): every answer
 * against the store's commits in order ({@link Truth}) and the instance's history ({@link InstanceHistory}: read your
 * writes, monotonic reads), an absence right after the instance's own removal, and at rest no key left reserved and
 * every instance answering what a new instance reads from the store ({@link AtRest}). A violation names its sequence
 * of choices, which replays it.
 *
 * @author Andreas Oberhoff
 */
@Covers(operations = {Operation.READ, Operation.WRITE, Operation.INVALIDATE, Operation.INVALIDATE_ALL,
        Operation.APPLY_MESSAGE})
class InternalExplorationTest {

    // more runs than a scenario of this size should need: reached, the scenario is not explored to its end (the
    // largest so far, an invalidateAll and a write elsewhere: 8,377,462 runs, 26 choices deep, two minutes)
    private static final long MOST_RUNS = 10_000_000;
    private static final String KEY = "k";
    private static final String KEY_HASH = new InternalHasher<String>(null).wrap(KEY).hash();
    // the most tasks one source may hand over in a rest of three seconds: one per 30 ms on average. Measured
    // 2026-12-16 at most 6 (a resume after an interruption or an outage); a loop with a short pause makes thousands
    private static final long MOST_TASKS_PER_SOURCE_AT_REST = 100;

    private static final String TABLE = "cache";
    // what the source returns for every key
    private static final String SOURCE_VALUE = "s";

    // the faults a run may meet, one at most, at any point the choices take it: each with its injection and its end
    // before the checks at rest (VISION.md, "Fault catalog")
    enum Injected {
        WRITE_FAILS, WRITE_OF_UNKNOWN_OUTCOME, READ_FAILS, GAP, INTERRUPTION, STORE_DOWN,
        // the feed's history lost (an oplog rolled over): the messages not delivered lost and a gap reported, as GAP,
        // but the store's rows intact, so that no guarantee is relaxed (Fault.HISTORY_LOST); the key's row deleted
        // without a tombstone (an eviction): a holder may keep a value the store forgot (Fault.ROW_LOST)
        HISTORY_LOST, ROW_LOST,
        // a failover onto a store whose clock is 2 seconds behind, its gap reported while the second instance's guard
        // is still open from the outage (a probe due, no call having closed it yet): a fault combination of its own,
        // as two faults per run would multiply every scenario
        FAILOVER_BEHIND_WHILE_GUARD_OPEN,
        // an Error (the heap full for a moment) where an exception is expected, by either instance, in the foreground
        // or the background: in a call of the store, before it reaches the store or after it returned (a write
        // applied); in the source, called back by Caffeine for a load or a reload; in a hop to the store executor, no
        // thread to be started (an OutOfMemoryError), a thread of its own started instead or not even that; while a
        // delivered message is applied. Not injected at a point between steps but chosen at every such call (Errors),
        // as one operation may make several
        ERROR_BEFORE_STORE_CALL, ERROR_AFTER_STORE_CALL, ERROR_IN_SOURCE, ERROR_AT_HOP, ERROR_AT_HOP_NO_THREAD,
        ERROR_IN_MESSAGE;

        // where it is chosen, or null for a fault injected between steps
        Errors.@Nullable Site site() {
            return switch (this) {
                case ERROR_BEFORE_STORE_CALL -> Errors.Site.BEFORE_STORE_CALL;
                case ERROR_AFTER_STORE_CALL -> Errors.Site.AFTER_STORE_CALL;
                case ERROR_IN_SOURCE -> Errors.Site.SOURCE;
                case ERROR_AT_HOP -> Errors.Site.HOP;
                case ERROR_AT_HOP_NO_THREAD -> Errors.Site.HOP_NO_THREAD;
                case ERROR_IN_MESSAGE -> Errors.Site.MESSAGE;
                default -> null;
            };
        }

        void inject(InMemoryDatabase database) {
            switch (this) {
                case WRITE_FAILS -> database.failNextWrites(1, false);
                case WRITE_OF_UNKNOWN_OUTCOME -> database.failNextWrites(1, true);
                case READ_FAILS -> database.failNextReads(1);
                case GAP, HISTORY_LOST, FAILOVER_BEHIND_WHILE_GUARD_OPEN -> database.gap();
                case ROW_LOST -> database.evict(KEY_HASH);
                case INTERRUPTION -> database.interruptSubscriptions();
                case STORE_DOWN -> database.setDown(true);
                case ERROR_BEFORE_STORE_CALL, ERROR_AFTER_STORE_CALL, ERROR_IN_SOURCE, ERROR_AT_HOP,
                        ERROR_AT_HOP_NO_THREAD, ERROR_IN_MESSAGE -> {
                    // chosen at the calls (Errors)
                }
            }
        }

        void end(InMemoryDatabase database) {
            switch (this) {
                case WRITE_FAILS, WRITE_OF_UNKNOWN_OUTCOME -> database.failNextWrites(0, false);
                case READ_FAILS -> database.failNextReads(0);
                case GAP, HISTORY_LOST, ROW_LOST, FAILOVER_BEHIND_WHILE_GUARD_OPEN -> {
                    // over once told, or done
                }
                case INTERRUPTION -> database.resumeSubscriptions(false);
                case STORE_DOWN -> database.setDown(false);
                case ERROR_BEFORE_STORE_CALL, ERROR_AFTER_STORE_CALL, ERROR_IN_SOURCE, ERROR_AT_HOP,
                        ERROR_AT_HOP_NO_THREAD, ERROR_IN_MESSAGE -> {
                    // disarmed with the operations' end (Errors)
                }
            }
        }
    }

    // An Error in one call at a site: while armed, every call there by either instance is a choice, failing or not,
    // until one fails. The sites: a call of the store (the feed's subscription and the store's closing excepted),
    // before it reaches the store or after it returned; the source, called back by Caffeine; a hop to the store
    // executor (the fallback's thread of its own started, or not); the core's failure points while a delivered message
    // is applied. The calls on the plain Caffeine the parity compares with are none of them
    static final class Errors implements SimulatedEnvironment.Faults {

        enum Site { BEFORE_STORE_CALL, AFTER_STORE_CALL, SOURCE, HOP, HOP_NO_THREAD, MESSAGE }


        private @Nullable Choices choices;
        private @Nullable Site armed;
        private boolean thrown;
        // how many Errors a run meets at the armed site (one, unless a scenario asks for more), and how many are left
        private int times = 1;
        private int left;
        // whether the hops of a run may run in the caller too (SimulatedEnvironment#callerRuns)
        private boolean callerRuns;
        private boolean plain;
        // the hop that failed with no thread to be started: its fallback's thread fails to start too
        private boolean noThread;
        private final Set<String> hit = new TreeSet<>();
        // targeted (InternalBackgroundErrorTest): only the calls of the site whose callers contain this (or one of
        // its alternatives, split by |), the first failing, the later ones counted
        private @Nullable String within;
        private @Nullable Site targeted;
        private int after;
        // every call of every site with its caller, while recorded
        private @Nullable Set<String> seen;
        // the feed's subscribe counted as a call of the store too (a resume's)
        private boolean feedCalls;
        // slowing instead of failing, for InternalSlowCallTest: a targeted call takes this long while the time-driven
        // world goes on, its request or its answer late; a targeted hop's task starts this late
        private @Nullable Duration slow;
        private @Nullable SimulatedEnvironment slowed;
        private Duration hopDelay = Duration.ZERO;
        // refusing instead of failing, for InternalRefusedHopTest: a targeted hop meets the executor's refusal, a
        // RejectedExecutionException (its fallback's thread starting or not, by the site)
        private boolean refusing;
        // a write of unknown outcome instead of an Error, for InternalUnknownOutcomeTest: a targeted write applied, its
        // answer lost, reported as a StoreException of unknown outcome
        private boolean unknown;
        // an action instead of a failure, for InternalStoreStateTest: the store's state or its feed changed at the
        // targeted call (a gap reported, the feed lost), the call itself going on
        private @Nullable Runnable action;
        private static final Set<String> WRITES = Set.of("write", "touch", "writeControl", "expire", "pruneToSize",
                "pruneTombstones", "createStore");

        void arm(Choices choices, Site site) {
            this.choices = choices;
            this.armed = site;
            this.thrown = false;
            this.noThread = false;
            this.left = times;
        }

        // two Errors each run at the armed site, each at a call the choices take
        void twice() {
            this.times = 2;
        }

        // the cache the source reads on every call, null for none (readingSource)
        private @Nullable DistributedCache<String, String> readBySource;

        // what waits for a future put earlier waits in real time, for a step that comes only after it: until the
        // operation timeout, whose passing is the one way on, in every run. Far longer all the same than a thread takes
        // to start, which completes the futures of some methods (ExploredSide#soon)
        private Duration operationTimeout = StoreSettings.DEFAULT_OPERATION_TIMEOUT;

        // whether a run checks what a method of the API leaves (Run#methodWord), and what that is where plain Caffeine
        // tells it
        private boolean words;
        private @Nullable Word word;

        private void words(@Nullable Word word) {
            this.words = true;
            this.word = word;
        }

        void operationTimeout(Duration timeout) {
            this.operationTimeout = timeout;
        }

        Duration operationTimeout() {
            return operationTimeout;
        }

        // every hop of a run also run at once in the caller, a choice at each
        void callerRuns() {
            this.callerRuns = true;
        }

        // the source reads another cache on every call (of another table, without distribution, on an environment of
        // its own, so that it adds no choices): a store call of the source's, as a loader reading a second cache makes
        void readingSource(DistributedCache<String, String> cache) {
            this.readBySource = cache;
        }

        // the source's read of the other cache, if it reads one
        void sourceReads() {
            if (readBySource != null) {
                readBySource.getIfPresent(KEY);
            }
        }

        // the other cache closed with the run's instances
        void closeReadBySource() {
            if (readBySource != null) {
                readBySource.close();
                readBySource = null;
            }
        }

        boolean hopsInCaller() {
            return callerRuns;
        }

        // an Error at the nth call (from 1) of the site by a caller containing the text (a background task's method)
        void arm(Site site, String within, int nth) {
            int[] calls = {0};
            arm(options -> ++calls[0] == nth ? 1 : 0, site);
            this.within = within;
            this.targeted = site;
            this.after = 0;
        }

        // the targeted call slower by the duration instead of failing, on the time-driven environment
        void slowing(SimulatedEnvironment environment, Duration duration) {
            this.slowed = environment;
            this.slow = duration;
        }

        // a targeted write, applied, reported as of unknown outcome instead of failing with an Error; other calls not
        // targeted
        void unknownOutcome() {
            this.unknown = true;
        }

        // the action run at the targeted call instead of failing
        void acting(Runnable action) {
            this.action = action;
        }

        // a targeted hop refused by the executor instead of failing with an Error
        void refusing() {
            this.refusing = true;
        }

        // the calls of the targeted site by its caller after the error: the work went on
        int after() {
            return after;
        }

        // the feed's subscribe and resume calls of the store as well
        void withFeedCalls() {
            feedCalls = true;
        }

        // records every call from now on
        Set<String> recording() {
            seen = new TreeSet<>();
            return seen;
        }

        void disarm() {
            armed = null;
        }

        // whether one was thrown in this run
        boolean thrown() {
            return thrown;
        }

        // the calls the errors hit across the runs, named by the site's call and the core's methods calling it
        Set<String> hit() {
            return hit;
        }

        // while the plain Caffeine of the parity is called: no error
        void plain(boolean calling) {
            plain = calling;
        }

        // the choice at a call of the site: throws where it fails
        private void at(Site site, String call) {
            if (plain) {
                return;
            }
            if (seen != null) {
                seen.add(site + " " + call + " from " + caller());
            }
            if (within != null) {
                String chain = chain();
                if (site != targeted || Stream.of(within.split("\\|")).noneMatch(chain::contains)) {
                    return;
                }
                if (thrown) {
                    after++;
                    return;
                }
            }
            if (site != armed || (unknown && !WRITES.contains(call)) || requireNonNull(choices).next(2) == 0) {
                return;
            }
            if (--left <= 0) {
                armed = null;
            }
            thrown = true;
            hit.add(call + " from " + caller());
            if (action != null) {
                action.run();
                return;
            }
            if (slow == null) {
                noThread = site == Site.HOP_NO_THREAD;
                if (unknown) {
                    throw new StoreException("injected: " + site + " " + call + ", outcome unknown", null, true, true);
                }
                if (refusing && (site == Site.HOP || site == Site.HOP_NO_THREAD)) {
                    throw new RejectedExecutionException("injected: " + site + " " + call);
                }
                throw new SimulatedEnvironment.InjectedError(site + " " + call);
            }
            if (site == Site.HOP) {
                hopDelay = slow;
            } else {
                // the rest of the world running while this call waits, as other threads would (re-entered here, on
                // the simulation's one thread)
                requireNonNull(slowed).advance(slow);
            }
        }

        @Override
        public void beforeHop() {
            at(Site.HOP, "execute");
            at(Site.HOP_NO_THREAD, "execute");
        }

        @Override
        public Duration hopDelay() {
            Duration delay = hopDelay;
            hopDelay = Duration.ZERO;
            return delay;
        }

        @Override
        public boolean ownThreadStarts() {
            boolean starts = !noThread;
            noThread = false;
            return starts;
        }

        @Override
        public void at(String where) {
            at(Site.MESSAGE, where);
        }

        // a call of the source of the loads and reloads, called back by Caffeine: an Error, or on to its value
        void source() {
            at(Site.SOURCE, "source");
        }

        Store wrap(Store store) {
            List<Class<?>> types = new ArrayList<>(List.of(Store.class));
            if (store instanceof ChangeFeed) {
                types.add(ChangeFeed.class);
            }
            if (store instanceof ChangeScan) {
                types.add(ChangeScan.class);
            }
            return (Store) Proxy.newProxyInstance(Store.class.getClassLoader(), types.toArray(Class<?>[]::new),
                    (proxy, method, arguments) -> {
                        // what asks the server nothing is no store call
                        boolean storage = (method.getDeclaringClass() == Store.class
                                && !List.of("close", "clockAllowance", "placement").contains(method.getName()))
                                || (feedCalls && method.getName().equals("subscribe"));
                        if (storage) {
                            at(Site.BEFORE_STORE_CALL, method.getName());
                        }
                        Object result;
                        try {
                            result = method.invoke(store, arguments);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                        if (storage) {
                            at(Site.AFTER_STORE_CALL, method.getName());
                        }
                        if (feedCalls && result instanceof ChangeSubscription subscription) {
                            return subscribed(subscription);
                        }
                        return result;
                    });
        }

        // a subscription whose resume is a call of the store too (the feed's calls)
        private ChangeSubscription subscribed(ChangeSubscription subscription) {
            return new ChangeSubscription() {
                @Override
                public void resume() {
                    at(Site.BEFORE_STORE_CALL, "resume");
                    subscription.resume();
                    at(Site.AFTER_STORE_CALL, "resume");
                }

                @Override
                public void check() {
                    subscription.check();
                }

                @Override
                public void close() {
                    subscription.close();
                }
            };
        }

        // the adapter's creating the store, a call of it outside its interface: an Error before or after it
        void creating(Runnable step) {
            at(Site.BEFORE_STORE_CALL, "createStore");
            step.run();
            at(Site.AFTER_STORE_CALL, "createStore");
        }

        // the core's methods on the stack past the store guard and the executors: the outermost (the API's call, or the
        // background task) and the innermost (the step making the call)
        private static String caller() {
            List<String> core = core();
            return core.isEmpty() ? "unknown" : core.get(core.size() - 1) + " via " + core.get(0);
        }

        // every one of them, innermost first
        private static String chain() {
            return String.join(" ", core());
        }

        private static List<String> core() {
            return StackWalker.getInstance().walk(frames -> frames
                    .filter(frame -> frame.getClassName().startsWith(InternalCore.class.getPackageName() + ".Internal")
                            && !frame.getClassName().startsWith(InternalStoreGuard.class.getName())
                            && !frame.getClassName().startsWith(InternalExecutors.class.getName())
                            && !frame.getClassName().contains("Test"))
                    .map(frame -> frame.getClassName().substring(frame.getClassName().lastIndexOf('.') + 1) + "#"
                            + frame.getMethodName().replaceFirst("^lambda\\$", "").replaceFirst("\\$\\d+$", ""))
                    .toList());
        }
    }

    // the faults of a single operation
    static Stream<Injected> operationFaults() {
        return Stream.of(Injected.WRITE_FAILS, Injected.WRITE_OF_UNKNOWN_OUTCOME, Injected.READ_FAILS);
    }

    // the faults with recovery work of their own
    static Stream<Injected> recoveredFaults() {
        return Stream.of(Injected.GAP, Injected.INTERRUPTION, Injected.STORE_DOWN);
    }

    // the faults of the store's calls ending in an Error, hit by whichever call of either instance comes next
    static Stream<Injected> errorFaults() {
        return Stream.of(Injected.ERROR_BEFORE_STORE_CALL, Injected.ERROR_AFTER_STORE_CALL);
    }

    // one operation of one instance, and what the specification checks right after it
    record Step(int instance, String name, BiConsumer<DistributedLoadingCache<String, String>, Run> run) {

        static Step put(int instance, String value) {
            return new Step(instance, "put " + value, (cache, run) -> {
                if (run.called(instance, false, plain -> {
                    plain.put(KEY, value);
                    return null;
                })) {
                    run.wrote(instance);
                    run.commits.put(value, run.truth.latest(TABLE, KEY_HASH));
                }
                run.read(instance);
            });
        }

        // an atomic write: stored only where the key is absent, everywhere
        static Step putIfAbsent(int instance, String value) {
            return new Step(instance, "putIfAbsent " + value, (cache, run) -> {
                List<@Nullable Object> previous = new ArrayList<>();
                if (run.called(instance, true, plain -> {
                    String answer = plain.asMap().putIfAbsent(KEY, value);
                    previous.add(answer);
                    return answer;
                }) && previous.get(0) == null) {
                    run.wrote(instance);
                }
                run.read(instance);
            });
        }

        // a load through Caffeine's callback, the source's value where the key is missing everywhere
        static Step load(int instance) {
            return new Step(instance, "load", (cache, run) -> {
                run.called(instance, true, plain -> plain.get(KEY, key -> {
                    run.errors.source();
                    return SOURCE_VALUE;
                }));
                run.read(instance);
            });
        }

        // a bulk load of the key
        static Step loadAll(int instance) {
            return new Step(instance, "loadAll", (cache, run) -> {
                run.called(instance, true, plain -> plain.getAll(List.of(KEY),
                        keys -> {
                            run.errors.source();
                            return Map.of(KEY, SOURCE_VALUE);
                        }));
                run.read(instance);
            });
        }

        // a refresh by the first instance's loader: its future not waited for, its work pending as any other (no parity:
        // its result is a future, and a plain Caffeine's reload would run at once)
        static Step refresh() {
            return new Step(0, "refresh", (cache, run) -> {
                try {
                    run.refreshes.get(0).add(cache.refresh(KEY));
                } catch (RuntimeException e) {
                    // a failure, as any call may meet
                }
            });
        }

        // the first instance's value overwritten elsewhere and a gap right after, in one step: the message of the write
        // and the gap on their way, so that whatever the first instance does next may come before either, between
        // them, or before the check of its copy
        static Step overwrittenInAGap() {
            return new Step(0, "overwritten elsewhere in a gap", (cache, run) -> {
                run.instances.get(1).put(KEY, "<other>");
                run.commits.put("<other>", run.truth.latest(TABLE, KEY_HASH));
                run.fault = Injected.GAP;
                Injected.GAP.inject(run.database);
            });
        }

        // the mark of a refill by the first instance, kept for the invalidation by it
        static Step mark() {
            return new Step(0, "mark", (cache, run) -> {
                try {
                    run.mark = cache.distributedPolicy().store().mark();
                } catch (RuntimeException e) {
                    // the store not read: no mark, and no invalidation by it
                }
            });
        }

        // the end of the first instance's refill: every value written before its mark invalidated, those since kept
        static Step invalidateAllBeforeMark() {
            return new Step(0, "invalidateAllBeforeMark", (cache, run) -> {
                DistributedPolicy.Mark mark = run.mark;
                if (mark != null) {
                    try {
                        cache.distributedPolicy().store().invalidateAllBeforeMark(mark);
                    } catch (RuntimeException e) {
                        // a failure, as any call may meet
                    }
                }
            });
        }

        // by the first instance, an asynchronous put (AsyncCache#put) of "slow", a future its source completes later,
        // a pending task whose moment the choices take: the put pending meanwhile, overtaken or not by the instance's
        // next steps. Its value is the instance's word from the call on (lastWordStored); nothing checked as its
        // write, as no read waits for it
        static Step putLater() {
            return new Step(0, "putLater slow", (cache, run) -> {
                CompletableFuture<String> future = new CompletableFuture<>();
                run.async().put(KEY, future);
                run.refreshes.get(0).add(future);
                run.environment.hop(() -> future.complete("slow"));
            });
        }

        // by the first instance, an asynchronous load (AsyncCache#get with an asynchronous source) whose source
        // answers later, a pending task whose moment the choices take: the load in flight meanwhile, met or not by the
        // instance's next steps (sourcedOnce)
        static Step loadLater() {
            return new Step(0, "loadLater", (cache, run) -> run.refreshes.get(0).add(
                    run.async().get(KEY, (key, executor) -> {
                        CompletableFuture<String> future = new CompletableFuture<>();
                        run.environment.hop(() -> {
                            run.sourced[0]++;
                            future.complete(SOURCE_VALUE);
                        });
                        return future;
                    })));
        }

        static Step invalidate(int instance) {
            return new Step(instance, "invalidate", (cache, run) -> {
                if (run.called(instance, false, plain -> {
                    plain.invalidate(KEY);
                    return null;
                })) {
                    run.wrote(instance);
                    run.readNothing(instance, "invalidated");
                }
            });
        }

        // by the first instance
        static Step invalidateAll() {
            return new Step(0, "invalidateAll", (cache, run) -> {
                if (run.called(0, false, plain -> {
                    plain.invalidateAll();
                    return null;
                })) {
                    run.readNothing(0, "invalidated all");
                }
            });
        }

        // by the second instance, the store's size estimated (DistributedPolicy.Store#estimatedSize): known at once or
        // refreshed in the background, a pending task whose moment the choices take; its answer checked at rest only
        // (sizeAfterFullInvalidateAll)
        static Step size() {
            return new Step(1, "size", (cache, run) -> cache.distributedPolicy().store().estimatedSize());
        }

        static Step read(int instance) {
            return new Step(instance, "read", (cache, run) -> {
                run.called(instance, true, plain -> plain.getIfPresent(KEY));
                run.read(instance);
            });
        }
    }

    @Test
    void a_write_and_a_read_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.put(0, "v2"), Step.read(1)));
    }

    @Test
    void an_invalidation_and_a_read_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(0), Step.read(1)));
    }

    @Test
    void an_invalidation_of_a_value_written_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)));
    }

    // the faults of a single operation: two to three seconds each
    @ParameterizedTest
    @MethodSource("operationFaults")
    void an_invalidation_of_a_value_written_elsewhere_meeting_a_fault_at_every_point(Injected fault) {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)), List.of(fault));
    }

    // An Error (the heap full for a moment) in a call of the store, before it reaches the store or after it returned
    // (a write applied), in every call of every order: the call it hits fails, the API's with the error, and the
    // specification holds as for any failure (Fault.ERROR relaxes nothing). Three to five seconds
    @ParameterizedTest
    @MethodSource("errorFaults")
    @Covers(operations = {Operation.READ, Operation.WRITE, Operation.INVALIDATE, Operation.APPLY_MESSAGE},
            seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void an_invalidation_of_a_value_written_elsewhere_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)), fault,
                new ExhaustiveChoices(), "InternalDistributedCache#getIfPresent", "InternalDistributedCache#put",
                "InternalDistributedCache#invalidate", "InternalDelivery#drain");
    }

    @ParameterizedTest
    @MethodSource("errorFaults")
    @Covers(operations = Operation.ATOMIC, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void two_instances_putting_if_absent_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.putIfAbsent(0, "v1"), Step.putIfAbsent(1, "v2"), Step.read(1)), fault,
                new ExhaustiveChoices(), "putIfAbsent via InternalCore#readWithControl",
                "putIfAbsent via InternalCore#decide");
    }

    // the errors of two writers hit no call the scenarios above leave out (a put, a read, a message's check): with the
    // model checking only (143,000 and 206,000 runs, 26 seconds for the two)
    @ParameterizedTest
    @MethodSource("errorFaults")
    @EnabledIfSystemProperty(named = "modelchecking", matches = "true")
    void two_instances_writing_the_key_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.put(0, "v1"), Step.put(1, "v2"), Step.read(0), Step.read(1)), fault,
                new ExhaustiveChoices(), "InternalDistributedCache#put");
    }

    // in every order 2.6 and 3.0 million runs (five minutes for the two), so with the model checking only; in every
    // build every run deviating from the default order at most four times (27,000 and 30,000 runs, four seconds)
    @ParameterizedTest
    @MethodSource("errorFaults")
    @Covers(operations = {Operation.INVALIDATE_ALL, Operation.REVALIDATION}, seams = Seam.STORE_CALL,
            faults = Fault.ERROR)
    void an_invalidate_all_of_a_value_read_elsewhere_meeting_an_error_in_every_call(Injected fault) {
        exploreErrors(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidateAll(), Step.read(1)), fault,
                Boolean.getBoolean("modelchecking") ? new ExhaustiveChoices() : ExhaustiveChoices.deviatingAtMost(4),
                "InternalDistributedCache#invalidateAll", "InternalCore#revalidateInBackground");
    }

    // Two Errors in one run at a delivered message's processing: applying it fails, then the gap that reports this
    // fails too. The delivery tries the gap once more; before, the second Error left it, the gap lost and the copy of
    // the message's key trusted (the audit by bug class, 2026-12-14, candidate B: "an Error in a gap of
    // InternalDelivery"; found by this scenario with the fix taken back). Every run deviating from the default order
    // at most four times, in every order with the model checking
    @Test
    @Covers(operations = Operation.APPLY_MESSAGE, seams = Seam.MESSAGE, faults = Fault.ERROR)
    void an_invalidation_of_a_value_written_elsewhere_meeting_two_errors_in_processing_its_message() {
        Errors errors = new Errors();
        errors.twice();
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(0), Step.read(1)),
                List.of(Injected.ERROR_IN_MESSAGE), Boolean.getBoolean("modelchecking") ? new ExhaustiveChoices()
                        : ExhaustiveChoices.deviatingAtMost(4), errors);
        assertThat(errors.hit()).as("the gap hit").anyMatch(hit -> hit.startsWith("a gap from"));
    }

    // An Error at the other sites (the source, a hop to the store executor with or without a thread of its own, a
    // delivered message's processing), and at the store's calls of the operations the scenarios above leave out, in
    // every call of every run: each scenario with the sites it reaches, and the calls its errors must hit. Every run
    // deviating from the default order at most three times, six with the model checking
    static Stream<Arguments> errorsAtEverySite() {
        List<Step> invalidation = List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0));
        List<Step> load = List.of(Step.load(0), Step.load(1), Step.read(1));
        List<Step> loadAll = List.of(Step.loadAll(0), Step.loadAll(1));
        List<Step> refresh = List.of(Step.put(0, "v1"), Step.refresh(), Step.put(1, "v2"), Step.read(0));
        List<Step> refill = List.of(Step.put(0, "v1"), Step.read(1), Step.mark(), Step.invalidateAllBeforeMark(),
                Step.read(1));
        List<Step> putIfAbsent = List.of(Step.putIfAbsent(0, "v1"), Step.putIfAbsent(1, "v2"), Step.read(1));
        List<Step> invalidateAll = List.of(Step.put(0, "v1"), Step.read(1), Step.invalidateAll(), Step.read(1));
        String drain = "execute from InternalDelivery#onChanges";
        String message = "applying a message from InternalDelivery#drain";
        Stream.Builder<Arguments> scenarios = Stream.builder();
        Map<String, List<Step>> named = new LinkedHashMap<>();
        named.put("invalidation", invalidation);
        named.put("load", load);
        named.put("loadAll", loadAll);
        named.put("refresh", refresh);
        named.put("refill", refill);
        named.put("putIfAbsent", putIfAbsent);
        named.put("invalidateAll", invalidateAll);
        named.forEach((name, steps) -> {
            scenarios.add(Arguments.of(name, steps, Injected.ERROR_AT_HOP, List.of(drain)));
            scenarios.add(Arguments.of(name, steps, Injected.ERROR_AT_HOP_NO_THREAD, List.of(drain)));
            scenarios.add(Arguments.of(name, steps, Injected.ERROR_IN_MESSAGE, List.of(message)));
        });
        for (Injected fault : List.of(Injected.ERROR_BEFORE_STORE_CALL, Injected.ERROR_AFTER_STORE_CALL)) {
            scenarios.add(Arguments.of("load", load, fault, List.of("read from InternalDistributedCache#get via",
                    "write from InternalDistributedCache#get via")));
            scenarios.add(Arguments.of("loadAll", loadAll, fault, List.of("read from InternalDistributedCache#getAll",
                    "write from InternalDistributedCache#getAll")));
            scenarios.add(Arguments.of("refresh", refresh, fault, List.of("from InternalCore#outsideCaffeine via",
                    "write from InternalDistributedCache#put")));
            scenarios.add(Arguments.of("refill", refill, fault,
                    List.of("time from InternalDistributedPolicy$StoreView#mark",
                            "writeControl from InternalDistributedPolicy$StoreView#invalidateAllBeforeMark")));
        }
        scenarios.add(Arguments.of("load", load, Injected.ERROR_IN_SOURCE,
                List.of("source from InternalDistributedCache#get via")));
        scenarios.add(Arguments.of("loadAll", loadAll, Injected.ERROR_IN_SOURCE,
                List.of("source from InternalDistributedCache#getAll")));
        scenarios.add(Arguments.of("refresh", refresh, Injected.ERROR_IN_SOURCE,
                List.of("source from InternalCore#outsideCaffeine via InternalCore$Loader")));
        scenarios.add(Arguments.of("refresh", refresh, Injected.ERROR_AT_HOP,
                List.of("execute from InternalDistributedLoadingCache#refresh")));
        scenarios.add(Arguments.of("refill", refill, Injected.ERROR_AT_HOP,
                List.of("execute from InternalDistributedPolicy$StoreView#invalidateAllBeforeMark via "
                        + "InternalCore#revalidateInBackground")));
        return scenarios.build();
    }

    @ParameterizedTest(name = "{0}, {2}")
    @MethodSource("errorsAtEverySite")
    @Covers(operations = {Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.REFILL},
            seams = Seam.STORE_CALL, faults = Fault.ERROR)
    @Covers(operations = {Operation.LOAD, Operation.REFRESH}, seams = Seam.CAFFEINE_CALLBACK, faults = Fault.ERROR)
    @Covers(operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.REFILL}, seams = Seam.MESSAGE,
            faults = Fault.ERROR)
    @Covers(operations = {Operation.APPLY_MESSAGE, Operation.REFRESH, Operation.REVALIDATION},
            seams = Seam.EXECUTOR_HOP, faults = Fault.ERROR)
    void a_scenario_meeting_an_error_at_every_call_of_a_site(String name, List<Step> steps, Injected fault,
                                                             List<String> hits) {
        exploreErrors(steps, fault, ExhaustiveChoices.deviatingAtMost(Boolean.getBoolean("modelchecking") ? 6 : 3),
                hits.toArray(String[]::new));
    }

    // A refresh's copy against a write elsewhere, delivered while the refresh runs (VISION.md, step 9c, phase 3: the
    // open question of a refresh's reservation). Of a key held, the reload runs unreserved (InternalCore#startReload
    // reserves only for its write), so a message meanwhile drops the old copy at once: no copy trusted below it in any
    // order (3.5 million runs, 100 seconds: with the model checking)
    @Test
    @EnabledIfSystemProperty(named = "modelchecking", matches = "true")
    void a_refresh_of_a_held_key_trusts_no_copy_below_a_write_processed_during_its_reload() {
        explore(List.of(Step.put(0, "v1"), Step.refresh(), Step.put(1, "v2"), Step.read(0)), List.of(),
                new ExhaustiveChoices());
    }

    // Of a key not held, the load is reserved from its start (InternalCore#startLoad) and released once the future
    // Caffeine holds is complete, in the task completing it: a write elsewhere processed during the load leaves no
    // loaded copy trusted below it in any order (a release as a task of its own left one, for as long as the store
    // executor's queue took; 196,830 runs, five seconds)
    @Test
    void a_refresh_of_a_missing_key_trusts_no_copy_below_a_write_processed_during_its_load() {
        explore(List.of(Step.refresh(), Step.put(1, "v2"), Step.read(0)), List.of(), new ExhaustiveChoices());
    }

    // A lost history (a gap reported, the store intact: no relaxation) and a lost row (the key's row evicted: a holder
    // may keep the value the store forgot) at every point of each scenario, every run deviating from the default order
    // at most three times, four with the model checking
    static Stream<Arguments> lostHistoryOrRow() {
        Map<String, List<Step>> named = new LinkedHashMap<>();
        named.put("invalidation", List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)));
        named.put("load", List.of(Step.load(0), Step.load(1), Step.read(1)));
        named.put("loadAll", List.of(Step.loadAll(0), Step.loadAll(1)));
        named.put("refresh", List.of(Step.put(0, "v1"), Step.refresh(), Step.put(1, "v2"), Step.read(0)));
        named.put("refill", List.of(Step.put(0, "v1"), Step.read(1), Step.mark(), Step.invalidateAllBeforeMark(),
                Step.read(1)));
        named.put("invalidateAll", List.of(Step.put(0, "v1"), Step.read(1), Step.invalidateAll(), Step.read(1)));
        Stream.Builder<Arguments> scenarios = Stream.builder();
        named.forEach((name, steps) -> {
            scenarios.add(Arguments.of(name, steps, Injected.HISTORY_LOST));
            scenarios.add(Arguments.of(name, steps, Injected.ROW_LOST));
        });
        return scenarios.build();
    }

    @ParameterizedTest(name = "{0}, {2}")
    @MethodSource("lostHistoryOrRow")
    @Covers(operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH,
            Operation.INVALIDATE_ALL, Operation.REFILL, Operation.APPLY_MESSAGE, Operation.REVALIDATION},
            seams = Seam.FEED, faults = Fault.HISTORY_LOST)
    @Covers(operations = {Operation.BULK_LOAD, Operation.REFRESH, Operation.INVALIDATE_ALL}, seams = Seam.STORE_STATE,
            faults = Fault.ROW_LOST)
    void a_scenario_meeting_a_lost_history_or_row_at_every_point(String name, List<Step> steps, Injected fault) {
        explore(steps, List.of(fault),
                ExhaustiveChoices.deviatingAtMost(Boolean.getBoolean("modelchecking") ? 4 : 3), new Errors());
    }

    // the faults of the feed and the store: their recovery is work of its own, which the choices interleave too (in
    // every order, a gap took more than two million runs even with a step less), so every run deviating from the
    // default order at most four times (about 15 seconds for the three), five with the model checking (70 seconds)
    @ParameterizedTest
    @MethodSource("recoveredFaults")
    void an_invalidation_of_a_value_written_elsewhere_meeting_a_recovered_fault_at_every_point(Injected fault) {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidate(1), Step.read(0)), List.of(fault),
                ExhaustiveChoices.deviatingAtMost(Boolean.getBoolean("modelchecking") ? 5 : 4));
    }

    // an instance that learned the store's size, then another's full invalidateAll: in every order of the count and
    // the message, the count from before is gone at rest (sizeAfterFullInvalidateAll)
    @Test
    @Covers(operations = {Operation.READ, Operation.INVALIDATE_ALL, Operation.APPLY_MESSAGE})
    void a_size_learned_before_an_invalidate_all_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.size(), Step.invalidateAll()));
    }

    // a refresh on a store executor that may run each task at once in the caller (CallerRunsPolicy saturated, a direct
    // executor), at every hop a choice: the synchronous reloader handed over from inside Caffeine's call ran with that
    // call's mark still set, so the store calls of a source reading another cache counted as calls under Caffeine's
    // lock, which the guard asserts against (the audit by bug class,
    // 2026-12-14, candidate A: "a CallerRunsPolicy executor slips past the invariant", found by this scenario with the
    // fix taken back)
    @Test
    @Covers(operations = Operation.REFRESH)
    void a_refresh_with_hops_that_may_run_in_the_caller_in_every_order() {
        Errors errors = new Errors();
        errors.callerRuns();
        explore(List.of(Step.put(0, "v1"), Step.refresh(), Step.read(0)), List.of(), new ExhaustiveChoices(), errors);
    }

    // an asynchronous put whose future completes at any point, overtaken here or not by an invalidation, by another
    // put (lastWordStored), with the other instance reading
    @ParameterizedTest
    @ValueSource(strings = {"invalidate", "put"})
    @Covers(operations = {Operation.ASYNC, Operation.WRITE, Operation.INVALIDATE})
    void a_pending_put_overtaken_or_not_in_every_order(String overtaking) {
        explore(List.of(Step.putLater(), overtaking.equals("put") ? Step.put(0, "fast") : Step.invalidate(0),
                Step.read(1)));
    }

    // two asynchronous loads of a removed key with a getIfPresent between, the source answering at any point: the
    // second joins the first (sourcedOnce)
    @Test
    @Covers(operations = {Operation.ASYNC, Operation.LOAD, Operation.READ})
    void asynchronous_loads_with_a_read_between_in_every_order() {
        explore(List.of(Step.invalidate(0), Step.loadLater(), Step.read(0), Step.loadLater()));
    }

    // an instance only writing after another's invalidateAll, and a failover at any point onto a store clock behind
    // the cut-off, its gap told while the writer's guard is open: the gap's pass, stopped at the open guard, runs
    // again once a probe gets through and reads the control row, which tells the clock behind (aheadOfClock), so the
    // writer's own copy, stamped before the cut-off and hidden for good, is checked and dropped once the clock has
    // passed it. Ended for good, the pass left the writer serving its copy, trusted, while the store hides it (the
    // audit by bug class, 2026-12-14, candidate B: "a gap's pass skips the copies and the control row while the guard
    // is open, and nothing repeats it", found by this scenario with the fix taken back)
    @Test
    @Covers(operations = Operation.REVALIDATION, seams = Seam.CLOCK, faults = Fault.STORE_CLOCK_BEHIND)
    void a_failover_onto_a_clock_behind_while_the_guard_is_open_in_every_order() {
        explore(List.of(Step.invalidateAll(), Step.put(1, "v2"), Step.read(1)),
                List.of(Injected.FAILOVER_BEHIND_WHILE_GUARD_OPEN), Boolean.getBoolean("modelchecking")
                        ? new ExhaustiveChoices() : ExhaustiveChoices.deviatingAtMost(4));
    }

    @Test
    void two_instances_writing_the_key_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.put(1, "v2"), Step.read(0), Step.read(1)));
    }

    // two minutes: with the model checking (InternalInterleavingTest), not in every build
    @Test
    @EnabledIfSystemProperty(named = "modelchecking", matches = "true")
    void an_invalidate_all_and_a_write_elsewhere_in_every_order() {
        explore(List.of(Step.put(0, "v1"), Step.read(1), Step.invalidateAll(), Step.put(1, "v2")));
    }

    // the calls hit are checked against the callers given (the API's methods, or the background work), which the
    // scenario's @Covers claims: a coverage claimed but not reached fails
    private static void exploreErrors(List<Step> steps, Injected fault, ExhaustiveChoices choices, String... callers) {
        Errors errors = new Errors();
        try {
            explore(steps, List.of(fault), choices, errors);
        } finally {
            System.out.println("the errors hit: " + errors.hit());
        }
        for (String caller : callers) {
            assertThat(errors.hit()).as("the calls of the store an error hit").anyMatch(hit -> hit.contains(caller));
        }
    }

    private static void explore(List<Step> steps) {
        explore(steps, List.of());
    }

    private static void explore(List<Step> steps, List<Injected> faults) {
        explore(steps, faults, new ExhaustiveChoices());
    }

    // with the given faults, each at every point of every order the choices take, one per run (and none)
    private static void explore(List<Step> steps, List<Injected> faults, ExhaustiveChoices choices) {
        explore(steps, faults, choices, new Errors());
    }

    private static void explore(List<Step> steps, List<Injected> faults, ExhaustiveChoices choices,
                                Errors errors) {
        explore(steps, faults, choices, errors, Variant.PLAIN);
    }

    private static void explore(List<Step> steps, List<Injected> faults, ExhaustiveChoices choices,
                                Errors errors, Variant variant) {
        List<String> violations = new ArrayList<>();
        long started = System.nanoTime();
        long depth = 0;
        // the core logs what it meets (an error with its stack, a gap, a store not answering), which in tens of
        // thousands of runs would take the test's time and fill the build's log (300 MB on GitHub, 2026-12-23, from the
        // fault scenarios that kept it): what is logged meanwhile is dropped (the tests' logging writes to the
        // System.err of the moment, LogCapture). A violation names the choices that replay it
        PrintStream original = System.err;
        System.setErr(new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8));
        try {
            do {
                assertThat(choices.runs()).as("explored to its end within " + MOST_RUNS + " runs")
                        .isLessThan(MOST_RUNS);
                List<String> found = new Run(choices, faults, errors, variant).go(steps);
                depth = Math.max(depth, choices.toString().isEmpty() ? 0 : choices.toString().split(" ", -1).length);
                if (!found.isEmpty()) {
                    violations.add(found + " (replay: " + choices + ")");
                }
            } while (choices.nextRun() && violations.size() < 3);
        } finally {
            System.setErr(original);
        }
        System.out.printf("%s, faults %s: %,d runs, at most %d choices deep, %d ms%n",
                steps.stream().map(step -> step.instance() + " " + step.name()).toList(), faults, choices.runs(), depth,
                (System.nanoTime() - started) / 1_000_000);
        assertThat(violations).as("violations, each with the choices that replay it").isEmpty();
    }

    // the caches' settings: a variant of the parity test's, whether the store's expiry per entry decides, and whether
    // the caches are asynchronous ones, driven through their synchronous view too (the API's methods)
    private record Variant(Timing timing, boolean deciding, boolean async) {

        private static final Variant PLAIN = new Variant(Timing.NONE, false, false);

        // those the views of the policies need between them
        static List<Variant> all() {
            List<Variant> all = new ArrayList<>();
            // without an expiry at all, the same methods as with the store's alone
            for (Timing timing : EnumSet.complementOf(EnumSet.of(Timing.PLAIN))) {
                all.add(new Variant(timing, false, true));
            }
            all.add(new Variant(Timing.NONE, true, true));
            return all;
        }
    }

    // an instance under exploration as the parity test's operations see it
    private record ExploredSide(LoadingCache<String, String> sync, AsyncLoadingCache<String, String> async,
                                SimulatedEnvironment environment) implements CaffeineParityTest.Side {

        // at once, in a thread of its own: real time decides nothing in a run
        @Override
        public void soon(Runnable completion) {
            new Thread(completion).start();
        }

        @Override
        public boolean ticking() {
            return true;
        }
    }

    // one call of a method of the API, with the settings that offer it
    private record Method(String description, CaffeineParityTest.Call call, Variant variant) {

        @Override
        public String toString() {
            return description + " " + variant;
        }
    }

    // the operations on what Caffeine has none of
    private static List<CaffeineParityTest.Step> distributedOperations() {
        return List.of(
                distributed("distributedStats()", DistributedCache::distributedStats),
                distributed("synchronizationState()", cache -> cache.distributedPolicy().synchronizationState()),
                distributed("distributionMode()", cache -> cache.distributedPolicy().distributionMode()),
                distributed("negativeCaching()", cache -> cache.distributedPolicy().negativeCaching()),
                onStore("get", store -> store.get(KEY)),
                onStore("getAll", store -> store.getAll(List.of(KEY))),
                onStore("entries", store -> {
                    try (Stream<Map.Entry<String, StoredValue<String>>> entries = store.entries()) {
                        return entries.toList();
                    }
                }),
                onStore("estimatedSize", DistributedPolicy.Store::estimatedSize),
                onStore("estimatedSizeNow", DistributedPolicy.Store::estimatedSizeNow),
                onStore("expireEverywhereAfterWrite", store -> store.expireEverywhereAfterWrite()
                        .map(InternalExplorationTest::expiresAfterHalfAnHour)),
                onStore("expireStoreOnlyAfterWrite", store -> store.expireStoreOnlyAfterWrite()
                        .map(InternalExplorationTest::expiresAfterHalfAnHour)),
                onStore("expireEverywhereAfterWrite zero", store -> store.expireEverywhereAfterWrite().map(expiry -> {
                    expiry.setExpiresAfter(Duration.ZERO);
                    return "set";
                })),
                onStore("expireStoreOnlyAfterWrite zero", store -> store.expireStoreOnlyAfterWrite().map(expiry -> {
                    expiry.setExpiresAfter(Duration.ZERO);
                    return "set";
                })),
                onStore("expireEverywhereVariably put", store -> store.expireEverywhereVariably().map(expiry -> {
                    expiry.put(KEY, "timed", Duration.ofMinutes(30));
                    return "put";
                })),
                onStore("expireEverywhereVariably put zero", store -> store.expireEverywhereVariably().map(expiry -> {
                    expiry.put(KEY, "over", Duration.ZERO);
                    return "put";
                })),
                onStore("maximumSize", store -> store.maximumSize().map(size -> {
                    size.setMaximumSize(size.getMaximumSize() / 2);
                    return "set";
                })),
                onStore("invalidateAllBeforeMark", store -> {
                    store.invalidateAllBeforeMark(store.mark());
                    return null;
                }),
                onStore("invalidateAllOlderThan", store -> {
                    store.invalidateAllOlderThan(Duration.ofMinutes(1));
                    return null;
                }),
                onStore("invalidateAllOlderThan zero", store -> {
                    store.invalidateAllOlderThan(Duration.ZERO);
                    return null;
                }),
                new CaffeineParityTest.Step("async.views", true, random -> new CaffeineParityTest.Named("async views",
                        side -> List.of(((DistributedAsyncLoadingCache<String, String>) side.async())
                                .distributedPolicy().distributionMode(), side.async().synchronous().estimatedSize()))),
                new CaffeineParityTest.Step("stats", true, random -> new CaffeineParityTest.Named("stats()",
                        side -> side.sync().stats())));
    }

    // the operations showing this instance's copies as they are, checked or not, as documented: the maps' iterations
    // and their entries, and the policy's quiet reads
    private static final Pattern LOCAL_VIEW = Pattern.compile(
            "asMap\\(\\) (views|entry )|iterator\\(\\)|IfPresentQuietly");

    // starts the names of the operations on the store's view
    private static final String STORE_VIEW = "store().";

    private static Object expiresAfterHalfAnHour(DistributedPolicy.FixedExpiry expiry) {
        Duration before = expiry.getExpiresAfter();
        expiry.setExpiresAfter(Duration.ofMinutes(30));
        return before;
    }

    private static CaffeineParityTest.Step distributed(String name,
            Function<DistributedCache<String, String>, @Nullable Object> call) {
        return new CaffeineParityTest.Step(name, true, random -> new CaffeineParityTest.Named(name,
                side -> call.apply((DistributedLoadingCache<String, String>) side.sync())));
    }

    private static CaffeineParityTest.Step onStore(String name,
            Function<DistributedPolicy.Store<String, String>, @Nullable Object> call) {
        return distributed(STORE_VIEW + name, cache -> call.apply(cache.distributedPolicy().store()));
    }

    // the calls explored: of the parity test's operations and those above, drawn for one key, each call that reaches a
    // method or a class of argument no call before it did, by the recorder of the parity test
    private static List<Method> methods(CaffeineParityTest.Recorder recorder) {
        List<Method> methods = new ArrayList<>();
        Random random = new CaffeineParityTest.OfOneKey(0, KEY);
        for (Variant variant : Variant.all()) {
            try (CaffeineParityTest.Pair pair = new CaffeineParityTest.Pair(CacheBackend.of(new InMemoryDatabase()), true,
                    1, DistributionMode.INVALIDATE, true, variant.deciding(), variant.timing())) {
                CaffeineParityTest.DistributedSide instance = pair.instances.get(0);
                // the proxies implement the interfaces they are recorded as
                @SuppressWarnings("unchecked")
                CaffeineParityTest.Side side = new CaffeineParityTest.RecordedSide(
                        (LoadingCache<String, String>) recorder.recorded("sync", DistributedLoadingCache.class,
                                instance.sync()),
                        (AsyncLoadingCache<String, String>) recorder.recorded("async",
                                DistributedAsyncLoadingCache.class, instance.async()));
                List<CaffeineParityTest.Step> operations = new ArrayList<>(distributedOperations());
                operations.addAll(CaffeineParityTest.asyncOperations(true));
                operations.addAll(CaffeineParityTest.syncOperations(true));
                // three calls in one: the rules here are for one, and each of them is explored by its own operation
                operations.removeIf(operation -> operation.name().equals("async.getInFlight"));
                for (CaffeineParityTest.Step operation : operations) {
                    for (int draw = 0; draw < 60; draw++) {
                        instance.sync().put(KEY, "v1"); // an entry to work on, put behind the proxies
                        CaffeineParityTest.Named named = operation.draw().apply(random);
                        int reached = recorder.reached();
                        CaffeineParityTest.outcome(named.call(), side);
                        if (recorder.reached() > reached) {
                            methods.add(new Method(named.description(), named.call(), variant));
                        }
                    }
                }
            }
        }
        return methods;
    }

    // Every method of the API (VISION.md, step 9c, the fresh audit's extension 1: the operations explored were chosen
    // by hand, so that a method behaving unlike the one explored for its group went unseen). The caches, asMap() and
    // its views, both policies, synchronous and asynchronous, with every class of argument their parameters have: each
    // call by an instance holding the key's value, against a write elsewhere, and by one holding nothing. Every run
    // deviating from the default order at most twice, three times with the model checking. Found by reflection what
    // there is to call: a method, a view or a policy added fails here until an operation calls it
    @Test
    @Covers(operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.REFILL, Operation.ASYNC})
    void every_method_of_the_api_against_a_write_elsewhere() {
        CaffeineParityTest.Recorder recorder = new CaffeineParityTest.Recorder();
        List<Method> methods = methods(recorder);
        assertThat(DistributedPolicy.class.getDeclaredClasses()).as("the distributed policy's views, recorded")
                .filteredOn(view -> view.getDeclaredMethods().length > 0)
                .allMatch(CaffeineParityTest.Recorder::records);
        assertThat(recorder.unrecorded()).as("views no operation is handed").isEmpty();
        assertThat(recorder.uncalled()).as("methods no operation explored calls").filteredOn(method ->
                !NOT_EXPLORED.containsKey(method)).isEmpty();
        assertThat(recorder.undrawn()).as("an argument's class no operation explored draws").isEmpty();

        int deviations = Boolean.getBoolean("modelchecking") ? 3 : 2;
        List<String> violated = new ArrayList<>();
        for (Method method : methods) {
            Step step = new Step(0, method.description(), (cache, run) -> run.method(method.description(), method.call()));
            for (List<Step> steps : List.of(
                    List.of(Step.put(0, "<own>"), step, Step.put(1, "<other>"), Step.read(0)),
                    List.of(step, Step.put(1, "<other>"), Step.read(0)),
                    List.of(Step.put(0, "<own>"), Step.overwrittenInAGap(), step, Step.read(0)))) {
                try {
                    explore(steps, List.of(), ExhaustiveChoices.deviatingAtMost(deviations), new Errors(),
                            method.variant());
                } catch (AssertionError e) {
                    violated.add(method + ", " + steps.stream().map(Step::name).toList() + ": " + e.getMessage());
                }
            }
        }
        assertThat(violated).as("methods with violations").isEmpty();
    }

    // Every method of the API against what its own instance still has under way: a put of a future not completed, a
    // refresh of a key held and of one not held, a load (2026-12-25: most findings of the audit's second round were two
    // operations of one instance, and the scenarios above have one there). A method that waits for the user's future or
    // for the load has no order to explore in the one thread of a run: such a pair ends its exploration, is counted,
    // and belongs to InternalOverlapTest, whose operations have threads of their own
    @Test
    @Timeout(1_800)
    @Covers(operations = {Operation.READ, Operation.LOAD, Operation.BULK_LOAD, Operation.REFRESH, Operation.WRITE,
            Operation.ATOMIC, Operation.INVALIDATE, Operation.INVALIDATE_ALL, Operation.REFILL, Operation.ASYNC})
    @SuppressWarnings({"ReferenceEquality", // the very step, whose like may come before it
            "JavaPrintToLogpoint"}) // what could not be explored is part of the result
    void every_method_of_the_api_against_work_of_its_own_instance() throws InterruptedException {
        int deviations = Boolean.getBoolean("modelchecking") ? 3 : 2;
        List<String> violated = new ArrayList<>();
        Map<String, Set<String>> waiting = new TreeMap<>();
        int known = 0;
        for (Method method : methods(new CaffeineParityTest.Recorder())) {
            Step step = new Step(0, method.description(), (cache, run) -> run.method(method.description(), method.call()));
            Word word = Word.ofPlain(method.call());
            known += word == null ? 0 : 1;
            for (List<Step> steps : List.of(
                    List.of(Step.putLater(), step, Step.read(0)),
                    List.of(Step.put(0, "<own>"), Step.putLater(), step, Step.read(0)),
                    List.of(Step.put(0, "<own>"), Step.refresh(), step, Step.read(0)),
                    List.of(Step.refresh(), step, Step.read(0)),
                    List.of(Step.loadLater(), step, Step.read(0)))) {
                String under = steps.stream().takeWhile(one -> one != step).map(Step::name).toList().toString();
                try {
                    if (!exploreUnlessWaiting(steps, ExhaustiveChoices.deviatingAtMost(deviations), method.variant(),
                            word)) {
                        waiting.computeIfAbsent(under, ignored -> new TreeSet<>()).add(method.description());
                    }
                } catch (AssertionError e) {
                    if ("future not completed".equals(e.getMessage())) { // the parity test's operation waits for it
                        waiting.computeIfAbsent(under, ignored -> new TreeSet<>()).add(method.description());
                    } else {
                        violated.add(method + ", " + steps.stream().map(Step::name).toList() + ": " + e.getMessage());
                    }
                }
            }
        }
        System.out.println("methods whose outcome plain Caffeine tells: " + known);
        assertThat(known).as("methods whose outcome plain Caffeine tells").isGreaterThan(20);
        waiting.forEach((under, methods) -> System.out.println("waiting for " + under + ": " + methods));
        assertThat(violated).as("methods with violations").isEmpty();
    }

    // what a key holds in the end, null for nothing
    private record Word(@Nullable String value) {

        // what the method leaves on a plain Caffeine, or null where that depends on what it held, a future not
        // completed among it, or where the method waits for that one
        static @Nullable Word ofPlain(CaffeineParityTest.Call call) throws InterruptedException {
            Word word = ofPlainHolding(call);
            if (word == null) {
                return null;
            }
            AsyncLoadingCache<String, String> plain = Caffeine.newBuilder().executor(Runnable::run)
                    .buildAsync(key -> SOURCE_VALUE);
            CompletableFuture<String> pending = new CompletableFuture<>();
            plain.put(KEY, pending);
            CompletableFuture<@Nullable Object> called = new CompletableFuture<>();
            Thread caller = new Thread(() -> {
                try {
                    called.complete(call.apply(new ExploredSide(plain.synchronous(), plain, new SimulatedEnvironment(0))));
                } catch (Throwable e) {
                    called.completeExceptionally(e);
                }
            });
            caller.start();
            caller.join(500);
            boolean waited = !called.isDone();
            pending.complete("slow");
            caller.join();
            if (waited || called.isCompletedExceptionally()) {
                return null;
            }
            CompletableFuture<String> left = plain.getIfPresent(KEY);
            return word.equals(new Word(left == null ? null : left.handle((value, failure) -> value).join()))
                    ? word : null;
        }

        private static @Nullable Word ofPlainHolding(CaffeineParityTest.Call call) {
            Set<Word> words = new HashSet<>();
            for (String held : List.of("", "<own>", "slow", SOURCE_VALUE)) {
                AsyncLoadingCache<String, String> plain = Caffeine.newBuilder().executor(Runnable::run)
                        .buildAsync(key -> SOURCE_VALUE);
                if (!held.isEmpty()) {
                    plain.synchronous().put(KEY, held);
                }
                try {
                    Object result = call.apply(new ExploredSide(plain.synchronous(), plain, new SimulatedEnvironment(0)));
                    if (result instanceof CompletableFuture<?> future) {
                        future.handle((value, failure) -> null).get(10, TimeUnit.SECONDS);
                    }
                    CompletableFuture<String> left = plain.getIfPresent(KEY);
                    words.add(new Word(left == null ? null : left.handle((value, failure) -> value)
                            .get(10, TimeUnit.SECONDS)));
                } catch (InterruptedException | ExecutionException | TimeoutException | RuntimeException e) {
                    return null; // no method of Caffeine's, or one failing
                }
            }
            return words.size() == 1 ? words.iterator().next() : null;
        }
    }

    // false: a run of the exploration waits for something only a later step or task would bring, and is given up
    private static boolean exploreUnlessWaiting(List<Step> steps, ExhaustiveChoices choices, Variant variant,
                                                @Nullable Word word) throws InterruptedException {
        PrintStream original = System.err;
        CompletableFuture<@Nullable Void> explored = new CompletableFuture<>();
        Errors errors = new Errors();
        errors.operationTimeout(Duration.ofMillis(100));
        errors.words(word);
        Thread thread = new Thread(() -> {
            try {
                explore(steps, List.of(), choices, errors, variant);
                explored.complete(null);
            } catch (Throwable e) {
                explored.completeExceptionally(e);
            }
        }, "exploring");
        thread.setDaemon(true);
        thread.start();
        long runs = -1;
        while (!explored.isDone()) {
            thread.join(runs < 0 ? 100 : 500);
            // parked, and still in the same run half a second later
            boolean parked = thread.getState() == Thread.State.WAITING;
            if (!explored.isDone() && parked && runs == choices.runs()) {
                System.setErr(original); // which the exploration would have put back
                return false;
            }
            runs = parked ? choices.runs() : -1;
        }
        try {
            explored.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof AssertionError violation) {
                throw violation;
            }
            throw e;
        }
        return true;
    }

    // the methods no operation needs to explore, each with the reason
    private static final Map<String, String> NOT_EXPLORED = Map.of(
            "sync close()", "ends the instance (InternalCloseContractTest)",
            "async close()", "ends the instance (InternalCloseContractTest)");

    // one run: its environment, store, instances and the specification's records of them
    private static final class Run {

        // the caches' settings: the parity test's variants
        private final Variant variant;

        private final ExhaustiveChoices choices;
        private final SimulatedEnvironment environment;
        private final InMemoryDatabase database;
        private final Truth truth = new Truth();
        private final List<DistributedLoadingCache<String, String>> instances;
        private final List<InstanceHistory> histories = List.of(new InstanceHistory("instance 0"),
                new InstanceHistory("instance 1"));
        private final List<String> violations = new ArrayList<>();
        private final List<Injected> faults;
        private final Errors errors;
        // per instance, its operations whose futures it did not wait for: refreshes, asynchronous puts and loads
        private final List<List<CompletableFuture<?>>> refreshes = List.of(new ArrayList<>(), new ArrayList<>());
        // the first instance's mark of its refill
        private DistributedPolicy.@Nullable Mark mark;
        private @Nullable Injected fault;
        // whether the scenario has a backdated invalidateAll (sizeAfterFullInvalidateAll)
        private boolean refills;
        // how far the store's clock is behind (FAILOVER_BEHIND_WHILE_GUARD_OPEN)
        private volatile long storeBehindMillis;
        // the first instance's asynchronous view on its core, made on first use (putLater, loadLater)
        private @Nullable AsyncCache<String, String> async;
        // the commit of each value put (Step#put), to judge what a method returns
        private final Map<String, Long> commits = new HashMap<>();
        // the first instance as built, where the caches are asynchronous ones (Variant#async)
        private final @Nullable AsyncLoadingCache<String, String> asyncLoading;
        // the scenario's last word on the key, in the order of the calls, while one instance alone writes it with
        // puts and invalidations (lastWordStored); per instance, the source's answers since the last write anywhere
        // (sourcedOnce)
        private @Nullable String lastWord;
        // what a method had written once it returned (methodWord), and whether a put's future was pending before it
        private @Nullable Word written;
        private boolean putPending;
        // whether the method wrote or removed something, or put a future whose write comes later
        private boolean removing;
        private final Set<Integer> writers = new HashSet<>();
        private boolean otherWrites;
        private boolean later;
        private final int[] sourced = new int[2];
        // the methods that write nothing and leave a load in flight alone; any other is taken for a write
        private static final Pattern READING = Pattern.compile("^(async )?(asMap\\(\\)( views| \\.|\\.)?)?"
                + "(getIfPresent|getAllPresent|get\\(|getAll\\(|containsKey|containsValue|size|isEmpty|policy|stats|estimated)");
        // the other methods called, each of which may overtake a load under way, whose source is asked once more then
        private int overtaking;
        // per instance, the highest version delivered to it of each hash, and its removal events
        private final List<Map<String, Long>> announced = List.of(new HashMap<>(), new HashMap<>());
        // the version of the row a lost row fault deleted, null before (ROW_LOST)
        private @Nullable Long lostUpTo;
        private final List<List<String>> removals = List.of(new ArrayList<>(), new ArrayList<>());

        @SuppressWarnings("resource") // the instances are closed at the run's end (go), which closes their views' core
        Run(ExhaustiveChoices choices, List<Injected> faults, Errors errors, Variant variant) {
            this.variant = variant;
            this.choices = choices;
            this.faults = faults;
            this.errors = errors;
            errors.disarm();
            faults.stream().map(Injected::site).filter(Objects::nonNull).findFirst()
                    .ifPresent(site -> errors.arm(choices, site));
            this.environment = SimulatedEnvironment.exploring(choices);
            environment.callerRuns(errors.hopsInCaller());
            environment.inject(errors);
            this.database = new InMemoryDatabase(() -> (environment.currentTimeMillis() - storeBehindMillis) * 1_000, 1,
                    StoreProfile.REDIS);
            database.simulate(environment.forDatabase());
            database.observeCommits(truth);
            if (variant.async()) {
                DistributedAsyncLoadingCache<String, String> first = builder(database, environment, errors,
                        announced.get(0), removals.get(0), variant).buildAsync(new Source(errors));
                this.asyncLoading = first;
                this.instances = List.of(first.synchronous(), builder(database, environment, errors, announced.get(1),
                        removals.get(1), variant).buildAsync(new Source(errors)).synchronous());
            } else {
                this.asyncLoading = null;
                this.instances = List.of(cache(database, environment, errors, announced.get(0), removals.get(0),
                        variant), cache(database, environment, errors, announced.get(1), removals.get(1), variant));
            }
            if (errors.hopsInCaller()) {
                errors.readingSource(DistributedCaffeine.<String, String>newBuilder(settings -> database.openStore("read"))
                        .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                                .withValueSerializer(StringSerializer.ofString()))
                        .withDistributionMode(DistributionMode.NONE)
                        .withEnvironment(new SimulatedEnvironment(0)).build());
            }
        }

        // the steps of each instance in their order, interleaved with each other and with the pending work as the
        // choices take them; then the time moved on until everything is done, and the checks at rest
        List<String> go(List<Step> steps) {
            refills = steps.stream().anyMatch(step -> step.name().contains("invalidateAllBeforeMark")
                    || step.name().contains("invalidateAllOlderThan"));
            putPending = steps.stream().anyMatch(step -> step.name().startsWith("putLater"));
            later = steps.stream().anyMatch(step -> step.name().startsWith("putLater")
                    || step.name().equals("loadLater"));
            try {
                List<Deque<Step>> queues = List.of(new ArrayDeque<>(), new ArrayDeque<>());
                steps.forEach(step -> queues.get(step.instance()).add(step));
                while (!queues.get(0).isEmpty() || !queues.get(1).isEmpty() || environment.hasPending()) {
                    // the options: a pending task first (the default order, every deviation from it a race: an
                    // operation overtaking work in flight, or a fault), then each instance's next step
                    List<Runnable> options = new ArrayList<>();
                    if (environment.hasPending()) {
                        options.add(environment::step);
                    }
                    for (int instance = 0; instance < 2; instance++) {
                        Deque<Step> queue = queues.get(instance);
                        DistributedLoadingCache<String, String> cache = instances.get(instance);
                        if (!queue.isEmpty()) {
                            options.add(() -> {
                                Step step = queue.remove();
                                step.run().accept(cache, this);
                                spoken(step);
                            });
                        }
                    }
                    if (fault == null) {
                        // a clock behind a cut-off only once there is one: stepping back before it, the clock lets
                        // an earlier write outlive the invalidateAll, a reorder no instance can tell (VISION.md, "The
                        // clock")
                        faults.stream().filter(injected -> injected.site() == null)
                                .filter(injected -> injected != Injected.FAILOVER_BEHIND_WHILE_GUARD_OPEN
                                        || queues.get(0).isEmpty())
                                .forEach(injected -> options.add(() -> {
                                    fault = injected;
                                    if (injected == Injected.ROW_LOST) {
                                        // the row's versions lost with it: a later write may apply below those
                                        // written before (Fault.ROW_LOST), so they bind no copy any more, also
                                        // those delivered after it (still in flight)
                                        lostUpTo = lostVersion();
                                    }
                                    if (injected == Injected.FAILOVER_BEHIND_WHILE_GUARD_OPEN) {
                                        storeBehindMillis = 2_000;
                                        core(1).guard().openProbeDue();
                                    }
                                    injected.inject(database);
                                }));
                    }
                    try {
                        options.get(options.size() == 1 ? 0 : (int) choices.next(options.size())).run();
                    } catch (SimulatedEnvironment.InjectedError e) {
                        // an error thrown to the caller: the call failed, and nothing of it is checked
                    }
                    invariants();
                }
                removalCauses();
                if (errors.thrown()) {
                    fault = faults.stream().filter(injected -> injected.site() != null).findFirst().orElseThrow();
                }
                errors.disarm();
                if (fault != null) {
                    fault.end(database);
                }
                // the rest in one order: the races are the operations' and the fault's (VISION.md, step 9c, phase 3)
                environment.countSources();
                // three seconds; where no thread could be started for the delivery's drain, what it queued waits for
                // the next message, a heartbeat's at the latest (InternalDelivery#schedule): two heartbeat intervals
                long restMillis = faults.contains(Injected.ERROR_AT_HOP_NO_THREAD)
                        ? 2 * StoreConfigurer.DEFAULT_HEARTBEAT_INTERVAL.toMillis() + 5_000 : 3_000;
                for (int rest = 0; rest < restMillis / 100; rest++) {
                    environment.settle(Duration.ofMillis(100));
                }
                // liveness per task source (part 5): no source handing over more than its rate allows, which names
                // the loop; the explored part before is bounded by the choices' depth
                long most = MOST_TASKS_PER_SOURCE_AT_REST * restMillis / 3_000;
                environment.sources().forEach((source, count) -> {
                    if (count > most) {
                        violations.add("liveness: " + source + " handed over " + count + " tasks in the rest of "
                                + restMillis + " ms, more than " + most + ": a loop");
                    }
                });
                atRest();
            } finally {
                instances.forEach(DistributedCache::close);
                errors.closeReadBySource();
            }
            if (!violations.isEmpty() && fault != null) {
                violations.add("with the fault " + fault);
            }
            return violations;
        }

        // the call on the instance, and whether it returned; one that failed (a fault) may have committed or not, so
        // nothing of it is checked as the instance's own write. Where it returned, parity with plain Caffeine (VISION.md,
        // "Specification", part 3): the same call on a Caffeine holding what the instance held gives the same result,
        // map, stats and removal events, except where the model forces a difference: a read of a copy not trusted (it is
        // checked against the store, which may hold another value) or of a key not held (read from the store)
        boolean called(int instance, boolean reads, Function<Cache<String, String>, @Nullable Object> call) {
            InternalCore<String, String> core = core(instance);
            DistributedLoadingCache<String, String> cache = instances.get(instance);
            boolean compared = !reads || core.trustedVersion(KEY) != null;
            Map<String, String> before = held(instance);
            List<String> plainRemovals = new ArrayList<>();
            Cache<String, String> plain = Caffeine.newBuilder().recordStats().executor(Runnable::run)
                    .removalListener((String key, String value, RemovalCause cause) ->
                            plainRemovals.add(cause + " " + key + "=" + value))
                    .build();
            plain.putAll(before);
            CacheStats plainStats = plain.stats();
            CacheStats stats = cache.stats();
            int removed = removals.get(instance).size();
            Object result;
            try {
                result = call.apply(cache);
            } catch (RuntimeException e) {
                return false;
            }
            if (compared) {
                Object plainResult;
                errors.plain(true);
                try {
                    plainResult = call.apply(plain);
                } finally {
                    errors.plain(false);
                }
                String differs = Parity.result(plainResult, result);
                if (differs != null) {
                    violations.add("parity: instance " + instance + ", " + differs);
                }
                List<String> instanceRemovals = removals.get(instance);
                violations.addAll(Parity.state(
                        new Parity.State(plain.asMap(), counts(plain.stats().minus(plainStats)),
                                plainRemovals.stream().sorted().toList(), null),
                        new Parity.State(held(instance), counts(cache.stats().minus(stats)),
                                instanceRemovals.subList(removed, instanceRemovals.size()).stream().sorted().toList(),
                                null)).stream().map(violation -> "parity: instance " + instance + ", " + violation)
                        .toList());
            }
            return true;
        }

        // a method of the API called on the first instance, whichever it is. What it wrote is told by the store: a
        // commit of the key's row within the call is the instance's own, as nothing else runs meanwhile; a commit of
        // the control row alone is an invalidateAll, a full one but in a refill. It may fail only as its operation
        // makes it (intended): no fault is injected
        void method(String description, CaffeineParityTest.Call call) {
            InternalCore<String, String> core = core(0);
            long row = truth.latest(TABLE, KEY_HASH);
            long control = truth.latest(TABLE, Store.CONTROL_HASH);
            boolean trusted = core.trustedVersion(KEY) != null;
            Object result = null;
            try {
                result = call.apply(new ExploredSide(instances.get(0), requireNonNull(asyncLoading), environment));
            } catch (RuntimeException e) {
                intended(description, e);
            }
            long atLeast = trusted ? 0 : row;
            returned(description, result, atLeast);
            removing = truth.latest(TABLE, KEY_HASH) > row || truth.latest(TABLE, Store.CONTROL_HASH) > control
                    || description.startsWith("async put(");
            if (errors.words && truth.latest(TABLE, KEY_HASH) > row && !description.startsWith("async ")
                    && !(result instanceof CompletableFuture<?>)) {
                written = storedNow();
            }
            // its work may go on after the call: awaited by no one, so that the reservations it holds are its own
            CompletableFuture<?> work = result instanceof CompletableFuture<?> future ? future
                    : CompletableFuture.completedFuture(null);
            refreshes.get(0).add(work.whenComplete((value, failure) -> {
                if (failure != null) {
                    intended(description, failure);
                } else {
                    fresh(description, String.valueOf(value), atLeast);
                }
            }));
            if (truth.latest(TABLE, KEY_HASH) > row) {
                gaps(0, core);
                histories.get(0).wrote(KEY, truth.latest(TABLE, KEY_HASH));
            } else if (truth.latest(TABLE, Store.CONTROL_HASH) > control && !refills) {
                readNothing(0, "invalidated all");
            }
            // not while its work goes on: the read checks an untrusted copy, and hid that an asynchronous getAll did not
            // (a deliberate bug the test missed, 2026-12-24); the scenario's own read comes at any point after
            if (work.isDone()) {
                read(0);
            }
        }

        // The value a method returned, or replaced and returned, before its own write counts, is no older than what
        // the instance wrote or answered before. It is told by the values put, which no operation uses. A future
        // completing later is left to the check of its freshness, as the instance may answer something newer meanwhile
        private void returned(String description, @Nullable Object result, long atLeast) {
            Object value = result;
            if (result instanceof CompletableFuture<?> future) {
                value = future.isDone() && !future.isCompletedExceptionally() ? future.join() : null;
            }
            String shown = String.valueOf(value);
            fresh(description, shown, atLeast);
            commits.forEach((put, commit) -> {
                if (shown.contains(put)) {
                    gaps(0, core(0));
                    String violation = description.startsWith(STORE_VIEW)
                            ? histories.get(0).readFromStore(KEY, commit) : histories.get(0).answered(KEY, commit);
                    if (violation != null) {
                        violatedOnce(description + " returned " + shown + ": " + violation);
                    }
                }
            });
        }

        // nor older than the store's commit when the call began, where the instance held no copy it trusts (after a gap):
        // such a copy is checked first, by whichever method, also by one whose future completes later
        private void fresh(String description, String shown, long atLeast) {
            commits.forEach((put, commit) -> {
                if (shown.contains(put) && commit < atLeast && !LOCAL_VIEW.matcher(description).find()) {
                    violatedOnce(description + " returned " + shown + " of commit " + commit + " with no trusted copy, "
                            + "the store at commit " + atLeast);
                }
            });
        }

        // the failures the operations are made of: a function, a source or a future failing (each an
        // IllegalArgumentException), an argument refused, a null argument. Any other is a violation: taken for an
        // answer, a method that never worked here would pass
        private void intended(String description, Throwable failure) {
            Throwable cause = failure;
            while (cause instanceof CompletionException && cause.getCause() != null) {
                cause = cause.getCause();
            }
            if (!(cause instanceof IllegalArgumentException)
                    && !(cause instanceof NullPointerException && description.contains("null"))) {
                violatedOnce(description + " failed: " + cause);
            }
        }

        // what the instance holds, read quietly
        private Map<String, String> held(int instance) {
            InternalCore<String, String> core = core(instance);
            InternalValue<String> value = core.l1().synchronous().policy().getIfPresentQuietly(core.wrap(KEY));
            return value == null ? Map.of() : Map.of(KEY, value.value());
        }

        private static List<Long> counts(CacheStats stats) {
            return List.of(stats.hitCount(), stats.missCount(), stats.loadSuccessCount(), stats.loadFailureCount(),
                    stats.evictionCount());
        }

        // the version of the key's row now, or the one noted before where it has none (ROW_LOST)
        private @Nullable Long lostVersion() {
            try (Store store = database.openStore(TABLE)) {
                Row row = store.read(List.of(KEY_HASH), Duration.ofDays(1)).get(KEY_HASH);
                return row == null ? lostUpTo : Long.valueOf(row.version());
            }
        }

        // the gaps the instance was told of: after one the checks start anew (a failover may have lost writes), except
        // where the history alone was lost, the store intact, which relaxes nothing
        private void gaps(int instance, InternalCore<String, String> core) {
            if (fault != Injected.HISTORY_LOST) {
                histories.get(instance).gaps(core.gapsTold());
            }
        }

        // the instance's own write returned: the store's last commit of the row is its own, or a later one
        void wrote(int instance) {
            InternalCore<String, String> core = core(instance);
            gaps(instance, core);
            histories.get(instance).wrote(KEY, truth.latest(TABLE, core.hashOf(KEY)));
        }

        // an answer of the instance, checked against the commit that wrote it (a copy no store confirmed, a value the
        // source loaded, has no commit to check against)
        void read(int instance) {
            InternalCore<String, String> core = core(instance);
            String answer = instances.get(instance).getIfPresent(KEY);
            if (answer == null) {
                return;
            }
            InternalValue<String> held = core.l1().synchronous().policy().getIfPresentQuietly(core.wrap(KEY));
            if (held == null || held.version() == InternalVersion.UNCONFIRMED || !held.value().equals(answer)) {
                return;
            }
            long commit = truth.sequenceOf(TABLE, core.hashOf(KEY), held.version(), core.serialized(answer));
            if (commit >= 0) {
                gaps(instance, core);
                String violation = histories.get(instance).answered(KEY, commit);
                if (violation != null) {
                    violations.add(violation);
                }
            }
        }

        // right after the instance's own removal: nothing to answer
        void readNothing(int instance, String what) {
            String answer = instances.get(instance).getIfPresent(KEY);
            if (answer != null) {
                violations.add("read your writes: instance " + instance + " " + what + ", answers " + answer);
            }
        }

        // the internal invariants at every scheduling point (VISION.md, "Specification", part 7): no key reserved
        // between two points (every operation runs within one, so a reservation left is a leak; a refresh's, an asynchronous put's
        // or load's runs on as tasks of their own, its release the last of them: checked where none is pending), and no copy trusted
        // below a version delivered to the instance and processed (a delivery is queued and processed by a task of its
        // own on the store executor: checked where nothing delivered is left to process)
        private void invariants() {
            for (int instance = 0; instance < 2; instance++) {
                InternalCore<String, String> core = core(instance);
                if (core.reservedKeys() != 0 && (refreshes.get(instance).isEmpty() || !environment.hasPending())) {
                    violatedOnce("reservations: instance " + instance + " holds " + core.reservedKeys()
                            + " between two scheduling points");
                }
                if (!core.isDelivered()) {
                    continue;
                }
                Long trusted = core.trustedVersion(KEY);
                Long delivered = announced.get(instance).get(core.hashOf(KEY));
                if (delivered != null && lostUpTo != null && InternalVersion.atLeast(lostUpTo, delivered)) {
                    delivered = null; // written before the row was lost
                }
                if (trusted != null && delivered != null && !InternalVersion.atLeast(trusted, delivered)) {
                    violatedOnce("trusted below announced: instance " + instance + " trusts its copy at " + trusted
                            + ", " + delivered + " was delivered to it (keys reserved: " + core.reservedKeys()
                            + ")");
                }
            }
        }

        // a removal by a message or a check gives the event a local removal gives (part 3): in these scenarios, with no
        // expiry and no size reached, every event is explicit or a replacement
        private void removalCauses() {
            for (int instance = 0; instance < 2; instance++) {
                for (String event : removals.get(instance)) {
                    // a duration of zero, which only the API's methods are given (VarExpiration, VariableExpiry)
                    if ((variant.timing() == Timing.VARIABLE || variant.deciding()) && event.startsWith(RemovalCause.EXPIRED.name())) {
                        continue;
                    }
                    if (!event.startsWith(RemovalCause.EXPLICIT.name()) && !event.startsWith(RemovalCause.REPLACED.name())) {
                        violatedOnce("removal event: instance " + instance + " reports " + event);
                    }
                }
            }
        }

        // a violation found at one point is seen again at every point after it: reported once
        private void violatedOnce(String violation) {
            if (!violations.contains(violation)) {
                violations.add(violation);
            }
        }

        private void atRest() {
            List<AtRest.Instance> resting = resting();
            violations.addAll(AtRest.leaks(resting));
            sizeAfterFullInvalidateAll();
            lastWordStored();
            sourcedOnce();
            noAssertionFailed();
            Map<String, @Nullable String> stored = new HashMap<>();
            try (DistributedLoadingCache<String, String> fresh = cache(database, environment, errors, new HashMap<>(),
                    new ArrayList<>(), variant)) {
                stored.put(KEY, fresh.getIfPresent(KEY));
            }
            // a lost row relaxes convergence: a holder may keep the value the store forgot, no newer write existing
            violations.addAll(AtRest.divergences(resting, stored, List.of(KEY),
                    (key, answer, inStore) -> fault == Injected.ROW_LOST && inStore == null));
        }

        // a full invalidateAll after the key's last write, heard of by every instance (no fault in the run, as a gap
        // may lose its message, and then a count stays until its refresh): no instance knows a count from before it,
        // so each knows none or 0. Not after a backdated one, which keeps the count from before by design (sizeStep).
        // An instance holding nothing kept its count from before (found by the audit by bug class, 2026-12-14,
        // candidate B, then by this check with the fix taken back)
        private void sizeAfterFullInvalidateAll() {
            if (fault != null || refills
                    || truth.latest(TABLE, Store.CONTROL_HASH) <= truth.latest(TABLE, KEY_HASH)) {
                return;
            }
            for (int instance = 0; instance < 2; instance++) {
                OptionalLong known = core(instance).knownStoreSize();
                if (known.isPresent() && known.getAsLong() != 0) {
                    violatedOnce("a size from before the full invalidateAll: instance " + instance + " knows "
                            + known.getAsLong());
                }
            }
        }

        // an assertion of the code (an invariant it states with assert, such as no store call under Caffeine's lock,
        // InternalStoreGuard) failing is a violation, wherever it comes to light: here in a refresh, which Caffeine
        // fails and logs
        private void noAssertionFailed() {
            for (int instance = 0; instance < 2; instance++) {
                for (CompletableFuture<?> refresh : refreshes.get(instance)) {
                    Throwable failure = refresh.isDone() ? refresh.handle((value, error) -> error).join() : null;
                    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                        if (cause instanceof AssertionError) {
                            violatedOnce("an assertion failed in a refresh of instance " + instance + ": "
                                    + cause.getMessage());
                            break;
                        }
                    }
                }
            }
        }

        // the first instance's asynchronous view, made on first use: a view of its core, closed with it
        AsyncCache<String, String> async() {
            AsyncCache<String, String> view = async;
            if (view == null) {
                view = new InternalDistributedAsyncCache<>(core(0), environment::hop);
                async = view;
            }
            return view;
        }

        // a step taken: the last word and the source's answers since a write, as lastWord and sourcedOnce see them
        private void spoken(Step step) {
            String name = step.name();
            if (name.startsWith("put ") || name.startsWith("putLater ")) {
                lastWord = name.substring(name.indexOf(' ') + 1);
            } else if (name.equals("invalidate") || name.equals("invalidateAll")) {
                lastWord = null;
            } else if (name.equals("loadLater")) {
                otherWrites = true;
                return;
            } else if (!name.equals("read")) {
                if (!READING.matcher(name).find()) {
                    overtaking++;
                }
                otherWrites = true; // a load, a refresh, a putIfAbsent: the last word not the scenario's alone
                return;
            } else {
                return;
            }
            writers.add(step.instance());
            Arrays.fill(sourced, 0);
        }

        // with asynchronous puts, one instance alone writing with puts and invalidations, no fault: the store holds
        // the instance's last word in the order of its calls, as Caffeine keeps the later of two puts whose futures
        // complete in reverse order, and a put removed or replaced while its future is pending writes nothing (found
        // by the audit by bug class, 2026-12-14, candidate A: "a pending put overtaken here writes once it completes",
        // then by this check with the fix taken back)
        private void lastWordStored() {
            Word word = methodWord();
            if (word == null && (!later || fault != null || otherWrites || writers.size() != 1)) {
                return;
            }
            String said = word == null ? lastWord : word.value();
            String stored;
            try (DistributedLoadingCache<String, String> fresh = cache(database, environment, errors, new HashMap<>(),
                    new ArrayList<>(), variant)) {
                stored = fresh.getIfPresent(KEY);
            }
            if (!Objects.equals(stored, said)) {
                violatedOnce("the last word: the store holds " + stored + ", the last call said " + said);
            }
        }

        // what a method called after work of its instance's own leaves, where it is known: what it leaves on a plain
        // Caffeine whatever that held (Word#ofPlain), or what it had written once it returned, a put whose future was
        // still pending being superseded by it. A load or a refresh gives way to it; removed, the key is loaded again
        private @Nullable Word methodWord() {
            if (!errors.words) {
                return null;
            }
            Word word = errors.word != null ? errors.word : written;
            if (word != null && word.value() == null && !removing) {
                // a method that writes nothing leaves a put pending in place: one comparing the future held with its
                // own (false for one not completed, DistributedAsyncCache#asMap), or one that waited for the put for
                // the operation timeout and then decided on a store without a value (README, asMap())
                return null;
            }
            return word != null && word.value() == null && !putPending ? null : word;
        }

        // the key's value in the store now, null where it has none
        private Word storedNow() {
            try (Store store = database.openStore(TABLE)) {
                Row row = store.read(List.of(KEY_HASH), Duration.ofDays(1)).get(KEY_HASH);
                byte[] value = row == null ? null : row.value();
                return new Word(value == null ? null : new String(value, StandardCharsets.UTF_8));
            }
        }

        // with asynchronous loads, no fault: the loads of an instance since the last write anywhere share one answer of
        // the source, a load in flight joined, as in Caffeine (found by the audit by bug class, 2026-12-14, candidate
        // A: "a getIfPresent finding no value drops another thread's load in flight", then by this check with the fix
        // taken back)
        private void sourcedOnce() {
            if (!later || fault != null) {
                return;
            }
            for (int instance = 0; instance < 2; instance++) {
                if (sourced[instance] > 1 + overtaking) {
                    violatedOnce("loads joined: instance " + instance + "'s source answered " + sourced[instance]
                            + " times since the last write");
                }
            }
        }

        // the instances as the checks at rest see them
        private List<AtRest.Instance> resting() {
            List<AtRest.Instance> resting = new ArrayList<>();
            for (int instance = 0; instance < 2; instance++) {
                InternalCore<String, String> core = core(instance);
                DistributedLoadingCache<String, String> cache = instances.get(instance);
                resting.add(new AtRest.Instance() {
                    @Override
                    public int reservedKeys() {
                        return core.reservedKeys();
                    }

                    @Override
                    public @Nullable String answer(String key) {
                        return cache.getIfPresent(key);
                    }

                    @Override
                    public String held(String key) {
                        return "held: " + core.l1().asMap().get(core.wrap(key));
                    }
                });
            }
            return resting;
        }

        private InternalCore<String, String> core(int instance) {
            return ((InternalDistributedLoadingCache<String, String>) instances.get(instance)).core;
        }
    }

    private static DistributedLoadingCache<String, String> cache(InMemoryDatabase database,
                                                                 SimulatedEnvironment environment, Errors errors,
                                                                 Map<String, Long> announced, List<String> removals,
                                                                 Variant variant) {
        return builder(database, environment, errors, announced, removals, variant).build(new Source(errors));
    }

    // the source of every key's value, single and in bulk
    private record Source(Errors errors) implements CacheLoader<String, String> {

        @Override
        public String load(String key) {
            errors.source();
            errors.sourceReads(); // a source that may read another cache: a store call of its own
            return SOURCE_VALUE;
        }

        @Override
        public Map<String, String> loadAll(Set<? extends String> keys) {
            Map<String, String> loaded = new HashMap<>();
            keys.forEach(key -> loaded.put(key, load(key)));
            return loaded;
        }
    }

    // its store recording the highest version delivered of each hash
    private static DistributedCaffeine<String, String> builder(InMemoryDatabase database,
                                                               SimulatedEnvironment environment, Errors errors,
                                                               Map<String, Long> announced, List<String> removals,
                                                               Variant variant) {
        return DistributedCaffeine.<String, String>newBuilder(settings -> new InternalCoreTest.DelegatingStore(
                        errors.wrap(database.openStore(TABLE))) {
                    @Override
                    public ChangeSubscription subscribe(ChangeListener listener) {
                        return super.subscribe(new ChangeListener() {
                            @Override
                            public void onChanges(List<Change> changes) {
                                listener.onChanges(changes);
                                changes.forEach(change -> announced.merge(change.hash(), change.version(),
                                        (one, other) -> InternalVersion.atLeast(one, other) ? one : other));
                            }

                            @Override
                            public void onGap() {
                                listener.onGap();
                            }

                            @Override
                            public void onLost(Throwable cause) {
                                listener.onLost(cause);
                            }
                        });
                    }
                })
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> CaffeineParityTest.stored(store, variant.timing(), variant.deciding())
                        .withMaximumSize(1_000)
                        .withOperationTimeout(errors.operationTimeout())
                        .withExecutor(environment::hopOrRunHere))
                .withCaffeine(caffeine -> {
                    caffeine.executor(Runnable::run).recordStats().removalListener((key, value, cause) ->
                            removals.add(cause + " " + key + "=" + value));
                    if (variant.timing() == Timing.NONE) {
                        return caffeine.ticker(environment::nanoTime);
                    }
                    return CaffeineParityTest.timed(caffeine, variant.timing(), environment::nanoTime);
                })
                .withEnvironment(environment);
    }
}
