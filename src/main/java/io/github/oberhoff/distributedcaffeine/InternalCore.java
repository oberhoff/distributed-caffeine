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

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.oberhoff.distributedcaffeine.InternalStatsCounter.Counter;
import io.github.oberhoff.distributedcaffeine.InternalStoreGuard.Operation;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.OptionalLong;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static java.util.Objects.requireNonNull;

/**
 * The core of one cache instance: L1 (a Caffeine {@code AsyncCache} of {@link InternalKey} to {@link InternalValue}),
 * the store, and the paths between them. The facades ({@code DistributedCache} and friends) only translate.
 * <p>
 * Synchronous loads run in the caller's thread, as in Caffeine's synchronous caches, but outside Caffeine's lock: on a
 * miss the caller puts its own incomplete future into L1 (atomic and cheap), then loads and completes it; other
 * callers for the key wait on that future. Loads Caffeine triggers itself (refresh, {@code refreshAfterWrite}) go
 * through the internal {@link AsyncCacheLoader} on the store executor.
 * <p>
 * A load reads the store first and calls the source only on a miss; its result is written conditionally on what it
 * read (ordering rule 6): {@code ifMissing} after reading nothing, {@code ifVersion} after reading a tombstone or an
 * unreadable value, so that an invalidation in between makes the write conflict and the load starts over.
 * <p>
 * The ordering rules the code refers to by number (VISION.md, "Ordering", in the terms of the versions the core now
 * proposes and the store enforces, see {@link InternalVersion}):
 * <ol>
 *     <li>Every value in L1 carries the version of its row: the one its write applied at, or the one read.</li>
 *     <li>A message or a load result applies only above the version held, which covers messages out of order,
 *     duplicates and the writer's own echo (the same version, so ignored).</li>
 *     <li>Local writes commit to L1 under the same comparison. A write is registered by hash before it goes to the
 *     store (the write registry): a message arriving before the commit records its version, and a value older than
 *     it is dropped after the commit; otherwise a key not held yet would keep the older value for good.</li>
 *     <li>A load overtaken by a message is discarded: a message for a key with a load in flight records the version
 *     the load's result must reach.</li>
 *     <li>A write with an unknown outcome drops the key from L1; if it landed, the next read finds it in the
 *     store.</li>
 *     <li>Writes not decided on a read ({@code put}, {@code invalidate}) apply above the stored version; the results
 *     of loads and refreshes only if the row still has the version they read, or is still missing, so that an older
 *     source value never overwrites a newer write that landed meanwhile.</li>
 * </ol>
 * The refresh rules: (1) a refresh always calls the source, never takes the store's value, and writes under rule 6;
 * (2) a value read from the store that is at least R old ({@code refreshAfterWrite}) is served and refreshed at once,
 * since Caffeine counts R from the value's insertion into L1. A value younger than R when read is therefore refreshed
 * by an age of at most 2R.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @author Andreas Oberhoff
 */
// the core is the cache's one place of coordination (ordering rules, loads, messages, maintenance), so its size,
// its dependencies and the complexity of its steps are deliberate; see VISION.md
@SuppressWarnings({"java:S6539", "java:S3776", "java:S107"})
final class InternalCore<K, V> {

    private static final System.Logger LOGGER = System.getLogger(DistributedCaffeine.class.getPackageName());
    private static final long RESUME_MIN_MILLIS = 250;
    // when a task that neither the store executor nor a thread of its own took is tried again
    private static final Duration REFUSED_RETRY = Duration.ofMillis(250);
    private static final long RESUME_MAX_MILLIS = 30_000;
    // a cache started without its store: how often it warns that the store is still not reached, and how long it
    // waits after a check of the store failed (another layout, a missing right) before it tries again
    private static final Duration NOT_REACHED_WARNING_INTERVAL = Duration.ofMinutes(5);
    private static final Duration FAILED_CHECK_RETRY = Duration.ofMinutes(5);

    // how often a load is attempted before it returns its value uncached (see load); the builder may raise it for the
    // linearizability tests (DistributedCaffeine#withLoadAttempts)
    static final int LOAD_ATTEMPTS = 3;
    // refusals of an advancing write by larger versions before it fails: each is another writer's progress
    private static final int ADVANCE_ATTEMPTS = 100;
    // what writeConditionally returns for a write not applied (versions are positive)
    private static final long REFUSED = -1;
    // the epoch of values loaded from the source alone while the store did not answer: never trusted, so the first
    // read with the store back checks them
    private static final int UNCONFIRMED = -1;
    // the value of a backdated control row (backdatedBytes), telling it from a full invalidateAll's
    private static final String BACKDATED = "backdated";
    private static final int REVALIDATION_BATCH = 1_000;
    // the reserved row of the store's size, shared by every instance (estimatedStoreSize); a custom hash cannot equal
    // it (hashes are hex), and maintenance, scans and counts leave reserved rows alone
    static final String SIZE_HASH = "#size";
    // what the row of SIZE_HASH holds besides a count: -1 while an instance counts and none is known, and what sizeOf
    // makes of anything else it cannot read
    private static final long ROW_COUNTING = -1;
    private static final long ROW_UNREADABLE = -2;
    // the row's value: the count and its own age when written, in milliseconds, as a JSON array (valid in every format
    // of values: bytes, text, JSON). Its own age, as the row's age is reset by every write, the claim before a count
    // too (sizeStep): a count that then fails would otherwise pass as fresh
    private static final Pattern SIZE_VALUE = Pattern.compile("\\[\\s*(-?\\d+)\\s*,\\s*(\\d+)\\s*]");
    // the reserved row of the maintenance, shared by every instance as SIZE_HASH is (maintainedElsewhere)
    static final String MAINTENANCE_HASH = "#maintenance";
    // the row's value: the bounds the run enforces, the maximum age in nanoseconds and the maximum size, each NO_BOUND
    // where it has none, as a JSON array (valid in every format of values)
    private static final Pattern MAINTENANCE_VALUE = Pattern.compile("\\[\\s*(-?\\d+)\\s*,\\s*(-?\\d+)\\s*]");
    private static final long NO_BOUND = -1;
    // the rows of one page of entriesFromStore (Store#scan): one short read each, documented as up to 1,000
    private static final int SCAN_PAGE = 1_000;
    // no copy dropped by a revalidation pass without its check (see check)
    private static final int KEEP_ALL = Integer.MIN_VALUE;
    private static final long REVALIDATION_PAUSE_MILLIS = 10;
    // how many absences negative caching remembers per instance: a bound on memory only (about 150 bytes each, so some
    // 15 MB when full), not on correctness. Caffeine evicts the least useful (one-off probes before keys asked for
    // again and again), and a forgotten absence costs a load, never a wrong answer; so not a setting
    private static final int NEGATIVE_CACHING_MAXIMUM_SIZE = 100_000;
    // how many misses, and for how long, a put under an expiry that decides on creation remembers (misses): enough for
    // a value computed between a miss and its put (cache-aside, as Spring's @Cacheable), bounded in memory (about 100
    // bytes each, so about 1 MB when full); a miss forgotten costs the read it saves, never a wrong decision
    private static final int MISSES_MAXIMUM_SIZE = 10_000;
    private static final Duration MISSES_EXPIRY = Duration.ofSeconds(10);

    @SuppressWarnings("java:S112") // as Caffeine's loaders: any exception
    interface SingleLoader<K, V> {
        @Nullable V load(K key) throws Exception;
    }

    @SuppressWarnings({"java:S112", "java:S1452"}) // as Caffeine's loaders: any exception, any subtypes
    interface BulkLoader<K, V> {
        Map<? extends K, ? extends V> loadAll(Set<? extends K> keys) throws Exception;
    }

    @SuppressWarnings("java:S112") // as Caffeine's loaders: any exception
    interface Reloader<K, V> {
        @Nullable V reload(K key, V oldValue) throws Exception;
    }

    // the user's loaders in their asynchronous forms (AsyncCacheLoader, the mapping functions of AsyncCache): a load
    // waits for their futures without holding a thread
    @SuppressWarnings({"java:S112", "java:S1452"}) // as Caffeine's loaders: any exception, any subtypes
    interface AsyncSingleLoader<K, V> {
        CompletableFuture<? extends @Nullable V> load(K key) throws Exception;
    }

    @SuppressWarnings({"java:S112", "java:S1452"}) // as Caffeine's loaders: any exception, any subtypes
    interface AsyncBulkLoader<K, V> {
        CompletableFuture<? extends Map<? extends K, ? extends V>> loadAll(Set<? extends K> keys) throws Exception;
    }

    @SuppressWarnings({"java:S112", "java:S1452"}) // as Caffeine's loaders: any exception, any subtypes
    interface AsyncReloader<K, V> {
        CompletableFuture<? extends @Nullable V> reload(K key, V oldValue) throws Exception;
    }

    /**
     * The loaders of a loading cache: the synchronous forms for the synchronous paths (which run in the caller's
     * thread), the asynchronous forms, if the cache was built asynchronously, for the asynchronous paths and the
     * loads Caffeine runs itself.
     */
    record Loaders<K, V>(SingleLoader<K, V> single, Reloader<K, V> reloader,
                         @Nullable AsyncSingleLoader<K, V> asyncSingle, @Nullable AsyncBulkLoader<K, V> asyncBulk,
                         @Nullable AsyncReloader<K, V> asyncReloader) {
    }

    // runs a step in the current thread: the synchronous paths chain their steps like the asynchronous ones
    private static final Executor INLINE = Runnable::run;

    // a decision on the current value of a key (null: none); returning null removes it, returning the current value
    // unchanged writes nothing (unless the update always writes)
    interface Remapping<K, V> {
        @Nullable V apply(K key, @Nullable V current);
    }

    // how a cache started without its store connects it (VISION.md, "Starting without the store"): connect creates the
    // store and makes it ready for distribution (DistributedCaffeine#connect), throwing a retryable StoreException
    // while the store is not reached and anything else for a check that failed; cause is why build() did not reach it;
    // unbounded tells that the copies have neither a maximum age nor an expiry, so that those loaded meanwhile live
    // until the store is reached (said in the warnings)
    record Connector(Supplier<Connected> connect, StoreException cause, boolean unbounded) {
    }

    // a store connected, and how long size pruning spares a row for its kind of change source
    // (DistributedCaffeine#pruneGrace)
    record Connected(Store store, Duration pruneGrace) {
    }

    // what an atomic update found and left
    record Update<V>(@Nullable V oldValue, @Nullable V newValue) {

        // the key removed: nothing new
        static <V> Update<V> removed(@Nullable V oldValue) {
            return new Update<>(oldValue, null);
        }
    }

    private final Store store;
    private final InternalHasher<K> hasher;
    private final InternalSerializer<K> keySerializer;
    private final InternalSerializer<V> valueSerializer;
    // the cache's name, for its log messages: where it lives (Adapter#toString)
    private final String name;
    // the store's maximum age and size: as built, or as set since through the distributed policy (maximumAge,
    // maximumSize), read where used; whether each was bounded when built (only then can it be set)
    private volatile Duration maximumAge;
    private final boolean ageBounded;
    // the maximum age for the store only (StoreConfigurer#expireStoreOnlyAfterWrite): a value expires in the store,
    // but its copies stay here
    private final boolean maximumAgeForStoreOnly;
    // the store's expiry per entry (StoreConfigurer#expireEverywhereAfter), asked once per write decided (valueWrite):
    // creation or update; null without one. decides: whether it needs to know which, so that a put reads first unless a
    // trusted copy tells (putDecided), as every expiry does but DistributedExpiry#writing and #accessing, whose update
    // and creation are the same. heldTimeTrusted: whether an update may take what is left of the value's time from a
    // copy held here; not for an expiry of the user's, which may renew the row on reads elsewhere, silently
    // (Store#touch), so that the copy's time falls short of the row's, and an update keeping it would cut the row short
    // where the value is still read: such an update decides on the row read
    private final @Nullable DistributedExpiry<? super K, ? super V> distributedExpiry;
    private final boolean expiryDecides;
    private final boolean heldTimeTrusted;
    // the renewals of rows whose copies a read extended (DistributedExpiry#expireAfterRead), with the store's expiry
    // per entry
    private final @Nullable InternalRenewals<K> renewals;
    // L1's expiry, if it is this library's (CaffeineConfigurer#caffeine): the policy shows its fixed durations
    private final @Nullable InternalExpiry<K, V> expiry;
    // how long an atomic method waits for a pending put of AsyncCache (landPending)
    private final Duration operationTimeout;
    private final Executor storeExecutor;
    // the store executor as the hop of a future's stage: a task it refuses runs as onStoreExecutor runs it, never
    // thrown. A refused hop was thrown into the thread completing the future before it (the source's, the user's), and
    // the stage never ran: a load's future in L1 never completed, its key waiting for good, its reservation leaked
    // (found 2026-12-14 by the review of the paths running in the caller or under Caffeine's lock)
    private final Executor storeHop = this::onStoreExecutor;
    private final int loadAttempts;
    private volatile @Nullable Duration refreshAfterWrite;
    private final Runnable onClose;
    private final AtomicInteger epoch = new AtomicInteger();
    // the invalidateAlls heard of here: moved by this instance's own (before its control row), by an
    // announced one and by a gap, which may have lost one. A load, refresh or atomic operation that began before it
    // moved writes nothing it decided on (VISION.md, "Narrowing the race by the epoch"). Not the epoch, which moves also
    // where nothing was cleared (one allowance after an invalidateAll, to distrust what was installed meanwhile): a
    // load straddling that would start over in vain, and Caffeine's results and stats would differ (found by the
    // parity tests)
    private final AtomicInteger clears = new AtomicInteger();
    // those of them that were invalidateAlls for certain, the gaps left out: what a put of an unfinished future was
    // decided on (putIfAbsentAsync, replaceAsync). A load a gap comes between starts over; such a put has nothing to
    // start over with, and given up for a gap its value was lost, the one it replaced staying (found by
    // InternalOverlapTest, 2026-12-31). One the gap has hidden counts as not heard of, as for the atomic methods
    private final AtomicInteger invalidations = new AtomicInteger();
    // until when (by the environment's nanoTime) the store's clock may stand at or behind the control row, as a read
    // found (aheadOfClock): a failover onto a server whose clock is behind. A write until then may be stamped at or
    // before the cut-off and hidden for good; the epoch moves once it has passed, so that this instance's copies of
    // such writes are checked and dropped rather than served against the store
    private final AtomicLong controlAheadUntil = new AtomicLong(Long.MIN_VALUE);
    // the version of the latest control row (invalidateAll) this instance applied, its own or announced: a message of
    // the control row at or below it is one already applied (a poll reports every change within its overlap again,
    // a feed may deliver twice, its own write comes back), and clearing again would drop what was decided after it
    private final AtomicLong controlVersion = new AtomicLong(Long.MIN_VALUE);
    // the time, sleeping, scheduling and randomness (InternalEnvironment): real, or a test's simulation
    private final InternalEnvironment environment;
    // this instance's clock: every version it proposes, larger than every one it has seen (InternalVersion)
    private final InternalVersion clock;
    // when the last warning of a clock ahead was logged, at most one a minute
    private final AtomicLong clockAheadWarned = new AtomicLong();
    private final AtomicLong unreadableWarned = new AtomicLong();
    // when a failed write of AsyncCache.put was last logged (asyncWriteLost)
    private final AtomicLong asyncWriteLostWarned = new AtomicLong();
    // the atomic map operations (compute, replace, merge and similar ones) against this instance's own invalidateAll,
    // atomic per key as in Caffeine: they hold the shared side from their decision to their commit, invalidateAll the
    // exclusive side while it writes the control row and clears L1. Otherwise one decided on a value from before the
    // control row and written after it would survive the invalidateAll (VISION.md, "invalidateAll by
    // the store's time, hidden on read"). An invalidateAll elsewhere, not heard of yet, is the race accepted
    private final InternalClearLock clearing = new InternalClearLock();
    private final AtomicInteger revalidations = new AtomicInteger();
    private final AsyncCache<InternalKey<K>, InternalValue<V>> l1;
    private final @Nullable SingleLoader<K, V> loader;
    private final @Nullable AsyncSingleLoader<K, V> asyncLoader;
    private final @Nullable AsyncBulkLoader<K, V> asyncBulkLoader;
    private final DistributionMode distributionMode;
    // how long an absence is remembered, null without negative caching (DistributedPolicy#negativeCaching)
    private final @Nullable Duration negativeCaching;
    // recent loads that found nothing, by hash, if negative caching is on
    private final @Nullable Cache<String, Boolean> absences;
    // recent reads of the user's that found no value in the store, by hash: the version they found (0: no row), if the
    // store's expiry decides on creation (expiryDecides). A put of such a key decides "creation" without reading again,
    // conditional on that version (putDecided), taking the miss out: a write elsewhere since has the write refused, and
    // the key is read then, as without it, so nothing here needs forgetting for correctness. An optimization, no
    // guarantee: without it, such a put reads the row first, one round trip more in the very pattern a store's expiry
    // deciding on creation is made for, a lookup finding nothing, the caller loading the value and putting it. Weighed
    // and kept in phase 2 of step 9c in VISION.md, that round trip against a small map and a few lines in putDecided
    private final @Nullable Cache<String, Long> misses;
    // the synchronous loads in flight by the thread running them, and the loads each waiting thread waits for: a load's
    // own thread asking for its key is a recursive load (getOrLoad), and a wait closing a cycle of them is not waited
    // (awaitLoad). A bulk load's thread asking for one of its keys is none: without a loadAll, the keys load one after
    // the other, and one's loader may ask for another. Entries leave with their load, so no thread keeps anything
    private final Map<InternalKey<K>, Owner> loadOwners = new ConcurrentHashMap<>();
    private final Map<Thread, Collection<InternalKey<K>>> waitingFor = new ConcurrentHashMap<>();
    // the reservations (ordering rule 4; VISION.md, "Design study: L1 by invalidation and reservation"): per hash, the
    // operations in flight that will put into L1 (loads, writes, reads of the store, refreshes) and the least version
    // L1 must hold when they do, raised by every message and removal meanwhile. An install checks it under the key's
    // entry, and the last operation to end drops what is held below it
    private final Map<String, Reservation> reservations = new ConcurrentHashMap<>();
    // null without distribution (DistributionMode.NONE): no subscription at all
    private final @Nullable InternalDelivery delivery;
    private final @Nullable ChangeSubscription subscription;
    // set once the subscription is assigned, read by a loss told on another thread while it is (superviseResume): the
    // field above is final, which tells that thread nothing while the constructor runs. The loss counts first and reads
    // this; the constructor sets this and reads the count (losses): one of them sees the other, as both are volatile.
    // With the plain field, both could miss (the store of it waiting in the processor's buffer past the read of the
    // count), and a loss while subscribing was resumed by nobody, the cache degraded for good (the audit by bug class,
    // 2026-12-14, candidate C: "a registration still subscribing left lost"; a window of nanoseconds, shown by no test)
    private volatile boolean subscribed;
    private final InternalStatsCounter stats;
    // Caffeine's stats counter of L1, for what Caffeine counts but the core does not run through it
    private final InternalCaffeineStats caffeineStats;
    private final InternalStoreGuard guard;
    private volatile long maximumSize;
    private final boolean sizeBounded;
    private final Duration maintenanceInterval;
    // the floor of the shared size's counts: how old it may be before a call refreshes it (estimatedStoreSize)
    private final Duration sizeCountInterval;
    // the store's size as this instance last learned it (estimatedStoreSize); null while it learned none
    private final AtomicReference<@Nullable KnownSize> storeSize = new AtomicReference<>();
    // whether this instance's last refresh of the size, or its last count, failed: then no size is answered until one
    // succeeds (estimatedStoreSize)
    private final AtomicBoolean sizeFailed = new AtomicBoolean();
    // whether a refresh of the size runs on this instance: one at a time
    private final AtomicBoolean refreshing = new AtomicBoolean();
    // the count running on this instance, if any, which every count meanwhile joins (countShared)
    private final AtomicReference<@Nullable Count> counting = new AtomicReference<>();
    // when a failure of the size was last logged (warnSize), 0 if never
    private final AtomicLong sizeWarned = new AtomicLong();
    // how long a row is spared from size pruning at least (see DistributedCaffeine#pruneGrace): so that a load's write
    // on "missing" does not apply over a newer row pruned while the load ran (unless the load took longer), and,
    // polled, a write is never deleted before a poll could see it
    private volatile Duration pruneGrace;
    private volatile boolean subscriptionUp = true;
    // null without distribution, like the subscription
    private final @Nullable InternalHeartbeat heartbeat;
    private final Duration heartbeatInterval;
    // the maintenance runs that failed in a row, and whether that was logged (maintenanceFailed); runs follow one
    // another, each on the store executor
    private final AtomicInteger maintenanceFailures = new AtomicInteger();
    private volatile boolean maintenanceFailing;
    // the version of this instance's last claim of a maintenance run (claimMaintenance), 0 without one
    private volatile long maintenanceClaim;
    // the next batch of a run working off a backlog
    private final AtomicReference<@Nullable ScheduledFuture<?>> maintenanceTask = new AtomicReference<>();
    // whether a run is in progress, its pauses between batches included
    private final AtomicBoolean maintaining = new AtomicBoolean();
    // this cache's part in the shared looks at the reserved rows (InternalReservedReads)
    private final InternalReservedReads.Seat maintenanceSeat;
    private final InternalReservedReads.@Nullable Seat heartbeatSeat;
    private final AtomicReference<@Nullable ScheduledFuture<?>> heartbeatTask = new AtomicReference<>();
    private final ReentrantLock heartbeatLock = new ReentrantLock();
    // supervising the subscription: whether resume attempts are under way, the losses reported so far (a loss during
    // an attempt calls for another), the wait before the next attempt, and its task
    private final AtomicBoolean resuming = new AtomicBoolean();
    private final AtomicLong losses = new AtomicLong();
    private final AtomicLong gapsTold = new AtomicLong();
    private volatile long resumeDelayMillis = RESUME_MIN_MILLIS;
    private final AtomicReference<@Nullable ScheduledFuture<?>> resumeTask = new AtomicReference<>();
    // a cache started without its store (VISION.md, "Starting without the store"): the stand-in until the store is
    // connected, how to connect it, the wait before the next attempt (doubling as resumes do), its task, and when the
    // store was last warned of as not reached; null for a cache whose store answered at build()
    private final @Nullable InternalPendingStore pending;
    private final @Nullable Connector connector;
    private volatile long connectDelayMillis = RESUME_MIN_MILLIS;
    private final AtomicReference<@Nullable ScheduledFuture<?>> connectTask = new AtomicReference<>();
    private volatile long notReachedWarned;
    private volatile boolean closed;
    // taken by the first close alone: two closing at once both passed the check of closed, and both released the
    // adapter's claim, the second perhaps a claim a new cache had taken in between (the fresh audit, 2026-12-23)
    private final AtomicBoolean closing = new AtomicBoolean();
    // the puts of AsyncCache held in L1 whose write is not done (PendingPut), by key, for containsKey and the
    // atomic methods: they must tell one from a load in flight without looking the future up through L1, which is an
    // access (see containsKey, landPending).
    // Entered before the future goes into L1, left once it completes; one overtaken or replaced meanwhile is told by
    // its stage, or is no longer in L1
    private final Map<InternalKey<K>, PendingPut<InternalValue<V>>> pendingPuts = new ConcurrentHashMap<>();
    // every put of AsyncCache whose store work is not done, those replaced here by a later put of their key too, for
    // invalidateAll, which overtakes them all
    private final Set<PendingPut<InternalValue<V>>> unsettledPuts = ConcurrentHashMap.newKeySet();

    @SuppressWarnings("java:S2637") // l1 is assigned in the try below, before anything can fail after it
    InternalCore(String name, Store store, Caffeine<InternalKey<K>, InternalValue<V>> caffeine,
                 @Nullable InternalExpiry<K, V> expiry, InternalHasher<K> hasher, InternalSerializer<K> keySerializer,
                 InternalSerializer<V> valueSerializer,
                 Duration maximumAge,
                 boolean maximumAgeForStoreOnly,
                 @Nullable DistributedExpiry<? super K, ? super V> distributedExpiry, Duration operationTimeout,
                 Executor storeExecutor, @Nullable Duration refreshAfterWrite,
                 @Nullable Loaders<K, V> loaders,
                 DistributionMode distributionMode,
                 @Nullable Duration negativeCachingExpiry, long maximumSize, Duration maintenanceInterval,
                 Duration sizeCountInterval, Duration pruneGrace, Duration heartbeatInterval,
                 int loadAttempts, InternalStatsCounter stats,
                 Runnable onClose, @Nullable Connector connector, InternalEnvironment environment) {
        this.environment = requireNonNull(environment);
        this.name = requireNonNull(name);
        this.clock = new InternalVersion(environment, this::clockAhead);
        this.loadAttempts = loadAttempts;
        this.stats = requireNonNull(stats);
        this.guard = new InternalStoreGuard(name, stats, environment);
        // started without its store: refused at once until connected, before the subscription below reports its loss
        this.pending = store instanceof InternalPendingStore standIn ? standIn : null;
        this.connector = connector;
        if (pending != null) {
            requireNonNull(connector, "a cache started without its store needs a connector");
            guard.openWithoutStore();
        }
        this.store = requireNonNull(store);
        this.hasher = requireNonNull(hasher);
        this.keySerializer = requireNonNull(keySerializer);
        this.valueSerializer = requireNonNull(valueSerializer);
        this.maximumAge = requireNonNull(maximumAge);
        this.ageBounded = !maximumAge.equals(StoreConfigurer.UNBOUNDED_AGE);
        this.maximumAgeForStoreOnly = maximumAgeForStoreOnly;
        this.distributedExpiry = distributedExpiry;
        this.expiryDecides = distributedExpiry != null
                && !(distributedExpiry instanceof InternalDistributedExpiry.Writing)
                && !(distributedExpiry instanceof InternalDistributedExpiry.Accessing);
        this.heldTimeTrusted = distributedExpiry == null
                || distributedExpiry instanceof InternalDistributedExpiry.Writing
                || distributedExpiry instanceof InternalDistributedExpiry.Creating
                || distributedExpiry instanceof InternalDistributedExpiry.Accessing;
        this.expiry = expiry;
        this.operationTimeout = requireNonNull(operationTimeout);
        this.storeExecutor = requireNonNull(storeExecutor);
        this.loader = loaders == null ? null : loaders.single();
        this.onClose = requireNonNull(onClose);
        this.refreshAfterWrite = refreshAfterWrite;
        try {
            this.l1 = loaders == null ? caffeine.buildAsync() : caffeine.buildAsync(new Loader(loaders));
        } finally {
            // taken even if the build failed after Caffeine created it: left on this thread, a later build here
            // without stats would take a stranger's counter
            this.caffeineStats = CaffeineConfigurer.takeCreatedStatsCounter();
        }
        this.asyncLoader = loaders == null ? null : loaders.asyncSingle();
        this.asyncBulkLoader = loaders == null ? null : asyncBulkLoader(loaders);
        this.distributionMode = requireNonNull(distributionMode);
        this.negativeCaching = negativeCachingExpiry;
        this.maximumSize = maximumSize;
        this.sizeBounded = maximumSize != StoreConfigurer.UNBOUNDED_SIZE;
        this.maintenanceInterval = requireNonNull(maintenanceInterval);
        this.sizeCountInterval = requireNonNull(sizeCountInterval);
        this.pruneGrace = requireNonNull(pruneGrace);
        this.heartbeatInterval = requireNonNull(heartbeatInterval);
        // the store's expiry per entry on reads: told by L1's expiry, which always is this library's with it
        // (CaffeineConfigurer#caffeine)
        if (distributedExpiry != null && expiry != null) {
            this.renewals = new InternalRenewals<>(new RenewalHost(), operationTimeout);
            expiry.access(this::accessed);
        } else {
            this.renewals = null;
        }
        // on the store executor and the environment's time, as the rest of the core: Caffeine's defaults (the common
        // pool, System.nanoTime) would escape a simulation (found by InternalInterleavingTest: a thread of the common
        // pool outside its control)
        this.absences = negativeCachingExpiry == null ? null
                : Caffeine.newBuilder().expireAfterWrite(negativeCachingExpiry)
                .maximumSize(NEGATIVE_CACHING_MAXIMUM_SIZE).executor(storeExecutor).ticker(environment::nanoTime)
                .build();
        this.misses = expiryDecides
                ? Caffeine.newBuilder().expireAfterWrite(MISSES_EXPIRY).maximumSize(MISSES_MAXIMUM_SIZE)
                .executor(storeExecutor).ticker(environment::nanoTime).build()
                : null;
        // subscribed before the first read, so every change after it reaches this instance
        if (distributionMode == DistributionMode.NONE) {
            this.delivery = null;
            this.subscription = null;
            this.heartbeat = null;
        } else if (store instanceof ChangeFeed feed) {
            this.heartbeat = new InternalHeartbeat(environment, heartbeatInterval, clock, this::beat,
                    () -> !isPolled(), this::silenced, this::stillSilent, this::gap, this::beatNow);
            this.delivery = new InternalDelivery(name, storeExecutor, this::apply, this::feedGap, this::lost,
                    this::resumed, environment.maximumPendingMessages(), environment::nanoTime);
            this.subscription = feed.subscribe(delivery);
            subscribed = true;
            if (pending != null) {
                // started without its store: no delivery before the connect, which the supervision's resume subscribes
                subscriptionUp = false;
                superviseResume();
            } else if (losses.get() > 0) {
                superviseResume(); // lost while subscribing, before the subscription could be resumed
            }
        } else {
            throw new IllegalArgumentException("a store without a change feed supports only DistributionMode.NONE");
        }
        this.maintenanceSeat = InternalReservedReads.join(store, MAINTENANCE_HASH, maintenanceInterval, storeExecutor,
                environment, new MaintenanceLook());
        this.heartbeatSeat = heartbeat == null ? null : InternalReservedReads.join(store, InternalHeartbeat.HASH,
                heartbeatInterval, storeExecutor, environment, new HeartbeatLook());
        scheduleHeartbeat();
        if (connector != null) {
            startWithoutStore(connector);
        }
    }

    // keys and lifecycle

    InternalKey<K> wrap(K key) {
        checkOpen();
        return hasher.wrap(key);
    }

    // whether the key has a hash (wrap): a key of a map method taking any object (get, containsKey, remove) that has
    // none is absent there, as Caffeine answers such a key, rather than the first use's error, which the typed methods
    // keep (decided with the user 2026-12-23, the fresh audit). A hash provider for the key type may fail with a cast
    @SuppressWarnings("unchecked")
    boolean hashable(Object key) {
        try {
            hasher.wrap((K) key);
            return true;
        } catch (IllegalStateException | ClassCastException e) {
            return false;
        }
    }

    // a map method's answer for a key taking any object: the call's, or absent where the key has no hash, told only
    // once the call failed, so that a key with one is hashed once
    <T extends @Nullable Object> T orAbsent(Object key, Supplier<T> call, T absent) {
        try {
            return call.get();
        } catch (IllegalStateException | ClassCastException e) {
            if (!closed && !hashable(key)) {
                return absent;
            }
            throw e;
        }
    }

    void checkOpen() {
        if (closed) {
            throw new IllegalStateException("The cache is closed");
        }
    }

    void close() {
        InternalRenewals<K> pendingRenewals = renewals;
        if (pendingRenewals != null) {
            pendingRenewals.close();
        }
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        closed = true;
        maintenanceSeat.leave();
        if (heartbeatSeat != null) {
            heartbeatSeat.leave();
        }
        for (AtomicReference<@Nullable ScheduledFuture<?>> scheduled : List.of(maintenanceTask, heartbeatTask,
                resumeTask, connectTask)) {
            ScheduledFuture<?> task = scheduled.get();
            if (task != null) {
                task.cancel(false);
            }
        }
        try {
            if (delivery != null) {
                delivery.close();
            }
            if (subscription != null) {
                subscription.close();
            }
            store.close();
        } finally {
            // emptied so that a closed instance someone still references holds no memory; unseen by the user's
            // removal listener, as these are no removals in the cache's sense (else a listener acting on removals
            // would act on every copy at shutdown). A load still in flight completes unmarked and may be reported
            for (CompletableFuture<InternalValue<V>> copy : l1.asMap().values()) {
                InternalValue<V> value = completedValue(copy);
                if (value != null) {
                    value.removalSilent();
                }
            }
            l1.synchronous().invalidateAll();
            onClose.run();
        }
    }

    @Nullable InternalExpiry<K, V> expiry() {
        return expiry;
    }

    AsyncCache<InternalKey<K>, InternalValue<V>> l1() {
        return l1;
    }

    DistributedStats stats() {
        return stats.snapshot();
    }

    // whether negative caching remembers the key (tests)
    boolean remembersAbsence(K key) {
        return absences != null && absences.getIfPresent(wrap(key).hash()) != null;
    }

    // a value as the store holds it, and a key's hash (tests: what an answer's row is, InternalPropertyTest)
    byte[] serialized(V value) {
        return valueSerializer.serialize(value);
    }

    String hashOf(K key) {
        return wrap(key).hash();
    }

    // no operation of a key between its reservation and its release: a load or write finishing, its value held (tests:
    // a caller's future may complete before Caffeine's own callback has timed the entry, as a future runs its
    // dependents latest first)
    boolean isUnreserved() {
        return reservations.isEmpty();
    }

    // everything delivered processed (tests)
    boolean isDelivered() {
        return delivery == null || delivery.isIdle();
    }

    // nothing delivered left to process and no background revalidation running (tests)
    boolean isQuiescent() {
        return isDelivered() && revalidations.get() == 0;
    }

    // reads

    /**
     * Returns the held value if its load has completed, otherwise reads it through the store (never the loader), as
     * Caffeine's {@code getIfPresent} answers without loading. A load in flight answers {@code null}, as in Caffeine.
     */
    @Nullable V getIfPresent(K key) {
        return getIfPresent(key, true);
    }

    /**
     * {@code getIfPresent}, counted in Caffeine's stats or not: {@code asMap().get} is not, as in Caffeine.
     */
    @Nullable V getIfPresent(K key, boolean recordStats) {
        InternalKey<K> internalKey = wrap(key);
        // one lookup, counted here as Caffeine's getIfPresent would count a held key (a load in flight too); any other
        // key once, in readThrough. Before, a quiet containsKey first and then Caffeine's getIfPresent: two lookups
        // per hit (2026-12-08, HitPathBenchmarkTest)
        CompletableFuture<InternalValue<V>> held = l1.asMap().get(internalKey);
        if (held != null) {
            if (pendingPut(held)) {
                countHit(recordStats);
                return pendingValue(held);
            }
            if (!held.isDone()) {
                // a load in flight here: its value may already be in the store, seen by a reader before this one,
                // so the store answers (Caffeine answers null, its load being invisible until it completes); counted
                // as Caffeine counts a key held
                countHit(recordStats);
                return readThrough(List.of(internalKey), false).get(internalKey);
            }
            if (held.isCompletedExceptionally()) {
                countHit(recordStats);
                return null;
            }
            InternalValue<V> confirmed = confirmOrDrop(internalKey, held);
            if (confirmed != null) {
                countHit(recordStats);
                return confirmed.value();
            }
            // the copy dropped (the store holds another value, or none): counted once, by the read below, as a hit
            // or a miss by what it finds. Counted a hit before the check, the call counted twice, a hit and the
            // read's miss (the fresh audit, 2026-12-23)
        }
        return readThrough(List.of(internalKey), recordStats).get(internalKey);
    }

    private void countHit(boolean recordStats) {
        if (recordStats) {
            caffeineStats.recordHits(1);
        }
    }

    /**
     * {@code getIfPresent} for keys not held: one store read, and what it finds is held. Counted in Caffeine's stats
     * as a hit or a miss per key, never as a load (Caffeine's {@code getIfPresent} never loads). The keys are writes
     * in flight meanwhile (the write registry), so a message announced between the read and holding its result
     * drops it again; a load in flight for a key is left alone. A store that does not answer is a miss.
     */
    private Map<InternalKey<K>, V> readThrough(List<InternalKey<K>> internalKeys) {
        return readThrough(internalKeys, true);
    }

    private Map<InternalKey<K>, V> readThrough(List<InternalKey<K>> internalKeys, boolean recordStats) {
        Map<InternalKey<K>, V> found = new LinkedHashMap<>();
        List<InternalKey<K>> toRead = new ArrayList<>();
        for (InternalKey<K> internalKey : internalKeys) {
            if (absenceTrusted(internalKey.hash())) {
                stats.increment(Counter.NEGATIVE_HIT);
            } else {
                toRead.add(internalKey);
            }
        }
        if (!toRead.isEmpty()) {
            int readEpoch = epoch.get();
            toRead.forEach(this::reserve);
            try {
                long sentAt = currentTime();
                Map<String, Row> rows = readRows(hashes(toRead));
                for (InternalKey<K> internalKey : toRead) {
                    Row row = rows.get(internalKey.hash());
                    V value = valueOf(row);
                    if (row == null || value == null) {
                        stats.increment(Counter.STORE_MISS);
                        if (misses != null) {
                            misses.put(internalKey.hash(), row == null ? 0L : row.version());
                        }
                        if (row != null) {
                            // no value at the row's version: L1 may be behind it (a removal in flight here, or a row
                            // hidden at its value's version by an invalidateAll here not yet applied to L1), and no
                            // later read here may answer older. A load in flight is kept, as Caffeine's getIfPresent
                            // never removes one: dropped, the next get loaded a second time, the first one's removal
                            // told as EXPLICIT (the audit by bug class, 2026-12-14, candidate A); what it holds once
                            // done is still dropped where older (the reservation raised, release)
                            dropOlder(internalKey, row.version() + 1, false);
                        }
                        continue;
                    }
                    holdRead(internalKey, row, value, readEpoch, sentAt);
                    found.put(internalKey, value);
                }
            } catch (StoreException e) {
                // a miss, as Caffeine's getIfPresent answers without loading
            } finally {
                toRead.forEach(this::release);
            }
        }
        if (recordStats) {
            countLookups(internalKeys);
        }
        return found;
    }

    // a value found in the store, held under the version rule (hold): an absence remembered is forgotten, a refresh due
    // is started. Returns what was read, held or not (a newer value held or announced meanwhile keeps its place). The
    // caller reserved the key before the read, so that a removal or message arriving meanwhile wins
    private InternalValue<V> holdRead(InternalKey<K> internalKey, Row row, V value, int readEpoch, long sentAt) {
        stats.increment(Counter.STORE_HIT);
        if (remembered(internalKey.hash())) {
            forgetAbsence(internalKey.hash()); // written elsewhere while no message could tell
        }
        InternalValue<V> read = new InternalValue<>(value, row.version(), readEpoch, row.age(), row.expiresAfter())
                .readSince(sentAt);
        hold(internalKey, read);
        if (needsRefresh(row.age())) {
            refreshLater(internalKey);
        }
        return read;
    }

    // counts each key once in Caffeine's stats: a hit if held now, a miss otherwise
    @SuppressWarnings({"CheckReturnValue", "FutureReturnValueIgnored", "ResultOfMethodCallIgnored"}) // for the stats
    private void countLookups(List<InternalKey<K>> internalKeys) {
        internalKeys.forEach(l1::getIfPresent);
    }

    // holds a value read from the store: unless a completed value at least as new is held, or a load is in flight
    private void hold(InternalKey<K> internalKey, InternalValue<V> value) {
        install(internalKey, value, true, false);
    }

    /**
     * Puts a value into L1 under the version rule (ordering rules 2 and 3): a completed value at least as new is
     * kept, an older, failed or empty one replaced; a missing key is added only if {@code addIfMissing}, a load in
     * flight replaced only if {@code overInFlight}. Compare-and-swap on {@code putIfAbsent} / {@code replace}, retried
     * on a race, instead of {@code compute}: on an {@code AsyncCache}'s map Caffeine counts a {@code compute} as a
     * load in its stats (measured), and a put or a held store value is not a load. Nothing is put if a removal or
     * message newer than the value came while it was in flight (the write registry's minimum): under the registry's
     * lock of the key, so that a removal of this instance either is seen here or finds the value in L1, never leaving
     * a reader a window in which a value older than it is held.
     */
    private void install(InternalKey<K> internalKey, InternalValue<V> value, boolean addIfMissing,
                         boolean overInFlight) {
        withReservation(internalKey.hash(), (hash, reservation) -> {
            long minimum = reservation == null ? Reservation.NONE : reservation.minimum();
            if (minimum == Reservation.NONE || InternalVersion.atLeast(value.version(), minimum)) {
                installNow(internalKey, value, addIfMissing, overInFlight);
            }
            return reservation;
        });
    }

    @SuppressWarnings({"ReferenceEquality", // the same value instance put again replaces itself silently
            "java:S135"}) // looked at again wherever another thread was faster
    private void installNow(InternalKey<K> internalKey, InternalValue<V> value, boolean addIfMissing,
                            boolean overInFlight) {
        value.bind(internalKey);
        CompletableFuture<InternalValue<V>> fresh = CompletableFuture.completedFuture(value);
        while (true) {
            // a copy at least as new kept, looked at quietly (heldQuietly): installing nothing is no access of it
            InternalValue<V> kept = heldQuietly(internalKey);
            if (kept != null && InternalVersion.atLeast(kept.version(), value.version())) {
                return;
            }
            CompletableFuture<InternalValue<V>> current = peek(internalKey);
            InternalValue<V> currentValue = completedValue(current);
            if (currentValue != null) {
                value.bindLike(currentValue); // a lookup key (population): the held value knows the key
            }
            if (current == null) {
                if (!addIfMissing || l1.asMap().putIfAbsent(internalKey, fresh) == null) {
                    return;
                }
                continue;
            }
            if (!current.isDone()) {
                if (!overInFlight || (isStanding(current) && !isLandedBelow(current, value.version()))) {
                    // a put of AsyncCache still to write, or writing: it came after this value's operation decided, or
                    // that operation would have superseded it, so its value replaces this one (commit)
                    return;
                }
            } else if (currentValue != null && InternalVersion.atLeast(currentValue.version(), value.version())) {
                return;
            }
            InternalValue<V> byItself = currentValue != null && currentValue.value() == value.value()
                    ? currentValue : null;
            if (byItself != null) {
                byItself.replacementSilent(true);
            }
            // the provisional copy of a load or write here, confirmed now at its version: the same entry to Caffeine's
            // policy, its times kept (InternalValue#succeeding). A write of the same instance again is a write
            if (!internalKey.hasKey() && value.key() == null) {
                // a lookup key (population) over a failed or empty future: nothing held to update, and Caffeine's
                // replace would ask the user's expiry and weigher with the hash alone (InternalKey#userKey)
                return;
            }
            value.succeeding(byItself != null && byItself.version() == InternalVersion.UNCONFIRMED ? byItself : null);
            if (l1.asMap().replace(internalKey, current, fresh)) {
                // a load may have completed since it was looked at, its owner still seeing its future held and so not
                // holding the value again (completeLoad): its value, the newer one maybe, is put back here
                // (InternalOverlapTest, one run of several). One completing from now on is seen replaced by its owner,
                // which does it
                InternalValue<V> completed = currentValue == null ? completedValue(current) : null;
                if (completed != null && !InternalVersion.atLeast(value.version(), completed.version())) {
                    installNow(internalKey, completed, false, false);
                }
                return;
            }
            value.succeeding(null);
            if (byItself != null) {
                byItself.replacementSilent(false);
            }
        }
    }

    @Nullable V get(K key, SingleLoader<K, V> singleLoader) {
        InternalValue<V> value = getOrLoad(wrap(key), requireNonNull(singleLoader));
        return value == null ? null : value.value();
    }

    @Nullable V get(K key) {
        return get(key, requireNonNull(loader, "not a loading cache"));
    }

    Map<K, V> getAllPresent(Iterable<? extends K> keys) {
        checkOpen();
        List<InternalKey<K>> requested = wrapAll(keys);
        confirmOrDropAll(requested);
        Map<K, V> result = new LinkedHashMap<>();
        List<InternalKey<K>> missing = new ArrayList<>();
        List<InternalKey<K>> inFlight = new ArrayList<>();
        for (InternalKey<K> internalKey : requested) {
            // as in getIfPresent: a miss is counted once, by the read through the store
            CompletableFuture<InternalValue<V>> held = l1.asMap().containsKey(internalKey)
                    ? l1.getIfPresent(internalKey) : null;
            if (held == null) {
                missing.add(internalKey);
            } else if (pendingPut(held)) {
                // as in getIfPresent: answered from the put's future
                V value = pendingValue(held);
                if (value != null) {
                    result.put(internalKey.key(), value);
                }
            } else if (!held.isDone()) {
                // as in getIfPresent: a load in flight here, whose value may already be in the store; counted already
                inFlight.add(internalKey);
            } else {
                InternalValue<V> value = completedValue(held);
                if (value != null) {
                    result.put(internalKey.key(), value.value());
                } else if (!held.isCompletedExceptionally()) {
                    // a load that found nothing, still held until Caffeine's callback removes it (see
                    // getOrLoadAsync): read as a load in flight is, as getIfPresent reads it
                    inFlight.add(internalKey);
                }
            }
        }
        if (!missing.isEmpty() || !inFlight.isEmpty()) {
            // one read for both; only the keys not held are counted, after it, as readThrough counts them
            List<InternalKey<K>> toRead = new ArrayList<>(missing);
            toRead.addAll(inFlight);
            Map<InternalKey<K>, V> found = readThrough(toRead, false);
            countLookups(missing);
            Map<K, V> ordered = new LinkedHashMap<>();
            for (InternalKey<K> internalKey : requested) {
                if (result.containsKey(internalKey.key())) {
                    ordered.put(internalKey.key(), result.get(internalKey.key()));
                } else if (found.containsKey(internalKey)) {
                    ordered.put(internalKey.key(), found.get(internalKey));
                }
            }
            return ordered;
        }
        return result;
    }

    Map<K, V> getAll(Iterable<? extends K> keys, BulkLoader<K, V> bulkLoader) {
        checkOpen();
        List<InternalKey<K>> requested = wrapAll(keys);
        confirmOrDropAll(requested);
        Map<InternalKey<K>, CompletableFuture<?>> puts = putsWaitedFor(requested, true);
        Map<InternalKey<K>, InternalValue<V>> values = getAllOrLoad(requested, requireNonNull(bulkLoader));
        List<InternalKey<K>> toLoad = notWritten(puts, values);
        if (!toLoad.isEmpty()) {
            values = new HashMap<>(values);
            values.putAll(getAllOrLoad(toLoad, bulkLoader));
        }
        Map<K, V> result = new LinkedHashMap<>();
        for (InternalKey<K> internalKey : requested) {
            InternalValue<V> value = values.get(internalKey);
            if (value != null) {
                result.put(internalKey.key(), value.value());
            }
        }
        return result;
    }

    // a value this instance cannot read counts as none, as for every read (see deserializeOrNull)
    @Nullable StoredValue<V> getFromStore(K key) {
        InternalKey<K> internalKey = wrap(key);
        Row row = readRows(List.of(internalKey.hash())).get(internalKey.hash());
        V value = valueOf(row);
        return row == null || value == null ? null : new StoredValue<>(value, shown(row.age()));
    }

    // an age as the caller sees it: never negative, though a store reports one for a row written after the read's
    // instant (Store#read), where only the comparison within the read needs it
    private static Duration shown(Duration age) {
        return age.isNegative() ? Duration.ZERO : age;
    }

    Map<K, StoredValue<V>> getAllFromStore(Iterable<? extends K> keys) {
        checkOpen();
        List<InternalKey<K>> requested = wrapAll(keys);
        Map<String, Row> rows = readRows(hashes(requested));
        Map<K, StoredValue<V>> result = new LinkedHashMap<>();
        for (InternalKey<K> internalKey : requested) {
            Row row = rows.get(internalKey.hash());
            V value = valueOf(row);
            if (row != null && value != null) {
                result.put(internalKey.key(), new StoredValue<>(value, shown(row.age())));
            }
        }
        return result;
    }

    // the store's values, a page at a time as the stream is consumed (Store#scan): each page a read through the guard,
    // so timed, counted, and refused while the store does not answer; nothing kept between pages but the cursor, so an
    // unfinished stream holds nothing. Each page's rows are judged against the control row read with them (at one
    // instant), as every read is: a row at least as old as it was written at or before the last invalidateAll. A row
    // whose key or value this instance cannot read is skipped and counted, as a read treats an unreadable value
    Stream<Map.Entry<K, StoredValue<V>>> entriesFromStore() {
        checkOpen();
        Iterator<Map.Entry<K, StoredValue<V>>> pages = new Iterator<>() {

            private final ArrayDeque<Map.Entry<K, StoredValue<V>>> page = new ArrayDeque<>();
            private @Nullable String cursor;
            private boolean done;

            @Override
            public boolean hasNext() {
                // a page may hold nothing to show (rows hidden or unreadable) while the scan goes on
                while (page.isEmpty() && !done) {
                    fetch();
                }
                return !page.isEmpty();
            }

            @Override
            public Map.Entry<K, StoredValue<V>> next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return page.removeFirst();
            }

            private void fetch() {
                checkOpen();
                String after = cursor;
                ScanPage read = guard.read(() -> store.scan(after, SCAN_PAGE, maximumAge));
                Row control = read.control();
                for (Row row : read.rows()) {
                    clock.observe(row.version());
                    if (control != null && row.age().compareTo(control.age()) >= 0) {
                        continue;
                    }
                    Map.Entry<K, StoredValue<V>> entry = entryOf(row);
                    if (entry != null) {
                        page.addLast(entry);
                    }
                }
                cursor = read.next();
                done = cursor == null;
            }
        };
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(pages, Spliterator.NONNULL), false);
    }

    // the store's size, shared by every instance through a reserved row (SIZE_HASH), refreshed by the calls
    // (VISION.md, "The store's estimated size"). The call answers from memory only: it never waits and never asks the
    // store, as a scrape must not wait for it (other caches report no size where they cannot count cheaply, or a
    // local one). Where the count it knows is older than the interval, it refreshes it in the background: from the
    // shared row where another instance counted since, else by counting. So the callers set the pace, anywhere in the
    // cluster, and the interval is only the floor: at most one count per interval for all instances together, and none
    // while nobody calls. The answer is the count as of about the previous call; a caller that needs the count of now
    // counts (estimatedStoreSizeNow), as MongoDB's countDocuments beside estimatedDocumentCount. None before the first
    // count, and none while the last refresh failed, so that a store not answering shows as none, not as a count
    // passing as current
    OptionalLong estimatedStoreSize() {
        checkOpen();
        KnownSize known = storeSize.get();
        boolean failed = sizeFailed.get();
        if ((known == null || failed || environment.nanoTime() - known.countedAt() >= sizeCountInterval.toNanos())
                && refreshing.compareAndSet(false, true)) {
            onStoreExecutor(this::refreshSize);
        }
        return known != null && !failed ? OptionalLong.of(known.count()) : OptionalLong.empty();
    }

    // the store counted now on the caller's thread, joining any count running on this instance. The count is known
    // here and written to the shared row, so that the other instances take it, unless an invalidateAll moved the epoch
    // meanwhile, as the count may hold values it hid; the caller gets it either way, a count taken during its call.
    // Where the write of the row fails, the count is still known here and returned. A count that fails fails the
    // background answer too, as a failed refresh does
    @SuppressWarnings("java:S1181") // an Error fails the background answer too, then is rethrown
    long estimatedStoreSizeNow() {
        checkOpen();
        int nowEpoch = epoch.get();
        long counted;
        try {
            counted = countShared();
        } catch (StoreException | Error e) {
            sizeFailed.set(true);
            throw e;
        }
        if (counted(counted, nowEpoch)) {
            try {
                writeSize(counted, Duration.ZERO);
            } catch (StoreException e) {
                warnSize("could not be shared", e);
            }
        }
        return counted;
    }

    // a full invalidateAll, here or heard of: 0 at once, counted at the next refresh, which finds the shared count from
    // before the control row. The epoch moved before, so a refresh in flight does not overwrite it (learned)
    private void sizeAfterFullInvalidateAll() {
        setKnown(0, Duration.ZERO);
    }

    // one refresh of the size, started by a call; on the store executor. A failure (the store not answering, the count
    // failing or outlasting the operation timeout) is logged and answers none until a refresh succeeds; the next call
    // tries again
    @SuppressWarnings("java:S1181") // an Error ends this refresh alone
    private void refreshSize() {
        try {
            if (!closed) {
                sizeStep(epoch.get());
            }
        } catch (StoreException e) {
            // logged first, so that whoever sees no size finds the reason logged already
            warnSize("could not be refreshed", e);
            sizeFailed.set(true);
        } catch (RuntimeException | Error e) {
            // closed meanwhile, or an Error, which ends this refresh alone: the next call tries again
            sizeFailed.set(true);
        } finally {
            refreshing.set(false);
        }
    }

    // the row read with the control row by the store's clock, one key read, never as expired. The row's age decides
    // who counts when, so that the interval is the same for all instances: an instance counts only where the row is
    // older than the interval, and otherwise takes what another counted. The count's own age tells a count from a
    // claim written back before one.
    // - from before the last full invalidateAll: 0 as of the cut-off, counted at once (no count of what is there now)
    // - fresh, holding a count younger than the interval by its own age: known
    // - fresh, holding a claim (ROW_COUNTING, or a count older than the interval by its own age): counted elsewhere;
    //   nothing learned, the next call reads again
    // - stale, or from before a backdated invalidateAll (invalidateAllBeforeMark, invalidateAllOlderThan, which keep
    //   the values written since: 0 would be far off, the old count is near): counted, its count kept as the claim
    // - none (the first count of a cache), or unreadable: counted
    // No claim by a conditional write: the row is written back before the count, with the count's own age kept, so
    // that every instance reading it after that finds it fresh and leaves the count to this one. Two instances count
    // together only if both read it stale within one round trip, which costs one count more and writes the same
    // answer
    private void sizeStep(int stepEpoch) {
        Map<String, Row> read = guard.read(() -> store.read(List.of(SIZE_HASH, Store.CONTROL_HASH), Write.MAX_EXPIRY));
        Row shared = read.get(SIZE_HASH);
        Row control = read.get(Store.CONTROL_HASH);
        if (shared == null) {
            count(ROW_COUNTING, Duration.ZERO, stepEpoch);
            return;
        }
        SharedSize held = sizeOf(shared);
        boolean beforeCutoff = control != null && control.age().compareTo(shared.age()) <= 0;
        if (control != null && beforeCutoff && isFull(control)) {
            count(0, shown(control.age()), stepEpoch);
            return;
        }
        if (!beforeCutoff && shown(shared.age()).compareTo(sizeCountInterval) < 0 && held.count() != ROW_UNREADABLE) {
            if (held.count() >= 0 && held.age().compareTo(sizeCountInterval) < 0) {
                learned(held.count(), held.age(), stepEpoch);
            }
            return;
        }
        if (held.count() >= 0) {
            count(held.count(), held.age(), stepEpoch);
        } else {
            count(ROW_COUNTING, Duration.ZERO, stepEpoch);
        }
    }

    // the row written back first (claim, with the count's own age) and the claimed count known meanwhile, then the
    // count, tried once, known and written; an invalidateAll (or a gap) moving the epoch meanwhile drops it, as the
    // count may hold values it hid, and the next call refreshes again. A count that fails leaves the row written back,
    // which keeps the others from counting for an interval, after which one counts again: a count that keeps failing
    // (a cache too large for the operation timeout) is tried once an interval. Where only the write of the count
    // fails, it is still known here
    private void count(long claim, Duration claimAge, int stepEpoch) {
        writeSize(claim, claimAge);
        if (epoch.get() != stepEpoch) {
            return;
        }
        if (claim >= 0) {
            setKnown(claim, claimAge);
        }
        long counted = countShared();
        if (!counted(counted, stepEpoch)) {
            return;
        }
        try {
            writeSize(counted, Duration.ZERO);
        } catch (StoreException e) {
            warnSize("could not be shared", e);
        }
    }

    // a count taken here: known, and the size answered again, unless the epoch moved since (learned)
    private boolean counted(long size, int sizeEpoch) {
        return learned(size, Duration.ZERO, sizeEpoch);
    }

    // a count learned, here or from the shared row: known, and the size answered again, unless the epoch moved since
    // the read or count it comes from (an invalidateAll, whose 0 stays); whether it was taken
    private boolean learned(long size, Duration age, int sizeEpoch) {
        if (epoch.get() != sizeEpoch) {
            return false;
        }
        setKnown(size, age);
        sizeFailed.set(false);
        return true;
    }

    // the more recent count wins: a row read after a count here may hold an older one (its write failed, say)
    private void setKnown(long size, Duration age) {
        KnownSize candidate = new KnownSize(size, environment.nanoTime() - age.toNanos());
        storeSize.updateAndGet(current ->
                current == null || candidate.countedAt() - current.countedAt() >= 0 ? candidate : current);
    }

    // a count, joining the one running on this instance if any: a refresh and estimatedStoreSizeNow, and any number
    // of callers of it at once, cost one count; its failure reaches each of them
    @SuppressWarnings("java:S1181") // an Error reaches those that joined too, then is rethrown
    private long countShared() {
        Count mine = new Count(new CompletableFuture<>(), epoch.get());
        Count running = counting.compareAndExchange(null, mine);
        if (running != null) {
            // begun before an invalidateAll, it may count what that hid (the audit's second round, 2026-12-25)
            return running.epoch() == mine.epoch() ? join(running.result()) : countStoreValues();
        }
        try {
            long counted = countStoreValues();
            mine.result().complete(counted);
            return counted;
        } catch (RuntimeException | Error e) {
            // an Error too: those joined waited for good (the audit's second round, 2026-12-25)
            mine.result().completeExceptionally(e);
            throw e;
        } finally {
            counting.set(null);
        }
    }

    // a count running, and the epoch it began at
    private record Count(CompletableFuture<Long> result, int epoch) {
    }

    // the store's count of values now (Store#countValues), tried once: a count outlasting the timeout outlasts it again
    // at once
    long countStoreValues() {
        checkOpen();
        return guard.readOnce(() -> store.countValues(maximumAge));
    }

    // a failure of the size logged, at most once per sizeCountInterval, naming the likely cause, since it is otherwise
    // seen only as no size and storeFailureCount; the guard logs only where it opens
    private void warnSize(String what, StoreException e) {
        long now = environment.nanoTime();
        long last = sizeWarned.get();
        if ((last == 0 || now - last > sizeCountInterval.toNanos()) && sizeWarned.compareAndSet(last, now)) {
            LOGGER.log(System.Logger.Level.WARNING, name + ": The store's size " + what + " (" + e.getMessage()
                    + "); distributedPolicy().store().estimatedSize() answers none until a refresh succeeds. A cache "
                    + "too large to count within the operation timeout needs a longer one "
                    + "(StoreConfigurer#withOperationTimeout(Duration))");
        }
    }

    // the count in the reserved row (or ROW_COUNTING) with its own age (SIZE_VALUE)
    private void writeSize(long size, Duration age) {
        Write write = Write.value(SIZE_HASH, controlBytes(keySerializer.format()),
                ("[" + size + "," + age.toMillis() + "]").getBytes(StandardCharsets.UTF_8), clock.fresh());
        advance(new LinkedHashMap<>(Map.of(SIZE_HASH, write)), false);
    }

    // the count a row of SIZE_HASH holds (or ROW_COUNTING, or ROW_UNREADABLE if it holds nothing this version can
    // read), and its own age now: its age when written plus the row's
    private static SharedSize sizeOf(Row row) {
        byte[] value = row.value();
        if (row.state() != State.VALUE || value == null) {
            return new SharedSize(ROW_UNREADABLE, Duration.ZERO);
        }
        Matcher matcher = SIZE_VALUE.matcher(new String(value, StandardCharsets.UTF_8).trim());
        try {
            if (matcher.matches()) {
                long size = Long.parseLong(matcher.group(1));
                if (size >= 0 || size == ROW_COUNTING) {
                    return new SharedSize(size, shown(row.age()).plusMillis(Long.parseLong(matcher.group(2))));
                }
            }
        } catch (NumberFormatException e) {
            // out of range: unreadable
        }
        return new SharedSize(ROW_UNREADABLE, Duration.ZERO);
    }

    // a count as the shared row holds it, with its own age at the read
    private record SharedSize(long count, Duration age) {
    }

    // a count as this instance knows it, with when it was counted (System.nanoTime() of the environment)
    private record KnownSize(long count, long countedAt) {
    }

    // a scanned row as an entry, or null if its key or value cannot be read here (counted as unreadable either way)
    private Map.@Nullable Entry<K, StoredValue<V>> entryOf(Row row) {
        K key;
        try {
            key = keySerializer.deserialize(row.key());
        } catch (InternalSerializer.SerializationException e) {
            stats.increment(Counter.UNREADABLE_ROW);
            unreadable(e);
            return null;
        }
        V value = deserializeOrNull(row);
        return value == null ? null : Map.entry(key, new StoredValue<>(value, shown(row.age())));
    }

    // writes

    // a put reads nothing, by requirement: one round trip, a write that applies above whatever version is stored
    // (ordering rule 6), so that a racing write is ordered by the store rather than by a read first
    void put(K key, V value) {
        put(key, value, null);
    }

    // with a maximum age of its own (DistributedPolicy.VariableExpiry#put), else the one per entry
    void put(K key, V value, @Nullable Duration duration) {
        InternalKey<K> internalKey = wrap(key);
        requireNonNull(value, "value cannot be null");
        // taken before the write: an invalidateAll() landing in between leaves the value untrusted
        int writeEpoch = epoch.get();
        reserve(internalKey);
        try {
            InternalValue<V> before = heldQuietly(internalKey);
            long sentAt = currentTime();
            Write written = requireNonNull(putValues(Map.of(internalKey, value), duration, true).get(internalKey.hash()));
            dropOutlived(internalKey, before, written.version());
            commit(internalKey, InternalValue.written(value, written.version(), writeEpoch, written, sentAt));
        } finally {
            release(internalKey);
        }
    }

    // negative caching: whether the key is remembered absent. Answered from as it is only while the feed delivers
    // (absenceTrusted), since only a message ends an absence on a write elsewhere: the trust of a held value. Otherwise
    // the store is read first, and a value found there wins; while the store does not answer, the absence is served
    // unconfirmed, as a held value is
    private boolean remembered(String hash) {
        return absences != null && absences.getIfPresent(hash) != null;
    }

    // only an absence a store read found: one the source alone found while the store did not answer is checked
    // against the store once it answers (rememberAbsence)
    private boolean absenceTrusted(String hash) {
        return absences != null && Boolean.TRUE.equals(absences.getIfPresent(hash)) && feedUp();
    }

    private void forgetAbsence(String hash) {
        if (absences != null) {
            absences.invalidate(hash);
        }
    }

    void putAll(Map<? extends K, ? extends V> map) {
        checkOpen();
        Map<InternalKey<K>, V> values = new LinkedHashMap<>();
        map.forEach((key, value) -> values.put(hasher.wrap(requireNonNull(key)), requireNonNull(value)));
        if (values.isEmpty()) {
            return;
        }
        int writeEpoch = epoch.get();
        values.keySet().forEach(this::reserve);
        try {
            Map<InternalKey<K>, @Nullable InternalValue<V>> before = new HashMap<>();
            values.keySet().forEach(internalKey -> before.put(internalKey, heldQuietly(internalKey)));
            long sentAt = currentTime();
            Map<String, Write> written = putValues(values, null, true);
            values.forEach((internalKey, value) -> {
                Write write = requireNonNull(written.get(internalKey.hash()));
                dropOutlived(internalKey, before.get(internalKey), write.version());
                commit(internalKey, InternalValue.written(value, write.version(), writeEpoch, write, sentAt));
            });
        } finally {
            values.keySet().forEach(this::release);
        }
    }

    /**
     * The user's remapping function of {@code compute}, {@code computeIfPresent} or {@code merge}, counted in
     * Caffeine's stats as Caffeine counts it: a load, failed if it returns {@code null} or throws. Each run counts (it
     * may run more than once after a conflict).
     */
    @SuppressWarnings("java:S1181") // an error is recorded as a failed load too, then rethrown
    <A, B extends @Nullable Object> BiFunction<A, B, @Nullable V> countedAsLoad(
            BiFunction<? super A, ? super B, ? extends @Nullable V> remappingFunction) {
        return (first, second) -> {
            long start = environment.nanoTime();
            V value;
            try {
                value = remappingFunction.apply(first, second);
            } catch (RuntimeException | Error e) {
                caffeineStats.recordLoadFailure(environment.nanoTime() - start);
                throw e;
            }
            if (value == null) {
                caffeineStats.recordLoadFailure(environment.nanoTime() - start);
            } else {
                caffeineStats.recordLoadSuccess(environment.nanoTime() - start);
            }
            return value;
        };
    }

    /**
     * The load of a future handed to the asynchronous map's {@code putIfAbsent} or {@code replace} and stored, counted
     * as Caffeine counts it: only where the future had no value yet when handed over, failed if it ended without one.
     */
    void countDeferredLoad(long startedAt, boolean succeeded) {
        long loadTime = environment.nanoTime() - startedAt;
        if (succeeded) {
            caffeineStats.recordLoadSuccess(loadTime);
        } else {
            caffeineStats.recordLoadFailure(loadTime);
        }
    }

    long loadStarted() {
        return environment.nanoTime();
    }

    // what a decision to write nothing does to the held copy, as Caffeine's method of the same name does to its entry:
    // a read (putIfAbsent on a present key), nothing (a replace or a remove whose value does not match), or a write
    // (a replace, and compute, computeIfPresent and merge returning the same instance, which Caffeine counts as an
    // update); decided by the method from the current value (Rule)
    enum Unchanged {
        READ, NOTHING, WRITE;

        // the same whatever the value
        <V> Rule<V> always() {
            return current -> this;
        }
    }

    @FunctionalInterface
    interface Rule<V> {
        Unchanged of(V current);
    }

    /**
     * The atomic {@code asMap()} methods: reads the current value through L1 (if trusted) and L2, decides, writes
     * conditionally on the version read (a removal as a conditional tombstone), and on a conflict decides again on
     * what the conflict returned. Atomic across instances; the remapping may run more than once.
     */
    Update<V> update(K key, Remapping<K, V> remapping, Rule<V> unchanged) {
        return update(key, remapping, false, unchanged);
    }

    // alwaysWrite: a value equal to the current one is written too (asMap().put renews the row), and a removal writes
    // a tombstone even where there is no value (asMap().remove(k) moves the version, so that a load in flight
    // conflicts, as Caffeine's remove discards a load in flight). The held copy is looked at quietly (heldQuietly), as
    // it decides nothing of Caffeine's policy: what the call does to it is Caffeine's (unchanged, or the write)
    @SuppressWarnings({"ReferenceEquality", // the same instance returned leaves the value unchanged, as in Caffeine
            "java:S1181"}) // an Error leaves the key dropped locally before it is rethrown
    Update<V> update(K key, Remapping<K, V> remapping, boolean alwaysWrite, Rule<V> unchanged) {
        InternalKey<K> internalKey = wrap(key);
        String hash = internalKey.hash();
        PendingPut<InternalValue<V>> waitedInVain = landPending(internalKey);
        clearing.lockShared();
        reserve(internalKey);
        try {
            // the copy held before the operation: one its write applies below has outlived its row (dropOutlived)
            InternalValue<V> before = heldQuietly(internalKey);
            // while the store does not answer, a held copy is decided on as a read serves it, unconfirmed: a decision
            // to write nothing (putIfAbsent on a present key, a replace or remove whose value does not match) is
            // answered from it, as computeIfAbsent and get answer; a decision to write throws, as every write then.
            // Without a held copy, nothing can be told about the key, and the call throws
            Current<V> current;
            @Nullable StoreException unanswered = null;
            // the invalidateAlls heard of before what is decided on was read (or held, trusted: no invalidateAll since)
            int decidedClears = clears.get();
            try {
                current = heldOrRead(internalKey);
            } catch (StoreException e) {
                InternalValue<V> held = heldQuietly(internalKey);
                if (held == null) {
                    throw e;
                }
                current = Current.held(held, held.epoch());
                unanswered = e;
            }
            while (true) {
                V newValue = remapping.apply(internalKey.key(), current.value());
                if (unanswered != null) {
                    // not even a write conditioned on the held version: an untrusted copy may predate an
                    // invalidateAll, which leaves the versions of the rows it hides as they are
                    if (newValue == current.value() && !alwaysWrite) {
                        touch(internalKey, current, unchanged);
                        return new Update<>(current.value(), newValue);
                    }
                    throw failed(internalKey, newValue, unanswered);
                }
                if (current.held() && (newValue == null || (newValue == current.value() && !alwaysWrite))) {
                    // decided on a held value, but not to write one: nothing would check it, so checked by a read.
                    // The same version and content confirm the decision (the remapping, counted as a load, does not
                    // run again; the held instance kept, as Caffeine tells an unchanged value by identity); otherwise
                    // decided again. The version alone does not tell (see stillStored). While the store does not
                    // answer, a decision to write nothing stands unconfirmed.
                    // A removal too, although its tombstone is conditional on the version: the version does not tell
                    // a value hidden by an invalidateAll not heard of, nor another one at the lost one's very version
                    // after a failover, so that remove(key, value) answered true and deleted the newer value (the read
                    // left out and put back, 2026-12-30: VISION.md, "Reads that only confirm")
                    Current<V> read;
                    int readClears = clears.get();
                    try {
                        read = read(internalKey);
                    } catch (StoreException e) {
                        if (newValue == current.value() && !alwaysWrite) {
                            touch(internalKey, current, unchanged);
                            return new Update<>(current.value(), newValue);
                        }
                        // the decision left to confirm here is a removal
                        throw failed(internalKey, null, e);
                    }
                    if (read.version() != current.version() || read.value() == null
                            || !sameContent(read.value(), current.value())) {
                        // written elsewhere since, or hidden by an invalidateAll (read at the same version, no value)
                        current = read;
                        decidedClears = readClears;
                        continue;
                    }
                    current = new Current<>(current.value(), read.version(), read.epoch(), read.age(),
                            read.expiresAfter(), read.sentAt());
                }
                if (newValue == current.value() && !alwaysWrite) {
                    // nothing to write, but L1 may be behind what the read found (a write in flight here): brought up
                    // to it, so that no later read here answers older. The copy decided on first goes where the read
                    // found its row missing or below it: it outlived its row (a copy from a clock ahead, its row
                    // lost), and a removal deciding again on the row missing writes nothing that would replace it,
                    // so that it was answered after this instance's own compute to nothing (found 2026-12-23 by the
                    // mutation sweep's triage, InternalCoreTest#an_own_write_below_a_copy_from_a_clock_ahead…)
                    dropOutlived(internalKey, before, current.version());
                    catchUp(internalKey, current);
                    touch(internalKey, current, unchanged);
                    return new Update<>(current.value(), newValue);
                }
                try {
                    // an invalidateAll elsewhere (or a gap) since what was decided on: it writes no row per key, so the
                    // version would not refuse the write, and a value derived from before it would outlive it. Not
                    // written then, but decided again on a fresh read, as after a conflict (VISION.md, "Narrowing the
                    // race by the epoch"); this instance's own invalidateAll waits for the clear lock held here
                    if (clears.get() == decidedClears) {
                        long version = current.version() == 0 ? clock.fresh()
                                : clock.next(current.version());
                        if (newValue == null) {
                            Write tombstone = Write.tombstone(hash, version);
                            long applied = decide(current.version() == 0 ? tombstone.ifMissing()
                                    : tombstone.ifVersion(current.version()));
                            if (applied != REFUSED) {
                                supersede(waitedInVain);
                                dropOlder(internalKey, applied);
                                dropOutlived(internalKey, before, applied);
                                return Update.removed(current.value());
                            }
                        } else {
                            forgetAbsence(hash);
                            Write write = valueWrite(internalKey, newValue, version, remaining(current));
                            long sentAt = currentTime();
                            long applied = decide(current.version() == 0 ? write.ifMissing()
                                    : write.ifVersion(current.version()));
                            if (applied != REFUSED) {
                                supersede(waitedInVain);
                                dropOutlived(internalKey, before, applied);
                                // at the epoch of the read: after an invalidateAll here since, the value is checked
                                // on its next read
                                commit(internalKey, InternalValue.written(newValue, applied, current.epoch(), write,
                                        sentAt));
                                return new Update<>(current.value(), newValue);
                            }
                        }
                    }
                    // refused (a write elsewhere since what was decided on) or not written (an invalidateAll since):
                    // read again, for the row the next decision is based on. A value too old to count reads as
                    // expired at its version, and a row hidden by an invalidateAll as a tombstone, so the next write
                    // is conditioned on it
                    decidedClears = clears.get();
                    current = read(internalKey);
                } catch (StoreException e) {
                    throw failed(internalKey, newValue, e);
                } catch (Error e) {
                    // as for put (putValues): the write's outcome unknown, the copy goes
                    dropOlder(internalKey, InternalVersion.ANYTHING);
                    throw e;
                }
            }
        } finally {
            release(internalKey);
            clearing.unlockShared();
        }
    }

    // an update the store did not take: a removal drops the key locally whatever the store answered, as invalidate
    // does, so that this instance no longer serves what the caller removed; a value written with an unknown outcome
    // drops it too (at no version known: anything held goes, and nothing in flight installs). A value refused for
    // sure leaves the copy held, as the store still holds what it shows
    private StoreException failed(InternalKey<K> internalKey, @Nullable V newValue, StoreException e) {
        if (newValue == null || e.isOutcomeUnknown()) {
            dropOlder(internalKey, InternalVersion.ANYTHING);
        }
        return e;
    }

    // the hot path: a trusted held value is decided on as it is, and the write, conditional on its version, is one
    // store operation, refused if a write elsewhere came since. Otherwise from the store. An invalidateAll elsewhere
    // not heard of yet is not seen by the version (it leaves the row as it is): the decision then counts as before it,
    // the race accepted for loads and updates in flight (VISION.md, "invalidateAll by the store's time"). Accepted for
    // a value written only: a removal, and a decision to write nothing, are confirmed by a read (update)
    // With the maximum age for the store only, always read: most held copies outlive their rows, and a write
    // conditioned on the held version would be refused and decided again, the remapping run twice
    private Current<V> heldOrRead(InternalKey<K> internalKey) {
        int heldEpoch = epoch.get();
        InternalValue<V> held = heldQuietly(internalKey);
        if (held != null && !maximumAgeForStoreOnly && heldTimeTrusted && isTrusted(internalKey, held)) {
            return Current.held(held, heldEpoch);
        }
        return read(internalKey);
    }

    private Current<V> read(InternalKey<K> internalKey) {
        int readEpoch = epoch.get();
        long sentAt = currentTime();
        Row row = readRows(List.of(internalKey.hash())).get(internalKey.hash());
        if (maximumAgeForStoreOnly && (row == null || row.state() == State.EXPIRED)) {
            // with the maximum age for the store only, a row the store let go of (expired, pruned to size, or an
            // expired row cleaned up) is not a removal: a trusted copy held here is still the latest value, at the
            // row's version (0: none), so that the write is conditioned on what the store holds. Sound because a
            // trusted holder has heard every write older than about three heartbeat intervals with their jitter, and
            // the store lets go of no row younger: a row expires a maximum age after its last write (at least six
            // intervals), size pruning spares four intervals (DistributedCaffeine#pruneGrace), and tombstones are kept
            // five minutes (at least five intervals, since an interval is at most a minute). A removal leaves a
            // tombstone, and a row hidden by an invalidateAll reads as one; neither is taken for the held value. A row
            // deleted by an invalidateAll not heard of yet is the race accepted for updates in flight (see heldOrRead)
            InternalValue<V> held = heldQuietly(internalKey);
            if (held != null && held.epoch() == readEpoch && isTrusted(internalKey, held)) {
                return new Current<>(held.value(), row == null ? 0 : row.version(), readEpoch);
            }
        }
        return asCurrent(row, readEpoch, sentAt);
    }

    // a decision to write nothing, applied to the held copy as Caffeine applies it to its entry (Unchanged); nothing
    // where there is no value. A write: the copy replaced by itself, which Caffeine counts as an update (its write
    // and access time, a variable Expiry told), but not as a load in the stats, as a compute on an AsyncCache's map
    // would be; the copy's own write time moved with it (InternalValue#writtenAt), not its store time, as nothing
    // reached the store
    @SuppressWarnings("java:S2201") // the read is the point: Caffeine counts it, as its own putIfAbsent of a present key
    private void touch(InternalKey<K> internalKey, Current<V> current, Rule<V> rule) {
        V currentValue = current.value();
        Unchanged unchanged = currentValue == null ? Unchanged.NOTHING : rule.of(currentValue);
        if (unchanged == Unchanged.NOTHING) {
            return;
        }
        if (unchanged == Unchanged.READ) {
            // a read in every sense, as Caffeine's putIfAbsent of a present key is: the expiries told
            l1.asMap().get(internalKey);
            return;
        }
        CompletableFuture<InternalValue<V>> held = peek(internalKey);
        InternalValue<V> value = completedValue(held);
        if (held != null && value != null) {
            value.rewriting(true);
            try {
                l1.asMap().replace(internalKey, held, held);
            } finally {
                value.rewriting(false);
            }
        }
    }

    private void catchUp(InternalKey<K> internalKey, Current<V> current) {
        V value = current.value();
        if (value != null) {
            hold(internalKey, new InternalValue<>(value, current.version(), current.epoch(), current.age(),
                    current.expiresAfter()).readSince(current.sentAt()));
        } else if (current.version() > 0) {
            // no value at that version (a hidden row reads as a tombstone at its value's version): held at it is stale
            dropOlder(internalKey, current.version() + 1);
        }
    }

    // what an update decides on, held or read from the store (version 0: no row; a version without a value: a
    // tombstone, an expired row or a value too old to count, a row hidden by an invalidateAll, or an unreadable
    // value), the epoch before it was looked at (the written value's in L1), whether it is held, and the age and own
    // expiry of its row as read (none for a held value, which keeps its own expiry). expired: without a value as its
    // row expired, not as it was removed
    private record Current<V>(@Nullable V value, long version, int epoch, boolean held, Duration age,
                              @Nullable Duration expiresAfter, @Nullable InternalValue<V> copy, long sentAt,
                              boolean expired) {

        // read from the store, or decided without a read where the store's row is known
        Current(@Nullable V value, long version, int epoch) {
            this(value, version, epoch, false, Duration.ZERO, null, null, Long.MAX_VALUE, false);
        }

        // sentAt: when the read was sent (this instance's clock), from which what is left of the row's time counts
        Current(@Nullable V value, long version, int epoch, Duration age, @Nullable Duration expiresAfter,
                long sentAt) {
            this(value, version, epoch, false, age, expiresAfter, null, sentAt, false);
        }

        // a trusted copy held, decided on as it is (heldOrRead): its own time counted down by this instance's clock
        static <V> Current<V> held(InternalValue<V> copy, int epoch) {
            return new Current<>(copy.value(), copy.version(), epoch, true, Duration.ZERO, null, copy,
                    Long.MAX_VALUE, false);
        }
    }

    // before an operation that will put into L1 reads or writes the store (or, for a load, right after its future
    // entered L1): every message and removal from now on raises the key's minimum
    private void reserve(InternalKey<K> internalKey) {
        reservations.merge(internalKey.hash(), Reservation.ONE, Reservation::joined);
    }

    // after the operation put into L1 (or failed): what L1 holds below the minimum raised meanwhile is dropped, a
    // completed load's value included; the reservation ends with the last operation
    private void release(InternalKey<K> internalKey) {
        withReservation(internalKey.hash(), (hash, reservation) -> {
            if (reservation == null) {
                return null;
            }
            if (reservation.minimum() != Reservation.NONE) {
                removeIfOlder(internalKey, reservation.minimum());
            }
            return reservation.holders() == 1 ? null : reservation.left();
        });
    }

    // a write of AsyncCache.put that failed, value or removal: its caller has returned and cannot be told, so it is
    // logged, at most once a minute (an outage fails every one)
    private void asyncWriteLost(RuntimeException e) {
        asyncPutLost("A write of AsyncCache.put failed and was dropped (its caller cannot be told", e.getMessage());
    }

    private void asyncPutLost(String what, @Nullable String why) {
        long now = environment.nanoTime();
        long last = asyncWriteLostWarned.get();
        if ((last == 0 || now - last > TimeUnit.MINUTES.toNanos(1)) && asyncWriteLostWarned.compareAndSet(last, now)) {
            LOGGER.log(System.Logger.Level.WARNING, name + ": " + what + "; logged at most once a minute): " + why);
        }
    }

    // a version seen more than a minute ahead of this instance's clock (InternalVersion): counted, and logged at most
    // once a minute
    private void clockAhead(long aheadMillis) {
        stats.increment(Counter.CLOCK_AHEAD);
        long now = environment.nanoTime();
        long last = clockAheadWarned.get();
        if ((last == 0 || now - last > TimeUnit.MINUTES.toNanos(1)) && clockAheadWarned.compareAndSet(last, now)) {
            LOGGER.log(System.Logger.Level.WARNING, name + ": A version written by a clock "
                    + Duration.ofMillis(aheadMillis) + " ahead of this instance's was seen (check the clocks of the "
                    + "instances and the store servers)"
                    + (aheadMillis > InternalVersion.FOLLOW_LIMIT_MILLIS
                    ? "; more than a day: not followed, a write on such a key goes just above it"
                    : "; followed: the versions here move ahead with it") + " (distributedStats()"
                    + ".clockAheadCount())");
        }
    }

    // runs a task on the store executor, whatever it does: shut down, on a thread of its own, and where none can be
    // started, a little later. Never in the caller's thread, which may hold Caffeine's lock of a key: the releases
    // these tasks carry must run, or a reservation would leak
    @SuppressWarnings("FutureReturnValueIgnored") // nothing to cancel or wait for
    private void onStoreExecutor(Runnable task) {
        try {
            storeExecutor.execute(outsideCaffeine(task));
        } catch (RejectedExecutionException e) {
            if (environment.refusedOnOwnThread(task)) {
                environment.schedule(() -> onStoreExecutor(task), REFUSED_RETRY);
            }
        }
    }

    // a run of a background loop on the store executor, which schedules the next itself; refused, the loop goes on with
    // the given step instead, unless the executor was shut down by its owner, which ends it
    private void loopOnStoreExecutor(Runnable run, Runnable otherwise) {
        try {
            storeExecutor.execute(run);
        } catch (RejectedExecutionException e) {
            if (!InternalExecutors.isShutdown(storeExecutor)) {
                otherwise.run();
            }
        }
    }

    // the gaps this instance was told of, counted whether or not statistics are recorded: after one, the specification
    // allows answers older than before (a failover lost writes), so its checks start anew (tests)
    long gapsTold() {
        return gapsTold.get();
    }

    // the store's size known here, read without starting a refresh (tests: no count from before a full invalidateAll
    // heard of, InternalExplorationTest)
    OptionalLong knownStoreSize() {
        KnownSize known = storeSize.get();
        return known != null && !sizeFailed.get() ? OptionalLong.of(known.count()) : OptionalLong.empty();
    }

    // the store guard (tests: opened by a scenario, InternalExplorationTest)
    InternalStoreGuard guard() {
        return guard;
    }

    // the number of keys reserved: zero whenever no operation runs (tests check it, a leak would show)
    int reservedKeys() {
        return reservations.size();
    }

    // the puts of AsyncCache kept until written or overtaken (tests check that replaced ones are not)
    int unsettledPuts() {
        return unsettledPuts.size();
    }

    // the version of the key's copy held and trusted, null if none (tests: no trusted copy below a version announced)
    @Nullable Long trustedVersion(K key) {
        InternalValue<V> value = heldQuietly(wrap(key));
        return value != null && isTrusted(value) ? value.version() : null;
    }

    // a reservation: the operations holding it, and the least version L1 must hold for the key when they install
    // (NONE: nothing came meanwhile). An entry lives while an operation on the key is in flight: every reserve is
    // released on every path (finally, or the completion of a future, on the store executor or, refused there, on a
    // thread of its own), so the registry is empty whenever nothing runs; the one bound is a user's loader future
    // that never completes, whose key stays reserved for as long as Caffeine holds that future in L1 anyway
    private record Reservation(int holders, long minimum) {

        static final long NONE = 0;
        static final Reservation ONE = new Reservation(1, NONE);

        Reservation joined(Reservation other) {
            return new Reservation(holders + other.holders, minimum);
        }

        Reservation left() {
            return new Reservation(holders - 1, minimum);
        }

        Reservation raised(long version) {
            return new Reservation(holders, minimum == NONE ? version : InternalVersion.atLeastBoth(minimum, version));
        }
    }

    /**
     * {@code asMap().containsKey}: L1 if held and trusted; otherwise an existence check in the store (versions only,
     * nothing is held), which also confirms or drops an unconfirmed copy. A store that does not answer counts as a
     * miss, as for {@code getIfPresent}. A value this instance cannot read counts as present here, unlike for
     * {@code get}: knowing it would mean reading the value, which the existence check avoids (README, "Unreadable
     * values").
     */
    boolean containsKey(K key) {
        InternalKey<K> internalKey = wrap(key);
        // read quietly: Caffeine's containsKey is no access of the entry. A future held but not ready is answered as
        // Caffeine's synchronous view answers it (Async.isReady on its quiet lookup of the future): a put of AsyncCache
        // pending by its own future, present once that completed (pendingPuts). Answered by the store instead, a
        // pending put answered the value it replaces (the fresh audit, 2026-12-23); the future looked up through the
        // map view's get, the entry's age moved, which the parity test's policy showed. Any other future not ready is
        // answered by the store, as getIfPresent does: a load in flight may only be reading a value the store has,
        // and answered absent, a key put long ago was denied (the review, 2026-12-24)
        InternalValue<V> held = heldQuietly(internalKey);
        PendingPut<InternalValue<V>> pendingPut = held == null ? pendingPuts.get(internalKey) : null;
        if (pendingPut != null && !pendingPut.isDone() && pendingPut.stands()
                && l1.asMap().containsKey(internalKey)) {
            return pendingValue(pendingPut) != null;
        }
        if (held != null && confirmOrDrop(internalKey, held) != null) {
            return true;
        }
        if (absenceTrusted(internalKey.hash())) {
            return false;
        }
        try {
            boolean found = readVisibleVersions(List.of(internalKey.hash())).containsKey(internalKey.hash());
            if (found && remembered(internalKey.hash())) {
                forgetAbsence(internalKey.hash()); // written elsewhere while no message could tell
            }
            return found;
        } catch (StoreException e) {
            return false;
        }
    }

    // policy().refreshAfterWrite().setRefreshesAfter(...) changes it for L1, so refresh rule 2 follows
    void refreshAfterWrite(Duration refreshAfterWrite) {
        this.refreshAfterWrite = refreshAfterWrite;
    }

    @Nullable Duration refreshAfterWrite() {
        return refreshAfterWrite;
    }

    @SuppressWarnings("java:S1181") // whatever fails, the key is dropped locally before it is rethrown
    void invalidate(K key) {
        InternalKey<K> internalKey = wrap(key);
        overtakePending(internalKey);
        Map<String, Write> tombstone = new LinkedHashMap<>(Map.of(internalKey.hash(),
                Write.tombstone(internalKey.hash(), clock.fresh())));
        InternalValue<V> before = heldQuietly(internalKey);
        try {
            advance(tombstone, false);
        } catch (RuntimeException | Error e) {
            // dropped locally whatever the store answered, at no version known: anything held goes, and nothing in
            // flight installs (dropOlder at ANYTHING)
            dropOlder(internalKey, InternalVersion.ANYTHING);
            throw e;
        }
        // only what is older than the tombstone: a value written after it (another write here, committed while this
        // one ran) stays. Removing it too left a gap in which a write between the two installed its older value, held
        // stale from then on (found by Lincheck, stress)
        long applied = requireNonNull(tombstone.get(internalKey.hash())).version();
        dropOlder(internalKey, applied);
        dropOutlived(internalKey, before, applied);
    }

    // after this instance's own write of the key applied at the given version (an advance: the store applies it above
    // any version it holds for the row; a conditional write: above the version it was conditioned on, which was the
    // row's then, or with no row), the copy L1 held before the write, if L1 still holds it at a higher version:
    // the row it came from is gone (pruned, expired, evicted: no tombstone kept its version), so the copy is older than
    // the write, whatever its version says, and goes. Versions from a clock ahead by more than the store's lead (a batch
    // MongoDB applies at the proposal) stay above what the store applies afterwards to a row created anew, and the core,
    // keeping the higher version, answered the old value after its own put or invalidate (found 2026-12-14 by the
    // specification's read your writes, VISION.md "Specification"). Only that very copy: one installed while the
    // write ran is newer and stays (removing it left a gap a write in between could fill with its older value, found
    // by Lincheck for invalidate). Noted quietly (heldQuietly): a lookup through the map moves the entry in Caffeine's
    // order of access, which the parity test's policy variants showed after every put (found the same day); looked up
    // only to remove it, on that rare path
    private void dropOutlived(InternalKey<K> internalKey, @Nullable InternalValue<V> before, long applied) {
        if (before != null && InternalVersion.newer(before.version(), applied)
                && before.version() != InternalVersion.ANYTHING) {
            removeHeld(internalKey, before);
        }
    }

    @SuppressWarnings("java:S1181") // whatever fails, the keys are dropped locally before it is rethrown
    void invalidateAll(Iterable<? extends K> keys) {
        checkOpen();
        List<InternalKey<K>> internalKeys = wrapAll(keys);
        if (internalKeys.isEmpty()) {
            return;
        }
        internalKeys.forEach(this::overtakePending);
        Map<String, Write> tombstones = new LinkedHashMap<>();
        internalKeys.forEach(internalKey -> tombstones.put(internalKey.hash(),
                Write.tombstone(internalKey.hash(), clock.fresh())));
        Map<InternalKey<K>, @Nullable InternalValue<V>> before = new HashMap<>();
        internalKeys.forEach(internalKey -> before.put(internalKey, heldQuietly(internalKey)));
        try {
            advance(tombstones, false);
        } catch (RuntimeException | Error e) {
            // as for one key (invalidate): at no version known, anything held goes and nothing in flight installs
            internalKeys.forEach(internalKey -> dropOlder(internalKey, InternalVersion.ANYTHING));
            throw e;
        }
        // only what is older than each tombstone, and a copy the row outlived, as for one key (invalidate)
        internalKeys.forEach(internalKey -> {
            long applied = requireNonNull(tombstones.get(internalKey.hash())).version();
            dropOlder(internalKey, applied);
            dropOutlived(internalKey, before.get(internalKey), applied);
        });
    }

    void invalidateAll() {
        checkOpen();
        Write control = Write.value(Store.CONTROL_HASH, controlBytes(keySerializer.format()),
                controlBytes(valueSerializer.format()), clock.fresh());
        // the puts of AsyncCache made before it, as invalidate overtakes those of its key, so that none lands after the
        // control row. Holding the clear lock for their writes instead made three wait for each other on a bounded
        // store executor: the writes for this invalidateAll, it for an atomic operation, and that one's load for a
        // thread (the review, 2026-12-24)
        unsettledPuts.forEach(this::overtake);
        clearing.lockExclusive();
        // before the control row, not after it: a load checking the count before its write (writeLoaded) then sees it
        // moved unless that write is already on its way when the control row is written. A load that counted after it
        // read the source after it too, so after whatever change the caller made before calling this
        clears.incrementAndGet();
        invalidations.incrementAndGet();
        try {
            // one row, whatever the size of the cache: every row written at or before it counts as missing from now
            // on, and maintenance deletes those rows (VISION.md, "invalidateAll by the store's time,
            // hidden on read"). The atomic map operations of this instance wait for it (clearing); a load or refresh in
            // flight here finds the count of clears moved and writes nothing it read before (writeLoaded,
            // asyncReload), unless its write is already on its way, and so does another instance's once it heard of
            // it; what that one decided and wrote before hearing of it survives, as in the other distributed caches
            // (VISION.md, "Narrowing the race by the epoch")
            Map<String, Write> written = new LinkedHashMap<>(Map.of(Store.CONTROL_HASH, control));
            advance(written, false);
            // its own echo then clears nothing again (at the version the store applied it at)
            controlVersion.set(requireNonNull(written.get(Store.CONTROL_HASH)).version());
        } finally {
            // a load started before completes with an older epoch, so it is checked on its next read
            epoch.incrementAndGet();
            l1.synchronous().invalidateAll();
            clearing.unlockExclusive();
            // a seam for the tests: a write here, right after the clear, is the one the distrust below exists for
            environment.failurePoint("the clear of an invalidateAll");
            // the writes right after it: a write committed after the control row but within the store clock's
            // allowance of it can carry the same write time (a clock counting in milliseconds) or an earlier one (a
            // clock stepping back), and the store hides it like a row written before the control row, while the
            // instance that wrote or loaded it holds its value, for good (found by the property test on the mongodb
            // profile); the wait below covers only writes after this call. So the copies installed within the
            // allowance are distrusted once it has passed. A clock without allowance (monotonic) needs none of this
            Duration allowance = store.clockAllowance();
            if (!allowance.isZero() && !allowance.isNegative()) {
                distrust(allowance, KEEP_ALL);
            }
        }
        sizeAfterFullInvalidateAll();
        // a put after this call returns must be written after the control row by the store's clock, also where that is
        // a wall clock stepping back a little or counting in milliseconds: waited out here, so that no put pays for it
        // (in nanoseconds: a clock counting in microseconds allows for less than a millisecond, which is still more
        // than nothing)
        long allowance = store.clockAllowance().toNanos();
        if (allowance > 0) {
            try {
                environment.sleep(Duration.ofNanos(allowance));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // the store's time, as a mark for invalidateAllBeforeMark (VISION.md, "Refill while serving")
    Mark markStore() {
        checkOpen();
        return new Mark(this, guard.read(store::time));
    }

    void invalidateAllBeforeMark(DistributedPolicy.Mark mark) {
        requireNonNull(mark, "mark cannot be null");
        if (!(mark instanceof Mark own) || own.core() != this) {
            throw new IllegalArgumentException("the mark was taken from another cache instance");
        }
        invalidateAllBefore(own.time());
    }

    // a mark taken now, backdated by the duration: one form of the backdated write (VISION.md, "Refill while
    // serving"), and the latency between measuring and writing does not move the cut-off
    void invalidateAllOlderThan(Duration olderThan) {
        requireNonNull(olderThan, "olderThan cannot be null");
        if (olderThan.isNegative()) {
            throw new IllegalArgumentException("olderThan cannot be negative");
        }
        Mark mark = markStore();
        // no earlier than the epoch, before every write time: a duration of centuries hides every row
        Instant before = olderThan.compareTo(Duration.between(Instant.EPOCH, mark.time())) >= 0 ? Instant.EPOCH
                : mark.time().minus(olderThan);
        invalidateAllBefore(before);
    }

    // invalidateAll backdated (VISION.md, "Refill while serving"): the control row written with its cut-off one clock
    // allowance before the given time, so every row written before that counts as missing from now on and every row
    // written since stays. The allowance, so that a write sent after the mark was read is never hidden however the
    // store's clock steps within it (a refill's fill); a row written just before the mark is as current as the
    // refill. For the same reason nothing is waited for, as invalidateAll() waits for writes after it: every write
    // after this call is later than the mark. L1 is not cleared, so that the cache stays hot: the epoch moves, so
    // every copy is checked against the store before it is served again (a hidden row drops it), and the pass of a
    // gap checks them all in the background, here and, on its message, on every instance. As invalidateAll()
    // otherwise: the atomic map operations wait for the write
    private void invalidateAllBefore(Instant before) {
        checkOpen();
        Write control = Write.value(Store.CONTROL_HASH, controlBytes(keySerializer.format()),
                backdatedBytes(valueSerializer.format()), clock.fresh());
        Duration allowance = store.clockAllowance();
        Instant cutoff = allowance.isNegative() ? before : before.minus(allowance);
        clearing.lockExclusive();
        try {
            Map<String, Write> written = new LinkedHashMap<>(Map.of(Store.CONTROL_HASH, control));
            advance(written, false, writes -> store.writeControl(writes.iterator().next(), cutoff));
            // its own echo then revalidates nothing again (at the version the store applied it at); one that came
            // before this line starts a second pass, a read of the copies more and never a wrong value
            controlVersion.set(requireNonNull(written.get(Store.CONTROL_HASH)).version());
        } finally {
            // also after a failure, whose outcome may be unknown: checking every copy is always correct
            epoch.incrementAndGet();
            clearing.unlockExclusive();
            distrust(Duration.ZERO, KEEP_ALL);
        }
    }

    // a mark of the store's time (DistributedPolicy.Store#mark), of this instance only
    record Mark(InternalCore<?, ?> core, Instant time) implements DistributedPolicy.Mark {
    }

    // the key and value of the control row of invalidateAll(): valid in every format (JSON's null)
    private static byte[] controlBytes(StoreSettings.Format format) {
        return format == StoreSettings.Format.JSON ? "null".getBytes(StandardCharsets.UTF_8) : new byte[0];
    }

    // the value of a backdated control row: the kind of invalidateAll, read by the pass its message starts
    private static byte[] backdatedBytes(StoreSettings.Format format) {
        return (format == StoreSettings.Format.JSON ? "\"" + BACKDATED + "\"" : BACKDATED)
                .getBytes(StandardCharsets.UTF_8);
    }

    // whether the control row read is a full invalidateAll's: a value, not a backdated one's (the control rows of 0.8.0
    // hold an empty value, or JSON's null). A row read as expired (older than the maximum age) has no value to tell:
    // revalidated, which is correct for both, and every row such a control row hides has expired anyway
    private static boolean isFull(@Nullable Row control) {
        byte[] value = control == null ? null : control.value();
        return value != null && !new String(value, StandardCharsets.UTF_8).contains(BACKDATED);
    }

    // the store step of put and putAll (VISION.md, "Monotonic versions"): every key advances, at a
    // version larger than every one this instance has seen, so that one write is enough unless a larger version is
    // stored already (see advance). With an unknown outcome the keys are dropped from L1 (ordering rule 5). Returns
    // the write applied per hash, at the version written
    // duration: the time of these writes, instead of the store's expiry's (DistributedPolicy.VariableExpiry#put). An
    // expiry that tells creation from update decides on what each key holds (putDecided): the one documented exception
    // to a put reading nothing
    // overtaking: a write here, which overtakes the puts of AsyncCache pending for its keys; not the pending put's own
    // write, which would wait for itself. They are set aside while it runs, and dropped once it applied: one that failed
    // leaves them standing, as it changed nothing (the review, 2026-12-24: the put before it was lost too, untold). Not
    // where it may have applied after all: a pending put written then would land above the later one
    @SuppressWarnings("java:S1181") // an Error drops them, the write's outcome unknown, before it is rethrown
    private Map<String, Write> putValues(Map<InternalKey<K>, V> values, @Nullable Duration duration,
                                         boolean overtaking) {
        List<PendingPut<InternalValue<V>>> aside = new ArrayList<>(0);
        Map<String, Write> written;
        try {
            written = writeValues(values, duration, () -> {
                if (overtaking) {
                    values.keySet().forEach(internalKey -> setAside(internalKey, aside));
                }
            });
        } catch (RuntimeException e) {
            // out of the user's expiry or serializer for one key: the others of a putAll may be applied already
            endAside(aside, e instanceof StoreException failure ? !failure.isOutcomeUnknown() : values.size() == 1, e);
            throw e;
        } catch (Error e) {
            endAside(aside, false, e);
            throw e;
        }
        aside.forEach(this::drop);
        return written;
    }

    // the puts set aside by a write that failed: standing again, or dropped, of which their callers cannot be told
    private void endAside(List<PendingPut<InternalValue<V>>> aside, boolean notApplied, Throwable failure) {
        for (PendingPut<InternalValue<V>> pendingPut : aside) {
            if (notApplied && pendingPut.restore()) {
                continue;
            }
            // not where another write here has overtaken it meanwhile, whose value replaces it as any later put's does
            boolean lost = pendingPut.isLost();
            drop(pendingPut);
            if (lost) {
                asyncPutLost("A pending AsyncCache.put was dropped because a later put of its key failed (its caller "
                        + "cannot be told", failure.getMessage());
            }
        }
    }

    // setAside: run right before the values are written or, where the store's expiry decides on what each key holds,
    // before that is read
    @SuppressWarnings("java:S1181") // an Error leaves the keys dropped locally before it is rethrown
    private Map<String, Write> writeValues(Map<InternalKey<K>, V> values, @Nullable Duration duration,
                                           Runnable setAside) {
        if (expiryDecides && duration == null) {
            setAside.run();
            try {
                // counted as conditional writes (putDecided), not as puts, which are the unconditional ones
                return putDecided(values);
            } catch (StoreException e) {
                if (e.isOutcomeUnknown()) {
                    // as below
                    values.keySet().forEach(internalKey -> dropOlder(internalKey, InternalVersion.ANYTHING));
                }
                throw e;
            } catch (Error e) {
                // as below
                values.keySet().forEach(internalKey -> dropOlder(internalKey, InternalVersion.ANYTHING));
                throw e;
            }
        }
        Map<String, Write> writes = new LinkedHashMap<>();
        values.forEach((internalKey, value) -> {
            forgetAbsence(internalKey.hash());
            Write write = duration == null ? createdWrite(internalKey, value, clock.fresh())
                    : Write.value(internalKey.hash(), keySerializer.serialize(internalKey.key()),
                    valueSerializer.serialize(value), clock.fresh()).expiring(storeDuration(duration));
            writes.put(internalKey.hash(), write);
        });
        setAside.run();
        try {
            advance(writes, true);
            stats.add(Counter.PUT, writes.size());
        } catch (StoreException e) {
            if (e.isOutcomeUnknown()) {
                // at no version known: anything held goes, and nothing in flight installs (see invalidate)
                values.keySet().forEach(internalKey -> dropOlder(internalKey, InternalVersion.ANYTHING));
            }
            throw e;
        } catch (Error e) {
            // an Error (the heap full for a moment) after the write may have been sent: its outcome unknown, as
            // invalidate takes it. Kept, the old copy stayed trusted where the write had landed (the fresh audit,
            // 2026-12-23)
            values.keySet().forEach(internalKey -> dropOlder(internalKey, InternalVersion.ANYTHING));
            throw e;
        }
        return writes;
    }

    // put and putAll under a store's expiry that tells creation from update (VISION.md, "Maximum age per entry", which
    // operations read first): each key decided on what it holds, a trusted copy held here as it is (one round trip, as
    // a put without it), a miss read here recently as a creation (misses, one too), the others read first in one batch
    // (two), then written in one batch, each conditional on the version decided on. A write refused meets a write
    // elsewhere not heard of yet: read and decided again, the expiry asked again, as for the atomic methods. An
    // invalidateAll elsewhere not heard of yet leaves a trusted copy deciding "update" where after the cut-off it is a
    // creation: the row gets the copy's remaining time, the value right, the race accepted for updates in flight. With
    // an unknown outcome the keys are dropped from L1 by the caller
    private Map<String, Write> putDecided(Map<InternalKey<K>, V> values) {
        Map<String, Write> applied = new LinkedHashMap<>();
        values.keySet().forEach(internalKey -> forgetAbsence(internalKey.hash()));
        try {
            decideAndPut(values, applied);
        } catch (StoreException e) {
            // a later attempt failing after an earlier one applied keys: applied in part (see advance)
            throw applied.isEmpty() ? e : e.afterPartlyApplied();
        }
        return applied;
    }

    // the attempts of putDecided, each key's write applied put into applied
    private void decideAndPut(Map<InternalKey<K>, V> values, Map<String, Write> applied) {
        Map<InternalKey<K>, V> undecided = new LinkedHashMap<>(values);
        for (int attempt = 1; !undecided.isEmpty(); attempt++) {
            if (attempt > ADVANCE_ATTEMPTS) {
                throw new StoreException("A write was refused " + ADVANCE_ATTEMPTS + " times, each time by a write "
                        + "of the key made concurrently; it can be tried again", null, false, true);
            }
            Map<InternalKey<K>, Current<V>> decidedOn = new LinkedHashMap<>();
            List<String> toRead = new ArrayList<>();
            int readEpoch = epoch.get();
            // a trusted copy on the first attempt only: a refusal means it is behind the store (a write elsewhere not
            // heard of yet, or never with DistributionMode.NONE), so deciding on it again would be refused again
            boolean first = attempt == 1;
            undecided.keySet().forEach(internalKey -> {
                InternalValue<V> held = first && heldTimeTrusted ? completedValue(peek(internalKey)) : null;
                // a miss read here recently (misses): no value at its version, a creation conditional on it
                Long missed = first && misses != null ? misses.asMap().remove(internalKey.hash()) : null;
                if (held != null && isTrusted(internalKey, held)) {
                    decidedOn.put(internalKey, Current.held(held, readEpoch));
                } else if (missed != null) {
                    decidedOn.put(internalKey, new Current<>(null, missed, readEpoch));
                } else {
                    toRead.add(internalKey.hash());
                }
            });
            if (!toRead.isEmpty()) {
                stats.add(Counter.EXPIRY_READ, toRead.size());
                long sentAt = currentTime();
                Map<String, Row> rows = readRows(toRead);
                undecided.keySet().stream().filter(internalKey -> !decidedOn.containsKey(internalKey))
                        .forEach(internalKey -> decidedOn.put(internalKey, asCurrent(rows.get(internalKey.hash()),
                                readEpoch, sentAt)));
            }
            Map<String, Write> writes = new LinkedHashMap<>();
            for (Map.Entry<InternalKey<K>, Current<V>> decided : decidedOn.entrySet()) {
                InternalKey<K> internalKey = decided.getKey();
                Current<V> current = decided.getValue();
                long version = current.version() == 0 ? clock.fresh() : clock.next(current.version());
                Write write = valueWrite(internalKey, requireNonNull(undecided.get(internalKey)), version,
                        remaining(current));
                writes.put(internalKey.hash(), current.version() == 0 ? write.ifMissing()
                        : write.ifVersion(current.version()));
            }
            WriteResult result = guard.put(() -> store.write(writes.values()));
            stats.add(Counter.CONDITIONAL_WRITE, writes.size());
            Map<InternalKey<K>, V> refused = new LinkedHashMap<>();
            undecided.forEach((internalKey, value) -> {
                Write write = requireNonNull(writes.get(internalKey.hash()));
                if (result.isRefused(write)) {
                    refused.put(internalKey, value);
                } else {
                    long version = result.version(write);
                    if (version != write.version()) {
                        clock.observe(version);
                    }
                    applied.put(internalKey.hash(), write.at(version));
                }
            });
            stats.add(Counter.CONFLICT, refused.size());
            undecided = refused;
        }
    }

    // what a write decides on from a row read (read, without the maximum age for the store only, which a store's
    // expiry per entry never goes with): none, or the row's value or its absence at its version
    private Current<V> asCurrent(@Nullable Row row, int readEpoch, long sentAt) {
        if (row == null) {
            return new Current<>(null, 0, readEpoch);
        }
        return new Current<>(valueOf(row), row.version(), readEpoch, false, row.age(), row.expiresAfter(), null, sentAt,
                row.state() == State.EXPIRED);
    }

    /**
     * Writes that advance (puts, tombstones, the control row), until each is applied: a refusal means the store holds
     * a version at least as large already, written by a writer whose clock is ahead or that raced this one. The row is
     * read (which moves the clock past its version), and the write proposed again, above; a row at exactly the
     * write's version is the write itself, applied by an attempt whose answer was lost. Each refusal is another
     * writer's progress, so it ends; bounded anyway, as a store failure. Replaces each write in the map by the one
     * applied.
     *
     * @param put whether through the guard as a put (not retried with an unknown outcome) or as a write
     */
    private void advance(Map<String, Write> writes, boolean put) {
        advance(writes, put, store::write);
    }

    // through the given store call: write, or writeControl. The key and the value are nullable arrays
    // (byte @Nullable []), which Sonar does not read
    @SuppressWarnings("java:S4449")
    private void advance(Map<String, Write> writes, boolean put, Function<Collection<Write>, WriteResult> writing) {
        Collection<Write> remaining = new ArrayList<>(writes.values());
        // whether an attempt applied a write: a later one failing leaves the call applied in part, its outcome unknown,
        // so that the caller drops the keys (taken as not applied, a put without distribution kept its old copy)
        boolean appliedAny = false;
        for (int attempt = 1; !remaining.isEmpty(); attempt++) {
            if (attempt > ADVANCE_ATTEMPTS) {
                StoreException exhausted = new StoreException("A write was refused " + ADVANCE_ATTEMPTS + " times, "
                        + "each time by a newer version of the key written concurrently; it can be tried again", null,
                        false, true);
                throw appliedAny ? exhausted.afterPartlyApplied() : exhausted;
            }
            Collection<Write> attempted = remaining;
            WriteResult result;
            try {
                result = put ? guard.put(() -> writing.apply(attempted)) : guard.write(() -> writing.apply(attempted));
            } catch (StoreException e) {
                throw appliedAny ? e.afterPartlyApplied() : e;
            }
            // applied at the version the store reports: its own, where it assigns one (VISION.md, "Versions applied as
            // well as each store can"). Seen like a version read: an assigning store puts it above a row written ahead,
            // which this clock would otherwise learn only from its own write's message, after the write returned, and
            // without a feed (distribution mode NONE) never
            for (Write write : attempted) {
                if (!result.isRefused(write) && result.version(write) != write.version()) {
                    clock.observe(result.version(write));
                    writes.put(write.hash(), write.at(result.version(write)));
                }
            }
            Set<String> refused = result.refused();
            if (refused.isEmpty()) {
                return;
            }
            appliedAny |= refused.size() < attempted.size();
            stats.add(Counter.VERSION_REFUSAL, refused.size());
            Map<String, Row> rows;
            try {
                rows = readRows(refused);
            } catch (StoreException e) {
                throw appliedAny ? e.afterPartlyApplied() : e;
            }
            List<Write> again = new ArrayList<>();
            for (String hash : refused) {
                Write write = requireNonNull(writes.get(hash));
                Row row = rows.get(hash);
                if (row != null && row.version() == write.version()
                        && (row.state() == State.TOMBSTONE) == write.isTombstone()
                        && Arrays.equals(row.value(), write.value())) {
                    // this write landed after all (its first attempt, its outcome unknown, was retried). The content
                    // decides, not the version alone: two instances can propose the same version (the same
                    // millisecond and counter, and node bits drawn alike, one pair in 1,024), the second refused as
                    // not larger; taken by the version alone, its put was lost (found by Lincheck with two instances).
                    // The same content at the same version is the same state, whoever wrote it
                    continue;
                }
                // above the row read, in the millisecond after it (see InternalVersion#beyond), also where it lies too
                // far ahead for the clock to follow it
                Write above = write.at(row == null ? clock.fresh() : clock.beyond(row.version()));
                writes.put(hash, above);
                again.add(above);
            }
            remaining = again;
        }
    }

    // puts the value into L1 unless L1 holds a completed value at least as new (ordering rule 3), or a put of AsyncCache
    // still to write. That one's value may turn out the older of the two where its write was on its way already: the
    // key's minimum tells when it is released
    private void commit(InternalKey<K> internalKey, InternalValue<V> value) {
        applied(internalKey, value.version());
        install(internalKey, value, true, true);
    }

    // a value of this instance's own is in the store at the version: told to the operations in flight, as a message
    // tells it, and no absence is remembered any more. A load that read the store before the write remembered one after
    // the write had begun, and without distribution nothing corrected it (the audit's second round, 2026-12-25)
    private void applied(InternalKey<K> internalKey, long version) {
        reservations.computeIfPresent(internalKey.hash(), (hash, reservation) -> reservation.raised(version));
        forgetAbsence(internalKey.hash());
    }

    // a put of AsyncCache that no operation here has superseded: written once its future completed, whatever is written
    // meanwhile, and above it (writePending)
    private static boolean isStanding(@Nullable CompletableFuture<?> held) {
        return held instanceof PendingPut<?> pendingPut && !pendingPut.isDone() && pendingPut.stands();
    }

    // a put of AsyncCache whose write is done, its future not yet, at a version older than the given one: the write or
    // removal here that has this version waited for that write only (overtake), so it came after it, and the future
    // goes as a finished copy would. Kept as one still to write, a read right after an invalidate or a put answered the
    // value from before it, where the put's thread was held up in between (found 2026-12-28)
    private static boolean isLandedBelow(@Nullable CompletableFuture<?> held, long version) {
        return held instanceof PendingPut<?> pendingPut && pendingPut.landedAt != PendingPut.NOT_LANDED
                && !InternalVersion.atLeast(pendingPut.landedAt, version);
    }

    // single key: the owner of the load runs it in its own thread, outside Caffeine's lock

    // a future of L1 completes with null where nothing was found (see joinHeld)
    @SuppressWarnings({"unchecked", "java:S2589", "java:S2583"})
    private @Nullable InternalValue<V> getOrLoad(InternalKey<K> internalKey,
                                                 @Nullable SingleLoader<K, V> singleLoader) {
        @Nullable CompletableFuture<InternalValue<V>>[] owned = new CompletableFuture[1];
        CompletableFuture<InternalValue<V>> future = l1.get(internalKey, (key, executor) -> {
            CompletableFuture<InternalValue<V>> created = new CompletableFuture<>();
            owned[0] = created;
            return created;
        });
        CompletableFuture<InternalValue<V>> created = owned[0];
        if (created == null) {
            if (!future.isDone()) {
                // the load waited on is this thread's own, as loadOwners tells: its loader requests its own key
                if (new Owner(Thread.currentThread(), false).equals(loadOwners.get(internalKey))) {
                    throw new IllegalStateException("Recursive load of " + internalKey);
                }
                hasten(future, true);
                InternalValue<V> awaited = awaitLoad(internalKey, future, singleLoader);
                return awaited == null && isWriteFailed(future) ? getOrLoad(internalKey, singleLoader) : awaited;
            }
            InternalValue<V> value = joinHeld(future);
            if (value == null) {
                // a load that found nothing, still held until Caffeine's callback removes it (see getOrLoadAsync)
                l1.asMap().remove(internalKey, future);
                return getOrLoad(internalKey, singleLoader);
            }
            InternalValue<V> confirmed = confirmOrDrop(internalKey, future);
            return confirmed != null ? confirmed : getOrLoad(internalKey, singleLoader);
        }
        // every step inline: the load has completed when runLoad returns
        Owner current = new Owner(Thread.currentThread(), false);
        loadOwners.put(internalKey, current);
        try {
            runLoad(internalKey, created, singleLoader == null ? null : inline(singleLoader), INLINE);
        } finally {
            loadOwners.remove(internalKey, current);
        }
        return joinHeld(future);
    }

    // waits for another thread's load of the key, unless that load (through what its owner waits for, and so on)
    // waits for this thread: waiting would then close a cycle and hang every thread in it, so the source is asked
    // here instead, and the answer neither held nor written: the owner's load holds and writes its own (the store has
    // no value, or the owner's load would not be waiting)
    private @Nullable InternalValue<V> awaitLoad(InternalKey<K> internalKey, CompletableFuture<InternalValue<V>> future,
                                                 @Nullable SingleLoader<K, V> singleLoader) {
        Thread current = Thread.currentThread();
        waitingFor.put(current, List.of(internalKey));
        try {
            if (closesCycle(internalKey, current)) {
                V value = singleLoader == null ? null
                        : join(call(() -> inline(singleLoader).load(internalKey.key())));
                return value == null ? null : new InternalValue<>(value, InternalVersion.UNCONFIRMED, UNCONFIRMED);
            }
            return joinHeld(future);
        } finally {
            waitingFor.remove(current);
        }
    }

    // the thread running a synchronous load, of one key or of several
    private record Owner(Thread thread, boolean bulk) {
    }

    // whether the owners of the loads waited for, followed from the key, lead back to the given thread
    private boolean closesCycle(InternalKey<K> internalKey, Thread current) {
        Set<InternalKey<K>> followed = new HashSet<>();
        Deque<InternalKey<K>> toFollow = new ArrayDeque<>(List.of(internalKey));
        while (!toFollow.isEmpty()) {
            InternalKey<K> key = toFollow.remove();
            Owner owner = followed.add(key) ? loadOwners.get(key) : null;
            if (owner != null) {
                if (owner.thread().equals(current)) {
                    return true;
                }
                toFollow.addAll(waitingFor.getOrDefault(owner.thread(), List.of()));
            }
        }
        return false;
    }

    // the owner's part of a load: its steps in the caller's thread for the synchronous caches (INLINE), on the store
    // executor for the asynchronous ones
    // the callback completing the owned future is attached for its effect; whether L1 still holds that very future;
    // whatever fails, the reservation is released before it is rethrown
    @SuppressWarnings({"FutureReturnValueIgnored", "ReferenceEquality", "java:S1181"})
    private void runLoad(InternalKey<K> internalKey, CompletableFuture<InternalValue<V>> owned,
                         @Nullable AsyncSingleLoader<K, V> singleLoader, Executor steps) {
        // reserved until the owned future completed and its value is held: a message meanwhile raises the minimum it
        // must reach, checked at the release
        reserve(internalKey);
        CompletableFuture<LoadResult<V>> result;
        try {
            result = load(internalKey, singleLoader, owned, steps);
        } catch (RuntimeException | Error e) {
            // the owned future fails too, and goes: left pending in L1, every later read of the key waited on it for
            // good (the fresh audit, 2026-12-23; only an Error in the steps before the first hop gets here, as the
            // steps fail their future instead of throwing)
            owned.completeExceptionally(e);
            l1.asMap().remove(internalKey, owned);
            release(internalKey);
            throw e;
        }
        result.whenComplete((loaded, failure) -> {
            try {
                completeLoad(internalKey, owned, loaded, failure);
            } finally {
                release(internalKey);
            }
        });
    }

    // the owner completes its future in L1 with what the load found
    @SuppressWarnings("ReferenceEquality") // whether L1 still holds this very future
    private void completeLoad(InternalKey<K> internalKey, CompletableFuture<InternalValue<V>> owned,
                              @Nullable LoadResult<V> result, @Nullable Throwable failure) {
        if (failure != null) {
            owned.completeExceptionally(cause(failure));
            return;
        }
        LoadResult<V> loaded = requireNonNull(result);
        if (loaded.value == null) {
            completeAbsent(owned);
        } else {
            owned.complete(loaded.value.bind(internalKey));
        }
        if (!loaded.cacheable) {
            l1.asMap().remove(internalKey, owned);
        } else if (loaded.value != null && peek(internalKey) != owned) {
            // replaced while in flight (a write's commit replaces a load): the loaded value may be the newer one, read
            // from the store after that write's; held under the version rule, a removal kept
            install(internalKey, loaded.value, false, false);
        }
        if (loaded.cacheable && loaded.value != null && needsRefresh(loaded.age)) {
            refreshLater(internalKey);
        }
    }

    // asynchronous reads: a trusted hit or a load in flight is answered with L1's future at once; a miss loads with
    // its store steps on the store executor and waits for the user's future without holding a thread; an untrusted
    // value is checked on the store executor

    CompletableFuture<@Nullable V> getAsync(K key, @Nullable AsyncSingleLoader<K, V> singleLoader) {
        return unwrap(getOrLoadAsync(wrap(key), singleLoader));
    }

    // AsyncCache.getIfPresent: a held future at once, otherwise the synchronous path on the store executor
    CompletableFuture<@Nullable V> getIfPresentAsync(K key) {
        InternalKey<K> internalKey = wrap(key);
        // counted as getIfPresent counts (see there): once, a hit where the held future answers, else by the read
        CompletableFuture<InternalValue<V>> held = l1.asMap().get(internalKey);
        if (held != null) {
            if (!held.isDone()) {
                countHit(true);
                return unwrap(held);
            }
            InternalValue<V> value = held.isCompletedExceptionally() ? null : held.join();
            // checked also while the guard is open, as its probe (see confirmOrDrop)
            if (value != null && isTrusted(internalKey, value)) {
                countHit(true);
                return unwrap(held);
            }
            if (value != null) {
                return supply(() -> {
                    InternalValue<V> confirmed = confirmOrDrop(internalKey, held);
                    if (confirmed != null) {
                        countHit(true);
                        return confirmed.value();
                    }
                    return readThrough(List.of(internalKey)).get(internalKey);
                });
            }
        }
        return supply(() -> readThrough(List.of(internalKey)).get(internalKey));
    }

    CompletableFuture<@Nullable V> getAsync(K key) {
        return getAsync(key, requireNonNull(asyncLoader, "not an asynchronous loading cache"));
    }

    // a future of L1 completes with null where nothing was found (see joinHeld)
    @SuppressWarnings({"unchecked", "java:S2589", "java:S2583", "ConstantValue"})
    private CompletableFuture<InternalValue<V>> getOrLoadAsync(InternalKey<K> internalKey,
                                                               @Nullable AsyncSingleLoader<K, V> singleLoader) {
        @Nullable CompletableFuture<InternalValue<V>>[] owned = new CompletableFuture[1];
        CompletableFuture<InternalValue<V>> future = l1.get(internalKey, (key, executor) -> {
            CompletableFuture<InternalValue<V>> created = new CompletableFuture<>();
            owned[0] = created;
            return created;
        });
        CompletableFuture<InternalValue<V>> created = owned[0];
        if (created != null) {
            runLoad(internalKey, created, singleLoader, storeHop);
            return future;
        }
        if (!future.isDone() && future instanceof PendingPut) {
            hasten(future, false);
            return future.thenCompose(written -> written == null && isWriteFailed(future)
                    ? getOrLoadAsync(internalKey, singleLoader) : future);
        }
        if (!future.isDone() || future.isCompletedExceptionally()) {
            return future;
        }
        InternalValue<V> value = completedValue(future);
        if (value == null) {
            // a load that found nothing, still held: Caffeine removes its future only after it completed, in a
            // callback on the completing thread, so a read in between would take it for an answer and skip the store.
            // Gone already for Caffeine, as for every other path, so removed here and loaded anew
            l1.asMap().remove(internalKey, future);
            return getOrLoadAsync(internalKey, singleLoader);
        }
        // checked also while the guard is open, as its probe (see confirmOrDrop)
        if (isTrusted(internalKey, value)) {
            return future;
        }
        return this.<@Nullable InternalValue<V>>supply(() -> confirmOrDrop(internalKey, future))
                .thenCompose(confirmed -> confirmed != null ? completedWith(confirmed)
                        : getOrLoadAsync(internalKey, singleLoader));
    }

    static <V> CompletableFuture<@Nullable V> unwrap(CompletableFuture<InternalValue<V>> future) {
        return future.thenApply(InternalValue::valueOrNull);
    }

    CompletableFuture<Map<K, V>> getAllAsync(Iterable<? extends K> keys) {
        return getAllAsync(keys, requireNonNull(asyncBulkLoader, "not an asynchronous loading cache"));
    }

    /**
     * {@code AsyncCache.getAll}: answered at once if every key is held, completed and trusted; otherwise untrusted
     * held values are checked on the store executor, keys in flight are waited for without a thread (Caffeine's
     * {@code getAll}), and the rest are loaded in bulk like single keys. Without a bulk loader, only what is present
     * is returned.
     */
    CompletableFuture<Map<K, V>> getAllAsync(Iterable<? extends K> keys, @Nullable AsyncBulkLoader<K, V> bulkLoader) {
        checkOpen();
        List<InternalKey<K>> requested = wrapAll(keys);
        Map<K, V> present = new LinkedHashMap<>();
        boolean untrusted = false;
        boolean complete = true;
        for (InternalKey<K> internalKey : requested) {
            CompletableFuture<InternalValue<V>> held = l1.asMap().get(internalKey);
            InternalValue<V> value = held == null || !held.isDone() || held.isCompletedExceptionally() ? null
                    : held.join();
            if (value == null) {
                complete = false;
            } else if (!isTrusted(internalKey, value)) {
                untrusted = true;
                complete = false;
            } else {
                present.put(internalKey.key(), value.value());
            }
        }
        if (complete) {
            caffeineStats.recordHits(present.size()); // not through Caffeine, which counts each key held as a hit
            return CompletableFuture.completedFuture(present);
        }
        if (bulkLoader == null) {
            List<K> userKeys = requested.stream().map(InternalKey::key).toList();
            return supply(() -> getAllPresent(userKeys));
        }
        CompletableFuture<@Nullable Void> checked = untrusted
                ? this.<@Nullable Void>supply(() -> {
                    confirmOrDropAll(requested);
                    return null;
                })
                : CompletableFuture.completedFuture(null);
        return checked.thenCompose(ignored -> {
            Map<InternalKey<K>, CompletableFuture<?>> puts = putsWaitedFor(requested, false);
            CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> all =
                    getAllOrLoad(requested, bulkLoader, storeHop);
            return puts.isEmpty() ? all : all.thenCompose(values -> {
                List<InternalKey<K>> toLoad = notWritten(puts, values);
                if (toLoad.isEmpty()) {
                    return CompletableFuture.completedFuture(values);
                }
                return getAllOrLoad(toLoad, bulkLoader, storeHop).thenApply(loaded -> {
                    Map<InternalKey<K>, InternalValue<V>> merged = new HashMap<>(values);
                    merged.putAll(loaded);
                    return merged;
                });
            });
        }).thenApply(values -> {
            Map<K, V> result = new LinkedHashMap<>();
            for (InternalKey<K> internalKey : requested) {
                InternalValue<V> value = values.get(internalKey);
                if (value != null) {
                    result.put(internalKey.key(), value.value());
                }
            }
            return result;
        });
    }

    /**
     * {@code AsyncCache.put(key, future)}: the future is held at once (readers wait on it, messages treat it as a
     * load in flight); when it completes, the value is written to L2 unconditionally and the held future completes
     * with its version. A failed future or {@code null} is removed, as in Caffeine, where the put has replaced the
     * previous value at once: so it writes a tombstone, and the previous value is gone everywhere. Two puts whose
     * futures complete in reverse order keep the later put, as in Caffeine: a put removed or replaced here while its
     * future is pending writes nothing once it completes. Across instances the store's order decides.
     */
    void putAsync(K key, CompletableFuture<? extends @Nullable V> valueFuture) {
        putAsync(key, valueFuture, false, null);
    }

    // putIfAbsent and replace of AsyncCache's map, given a future not completed: decided at once and held as put holds
    // it, as Caffeine does. Waited for, a caller completing it only after the call returned (the way to load a key
    // once) waited for itself for good. The value is written once the future completed, where what was decided on
    // still stands: a write or removal that came in between, here or elsewhere, stays, and this one gives way (the
    // audit's second round, 2026-12-25)

    // what putIfAbsentAsync found instead of an absence: the store's value, or null where something is held here, for
    // the caller to look at
    record Present<V>(@Nullable V value) {
    }

    // null: held, to be written. Otherwise nothing was put. Decided on what the store has, as replace is: decided on
    // the local copies alone, there was nothing to tell a removal elsewhere by, and the value came back after it (the
    // review, 2026-12-30)
    @Nullable Present<V> putIfAbsentAsync(K key, CompletableFuture<? extends @Nullable V> valueFuture) {
        InternalKey<K> internalKey = wrap(key);
        requireNonNull(valueFuture, "valueFuture cannot be null");
        CompletableFuture<InternalValue<V>> held = peek(internalKey);
        if (held != null && (!held.isDone() || completedValue(held) != null)) {
            return new Present<>(null);
        }
        int decidedInvalidations = invalidations.get();
        Current<V> decidedOn;
        // reserved before the read, as any read whose value is held: a removal told meanwhile keeps it out
        reserve(internalKey);
        try {
            decidedOn = read(internalKey);
            if (decidedOn.value() != null) {
                forgetAbsence(internalKey.hash());
                catchUp(internalKey, decidedOn);
                return new Present<>(decidedOn.value());
            }
        } finally {
            release(internalKey);
        }
        boolean put = putAsync(key, valueFuture, true, current -> invalidations.get() == decidedInvalidations
                && current.value() == null
                // a row the store let go of (expired, or cleaned up since) is no removal
                && (current.version() == decidedOn.version() || current.version() == 0 || current.expired()));
        return put ? null : new Present<>(null);
    }

    // the value replaced, or null where there was none, or not the expected one (null: any)
    @SuppressWarnings("FutureReturnValueIgnored") // its future is done, so that the wait for it is not in vain
    @Nullable V replaceAsync(K key, CompletableFuture<? extends @Nullable V> valueFuture, @Nullable V expected) {
        InternalKey<K> internalKey = wrap(key);
        PendingPut<InternalValue<V>> pendingPut = pendingPuts.get(internalKey);
        if (pendingPut != null && pendingPut.source.isDone()) {
            landPending(internalKey); // its value is the one to replace
        }
        int decidedInvalidations = invalidations.get();
        Current<V> decidedOn = heldOrRead(internalKey);
        V replaced = decidedOn.value();
        if (replaced == null || (expected != null && !expected.equals(replaced))) {
            return null;
        }
        putAsync(key, valueFuture, false, current -> invalidations.get() == decidedInvalidations
                // with the maximum age for the store only, a row the store let go of is no removal (read)
                && (current.version() == decidedOn.version() ? current.value() != null || maximumAgeForStoreOnly
                : maximumAgeForStoreOnly && current.version() == 0));
        return replaced;
    }

    // onlyIfNotHeld: false is returned, and nothing done, where L1 holds something. stands: whether the value may be
    // written, asked with what the store has once the future completed; null: it is written whatever that is
    // the identical instance is the point (see below); the callback writing the value is attached for its effect
    @SuppressWarnings({"ReferenceEquality", "FutureReturnValueIgnored"})
    private boolean putAsync(K key, CompletableFuture<? extends @Nullable V> valueFuture, boolean onlyIfNotHeld,
                             @Nullable Predicate<Current<V>> stands) {
        InternalKey<K> internalKey = wrap(key);
        requireNonNull(valueFuture, "valueFuture cannot be null");
        PendingPut<InternalValue<V>> owned = new PendingPut<>(valueFuture);
        // Caffeine counts no load for a future completed when put, but the held one is completed later
        boolean completedWhenPut = completedValue(valueFuture) != null;
        CompletableFuture<InternalValue<V>> previous = peek(internalKey);
        InternalValue<V> replaced = completedWhenPut && previous != null && previous.isDone()
                && !previous.isCompletedExceptionally() ? previous.join() : null;
        if (replaced != null && replaced.value() == valueFuture.join()) {
            // Caffeine reports no replacement of a completed future by one completed with the identical instance
            replaced.replacementSilent(true);
        }
        // Caffeine updates the entry a completed future replaces at once, its Expiry told the time it had left; the held
        // future completes later, which Caffeine would take for a create (InternalValue#updating). Read quietly
        long updatedFrom = replaced == null ? -1 : l1.synchronous().policy().expireVariably()
                .map(variable -> variable.getExpiresAfter(internalKey, TimeUnit.NANOSECONDS).orElse(-1))
                .orElse(-1L);
        // not reserved while the future is pending, so that a future never completed holds no reservation: a write or
        // removal here meanwhile overtakes it (overtakePending), a message leaves it (PendingPut, see apply). Reserved
        // for the store work once it completed, released whatever happens
        Runnable work = () -> writePending(internalKey, owned, valueFuture, completedWhenPut, updatedFrom,
                stands);
        owned.work = work;
        unsettledPuts.add(owned);
        // as l1.put, with the future it replaced: a put of the key made before, which writes nothing from now on, or
        // whose write, on its way, this one's waits for
        CompletableFuture<InternalValue<V>> followed = onlyIfNotHeld ? l1.asMap().putIfAbsent(internalKey, owned)
                : l1.asMap().put(internalKey, owned);
        if (onlyIfNotHeld && followed != null) {
            unsettledPuts.remove(owned);
            if (followed.isDone() && completedValue(followed) == null) {
                l1.asMap().remove(internalKey, followed); // found nothing, and is about to go
            }
            return false;
        }
        owned.follow(followed);
        owned.replaced = completedWhenPut ? null : completedValue(followed);
        if (followed instanceof PendingPut<InternalValue<V>> before && !before.stands()) {
            // else kept until its future completes, if ever (the audit's second round, 2026-12-25)
            unsettledPuts.remove(before);
        }
        // after L1, as what finds it here (landPending) may write it at once. Of two puts registering in the other
        // order than L1 took them, the one L1 took last stays: the other is dropped by then
        pendingPuts.merge(internalKey, owned, (registered, late) -> late.stands() ? late : registered);
        owned.whenComplete((value, failure) -> pendingPuts.remove(internalKey, owned));
        valueFuture.whenComplete((value, failure) -> onStoreExecutor(work));
        return true;
    }

    // the store work of a put of AsyncCache whose future completed: on the store executor, or in the thread of an
    // atomic method that needs its outcome (landPending), whichever claims it first. Its future in L1 completes last,
    // once nothing waits for this write any more: the user's stages on it run in this thread, and one writing the same
    // key waited for the write it ran in, for good (the review, 2026-12-24)
    @SuppressWarnings({"ReferenceEquality", // the very future L1 holds
            "java:S1181"}) // an error fails the held future too
    private void writePending(InternalKey<K> internalKey, PendingPut<InternalValue<V>> owned,
                              CompletableFuture<? extends @Nullable V> valueFuture, boolean completedWhenPut,
                              long updatedFrom, @Nullable Predicate<Current<V>> stands) {
        Throwable failure = valueFuture.isCompletedExceptionally() ? failureOf(valueFuture) : null;
        V value = failure == null ? valueFuture.join() : null;
        // the wait comes before the claim, so that a put waiting for the write of an earlier one is still replaced by the
        // next put, which then waits for that same write. The other way round, puts of one key made faster than the store
        // writes were all written in turn, and each held a store thread until then: 158 in the timing of 2026-12-25
        owned.awaitTurn();
        // decided by what has superseded the put, not by whether L1 still holds it: taken out of L1 by something it came
        // after (an atomic method that did not see it), it was lost with nobody told
        boolean claimed = false;
        while (!claimed) {
            if (owned.claim()) {
                claimed = true;
            } else if (owned.skip()) {
                break;
            } else if (owned.isTaken()) {
                return; // written or skipped by another thread, which completes the future
            }
            // else set aside by a write here that failed since (restore): looked at again
        }
        Runnable completion;
        reserve(internalKey);
        try {
            if (!claimed) {
                // removed or replaced here while its future was pending (an invalidate, an invalidateAll, a later put):
                // in Caffeine the future completing installs nothing then, and a reader that took the future before
                // gets its value. Written anyway, the value came back after the removal, here and everywhere (the audit
                // by bug class, 2026-12-14, candidate A). A removal under way when the future completed has overtaken it
                // already (overtakePending): L1 still holds the future until the removal's write applied, which the
                // put's write, made then, came after (the fresh audit, 2026-12-23)
                // Not held here any more, where the later put failed: the store did not take it
                completion = () -> {
                    l1.asMap().remove(internalKey, owned);
                    completePending(owned, value == null ? null
                            : new InternalValue<>(value, InternalVersion.UNCONFIRMED, UNCONFIRMED).bind(internalKey),
                            failure, completedWhenPut);
                };
            } else {
                completion = landed(internalKey, owned, value, failure, completedWhenPut, updatedFrom, stands);
            }
        } catch (RuntimeException | Error e) {
            completion = () -> owned.completeExceptionally(e);
        } finally {
            unsettledPuts.remove(owned);
            owned.settle();
        }
        try {
            // a seam for the tests: a write here that waited for this one goes on from the settling above, before the
            // future completes (isLandedBelow)
            environment.failurePoint("a put's write done, its future not");
            completion.run();
        } catch (Error e) {
            owned.completeExceptionally(e); // else every reader of the key waited on it for good
            throw e;
        } finally {
            release(internalKey);
        }
    }

    // the write of a put of AsyncCache that claimed it, and how its future completes then
    private Runnable landed(InternalKey<K> internalKey, PendingPut<InternalValue<V>> owned, @Nullable V value,
                            @Nullable Throwable failure, boolean completedWhenPut, long updatedFrom,
                            @Nullable Predicate<Current<V>> stands) {
        int writeEpoch = epoch.get();
        try {
            if (value == null) {
                Write removed;
                if (stands == null) {
                    Map<String, Write> removal = new LinkedHashMap<>(Map.of(internalKey.hash(),
                            Write.tombstone(internalKey.hash(), clock.fresh())));
                    advance(removal, false);
                    removed = requireNonNull(removal.get(internalKey.hash()));
                } else {
                    removed = writeWhereStanding(internalKey, null, stands);
                }
                if (removed != null) {
                    // as invalidate's: a read begun before it must not hold what it read
                    dropOlder(internalKey, removed.version());
                    owned.landedAt = removed.version();
                }
                return () -> completePending(owned, null, failure, completedWhenPut);
            }
            long sentAt = currentTime();
            Write written = stands != null ? writeWhereStanding(internalKey, value, stands)
                    : requireNonNull(putValues(Map.of(internalKey, value), null, false).get(internalKey.hash()));
            if (written == null) {
                // it gives way to what came in between, which is read from the store by the next read here
                return () -> {
                    l1.asMap().remove(internalKey, owned);
                    completePending(owned, new InternalValue<>(value, InternalVersion.UNCONFIRMED, UNCONFIRMED)
                            .bind(internalKey), null, completedWhenPut);
                };
            }
            InternalValue<V> landed = InternalValue.written(value, written.version(), writeEpoch, written, sentAt)
                    .updating(updatedFrom).bind(internalKey);
            applied(internalKey, written.version());
            owned.landedAt = written.version();
            return () -> {
                completePending(owned, landed, null, completedWhenPut);
                if (completedValue(peek(internalKey)) != landed) {
                    // replaced or cleared in L1 meanwhile: held under the version rule, as a load is (completeLoad)
                    install(internalKey, landed, true, false);
                }
            };
        } catch (StoreException e) {
            // a write that failed, which the caller of put cannot be told: the key is absent here, as on the other
            // instances (or as written, if the outcome is unknown: read from the store), so that readers waiting on it
            // do not fail for a write, but load. A removal that failed: the previous value may survive elsewhere, and
            // here once the store is read again
            asyncWriteLost(e);
            return () -> {
                owned.writeFailed = value != null;
                completePending(owned, null, failure, false);
            };
        }
    }

    // the write of a put decided before its future completed (putIfAbsentAsync, replaceAsync), or null where what it was
    // decided on stands no longer: conditional on the version that told so, as the atomic methods write (update).
    // Read first, although the write is conditional: the value a replace was decided on may have expired meanwhile, or
    // been hidden by an invalidateAll not heard of, its version the same, and the new value was written in its place
    // (the read left out and put back, 2026-12-30: VISION.md, "Reads that only confirm")
    private @Nullable Write writeWhereStanding(InternalKey<K> internalKey, @Nullable V value,
                                               Predicate<Current<V>> stands) {
        while (true) {
            Current<V> current = read(internalKey);
            if (!stands.test(current) || (value == null && current.value() == null)) {
                return null;
            }
            long version = current.version() == 0 ? clock.fresh() : clock.next(current.version());
            Write write;
            if (value == null) {
                write = Write.tombstone(internalKey.hash(), version);
            } else {
                forgetAbsence(internalKey.hash());
                write = valueWrite(internalKey, value, version, remaining(current));
            }
            long applied = decide(current.version() == 0 ? write.ifMissing() : write.ifVersion(current.version()));
            if (applied != REFUSED) {
                return write.at(applied);
            }
        }
    }

    Duration operationTimeout() {
        return operationTimeout;
    }

    // the future of a put in L1 completed: with its value, as its own future failed, or with nothing
    @SuppressWarnings("ReferenceEquality") // the identical instance is the point
    private void completePending(PendingPut<InternalValue<V>> owned, @Nullable InternalValue<V> value,
                                 @Nullable Throwable failure, boolean completedWhenPut) {
        if (failure != null) {
            owned.completeExceptionally(failure);
        } else if (value == null) {
            completeAbsent(owned);
        } else {
            if (completedWhenPut) {
                caffeineStats.skipLoadSuccess();
            }
            InternalValue<V> replaced = owned.replaced;
            if (replaced != null && replaced.value() == value.value()) {
                replaced.replacementSilent(true);
            }
            owned.complete(value);
        }
    }

    // a reader waiting on such a put was answered null, its loader never asked (the audit's second round, 2026-12-25)
    private static boolean isWriteFailed(CompletableFuture<?> future) {
        return future instanceof PendingPut<?> pendingPut && pendingPut.writeFailed;
    }

    private static Throwable failureOf(CompletableFuture<?> failed) {
        return requireNonNull(failed.handle((value, failure) -> failure).join());
    }

    // before an unconditional write here (put, putAll, invalidate, invalidateAll) lands: a put of AsyncCache pending
    // for the key is overtaken, so that its write, once its future completes, is skipped; one whose write is on its way
    // already is waited for, so that it lands first and this write after it, as the caller's order has it (the fresh
    // audit, 2026-12-23). The wait is the store call's, bounded by its timeout: a write on its way has its thread, and
    // waits at most for an earlier one of the key, which has its own
    private void overtakePending(InternalKey<K> internalKey) {
        if (peek(internalKey) instanceof PendingPut<InternalValue<V>> pendingPut) {
            overtake(pendingPut);
        }
    }

    private void overtake(PendingPut<InternalValue<V>> pendingPut) {
        if (drop(pendingPut)) {
            // the write of a put before it, still on its way
            pendingPut.awaitEarlier();
        } else {
            pendingPut.awaitSettled();
        }
    }

    // whether the put will write nothing from now on; false while its write is on its way
    private boolean drop(PendingPut<InternalValue<V>> pendingPut) {
        boolean dropped = pendingPut.drop();
        if (dropped) {
            unsettledPuts.remove(pendingPut);
        }
        return dropped;
    }

    // for a put or putAll (putValues): overtaken for as long as its write runs. One another put has set aside is dropped
    private void setAside(InternalKey<K> internalKey, List<PendingPut<InternalValue<V>>> aside) {
        if (peek(internalKey) instanceof PendingPut<InternalValue<V>> pendingPut) {
            if (pendingPut.setAside()) {
                aside.add(pendingPut);
                pendingPut.awaitEarlier();
            } else {
                overtake(pendingPut);
            }
        }
    }

    // before an atomic method decides: a put of AsyncCache made here before it, its future completed but its write not,
    // is written first, so that the method decides on its value, as on a plain map; decided on the store's, which the
    // put replaces, one of the two writes was lost (the review, 2026-12-24). Written in this thread unless another is at
    // it: waited for in the store executor's queue, a caller on that executor's only thread would wait for itself. A
    // future not completed is waited for as Caffeine's synchronous view waits, but for the operation timeout at most,
    // as nothing else bounds it: after it, the method decides on the store's value, and its write replaces the put,
    // which is returned
    private @Nullable PendingPut<InternalValue<V>> landPending(InternalKey<K> internalKey) {
        long deadline = 0;
        while (true) {
            // looked up quietly (pendingPuts), as an atomic method changing nothing is no access of the entry
            PendingPut<InternalValue<V>> pendingPut = pendingPuts.get(internalKey);
            if (pendingPut == null || pendingPut.isDone() || !pendingPut.stands()) {
                return null;
            }
            if (pendingPut.source.isDone()) {
                requireNonNull(pendingPut.work).run();
                pendingPut.awaitSettled();
                return null;
            }
            if (deadline == 0) {
                deadline = System.nanoTime() + operationTimeout.toNanos();
            }
            if (!pendingPut.awaitSource(deadline - System.nanoTime())) {
                return pendingPut;
            }
            // completed, or dropped by another write here, or replaced by another put: looked at again
        }
    }

    // before waiting for a put of AsyncCache whose future has completed: its store work started, in this thread or on the
    // store executor, unless another thread is at it. Left to the callback on that future alone, a read made by a stage
    // the user attached to it after the put waited for good: the stages of one future run in one thread, the last
    // attached first, so that the callback waited for the stage (found by InternalReentranceTest, 2026-12-25)
    private void hasten(CompletableFuture<?> held, boolean here) {
        if (held instanceof PendingPut<?> put && !put.isDone() && put.source.isDone()) {
            Runnable work = requireNonNull(put.work);
            if (here) {
                work.run();
            } else {
                onStoreExecutor(work);
            }
        }
    }

    // the same for a refresh, which Caffeine answers with the future held
    void hastenPut(InternalKey<K> internalKey) {
        PendingPut<InternalValue<V>> pendingPut = pendingPuts.get(internalKey);
        if (pendingPut != null) {
            hasten(pendingPut, false);
        }
    }

    // after an atomic method's write: the put it waited for in vain writes nothing any more. That one alone: a put made
    // while the method ran comes after it, as the method did not see its value (the audit's second round, 2026-12-25)
    private void supersede(@Nullable PendingPut<InternalValue<V>> waitedInVain) {
        if (waitedInVain != null) {
            drop(waitedInVain);
        }
    }

    // the future AsyncCache.put holds in L1, told apart from a load's by a message (apply): derived futures are plain
    // ones (CompletableFuture#newIncompleteFuture), so only the held one is marked. Its stage decides between its own
    // store work and a write here that overtakes it (overtakePending), whichever comes first
    private static final class PendingPut<T> extends CompletableFuture<T> {

        private static final int PENDING = 0;
        private static final int WRITING = 1;
        // by a put here whose write runs: pending again if that fails, else dropped
        private static final int ASIDE = 2;
        // for good: overtaken by a write here, or skipped once its future completed
        private static final int DROPPED = 3;
        private static final long NOT_LANDED = -1;

        // the caller's future, which reads answer from until the put's write completes this one (pendingValue)
        private final CompletableFuture<?> source;
        private final AtomicInteger stage = new AtomicInteger(PENDING);
        // whether its store work skipped the write and completes its future, which one thread does
        private final AtomicBoolean drops = new AtomicBoolean();
        // completed once the put's store work ended, written or skipped
        private final CompletableFuture<@Nullable Void> settled = new CompletableFuture<>();
        // the put of the key made before this one whose write was on its way when this one replaced it
        private final AtomicReference<@Nullable PendingPut<?>> earlier = new AtomicReference<>();
        // its store work (writePending), set before another thread can find it
        private @Nullable Runnable work;
        // the value this put replaced in L1, where its future had none yet: no replacement if it completes with the
        // identical instance, as Caffeine compares them then (completePending)
        @SuppressWarnings("java:S3077") // only the reference is shared, set once: a value of L1, never changed here
        private volatile @Nullable T replaced;
        // completed with nothing as its write failed, not as its future had no value: a load waiting on it loads
        private volatile boolean writeFailed;
        // the version its write or removal applied at, set before it settles (isLandedBelow)
        private volatile long landedAt = NOT_LANDED;

        PendingPut(CompletableFuture<?> source) {
            this.source = source;
        }

        // for the put's own store work: whether it may write
        boolean claim() {
            return stage.compareAndSet(PENDING, WRITING);
        }

        boolean setAside() {
            return stage.compareAndSet(PENDING, ASIDE);
        }

        boolean restore() {
            return stage.compareAndSet(ASIDE, PENDING);
        }

        // for a write here: whether the put will write nothing; false while its write is on its way
        boolean drop() {
            if (stage.compareAndSet(PENDING, DROPPED) || stage.compareAndSet(ASIDE, DROPPED)) {
                settle();
            }
            return stage.get() == DROPPED;
        }

        // for the put's own store work: whether it writes nothing, as an operation here has overtaken it
        boolean skip() {
            return drops.compareAndSet(false, true) && (stage.get() == DROPPED || stage.compareAndSet(ASIDE, DROPPED)
                    || !drops.compareAndSet(true, false));
        }

        // for the put here that set it aside and failed: whether no other write here took its place
        boolean isLost() {
            return stage.get() == ASIDE || drops.get();
        }

        // whether its store work is done or being done, by whichever thread
        boolean isTaken() {
            return stage.get() == WRITING || drops.get();
        }

        // whether it has written or still may
        boolean stands() {
            return stage.get() <= WRITING;
        }

        // whether its future completed, or it was dropped, within the time
        boolean awaitSource(long nanos) {
            CompletableFuture<Object> either = CompletableFuture.anyOf(source, settled);
            try {
                either.get(nanos, TimeUnit.NANOSECONDS);
            } catch (ExecutionException e) {
                return true; // its future failed, which is completed
            } catch (TimeoutException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } finally {
                either.cancel(false); // else kept by the caller's future for as long as that is pending
            }
            return true;
        }

        void settle() {
            settled.complete(null);
        }

        void awaitSettled() {
            settled.join();
        }

        // what this put replaced in L1: a put that wrote nothing yet never will, so that a key put again and again with
        // futures that never complete keeps no chain of them
        void follow(@Nullable CompletableFuture<?> replaced) {
            if (replaced instanceof PendingPut<?> before) {
                earlier.set(before.drop() ? before.earlier.get() : before);
            }
        }

        // for the put's own store work: as awaitEarlier, but no longer than until it is dropped itself, as it writes
        // nothing then, and would hold its thread for nothing
        void awaitTurn() {
            PendingPut<?> before = earlier.get();
            if (before != null) {
                CompletableFuture.anyOf(before.settled, settled).join();
                if (before.settled.isDone()) {
                    earlier.set(null);
                }
            }
        }

        // two puts of one key in flight: the earlier one's write, landing later, stayed (the review, 2026-12-24)
        void awaitEarlier() {
            PendingPut<?> before = earlier.get();
            if (before != null) {
                before.awaitSettled();
                earlier.set(null);
            }
        }
    }

    // a put of AsyncCache held here, its write not yet done (PendingPut): read as Caffeine reads it, from the put's own
    // future, its value once completed and nothing before. The store still holds the value the put replaced, which
    // read your writes forbids answering once put returned: answered, as a load in flight is, the synchronous reads
    // gave the old value after the put (the fresh audit, 2026-12-23)
    private static boolean pendingPut(@Nullable CompletableFuture<?> held) {
        return held instanceof PendingPut<?> && !held.isDone();
    }

    @SuppressWarnings("unchecked") // the source of a PendingPut in L1 is the caller's future of V
    private @Nullable V pendingValue(CompletableFuture<InternalValue<V>> held) {
        return (V) completedValue(((PendingPut<?>) held).source);
    }

    /**
     * A load: reads the store, calls the source on a miss, writes conditionally on what it read; starts over after
     * an invalidation in between, at most loadAttempts times (three), after which the loaded value is returned but not
     * cached. The condition is what keeps a slow load from writing a value outdated by an invalidation during it (the
     * stale set); the bound keeps a load under a storm of invalidations from calling the source without end. Returning
     * the value uncached is what Caffeine's AsyncCache, Hazelcast's and Infinispan's near caches and Redis's
     * client-side caching do after the first invalidation (VISION.md, "The uncached load"); counted
     * (UNCACHED_LOAD), as it shows a key removed about as often as it loads.
     * The store steps run on {@code steps} (INLINE: in the current thread), the source is a future, so no thread
     * waits for it; with a synchronous loader (an already completed future) and INLINE steps, everything runs in the
     * caller's thread, as before.
     *
     * @param owned this load's future in L1, if it is the owner of one (see rememberAbsence)
     */
    private CompletableFuture<LoadResult<V>> load(InternalKey<K> internalKey,
                                                  @Nullable AsyncSingleLoader<K, V> singleLoader,
                                                  @Nullable CompletableFuture<InternalValue<V>> owned, Executor steps) {
        return load(internalKey, singleLoader, owned, steps, false);
    }

    // fromSource: a refresh (refresh rule 1), which reads the store only for the version to write on
    private CompletableFuture<LoadResult<V>> load(InternalKey<K> internalKey,
                                                  @Nullable AsyncSingleLoader<K, V> singleLoader,
                                                  @Nullable CompletableFuture<InternalValue<V>> owned, Executor steps,
                                                  boolean fromSource) {
        String hash = internalKey.hash();
        int loadEpoch = epoch.get();
        int loadClears = clears.get();
        boolean remembered = false;
        if (fromSource) {
            // a refresh always asks the source (refresh rule 1), whose answer supersedes the absence
            forgetAbsence(hash);
        } else {
            remembered = remembered(hash);
            // only an absence the store confirmed (absenceTrusted): one the source alone found while the store did not
            // answer is checked below (found on Redis by the verification run, 2026-12-23: this path still trusted it)
            if (remembered && absenceTrusted(hash)) {
                stats.increment(Counter.NEGATIVE_HIT);
                return CompletableFuture.completedFuture(LoadResult.absent());
            }
        }
        boolean checked = remembered; // an absence while the feed is down: checked against the store, as a held value
        return on(steps, () -> {
            try {
                long sentAt = currentTime();
                return new Read(readRows(List.of(hash)).get(hash), false, sentAt);
            } catch (StoreException e) {
                return new Read(null, true, Long.MAX_VALUE);
            }
        }).thenCompose(read -> {
            if (read.storeDown()) {
                if (checked) {
                    // served unconfirmed, as a held value is while the store does not answer
                    stats.increment(Counter.NEGATIVE_HIT);
                    return CompletableFuture.completedFuture(LoadResult.absent());
                }
                return sourceOnly(internalKey, singleLoader, owned, loadEpoch);
            }
            Row row = read.row();
            V found = fromSource ? null : valueOf(row);
            if (row != null && found != null) {
                if (checked) {
                    forgetAbsence(hash); // written elsewhere while no message could tell
                }
                stats.increment(Counter.STORE_HIT);
                return CompletableFuture.completedFuture(
                        LoadResult.cached(new InternalValue<>(found, row.version(), loadEpoch, row.age(),
                                row.expiresAfter()).readSince(read.sentAt()), row.age()));
            }
            if (checked) {
                // the store holds no value either: the absence stands
                stats.increment(Counter.NEGATIVE_HIT);
                return CompletableFuture.completedFuture(LoadResult.absent());
            }
            if (!fromSource) {
                stats.increment(Counter.STORE_MISS);
            }
            return attempt(internalKey, singleLoader, owned, steps, loadEpoch, loadClears, row, read.sentAt(), 0, null,
                    0, fromSource);
        });
    }

    private record Read(@Nullable Row row, boolean storeDown, long sentAt) {
    }

    // one attempt: the source, then the conditional write on what was read (the row of the previous conflict, read
    // when rowSentAt)
    private CompletableFuture<LoadResult<V>> attempt(InternalKey<K> internalKey,
                                                     @Nullable AsyncSingleLoader<K, V> singleLoader,
                                                     @Nullable CompletableFuture<InternalValue<V>> owned,
                                                     Executor steps, int loadEpoch, int loadClears, @Nullable Row row,
                                                     long rowSentAt,
                                                     int attempt, @Nullable V lastLoaded, long lastVersion,
                                                     boolean fromSource) {
        if (attempt == loadAttempts) {
            stats.increment(Counter.UNCACHED_LOAD);
            return CompletableFuture.completedFuture(
                    LoadResult.uncached(valueAt(requireNonNull(lastLoaded), lastVersion, epoch.get())));
        }
        if (singleLoader == null) {
            return CompletableFuture.completedFuture(LoadResult.absent());
        }
        long seen = row == null ? 0 : row.version();
        stats.increment(Counter.SOURCE_LOAD);
        return call(() -> singleLoader.load(internalKey.key())).thenComposeAsync(loaded -> {
            if (fromSource) {
                // not held when the refresh was called, so a value held by now was put here since: it stays, as in
                // Caffeine, where the load's value enters only in place of its own future. The store was read only
                // after the call, so that a value put before that read was taken for the one to replace, and lost to a
                // refresh called before it (found by InternalExplorationTest, 2026-12-25). One put from here on is
                // above the version read, which refuses the write
                InternalValue<V> since = heldQuietly(internalKey);
                if (since != null) {
                    return CompletableFuture.completedFuture(LoadResult.cached(since, Duration.ZERO));
                }
            }
            if (loaded == null) {
                if (fromSource && seen != 0) {
                    // a refresh finding nothing at the source removes the value, as Caffeine's refresh does; while
                    // the store does not answer, nothing is held here anyway (see asyncReload)
                    try {
                        long removed = writeConditionally(Write.tombstone(internalKey.hash(), clock.next(seen))
                                .ifVersion(seen));
                        if (removed != REFUSED) {
                            dropOlder(internalKey, removed, false); // as below
                        }
                    } catch (StoreException e) {
                        // absent here; the other instances keep theirs until the store is back
                    }
                }
                rememberAbsence(internalKey, owned, loadEpoch, true);
                return CompletableFuture.completedFuture(LoadResult.absent());
            }
            // a load writes where the key holds no value: a creation. A refresh reads only for the version (refresh
            // rule 1), so the row may hold a value: then it is an update, keeping what is left of the value's time
            // with the store's expiry per entry (DistributedExpiry#expireAfterUpdate), as Caffeine's refresh is (found
            // by the property test's lifetime from creation: a refresh restarted it)
            Duration remaining = fromSource && distributedExpiry != null
                    ? remaining(asCurrent(row, loadEpoch, rowSentAt)) : null;
            Written<V> written = writeLoaded(internalKey, loaded, seen, loadEpoch, loadClears, remaining);
            LoadResult<V> result = written.result();
            if (result != null) {
                InternalValue<V> value = result.value;
                if (fromSource && value != null) {
                    // a refresh of a key not held is a load of Caffeine's own, whose value only enters L1 where its
                    // future still is. A value put here meanwhile took that future's place before the row was read, and
                    // so was written over: dropped, or without distribution no message ever told it is outdated (found
                    // by InternalOverlapTest, 2026-12-25)
                    dropOlder(internalKey, value.version(), false);
                }
                return CompletableFuture.completedFuture(result);
            }
            // starting over: read again, for the row the next decision is based on (a conflict reports no row)
            int againEpoch = epoch.get();
            int againClears = clears.get();
            Map<String, Row> again;
            long againSentAt = currentTime();
            try {
                again = readRows(List.of(internalKey.hash()));
            } catch (StoreException e) {
                return CompletableFuture.completedFuture(
                        LoadResult.cached(valueAt(loaded, InternalVersion.UNCONFIRMED, UNCONFIRMED),
                                Duration.ZERO));
            }
            Row current = again.get(internalKey.hash());
            V found = valueOf(current);
            if (current != null && found != null) {
                // a newer value landed meanwhile: it wins
                return CompletableFuture.completedFuture(
                        LoadResult.cached(new InternalValue<>(found, current.version(), againEpoch, current.age(),
                                current.expiresAfter()).readSince(againSentAt), current.age()));
            }
            return attempt(internalKey, singleLoader, owned, steps, againEpoch, againClears, current, againSentAt,
                    attempt + 1,
                    loaded, written.version(), fromSource);
        }, steps);
    }

    // the outcome of writing a loaded value: a result, or none after a conflict, to start over; and the version tried
    private record Written<V>(@Nullable LoadResult<V> result, long version) {
    }

    // the store step after the source: writes conditionally on the version seen (ordering rule 6), at a version above
    // it; held at the epoch before the read. A conflict means a write or an invalidation elsewhere since the read: what
    // was loaded may be outdated, so the load starts over. remaining: what is left of the value's time where the row
    // holds one (an update, a refresh), null for a creation.
    // An invalidateAll since the read counts as a conflict too, as a removal of the key would (VISION.md, "Narrowing the
    // race by the epoch"): it writes no row per key, so the condition alone lets a value loaded before it land after
    // it, where it would outlive the invalidateAll. The epoch moved by then if the invalidateAll was this instance's or
    // its message had arrived; one whose message is still on its way is not seen, the race left open. Checked without
    // the clear lock: a load waiting for it could deadlock (a remapping holding the shared side waits for the load, and
    // an invalidateAll waiting for the exclusive side for the remapping); a load refused by it could neither load again
    // (it would spin until the invalidateAll is done: found by the model checker as a livelock) nor answer uncached (a
    // get answering a value the cache then does not hold, after a write it did not see: found by the linearizability
    // stress test). So this instance's own invalidateAll moves the count before its control row (see invalidateAll):
    // only a write already on its way when the control row is written can still land after it
    private Written<V> writeLoaded(InternalKey<K> internalKey, V loaded, long seen, int loadEpoch, int loadClears,
                                   @Nullable Duration remaining) {
        long version = seen == 0 ? clock.fresh() : clock.next(seen);
        Write write = valueWrite(internalKey, loaded, version, remaining);
        long applied;
        long sentAt = currentTime();
        if (clears.get() != loadClears) {
            stats.increment(Counter.CONFLICT);
            return new Written<>(null, version);
        }
        try {
            applied = writeConditionally(seen == 0 ? write.ifMissing() : write.ifVersion(seen));
        } catch (StoreException e) {
            return new Written<>(LoadResult.cached(InternalValue.written(loaded, InternalVersion.UNCONFIRMED,
                    UNCONFIRMED, write, sentAt), Duration.ZERO), version);
        }
        if (applied != REFUSED) {
            return new Written<>(LoadResult.cached(InternalValue.written(loaded, applied, loadEpoch, write, sentAt),
                    Duration.ZERO), applied);
        }
        return new Written<>(null, version);
    }

    // a load found nothing, neither in the store nor at the source. Recorded first, then checked against messages
    // that arrived during the load (a message records its version before it forgets the absence), so no outdated
    // absence survives a write elsewhere. Messages find a load in flight only through its future in L1, so nothing is
    // recorded where that future was removed meanwhile - invalidate, invalidateAll - a write may have been announced
    // unseen. Nothing either where Caffeine runs the load itself, whose future is not the load's own to check, or where
    // a gap passed during the load (the epoch moved on): its lost messages may have announced a write
    @SuppressWarnings("ReferenceEquality") // whether this very load's future is still held
    // confirmed: found absent in the store too, not by the source alone while the store did not answer. An absence of
    // the source alone was trusted as one the store confirmed while the feed delivered: where the store failed and the
    // feed did not (a pool exhausted, the listening session apart), a value written elsewhere before stayed hidden,
    // answered absent after the store answered again, until the absence expired (the fresh audit, 2026-12-23)
    private void rememberAbsence(InternalKey<K> internalKey, @Nullable CompletableFuture<InternalValue<V>> owned,
                                 int loadEpoch, boolean confirmed) {
        if (absences == null || owned == null) {
            return;
        }
        String hash = internalKey.hash();
        absences.put(hash, confirmed);
        Reservation reservation = reservations.get(hash);
        if ((reservation != null && reservation.minimum() != Reservation.NONE) || peek(internalKey) != owned
                || epoch.get() != loadEpoch) {
            absences.invalidate(hash);
        }
    }

    // the store does not answer: misses go to the source alone, and the result is held but never trusted, so the
    // first read with the store back checks it (it carries the lowest version, so any message drops it). An absence is
    // remembered unconfirmed, likewise: served while the store does not answer, checked against it once it answers,
    // whether the feed delivers or not (the store and the feed fail apart, where the feed has a session of its own)
    private CompletableFuture<LoadResult<V>> sourceOnly(InternalKey<K> internalKey,
                                                        @Nullable AsyncSingleLoader<K, V> singleLoader,
                                                        @Nullable CompletableFuture<InternalValue<V>> owned,
                                                        int loadEpoch) {
        if (singleLoader == null) {
            return CompletableFuture.completedFuture(LoadResult.absent());
        }
        stats.increment(Counter.SOURCE_LOAD);
        return call(() -> singleLoader.load(internalKey.key())).thenApply(loaded -> {
            if (loaded == null) {
                rememberAbsence(internalKey, owned, loadEpoch, false);
                return LoadResult.absent();
            }
            return LoadResult.cached(valueAt(loaded, InternalVersion.UNCONFIRMED, UNCONFIRMED), Duration.ZERO);
        });
    }

    // a write decided on a version: conditioned on it, or on no row where nothing is known (no row read, or a value
    // no store confirmed: UNCONFIRMED is 0, and a row found then means the decision was not based on it)
    private static Write basedOn(Write write, long version) {
        return version == 0 ? write.ifMissing() : write.ifVersion(version);
    }

    // the conditional write of an atomic map method. Repeated like any conditional write, but a repetition after an
    // attempt whose outcome was unknown that is refused may be refused by that attempt's own row: decided again on it,
    // the remapping would be applied twice (merge adding twice). So the row is read: at the write's version with its
    // content, it is the write itself (as in advance), which counts as applied there; otherwise the call throws, its
    // outcome unknown, as a put's. That happens only where the store applied a version of its own (PostgreSQL, Redis,
    // while MongoDB mostly takes the one proposed) or another writer raced the lost answer. Two instances proposing the
    // same version and content (see advance) would read as one write here, one remapping lost: accepted, as it needs a
    // lost answer and a race in the same millisecond. A load's or a refresh's write needs none of this: deciding again
    // on its own row returns the value it wrote
    private long decide(Write write) {
        boolean[] unknown = {false};
        WriteResult result = guard.write(() -> store.write(List.of(write)), () -> unknown[0] = true);
        stats.increment(Counter.CONDITIONAL_WRITE);
        if (!result.isRefused(write)) {
            return result.version(write);
        }
        if (unknown[0]) {
            Row row = readRows(List.of(write.hash())).get(write.hash());
            if (row != null && row.version() == write.version()
                    && (row.state() == State.TOMBSTONE) == write.isTombstone()
                    && Arrays.equals(row.value(), write.value())) {
                return write.version();
            }
            stats.increment(Counter.UNKNOWN_OUTCOME);
            throw new StoreException("The store's answer to a write was lost, and repeating the write was refused, by "
                    + "the write itself or by a concurrent one: its outcome is unknown", null, true, false);
        }
        stats.increment(Counter.CONFLICT);
        return REFUSED;
    }

    // a conditional write through the guard; returns the version it was applied at (the store's, where it assigns
    // one), or REFUSED
    private long writeConditionally(Write write) {
        WriteResult result = guard.write(() -> store.write(List.of(write)));
        stats.increment(Counter.CONDITIONAL_WRITE);
        if (result.isRefused(write)) {
            stats.increment(Counter.CONFLICT);
            return REFUSED;
        }
        return result.version(write);
    }

    // a read through the guard, the control row read with it in the same batch (VISION.md, "invalidateAll by the
    // store's time, hidden on read"): a row at least as old as the control row was written at or before the last
    // invalidateAll and counts as missing, shown as a tombstone at its version, so that a conditional write can replace
    // it. The ages of one read are measured at the same instant, so they compare like the times of the writes
    private Map<String, Row> readRows(Collection<String> hashes) {
        return visible(readWithControl(hashes));
    }

    // the rows as read, the control row among them
    private Map<String, Row> readWithControl(Collection<String> hashes) {
        return guard.read(() -> store.read(withControl(hashes), maximumAge));
    }

    // the rows of a read with the control row (readWithControl), each as the core sees it, the control row left out
    private Map<String, Row> visible(Map<String, Row> read) {
        Row control = read.get(Store.CONTROL_HASH);
        aheadOfClock(control == null ? null : control.age());
        Map<String, Row> rows = new LinkedHashMap<>();
        read.forEach((hash, row) -> {
            clock.observe(row.version());
            if (!hash.equals(Store.CONTROL_HASH)) {
                rows.put(hash, control == null || row.age().compareTo(control.age()) < 0 ? row
                        : new Row(hash, row.key(), null, State.TOMBSTONE, row.version(), row.age()));
            }
        });
        return rows;
    }

    // the versions of value rows not hidden by the control row; a control row older than the maximum age is not
    // reported, but neither is any row it hides, which is older still
    private Map<String, Long> readVisibleVersions(Collection<String> hashes) {
        VersionsResult read = guard.read(() -> store.readVersions(withControl(hashes), maximumAge));
        Duration control = read.ages().get(Store.CONTROL_HASH);
        aheadOfClock(control);
        Map<String, Long> versions = new LinkedHashMap<>();
        read.versions().forEach((hash, version) -> {
            clock.observe(version);
            if (!hash.equals(Store.CONTROL_HASH)
                    && (control == null || requireNonNull(read.ages().get(hash)).compareTo(control) < 0)) {
                versions.put(hash, version);
            }
        });
        return versions;
    }

    // a control row no older than zero (its age as a read measured it): the store's now is not past the cut-off, so a
    // write now may be stamped at or before it and hidden for good, a miss as with any write racing an invalidateAll.
    // Normally only in the clock unit the control row was written in (the race its message's pass covers); later
    // only if the store's clock stepped back, a failover moving the store onto a server whose clock is behind, which
    // no allowance bounds (VISION.md, "The clock"). This instance would then serve its own copy, trusted, while the
    // others find nothing. So the epoch moves once the clock has passed the cut-off, with the allowance on top, as
    // after an invalidateAll (distrust): every copy installed meanwhile is checked then and dropped where
    // hidden. One comparison per read otherwise; scheduled once per cut-off, not per read (a later read in the same
    // window computes the same end, give or take the read's own time)
    private void aheadOfClock(@Nullable Duration controlAge) {
        if (controlAge == null || (!controlAge.isNegative() && !controlAge.isZero())) {
            return;
        }
        Duration allowance = store.clockAllowance();
        Duration wait = controlAge.negated().plus(allowance);
        long until = environment.nanoTime() + wait.toNanos();
        long previous = controlAheadUntil.getAndAccumulate(until, Math::max);
        if (previous == Long.MIN_VALUE || until - previous > allowance.toNanos()) {
            distrust(wait, KEEP_ALL);
        }
    }

    private static List<String> withControl(Collection<String> hashes) {
        List<String> withControl = new ArrayList<>(hashes.size() + 1);
        withControl.addAll(hashes);
        withControl.add(Store.CONTROL_HASH);
        return withControl;
    }

    private boolean needsRefresh(Duration age) {
        Duration refreshAfter = refreshAfterWrite; // read once: the policy may change it meanwhile
        return refreshAfter != null && age.compareTo(refreshAfter) >= 0;
    }

    // refresh rule 2: a value read from the store that is at least R old is refreshed at once, in the background
    @SuppressWarnings("unchecked")
    private void refreshLater(InternalKey<K> internalKey) {
        if (l1 instanceof AsyncLoadingCache<?, ?> loading) {
            ((AsyncLoadingCache<InternalKey<K>, InternalValue<V>>) loading).synchronous().refresh(internalKey);
        }
    }

    // several keys

    // the puts of AsyncCache a bulk load is about to wait for
    private Map<InternalKey<K>, CompletableFuture<?>> putsWaitedFor(List<InternalKey<K>> internalKeys, boolean here) {
        Map<InternalKey<K>, CompletableFuture<?>> puts = new HashMap<>();
        for (InternalKey<K> internalKey : internalKeys) {
            PendingPut<InternalValue<V>> pendingPut = pendingPuts.get(internalKey);
            if (pendingPut != null) {
                hasten(pendingPut, here);
                puts.put(internalKey, pendingPut);
            }
        }
        return puts;
    }

    // of those, the ones whose write failed: loaded then, as a single load waiting for one loads (isWriteFailed)
    private List<InternalKey<K>> notWritten(Map<InternalKey<K>, CompletableFuture<?>> puts,
                                            Map<InternalKey<K>, InternalValue<V>> values) {
        List<InternalKey<K>> toLoad = new ArrayList<>();
        puts.forEach((internalKey, put) -> {
            if (!values.containsKey(internalKey) && isWriteFailed(put)) {
                // still held until Caffeine's callback removes it, and found again otherwise (see getOrLoadAsync)
                l1.asMap().remove(internalKey, put);
                toLoad.add(internalKey);
            }
        });
        return toLoad;
    }

    private Map<InternalKey<K>, InternalValue<V>> getAllOrLoad(List<InternalKey<K>> internalKeys,
                                                               BulkLoader<K, V> bulkLoader) {
        // every step inline: this call's own load has completed when getAllOrLoad returns its future
        CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> all =
                getAllOrLoad(internalKeys, inline(bulkLoader), INLINE);
        if (all.isDone()) {
            return join(all);
        }
        // loads of others are waited for, except those waiting for this thread, as for a single key (awaitLoad)
        Thread current = Thread.currentThread();
        Set<InternalKey<K>> circular = new LinkedHashSet<>();
        waitingFor.put(current, internalKeys);
        try {
            for (InternalKey<K> internalKey : internalKeys) {
                CompletableFuture<InternalValue<V>> held = peek(internalKey);
                if (held != null && !held.isDone() && closesCycle(internalKey, current)) {
                    if (new Owner(current, false).equals(loadOwners.get(internalKey))) {
                        throw new IllegalStateException("Recursive load of " + internalKey);
                    }
                    circular.add(internalKey);
                }
            }
            if (circular.isEmpty()) {
                return join(all);
            }
        } finally {
            waitingFor.remove(current);
        }
        List<InternalKey<K>> others = internalKeys.stream().filter(key -> !circular.contains(key)).toList();
        Map<InternalKey<K>, InternalValue<V>> values = new HashMap<>(others.isEmpty() ? Map.of()
                : getAllOrLoad(others, bulkLoader));
        Set<K> keys = circular.stream().map(InternalKey::key).collect(Collectors.toCollection(LinkedHashSet::new));
        Map<? extends K, ? extends V> loaded = join(call(() -> inline(bulkLoader).loadAll(keys)));
        circular.forEach(internalKey -> {
            V value = loaded.get(internalKey.key());
            if (value != null) {
                values.put(internalKey, new InternalValue<>(value, InternalVersion.UNCONFIRMED, UNCONFIRMED));
            }
        });
        return values;
    }

    // the callback completes the owned future; whatever fails, the reservations are released before it is rethrown
    @SuppressWarnings({"unchecked", "FutureReturnValueIgnored", "java:S1181",
            "ReferenceEquality"}) // the one executor that runs the steps inline
    private CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> getAllOrLoad(List<InternalKey<K>> internalKeys,
                                                                                AsyncBulkLoader<K, V> bulkLoader,
                                                                                Executor steps) {
        Set<InternalKey<K>>[] missing = new Set[1];
        BulkOutcome<K, V> outcome = new BulkOutcome<>(ConcurrentHashMap.newKeySet(), ConcurrentHashMap.newKeySet(),
                new ConcurrentHashMap<>(), ConcurrentHashMap.newKeySet());
        @Nullable CompletableFuture<Map<InternalKey<K>, InternalValue<V>>>[] owned = new CompletableFuture[1];
        CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> future = l1.getAll(internalKeys, (keys, executor) -> {
            missing[0] = new LinkedHashSet<>(keys);
            CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> created = new CompletableFuture<>();
            owned[0] = created;
            return created;
        });
        CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> created = owned[0];
        if (created != null) {
            // reserved until the futures in L1 completed, as for a single load (see runLoad)
            Set<InternalKey<K>> loading = missing[0];
            loading.forEach(this::reserve);
            // each key's own future in L1, which Caffeine put there before asking for the bulk one: what an absence
            // is checked against (rememberAbsence), recorded before Caffeine completes and removes them
            int loadEpoch = epoch.get();
            Map<InternalKey<K>, CompletableFuture<InternalValue<V>>> keyFutures = new HashMap<>();
            if (absences != null) {
                loading.forEach(internalKey -> {
                    CompletableFuture<InternalValue<V>> keyFuture = peek(internalKey);
                    if (keyFuture != null) {
                        keyFutures.put(internalKey, keyFuture);
                    }
                });
            }
            CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> result;
            // inline, the load has completed when loadAll returns
            Owner owner = steps == INLINE ? new Owner(Thread.currentThread(), true) : null;
            if (owner != null) {
                loading.forEach(internalKey -> loadOwners.put(internalKey, owner));
            }
            try {
                result = loadAll(loading, bulkLoader, steps, outcome);
            } catch (RuntimeException | Error e) {
                // as for a single load (runLoad): an Error before the first hop left the futures pending in L1
                created.completeExceptionally(e);
                loading.forEach(this::release);
                throw e;
            } finally {
                if (owner != null) {
                    loading.forEach(internalKey -> loadOwners.remove(internalKey, owner));
                }
            }
            result.whenComplete((loaded, failure) -> {
                try {
                    if (failure != null) {
                        created.completeExceptionally(cause(failure));
                    } else {
                        outcome.absent().forEach(internalKey ->
                                rememberAbsence(internalKey, keyFutures.get(internalKey), loadEpoch, true));
                        outcome.absentAtSource().forEach(internalKey ->
                                rememberAbsence(internalKey, keyFutures.get(internalKey), loadEpoch, false));
                        loaded.forEach((internalKey, value) -> value.bind(internalKey));
                        outcome.uncached().forEach((internalKey, value) -> value.bind(internalKey));
                        created.complete(loaded);
                    }
                } finally {
                    loading.forEach(this::release);
                }
            });
        }
        return future.thenApply(values -> {
            // refresh rule 2, as for a single load (see completeLoad): once Caffeine holds the values, since a refresh
            // of a key still in flight would only join its load
            outcome.stale().forEach(internalKey -> {
                if (values.containsKey(internalKey)) {
                    refreshLater(internalKey);
                }
            });
            // a key whose load gave up is answered as a single get answers it, with its value left uncached: added
            // to a copy, as Caffeine installs every entry of the bulk result in L1
            if (outcome.uncached().isEmpty()) {
                return values;
            }
            Map<InternalKey<K>, InternalValue<V>> answered = new HashMap<>(values);
            answered.putAll(outcome.uncached());
            return answered;
        });
    }

    // what a bulk load leaves to its caller besides the values to hold: the keys neither the store nor the source has
    // a value for, to be remembered (negative caching), and those the source alone has none for while the store did not
    // answer, remembered unconfirmed (rememberAbsence); the keys whose loads gave up after repeated removals (see
    // attempt), with the last value loaded; and the keys whose values read from the store are due for a refresh
    private record BulkOutcome<K, V>(Set<InternalKey<K>> absent, Set<InternalKey<K>> absentAtSource,
                                     Map<InternalKey<K>, InternalValue<V>> uncached,
                                     Set<InternalKey<K>> stale) {
    }

    // one read for all keys, the source for the rest, one conditional write; keys that conflict start over one by
    // one. Extra keys the source returns unasked were never read, so they are written only where no row exists (a
    // tombstone or an expired row means the key was touched meanwhile, so the source value may be outdated), and held
    // by the core itself under the write registry rather than handed to Caffeine, which would insert them without the
    // version rule and unseen by messages announced during the load. Steps as for single keys
    // outcome: filled for the caller (see BulkOutcome). Absences are answered as for single keys (see load): trusted
    // ones at once, others after the store
    private CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> loadAll(Set<InternalKey<K>> requested,
                                                                           @Nullable AsyncBulkLoader<K, V> bulkLoader,
                                                                           Executor steps,
                                                                           BulkOutcome<K, V> outcome) {
        Set<InternalKey<K>> internalKeys = new LinkedHashSet<>();
        Set<InternalKey<K>> checked = new HashSet<>();
        for (InternalKey<K> internalKey : requested) {
            if (absenceTrusted(internalKey.hash())) {
                stats.increment(Counter.NEGATIVE_HIT);
                continue;
            }
            if (remembered(internalKey.hash())) {
                checked.add(internalKey);
            }
            internalKeys.add(internalKey);
        }
        if (internalKeys.isEmpty()) {
            return CompletableFuture.completedFuture(new LinkedHashMap<>());
        }
        return on(steps, () -> readAll(internalKeys, checked, outcome)).thenCompose(read -> {
            if (read == null) {
                // served unconfirmed, as held values are while the store does not answer
                stats.add(Counter.NEGATIVE_HIT, checked.size());
                Set<InternalKey<K>> unchecked = new LinkedHashSet<>(internalKeys);
                unchecked.removeAll(checked);
                return unchecked.isEmpty() ? CompletableFuture.completedFuture(new LinkedHashMap<>())
                        : sourceOnly(unchecked, bulkLoader, outcome.absentAtSource());
            }
            if (read.toLoad().isEmpty() || bulkLoader == null) {
                return CompletableFuture.completedFuture(read.result());
            }
            Map<K, InternalKey<K>> byKey = new LinkedHashMap<>();
            read.toLoad().keySet().forEach(internalKey -> byKey.put(internalKey.key(), internalKey));
            stats.add(Counter.SOURCE_LOAD, byKey.size());
            return call(() -> bulkLoader.loadAll(byKey.keySet())).thenComposeAsync(loaded -> {
                Map<? extends @Nullable K, ? extends @Nullable V> found =
                        requireNonNull(loaded, "loadAll returned null");
                read.toLoad().keySet().forEach(internalKey -> {
                    if (found.get(internalKey.key()) == null) {
                        outcome.absent().add(internalKey);
                    }
                });
                List<InternalKey<K>> conflicting = writeAll(internalKeys, read, byKey, found);
                if (conflicting.isEmpty()) {
                    return CompletableFuture.completedFuture(read.result());
                }
                AsyncSingleLoader<K, V> single = key -> call(() -> bulkLoader.loadAll(Set.of(key)))
                        .thenApply(values -> values.get(key));
                List<CompletableFuture<Void>> retries = conflicting.stream().map(internalKey ->
                    load(internalKey, single, null, steps, false).thenAccept(retried -> {
                        if (retried.value == null) {
                            return;
                        }
                        if (retried.cacheable) {
                            synchronized (read.result()) {
                                read.result().put(internalKey, retried.value);
                            }
                            if (needsRefresh(retried.age)) {
                                outcome.stale().add(internalKey);
                            }
                        } else {
                            outcome.uncached().put(internalKey, retried.value);
                        }
                    })).toList();
                return CompletableFuture.allOf(retries.toArray(new CompletableFuture[0]))
                        .thenApply(done -> read.result());
            }, steps);
        });
    }

    // what one read found: the values found, the version seen per key still to load, the epoch before it (theirs
    // in L1) and the invalidateAlls heard of by then
    private record BulkRead<K, V>(Map<InternalKey<K>, InternalValue<V>> result, Map<InternalKey<K>, Long> toLoad,
                                  int epoch, int clears) {
    }

    // the store step before the source; null if the store does not answer. checked: keys remembered absent while the
    // feed is down, loaded by nobody: a value in the store ends the absence, none confirms it. A value found that is
    // due for a refresh is added to the outcome's stale keys
    private @Nullable BulkRead<K, V> readAll(Set<InternalKey<K>> internalKeys, Set<InternalKey<K>> checked,
                                             BulkOutcome<K, V> outcome) {
        int readEpoch = epoch.get();
        int readClears = clears.get();
        Map<String, Row> rows;
        long sentAt = currentTime();
        try {
            rows = readRows(hashes(internalKeys));
        } catch (StoreException e) {
            return null;
        }
        Map<InternalKey<K>, InternalValue<V>> result = new LinkedHashMap<>();
        Map<InternalKey<K>, Long> toLoad = new LinkedHashMap<>();
        for (InternalKey<K> internalKey : internalKeys) {
            Row row = rows.get(internalKey.hash());
            V value = valueOf(row);
            if (row != null && value != null) {
                if (checked.contains(internalKey)) {
                    forgetAbsence(internalKey.hash()); // written elsewhere while no message could tell
                }
                result.put(internalKey, new InternalValue<>(value, row.version(), readEpoch, row.age(),
                        row.expiresAfter()).readSince(sentAt));
                if (needsRefresh(row.age())) {
                    outcome.stale().add(internalKey);
                }
            } else if (checked.contains(internalKey)) {
                stats.increment(Counter.NEGATIVE_HIT);
            } else {
                toLoad.put(internalKey, row == null ? 0L : row.version());
            }
        }
        stats.add(Counter.STORE_HIT, result.size());
        stats.add(Counter.STORE_MISS, toLoad.size());
        return new BulkRead<>(result, toLoad, readEpoch, readClears);
    }

    // the store step after the source: one conditional write; fills the result and returns the keys to start over
    private List<InternalKey<K>> writeAll(Set<InternalKey<K>> internalKeys, BulkRead<K, V> read,
                                          Map<K, InternalKey<K>> byKey,
                                          Map<? extends @Nullable K, ? extends @Nullable V> loaded) {
        Map<InternalKey<K>, InternalValue<V>> result = read.result();
        Map<InternalKey<K>, Long> toLoad = read.toLoad();
        List<Write> writes = new ArrayList<>();
        List<InternalKey<K>> extras = new ArrayList<>();
        Map<String, InternalKey<K>> written = new LinkedHashMap<>();
        Map<String, V> values = new LinkedHashMap<>();
        Map<String, Long> versions = new LinkedHashMap<>();
        Map<String, Write> byHash = new LinkedHashMap<>();
        // the user's map: a null key or value in it is skipped
        loaded.forEach((key, value) -> {
            if (key == null || value == null) {
                return;
            }
            InternalKey<K> internalKey = byKey.containsKey(key) ? byKey.get(key) : hasher.wrap(key);
            if (internalKeys.contains(internalKey) && !toLoad.containsKey(internalKey)) {
                return; // already answered by the store
            }
            Long seen = toLoad.get(internalKey);
            if (seen == null) {
                extras.add(internalKey);
            }
            long version = seen == null || seen == 0 ? clock.fresh() : clock.next(seen);
            Write write = createdWrite(internalKey, value, version);
            write = seen == null || seen == 0 ? write.ifMissing() : write.ifVersion(seen);
            writes.add(write);
            byHash.put(internalKey.hash(), write);
            written.put(internalKey.hash(), internalKey);
            values.put(internalKey.hash(), value);
            versions.put(internalKey.hash(), version);
        });
        // the extras are writes in flight until they are held (see release)
        int writeEpoch = read.epoch();
        extras.forEach(this::reserve);
        Set<String> conflicts;
        long sentAt = currentTime();
        // an invalidateAll since the read, checked as for a single load (see writeLoaded): nothing is written, the
        // requested values go to the caller held unconfirmed, as when the store does not answer, so that the first read
        // checks them (the store has none of them), and the extras are dropped. Not loaded again one by one, which
        // would call the source once per key of a bulk load
        try {
            if (clears.get() != read.clears()) {
                stats.add(Counter.CONFLICT, values.size());
                values.forEach((hash, value) -> {
                    InternalKey<K> internalKey = written.get(hash);
                    if (toLoad.containsKey(internalKey)) {
                        result.put(internalKey, valueAt(value, InternalVersion.UNCONFIRMED, UNCONFIRMED));
                    }
                });
                return List.of();
            }
            try {
                WriteResult outcome = writes.isEmpty() ? WriteResult.allApplied()
                        : guard.write(() -> store.write(writes));
                conflicts = outcome.refused();
                // at the versions the store reports
                writes.forEach(write -> versions.put(write.hash(), outcome.version(write)));
            } catch (StoreException e) {
                values.forEach((hash, value) -> {
                    InternalKey<K> internalKey = written.get(hash);
                    if (toLoad.containsKey(internalKey)) {
                        result.put(internalKey, InternalValue.written(value, InternalVersion.UNCONFIRMED, UNCONFIRMED,
                                requireNonNull(byHash.get(hash)), sentAt));
                    }
                });
                return List.of();
            }
            stats.add(Counter.CONDITIONAL_WRITE, writes.size());
            stats.add(Counter.CONFLICT, conflicts.size());
            written.forEach((hash, internalKey) -> {
                if (!conflicts.contains(hash) && !toLoad.containsKey(internalKey)) {
                    hold(internalKey, InternalValue.written(requireNonNull(values.get(hash)),
                            requireNonNull(versions.get(hash)), writeEpoch, requireNonNull(byHash.get(hash)), sentAt));
                }
            });
        } finally {
            extras.forEach(this::release);
        }
        // a requested key that conflicted was written or invalidated elsewhere since the read: loaded again on its own,
        // which reads it first
        List<InternalKey<K>> conflicting = new ArrayList<>();
        written.forEach((hash, internalKey) -> {
            if (!toLoad.containsKey(internalKey)) {
                return;
            }
            if (conflicts.contains(hash)) {
                conflicting.add(internalKey);
            } else {
                result.put(internalKey, InternalValue.written(requireNonNull(values.get(hash)),
                        requireNonNull(versions.get(hash)), writeEpoch, requireNonNull(byHash.get(hash)), sentAt));
            }
        });
        // unmodifiable, as the early answers (List.of)
        return List.copyOf(conflicting);
    }

    // messages (ordering rules 2 and 4): applied only to held values older than the announced version; a message
    // below the held version makes the store decide (see apply)

    // with the maximum age for the store only, an expiry is the end of the maximum age in the store, not a change:
    // counted and ignored, the copies stay (see read for the atomic methods)
    private boolean ignoredExpiry(Change message) {
        if (!maximumAgeForStoreOnly || message.kind() != Change.Kind.EXPIRED) {
            return false;
        }
        stats.increment(Counter.EXPIRED_MESSAGE);
        stats.increment(Counter.IGNORED_MESSAGE);
        return true;
    }

    // a message of the heartbeat or of the control row, applied, or of another reserved row (the shared size, the
    // maintenance, one a later version adds), ignored: false for a message of a key
    private boolean appliedAsSignal(Change message) {
        if (InternalHeartbeat.HASH.equals(message.hash())) {
            if (heartbeat != null) {
                heartbeat.received(message.version(), requireNonNull(delivery).queuedAt());
            }
            return true;
        }
        if (!Store.CONTROL_HASH.equals(message.hash())) {
            return message.hash().startsWith("#");
        }
        // the control row written: an invalidateAll, here or elsewhere; one told again at the version applied last is
        // skipped. Only that very version, not every lower one: a message received before a gap may come after it
        // (ChangeListener), and after a failover that set the store's sequence back, the version of one lost with the old
        // server hid every later invalidateAll below it (the review, 2026-12-24). A lower one costs a pass.
        // Safe to skip one applied already: whatever L1 holds now was decided after that control row was written (a
        // message of an earlier write is older than what is held, and a read hides the rows written before it)
        if (controlVersion.getAndSet(message.version()) == message.version()) {
            stats.increment(Counter.IGNORED_MESSAGE);
            return true;
        }
        stats.increment(Counter.INVALIDATED_ALL_MESSAGE);
        // the epoch, so that every copy is checked before it is served again; then the pass, whose first read tells
        // the kind from the control row (VISION.md, "Refill while serving"): a full invalidateAll clears L1, a
        // backdated one keeps it hot, every copy the store still has confirmed. The epoch, not only a clear, also for a
        // full one: a read through the store (getIfPresent) installs after it read, with no future in L1 a clear would
        // remove, so a value it read before the cut-off would stay trusted (found by InternalInterleavingTest)
        epoch.incrementAndGet();
        clears.incrementAndGet();
        invalidations.incrementAndGet();
        // the allowance, as after its own (invalidateAll): a write right after the control row may be stamped at or
        // before it and hidden. A full one's pass drops the copies from before the epoch now, its message's, once a
        // read has told the kind, and checks those installed since
        distrust(store.clockAllowance(), epoch.get());
        return true;
    }

    @SuppressWarnings("FutureReturnValueIgnored") // the check of a load in flight is attached for its effect
    private void apply(List<Change> messages) {
        // read once per batch and key, whatever the number of messages for it (duplicates, several writes)
        Set<String> toRead = new LinkedHashSet<>();
        Map<InternalKey<K>, InternalValue<V>> toCheck = new LinkedHashMap<>();
        for (Change message : messages) {
            // an Error from here on leaves the batch applied in part, which the delivery reports as a gap
            environment.failurePoint("applying a message");
            clock.observe(message.version());
            if (appliedAsSignal(message) || ignoredExpiry(message)) {
                continue;
            }
            stats.increment(switch (message.kind()) {
                case WRITTEN -> Counter.WRITTEN_MESSAGE;
                case INVALIDATED -> Counter.INVALIDATED_MESSAGE;
                case EXPIRED -> Counter.EXPIRED_MESSAGE;
            });
            String hash = message.hash();
            long version = message.version();
            // before L1 is looked at, so that an operation in flight either sees the minimum or has installed already
            boolean reserved = reservations.computeIfPresent(hash, (key, reservation) -> reservation.raised(version))
                    != null;
            InternalKey<K> lookup = InternalKey.lookup(hash);
            // a message is no access of the copy: decided on the value read quietly (heldQuietly); the future is
            // looked up only for an entry without a finished value, a load or put in flight
            InternalValue<V> value = heldQuietly(lookup);
            CompletableFuture<InternalValue<V>> held = value != null || !l1.asMap().containsKey(lookup) ? null
                    : peek(lookup);
            if (held != null && held.isDone()) {
                // finished between the two lookups
                value = completedValue(held);
            }
            if (held != null && !held.isDone()) {
                if (!reserved && !(held instanceof PendingPut)) {
                    // a load in flight not reserved yet (it reserves right after its future entered L1): dropped, its
                    // waiters still get its value, and its owner does not hold it
                    l1.asMap().remove(lookup, held);
                }
                // reserved: checked when its owner releases it. A put's future pending, its write not started yet,
                // stays: the write applies above whatever version is stored, so this message announces an older
                // one (dropping it lost the put here: found 2026-11-16, its own echo of an earlier write, late)
            } else if ((value != null || held != null) && !reserved) {
                // with an operation in flight, decided when it ends (release applies the version rule): its own echo,
                // often faster than the commit to L1, then costs neither a drop nor a population read. Held != null
                // here: a future that failed, older than any version
                if (value != null && InternalVersion.atLeast(value.version(), version)) {
                    stats.increment(Counter.IGNORED_MESSAGE);
                    if (value.version() > version) {
                        // a message below the held version: usually an earlier write announced late (an echo of
                        // this instance's own, reordered). But a row deleted without a tombstone (evicted, pruned
                        // to size) loses its version, and a write after that applies at whatever its writer
                        // proposed, possibly below what is held here (the same millisecond, the clocks' skew):
                        // ignored, it would leave this value held for good. The store decides by the version it
                        // holds now: the same is kept, any other dropped (VISION.md, "In-memory store profiles",
                        // dimension 6)
                        toCheck.put(lookup, value);
                    }
                } else if (message.kind() == Change.Kind.WRITTEN && distributionMode == DistributionMode.UPDATE) {
                    stats.increment(toRead.add(hash) ? Counter.REPLACED : Counter.IGNORED_MESSAGE);
                } else {
                    stats.increment(switch (message.kind()) {
                        case INVALIDATED -> Counter.INVALIDATED;
                        case EXPIRED -> Counter.EXPIRED;
                        default -> Counter.REPLACED;
                    });
                    removeIfOlder(lookup, version);
                }
            }
            if (message.kind() == Change.Kind.WRITTEN) {
                // after the minimum version above, so that a load recording an absence meanwhile sees one or the other
                forgetAbsence(hash);
            }
        }
        environment.failurePoint("after applying the messages");
        if (!toRead.isEmpty()) {
            populate(new ArrayList<>(toRead));
        }
        // a message below the held version said the row changed under a version the store no longer holds: decided by a
        // check, and where it cannot be made (the store not answering), the copies go, so that the next read asks the
        // store. Kept, as they were before 2026-12-15, they stayed trusted with nothing left to check them, served until
        // their expiry while the store held the newer value (found by the specification's convergence check, the
        // deterministic simulation's MongoDB profile with size pruning: the row lost, written again below a copy from a
        // clock ahead, and the check's read failing)
        if (!toCheck.isEmpty() && (guard.isOpen()
                || check(toCheck, epoch.get(), KEEP_ALL, distributionMode == DistributionMode.UPDATE)
                == Checked.UNREAD)) {
            toCheck.forEach(this::removeHeld);
        }
    }

    // population: holders read the new rows in one query and take what they hold, under the version rule
    private void populate(List<String> hashes) {
        stats.add(Counter.POPULATION_READ, hashes.size());
        // the epoch before the read: a value read before an invalidateAll here is held untrusted
        int readEpoch = epoch.get();
        Map<String, Row> read;
        long sentAt = currentTime();
        try {
            read = readRows(hashes);
        } catch (StoreException e) {
            hashes.forEach(hash -> removeIfOlder(InternalKey.lookup(hash), InternalVersion.ANYTHING));
            return;
        }
        for (String hash : hashes) {
            InternalKey<K> lookup = InternalKey.lookup(hash);
            Row row = read.get(hash);
            V value = valueOf(row);
            if (row == null || value == null) {
                removeIfOlder(lookup, row == null ? InternalVersion.ANYTHING : row.version());
            } else {
                install(lookup, new InternalValue<>(value, row.version(), readEpoch, row.age(), row.expiresAfter())
                        .readSince(sentAt), false, false);
            }
        }
    }

    // what L1 may hold for a key is at least the given version, as a message would be applied: a removal by this
    // instance at its tombstone's, or a read that found none at its row's; also a write in flight here that commits
    // an older value after it drops that value (release), since without a value nothing in L1 holds the version
    // (and without distribution no message would ever correct it). A load in flight is dropped too, as Caffeine's
    // remove discards it after it completed: its waiters still get its value, and its owner holds it only if the key
    // is still there (see runLoad)
    private void dropOlder(InternalKey<K> internalKey, long version) {
        dropOlder(internalKey, version, true);
    }

    // as above, a load in flight dropped only with inFlightToo
    private void dropOlder(InternalKey<K> internalKey, long version, boolean inFlightToo) {
        withReservation(internalKey.hash(), (hash, reservation) -> {
            // the entry kept is not looked up as an access (heldAtLeast); one that is dropped is, which it outlives
            // by nothing
            if (!heldAtLeast(internalKey, version)) {
                CompletableFuture<InternalValue<V>> current = peek(internalKey);
                while (current != null && (isLandedBelow(current, version) || (!isStanding(current)
                        && ((inFlightToo && !current.isDone()) || isOlder(current, version))))
                        && !l1.asMap().remove(internalKey, current)) {
                    current = peek(internalKey);
                }
            }
            return reservation == null ? null : reservation.raised(version);
        });
    }

    // compare-and-swap like install, for the same reason; as dropOlder, a kept entry is not looked up as an access
    private void removeIfOlder(InternalKey<K> lookup, long version) {
        if (heldAtLeast(lookup, version)) {
            return;
        }
        CompletableFuture<InternalValue<V>> current = peek(lookup);
        while (current != null && isOlder(current, version) && !l1.asMap().remove(lookup, current)) {
            current = peek(lookup);
        }
    }

    // whether L1 holds a finished value of at least the version for the key, or nothing: then neither dropOlder nor
    // removeIfOlder has anything to remove. Read quietly (heldQuietly), as these run for messages and checks
    private boolean heldAtLeast(InternalKey<K> internalKey, long version) {
        InternalValue<V> value = heldQuietly(internalKey);
        return value != null ? InternalVersion.atLeast(value.version(), version)
                : !l1.asMap().containsKey(internalKey);
    }

    // removes the copy if L1 still holds it (a check that dropped it): its future is looked up only for the removal,
    // as an access the copy does not outlive
    private void removeHeld(InternalKey<K> internalKey, InternalValue<V> value) {
        CompletableFuture<InternalValue<V>> current = peek(internalKey);
        if (current != null && completedValue(current) == value) {
            l1.asMap().remove(internalKey, current);
        }
    }

    // a completed value older than the version; a failed or empty future counts as older, a load in flight does not
    private static <V> boolean isOlder(CompletableFuture<InternalValue<V>> future, long version) {
        if (!future.isDone()) {
            return false;
        }
        if (future.isCompletedExceptionally()) {
            return true;
        }
        InternalValue<V> value = completedValue(future);
        return value == null || !InternalVersion.atLeast(value.version(), version);
    }

    // delivery is back after a loss: the one step that makes the subscription count as up again. A gap alone does not,
    // as a feed may report one behind a loss it was still delivering before
    private void resumed() {
        subscriptionUp = true;
        feedGap();
    }

    // a gap the feed reports, not the one that ends a silence: the beat on its way may be among what was missed
    private void feedGap() {
        if (heartbeat != null) {
            heartbeat.reestablished();
        }
        gap();
    }

    // messages may have been missed, delivery continues. Everything held becomes unconfirmed (the epoch moves on) and is
    // checked against the store on its next read and by a background pass; every change after the check arrives as a
    // message, unless the subscription is lost, where every read checks its copy anyway
    private void gap() {
        // an Error may come here too (the heap full for a moment): the delivery tries the gap again (InternalDelivery)
        environment.failurePoint("a gap");
        // what was heard of the control row may be gone from the store's history (a failover losing it, another
        // primary): a later invalidateAll may come at a version at or below it (a store's own sequence set back) and
        // must still apply, so the next one is taken whatever its version; at worst an echo clears once more
        controlVersion.set(Long.MIN_VALUE);
        // the epoch before anything that may fail (an Error, the heap full for a moment): the copies are distrusted
        // then whatever follows, each checked on its read. Before the absences too: a load recording an absence after
        // the set was cleared then sees the new epoch
        epoch.incrementAndGet();
        clears.incrementAndGet();
        stats.increment(Counter.GAP);
        gapsTold.incrementAndGet();
        if (absences != null) {
            absences.invalidateAll();
        }
        distrust(Duration.ZERO, KEEP_ALL);
    }

    // the one way the copies are distrusted beyond the epoch's move at once (each caller's, where its order matters): an
    // invalidateAll (its own, announced, backdated), a store clock behind the cut-off (aheadOfClock), a gap. Once settle
    // has passed (the store clock's allowance, or the wait for its clock), a pass on the store executor moves the epoch
    // at its start, so that it checks every copy installed until then too, and checks them in batches, the copies below
    // dropBelow dropped until a read has told the kind of an announced invalidateAll. At its start, not when scheduled:
    // a failover onto a store's clock behind its cut-off hides a write stamped meanwhile, and the instance's own copy of
    // it, installed after a gap's epoch and before its pass, counted as confirmed and was served while every other
    // instance found nothing (found 2026-12-14 by the deterministic simulation once its store executor deferred tasks:
    // the pass ran 21 ms after the gap, the store's clock past the cut-off again by then, so aheadOfClock had nothing to
    // see). Counted from now (revalidations), so that an instance waiting for quiescence waits for it too
    private void distrust(Duration settle, int dropBelow) {
        revalidations.incrementAndGet();
        if (settle.isZero() || settle.isNegative()) {
            revalidateInBackground(dropBelow);
        } else {
            InternalMaintenance.scheduleOnce(environment, () -> revalidateInBackground(dropBelow), settle);
        }
    }

    // counted by the caller (revalidations), uncounted when done
    private void revalidateInBackground(int dropBelow) {
        try {
            storeExecutor.execute(() -> {
                try {
                    revalidateAll(epoch.incrementAndGet(), dropBelow);
                } finally {
                    revalidations.decrementAndGet();
                }
            });
        } catch (RejectedExecutionException e) {
            // closed meanwhile: nothing left to check
            revalidations.decrementAndGet();
        }
    }

    // delivery stopped: until it is resumed, every access checks the held version against the store
    private void lost() {
        // counted once in effect: whoever sees the count sees the cache degraded
        subscriptionUp = false;
        stats.increment(Counter.INTERRUPTION);
        superviseResume();
    }

    // supervising the subscription (VISION.md, "Supervision"): resume() at once, then with backoff (from 250 ms,
    // doubling, at most 30 s, with jitter) until delivery is back. Every resume is a gap: what was written meanwhile
    // may not be delivered, so what is held is checked against the store
    private void superviseResume() {
        losses.incrementAndGet();
        if (!closed && subscribed && resuming.compareAndSet(false, true)) {
            resumeDelayMillis = RESUME_MIN_MILLIS;
            execute(this::attemptResume);
        }
    }

    @SuppressWarnings("java:S1181") // an error must not end the attempts for good
    private void attemptResume() {
        ChangeSubscription current = subscription;
        InternalDelivery queue = delivery;
        if (closed || current == null || queue == null) {
            resuming.set(false);
            return;
        }
        long seen = losses.get();
        long reported = queue.losses();
        // a cache started without its store: its feed cannot resume before the connect, which says so itself
        boolean connectedBefore = pending == null || pending.isConnected();
        try {
            current.resume();
            if (!queue.onResumed(reported)) {
                // lost again while resuming, as on a connection broken at once: not resumed, and its gap, queued behind
                // that loss, would make the dead feed count as up (found by the review of 2026-12-11)
                throw new StoreException("lost again at once", null, false, true);
            }
        } catch (RuntimeException | Error e) {
            long delay = resumeDelayMillis;
            resumeDelayMillis = Math.min(RESUME_MAX_MILLIS, delay * 2);
            // the cause with its stack trace on the first failed attempt of an outage (the delay still the least), the
            // attempts after it a line each: an outage of minutes logged a trace every 30 s (found: the deterministic
            // property test spent seconds printing them)
            String failed = name + ": Resuming the change feed failed; trying again in " + delay + " ms";
            if (connectedBefore && delay == RESUME_MIN_MILLIS) {
                LOGGER.log(System.Logger.Level.WARNING, failed, e);
            } else if (connectedBefore) {
                LOGGER.log(System.Logger.Level.WARNING, failed + ": " + e.getMessage());
            }
            if (!closed) {
                resumeTask.set(InternalMaintenance.schedule(environment, () -> execute(this::attemptResume),
                        Duration.ofMillis(delay)));
                if (!connectedBefore && requireNonNull(pending).isConnected()) {
                    resumeNow(); // connected while this attempt failed: at once rather than after the backoff
                }
            }
            return;
        }
        LOGGER.log(System.Logger.Level.INFO, name + ": The change feed resumed");
        resuming.set(false);
        if (losses.get() != seen) {
            // lost again while resuming: the resumed delivery may be the lost one
            superviseResume();
        }
    }

    // an attempt to resume on the store executor; refused, again a little later, and an executor shut down ends the
    // supervision with the cache
    private void execute(Runnable attempt) {
        try {
            storeExecutor.execute(attempt);
        } catch (RejectedExecutionException e) {
            if (closed || InternalExecutors.isShutdown(storeExecutor)) {
                resuming.set(false);
            } else {
                resumeTask.set(environment.schedule(() -> execute(attempt), REFUSED_RETRY));
            }
        }
    }

    // whether the changes come from polls (InternalHeartbeat#exact). Asked each time: a cache started without its store
    // knows only once it is connected (found by the review of 2026-12-11: such a polled cache took its feed for silent
    // whenever another instance's beat came between its own and the next poll)
    private boolean isPolled() {
        return subscription instanceof InternalPollingStore.PollStatus polls && polls.isPolled();
    }

    // a beat missed: the feed may deliver nothing, without having said so. Re-established like a lost one; trusted
    // again only after a gap
    private void silenced() {
        stats.increment(Counter.INTERRUPTION);
        stats.increment(Counter.SILENCE);
        LOGGER.log(System.Logger.Level.WARNING, name + ": The change feed seems silent (no heartbeat arrived in time); "
                + "it is re-established, and until then every read checks its copy against the store");
        superviseResume();
    }

    // another beat missed since: the feed was re-established and is silent again. Re-established once more, unless an
    // attempt is on its way already (which would then count as lost again, and be repeated for nothing)
    private void stillSilent() {
        if (!resuming.get()) {
            superviseResume();
        }
    }

    // the feed delivers, as far as this instance knows: neither reported interrupted nor silent, nor, where it is
    // polled, its latest poll failed. A failed poll misses nothing yet (the next one covers its window, and a loss is
    // reported only past the grace period), but changes made meanwhile arrive only once a poll succeeds: until then,
    // as for a feed interrupted, every read checks its copy (README, "Distribution interrupted"); otherwise copies
    // stayed trusted until the heartbeat noticed the silence, about three intervals later
    private boolean feedUp() {
        return subscriptionUp && !(subscription instanceof InternalPollingStore.PollStatus polls && polls.isFailing())
                && (heartbeat == null || !heartbeat.isSilent());
    }

    private boolean isTrusted(InternalValue<V> value) {
        return feedUp() && value.epoch() == epoch.get();
    }

    // and not below a version announced while an operation on the key is in flight, whose message leaves the copy to it
    // (apply): held as it was until that ended, the old value was served for as long as a compute's function or a
    // hanging store call took (the audit's second round, 2026-12-25)
    private boolean isTrusted(InternalKey<K> internalKey, InternalValue<V> value) {
        if (!isTrusted(value)) {
            return false;
        }
        if (reservations.isEmpty()) {
            return true; // before the key's hash string, which a hit would build for this alone
        }
        Reservation reservation = reservations.get(internalKey.hash());
        return reservation == null || reservation.minimum() == Reservation.NONE
                || InternalVersion.atLeast(value.version(), reservation.minimum());
    }

    // revalidation on read: a held value not trusted is checked against the store; kept and confirmed if the store
    // still has it (stillStored), replaced by what the store has otherwise, or dropped where it has no value (null:
    // the caller treats it as a miss). While the store does not answer, it is served unconfirmed
    @SuppressWarnings("java:S2589") // a future of L1 completes with null where nothing was found (see joinHeld)
    private @Nullable InternalValue<V> confirmOrDrop(InternalKey<K> internalKey,
                                                     CompletableFuture<InternalValue<V>> held) {
        return confirmOrDrop(internalKey, joinHeld(held));
    }

    // the same for a value held (read quietly by a caller that is no access of it, containsKey), dropped by removeHeld
    private @Nullable InternalValue<V> confirmOrDrop(InternalKey<K> internalKey, @Nullable InternalValue<V> value) {
        if (value == null || isTrusted(internalKey, value)) {
            return value;
        }
        // also while the guard is open: it refuses at once, or lets this check through as its probe, which is how
        // a read notices the store is back (otherwise only maintenance did, up to its interval later, serving a value
        // the store no longer had meanwhile: found by the failover test that loses a write)
        int current = epoch.get();
        reserve(internalKey);
        try {
            Map<String, Row> rows;
            long sentAt = currentTime();
            try {
                rows = readRows(List.of(internalKey.hash()));
            } catch (StoreException e) {
                return value;
            }
            Row row = rows.get(internalKey.hash());
            if (stillStored(row, value)) {
                stats.increment(Counter.REVALIDATION_KEPT);
                value.confirm(current);
                capToRow(internalKey, value, row, sentAt);
                return value;
            }
            stats.increment(Counter.REVALIDATION_DROPPED);
            removeHeld(internalKey, value);
            // the row just read answers the read: held as readThrough holds it, so that the caller does not read it
            // again (it did, a second round trip for every copy changed while delivery was interrupted). Removed first
            // rather than replaced by the version rule: after a failover that lost a write, the store may hold other
            // bytes at the held version, which that rule would keep (see stillStored). Where the store has no value,
            // the caller reads through as before
            V read = valueOf(row);
            return row == null || read == null ? null : holdRead(internalKey, row, read, current, sentAt);
        } finally {
            release(internalKey);
        }
    }

    // whether the store still has the held value: a value row at its version, holding the same bytes. The version alone
    // does not tell: a failover that lost a write lets a store assigning versions (Redis, MongoDB), onto a clock no
    // further than the old primary's, give a later write the lost write's very version, which a holder of the lost
    // value would take for its own (found 2026-11-10, InternalStoreProfileTest). Compared serialized: as the store
    // holds it, or else as the serializer writes what it reads, since a store holding JSON natively returns it in a
    // form of its own (PostgreSQL's jsonb, MongoDB's documents: spacing, key order). Never by equals, which an entity
    // may answer by its id alone; a serializer not stable byte for byte, or a map whose keys the store reordered, only
    // costs a reload
    private boolean stillStored(@Nullable Row row, InternalValue<V> held) {
        if (row == null || row.state() != State.VALUE || row.version() != held.version()) {
            return false;
        }
        byte[] stored = requireNonNull(row.value());
        try {
            byte[] serialized = valueSerializer.serialize(held.value());
            return Arrays.equals(stored, serialized)
                    || Arrays.equals(valueSerializer.serialize(valueSerializer.deserialize(stored)), serialized);
        } catch (InternalSerializer.SerializationException e) {
            return false;
        }
    }

    // whether a value read and a value held are the same, serialized as the store holds them (see stillStored)
    boolean sameContent(@Nullable V read, @Nullable V held) {
        if (read == null || held == null) {
            return false;
        }
        try {
            return Arrays.equals(valueSerializer.serialize(read), valueSerializer.serialize(held));
        } catch (InternalSerializer.SerializationException e) {
            return false;
        }
    }

    // the same for several keys, in one query; a copy the store has a newer value for is replaced by it, as the
    // caller reads it next anyway; afterwards the dropped ones are missing from L1
    private void confirmOrDropAll(List<InternalKey<K>> internalKeys) {
        Map<InternalKey<K>, InternalValue<V>> toCheck = new LinkedHashMap<>();
        for (InternalKey<K> internalKey : internalKeys) {
            InternalValue<V> value = completedValue(peek(internalKey));
            if (value != null && !isTrusted(internalKey, value)) {
                toCheck.put(internalKey, value);
            }
        }
        // also while the guard is open, as its probe (see confirmOrDrop)
        if (toCheck.isEmpty()) {
            return;
        }
        check(toCheck, epoch.get(), KEEP_ALL, true);
    }

    // what a check came to: the store did not answer, or the copies were checked
    private enum Checked { UNREAD, CHECKED }

    // dropBelow (not KEEP_ALL): the control row read with the copies tells the kind of an announced invalidateAll, and
    // a full one's drops every copy from before its message without a check, as clearing L1 then would have (a
    // backdated one keeps L1, VISION.md "Refill while serving"); the copies installed since are checked as any.
    // replace: a copy the store has a newer value for is replaced by the row read instead of dropped (replaceWithRead),
    // on a read, whose caller would read it next, and in UPDATE mode, whose messages replace copies the same way: a
    // check after a gap catches up on the messages missed, to the same effect as they would have had
    // The copies are given as values, read quietly by the background callers: a check is no access of them (L1's future
    // of a copy is looked up only to drop it, removeHeld)
    private Checked check(Map<InternalKey<K>, InternalValue<V>> toCheck, int confirmingEpoch, int dropBelow,
                          boolean replace) {
        Map<String, Row> read;
        long sentAt = currentTime();
        try {
            read = readWithControl(hashes(toCheck.keySet()));
        } catch (StoreException e) {
            return Checked.UNREAD;
        }
        if (dropBelow != KEEP_ALL && isFull(read.get(Store.CONTROL_HASH))) {
            dropOlder(dropBelow);
            sizeAfterFullInvalidateAll();
            toCheck.values().removeIf(value -> value.epoch() < dropBelow);
        }
        Map<String, Row> rows = visible(read);
        toCheck.forEach((internalKey, value) -> {
            Row row = rows.get(internalKey.hash());
            if (stillStored(row, value)) {
                stats.increment(Counter.REVALIDATION_KEPT);
                value.confirm(confirmingEpoch);
                capToRow(internalKey, value, row, sentAt);
            } else {
                stats.increment(Counter.REVALIDATION_DROPPED);
                if (replace) {
                    replaceWithRead(internalKey, row, confirmingEpoch, sentAt);
                }
                // dropped, unless just replaced: then the key holds another value, which this leaves alone
                removeHeld(internalKey, value);
            }
        });
        return Checked.CHECKED;
    }

    // a copy the store holds a newer value for, replaced by the row read, as populate replaces a copy in UPDATE mode:
    // under the version rule, never inserted (the key may have gone meanwhile), so that a message or removal racing
    // the read wins without a reservation. The rule keeps a copy at least as new, so a row at the copy's own version
    // holding other bytes (a failover that lost a write, see stillStored) replaces nothing; the caller drops the copy
    // then, as where the store has no value
    private void replaceWithRead(InternalKey<K> internalKey, @Nullable Row row, int readEpoch, long sentAt) {
        V read = valueOf(row);
        if (row != null && read != null) {
            install(internalKey, new InternalValue<>(read, row.version(), readEpoch, row.age(), row.expiresAfter())
                    .readSince(sentAt), false, false);
        }
    }

    // the copies installed before the epoch given (an announced full invalidateAll's message), each removed unless
    // replaced meanwhile; loads in flight complete at their older epoch and are checked then
    private void dropOlder(int epochBefore) {
        l1.asMap().forEach((internalKey, future) -> {
            InternalValue<V> value = completedValue(future);
            if (value != null && value.epoch() < epochBefore) {
                l1.asMap().remove(internalKey, future);
            }
        });
    }

    // the background pass (distrust): checks everything held in batches, rate-limited so that it does not load a store
    // that has just recovered; stops when a newer move of the epoch starts a pass of its own, or the store stops
    // answering. The control row read even where nothing is held: a failover reports a gap and may have moved the store
    // onto a clock behind its cut-off (aheadOfClock), which an instance that only writes would otherwise never read; one
    // row per pass
    @SuppressWarnings("java:S1181") // an error ends this pass as a failure does
    private void revalidateAll(int revalidating, int dropBelow) {
        try {
            if (!revalidateBatches(revalidating, dropBelow) && !closed && !guard.isOpen()) {
                // nothing held to check: the control row alone, still telling a full invalidateAll announced (the
                // size 0 at once, as where copies are held; it stayed at the count from before until the next
                // refresh: the audit by bug class, 2026-12-14, candidate B)
                check(new LinkedHashMap<>(), revalidating, dropBelow, false);
            }
        } catch (RuntimeException | Error e) {
            // e.g. the store closed meanwhile: the next read of each value checks it anyway
        }
        if (!closed && guard.isOpen() && epoch.get() == revalidating) {
            // stopped by the guard, tried again once it lets a probe through. Ended for good, the pass's control row
            // was never read where it is needed most: a failover reports its gap as soon as the feed is back, often
            // before any call has closed the guard, and may have moved the store onto a clock behind its cut-off,
            // which an instance only writing never reads otherwise (aheadOfClock; the audit by bug class, 2026-12-14,
            // candidate B: "a gap's pass skips the copies and the control row while the guard is open")
            InternalMaintenance.scheduleOnce(environment, () -> onStoreExecutor(() -> revalidateOnceAnswering(
                    revalidating, dropBelow)), Duration.ofNanos(InternalStoreGuard.SUSPENSION_NANOS));
        }
    }

    // the pass the guard stopped, again unless a newer one started meanwhile: the control row read first as the
    // guard's probe (refused until one is due), so that a store answering again closes the guard for the pass
    private void revalidateOnceAnswering(int revalidating, int dropBelow) {
        if (closed || epoch.get() != revalidating) {
            return;
        }
        if (guard.isOpen()) {
            try {
                readRows(List.of());
            } catch (RuntimeException e) {
                // refused or failed: still open, tried again by revalidateAll
            }
        }
        revalidateAll(revalidating, dropBelow);
    }

    // dropBelow until a read has told the kind (check); returns whether a batch was read (with the control row)
    private boolean revalidateBatches(int revalidating, int dropBelow) {
        int dropping = dropBelow;
        boolean read = false;
        // the keys only, as values held now may be replaced before their batch: each read quietly when it comes, as a
        // pass over every copy must not count as an access of each (moving it in the access order, extending its
        // expireAfterAccess)
        List<InternalKey<K>> held = new ArrayList<>(l1.asMap().keySet());
        for (int from = 0; from < held.size(); from += REVALIDATION_BATCH) {
            if (closed || epoch.get() != revalidating || guard.isOpen()) {
                return read;
            }
            Map<InternalKey<K>, InternalValue<V>> batch = new LinkedHashMap<>();
            for (InternalKey<K> internalKey : held.subList(from, Math.min(held.size(), from + REVALIDATION_BATCH))) {
                InternalValue<V> value = heldQuietly(internalKey);
                if (value != null && value.epoch() < revalidating) {
                    batch.put(internalKey, value);
                }
            }
            if (!batch.isEmpty()) {
                read = true;
                if (check(batch, revalidating, dropping, distributionMode == DistributionMode.UPDATE)
                        == Checked.CHECKED) {
                    dropping = KEEP_ALL;
                }
            }
            try {
                environment.sleep(Duration.ofMillis(REVALIDATION_PAUSE_MILLIS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return read;
            }
        }
        return read;
    }

    // whether the cache was built with a fixed expiry, so that it can be set (DistributedPolicy.FixedExpiry)
    boolean hasMaximumAge() {
        return ageBounded;
    }

    // whether the fixed expiry applies to the store only (StoreConfigurer#expireStoreOnlyAfterWrite)
    boolean maximumAgeForStoreOnly() {
        return maximumAgeForStoreOnly;
    }

    Duration maximumAge() {
        return maximumAge;
    }

    // whether the cache was built with the expiry per entry (StoreConfigurer#expireEverywhereAfter)
    boolean hasMaximumAgePerEntry() {
        return distributedExpiry != null;
    }

    DistributionMode distributionMode() {
        return distributionMode;
    }

    // how long an absence is remembered, null without negative caching
    @Nullable Duration negativeCaching() {
        return negativeCaching;
    }

    // the store's maximum age for this instance from now on: its reads (a row at least as old counts as missing), its
    // maintenance (which expires such rows in the store, announced) and, unless the age is for the store only, the
    // copies it holds (InternalExpiry#reapply). Instances may disagree while a change reaches them all: every atomic
    // decision is conditioned on the row's version, which a read of a row too old reports as well (Store#read), and
    // with the age for the store only, every instance's own age is at least six heartbeat intervals, all that read()
    // relies on. The shortest age expires the values for every instance, at the cost of loads
    void maximumAge(Duration maximumAge) {
        requireNonNull(maximumAge, "duration cannot be null");
        if (maximumAge.isNegative() || maximumAge.isZero()) {
            throw new IllegalArgumentException("duration must be positive");
        }
        // as StoreConfigurer#expireAfterWrite does
        Duration age = maximumAge.compareTo(StoreConfigurer.UNBOUNDED_AGE) > 0 ? StoreConfigurer.UNBOUNDED_AGE
                : maximumAge;
        if (maximumAgeForStoreOnly) {
            Duration minimum = InternalMaintenance.storeOnlyMinimumAge(heartbeatInterval);
            if (age.compareTo(minimum) < 0) {
                throw new IllegalArgumentException("expireStoreOnlyAfterWrite requires a duration of at least "
                        + "six heartbeat intervals (" + minimum + "), not " + age);
            }
        }
        this.maximumAge = age;
        // L1's expiry is this library's whenever the copies are bounded by the age (CaffeineConfigurer#caffeine), with
        // the maximum age for the store only those no store confirmed
        if (expiry != null) {
            if (maximumAgeForStoreOnly) {
                expiry.unconfirmedMaximumAge(InternalExpiry.nanos(age));
            } else {
                expiry.maximumAge(InternalExpiry.nanos(age));
            }
            expiry.reapply(l1.synchronous().policy());
        }
    }

    // whether the cache was built with a maximum size, so that it can be set (DistributedPolicy.MaximumSize)
    boolean hasMaximumSize() {
        return sizeBounded;
    }

    long maximumSize() {
        return maximumSize;
    }

    // the store's maximum size for this instance's maintenance from now on; instances that disagree prune to the
    // smallest
    void maximumSize(long maximumSize) {
        if (maximumSize <= 0) {
            throw new IllegalArgumentException("maximumSize must be positive");
        }
        this.maximumSize = maximumSize;
    }

    SynchronizationState state() {
        if (closed) {
            return SynchronizationState.CLOSED;
        }
        return guard.isOpen() || !feedUp() ? SynchronizationState.DEGRADED : SynchronizationState.SYNCHRONIZED;
    }

    // maintenance: expiry (announced), pruning to size and of old tombstones (silent), every interval, after a look at
    // the shared row, which is read for all caches of a table at once (InternalReservedReads), each taking its turn
    // then. Calls the store directly, not through the guard: it is how the guard learns that the store answers again.
    // While the guard is open, or where the row cannot be read, the run takes place unasked
    private final class MaintenanceLook implements InternalReservedReads.Member {

        @Override
        public boolean reads() {
            return !closed && !maintaining.get() && !guard.isOpen();
        }

        @Override
        public void read(@Nullable Row row, @Nullable String server) {
            maintainUnless(() -> maintainedElsewhere(row));
        }

        @Override
        public void notRead() {
            maintainUnless(() -> false);
        }

        // a run, unless another instance had one within the interval; none while one is still working off a backlog
        private void maintainUnless(BooleanSupplier elsewhere) {
            if (closed || !maintaining.compareAndSet(false, true)) {
                return;
            }
            boolean running = false;
            try {
                if (!elsewhere.getAsBoolean()) {
                    // one version for every row expired in this run, larger than every one seen (rows of a larger one
                    // are left)
                    long expiredVersion = clock.fresh();
                    running = true;
                    maintain(0, expiredVersion);
                }
            } finally {
                if (!running) {
                    maintaining.set(false);
                }
            }
        }

        // whether a run of another instance within the interval did what one here would do (VISION.md, "Maintenance
        // shared by every instance"): told by a reserved row, written before each run, with the bounds the run
        // enforces. The run is claimed here otherwise:
        // - no row, one that cannot be read, or one released after a failed run (a tombstone): nobody ran
        // - the claim still this instance's own: nobody else ran since, so its runs keep their rhythm whatever the
        //   clocks
        // - older than the interval by the store's clock, or written after now (the clock stepped back): due
        // - bounds less strict than this instance's (the bounds can be set per instance): that run left rows this one
        //   removes, so the strictest bound goes on winning, at its own instance's rhythm
        // The claim is conditioned on the row read, which may be a while old where other caches took their turns before
        // this one: refused, another instance claimed meanwhile, and its claim is read and judged once more. Should two
        // instances run at once all the same, that is safe (Store, "Idempotent maintenance"). An instance that dies in
        // its run is followed by the next one that finds its claim older than the interval, and one whose backlog takes
        // longer is joined by others.
        // Only ever a saving: where the row cannot be read or written the run takes place, and tells of the failure by
        // its own calls
        @SuppressWarnings("java:S1181") // an Error too (the heap full for a moment) must not end the maintenance
        private boolean maintainedElsewhere(@Nullable Row row) {
            try {
                // the guard opened since the row was read, which may be a while where other caches took their turns
                // first: what the store answered then says nothing about now, and closed the guard while the store was
                // down (the review, 2026-12-30). A run asks it, as in every round while the guard is open
                if (guard.isOpen()) {
                    return false;
                }
                if (covered(row)) {
                    guard.successBefore();
                    return true;
                }
                if (!claimMaintenance(row)) {
                    Row now = store.read(List.of(MAINTENANCE_HASH), Write.MAX_EXPIRY).get(MAINTENANCE_HASH);
                    if (covered(now)) {
                        guard.success();
                        return true;
                    }
                    claimMaintenance(now);
                }
            } catch (RuntimeException | Error e) {
                LOGGER.log(System.Logger.Level.DEBUG, name + ": Sharing the maintenance failed; it runs here", e);
            }
            return false;
        }

        private boolean covered(@Nullable Row row) {
            return row != null && row.version() != maintenanceClaim && !row.age().isNegative()
                    && row.age().compareTo(maintenanceInterval) < 0 && coversBounds(row);
        }

        // the row written before a run, only over the one read; false if another instance claimed it meanwhile
        private boolean claimMaintenance(@Nullable Row row) {
            Write claim = Write.value(MAINTENANCE_HASH, controlBytes(keySerializer.format()),
                    ("[" + boundAge() + "," + boundSize() + "]").getBytes(StandardCharsets.UTF_8),
                    row == null ? clock.fresh() : clock.next(row.version()));
            claim = row == null ? claim.ifMissing() : claim.ifVersion(row.version());
            WriteResult result = store.write(List.of(claim));
            if (result.isRefused(claim)) {
                return false;
            }
            maintenanceClaim = result.version(claim);
            return true;
        }
    }

    // after a failed run: the claim taken back, so that the next instance runs instead of taking this run for done (a
    // failure may be this instance's own, a missing right to delete, say). Only its own claim, conditioned on its
    // version; where that fails too, the others wait for the interval to pass. Also where the failure opened the guard,
    // which knows only this instance's failures: tried once per claim, and with the guard open none is made
    @SuppressWarnings("java:S1181") // see maintainedElsewhere
    private void releaseMaintenance() {
        long claim = maintenanceClaim;
        if (claim == 0) {
            return;
        }
        maintenanceClaim = 0;
        try {
            store.write(List.of(Write.tombstone(MAINTENANCE_HASH, clock.next(claim)).ifVersion(claim)));
        } catch (RuntimeException | Error e) {
            LOGGER.log(System.Logger.Level.DEBUG, name + ": Releasing the maintenance failed", e);
        }
    }

    // the maximum age a run here enforces: the rows' own times go with any (Store#expire), so an age per entry alone
    // counts as the unbounded age, the least strict one
    private long boundAge() {
        return expires() ? maximumAge.toNanos() : NO_BOUND;
    }

    private long boundSize() {
        return maximumSize == StoreConfigurer.UNBOUNDED_SIZE ? NO_BOUND : maximumSize;
    }

    // whether anything expires in the store by this instance's settings
    private boolean expires() {
        return distributedExpiry != null || !maximumAge.equals(StoreConfigurer.UNBOUNDED_AGE);
    }

    // whether the run the row tells of enforced bounds at least as strict as this instance's
    @SuppressWarnings("java:S3398") // with the bounds it compares, not in the look that calls it
    private boolean coversBounds(Row row) {
        byte[] value = row.value();
        if (row.state() != State.VALUE || value == null) {
            return false;
        }
        Matcher matcher = MAINTENANCE_VALUE.matcher(new String(value, StandardCharsets.UTF_8).trim());
        try {
            return matcher.matches() && covers(Long.parseLong(matcher.group(1)), boundAge())
                    && covers(Long.parseLong(matcher.group(2)), boundSize());
        } catch (NumberFormatException e) {
            return false; // out of range: unreadable
        }
    }

    private static boolean covers(long enforced, long bound) {
        return bound == NO_BOUND || (enforced != NO_BOUND && enforced <= bound);
    }

    // one batch of a run's phase (expiry, pruning to size, pruning tombstones), at most the phase's limit
    // (InternalMaintenance): a batch that reached it is followed by the next after a pause as long as it took, so that
    // a large backlog is worked off at most half the time and other store work goes in between; a shorter one moves on
    // to the next phase. A failure ends the run, the next one starts over at its interval
    @SuppressWarnings("java:S1181") // an error must not end the maintenance for good
    private void maintain(int phase, long expiredVersion) {
        if (closed) {
            maintaining.set(false);
            return;
        }
        int next = phase;
        Duration pause = Duration.ZERO;
        try {
            for (; next < 3; next++) {
                int current = next;
                int limit = current == 0 ? InternalMaintenance.EXPIRY_BATCH : InternalMaintenance.PRUNE_BATCH;
                long start = environment.nanoTime();
                // a bound not set has nothing to remove; each batch with the bound as set now. With the maximum age per
                // entry the rows carry their own times, which the store expires with the maximum age's call
                Duration age = maximumAge;
                long size = maximumSize;
                int changed = guard.retrying(() -> switch (current) {
                    case 0 -> expires() ? store.expire(age, expiredVersion, limit) : 0;
                    case 1 -> size == StoreConfigurer.UNBOUNDED_SIZE ? 0
                            : store.pruneToSize(size, pruneGrace, limit);
                    default -> store.pruneTombstones(InternalMaintenance.TOMBSTONE_RETENTION, limit);
                }, Operation.WRITE);
                guard.success();
                if (current < 2) { // tombstones are no values, so their pruning is not counted
                    stats.add(current == 0 ? Counter.MAINTENANCE_EXPIRED : Counter.MAINTENANCE_PRUNED, changed);
                }
                if (changed >= limit) {
                    pause = Duration.ofNanos(environment.nanoTime() - start);
                    break;
                }
            }
            if (next == 3) {
                maintenanceFailures.set(0);
                if (maintenanceFailing) {
                    maintenanceFailing = false;
                    LOGGER.log(System.Logger.Level.INFO, name + ": Maintenance of the store succeeded again");
                }
            }
        } catch (StoreException e) {
            guard.failure(e);
            maintenanceFailed(e, InternalStoreGuard.isUnexpected(e));
            releaseMaintenance();
            next = 3;
        } catch (RuntimeException | Error e) {
            // keeps maintenance alive, an Error (the heap full for a moment) included; the next run tries again
            maintenanceFailed(e, true);
            releaseMaintenance();
            next = 3;
        }
        if (next < 3) {
            int phaseLeft = next;
            if (!closed) {
                maintenanceTask.set(InternalMaintenance.scheduleAfter(environment,
                        () -> loopOnStoreExecutor(() -> maintain(phaseLeft, expiredVersion),
                                () -> maintaining.set(false)), pause));
            }
        } else {
            maintaining.set(false);
        }
    }

    // a run failed: a failure that recurs every run (a batch always timing out, a missing right to delete) would leave
    // expiry and pruning undone without a trace, so it is logged once as many runs in a row failed as the store guard
    // needs to count the store down, and then not until a run succeeds again. Not while the store is not answering
    // at all, which the guard logs (on an instance without other calls, maintenance's failures are what it counts);
    // an unexpected failure at once, with its stack trace
    private void maintenanceFailed(Throwable e, boolean unexpected) {
        int failedRuns = maintenanceFailures.incrementAndGet();
        if (maintenanceFailing
                || (!unexpected && (failedRuns < InternalStoreGuard.THRESHOLD || guard.isOpen()))) {
            return;
        }
        maintenanceFailing = true;
        String message = name + ": Maintenance of the store (expiry, pruning) failed; it is tried again every "
                + "maintenance interval: " + e.getMessage();
        if (unexpected) {
            LOGGER.log(System.Logger.Level.WARNING, message, e);
        } else {
            LOGGER.log(System.Logger.Level.WARNING, message);
        }
    }

    // starting without the store (VISION.md, "Starting without the store"): build() did not reach it, so the cache
    // starts as in an outage (the guard open: misses load from the source, writes fail) and connects in the background,
    // with a backoff as resumes have; the connect closes the guard and resumes the feed, a gap that checks what was
    // loaded meanwhile
    private void startWithoutStore(Connector connecting) {
        notReachedWarned = environment.nanoTime();
        LOGGER.log(System.Logger.Level.WARNING, name + ": The store is not available ("
                + connecting.cause().getMessage() + "); the cache starts without it and connects in the background. "
                + "Until then misses load from the source, writes fail, and its state is DEGRADED"
                + unboundedNote(connecting)
                + " (StoreConfigurer#withFailFast() fails the build instead)");
        scheduleConnect(Duration.ofMillis(RESUME_MIN_MILLIS));
    }

    private static String unboundedNote(Connector connecting) {
        return connecting.unbounded() ? "; with neither a maximum age nor an expiry, the values loaded meanwhile are "
                + "kept until it is reached" : "";
    }

    private void scheduleConnect(Duration delay) {
        if (!closed) {
            connectTask.set(InternalMaintenance.scheduleAfter(environment,
                    () -> loopOnStoreExecutor(this::attemptConnect, () -> scheduleConnect(delay)), delay));
        }
    }

    @SuppressWarnings("java:S1181") // an error must not end the attempts for good
    private void attemptConnect() {
        InternalPendingStore standIn = pending;
        Connector connecting = connector;
        if (closed || standIn == null || connecting == null) {
            return;
        }
        Connected connected;
        try {
            connected = connecting.connect().get();
        } catch (StoreException e) {
            if (!e.isRetryable()) {
                failedCheck(e);
                return;
            }
            notReached(e, connecting);
            // one attempt at a time (each schedules the next), as for resumes
            long delay = connectDelayMillis;
            connectDelayMillis = Math.min(RESUME_MAX_MILLIS, delay * 2);
            scheduleConnect(Duration.ofMillis(jittered(delay)));
            return;
        } catch (RuntimeException | Error e) {
            failedCheck(e);
            return;
        }
        // set before the stand-in passes calls on: nothing was pruned before, as maintenance failed until now
        pruneGrace = connected.pruneGrace();
        standIn.connect(connected.store());
        if (closed) {
            return; // the stand-in closed the store, or the close closes it
        }
        guard.connected();
        LOGGER.log(System.Logger.Level.INFO, name + ": The store was reached; the cache started without it is "
                + "connected, and what it loaded meanwhile is checked against the store");
        resumeNow();
    }

    // the backoff's wait with jitter (±20 %), so that instances started together do not try in step
    private long jittered(long delay) {
        return delay * 4 / 5 + environment.random(Math.max(1, delay * 2 / 5));
    }

    // not reached again: warned of every few minutes, not at every attempt
    private void notReached(StoreException e, Connector connecting) {
        long now = environment.nanoTime();
        if (now - notReachedWarned >= NOT_REACHED_WARNING_INTERVAL.toNanos()) {
            notReachedWarned = now;
            LOGGER.log(System.Logger.Level.WARNING, name + ": The store has still not been available since the cache "
                    + "started (" + e.getMessage() + "); misses load from the source, writes fail"
                    + unboundedNote(connecting));
        }
    }

    // the store answered, but the cache cannot use it (another layout, a missing right, a store that cannot distribute
    // as configured): an error found only now, which no restart repairs, so logged as one at every attempt; tried again
    // after a while, as a right can be granted while the cache runs. The reason is not exposed beyond DEGRADED: only
    // a human can act on it (VISION.md, "Starting without the store")
    private void failedCheck(Throwable e) {
        String message = name + ": The store was reached, but the cache cannot use it (" + e.getMessage() + "); it "
                + "stays DEGRADED, loading misses from the source, and tries again in " + FAILED_CHECK_RETRY.toMinutes()
                + " minutes";
        // a configuration the store refused, or one the core refused at DistributedCaffeine#distributing, is logged
        // without a stack trace, and anything else, a bug, with one
        if (e instanceof StoreException || e instanceof IllegalStateException) {
            LOGGER.log(System.Logger.Level.ERROR, message);
        } else {
            LOGGER.log(System.Logger.Level.ERROR, message, e);
        }
        scheduleConnect(FAILED_CHECK_RETRY);
    }

    // the feed resumed now rather than after the supervision's backoff, which kept failing before the connect: the
    // attempt scheduled is taken over; an attempt in progress calls this again once it scheduled the next
    private void resumeNow() {
        ScheduledFuture<?> scheduled = resumeTask.get();
        if (subscription != null && scheduled != null && scheduled.cancel(false)) {
            execute(this::attemptResume);
        }
    }

    // the heartbeat of the change feed: on the store executor, once an interval (with jitter) passed without a beat
    // heard, only with distribution. A beat heard moves the deadline alone; the task finds it moved and waits on
    private void scheduleHeartbeat() {
        if (heartbeat == null) {
            return;
        }
        heartbeatLock.lock();
        try {
            if (!closed) {
                Duration wait = heartbeat.untilDue();
                heartbeatTask.set(InternalMaintenance.scheduleAfter(environment,
                        () -> loopOnStoreExecutor(this::heartbeat, this::retryHeartbeat),
                        wait.isNegative() ? Duration.ZERO : wait));
            }
        } finally {
            heartbeatLock.unlock();
        }
    }

    // refused by the executor for now: a little later, not at once and again, as the deadline stays passed
    private void retryHeartbeat() {
        if (!closed) {
            heartbeatTask.set(InternalMaintenance.schedule(environment,
                    () -> loopOnStoreExecutor(this::heartbeat, this::retryHeartbeat), heartbeatInterval));
        }
    }

    private void heartbeat() {
        if (closed || heartbeat == null) {
            return;
        }
        try {
            ChangeSubscription current = subscription;
            if (heartbeat.tick() && current != null && !guard.isOpen()) {
                current.check();
            }
        } finally {
            scheduleHeartbeat();
        }
    }

    // due at once: the task waiting is replaced by one without a wait; one that began already finds the deadline
    // passed, or schedules the next one by it
    private void beatNow() {
        heartbeatLock.lock();
        try {
            ScheduledFuture<?> waiting = heartbeatTask.get();
            if (waiting != null && waiting.cancel(false)) {
                scheduleHeartbeat();
            }
        } finally {
            heartbeatLock.unlock();
        }
    }

    // whether the beats heard from other instances come from the server written to: the stored one looked up once per
    // interval, for all caches of a table at once (InternalHeartbeat, "Beats heard"), and the feed told of the server
    // that answered, as after an own beat. Not while the guard is open, the store being down its business
    private final class HeartbeatLook implements InternalReservedReads.Member {

        @Override
        public boolean reads() {
            return !closed && !guard.isOpen() && requireNonNull(heartbeat).asks();
        }

        @Override
        public void read(@Nullable Row row, @Nullable String server) {
            if (closed) {
                return;
            }
            requireNonNull(heartbeat).stored(row == null ? 0 : row.version());
            ChangeSubscription current = subscription;
            if (current != null && server != null) {
                current.check(server);
            } else if (current != null) {
                current.check();
            }
        }

        @Override
        public void notRead() {
            if (!closed && !guard.isOpen()) {
                requireNonNull(heartbeat).notStored();
            }
        }
    }

    // one beat: the reserved key invalidated at the beat's version, directly (not counted as the user's write); none
    // while the guard is open. Announced at the version the store applied it at (its own, where it assigns one).
    // Refused, another instance's beat is stored at an equal or larger version, which the own one cannot count on
    // (InternalHeartbeat: it may come from another primary): the stored version read through the commands' path, and
    // the beat sent once more above it; refused again (a third beat in between, rare), none this interval
    private long beat(long version) {
        if (guard.isOpen()) {
            return 0;
        }
        Write beat = Write.tombstone(InternalHeartbeat.HASH, version);
        WriteResult result = store.write(List.of(beat));
        if (!result.isRefused(beat)) {
            return result.version(beat);
        }
        Row stored = store.read(List.of(InternalHeartbeat.HASH), maximumAge).get(InternalHeartbeat.HASH);
        if (stored != null) {
            clock.observe(stored.version());
        }
        Write again = Write.tombstone(InternalHeartbeat.HASH, stored != null ? clock.next(stored.version())
                : clock.fresh());
        result = store.write(List.of(again));
        return result.isRefused(again) ? 0 : result.version(again);
    }

    private CompletableFuture<Map<InternalKey<K>, InternalValue<V>>> sourceOnly(
            Set<InternalKey<K>> internalKeys, @Nullable AsyncBulkLoader<K, V> bulkLoader, Set<InternalKey<K>> absent) {
        if (bulkLoader == null) {
            return CompletableFuture.completedFuture(new LinkedHashMap<>());
        }
        Map<K, InternalKey<K>> byKey = new LinkedHashMap<>();
        internalKeys.forEach(internalKey -> byKey.put(internalKey.key(), internalKey));
        stats.add(Counter.SOURCE_LOAD, byKey.size());
        return call(() -> bulkLoader.loadAll(byKey.keySet())).thenApply(loaded -> {
            Map<InternalKey<K>, InternalValue<V>> result = new LinkedHashMap<>();
            // the user's map: a null key or value in it is skipped
            Map<? extends @Nullable K, ? extends @Nullable V> found = requireNonNull(loaded, "loadAll returned null");
            found.forEach((key, value) -> {
                InternalKey<K> internalKey = key == null ? null : byKey.get(key);
                if (internalKey != null && value != null) {
                    result.put(internalKey, valueAt(value, InternalVersion.UNCONFIRMED, UNCONFIRMED));
                }
            });
            internalKeys.forEach(internalKey -> {
                if (!result.containsKey(internalKey)) {
                    absent.add(internalKey);
                }
            });
            return result;
        });
    }

    // the loader Caffeine calls itself: refresh, refreshAfterWrite, and loads of absent keys on refresh. Its store
    // steps run on the store executor; the user's code as the cache was built: the asynchronous loader's futures,
    // or the synchronous loader on the store executor. It does not override asyncLoadAll, so Caffeine never loads
    // through it in bulk: refreshAll refreshes key by key, and every getAll passes its own function

    private final class Loader implements AsyncCacheLoader<InternalKey<K>, InternalValue<V>> {

        private final AsyncSingleLoader<K, V> singleLoader;
        private final AsyncReloader<K, V> reloader;

        Loader(Loaders<K, V> loaders) {
            AsyncSingleLoader<K, V> asyncSingle = loaders.asyncSingle();
            if (asyncSingle != null) {
                this.singleLoader = asyncSingle;
                this.reloader = requireNonNull(loaders.asyncReloader());
            } else {
                // reached from a store step, so they run on the store executor already
                this.singleLoader = inline(loaders.single());
                Reloader<K, V> reload = loaders.reloader();
                this.reloader = (key, oldValue) -> supply(() -> reload.reload(key, oldValue));
            }
        }

        @Override
        public CompletableFuture<? extends InternalValue<V>> asyncLoad(InternalKey<K> key, Executor executor) {
            IN_CAFFEINE.set(Boolean.TRUE);
            try {
                return startLoad(key);
            } finally {
                IN_CAFFEINE.remove();
            }
        }

        @SuppressWarnings("FutureReturnValueIgnored") // the release is attached for its effect
        private CompletableFuture<InternalValue<V>> startLoad(InternalKey<K> key) {
            // only a refresh of a key not held gets here (every other load passes its own function to Caffeine);
            // reserved until the future Caffeine holds completed (see runLoad). Reserved on the store executor, not
            // here: Caffeine calls this under its lock of the key, and the registry takes its own lock before L1's
            // (install, dropOlder, release), so reserving here deadlocked (found by the property test; the locks are
            // ConcurrentHashMap bins, so even two different keys could). A message before the reservation drops this
            // future from L1 (dropOlder), and the store is read only after it, so nothing is missed meanwhile. The load
            // runs on the store executor too, never in the caller: composed synchronously, it ran there whenever the
            // reservation was done before the composition was attached, under Caffeine's lock of the key, and
            // completed before Caffeine had put this future into L1; the release then found nothing to check, and
            // Caffeine put the value in afterwards, a removal announced during the load missed for good (Dragonfly 2,
            // the property test with an expiry renewed by reads, nightly 2026-12-14). Now the load would have to
            // complete before the caller returns from Caffeine's insertion, a store round trip and a source load. Its
            // steps hop to the store executor too: inline, those after an asynchronous loader's answer ran in the
            // thread completing it, Caffeine's common pool by default (found 2026-12-14, the same review)
            AtomicBoolean reserved = new AtomicBoolean();
            CompletableFuture<@Nullable InternalValue<V>> loaded = CompletableFuture.runAsync(() -> {
                reserve(key);
                reserved.set(true);
            }, storeHop).thenComposeAsync(ignored -> load(key, singleLoader, null, storeHop, true), storeHop)
                    .thenApply(result -> result.cacheable && result.value != null ? result.value.bind(key) : null);
            // on the very future Caffeine holds, so that it is complete when the release checks it (a chained one would
            // complete after the release). In the thread completing it, the load's last step on the store executor,
            // released at once: a task of its own left the loaded copy trusted below a write elsewhere processed
            // meanwhile, for as long as the store executor's queue took (found by the explorer, VISION.md, step 9c,
            // phase 3). Where the future completed before this attaches, the release runs here, under Caffeine's lock:
            // then on the store executor (the same deadlock, found the same way), released whatever the executor does
            // (onStoreExecutor), or the reservation would leak
            loaded.whenComplete((value, failure) -> {
                if (reserved.get()) {
                    if (insideCaffeine()) {
                        onStoreExecutor(() -> release(key));
                    } else {
                        release(key);
                    }
                }
            });
            return heldFuture(loaded);
        }

        // a refresh goes to the source; its result is written conditionally on the held version, at a version above it,
        // and a conflict takes what the store holds now instead, read again (or drops the key if it
        // holds no value). The result is committed to L1 here,
        // as a write in flight, as put does: Caffeine installs a refresh only over the value it started from, which
        // the write's own echo would otherwise drop first (found by the parity test); Caffeine then discards its copy
        // as overtaken, silently.
        // While the store does not answer (or lost the answer of the write), the refresh degrades as a load does
        // (sourceOnly, writeLoaded): the source's answer is not thrown away but returned for Caffeine to install over
        // the value it started from, held but never trusted (the first read with the store back checks it), and null
        // removes the key here only. Failing instead would keep the old value with its timer, so that every read past
        // refreshAfterWrite called the source again, each time in vain
        @Override
        public CompletableFuture<? extends InternalValue<V>> asyncReload(InternalKey<K> key, InternalValue<V> oldValue,
                                                                        Executor executor) {
            IN_CAFFEINE.set(Boolean.TRUE);
            try {
                return startReload(key, oldValue);
            } finally {
                IN_CAFFEINE.remove();
            }
        }

        private CompletableFuture<InternalValue<V>> startReload(InternalKey<K> key, InternalValue<V> oldValue) {
            if (peeking()) {
                // a lookup of the core's own (peek), past refreshAfterWrite: no read of the user's, so no refresh, as
                // plain Caffeine refreshes on reads only. Started, it asked the source once more for every write and
                // message on the key, and the user's reloader ran under the core's own locks (found 2026-12-14 by the
                // review of the paths under Caffeine's lock). Declined as canceled: Caffeine logs nothing, puts the
                // entry's write time back, so that the next read refreshes as in Caffeine, and records a load
                // failure, left out of the user's stats
                caffeineStats.skipLoadFailure();
                return CompletableFuture.failedFuture(new CancellationException("a lookup of the core's own"));
            }
            stats.increment(Counter.SOURCE_RELOAD);
            // the epoch before the source, the value's in L1
            int reloadEpoch = epoch.get();
            int reloadClears = clears.get();
            return heldFuture(call(() -> reloader.reload(key.key(), oldValue.value())).thenApplyAsync(reloaded -> {
                if (reloaded == null) {
                    try {
                        long removed = writeConditionally(basedOn(Write.tombstone(key.hash(),
                                clock.next(oldValue.version())), oldValue.version()));
                        if (removed != REFUSED) {
                            // Caffeine removes only the very value the refresh started from: one held anew since at
                            // the same version (a compute answering the value it was given) stayed, with no message
                            // to correct it without distribution (found by InternalOverlapTest, 2026-12-25)
                            dropOlder(key, removed, false);
                        }
                    } catch (StoreException e) {
                        // removed here only; the other instances keep theirs until the store is back
                    }
                    return null;
                }
                reserve(key);
                try {
                    long version = clock.next(oldValue.version());
                    InternalValue<V> value;
                    long applied;
                    Write write = basedOn(valueWrite(key, reloaded, version, remaining(refreshed(key, oldValue,
                            reloadEpoch))), oldValue.version());
                    long sentAt = currentTime();
                    // an invalidateAll since the refresh began counts as a write elsewhere, as for a load (see
                    // writeLoaded): it leaves the row's version as it is, so the condition alone would let the value
                    // land after it
                    try {
                        if (clears.get() != reloadClears) {
                            stats.increment(Counter.CONFLICT);
                            applied = REFUSED;
                        } else {
                            applied = writeConditionally(write);
                        }
                    } catch (StoreException e) {
                        return InternalValue.written(reloaded, InternalVersion.UNCONFIRMED, UNCONFIRMED, write, sentAt)
                                .bind(key);
                    }
                    if (applied != REFUSED) {
                        value = InternalValue.written(reloaded, applied, reloadEpoch, write, sentAt);
                    } else {
                        // written or invalidated elsewhere since: the refresh answers what the store holds now, the
                        // newer value or none (none as well when the store stops answering here: the value held is
                        // outdated either way)
                        Current<V> current;
                        try {
                            current = read(key);
                        } catch (StoreException e) {
                            return null;
                        }
                        V found = current.value();
                        if (found == null) {
                            return null;
                        }
                        value = new InternalValue<>(found, current.version(), current.epoch(), current.age(),
                                current.expiresAfter()).readSince(current.sentAt());
                    }
                    commit(key, value);
                    // Caffeine gets a copy: the instance committed may be replaced in L1 before this line (a put
                    // racing the refresh), and marking it then would silence that put's REPLACED event as well (found
                    // by the parity test). Still holding the value the refresh started from (the commit did not
                    // replace it), Caffeine installs the copy, unmarked; otherwise it discards the copy as overtaken,
                    // with a REPLACED event for the copy alone, silenced
                    InternalValue<V> result = value.as(value.version(), value.epoch()).bind(key);
                    CompletableFuture<InternalValue<V>> held = peek(key);
                    if (held == null || !held.isDone() || held.isCompletedExceptionally()
                            || held.join() != oldValue) {
                        result.replacementSilent(true);
                    }
                    return result;
                } finally {
                    release(key);
                }
            }, storeHop));
        }
    }

    // what a refresh updates: the row, where the copy's time may fall short of it (heldTimeTrusted), which the refresh
    // would otherwise cut short (the audit's second round, 2026-12-25)
    @SuppressWarnings("java:S3398") // with the other reads of the core, not in the loader that calls it
    private Current<V> refreshed(InternalKey<K> internalKey, InternalValue<V> oldValue, int reloadEpoch) {
        if (!heldTimeTrusted) {
            try {
                return read(internalKey);
            } catch (StoreException e) {
                // nor will it take the write
            }
        }
        return Current.held(oldValue, reloadEpoch);
    }

    @SuppressWarnings("java:S112") // a step may throw anything, which fails its future
    interface Work<T extends @Nullable Object> {
        T run() throws Exception;
    }

    @SuppressWarnings({"java:S112", "java:S1452"}) // as Caffeine's loaders: any exception, any subtypes
    interface Call<T extends @Nullable Object> {
        CompletableFuture<? extends T> run() throws Exception;
    }

    // work on the store executor, outside Caffeine's calls into the core also where the executor runs it in the caller
    // (as onStoreExecutor): the synchronous reloader is handed over from inside Caffeine's call (asyncReload)
    <T extends @Nullable Object> CompletableFuture<T> supply(Work<T> work) {
        return on(task -> storeExecutor.execute(outsideCaffeine(task)), work);
    }

    // a step on the executor (INLINE: in the current thread); its exception fails the future
    @SuppressWarnings("java:S1181") // an error fails the future too, rather than leaving its waiters hanging
    private static <T extends @Nullable Object> CompletableFuture<T> on(Executor executor, Work<T> work) {
        CompletableFuture<T> future = new CompletableFuture<>();
        try {
            executor.execute(() -> {
                try {
                    future.complete(work.run());
                } catch (Exception | Error e) {
                    future.completeExceptionally(e);
                }
            });
        } catch (RejectedExecutionException e) {
            // a refused step fails as one that ran and failed: whoever waits for it is told, and releases its keys
            future.completeExceptionally(e);
        }
        return future;
    }

    // the user's future: an exception thrown instead of returning one, or no future at all, fails it
    @SuppressWarnings("java:S1181") // an error fails the future too, rather than leaving its waiters hanging
    private static <T extends @Nullable Object> CompletableFuture<T> call(Call<T> call) {
        try {
            return requireNonNull(call.run(), "the loader returned no future").thenApply(value -> value);
        } catch (Exception | Error e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    // a synchronous loader as an already completed future, run where it is called
    static <K, V> AsyncSingleLoader<K, V> inline(SingleLoader<K, V> singleLoader) {
        return key -> CompletableFuture.completedFuture(singleLoader.load(key));
    }

    static <K, V> AsyncBulkLoader<K, V> inline(BulkLoader<K, V> bulkLoader) {
        return keys -> CompletableFuture.completedFuture(bulkLoader.loadAll(keys));
    }

    // an asynchronous loader without bulk loading: one future per key
    static <K, V> AsyncBulkLoader<K, V> asyncPerKey(AsyncSingleLoader<K, V> singleLoader) {
        return keys -> {
            Map<K, CompletableFuture<? extends @Nullable V>> futures = new LinkedHashMap<>();
            for (K key : keys) {
                futures.put(key, call(() -> singleLoader.load(key)));
            }
            return CompletableFuture.allOf(futures.values().toArray(new CompletableFuture[0])).thenApply(done -> {
                Map<K, V> result = new LinkedHashMap<>();
                futures.forEach((key, future) -> {
                    V value = completedValue(future);
                    if (value != null) {
                        result.put(key, value);
                    }
                });
                return result;
            });
        };
    }

    static Throwable cause(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
    }

    static <K, V> BulkLoader<K, V> perKey(SingleLoader<K, V> singleLoader) {
        return keys -> {
            Map<K, V> result = new LinkedHashMap<>();
            for (K key : keys) {
                V value = singleLoader.load(key);
                if (value != null) {
                    result.put(key, value);
                }
            }
            return result;
        };
    }

    // helpers

    // a write of a value at the given version, unconditional; conditioned by the caller where it is decided on what the
    // key holds. With the store's expiry per entry, the value's time, decided here, once per write decided (VISION.md,
    // "Maximum age per entry", how the core calls it): a creation where the key holds no live value (remaining null),
    // else an update, with what is left of the value's time. The store sets it from the write
    private Write valueWrite(InternalKey<K> internalKey, V value, long version, @Nullable Duration remaining) {
        Write write = Write.value(internalKey.hash(), keySerializer.serialize(internalKey.key()),
                valueSerializer.serialize(value), version);
        DistributedExpiry<? super K, ? super V> decider = distributedExpiry;
        if (decider == null) {
            return write;
        }
        Duration duration = remaining == null ? decider.expireAfterCreate(internalKey.key(), value)
                : decider.expireAfterUpdate(internalKey.key(), value, remaining);
        return write.expiring(storeDuration(requireNonNull(duration, "the DistributedExpiry returned null")));
    }

    // whether this thread looks at L1 for the core's own sake (peek), not for a read of the user's: Caffeine counts
    // every lookup as a read of the entry and asks the expiry, which must not take it for an access
    private static final ThreadLocal<Boolean> PEEKING = ThreadLocal.withInitial(() -> Boolean.FALSE);
    // whether this thread runs one of Caffeine's calls into the core (Loader#asyncLoad, Loader#asyncReload), under
    // Caffeine's lock of the key: no store call may run there, which the guard asserts (InternalStoreGuard), so that
    // every test fails where one does. One did on 2026-12-14: a refresh's whole load ran there, and completed before
    // Caffeine had put its future into L1, an invalidation meanwhile lost for good. A task handed to the store
    // executor runs elsewhere, also where an executor runs it at once (outsideCaffeine)
    private static final ThreadLocal<Boolean> IN_CAFFEINE = ThreadLocal.withInitial(() -> Boolean.FALSE);

    // whether this thread runs one of Caffeine's calls into the core (IN_CAFFEINE)
    static boolean insideCaffeine() {
        return IN_CAFFEINE.get();
    }

    // the task as run outside Caffeine's calls into the core. An executor that runs it in the submitting thread
    // (Runnable::run, a pool with CallerRunsPolicy while it is full) would run it under Caffeine's lock, where changing
    // L1 fails as a recursive update or waits for this very thread for good: then on a thread of its own. Everywhere
    // else it runs where the executor runs it, as with Caffeine's own executor (found by the interleaving test's
    // refresh of a key not held, 2026-12-27)
    private Runnable outsideCaffeine(Runnable task) {
        return () -> {
            if (!insideCaffeine()) {
                task.run();
            } else if (environment.refusedOnOwnThread(task)) {
                throw new RejectedExecutionException("No thread to run a task on outside Caffeine's lock");
            }
        };
    }

    // the tasks Caffeine hands to its executor while this thread changes L1 under a reservation's lock: null outside
    private static final ThreadLocal<@Nullable List<Runnable>> UNDER_RESERVATION = new ThreadLocal<>();

    // L1 changed under the reservation's lock of the key, which the tasks handed to Caffeine's executor meanwhile are
    // run outside of: an executor running them at once (Runnable::run) ran the user's removal listener under it, where
    // using the cache failed as a recursive update, or two such listeners waited for each other for good (the audit's
    // second round, 2026-12-25)
    private void withReservation(String hash, BiFunction<String, @Nullable Reservation,
            @Nullable Reservation> change) {
        if (UNDER_RESERVATION.get() != null) {
            reservations.compute(hash, change);
            return;
        }
        List<Runnable> handedOver = new ArrayList<>(1);
        UNDER_RESERVATION.set(handedOver);
        try {
            reservations.compute(hash, change);
        } finally {
            UNDER_RESERVATION.remove();
            handedOver.forEach(Runnable::run);
        }
    }

    // the executor of the user's as Caffeine is given it (withReservation)
    @SuppressWarnings("java:S1181") // as Caffeine does where its executor fails
    static Executor outsideReservations(Executor executor) {
        return task -> {
            List<Runnable> handedOver = UNDER_RESERVATION.get();
            if (handedOver == null) {
                executor.execute(task);
                return;
            }
            handedOver.add(() -> {
                try {
                    executor.execute(task);
                } catch (RuntimeException | Error e) {
                    task.run(); // Caffeine runs a task its executor refuses in the caller's thread
                }
            });
        };
    }

    // whether the lookup asking L1's expiry now is a peek (InternalExpiry#expireAfterRead leaves the copy's times)
    static boolean peeking() {
        return PEEKING.get();
    }

    // L1's entry for the core's own sake (what is held, before a write, an install or a removal): no access of the
    // user's. Caffeine has no quiet lookup of an asynchronous entry that keeps its future, so the lookup is marked
    // instead, and L1's expiry leaves the copy's times as they are (InternalExpiry#expireAfterRead): neither the
    // user's Expiry nor the store's expiry per entry hears of it, and the emulated fixed expiries see no access (a
    // refresh's own lookup counted as a read of the refreshed copy: found 2026-12-08 by the parity test). Caffeine
    // still moves the entry in its own access order, which only its size eviction reads; work in the background on
    // entries it may keep (messages, checks, revalidation) reads them with heldQuietly instead. Past refreshAfterWrite
    // Caffeine's lookup also starts a refresh, which Loader#asyncReload declines for a peek
    private @Nullable CompletableFuture<InternalValue<V>> peek(InternalKey<K> internalKey) {
        PEEKING.set(Boolean.TRUE);
        try {
            return l1.asMap().get(internalKey);
        } finally {
            PEEKING.remove();
        }
    }

    // the finished value L1 holds for a key, read without counting as an access (Caffeine's quiet read, which for an
    // asynchronous cache gives the value of a finished future only): for work in the background on entries it may
    // keep. Counted, a message for a copy ordered it after the user's later reads, and a revalidation after a gap
    // extended every copy's expireAfterAccess (found 2026-12-08, an echo of the instance's own write, late). Null for
    // none, a load or put in flight, or a failed one; containsKey tells these apart, quietly too. A lookup of a load
    // in flight may count: Caffeine sets an entry's times anew when its future completes
    private @Nullable InternalValue<V> heldQuietly(InternalKey<K> internalKey) {
        return l1.synchronous().policy().getIfPresentQuietly(internalKey);
    }

    // a read of a copy, told to the store's expiry per entry (DistributedExpiry#expireAfterRead, called by L1's expiry
    // on every read of it): a longer time extends the copy, carried to the store before its row's time runs out
    // (InternalRenewals) and served once the store has it (InternalExpiry#servingEnd); a shorter one cuts this copy
    // alone. A copy no store confirmed, or of a row without a time of its own, is left as it is; an expiry failing
    // leaves the copy's time as it was
    private void accessed(InternalKey<K> internalKey, InternalValue<V> value, long now) {
        DistributedExpiry<? super K, ? super V> decider = distributedExpiry;
        InternalRenewals<K> pendingRenewals = renewals;
        if (decider == null || pendingRenewals == null || Boolean.TRUE.equals(PEEKING.get()) || !internalKey.hasKey()
                || value.version() == InternalVersion.UNCONFIRMED) {
            return;
        }
        // what is left is this copy's, a cut included, as Caffeine tells currentDuration; an extension reaches beyond
        // the value's time without the cut (validEnd), which a later read with the same shorter duration does not
        long end = InternalExpiry.ownEnd(value);
        long valid = InternalExpiry.validEnd(value);
        if (valid == Long.MAX_VALUE) {
            return;
        }
        Duration duration;
        try {
            duration = storeDuration(requireNonNull(decider.expireAfterRead(internalKey.key(), value.value(),
                    Duration.ofNanos(Math.max(0, end - now))), "the DistributedExpiry returned null"));
        } catch (RuntimeException e) {
            LOGGER.log(System.Logger.Level.WARNING, name + ": The DistributedExpiry failed on a read; the value's time "
                    + "is kept", e);
            return;
        }
        long nanos = InternalExpiry.nanos(duration);
        long until = nanos > Long.MAX_VALUE - Math.max(0, now) ? Long.MAX_VALUE : now + nanos;
        if (until > valid) {
            // the copy extended and its renewal pending, together (InternalRenewals#extended)
            pendingRenewals.extended(internalKey, value, until, nanos);
        } else if (until != end) {
            value.cut(until);
        }
    }

    // a copy whose time was lowered (its renewal failed, or the row read ends earlier, capToRow): L1's expiry of it
    // lowered at once to what is left of it, where the copy with this extension is still held
    private void lowered(InternalKey<K> internalKey, InternalValue.Extension extension) {
        InternalExpiry<K, V> local = expiry;
        if (local == null) {
            return;
        }
        l1.synchronous().policy().expireVariably().ifPresent(variable -> {
            InternalValue<V> copy = l1.synchronous().policy().getIfPresentQuietly(internalKey);
            if (copy == null || copy.extension() != extension) {
                return;
            }
            long latest = local.untilLatest(copy, local.now());
            variable.getExpiresAfter(internalKey, TimeUnit.NANOSECONDS).ifPresent(left ->
                    variable.setExpiresAfter(internalKey, Math.min(left, latest), TimeUnit.NANOSECONDS));
        });
    }

    // a copy kept by a check, against the row just read (never late): where the copy counts on a later end than the
    // row's own, it is capped to the row's end, as a failed renewal falls back. Either a renewal of its own the store
    // no longer has (a failover lost the touch, and the instance hears of it as a gap, whose check keeps the copy for
    // its version), or the store's clock stepped forward since the copy was read (a failover onto a server ahead,
    // told as a gap: the row ends earlier on the real clock than the copy counted; a step on one server without a
    // failover is told by nothing, the limit stated in the README, Deployment, Clocks), which any copy may meet: a
    // copy no read extended gets an extension that carries the cap alone, no renewal (only
    // InternalRenewals#extended starts one), so that its row's end is lowered wherever it is asked, for serving and
    // for the time an update keeps (found 2026-12-21 by the fault STORE_CLOCK_AHEAD, InternalPropertyTest: kept
    // whole, such copies were served up to the step past their row's end, and an update under an expiry from creation
    // ended the step later than the value it replaced). Counted from when the read was sent, as every copy's time is:
    // from its answer, the copy outlived the row by the read's time
    private void capToRow(InternalKey<K> internalKey, InternalValue<V> value, @Nullable Row row, long sentAt) {
        if (row == null) {
            return;
        }
        // what is left of the row by the store's clock: its own time, and the maximum age where it binds the copies,
        // the earlier; and when the copy counts on it ending, alike
        long rowAge = InternalExpiry.nanos(row.age().isNegative() ? Duration.ZERO : row.age());
        Duration expiresAfter = row.expiresAfter();
        long left = expiresAfter == null ? Long.MAX_VALUE : InternalExpiry.nanos(expiresAfter) - rowAge;
        long copyEnd = InternalExpiry.rowEnd(value);
        if (ageBounded && !maximumAgeForStoreOnly) {
            long maximum = InternalExpiry.nanos(maximumAge);
            left = Math.min(left, maximum - rowAge);
            copyEnd = Math.min(copyEnd, InternalExpiry.after(value.installedAt(), Math.max(0, maximum - value.age())));
        }
        if (left == Long.MAX_VALUE) {
            return;
        }
        long rowEnd = left <= 0 ? sentAt : InternalExpiry.after(sentAt, left);
        // a copy no read extended, capped only where its row ends earlier by more than the store's clock allows: the
        // two reads' round trips differ, which would cut every copy checked by a moment and give it an extension
        long margin = value.extension() == null ? InternalExpiry.nanos(store.clockAllowance()) : 0;
        if (rowEnd < copyEnd - margin) {
            InternalValue.Extension extension = value.extending();
            extension.cap(rowEnd);
            lowered(internalKey, extension);
        }
    }

    // what the renewals borrow of the core
    private final class RenewalHost implements InternalRenewals.Host<K> {

        @Override
        public int touch(List<Touch> touches) {
            return guard.write(() -> store.touch(touches));
        }

        @Override
        public Map<String, Long> liveVersions(Collection<String> hashes) {
            return readVisibleVersions(hashes);
        }

        @Override
        public boolean superseded(InternalKey<K> internalKey, InternalValue.Extension extension) {
            InternalValue<V> held = l1.synchronous().policy().getIfPresentQuietly(internalKey);
            return held != null && held.version() > extension.version();
        }

        // a copy whose renewal applied: L1's expiry of it raised to its row's new end, where the copy with this
        // extension is still held (its serving ends at its row's confirmed end, InternalExpiry#servingEnd, so without
        // this a copy not read again would go at its row's earlier end: early, a read of the store more)
        @Override
        public void renewed(InternalKey<K> internalKey, InternalValue.Extension extension) {
            InternalExpiry<K, V> local = expiry;
            if (local == null) {
                return;
            }
            l1.synchronous().policy().expireVariably().ifPresent(variable -> {
                InternalValue<V> copy = l1.synchronous().policy().getIfPresentQuietly(internalKey);
                if (copy == null || copy.extension() != extension) {
                    return;
                }
                long raised = local.raised(copy, local.now());
                if (raised < 0) {
                    return;
                }
                variable.getExpiresAfter(internalKey, TimeUnit.NANOSECONDS).ifPresent(left -> {
                    if (raised > left) {
                        variable.setExpiresAfter(internalKey, raised, TimeUnit.NANOSECONDS);
                    }
                });
            });
        }

        // a failed renewal: the copy held goes back to its row's time at once, as far as its own expiry allows
        @Override
        public void fellBack(InternalKey<K> internalKey, InternalValue.Extension extension) {
            lowered(internalKey, extension);
        }

        @Override
        public long now() {
            return currentTime();
        }

        // each renewal check schedules the next while any is pending, and close() ends them: nothing to cancel
        @Override
        @SuppressWarnings("FutureReturnValueIgnored")
        public void schedule(Runnable task, Duration delay) {
            environment.schedule(() -> onStoreExecutor(task), delay);
        }

        @Override
        public void execute(Runnable task) {
            onStoreExecutor(task);
        }

        @Override
        public void counted(int renewed, int refused, int failed) {
            stats.add(Counter.RENEWED, renewed);
            stats.add(Counter.RENEWAL_REFUSED, refused);
            stats.add(Counter.RENEWAL_FAILED, failed);
        }

    }

    // a creation: the key holds no live value
    private Write createdWrite(InternalKey<K> internalKey, V value, long version) {
        return valueWrite(internalKey, value, version, null);
    }

    // this instance's clock, as the copies' times and the anchoring of a write or read (sentAt) count: L1's ticker
    // where this library expires the copies, the environment's otherwise, both in nanoseconds
    private long currentTime() {
        InternalExpiry<K, V> local = expiry;
        return local != null ? local.now() : environment.nanoTime();
    }

    // what is left of a live value's own time: of a row read, its own maximum age less its age; of a copy held, as
    // counted down by this instance's clock since it was installed (InternalExpiry#remaining). None of its own: the
    // longest a write carries. Null where nothing is left: a creation
    private @Nullable Duration remaining(@Nullable Duration expiresAfter, Duration age) {
        if (expiresAfter == null) {
            return Write.MAX_EXPIRY;
        }
        Duration left = expiresAfter.minus(age.isNegative() ? Duration.ZERO : age);
        return left.isNegative() || left.isZero() ? null : left;
    }

    // the same for what an update decides on: a held copy or a row read; null for no live value
    private @Nullable Duration remaining(Current<V> current) {
        if (current.value() == null) {
            return null;
        }
        InternalValue<V> copy = current.copy();
        if (current.held() && copy != null) {
            // without a cut, which is this copy's alone (InternalExpiry#validLeft)
            long left = InternalExpiry.validLeft(copy, currentTime());
            if (left == Long.MAX_VALUE) {
                return Write.MAX_EXPIRY;
            }
            return left <= 0 ? null : Duration.ofNanos(left);
        }
        // of a row read: its age as the store measured it, plus the time since the read was sent (the store measured
        // at or after it), so that an update keeping the time never adds its read's answer to it
        Duration age = current.age();
        if (current.sentAt() != Long.MAX_VALUE) {
            age = age.plusNanos(Math.max(0, currentTime() - current.sentAt()));
        }
        return remaining(current.expiresAfter(), age);
    }

    // a duration of the user's taken as at least zero (expired at once) and at most the longest a write carries,
    // which never expires in practice (Write#MAX_EXPIRY)
    private static Duration storeDuration(Duration duration) {
        if (duration.isNegative()) {
            return Duration.ZERO;
        }
        return duration.compareTo(Write.MAX_EXPIRY) > 0 ? Write.MAX_EXPIRY : duration;
    }

    // the value a row holds for this instance: none for a tombstone, an expired row, or an unreadable value
    private @Nullable V valueOf(@Nullable Row row) {
        if (row == null || row.state() != State.VALUE) {
            return null;
        }
        return deserializeOrNull(row);
    }

    // an unreadable value counts as a miss (see Serialization); the version rule then replaces it
    private @Nullable V deserializeOrNull(Row row) {
        try {
            return valueSerializer.deserialize(requireNonNull(row.value()));
        } catch (InternalSerializer.SerializationException e) {
            stats.increment(Counter.UNREADABLE_ROW);
            unreadable(e);
            return null;
        }
    }

    // a stored value this instance cannot deserialize: counted, and logged at most once a minute, so that instances
    // whose serializers or value classes differ are noticed also without stats (each such read becomes a load);
    // expected for a while during a rolling update that changes them
    private void unreadable(InternalSerializer.SerializationException e) {
        long now = environment.nanoTime();
        long last = unreadableWarned.get();
        if ((last == 0 || now - last > TimeUnit.MINUTES.toNanos(1)) && unreadableWarned.compareAndSet(last, now)) {
            Throwable cause = e.getCause();
            LOGGER.log(System.Logger.Level.WARNING, name + ": A stored value could not be read and counts as a miss, "
                    + "so it is loaded again: " + e.getMessage() + (cause == null ? "" : " (" + cause + ")")
                    + ". The instances may use different serializers or value classes, which is expected during a "
                    + "rolling update that changes them (distributedStats().unreadableRowCount())");
        }
    }

    // the asynchronous bulk loader: the user's, or one future per key; none without an asynchronous loader
    private static <K, V> @Nullable AsyncBulkLoader<K, V> asyncBulkLoader(Loaders<K, V> loaders) {
        AsyncSingleLoader<K, V> single = loaders.asyncSingle();
        if (single == null) {
            return null;
        }
        AsyncBulkLoader<K, V> bulk = loaders.asyncBulk();
        return bulk != null ? bulk : asyncPerKey(single);
    }

    private List<InternalKey<K>> wrapAll(Iterable<? extends K> keys) {
        requireNonNull(keys, "keys cannot be null");
        return StreamSupport.stream(keys.spliterator(), false)
                .map(key -> hasher.wrap(requireNonNull(key, "keys cannot contain null")))
                .distinct()
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private static <T> List<String> hashes(Collection<InternalKey<T>> internalKeys) {
        return internalKeys.stream().map(InternalKey::hash).toList();
    }

    // waits for a user's future in a loader: its own exception, not a wrapper; interruptible
    @SuppressWarnings("java:S112") // rethrows the loader's own exception, whatever it is
    static <T extends @Nullable Object> T await(CompletableFuture<T> future) throws Exception {
        try {
            return future.get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Exception exception) {
                throw exception;
            }
            if (e.getCause() instanceof Error error) {
                throw error;
            }
            throw e;
        }
    }

    // the value of a completed future of L1, or null: in flight, failed, or completed with null (nothing found), which
    // Caffeine's types cannot express for a value type that is not nullable
    static <T> @Nullable T completedValue(@Nullable CompletableFuture<? extends @Nullable T> future) {
        return future != null && future.isDone() && !future.isCompletedExceptionally() ? future.join() : null;
    }

    // completes a future of L1 with null, which Caffeine takes as nothing found but its types cannot express for a
    // value type that is not nullable
    private static void completeAbsent(CompletableFuture<?> future) {
        future.complete(null);
    }

    // a future that may complete with null (nothing found), handed to Caffeine as one of its values, which its types
    // cannot express for a value type that is not nullable; the very same instance
    @SuppressWarnings("NullAway") // the null Caffeine's types cannot express, see above
    private static <T> CompletableFuture<T> heldFuture(CompletableFuture<@Nullable T> future) {
        return future;
    }

    // a completed future of a value of this cache's type, from a variable typed nullable but checked (see valueAt)
    private CompletableFuture<InternalValue<V>> completedWith(InternalValue<V> value) {
        return CompletableFuture.completedFuture(value);
    }

    // a value of this cache's type from a variable typed nullable but checked (the value type, not the variable's,
    // goes into the type argument)
    private InternalValue<V> valueAt(V value, long version, int epoch) {
        return new InternalValue<>(value, version, epoch);
    }


    // join for a future of L1, which completes with null where nothing was found
    @SuppressWarnings("DataFlowIssue") // the null Caffeine's types cannot express, see above
    private static <T> @Nullable T joinHeld(CompletableFuture<T> future) {
        return join(future);
    }

    static <T extends @Nullable Object> T join(CompletableFuture<T> future) {
        try {
            return future.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (e.getCause() instanceof Error error) {
                throw error;
            }
            throw e;
        }
    }

    private record LoadResult<V>(@Nullable InternalValue<V> value, boolean cacheable, Duration age) {

        // a row written after the read's instant has a negative age (Store#read): as young as can be
        static <V> LoadResult<V> cached(InternalValue<V> value, Duration age) {
            return new LoadResult<>(value, true, shown(age));
        }

        static <V> LoadResult<V> uncached(InternalValue<V> value) {
            return new LoadResult<>(value, false, Duration.ZERO);
        }

        static <V> LoadResult<V> absent() {
            return new LoadResult<>(null, true, Duration.ZERO);
        }
    }
}
