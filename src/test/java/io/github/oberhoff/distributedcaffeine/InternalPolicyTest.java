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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code policy()}: L1's policy translated to the user's keys and values, local to the instance; the writes of
 * {@code VarExpiration} go through L2.
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
class InternalPolicyTest {

    private static final Duration LONG = Duration.ofHours(1);

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
    }

    private DistributedCaffeine<String, String> builder() {
        return builder(store -> store.expireEverywhereAfterWrite(LONG));
    }

    private DistributedCaffeine<String, String> builder(UnaryOperator<StoreConfigurer<String, String>> expiry) {
        Adapter<String, String> adapter = settings -> database.openStore("cache");
        return DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> expiry.apply(store.withPollInterval(Duration.ofMillis(10)))
                        .withMaximumSize(1_000));
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    // the store's maximum age raised to the longest at runtime: the policy keeps showing expireAfterWrite, which was
    // there when the cache was built, as Caffeine's fixed policies never leave (the review, 2026-12-24)
    @Test
    @Covers(operations = Operation.READ)
    void expireAfterWrite_stays_shown_with_the_maximum_age_raised_to_the_longest() {
        DistributedCache<String, String> cache = track(builder().build());
        assertThat(cache.policy().expireAfterWrite()).isPresent();

        cache.distributedPolicy().store().expireEverywhereAfterWrite().orElseThrow()
                .setExpiresAfter(Duration.ofSeconds(Long.MAX_VALUE));

        assertThat(cache.policy().expireAfterWrite().orElseThrow().getExpiresAfter()).isGreaterThan(LONG);
    }

    @Test
    @Covers(operations = Operation.READ)
    void quiet_reads_are_local_and_unwrapped() {
        DistributedCache<String, String> first = track(builder().withCaffeine(CaffeineConfigurer::recordStats)
                .build());
        DistributedCache<String, String> second = track(builder().build());
        first.put("k", "v");

        assertThat(first.policy().isRecordingStats()).isTrue();
        assertThat(first.policy().getIfPresentQuietly("k")).isEqualTo("v");
        assertThat(first.stats().requestCount()).as("quietly: no stats").isZero();
        assertThat(second.policy().getIfPresentQuietly("k")).as("quietly: no store read").isNull();

        Policy.CacheEntry<String, String> entry = first.policy().getEntryIfPresentQuietly("k");
        assertThat(entry).isNotNull();
        assertThat(entry.getKey()).isEqualTo("k");
        assertThat(entry.getValue()).isEqualTo("v");
        // equal as a map entry only by both key and value, as Caffeine's snapshots
        assertThat(entry).isEqualTo(Map.entry("k", "v")).hasSameHashCodeAs(Map.entry("k", "v"))
                .isNotEqualTo(Map.entry("k", "other")).isNotEqualTo(Map.entry("other", "v"));
        assertThat(first.policy().getEntryIfPresentQuietly("missing")).isNull();
    }

    @Test
    void eviction_translates_keys_and_values_and_sets_the_local_maximum() {
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine.maximumSize(10))
                .build());
        cache.putAll(Map.of("a", "1", "b", "2", "c", "3"));
        cache.cleanUp();

        Policy.Eviction<String, String> eviction = cache.policy().eviction().orElseThrow();
        assertThat(eviction.isWeighted()).isFalse();
        assertThat(eviction.getMaximum()).isEqualTo(10);
        assertThat(eviction.coldest(10)).containsOnlyKeys("a", "b", "c").containsEntry("a", "1");
        assertThat(eviction.hottest(2)).hasSize(2);
        Set<String> coldest = eviction.coldest(stream -> stream.map(Map.Entry::getKey).collect(Collectors.toSet()));
        assertThat(coldest)
                .containsExactlyInAnyOrder("a", "b", "c");

        eviction.setMaximum(1);
        cache.cleanUp();
        assertThat(cache.estimatedSize()).isEqualTo(1);
        assertThat(cache.distributedPolicy().store().getAll(List.of("a", "b", "c"))).as("L1 only").hasSize(3);
    }

    @Test
    void weights_are_reported_per_key() {
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine
                .maximumWeight(100).weigher((String key, String value) -> value.length())).build());
        cache.put("k", "four");
        cache.cleanUp();

        Policy.Eviction<String, String> eviction = cache.policy().eviction().orElseThrow();
        assertThat(eviction.isWeighted()).isTrue();
        assertThat(eviction.weightOf("k")).hasValue(4);
        assertThat(eviction.weightedSize()).hasValue(4);
        assertThat(eviction.coldestWeighted(10)).containsOnlyKeys("k");
    }

    @Test
    void fixed_expiration_reports_ages_and_changes_the_local_duration() {
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine
                .expireAfterWrite(Duration.ofMinutes(5))).build());
        cache.put("k", "v");

        Policy.FixedExpiration<String, String> expiration = cache.policy().expireAfterWrite().orElseThrow();
        assertThat(expiration.getExpiresAfter()).isEqualTo(Duration.ofMinutes(5));
        assertThat(expiration.ageOf("k")).isPresent();
        assertThat(expiration.ageOf("missing")).isEmpty();
        assertThat(expiration.oldest(1)).containsOnlyKeys("k");
        long youngest = expiration.youngest(Stream::count);
        assertThat(youngest).isEqualTo(1);

        expiration.setExpiresAfter(Duration.ofMinutes(1));
        assertThat(expiration.getExpiresAfter()).isEqualTo(Duration.ofMinutes(1));
        assertThat(cache.policy().expireAfterAccess()).isEmpty();
        assertThat(cache.policy().expireVariably()).isEmpty();
    }

    @Test
    void emulated_fixed_expiration_behaves_as_caffeines() {
        AtomicLong nanos = new AtomicLong();
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine
                .ticker(nanos::get).expireAfterWrite(Duration.ofMinutes(10))
                .expireAfterAccess(Duration.ofMinutes(5))).build());
        cache.put("first", "v");
        nanos.addAndGet(Duration.ofMinutes(1).toNanos());
        cache.put("second", "v");

        Policy.FixedExpiration<String, String> writing = cache.policy().expireAfterWrite().orElseThrow();
        Policy.FixedExpiration<String, String> accessing = cache.policy().expireAfterAccess().orElseThrow();
        assertThat(writing.ageOf("first")).hasValue(Duration.ofMinutes(1));
        assertThat(writing.oldest(2).keySet()).containsExactly("first", "second");
        assertThat(writing.youngest(1)).containsOnlyKeys("second");

        nanos.addAndGet(Duration.ofMinutes(3).toNanos());
        assertThat(cache.getIfPresent("first")).as("a read moves the access, not the write").isEqualTo("v");
        assertThat(accessing.ageOf("first")).hasValue(Duration.ZERO);
        assertThat(writing.ageOf("first")).hasValue(Duration.ofMinutes(4));
        assertThat(accessing.oldest(1)).containsOnlyKeys("second");

        nanos.addAndGet(Duration.ofSeconds(121).toNanos());
        assertThat(cache.policy().getIfPresentQuietly("second")).as("not read for five minutes").isNull();
        assertThat(cache.policy().getIfPresentQuietly("first")).isEqualTo("v");

        // as in Caffeine, a new duration applies to the copies held at once
        writing.setExpiresAfter(Duration.ofMinutes(6));
        assertThat(writing.getExpiresAfter()).isEqualTo(Duration.ofMinutes(6));
        nanos.addAndGet(Duration.ofSeconds(1).toNanos());
        assertThat(cache.policy().getIfPresentQuietly("first")).isNull();

        writing.setExpiresAfter(LONG.multipliedBy(2));
        assertThat(writing.getExpiresAfter()).as("lowered to the maximum age, as configured").isEqualTo(LONG);
        assertThatThrownBy(() -> writing.setExpiresAfter(-1, TimeUnit.SECONDS))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // the core's work in the background is no access of a copy, as in Caffeine only the user's reads and writes are:
    // a message for it (here the echoes of the cache's own writes, held back until after the user's read) and the
    // revalidation of every copy (after a gap, a backdated invalidateAll) leave its access time and its place in the
    // access order as the user's reads did (found 2026-12-08: a late echo ordered a copy after a later read of
    // another, failing the test above)
    @Test
    @Covers(operations = {Operation.APPLY_MESSAGE, Operation.REVALIDATION})
    void messages_and_revalidations_are_no_access_of_a_copy() {
        AtomicLong nanos = new AtomicLong();
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine
                .ticker(nanos::get).expireAfterAccess(Duration.ofMinutes(5)).recordStats()).build());
        Policy.FixedExpiration<String, String> accessing = cache.policy().expireAfterAccess().orElseThrow();
        database.pauseDelivery();
        cache.put("first", "v");
        nanos.addAndGet(Duration.ofMinutes(1).toNanos());
        cache.put("second", "v");
        nanos.addAndGet(Duration.ofMinutes(3).toNanos());
        assertThat(cache.getIfPresent("first")).isEqualTo("v");

        database.resumeDelivery();
        await(() -> cache.distributedStats().writtenMessageCount() >= 2);
        assertThat(accessing.oldest(1)).as("after the messages").containsOnlyKeys("second");
        assertThat(accessing.ageOf("second")).hasValue(Duration.ofMinutes(3));

        // the pass a gap runs too, on any profile (a polled store has no gaps): every copy checked, all kept
        cache.distributedPolicy().store().invalidateAllOlderThan(LONG);
        await(() -> cache.distributedStats().revalidationKeptCount() >= 2);
        assertThat(accessing.oldest(1)).as("after the revalidation").containsOnlyKeys("second");
        assertThat(accessing.ageOf("second")).hasValue(Duration.ofMinutes(3));
        assertThat(accessing.ageOf("first")).hasValue(Duration.ZERO);
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within 10 s");
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
    }

    // VarExpiration's putIfAbsent of an asynchronous cache leaves a present copy untouched, as Caffeine's looks at it
    // quietly, but decides on the store as the map's putIfAbsent: a copy another instance removed, whose message has
    // not come yet, is no answer (a first fix answered from the copy, losing the write; found in review, 2026-12-22)
    @Test
    @Covers(operations = Operation.WRITE)
    void an_asynchronous_putIfAbsent_with_a_duration_decides_on_the_store() {
        Configurer<CaffeineConfigurer<String, String>> variable = caffeine -> caffeine
                .expireAfter(Expiry.writing((String key, String value) -> Duration.ofMinutes(5)));
        DistributedAsyncCache<String, String> holding = track(builder().withCaffeine(variable).buildAsync());
        DistributedAsyncCache<String, String> removing = track(builder().withCaffeine(variable).buildAsync());
        holding.synchronous().put("k", "old");
        assertThat(removing.synchronous().getIfPresent("k")).isEqualTo("old");

        database.pauseDelivery();
        removing.synchronous().invalidate("k");
        Policy.VarExpiration<String, String> writing =
                holding.synchronous().policy().expireVariably().orElseThrow();
        assertThat(writing.putIfAbsent("k", "new", Duration.ofMinutes(20))).as("absent in the store").isNull();
        database.resumeDelivery();

        assertThat(removing.synchronous().get("k", key -> "loaded")).as("written to the store").isEqualTo("new");
        assertThat(writing.getExpiresAfter("k")).as("the duration given, not the Expiry's")
                .hasValueSatisfying(left -> assertThat(left).isGreaterThan(Duration.ofMinutes(19)));
    }

    @Test
    @Covers(operations = Operation.WRITE)
    void variable_expiration_writes_through_the_store_with_a_local_duration() {
        DistributedCache<String, String> first = track(builder().withCaffeine(caffeine -> caffeine
                .expireAfter(Expiry.writing((String key, String value) -> Duration.ofMinutes(5)))).build());
        DistributedCache<String, String> second = track(builder().build());

        Policy.VarExpiration<String, String> expiration = first.policy().expireVariably().orElseThrow();
        assertThat(expiration.put("k", "v", Duration.ofMinutes(2))).isNull();
        assertThat(second.getIfPresent("k")).isEqualTo("v");
        assertThat(expiration.getExpiresAfter("k").orElseThrow()).isLessThanOrEqualTo(Duration.ofMinutes(2))
                .isGreaterThan(Duration.ofMinutes(1));

        assertThat(expiration.putIfAbsent("k", "other", Duration.ofMinutes(1))).isEqualTo("v");
        assertThat(expiration.compute("k", (key, current) -> current + "!", Duration.ofMinutes(3)))
                .isEqualTo("v!");
        assertThat(requireNonNull(first.distributedPolicy().store().get("k")).value()).isEqualTo("v!");
        assertThat(expiration.getExpiresAfter("k").orElseThrow()).isGreaterThan(Duration.ofMinutes(2));
        assertThat(expiration.oldest(5)).containsOnlyKeys("k");
    }

    // checked before the write, as by Caffeine: checked after it, the call failed with the value written everywhere
    @Test
    @SuppressWarnings("DataFlowIssue") // null where Caffeine rejects it
    void a_write_with_an_invalid_duration_writes_nothing() {
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine
                .expireAfter(Expiry.writing((String key, String value) -> Duration.ofMinutes(5)))).build());
        Policy.VarExpiration<String, String> expiration = cache.policy().expireVariably().orElseThrow();

        assertThatThrownBy(() -> expiration.put("k", "v", -1, TimeUnit.SECONDS))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> expiration.putIfAbsent("k", "v", -1, TimeUnit.SECONDS))
                .isInstanceOf(IllegalArgumentException.class);
        Duration negative = Duration.ofSeconds(-1);
        assertThatThrownBy(() -> expiration.compute("k", (key, value) -> "v", negative))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> expiration.put("k", "v", 1, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> expiration.putIfAbsent("k", "v", 1, null)).isInstanceOf(NullPointerException.class);

        assertThat(cache.distributedPolicy().store().get("k")).isNull();
    }

    // a duration of zero is valid, as by Caffeine: written, expired here at once; set as a fixed duration too
    @Test
    void a_write_with_a_zero_duration_is_accepted_as_by_caffeine() {
        Expiry<String, String> fiveMinutes = Expiry.writing((String key, String value) -> Duration.ofMinutes(5));
        Policy.VarExpiration<String, String> caffeine = Caffeine.newBuilder().expireAfter(fiveMinutes)
                .build().policy().expireVariably().orElseThrow();
        DistributedCache<String, String> cache = track(builder().withCaffeine(c -> c.expireAfter(fiveMinutes))
                .build());
        Policy.VarExpiration<String, String> expiration = cache.policy().expireVariably().orElseThrow();

        assertThat(caffeine.put("k", "v", 0, TimeUnit.SECONDS)).isNull();
        assertThat(expiration.put("k", "v", 0, TimeUnit.SECONDS)).isNull();
        assertThat(caffeine.putIfAbsent("other", "v", 0, TimeUnit.SECONDS)).isNull();
        assertThat(expiration.putIfAbsent("other", "v", 0, TimeUnit.SECONDS)).isNull();

        // and as the fixed duration of expireAfterAccess
        Policy.FixedExpiration<String, String> caffeineFixed = Caffeine.newBuilder()
                .expireAfterAccess(Duration.ofMinutes(5)).<String, String>build().policy().expireAfterAccess()
                .orElseThrow();
        Policy.FixedExpiration<String, String> fixed = track(builder().withCaffeine(c -> c
                .expireAfterAccess(Duration.ofMinutes(5))).build()).policy().expireAfterAccess().orElseThrow();
        caffeineFixed.setExpiresAfter(0, TimeUnit.SECONDS);
        fixed.setExpiresAfter(0, TimeUnit.SECONDS);
        assertThat(fixed.getExpiresAfter()).isEqualTo(caffeineFixed.getExpiresAfter()).isZero();
    }

    // a duration past what nanoseconds hold, saturated as Caffeine saturates it: the entry is kept, not expired at once
    @Test
    void a_duration_too_long_for_nanoseconds_is_saturated_as_by_caffeine() {
        Duration forever = Duration.ofSeconds(Long.MAX_VALUE);
        Cache<String, String> caffeine = Caffeine.newBuilder().expireAfterWrite(forever).expireAfterAccess(forever)
                .build();
        // longer than the values are valid in the store only with the maximum age for the store only
        DistributedCache<String, String> cache = track(builder(store -> store.expireStoreOnlyAfterWrite(LONG))
                .withCaffeine(c -> c.expireAfterWrite(forever).expireAfterAccess(forever)).build());
        for (Cache<String, String> side : List.of(caffeine, cache)) {
            side.put("k", "v");

            assertThat(side.policy().getIfPresentQuietly("k")).isEqualTo("v");
        }
        assertThat(cache.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .isEqualTo(caffeine.policy().expireAfterWrite().orElseThrow().getExpiresAfter());
    }

    @Test
    @Covers(operations = Operation.REFRESH)
    void refresh_after_write_follows_a_changed_duration() {
        DistributedLoadingCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine
                .refreshAfterWrite(Duration.ofMinutes(5))).build(key -> "v"));
        assertThat(cache.get("k")).isEqualTo("v");

        Policy.FixedRefresh<String, String> refresh = cache.policy().refreshAfterWrite().orElseThrow();
        assertThat(refresh.getRefreshesAfter()).isEqualTo(Duration.ofMinutes(5));
        assertThat(refresh.ageOf("k")).isPresent();

        refresh.setRefreshesAfter(Duration.ofMinutes(1));
        assertThat(refresh.getRefreshesAfter()).isEqualTo(Duration.ofMinutes(1));
        InternalCore<String, String> core = ((InternalDistributedLoadingCache<String, String>) cache).core;
        assertThat(core.refreshAfterWrite()).isEqualTo(Duration.ofMinutes(1));
    }

    @Test
    @Covers(operations = Operation.REFRESH)
    void refreshes_in_flight_are_unwrapped() throws Exception {
        CountDownLatch reloading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        DistributedLoadingCache<String, String> cache = track(builder().build(new CacheLoader<>() {
            @Override
            public String load(String key) {
                return "v1";
            }

            @Override
            public String reload(String key, String oldValue) throws InterruptedException {
                reloading.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                return "v2";
            }
        }));
        assertThat(cache.get("k")).isEqualTo("v1");
        cache.refresh("k");
        assertThat(reloading.await(5, TimeUnit.SECONDS)).isTrue();
        try {
            Map<String, CompletableFuture<String>> refreshes = cache.policy().refreshes();
            assertThat(refreshes).containsOnlyKeys("k");
            release.countDown();
            assertThat(refreshes.get("k").get(5, TimeUnit.SECONDS)).isEqualTo("v2");
        } finally {
            release.countDown();
        }
    }

    // the store's bounds through the distributed policy, as Caffeine's policy offers its own: only if built with them

    @Test
    void the_store_bounds_are_offered_only_if_the_cache_was_built_with_them() {
        DistributedCache<String, String> bounded = track(builder().build());
        Adapter<String, String> adapter = settings -> database.openStore("unbounded");
        DistributedCache<String, String> unbounded = track(DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .build());

        assertThat(bounded.distributedPolicy().store().expireEverywhereAfterWrite().orElseThrow().getExpiresAfter())
                .isEqualTo(LONG);
        assertThat(bounded.distributedPolicy().store().maximumSize().orElseThrow().getMaximumSize()).isEqualTo(1_000);
        assertThat(unbounded.distributedPolicy().store().expireEverywhereAfterWrite()).isEmpty();
        assertThat(unbounded.distributedPolicy().store().maximumSize()).isEmpty();
    }

    @Test
    void the_store_bounds_are_set_and_checked_as_the_builder_does() {
        DistributedCache<String, String> cache = track(builder().build());
        DistributedPolicy.FixedExpiry age = cache.distributedPolicy().store().expireEverywhereAfterWrite()
                .orElseThrow();
        DistributedPolicy.MaximumSize size = cache.distributedPolicy().store().maximumSize().orElseThrow();

        age.setExpiresAfter(Duration.ofMinutes(10));
        size.setMaximumSize(5);
        assertThat(age.getExpiresAfter()).isEqualTo(Duration.ofMinutes(10));
        assertThat(size.getMaximumSize()).isEqualTo(5);
        Duration negative = Duration.ofSeconds(-1);
        assertThatThrownBy(() -> age.setExpiresAfter(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> age.setExpiresAfter(negative)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> size.setMaximumSize(0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(age.getExpiresAfter()).isEqualTo(Duration.ofMinutes(10));
        assertThat(size.getMaximumSize()).isEqualTo(5);

        age.setExpiresAfter(ChronoUnit.FOREVER.getDuration());
        assertThat(age.getExpiresAfter()).as("capped, as by the builder").isEqualTo(Duration.ofNanos(Long.MAX_VALUE));
    }

    @Test
    void a_maximum_age_set_applies_to_the_copies_held_and_expireAfterWrite_follows_it_without_one_set() {
        AtomicLong nanos = new AtomicLong();
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine.ticker(nanos::get))
                .build());
        Policy.FixedExpiration<String, String> writing = cache.policy().expireAfterWrite().orElseThrow();
        DistributedPolicy.FixedExpiry age = cache.distributedPolicy().store().expireEverywhereAfterWrite()
                .orElseThrow();
        cache.put("k", "v");
        assertThat(writing.getExpiresAfter()).as("the maximum age without one set").isEqualTo(LONG);

        nanos.addAndGet(Duration.ofMinutes(5).toNanos());
        age.setExpiresAfter(Duration.ofMinutes(10));
        assertThat(writing.getExpiresAfter()).isEqualTo(Duration.ofMinutes(10));
        nanos.addAndGet(Duration.ofMinutes(4).toNanos());
        assertThat(cache.policy().getIfPresentQuietly("k")).isEqualTo("v");
        cache.put("longer", "v");

        age.setExpiresAfter(LONG.multipliedBy(2));
        assertThat(writing.getExpiresAfter()).as("following the maximum age").isEqualTo(LONG.multipliedBy(2));
        nanos.addAndGet(Duration.ofMinutes(2).toNanos());
        assertThat(cache.policy().getIfPresentQuietly("k")).as("lengthened again").isEqualTo("v");

        age.setExpiresAfter(Duration.ofMinutes(10));
        assertThat(cache.policy().getIfPresentQuietly("k")).as("ten minutes after its write").isNull();
        assertThat(cache.policy().getIfPresentQuietly("longer")).isEqualTo("v");
        nanos.addAndGet(Duration.ofMinutes(8).plusSeconds(1).toNanos());
        assertThat(cache.policy().getIfPresentQuietly("longer")).isNull();
    }

    @Test
    void a_shorter_maximum_age_lowers_expireAfterWrite_and_a_longer_one_lifts_it_up_to_what_was_set() {
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine
                .expireAfterWrite(Duration.ofMinutes(50))).build());
        Policy.FixedExpiration<String, String> writing = cache.policy().expireAfterWrite().orElseThrow();
        DistributedPolicy.FixedExpiry age = cache.distributedPolicy().store().expireEverywhereAfterWrite()
                .orElseThrow();
        assertThat(writing.getExpiresAfter()).isEqualTo(Duration.ofMinutes(50));

        age.setExpiresAfter(Duration.ofMinutes(30));
        assertThat(writing.getExpiresAfter()).as("lowered to the maximum age").isEqualTo(Duration.ofMinutes(30));
        age.setExpiresAfter(LONG.multipliedBy(2));
        assertThat(writing.getExpiresAfter()).isEqualTo(Duration.ofMinutes(50));
        writing.setExpiresAfter(LONG.multipliedBy(3));
        assertThat(writing.getExpiresAfter()).as("set at runtime: lowered, not rejected")
                .isEqualTo(LONG.multipliedBy(2));
    }

    @Test
    void a_local_expiry_longer_than_the_maximum_age_fails_the_build_unless_for_the_store_only() {
        DistributedCaffeine<String, String> writing = builder().withCaffeine(caffeine -> caffeine
                .expireAfterWrite(LONG.plusNanos(1)));
        assertThatThrownBy(writing::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("expireAfterWrite").hasMessageContaining("expireStoreOnlyAfterWrite");
        DistributedCaffeine<String, String> accessing = builder().withCaffeine(caffeine -> caffeine
                .expireAfterAccess(LONG.plusNanos(1)));
        assertThatThrownBy(accessing::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("expireAfterAccess").hasMessageContaining("expireStoreOnlyAfterWrite");
        DistributedCache<String, String> equal = track(builder().withCaffeine(caffeine -> caffeine
                .expireAfterWrite(LONG).expireAfterAccess(LONG)).build());
        assertThat(equal.policy().expireAfterAccess().orElseThrow().getExpiresAfter()).isEqualTo(LONG);

        DistributedCache<String, String> storeOnly = track(builder(store -> store.expireStoreOnlyAfterWrite(LONG))
                .withCaffeine(caffeine -> caffeine.expireAfterWrite(LONG.multipliedBy(2))
                        .expireAfterAccess(LONG.multipliedBy(2))).build());
        assertThat(storeOnly.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .as("copies meant to outlive the store's values").isEqualTo(LONG.multipliedBy(2));
        assertThat(storeOnly.policy().expireAfterAccess().orElseThrow().getExpiresAfter())
                .isEqualTo(LONG.multipliedBy(2));

        Adapter<String, String> adapter = settings -> database.openStore("unbounded");
        DistributedCache<String, String> unbounded = track(DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withCaffeine(caffeine -> caffeine.expireAfterWrite(LONG.multipliedBy(2))).build());
        assertThat(unbounded.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .as("without a maximum age, nothing to outlive").isEqualTo(LONG.multipliedBy(2));
    }

    @Test
    void under_an_expiry_a_shorter_maximum_age_bounds_the_copies_held_and_a_longer_one_lengthens_none() {
        AtomicLong nanos = new AtomicLong();
        DistributedCache<String, String> cache = track(builder().withCaffeine(caffeine -> caffeine.ticker(nanos::get)
                .expireAfter(Expiry.writing((String key, String value) -> Duration.ofMinutes(50)))).build());
        DistributedPolicy.FixedExpiry age = cache.distributedPolicy().store().expireEverywhereAfterWrite()
                .orElseThrow();
        cache.put("k", "v");

        age.setExpiresAfter(Duration.ofMinutes(10));
        cache.put("capped", "v");
        age.setExpiresAfter(LONG);
        nanos.addAndGet(Duration.ofMinutes(10).plusSeconds(1).toNanos());
        assertThat(cache.policy().getIfPresentQuietly("k")).isNull();
        assertThat(cache.policy().getIfPresentQuietly("capped")).as("keeps what was left of it").isNull();
        cache.put("after", "v");
        nanos.addAndGet(Duration.ofMinutes(49).toNanos());
        assertThat(cache.policy().getIfPresentQuietly("after")).as("the expiry's own duration").isEqualTo("v");
    }
}
