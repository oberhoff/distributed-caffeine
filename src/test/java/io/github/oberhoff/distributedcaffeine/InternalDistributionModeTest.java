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

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Policy;
import com.github.benmanes.caffeine.cache.RemovalCause;
import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code withDistributionMode}: {@code INVALIDATE} by default; {@code NONE} subscribes to nothing, so a change made
 * elsewhere reaches a local copy only through Caffeine's expiry, which defaults to the store's maximum age.
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
class InternalDistributionModeTest {

    private static final Duration MAXIMUM_AGE = Duration.ofHours(1);

    private final InMemoryDatabase database = new InMemoryDatabase();
    private final List<AutoCloseable> closeables = new ArrayList<>();
    private final AtomicInteger subscriptions = new AtomicInteger();
    private final AtomicLong nanos = new AtomicLong();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
    }

    private DistributedCaffeine<String, String> builder() {
        return builder(database);
    }

    private DistributedCaffeine<String, String> builder(InMemoryDatabase database) {
        Adapter<String, String> adapter = settings ->
                // the feed whatever the profile's change source: these tests count its subscriptions
                new InternalCoreTest.DelegatingStore(database.openFeed("cache")) {
                    @Override
                    public ChangeSubscription subscribe(ChangeListener listener) {
                        subscriptions.incrementAndGet();
                        return super.subscribe(listener);
                    }
                };
        return DistributedCaffeine.newBuilder(InternalCoreTest.offered(adapter))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.withPollInterval(Duration.ofMillis(10))
                        .expireEverywhereAfterWrite(MAXIMUM_AGE).withMaximumSize(1_000));
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private DistributedCache<String, String> none(
            Function<DistributedCaffeine<String, String>, DistributedCaffeine<String, String>> configuration) {
        return track(configuration.apply(builder().withDistributionMode(DistributionMode.NONE)).build());
    }

    @Test
    @Covers(operations = Operation.APPLY_MESSAGE)
    void invalidation_is_the_default() {
        DistributedCache<String, String> writer = track(builder().build());
        DistributedCache<String, String> holder = track(builder().build());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (holder.policy().getIfPresentQuietly("k") != null && System.nanoTime() < deadline) {
            pause(5);
        }
        assertThat(holder.policy().getIfPresentQuietly("k")).as("dropped by the message").isNull();
        assertThat(subscriptions).hasValue(2);
    }

    // README, "Settings by goal": no local copies. An expiry of zero keeps every copy from being served, whether the
    // eviction ran already or not (it runs in the background), the size of zero frees it. A synchronous cache only:
    // an asynchronous one's expiry is set once the future completed, in its callback, so a read right after may still
    // get it (plain Caffeine alike, measured 2026-12-12: 3,591 of 20,000 reads; seen on GitHub's runners)
    @Test
    @Covers(operations = Operation.READ)
    void an_expiry_and_a_size_of_zero_read_every_value_from_the_store() {
        DistributedCache<String, String> writer = track(builder().build());
        DistributedCache<String, String> reader = none(InternalDistributionModeTest::withoutCopies);
        long read = reader.distributedStats().storeReadCount();

        for (int i = 0; i < 500; i++) {
            String value = "v" + i;
            writer.put("k", value);

            assertThat(reader.getIfPresent("k")).isEqualTo(value);
            assertThat(reader.get("k", key -> "source")).isEqualTo(value);
            reader.put("own", value);
            assertThat(reader.getIfPresent("own")).as("its own write too").isEqualTo(value);
        }

        assertThat(reader.distributedStats().storeReadCount() - read).as("a read each").isEqualTo(1_500);
        reader.cleanUp();
        assertThat(reader.estimatedSize()).isZero();
    }

    private static DistributedCaffeine<String, String> withoutCopies(DistributedCaffeine<String, String> builder) {
        return builder.withCaffeine(caffeine -> caffeine.expireAfterWrite(Duration.ZERO).maximumSize(0).recordStats());
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE})
    void none_subscribes_to_nothing_and_a_change_elsewhere_reaches_a_copy_only_through_expiry() {
        DistributedCache<String, String> writer = track(builder().build());
        DistributedCache<String, String> holder = none(builder -> builder
                .withCaffeine(caffeine -> caffeine.ticker(nanos::get)));
        assertThat(subscriptions).as("only the writer subscribed").hasValue(1);
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");
        writer.invalidateAll();
        pause(100);
        assertThat(holder.getIfPresent("k")).as("no message reaches it").isEqualTo("old");

        nanos.addAndGet(MAXIMUM_AGE.plusSeconds(1).toNanos());
        assertThat(holder.getIfPresent("k")).as("expired after the store's maximum age, read again").isNull();
        assertThat(holder.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
    }

    @Test
    @Covers(operations = {Operation.READ, Operation.WRITE})
    void none_sees_its_own_writes() {
        DistributedCache<String, String> cache = none(Function.identity());

        cache.put("a", "1");
        cache.putAll(java.util.Map.of("b", "2", "c", "3"));
        cache.asMap().merge("a", "+", String::concat);

        assertThat(cache.getIfPresent("a")).isEqualTo("1+");
        assertThat(requireNonNull(cache.distributedPolicy().store().get("b")).value()).isEqualTo("2");
    }

    // without anything bounding the copies' age, the policy shows the expiry plain Caffeine shows for the same local
    // settings: none without one, the access expiry alone with it alone. Before, expireAfterWrite at 292 years (the
    // fresh audit, 2026-12-23)
    @Test
    @Covers(operations = Operation.READ)
    void without_a_bound_the_policy_shows_the_expiry_caffeine_shows() {
        List<Function<DistributedCaffeine<String, String>, DistributedCaffeine<String, String>>> settings = List.of(
                Function.identity(),
                builder -> builder.withCaffeine(caffeine -> caffeine.expireAfterAccess(Duration.ofMinutes(10))),
                builder -> builder.withStore(store -> store.expireStoreOnlyAfterWrite(Duration.ofHours(1))));
        List<Caffeine<Object, Object>> plain = List.of(Caffeine.newBuilder(),
                Caffeine.newBuilder().expireAfterAccess(Duration.ofMinutes(10)), Caffeine.newBuilder());
        for (int i = 0; i < settings.size(); i++) {
            DistributedCache<String, String> cache = track(settings.get(i).apply(unbounded()).build());
            Policy<Object, Object> expected = plain.get(i).build().policy();
            assertThat(cache.policy().expireAfterWrite().isPresent()).as("expireAfterWrite, settings " + i)
                    .isEqualTo(expected.expireAfterWrite().isPresent());
            assertThat(cache.policy().expireAfterAccess().isPresent()).as("expireAfterAccess, settings " + i)
                    .isEqualTo(expected.expireAfterAccess().isPresent());
            assertThat(cache.policy().expireVariably().isPresent()).as("expireVariably, settings " + i)
                    .isEqualTo(expected.expireVariably().isPresent());
        }
    }

    // the expiry settings changed after a build: refused, as Caffeine's builder takes its expiry once and a later build
    // could not apply them. Ignored, a maximum age set after the first build left the next cache's copies without
    // one, and an access expiry was dropped (the fresh audit, 2026-12-23); unchanged, the builder builds again
    @Test
    @Covers(operations = Operation.READ)
    void a_build_after_the_expiry_settings_changed_is_refused() {
        DistributedCaffeine<String, String> local = unbounded();
        local.build().close();
        local.build().close();
        local.withCaffeine(caffeine -> caffeine.expireAfterAccess(Duration.ofMinutes(10)));
        assertThatThrownBy(local::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("expiry settings");

        DistributedCaffeine<String, String> stored = unbounded();
        stored.build().close();
        stored.withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1)));
        assertThatThrownBy(stored::build).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("expiry settings");
    }

    // an Error (the heap full for a moment) after the store applied a write: its outcome unknown, so the copy held
    // goes, as invalidate takes it. Kept, the old copy stayed trusted, and without distribution no message drops it
    // (the fresh audit, 2026-12-23)
    @ParameterizedTest
    @ValueSource(strings = {"put", "putAll", "compute"})
    @Covers(operations = Operation.WRITE)
    void an_error_after_the_store_applied_a_write_leaves_no_old_copy_held(String operation) {
        AtomicBoolean erring = new AtomicBoolean();
        DistributedCache<String, String> cache = track(DistributedCaffeine.newBuilder((Adapter<String, String>)
                        settings -> new InternalCoreTest.DelegatingStore(database.openStore("cache")) {
                            @Override
                            public WriteResult write(Collection<Write> writes) {
                                WriteResult result = super.write(writes);
                                if (erring.getAndSet(false)) {
                                    throw new OutOfMemoryError("for a moment");
                                }
                                return result;
                            }
                        })
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withDistributionMode(DistributionMode.NONE).build());
        cache.put("k", "old");
        Runnable write = switch (operation) {
            case "put" -> () -> cache.put("k", "new");
            case "putAll" -> () -> cache.putAll(java.util.Map.of("k", "new"));
            default -> () -> cache.asMap().compute("k", (key, value) -> "new");
        };
        erring.set(true);

        assertThatThrownBy(write::run).isInstanceOf(OutOfMemoryError.class);

        assertThat(cache.getIfPresent("k")).as("the store's").isEqualTo("new");
    }

    // a builder without the maximum age the others set
    private DistributedCaffeine<String, String> unbounded() {
        return DistributedCaffeine.newBuilder((Adapter<String, String>) settings -> database.openStore("cache"))
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()));
    }

    @Test
    @Covers(operations = Operation.READ)
    void every_copy_expires_at_the_maximum_age_at_the_latest() {
        DistributedCache<String, String> defaulted = none(Function.identity());
        assertThat(defaulted.policy().expireAfterWrite().orElseThrow().getExpiresAfter()).isEqualTo(MAXIMUM_AGE);

        DistributedCache<String, String> configured = none(builder -> builder
                .withCaffeine(caffeine -> caffeine.expireAfterWrite(Duration.ofMinutes(5))));
        assertThat(configured.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .as("a shorter one is kept").isEqualTo(Duration.ofMinutes(5));

        DistributedCache<String, String> equal = none(builder -> builder
                .withCaffeine(caffeine -> caffeine.expireAfterWrite(MAXIMUM_AGE)));
        assertThat(equal.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .as("one as long is kept").isEqualTo(MAXIMUM_AGE);

        DistributedCache<String, String> variable = none(builder -> builder.withCaffeine(caffeine -> caffeine
                .expireAfter(Expiry.writing((String key, String value) -> Duration.ofMinutes(2)))));
        assertThat(variable.policy().expireVariably()).isPresent();
        assertThat(variable.policy().expireAfterWrite()).isEmpty();

        DistributedCache<String, String> accessOnly = none(builder -> builder
                .withCaffeine(caffeine -> caffeine.expireAfterAccess(Duration.ofMinutes(10))));
        assertThat(accessOnly.policy().expireAfterAccess()).isPresent();
        assertThat(accessOnly.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .as("access alone does not bound the age").isEqualTo(MAXIMUM_AGE);

        DistributedCache<String, String> distributed = track(builder().build());
        assertThat(distributed.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .as("with distribution too: a message dropping it may be lost").isEqualTo(MAXIMUM_AGE);
    }

    @Test
    @Covers(operations = Operation.READ)
    void a_copy_expires_at_the_maximum_age_after_its_write_not_after_its_install() {
        AtomicLong storeMicros = new AtomicLong(TimeUnit.DAYS.toMicros(20_000));
        InMemoryDatabase aging = new InMemoryDatabase(storeMicros::get, 1);
        DistributedCache<String, String> writer = track(builder(aging).build());
        List<String> evicted = new CopyOnWriteArrayList<>();
        DistributedCache<String, String> holder = track(builder(aging).withDistributionMode(DistributionMode.NONE)
                .withCaffeine(caffeine -> caffeine.ticker(nanos::get).executor(Runnable::run).evictionListener(
                        (String key, String value, RemovalCause cause) -> evicted.add(key + " " + cause)))
                .build());
        writer.put("old", "v");
        storeMicros.addAndGet(MAXIMUM_AGE.minusMinutes(1).toNanos() / 1_000);
        writer.put("young", "v");

        // both read now: "old" written 59 minutes ago, "young" just now
        assertThat(holder.getIfPresent("old")).isEqualTo("v");
        assertThat(holder.getIfPresent("young")).isEqualTo("v");
        assertThat(holder.policy().expireAfterWrite().orElseThrow().getExpiresAfter())
                .as("the policy still shows Caffeine's fixed expiry").isEqualTo(MAXIMUM_AGE);
        assertThat(holder.policy().expireVariably()).isEmpty();

        nanos.addAndGet(Duration.ofSeconds(59).toNanos());
        assertThat(holder.policy().getIfPresentQuietly("old")).isEqualTo("v");

        nanos.addAndGet(Duration.ofSeconds(2).toNanos());
        assertThat(holder.policy().getIfPresentQuietly("old"))
                .as("gone at the maximum age after its write, not an hour after its install").isNull();
        assertThat(holder.policy().getIfPresentQuietly("young")).as("a young row's copy lives on").isEqualTo("v");
        holder.cleanUp();
        assertThat(evicted).as("reported as Caffeine reports an expiry").containsExactly("old EXPIRED");

        nanos.addAndGet(MAXIMUM_AGE.minusMinutes(1).toNanos());
        assertThat(holder.policy().getIfPresentQuietly("young")).isNull();
    }

    @Test
    @Covers(operations = Operation.READ)
    void a_user_expiry_and_its_policy_are_bounded_by_the_age_of_the_row_too() {
        AtomicLong storeMicros = new AtomicLong(TimeUnit.DAYS.toMicros(20_000));
        InMemoryDatabase aging = new InMemoryDatabase(storeMicros::get, 1);
        DistributedCache<String, String> writer = track(builder(aging).build());
        DistributedCache<String, String> holder = track(builder(aging).withDistributionMode(DistributionMode.NONE)
                .withCaffeine(caffeine -> caffeine.ticker(nanos::get)
                        .expireAfter(Expiry.writing((String key, String value) -> MAXIMUM_AGE.multipliedBy(2))))
                .build());
        writer.put("old", "v");
        storeMicros.addAndGet(MAXIMUM_AGE.minusMinutes(1).toNanos() / 1_000);

        assertThat(holder.getIfPresent("old")).isEqualTo("v");
        Policy.VarExpiration<String, String> expiration = holder.policy().expireVariably().orElseThrow();
        // what was left of the row's maximum age when read (the store's monotonic clock may add a microsecond)
        assertThat(expiration.getExpiresAfter("old").orElseThrow())
                .isBetween(Duration.ofSeconds(59), Duration.ofSeconds(61));
        expiration.setExpiresAfter("old", MAXIMUM_AGE);
        assertThat(expiration.getExpiresAfter("old").orElseThrow()).as("not lengthened through the policy either")
                .isBetween(Duration.ofSeconds(59), Duration.ofSeconds(61));

        nanos.addAndGet(Duration.ofSeconds(61).toNanos());
        assertThat(holder.policy().getIfPresentQuietly("old")).isNull();
    }

    @Test
    @SuppressWarnings("DataFlowIssue") // the null mode is the point: it is rejected
    @Covers(operations = Operation.READ)
    void the_mode_is_set_once_and_a_builder_with_none_builds_again() {
        DistributedCaffeine<String, String> builder = builder().withDistributionMode(DistributionMode.NONE);
        assertThatThrownBy(() -> builder.withDistributionMode(DistributionMode.INVALIDATE))
                .isInstanceOf(IllegalStateException.class);
        DistributedCaffeine<String, String> fresh = builder();
        assertThatThrownBy(() -> fresh.withDistributionMode(null)).isInstanceOf(NullPointerException.class);

        // one open cache per adapter: the first is closed before the builder builds again
        builder.build().close();
        DistributedCache<String, String> second = track(builder.build());
        assertThat(second.policy().expireAfterWrite()).isPresent();
    }
}
