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
package io.github.oberhoff.distributedcaffeine.adapter.mongodb;

import com.github.benmanes.caffeine.cache.RemovalCause;
import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.github.oberhoff.distributedcaffeine.DistributedAsyncLoadingCache;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.JacksonSerializer;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.RecordingListener;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.testing.LogCapture;
import io.github.oberhoff.distributedcaffeine.testing.SilencingProxy;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.UnaryOperator;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The MongoDB adapter end to end: caches distributing through it in every mode and format, the schema checks on
 * start, names, and recovery after a lost history.
 *
 * @author Andreas Oberhoff
 */
@Timeout(60)
@SuppressWarnings("resource") // every cache and store a test opens is closed after it (@AfterEach)
abstract class MongoAdapterTest {

    private static final Duration LONG = Duration.ofHours(1);

    private final MongoTestDatabase database = MongoTestDatabase.get();
    private final String collection = MongoTestDatabase.freshCollection();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
        // every cache closed: the shared registry is empty again (a leak would grow with every cache opened)
        assertThat(MongoWatcher.watchedClients()).as("no client watched any more").isZero();
    }

    private <C extends AutoCloseable> C track(C closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private MongoAdapter.Builder adapter() {
        return MongoAdapter.newBuilder(database.client, "adapter", collection);
    }

    // the cache's collection, for the test's own writes: with the majority's write concern, as the cache reads with the
    // majority's read concern; MongoDB 4's default (w:1) returns before the write is the majority's, so a start right
    // after it could still read the documents from before (MongoDB 5 made the majority the default)
    private MongoCollection<Document> documents() {
        return database.client.getDatabase("adapter").getCollection(collection)
                .withWriteConcern(WriteConcern.MAJORITY);
    }

    private DistributedCaffeine<String, String> strings(MongoAdapter<String, String> adapter) {
        return DistributedCaffeine.newBuilder(adapter)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000));
    }

    private DistributedCache<String, String> cache(Function<DistributedCaffeine<String, String>,
            DistributedCaffeine<String, String>> configuration) {
        return track(configuration.apply(strings(adapter().build())).build());
    }

    // distribution

    @Test
    void a_write_elsewhere_drops_the_held_copy() {
        DistributedCache<String, String> writer = cache(Function.identity());
        DistributedCache<String, String> holder = cache(Function.identity());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("new");
        holder.invalidate("k");
        await(() -> writer.policy().getIfPresentQuietly("k") == null);
        assertThat(writer.getIfPresent("k")).isNull();
    }

    @Test
    void with_population_a_write_elsewhere_replaces_the_held_copy() {
        DistributedCache<String, String> writer = cache(Function.identity());
        DistributedCache<String, String> holder = cache(builder ->
                builder.withDistributionMode(DistributionMode.UPDATE));
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        writer.put("k", "new");

        await(() -> "new".equals(holder.policy().getIfPresentQuietly("k")));
    }

    @Test
    void invalidateAll_reaches_every_instance_and_the_store() {
        DistributedCache<String, String> first = cache(Function.identity());
        DistributedCache<String, String> second = cache(Function.identity());
        first.putAll(Map.of("a", "1", "b", "2"));
        assertThat(second.getAllPresent(List.of("a", "b"))).isEqualTo(Map.of("a", "1", "b", "2"));

        first.invalidateAll();

        await(() -> second.asMap().isEmpty());
        assertThat(second.getAllPresent(List.of("a", "b"))).isEmpty();
    }

    @Test
    void caches_in_one_collection_are_told_apart_by_their_discriminator_and_share_one_stream() {
        DistributedCache<String, String> orders = track(strings(adapter().withDiscriminator("orders").build()).build());
        DistributedCache<String, String> users = track(strings(adapter().withDiscriminator("users").build()).build());
        DistributedCache<String, String> otherCollection = track(strings(MongoAdapter.newBuilder(database.client,
                "adapter", collection + "_other").build()).build());
        DistributedCache<String, String> ordersHolder = track(strings(adapter().withDiscriminator("orders").build())
                .build());

        orders.put("k", "order");
        users.put("k", "user");
        otherCollection.put("k", "other");
        assertThat(ordersHolder.getIfPresent("k")).isEqualTo("order");
        users.invalidateAll();
        orders.put("k", "order 2");

        assertThat(requireNonNull(orders.distributedPolicy().store().get("k")).value()).isEqualTo("order 2");
        assertThat(users.distributedPolicy().store().get("k")).isNull();
        assertThat(otherCollection.getIfPresent("k")).isEqualTo("other");
        await(() -> ordersHolder.policy().getIfPresentQuietly("k") == null);
        assertThat(ordersHolder.getIfPresent("k")).isEqualTo("order 2");
    }

    record Order(String id, int amount, List<String> tags) {
    }

    @Test
    void every_format_round_trips_and_values_are_never_read_as_operators() {
        DistributedCache<String, Order> binary = track(DistributedCaffeine.newBuilder(
                        MongoAdapter.newBuilder(database.client, "adapter", collection + "_binary")
                                .<String, Order>build())
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(100)).build());
        binary.put("k", new Order("o1", 3, List.of("a")));
        assertThat(requireNonNull(binary.distributedPolicy().store().get("k")).value())
                .isEqualTo(new Order("o1", 3, List.of("a")));

        DistributedCache<String, Order> json = track(DistributedCaffeine.newBuilder(
                        MongoAdapter.newBuilder(database.client, "adapter", collection + "_json")
                                .<String, Order>build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(new JacksonSerializer<>(Order.class, true)))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(100)).build());
        json.put("k", new Order("$o2", 5, List.of("$x", "y")));
        assertThat(requireNonNull(json.distributedPolicy().store().get("k")).value())
                .isEqualTo(new Order("$o2", 5, List.of("$x", "y")));
        BsonDocument stored = requireNonNull(database.client.getDatabase("adapter")
                .getCollection(collection + "_json", BsonDocument.class)
                .find(new Document("_id.h", new Document("$exists", true))).first());
        assertThat(requireNonNull(stored.get("value")).isDocument()).as("stored as BSON").isTrue();

        DistributedCache<String, String> text = cache(Function.identity());
        text.put("$key", "$set");
        text.put("k", "ünïcödé");
        assertThat(requireNonNull(text.distributedPolicy().store().get("$key")).value()).isEqualTo("$set");
        assertThat(requireNonNull(text.distributedPolicy().store().get("k")).value()).isEqualTo("ünïcödé");
    }

    @Test
    void an_asynchronous_loading_cache_loads_through_the_store() throws Exception {
        DistributedAsyncLoadingCache<String, String> loading = track(strings(adapter().build())
                .buildAsync((key, executor) -> CompletableFuture.completedFuture("loaded-" + key)));
        DistributedCache<String, String> reader = cache(Function.identity());

        assertThat(loading.get("k").get(10, TimeUnit.SECONDS)).isEqualTo("loaded-k");
        assertThat(reader.getIfPresent("k")).isEqualTo("loaded-k");
    }

    // recovery

    @Test
    @Produces(stores = RealStore.MONGODB, faults = {Fault.HISTORY_LOST, Fault.GAP})
    void a_lost_history_is_a_gap_after_which_held_values_are_checked() {
        DistributedCache<String, String> writer = cache(builder -> builder
                .withCaffeine(CaffeineConfigurer::recordStats));
        DistributedCache<String, String> holder = cache(builder -> builder
                .withCaffeine(CaffeineConfigurer::recordStats));
        writer.put("k", "v");
        assertThat(holder.getIfPresent("k")).isEqualTo("v");

        MongoWatcher.simulateHistoryLost(database.client, new MongoLocation("adapter", collection,
                MongoAdapter.DEFAULT_DISCRIMINATOR, Format.TEXT, Format.TEXT));

        await(() -> holder.distributedStats().gapCount() == 1);
        await(() -> holder.distributedStats().revalidatedCount() >= 1);
        writer.put("k", "after the gap");
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("after the gap");
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.LOSS)
    void writes_during_an_interruption_arrive_when_the_stream_resumes() {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder =
                cache(builder -> builder.withCaffeine(CaffeineConfigurer::recordStats));
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        MongoWatcher.simulateInterruption(database.client, new MongoLocation("adapter", collection,
                MongoAdapter.DEFAULT_DISCRIMINATOR, Format.TEXT, Format.TEXT));
        // counted, not awaited as a state: the core resumes at once, so DEGRADED may last milliseconds only
        await(() -> holder.distributedStats().interruptionCount() >= 1);
        writer.put("k", "written while interrupted");

        await(() -> holder.distributedPolicy().synchronizationState()
                == io.github.oberhoff.distributedcaffeine.SynchronizationState.SYNCHRONIZED);
        // resumed from the token, which is a gap: the write's event arrives or the revalidation finds it
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("written while interrupted");
    }

    @Test
    void a_cache_joining_with_another_collection_while_the_stream_recovers_loses_no_event() {
        DistributedCache<String, String> holder =
                cache(builder -> builder.withCaffeine(CaffeineConfigurer::recordStats));
        long interruptions = holder.distributedStats().interruptionCount();
        MongoWatcher.simulateInterruption(database.client, new MongoLocation("adapter", collection,
                MongoAdapter.DEFAULT_DISCRIMINATOR, Format.TEXT, Format.TEXT));
        // the core resumes at once; the join may come before, during or after it
        await(() -> holder.distributedStats().interruptionCount() > interruptions);

        // widening the stream needs it open: a join while it is lost reopens it
        String other = MongoTestDatabase.freshCollection();
        DistributedCache<String, String> joining = track(strings(MongoAdapter.newBuilder(database.client, "adapter",
                other).build()).build());
        DistributedCache<String, String> writer = track(strings(MongoAdapter.newBuilder(database.client, "adapter",
                other).build()).withDistributionMode(DistributionMode.NONE).build());
        writer.put("k", "old");
        assertThat(joining.getIfPresent("k")).isEqualTo("old");
        writer.put("k", "new");

        await(() -> joining.policy().getIfPresentQuietly("k") == null);
        await(() -> holder.distributedPolicy().synchronizationState()
                == io.github.oberhoff.distributedcaffeine.SynchronizationState.SYNCHRONIZED);
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.SLOWER_THAN_WINDOW)
    void a_slow_database_is_waited_for_and_not_taken_for_a_broken_one() throws Exception {
        SilencingProxy proxy = track(new SilencingProxy(database.host(),
                database.port()));
        com.mongodb.client.MongoClient client = track(com.mongodb.client.MongoClients.create(
                "mongodb://127.0.0.1:" + proxy.port() + "/?directConnection=true"));
        DistributedCache<String, String> writer = track(strings(MongoAdapter.newBuilder(client, "adapter", collection)
                .build()).withDistributionMode(DistributionMode.NONE).build());
        DistributedCache<String, String> holder = track(strings(MongoAdapter.newBuilder(client, "adapter", collection)
                .build()).build());
        writer.put("k", "before");
        assertThat(holder.getIfPresent("k")).isEqualTo("before");

        // every chunk either way a quarter of a second late: a round trip of at least half a second
        proxy.delay(Duration.ofMillis(250));
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        for (int index = 0; System.nanoTime() < until; index++) {
            String value = "slow " + index;
            writer.put("k", value);
            await(() -> holder.policy().getIfPresentQuietly("k") == null);
            assertThat(holder.getIfPresent("k")).isEqualTo(value);
            assertThat(holder.distributedPolicy().synchronizationState()).as("slow, not interrupted")
                    .isEqualTo(io.github.oberhoff.distributedcaffeine.SynchronizationState.SYNCHRONIZED);
        }
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = {Fault.GAP, Fault.ROW_LOST})
    void a_collection_dropped_under_the_caches_is_a_gap_and_watching_goes_on() {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder = cache(Function.identity());
        writer.putAll(Map.of("a", "1", "b", "2"));
        assertThat(holder.getAllPresent(List.of("a", "b"))).hasSize(2);

        documents().drop();

        // every document is gone, which no write announces: the revalidation after the gap drops what is held
        await(() -> holder.policy().getIfPresentQuietly("a") == null
                && holder.policy().getIfPresentQuietly("b") == null);
        assertThat(holder.getIfPresent("a")).isNull();
        writer.put("a", "written after the drop");
        assertThat(holder.getIfPresent("a")).isEqualTo("written after the drop");
        writer.put("a", "written again");
        await(() -> holder.policy().getIfPresentQuietly("a") == null);
        assertThat(holder.getIfPresent("a")).isEqualTo("written again");
    }

    @Test
    void a_database_dropped_under_the_caches_is_a_gap_and_watching_goes_on() {
        String databaseName = "dropped_" + MongoTestDatabase.freshCollection();
        Function<DistributionMode, DistributedCache<String, String>> cacheOf = mode -> track(strings(
                MongoAdapter.newBuilder(database.client, databaseName, collection).build())
                .withDistributionMode(mode).build());
        DistributedCache<String, String> writer = cacheOf.apply(DistributionMode.NONE);
        DistributedCache<String, String> holder = cacheOf.apply(DistributionMode.INVALIDATE);
        writer.put("a", "1");
        assertThat(holder.getIfPresent("a")).isEqualTo("1");

        database.client.getDatabase(databaseName).drop();

        await(() -> holder.policy().getIfPresentQuietly("a") == null);
        writer.put("a", "written after the drop");
        assertThat(holder.getIfPresent("a")).isEqualTo("written after the drop");
        writer.put("a", "written again");
        await(() -> holder.policy().getIfPresentQuietly("a") == null);
        assertThat(holder.distributedPolicy().synchronizationState())
                .isEqualTo(io.github.oberhoff.distributedcaffeine.SynchronizationState.SYNCHRONIZED);
    }

    @Test
    void a_client_timeout_bounds_each_batch_of_a_large_read_not_the_whole_read() throws Exception {
        SilencingProxy proxy = track(new SilencingProxy(database.host(),
                database.port()));
        com.mongodb.client.MongoClient timed = track(com.mongodb.client.MongoClients.create(
                com.mongodb.MongoClientSettings.builder()
                        .applyConnectionString(new com.mongodb.ConnectionString(
                                "mongodb://127.0.0.1:" + proxy.port() + "/?directConnection=true"))
                        .timeout(2, TimeUnit.SECONDS)
                        .build()));
        var store = track(MongoAdapter.newBuilder(timed, "adapter", collection).build()
                .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        // 24 MB of values: a read of all of them takes several batches
        String value = "x".repeat(3_000);
        List<Document> rows = new ArrayList<>();
        for (int index = 0; index < 8_000; index++) {
            rows.add(new Document("_id", new Document("d", MongoAdapter.DEFAULT_DISCRIMINATOR).append("h", "h" + index))
                    .append("key", "k" + index).append("value", value).append("state", "VALUE")
                    .append("version", (long) index + 1).append("writeTime", java.time.Instant.now()));
        }
        documents().insertMany(rows);

        // every round trip takes most of a second: the read as a whole takes longer than the timeout, each batch not
        proxy.delayRequests(Duration.ofMillis(1_200));
        assertThat(store.pruneToSize(100, Duration.ZERO, Integer.MAX_VALUE)).isEqualTo(7_900);
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = {Fault.LOST, Fault.LOSS})
    void a_change_stream_the_network_silently_stopped_carrying_is_resumed() throws Exception {
        SilencingProxy proxy = track(new SilencingProxy(database.host(),
                database.port()));
        com.mongodb.client.MongoClient proxied = track(com.mongodb.client.MongoClients.create(
                "mongodb://127.0.0.1:" + proxy.port() + "/?directConnection=true"));
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder = track(strings(MongoAdapter.newBuilder(proxied, "adapter", collection)
                .build()).build());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        // the stream's connection carries nothing any more, and is not closed either: its getMore would wait for good
        proxy.silenceOpenConnections();
        writer.put("k", "written while the stream was silent");

        assertThat(awaitUpTo(() -> holder.policy().getIfPresentQuietly("k") == null,
                Duration.ofSeconds(MongoWatcher.OPERATION_TIMEOUT_SECONDS + 20), Duration.ofMillis(50)))
                .as("resumed on a new connection, the write's event arrives").isTrue();
        assertThat(holder.getIfPresent("k")).isEqualTo("written while the stream was silent");
        await(() -> holder.distributedPolicy().synchronizationState()
                == io.github.oberhoff.distributedcaffeine.SynchronizationState.SYNCHRONIZED);
    }

    // a cache suspecting the stream silent reopens it on a new connection; the old cursor's read, waiting on the silent
    // one, fails when its timeout ends. That failure is the replaced cursor's, not the stream's: taken for the current
    // one, it lost the stream just reopened and told every cache on it (found 2026-10-31)
    @Test
    void the_read_of_a_cursor_replaced_by_a_resume_failing_later_loses_nothing() throws Exception {
        SilencingProxy proxy = track(new SilencingProxy(database.host(), database.port()));
        // idle pooled connections are not reused after 200 ms: silenced too, they would fail the reopen itself, which
        // a cache then repeats; here only the stream's connection stays silent, its read stuck on it
        com.mongodb.client.MongoClient proxied = track(com.mongodb.client.MongoClients.create(
                "mongodb://127.0.0.1:" + proxy.port() + "/?directConnection=true&maxIdleTimeMS=200"));
        MongoAdapter<String, String> adapter = MongoAdapter.newBuilder(proxied, "adapter", collection).build();
        Store writer = track(adapter().build().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT)));
        RecordingListener resuming = new RecordingListener();
        RecordingListener other = new RecordingListener();
        ChangeSubscription subscription = track(((ChangeFeed) track(adapter.createStore(
                TestStoreSettings.of(Format.TEXT, Format.TEXT)))).subscribe(resuming));
        track(((ChangeFeed) track(adapter.createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))))
                .subscribe(other));

        proxy.silenceOpenConnections();
        pause(500); // the stream's read waits on its silent connection, the other ones idle out
        subscription.resume(); // suspected silent: reopened on a new connection
        // the old cursor's read gives up on the silent connection meanwhile
        pause(TimeUnit.SECONDS.toMillis(MongoWatcher.OPERATION_TIMEOUT_SECONDS + 5));

        assertThat(resuming.losses()).as("the resuming subscription").isZero();
        assertThat(other.losses()).as("another subscription on the stream").isZero();
        byte[] bytes = "v".getBytes(StandardCharsets.UTF_8);
        writer.write(List.of(Write.value("h", bytes, bytes, 1)));
        other.await(messages -> messages.stream().anyMatch(message -> "h".equals(message.hash())),
                Duration.ofSeconds(10));
    }

    @Test
    void a_store_call_on_a_silent_connection_fails_within_the_timeout_instead_of_hanging() throws Exception {
        SilencingProxy proxy = track(new SilencingProxy(database.host(),
                database.port()));
        // the driver's defaults: no client timeout, no socket timeout
        com.mongodb.client.MongoClient proxied = track(com.mongodb.client.MongoClients.create(
                "mongodb://127.0.0.1:" + proxy.port() + "/?directConnection=true"));
        DistributedCache<String, String> cache = track(strings(MongoAdapter.newBuilder(proxied, "adapter", collection)
                .build()).withStore(store -> store.withOperationTimeout(Duration.ofSeconds(2)))
                .withDistributionMode(DistributionMode.NONE).build());
        cache.put("k", "before");

        proxy.silenceOpenConnections();
        long started = System.nanoTime();
        assertThatThrownBy(() -> cache.put("k", "during"))
                .isInstanceOfSatisfying(StoreException.class, e -> assertThat(e.isOutcomeUnknown()).isTrue());
        assertThat(Duration.ofNanos(System.nanoTime() - started)).as("failing after the timeout, not hanging")
                .isLessThan(Duration.ofSeconds(6));

        // the timed-out connection is closed by the driver; a new one is carried
        assertThat(awaitUpTo(() -> {
            try {
                cache.put("k", "after");
                return true;
            } catch (StoreException e) {
                return false;
            }
        }, Duration.ofSeconds(20), Duration.ofMillis(200))).as("writing again").isTrue();
        assertThat(requireNonNull(cache.distributedPolicy().store().get("k")).value()).isEqualTo("after");
    }

    @Test
    void an_unreachable_server_fails_a_store_call_after_one_wait_not_three() throws Exception {
        SilencingProxy proxy = new SilencingProxy(database.host(),
                database.port());
        com.mongodb.client.MongoClient proxied = track(com.mongodb.client.MongoClients.create(
                "mongodb://127.0.0.1:" + proxy.port() + "/?directConnection=true&serverSelectionTimeoutMS=1000"));
        DistributedCache<String, String> cache = track(strings(MongoAdapter.newBuilder(proxied, "adapter", collection)
                .build()).withDistributionMode(DistributionMode.NONE).build());
        cache.put("k", "before");

        proxy.close(); // nothing answers on that port any more
        long started = System.nanoTime();
        assertThatThrownBy(() -> cache.put("k", "during")).isInstanceOf(StoreException.class);
        // one wait for a server (1 s, not retried), or two if the driver had not noticed the closed proxy yet: then
        // the pooled connection fails first, the driver's own retry waits for a server and throws that socket error
        // (CommandOperationHelper#chooseRetryableWriteException), which the core retries once, into the wait.
        // Three attempts of the core would wait three times
        assertThat(Duration.ofNanos(System.nanoTime() - started)).as("one or two server selections, not three")
                .isLessThan(Duration.ofMillis(2_900));
    }

    @Test
    void caches_joining_the_shared_stream_with_other_collections_lose_no_event() throws Exception {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder = cache(builder -> builder
                .withCaffeine(CaffeineConfigurer::recordStats));
        java.util.concurrent.atomic.AtomicInteger written = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicBoolean writing = new java.util.concurrent.atomic.AtomicBoolean(true);
        Thread writes = new Thread(() -> {
            while (writing.get()) {
                writer.put("k" + written.get() % 10, String.valueOf(written.incrementAndGet()));
            }
        });
        writes.start();
        // every join with a new collection reopens the shared stream from its resume token, while the writes go on
        for (int i = 0; i < 6; i++) {
            track(strings(MongoAdapter.newBuilder(database.client, "adapter", collection + "_joining_" + i).build())
                    .build());
        }
        writing.set(false);
        writes.join();

        // one event per write: none lost at a reopen (and none twice)
        await(() -> holder.distributedStats().writtenMessageCount() >= written.get());
        pause(300);
        assertThat(holder.distributedStats().writtenMessageCount()).isEqualTo(written.get());
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.LOST)
    void a_change_stream_that_stops_delivering_without_an_error_is_noticed_by_the_heartbeat() {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder = track(DistributedCaffeine.<String, String>newBuilder(
                        adapter().build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000)
                        .withHeartbeatInterval(Duration.ofMillis(300)))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .build());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        // the stream is not read: no error, no event, as on a network that silently stopped carrying
        long interruptions = holder.distributedStats().interruptionCount();
        long gaps = holder.distributedStats().gapCount();
        MongoWatcher.simulateLag(database.client, true);
        try {
            writer.put("k", "new");

            await(() -> holder.distributedStats().interruptionCount() > interruptions);
            assertThat(holder.getIfPresent("k")).as("checked against the store").isEqualTo("new");
        } finally {
            MongoWatcher.simulateLag(database.client, false);
        }
        await(() -> holder.distributedStats().gapCount() > gaps);
        await(() -> holder.distributedPolicy().synchronizationState() == SynchronizationState.SYNCHRONIZED);
    }

    @Test
    void caches_leaving_narrow_the_shared_stream_and_lose_no_event_of_the_others() {
        DistributedCache<String, String> writer = cache(builder -> builder.withDistributionMode(DistributionMode.NONE));
        DistributedCache<String, String> holder = cache(builder -> builder
                .withCaffeine(CaffeineConfigurer::recordStats));
        List<DistributedCache<String, String>> leaving = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            // two caches (discriminators) per collection: the collection leaves with the last one
            for (String discriminator : List.of("first", "second")) {
                leaving.add(track(strings(MongoAdapter.newBuilder(database.client, "adapter",
                        collection + "_leaving_" + i).withDiscriminator(discriminator).build()).build()));
            }
        }
        assertThat(MongoWatcher.coveredCollections(database.client))
                .contains(collection + "_leaving_0", collection + "_leaving_1", collection + "_leaving_2");

        // the events of these writes are still unread when the stream narrows: it has to resume behind them
        MongoWatcher.simulateLag(database.client, true);
        int written = 50;
        for (int i = 0; i < written; i++) {
            writer.put("k" + i % 10, String.valueOf(i));
        }
        leaving.get(0).close();
        pause(200);
        assertThat(MongoWatcher.coveredCollections(database.client)).contains(collection + "_leaving_0");
        leaving.forEach(DistributedCache::close);
        await(() -> MongoWatcher.coveredCollections(database.client).equals(Set.of(collection)));
        MongoWatcher.simulateLag(database.client, false);

        // one event per write of the remaining collection: none lost at the reopen (and none twice)
        await(() -> holder.distributedStats().writtenMessageCount() >= written);
        pause(300);
        assertThat(holder.distributedStats().writtenMessageCount()).isEqualTo(written);
    }

    @Test
    void documents_of_no_cache_neither_stop_the_change_stream_nor_pass_as_rows() {
        DistributedCache<String, String> writer = cache(Function.identity());
        DistributedCache<String, String> holder = cache(Function.identity());
        writer.put("k", "old");
        assertThat(holder.getIfPresent("k")).isEqualTo("old");

        // written by hand or by another program into the cache's collection
        var documents = documents();
        documents.insertOne(new Document("_id", new Document("d", MongoAdapter.DEFAULT_DISCRIMINATOR)
                .append("h", "foreign")).append("state", "UNKNOWN").append("version", 5L));
        documents.insertOne(new Document("_id", new Document("d", 42).append("h", "foreign")).append("version", 5L));
        writer.put("k", "new");

        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("new");
        try (var store = adapter().build().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))) {
            List<String> foreign = List.of("foreign");
            assertThatThrownBy(() -> store.read(foreign, LONG)).isInstanceOf(StoreException.class)
                    .hasMessageContaining("UNKNOWN");
        }
    }

    @Test
    void maintenance_leaves_reserved_documents_alone_and_deletes_what_the_control_row_hides() {
        try (var store = adapter().build().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))) {
            byte[] bytes = "x".getBytes(StandardCharsets.UTF_8);
            // any versions: the store only stores them
            store.write(List.of(Write.value("hidden", bytes, bytes, 1)));
            // written after it (or in the same millisecond, which also hides it: at or before)
            store.write(List.of(Write.value(Store.CONTROL_HASH, bytes, bytes, 2)));

            assertThat(store.expire(Duration.ZERO, 3, Integer.MAX_VALUE))
                    .as("neither the hidden one nor the control row").isZero();
            assertThat(store.pruneToSize(0, Duration.ZERO, Integer.MAX_VALUE)).as("neither counted nor deleted")
                    .isZero();
            assertThat(store.pruneTombstones(LONG, Integer.MAX_VALUE)).as("the hidden one, without a grace period")
                    .isOne();
            assertThat(store.read(List.of("hidden", Store.CONTROL_HASH), LONG)).containsOnlyKeys(Store.CONTROL_HASH);
        }
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.ROW_LOST)
    void a_bulk_write_reports_each_writes_outcome_and_a_write_on_a_pruned_version_leaves_no_value() {
        try (var store = adapter().build().createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))) {
            byte[] bytes = "x".getBytes(StandardCharsets.UTF_8);
            byte[] newer = "y".getBytes(StandardCharsets.UTF_8);
            store.write(List.of(Write.value("matching", bytes, bytes, 1), Write.value("other", bytes, bytes, 1),
                    Write.value("pruned", bytes, bytes, 1), Write.value("existing", bytes, bytes, 1)));
            // deleted under the write, as maintenance does after the read the write was decided on
            documents()
                    .deleteOne(new Document("_id.h", "pruned"));

            Set<String> conflicts = store.write(List.of(
                    Write.value("matching", bytes, newer, 2).ifVersion(1),
                    Write.value("other", bytes, newer, 2).ifVersion(7),
                    Write.value("pruned", bytes, newer, 2).ifVersion(1),
                    Write.value("fresh", bytes, newer, 2).ifMissing(),
                    Write.value("existing", bytes, newer, 2).ifMissing())).refused();

            assertThat(conflicts).as("each by its own outcome, in one bulk write")
                    .containsExactlyInAnyOrder("other", "pruned", "existing");
            Map<String, Row> rows = store.read(List.of("matching", "other", "pruned", "fresh"), LONG);
            assertThat(rows.get("matching").version()).isEqualTo(2);
            assertThat(rows.get("other").version()).as("untouched").isEqualTo(1);
            assertThat(rows.get("pruned").state()).as("no value from a failed condition").isEqualTo(State.TOMBSTONE);
            assertThat(rows.get("pruned").value()).isNull();
            assertThat(rows.get("fresh").version()).isEqualTo(2);
            assertThat(store.read(List.of("existing"), LONG).get("existing").version()).as("untouched")
                    .isEqualTo(1);
        }
    }

    // schema and names

    @Test
    void the_collection_is_created_with_marker_and_index_and_reused() {
        try (LogCapture log = new LogCapture()) {
            cache(Function.identity()).put("k", "v");
            cache(Function.identity());
            assertThat(log.count("Created the collection")).as("once, by the first: " + log.text()).isEqualTo(1);
            assertThat(log.text()).as("named as the cache")
                    .containsPattern("MongoDB \\S+/\\S+: Created the collection");
        }

        var created = documents();
        Document marker = requireNonNull(created.find(new Document("_id", MongoLocation.MARKER_ID)).first());
        assertThat(marker.getString("schema")).isEqualTo(MongoLocation.MARKER);
        assertThat(created.listIndexes().into(new ArrayList<>())).anyMatch(index ->
                index.get("key", Document.class).equals(new Document("_id.d", 1).append("state", 1)
                        .append("writeTime", 1).append("_id.h", 1)));
        assertThat(created.countDocuments(new Document("_id.c", MongoLocation.START))).as("one per discriminator")
                .isEqualTo(1);
    }

    @Test
    void a_collection_without_its_indexes_is_used_and_each_is_warned_of_with_the_command() {
        cache(Function.identity()).close();
        documents().dropIndex("distributed-caffeine");
        documents().dropIndex("distributed-caffeine-expiry");

        try (LogCapture log = new LogCapture()) {
            DistributedCache<String, String> cache = cache(Function.identity());
            cache.put("k", "v");
            assertThat(cache.getIfPresent("k")).isEqualTo("v");
            assertThat(log.count("has no index on (_id.d, state, writeTime, _id.h)")).as(log.text()).isEqualTo(1);
            assertThat(log.count("has no index on (_id.d, expireTime)")).as(log.text()).isEqualTo(1);
            assertThat(log.text()).contains("createIndex({\"_id.d\": 1, \"state\": 1")
                    .contains("createIndex({\"_id.d\": 1, \"expireTime\": 1}, { partialFilterExpression: ");
        }
    }

    @Test
    void a_collection_without_the_marker_is_refused_unless_it_is_reset() {
        // as distributed-caffeine 0.x writes it
        documents()
                .insertOne(new Document("discriminator", "").append("hash", 1L));

        Function<DistributedCaffeine<String, String>, DistributedCaffeine<String, String>> unchanged =
                Function.identity();
        assertThatThrownBy(() -> cache(unchanged)).isInstanceOf(StoreException.class)
                .hasMessageContaining("withSchemaReset");

        DistributedCache<String, String> reset = track(strings(adapter().withSchemaReset().build()).build());
        reset.put("k", "v");
        assertThat(reset.getIfPresent("k")).isEqualTo("v");
        assertThat(documents()
                .countDocuments(new Document("discriminator", new Document("$exists", true)))).isZero();
    }

    @Test
    void a_reset_never_drops_foreign_documents_or_a_collection_of_another_version() {
        var documents = documents();
        documents.insertOne(new Document("_id", "foreign"));
        DistributedCaffeine<String, String> resetting = strings(adapter().withSchemaReset().build());
        assertThatThrownBy(resetting::build)
                .isInstanceOf(StoreException.class).hasMessageContaining("not distributed-caffeine's");
        assertThat(documents.countDocuments(new Document("_id", "foreign"))).as("kept").isOne();

        documents.drop();
        documents.insertOne(new Document("_id", MongoLocation.MARKER_ID)
                .append("schema", "distributed-caffeine schema 2"));
        for (boolean reset : new boolean[] {false, true}) {
            DistributedCaffeine<String, String> builder = strings((reset ? adapter().withSchemaReset() : adapter())
                    .build());
            assertThatThrownBy(builder::build).isInstanceOf(StoreException.class)
                    .hasMessageContaining("later version").hasMessageContaining("schema 2");
        }
        assertThat(documents.countDocuments()).as("kept").isOne();
    }

    @Test
    void a_collection_of_an_earlier_version_is_refused_unless_it_is_reset() {
        // a collection of 0.8 or 0.9: the same layout, the marker without the hash format
        DistributedCache<String, String> earlier = cache(Function.identity());
        earlier.put("k", "earlier");
        earlier.close();
        var documents = documents();
        documents.updateOne(new Document("_id", MongoLocation.MARKER_ID),
                new Document("$set", new Document("schema", "distributed-caffeine schema 1")));

        DistributedCaffeine<String, String> unchanged = strings(adapter().build());
        assertThatThrownBy(unchanged::build).isInstanceOf(StoreException.class)
                .hasMessageContaining("earlier version").hasMessageContaining("withSchemaReset");
        assertThat(documents.countDocuments()).as("kept").isGreaterThan(1);

        DistributedCache<String, String> reset = track(strings(adapter().withSchemaReset().build()).build());
        assertThat(reset.getIfPresent("k")).as("dropped with its documents").isNull();
        reset.put("k", "v");
        assertThat(reset.getIfPresent("k")).isEqualTo("v");
        Document marker = documents.find(new Document("_id", MongoLocation.MARKER_ID)).first();
        assertThat(marker).isNotNull();
        assertThat(marker.getString("schema")).isEqualTo(MongoLocation.MARKER);
    }

    @Test
    void a_reset_never_drops_a_collection_of_a_later_hash_format_revision() {
        cache(Function.identity()).close();
        var documents = documents();
        documents.updateOne(new Document("_id", MongoLocation.MARKER_ID), new Document("$set",
                new Document("schema", "distributed-caffeine schema=1 hash=xxh3-128/2")));

        for (boolean reset : new boolean[] {false, true}) {
            DistributedCaffeine<String, String> builder = strings((reset ? adapter().withSchemaReset() : adapter())
                    .build());
            assertThatThrownBy(builder::build).isInstanceOf(StoreException.class)
                    .hasMessageContaining("later version").hasMessageContaining("xxh3-128/2");
        }
    }

    // to be removed with the cleanup (MongoSchema#removeOldGeneration)
    @Test
    void a_start_removes_the_documents_of_the_previous_generation_and_nothing_else() {
        DistributedCache<String, String> first = cache(Function.identity());
        first.put("k", "v");
        var documents = documents();
        // as 0.7.x writes them after the reset dropped its collection: an upsert, so an ObjectId as _id
        documents.insertMany(List.of(new Document("discriminator", "").append("hash", 1L),
                new Document("discriminator", "").append("hash", 2L)));
        long ours = documents.countDocuments() - 2;

        cache(Function.identity());

        assertThat(documents.countDocuments(new Document("discriminator", new Document("$exists", true)))).isZero();
        assertThat(documents.countDocuments()).isEqualTo(ours);
        assertThat(first.getIfPresent("k")).isEqualTo("v");
    }

    @Test
    void invalid_names_are_rejected() {
        assertThatThrownBy(() -> MongoAdapter.newBuilder(database.client, "a.b", "c"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MongoAdapter.newBuilder(database.client, "a", "c$d"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MongoAdapter.newBuilder(database.client, "a", "system.users"))
                .isInstanceOf(IllegalArgumentException.class);
        String tooLong = "c".repeat(260);
        assertThatThrownBy(() -> MongoAdapter.newBuilder(database.client, "a", tooLong))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("255 bytes");
    }

    // what a failed batch says is true, wherever it fails: every bulk write a batch of several chunks makes failing in
    // turn (a chunk's first one, and the one again for what lost a race or is refused), a value that cannot be written
    // at each place, and one too large behind others that fill a message. Always a StoreException, and never told as
    // not applied where a row was written: three such answers were wrong until the audit's second round, and taking
    // out their fixes was noticed by no test (the blind-spot measurement, 2026-12-26)
    @Test
    void a_batch_failing_at_any_part_never_tells_a_written_row_as_not_applied() {
        List<Write> refused = new ArrayList<>();
        for (int i = 0; i < 2_500; i += 100) {
            refused.add(Write.value("h%04d".formatted(i), new byte[]{1}, new byte[]{1}, 1L << 50));
        }
        for (int failing = 1; ; failing++) {
            FailingBulkWrites writes = new FailingBulkWrites();
            String fresh = collection + "_parts" + failing;
            Store store = track(MongoAdapter.newBuilder(writes.wrapped(database.client, MongoClient.class), "adapter", fresh)
                    .build().createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY)));
            store.write(refused); // these are refused in the batch: a second round for each chunk
            writes.untilFailure.set(failing);
            boolean failed = failsTruthfully(store, batch(2_500, i -> new byte[]{2}), "bulk write " + failing);
            if (!failed) {
                assertThat(failing).as("three chunks, each in more than one round").isGreaterThan(6);
                break;
            }
        }
        for (int broken : new int[]{0, 999, 1_000, 2_499}) {
            Store store = track(MongoAdapter.newBuilder(database.client, "adapter", collection + "_json" + broken).build()
                    .createStore(TestStoreSettings.of(Format.BINARY, Format.JSON)));
            assertThat(failsTruthfully(store, batch(2_500, i -> (i == broken ? "{broken" : "1")
                    .getBytes(StandardCharsets.UTF_8)), "broken value " + broken)).isTrue();
        }
        Store store = track(MongoAdapter.newBuilder(database.client, "adapter", collection + "_large").build()
                .createStore(TestStoreSettings.of(Format.BINARY, Format.BINARY)));
        assertThat(failsTruthfully(store, batch(6, i -> new byte[(i == 5 ? 17 : 12) << 20]), "a value too large"))
                .isTrue();
    }

    private static List<Write> batch(int size, IntFunction<byte[]> value) {
        List<Write> batch = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            // in the order of their hashes, in which the store writes them
            batch.add(Write.value("h%04d".formatted(i), new byte[]{1}, value.apply(i), 1_000));
        }
        return batch;
    }

    // whether the batch failed; its failure checked against what is stored afterwards
    private static boolean failsTruthfully(Store store, List<Write> batch, String where) {
        try {
            store.write(batch);
            return false;
        } catch (StoreException e) { // any other exception fails the test
            long applied = store.readVersions(batch.stream().map(Write::hash).toList(), LONG).versions().values()
                    .stream().filter(version -> version == 1_000).count();
            if (applied > 0) {
                assertThat(e.isOutcomeUnknown())
                        .as(where + ": " + applied + " rows written, told as not applied").isTrue();
            }
            return true;
        }
    }

    // a client whose collections fail one bulk write, before it is sent
    private static final class FailingBulkWrites {

        final AtomicInteger untilFailure = new AtomicInteger();

        @SuppressWarnings("ReferenceEquality") // what equals of a proxy means
        <T> T wrapped(T target, Class<T> type) {
            return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                    (proxy, method, arguments) -> {
                        if (method.getName().equals("equals")) {
                            return proxy == arguments[0];
                        }
                        if (method.getName().equals("bulkWrite") && untilFailure.decrementAndGet() == 0) {
                            throw new MongoCommandException(BsonDocument.parse(
                                    "{ok: 0, code: 2, codeName: 'BadValue', errmsg: 'injected'}"), new ServerAddress());
                        }
                        Object result;
                        try {
                            result = method.invoke(target, arguments);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                        return result instanceof MongoDatabase inner ? wrapped(inner, MongoDatabase.class)
                                : result instanceof MongoCollection<?> inner ? wrapped(inner, MongoCollection.class)
                                : result;
                    }));
        }
    }

    // an array inside a value kept as native JSON that only got shorter: the server names it apart from the fields
    // updated and removed, and the change was told as a removal (the review, 2026-12-30)
    @Test
    void a_value_whose_list_only_got_shorter_is_a_change_not_a_removal() {
        List<RemovalCause> causes = new CopyOnWriteArrayList<>();
        DistributedCache<String, Order> writer = orders(caffeine -> caffeine);
        DistributedCache<String, Order> holder = orders(caffeine -> caffeine.executor(Runnable::run)
                .removalListener((key, value, cause) -> causes.add(cause)));
        writer.put("k", new Order("o", 1, List.of("a", "b", "c")));
        assertThat(holder.getIfPresent("k")).isNotNull();

        writer.put("k", new Order("o", 1, List.of("a", "b")));

        await(() -> new Order("o", 1, List.of("a", "b")).equals(holder.policy().getIfPresentQuietly("k")));
        assertThat(causes).containsExactly(RemovalCause.REPLACED);
    }

    private DistributedCache<String, Order> orders(UnaryOperator<CaffeineConfigurer<String, Order>> configuration) {
        return track(DistributedCaffeine.newBuilder(
                        MongoAdapter.newBuilder(database.client, "adapter", collection + "_orders")
                                .<String, Order>build())
                .withCaffeine(configuration::apply)
                .withDistributionMode(DistributionMode.UPDATE)
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(new JacksonSerializer<>(Order.class, true)))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(100)).build());
    }
}
