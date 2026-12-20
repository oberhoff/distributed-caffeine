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

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import io.github.oberhoff.distributedcaffeine.CaffeineConfigurer;
import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.DistributionMode;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Produces;
import io.github.oberhoff.distributedcaffeine.catalog.RealStore;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.RecordingListener;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.await;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The MongoDB adapter when the oplog rolls over behind the change stream, for real: on a single-member replica set
 * with an oplog of 1 MB that MongoDB truncates as soon as it can ({@link
 * MongoTopology#SINGLE_NODE_REPLICA_SET_WITH_SMALL_OPLOG}; by default a checkpoint every 60 s and 5 minutes of history
 * hold the truncation back), a stream held back from reading, and writes enough to truncate the oplog past its
 * position. The stream cannot resume from there, so it reopens without its token and the caches are told about a gap;
 * what changed meanwhile is found by the revalidation.
 *
 * @author Andreas Oberhoff
 */
@Timeout(300)
@SuppressWarnings("resource") // every cache a test opens is closed after it (@AfterEach)
abstract class MongoOplogTest {

    private static final Duration LONG = Duration.ofHours(1);
    private final MongoClient client = MongoTestDatabase.get().client;

    private final String collection = MongoTestDatabase.freshCollection();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        MongoWatcher.simulateLag(client, false);
        for (int index = closeables.size() - 1; index >= 0; index--) {
            closeables.get(index).close();
        }
    }

    private DistributedCache<String, String> cache(DistributionMode mode) {
        DistributedCache<String, String> cache = DistributedCaffeine.<String, String>newBuilder(
                        MongoAdapter.newBuilder(client, "oplog", collection).build())
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(LONG).withMaximumSize(1_000))
                .withCaffeine(CaffeineConfigurer::recordStats)
                .withDistributionMode(mode)
                .build();
        closeables.add(cache);
        return cache;
    }

    // whether the oplog still holds a write to the cache's collection
    private boolean oplogHoldsWrites() {
        return client.getDatabase("local").getCollection("oplog.rs")
                .countDocuments(Filters.eq("ns", "oplog." + collection)) > 0;
    }

    @Test
    @Produces(stores = RealStore.MONGODB, faults = Fault.HISTORY_LOST)
    void an_oplog_rolled_over_behind_the_stream_is_a_gap_after_which_what_changed_is_found() {
        DistributedCache<String, String> writer = cache(DistributionMode.NONE);
        DistributedCache<String, String> holder = cache(DistributionMode.INVALIDATE);
        writer.put("k", "before");
        assertThat(holder.getIfPresent("k")).isEqualTo("before");
        long gaps = holder.distributedStats().gapCount();

        MongoWatcher.simulateLag(client, true);
        writer.put("k", "written while the stream lagged");
        rollOver();
        MongoWatcher.simulateLag(client, false);

        // the next getMore fails with CappedPositionLost: the stream reopens without its token, a gap
        await(() -> holder.distributedStats().gapCount() > gaps);
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("written while the stream lagged");
        writer.put("k", "written after the gap");
        await(() -> holder.policy().getIfPresentQuietly("k") == null);
        assertThat(holder.getIfPresent("k")).isEqualTo("written after the gap");
    }

    // the history found lost not by the stream but by one cache resuming it, suspecting it silent: the stream reopens
    // without its token for every cache on it, so each is told of the gap, not the resuming one alone, whose resume is
    // one anyway (found by the review of 2026-12-11). Right after the truncation the server may refuse to reopen for a
    // moment, also without the token (MongoDB 4.4.0, nightly 2026-12-13: error 286 also at the majority time, the next
    // open 24 ms later fine): the resume then fails retryably and leaves the stream as it was, and the core resumes
    // again after a pause, as here; simulated, so that it happens every time (the next attempt counted as resumed from
    // the token and told the others nothing, nightly 2026-12-14). Once a resume went through, the other cache has learned that it may have missed
    // something: of the gap, or of the stream's loss where the stream failed on its own first, which the core resumes
    // and counts as a gap too
    @Test
    @Produces(stores = RealStore.MONGODB, faults = {Fault.HISTORY_LOST, Fault.LOSS})
    void an_oplog_rolled_over_found_by_one_caches_resume_is_a_gap_for_the_others_on_the_stream() {
        RecordingListener other = new RecordingListener();
        ChangeSubscription suspecting = subscribe(new RecordingListener());
        subscribe(other);
        DistributedCache<String, String> writer = cache(DistributionMode.NONE);

        MongoWatcher.simulateLag(client, true);
        writer.put("k", "written while the stream lagged");
        rollOver();
        MongoWatcher.simulateRefusedFreshOpen(client, new MongoLocation("oplog", collection,
                MongoAdapter.DEFAULT_DISCRIMINATOR, Format.TEXT, Format.TEXT));
        List<String> refusals = new ArrayList<>();
        assertThat(awaitUpTo(() -> {
            try {
                suspecting.resume();
                return true;
            } catch (StoreException e) {
                assertThat(e.isRetryable()).as("a refused resume is retried: %s", e.getMessage()).isTrue();
                refusals.add(e.getMessage());
                return false;
            }
        }, Duration.ofSeconds(30), Duration.ofMillis(250))).as("resumed; refused before: %s", refusals).isTrue();
        assertThat(refusals).as("the first resume refused").isNotEmpty();

        assertThat(awaitUpTo(() -> other.gaps() + other.losses() > 0, Duration.ofSeconds(5), Duration.ofMillis(5)))
                .as("the other cache told of a gap or a loss; refusals: %s", refusals).isTrue();
    }

    private ChangeSubscription subscribe(RecordingListener listener) {
        Store store = MongoAdapter.newBuilder(client, "oplog", collection).build()
                .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT));
        closeables.add(store);
        ChangeSubscription subscription = ((ChangeFeed) store).subscribe(listener);
        closeables.add(subscription);
        return subscription;
    }

    // many times the oplog's size, in another collection, until the oplog is truncated past the stream's position
    // what the watcher's fake assumes (MongoWatcherExplorationTest; VISION.md, phase 4, item 4): a history truncated
    // behind an open cursor fails its next read, and a resume from a token behind it, as a history lost
    @Test
    void a_history_truncated_behind_a_cursor_fails_its_next_read_and_a_resume_from_its_token() {
        MongoDriverStreams streams = new MongoDriverStreams(client, new MongoLocation("oplog", collection, "d",
                Format.BINARY, Format.BINARY));
        List<BsonDocument> stages = List.of(new BsonDocument("$match", new BsonDocument("ns.coll",
                new BsonDocument("$in", new BsonArray(List.of(new BsonString(collection)))))));
        MongoCollection<Document> written = client.getDatabase("oplog").getCollection(collection);
        MongoStreams.Cursor cursor = streams.open(stages, null, streams.majorityTime(collection));
        closeables.add(cursor::close);
        written.insertOne(new Document("value", "read"));
        assertThat(awaitUpTo(() -> cursor.tryNext() != null, Duration.ofSeconds(30), Duration.ofMillis(10)))
                .as("the first write read").isTrue();
        BsonDocument token = cursor.resumeToken();
        written.insertOne(new Document("value", "not read"));

        rollOver();

        Throwable read = catchThrowable(() -> {
            for (int attempt = 0; attempt < 100; attempt++) {
                cursor.tryNext();
            }
        });
        assertThat(read).as("the next read").isInstanceOf(MongoCommandException.class);
        Throwable resume = catchThrowable(() -> streams.open(stages, token, null).close());
        assertThat(resume).as("a resume from the token").isInstanceOf(MongoCommandException.class);
        assertThat(List.of(((MongoCommandException) read).getErrorCode(),
                ((MongoCommandException) resume).getErrorCode()))
                .as("as a history lost (CappedPositionLost or ChangeStreamHistoryLost)")
                .allMatch(code -> code == 136 || code == 286 || code == 280);
    }

    private void rollOver() {
        MongoCollection<Document> filler = client.getDatabase("oplog").getCollection("filler");
        String payload = "x".repeat(1_000_000);
        assertThat(awaitUpTo(() -> {
            for (int index = 0; index < 5; index++) {
                filler.insertOne(new Document("payload", payload));
            }
            return !oplogHoldsWrites();
        }, Duration.ofMinutes(2), Duration.ofMillis(500))).as("the oplog truncated past the stream").isTrue();
    }
}
