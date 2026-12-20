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

import com.mongodb.ClientSessionOptions;
import com.mongodb.MongoException;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.OperationType;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.SilencingProxy;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * What the watcher's fake (MongoWatcherExplorationTest) assumes of the driver's change streams, checked on the real
 * ones at the same seam ({@link MongoDriverStreams}; VISION.md, phase 4, item 4): a cursor returns its collections'
 * events in cluster-time order, and its resume token moves past the other collections' events, so that a stream
 * reopened from it for more collections misses none and repeats none; a collection dropped is one drop event, after
 * which the stream goes on; a cursor whose connection the network stopped carrying fails once its timeout ends; the
 * majority time not behind an event read. The truncated history is the oplog suite's (MongoOplogTest).
 *
 * @author Andreas Oberhoff
 */
@Timeout(180)
abstract class MongoStreamsTest {

    private static final Duration WAIT = Duration.ofSeconds(60);

    private final MongoTestDatabase database = MongoTestDatabase.get();
    private final MongoClient client = database.client;
    private final String first = MongoTestDatabase.freshCollection();
    private final String second = MongoTestDatabase.freshCollection();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int index = closeables.size() - 1; index >= 0; index--) {
            closeables.get(index).close();
        }
    }

    private MongoDriverStreams streams(MongoClient on) {
        return new MongoDriverStreams(on, new MongoLocation("streams", first, "d", Format.BINARY, Format.BINARY));
    }

    // a stream of the collections' writes and drops, from the majority time now
    private MongoStreams.Cursor open(MongoDriverStreams streams, @Nullable BsonDocument token, String... collections) {
        BsonArray names = new BsonArray();
        for (String collection : collections) {
            names.add(new BsonString(collection));
        }
        List<BsonDocument> stages = List.of(new BsonDocument("$match", new BsonDocument("ns.coll",
                new BsonDocument("$in", names))));
        MongoStreams.Cursor cursor = streams.open(stages, token, token == null ? streams.majorityTime(first) : null);
        closeables.add(cursor::close);
        return cursor;
    }

    private MongoCollection<Document> collection(String name) {
        return client.getDatabase("streams").getCollection(name).withWriteConcern(WriteConcern.MAJORITY);
    }


    // the write's time: a causally consistent session's operation time after it
    private BsonTimestamp insert(String collection, String value) {
        try (ClientSession session = client.startSession(ClientSessionOptions.builder().causallyConsistent(true)
                .build())) {
            collection(collection).insertOne(session, new Document("value", value));
            return Objects.requireNonNull(session.getOperationTime());
        }
    }

    // a resume token's cluster time: its data starts with it, as a timestamp of the server's key strings (type 130,
    // then the seconds and the increment, each four bytes big-endian)
    private static BsonTimestamp time(@Nullable BsonDocument token) {
        String data = Objects.requireNonNull(token, "no token").getString("_data").getValue();
        assertThat(data).as("a token starting with its cluster time").startsWith("82");
        return new BsonTimestamp(Long.parseUnsignedLong(data.substring(2, 18), 16));
    }

    // the cursor's next event, waited for
    private static ChangeStreamDocument<BsonDocument> next(MongoStreams.Cursor cursor) {
        long end = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < end) {
            ChangeStreamDocument<BsonDocument> event = cursor.tryNext();
            if (event != null) {
                return event;
            }
        }
        throw new AssertionError("no event within " + WAIT);
    }

    private static String value(ChangeStreamDocument<BsonDocument> event) {
        return Objects.requireNonNull(event.getFullDocument()).getString("value").getValue();
    }

    @Test
    void a_cursor_returns_its_collections_events_in_cluster_time_order_and_its_token_moves_past_the_others() {
        insert(first, "created");
        insert(second, "created");
        MongoDriverStreams streams = streams(client);
        MongoStreams.Cursor cursor = open(streams, null, first);
        for (int index = 1; index <= 3; index++) {
            insert(first, "first " + index);
            insert(second, "second " + index);
        }
        BsonTimestamp before = new BsonTimestamp(0, 0);
        for (int index = 1; index <= 3; index++) {
            ChangeStreamDocument<BsonDocument> event = next(cursor);
            assertThat(event.getNamespace()).isNotNull();
            assertThat(event.getNamespace().getCollectionName()).as("its collections only").isEqualTo(first);
            assertThat(value(event)).as("in order").isEqualTo("first " + index);
            assertThat(event.getClusterTime()).as("in cluster-time order").isGreaterThan(before);
            before = Objects.requireNonNull(event.getClusterTime());
        }
        BsonDocument afterLast = cursor.resumeToken();

        // a later write of the other collection: the token moves past it without an event, once a read went past it
        // (the post-batch resume token of a later answer, not at once as the fake's). A token at the write's very
        // time is a high-water mark before it, so past it only at a later time: the next write or the server's
        // periodic no-op
        BsonTimestamp passedOver = insert(second, "passed over");
        long start = System.nanoTime();
        while (time(cursor.resumeToken()).compareTo(passedOver) <= 0 && System.nanoTime() - start < WAIT.toNanos()) {
            assertThat(cursor.tryNext()).as("nothing of its collections").isNull();
        }
        BsonDocument token = Objects.requireNonNull(cursor.resumeToken());
        assertThat(time(token)).as("moved past the other collection's write, from " + time(afterLast) + " after "
                + Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(passedOver);

        // reopened from it for both collections: the write passed over is not repeated, the next one is there
        MongoStreams.Cursor widened = open(streams, token, first, second);
        insert(second, "after widening");
        assertThat(value(next(widened))).as("the first event after the token").isEqualTo("after widening");
    }

    @Test
    void a_collection_dropped_is_one_drop_event_after_which_the_stream_goes_on() {
        insert(first, "created");
        MongoStreams.Cursor cursor = open(streams(client), null, first);
        collection(first).drop();
        insert(first, "after the drop");
        // from the majority time, inclusive: the write that created it may come first
        List<String> seen = new ArrayList<>();
        ChangeStreamDocument<BsonDocument> event;
        do {
            event = next(cursor);
            seen.add(event.getOperationTypeString() + (event.getOperationType() == OperationType.INSERT
                    ? " " + value(event) : ""));
        } while (!seen.get(seen.size() - 1).equals("insert after the drop") && seen.size() < 10);
        seen.remove("insert created");
        assertThat(seen).as("the events up to the next write").containsExactly("drop", "insert after the drop");
    }

    @Test
    void a_cursor_whose_connection_went_silent_fails_once_its_timeout_ends() throws Exception {
        SilencingProxy proxy = new SilencingProxy(database.host(), database.port());
        closeables.add(proxy);
        MongoClient proxied = MongoClients.create("mongodb://127.0.0.1:" + proxy.port() + "/?directConnection=true");
        closeables.add(proxied);
        MongoStreams.Cursor cursor = open(streams(proxied), null, first);
        insert(first, "before the silence");
        assertThat(value(next(cursor))).isEqualTo("before the silence");

        proxy.silenceOpenConnections();
        insert(first, "during the silence");
        long start = System.nanoTime();
        Throwable failure = null;
        long end = start + Duration.ofSeconds(MongoWatcher.OPERATION_TIMEOUT_SECONDS + 30).toNanos();
        while (failure == null && System.nanoTime() < end) {
            failure = catchThrowable(() -> assertThat(cursor.tryNext()).as("nothing while silent").isNull());
        }
        Duration took = Duration.ofNanos(System.nanoTime() - start);
        assertThat(failure).as("failed, after " + took).isInstanceOf(MongoException.class);
        assertThat(took).as("within the timeout and a margin")
                .isLessThan(Duration.ofSeconds(MongoWatcher.OPERATION_TIMEOUT_SECONDS + 15));
    }

    @Test
    void the_majority_time_is_never_behind_an_event_read() {
        MongoDriverStreams streams = streams(client);
        MongoStreams.Cursor cursor = open(streams, null, first);
        for (int index = 0; index < 20; index++) {
            insert(first, "write " + index);
            BsonTimestamp read = Objects.requireNonNull(next(cursor).getClusterTime());
            BsonTimestamp majority = streams.majorityTime(first);
            assertThat(majority).as("the majority time after reading the event at " + read).isNotNull()
                    .isGreaterThanOrEqualTo(read);
        }
    }
}
