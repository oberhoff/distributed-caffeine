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

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonTimestamp;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Whether a change stream's own position tells that nothing is missing, without a write for it (VISION.md, "Heartbeat
 * per connection"): how long until the stream's resume token has reached the cluster time a read of the commands
 * returned, while nothing is written, and while only a collection the stream leaves out is. Run with
 * {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(600)
@SuppressWarnings("java:S106") // it prints what it measures
class MongoStreamPositionExperimentTest {

    private static final int CHECKS = 20;

    private volatile long position;

    // the cluster time in a resume token: after the type byte of a timestamp (0x82), its 8 bytes (not documented)
    private static long time(@Nullable BsonDocument token) {
        String data = requireNonNull(token).getString("_data").getValue();
        assertThat(data).startsWith("82");
        return Long.parseUnsignedLong(data.substring(2, 18), 16);
    }

    private void follow(MongoDatabase database, AtomicBoolean running) {
        try (MongoChangeStreamCursor<ChangeStreamDocument<BsonDocument>> cursor = database.watch(
                        List.of(Aggregates.match(Filters.in("ns.coll", "watched"))), BsonDocument.class)
                .maxAwaitTime(100, TimeUnit.MILLISECONDS).cursor()) {
            while (running.get()) {
                cursor.tryNext();
                position = time(cursor.getResumeToken());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"mongo:4.2,SINGLE_NODE_REPLICA_SET", "mongo:5,SINGLE_NODE_REPLICA_SET",
            "mongo:9,SINGLE_NODE_REPLICA_SET", "mongo:9,THREE_NODE_REPLICA_SET", "mongo:8,SHARDED_CLUSTER",
            "mongo:9,SHARDED_CLUSTER"})
    void the_streams_position_reaches_the_time_of_a_read(String image, MongoTopology topology) throws Exception {
        try (MongoTestDatabase database = MongoTestDatabase.start(image, topology)) {
            MongoDatabase tests = database.client.getDatabase("position");
            MongoCollection<BsonDocument> watched = tests.getCollection("watched", BsonDocument.class);
            MongoCollection<BsonDocument> other = tests.getCollection("other", BsonDocument.class);
            watched.insertOne(new BsonDocument("n", new BsonInt32(0)));
            other.insertOne(new BsonDocument("n", new BsonInt32(0)));
            AtomicBoolean running = new AtomicBoolean(true);
            Thread following = new Thread(() -> follow(tests, running));
            following.start();
            pause(3_000);
            for (boolean busy : new boolean[]{false, true}) {
                AtomicBoolean writing = new AtomicBoolean(busy);
                Thread writer = new Thread(() -> {
                    while (writing.get()) {
                        other.insertOne(new BsonDocument("n", new BsonInt32(1)));
                    }
                });
                writer.start();
                List<Long> took = new ArrayList<>();
                for (int check = 0; check < CHECKS; check++) {
                    pause(500);
                    BsonTimestamp read;
                    try (ClientSession session = database.client.startSession()) {
                        watched.find(session).first();
                        read = requireNonNull(session.getOperationTime());
                    }
                    long start = System.nanoTime();
                    while (Long.compareUnsigned(position, read.getValue()) < 0
                            && System.nanoTime() - start < 30_000_000_000L) {
                        pause(2);
                    }
                    took.add((System.nanoTime() - start) / 1_000_000);
                }
                writing.set(false);
                writer.join();
                Collections.sort(took);
                System.out.printf(Locale.ROOT, "POSITION %-9s %-24s %-32s reached after p50 %d ms, at most %d ms%n",
                        image, topology, busy ? "another collection written to" : "nothing written",
                        took.get(CHECKS / 2), took.get(CHECKS - 1));
            }
            running.set(false);
            following.join();
        }
    }
}
