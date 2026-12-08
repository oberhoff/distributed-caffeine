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
package io.github.oberhoff.distributedcaffeine.experiments;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonValue;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Where MongoDB's propagation goes (VISION.md, "Open work", Performance, "MongoDB's propagation"): a write as the store
 * makes it (majority, journaled) and its event on a plain change stream cursor read with {@code tryNext()}, as
 * {@code MongoWatcher} reads, its time from the write's start and from its return, for cursors awaiting events up to
 * 10, 100 and 1,000 ms per {@code getMore}; and, for comparison, a write acknowledged by the primary alone. If the
 * event's time follows the await time, the cursor polls; if not, the server wakes it when the write is majority
 * committed.
 * <p>
 * Not run by default, only with {@code -Dexperiments=true}; run with
 * {@code mvn test -Dtest=MongoPropagationExperimentTest -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
// a measurement: it prints what it measures rather than asserting it
@SuppressWarnings("java:S2699")
class MongoPropagationExperimentTest {

    private static final int WRITES = 500;
    private static final int WARM_UP = 100;

    @ParameterizedTest
    @ValueSource(strings = {"mongo:9"})
    void measure(String image) throws Exception {
        try (MongoDBContainer container = new MongoDBContainer(image).withReplicaSet()) {
            container.start();
            try (MongoClient client = MongoClients.create(container.getReplicaSetUrl())) {
                MongoDatabase database = client.getDatabase("pp").withReadPreference(ReadPreference.primary())
                        .withReadConcern(ReadConcern.MAJORITY);
                MongoCollection<BsonDocument> journaled = database.withWriteConcern(WriteConcern.MAJORITY
                        .withJournal(true)).getCollection("rows", BsonDocument.class);
                MongoCollection<BsonDocument> primaryOnly = database.withWriteConcern(WriteConcern.W1)
                        .getCollection("rows", BsonDocument.class);
                journaled.insertOne(new BsonDocument("_id", new BsonInt32(-1)));
                StringBuilder table = new StringBuilder(String.format(Locale.ROOT, "%nMongoDB propagation (%s, "
                        + "single-node replica set), %d writes each, p50 / p99 µs%n| %-36s | %-17s | %-23s | %-23s |%n",
                        image, WRITES, "variant", "write", "event after its start", "event after its return"));
                for (int round = 0; round < 2; round++) {
                    for (long await : new long[] {10, 100, 1_000}) {
                        table.append(measure(database, journaled, await, "majority, journaled; await " + await
                                + " ms"));
                    }
                    table.append(measure(database, primaryOnly, 100, "w:1 (reference); await 100 ms"));
                }
                System.out.println(table);
            }
        }
    }

    private static String measure(MongoDatabase database, MongoCollection<BsonDocument> rows, long awaitMillis,
                                  String label) throws Exception {
        Map<Integer, Long> arrived = new ConcurrentHashMap<>();
        AtomicBoolean running = new AtomicBoolean(true);
        try (MongoChangeStreamCursor<ChangeStreamDocument<BsonDocument>> cursor = database.getCollection("rows",
                BsonDocument.class).watch().maxAwaitTime(awaitMillis, TimeUnit.MILLISECONDS).cursor()) {
            Thread reader = new Thread(() -> {
                while (running.get()) {
                    ChangeStreamDocument<BsonDocument> event = cursor.tryNext();
                    if (event != null) {
                        long now = System.nanoTime();
                        BsonDocument key = event.getDocumentKey();
                        BsonValue id = key == null ? null : key.get("_id");
                        if (id != null && id.isInt32()) {
                            arrived.put(id.asInt32().getValue(), now);
                        }
                    }
                }
            });
            reader.start();
            long[] write = new long[WRITES];
            long[] fromStart = new long[WRITES];
            long[] fromReturn = new long[WRITES];
            for (int i = 0; i < WRITES + WARM_UP; i++) {
                int id = i;
                long start = System.nanoTime();
                rows.updateOne(Filters.eq("_id", id), Updates.inc("n", 1), new UpdateOptions().upsert(true));
                long returned = System.nanoTime();
                Long at = null;
                while (at == null) {
                    at = arrived.get(id);
                    if (at == null) {
                        Thread.onSpinWait();
                        if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(5)) {
                            throw new IllegalStateException("no event within 5 s for " + id);
                        }
                    }
                }
                if (i >= WARM_UP) {
                    write[i - WARM_UP] = returned - start;
                    fromStart[i - WARM_UP] = at - start;
                    fromReturn[i - WARM_UP] = at - returned;
                }
            }
            running.set(false);
            reader.join(5_000);
            rows.deleteMany(Filters.gte("_id", 0));
            return String.format(Locale.ROOT, "| %-36s | %-17s | %-23s | %-23s |%n", label, percentiles(write),
                    percentiles(fromStart), percentiles(fromReturn));
        }
    }

    private static String percentiles(long[] nanos) {
        long[] sorted = nanos.clone();
        Arrays.sort(sorted);
        return String.format(Locale.ROOT, "%6.0f / %6.0f", sorted[sorted.length / 2] / 1_000.0,
                sorted[sorted.length * 99 / 100] / 1_000.0);
    }
}
