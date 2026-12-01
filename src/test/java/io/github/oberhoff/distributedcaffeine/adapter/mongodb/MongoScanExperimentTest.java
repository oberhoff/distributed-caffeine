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

import com.mongodb.ExplainVerbosity;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Sorts;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.Document;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * The plans and times of the scan ({@link Store#scan}) and the count ({@link Store#countValues}) on a collection of a
 * million documents, a tenth of them tombstones, in MongoDB 9 and 4.4.0 (a single-node replica set in a container):
 * the winning plans and what they examined for the first page, a page in the middle and the count, the filters as the
 * store builds them, then a whole scan in pages of 1,000 and the count, timed. Run with {@code -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
@EnabledIfSystemProperty(named = "experiments", matches = "true")
@Timeout(3_600)
@SuppressWarnings("java:S2699") // an experiment reports what it measures, it asserts nothing
class MongoScanExperimentTest {

    private static final int ROWS = 1_000_000;
    private static final String DATABASE = "suite";

    @Test
    void explains_and_times_the_scan_and_the_count_on_mongodb_9() {
        run("mongo:9");
    }

    @Test
    void explains_and_times_the_scan_and_the_count_on_mongodb_4_4_0() {
        run("mongo:4.4.0");
    }

    private static void run(String image) {
        //noinspection JavaPrintToLogpoint
        System.out.println("=== " + image);
        try (MongoTestDatabase database = MongoTestDatabase.start(image, MongoTopology.SINGLE_NODE_REPLICA_SET)) {
            String name = MongoTestDatabase.freshCollection();
            try (Store created = MongoAdapter.newBuilder(database.client, DATABASE, name).build()
                    .createStore(TestStoreSettings.of(Format.TEXT, Format.TEXT))) {
                MongoStore store = (MongoStore) created;
                MongoCollection<BsonDocument> collection = database.client.getDatabase(DATABASE)
                        .getCollection(name, BsonDocument.class);
                fill(collection);
                String middle = requireNonNull(collection.find().sort(Sorts.ascending("_id")).skip(ROWS / 2)
                        .limit(1).first()).getDocument("_id").getString("h").getValue();
                explain("the first page", collection, store, null);
                explain("a page in the middle", collection, store, middle);
                Document count = collection.aggregate(List.of(
                                Aggregates.match(store.countedValues(
                                        System.currentTimeMillis() - Duration.ofDays(1).toMillis())),
                                Aggregates.count()))
                        .explain(ExplainVerbosity.EXECUTION_STATS);
                //noinspection JavaPrintToLogpoint
                System.out.println("--- the count\n" + count.toJson());
                time(store);
            }
        }
    }

    // a million documents as the store writes them, written a microsecond apart, every tenth a tombstone
    private static void fill(MongoCollection<BsonDocument> collection) {
        long start = System.nanoTime();
        long now = System.currentTimeMillis();
        HexFormat hex = HexFormat.of();
        List<BsonDocument> batch = new ArrayList<>();
        for (int i = 1; i <= ROWS; i++) {
            boolean tombstone = i % 10 == 0;
            BsonDocument document = new BsonDocument("_id", new BsonDocument("d", new BsonString("default"))
                    .append("h", new BsonString(hex.toHexDigits((long) i * 0x9E3779B97F4A7C15L) + "0000000000000000")))
                    .append("key", new BsonString("key-" + i))
                    .append("state", new BsonString(tombstone ? "TOMBSTONE" : "VALUE"))
                    .append("version", new BsonInt64(i))
                    .append("writeTime", new BsonDateTime(now - (ROWS - i) / 1_000));
            if (!tombstone) {
                document.append("value", new BsonString("value-" + i));
            }
            batch.add(document);
            if (batch.size() == 10_000) {
                collection.insertMany(batch);
                batch.clear();
            }
        }
        System.out.printf("filled %,d documents in %d ms%n", ROWS, (System.nanoTime() - start) / 1_000_000);
    }

    private static void explain(String what, MongoCollection<BsonDocument> collection, MongoStore store,
                                @Nullable String after) {
        Document plan = collection.find(store.scanFilter(after, Duration.ofDays(1))).sort(Sorts.ascending("_id"))
                .limit(1_002).explain(ExplainVerbosity.EXECUTION_STATS);
        Document stats = plan.get("executionStats", Document.class);
        System.out.printf("--- %s: %s returned, %s keys and %s documents examined, %s ms%n%s%n", what,
                stats.get("nReturned"), stats.get("totalKeysExamined"), stats.get("totalDocsExamined"),
                stats.get("executionTimeMillis"),
                plan.get("queryPlanner", Document.class).get("winningPlan", Document.class).toJson());
    }

    private static void time(Store store) {
        long start = System.nanoTime();
        long rows = 0;
        int pages = 0;
        @Nullable String cursor = null;
        do {
            ScanPage page = store.scan(cursor, 1_000, Duration.ofDays(1));
            rows += page.rows().size();
            pages++;
            cursor = page.next();
        } while (cursor != null);
        System.out.printf("whole scan: %,d rows in %,d pages, %d ms%n", rows, pages,
                (System.nanoTime() - start) / 1_000_000);
        for (int run = 1; run <= 5; run++) {
            long counting = System.nanoTime();
            long count = store.countValues(Duration.ofDays(1));
            System.out.printf("count %d: %,d values in %d ms%n", run, count, (System.nanoTime() - counting) / 1_000_000);
        }
    }
}
