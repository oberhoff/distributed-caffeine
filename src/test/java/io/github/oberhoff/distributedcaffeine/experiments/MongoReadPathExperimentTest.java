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

import com.mongodb.ClientSessionOptions;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;

/**
 * Where a single MongoDB read of the store goes (VISION.md, "Open work", Performance, "MongoDB's reads, half of
 * PostgreSQL's"): the read {@code MongoStore#read} sends, built up one part at a time, from a plain lookup by
 * {@code _id} to the whole of it: read concern majority, {@code $in} over the key and the control document, a causally
 * consistent session per read (its operation time advanced to the latest seen), and the projection computing each
 * document's age and expiry from {@code $$NOW}. Keys absent but the control document, as the baseline's "store reads,
 * threads rising" reads them; on one thread (p50, p99) and on 8 (reads/s), the variants alternating in rounds. Also a
 * lookup by {@code _id} alone, with and without a projection, and each shape's query plan: from MongoDB 8 on only the
 * lookup by {@code _id} alone takes the server's fast path ({@code EXPRESS_IXSCAN}).
 * <p>
 * Not run by default, only with {@code -Dexperiments=true}; run with
 * {@code mvn test -Dtest=MongoReadPathExperimentTest -Dexperiments=true}.
 *
 * @author Andreas Oberhoff
 */
@EnabledIfSystemProperty(named = "experiments", matches = "true")
// a measurement: it prints what it measures rather than asserting it
@SuppressWarnings("java:S2699")
class MongoReadPathExperimentTest {

    private static final int KEYS = 10_000;
    private static final int READS = 3_000;
    private static final int ROUNDS = 3;
    private static final int THREADS = 8;
    private static final long WINDOW_MILLIS = 3_000;
    private static final ClientSessionOptions CAUSAL = ClientSessionOptions.builder().causallyConsistent(true).build();
    private static final BsonDocument CONTROL = id("#control");
    // MongoStore#projection for a maximum age of an hour
    private static final BsonDocument PROJECTION = Document.parse("""
            {key: 1, state: 1, version: 1,
             value: {$cond: [{$and: [{$gt: ['$writeTime', {$subtract: ['$$NOW', 3600000]}]},
                                     {$or: [{$eq: [{$ifNull: ['$expireTime', null]}, null]},
                                            {$gt: ['$expireTime', '$$NOW']}]}]},
                             '$value', '$$REMOVE']},
             age: {$subtract: ['$$NOW', '$writeTime']},
             expiresAfter: {$subtract: ['$expireTime', '$writeTime']}}""").toBsonDocument();
    // the same fields as they are and the server's time: age and expiry left to the client
    private static final BsonDocument NOW_ONLY = Document.parse(
            "{key: 1, state: 1, version: 1, value: 1, writeTime: 1, expireTime: 1, now: '$$NOW'}").toBsonDocument();
    private static final BsonDocument INCLUSION = Document.parse(
            "{key: 1, state: 1, version: 1, value: 1, writeTime: 1, expireTime: 1}").toBsonDocument();
    @SuppressWarnings("unused")
    private static volatile @Nullable Object sink;

    @ParameterizedTest
    @ValueSource(strings = {"mongo:4", "mongo:5", "mongo:6", "mongo:7", "mongo:8", "mongo:9"})
    void measure(String image) throws Exception {
        try (MongoDBContainer container = new MongoDBContainer(image).withReplicaSet()) {
            container.start();
            try (MongoClient client = MongoClients.create(container.getReplicaSetUrl())) {
                MongoDatabase database = client.getDatabase("rp").withReadPreference(ReadPreference.primary())
                        .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
                MongoCollection<BsonDocument> local = database.withReadConcern(ReadConcern.LOCAL)
                        .getCollection("rows", BsonDocument.class);
                MongoCollection<BsonDocument> majority = database.withReadConcern(ReadConcern.MAJORITY)
                        .getCollection("rows", BsonDocument.class);
                fill(local);
                AtomicReference<@Nullable BsonTimestamp> latest = new AtomicReference<>();

                Map<String, IntConsumer> variants = new LinkedHashMap<>();
                variants.put("eq on _id, read concern local", i -> sink = local.find(Filters.eq("_id", absent()))
                        .first());
                variants.put("+ read concern majority", i -> sink = majority.find(Filters.eq("_id", absent()))
                        .first());
                variants.put("eq, majority, causal session, no projection", i -> {
                    try (ClientSession session = client.startSession(CAUSAL)) {
                        advance(session, latest);
                        sink = majority.find(session, Filters.eq("_id", absent())).first();
                        latest.set(session.getOperationTime());
                    }
                });
                variants.put("eq, majority, causal session, inclusion and $$NOW", i -> {
                    try (ClientSession session = client.startSession(CAUSAL)) {
                        advance(session, latest);
                        sink = majority.find(session, Filters.eq("_id", absent())).projection(NOW_ONLY).first();
                        latest.set(session.getOperationTime());
                    }
                });
                variants.put("+ $in over the key and the control document", i -> {
                    for (BsonDocument document : majority.find(Filters.in("_id", absent(), CONTROL)).batchSize(3)) {
                        sink = document;
                    }
                });
                variants.put("+ a causal session per read", i -> {
                    try (ClientSession session = client.startSession(CAUSAL)) {
                        advance(session, latest);
                        for (BsonDocument document : majority.find(session, Filters.in("_id", absent(), CONTROL))
                                .batchSize(3)) {
                            sink = document;
                        }
                        latest.set(session.getOperationTime());
                    }
                });
                variants.put("+ the age projection (MongoStore#read)", i -> {
                    try (ClientSession session = client.startSession(CAUSAL)) {
                        advance(session, latest);
                        for (BsonDocument document : majority.find(session, Filters.in("_id", absent(), CONTROL))
                                .batchSize(3).projection(PROJECTION)) {
                            sink = document;
                        }
                        latest.set(session.getOperationTime());
                    }
                });
                variants.put("inclusion and $$NOW only (age computed in Java)", i -> {
                    try (ClientSession session = client.startSession(CAUSAL)) {
                        advance(session, latest);
                        for (BsonDocument document : majority.find(session, Filters.in("_id", absent(), CONTROL))
                                .batchSize(3).projection(NOW_ONLY)) {
                            sink = document;
                        }
                        latest.set(session.getOperationTime());
                    }
                });
                variants.put("plain inclusion, nothing computed", i -> {
                    try (ClientSession session = client.startSession(CAUSAL)) {
                        advance(session, latest);
                        for (BsonDocument document : majority.find(session, Filters.in("_id", absent(), CONTROL))
                                .batchSize(3).projection(INCLUSION)) {
                            sink = document;
                        }
                        latest.set(session.getOperationTime());
                    }
                });
                variants.put("projection without the session", i -> {
                    for (BsonDocument document : majority.find(Filters.in("_id", absent(), CONTROL)).batchSize(3)
                            .projection(PROJECTION)) {
                        sink = document;
                    }
                });

                // the server's plan of each shape: whether it takes the fast path for a lookup by _id
                for (Map.Entry<String, FindIterable<BsonDocument>> shape : Map.of(
                        "eq", majority.find(Filters.eq("_id", absent())),
                        "eq + projection", majority.find(Filters.eq("_id", absent())).projection(NOW_ONLY),
                        "in", majority.find(Filters.in("_id", absent(), CONTROL)),
                        "in + projection", majority.find(Filters.in("_id", absent(), CONTROL)).projection(PROJECTION))
                        .entrySet()) {
                    Document plan = shape.getValue().explain().get("queryPlanner", Document.class);
                    System.out.println("Plan on " + image + ", " + shape.getKey() + ": "
                            + plan.get("winningPlan", Document.class).toJson());
                }
                Map<String, List<String>> results = new LinkedHashMap<>();
                variants.keySet().forEach(name -> results.put(name, new ArrayList<>()));
                for (int round = 0; round < ROUNDS; round++) {
                    for (Map.Entry<String, IntConsumer> variant : variants.entrySet()) {
                        results.get(variant.getKey()).add(oneThread(variant.getValue()) + ", "
                                + threads(variant.getValue()));
                    }
                }
                StringBuilder table = new StringBuilder(String.format(Locale.ROOT,
                        "%nMongoDB read path (%s, single-node replica set), %d rounds: 1 thread p50/p99 µs, %d threads"
                                + " reads/s%n", image, ROUNDS, THREADS));
                results.forEach((name, rounds) -> table.append(String.format(Locale.ROOT, "| %-46s | %s |%n", name,
                        String.join(" | ", rounds))));
                System.out.println(table);
            }
        }
    }

    private static BsonDocument id(String hash) {
        return new BsonDocument("d", new BsonString("d")).append("h", new BsonString(hash));
    }

    private static BsonDocument absent() {
        return id("absent-" + ThreadLocalRandom.current().nextLong());
    }

    private static void advance(ClientSession session, AtomicReference<@Nullable BsonTimestamp> latest) {
        BsonTimestamp time = latest.get();
        if (time != null) {
            session.advanceOperationTime(time);
        }
    }

    private static void fill(MongoCollection<BsonDocument> rows) {
        List<BsonDocument> documents = new ArrayList<>();
        documents.add(new BsonDocument("_id", CONTROL).append("state", new BsonString("VALUE"))
                .append("version", new BsonInt64(1)).append("value", new BsonString("control")));
        for (int i = 0; i < KEYS; i++) {
            documents.add(new BsonDocument("_id", id(Integer.toHexString(i))).append("state", new BsonString("VALUE"))
                    .append("version", new BsonInt64(1)).append("value", new BsonString("v".repeat(100))));
        }
        rows.insertMany(documents);
        rows.updateMany(Filters.empty(), List.of(Document.parse("{$set: {writeTime: '$$NOW'}}").toBsonDocument()));
    }

    // one thread: p50 and p99 in µs, after a warm-up
    private static String oneThread(IntConsumer read) {
        for (int i = 0; i < 500; i++) {
            read.accept(i);
        }
        long[] nanos = new long[READS];
        for (int i = 0; i < READS; i++) {
            long start = System.nanoTime();
            read.accept(i);
            nanos[i] = System.nanoTime() - start;
        }
        Arrays.sort(nanos);
        return String.format(Locale.ROOT, "%4.0f / %5.0f", nanos[READS / 2] / 1_000.0,
                nanos[READS * 99 / 100] / 1_000.0);
    }

    // several threads for a window after a second's warm-up: reads per second
    // shut down in finally: an ExecutorService is AutoCloseable only from Java 19; the sleeps are the windows
    @SuppressWarnings({"resource", "java:S2925"})
    private static String threads(IntConsumer read) throws Exception {
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicLong reads = new AtomicLong();
        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < THREADS; t++) {
                futures.add(pool.submit(() -> {
                    int i = 0;
                    while (running.get()) {
                        read.accept(i++);
                        reads.incrementAndGet();
                    }
                }));
            }
            Thread.sleep(1_000);
            long from = reads.get();
            Thread.sleep(WINDOW_MILLIS);
            long done = reads.get() - from;
            running.set(false);
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
            return String.format(Locale.ROOT, "%,6d/s", done * 1_000 / WINDOW_MILLIS);
        } finally {
            pool.shutdownNow();
        }
    }
}
