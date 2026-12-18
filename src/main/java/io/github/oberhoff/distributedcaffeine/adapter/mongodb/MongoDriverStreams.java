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
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * The change streams of one database on the driver: every operation bounded by the watcher's timeout, the watching
 * loop on a daemon thread of its own, pausing a moment where there is nothing to read.
 *
 * @author Andreas Oberhoff
 */
final class MongoDriverStreams implements MongoStreams {

    private static final long MAX_AWAIT_MILLIS = 100;
    private static final long PAUSE_MILLIS = 10;

    private final MongoClient client;
    private final MongoDatabase database;

    MongoDriverStreams(MongoClient client, MongoLocation location) {
        this.client = client;
        this.database = MongoSchema.database(client, location).withTimeout(MongoWatcher.OPERATION_TIMEOUT_SECONDS,
                TimeUnit.SECONDS);
    }

    /**
     * The time of the majority snapshot now: a majority read in a causally consistent session reports it as its
     * operation time. Every write outside the snapshot has a later time, so a stream started at it delivers it,
     * and every write inside is visible to the majority reads that follow. Not the latest applied time (a fresh
     * stream's default start, and {@code hello}'s operation time): a write applied but not yet majority-committed
     * would then be neither in the stream nor in the reads (measured on MongoDB 4.4 by the property test).
     */
    @Override
    public @Nullable BsonTimestamp majorityTime(String collection) {
        try (ClientSession session = client.startSession(ClientSessionOptions.builder().causallyConsistent(true)
                .build())) {
            database.getCollection(collection, BsonDocument.class).find(session).limit(1).first();
            return session.getOperationTime();
        } catch (MongoException e) {
            return null;
        }
    }

    @Override
    @SuppressWarnings("resource") // the driver's cursor is the returned one's, closed by its close()
    public Cursor open(List<BsonDocument> stages, @Nullable BsonDocument resumeAfter,
                       @Nullable BsonTimestamp startAt) {
        ChangeStreamIterable<BsonDocument> stream = database.watch(stages, BsonDocument.class)
                .maxAwaitTime(MAX_AWAIT_MILLIS, TimeUnit.MILLISECONDS);
        if (resumeAfter != null) {
            stream = stream.resumeAfter(resumeAfter);
        } else if (startAt != null) {
            stream = stream.startAtOperationTime(startAt);
        }
        MongoChangeStreamCursor<ChangeStreamDocument<BsonDocument>> cursor = stream.cursor();
        return new Cursor() {
            @Override
            public @Nullable ChangeStreamDocument<BsonDocument> tryNext() {
                return cursor.tryNext();
            }

            @Override
            public @Nullable BsonDocument resumeToken() {
                return cursor.getResumeToken();
            }

            @Override
            public void close() {
                cursor.close();
            }
        };
    }

    @Override
    public void mark(String collection, String token) {
        database.getCollection(collection).updateOne(Filters.eq("_id", MongoLocation.MARKER_ID),
                Updates.set("barrier", token));
    }

    @Override
    public void start(String name, Supplier<Round> round) {
        Thread thread = new Thread(() -> {
            Round done;
            do {
                done = round.get();
                if (done == Round.IDLE) {
                    pause();
                }
            } while (done != Round.STOP);
        }, name);
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public void await(CompletableFuture<?> joined, long seconds) throws InterruptedException, ExecutionException,
            TimeoutException {
        joined.get(seconds, TimeUnit.SECONDS);
    }

    // a moment's wait of the watching thread, while there is nothing to read
    private static void pause() {
        try {
            Thread.sleep(PAUSE_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
