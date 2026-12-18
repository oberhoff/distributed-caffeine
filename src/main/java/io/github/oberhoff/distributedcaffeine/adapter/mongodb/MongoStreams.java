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

import com.mongodb.client.model.changestream.ChangeStreamDocument;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * What the change streams of one database need from the driver and from threads ({@link MongoWatcher}): the majority
 * time, opening a stream, the barrier's write, the watching thread and the wait of a cache joining. The driver's
 * ({@link MongoDriverStreams}) runs on the client; a test's runs the watcher on one thread, step by step
 * (MongoWatcherExplorationTest).
 *
 * @author Andreas Oberhoff
 */
interface MongoStreams {

    // what a round of the watching loop did: read (or tried to), found nothing to read (a moment's pause), or ended
    // with the watcher
    enum Round { READ, IDLE, STOP }

    // the time of the majority snapshot now, read on the collection; null where it cannot be had
    @Nullable BsonTimestamp majorityTime(String collection);

    // opens a change stream through the stages: after the token, or at the time where there is no token (or at the
    // latest applied time where there is neither); fails as the driver does (a server exception for a history lost)
    Cursor open(List<BsonDocument> stages, @Nullable BsonDocument resumeAfter, @Nullable BsonTimestamp startAt);

    // marks the collection's schema marker with the token, so that the barrier's event comes through the stream
    void mark(String collection, String token);

    // runs the watching loop, round after round until one ends it
    void start(String name, Supplier<Round> round);

    // waits for a join the watching loop completes, at most the seconds
    void await(CompletableFuture<?> joined, long seconds) throws InterruptedException, ExecutionException,
            TimeoutException;

    // an open change stream's cursor: the next event or none for now, its position, closing it
    interface Cursor {

        @Nullable ChangeStreamDocument<BsonDocument> tryNext();

        @Nullable BsonDocument resumeToken();

        void close();
    }
}
