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

import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.mongodb.MongoClientException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoServerException;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoClient;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.OperationType;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.jspecify.annotations.Nullable;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Watching MongoDB (VISION.md, "Distribution: messages carry no values" and "Connection sharing"): one change stream
 * per client (by identity) and database, shared by every cache instance using them, filtered on the server to the
 * subscribed collections and to inserts, updates and replaces (deletes carry no meaning), with the values projected
 * out. A cache joining with a collection not covered yet reopens the stream from its resume token, so nothing is lost;
 * when the last cache of a collection leaves, the watching thread reopens it the same way without that collection.
 * <p>
 * The kind of an event comes from the state in the document ({@code fullDocument} of an insert or replace) or in the
 * changed fields of an update: {@code TOMBSTONE} is {@code INVALIDATED}, {@code EXPIRED} is {@code EXPIRED},
 * {@code VALUE} is {@code WRITTEN}. An update leaving the state as it was names none: it is {@code WRITTEN} if it
 * wrote a value (a flag the stream computes before projecting the value out), otherwise {@code INVALIDATED} (a
 * tombstone or expired row given a new version). The control row of {@code invalidateAll} is a document like any
 * other: its writes are announced as {@code WRITTEN} of its reserved hash, which the core takes as
 * {@code invalidateAll}; documents without a hash (the schema marker, a store's start document) announce nothing. A
 * failed stream is reported as {@code onLost()} and reopened only when a cache asks
 * ({@code resume()}, VISION.md, "Supervision"): once per loss, whoever asks first, from the resume token, so that the
 * caches still on it miss nothing; also when a cache suspects the stream went silent (its heartbeat). The core counts
 * every resume as a gap for the cache resuming. A history the stream can no longer resume from (errors 280 and 286,
 * e.g. after a rollback or a too short oplog) is a gap: reopened at once without the token ({@code onGap()}), or, if
 * that fails, lost.
 * <p>
 * The watching thread only enqueues into the caches' own queues, so it never calls into a cache's locks.
 *
 * @author Andreas Oberhoff
 */
final class MongoWatcher {

    // the library's one logger, as the core's: the message names the adapter (README, "Deployment")
    private static final Logger LOGGER = System.getLogger("io.github.oberhoff.distributedcaffeine");
    private static final String LISTENER_FAILED = ": A listener failed";
    // the flag of an update that wrote a value, in its changed fields (a name no document field has)
    private static final String VALUE_WRITTEN = "valueWritten";
    // every operation of the watcher answers within this (the client's own timeout aside): a getMore that waits
    // longer, on a network that silently stopped carrying or a server that does not answer, fails and the stream is
    // resumed or reopened, instead of blocking the watching thread for good while the caches believe they are
    // synchronized (the getMores themselves wait at most MongoDriverStreams#MAX_AWAIT_MILLIS for events). Fixed,
    // unlike a cache's operation timeout: no caller waits for the watcher, which is shared by caches with different
    // timeouts, and its failures are recovered (or noticed by the heartbeat) by the library, so the right bound
    // follows from the stream's own waits, not from anyone's latency budget
    static final long OPERATION_TIMEOUT_SECONDS = 10;
    private static final long JOIN_TIMEOUT_SECONDS = 10;
    private static final Set<Integer> HISTORY_LOST = Set.of(280, 286, 136);
    // by client (a test's stand-in for one too) and database
    private static final IdentityHashMap<Object, Map<String, Watcher>> WATCHERS = new IdentityHashMap<>();
    // the lock order's assertion, failing (see register)
    private static final String NESTED_LOCK = "a watcher's lock taken under the lock of all watchers";

    // the clients being watched: none once every cache using them is closed (tests check it, a leak would show)
    static int watchedClients() {
        synchronized (WATCHERS) {
            return WATCHERS.size();
        }
    }

    private MongoWatcher() {
    }

    /**
     * Subscribes a cache instance: returns once the change stream covers its collection, so every write committed
     * afterwards is delivered (contract point 4).
     */
    static ChangeSubscription subscribe(MongoClient client, MongoLocation location, ChangeListener listener,
                                        MongoClusterTime clusterTime) {
        return subscribe(client, location, listener, clusterTime, new MongoDriverStreams(client, location));
    }

    // the same on the streams given: the driver's, or a test's; a watcher already there keeps its own
    @SuppressWarnings("java:S1181") // whatever fails, the registration is released before it is rethrown
    static ChangeSubscription subscribe(Object client, MongoLocation location, ChangeListener listener,
                                        MongoClusterTime clusterTime, MongoStreams streams) {
        // a read, so outside the lock every cache of the JVM takes to subscribe and to leave
        BsonTimestamp since = streams.majorityTime(location.collectionName);
        // the watcher found or made under the lock every cache of the JVM takes, registered with under its own lock
        // alone: a watcher's lock is held across a reopen, which on a server not answering takes the operation's
        // timeout, and waiting for it under the global lock held every other database's caches up too (the audit by
        // bug class, 2026-12-14, candidate D: "the watcher's lock held across network calls under the global lock").
        // A watcher closed meanwhile by its last cache leaving takes no registration: it is taken out, and another
        // made
        Watcher watcher;
        Registration registration;
        do {
            synchronized (WATCHERS) {
                watcher = WATCHERS.computeIfAbsent(client, ignored -> new java.util.HashMap<>())
                        .computeIfAbsent(location.databaseName, name -> new Watcher(client, streams, name));
            }
            registration = watcher.register(location, listener, since, clusterTime);
            if (registration == null) {
                watcher.forget();
            }
        } while (registration == null);
        try {
            watcher.cover(location.collectionName);
        } catch (RuntimeException | Error e) {
            registration.close();
            throw e;
        }
        return registration;
    }

    /**
     * Whether the watcher of the location's database has delivered everything written before this call (tests): a
     * change of the schema marker made now must arrive through it; events arrive in oplog order.
     */
    static boolean barrier(MongoClient client, MongoLocation location) {
        Watcher watcher;
        synchronized (WATCHERS) {
            Map<String, Watcher> byDatabase = WATCHERS.get(client);
            watcher = byDatabase == null ? null : byDatabase.get(location.databaseName);
        }
        return watcher == null || watcher.barrier(location);
    }

    /**
     * Makes the watcher of the location's database lose its history (tests): it reopens without its resume token and
     * reports a gap, as after errors 280 and 286, which a test cannot provoke on demand.
     */
    static void simulateHistoryLost(MongoClient client, MongoLocation location) {
        synchronized (WATCHERS) {
            Map<String, Watcher> byDatabase = WATCHERS.get(client);
            Watcher watcher = byDatabase == null ? null : byDatabase.get(location.databaseName);
            if (watcher != null) {
                watcher.historyLost = true;
            }
        }
    }

    /**
     * Makes the watcher of the location's database lose its stream (tests): it reports the loss, as after a network
     * failure, and reopens from its resume token when a cache resumes it.
     */
    static void simulateInterruption(MongoClient client, MongoLocation location) {
        synchronized (WATCHERS) {
            Map<String, Watcher> byDatabase = WATCHERS.get(client);
            Watcher watcher = byDatabase == null ? null : byDatabase.get(location.databaseName);
            if (watcher != null) {
                watcher.interrupted = true;
            }
        }
    }

    /**
     * Has the watcher of the location's database refuse its next reopen without a resume token (tests), as the server
     * may right after truncating the history (error 286 also at the majority time, MongoDB 4.4.0), which a test cannot
     * provoke on demand.
     */
    static void simulateRefusedFreshOpen(MongoClient client, MongoLocation location) {
        synchronized (WATCHERS) {
            Map<String, Watcher> byDatabase = WATCHERS.get(client);
            Watcher watcher = byDatabase == null ? null : byDatabase.get(location.databaseName);
            if (watcher != null) {
                watcher.refuseFreshOpen = true;
            }
        }
    }

    /**
     * Holds the watching threads of the client back from reading their cursors, or lets them go on (tests): events
     * pile up unread while joins and leaves still reopen the streams, which then have to resume from the token behind
     * them.
     */
    static void simulateLag(MongoClient client, boolean lagging) {
        synchronized (WATCHERS) {
            WATCHERS.getOrDefault(client, Map.of()).values().forEach(watcher -> watcher.lagging = lagging);
        }
    }

    /**
     * The collections the change streams of the client filter on now (tests).
     */
    static Set<String> coveredCollections(MongoClient client) {
        List<Watcher> watchers;
        synchronized (WATCHERS) {
            watchers = List.copyOf(WATCHERS.getOrDefault(client, Map.of()).values());
        }
        Set<String> covered = new HashSet<>();
        watchers.forEach(watcher -> covered.addAll(watcher.covered()));
        return covered;
    }

    // the fields an event carries: the whole document (insert, replace) or the updated ones
    private static @Nullable BsonDocument changedFields(ChangeStreamDocument<BsonDocument> event) {
        if (event.getFullDocument() != null) {
            return event.getFullDocument();
        }
        return event.getUpdateDescription() != null ? event.getUpdateDescription().getUpdatedFields() : null;
    }

    // the message of an event, or null if it carries none for a cache
    static @Nullable Change message(ChangeStreamDocument<BsonDocument> event) {
        BsonDocument key = event.getDocumentKey();
        BsonValue id = key == null ? null : key.get("_id");
        if (id == null || !id.isDocument()) {
            return null;
        }
        BsonDocument fields = changedFields(event);
        if (fields == null) {
            return null;
        }
        BsonValue hash = id.asDocument().get("h");
        BsonValue version = fields.get("version");
        if (hash == null || !hash.isString() || version == null || !version.isNumber()) {
            return null;
        }
        BsonValue state = fields.get("state");
        // an update leaving the state as it was names no state: with a new value it is a value row; without, the row
        // may be anything (a tombstone or an expired row given a new version, say), so it is announced as invalidated,
        // which is never wrong (at worst, a value written again unchanged is read again on demand)
        if (state == null || !state.isString()) {
            BsonValue written = fields.get(VALUE_WRITTEN);
            Change.Kind kind = written != null && written.isBoolean() && written.asBoolean().getValue()
                    ? Change.Kind.WRITTEN : Change.Kind.INVALIDATED;
            return new Change(kind, hash.asString().getValue(), version.asNumber().longValue());
        }
        Change.Kind kind = switch (state.asString().getValue()) {
            case "TOMBSTONE" -> Change.Kind.INVALIDATED;
            case "EXPIRED" -> Change.Kind.EXPIRED;
            case "VALUE" -> Change.Kind.WRITTEN;
            default -> null; // a document of no cache
        };
        return kind == null ? null : new Change(kind, hash.asString().getValue(), version.asNumber().longValue());
    }

    private static final class Registration implements ChangeSubscription {

        private final Watcher watcher;
        private final String scope;
        private final ChangeListener listener;
        // the cluster time when it subscribed: a shared stream may still carry events of earlier writes
        private final @Nullable BsonTimestamp since;
        // the store's, advanced by every event before its message is handed on
        private final MongoClusterTime clusterTime;
        // guarded by the watcher (not expressible as @GuardedBy): whether it was told that delivery stopped
        private boolean lost;
        private volatile boolean closed;

        Registration(Watcher watcher, String scope, ChangeListener listener, @Nullable BsonTimestamp since,
                     MongoClusterTime clusterTime) {
            this.watcher = watcher;
            this.scope = scope;
            this.listener = listener;
            this.since = since;
            this.clusterTime = clusterTime;
        }

        @Override
        public void resume() {
            if (!closed) {
                watcher.resume(this);
            }
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                watcher.unregister(this);
            }
        }
    }

    // one change stream; the cursor belongs to the watching thread, joins hand it the collections to cover
    private static final class Watcher {

        private final Object client;
        private final MongoStreams streams;
        private final String databaseName;
        private final Map<String, List<Registration>> scopes = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<@Nullable Void>> barriers = new ConcurrentHashMap<>();
        private final Set<String> wanted = new LinkedHashSet<>();
        @GuardedBy("this")
        private Set<String> covered = Set.of();
        @GuardedBy("this")
        private @Nullable CompletableFuture<@Nullable Void> widening;
        @GuardedBy("this")
        private MongoStreams.@Nullable Cursor cursor;
        @GuardedBy("this")
        private @Nullable BsonDocument resumeToken;
        // whether the watching loop runs
        @GuardedBy("this")
        private boolean started;
        private volatile boolean closed;
        private volatile boolean historyLost;
        private volatile boolean interrupted;
        private volatile boolean lagging;
        private volatile boolean refuseFreshOpen;

        Watcher(Object client, MongoStreams streams, String databaseName) {
            this.client = client;
            this.streams = streams;
            this.databaseName = databaseName;
        }


        private static String scope(String collection, String discriminator) {
            return collection + "\0" + discriminator;
        }

        // a registration, or none where the watcher closed meanwhile, for which subscribe makes another
        synchronized @Nullable Registration register(MongoLocation location, ChangeListener listener,
                                                     @Nullable BsonTimestamp since, MongoClusterTime clusterTime) {
            // the lock order, checked wherever a watcher's lock is taken for its caches and before every call to the
            // server: never a watcher's lock under the lock of all watchers, whose holders would wait out a reopen
            // on a server not answering (subscribe). An assertion, so that the explorers find a nesting coming back
            // (MongoWatcherExplorationTest)
            assert !Thread.holdsLock(WATCHERS) : NESTED_LOCK;
            if (closed) {
                return null;
            }
            Registration registration = new Registration(this,
                    scope(location.collectionName, location.discriminator), listener, since, clusterTime);
            scopes.computeIfAbsent(registration.scope, ignored -> new CopyOnWriteArrayList<>()).add(registration);
            return registration;
        }

        // returns once the stream covers the collection: opened here for the first one, reopened by the watching
        // thread from its resume token for a further one
        void cover(String collection) {
            CompletableFuture<@Nullable Void> covering;
            synchronized (this) {
                wanted.add(collection);
                if (!started) {
                    try {
                        open(new LinkedHashSet<>(wanted), null);
                    } catch (MongoException e) {
                        throw new StoreException("Opening a change stream on " + databaseName + " failed: "
                                + e.getMessage(), e, false);
                    }
                    // started only once the thread is: where it could not be (an Error), this subscription fails, and
                    // a cache registered meanwhile opens and starts anew here. Set before, that cache, its collection
                    // covered, was left with a stream nobody read, and so was every later one and every resume, until
                    // the last of them closed (found 2026-12-24 by MongoWatcherExplorationTest)
                    streams.start("distributed-caffeine-mongodb-" + databaseName, this::guarded);
                    started = true;
                    return;
                }
                if (cursor == null) {
                    // lost, and not resumed yet: the joining cache would wait for a resume it does not know of
                    reopen();
                }
                if (covered.contains(collection)) {
                    return;
                }
                if (widening == null) {
                    widening = new CompletableFuture<>();
                }
                covering = widening;
            }
            try {
                streams.await(covering, JOIN_TIMEOUT_SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StoreException("Interrupted while the change stream on " + databaseName
                        + " took collection " + collection, e, false);
            } catch (ExecutionException | TimeoutException e) {
                throw new StoreException("The change stream on " + databaseName + " did not take collection "
                        + collection + " in time", e, false);
            }
        }

        @GuardedBy("this")
        private void open(Set<String> collections, @Nullable BsonDocument token) {
            assert !Thread.holdsLock(WATCHERS) : NESTED_LOCK;
            org.bson.BsonArray names = new org.bson.BsonArray();
            collections.forEach(name -> names.add(new org.bson.BsonString(name)));
            // the writes of the subscribed collections, and what removes their documents all at once: dropping or
            // renaming one, dropping the database (which also ends the stream with an invalidate event)
            BsonDocument match = new BsonDocument("$or", new org.bson.BsonArray(List.of(
                    BsonDocument.parse("{operationType: {$in: ['insert', 'update', 'replace', 'drop', 'rename']}}")
                            .append("ns.coll", new BsonDocument("$in", names)),
                    BsonDocument.parse("{operationType: {$in: ['dropDatabase', 'invalidate']}}"))));
            // whether an update wrote a value, kept as a flag before the value is projected out: the field itself, or,
            // for a value kept as native JSON, fields inside it (value.name), as the server reports what differs. Taken
            // by the field alone, such an update was announced as a removal (the audit's second round, 2026-12-25). An
            // array inside it that only got shorter is named apart from both, as a truncated one, from MongoDB 5.0 on
            // (found by the review of 2026-12-30)
            BsonDocument valueWritten = BsonDocument.parse("{$addFields: {updateDescription: {$cond: {"
                    + "if: {$eq: ['$operationType', 'update']}, else: '$$REMOVE', then: {$mergeObjects: ["
                    + "'$updateDescription', {updatedFields: {$mergeObjects: ['$updateDescription.updatedFields', {"
                    + VALUE_WRITTEN + ": {$anyElementTrue: [{$map: {input: {$concatArrays: ["
                    + "{$map: {input: {$objectToArray: {$ifNull: ['$updateDescription.updatedFields', {}]}}, "
                    + "in: '$$this.k'}}, {$ifNull: ['$updateDescription.removedFields', []]}, "
                    + "{$map: {input: {$ifNull: ['$updateDescription.truncatedArrays', []]}, in: '$$this.field'}}]}, "
                    + "in: {$eq: [{$arrayElemAt: [{$split: ['$$this', '.']}, 0]}, 'value']}}}]}"
                    + "}]}}]}}}}}");
            // an update of the expiry time alone is a silent renewal (MongoStore#touch), not a change: passed over in
            // the server, so the watchers are not even sent it
            BsonDocument renewal = BsonDocument.parse("{$match: {$expr: {$not: {$and: ["
                    + "{$eq: ['$operationType', 'update']}, "
                    + "{$eq: [{$size: {$objectToArray: {$ifNull: ['$updateDescription.updatedFields', {}]}}}, 1]}, "
                    + "{$ne: [{$type: '$updateDescription.updatedFields.expireTime'}, 'missing']}, "
                    + "{$eq: [{$size: {$ifNull: ['$updateDescription.removedFields', []]}}, 0]}]}}}}");
            List<BsonDocument> stages = List.of(new BsonDocument("$match", match), renewal, valueWritten,
                    BsonDocument.parse("{$project: {'fullDocument.value': 0, 'fullDocument.key': 0, "
                            + "'updateDescription.updatedFields.value': 0, "
                            + "'updateDescription.updatedFields.key': 0}}"));
            BsonTimestamp start = null;
            if (token == null) {
                if (refuseFreshOpen) {
                    refuseFreshOpen = false;
                    throw new MongoCommandException(new BsonDocument("code", new BsonInt32(286))
                            .append("errmsg", new BsonString("simulated: the history is lost")), new ServerAddress());
                }
                start = streams.majorityTime(collections.iterator().next());
                if (start == null) {
                    // failed as the open would: opened without it, the stream started at the latest applied time,
                    // and a write applied before it but majority-committed after was in neither the stream nor the
                    // reads after a gap (MongoDriverStreams#majorityTime), its copies outdated with no event to come
                    // (the fresh audit, 2026-12-23). The open is tried again as any failed one
                    throw new MongoClientException("The time of the majority snapshot could not be read");
                }
            }
            MongoStreams.Cursor opened = streams.open(stages, token, start);
            if (closed) {
                closeQuietly(opened); // the last cache left meanwhile
                return;
            }
            closeCursor();
            cursor = opened;
            covered = Set.copyOf(collections);
            BsonDocument position = opened.resumeToken();
            if (position != null || token == null) {
                resumeToken = position;
            }
        }

        // a round of the watching loop (MongoStreams#start), whatever fails in it: the caches told that delivery
        // stopped, and the loop going on, so that the stream they resume is read again. Rethrown, it ended the
        // watching thread for good, an Error out of a listener told of a loss (the heap full for a moment) among the
        // causes: the caches resumed a stream nobody read from then on (the audit by bug class, 2026-12-14, candidate
        // D: "the watching thread ends for good on an Error")
        @SuppressWarnings("java:S1181") // whatever fails, the caches are told and the loop goes on
        private MongoStreams.Round guarded() {
            try {
                return round();
            } catch (RuntimeException | Error e) {
                LOGGER.log(Level.ERROR, name() + ": The change stream stopped", e);
                lose(null, e);
                return MongoStreams.Round.IDLE;
            }
        }

        // a round of the watching loop: each way out of a read is a case of its own, an error among them
        @SuppressWarnings({"java:S3776", "java:S1181"})
        private MongoStreams.Round round() {
            if (closed) {
                return MongoStreams.Round.STOP;
            }
            // the cursor being read, whose failure is the one to report
            MongoStreams.Cursor reading = null;
            try {
                if (currentCursor() == null) {
                    // lost until a cache resumes the stream, or a join reopens it (cover): not tried again here, round
                    // after round without a pause, every cache told of a loss each time (the audit by bug class,
                    // 2026-12-14, candidate D: "a join waiting its timeout after a failed widening")
                    return MongoStreams.Round.IDLE;
                }
                reopenIfAsked();
                if (historyLost) {
                    historyLost = false;
                    reopenFresh(new IllegalStateException("simulated: history lost"));
                    return MongoStreams.Round.READ;
                }
                if (interrupted) {
                    interrupted = false;
                    lose(currentCursor(), new IllegalStateException("simulated: connection lost"));
                    return MongoStreams.Round.READ;
                }
                // the stream's cursor, closed by whoever replaces or loses it
                MongoStreams.Cursor current = currentCursor();
                if (lagging || current == null) {
                    return MongoStreams.Round.IDLE; // lagging, or lost until a cache resumes the stream
                }
                reading = current;
                ChangeStreamDocument<BsonDocument> event = current.tryNext();
                BsonDocument position = current.resumeToken();
                if (position != null) {
                    advanceResumeToken(current, position);
                }
                if (event != null) {
                    OperationType type = event.getOperationType();
                    if (type == null) {
                        dispatchOrGap(event);
                    } else {
                        switch (type) {
                            // every document of the collection is gone, which no message announces: a gap
                            case DROP, RENAME -> collectionGone(event);
                            case DROP_DATABASE -> {
                                // the invalidate event that ends the stream follows
                            }
                            // the stream ended and cannot be resumed; what was dropped is gone: a gap
                            case INVALIDATE -> reopenFresh(new IllegalStateException("the database was dropped"));
                            default -> dispatchOrGap(event);
                        }
                    }
                }
            } catch (RuntimeException | Error e) {
                // an Error too (the heap full for a moment): the loop goes on, and the stream is resumed by the
                // caches as after any other failure, rather than read by nobody from then on
                if (closed) {
                    return MongoStreams.Round.STOP;
                }
                failed(reading, e);
            }
            return MongoStreams.Round.READ;
        }

        private synchronized MongoStreams.@Nullable Cursor currentCursor() {
            return cursor;
        }

        private void collectionGone(ChangeStreamDocument<BsonDocument> event) {
            String collection = event.getNamespace() == null ? null : event.getNamespace().getCollectionName();
            LOGGER.log(Level.WARNING, "{0}: Collection {1} was dropped or renamed; the caches check what they hold "
                    + "against the store", name(), collection);
            for (Map.Entry<String, List<Registration>> scope : scopes.entrySet()) {
                if (collection == null || scope.getKey().startsWith(collection + "\0")) {
                    for (Registration registration : scope.getValue()) {
                        try {
                            registration.listener.onGap();
                        } catch (RuntimeException e) {
                            LOGGER.log(Level.WARNING, name() + LISTENER_FAILED, e);
                        }
                    }
                }
            }
        }

        // an event that cannot be dispatched is lost to the caches, which is a gap
        private void dispatchOrGap(ChangeStreamDocument<BsonDocument> event) {
            try {
                dispatch(event);
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, name() + ": A change event could not be dispatched; the caches check what "
                        + "they hold against the store", e);
                forEachRegistration(registration -> registration.listener.onGap());
            }
        }

        private synchronized Set<String> covered() {
            return covered;
        }

        // widening for a join, narrowing after the last cache of a collection left: from the resume token
        private synchronized void reopenIfAsked() {
            if (!covered.equals(wanted)) {
                open(new LinkedHashSet<>(wanted), resumeToken);
            }
            joined(null);
        }

        // ends the wait of the caches joining: covered now, or (with a failure) not
        private synchronized void joined(@Nullable Exception failure) {
            if (widening != null) {
                if (failure == null) {
                    widening.complete(null);
                } else {
                    widening.completeExceptionally(failure);
                }
                widening = null;
            }
        }

        // one event, its kinds and the barriers among them; an Error of a listener stops neither the others nor the loop
        @SuppressWarnings({"java:S3776", "java:S1181"})
        private void dispatch(ChangeStreamDocument<BsonDocument> event) {
            if (event.getNamespace() == null) {
                return;
            }
            BsonDocument key = event.getDocumentKey();
            if (key != null && key.get("_id") != null && key.get("_id").isString()) {
                // the schema marker: barriers (tests)
                BsonDocument fields = event.getUpdateDescription() == null ? null
                        : event.getUpdateDescription().getUpdatedFields();
                BsonValue barrier = fields == null ? null : fields.get("barrier");
                if (barrier != null && barrier.isString()) {
                    CompletableFuture<@Nullable Void> arrived = barriers.remove(barrier.asString().getValue());
                    if (arrived != null) {
                        arrived.complete(null);
                    }
                }
                return;
            }
            BsonValue id = key == null ? null : key.get("_id");
            BsonValue discriminator = id == null || !id.isDocument() ? null : id.asDocument().get("d");
            if (discriminator == null || !discriminator.isString()) {
                return; // a document of no cache
            }
            List<Registration> registrations = scopes.get(scope(event.getNamespace().getCollectionName(),
                    discriminator.asString().getValue()));
            if (registrations == null) {
                return;
            }
            Change message = message(event);
            if (message == null) {
                return;
            }
            BsonTimestamp time = event.getClusterTime();
            for (Registration registration : registrations) {
                if (time != null && registration.since != null && time.compareTo(registration.since) <= 0) {
                    continue; // committed before it subscribed
                }
                // first: the reads the message leads to must see at least the write it announces
                registration.clusterTime.advance(time);
                try {
                    registration.listener.onChanges(List.of(message));
                } catch (RuntimeException | Error e) {
                    // an Error too: passed on, it was taken for a failed read, dropped where a resume had replaced the
                    // cursor meanwhile, and the listeners after this one were not told (the review, 2026-12-24)
                    // it missed the change: told of a gap, so that it checks what it holds (the audit by bug class,
                    // 2026-12-14, candidate D: "listener exceptions leave others untold"; the others are told on)
                    LOGGER.log(Level.WARNING, name() + ": A listener failed on a change event", e);
                    notify(registration.listener::onGap);
                }
            }
        }

        // a read failed: a history the stream cannot resume from is a gap (reopened without the token at once);
        // anything else loses the stream until a cache resumes it. A failure of a cursor replaced meanwhile is not the
        // stream's: a resume suspecting the stream silent reopens it on a cache's thread and closes the old cursor
        // under the watching thread's read, which then fails. Taken for the current one, that failure lost the stream
        // just reopened and told every cache on it (found 2026-10-31). A failure outside a read (reopening for a join)
        // is the current cursor's
        // only the cursor that failed counts; the cursors are the watcher's, closed when replaced, not here
        @SuppressWarnings("ReferenceEquality")
        private void failed(MongoStreams.@Nullable Cursor reading,
                            Throwable failure) {
            MongoStreams.Cursor failedCursor = reading != null ? reading
                    : currentCursor();
            if (failedCursor != null && failedCursor != currentCursor()) {
                return; // replaced meanwhile: the next round reads the new one
            }
            if (isHistoryLost(failure)) {
                reopenFresh(failure);
            } else {
                lose(failedCursor, failure);
            }
        }

        // the stream lost: every cache is told, and resumes it when it can
        @SuppressWarnings("ReferenceEquality") // only the cursor that failed is the current one
        private void lose(MongoStreams.@Nullable Cursor failedCursor,
                          Throwable failure) {
            List<Registration> told = new ArrayList<>();
            synchronized (this) {
                if (closed || (failedCursor != null && cursor != failedCursor)) {
                    return;
                }
                closeCursor();
                // a join waiting for the stream to take its collection fails at once, rather than after its timeout:
                // a lost stream takes nothing until it is reopened
                joined(failure instanceof Exception exception ? exception : new IllegalStateException(failure));
                forEachRegistration(registration -> {
                    registration.lost = true;
                    told.add(registration);
                });
            }
            LOGGER.log(Level.WARNING, "{0}: The change stream failed ({1})", name(), failure.getMessage());
            told.forEach(registration -> notify(() -> registration.listener.onLost(failure)));
        }

        // the history lost: reopened at once without the token, a gap; if that fails, lost (a resume is a gap anyway)
        private void reopenFresh(Throwable failure) {
            LOGGER.log(Level.WARNING, "{0}: The change stream lost its history ({1}); reopening, and the caches "
                    + "check what they hold against the store", name(), failure.getMessage());
            List<Registration> told = new ArrayList<>();
            try {
                synchronized (this) {
                    resumeToken = null;
                    open(new LinkedHashSet<>(wanted), null);
                    joined(null);
                    forEachRegistration(registration -> {
                        if (!registration.lost) {
                            told.add(registration);
                        }
                    });
                }
            } catch (RuntimeException e) {
                joined(e);
                lose(null, e);
                return;
            }
            told.forEach(registration -> notify(registration.listener::onGap));
        }

        // reopens the stream for a registration (VISION.md, "Supervision"), from the token, so that the others on it
        // miss nothing: once for a loss, whoever asks first (for a registration told of one, a stream there now is a
        // newer one), and always for a registration that suspects the stream silent, though it seems alive. Taken
        // for a reopen of the same silence, a reopen since the registration's last resume or join, for whatever
        // reason (another cache's join or leave, its resume), left the first resume after a silence doing nothing,
        // and the writes after it undelivered (found 2026-12-18 by MongoWatcherExplorationTest; a cache joining had
        // shown it before, 2026-10-31). Caches suspecting the same silence reopen once each, from the token. The core
        // counts every resume as a gap
        void resume(Registration registration) {
            List<Registration> missing = new ArrayList<>();
            synchronized (this) {
                if (closed) {
                    return;
                }
                if (cursor == null || !registration.lost) {
                    if (cursor != null) {
                        LOGGER.log(Level.WARNING, "{0}: The change stream is suspected silent; reopening", name());
                    }
                    if (!reopen()) {
                        // without the token: what came since is missed by the others on the stream too (found by the
                        // review of 2026-12-11: only this one's resume was a gap)
                        forEachRegistration(other -> {
                            if (other != registration && !other.lost) {
                                missing.add(other);
                            }
                        });
                    }
                }
                registration.lost = false;
            }
            missing.forEach(other -> notify(other.listener::onGap));
        }

        // from the token, or without it (a gap) if the history is lost: whether from the token; the caller holds the
        // lock
        @GuardedBy("this")
        @CanIgnoreReturnValue // a stream every cache was told is lost (cover)
        private boolean reopen() {
            try {
                boolean resumed = openResuming();
                joined(null);
                LOGGER.log(Level.INFO, "{0}: The change stream reopened", name());
                return resumed;
            } catch (MongoException e) {
                throw new StoreException("Reopening the change stream on " + databaseName + " failed: "
                        + e.getMessage(), e, false, true);
            }
        }

        // from the token, or without it if the history is lost: whether from the token; the caller holds the lock
        @GuardedBy("this")
        private boolean openResuming() {
            try {
                open(new LinkedHashSet<>(wanted), resumeToken);
                return true;
            } catch (RuntimeException e) {
                if (!isHistoryLost(e)) {
                    throw e;
                }
                // the token is dropped by the open without it, once it went through: a refused one (the server may
                // refuse it too for a moment right after truncating the history) keeps it, so that the next attempt
                // finds the history lost again and is a gap for the others on the stream. Dropped before, the next
                // attempt opened without a token and counted as resumed from it, the others told of nothing (MongoDB
                // 4.4.0, nightly 2026-12-14)
                open(new LinkedHashSet<>(wanted), null);
                return false;
            }
        }

        // the database the change stream watches, as its log messages begin with it: it serves every cache there
        private String name() {
            return "MongoDB " + databaseName;
        }

        // a listener's failure, an Error too (the heap full for a moment), leaves the others told and the caller going
        @SuppressWarnings("java:S1181") // a listener's Error stops neither the others nor the watching thread
        private void notify(Runnable call) {
            try {
                call.run();
            } catch (RuntimeException | Error e) {
                LOGGER.log(Level.WARNING, name() + LISTENER_FAILED, e);
            }
        }

        private static boolean isHistoryLost(Throwable failure) {
            // a getMore reports it as a MongoQueryException, opening or resuming as a MongoCommandException: both are
            // server exceptions (CappedPositionLost on an open cursor was taken for an interruption, and the stream
            // resumed past the lost events without a gap, found by the oplog rollover test)
            return failure instanceof MongoServerException server && HISTORY_LOST.contains(server.getCode());
        }

        boolean barrier(MongoLocation location) {
            String token = UUID.randomUUID().toString();
            CompletableFuture<@Nullable Void> arrived = new CompletableFuture<>();
            barriers.put(token, arrived);
            try {
                streams.mark(location.collectionName, token);
                arrived.get(5, TimeUnit.SECONDS);
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                return false;
            } finally {
                barriers.remove(token);
            }
        }

        private void forEachRegistration(Consumer<Registration> action) {
            for (List<Registration> registrations : scopes.values()) {
                for (Registration registration : registrations) {
                    try {
                        action.accept(registration);
                    } catch (RuntimeException e) {
                        LOGGER.log(Level.WARNING, name() + LISTENER_FAILED, e);
                    }
                }
            }
        }

        // under this watcher's lock alone, then taken out of the watchers under the global one, never one under the
        // other (subscribe): a watcher closed meanwhile takes no registration
        void unregister(Registration registration) {
            MongoStreams.Cursor last;
            synchronized (this) {
                assert !Thread.holdsLock(WATCHERS) : NESTED_LOCK;
                List<Registration> registrations = scopes.get(registration.scope);
                if (registrations != null) {
                    registrations.remove(registration);
                    if (registrations.isEmpty()) {
                        scopes.remove(registration.scope);
                    }
                }
                String collection = registration.scope.substring(0, registration.scope.indexOf('\0'));
                if (scopes.keySet().stream().noneMatch(scope -> scope.startsWith(collection + "\0"))
                        && wanted.size() > 1) {
                    wanted.remove(collection); // the watching thread narrows the stream
                }
                if (!scopes.isEmpty() || closed) {
                    return;
                }
                closed = true;
                last = cursor;
                cursor = null;
            }
            forget();
            closeQuietly(last); // a round trip, so outside the locks; the watching thread ends with it
        }

        // taken out of the watchers, if it is still there: closed, by its last cache leaving
        void forget() {
            synchronized (WATCHERS) {
                Map<String, Watcher> byDatabase = WATCHERS.get(client);
                if (byDatabase != null) {
                    byDatabase.remove(databaseName, this);
                    if (byDatabase.isEmpty()) {
                        WATCHERS.remove(client);
                    }
                }
            }
        }

        // the watching thread's position, read by a reopen on another thread; a cursor replaced meanwhile moves it no
        // more
        @SuppressWarnings("ReferenceEquality") // only the current cursor's position counts
        private synchronized void advanceResumeToken(MongoStreams.Cursor current, BsonDocument position) {
            if (cursor == current) {
                resumeToken = position;
            }
        }

        @GuardedBy("this")
        private void closeCursor() {
            closeQuietly(cursor);
            cursor = null;
        }

        // whatever closing it meets, an Error too (the heap full for a moment): passed on, it left a cursor just
        // opened in its place open for good, or a loss told to no cache and the watching thread ended (found
        // 2026-12-24 by MongoWatcherExplorationTest)
        @SuppressWarnings("java:S1181")
        private static void closeQuietly(MongoStreams.@Nullable Cursor cursor) {
            if (cursor != null) {
                try {
                    cursor.close();
                } catch (RuntimeException | Error ignored) {
                    // closing a broken cursor
                }
            }
        }
    }
}
