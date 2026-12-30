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
import com.mongodb.ErrorCategory;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoConnectionPoolClearedException;
import com.mongodb.MongoException;
import com.mongodb.MongoExecutionTimeoutException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.MongoWriteException;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.cursor.TimeoutMode;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import org.bson.BSONException;
import org.bson.BsonArray;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;

/**
 * The store of one cache instance on MongoDB. Every write is an update pipeline setting the version and the write time
 * ({@code $$NOW}); a write announces itself through its change event. A single write assigns its version under the
 * document's lock and returns it ({@code findOneAndUpdate}, see {@link #writeOne}), so that a racing advance is never
 * refused; a batch of writes is one unordered bulk write, one round trip, at the versions the core proposed, with an
 * upsert per key whose outcome MongoDB reports per write (see {@link #bulkWrite}). Both write versions in the core's
 * format, so the two paths stay comparable on one key (VISION.md, "Versions applied as well as each
 * store can", point 6).
 * <p>
 * The control row of {@code invalidateAll} ({@link Store#CONTROL_HASH}) is a document like any other here: the core
 * writes it and reads it with the keys, and compares the ages of one read (all from one {@code $$NOW}). Maintenance
 * never touches reserved documents (hashes starting with {@code #}), leaves the documents the control row hides
 * (written at or before it) to {@link #pruneTombstones}, which deletes them.
 * <p>
 * Failures (VISION.md, "Write retries"): the driver retries single-document writes and reads once itself (retryable
 * writes, deduplicated by the server); beyond that, one attempt each, classified for the core, which retries: what
 * the driver labels transient is retryable, a write broken after sending has an unknown outcome, a timeout is
 * neither retried nor, for a write, known.
 *
 * @author Andreas Oberhoff
 */
final class MongoStore implements Store, ChangeFeed {

    private static final String FIELD_STATE = "state";
    private static final String FIELD_VERSION = "version";
    private static final String FIELD_VALUE = "value";
    private static final String FIELD_WRITE_TIME = "writeTime";
    // a value's own expiry time (Write#expiresAfter), a BSON date by the server's clock; missing for none
    private static final String FIELD_EXPIRE_TIME = "expireTime";
    private static final String EXPIRE_TIME = "$expireTime";
    // a field set to it in a $set stage is removed
    private static final BsonString REMOVE = new BsonString("$$REMOVE");
    // a document without an expiry time of its own, or one not passed yet: BSON orders a missing field before every
    // date, so the field's absence is tested first
    private static final BsonDocument NOT_PAST = Document.parse("{$or: [{$eq: [{$ifNull: ['$expireTime', null]}, "
            + "null]}, {$gt: ['$expireTime', '$$NOW']}]}").toBsonDocument();
    // the bounds of a scan's range of hashes: after every reserved one ('#' and ASCII letters, below U+FFFF in UTF-8,
    // BSON's order of strings) and before every hex one, and after every hex one
    private static final String FIRST_SCAN_BOUND = "#\uffff";
    private static final String LAST_SCAN_BOUND = "\uffff";
    // the start document's field of the time read for a mark (time)
    private static final String FIELD_MARKED = "marked";
    private static final String FIELD_HASH = "_id.h";
    private static final String WRITE_TIME = "$writeTime";
    private static final String NOW = "$$NOW";
    // the server's time projected with a read, one $$NOW per query, which ages and expiry are measured by (row)
    private static final String FIELD_NOW = "now";
    private static final String SUBTRACT = "$subtract";
    private static final String COND = "$cond";
    private static final String FIELD_DISCRIMINATOR = "_id.d";
    private static final int CHUNK = 1_000;
    private static final int DUPLICATE_KEY = 11000;
    private static final String FAILED = " failed: ";
    // the codes a write fails with while its server is not, or no longer, the primary, or shuts down: the error
    // labels of the drivers' retryable writes, here reported per write of a batch (NotWritablePrimary,
    // NotPrimaryNoSecondaryOk, NotPrimaryOrSecondary, InterruptedDueToReplStateChange, PrimarySteppedDown,
    // ShutdownInProgress, InterruptedAtShutdown)
    private static final Set<Integer> NOT_PRIMARY = Set.of(10107, 13435, 13436, 11602, 189, 91, 11600);
    // how often an advance is made again after losing the race to insert its document (writeOne, bulkWrite)
    private static final int RACED_ATTEMPTS = 3;
    private static final Set<Integer> REFUSED_ALONE = Set.of(10334, 17419, 121, 112, 14031);
    private static final UpdateOptions BY_ID = new UpdateOptions().hint(new BsonDocument("_id", new BsonInt64(1)));
    // the core's version format (InternalVersion): milliseconds since 2020 above 20 bits of counter and node
    private static final long CORE_EPOCH_MILLIS = 1_577_836_800_000L;
    private static final long CORE_TIME_FACTOR = 1L << 20;
    // how far ahead of the server's clock a proposal may move a document's version (InternalVersion#WARN_AHEAD_MILLIS):
    // so that no instance's clock far ahead carries the key's versions with it
    private static final long PROPOSAL_AHEAD_MILLIS = 60_000;

    // causal consistency: see MongoClusterTime
    private static final ClientSessionOptions CAUSAL = ClientSessionOptions.builder().causallyConsistent(true).build();

    // BATCH: a write of several documents, which the server may apply in part before it fails as a whole
    private enum Kind {
        READ, WRITE, BATCH
    }

    private final MongoClient client;
    private final MongoLocation location;
    private final MongoCollection<BsonDocument> collection;
    private final MongoClusterTime clusterTime = new MongoClusterTime();

    MongoStore(MongoClient client, MongoLocation location, Duration timeout) {
        this.client = client;
        this.location = location;
        this.collection = MongoSchema.database(client, location, timeout).getCollection(location.collectionName,
                BsonDocument.class);
    }

    /**
     * Seeds the store's cluster time with a majority write of its own (a fresh start time on a document of its own
     * without a hash, which announces nothing): the primary that acknowledges it has a majority snapshot including
     * everything majority-committed before, so even the first reads of a cache that has seen nothing yet cannot be
     * answered from an older snapshot (as a primary re-elected after a rollback did on MongoDB 5).
     */
    void seedClusterTime() {
        run(Kind.WRITE, session -> collection.updateOne(session, Filters.eq("_id", location.startId),
                Updates.currentDate("started"), new UpdateOptions().upsert(true)));
    }

    // reads

    // every document of the keys (the core adds the control row's): a value at least as old as the maximum age
    // without its value (and so read as expired, at its version, which a write can be conditioned on); the ages of
    // one find all from one $$NOW
    @Override
    public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
        return run(Kind.READ, session -> {
            List<BsonValue> ids = ids(hashes);
            Map<String, Row> rows = new LinkedHashMap<>();
            for (BsonDocument document : find(session, Filters.in("_id", ids), ids.size())
                    .projection(READ_PROJECTION)) {
                Row row = row(document, maxAge);
                rows.put(row.hash(), row);
            }
            return rows;
        });
    }

    // the caches whose reserved documents one find reads (Store#placement): the same client (by identity), collection
    // with its formats, and operation timeout
    @Override
    public Placement placement() {
        return new Placement(new Place(new Same(client), location.databaseName, location.collectionName,
                location.keyFormat, location.valueFormat, collection.getTimeout(TimeUnit.MILLISECONDS)),
                location.discriminator);
    }

    private record Place(Same client, String database, String collection, Format keyFormat, Format valueFormat,
                         @Nullable Long timeout) {
    }

    // an object compared by identity: a client is the same one only as the same object
    private record Same(Object object) {

        @Override
        @SuppressWarnings("ReferenceEquality") // the same client only as the same object, whatever its equals
        public boolean equals(@Nullable Object other) {
            return other instanceof Same same && same.object == object;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(object);
        }
    }

    // one reserved document of each cache, by _id. The change stream resumes on the server that took over, so no
    // server is told
    @Override
    public ReservedRows readReserved(String hash, Collection<String> discriminators) {
        return run(Kind.READ, session -> {
            List<BsonValue> ids = new ArrayList<>();
            discriminators.forEach(discriminator -> ids.add(MongoLocation.id(discriminator, hash)));
            Map<String, Row> rows = new LinkedHashMap<>();
            for (BsonDocument document : find(session, Filters.in("_id", ids), ids.size())
                    .projection(READ_PROJECTION)) {
                rows.put(document.getDocument("_id").getString("d").getValue(), row(document, Write.MAX_EXPIRY));
            }
            return new ReservedRows(rows, null);
        });
    }

    // a page of value documents by _id after the cursor, and the control document, in one find, so that every age is
    // measured at its $$NOW. The range is on _id ({d, h}, compared field by field), which the built-in _id index serves
    // in order, stopped by the limit (keyset paging; skip would read every document before the page). The lower bound
    // of the first page sorts after every reserved hash ('#' and a letter) and before every hex one; tombstones and
    // expired documents are filtered in the server. The control document sorts first ('#' before hex digits) and is
    // taken out; one document more than the limit tells whether another page follows. No cursor kept across pages: it
    // would time out when idle and die with a failover
    @Override
    public ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return run(Kind.READ, session -> {
            Bson filter = scanFilter(after, maxAge);
            List<Row> rows = new ArrayList<>();
            Row control = null;
            for (BsonDocument document : find(session, filter, limit + 2).sort(Sorts.ascending("_id"))
                    .limit(limit + 2).projection(READ_PROJECTION)) {
                Row row = row(document, maxAge);
                if (CONTROL_HASH.equals(row.hash())) {
                    control = row;
                } else {
                    rows.add(row);
                }
            }
            String next = null;
            if (rows.size() > limit) {
                rows = rows.subList(0, limit);
                next = rows.get(limit - 1).hash();
            }
            return new ScanPage(rows, control, next);
        });
    }

    // the filter of a scan's page (scan): the page's range of value documents, or the control document. Package-private
    // for the experiment explaining its plan
    Bson scanFilter(@Nullable String after, Duration maxAge) {
        Bson page = Filters.and(Filters.gt("_id", location.id(after == null ? FIRST_SCAN_BOUND : after)),
                Filters.lt("_id", location.id(LAST_SCAN_BOUND)), Filters.eq(FIELD_STATE, State.VALUE.name()),
                younger(maxAge), Filters.expr(NOT_PAST));
        return Filters.or(page, Filters.eq("_id", location.id(CONTROL_HASH)));
    }

    // the values counted from the index alone, nothing transferred, no document fetched: one aggregation reads the
    // server's time ($$NOW, on the schema marker, which every collection of the cache has) and the control document's
    // write time; the count is then a plain range of the maintenance index (discriminator, state, write time, hash)
    // above the later of the two bounds, every condition answered by the index, less the values past their own expiry
    // (the partial index of expiry times, few documents). With the conditions as $expr on $$NOW instead, every
    // document was fetched and evaluated: 1.0 to 1.5 s for 900,000 values (MongoScanExperimentTest). A write between
    // the two reads may or may not count; no marker (the collection dropped) counts nothing
    @Override
    public long countValues(Duration maxAge) {
        return run(Kind.READ, session -> {
            BsonDateTime now = null;
            long bound = Long.MIN_VALUE;
            for (BsonDocument document : collection.aggregate(session, List.of(
                    Aggregates.match(Filters.in("_id", List.of(new BsonString(MongoLocation.MARKER_ID),
                            location.id(CONTROL_HASH)))),
                    Aggregates.project(new BsonDocument("now", new BsonString(NOW))
                            .append(FIELD_WRITE_TIME, new BsonInt32(1)))))) {
                now = document.getDateTime("now");
                BsonValue id = document.get("_id");
                if (id != null && id.isDocument()) {
                    bound = Math.max(bound, document.getDateTime(FIELD_WRITE_TIME).getValue());
                }
            }
            if (now == null) {
                return 0L;
            }
            bound = Math.max(bound, now.getValue() - maxAge.toMillis());
            return collection.countDocuments(session, countedValues(bound))
                    - collection.countDocuments(session, Filters.and(countedValues(bound),
                    Filters.lte(FIELD_EXPIRE_TIME, now)));
        });
    }

    // the value documents written after the bound (milliseconds of the server's clock), reserved ones left out: every
    // condition on a field of the maintenance index. Package-private for the experiment explaining its plan
    Bson countedValues(long bound) {
        return Filters.and(Filters.eq(FIELD_DISCRIMINATOR, location.discriminator),
                Filters.eq(FIELD_STATE, State.VALUE.name()), Filters.gt(FIELD_WRITE_TIME, new BsonDateTime(bound)),
                Filters.gt(FIELD_HASH, FIRST_SCAN_BOUND));
    }

    @Override
    public VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
        return run(Kind.READ, session -> {
            List<BsonValue> ids = ids(hashes);
            Map<String, Long> versions = new LinkedHashMap<>();
            Map<String, Duration> ages = new LinkedHashMap<>();
            for (BsonDocument document : find(session, Filters.and(Filters.in("_id", ids),
                            Filters.eq(FIELD_STATE, State.VALUE.name()), younger(maxAge), Filters.expr(NOT_PAST)),
                            ids.size())
                    .projection(VERSION_PROJECTION)) {
                String hash = document.getDocument("_id").getString("h").getValue();
                versions.put(hash, document.getInt64(FIELD_VERSION).getValue());
                ages.put(hash, age(document));
            }
            return new VersionsResult(versions, ages);
        });
    }

    // writes

    // the silent renewal (Store#touch): the server's time read once ($$NOW, from the marker document, as the count reads
    // it), then an unordered bulk write of classic updates, no upsert, the condition in each filter (the version, a
    // value, not past its expiry time), $max moving the expiry time to the later of its own and that time plus the
    // duration. Not an update pipeline: MongoDB before 5.0 logs a pipeline's update as the whole document, which the
    // change stream then reports as more than the expiry time, so the watchers would take a renewal for a write (found
    // on MongoDB 4.4.0). A classic $max is logged as an update of the expiry time alone, which the change stream's
    // pipeline passes over (MongoWatcher), and one finding the time later already writes nothing. A document without an
    // expiry time (never expiring on its own) is matched by a model of its own that changes nothing ($max of the
    // version to itself), so that it counts as applied without getting one. The count is of the documents matched, a
    // bulk result's counts being all a touch needs. Milliseconds, as BSON dates count: the duration rounded up
    @Override
    public int touch(Collection<Touch> touches) {
        if (touches.isEmpty()) {
            return 0;
        }
        return run(Kind.WRITE, session -> {
            BsonDateTime now = null;
            for (BsonDocument document : collection.aggregate(session, List.of(
                    Aggregates.match(Filters.eq("_id", new BsonString(MongoLocation.MARKER_ID))),
                    Aggregates.project(new BsonDocument("now", new BsonString(NOW)))))) {
                now = document.getDateTime("now");
            }
            if (now == null) {
                throw new StoreException("The schema marker of " + collection.getNamespace() + " is missing, so the "
                        + "store's time cannot be read", null, false, false);
            }
            List<UpdateOneModel<BsonDocument>> models = new ArrayList<>();
            for (Touch touch : touches) {
                Bson current = Filters.and(Filters.eq("_id", location.id(touch.hash())),
                        Filters.eq(FIELD_VERSION, touch.version()), Filters.eq(FIELD_STATE, State.VALUE.name()));
                long millis = touch.expiresAfter().toMillis()
                        + (touch.expiresAfter().toNanos() % 1_000_000 == 0 ? 0 : 1);
                long until = millis > Long.MAX_VALUE - now.getValue() ? Long.MAX_VALUE : now.getValue() + millis;
                models.add(new UpdateOneModel<>(Filters.and(current, Filters.type(FIELD_EXPIRE_TIME,
                        BsonType.DATE_TIME), Filters.gt(FIELD_EXPIRE_TIME, now)),
                        Updates.max(FIELD_EXPIRE_TIME, new BsonDateTime(until))));
                models.add(new UpdateOneModel<>(Filters.and(current, Filters.exists(FIELD_EXPIRE_TIME, false)),
                        Updates.max(FIELD_VERSION, touch.version())));
            }
            return collection.bulkWrite(session, models, new BulkWriteOptions().ordered(false)).getMatchedCount();
        });
    }

    // a single write assigning, a batch one updateOne per key, in the order of the hashes, so that concurrent batches
    // meet in the same order
    @Override
    public WriteResult write(Collection<Write> writes) {
        Map<String, Write> byHash = new TreeMap<>();
        writes.forEach(write -> byHash.put(write.hash(), write));
        List<Write> sorted = new ArrayList<>(byHash.values());
        if (sorted.isEmpty()) {
            return WriteResult.allApplied();
        }
        if (sorted.size() == 1) {
            return run(Kind.WRITE, session -> writeOne(session, sorted.get(0)));
        }
        // in chunks, each a call of its own within the operation timeout: one bulk write of a large batch outlasted it
        // where a majority acknowledges every write (25,000 upserts on a three-node replica set, nightly 2026-12-10),
        // and failed with its outcome unknown. A batch applies write by write anyway (unordered), so chunks change no
        // meaning; a chunk failing after earlier ones applied fails the whole write as applied in part
        Set<String> refused = new LinkedHashSet<>();
        for (int from = 0; from < sorted.size(); from += CHUNK) {
            List<Write> chunk = sorted.subList(from, Math.min(sorted.size(), from + CHUNK));
            try {
                refused.addAll(run(Kind.BATCH, session -> {
                    // here, so that a value it cannot write fails the chunk as any other failure does
                    List<UpdateOneModel<BsonDocument>> models = new ArrayList<>(chunk.size());
                    chunk.forEach(write -> models.add(model(write)));
                    return conflicts(chunk, bulkWrite(session, chunk, models));
                }));
            } catch (StoreException e) {
                throw from > 0 ? e.afterPartlyApplied() : e;
            }
        }
        return WriteResult.refused(refused);
    }

    /**
     * One write, assigning its version under the document's lock and returning it, or refused where its condition
     * did not hold: the largest of one above the stored version, the server's time in the core's format (the floor, so
     * that a document created anew, its tombstone deleted, starts above every version the server issued while its
     * clock went forward) and the proposal, bounded to a minute ahead of that time. Its filter is its condition:
     * <ul>
     *     <li>advancing: the id alone, so it always applies; an insert losing the race to create the document fails on
     *     the duplicate key, and the write is made again, now that the document exists (MongoDB 5.0 and later retry
     *     such an insert themselves, 4.4 does not: an advance losing the race was refused, found 2026-12-18 by the
     *     store contract's racing creations);</li>
     *     <li>on "missing": the id and a missing version; an existing document makes the insert fail on the duplicate
     *     key, the conflict;</li>
     *     <li>on a version: the id and that version, without an upsert, so that a document with another one, or none
     *     (pruned since it was read), is not written at all, the conflict.</li>
     * </ul>
     */
    private WriteResult writeOne(ClientSession session, Write write) {
        return writeOne(session, write, new BsonString(NOW));
    }

    // the write time an expression: the server's $$NOW, or the control row's backdated one (writeControl)
    private WriteResult writeOne(ClientSession session, Write write, BsonValue writeTime) {
        boolean onVersion = !write.isAdvance() && !write.expectsMissing();
        Bson filter = filter(write);
        BsonValue version = assigned(write.version());
        List<Bson> pipeline = write.isTombstone() ? tombstonePipeline(version)
                : valuePipeline(write, version, false, writeTime);
        for (int attempt = 1; ; attempt++) {
            try {
                BsonDocument written = collection.findOneAndUpdate(session, filter, pipeline,
                        new FindOneAndUpdateOptions().upsert(!onVersion).returnDocument(ReturnDocument.AFTER)
                                .projection(Projections.include(FIELD_VERSION)));
                return result(write, written);
            } catch (MongoCommandException | MongoWriteException e) {
                if (!isDuplicateKey(e)) {
                    throw e;
                }
                if (!write.isAdvance()) {
                    return WriteResult.refused(Set.of(write.hash())); // on "missing": the document exists
                }
                // an advance that lost the race to insert the document: made again, now that it exists; again and
                // again only where the document is deleted in between each time (pruned), never in practice
                if (attempt == RACED_ATTEMPTS) {
                    throw new StoreException("Writing to " + location + " lost the race to create the document "
                            + RACED_ATTEMPTS + " times, nothing written", e, false, true);
                }
            }
        }
    }

    // a single write's filter: the id, and for a conditional write its condition (writeOne)
    private Bson filter(Write write) {
        Bson id = Filters.eq("_id", location.id(write.hash()));
        if (write.isAdvance()) {
            return id;
        }
        return Filters.and(id, write.expectsMissing() ? Filters.exists(FIELD_VERSION, false)
                : Filters.eq(FIELD_VERSION, write.expected()));
    }

    // a single write's result from the document it left, none where its condition missed (writeOne)
    private static WriteResult result(Write write, @Nullable BsonDocument written) {
        if (written == null) {
            return WriteResult.refused(Set.of(write.hash()));
        }
        long applied = written.getInt64(FIELD_VERSION).getValue();
        return applied == write.version() ? WriteResult.allApplied()
                : new WriteResult(Set.of(), Map.of(write.hash(), applied));
    }

    // a single write's duplicate key, reported by the command or as its write error, as the driver chooses
    private static boolean isDuplicateKey(MongoException e) {
        return isDuplicateKey(e instanceof MongoWriteException written ? written.getError().getCode() : e.getCode());
    }

    // the control row backdated (Store#writeControl): a single write as any, its write time the last millisecond (a
    // BSON date) before the given time, and never earlier than the document's ($max ignores a missing field), decided
    // under the document's lock, so that the cut-off only moves forward
    @Override
    public WriteResult writeControl(Write control, Instant before) {
        if (!CONTROL_HASH.equals(control.hash()) || !control.isAdvance() || control.isTombstone()) {
            throw new IllegalArgumentException("control must be an advancing value write of the control row");
        }
        BsonDateTime cutoff = new BsonDateTime(before.minusNanos(1).truncatedTo(ChronoUnit.MILLIS).toEpochMilli());
        BsonDocument writeTime = new BsonDocument("$max", new BsonArray(List.of(
                new BsonString("$" + FIELD_WRITE_TIME), literal(cutoff))));
        return run(Kind.WRITE, session -> writeOne(session, control, writeTime));
    }

    // the server's $$NOW, as every write time is set, read on the primary by a write to the store's start document
    // (seedClusterTime), which announces nothing
    @Override
    public Instant time() {
        return run(Kind.WRITE, session -> {
            BsonDocument marked = collection.findOneAndUpdate(session, Filters.eq("_id", location.startId),
                    List.of(new BsonDocument("$set", new BsonDocument(FIELD_MARKED, new BsonString(NOW)))),
                    new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER)
                            .projection(Projections.include(FIELD_MARKED)));
            return Instant.ofEpochMilli(requireNonNull(marked).getDateTime(FIELD_MARKED).getValue());
        });
    }

    // max(stored + 1, floor, min(proposed, floor + bound)), the floor the server's time in the core's format. The
    // expressions are BSON documents (maps to the IDE), complete as constructed
    @SuppressWarnings("MismatchedQueryAndUpdateOfCollection")
    private static BsonDocument assigned(long proposed) {
        BsonDocument floor = new BsonDocument("$multiply", new BsonArray(List.of(
                new BsonDocument(SUBTRACT, new BsonArray(List.of(
                        new BsonDocument("$toLong", new BsonString(NOW)), new BsonInt64(CORE_EPOCH_MILLIS)))),
                new BsonInt64(CORE_TIME_FACTOR))));
        BsonDocument above = new BsonDocument("$add", new BsonArray(List.of(
                new BsonDocument("$ifNull", new BsonArray(List.of(new BsonString("$" + FIELD_VERSION),
                        new BsonInt64(0)))), new BsonInt64(1))));
        BsonDocument bounded = new BsonDocument("$min", new BsonArray(List.of(literal(new BsonInt64(proposed)),
                new BsonDocument("$add", new BsonArray(List.of(floor,
                        new BsonInt64(PROPOSAL_AHEAD_MILLIS * CORE_TIME_FACTOR)))))));
        return new BsonDocument("$max", new BsonArray(List.of(above, floor, bounded)));
    }

    // what one bulk write reports per write: the indexes of those that failed on the duplicate key (a document already
    // there: a conflict for a write on "missing" or on a version), and of those that upserted (no document there: for a
    // write on a version, a conflict, written as a tombstone by its pipeline)
    private record Outcome(Set<Integer> duplicates, Set<Integer> upserted) {
    }

    /**
     * Every write of a batch in one round trip: one unordered bulk write of single-document upserts, whose outcome
     * MongoDB reports per write by its index, so that no conflict needs a read (VISION.md, build plan, step 5):
     * <ul>
     *     <li>advancing: an upsert filtered on the id and a smaller version; a document of a larger or equal one makes
     *     the insert fail on the duplicate key, the refusal (the version only grows). So does an insert losing the
     *     race to create the document, whatever the winner's version, which no server retries (the filter is more
     *     than the id's equality): those advances are written again, now that the document exists, until a duplicate
     *     key means a larger or equal version (found 2026-12-18 by the store contract's racing creations);</li>
     *     <li>on "missing": an upsert filtered on the id and a missing version; an existing document has a version, so
     *     the filter misses it and the insert fails on the duplicate key, the conflict;</li>
     *     <li>on a version: an upsert filtered on the id and that version; a document with another one makes the
     *     insert fail on the duplicate key, the conflict; no document at all (pruned since it was read) makes it
     *     insert, reported as an upsert: a conflict too, and the pipeline, finding none of a stored document's fields,
     *     writes it as a tombstone, so that no value from a failed condition is ever visible.</li>
     * </ul>
     * Unordered, so that one key's conflict does not stop the others; a failure other than a conflict leaves the
     * batch's outcome unknown if another write of it applied.
     */
    private Outcome bulkWrite(ClientSession session, List<Write> sorted, List<UpdateOneModel<BsonDocument>> models) {
        Outcome outcome = bulkWriteOnce(session, sorted, models);
        for (int attempt = 1; attempt < RACED_ATTEMPTS; attempt++) {
            List<Integer> raced = outcome.duplicates().stream().filter(index -> sorted.get(index).isAdvance())
                    .sorted().toList();
            if (raced.isEmpty()) {
                return outcome;
            }
            Outcome again;
            try {
                again = bulkWriteOnce(session, raced.stream().map(sorted::get).toList(),
                        raced.stream().map(models::get).toList());
            } catch (MongoException | BSONException e) {
                // the writes not raced applied, or conflicted, in the first round
                StoreException failure = classified(Kind.BATCH, e);
                throw raced.size() < sorted.size() ? failure.afterPartlyApplied() : failure;
            }
            outcome = merged(outcome, raced, again);
        }
        // a duplicate key of the last round: a document of a larger or equal version, or one deleted and created
        // again between each round (pruned), never in practice
        return outcome;
    }

    // a round's outcome over the writes raced, by their indexes in it, merged into the batch's (bulkWrite)
    private static Outcome merged(Outcome outcome, List<Integer> raced, Outcome again) {
        Set<Integer> duplicates = new HashSet<>(outcome.duplicates());
        Set<Integer> upserted = new HashSet<>(outcome.upserted());
        raced.forEach(duplicates::remove);
        for (int index = 0; index < raced.size(); index++) {
            if (again.duplicates().contains(index)) {
                duplicates.add(raced.get(index));
            }
            if (again.upserted().contains(index)) {
                upserted.add(raced.get(index));
            }
        }
        return new Outcome(duplicates, upserted);
    }

    // one bulk write, its duplicate keys reported, whatever their cause (bulkWrite)
    private Outcome bulkWriteOnce(ClientSession session, List<Write> sorted,
                                  List<UpdateOneModel<BsonDocument>> models) {
        try {
            BulkWriteResult result = collection.bulkWrite(session, models, new BulkWriteOptions().ordered(false));
            return new Outcome(Set.of(), upserted(result));
        } catch (MongoBulkWriteException e) {
            Set<Integer> duplicates = new HashSet<>();
            List<BulkWriteError> failures = new ArrayList<>();
            for (BulkWriteError error : e.getWriteErrors()) {
                if (isDuplicateKey(error.getCode())) {
                    duplicates.add(error.getIndex());
                } else {
                    failures.add(error);
                }
            }
            BulkWriteResult result = e.getWriteResult();
            boolean applied = result.getMatchedCount() > 0 || !result.getUpserts().isEmpty()
                    || duplicates.size() < sorted.size() - failures.size();
            if (e.getWriteConcernError() != null) {
                // applied on the primary, not confirmed by the majority: the outcome of every write unknown
                throw new StoreException("Writing to " + location + " was not confirmed, the outcome unknown: "
                        + e.getMessage(), e, true, true);
            }
            if (!failures.isEmpty()) {
                StoreException failure = failure(String.valueOf(location), e, failures);
                throw applied ? failure.afterPartlyApplied() : failure;
            }
            return new Outcome(duplicates, upserted(result));
        }
    }

    // every duplicate key is a conflict or a refusal (above); any other failure of a write is the store's: a refusal,
    // unless every one failed as the primary stepped down or the server shut down, which is the store not answering
    // for a moment, retried. Taken for a refusal, a failover's writes failed at once, unretried, and the guard saw no
    // outage (the fresh audit, 2026-12-23)
    static StoreException failure(String location, MongoBulkWriteException e, List<BulkWriteError> failures) {
        String message = "Writing to " + location + FAILED + e.getMessage();
        if (isStepDown(failures)) {
            return new StoreException(message, e, false, true);
        }
        return StoreException.refusal(message, e, false, false);
    }

    private static boolean isStepDown(List<BulkWriteError> failures) {
        return !failures.isEmpty() && failures.stream().allMatch(error -> NOT_PRIMARY.contains(error.getCode()));
    }

    private static Set<Integer> upserted(BulkWriteResult result) {
        Set<Integer> upserted = new HashSet<>();
        result.getUpserts().forEach(upsert -> upserted.add(upsert.getIndex()));
        return upserted;
    }

    private static Set<String> conflicts(List<Write> sorted, Outcome outcome) {
        Set<String> conflicting = new LinkedHashSet<>();
        for (int index = 0; index < sorted.size(); index++) {
            Write write = sorted.get(index);
            boolean versioned = !write.isAdvance() && !write.expectsMissing();
            if (outcome.duplicates().contains(index) || (versioned && outcome.upserted().contains(index))) {
                conflicting.add(write.hash());
            }
        }
        return conflicting;
    }

    private static boolean isDuplicateKey(int code) {
        return code == DUPLICATE_KEY || ErrorCategory.fromErrorCode(code) == ErrorCategory.DUPLICATE_KEY;
    }

    // the upsert of one write, its filter by its condition (see bulkWrite)
    private UpdateOneModel<BsonDocument> model(Write write) {
        Bson id = Filters.eq("_id", location.id(write.hash()));
        BsonValue proposed = literal(new BsonInt64(write.version()));
        Bson filter;
        List<Bson> pipeline;
        if (write.isAdvance()) {
            filter = Filters.and(id, Filters.lt(FIELD_VERSION, write.version()));
            pipeline = write.isTombstone() ? tombstonePipeline(proposed) : valuePipeline(write, proposed, false);
        } else if (write.expectsMissing()) {
            filter = Filters.and(id, Filters.exists(FIELD_VERSION, false));
            pipeline = write.isTombstone() ? tombstonePipeline(proposed) : valuePipeline(write, proposed, false);
        } else {
            filter = Filters.and(id, Filters.eq(FIELD_VERSION, write.expected()));
            pipeline = write.isTombstone() ? tombstonePipeline(proposed) : valuePipeline(write, proposed, true);
        }
        return new UpdateOneModel<>(filter, pipeline, new UpdateOptions().upsert(true));
    }

    // maintenance's view of the cache for expiry and size pruning: its own rows, no reserved ones, and none the
    // control row hides (written at or before it, by its write time read first): those are pruneTombstones' to delete
    private Bson maintained(ClientSession session) {
        Bson own = Filters.and(Filters.eq(FIELD_DISCRIMINATOR, location.discriminator), Filters.exists(FIELD_HASH),
                Filters.not(Filters.regex(FIELD_HASH, "^#")));
        BsonDateTime control = controlTime(session);
        return control == null ? own : Filters.and(own, Filters.gt(FIELD_WRITE_TIME, control));
    }

    // the write time of the control row, null if there is none
    private @Nullable BsonDateTime controlTime(ClientSession session) {
        BsonDocument control = find(session, Filters.eq("_id", location.id(Store.CONTROL_HASH)), 1)
                .projection(Projections.include(FIELD_WRITE_TIME)).first();
        BsonValue time = control == null ? null : control.get(FIELD_WRITE_TIME);
        return time != null && time.isDateTime() ? time.asDateTime() : null;
    }

    // maintenance: idempotent on several instances at once

    // each expiry assigned as a single write is (assigned), the given version the proposal: a document written at a
    // larger one than it (by the server's floor, a clock ahead of the maintaining instance) is expired all the same
    // instead of waiting for that instance's clock. At most the limit: their ids found first, then updated under the
    // same filter, so that a document written meanwhile is left as it is; in chunks, as a million ids in one filter
    // exceed the 16 MB of a command (measured), each by the ids' index: the planner took the maintenance index for the
    // filter's other conditions and read every due document per chunk (a million in 565 s instead of 13)
    // First the documents past their own expiry time, by its partial index, then, within what is left of the limit,
    // those at least as old as the maximum age
    @Override
    public int expire(Duration maxAge, long version, int limit) {
        return run(Kind.WRITE, session -> {
            Bson pastOwn = Filters.and(maintained(session), Filters.type(FIELD_EXPIRE_TIME, BsonType.DATE_TIME),
                    Filters.eq(FIELD_STATE, State.VALUE.name()),
                    Filters.expr(new Document("$lte", List.of(EXPIRE_TIME, NOW))));
            int own = expire(session, pastOwn, version, limit);
            if (own >= limit) {
                return own;
            }
            Bson aged = Filters.and(maintained(session), Filters.eq(FIELD_STATE, State.VALUE.name()),
                    Filters.expr(new Document("$lte", List.of(WRITE_TIME,
                            new Document(SUBTRACT, List.of(NOW, maxAge.toMillis()))))));
            return own + expire(session, aged, version, limit - own);
        });
    }

    private int expire(ClientSession session, Bson due, long version, int limit) {
        List<BsonValue> ids = new ArrayList<>();
        find(session, due).limit(limit).projection(Projections.include("_id"))
                .forEach(document -> ids.add(document.get("_id")));
        List<Bson> expiry = List.of(
                new BsonDocument("$set", new BsonDocument(FIELD_STATE, new BsonString(State.EXPIRED.name()))
                        .append(FIELD_VERSION, assigned(version))
                        .append(FIELD_WRITE_TIME, new BsonString(NOW))),
                new BsonDocument("$unset", new BsonArray(List.of(new BsonString(FIELD_VALUE),
                        new BsonString(FIELD_EXPIRE_TIME)))));
        int expired = 0;
        for (int from = 0; from < ids.size(); from += CHUNK) {
            expired += (int) collection.updateMany(session, Filters.and(Filters.in("_id",
                    ids.subList(from, Math.min(ids.size(), from + CHUNK))), due), expiry, BY_ID).getModifiedCount();
        }
        return expired;
    }

    // keeps the newest maxSize values (ties by hash, the highest kept: the maintenance index read backwards); the
    // documents beyond that rank are the same for every instance pruning at once, so overlapping runs never prune more;
    // of those, the ones younger than the minimum age stay (by the server's clock: the age projected with them); a
    // document rewritten since it was found is kept. At most the limit, the oldest first: the boundary (the newest
    // document beyond the rank) by reading the index backwards as far as the rank, then the batch from its old end.
    // Every sort is the index's own order: a tie broken the other way, or a sort the index does not have, made MongoDB
    // sort all the cache's values in memory for every batch (a million in 194 s, the longest batch 3.9 s, against 44 s
    // in one call)
    @Override
    public int pruneToSize(long maxSize, Duration minAge, int limit) {
        return run(Kind.WRITE, session -> {
            Bson values = Filters.and(maintained(session), Filters.eq(FIELD_STATE, State.VALUE.name()));
            BsonDocument boundary = find(session, values)
                    .sort(Sorts.descending(FIELD_WRITE_TIME, FIELD_HASH))
                    .skip((int) Math.min(Integer.MAX_VALUE, maxSize)).limit(1)
                    .projection(Projections.include(FIELD_WRITE_TIME)).first();
            if (boundary == null) {
                return 0;
            }
            BsonValue time = boundary.get(FIELD_WRITE_TIME);
            String hash = boundary.getDocument("_id").getString("h").getValue();
            Bson beyond = Filters.or(Filters.lt(FIELD_WRITE_TIME, time),
                    Filters.and(Filters.eq(FIELD_WRITE_TIME, time), Filters.lte(FIELD_HASH, hash)));
            return deleteUnchanged(session, find(session, Filters.and(values, beyond))
                            .sort(Sorts.ascending(FIELD_WRITE_TIME, FIELD_HASH))
                            .projection(VERSION_PROJECTION),
                    document -> age(document).compareTo(minAge) >= 0, limit);
        });
    }

    // found first, then deleted: MongoDB before 5.0 refuses $$NOW in the filter of a delete (error 51144); with the
    // rows written at or before the control row (any state), never a reserved one; at most the limit
    @Override
    public int pruneTombstones(Duration retention, int limit) {
        return run(Kind.WRITE, session -> {
            BsonDateTime control = controlTime(session);
            Bson old = Filters.and(Filters.in(FIELD_STATE, State.TOMBSTONE.name(), State.EXPIRED.name()),
                    Filters.expr(new Document("$lte", List.of(WRITE_TIME,
                            new Document(SUBTRACT, List.of(NOW, retention.toMillis()))))));
            Bson doomed = control == null ? old : Filters.or(old, Filters.lte(FIELD_WRITE_TIME, control));
            return deleteUnchanged(session, find(session, Filters.and(
                    Filters.eq(FIELD_DISCRIMINATOR, location.discriminator), Filters.exists(FIELD_HASH),
                    Filters.not(Filters.regex(FIELD_HASH, "^#")), doomed)).limit(limit));
        });
    }

    // deletes the documents found, each only if not rewritten since (its version unchanged), in chunks
    private int deleteUnchanged(ClientSession session, FindIterable<BsonDocument> found) {
        return deleteUnchanged(session, found.projection(Projections.include(FIELD_VERSION)), document -> true,
                Integer.MAX_VALUE);
    }

    // the same for the documents found that the condition accepts (found with their version), at most the limit
    private int deleteUnchanged(ClientSession session, FindIterable<BsonDocument> found,
                                Predicate<BsonDocument> accepted, int limit) {
        List<Bson> doomed = new ArrayList<>();
        try (MongoCursor<BsonDocument> cursor = found.iterator()) {
            while (doomed.size() < limit && cursor.hasNext()) {
                BsonDocument document = cursor.next();
                if (accepted.test(document)) {
                    doomed.add(Filters.and(Filters.eq("_id", document.get("_id")),
                            Filters.eq(FIELD_VERSION, document.getInt64(FIELD_VERSION).getValue())));
                }
            }
        }
        int deleted = 0;
        for (int from = 0; from < doomed.size(); from += CHUNK) {
            deleted += (int) collection.deleteMany(session, Filters.or(doomed.subList(from,
                    Math.min(doomed.size(), from + CHUNK)))).getDeletedCount();
        }
        return deleted;
    }

    @Override
    public ChangeSubscription subscribe(ChangeListener listener) {
        return MongoWatcher.subscribe(client, location, listener, clusterTime);
    }

    @Override
    public void close() {
        // the client is the user's; subscriptions are closed by their owner
    }

    // operations

    // one attempt, in a causally consistent session; the failure classified for the core, which retries (VISION.md,
    // "Write retries"). The driver retries single-document writes and reads once itself
    private <T> T run(Kind kind, Function<ClientSession, T> work) {
        try (ClientSession session = client.startSession(CAUSAL)) {
            BsonTimestamp latest = clusterTime.get();
            if (latest != null) {
                session.advanceOperationTime(latest);
            }
            T result = work.apply(session);
            clusterTime.advance(session.getOperationTime());
            return result;
        } catch (RuntimeException e) {
            throw classified(kind, e);
        }
    }

    // a failed attempt, as the core is told
    private StoreException classified(Kind kind, RuntimeException failure) {
        boolean write = kind != Kind.READ;
        String accessing = "Accessing " + location;
        if (failure instanceof StoreException e) {
            return e;
        }
        if (failure instanceof MongoTimeoutException e) {
            // waited its whole time already (for a server, a pooled connection, or the answer): another attempt
            // would most likely wait as long again. A write may have been applied if the answer was waited for, which
            // the driver's timeout does not tell apart from waiting for a server (measured), so it is unknown
            return new StoreException(accessing + " got no answer in time" + (write
                    ? ", the outcome unknown" : "") + ": " + e.getMessage(), e, write, false);
        }
        if (failure instanceof MongoException e) {
            boolean unknown = write && (mayHaveCommitted(e) || (kind == Kind.BATCH && mayBePartlyApplied(e)));
            String message = accessing + " failed" + (unknown ? ", the outcome unknown" : "") + ": "
                    + e.getMessage();
            return refusedAlone(e) ? StoreException.refusal(message, e, unknown, isTransient(e))
                    : new StoreException(message, e, unknown, isTransient(e));
        }
        if (failure instanceof BSONException) {
            // a document this store cannot read (written by hand or by another program), or one the driver does not
            // send, larger than the server takes: that document alone. Of a batch the driver split by its size, the
            // parts before it have applied
            return StoreException.refusal(accessing + FAILED + failure, failure,
                    kind == Kind.BATCH, false);
        }
        // the driver failing unexpectedly: a store failure, not one of the caller's own, whatever became of a write
        return new StoreException(accessing + FAILED + failure, failure, write, false);
    }

    static boolean isTransient(MongoException e) {
        return e instanceof MongoSocketException
                || e instanceof MongoNotPrimaryException || e instanceof MongoNodeIsRecoveringException
                || e instanceof MongoWriteConcernException || e instanceof MongoExecutionTimeoutException
                || e instanceof MongoConnectionPoolClearedException || e.hasErrorLabel("RetryableWriteError")
                || e.hasErrorLabel("TransientTransactionError") || isSteppedDown(e);
    }

    // a write killed as the primary stepped down or the server shut down, which the driver reports as a plain write
    // error, not as one of its exceptions for that: MongoDB 4 and 5 step down a primary that lost its majority and kill
    // the operations running on it. For every write, not the batches alone (the review, 2026-12-24: the first write of
    // a cache built then, the cluster time's, failed the build as a store that cannot be used)
    private static boolean isSteppedDown(MongoException e) {
        return NOT_PRIMARY.contains(e.getCode())
                || (e instanceof MongoBulkWriteException bulk && isStepDown(bulk.getWriteErrors()));
    }

    // refused for what this call carries, or for room only writes need: a document too large (10334, 17419; the
    // driver's own check is a BSONException, see run), one the user's validation rejects (121), a write conflict (112), the disk full (14031).
    // Every other error may meet every call
    private static boolean refusedAlone(MongoException e) {
        return REFUSED_ALONE.contains(e.getCode());
    }

    // sent, and broken or interrupted before the answer: the write may have committed (a timeout is decided before, in
    // run)
    private static boolean mayHaveCommitted(MongoException e) {
        return (e instanceof MongoSocketException && !(e instanceof MongoSocketOpenException))
                || e instanceof MongoWriteConcernException || e instanceof MongoInterruptedException;
    }

    // a batch the server gave up on: what it had applied by then stays, and a batch larger than one message may fail in
    // a later one. A single write given up on is rolled back, and one applied but not confirmed is a write concern's
    // error, so only a batch is in doubt (2026-12-11). The label says that nothing of it was applied
    private static boolean mayBePartlyApplied(MongoException e) {
        return (e instanceof MongoNotPrimaryException || e instanceof MongoNodeIsRecoveringException
                || e instanceof MongoExecutionTimeoutException || isSteppedDown(e)) && !e.hasErrorLabel("NoWritesPerformed");
    }

    // a client timeout (CSOT) bounds every batch of a read, not the read as a whole: it is there to notice a store that
    // does not answer, not to limit how much a read returns (pruning reads every value beyond the maximum size)
    private FindIterable<BsonDocument> find(ClientSession session, Bson filter) {
        FindIterable<BsonDocument> find = collection.find(session, filter);
        return collection.getTimeout(TimeUnit.MILLISECONDS) == null ? find : find.timeoutMode(TimeoutMode.ITERATION);
    }

    // by key: at most one document per id, all in the first batch. One more than can match, so that the server sees
    // the cursor exhausted: the default first batch of 101 documents made a read of 100 keys and the control document
    // ask for a second, empty batch (about 300 µs, measured by MongoLogicalInvalidateAllExperimentTest)
    private FindIterable<BsonDocument> find(ClientSession session, Bson filter, int ids) {
        return find(session, filter).batchSize(ids + 1);
    }

    // documents

    // onVersion: a write on a version, which upserts where no document is (pruned since it was read): there, with no
    // write time yet (only the filter's fields), it writes a tombstone instead, the write being a conflict
    private List<Bson> valuePipeline(Write write, BsonValue version, boolean onVersion) {
        return valuePipeline(write, version, onVersion, new BsonString(NOW));
    }

    // the expressions are BSON documents (maps to the IDE), complete as constructed
    private List<Bson> valuePipeline(Write write, BsonValue version, boolean onVersion, BsonValue writeTime) {
        BsonValue value = literal(MongoLocation.toBson(requireNonNull(write.value()), location.valueFormat));
        BsonValue state = new BsonString(State.VALUE.name());
        BsonValue expireTime = expireTime(write);
        if (onVersion) {
            BsonDocument isNew = new BsonDocument("$eq", new BsonArray(List.of(
                    new BsonDocument("$type", new BsonString(WRITE_TIME)), new BsonString("missing"))));
            value = new BsonDocument(COND, new BsonArray(List.of(isNew, REMOVE, value)));
            state = new BsonDocument(COND, new BsonArray(List.of(isNew,
                    new BsonString(State.TOMBSTONE.name()), state)));
            expireTime = new BsonDocument(COND, new BsonArray(List.of(isNew, REMOVE, expireTime)));
        }
        return List.of(new BsonDocument("$set", new BsonDocument()
                .append("key", literal(MongoLocation.toBson(requireNonNull(write.key()), location.keyFormat)))
                .append(FIELD_VALUE, value)
                .append(FIELD_STATE, state)
                .append(FIELD_VERSION, version)
                .append(FIELD_WRITE_TIME, writeTime)
                .append(FIELD_EXPIRE_TIME, expireTime)));
    }

    // the value's own expiry time (Write#expiresAfter): $$NOW plus its maximum age, removed without one
    private static BsonValue expireTime(Write write) {
        Duration expiresAfter = write.expiresAfter();
        return expiresAfter == null ? REMOVE : fromNow(expiresAfter);
    }

    // $$NOW plus a duration, in the milliseconds of a BSON date
    private static BsonDocument fromNow(Duration duration) {
        return new BsonDocument("$add", new BsonArray(List.of(new BsonString(NOW),
                new BsonInt64(duration.toMillis()))));
    }

    // keeps the document's key; a new tombstone has none. The version a literal or an expression (writeOne)
    private static List<Bson> tombstonePipeline(BsonValue version) {
        return List.of(new BsonDocument("$set", new BsonDocument()
                        .append(FIELD_STATE, new BsonString(State.TOMBSTONE.name()))
                        .append(FIELD_VERSION, version)
                        .append(FIELD_WRITE_TIME, new BsonString(NOW))),
                new BsonDocument("$unset", new BsonArray(List.of(new BsonString(FIELD_VALUE),
                        new BsonString(FIELD_EXPIRE_TIME)))));
    }

    // a value as it is, never a field path or an operator
    private static BsonDocument literal(BsonValue value) {
        return new BsonDocument("$literal", value);
    }

    // the fields as they are and the server's time, one $$NOW per query: age, expiry and whether a value is still
    // served are computed from them here (row), not in the server. A projection computing them there cost a third of
    // the server's reads on MongoDB 8 and 9 (17,800 reads/s without it, 12,100 with it, 14,500 with $$NOW alone on 8
    // threads; 8 to 16 % on 4 to 7: MongoReadPathExperimentTest, 2026-12-08). The price: a value past its age or
    // expiry, not deleted yet, is transferred and dropped here
    private static final BsonDocument READ_PROJECTION = new BsonDocument("key", new BsonInt64(1))
            .append(FIELD_VALUE, new BsonInt64(1)).append(FIELD_STATE, new BsonInt64(1))
            .append(FIELD_VERSION, new BsonInt64(1)).append(FIELD_WRITE_TIME, new BsonInt64(1))
            .append(FIELD_EXPIRE_TIME, new BsonInt64(1)).append(FIELD_NOW, new BsonString(NOW));
    private static final BsonDocument VERSION_PROJECTION = new BsonDocument(FIELD_VERSION, new BsonInt64(1))
            .append(FIELD_WRITE_TIME, new BsonInt64(1)).append(FIELD_NOW, new BsonString(NOW));

    // how long ago the document was written by the query's $$NOW; zero without a write time (a document upserted by
    // a conditional write that found none, whose value row() then reads as expired). Negative for a document written
    // after the query's $$NOW (the query reads document by document), as it is, so that the ages of one query still
    // compare like the write times (Store#read)
    private static Duration age(BsonDocument document) {
        BsonValue writeTime = document.get(FIELD_WRITE_TIME);
        return writeTime != null && writeTime.isDateTime()
                ? Duration.ofMillis(now(document) - writeTime.asDateTime().getValue()) : Duration.ZERO;
    }

    private static long now(BsonDocument document) {
        return document.getDateTime(FIELD_NOW).getValue();
    }

    // a value served by the query's $$NOW: younger than the maximum age (a write time after $$NOW less it, as the
    // filters' younger), and not past an expiry time of its own (as NOT_PAST); without a write time, never
    private static boolean served(BsonDocument document, Duration maxAge) {
        BsonValue writeTime = document.get(FIELD_WRITE_TIME);
        BsonValue expireTime = document.get(FIELD_EXPIRE_TIME);
        long now = now(document);
        return writeTime != null && writeTime.isDateTime()
                && writeTime.asDateTime().getValue() > now - maxAge.toMillis()
                && (expireTime == null || expireTime.isNull()
                || (expireTime.isDateTime() && expireTime.asDateTime().getValue() > now));
    }

    // a value's own lifetime from its write (Write#expiresAfter), or null without an expiry time. At most
    // Write.MAX_EXPIRY: a touch counts its duration from its own time, later than the write's, so that the difference
    // may lie past it (as in the other adapters)
    private static @Nullable Duration expiresAfter(BsonDocument document) {
        BsonValue writeTime = document.get(FIELD_WRITE_TIME);
        BsonValue expireTime = document.get(FIELD_EXPIRE_TIME);
        if (writeTime == null || !writeTime.isDateTime() || expireTime == null || !expireTime.isDateTime()) {
            return null;
        }
        Duration own = Duration.ofMillis(expireTime.asDateTime().getValue() - writeTime.asDateTime().getValue());
        return own.compareTo(Write.MAX_EXPIRY) > 0 ? Write.MAX_EXPIRY : own;
    }

    private static Bson younger(Duration maxAge) {
        return Filters.expr(new Document("$gt", List.of(WRITE_TIME,
                new Document(SUBTRACT, List.of(NOW, maxAge.toMillis())))));
    }

    // a document read with READ_PROJECTION
    @SuppressWarnings("java:S4449") // the value is a nullable array (byte @Nullable []), which Sonar does not read
    private Row row(BsonDocument document, Duration maxAge) {
        String hash = document.getDocument("_id").getString("h").getValue();
        State stored = state(document.getString(FIELD_STATE).getValue());
        BsonValue key = document.get("key");
        BsonValue value = document.get(FIELD_VALUE);
        byte[] bytes = stored == State.VALUE && value != null && served(document, maxAge)
                ? MongoLocation.fromBson(value, location.valueFormat) : null;
        // a value too old or past its own expiry: expired, at its version
        State state = stored == State.VALUE && bytes == null ? State.EXPIRED : stored;
        return new Row(hash, key == null || key.isNull() ? new byte[0] : MongoLocation.fromBson(key,
                location.keyFormat), bytes, state, document.getInt64(FIELD_VERSION).getValue(), age(document),
                expiresAfter(document));
    }

    private static State state(String name) {
        try {
            return State.valueOf(name);
        } catch (IllegalArgumentException e) {
            // written by hand or by another program: this document alone
            throw StoreException.refusal("A document has an unknown state: " + name, e, false, false);
        }
    }

    private List<BsonValue> ids(Collection<String> hashes) {
        List<BsonValue> ids = new ArrayList<>();
        hashes.forEach(hash -> ids.add(location.id(hash)));
        return ids;
    }
}
