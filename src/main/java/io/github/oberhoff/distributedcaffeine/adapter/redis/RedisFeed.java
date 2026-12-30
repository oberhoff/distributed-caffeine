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
package io.github.oberhoff.distributedcaffeine.adapter.redis;

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;

import java.lang.System.Logger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;

/**
 * The change feed of the Redis store (VISION.md, "Redis adapters"): every write and expiry appends an entry to its
 * cache's stream in the script that makes it ({@link RedisScripts}), so the stream is complete and in write order.
 * Readers, shared by the cache instances using a driver (by identity), read the streams with blocking {@code XREAD}s,
 * each on a connection of its own, and hand each subscription the entries of its stream: on a single server or behind
 * Sentinel one reader per driver, reading every stream at once; in a cluster one per keyspace, as one {@code XREAD}
 * may only read streams of one slot, which a keyspace's hash tag is.
 * <p>
 * A reader holds no thread while it waits: it starts a read and handles its answer on a shared executor, where the
 * client library reads asynchronously (Lettuce, Redisson); with a blocking one (Jedis) a thread waits per read in
 * flight. One read per reader is in flight at a time, so a subscription's changes arrive in order, one batch at a
 * time.
 * <p>
 * A subscription starts at the stream's position when it subscribes (its last entry's ID and number, taken in one
 * script), so it receives every later write, however soon its reader includes its stream (within a block time, one
 * second). Each entry carries a number one above the entry before; a number skipped means entries were missed
 * (trimmed before they were read, or lost with a failover), reported as a gap.
 * <p>
 * A read that fails reports {@code onLost} to every subscription its reader delivers to, and the reader waits until a
 * cache asks ({@code resume()}, VISION.md, "Supervision"): the first to ask for a loss opens a new connection, and each
 * resumes from the stream's position then. A cache suspecting the reader went silent (its heartbeat) makes it open a
 * new connection too, while the others keep reading from where they were, missing nothing and told of nothing; the
 * suspecting one goes on from the stream's position, with a gap, if the stream went back behind its own (its tail
 * lost onto a server whose clock is behind, no read failing). With every heartbeat of its cache, sent or
 * heard (then once per interval, in one read for all caches of a keyspace), a subscription also asks which server the
 * writes go to ({@link RedisScripts#SERVER}): another one than before took over, which a reader need not notice, no
 * number skipped where the lost writes never reached it, and its connection unbroken on the replica that took over
 * (Redisson's default) or healed by the library, which sends the waiting read again (Lettuce; both found 2026-12-11); a
 * gap then, so that what was read or written before is checked, and the position set back to the stream's on the new
 * server where it is ahead, as a later entry may take a lost one's very ID there. In a cluster, a slot moving to
 * another node fails the read the same way, and the new connection reads from the slot's new owner, as the client
 * library routes it.
 * <p>
 * A server that answers as a single one but refuses a command across hash slots ({@code CROSSSLOT}: a managed service
 * sharding behind one endpoint, as Azure Managed Redis under its Enterprise cluster policy) refuses the shared read
 * once caches of two keyspaces use it: the reader then splits into one per keyspace, as in a cluster, each
 * subscription going on from its position (nothing missed, nothing reported), and the driver's later subscriptions
 * get a reader per keyspace at once.
 * <p>
 * Answers are handled on the feed's own threads, never the client library's, and only handed to the caches'
 * listeners, which enqueue them (the core's delivery), so the feed never calls into a cache's locks.
 *
 * @author Andreas Oberhoff
 */
final class RedisFeed {

    // the library's one logger, as the core's: the message names the adapter (README, "Deployment")
    private static final Logger LOGGER = System.getLogger("io.github.oberhoff.distributedcaffeine");
    // every command of the reader answers within this, beyond its block time. Fixed, unlike a cache's operation
    // timeout: no caller waits for the reader, which is shared by caches with different timeouts, and its failures are
    // recovered (or noticed by the heartbeat) by the library, so the bound follows from its own waits (as MongoWatcher)
    static final Duration TIMEOUT = Duration.ofSeconds(10);
    // how long a read waits for entries: also how soon a stream subscribed meanwhile is read (it misses nothing
    // meanwhile, starting at its own position)
    private static final Duration BLOCK = Duration.ofSeconds(1);
    private static final int COUNT = 1_000;
    // the route of every stream of a driver on a single server or behind Sentinel: one reader for all
    static final String ALL = "";
    // where answers are handled, on threads of the feed's own, never a client library's I/O threads
    static final Executor HANDLING = daemons("distributed-caffeine-redis-feed");
    // where a client library that reads only blocking (Jedis) waits, a thread per read in flight
    static final Executor BLOCKING_READS = daemons("distributed-caffeine-redis-read");
    private static final IdentityHashMap<RedisDriver, Map<String, Reader>> READERS = new IdentityHashMap<>();
    // the drivers whose server refused a read across hash slots (CROSSSLOT): a reader per keyspace from then on, as
    // long as any reader uses the driver
    private static final Set<RedisDriver> SPLIT = Collections.newSetFromMap(new IdentityHashMap<>());

    private RedisFeed() {
    }

    // where a stream stands: its last entry's ID ("0-0" for none) and number (0 for none)
    record Position(String id, long number) {

        Position {
            requireNonNull(id, "id cannot be null");
        }
    }

    private static Executor daemons(String name) {
        return Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        });
    }

    // the readers running: none once every cache using them is closed (tests check it, a leak would show)
    static int openReaders() {
        synchronized (READERS) {
            return READERS.values().stream().mapToInt(Map::size).sum();
        }
    }

    // whether the driver is remembered as split: only while a reader uses it (tests check it, a leak would show)
    static boolean isSplit(RedisDriver driver) {
        synchronized (READERS) {
            return SPLIT.contains(driver);
        }
    }

    private static List<Reader> readers(RedisDriver driver) {
        synchronized (READERS) {
            Map<String, Reader> byRoute = READERS.get(driver);
            return byRoute == null ? List.of() : List.copyOf(byRoute.values());
        }
    }

    // tests: every reader of the driver loses its connection, as a network or server failure does that Lettuce does
    // not heal by itself (a connection reset it heals, replaying the waiting read from the same position, which loses
    // nothing): the waiting read fails and every subscription delivering is told of the loss
    static void simulateLoss(RedisDriver driver) {
        readers(driver).forEach(Reader::simulateLoss);
    }

    // tests: every subscription of the stream is told of a gap at its reader's next round (within a block time), as
    // a skipped number tells it, without an entry to read
    static void simulateGap(RedisDriver driver, String stream) {
        readers(driver).forEach(reader -> reader.simulateGap(stream));
    }

    // tests: whether every subscription of the store's stream has handed its listener everything written to the stream
    // before this call; false while one is lost
    static boolean barrier(RedisDriver driver, RedisStore store, String stream) {
        List<Reader> readers = readers(driver);
        if (readers.isEmpty()) {
            return true;
        }
        Position last = store.position();
        return readers.stream().allMatch(reader -> reader.barrier(stream, last));
    }

    // subscribes to a stream through the driver's reader of its route: the keyspace in a cluster, or where the server
    // refused a read across slots; ALL otherwise
    static ChangeSubscription subscribe(RedisDriver driver, RedisStore store, String stream, String keyspace,
                                        boolean clustered, ChangeListener listener) {
        // the server to compare with before the position: a failover between the two then shows at the next check
        // (another server than the one read here), with a gap. Read after it, as before, the position could be the old
        // server's, ahead of the new one's stream, and its server the new one: nothing told the two apart (the fresh
        // audit, 2026-12-23). A store not answering leaves the server unseen: the first one a check sees is a gap
        String server = store.server();
        // before registering, so that every later entry is above it
        Registration registration = new Registration(store, stream, keyspace, listener, store.position());
        registration.server = server;
        Reader reader;
        synchronized (READERS) {
            reader = readerOf(driver, clustered || SPLIT.contains(driver) ? keyspace : ALL);
            reader.add(registration);
        }
        reader.read();
        return registration;
    }

    // the driver's reader of the route, opened where there is none; under READERS
    private static Reader readerOf(RedisDriver driver, String route) {
        return READERS.computeIfAbsent(driver, ignored -> new LinkedHashMap<>())
                .computeIfAbsent(route, ignored -> new Reader(driver, route));
    }

    // whether a stream ID is after another ("<milliseconds>-<sequence>")
    static boolean after(String id, String other) {
        long[] a = parts(id);
        long[] b = parts(other);
        return a[0] > b[0] || (a[0] == b[0] && a[1] > b[1]);
    }

    private static long[] parts(String id) {
        int dash = id.indexOf('-');
        return dash < 0 ? new long[]{Long.parseLong(id), 0}
                : new long[]{Long.parseLong(id.substring(0, dash)), Long.parseLong(id.substring(dash + 1))};
    }

    private static String older(String id, String other) {
        return after(id, other) ? other : id;
    }

    private static final class Registration implements ChangeSubscription {

        private final RedisStore store;
        private final String stream;
        private final String keyspace;
        private final ChangeListener listener;
        // read and advanced by the reader's thread, set anew by a resume while the subscription is lost
        @SuppressWarnings("java:S3077") // a Position is an immutable record: the volatile reference is all it needs
        private volatile Position position;
        private volatile boolean closed;
        // the server the writes went to at the last check, null where not known
        private volatile @Nullable String server;
        // one check at a time: the one after a heartbeat and the shared one may meet
        private final ReentrantLock checking = new ReentrantLock();
        // a gap to report at the reader's next round, in order with its losses (check, simulateGap)
        private volatile boolean gapPending;
        // where the stream stood on the server a check found, set before gapPending: the position goes back to it
        // with the gap where it is ahead (check)
        @SuppressWarnings("java:S3077") // a Position is an immutable record: the volatile reference is all it needs
        private volatile @Nullable Position repositionTo;
        // guarded by the reader
        private boolean lost;
        private @Nullable Reader reader;

        @SuppressWarnings("java:S2637") // every field is assigned here, the volatile position included
        Registration(RedisStore store, String stream, String keyspace, ChangeListener listener, Position position) {
            this.store = store;
            this.stream = stream;
            this.keyspace = keyspace;
            this.listener = listener;
            this.position = position;
        }

        // on the reader's thread: the entries after its position, a number skipped reported as a gap first; the
        // position moves only once the listener has them, so a barrier never passes before
        void deliver(List<RedisStreamReader.Entry> entries) {
            List<Change> changes = new ArrayList<>();
            boolean gap = false;
            Position from = position;
            Position at = from;
            for (RedisStreamReader.Entry entry : entries) {
                // an entry not after the position was read for another subscription of the stream, further behind
                if (after(entry.id(), at.id())) {
                    long number = numberOf(entry, at.number());
                    Change change = readable(entry);
                    if (change == null || number != at.number() + 1) {
                        gap = true;
                    }
                    if (change != null) {
                        changes.add(change);
                    }
                    at = new Position(entry.id(), number);
                }
            }
            if (!closed) {
                if (gap) {
                    listener.onGap();
                }
                if (!changes.isEmpty()) {
                    listener.onChanges(changes);
                }
            }
            moveFrom(from, at);
        }

        // the position moved by a delivery, unless a resume moved it meanwhile. A resume may move it behind, after a
        // failover onto a server whose clock is behind. Written over, the resume's position was lost, and the entries
        // between the two passed over without a gap, as the fresh audit found on 2026-12-23. A resume moves it through
        // moveTo, under the same lock
        @SuppressWarnings("ReferenceEquality") // moved meanwhile by a resume, at any value: the instance tells
        synchronized void moveFrom(Position from, Position to) {
            if (position == from) {
                position = to;
            }
        }

        synchronized void moveTo(Position to) {
            position = to;
        }

        // the entry's number; unnumbered, the one before, so that the next one is a gap
        private static long numberOf(RedisStreamReader.Entry entry, long before) {
            try {
                return Long.parseLong(text(entry, "n"));
            } catch (RuntimeException e) {
                return before;
            }
        }

        // the entry's change, or null where this reader cannot read it (a later version's kind of change, or damaged):
        // passed over as a gap. The position stayed before it, so every read returned it again, a gap each round and
        // nothing after it delivered (found 2026-12-14 by the review of state changed before a call that fails)
        private @Nullable Change readable(RedisStreamReader.Entry entry) {
            try {
                return change(entry);
            } catch (RuntimeException e) {
                LOGGER.log(Logger.Level.WARNING, store.name() + ": A change in the stream could not be read and is "
                        + "passed over; the cache checks what it holds against the store: " + e.getMessage());
                return null;
            }
        }

        // after each heartbeat sent, and once per interval after those heard. Another server than before: the gap comes
        // with the next round, not from here, as a loss reported in between would be taken for over. With it the
        // position goes back to the stream's on that server where it is ahead: a failover that lost the stream's tail
        // onto a server whose clock is behind gives a later entry a lost one's very ID and number, which a read after
        // the old position passes over, the entry after it following its number (found 2026-12-18 by
        // RedisFeedExplorationTest). A store not answering leaves the server unseen, so that the next check looks
        // again. One unseen when subscribing is taken for another too: nothing tells whether a failover came in between
        // (the review, 2026-12-24)
        @Override
        public void check() {
            String now = store.server();
            if (now != null) {
                check(now);
            }
        }

        // the server known already, read for several caches at once (RedisStore#readReserved): asked for by each cache
        // itself, it was a command per cache and interval on every instance
        @Override
        public void check(String now) {
            checking.lock();
            try {
                String before = server;
                if (before == null || !RedisStore.sameServer(before, now)) {
                    try {
                        repositionTo = store.position();
                    } catch (StoreException e) {
                        return;
                    }
                    gapPending = true;
                }
                server = now;
            } finally {
                checking.unlock();
            }
        }

        @Override
        public void resume() {
            Reader current = reader;
            if (!closed && current != null) {
                current.resume(this);
            }
        }

        @Override
        public void close() {
            Reader current = reader;
            if (!closed && current != null) {
                closed = true;
                current.remove(this);
            }
        }

        private static Change change(RedisStreamReader.Entry entry) {
            Change.Kind kind = switch (text(entry, "c")) {
                case "W" -> Change.Kind.WRITTEN;
                case "I" -> Change.Kind.INVALIDATED;
                case "E" -> Change.Kind.EXPIRED;
                default -> throw new IllegalStateException("An entry of an unknown kind: " + text(entry, "c"));
            };
            return new Change(kind, text(entry, "h"), RedisStore.version(Long.parseLong(text(entry, "vh")),
                    Long.parseLong(text(entry, "vl"))));
        }

        private static String text(RedisStreamReader.Entry entry, String field) {
            String value = entry.fields().get(field);
            if (value == null) {
                throw new IllegalStateException("An entry without its field " + field + ": " + entry.id());
            }
            return value;
        }
    }

    private static final class Reader {

        private final RedisDriver driver;
        private final String route;
        private final RedisSession session;
        private final List<Registration> registrations = new ArrayList<>();
        // null while lost, until a cache resumes
        private @Nullable RedisStreamReader connection;
        // counts the connections opened: a read failing on one replaced meanwhile is no loss
        private long generation;
        private boolean ended;
        // a read started and not yet handled: at most one, so that every subscription's changes arrive in order
        private boolean reading;
        // the connections lost where they could not be closed (refused), closed by the next resume or the reader's end
        private final List<RedisStreamReader> abandoned = new ArrayList<>();

        Reader(RedisDriver driver, String route) {
            this.driver = driver;
            this.route = route;
            this.session = driver.open(TIMEOUT);
            this.connection = session.openReader();
        }

        // a subscription joining a reader lost, which none of the others told resumed yet, opens its connection (lazy,
        // no round trip): it was not told of the loss, so it would have heard nothing, and been told nothing, until
        // its heartbeat suspected silence (found 2026-12-18 by RedisFeedExplorationTest). The others resume as after
        // any loss, onto this connection, from the stream's position
        synchronized void add(Registration registration) {
            registration.reader = this;
            registrations.add(registration);
            if (connection == null && !ended) {
                connection = session.openReader();
                generation++;
            }
        }

        // the last one out ends the reader
        void remove(Registration registration) {
            List<RedisStreamReader> closing = List.of();
            boolean last = false;
            Reader with;
            synchronized (READERS) {
                with = with(registration);
                if (with == this) {
                    synchronized (this) {
                        registrations.remove(registration);
                        if (registrations.isEmpty()) {
                            last = true;
                            ended = true;
                            Map<String, Reader> byRoute = READERS.get(driver);
                            if (byRoute != null) {
                                byRoute.remove(route);
                                if (byRoute.isEmpty()) {
                                    READERS.remove(driver);
                                    // remembered only while a reader uses the driver, so that a closed client is
                                    // not kept: a reader started on it later tries one read for all again, split
                                    // after one refusal
                                    SPLIT.remove(driver);
                                }
                            }
                            closing = letGo(connection);
                            connection = null;
                        }
                    }
                }
            }
            if (with != this) {
                // split since the close looked: the registration is its keyspace's reader's (split moves it under
                // READERS). Taken for this one's, which the split had emptied, it stayed with the other, which read on
                // for a closed cache for good (found 2026-12-24 by RedisFeedRaceTest)
                with.remove(registration);
                return;
            }
            if (last) {
                closing.forEach(Reader::closeQuietly);
                session.close();
            }
        }

        // the connections to close outside the lock: the one given, if any, and those abandoned; under the lock
        private List<RedisStreamReader> letGo(@Nullable RedisStreamReader released) {
            List<RedisStreamReader> closing = new ArrayList<>(abandoned);
            abandoned.clear();
            if (released != null) {
                closing.add(released);
            }
            return closing;
        }

        // whatever closing it meets, an Error too (the heap full for a moment)
        @SuppressWarnings("java:S1181")
        private static void closeQuietly(RedisStreamReader closing) {
            try {
                closing.close();
            } catch (RuntimeException | Error ignored) {
                // a broken connection being let go of
            }
        }

        // the first resume after a loss opens a new connection, whoever asks first, as does every one from a
        // subscription that is not lost (its heartbeat suspects the reader silent): taken for a reopen of the same
        // silence, a connection opened since the subscription's last resume or start, for whatever reason (another
        // subscription's resume), left the first resume after a silence doing nothing, and the writes after it
        // undelivered (found 2026-12-18 by RedisFeedExplorationTest). Subscriptions suspecting the same silence open
        // one each, their positions kept. A lost subscription then starts again from the stream's position
        void resume(Registration registration) {
            boolean lost;
            synchronized (this) {
                lost = registration.lost;
            }
            // suspected silent: its position kept, unless the stream went back behind it (a failover that lost the
            // tail onto a server whose clock is behind, with no read failing, as behind a proxy; another primary),
            // where every later entry comes at or below it and the read after it would return none until the
            // server's clock passed it. Then from the stream's position, with a gap for what was lost. Looked at
            // before the connection is replaced, and the position moved in the same step: the read the replaced
            // connection fails starts the next one at once, from the position then (found 2026-12-10: it started
            // from the old one, ahead, before the stream's was set, and kept the cache degraded). A store not
            // answering keeps the position, as before, so that the reader still starts for the others on it; the
            // next silence looks again
            RedisFeed.@Nullable Position now = lost ? null : positionIfAnswering(registration.store);
            boolean reposition = false;
            boolean behind = false;
            List<RedisStreamReader> replaced = List.of();
            boolean split;
            synchronized (this) {
                split = ended;
                if (!split) {
                    RedisStreamReader before = null;
                    if (connection == null || !registration.lost) {
                        before = connection;
                        connection = session.openReader();
                        generation++;
                    }
                    replaced = letGo(before);
                    reposition = registration.lost;
                    if (!reposition && now != null && after(registration.position.id(), now.id())) {
                        registration.moveTo(now);
                        behind = true;
                    }
                }
            }
            if (split) {
                // split meanwhile: the registration moved to its keyspace's reader, which resumes it; split moves it
                // under READERS, so read there it has moved. Returned from here, a lost one stayed undelivered to until
                // a later heartbeat resumed it again (the fresh audit, 2026-12-23; the split between a check of its
                // own and the block above found 2026-12-24 by RedisFeedRaceTest)
                Reader moved = with(registration);
                if (moved != this && !registration.closed) {
                    moved.resume(registration);
                }
                return;
            }
            // fails the read waiting on the one replaced, which is then taken for no loss (another generation)
            replaced.forEach(Reader::closeQuietly);
            if (reposition) {
                // lost: not delivered to until repositioned, so no read starts from the old position. Outside the
                // lock: a round trip, through the cache's own session; throws if the store cannot answer
                reposition(registration);
            } else if (behind) {
                registration.listener.onGap();
            }
            // split since: the reader it moved to, which had nobody to read for while this one was lost
            // (RedisFeedExplorationTest#a_split_while_a_resume_reads_the_position…)
            with(registration).read();
        }

        // a lost subscription delivered to again, from the stream's position now
        private void reposition(Registration registration) {
            RedisFeed.Position at = registration.store.position();
            synchronized (this) {
                if (connection == null && !ended) {
                    // the read of another subscription failed meanwhile, which told those delivering alone: still
                    // lost. Returned as resumed, nothing was read for it, and it told nobody (the review,
                    // 2026-12-24)
                    throw new StoreException("The connection reading the changes was lost while resuming", null,
                            false, true);
                }
                registration.moveTo(at);
                registration.lost = false;
            }
        }

        private static RedisFeed.@Nullable Position positionIfAnswering(RedisStore store) {
            try {
                return store.position();
            } catch (RuntimeException e) {
                return null;
            }
        }

        // the reader the registration is with: this one, or its keyspace's after a split, which moves it under READERS
        private Reader with(Registration registration) {
            synchronized (READERS) {
                Reader with = registration.reader;
                return with != null ? with : this;
            }
        }

        // closes the connection in its generation, so the read waiting on it fails as a loss (see simulateLoss)
        void simulateLoss() {
            RedisStreamReader closing;
            synchronized (this) {
                closing = connection;
            }
            if (closing != null) {
                closing.close();
            }
        }

        synchronized void simulateGap(String stream) {
            registrations.stream().filter(registration -> registration.stream.equals(stream))
                    .forEach(registration -> registration.gapPending = true);
        }

        synchronized boolean barrier(String stream, Position last) {
            for (Registration registration : registrations) {
                if (registration.stream.equals(stream) && !registration.closed && (registration.lost
                        || registration.gapPending || after(last.id(), registration.position.id()))) {
                    return false;
                }
            }
            return true;
        }

        private List<Registration> delivering() {
            return registrations.stream().filter(registration -> !registration.lost && !registration.closed).toList();
        }

        // starts a read, unless one is in flight, or there is no connection or nobody to deliver to; its answer is
        // handled on the feed's threads, which start the next. The handler takes every outcome, failures included, so
        // the future it returns fails without it only where no thread could be had for it (refused)
        @SuppressWarnings({"FutureReturnValueIgnored", "java:S1181"})
        void read() {
            RedisStreamReader used;
            long current;
            List<Registration> delivering;
            Map<String, String> afterIds = new LinkedHashMap<>();
            AtomicBoolean handled = new AtomicBoolean();
            synchronized (this) {
                if (ended || reading || connection == null) {
                    return;
                }
                delivering = delivering();
                if (delivering.isEmpty()) {
                    return;
                }
                // a stream read by several subscriptions from the oldest position, each taking what is after its own
                delivering.forEach(registration -> afterIds.merge(registration.stream, registration.position.id(),
                        RedisFeed::older));
                used = connection;
                current = generation;
                // last: an Error above leaves no read counted as in flight
                reading = true;
            }
            CompletableFuture<Map<String, List<RedisStreamReader.Entry>>> answer;
            try {
                answer = used.readAsync(afterIds, BLOCK, COUNT);
            } catch (RuntimeException | Error e) {
                // an Error too (the heap full for a moment, a thread that cannot be started): a read failed, of which
                // every subscription is told. Passed on, the read counted as in flight for good, each resume finding it
                // (the fresh audit, 2026-12-23); released but passed on, it was told to nobody where an answer's
                // handler had started it, and where a subscription had, that one failed but stayed with the reader,
                // which never ended (found 2026-12-24 by RedisFeedExplorationTest)
                answer = CompletableFuture.failedFuture(e);
            }
            answer.whenCompleteAsync((entries, failure) -> {
                handled.set(true);
                answered(used, current, delivering, entries, failure);
            }, driver.handling()).whenComplete((ignored, failure) -> {
                if (!handled.get()) {
                    refused(failure);
                }
            });
        }

        // an answer no thread could be had to handle (an "unable to create native thread" out of the pool, which the
        // future swallows): every subscription is told of a loss, and resumes as after any other. Told of nothing,
        // the read counted as in flight for good, so that no resume started another, and every subscription of the
        // reader stayed silent until the last of them closed (found 2026-12-24 by RedisFeedExplorationTest).
        // This runs on whatever thread completed the read, one of the client library's I/O threads among them, so it
        // does nothing that waits: the listeners only enqueue, and closing the connection, which Lettuce waits for on
        // that very thread, is left to the resume. The current connection, also where a resume replaced the read's
        // meanwhile: that resume found the read in flight and left the next one to this answer
        private void refused(@Nullable Throwable failure) {
            Throwable cause = failure != null ? failure : new IllegalStateException("An answer was not handled");
            List<Registration> lost;
            synchronized (this) {
                reading = false;
                if (ended) {
                    return;
                }
                if (connection != null) {
                    abandoned.add(connection);
                    connection = null;
                }
                lost = markLost();
            }
            tellLost(lost, cause);
        }

        private void answered(RedisStreamReader used, long current, List<Registration> delivering,
                              @Nullable Map<String, List<RedisStreamReader.Entry>> entries,
                              @Nullable Throwable failure) {
            if (failure != null || entries == null) {
                synchronized (this) {
                    reading = false;
                }
                Throwable cause = failure instanceof CompletionException && failure.getCause() != null
                        ? failure.getCause() : failure;
                if (route.equals(ALL) && cause != null && crossSlot(cause)) {
                    split(cause);
                    return;
                }
                lost(used, current, cause != null ? cause : new IllegalStateException("A read answered nothing"));
            } else {
                // the read counts as in flight until its entries are delivered. Released before, a read started
                // meanwhile from positions not yet advanced, by a subscription joining, a resume or a split, was
                // answered on another of the feed's threads while these were delivered. Then a subscription took a
                // key's older version after its newer one, and a resume's position moved back was overwritten by this
                // delivery's, as the fresh audit found on 2026-12-23. Released whatever a listener does, as deliverAll
                // guards each
                try {
                    deliverAll(delivering, entries);
                } finally {
                    synchronized (this) {
                        reading = false;
                    }
                }
            }
            read();
        }

        // the entries of a read to each subscription it was for and still open, a gap pending reported first. Every
        // call into a listener is guarded: what escaped here escaped the answer's handler, which nobody waits for, so
        // the next read never started and every subscription of the reader went silent until a heartbeat resumed it.
        // A closed one is told nothing: the gap pending was told to one closed since the read started, whose listener
        // (the exploration's) threw (found 2026-12-18 by RedisFeedExplorationTest)
        private static void deliverAll(List<Registration> delivering,
                                       Map<String, List<RedisStreamReader.Entry>> entries) {
            for (Registration registration : delivering) {
                if (!registration.closed && !gapReported(registration)) {
                    List<RedisStreamReader.Entry> of = entries.get(registration.stream);
                    if (of != null) {
                        deliver(registration, of);
                    }
                }
            }
        }

        // a gap pending reported: whether the read's entries are to be passed over, as after a change of server
        private static boolean gapReported(Registration registration) {
            if (!registration.gapPending) {
                return false;
            }
            registration.gapPending = false;
            notify(registration, registration.listener::onGap);
            Position to = registration.repositionTo;
            if (to == null) {
                return false;
            }
            // another server (check): this read's entries may be the old one's, the tail it lost among them, so none
            // of them is taken; the next read goes on from the stream's position on the new one where this position
            // is ahead of it, from this position otherwise
            registration.repositionTo = null;
            if (after(registration.position.id(), to.id())) {
                registration.position = to;
            }
            return true;
        }

        @SuppressWarnings("java:S1181") // an error must not end the reader
        private static void deliver(Registration registration, List<RedisStreamReader.Entry> entries) {
            try {
                registration.deliver(entries);
            } catch (RuntimeException | Error e) {
                // an entry this reader cannot parse, a listener failing, or an Error (the heap full for a moment): the
                // others go on, and so does the reader
                LOGGER.log(Logger.Level.WARNING, registration.store.name() + ": Delivering the changes failed; the "
                        + "cache checks what it holds against the store", e);
                notify(registration, registration.listener::onGap);
            }
        }

        // a listener told of a gap or a loss on the reader's thread: its failure is logged, the others are told, and
        // the reader goes on
        @SuppressWarnings("java:S1181") // an error must not end the reader
        private static void notify(Registration registration, Runnable call) {
            try {
                call.run();
            } catch (RuntimeException | Error e) {
                LOGGER.log(Logger.Level.WARNING, registration.store.name() + ": Its listener failed", e);
            }
        }

        // the server refused the shared read across hash slots: this reader ends, and each subscription moves to the
        // driver's reader of its keyspace with its position and state, missing nothing; later ones go there at once
        private void split(Throwable cause) {
            List<Registration> moving;
            List<RedisStreamReader> closing;
            Set<Reader> targets = Collections.newSetFromMap(new IdentityHashMap<>());
            synchronized (READERS) {
                synchronized (this) {
                    if (ended) {
                        return;
                    }
                    ended = true;
                    moving = List.copyOf(registrations);
                    registrations.clear();
                    closing = letGo(connection);
                    connection = null;
                }
                SPLIT.add(driver);
                Map<String, Reader> byRoute = READERS.get(driver);
                if (byRoute != null) {
                    byRoute.remove(route);
                }
                for (Registration registration : moving) {
                    Reader target = readerOf(driver, registration.keyspace);
                    target.add(registration);
                    targets.add(target);
                }
            }
            LOGGER.log(Logger.Level.INFO, names(moving) + ": The server refused reading the changes of several "
                    + "keyspaces at once (" + cause.getMessage() + "); reading them by keyspace from now on");
            closing.forEach(Reader::closeQuietly);
            session.close();
            targets.forEach(Reader::read);
        }

        // the caches a reader serves, as its log messages begin with them: one reader serves every cache of its route
        private static String names(List<Registration> served) {
            return served.isEmpty() ? "Redis" : served.stream().map(registration -> registration.store.name())
                    .distinct().sorted().collect(Collectors.joining(", "));
        }

        // a read failed: a loss for every subscription delivering, unless the connection was replaced in the meantime
        // (a resume) or the reader ended
        private void lost(RedisStreamReader used, long current, Throwable cause) {
            List<Registration> lost;
            synchronized (this) {
                if (ended || current != generation) {
                    return;
                }
                connection = null;
                lost = markLost();
            }
            closeQuietly(used);
            tellLost(lost, cause);
        }

        // every subscription delivering, now lost; under the lock
        private List<Registration> markLost() {
            List<Registration> lost = delivering();
            lost.forEach(registration -> registration.lost = true);
            return lost;
        }

        private static void tellLost(List<Registration> lost, Throwable cause) {
            LOGGER.log(Logger.Level.WARNING, names(lost) + ": Reading the changes failed; delivery lost until "
                    + "resumed: " + cause.getMessage());
            lost.forEach(registration -> notify(registration, () -> registration.listener.onLost(cause)));
        }

        // whether a read failed for spanning hash slots, as a server refuses it where it shards behind one endpoint
        private static boolean crossSlot(Throwable failure) {
            return failure instanceof RedisCommandException e && e.kind() == RedisCommandException.Kind.REFUSED
                    && String.valueOf(e.getMessage()).contains("CROSSSLOT");
        }
    }
}
