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
package io.github.oberhoff.distributedcaffeine.adapter.postgresql;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Failure;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Link;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Message;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Notification;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Notifier;
import io.github.oberhoff.distributedcaffeine.adapter.postgresql.PostgresSessions.Round;
import org.jspecify.annotations.Nullable;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Listening on PostgreSQL through pgjdbc (VISION.md, "PostgreSQL listening: pgjdbc's stream taken over" and "Connection
 * sharing"): one session per listener data source (by identity), shared by every cache instance using it, each cache on
 * a channel of its own (table and discriminator), dispatched by channel name. The payload is {@code kind|hash|version}.
 * <p>
 * The session is one connection of the data source whose stream the listener takes over. pgjdbc connects (with
 * whatever authentication and TLS the data source is configured for) and runs the first {@code LISTEN}s; then the
 * listener reads pgjdbc's stream itself, on a thread of its own, parsing notifications and skipping every other
 * message. pgjdbc's own way to them ({@code getNotifications}) hands out only about 750 notifications/s per session;
 * reading the stream directly is as fast as R2DBC was (measured, VISION.md). Later {@code LISTEN}s and
 * {@code UNLISTEN}s are sent on the same stream as simple queries, answered through the listener's thread. The stream
 * is reached through reflection on one protected field, checked at the first subscription. What the listener needs
 * from pgjdbc and from threads is behind {@link PostgresSessions}.
 * <p>
 * The session proves it receives notifications on every subscription: a notification sent through the store's data
 * source must arrive within 5 seconds (which detects a transaction-mode pooler). A lost session is reported as
 * {@code onLost()} and re-established only when a cache asks ({@code resume()}, VISION.md, "Supervision"): once per
 * loss, whoever asks first; and also when a cache suspects the session went silent (its heartbeat), which then counts
 * as a gap for the other caches on it.
 * <p>
 * The session's threads only enqueue into the caches' own queues (the core's delivery), so they never call into a
 * cache's locks.
 *
 * @author Andreas Oberhoff
 */
final class PostgresListener {

    // the library's one logger, as the core's: the message names the adapter (README, "Deployment")
    private static final Logger LOGGER = System.getLogger("io.github.oberhoff.distributedcaffeine");
    // fixed, unlike a cache's operation timeout: no caller waits for the listening session, which is shared by caches
    // with different timeouts, and its failures are recovered (or noticed by the heartbeat) by the library, so the
    // bounds follow from its own commands (LISTEN, UNLISTEN, the probe of a notification), not from anyone's latency
    // budget
    static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(10);
    static final long PROBE_TIMEOUT_SECONDS = 5;
    private static final int PROBE_ATTEMPTS = 3;
    // by listener data source (a test's stand-in for one too)
    private static final IdentityHashMap<Object, Session> SESSIONS = new IdentityHashMap<>();
    // the lock order's assertion, failing (see register)
    private static final String NESTED_LOCK = "a session's lock taken under the lock of all sessions";
    // what the sessions of listener data sources do, for a test's trace (observe); empty outside tests, replaced whole
    // on a change (never changed once set) so that a notification looks it up without a lock
    private static final AtomicReference<IdentityHashMap<Object, Consumer<String>>> OBSERVERS =
            new AtomicReference<>(new IdentityHashMap<>());

    // the listening sessions open: none once every cache using them is closed (tests check it, a leak would show)
    static int openSessions() {
        synchronized (SESSIONS) {
            return SESSIONS.size();
        }
    }

    private PostgresListener() {
    }

    /**
     * Subscribes a cache instance to its channel: returns once the session listens on it and has proven that
     * notifications arrive, so every write committed afterwards is delivered (contract point 4).
     */
    static ChangeSubscription subscribe(DataSource listenerDataSource, DataSource dataSource, String channel,
                                        String name, ChangeListener listener) {
        PostgresDriverSessions.requireStream();
        return subscribe(listenerDataSource, new PostgresDriverSessions(listenerDataSource),
                PostgresDriverSessions.notifier(dataSource), channel, name, listener);
    }

    // the same on the sessions given (the driver's, or a test's), notifying through the cache's notifier
    @SuppressWarnings("java:S1181") // whatever fails, the registration is released before it is rethrown
    static ChangeSubscription subscribe(Object listenerDataSource, PostgresSessions sessions, Notifier notifier,
                                        String channel, String name, ChangeListener listener) {
        Session session;
        Registration registration;
        // the session looked up under the lock of all sessions, the registration made under the session's own: never
        // one under the other, as the session's lock is held for whole connects (see unregister). A session closed
        // meanwhile refuses it, and is replaced
        do {
            synchronized (SESSIONS) {
                session = SESSIONS.computeIfAbsent(listenerDataSource, key -> new Session(key, sessions));
            }
            registration = session.register(channel, name, listener, notifier);
            if (registration == null) {
                synchronized (SESSIONS) {
                    SESSIONS.remove(listenerDataSource, session);
                }
            }
        } while (registration == null);
        try {
            session.listen(registration);
            session.requireDelivery(registration);
        } catch (RuntimeException | Error e) {
            registration.close();
            throw e;
        }
        return registration;
    }

    /**
     * Reports what the session of the listener data source does from now on (tests): each connection it listens
     * through once its LISTENs have committed, each notification it receives with the connection and the notifying
     * backend, each connection it lets go of. Identified by backend process id, so that a trace tells which connection
     * delivered a notification, or that none did; null stops it.
     */
    static void observe(DataSource listenerDataSource, @Nullable Consumer<String> observer) {
        OBSERVERS.updateAndGet(current -> {
            IdentityHashMap<Object, Consumer<String>> next = new IdentityHashMap<>(current);
            if (observer == null) {
                next.remove(listenerDataSource);
            } else {
                next.put(listenerDataSource, observer);
            }
            return next;
        });
    }

    /**
     * Whether the session of the listener data source has dispatched everything notified before this call (tests): a
     * notification sent now must arrive through it; notifications arrive in commit order, so everything before it has
     * arrived too.
     */
    static boolean barrier(DataSource listenerDataSource, DataSource dataSource) {
        Session session;
        synchronized (SESSIONS) {
            session = SESSIONS.get(listenerDataSource);
        }
        if (session == null) {
            return true;
        }
        synchronized (session) {
            if (session.held == null) {
                return false;
            }
        }
        return session.probe(PostgresDriverSessions.notifier(dataSource));
    }

    // kind|hash|version; anything else (garbage on the channel, a payload of an earlier layout) is ignored
    static @Nullable Change parse(String payload) {
        String[] parts = payload.split("\\|", -1);
        if (parts.length != 3 || parts[1].isEmpty()) {
            return null;
        }
        try {
            return new Change(Change.Kind.valueOf(parts[0]), parts[1], Long.parseLong(parts[2]));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static String listen(String channel) {
        return "LISTEN " + PostgresTable.quote(channel);
    }

    private static final class Registration implements ChangeSubscription {

        private final Session session;
        private final String channel;
        // the cache's name, as its log messages begin with it
        private final String name;
        private final ChangeListener listener;
        // notifies through the cache's own data source
        private final Notifier notifier;
        // guarded by the session (not expressible as @GuardedBy): the session's connection it was last delivered on,
        // and whether it was told that delivery stopped
        private long generation;
        private boolean lost;
        private volatile boolean closed;

        Registration(Session session, String channel, String name, ChangeListener listener, Notifier notifier) {
            this.session = session;
            this.channel = channel;
            this.name = name;
            this.listener = listener;
            this.notifier = notifier;
        }

        @Override
        public void resume() {
            if (!closed) {
                session.resume(this);
            }
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                session.unregister(this);
            }
        }
    }

    // a connection whose stream the listener took over: read only by its session's thread, written (LISTEN, UNLISTEN)
    // only under this object's monitor
    private static final class Held {

        private final PostgresSessions sessions;
        private final Link link;
        // the backend's process id (observe)
        private final int pid;
        // the commands sent and not yet answered, in the order sent: each ReadyForQuery answers the oldest
        private final Queue<CompletableFuture<@Nullable Void>> commands = new ConcurrentLinkedQueue<>();
        @GuardedBy("this")
        private boolean ended;

        Held(PostgresSessions sessions, Link link) {
            this.sessions = sessions;
            this.link = link;
            this.pid = link.pid();
        }

        // a simple query ('Q'), waiting for its ReadyForQuery; an error ends the session (see read)
        void execute(String sql) {
            CompletableFuture<@Nullable Void> answered = new CompletableFuture<>();
            synchronized (this) {
                if (ended) {
                    throw new StoreException("The PostgreSQL listener's session ended", false);
                }
                commands.add(answered);
                try {
                    link.send(sql);
                } catch (IOException e) {
                    throw new StoreException("Listening on PostgreSQL failed (" + sql + "): " + e.getMessage(), e,
                            false);
                }
            }
            try {
                sessions.await(answered, COMMAND_TIMEOUT);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                throw new StoreException("Listening on PostgreSQL failed (" + sql + "): " + cause.getMessage(), cause,
                        false);
            } catch (TimeoutException e) {
                throw new StoreException("Listening on PostgreSQL failed (" + sql + "): no answer within "
                        + COMMAND_TIMEOUT.toSeconds() + " s", e, false);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StoreException("Listening on PostgreSQL was interrupted (" + sql + ")", e, false);
            }
        }

        void answered() {
            CompletableFuture<@Nullable Void> oldest = commands.poll();
            if (oldest != null) {
                oldest.complete(null);
            }
        }

        // no command is sent after this; those waiting fail
        void end(Throwable cause) {
            synchronized (this) {
                ended = true;
            }
            for (CompletableFuture<@Nullable Void> waiting; (waiting = commands.poll()) != null; ) {
                waiting.completeExceptionally(cause);
            }
        }
    }

    // one listening session; its state is guarded by the session's monitor, dispatch reads concurrent structures
    private static final class Session {

        private final Object listenerDataSource;
        private final PostgresSessions sessions;
        private final Map<String, List<Registration>> channels = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<@Nullable Void>> probes = new ConcurrentHashMap<>();
        private final String probeChannel = "dc_probe_" + UUID.randomUUID().toString().replace("-", "");
        @GuardedBy("this")
        private @Nullable Held held;
        // counts the connections established, so that a loss is re-established once, whoever asks first
        @GuardedBy("this")
        private long generation;
        @GuardedBy("this")
        private boolean closed;

        Session(Object listenerDataSource, PostgresSessions sessions) {
            this.listenerDataSource = listenerDataSource;
            this.sessions = sessions;
        }

        // null where the session was closed (its last registration gone): the caller takes a new one
        synchronized @Nullable Registration register(String channel, String name, ChangeListener listener,
                                                     Notifier notifier) {
            // the lock order, checked wherever a session's lock is taken for its caches and before every connect:
            // never a session's lock under the lock of all sessions, whose holders would wait out a connect on a
            // server not answering (unregister). An assertion, so that the explorers find a nesting coming back
            // (PostgresListenerExplorationTest)
            assert !Thread.holdsLock(SESSIONS) : NESTED_LOCK;
            if (closed) {
                return null;
            }
            Registration registration = new Registration(this, channel, name, listener, notifier);
            channels.computeIfAbsent(channel, ignored -> new CopyOnWriteArrayList<>()).add(registration);
            return registration;
        }

        // listens on the registration's channel, connecting if there is no connection (re-established for the caches
        // that lost it, who learn of it when they resume)
        @SuppressWarnings("java:S1181") // an Error leaves others orphaned as any failure does, and is rethrown
        void listen(Registration registration) {
            List<Registration> delivering = List.of();
            List<Registration> orphaned = List.of();
            Throwable failure = null;
            synchronized (this) {
                if (held != null) {
                    try {
                        held.execute(PostgresListener.listen(registration.channel));
                    } catch (StoreException e) {
                        // broken before its loss was noticed: connected anew below
                        discard(held);
                    }
                }
                if (held == null) {
                    try {
                        connect(registration.notifier);
                        delivering = replaced(registration);
                    } catch (RuntimeException | Error e) {
                        failure = e;
                        orphaned = orphaned(registration);
                    }
                }
                if (failure == null) {
                    registration.generation = generation;
                }
            }
            delivering.forEach(other -> notify(other, other.listener::onGap));
            requireConnected(failure, orphaned);
        }

        // no connection could be had in place of one let go of: the others that were delivering on it, and were not
        // told, hear nothing from now on (found by the review of 2026-12-11: they trusted their copies until their own
        // heartbeat failed). An Error too (a thread that cannot be started, the heap full for a moment): passed over,
        // the others were left so, where the cache that failed closed rather than tried again (found 2026-12-24 by
        // PostgresListenerExplorationTest). Told outside the lock, then the failure is the caller's
        private void requireConnected(@Nullable Throwable failure, List<Registration> orphaned) {
            if (failure != null) {
                orphaned.forEach(other -> notify(other, () -> other.listener.onLost(failure)));
                if (failure instanceof Error error) {
                    throw error;
                }
                throw (RuntimeException) failure;
            }
        }

        // the others not told of a loss yet, now lost; none that does not listen yet (generation zero)
        @GuardedBy("this")
        private List<Registration> orphaned(Registration connecting) {
            List<Registration> orphaned = new ArrayList<>();
            forEachRegistration(other -> {
                if (other != connecting && !other.lost && other.generation != 0) {
                    other.lost = true;
                    orphaned.add(other);
                }
            });
            return orphaned;
        }

        // re-establishes the session for a registration (VISION.md, "Supervision"): if another one did since this one
        // lost it, nothing is left to do; otherwise connected anew, also if the connection seems alive (suspected
        // silent), which the others delivering on it are told as a gap. Only a registration not told of a loss can
        // suspect its connection: for one told, a connection there now is a newer one. PostgreSQL keeps no history:
        // a gap either way
        @SuppressWarnings("java:S1181") // as in listen
        void resume(Registration registration) {
            List<Registration> delivering = List.of();
            List<Registration> orphaned = List.of();
            Throwable failure = null;
            synchronized (this) {
                if (closed) {
                    return;
                }
                if (held == null || (!registration.lost && generation == registration.generation)) {
                    if (held != null) {
                        LOGGER.log(Level.WARNING, "{0}: The listener is suspected silent; reconnecting", serving());
                        discard(held);
                    }
                    try {
                        connect(registration.notifier);
                        LOGGER.log(Level.INFO, "{0}: The listener reconnected", serving());
                        delivering = replaced(registration);
                    } catch (RuntimeException | Error e) {
                        failure = e;
                        orphaned = orphaned(registration);
                    }
                }
                if (failure == null) {
                    registration.generation = generation;
                    registration.lost = false;
                }
            }
            delivering.forEach(other -> notify(other, other.listener::onGap));
            requireConnected(failure, orphaned);
        }

        // the others delivering on a connection before this one, which were not told of its loss (those told resume by
        // themselves): now on this one, to be told a gap. By their generation, not by who was there when the old
        // connection was let go of
        @GuardedBy("this")
        private List<Registration> replaced(Registration connecting) {
            List<Registration> delivering = new ArrayList<>();
            long current = generation;
            forEachRegistration(other -> {
                // one at generation zero does not listen yet
                if (other != connecting && !other.lost && other.generation != 0 && other.generation != current) {
                    other.generation = current;
                    delivering.add(other);
                }
            });
            return delivering;
        }

        // waits until every write that was committing while the session was replaced has committed, so that the check
        // after the gap sees it. PostgreSQL queues a notification just before its transaction commits; where the last
        // listening session ends in between, PostgreSQL up to 12 moves its queue past the entry, and a session
        // listening from then on starts behind it: neither the message nor a check reading before the commit would
        // tell of the write (found 2026-12-10, VISION.md, "PostgreSQL listening"). A notification of our own does, as
        // notifying transactions commit one after another, under a lock each takes before it queues its entry: sent
        // after the LISTENs, it waits for the ones queued before them, and what is queued later is delivered. A round
        // trip per connection, none per write
        private void awaitCommitting(Notifier notifier) {
            try {
                notifier.notify(probeChannel, "", COMMAND_TIMEOUT);
            } catch (RuntimeException e) {
                throw new StoreException("The PostgreSQL listener connected, but the writes committing meanwhile could "
                        + "not be waited for: " + e.getMessage(), e, false);
            }
        }

        // proves that a notification sent through the registration's data source reaches the session; a probe lost
        // because the session reconnected meanwhile proves nothing and is repeated
        void requireDelivery(Registration registration) {
            for (int attempt = 1; ; attempt++) {
                long probed;
                synchronized (this) {
                    probed = generation;
                }
                if (probe(registration.notifier)) {
                    return;
                }
                boolean reconnected;
                synchronized (this) {
                    reconnected = held == null || generation != probed;
                }
                if (!reconnected || attempt == PROBE_ATTEMPTS) {
                    throw new StoreException("The listener connection received no notification within "
                            + PROBE_TIMEOUT_SECONDS + " s (transaction-mode pooler?); listen through a data source "
                            + "that reaches the database directly or through a session-mode pooler "
                            + "(PostgresAdapter.Builder.withListenerDataSource)", false);
                }
            }
        }

        // takes a connection of the listener's data source over, listening on every channel, and waits for the writes
        // committing meanwhile, through the given notifier, the cache's own. Fails with a StoreException
        @GuardedBy("this")
        @SuppressWarnings("java:S1181") // an Error lets the session go, then is rethrown as it is
        private void connect(Notifier notifier) {
            assert !Thread.holdsLock(SESSIONS) : NESTED_LOCK;
            List<String> listened = new ArrayList<>();
            listened.add(probeChannel);
            listened.addAll(channels.keySet());
            Link link = sessions.connect(listened);
            try {
                Held taken = new Held(sessions, link);
                held = taken;
                generation++;
                observed("LISTENING pid " + taken.pid + " on " + channels.size() + " channels");
                for (Notification notification : link.early()) {
                    dispatch(taken, notification.sender(), notification.channel(), notification.payload());
                }
                sessions.start("distributed-caffeine-postgresql-listener", () -> round(taken));
                awaitCommitting(notifier);
            } catch (RuntimeException e) {
                // the reading loop, if started, ends with the connection; its loss is ignored, as it is not the
                // current one
                held = null;
                link.release();
                throw e instanceof StoreException storeException ? storeException
                        : new StoreException("Listening on PostgreSQL failed: " + e.getMessage(), e, false);
            } catch (Error e) {
                // as above, and rethrown as it is: kept, a session no thread reads (one that could not be started)
                // stayed the current one, and every notification on it went unread (the fresh audit, 2026-12-23)
                held = null;
                link.release();
                throw e;
            }
        }

        // a round of the session's loop: the backend's next message. A notification is dispatched, ReadyForQuery
        // answers a command, an ErrorResponse ends the session (a LISTEN refused, the backend terminated), as does
        // a failure to read (the connection let go of, or broken)
        @SuppressWarnings("java:S1181") // whatever ends the session, it is reported as lost
        private Round round(Held taken) {
            try {
                Message message = taken.link.receive();
                if (message == null) {
                    return Round.IDLE;
                }
                if (message instanceof Notification notification) {
                    dispatch(taken, notification.sender(), notification.channel(), notification.payload());
                } else if (message instanceof Failure failure) {
                    throw new StoreException("The PostgreSQL listener's session failed: " + failure.error(), false);
                } else {
                    taken.answered();
                }
                return Round.READ;
            } catch (IOException | RuntimeException | Error e) {
                taken.end(e);
                lost(taken, e);
                return Round.STOP;
            }
        }

        private void dispatch(Held receiving, int sender, String channel, @Nullable String payload) {
            if (probeChannel.equals(channel)) {
                CompletableFuture<@Nullable Void> probe = payload == null ? null : probes.remove(payload);
                if (probe != null) {
                    probe.complete(null);
                }
                return;
            }
            observed("LISTENER pid " + receiving.pid + " NOTIFIED " + payload + " by pid " + sender);
            List<Registration> registrations = channels.get(channel);
            Change message = payload == null ? null : parse(payload);
            if (registrations == null || message == null) {
                return;
            }
            for (Registration registration : registrations) {
                try {
                    registration.listener.onChanges(List.of(message));
                } catch (RuntimeException e) {
                    // it missed the change: told of a gap, so that it checks what it holds, as MongoWatcher and
                    // RedisFeed do. Logged alone, the change was missed with nothing told (found 2026-12-24 by
                    // PostgresListenerExplorationTest)
                    LOGGER.log(Level.WARNING, registration.name + ": Its listener failed on a notification", e);
                    notify(registration, registration.listener::onGap);
                }
            }
        }

        // a notification sent through JDBC must arrive on this session; false if it does not within the timeout.
        // A failure to send (the store down) proves nothing about the session and counts as arrived
        private boolean probe(Notifier notifier) {
            String token = UUID.randomUUID().toString();
            CompletableFuture<@Nullable Void> arrived = new CompletableFuture<>();
            probes.put(token, arrived);
            try {
                notifier.notify(probeChannel, token, Duration.ofSeconds(PROBE_TIMEOUT_SECONDS));
                sessions.await(arrived, Duration.ofSeconds(PROBE_TIMEOUT_SECONDS));
                return true;
            } catch (TimeoutException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return true;
            } catch (ExecutionException | RuntimeException e) {
                // the store down (above)
                return true;
            } finally {
                probes.remove(token);
            }
        }

        // the session broke: every cache is told, and resumes it when it can
        @SuppressWarnings("ReferenceEquality") // only the connection that broke is the current one
        private void lost(Held broken, Throwable failure) {
            List<Registration> told = new ArrayList<>();
            synchronized (this) {
                if (held != broken || closed) {
                    return;
                }
                discard(broken);
                forEachRegistration(registration -> {
                    registration.lost = true;
                    told.add(registration);
                });
            }
            LOGGER.log(Level.WARNING, "{0}: The listener lost its connection ({1})", serving(), failure.getMessage());
            told.forEach(registration -> notify(registration, () -> registration.listener.onLost(failure)));
        }

        // lets go of a broken connection; its thread ends, and its loss reported later is ignored
        @GuardedBy("this")
        private void discard(Held broken) {
            observed("LISTENING ENDED pid " + broken.pid);
            held = null;
            broken.link.release();
        }

        // reported to the observer of this session's data source, if any (observe)
        private void observed(String event) {
            Consumer<String> observer = OBSERVERS.get().get(listenerDataSource);
            if (observer != null) {
                observer.accept(event);
            }
        }

        // the caches it listens for, as its log messages begin with them: a session serves every cache on its data
        // source, so the names of all of them (each "PostgreSQL schema.table/discriminator")
        private String serving() {
            return channels.values().stream().flatMap(List::stream).map(registration -> registration.name).distinct()
                    .sorted().collect(Collectors.joining(", "));
        }

        // a listener's failure, an Error too (the heap full for a moment), leaves the others told: passed on, it left
        // every cache after it on a connection gone, told of nothing until its heartbeat (found 2026-12-24 by
        // PostgresListenerExplorationTest)
        @SuppressWarnings("java:S1181") // a listener's Error stops neither the others nor the caller
        private static void notify(Registration registration, Runnable call) {
            try {
                call.run();
            } catch (RuntimeException | Error e) {
                LOGGER.log(Level.WARNING, registration.name + ": Its listener failed", e);
            }
        }

        private void forEachRegistration(java.util.function.Consumer<Registration> action) {
            for (List<Registration> registrations : channels.values()) {
                registrations.forEach(action);
            }
        }

        // under the session's lock only, which a connect holds for as long as it takes (up to its timeout, the server not
        // answering): taken under the lock of all sessions, as before, it held that one meanwhile, and every cache
        // subscribing or closing on any other database waited too (the audit by bug class, 2026-12-14, candidate C:
        // "PostgreSQL's listener blocking under the global session lock"). The session closed with its last
        // registration refuses new ones (register), so it leaves the map of sessions afterwards
        @SuppressWarnings("java:S1181") // an Error out of UNLISTEN does not keep the cache from closing
        void unregister(Registration registration) {
            boolean ended;
            synchronized (this) {
                assert !Thread.holdsLock(SESSIONS) : NESTED_LOCK;
                List<Registration> registrations = channels.get(registration.channel);
                if (registrations != null) {
                    registrations.remove(registration);
                    if (registrations.isEmpty()) {
                        channels.remove(registration.channel);
                        if (held != null && !channels.isEmpty()) {
                            try {
                                held.execute("UNLISTEN " + PostgresTable.quote(registration.channel));
                            } catch (StoreException | Error e) {
                                // the session breaks anyway; or an Error (the heap full for a moment) left the
                                // command unsent or its answer unread, which fails the next command, and that one
                                // connects anew. The close goes on either way: passed on, it failed the cache's
                                // (found 2026-12-24 by PostgresListenerExplorationTest)
                            }
                        }
                    }
                }
                ended = channels.isEmpty() && !closed;
                if (ended) {
                    close();
                }
            }
            if (ended) {
                synchronized (SESSIONS) {
                    SESSIONS.remove(listenerDataSource, this);
                }
            }
        }

        @GuardedBy("this")
        private void close() {
            closed = true;
            if (held != null) {
                held.link.release();
                held = null;
            }
        }
    }
}
