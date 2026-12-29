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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.oberhoff.distributedcaffeine.adapter.redis.RedisCommandException.Kind;
import io.lettuce.core.api.StatefulConnection;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.IdentityHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * A connection of the user's Lettuce client and the ones replacing it, opened when first needed and anew after one
 * failed. For their commands, all caches of a client share one ({@link #of}, by the client's identity), as Lettuce
 * sends the commands of any number of threads over one connection; until 2026-12-29 each cache had its own, so that 200
 * caches on 50 instances reached Redis's default limit of 10,000 connections (VISION.md, "Connection sharing"). A
 * stream reader has one of its own, which its blocking reads hold.
 * <p>
 * What one cache meets on it must not reach the others:
 * <ul>
 *     <li>A connection that failed is <em>retired</em>: the next command of any cache opens another, once for all, but
 *     the commands still waiting on the old one are left to their answers or their own timeouts, and the last of them
 *     closes it. Closed at once, one cache's short timeout failed the writes of all the others, their outcome
 *     unknown.</li>
 *     <li>Concurrent commands without a connection wait for one attempt to connect, each at most its own timeout, and
 *     share its failure. One after another, each would have waited out the client's connect timeout.</li>
 *     <li>A cache closing leaves it; the last one closes it.</li>
 * </ul>
 *
 * @author Andreas Oberhoff
 */
final class LettuceConnections {

    // one per client while a session uses it; under its own monitor, never held across a call of the library. Not a
    // few: measured 2026-12-29 (LettuceSharingExperimentTest), one carried the most small reads, and 2 to 8 helped only
    // beside values of 10 MB read all the time, which a client of its own keeps apart as well
    private static final IdentityHashMap<Object, LettuceConnections> SHARED = new IdentityHashMap<>();

    private final Supplier<StatefulConnection<byte[], byte[]>> opener;
    // a ReentrantLock rather than a monitor: on Java 21 to 23 a virtual thread waiting for a monitor pins its carrier
    // (JEP 491 lifted it in 24). Never held while connecting
    private final ReentrantLock lock = new ReentrantLock();
    @GuardedBy("lock")
    private @Nullable Held current;
    // the attempt to connect under way, which other commands wait for
    @GuardedBy("lock")
    private @Nullable CompletableFuture<@Nullable Void> connecting;
    @GuardedBy("lock")
    private boolean closed;
    // the sessions using it, where shared; guarded by SHARED (not expressible as @GuardedBy)
    private int sessions;

    // a connection and the commands waiting on it
    static final class Held {

        final StatefulConnection<byte[], byte[]> connection;
        // both guarded by the lock
        private int commands;
        private boolean retired;

        private Held(StatefulConnection<byte[], byte[]> connection) {
            this.connection = connection;
        }
    }

    // opener: connects the user's client (RedisClient or RedisClusterClient) with byte arrays for keys and values
    LettuceConnections(Supplier<StatefulConnection<byte[], byte[]>> opener) {
        this.opener = opener;
    }

    // the client's shared one, for one more session, which leaves it when it closes
    static LettuceConnections of(Object client, Supplier<StatefulConnection<byte[], byte[]>> opener) {
        synchronized (SHARED) {
            LettuceConnections shared = SHARED.computeIfAbsent(client, any -> new LettuceConnections(opener));
            shared.sessions++;
            return shared;
        }
    }

    // a session of the client's closed: the last one closes the connection, and the client is let go of
    static void leave(Object client, LettuceConnections shared) {
        synchronized (SHARED) {
            shared.sessions--;
            if (shared.sessions > 0) {
                return;
            }
            SHARED.remove(client);
        }
        shared.close();
    }

    // the connection for one command, to be released after it; opened if there is none, waiting at most the bound for
    // an attempt another command makes (the own attempt is bounded by the client's connect timeout, 10 s unless the
    // user set another)
    Held acquire(String what, Duration bound) {
        long deadline = System.nanoTime() + bound.toNanos();
        while (true) {
            CompletableFuture<@Nullable Void> attempt;
            boolean own = false;
            lock.lock();
            try {
                if (closed) {
                    throw new IllegalStateException("The connection was closed");
                }
                if (current != null) {
                    current.commands++;
                    return current;
                }
                if (connecting == null) {
                    connecting = new CompletableFuture<>();
                    own = true;
                }
                attempt = connecting;
            } finally {
                lock.unlock();
            }
            if (own) {
                return connect(what, attempt);
            }
            await(what, attempt, deadline - System.nanoTime());
        }
    }

    @SuppressWarnings({"java:S1181", "FutureReturnValueIgnored"}) // an Error too ends the attempt others wait for
    private Held connect(String what, CompletableFuture<@Nullable Void> attempt) {
        StatefulConnection<byte[], byte[]> opened;
        try {
            opened = opener.get();
        } catch (RuntimeException | Error e) {
            ended(null);
            attempt.completeExceptionally(e);
            if (e instanceof Error error) {
                throw error;
            }
            throw failed(what, e);
        }
        Held held = new Held(opened);
        held.commands = 1;
        boolean kept = ended(held);
        attempt.complete(null);
        if (!kept) {
            // closed while connecting
            opened.closeAsync();
            throw new IllegalStateException("The connection was closed");
        }
        return held;
    }

    // ends the attempt to connect: the connection it got, if any, becomes the current one. False where all was closed
    // meanwhile
    private boolean ended(@Nullable Held held) {
        lock.lock();
        try {
            connecting = null;
            if (closed) {
                return false;
            }
            current = held;
            return true;
        } finally {
            lock.unlock();
        }
    }

    private static void await(String what, CompletableFuture<@Nullable Void> attempt, long nanos) {
        try {
            attempt.get(Math.max(0, nanos), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RedisCommandException(Kind.TIMEOUT, what + " was interrupted waiting for a connection", e);
        } catch (TimeoutException e) {
            throw new RedisCommandException(Kind.CONNECTION, what + " could not connect: no connection in time", e);
        } catch (ExecutionException e) {
            throw failed(what, e.getCause() != null ? e.getCause() : e);
        }
    }

    private static RedisCommandException failed(String what, Throwable e) {
        return new RedisCommandException(Kind.CONNECTION, what + " could not connect: " + e.getMessage(), e);
    }

    // a connection that failed, or did not answer in time: no further command takes it, unless another retired it
    // already. Called by a command still holding it
    @SuppressWarnings("ReferenceEquality") // the same connection, not an equal one
    void retire(Held held) {
        lock.lock();
        try {
            if (current == held) {
                current = null;
            }
            held.retired = true;
        } finally {
            lock.unlock();
        }
    }

    // a command is over. The last one on a retired connection closes it, without waiting, as a silent one would not
    // answer
    @SuppressWarnings("FutureReturnValueIgnored")
    void release(Held held) {
        boolean last;
        lock.lock();
        try {
            held.commands--;
            last = held.retired && held.commands == 0;
        } finally {
            lock.unlock();
        }
        if (last) {
            held.connection.closeAsync();
        }
    }

    // closed at once, failing the commands still waiting on it
    void close() {
        Held open;
        lock.lock();
        try {
            closed = true;
            open = current;
            current = null;
        } finally {
            lock.unlock();
        }
        if (open != null) {
            open.connection.close();
        }
    }
}
