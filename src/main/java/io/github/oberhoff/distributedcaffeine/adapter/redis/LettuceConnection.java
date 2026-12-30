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

import io.github.oberhoff.distributedcaffeine.adapter.redis.LettuceConnections.Held;
import io.github.oberhoff.distributedcaffeine.adapter.redis.RedisCommandException.Kind;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.cluster.SlotHash;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands;
import io.lettuce.core.cluster.models.partitions.RedisClusterNode;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * One cache's (or one stream reader's) use of a connection through the user's Lettuce client, which its commands share
 * with those of the client's other caches, a reader's not ({@link LettuceConnections}): to a single server (or the
 * primary Sentinel names), or a cluster connection, which routes each command to the node owning its keys' slot and
 * follows the slot when it moves (MOVED, ASK). Every command waits at most the timeout (plus what the command itself
 * may wait, a blocking read's block time) for its answer: Lettuce's own timeout is the client's, shared by every cache
 * on it, and 60 s unless the user set another, so the bound per cache is kept here. A connection that did not answer in
 * time is retired: on a network that silently stopped carrying, it would fail every later command too, and Lettuce only
 * notices that by TCP keepalive, minutes later if ever.
 *
 * @author Andreas Oberhoff
 */
final class LettuceConnection implements AutoCloseable {

    // how far Lettuce's own timeout is set beyond the bound kept here on a connection a blocking command runs on, so
    // that the bound decides
    private static final Duration BEYOND = Duration.ofSeconds(1);

    private final LettuceConnections connections;
    private final Duration timeout;
    // gives the connections back: closes them, or leaves them to the other caches
    private final Runnable leaving;
    private final AtomicBoolean closed = new AtomicBoolean();

    private LettuceConnection(LettuceConnections connections, Duration timeout, Runnable leaving) {
        this.connections = connections;
        this.timeout = timeout;
        this.leaving = leaving;
    }

    // one of its own. opener: connects the user's client (RedisClient or RedisClusterClient) with byte arrays for keys
    // and values
    static LettuceConnection own(Supplier<StatefulConnection<byte[], byte[]>> opener, Duration timeout) {
        LettuceConnections connections = new LettuceConnections(opener);
        return new LettuceConnection(connections, timeout, connections::close);
    }

    // the one the sessions of the client share, for commands that do not block
    static LettuceConnection shared(Object client, Supplier<StatefulConnection<byte[], byte[]>> opener,
                                    Duration timeout) {
        LettuceConnections connections = LettuceConnections.of(client, opener);
        return new LettuceConnection(connections, timeout, () -> LettuceConnections.leave(client, connections));
    }

    // runs a command, waiting at most the timeout for its answer (null where Redis answers nil, as a script may);
    // failures classified
    <T extends @Nullable Object> T run(String what,
                                       Function<RedisClusterAsyncCommands<byte[], byte[]>, RedisFuture<T>> command) {
        return run(what, Duration.ZERO, null, command);
    }

    // the same on the primary serving the key's slot where the connection is a cluster's (a command without the key
    // among its arguments, which a cluster connection would otherwise send anywhere, or everywhere: SCRIPT LOAD, which
    // Kvrocks's replicas refuse); elsewhere, and where the cluster's view names no primary for it, as above
    <T extends @Nullable Object> T run(String what, Duration extra, byte @Nullable [] key,
                                       Function<RedisClusterAsyncCommands<byte[], byte[]>, RedisFuture<T>> command) {
        Held held = connection(what);
        try {
            return run(what, extra, key, command, held);
        } finally {
            connections.release(held);
        }
    }

    private <T extends @Nullable Object> T run(String what, Duration extra, byte @Nullable [] key,
                                               Function<RedisClusterAsyncCommands<byte[], byte[]>,
                                                       RedisFuture<T>> command, Held held) {
        StatefulConnection<byte[], byte[]> used = held.connection;
        Duration bound = timeout.plus(extra);
        if (!extra.isZero()) {
            outlast(used, bound, key);
        }
        RedisFuture<T> future;
        try {
            RedisClusterAsyncCommands<byte[], byte[]> commands = async(used);
            if (key != null && used instanceof StatefulRedisClusterConnection<byte[], byte[]> cluster) {
                RedisClusterNode primary = cluster.getPartitions().getMasterBySlot(SlotHash.getSlot(key));
                if (primary != null) {
                    commands = cluster.getConnection(primary.getNodeId()).async();
                }
            }
            future = command.apply(commands);
        } catch (RuntimeException e) {
            throw classified(what, e, held);
        }
        try {
            return future.get(bound.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            // canceled, or Lettuce sent it once a lost connection is back, for as long as another cache's command keeps
            // the retired one open: a write told as failed came after a later one, and replaced it (found by the review
            // of 2026-12-30). What has left for the server may still run there
            future.cancel(true);
            connections.retire(held);
            throw new RedisCommandException(Kind.TIMEOUT, what + " got no answer within " + bound.toMillis() + " ms",
                    e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            // not sent any more, as after a timeout. It may have been already, and may run: as unknown as a timeout
            future.cancel(true);
            throw new RedisCommandException(Kind.TIMEOUT, what + " was interrupted waiting for its answer", e);
        } catch (ExecutionException e) {
            throw classified(what, e.getCause() != null ? e.getCause() : e, held);
        }
    }

    // a blocking read without a thread waiting for the answer: the future completes, on Lettuce's threads, with the
    // answer or with the command's failure classified, a timeout dropping the connection as above
    <T extends @Nullable Object> CompletableFuture<T> readAsync(Duration block, byte[] key,
                                                                Function<RedisClusterAsyncCommands<byte[], byte[]>,
                                                                        RedisFuture<T>> command) {
        String what = "XREAD";
        Held held;
        RedisFuture<T> future;
        try {
            held = connection(what);
        } catch (RedisCommandException e) {
            return CompletableFuture.failedFuture(e);
        }
        Duration bound = timeout.plus(block);
        try {
            outlast(held.connection, bound, key);
            future = command.apply(async(held.connection));
        } catch (RuntimeException e) {
            RedisCommandException classified = classified(what, e, held);
            connections.release(held);
            return CompletableFuture.failedFuture(classified);
        }
        CompletableFuture<T> bounded = future.toCompletableFuture().orTimeout(bound.toNanos(), TimeUnit.NANOSECONDS);
        return bounded.handle((answer, failure) -> {
            if (failure == null) {
                return answer;
            }
            Throwable cause = failure instanceof CompletionException && failure.getCause() != null
                    ? failure.getCause() : failure;
            if (cause instanceof TimeoutException) {
                connections.retire(held);
                throw new RedisCommandException(Kind.TIMEOUT, what + " got no answer within " + bound.toMillis()
                        + " ms", cause);
            }
            throw classified(what, cause, held);
        }).whenComplete((answer, failure) -> connections.release(held));
    }

    // a blocking command's connection (the feed's reader, a connection of its own): Lettuce's own timeout, the client's,
    // may be no longer than the block time, and then fails every read that finds nothing for that long (found
    // 2026-12-07: a client's 1 s against the feed's 1 s block, its delivery reported lost and a gap revalidated every
    // few seconds while nothing was written). Raised beyond the bound kept here, which decides instead; checked on
    // every command, as a connection opened anew has the client's again. A cluster connection hands the command to its
    // connection to the node serving the key's slot, which times it out by its own setting: raised there too (the
    // reader's cluster connection is its own, and so are its node connections)
    private void outlast(StatefulConnection<byte[], byte[]> used, Duration bound, byte @Nullable [] key) {
        Duration beyond = bound.plus(BEYOND);
        raise(used, beyond);
        if (key != null && used instanceof StatefulRedisClusterConnection<byte[], byte[]> cluster) {
            RedisClusterNode primary = cluster.getPartitions().getMasterBySlot(SlotHash.getSlot(key));
            if (primary == null) {
                return;
            }
            RedisURI uri = primary.getUri();
            try {
                // the connection the command is routed by (a slot's primary, by host and port); opened now if new,
                // as the command would open it
                raise(cluster.getConnectionAsync(uri.getHost(), uri.getPort())
                        .get(timeout.toNanos(), TimeUnit.NANOSECONDS), beyond);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                // the command fails on it as well, and is classified there (a node no longer in the cluster too)
            }
        }
    }

    private static void raise(StatefulConnection<byte[], byte[]> connection, Duration beyond) {
        if (connection.getTimeout().compareTo(beyond) < 0) {
            connection.setTimeout(beyond);
        }
    }

    // the commands of either kind of connection: a cluster connection's route by key, the others' go to its server
    private static RedisClusterAsyncCommands<byte[], byte[]> async(StatefulConnection<byte[], byte[]> connection) {
        if (connection instanceof StatefulRedisClusterConnection<byte[], byte[]> cluster) {
            return cluster.async();
        }
        return ((StatefulRedisConnection<byte[], byte[]>) connection).async();
    }

    private Held connection(String what) {
        if (closed.get()) {
            throw new IllegalStateException("The connection was closed");
        }
        return connections.acquire(what, timeout);
    }

    private RedisCommandException classified(String what, Throwable e, Held held) {
        String message = what + " failed: " + e.getMessage();
        if (e instanceof RedisCommandTimeoutException) {
            // the client's own timeout came first (set lower than the cache's)
            connections.retire(held);
            return new RedisCommandException(Kind.TIMEOUT, message, e);
        }
        if (e instanceof RedisCommandExecutionException) {
            // the server answered with an error: the connection is fine, unless it reaches a replica (READONLY): a
            // primary demoted by a failover, which Lettuce only learns of on connecting, through Sentinel. Redis's
            // Sentinel closes the demoted primary's client connections, which makes Lettuce reconnect; Dragonfly does
            // not (found: every write refused for good after a failover), so the connection is retired here and the
            // next command connects to the primary Sentinel names now
            RedisCommandException answered = RedisCommandException.answered(what, e.getMessage(), e);
            if (RedisCommandException.hasCode(String.valueOf(e.getMessage()), "READONLY")) {
                connections.retire(held);
            }
            return answered;
        }
        // anything else (the connection closed or reset, Netty failing): what was sent may have run
        connections.retire(held);
        return new RedisCommandException(Kind.CONNECTION, message, e);
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            leaving.run();
        }
    }
}
