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

import io.github.oberhoff.distributedcaffeine.spi.DriverErrorContractTest;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.lettuce.core.RedisBusyException;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisLoadingException;
import io.lettuce.core.RedisReadOnlyException;
import io.lettuce.core.api.StatefulRedisConnection;
import org.junit.jupiter.api.Nested;
import org.redisson.api.RFuture;
import org.redisson.client.RedisClusterDownException;
import org.redisson.client.RedisConnectionException;
import org.redisson.client.RedisException;
import org.redisson.client.RedisOutOfMemoryException;
import org.redisson.client.RedisReadonlyException;
import org.redisson.client.RedisTimeoutException;
import org.redisson.client.RedisTryAgainException;
import org.redisson.client.WriteRedisConnectionException;
import redis.clients.jedis.CommandObject;
import redis.clients.jedis.CommandObjects;
import redis.clients.jedis.Connection;
import redis.clients.jedis.RedisProtocol;
import redis.clients.jedis.exceptions.JedisAccessControlException;
import redis.clients.jedis.exceptions.JedisBusyException;
import redis.clients.jedis.exceptions.JedisClusterException;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * The errors of Redis, as each client library reports them.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings({"java:S2187", // the tests are inherited, one nested class for each client library
        "resource"}) // nothing real is connected
class RedisDriverErrorTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    // the server's answers, the same for every client library
    private static final String READONLY = "READONLY You can't write against a read only replica.";
    private static final String LOADING = "LOADING Redis is loading the dataset in memory";
    private static final String BUSY = "BUSY Redis is busy running a script.";
    private static final String TRYAGAIN = "TRYAGAIN Multiple keys request during rehashing of slot";
    private static final String CLUSTERDOWN = "CLUSTERDOWN The cluster is down";
    private static final String OOM = "OOM command not allowed when used memory > 'maxmemory'.";
    private static final String OOM_IN_A_SCRIPT = "ERR Error running script (call to f_1): @user_script:1: "
            + "@user_script: 1: -OOM command not allowed when used memory > 'maxmemory'.";
    private static final String READONLY_IN_A_SCRIPT = "ERR Error running script (call to f_1): @user_script:1: "
            + "@user_script: 1: -READONLY You can't write against a read only replica.";
    private static final String NOPERM = "NOPERM No permissions to access a key";
    private static final String WRONGPASS = "WRONGPASS invalid username-password pair or user is disabled.";
    private static final String NOAUTH = "NOAUTH Authentication required.";

    abstract static class Bound extends DriverErrorContractTest {

        // an error the server answered, as the client library throws it
        protected abstract Exception answered(String error);

        // a command that fails with the error, through the binding
        protected abstract Object run(Exception error);

        protected final void answers(Situation situation, String... errors) {
            Exception[] reported = new Exception[errors.length];
            for (int index = 0; index < errors.length; index++) {
                reported[index] = answered(errors[index]);
            }
            reported(situation, reported);
        }

        @Override
        protected void errors() {
            never(Situation.ROLLED_BACK, "a script runs alone, nothing is locked");
            answers(Situation.DEMOTED, READONLY, READONLY_IN_A_SCRIPT);
            answers(Situation.RESTARTING, LOADING, BUSY, TRYAGAIN, CLUSTERDOWN);
            answers(Situation.VALUE_REFUSED, NOPERM);
            answers(Situation.NO_ROOM, OOM, OOM_IN_A_SCRIPT);
            answers(Situation.CREDENTIALS_REFUSED, WRONGPASS, NOAUTH);
            never(Situation.POOL_EXHAUSTED, "told as a connection not opened, or as no answer");
            never(Situation.UNUSABLE, "nothing to create, and a command refused is told as of this call alone");
        }

        // a client library sends a command on connecting, and tells both alike
        @Override
        protected boolean tellsNotConnected() {
            return false;
        }

        @Override
        protected Store failing(Situation situation, Exception error) {
            RedisSession session = session(error);
            return new RedisStore(driver(session), session, new RedisKeys("cache", "d"), "Redis",
                    Duration.ofSeconds(1));
        }

        @Override
        protected Runnable opening(Situation situation, Exception error) {
            return () -> RedisAdapter.newBuilder(driver(session(error)), "cache").build()
                    .createStore(new StoreSettings(Format.TEXT, Format.TEXT, TIMEOUT));
        }

        private RedisSession session(Exception error) {
            return fake(RedisSession.class, (method, arguments) ->
                    method.equals("eval") || method.equals("server") ? run(error) : null);
        }

        private static RedisDriver driver(RedisSession session) {
            return new RedisDriver(session) {
                @Override
                RedisSession open(Duration timeout) {
                    return session;
                }
            };
        }
    }

    @Nested
    class Jedis extends Bound {

        @Override
        protected void errors() {
            super.errors();
            reported(Situation.CONNECTION_LOST, new JedisConnectionException("Unexpected end of stream."));
            reported(Situation.NOT_CONNECTED, new JedisConnectionException("Failed to connect to any host",
                    new IOException("Connection refused")));
            reported(Situation.NO_ANSWER, new JedisConnectionException("Read timed out",
                    new SocketTimeoutException("Read timed out")));
            never(Situation.DRIVER_FAILS, "taken for a connection lost, the connection given up (JedisSession#run)");
        }

        @Override
        protected Exception answered(String error) {
            return error.startsWith("CLUSTERDOWN") ? new JedisClusterException(error)
                    : error.startsWith("BUSY") ? new JedisBusyException(error)
                    : error.equals(WRONGPASS) || error.equals(NOAUTH) || error.equals(NOPERM)
                    ? new JedisAccessControlException(error) : new JedisDataException(error);
        }

        @Override
        protected Object run(Exception error) {
            return JedisSession.run(new Connection() {
                {
                    protocol = RedisProtocol.RESP2;
                }

                @Override
                public int getSoTimeout() {
                    return 0;
                }

                @Override
                public void setSoTimeout(int soTimeout) {
                    // not connected
                }

                @Override
                public <T> T executeCommand(CommandObject<T> command) {
                    throw (RuntimeException) error;
                }
            }, TIMEOUT, "a script", CommandObjects::ping, true);
        }
    }

    @Nested
    class Lettuce extends Bound {

        @Override
        protected void errors() {
            super.errors();
            reported(Situation.CONNECTION_LOST, new io.lettuce.core.RedisException("Connection closed"),
                    new IOException("Connection reset by peer"));
            reported(Situation.NOT_CONNECTED, new io.lettuce.core.RedisConnectionException("Unable to connect"));
            reported(Situation.NO_ANSWER, new RedisCommandTimeoutException("Command timed out after 5 second(s)"));
            never(Situation.DRIVER_FAILS, "taken for a connection lost (LettuceConnection#classified)");
        }

        @Override
        protected Exception answered(String error) {
            return error.startsWith("BUSY") ? new RedisBusyException(error)
                    : error.startsWith("LOADING") ? new RedisLoadingException(error)
                    : error.startsWith("READONLY") ? new RedisReadOnlyException(error)
                    : new RedisCommandExecutionException(error);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected Object run(Exception error) {
            LettuceConnection connection = LettuceConnection.own(() -> fake(StatefulRedisConnection.class,
                    (method, arguments) -> method.equals("closeAsync") ? CompletableFuture.completedFuture(null)
                            : null), TIMEOUT);
            Function<Object, RedisFuture<Object>> command = commands -> fake(RedisFuture.class, (method, arguments) ->
                    switch (method) {
                        case "toCompletableFuture" -> CompletableFuture.failedFuture(error);
                        case "get" -> CompletableFuture.failedFuture(error).get();
                        default -> null;
                    });
            return connection.run("a script", command::apply);
        }
    }

    @Nested
    class Redisson extends Bound {

        @Override
        protected void errors() {
            super.errors();
            reported(Situation.CONNECTION_LOST, new IOException("Connection reset by peer"),
                    new WriteRedisConnectionException("Unable to write command into connection!",
                            new IOException("Broken pipe")));
            reported(Situation.NOT_CONNECTED, new RedisConnectionException("Unable to connect to Redis server"));
            reported(Situation.NO_ANSWER, new RedisTimeoutException("Command execution timeout"));
            never(Situation.DRIVER_FAILS, "taken for a connection lost (RedissonSession#classified)");
        }

        @Override
        protected Exception answered(String error) {
            return error.startsWith("READONLY") ? new RedisReadonlyException(error)
                    : error.startsWith("LOADING") ? new org.redisson.client.RedisLoadingException(error)
                    : error.startsWith("BUSY") ? new org.redisson.client.RedisBusyException(error)
                    : error.startsWith("TRYAGAIN") ? new RedisTryAgainException(error)
                    : error.startsWith("CLUSTERDOWN") ? new RedisClusterDownException(error)
                    : error.startsWith("OOM") ? new RedisOutOfMemoryException(error) : new RedisException(error);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected Object run(Exception error) {
            return RedissonSession.await(fake(RFuture.class, (method, arguments) ->
                    method.equals("toCompletableFuture") ? CompletableFuture.failedFuture(error) : null), TIMEOUT,
                    "a script");
        }
    }
}
