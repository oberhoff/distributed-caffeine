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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.CommandObject;
import redis.clients.jedis.Connection;
import redis.clients.jedis.RedisProtocol;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A command sent again after its connection broke: the first may have run, whatever the second is answered.
 *
 * @author Andreas Oberhoff
 */
@SuppressWarnings("resource") // the sessions have no connection to give back
class JedisSessionTest {

    @Test
    void a_command_refused_when_sent_again_may_have_run() {
        for (String refused : List.of("LOADING Redis is loading the dataset in memory", "CLUSTERDOWN The cluster is down",
                "READONLY You can't write against a read only replica.", "OOM command not allowed")) {
            JedisSession session = session(new JedisConnectionException("broken"), new JedisDataException(refused));
            assertThatThrownBy(() -> session.eval(RedisScripts.COUNT, List.of("k"), List.of()))
                    .isInstanceOfSatisfying(RedisCommandException.class, e ->
                            assertThat(RedisStore.failure(e, true, "cache", "Redis").isOutcomeUnknown())
                                    .as(refused).isTrue());
        }
        // sent once, nothing ran
        JedisSession session = session(new JedisDataException("LOADING Redis is loading the dataset in memory"));
        assertThatThrownBy(() -> session.eval(RedisScripts.COUNT, List.of("k"), List.of()))
                .isInstanceOfSatisfying(RedisCommandException.class, e ->
                        assertThat(RedisStore.failure(e, true, "cache", "Redis").isOutcomeUnknown())
                                .as(e.toString()).isFalse());
    }

    // a session whose commands fail in turn
    private static JedisSession session(RuntimeException... failures) {
        Deque<RuntimeException> toThrow = new ArrayDeque<>(List.of(failures));
        return new JedisSession(new JedisSession.Source() {
            @Override
            public JedisSession.Lease borrow(@Nullable String key) {
                return new JedisSession.Lease(new Failing(toThrow.remove()), null);
            }

            @Override
            public void changed() {
                // nothing to look at again
            }

            @Override
            public boolean clustered() {
                return false;
            }
        }, Duration.ofSeconds(1));
    }

    private static final class Failing extends Connection {

        private final RuntimeException failure;

        Failing(RuntimeException failure) {
            this.failure = failure;
            this.protocol = RedisProtocol.RESP2;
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
        public <T> T executeCommand(CommandObject<T> commandObject) {
            throw failure;
        }
    }
}
