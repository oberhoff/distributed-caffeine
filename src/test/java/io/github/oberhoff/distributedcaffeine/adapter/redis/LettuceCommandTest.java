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

import io.lettuce.core.RedisFuture;
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.ProtocolKeyword;
import io.lettuce.core.output.CommandOutput;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicReference;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a command sends, each time Lettuce sends it.
 *
 * @author Andreas Oberhoff
 */
class LettuceCommandTest {

    // the command as Lettuce would encode it when it sends it
    private final AtomicReference<AsyncCommand<byte[], byte[], String>> dispatched = new AtomicReference<>();

    @SuppressWarnings("unchecked")
    private final RedisClusterAsyncCommands<byte[], byte[]> commands = (RedisClusterAsyncCommands<byte[], byte[]>)
            Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{RedisClusterAsyncCommands.class},
                    (proxy, method, arguments) -> {
                        if (!method.getName().equals("dispatch")) {
                            throw new UnsupportedOperationException(method.getName());
                        }
                        AsyncCommand<byte[], byte[], String> command = new AsyncCommand<>(new Command<>(
                                (ProtocolKeyword) arguments[0], (CommandOutput<byte[], byte[], String>) arguments[1],
                                (CommandArgs<byte[], byte[]>) arguments[2]));
                        dispatched.set(command);
                        return command;
                    });

    private String sent() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            requireNonNull(dispatched.get()).encode(buffer);
            return buffer.toString(US_ASCII);
        } finally {
            buffer.release();
        }
    }

    // a cluster connection sends a command again after a reconnect though its answer was canceled: well-formed, as the
    // connection goes on with the next command, but nothing that could run
    @Test
    void a_command_given_up_is_sent_again_without_its_content() {
        RedisFuture<String> answer = LettuceCommand.dispatch(commands, CommandType.EVALSHA,
                () -> new StatusOutput<>(ByteArrayCodec.INSTANCE),
                arguments -> arguments.add("sha").add(1).addKey("k".getBytes(US_ASCII)));
        String whole = "*4\r\n$7\r\nEVALSHA\r\n$3\r\nsha\r\n$1\r\n1\r\n$1\r\nk\r\n";
        assertThat(sent()).isEqualTo(whole);
        assertThat(sent()).as("sent again while it is waited for").isEqualTo(whole);

        answer.cancel(true);

        assertThat(sent()).isEqualTo("*4\r\n$7\r\nEVALSHA\r\n" + "$0\r\n\r\n".repeat(3));
    }
}
