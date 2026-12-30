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
import io.lettuce.core.output.CommandOutput;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;
import io.netty.buffer.ByteBuf;
import org.jspecify.annotations.Nullable;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Commands with an answer of several values, sent so that Lettuce may send them again. It does so by itself once a
 * connection lost is back, for every command not answered yet, and goes on filling the output it began: after an answer
 * cut off in the middle, the whole second answer is read into the first one's beginning (found 2026-12-26 by a nightly:
 * a script's answer nested in its own first list; a stream's name taken for an entry's id). Here every sending begins
 * an output of its own.
 * <p>
 * And a command given up (its answer canceled after a timeout) is not sent again: a write told as failed ran after a
 * later one and replaced it (found by the review of 2026-12-30). Lettuce leaves out a canceled command by itself, but
 * not on a cluster connection, whose commands do not know of it.
 *
 * @author Andreas Oberhoff
 */
final class LettuceCommand {

    private LettuceCommand() {
    }

    // outputs: a new, empty output per sending; arguments: adds the command's arguments
    static <T extends @Nullable Object> RedisFuture<T> dispatch(RedisClusterAsyncCommands<byte[], byte[]> commands,
                                                                ProtocolKeyword type,
                                                                Supplier<CommandOutput<byte[], byte[], T>> outputs,
                                                                Consumer<CommandArgs<byte[], byte[]>> arguments) {
        Output<T> output = new Output<>(outputs);
        Arguments sent = new Arguments(output::begin);
        arguments.accept(sent);
        RedisFuture<T> answer = commands.dispatch(type, output, sent);
        sent.answer.set(answer);
        return answer;
    }

    // encoded each time the command is sent, and on no other occasion
    private static final class Arguments extends CommandArgs<byte[], byte[]> {

        private final Runnable sending;
        private final AtomicReference<@Nullable Future<?>> answer = new AtomicReference<>();

        Arguments(Runnable sending) {
            super(ByteArrayCodec.INSTANCE);
            this.sending = sending;
        }

        @Override
        public void encode(ByteBuf target) {
            Future<?> awaited = answer.get();
            if (awaited != null && awaited.isCancelled()) {
                // the command's name and their number are written already: sent empty, which a script call is refused
                // for, an answer nobody waits for. Failing here, Lettuce closes the connection
                for (int i = 0; i < count(); i++) {
                    target.writeCharSequence("$0\r\n\r\n", StandardCharsets.US_ASCII);
                }
                return;
            }
            sending.run();
            super.encode(target);
        }

        // Lettuce's encodes them as well, which would throw away an answer being read
        @Override
        public String toString() {
            return "Arguments";
        }
    }

    // hands everything on to the output of the last sending
    private static final class Output<T extends @Nullable Object> extends CommandOutput<byte[], byte[], T> {

        private final Supplier<CommandOutput<byte[], byte[], T>> outputs;
        // begun on the thread sending, filled on the connection's: another one's after a reconnect
        private final AtomicReference<CommandOutput<byte[], byte[], T>> current;

        Output(Supplier<CommandOutput<byte[], byte[], T>> outputs) {
            this(outputs, outputs.get());
        }

        private Output(Supplier<CommandOutput<byte[], byte[], T>> outputs, CommandOutput<byte[], byte[], T> first) {
            super(ByteArrayCodec.INSTANCE, first.get());
            this.outputs = outputs;
            this.current = new AtomicReference<>(first);
        }

        void begin() {
            current.set(outputs.get());
        }

        @Override
        public T get() {
            return current.get().get();
        }

        @Override
        public void set(@Nullable ByteBuffer bytes) {
            current.get().set(bytes);
        }

        @Override
        public void setSingle(@Nullable ByteBuffer bytes) {
            current.get().setSingle(bytes);
        }

        @Override
        public void setBigNumber(@Nullable ByteBuffer bytes) {
            current.get().setBigNumber(bytes);
        }

        @Override
        public void set(long integer) {
            current.get().set(integer);
        }

        @Override
        public void set(double number) {
            current.get().set(number);
        }

        @Override
        public void set(boolean value) {
            current.get().set(value);
        }

        @Override
        public void setError(ByteBuffer error) {
            current.get().setError(error);
        }

        @Override
        public void setError(String error) {
            current.get().setError(error);
        }

        @Override
        public boolean hasError() {
            return current.get().hasError();
        }

        @Override
        public @Nullable String getError() {
            return current.get().getError();
        }

        @Override
        public void complete(int depth) {
            current.get().complete(depth);
        }

        @Override
        public void multi(int count) {
            current.get().multi(count);
        }

        @Override
        public void multiArray(int count) {
            current.get().multiArray(count);
        }

        @Override
        public void multiPush(int count) {
            current.get().multiPush(count);
        }

        @Override
        public void multiMap(int count) {
            current.get().multiMap(count);
        }

        @Override
        public void multiSet(int count) {
            current.get().multiSet(count);
        }

        @Override
        public String toString() {
            return current.get().toString();
        }
    }
}
