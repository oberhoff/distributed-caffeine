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

import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * What the listening sessions of one listener data source need from pgjdbc and from threads ({@link PostgresListener}):
 * a connection taken over and listening, its stream's messages, the reading thread and the waits for an answer or a
 * probe. The driver's ({@link PostgresDriverSessions}) runs on pgjdbc; a test's runs the listener on one thread, step
 * by step (PostgresListenerExplorationTest).
 *
 * @author Andreas Oberhoff
 */
interface PostgresSessions {

    // what a round of the reading loop did: read a message, found none for now (a moment's pause), or ended with the
    // connection
    enum Round { READ, IDLE, STOP }

    // a connection of the listener's data source, listening on the channels once its LISTENs committed, its stream
    // taken over; fails with a StoreException, the connection let go of
    Link connect(Collection<String> channels);

    // runs the reading loop, round after round until one ends it
    void start(String name, Supplier<Round> round);

    // waits for an answer or a probe the reading loop completes, at most the timeout
    void await(CompletableFuture<?> answered, Duration timeout) throws InterruptedException, ExecutionException,
            TimeoutException;

    // sends a notification through a cache's own data source, committed once this returns, its statements bounded by
    // the timeout; fails with a StoreException
    @FunctionalInterface
    interface Notifier {

        void notify(String channel, String payload, Duration timeout);
    }

    // a backend message the listener reads; every other kind is skipped
    sealed interface Message permits Notification, Ready, Failure {
    }

    // a NotificationResponse: the notifying backend's process id, the channel and the payload
    record Notification(int sender, String channel, @Nullable String payload) implements Message {
    }

    // a ReadyForQuery: the oldest command sent is answered
    record Ready() implements Message {
    }

    // an ErrorResponse: its message and SQL state
    record Failure(String error) implements Message {
    }

    // a connection taken over: its backend's process id, what arrived before the stream was taken over, the stream's
    // next message (null if none is there for now, which only a test's has), a simple query sent, letting go of it
    interface Link {

        int pid();

        List<Notification> early();

        @Nullable Message receive() throws IOException;

        void send(String sql) throws IOException;

        // never fails, whatever closing it meets: a loss is told after it, and a connect's own failure thrown
        void release();
    }
}
