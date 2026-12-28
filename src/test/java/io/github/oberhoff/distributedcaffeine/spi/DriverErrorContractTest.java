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
package io.github.oberhoff.distributedcaffeine.spi;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * What a driver's error tells the cache, one table for every adapter: what went wrong decides it, not the database. Each
 * adapter names the errors its drivers report for each situation, or says why there is none, so that a situation thought
 * of for one database is asked of every other. No server is needed: the driver is a fake that fails.
 * <p>
 * The audit's second round (2026-12-25) found several by reading (a PostgreSQL primary demoted or restarting taken for
 * a failure for good, a Redis command refused when sent again taken for not applied), each known for another database.
 *
 * @author Andreas Oberhoff
 */
public abstract class DriverErrorContractTest {

    /**
     * What went wrong, and what the cache has to be told of it.
     */
    protected enum Situation {
        /** The server gave this statement up for another one's sake (a deadlock, a lock not released), undoing it. */
        ROLLED_BACK(Unknown.NO, true, true),
        /** The server no longer is the primary: the next attempt may reach the one that is. */
        DEMOTED(Unknown.NO, true, false),
        /** The server shuts down, or is not ready yet. Where a driver tells it as a connection lost, that is as good. */
        RESTARTING(Unknown.EITHER, true, false),
        /** The connection broke after the statement was sent. */
        CONNECTION_LOST(Unknown.YES, true, false),
        /** No connection could be opened. */
        NOT_CONNECTED(Unknown.NO, true, false),
        /** The pool had no connection for its whole timeout: again would wait as long again. */
        POOL_EXHAUSTED(Unknown.NO, false, false),
        /** No answer within the timeout: again would wait as long again. */
        NO_ANSWER(Unknown.YES, false, false),
        /** What this call carries is not taken. */
        VALUE_REFUSED(Unknown.NO, false, true),
        /** The disk or the memory is full. */
        NO_ROOM(Unknown.NO, false, true),
        /** The user or the password is refused. */
        CREDENTIALS_REFUSED(Unknown.NO, false, false),
        /** The table is gone, or the statement not understood: no other call fares better. */
        UNUSABLE(Unknown.NO, false, false),
        /** The driver fails as it should not (a bug of its own): whatever became of a write. */
        DRIVER_FAILS(Unknown.YES, false, false);

        private final Unknown unknown;
        private final boolean retryable;
        private final boolean refusal;

        Situation(Unknown unknown, boolean retryable, boolean refusal) {
            this.unknown = unknown;
            this.retryable = retryable;
            this.refusal = refusal;
        }
    }

    // whether a write may have applied
    private enum Unknown {
        YES, NO, EITHER
    }

    private static final Write WRITE = write("h");
    // whether opening a store is worth another attempt; the others cannot meet it (nothing of the user's is written)
    private static final Map<Situation, Boolean> OPENING = Map.of(Situation.ROLLED_BACK, true, Situation.DEMOTED, true,
            Situation.RESTARTING, true, Situation.CONNECTION_LOST, true, Situation.NOT_CONNECTED, true,
            Situation.POOL_EXHAUSTED, true, Situation.NO_ANSWER, true, Situation.CREDENTIALS_REFUSED, false,
            Situation.UNUSABLE, false);

    private final Map<Situation, List<Exception>> errors = new EnumMap<>(Situation.class);
    private final Set<Situation> impossible = EnumSet.noneOf(Situation.class);
    // the fake SQL connection's state: whether it commits by itself, and whether a transaction is open on it
    private boolean autoCommit = true;
    private boolean transactionOpen;

    /**
     * Names the errors, by {@link #reported(Situation, Exception...)} and {@link #never(Situation, String)}.
     */
    protected abstract void errors();

    /**
     * Returns a store whose driver fails with the error, at every call or, for one that is about connecting, on
     * connecting.
     */
    protected abstract Store failing(Situation situation, Exception error);

    /**
     * Returns the opening of a store (its table or collection checked or created) with a driver failing as {@link
     * #failing(Situation, Exception)} does.
     */
    protected abstract Runnable opening(Situation situation, Exception error);

    /**
     * Returns the errors by which connecting tells the user, the password or the database refused, also behind a pool's
     * timeout; none where the store's opening does not connect.
     */
    protected List<Exception> refusedOnConnecting() {
        return List.of();
    }

    /**
     * Returns the network timeout in milliseconds a store with the given operation timeout sets on its connection, or 1
     * where its driver takes none in milliseconds.
     */
    @SuppressWarnings("java:S1172") // for the adapters overriding it
    protected long networkTimeout(Duration operationTimeout) {
        return 1;
    }

    /**
     * Returns what a fake SQL connection answers about its transaction, and its statements by failing with the error. No
     * failure may leave a transaction open: the connection goes back to a pool of the user's, which may hand it out
     * as it is, and the adapter would refuse it from then on as one inside a transaction of the caller (that nothing
     * noticed where it was left open was found by the blind-spot measurement, 2026-12-27).
     */
    protected final @Nullable Object session(String method, @Nullable Object[] arguments, Exception error)
            throws Exception {
        if (method.startsWith("execute")) {
            transactionOpen = !autoCommit;
            throw error;
        }
        switch (method) {
            case "getAutoCommit" -> {
                return autoCommit;
            }
            case "setAutoCommit" -> {
                autoCommit = Boolean.TRUE.equals(arguments[0]);
                transactionOpen = false;
            }
            case "commit", "rollback" -> transactionOpen = false;
            default -> {
                // nothing about the transaction
            }
        }
        return null;
    }

    /**
     * Returns whether the drivers tell a connection never opened from one that broke. Where they do not, a write is told
     * as of unknown outcome, which is safe, but not tried again.
     */
    protected boolean tellsNotConnected() {
        return true;
    }

    protected final void reported(Situation situation, Exception... reported) {
        errors.put(situation, List.of(reported));
    }

    /**
     * States why a situation does not occur, for the reader.
     */
    @SuppressWarnings("unused")
    protected final void never(Situation situation, String reason) {
        impossible.add(situation);
    }

    @Test
    void every_situation_is_named_or_impossible() {
        errors();
        assertThat(Situation.values()).allSatisfy(situation ->
                assertThat(errors.containsKey(situation)).as(situation.name()).isNotEqualTo(impossible.contains(situation)));
    }

    @TestFactory
    Stream<DynamicTest> an_error_tells_what_went_wrong() {
        errors();
        return errors.entrySet().stream().flatMap(entry -> entry.getValue().stream().flatMap(error -> Stream.of(
                DynamicTest.dynamicTest(name(entry.getKey(), error, "a read"), () -> check(entry.getKey(), error, false,
                        store -> store.read(List.of("h"), Duration.ofHours(1)))),
                DynamicTest.dynamicTest(name(entry.getKey(), error, "a write"), () -> check(entry.getKey(), error, true,
                        store -> store.write(List.of(WRITE)))),
                DynamicTest.dynamicTest(name(entry.getKey(), error, "a batch"), () -> check(entry.getKey(), error, true,
                        store -> store.write(List.of(WRITE, write("i"))))))));
    }

    // What passes by itself is worth another attempt as a store is opened too, whatever the calls make of it: else a
    // cache built at that moment is refused, and one started without its store waits minutes for its next attempt. What
    // needs a person is told at once (found by this table, 2026-12-27: PostgreSQL, MariaDB and MySQL took a deadlock, a
    // primary demoted and a server without a free connection for the setup's)
    @TestFactory
    Stream<DynamicTest> an_error_on_opening_the_store_is_tried_again_where_it_passes() {
        errors();
        return errors.entrySet().stream().filter(entry -> OPENING.containsKey(entry.getKey()))
                .flatMap(entry -> entry.getValue().stream().map(error -> DynamicTest.dynamicTest(
                        name(entry.getKey(), error, "opening"), () -> {
                            connect(true);
                            Throwable failure = catchThrowable(() -> opening(entry.getKey(), error).run());
                            assertThat(failure).isInstanceOfSatisfying(StoreException.class, told ->
                                    assertThat(told.isRetryable()).as("retryable: " + told)
                                            .isEqualTo(OPENING.get(entry.getKey())));
                            checkConnection(true);
                        })));
    }

    // Refused for good while connecting, though told like a connection not opened: a person is needed, so told at once.
    // Taken for what passes, a wrong password had the cache wait for its store (the breakages of 2026-12-28)
    @TestFactory
    Stream<DynamicTest> credentials_refused_on_opening_the_store_are_told_at_once() {
        return refusedOnConnecting().stream().map(error -> DynamicTest.dynamicTest(error.toString(), () -> {
            connect(true);
            assertThat(catchThrowable(() -> opening(Situation.NOT_CONNECTED, error).run()))
                    .isInstanceOfSatisfying(StoreException.class, told ->
                            assertThat(told.isRetryable()).as("retryable: " + told).isFalse());
        }));
    }

    // 0 is no timeout to a driver: the call would wait for good
    @Test
    void an_operation_timeout_below_a_millisecond_is_one() {
        assertThat(networkTimeout(Duration.ofNanos(1))).isEqualTo(1);
    }

    private static String name(Situation situation, Exception error, String call) {
        return situation + ", " + call + ": " + error;
    }

    private interface Call {
        void on(Store store);
    }

    // with connections that commit by themselves, and with ones that do not (a pool set up so)
    private void check(Situation situation, Exception error, boolean write, Call call) {
        for (boolean committing : new boolean[]{true, false}) {
            connect(committing);
            checkTold(situation, error, write, call);
            checkConnection(committing);
        }
    }

    private void connect(boolean committing) {
        autoCommit = committing;
        transactionOpen = false;
    }

    private void checkConnection(boolean committing) {
        assertThat(transactionOpen).as("a transaction left open, auto-commit " + committing).isFalse();
        assertThat(autoCommit).as("auto-commit as it came").isEqualTo(committing);
    }

    private void checkTold(Situation situation, Exception error, boolean write, Call call) {
        Throwable failure;
        try (Store store = failing(situation, error)) {
            failure = catchThrowable(() -> call.on(store));
        }
        assertThat(failure).isInstanceOfSatisfying(StoreException.class, told -> {
            assertThat(told.isRetryable()).as("retryable: " + told).isEqualTo(situation.retryable);
            assertThat(told.isRefusal()).as("refusal: " + told).isEqualTo(situation.refusal);
            if (!write) {
                assertThat(told.isOutcomeUnknown()).as("outcome unknown of a read: " + told).isFalse();
            } else if (situation.unknown != Unknown.EITHER
                    && (situation != Situation.NOT_CONNECTED || tellsNotConnected())) {
                assertThat(told.isOutcomeUnknown()).as("outcome unknown: " + told)
                        .isEqualTo(situation.unknown == Unknown.YES);
            }
            assertThat(told).as("the driver's error is told").hasStackTraceContaining(error.getClass().getName());
        });
    }

    private static Write write(String hash) {
        byte[] bytes = hash.getBytes(StandardCharsets.UTF_8);
        return Write.value(hash, bytes, bytes, 1);
    }

    /**
     * What a faked object answers to a call: an exception thrown is the driver's, {@code null} for nothing special.
     */
    protected interface Answer {
        @Nullable Object to(String method, @Nullable Object[] arguments) throws Throwable;
    }

    /**
     * Returns an object of a driver's interface: what is not answered specially gives nothing, zero, false, the object
     * itself where its own type is asked for, or another such object.
     */
    @SuppressWarnings("ReferenceEquality") // what equals of a proxy means
    protected static <T> T fake(Class<T> type, Answer answer) {
        return type.cast(Proxy.newProxyInstance(DriverErrorContractTest.class.getClassLoader(), new Class<?>[]{type},
                (proxy, method, arguments) -> {
                    Object[] given = arguments == null ? new Object[0] : arguments;
                    Object special = answer.to(method.getName(), given);
                    Class<?> asked = method.getReturnType();
                    if (special != null) {
                        return special;
                    }
                    if (asked == boolean.class) {
                        return method.getName().equals("equals") && proxy == given[0];
                    }
                    if (asked == int.class) {
                        return method.getName().equals("hashCode") ? System.identityHashCode(proxy) : 0;
                    }
                    if (asked == long.class) {
                        return 0L;
                    }
                    if (asked == type) {
                        return proxy;
                    }
                    return asked.isInterface() && asked.getName().matches("(java\\.sql|com\\.mongodb)\\..*")
                            ? fake(asked, answer) : null;
                }));
    }
}
