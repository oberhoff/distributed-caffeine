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
package io.github.oberhoff.distributedcaffeine;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The store guard, as in 0.7.x (measured and tested): it opens after 3 consecutive failures; while
 * open, store calls are refused at once instead of waiting for timeouts; after 1 s the next call goes through as the
 * probe; a successful call, or the maintenance worker's success, closes it. Reads are guarded as well as writes. A call
 * the store answered with a refusal ({@link StoreException#isRefusal()}) counts like a successful one: the store is
 * there, and one value it does not take must not shut it for every other key.
 * <p>
 * And the retries (VISION.md, "Write retries"): a store does not retry, it classifies its failures; a call is tried up
 * to 3 times with jitter (20 ms base) while the failure is retryable and repeating the call is safe: always for reads
 * and every write but the unconditional put, for which an unknown outcome is final (a repetition could overwrite a
 * newer write of another instance). A write whose outcome was unknown in any attempt stays unknown. Anything else a
 * store throws is a failure that is not retryable, a write's outcome unknown. One logical call counts once, for the
 * guard and in the stats.
 *
 * @author Andreas Oberhoff
 */
final class InternalStoreGuard {

    static final int THRESHOLD = 3;
    static final long SUSPENSION_NANOS = TimeUnit.SECONDS.toNanos(1);
    static final int ATTEMPTS = 3;
    private static final long BACKOFF_MILLIS = 20;
    private static final System.Logger LOGGER = System.getLogger(DistributedCaffeine.class.getPackageName());

    // what a call does, which decides whether repeating it is safe
    enum Operation {
        READ, READ_ONCE, WRITE, PUT
    }

    private final String name;
    private final InternalStatsCounter stats;
    private final InternalEnvironment environment;
    @GuardedBy("this")
    private int failures;
    @GuardedBy("this")
    private boolean open;
    @GuardedBy("this")
    private boolean probing;
    @GuardedBy("this")
    private long openedAt;

    // environment: the timing of calls, the suspension and the back-off
    // name: the cache's, for its log messages (Adapter#toString)
    InternalStoreGuard(String name, InternalStatsCounter stats, InternalEnvironment environment) {
        this.name = name;
        this.stats = stats;
        this.environment = environment;
    }

    // a read call (values or versions), timed and counted
    <T> T read(Supplier<T> call) {
        return call(call, Operation.READ, () -> {
        });
    }

    // a read call tried once, whatever the failure: for a call that fails the same way when repeated at once, such as
    // a count outlasting the timeout (InternalCore#countStoreValues); timed and counted as a read
    <T> T readOnce(Supplier<T> call) {
        return call(call, Operation.READ_ONCE, () -> {
        });
    }

    // a write call that may be repeated (conditional writes, invalidations), timed and counted
    <T> T write(Supplier<T> call) {
        return call(call, Operation.WRITE, () -> {
        });
    }

    // as write, telling the caller before each repetition of an attempt whose outcome was unknown: a conditional write
    // repeated after its first attempt landed is refused by its own row
    <T> T write(Supplier<T> call, Runnable repeatingUnknown) {
        return call(call, Operation.WRITE, repeatingUnknown);
    }

    // the unconditional put, timed and counted: not repeated once its outcome is unknown
    <T> T put(Supplier<T> call) {
        return call(call, Operation.PUT, () -> {
        });
    }

    private <T> T call(Supplier<T> call, Operation operation, Runnable repeatingUnknown) {
        assert !InternalCore.insideCaffeine() : "a store call in one of Caffeine's calls into the core, under its lock";
        admit();
        boolean write = write(operation);
        long start = environment.nanoTime();
        T result;
        boolean judged = false;
        try {
            result = retrying(call, operation, repeatingUnknown);
            success();
            judged = true;
        } catch (StoreException e) {
            failure(e);
            judged = true;
            stats.increment(InternalStatsCounter.Counter.STORE_FAILURE);
            if (write && e.isOutcomeUnknown()) {
                stats.increment(InternalStatsCounter.Counter.UNKNOWN_OUTCOME);
            }
            throw e;
        } finally {
            if (!judged) {
                unjudged();
            }
            stats.increment(write ? InternalStatsCounter.Counter.STORE_WRITE : InternalStatsCounter.Counter.STORE_READ);
            stats.add(write ? InternalStatsCounter.Counter.STORE_WRITE_TIME
                    : InternalStatsCounter.Counter.STORE_READ_TIME, environment.nanoTime() - start);
        }
        return result;
    }

    // a call ended by neither an answer nor a failure of the store: an Error (the heap full for a moment). It says
    // nothing about the store, so the next call may probe in its place; otherwise the guard would stay open, waiting
    // for a probe that is over
    private synchronized void unjudged() {
        probing = false;
    }

    // the call with the retries, unguarded (maintenance calls the store this way: it is how the guard learns that the
    // store answers again)
    <T> T retrying(Supplier<T> call, Operation operation) {
        return retrying(call, operation, () -> {
        });
    }

    private <T> T retrying(Supplier<T> call, Operation operation, Runnable repeatingUnknown) {
        boolean unknown = false;
        for (int attempt = 1; ; attempt++) {
            StoreException failure;
            try {
                return call.get();
            } catch (StoreException e) {
                failure = e;
            } catch (RuntimeException e) {
                failure = new Unexpected(e, write(operation));
            }
            unknown |= write(operation) && failure.isOutcomeUnknown();
            boolean again = failure.isRetryable() && attempt < ATTEMPTS && operation != Operation.READ_ONCE
                    && !(operation == Operation.PUT && failure.isOutcomeUnknown());
            if (!again) {
                throw given(failure, attempt, unknown);
            }
            if (failure.isOutcomeUnknown()) {
                repeatingUnknown.run();
            }
            backoff(attempt, unknown, failure.isRefusal());
        }
    }

    private static boolean write(Operation operation) {
        return operation != Operation.READ && operation != Operation.READ_ONCE;
    }

    // the failure as the caller gets it: as it came after a single attempt, otherwise with the attempts made and
    // whether any of them had an unknown outcome
    private static StoreException given(StoreException failure, int attempt, boolean unknown) {
        if (attempt == 1 && unknown == failure.isOutcomeUnknown()) {
            return failure;
        }
        return failed(failure.getMessage() + " (after " + attempt + " attempts)", failure, unknown,
                failure.isRetryable(), failure.isRefusal());
    }

    private static StoreException failed(String message, Throwable cause, boolean unknown, boolean retryable,
                                         boolean refusal) {
        return refusal ? StoreException.refusal(message, cause, unknown, retryable)
                : new StoreException(message, cause, unknown, retryable);
    }

    // the longest a call through the guard takes before it returns or fails: every attempt up to the operation timeout,
    // and the back-offs between them at their longest (see backoff), for a caller that must be done by a deadline
    // (InternalRenewals)
    static Duration longestCall(Duration operationTimeout) {
        long backoffs = 0;
        for (int attempt = 1; attempt < ATTEMPTS; attempt++) {
            backoffs += BACKOFF_MILLIS * attempt + BACKOFF_MILLIS;
        }
        return operationTimeout.multipliedBy(ATTEMPTS).plusMillis(backoffs);
    }

    // refusal: whether the attempt before was one, which an interrupted wait says nothing else about
    private void backoff(int attempt, boolean unknown, boolean refusal) {
        try {
            environment.sleep(Duration.ofMillis(BACKOFF_MILLIS * attempt + environment.random(BACKOFF_MILLIS)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failed("Interrupted while waiting to retry", e, unknown, false, refusal);
        }
    }

    synchronized boolean isOpen() {
        return open;
    }

    // a cache started without its store (VISION.md, "Starting without the store"): open from the start, so that calls
    // are refused at once rather than retried, with a probe every second as after any failures; logged by the core
    void openWithoutStore() {
        synchronized (this) {
            failures = THRESHOLD;
            open = true;
            openedAt = environment.nanoTime();
        }
        stats.increment(InternalStatsCounter.Counter.GUARD_OPEN);
    }

    // tests: open as since a suspension ago, the next call its probe (InternalExplorationTest)
    synchronized void openProbeDue() {
        failures = THRESHOLD;
        open = true;
        probing = false;
        openedAt = environment.nanoTime() - SUSPENSION_NANOS;
    }

    // the store was connected: closed again, logged by the core
    synchronized void connected() {
        failures = 0;
        open = false;
        probing = false;
    }

    // the store answered; logged once where it had not answered before: reads fall back to the source without a
    // trace, so an outage would otherwise go unnoticed
    void success() {
        boolean wasOpen;
        synchronized (this) {
            wasOpen = open;
            failures = 0;
            open = false;
            probing = false;
        }
        if (wasOpen) {
            LOGGER.log(System.Logger.Level.INFO, name + ": The store answers again; calls to it resume");
        }
    }

    // the store answered a while ago: a guard opened meanwhile stays open
    synchronized void successBefore() {
        if (!open) {
            failures = 0;
        }
    }

    // the store failed, or answered with a refusal; logged once when it counts as not answering, not per call
    void failure(StoreException cause) {
        if (cause.isRefusal()) {
            success();
            return;
        }
        boolean opened = false;
        synchronized (this) {
            failures++;
            probing = false;
            if (open) {
                openedAt = environment.nanoTime();
            } else if (failures >= THRESHOLD) {
                open = true;
                opened = true;
                openedAt = environment.nanoTime();
                stats.increment(InternalStatsCounter.Counter.GUARD_OPEN);
            }
        }
        if (opened) {
            String message = name + ": The store is not answering (" + cause.getMessage() + "); calls to it are "
                    + "refused, with a probe every second, until it answers again (distributedPolicy()"
                    + ".synchronizationState())";
            if (isUnexpected(cause)) {
                LOGGER.log(System.Logger.Level.WARNING, message, cause);
            } else {
                LOGGER.log(System.Logger.Level.WARNING, message);
            }
        }
    }

    // whether the store threw what no store should (not a StoreException): a bug, logged with its stack trace
    static boolean isUnexpected(StoreException failure) {
        return failure instanceof Unexpected;
    }

    // what a store threw other than a StoreException, taken for a failure that is not retryable, a write's outcome
    // unknown
    private static final class Unexpected extends StoreException {

        @java.io.Serial
        private static final long serialVersionUID = 1L;

        Unexpected(RuntimeException cause, boolean write) {
            super("The store failed unexpectedly: " + cause, cause, write, false);
        }
    }

    private void admit() {
        synchronized (this) {
            if (!open) {
                return;
            }
            if (!probing && environment.nanoTime() - openedAt >= SUSPENSION_NANOS) {
                probing = true;
                return;
            }
        }
        stats.increment(InternalStatsCounter.Counter.REFUSED);
        throw new StoreException("The store is not answering; calls are refused until it answers again", false);
    }
}
