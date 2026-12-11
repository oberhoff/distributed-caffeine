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

/**
 * A call to the store failed. Unchecked; a cache throws it where it cannot answer without the store: a write or removal
 * while the store does not answer, a write whose outcome is unknown, {@code store().get}, and {@code build()} when
 * the store cannot be used. The cache has already retried what was safe to retry (a few attempts with backoff), so a
 * caller sees it only once those are spent. Its flags tell what happened:
 * <ul>
 *     <li>{@link #isOutcomeUnknown()}: whether a write may have been applied, wholly or in part (a timeout or a
 *     connection broken after sending; a batch failing after part of it was written, see
 *     {@link #afterPartlyApplied()}). For reads it carries no meaning.</li>
 *     <li>{@link #isRetryable()}: whether another attempt may succeed soon (a deadlock, a serialization failure, a
 *     connection that could not be obtained or broke, a failover in progress); not, if it failed for good (a
 *     schema that does not fit, a row that cannot be read) or after waiting its whole timeout already.</li>
 *     <li>{@link #isRefusal()}: whether the store answered, refusing this call alone (a value too large, a deadlock).
 *     Such a failure does not count towards taking the store for one that does not answer.</li>
 * </ul>
 * For adapter authors: a store classifies each failure with these flags and never retries itself; the cache retries
 * what is retryable as far as repeating the call is safe, and takes anything else a store throws for a failure that
 * is not retryable, with the outcome of a write unknown. A failure is created with a constructor, unless the store is
 * known to have answered and to serve other calls: then with {@link #refusal}. In doubt, a constructor: after a few
 * failures in a row the cache stops calling the store for a moment, which protects callers from waiting.
 *
 * @author Andreas Oberhoff
 */
public class StoreException extends RuntimeException {

    /**
     * Whether the failed call may have applied anyway (see {@link #isOutcomeUnknown()}).
     */
    private final boolean outcomeUnknown;
    /**
     * Whether another attempt may succeed (see {@link #isRetryable()}).
     */
    private final boolean retryable;
    /**
     * Whether the store answered, refusing this call alone (see {@link #isRefusal()}).
     */
    private final boolean refusal;

    /**
     * Constructs the exception.
     *
     * @param message        the detail message
     * @param cause          the cause, if any
     * @param outcomeUnknown {@code true} if a write may have been applied
     * @param retryable      {@code true} if another attempt may succeed soon
     */
    public StoreException(String message, @Nullable Throwable cause, boolean outcomeUnknown, boolean retryable) {
        this(message, cause, outcomeUnknown, retryable, false);
    }

    private StoreException(String message, @Nullable Throwable cause, boolean outcomeUnknown, boolean retryable,
                           boolean refusal) {
        super(message, cause);
        this.outcomeUnknown = outcomeUnknown;
        this.retryable = retryable;
        this.refusal = refusal;
    }

    /**
     * Constructs a failure that is not retryable.
     *
     * @param message        the detail message
     * @param cause          the cause
     * @param outcomeUnknown {@code true} if a write may have been applied
     */
    public StoreException(String message, Throwable cause, boolean outcomeUnknown) {
        this(message, cause, outcomeUnknown, false);
    }

    /**
     * Constructs a failure that is not retryable, without a cause.
     *
     * @param message        the detail message
     * @param outcomeUnknown {@code true} if a write may have been applied
     */
    public StoreException(String message, boolean outcomeUnknown) {
        this(message, null, outcomeUnknown, false);
    }

    /**
     * Returns a failure of a store that answered, refusing this call alone, while it serves others: a value it does
     * not take, a row that cannot be read, a deadlock, no memory or disk left for writes. Not for a store that refuses
     * every call for now (starting, a replica after a failover), which is as good as one that does not answer.
     *
     * @param message        the detail message
     * @param cause          the cause, if any
     * @param outcomeUnknown {@code true} if a write may have been applied
     * @param retryable      {@code true} if another attempt may succeed soon
     * @return the failure
     */
    public static StoreException refusal(String message, @Nullable Throwable cause, boolean outcomeUnknown,
                                         boolean retryable) {
        return new StoreException(message, cause, outcomeUnknown, retryable, true);
    }

    /**
     * Returns this failure for a write of which a part was applied before it failed (a batch written in parts): its
     * outcome is unknown, otherwise as this one is.
     *
     * @return the failure of the whole write
     */
    public StoreException afterPartlyApplied() {
        return isOutcomeUnknown() ? this : new StoreException(getMessage() + " (after part of the write was applied)",
                this, true, retryable, refusal);
    }

    /**
     * Returns whether a write may have been applied.
     *
     * @return {@code true} if the outcome is unknown
     */
    public boolean isOutcomeUnknown() {
        return outcomeUnknown;
    }

    /**
     * Returns whether another attempt may succeed soon.
     *
     * @return {@code true} if retryable
     */
    public boolean isRetryable() {
        return retryable;
    }

    /**
     * Returns whether the store answered, refusing this call alone, so that other calls may well succeed.
     *
     * @return {@code true} if the store answered
     */
    public boolean isRefusal() {
        return refusal;
    }
}
