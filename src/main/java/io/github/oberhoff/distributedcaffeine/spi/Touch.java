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
import java.time.Duration;

import static java.util.Objects.requireNonNull;

/**
 * A renewal of a value row's expiry time ({@link Store#touch}): the row's expiry time moved to the store's time now
 * plus the duration where that is later, on the condition that the row still has the version and holds a value that
 * has not expired. Nothing else of the row changes.
 *
 * @param hash         the hash of the key
 * @param version      the version the row must still have
 * @param expiresAfter how long from now, by the store's clock, the value is valid at least: between zero and
 *                     {@link Write#MAX_EXPIRY}
 * @author Andreas Oberhoff
 */
public record Touch(String hash, long version, Duration expiresAfter) {

    /**
     * Constructs a Touch, checking its components.
     *
     * @param hash         the hash of the key
     * @param version      the version the row must still have
     * @param expiresAfter how long from now the value is valid at least
     */
    public Touch {
        requireNonNull(hash, "hash cannot be null");
        requireNonNull(expiresAfter, "expiresAfter cannot be null");
        if (hash.startsWith("#")) {
            throw new IllegalArgumentException("a reserved row is never touched: " + hash);
        }
        if (expiresAfter.isNegative() || expiresAfter.compareTo(Write.MAX_EXPIRY) > 0) {
            throw new IllegalArgumentException("expiresAfter must lie between zero and Write.MAX_EXPIRY");
        }
    }
}
