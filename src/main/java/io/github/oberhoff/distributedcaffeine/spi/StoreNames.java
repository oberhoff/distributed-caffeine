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

import static java.util.Objects.requireNonNull;

/**
 * The rules for the names of a cache's place that hold on every server storing any text, for an adapter to check when it
 * is built: a name the server or its driver would refuse, cut or replace fails there, not at a write, and never makes
 * two caches one.
 *
 * @author Andreas Oberhoff
 */
public final class StoreNames {

    /**
     * The most characters a discriminator has. At most 600 bytes in UTF-8, so that it fits into an index entry of every
     * server.
     */
    public static final int MAXIMUM_DISCRIMINATOR_LENGTH = 200;

    private StoreNames() {
    }

    /**
     * Checks a discriminator: not blank, at most {@value #MAXIMUM_DISCRIMINATOR_LENGTH} characters, and of characters
     * every server keeps ({@link #requireCharacters}).
     *
     * @param discriminator the discriminator
     * @return the discriminator
     * @throws IllegalArgumentException if it breaks a rule
     */
    public static String requireDiscriminator(String discriminator) {
        requireNonNull(discriminator, "discriminator cannot be null");
        if (discriminator.isBlank() || discriminator.length() > MAXIMUM_DISCRIMINATOR_LENGTH) {
            throw new IllegalArgumentException("discriminator must be 1 to " + MAXIMUM_DISCRIMINATOR_LENGTH
                    + " characters, not blank");
        }
        return requireCharacters(discriminator, "discriminator");
    }

    /**
     * Checks that a name holds neither the character NUL, which some servers refuse, nor an unpaired surrogate, which
     * UTF-8 cannot encode: drivers send a {@code ?} instead, so that two names would become one.
     *
     * @param name the name
     * @param what what it names, for the message
     * @return the name
     * @throws IllegalArgumentException if it holds one of them
     */
    public static String requireCharacters(String name, String what) {
        // a pair of surrogates is one code point above them, an unpaired one its own
        if (name.codePoints().anyMatch(point -> point == 0
                || (point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE))) {
            throw new IllegalArgumentException(what + " contains the character NUL or an unpaired surrogate");
        }
        return name;
    }
}
