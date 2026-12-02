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

/**
 * Hashing of keys, by which the store finds them. {@link String}, {@link Long}, {@link Integer}, {@link UUID} and
 * {@link Enum enum} keys are hashed built in ({@link Hasher#builtInHash}); other keys implement {@link Hashable}, or
 * the cache gets a {@link HashProvider}, set by
 * {@link io.github.oberhoff.distributedcaffeine.DistributedCaffeine#withHashProvider(HashProvider)}. Both compute the
 * hash with a {@link Hasher}.
 *
 * @author Andreas Oberhoff
 * @see <a href="https://github.com/oberhoff/distributed-caffeine">Distributed Caffeine on GitHub</a>
 */
@NullMarked
package io.github.oberhoff.distributedcaffeine.hasher;

import org.jspecify.annotations.NullMarked;

import java.util.UUID;
