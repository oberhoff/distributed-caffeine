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
package io.github.oberhoff.distributedcaffeine.catalog;

/**
 * The guarantees of the specification (VISION.md, "Specification") a fault may relax (part 6).
 *
 * @author Andreas Oberhoff
 */
public enum Guarantee {
    /**
     * After its own write returned, an instance answers no older value (part 2).
     */
    READ_YOUR_WRITES,
    /**
     * An instance answers no older value than one it answered before (part 2).
     */
    MONOTONIC_READS,
    /**
     * An atomic method decides on the value the store held right before its own commit (part 2).
     */
    ATOMIC_DECISION,
    /**
     * At rest, every instance answers what the store holds (part 4).
     */
    CONVERGENCE,
    /**
     * What was written and confirmed stays in the store until written again or expired (the property test's presence).
     */
    PRESENCE
}
