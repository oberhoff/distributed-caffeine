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
 * Where control crosses a boundary of the core, so that an order or a fault there can change what it does. The
 * adapters' own seams (a driver's call, a reader's step, a listener's callback) come with phase 4.
 *
 * @author Andreas Oberhoff
 */
public enum Seam {
    /**
     * No seam in particular: an operation in normal operation, no fault anywhere.
     */
    ANY,
    /**
     * A call of the store, from its start to its return: what it reads or writes, and how its answer comes.
     */
    STORE_CALL,
    /**
     * A task handed to an executor (the store executor, Caffeine's), run at once or later.
     */
    EXECUTOR_HOP,
    /**
     * A message of the feed or of a poll delivered to an instance.
     */
    MESSAGE,
    /**
     * A call of Caffeine's into the core (a load, a reload), under Caffeine's lock of the key.
     */
    CAFFEINE_CALLBACK,
    /**
     * A clock read: the store's for write times and ages, an instance's for versions and expiry.
     */
    CLOCK,
    /**
     * The feed's own state: a gap reported, delivery lost, a silence.
     */
    FEED,
    /**
     * The store's rows changed by the store itself or around the instance: deleted, failed over, split.
     */
    STORE_STATE
}
