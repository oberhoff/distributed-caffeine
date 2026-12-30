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

/**
 * A subscription to the announcements of a store. The core supervises it: after {@link ChangeListener#onLost}, and when
 * its heartbeat suggests that delivery stopped without a word, it calls {@link #resume()} with backoff until delivery
 * is back. Closing it ends delivery.
 *
 * @author Andreas Oberhoff
 */
public interface ChangeSubscription extends AutoCloseable {

    /**
     * Restores delivery, trying once: re-establishes the listening connection or cursor if it was lost, and also if it
     * seems alive (the core asks when no announcement arrives although writes were made: a connection the network
     * stopped carrying without a word). A feed shared by several subscriptions re-establishes it at most once for a
     * loss, whoever asks first. Returns once every write committed afterwards is delivered (as after
     * {@link ChangeFeed#subscribe}). What was written while delivery was down need not be delivered: the core treats
     * every resume as a gap and checks what it holds against the store, so a feed resumes from now, not from a
     * position.
     *
     * @throws StoreException if delivery cannot be restored now; the core tries again later
     */
    void resume();

    /**
     * Checks that the announcements still come from the server the writes go to. The core calls it after each heartbeat
     * the cache sends, and once per interval after those it heard from others instead ({@link #check(String)}, where
     * the server is known already), so that a feed whose connection can outlive a failover notices one: a listening
     * connection on a replica that takes over never breaks, and a write the failover lost before the replica had it
     * leaves no trace in the feed. Such a feed tells its listener of a gap ({@link ChangeListener#onGap()}) once
     * another server answers. It throws nothing: a server that does not answer is noticed otherwise. Does nothing by
     * default, as for a feed whose connection ends with its server.
     */
    default void check() {
        // nothing to check
    }

    /**
     * As {@link #check()}, with the server the writes go to known already, from a read shared by several caches
     * ({@link Store.ReservedRows#server()}): a feed that asks for the server compares this one instead. Called only
     * with what the cache's own store told; may be called while {@link #check()} runs. Checks as {@link #check()} does
     * by default.
     *
     * @param server the server, as the store told it
     */
    default void check(String server) {
        check();
    }

    @Override
    void close();
}
