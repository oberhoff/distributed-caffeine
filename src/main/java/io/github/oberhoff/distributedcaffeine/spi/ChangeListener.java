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

import java.util.List;

/**
 * Receives the announcements of a {@link ChangeSubscription}. The changes come in delivery order from one thread at a
 * time; a gap or a loss may come from another thread meanwhile (a cache resuming a stream it shares tells the others
 * on it of a gap on its own thread), so the core takes every call, whichever thread makes it. The core must not block
 * in it beyond handing the changes on.
 *
 * @author Andreas Oberhoff
 */
public interface ChangeListener {

    /**
     * Receives a batch of changes in delivery order. Duplicates and reordering across keys are allowed; per key the
     * changes arrive in commit order, except that one committed before the subscription, or received before a gap or
     * between a loss and its resume, may still come after it, and after newer ones.
     *
     * @param changes the changes, never empty
     */
    void onChanges(List<Change> changes);

    /**
     * Reports that continuity was lost while delivery continues: changes may have been missed (a history the feed
     * could no longer resume from, every row removed at once). The core revalidates what it holds.
     */
    void onGap();

    /**
     * Reports that delivery stopped (the listening connection or cursor was lost). The feed does not restore it by
     * itself: the core calls {@link ChangeSubscription#resume()} until delivery is back, and checks every access
     * against the store meanwhile.
     *
     * @param cause what stopped delivery, if known
     */
    void onLost(Throwable cause);
}
