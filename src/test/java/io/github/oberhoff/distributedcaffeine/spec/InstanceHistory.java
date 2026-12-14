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
package io.github.oberhoff.distributedcaffeine.spec;

import org.jspecify.annotations.Nullable;

import java.util.HashMap;
import java.util.Map;

/**
 * What one instance has learned of each key and answered for it, against which its next answers are checked
 * (VISION.md, "Specification", part 2, answers from L1): **read your writes**, never a value committed before its own
 * last write of the key; **monotonic reads**, never a value committed before one it answered already. Both measured by
 * the store's commits ({@link Truth}), not by versions. A gap the instance was told of starts both anew: a failover
 * may have lost what it wrote or answered (part 6, the faults' relaxations), and the gap is how it is told. Not
 * thread-safe: for one thread driving the instances (the deterministic simulation).
 *
 * @author Andreas Oberhoff
 */
public final class InstanceHistory {

    private final String name;
    private final Map<String, Long> written = new HashMap<>();
    private final Map<String, Long> answered = new HashMap<>();
    private long gaps;
    private boolean relaxed;

    /**
     * Creates the history of one instance.
     *
     * @param name the instance's name, for the violations
     */
    public InstanceHistory(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }

    /**
     * Notes how many gaps the instance was told of so far: a new one starts the history anew.
     *
     * @param told the count
     */
    public void gaps(long told) {
        if (told != gaps) {
            gaps = told;
            written.clear();
            answered.clear();
        }
    }

    /**
     * Suspends the checks while a fault lasts that allows any order of what the instances see (two writable primaries:
     * "consistency, until the split ends", VISION.md, "Weighed and deferred"), the only fault allowed to (part 6); at
     * its end the history starts anew, as what the instance wrote on the old primary is lost then.
     *
     * @param on whether the fault lasts
     */
    public void relax(boolean on) {
        relaxed = on;
        written.clear();
        answered.clear();
    }

    /**
     * Notes the instance's own write of the key, returned: the store's last commit of the row then.
     *
     * @param key    the key
     * @param commit the commit's number
     */
    public void wrote(String key, long commit) {
        if (relaxed) {
            return;
        }
        written.merge(key, commit, Math::max);
    }

    /**
     * Checks an answer of the instance for the key, a value committed by the given commit, and notes it.
     *
     * @param key    the key
     * @param commit the number of the commit that wrote the value answered
     * @return the violation, {@code null} where there is none
     */
    public @Nullable String answered(String key, long commit) {
        if (relaxed) {
            return null;
        }
        Long ownWrite = written.get(key);
        Long before = answered.get(key);
        answered.merge(key, commit, Math::max);
        if (ownWrite != null && commit < ownWrite) {
            return "read your writes: " + name + " answers for " + key + " a value of commit " + commit
                    + ", committed before its own write (commit " + ownWrite + ")";
        }
        if (before != null && commit < before) {
            return "monotonic reads: " + name + " answers for " + key + " a value of commit " + commit
                    + ", older than one it answered before (commit " + before + ")";
        }
        return null;
    }
}
