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

import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The store's truth (VISION.md, "Specification", part 1): every change of every row as the in-memory store committed
 * it, numbered in the order of the commits, so that "older" means committed earlier, not a lower version (a row deleted
 * and written again may get a lower version from a clock behind, as the store applies what a writer proposed).
 *
 * @author Andreas Oberhoff
 */
public final class Truth implements InMemoryDatabase.CommitObserver {

    // per table and hash, the row after each change, oldest first
    private final Map<String, List<Commit>> commits = new HashMap<>();
    private long sequence;

    /**
     * A row as one commit left it.
     *
     * @param sequence the commit's number, rising over every row of the store
     * @param state    the row's state, {@code null} where it is gone
     * @param version  its version (0 where it is gone)
     * @param value    its value, {@code null} where it holds none
     */
    @SuppressWarnings("ArrayRecordComponent") // compared by content where needed, never hashed
    public record Commit(long sequence, @Nullable State state, long version, byte @Nullable [] value) {
    }

    @Override
    public synchronized void committed(String table, String hash, @Nullable State state, long version,
                                       byte @Nullable [] value) {
        commits.computeIfAbsent(key(table, hash), ignored -> new ArrayList<>())
                .add(new Commit(++sequence, state, version, value == null ? null : value.clone()));
    }

    /**
     * Returns the number of the last commit of the row, 0 where it was never written.
     *
     * @param table the table
     * @param hash  the row's hash
     * @return the commit's number
     */
    public synchronized long latest(String table, String hash) {
        List<Commit> rows = commits.get(key(table, hash));
        return rows == null ? 0 : rows.get(rows.size() - 1).sequence();
    }

    /**
     * Returns the number of the last commit that left the row holding this value at this version, -1 where none did
     * (a value no store confirmed: loaded while the store did not answer).
     *
     * @param table   the table
     * @param hash    the row's hash
     * @param version the version
     * @param value   the value
     * @return the commit's number, or -1
     */
    public synchronized long sequenceOf(String table, String hash, long version, byte[] value) {
        List<Commit> rows = commits.getOrDefault(key(table, hash), List.of());
        for (int index = rows.size() - 1; index >= 0; index--) {
            Commit commit = rows.get(index);
            if (commit.state() == State.VALUE && commit.version() == version
                    && Arrays.equals(commit.value(), value)) {
                return commit.sequence();
            }
        }
        return -1;
    }

    /**
     * Returns the commit that made the row as it stands since the last change of its content: the last commit, or,
     * where commits after it left the same state and value (a renewal, a rewrite at a higher version), the first of
     * them; {@code null} where the row was never written.
     *
     * @param table the table
     * @param hash  the row's hash
     * @return the commit
     */
    public synchronized @Nullable Commit lastChange(String table, String hash) {
        List<Commit> rows = commits.get(key(table, hash));
        if (rows == null) {
            return null;
        }
        int index = rows.size() - 1;
        while (index > 0 && sameContent(rows.get(index - 1), rows.get(index))) {
            index--;
        }
        return rows.get(index);
    }

    /**
     * Returns the row as it was right before the given commit, {@code null} where it was never written before it.
     *
     * @param table  the table
     * @param hash   the row's hash
     * @param commit the commit
     * @return the commit before it
     */
    public synchronized @Nullable Commit before(String table, String hash, Commit commit) {
        List<Commit> rows = commits.getOrDefault(key(table, hash), List.of());
        Commit before = null;
        for (Commit row : rows) {
            if (row.sequence() >= commit.sequence()) {
                break;
            }
            before = row;
        }
        return before;
    }

    /**
     * Returns whether the commit's version was the version of an earlier commit of the row with other content: the
     * store reused a version (a row deleted without a tombstone and written again at a version proposed below, or a
     * fault that rewrites a row in place), so that a write conditional on that version may have decided on the other
     * content, which the specification allows that fault only (part 6).
     *
     * @param table  the table
     * @param hash   the row's hash
     * @param commit the commit
     * @return whether its version was reused
     */
    public synchronized boolean versionReused(String table, String hash, Commit commit) {
        for (Commit row : commits.getOrDefault(key(table, hash), List.of())) {
            if (row.sequence() >= commit.sequence()) {
                break;
            }
            if (row.state() != null && row.version() == commit.version() && !sameContent(row, commit)) {
                return true;
            }
        }
        return false;
    }

    private static boolean sameContent(Commit first, Commit second) {
        return first.state() == second.state() && Arrays.equals(first.value(), second.value());
    }

    private static String key(String table, String hash) {
        return table + '\u0000' + hash;
    }
}
