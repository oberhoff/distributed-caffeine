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
package io.github.oberhoff.distributedcaffeine.testing;

import io.github.oberhoff.distributedcaffeine.spi.PrimitiveStore;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The reference adapter on {@link PrimitiveStore}: its primitives over a table in memory, every version as the core
 * proposes it, as an adapter for a store that cannot assign versions (a plain key-value store, a SQL database
 * without a way to return a value its write computed) is built. It keeps that way of applying versions tested end to
 * end through the SPI, the store and change scan contracts and the cache suites, now that no shipped adapter applies
 * every write so (MariaDB and MySQL assign their advancing writes since 2026-12-12). Each primitive is atomic per row
 * (under the table's monitor), the ages are measured by the table's clock in microseconds at one instant per read or
 * scan, and the stores of one table told apart by their discriminator.
 *
 * @author Andreas Oberhoff
 */
public final class ProposingPrimitiveStore extends PrimitiveStore {

    /**
     * A table several stores share, as a database table shared by the instances of a cache.
     */
    public static final class Table {

        // by discriminator, then hash
        private final Map<String, Map<String, Stored>> rows = new HashMap<>();
    }

    @SuppressWarnings({"ArrayRecordComponent", "java:S6218"}) // never compared or shown
    // announceTime: when the row last counts as changed for the scans, its write time unless announced since
    private record Stored(byte[] key, byte @Nullable [] value, State state, long version, long writeTime,
                          @Nullable Long expireTime, long announceTime) {

        Stored(byte[] key, byte @Nullable [] value, State state, long version, long writeTime,
               @Nullable Long expireTime) {
            this(key, value, state, version, writeTime, expireTime, writeTime);
        }
    }

    private static final byte[] NO_KEY = new byte[0];

    private final Table table;
    private final String discriminator;
    // how many more replaces and deletes succeed before each fails as a broken connection would; negative for no limit
    private final AtomicInteger primitivesLeft = new AtomicInteger(-1);

    /**
     * Opens a store on the table for the cache of the discriminator.
     *
     * @param table         the table
     * @param discriminator the cache's discriminator
     */
    public ProposingPrimitiveStore(Table table, String discriminator) {
        this.table = table;
        this.discriminator = discriminator;
    }

    /**
     * Lets the given number of row replacements and deletions succeed, then fails each with a connection broken before
     * it was sent (not applied, retryable).
     *
     * @param succeeding how many succeed first
     */
    public void failPrimitivesAfter(int succeeding) {
        primitivesLeft.set(succeeding);
    }

    private void primitive() {
        if (primitivesLeft.getAndUpdate(left -> left > 0 ? left - 1 : left) == 0) {
            throw new StoreException("Connection broken", null, false, true);
        }
    }

    // the store's clock: microseconds of the wall clock
    private static long now() {
        return ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now());
    }

    private Map<String, Stored> rows() {
        return table.rows.computeIfAbsent(discriminator, ignored -> new LinkedHashMap<>());
    }

    private static Duration age(Stored stored, long now) {
        return Duration.ofNanos((now - stored.writeTime()) * 1_000);
    }

    private static @Nullable Duration expiresAfter(Stored stored) {
        Long expireTime = stored.expireTime();
        if (expireTime == null) {
            return null;
        }
        // at most the longest a write carries: a touch to it counts from later than the write
        long micros = expireTime - stored.writeTime();
        return micros >= Write.MAX_EXPIRY.toNanos() / 1_000 ? Write.MAX_EXPIRY : Duration.ofNanos(micros * 1_000);
    }

    private static @Nullable Long expireTime(long writeTime, @Nullable Duration expiresAfter) {
        return expiresAfter == null ? null : writeTime + expiresAfter.toNanos() / 1_000;
    }

    @Override
    protected Map<String, Row> readRows(Collection<String> hashes) {
        synchronized (table) {
            long now = now();
            Map<String, Row> found = new LinkedHashMap<>();
            for (String hash : hashes) {
                Stored stored = rows().get(hash);
                if (stored != null) {
                    found.put(hash, new Row(hash, stored.key(), stored.value(), stored.state(), stored.version(),
                            age(stored, now), expiresAfter(stored)));
                }
            }
            return found;
        }
    }

    @Override
    protected boolean advanceRow(String hash, byte @Nullable [] key, byte @Nullable [] value, State state,
                                 long version, @Nullable Duration expiresAfter) {
        synchronized (table) {
            Stored stored = rows().get(hash);
            if (stored != null && stored.version() >= version) {
                return false;
            }
            put(hash, stored, key, value, state, version, now(), expiresAfter);
            return true;
        }
    }

    // backdated: the last microsecond before the given time, and the row's own write time if later
    @Override
    protected boolean advanceControl(byte[] key, byte[] value, long version, Instant before) {
        synchronized (table) {
            Stored stored = rows().get(Store.CONTROL_HASH);
            if (stored != null && stored.version() >= version) {
                return false;
            }
            long cutoff = ChronoUnit.MICROS.between(Instant.EPOCH, before) - 1;
            long writeTime = stored == null ? cutoff : Math.max(stored.writeTime(), cutoff);
            rows().put(Store.CONTROL_HASH, new Stored(key, value, State.VALUE, version, writeTime, null));
            return true;
        }
    }

    @Override
    protected boolean replaceRow(String hash, long expected, long version, byte @Nullable [] key,
                                 byte @Nullable [] value, State state, @Nullable Duration expiresAfter) {
        primitive();
        synchronized (table) {
            Stored stored = rows().get(hash);
            if (stored == null || stored.version() != expected) {
                return false;
            }
            put(hash, stored, key, value, state, version, now(), expiresAfter);
            return true;
        }
    }

    @Override
    protected boolean insertRow(String hash, long version, byte @Nullable [] key, byte @Nullable [] value,
                                State state, @Nullable Duration expiresAfter) {
        synchronized (table) {
            if (rows().containsKey(hash)) {
                return false;
            }
            put(hash, null, key, value, state, version, now(), expiresAfter);
            return true;
        }
    }

    // a null key keeps the row's key, or stores none for a new row
    private void put(String hash, @Nullable Stored stored, byte @Nullable [] key, byte @Nullable [] value,
                     State state, long version, long writeTime, @Nullable Duration expiresAfter) {
        byte[] kept = key != null ? key : stored != null ? stored.key() : NO_KEY;
        rows().put(hash, new Stored(kept, state == State.VALUE ? value : null, state, version, writeTime,
                state == State.VALUE ? expireTime(writeTime, expiresAfter) : null));
    }

    @Override
    protected boolean touchRow(String hash, long version, Duration expiresAfter) {
        synchronized (table) {
            Stored stored = rows().get(hash);
            long now = now();
            Long expireTime = stored == null ? null : stored.expireTime();
            if (stored == null || stored.version() != version || stored.state() != State.VALUE
                    || (expireTime != null && now >= expireTime)) {
                return false;
            }
            long renewed = now + expiresAfter.toNanos() / 1_000;
            if (expireTime != null && renewed > expireTime) {
                rows().put(hash, new Stored(stored.key(), stored.value(), stored.state(), stored.version(),
                        stored.writeTime(), renewed, stored.announceTime()));
            }
            return true;
        }
    }

    @Override
    protected boolean deleteRow(String hash, long version) {
        primitive();
        synchronized (table) {
            Stored stored = rows().get(hash);
            if (stored == null || stored.version() != version) {
                return false;
            }
            rows().remove(hash);
            return true;
        }
    }

    @Override
    protected List<Head> scanRows() {
        synchronized (table) {
            long now = now();
            List<Head> heads = new ArrayList<>();
            rows().forEach((hash, stored) -> heads.add(head(hash, stored, now)));
            return heads;
        }
    }

    @Override
    protected void announceRow(String hash) {
        synchronized (table) {
            Stored stored = rows().get(hash);
            if (stored != null) {
                rows().put(hash, new Stored(stored.key(), stored.value(), stored.state(), stored.version(),
                        stored.writeTime(), stored.expireTime(), now()));
            }
        }
    }

    @Override
    protected List<Head> scanRowsChangedWithin(Duration within) {
        synchronized (table) {
            long now = now();
            long from = now - within.toNanos() / 1_000;
            List<Head> heads = new ArrayList<>();
            rows().forEach((hash, stored) -> {
                if (stored.announceTime() > from || Store.CONTROL_HASH.equals(hash)) {
                    heads.add(head(hash, stored, now));
                }
            });
            return heads;
        }
    }

    private static Head head(String hash, Stored stored, long now) {
        return new Head(hash, stored.state(), stored.version(), age(stored, now), expiresAfter(stored));
    }

    @Override
    public Instant time() {
        return Instant.EPOCH.plus(now(), ChronoUnit.MICROS);
    }

    // the clock counts microseconds and may step back a little, as a wall clock does
    @Override
    public Duration clockAllowance() {
        return Duration.ofMillis(10);
    }

    @Override
    public void close() {
        // the table belongs to the test
    }
}
