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

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeed;
import io.github.oberhoff.distributedcaffeine.spi.ChangeListener;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.ChangeSubscription;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.VersionsResult;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * The store of one cache instance on an {@link InMemoryDatabase}.
 *
 * @author Andreas Oberhoff
 */
public final class InMemoryStore implements Store, ChangeFeed, ChangeScan {

    private final InMemoryTable table;
    private final Object client;
    private final List<ChangeSubscription> subscriptions = new CopyOnWriteArrayList<>();
    private volatile boolean closed;

    // client: what the stores read together share (InMemoryDatabase#openStore)
    InMemoryStore(InMemoryTable table, Object client) {
        this.table = table;
        this.client = client;
    }

    @Override
    public Map<String, Row> read(Collection<String> hashes, Duration maxAge) {
        checkOpen();
        return as(() -> table.read(requireNonNull(hashes), requireNonNull(maxAge)));
    }

    // the reserved rows read together with those of the stores opened for the same client
    @Override
    public Placement placement() {
        return new Placement(client, table.name());
    }

    @Override
    public ReservedRows readReserved(String hash, Collection<String> discriminators) {
        checkOpen();
        return as(() -> new ReservedRows(table.database().readReserved(hash, discriminators), null));
    }

    @Override
    public VersionsResult readVersions(Collection<String> hashes, Duration maxAge) {
        checkOpen();
        return as(() -> table.readVersions(requireNonNull(hashes), requireNonNull(maxAge)));
    }

    @Override
    public ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
        checkOpen();
        return as(() -> table.scan(after, limit, requireNonNull(maxAge)));
    }

    @Override
    public long countValues(Duration maxAge) {
        checkOpen();
        return table.countValues(requireNonNull(maxAge));
    }

    @Override
    public int touch(Collection<Touch> touches) {
        checkOpen();
        return as(() -> table.touch(requireNonNull(touches)));
    }

    @Override
    public void announce(Collection<String> hashes) {
        checkOpen();
        List<String> rows = List.copyOf(requireNonNull(hashes));
        as(() -> table.database().write(table, rows, () -> {
            table.announce(rows);
            return Boolean.TRUE;
        }));
    }

    @Override
    public WriteResult write(Collection<Write> writes) {
        checkOpen();
        return as(() -> {
            if (requireNonNull(writes).stream().anyMatch(write -> !write.isAdvance())) {
                table.database().beforeConditionalWrite();
            }
            // a write of the control row is the core's invalidateAll: its own fault window
            // (setBeforeInvalidateAllApplies)
            if (writes.stream().anyMatch(write -> Store.CONTROL_HASH.equals(write.hash()))) {
                return table.database().invalidating(() -> table.write(writes));
            }
            return table.database().write(table, writes.stream().map(Write::hash).toList(), () -> table.write(writes));
        });
    }

    @Override
    public Instant time() {
        checkOpen();
        return table.time();
    }

    // through the fault window of invalidateAll, as a write of the control row
    @Override
    public WriteResult writeControl(Write control, Instant before) {
        checkOpen();
        return as(() -> {
            if (!Store.CONTROL_HASH.equals(control.hash()) || !control.isAdvance() || control.isTombstone()) {
                throw new IllegalArgumentException("control must be an advancing value write of the control row");
            }
            return table.database().invalidating(() -> table.writeControl(control, requireNonNull(before)));
        });
    }

    @Override
    public int expire(Duration maxAge, long version, int limit) {
        checkOpen();
        return as(() -> table.database().write(() -> table.expire(requireNonNull(maxAge), version, limit)));
    }

    @Override
    public int pruneToSize(long maxSize, Duration minAge, int limit) {
        checkOpen();
        return as(() -> table.pruneToSize(maxSize, requireNonNull(minAge), limit));
    }

    @Override
    public int pruneTombstones(Duration retention, int limit) {
        checkOpen();
        return as(() -> table.pruneTombstones(requireNonNull(retention), limit));
    }

    @Override
    public List<Change> changedWithin(Duration within) {
        checkOpen();
        return table.changedWithin(requireNonNull(within));
    }

    // the stores of one table polled together (the polled profile, ScanOnlyStore), so that the core's shared polling
    // runs wherever the in-memory store is polled
    @Override
    public Object scanGroup() {
        return table;
    }

    @Override
    public ChangeSubscription subscribe(ChangeListener listener) {
        checkOpen();
        ChangeSubscription subscription = table.subscribe(requireNonNull(listener));
        subscriptions.add(subscription);
        return subscription;
    }

    // the profile's clock: its unit and how far it may step back (nothing for a monotonic one)
    @Override
    public Duration clockAllowance() {
        return table.database().profile().clockAllowance();
    }

    @Override
    public void close() {
        closed = true;
        subscriptions.forEach(ChangeSubscription::close);
        subscriptions.clear();
    }

    // every call of the store counted first (the specification's liveness: no loop without a pause at rest)
    // the call as this connection's (InMemoryDatabase#connection)
    private <T> T as(Supplier<T> call) {
        ThreadLocal<@Nullable Object> connection = InMemoryDatabase.CONNECTION;
        Object before = connection.get();
        connection.set(this);
        try {
            return call.get();
        } finally {
            connection.set(before);
        }
    }

    private void checkOpen() {
        table.database().called();
        if (closed) {
            throw new IllegalStateException("store is closed");
        }
    }
}
