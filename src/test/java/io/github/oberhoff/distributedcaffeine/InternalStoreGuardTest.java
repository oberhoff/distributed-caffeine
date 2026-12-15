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
package io.github.oberhoff.distributedcaffeine;

import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import io.github.oberhoff.distributedcaffeine.testing.StoreProfile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What opens and closes the store guard, seen at the cache (VISION.md, the plan's hunt area 4).
 *
 * @author Andreas Oberhoff
 */
@Timeout(30)
class InternalStoreGuardTest {

    private static final int FAILURES = 5; // more than the guard's threshold

    // a store that answers, refusing one value for good (PostgreSQL text holding a NUL, a value too large), is not one
    // that does not answer: the other keys go on
    @Test
    @Covers(operations = Operation.WRITE, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_value_the_store_refuses_does_not_shut_the_store_for_the_other_keys() {
        try (DistributedCache<String, String> cache = cache(write -> {
            if (valueOf(write).equals("refused")) {
                throw StoreException.refusal("invalid value", null, false, false);
            }
        })) {
            for (int i = 0; i < FAILURES; i++) {
                assertThatThrownBy(() -> cache.put("bad", "refused")).isInstanceOf(StoreException.class);
            }

            assertThat(cache.distributedPolicy().synchronizationState()).isEqualTo(SynchronizationState.SYNCHRONIZED);
            cache.put("good", "v");
            assertThat(cache.distributedPolicy().store().get("good")).isNotNull();
        }
    }

    // the probe of an open guard ending in an Error (the heap full for a moment) must not keep it probing for good
    @Test
    @Covers(operations = Operation.READ, seams = Seam.STORE_CALL, faults = Fault.ERROR)
    void a_probe_ending_in_an_error_does_not_keep_the_guard_open() {
        AtomicBoolean down = new AtomicBoolean(true);
        AtomicBoolean exhausted = new AtomicBoolean();
        try (DistributedCache<String, String> cache = cache(write -> {
            if (exhausted.getAndSet(false)) {
                throw new OutOfMemoryError("thrown by the test");
            }
            if (down.get()) {
                throw new StoreException("no answer", false);
            }
        })) {
            for (int i = 0; i < FAILURES; i++) {
                assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOf(StoreException.class);
            }
            pause(1_100); // the next call is the probe
            exhausted.set(true);
            assertThatThrownBy(() -> cache.put("k", "v")).isInstanceOf(OutOfMemoryError.class);
            down.set(false);
            pause(1_100);

            cache.put("k", "v");

            assertThat(cache.distributedPolicy().store().get("k")).isNotNull();
        }
    }

    private static String valueOf(Write write) {
        return write.value() == null ? "" : new String(write.value(), StandardCharsets.UTF_8);
    }

    // the maintenance, which closes the guard as well, far away
    private static DistributedCache<String, String> cache(Consumer<Write> beforeWrite) {
        InMemoryDatabase database = new InMemoryDatabase(StoreProfile.POSTGRESQL);
        return DistributedCaffeine.<String, String>newBuilder(settings ->
                        new InternalCoreTest.DelegatingStore(database.openStore("cache")) {
                            @Override
                            public WriteResult write(Collection<Write> writes) {
                                writes.stream().filter(write -> !write.hash().startsWith("#")).forEach(beforeWrite);
                                return super.write(writes);
                            }
                        })
                .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                        .withValueSerializer(StringSerializer.ofString()))
                .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1))
                        .withMaintenanceInterval(Duration.ofHours(1)))
                .build();
    }
}
