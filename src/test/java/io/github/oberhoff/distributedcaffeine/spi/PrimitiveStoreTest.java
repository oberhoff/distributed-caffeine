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

import io.github.oberhoff.distributedcaffeine.testing.ProposingPrimitiveStore;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * What {@link PrimitiveStore} reports where one of its primitives fails after others changed rows.
 *
 * @author Andreas Oberhoff
 */
class PrimitiveStoreTest {

    private static Write value(String hash, long version) {
        return Write.value(hash, hash.getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8),
                version);
    }

    // a maintenance call failing after it changed a row has its outcome unknown, as a write in parts has: reported as
    // not applied, the polling store announced none of the rows it changed, which a poll misses where their commit came
    // late (the audit by bug class, 2026-12-14, candidate C: "a rewrite of unknown outcome reported as none")
    @ParameterizedTest
    @ValueSource(strings = {"expire", "pruneToSize", "pruneTombstones"})
    void maintenance_failing_after_a_change_reports_its_outcome_unknown(String operation) {
        try (ProposingPrimitiveStore store = new ProposingPrimitiveStore(new ProposingPrimitiveStore.Table(),
                "cache")) {
            boolean tombstones = operation.equals("pruneTombstones");
            store.write(List.of(tombstones ? Write.tombstone("h1", 1) : value("h1", 1),
                    tombstones ? Write.tombstone("h2", 2) : value("h2", 2)));
            store.failPrimitivesAfter(1);

            StoreException failure = catchThrowableOfType(StoreException.class, () -> {
                switch (operation) {
                    case "expire" -> store.expire(Duration.ZERO, 1_000, 10);
                    case "pruneToSize" -> store.pruneToSize(0, Duration.ZERO, 10);
                    default -> store.pruneTombstones(Duration.ZERO, 10);
                }
            });

            assertThat(failure).isNotNull();
            assertThat(failure.isOutcomeUnknown()).as("a row was changed before the failure").isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"expire", "pruneToSize"})
    void maintenance_failing_before_any_change_reports_it_not_applied(String operation) {
        try (ProposingPrimitiveStore store = new ProposingPrimitiveStore(new ProposingPrimitiveStore.Table(),
                "cache")) {
            store.write(List.of(value("h1", 1), value("h2", 2)));
            store.failPrimitivesAfter(0);

            StoreException failure = catchThrowableOfType(StoreException.class, () -> {
                if (operation.equals("expire")) {
                    store.expire(Duration.ZERO, 1_000, 10);
                } else {
                    store.pruneToSize(0, Duration.ZERO, 10);
                }
            });

            assertThat(failure).isNotNull();
            assertThat(failure.isOutcomeUnknown()).isFalse();
        }
    }
}
