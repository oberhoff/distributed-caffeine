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
package io.github.oberhoff.distributedcaffeine.adapter.mongodb;

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeFeedContractTest;
import io.github.oberhoff.distributedcaffeine.spi.RecordingListener;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.testing.TestStoreSettings;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The change feed contract on MongoDB's change streams, on the fixture of the {@link MongoStoreContractTest}.
 *
 * @author Andreas Oberhoff
 */
abstract class MongoChangeFeedContractTest extends ChangeFeedContractTest {

    @Override
    protected Fixture createFixture() {
        return MongoStoreContractTest.fixture();
    }

    // a value kept as native JSON, of which the server reports only the fields that differ, inside the value
    @Test
    void contract1_a_value_changed_in_part_is_announced_as_written() {
        MongoAdapter<String, String> adapter = MongoAdapter.newBuilder(MongoTestDatabase.get().client,
                "contract", MongoTestDatabase.freshCollection()).build();
        try (Store store = adapter.createStore(TestStoreSettings.of(Format.TEXT, Format.JSON))) {
            RecordingListener observer = new RecordingListener();
            store.write(List.of(json("{\"name\": \"a\", \"text\": \"" + "x".repeat(500) + "\", \"more\": 1}")));
            subscribe(store, observer);
            for (String value : List.of("{\"name\": \"b\", \"text\": \"" + "x".repeat(500) + "\", \"more\": 1}",
                    "{\"name\": \"b\", \"text\": \"" + "x".repeat(500) + "\"}")) {
                Write write = json(value);
                long version = store.write(List.of(write)).version(write);
                assertThat(observer.await(changes -> changes.stream().anyMatch(c -> c.version() == version),
                        Duration.ofSeconds(20))).contains(new Change(Change.Kind.WRITTEN, "h1", version));
            }
        }
    }

    private static Write json(String value) {
        return Write.value("h1", "h1".getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8), 1);
    }
}
