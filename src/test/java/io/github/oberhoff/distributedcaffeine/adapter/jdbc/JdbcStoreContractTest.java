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
package io.github.oberhoff.distributedcaffeine.adapter.jdbc;

import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreContractTest;

/**
 * The store contract on the plain JDBC adapter over MariaDB: the generic store built from its primitives, a fresh table
 * per test, another cache as another discriminator in it.
 *
 * @author Andreas Oberhoff
 */
abstract class JdbcStoreContractTest extends StoreContractTest {

    @Override
    protected Fixture createFixture() {
        String table = JdbcTestDatabase.freshTable();
        return new Fixture() {
            @Override
            public Store openStore() {
                return JdbcTestDatabase.open(table, JdbcTestDatabase.DEFAULT_DISCRIMINATOR);
            }

            @Override
            public Store openStoreNamed(String name) {
                return JdbcTestDatabase.open(table, name);
            }

            @Override
            public Store openStoreOfAnotherCache() {
                return JdbcTestDatabase.open(table, "other");
            }

            // advancing writes assigned by the store, above the stored version and the proposal (JdbcStore#assignRow),
            // while conditional writes and maintenance stay at the proposal
            @Override
            public boolean assigns(int batchSize) {
                return true;
            }

            // maintenance row by row, every change a primitive of its own (PrimitiveStore)
            @Override
            public boolean keepsLimit() {
                return false;
            }
        };
    }
}
