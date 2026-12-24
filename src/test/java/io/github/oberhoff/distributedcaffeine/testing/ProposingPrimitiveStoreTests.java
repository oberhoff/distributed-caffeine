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

import io.github.oberhoff.distributedcaffeine.CacheBackend;
import io.github.oberhoff.distributedcaffeine.CaffeineParityTest;
import io.github.oberhoff.distributedcaffeine.InternalCoreTest;
import io.github.oberhoff.distributedcaffeine.InternalDistributionTest;
import io.github.oberhoff.distributedcaffeine.InternalRecoveryTest;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScanContractTest;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreContractTest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The reference adapter ({@link ProposingPrimitiveStore}): the store and change scan contracts and the cache suites
 * (core, distribution, recovery, Caffeine parity) on a store that applies every version as the core proposes it, as a
 * future adapter on {@code PrimitiveStore} without a way to assign versions would. So the core's handling of refused
 * advancing writes runs end to end against a store, beside the in-memory profile {@code proposing} the model checking
 * uses.
 *
 * @author Andreas Oberhoff
 */
// seven minutes, most of it Caffeine's parity waiting for polls: in the nightly's group of the proposing profile only
@EnabledIfSystemProperty(named = "inmemory.profile", matches = "proposing")
// the tests are in the nested classes, which the rule does not see (it reported this class only now and then)
@SuppressWarnings("java:S2187")
class ProposingPrimitiveStoreTests {

    @Nested
    class StoreContract extends StoreContractTest {

        @Override
        protected Fixture createFixture() {
            ProposingPrimitiveStore.Table table = new ProposingPrimitiveStore.Table();
            return new Fixture() {
                @Override
                public Store openStore() {
                    return new ProposingPrimitiveStore(table, "default");
                }

                @Override
                public Store openStoreNamed(String name) {
                    return new ProposingPrimitiveStore(table, name);
                }

                @Override
                public Store openStoreOfAnotherCache() {
                    return new ProposingPrimitiveStore(table, "other");
                }

                // maintenance row by row, every change a primitive of its own (PrimitiveStore)
                @Override
                public boolean keepsLimit() {
                    return false;
                }
            };
        }
    }

    @Nested
    class ChangeScanContract extends ChangeScanContractTest {

        @Override
        protected Fixture createFixture() {
            ProposingPrimitiveStore.Table table = new ProposingPrimitiveStore.Table();
            return new Fixture() {
                @Override
                public Store openStore() {
                    return new ProposingPrimitiveStore(table, "default");
                }

                @Override
                public Store openStoreOfAnotherCache() {
                    return new ProposingPrimitiveStore(table, "other");
                }
            };
        }
    }

    @Nested
    class Core extends InternalCoreTest {

        @Override
        protected CacheBackend backend() {
            return new ProposingCacheBackend();
        }
    }

    @Nested
    class Distribution extends InternalDistributionTest {

        @Override
        protected CacheBackend backend() {
            return new ProposingCacheBackend();
        }
    }

    @Nested
    class Recovery extends InternalRecoveryTest {

        @Override
        protected CacheBackend backend() {
            return new ProposingCacheBackend();
        }
    }

    @Nested
    class CaffeineParity extends CaffeineParityTest {

        @Override
        protected CacheBackend backend() {
            return new ProposingCacheBackend();
        }
    }
}
