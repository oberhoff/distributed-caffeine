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
import org.jetbrains.lincheck.datastructures.Operation;

/**
 * Linearizability of one instance on one key, with {@code invalidateAll}: on one key it must be atomic.
 *
 * @author Andreas Oberhoff
 */
@Covers(operations = {io.github.oberhoff.distributedcaffeine.catalog.Operation.INVALIDATE_ALL,
        io.github.oberhoff.distributedcaffeine.catalog.Operation.ATOMIC,
        io.github.oberhoff.distributedcaffeine.catalog.Operation.LOAD})
public class InternalLinearizabilityInvalidateAllTest extends AbstractLinearizabilityTest {

    @Override
    protected String key(int key) {
        return "k1";
    }

    @Override
    protected Class<? extends Model> model() {
        return SingleKeyModel.class;
    }

    @Operation
    public void invalidateAll() {
        cache.invalidateAll();
    }

    /**
     * The sequential specification on one key.
     */
    public static final class SingleKeyModel extends Model {

        @Override
        protected String key(int key) {
            return "k1";
        }
    }
}
