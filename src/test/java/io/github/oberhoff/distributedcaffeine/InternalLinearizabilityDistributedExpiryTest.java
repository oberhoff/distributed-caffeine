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
import java.time.Duration;

/**
 * Linearizability across two instances under the store's expiry per entry deciding creation and update ({@link
 * DistributedExpiry#creating}): every put decided on a trusted copy or read first, then written conditionally and
 * decided again on a conflict, against the atomic methods of both instances. The times are long, so nothing expires:
 * only the decisions are checked.
 *
 * @author Andreas Oberhoff
 */
@Covers(operations = {io.github.oberhoff.distributedcaffeine.catalog.Operation.READ,
        io.github.oberhoff.distributedcaffeine.catalog.Operation.WRITE,
        io.github.oberhoff.distributedcaffeine.catalog.Operation.ATOMIC,
        io.github.oberhoff.distributedcaffeine.catalog.Operation.INVALIDATE,
        io.github.oberhoff.distributedcaffeine.catalog.Operation.RENEWAL})
public class InternalLinearizabilityDistributedExpiryTest extends AbstractTwoInstanceLinearizabilityTest {

    public InternalLinearizabilityDistributedExpiryTest() {
        super(store -> store.expireEverywhereAfter(DistributedExpiry.creating((key, value) -> Duration.ofHours(1))));
    }
}
