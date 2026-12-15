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
package io.github.oberhoff.distributedcaffeine.catalog;

import java.util.Map;

/**
 * Cells no test covers on purpose, each with its reason (a cell that cannot happen in the core, or one an adapter's
 * suite covers instead). One without a reason fails the catalog's test.
 *
 * @author Andreas Oberhoff
 */
final class Exclusions {

    private Exclusions() {
    }

    // none yet: every cell is covered, or a known gap (src/test/resources/catalog/known-gaps.txt)
    static final Map<Cell, String> CELLS = Map.of();
}
