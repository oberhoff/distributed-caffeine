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

import org.jspecify.annotations.Nullable;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * One page of a scan of the cache's value rows ({@link Store#scan}).
 *
 * @param rows    the value rows of the page, with key and value; their ages and the control row's are measured at one
 *                instant
 * @param control the {@link Store#CONTROL_HASH control row} as {@link Store#read} returns it, measured at the same
 *                instant as the rows; {@code null} if there is none
 * @param next    where the next page starts, to pass to the next call as it is; {@code null} once the scan is complete
 * @author Andreas Oberhoff
 */
public record ScanPage(List<Row> rows, @Nullable Row control, @Nullable String next) {

    /**
     * Constructs a ScanPage, checking its components.
     *
     * @param rows    the value rows of the page, with key and value; their ages and the control row's are measured at
     *                one instant
     * @param control the {@link Store#CONTROL_HASH control row} as {@link Store#read} returns it, measured at the same
     *                instant as the rows; {@code null} if there is none
     * @param next    where the next page starts, to pass to the next call as it is; {@code null} once the scan is
     *                complete
     */
    public ScanPage {
        rows = List.copyOf(requireNonNull(rows, "rows cannot be null"));
        if (control != null && !Store.CONTROL_HASH.equals(control.hash())) {
            throw new IllegalArgumentException("control must be the control row, not " + control.hash());
        }
    }
}
