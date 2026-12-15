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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * One cell of the catalog: an operation, a seam it reaches, a fault that can happen there (normal operation: any
 * seam, no fault).
 *
 * @param operation the operation
 * @param seam      the seam
 * @param fault     the fault
 * @author Andreas Oberhoff
 */
public record Cell(Operation operation, Seam seam, Fault fault) implements Comparable<Cell> {

    private static final Comparator<Cell> ORDER = Comparator.comparing(Cell::operation).thenComparing(Cell::seam)
            .thenComparing(Cell::fault);

    /**
     * Returns whether the cell exists: normal operation (any seam, no fault), or a fault at a seam the operation
     * reaches.
     *
     * @return whether it does
     */
    public boolean exists() {
        if (fault == Fault.NONE || seam == Seam.ANY) {
            return fault == Fault.NONE && seam == Seam.ANY;
        }
        return operation.seams().contains(seam) && fault.seams().contains(seam);
    }

    /**
     * Returns every cell that exists, in order.
     *
     * @return the cells
     */
    public static List<Cell> all() {
        List<Cell> cells = new ArrayList<>();
        for (Operation operation : Operation.values()) {
            for (Seam seam : Seam.values()) {
                for (Fault fault : Fault.values()) {
                    Cell cell = new Cell(operation, seam, fault);
                    if (cell.exists()) {
                        cells.add(cell);
                    }
                }
            }
        }
        return cells;
    }

    /**
     * Parses a cell as {@link #toString()} writes it.
     *
     * @param text the text
     * @return the cell
     */
    public static Cell parse(String text) {
        String[] parts = text.trim().split(" ", -1);
        return new Cell(Operation.valueOf(parts[0]), Seam.valueOf(parts[1]), Fault.valueOf(parts[2]));
    }

    @Override
    public int compareTo(Cell other) {
        return ORDER.compare(this, other);
    }

    @Override
    public String toString() {
        return operation + " " + seam + " " + fault;
    }
}
