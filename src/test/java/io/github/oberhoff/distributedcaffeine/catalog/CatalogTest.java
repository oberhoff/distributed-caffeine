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

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The catalog's own test (VISION.md, step 9c, phase 1): every existing cell is covered by a test that says so
 * ({@link Covers}), excluded with a reason ({@link Exclusions}), or a known gap (the list
 * {@code src/test/resources/catalog/known-gaps.txt}, the work still to do, which may only shrink: a cell covered
 * since must leave it). It writes the coverage as a report, {@code target/catalog/coverage.md}. With
 * {@code -Dcatalog.update=true} it writes the list of known gaps anew instead, a step of the maintainer's.
 *
 * @author Andreas Oberhoff
 */
class CatalogTest {

    private static final String KNOWN_GAPS = "/catalog/known-gaps.txt";
    private static final Path KNOWN_GAPS_SOURCE = Path.of("src/test/resources/catalog/known-gaps.txt");

    @Test
    void every_cell_is_covered_excluded_with_a_reason_or_a_known_gap() throws Exception {
        Map<Cell, Set<String>> covered = new TreeMap<>();
        List<String> empty = new ArrayList<>();
        for (Class<?> type : testClasses()) {
            for (Covers covers : type.getAnnotationsByType(Covers.class)) {
                note(covers, type.getSimpleName() + (covers.sampled() ? " (sampled)" : ""), covered, empty);
            }
            for (Method method : type.getDeclaredMethods()) {
                for (Covers covers : method.getAnnotationsByType(Covers.class)) {
                    note(covers, type.getSimpleName() + "#" + method.getName() + (covers.sampled() ? " (sampled)" : ""),
                            covered, empty);
                }
            }
        }
        Set<Cell> gaps = new TreeSet<>();
        for (Cell cell : Cell.all()) {
            if (!covered.containsKey(cell) && !Exclusions.CELLS.containsKey(cell)) {
                gaps.add(cell);
            }
        }
        report(covered, gaps);
        if (Boolean.getBoolean("catalog.update")) {
            Files.write(KNOWN_GAPS_SOURCE, gaps.stream().map(Cell::toString).toList(), StandardCharsets.UTF_8);
            return;
        }
        Set<Cell> known = knownGaps();
        assertThat(empty).as("declarations naming no cell that exists").isEmpty();
        assertThat(Exclusions.CELLS.entrySet()).as("exclusions without a reason")
                .noneMatch(entry -> entry.getValue().isBlank());
        Set<Cell> unknown = new TreeSet<>(gaps);
        unknown.removeAll(known);
        assertThat(unknown).as("cells neither covered, excluded nor known gaps (a test's coverage gone, or a cell new: "
                + "cover it, or add it to the known gaps with -Dcatalog.update=true)").isEmpty();
        Set<Cell> closed = new TreeSet<>(known);
        closed.removeAll(gaps);
        assertThat(closed).as("known gaps covered since (remove them from the list, -Dcatalog.update=true)")
                .isEmpty();
    }

    // every fault a store can produce, made so by a test on each real store, or excluded for it with a reason
    // (VISION.md, "Phase 4, the work list", item 2): what the explorer injects held to what the stores do
    @Test
    void every_fault_a_store_can_produce_is_produced_on_each_real_store_or_excluded_with_a_reason() throws Exception {
        Map<Exclusions.Produced, Set<String>> produced = new TreeMap<>();
        List<String> foreign = new ArrayList<>();
        for (Class<?> type : testClasses()) {
            for (Method method : type.getDeclaredMethods()) {
                for (Produces produces : method.getAnnotationsByType(Produces.class)) {
                    for (RealStore store : produces.stores()) {
                        for (Fault fault : produces.faults()) {
                            String test = type.getSimpleName() + "#" + method.getName();
                            if (!RealStore.faults().contains(fault)) {
                                foreign.add(test + ": " + fault);
                            }
                            produced.computeIfAbsent(new Exclusions.Produced(store, fault), ignored -> new TreeSet<>())
                                    .add(test);
                        }
                    }
                }
            }
        }
        Set<Exclusions.Produced> missing = new TreeSet<>();
        StringBuilder report = new StringBuilder("""
                # Faults as the real stores produce them

                | Store | Fault | Produced by |
                |---|---|---|
                """);
        for (RealStore store : RealStore.values()) {
            for (Fault fault : RealStore.faults()) {
                Exclusions.Produced pair = new Exclusions.Produced(store, fault);
                String reason = Exclusions.NOT_PRODUCED.get(pair);
                String by = produced.containsKey(pair) ? String.join(", ", produced.get(pair))
                        : reason != null ? "not produced: " + reason : "**missing**";
                report.append("| ").append(store).append(" | ").append(fault).append(" | ").append(by).append(" |\n");
                if (!produced.containsKey(pair) && reason == null) {
                    missing.add(pair);
                }
            }
        }
        Path target = Path.of("target", "catalog", "produced.md");
        Files.createDirectories(target.getParent());
        Files.writeString(target, report.toString(), StandardCharsets.UTF_8);

        assertThat(foreign).as("faults no store produces, declared as produced").isEmpty();
        assertThat(Exclusions.NOT_PRODUCED.values()).as("exclusions without a reason").noneMatch(String::isBlank);
        Set<Exclusions.Produced> both = new TreeSet<>(Exclusions.NOT_PRODUCED.keySet());
        both.retainAll(produced.keySet());
        assertThat(both).as("excluded, yet produced by a test (drop the exclusion)").isEmpty();
        assertThat(missing).as("faults a store can produce, neither produced on it by a test nor excluded with a "
                + "reason").isEmpty();
    }

    // the cells of one declaration, each noted as covered by the test named
    private static void note(Covers covers, String test, Map<Cell, Set<String>> covered, List<String> empty) {
        int cells = 0;
        for (Operation operation : covers.operations()) {
            for (Seam seam : covers.seams()) {
                for (Fault fault : covers.faults()) {
                    Cell cell = new Cell(operation, seam, fault);
                    if (cell.exists()) {
                        covered.computeIfAbsent(cell, ignored -> new TreeSet<>()).add(test);
                        cells++;
                    }
                }
            }
        }
        if (cells == 0) {
            empty.add(test);
        }
    }

    // the coverage, per operation: each cell with the tests covering it, or marked a gap or excluded
    private static void report(Map<Cell, Set<String>> covered, Set<Cell> gaps) throws IOException {
        StringBuilder report = new StringBuilder("# Coverage of the catalog\n\n");
        long all = Cell.all().size();
        report.append(covered.size()).append(" of ").append(all).append(" cells covered, ")
                .append(Exclusions.CELLS.size()).append(" excluded, ").append(gaps.size()).append(" known gaps\n");
        Operation current = null;
        for (Cell cell : Cell.all()) {
            if (cell.operation() != current) {
                current = cell.operation();
                report.append("\n## ").append(current).append("\n\n| Seam | Fault | Covered by |\n|---|---|---|\n");
            }
            String by = covered.containsKey(cell) ? String.join(", ", covered.get(cell))
                    : Exclusions.CELLS.containsKey(cell) ? "excluded: " + Exclusions.CELLS.get(cell)
                    : gaps.contains(cell) ? "**gap**" : "";
            report.append("| ").append(cell.seam()).append(" | ").append(cell.fault()).append(" | ").append(by)
                    .append(" |\n");
        }
        Path target = Path.of("target", "catalog", "coverage.md");
        Files.createDirectories(target.getParent());
        Files.writeString(target, report.toString(), StandardCharsets.UTF_8);
    }

    private static Set<Cell> knownGaps() throws IOException {
        try (InputStream stream = CatalogTest.class.getResourceAsStream(KNOWN_GAPS)) {
            if (stream == null) {
                return Set.of();
            }
            Set<Cell> known = new TreeSet<>();
            new String(stream.readAllBytes(), StandardCharsets.UTF_8).lines().filter(line -> !line.isBlank())
                    .map(Cell::parse).forEach(known::add);
            // unmodifiable, as the answer without the file (Set.of)
            return Collections.unmodifiableSet(known);
        }
    }

    // every compiled test class (the directory this one was loaded from), loaded without initializing it
    private static List<Class<?>> testClasses() throws URISyntaxException, IOException {
        Path root = Path.of(CatalogTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        List<Class<?>> classes = new ArrayList<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : files.filter(path -> path.toString().endsWith(".class")).toList()) {
                String name = root.relativize(file).toString().replace('/', '.').replace('\\', '.');
                name = name.substring(0, name.length() - ".class".length());
                try {
                    classes.add(Class.forName(name, false, CatalogTest.class.getClassLoader()));
                } catch (ClassNotFoundException | LinkageError e) {
                    throw new UncheckedIOException(new IOException("a test class not loaded: " + name, e));
                }
            }
        }
        return classes;
    }
}
