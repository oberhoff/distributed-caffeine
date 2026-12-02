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
import org.junit.platform.engine.FilterResult;
import org.junit.platform.engine.TestDescriptor;
import org.junit.platform.engine.support.descriptor.MethodSource;
import org.junit.platform.launcher.PostDiscoveryFilter;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Runs only the tests named by {@code -Dtests.only}, also inside the integration tests' nested topology classes, which
 * Surefire's {@code -Dtest} cannot select below the topology: a test runs if its display path or its
 * {@code Class$Nested#method} contains one of the selections, separated by {@code ;}. The display path is
 * {@link FailureLog}'s, so a line of {@code target/test-failures} up to its tab selects its test, for example
 * {@code -Dtests.only='PostgreSQL 19 latest (Single Server) › Core › a_shorter_time_on_read_cuts_this_copy_alone()'}
 * or {@code -Dtests.only='Core#a_shorter_time'}. Containers left without a test are pruned before they run, so a
 * topology without a selected test starts no store. Combine it with {@code -Dtest} naming the class or topology, which
 * keeps Surefire from forking a JVM for every other class. Without the property, every test runs. Registered through
 * {@code META-INF/services}.
 *
 * @author Andreas Oberhoff
 */
public final class OnlyFilter implements PostDiscoveryFilter {

    static final String PROPERTY = "tests.only";

    @Override
    public FilterResult apply(TestDescriptor descriptor) {
        String only = System.getProperty(PROPERTY);
        // a test, or a method's container whose tests come at execution (a parameterized test's invocations): judged
        // by the method, as they are never discovered here
        boolean ofMethod = descriptor.getSource().filter(MethodSource.class::isInstance).isPresent();
        if (only == null || only.isBlank() || !(descriptor.isTest() || ofMethod)) {
            return FilterResult.included("no selection applies");
        }
        String path = path(descriptor);
        String source = descriptor.getSource().filter(MethodSource.class::isInstance).map(MethodSource.class::cast)
                .map(method -> method.getClassName() + "#" + method.getMethodName()).orElse("");
        for (String selection : only.split(";", -1)) {
            String part = selection.strip();
            if (!part.isEmpty() && (path.contains(part) || source.contains(part))) {
                return FilterResult.included("selected by -D" + PROPERTY);
            }
        }
        return FilterResult.excluded("not selected by -D" + PROPERTY);
    }

    // the display names from the class down, as FailureLog writes them
    private static String path(TestDescriptor descriptor) {
        Deque<String> names = new ArrayDeque<>();
        for (TestDescriptor at = descriptor; at != null; at = at.getParent().orElse(null)) {
            if (at.getParent().isPresent()) {
                names.addFirst(at.getDisplayName());
            }
        }
        return String.join(" › ", names);
    }
}
