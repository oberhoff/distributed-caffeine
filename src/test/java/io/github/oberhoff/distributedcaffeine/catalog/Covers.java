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

import java.lang.annotation.ElementType;
import java.lang.annotation.Repeatable;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The cells of the catalog a test covers: every existing cell of the operations, seams and faults given (a test
 * covering systematically, as the deterministic simulation, gives a range; a targeted test one cell). On a class, for
 * its tests together. A declaration that names no existing cell fails the catalog's test, as a typo would.
 *
 * @author Andreas Oberhoff
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD, ElementType.TYPE})
@Repeatable(Covers.List.class)
public @interface Covers {

    /**
     * Returns the operations.
     *
     * @return the operations
     */
    Operation[] operations();

    /**
     * Returns the seams, any (normal operation) by default.
     *
     * @return the seams
     */
    Seam[] seams() default Seam.ANY;

    /**
     * Returns the faults, none (normal operation) by default.
     *
     * @return the faults
     */
    Fault[] faults() default Fault.NONE;

    /**
     * Returns whether the coverage is sampled: the test reaches the cells by random operations and faults (the
     * deterministic simulation's seeds), not every combination in every order, which the explorer of phase 3 does.
     *
     * @return whether it is sampled
     */
    boolean sampled() default false;

    /**
     * Several declarations on one test.
     */
    @Retention(RetentionPolicy.RUNTIME)
    @Target({ElementType.METHOD, ElementType.TYPE})
    @interface List {

        /**
         * Returns the declarations.
         *
         * @return the declarations
         */
        @SuppressWarnings("UnusedReturnValue") // read by reflection, as the container of the repeated annotation
        Covers[] value();
    }
}
