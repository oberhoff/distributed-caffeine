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
 * The faults a test makes a real store produce, on the real server, checking what the cache relies on then, through
 * the cache or the store's contract (VISION.md, "Phase 4, the work list", item 2): so that what the explorer injects
 * into its in-memory store is what the stores do. Every fault a store can produce ({@link RealStore#faults()}) is
 * produced so on every real store, or excluded for it with a reason, which the catalog's test checks.
 *
 * @author Andreas Oberhoff
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
@Repeatable(Produces.List.class)
public @interface Produces {

    /**
     * Returns the stores, every one by default (a test every adapter runs).
     *
     * @return the stores
     */
    RealStore[] stores() default {RealStore.REDIS, RealStore.MONGODB, RealStore.POSTGRESQL, RealStore.JDBC};

    /**
     * Returns the faults.
     *
     * @return the faults
     */
    Fault[] faults();

    /**
     * Several declarations on one test.
     */
    @Retention(RetentionPolicy.RUNTIME)
    @Target(ElementType.METHOD)
    @interface List {

        /**
         * Returns the declarations.
         *
         * @return the declarations
         */
        @SuppressWarnings("UnusedReturnValue") // read by reflection, as the container of the repeated annotation
        Produces[] value();
    }
}
