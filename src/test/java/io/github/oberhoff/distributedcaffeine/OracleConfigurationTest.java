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

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The configuration axis of the test model (VISION.md, "The test model"): every option of the builder is used by the
 * oracles that judge what it changes, or named with the reason it needs none. A Caffeine option by the parity test
 * (Caffeine is the reference for what it changes locally), every option by a consistency oracle (the specification is
 * the reference for what crosses instances). The options are found by reflection, so an option added later fails here
 * until an oracle uses it; the use is found in the oracles' sources, a coarse look that the oracles' coverage (a
 * JaCoCo run of them alone) completes.
 *
 * @author Andreas Oberhoff
 */
class OracleConfigurationTest {

    private static final Path TESTS = Path.of("src/test/java/io/github/oberhoff/distributedcaffeine");

    // Caffeine's reference
    private static final List<String> PARITY = List.of("CaffeineParityTest.java");

    // the specification's: every test that checks answers across instances against it or against the store
    private static final List<String> CONSISTENCY = List.of("InternalPropertyTest.java", "PropertyBackend.java",
            "InternalExplorationTest.java", "InternalPathParityTest.java", "InternalInvalidateAllRaceTest.java",
            "InternalPollingExplorationTest.java", "InternalSimulationTest.java", "AbstractLinearizabilityTest.java",
            "AbstractTwoInstanceLinearizabilityTest.java", "AdapterConformanceTest.java", "AdapterOutageTest.java");

    // the Caffeine options no parity pair needs, each with the reason
    private static final Map<String, String> PARITY_NOT_NEEDED = Map.of(
            "initialCapacity", "sizes Caffeine's tables only; nothing observable changes",
            "scheduler", "removes expired copies on real time, and no pair runs long enough to expire one",
            "evictionListener", "fires on eviction and expiry, which no pair reaches: a bound reached compares "
                    + "Caffeine's random admission, an expiry needs a run longer than the expiries; its reports in "
                    + "InternalDistributionModeTest, under distribution in the property test",
            "weakKeys", "rejected (CaffeineConfigurerTest): keys are matched by hash across instances",
            "weakValues", "rejected (CaffeineConfigurerTest): values sit in a wrapper",
            "softValues", "rejected (CaffeineConfigurerTest): values sit in a wrapper",
            "withSpec", "applies the options it names through their own methods (CaffeineConfigurerTest)");

    // the options no consistency oracle needs, each with the reason
    private static final Map<String, String> CONSISTENCY_NOT_NEEDED = Map.ofEntries(
            Map.entry("initialCapacity", "sizes Caffeine's tables only"),
            Map.entry("scheduler", "removes expired copies earlier only; a read checks a copy's time itself"),
            Map.entry("weakKeys", "rejected"),
            Map.entry("weakValues", "rejected"),
            Map.entry("softValues", "rejected"),
            Map.entry("withSpec", "applies the options it names through their own methods"),
            Map.entry("withSizeCountInterval", "how often the store's size is counted for its bound; the property "
                    + "test prunes at the default interval (InternalCoreTest for the interval)"));

    @Test
    void every_option_of_the_builder_is_used_by_its_oracles_or_named_with_a_reason() throws IOException {
        String parity = sources(PARITY);
        String consistency = sources(CONSISTENCY);
        List<String> missing = new ArrayList<>();
        for (String option : options(CaffeineConfigurer.class)) {
            if (!used(parity, option) && !PARITY_NOT_NEEDED.containsKey(option)) {
                missing.add("parity: " + option);
            }
        }
        Set<String> all = new TreeSet<>(options(CaffeineConfigurer.class));
        all.addAll(options(StoreConfigurer.class));
        all.addAll(options(DistributedCaffeine.class));
        for (String option : all) {
            if (!used(consistency, option) && !CONSISTENCY_NOT_NEEDED.containsKey(option)) {
                missing.add("consistency: " + option);
            }
        }
        // a reason kept for an option an oracle uses by now, or one that no longer exists, is out of date
        List<String> stale = new ArrayList<>();
        PARITY_NOT_NEEDED.keySet().stream().filter(option -> used(parity, option) || !all.contains(option))
                .forEach(option -> stale.add("parity: " + option));
        CONSISTENCY_NOT_NEEDED.keySet().stream().filter(option -> used(consistency, option) || !all.contains(option))
                .forEach(option -> stale.add("consistency: " + option));

        assertThat(missing).as("options no oracle uses, without a reason").isEmpty();
        assertThat(stale).as("reasons for options used by now, or gone").isEmpty();
    }

    // the fluent options: public instance methods returning the builder's own type
    private static Set<String> options(Class<?> builder) {
        Set<String> options = new TreeSet<>();
        Arrays.stream(builder.getDeclaredMethods())
                .filter(method -> Modifier.isPublic(method.getModifiers()) && !Modifier.isStatic(method.getModifiers()))
                .filter(method -> method.getReturnType() == builder)
                .map(Method::getName).forEach(options::add);
        return options;
    }

    private static String sources(List<String> files) throws IOException {
        StringBuilder text = new StringBuilder();
        for (String file : files) {
            text.append(Files.readString(TESTS.resolve(file)));
        }
        return text.toString();
    }

    // called as a method or referenced (CaffeineConfigurer::recordStats)
    private static boolean used(String source, String option) {
        return source.contains("." + option + "(") || source.contains("::" + option);
    }
}
