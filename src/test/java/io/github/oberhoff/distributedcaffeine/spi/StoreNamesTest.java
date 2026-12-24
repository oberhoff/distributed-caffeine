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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The names an adapter takes ({@link StoreNames}); what each server makes of them is checked by the contract tests.
 *
 * @author Andreas Oberhoff
 */
class StoreNamesTest {

    @ParameterizedTest
    @ValueSource(strings = {"d", " d ", "a.b", "日本", "\ud83d\ude00", "a'\"`\\$%"})
    void a_discriminator_of_any_other_characters_is_taken_as_given(String name) {
        assertThat(StoreNames.requireDiscriminator(name)).isEqualTo(name);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "a\0b", "\ud83d", "\ude00", "a\ude00\ud83db"})
    void a_blank_one_nul_and_unpaired_surrogates_are_refused(String name) {
        assertThatThrownBy(() -> StoreNames.requireDiscriminator(name)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discriminator");
    }

    @Test
    void a_discriminator_has_at_most_200_characters() {
        String longest = "d".repeat(StoreNames.MAXIMUM_DISCRIMINATOR_LENGTH);
        assertThat(StoreNames.requireDiscriminator(longest)).isEqualTo(longest);
        assertThatThrownBy(() -> StoreNames.requireDiscriminator(longest + "d"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("200");
    }
}
