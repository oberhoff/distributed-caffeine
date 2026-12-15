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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The sources of the simulation's choices (Choices): a seed gives what {@link Random} gave, the exhaustive choices
 * every sequence once, depth first (bounded, every sequence deviating at most so often), and a run that is not deterministic given its choices fails.
 *
 * @author Andreas Oberhoff
 */
class ChoicesTest {

    @Test
    void a_seed_gives_what_random_gave() {
        Choices choices = Choices.seeded(42);
        Random random = new Random(42);
        for (int i = 0; i < 100; i++) {
            long bound = 1 + i * 37L;
            assertThat(choices.next(bound)).isEqualTo(random.nextLong(bound));
        }
    }

    @Test
    void every_sequence_runs_once_also_where_the_options_depend_on_the_choices_before() {
        ExhaustiveChoices choices = new ExhaustiveChoices();
        Set<String> runs = new HashSet<>();
        List<String> order = new ArrayList<>();
        do {
            // the first point has 2 options; after 0 a point of 3 follows, after 1 none
            long first = choices.next(2);
            String run = first == 0 ? first + "," + choices.next(3) : String.valueOf(first);
            assertThat(runs.add(run)).as("each sequence once").isTrue();
            order.add(run);
        } while (choices.nextRun());

        assertThat(order).containsExactly("0,0", "0,1", "0,2", "1");
        assertThat(choices.runs()).isEqualTo(4);
    }

    @Test
    void bounded_every_sequence_deviating_at_most_so_often_runs_once() {
        ExhaustiveChoices choices = ExhaustiveChoices.deviatingAtMost(1);
        List<String> order = new ArrayList<>();
        do {
            order.add(choices.next(2) + "," + choices.next(3) + "," + choices.next(2));
        } while (choices.nextRun());

        assertThat(order).containsExactly("0,0,0", "0,0,1", "0,1,0", "0,2,0", "1,0,0");
    }

    @Test
    void a_run_is_replayed_by_the_sequence_printed() {
        ExhaustiveChoices choices = new ExhaustiveChoices();
        String printed = "";
        do {
            long a = choices.next(3);
            long b = choices.next(2);
            if (a == 2 && b == 1) {
                printed = choices.toString();
            }
        } while (choices.nextRun());

        assertThat(printed).isEqualTo("2/3 1/2");
        ExhaustiveChoices replay = ExhaustiveChoices.replaying(printed);

        assertThat(replay.next(3)).isEqualTo(2);
        assertThat(replay.next(2)).isEqualTo(1);
        assertThat(replay.nextRun()).isFalse();
    }

    @Test
    void a_run_not_deterministic_given_its_choices_fails() {
        ExhaustiveChoices choices = new ExhaustiveChoices();
        choices.next(2);
        choices.next(2);
        assertThat(choices.nextRun()).isTrue();
        choices.next(2);

        assertThatThrownBy(() -> choices.next(3)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not deterministic");
    }

    @Test
    void a_continuous_choice_is_refused() {
        ExhaustiveChoices choices = new ExhaustiveChoices();

        assertThatThrownBy(() -> choices.next(2_000_000)).isInstanceOf(IllegalArgumentException.class);
    }
}
