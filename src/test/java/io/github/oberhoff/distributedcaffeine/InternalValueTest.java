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

import io.github.oberhoff.distributedcaffeine.spi.Write;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author Andreas Oberhoff
 */
@NullMarked
class InternalValueTest {

    @Test
    void confirming_moves_the_epoch_forward_only() {
        InternalValue<String> value = new InternalValue<>("v", 5L, 1);

        value.confirm(3);
        value.confirm(2);

        assertThat(value.epoch()).isEqualTo(3);
        assertThat(value.version()).isEqualTo(5L);
        assertThat(value.value()).isEqualTo("v");
    }

    @Test
    @SuppressWarnings("DataFlowIssue") // the null value is the point: it is rejected
    void versions_cannot_be_negative_and_values_must_be_present() {
        // 0 is the version of a value no store confirmed (InternalVersion.UNCONFIRMED)
        assertThat(new InternalValue<>("v", InternalVersion.UNCONFIRMED, 0).version()).isZero();
        assertThatThrownBy(() -> new InternalValue<>("v", -1L, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InternalValue<>(null, 1L, 0)).isInstanceOf(NullPointerException.class);
    }

    // the store starts a row's time when it applies the write, after the write was sent: the copy counts from the
    // sending, so that it ends no later than its row however long the answer took; a cut is the copy's alone, and what
    // an update decides on goes without it
    @Test
    void a_written_copy_counts_from_the_sending_and_an_update_decides_without_a_cut() {
        Write write = Write.value("h", new byte[0], new byte[0], 1).expiring(java.time.Duration.ofSeconds(10));
        InternalValue<String> copy = InternalValue.written("v", 1, 0, write, 1_000);
        copy.installed(5_000);

        assertThat(InternalExpiry.rowEnd(copy)).as("from the sending").isEqualTo(1_000 + 10_000_000_000L);

        copy.cut(2_000);
        assertThat(InternalExpiry.ownEnd(copy)).as("the copy cut").isEqualTo(2_000);
        assertThat(InternalExpiry.validLeft(copy, 1_500)).as("the row's time for an update")
                .isEqualTo(10_000_000_000L - 500);
    }
}
