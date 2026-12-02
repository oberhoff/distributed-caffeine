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

import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The heartbeat's decisions, one tick at a time: a beat whose announcement did not arrive by the next tick makes the
 * feed silent, once; the next announcement of the reserved key ends the silence, once.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
class InternalHeartbeatTest {

    // the version of the last beat sent
    private final AtomicLong version = new AtomicLong();
    private final AtomicInteger silenced = new AtomicInteger();
    private final AtomicInteger resumed = new AtomicInteger();
    private final InternalHeartbeat heartbeat = new InternalHeartbeat(new InternalVersion(), beat -> {
        version.set(beat);
        return beat;
    }, silenced::incrementAndGet, resumed::incrementAndGet);

    @Test
    void a_beat_announced_before_the_next_tick_keeps_the_feed_up() {
        heartbeat.tick();
        heartbeat.received(version.get());
        heartbeat.tick();
        heartbeat.received(version.get());
        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    @Test
    void a_beat_counts_at_the_version_the_store_announced_it_at() {
        // a store assigning versions of its own (a sequence): the proposal is not what is announced
        InternalHeartbeat assigned = new InternalHeartbeat(new InternalVersion(), beat -> 7, silenced::incrementAndGet,
                resumed::incrementAndGet);
        assigned.tick();
        assigned.received(7);
        assigned.tick();

        assertThat(assigned.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    @Test
    void a_later_beat_of_another_instance_proves_the_own_one_arrived() {
        heartbeat.tick();
        heartbeat.received(version.get() + 1); // a key's versions grow in commit order: the own beat came before

        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isFalse();
    }

    @Test
    void an_earlier_beat_proves_nothing_about_the_own_one() {
        heartbeat.tick();
        heartbeat.received(version.get() - 1);

        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    @Test
    void a_missed_beat_silences_the_feed_once_and_the_next_announcement_resumes_it_once() {
        heartbeat.tick();
        heartbeat.tick();
        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);

        heartbeat.received(version.get());
        heartbeat.received(version.get() + 1);

        assertThat(heartbeat.isSilent()).isFalse();
        assertThat(resumed).hasValue(1);
    }

    // the guard open: no beat is asked for, and the store being down is the guard's business
    @Test
    void no_beat_while_the_guard_is_open_and_so_no_silence() {
        InternalHeartbeat unasked = new InternalHeartbeat(new InternalVersion(), beat -> 0, silenced::incrementAndGet,
                resumed::incrementAndGet);

        unasked.tick();
        unasked.tick();
        unasked.tick();

        assertThat(unasked.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // a beat failing proves nothing: once, it may be a passing failure; twice in a row, the feed's health cannot be
    // proven, and it counts as a missed beat (the guard does not see these failures). The next announcement resumes it
    @Test
    void two_beats_failing_in_a_row_silence_the_feed_one_does_not() {
        AtomicBoolean failing = new AtomicBoolean();
        InternalHeartbeat flaky = new InternalHeartbeat(new InternalVersion(), beat -> {
            if (failing.get()) {
                throw new IllegalStateException("refused");
            }
            version.set(beat);
            return beat;
        }, silenced::incrementAndGet, resumed::incrementAndGet);

        failing.set(true);
        flaky.tick();
        failing.set(false);
        flaky.tick();
        flaky.received(version.get());
        flaky.tick();
        assertThat(flaky.isSilent()).as("one failure").isFalse();

        flaky.received(version.get());
        failing.set(true);
        flaky.tick();
        flaky.tick();
        assertThat(flaky.isSilent()).as("two in a row").isTrue();
        assertThat(silenced).hasValue(1);

        flaky.received(version.get() + 1);
        assertThat(flaky.isSilent()).isFalse();
        assertThat(resumed).hasValue(1);
    }
}
