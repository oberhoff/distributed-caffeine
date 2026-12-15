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

import io.github.oberhoff.distributedcaffeine.catalog.Covers;
import io.github.oberhoff.distributedcaffeine.catalog.Fault;
import io.github.oberhoff.distributedcaffeine.catalog.Operation;
import io.github.oberhoff.distributedcaffeine.catalog.Seam;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The heartbeat's decisions, one tick at a time: a beat whose announcement did not arrive by the next tick makes the
 * feed silent, once; the next announcement of the reserved key ends the silence, once.
 *
 * @author Andreas Oberhoff
 */
class InternalHeartbeatTest {

    // the version of the last beat sent
    private final AtomicLong version = new AtomicLong();
    private final AtomicInteger silenced = new AtomicInteger();
    private final AtomicInteger stillSilent = new AtomicInteger();
    private final AtomicInteger resumed = new AtomicInteger();
    // the instance an echo goes to while its beat is still being sent
    private final AtomicReference<@Nullable InternalHeartbeat> echoTo = new AtomicReference<>();
    private final InternalHeartbeat heartbeat = new InternalHeartbeat(new InternalVersion(), beat -> {
        version.set(beat);
        return beat;
    }, () -> true, silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);

    @Test
    @Covers(operations = Operation.HEARTBEAT)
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
    @Covers(operations = Operation.HEARTBEAT)
    void a_beat_counts_at_the_version_the_store_announced_it_at() {
        // a store assigning versions of its own (a sequence): the proposal is not what is announced
        InternalHeartbeat assigned = new InternalHeartbeat(new InternalVersion(), beat -> 7, () -> true,
                silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);
        assigned.tick();
        assigned.received(7);
        assigned.tick();

        assertThat(assigned.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // with two writable primaries, an instance's reader may be on the other one, whose beats of other instances come
    // at larger versions while the own side's writes, the own beat among them, never arrive (VISION.md, "Open work")
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_later_beat_of_another_instance_proves_nothing_about_the_own_one() {
        heartbeat.tick();
        heartbeat.received(version.get() + 1);

        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    // the store answers after it committed, so the echo may arrive before the beat's version is known here
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void an_echo_arriving_before_the_store_answered_counts() {
        InternalHeartbeat early = new InternalHeartbeat(new InternalVersion(), beat -> {
            version.set(beat);
            requireNonNull(echoTo.get()).received(beat);
            return beat;
        }, () -> true, silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);
        echoTo.set(early);

        early.tick();
        early.tick();

        assertThat(early.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // polled, a poll returns a key's latest version only, read where the commands write: a later beat there proves
    // that the own one was stored before it
    @Test
    @Covers(operations = {Operation.HEARTBEAT, Operation.POLL}, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void polled_a_later_beat_of_another_instance_proves_the_own_one_arrived() {
        InternalHeartbeat polled = new InternalHeartbeat(new InternalVersion(), beat -> {
            version.set(beat);
            return beat;
        }, () -> false, silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);
        polled.tick();
        polled.received(version.get() + 1);

        polled.tick();

        assertThat(polled.isSilent()).isFalse();
    }

    // polled: a beat heard in an earlier interval proves nothing about a later own one, however large its version (a
    // beat of another instance whose clock runs ahead, lost in a failover: the own beats after it come below it)
    @Test
    @Covers(operations = {Operation.HEARTBEAT, Operation.POLL}, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void polled_a_larger_beat_heard_before_the_own_one_was_sent_proves_nothing() {
        InternalHeartbeat polled = new InternalHeartbeat(new InternalVersion(), beat -> {
            version.set(beat);
            return beat;
        }, () -> false, silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);
        polled.tick();
        polled.received(Long.MAX_VALUE / 2);
        polled.tick();

        polled.tick();

        assertThat(polled.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    // an echo of an earlier beat arriving after the next tick: that beat was missed, and the late echo proves nothing
    // about the next one
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_late_echo_proves_nothing_about_the_next_beat() {
        heartbeat.tick();
        long first = version.get();
        heartbeat.tick();
        assertThat(silenced).hasValue(1);
        heartbeat.received(first); // resumes
        heartbeat.received(first);

        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void an_earlier_beat_proves_nothing_about_the_own_one() {
        heartbeat.tick();
        heartbeat.received(version.get() - 1);

        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.LOSS)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.LOST)
    void a_missed_beat_silences_the_feed_once_and_the_next_announcement_resumes_it_once() {
        heartbeat.tick();
        heartbeat.tick();
        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
        assertThat(stillSilent).as("missed again").hasValue(1);

        heartbeat.received(version.get());
        heartbeat.received(version.get() + 1);

        assertThat(heartbeat.isSilent()).isFalse();
        assertThat(resumed).hasValue(1);
    }

    // a beat sent before the feed was re-established may be lost with the rest, whether it was on its way then or not:
    // another instance's beat ends the silence, and the lost one must not start it again
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.GAP)
    void a_beat_sent_before_the_feed_was_re_established_proves_nothing() {
        heartbeat.tick();
        heartbeat.tick(); // the first one missed, the second sent
        heartbeat.reestablished();
        heartbeat.received(version.get() + 1); // another instance's

        heartbeat.tick();

        assertThat(heartbeat.isSilent()).isFalse();
        assertThat(silenced).hasValue(1);
        heartbeat.tick(); // the one sent since, missed
        assertThat(silenced).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.GAP)
    void a_beat_on_its_way_while_the_feed_is_re_established_proves_nothing() {
        AtomicReference<@Nullable InternalHeartbeat> beating = new AtomicReference<>();
        InternalHeartbeat racing = new InternalHeartbeat(new InternalVersion(), beat -> {
            InternalHeartbeat reestablished = beating.getAndSet(null);
            if (reestablished != null) {
                reestablished.reestablished();
            }
            return beat;
        }, () -> true, silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);
        beating.set(racing);
        racing.tick();

        racing.tick();
        assertThat(silenced).hasValue(0);
        racing.tick();
        assertThat(silenced).hasValue(1);
    }

    // the guard open: no beat is asked for, and the store being down is the guard's business
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void no_beat_while_the_guard_is_open_and_so_no_silence() {
        InternalHeartbeat unasked = new InternalHeartbeat(new InternalVersion(), beat -> 0, () -> true,
                silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);

        unasked.tick();
        unasked.tick();
        unasked.tick();

        assertThat(unasked.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // a beat failing proves nothing: once, it may be a passing failure; twice in a row, the feed's health cannot be
    // proven, and it counts as a missed beat (the guard does not see these failures). The next announcement resumes it
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void two_beats_failing_in_a_row_silence_the_feed_one_does_not() {
        AtomicBoolean failing = new AtomicBoolean();
        InternalHeartbeat flaky = new InternalHeartbeat(new InternalVersion(), beat -> {
            if (failing.get()) {
                throw new IllegalStateException("refused");
            }
            version.set(beat);
            return beat;
        }, () -> true, silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet);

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
