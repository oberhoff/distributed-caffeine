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

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongUnaryOperator;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The heartbeat's decisions, one tick at a time: a beat whose announcement did not arrive by the next tick makes the
 * feed silent, once; the next announcement of the reserved key ends the silence, once.
 *
 * @author Andreas Oberhoff
 */
class InternalHeartbeatTest {

    private static final Duration INTERVAL = Duration.ofSeconds(10);
    // past every jittered wait
    private static final Duration WAIT = Duration.ofSeconds(12);

    private final SimulatedEnvironment environment = new SimulatedEnvironment(1);
    // the version of the last beat sent, and how many were
    private final AtomicLong version = new AtomicLong();
    private final AtomicInteger sent = new AtomicInteger();
    private final AtomicInteger silenced = new AtomicInteger();
    private final AtomicInteger stillSilent = new AtomicInteger();
    private final AtomicInteger resumed = new AtomicInteger();
    private final AtomicInteger due = new AtomicInteger();
    // the instance an echo goes to while its beat is still being sent
    private final AtomicReference<@Nullable InternalHeartbeat> echoTo = new AtomicReference<>();
    private final InternalHeartbeat heartbeat = heartbeat(this::send, true);

    private long send(long beat) {
        version.set(beat);
        sent.incrementAndGet();
        return beat;
    }

    private InternalHeartbeat heartbeat(LongUnaryOperator beat, boolean exact) {
        return new InternalHeartbeat(environment, INTERVAL, new InternalVersion(), beat, () -> exact,
                silenced::incrementAndGet, stillSilent::incrementAndGet, resumed::incrementAndGet,
                due::incrementAndGet);
    }

    // a whole wait passes, then the instance's turn; whether it beat
    private boolean waited(InternalHeartbeat beating) {
        environment.advance(WAIT);
        return beating.tick();
    }

    // joined: the own first beat sent and heard
    private void join(InternalHeartbeat joining) {
        assertThat(waited(joining)).isTrue();
        joining.received(version.get());
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void an_instance_alone_beats_every_interval_and_its_echoes_keep_the_feed_up() {
        for (int i = 1; i <= 3; i++) {
            join(heartbeat);
            assertThat(sent).hasValue(i);
        }

        assertThat(heartbeat.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // one beat per interval for every instance: whoever hears one waits anew and sends nothing
    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void a_beat_heard_starts_the_wait_anew_and_nothing_is_sent() {
        join(heartbeat);

        for (int i = 1; i <= 10; i++) {
            environment.advance(Duration.ofSeconds(7));
            assertThat(heartbeat.tick()).as("nothing due").isFalse();
            heartbeat.received(version.get() + i);
        }

        assertThat(sent).as("its first alone").hasValue(1);
        assertThat(silenced).hasValue(0);
        // the others gone: it beats itself, and hears itself
        assertThat(waited(heartbeat)).isTrue();
        assertThat(sent).hasValue(2);
    }

    // joining, a beat heard may have been sent before the feed was there: the own one comes first, whatever is heard
    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void joining_an_instance_beats_itself_first_whatever_it_hears() {
        environment.advance(Duration.ofSeconds(7));
        heartbeat.received(5);
        environment.advance(Duration.ofSeconds(5));

        assertThat(heartbeat.tick()).isTrue();
        // nor does another's beat stand for the one on its way
        environment.advance(Duration.ofSeconds(7));
        heartbeat.received(version.get() + 1);
        environment.advance(Duration.ofSeconds(5));
        assertThat(heartbeat.tick()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void a_beat_counts_at_the_version_the_store_announced_it_at() {
        // a store assigning versions of its own (a sequence): the proposal is not what is announced
        InternalHeartbeat assigned = heartbeat(beat -> 7, true);
        waited(assigned);
        assigned.received(7);
        waited(assigned);

        assertThat(assigned.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // with two writable primaries, an instance's reader may be on the other one, whose beats of other instances come
    // at larger versions while the own side's writes, the own beat among them, never arrive (VISION.md, "Heartbeat")
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_later_beat_of_another_instance_proves_nothing_about_the_own_one() {
        waited(heartbeat);
        heartbeat.received(version.get() + 1);

        waited(heartbeat);

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    // the store answers after it committed, so the echo may arrive before the beat's version is known here
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void an_echo_arriving_before_the_store_answered_counts() {
        InternalHeartbeat early = heartbeat(beat -> {
            requireNonNull(echoTo.get()).received(beat);
            return beat;
        }, true);
        echoTo.set(early);

        waited(early);
        waited(early);

        assertThat(early.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // polled, a poll returns a key's latest version only, read where the commands write: a later beat there proves
    // that the own one was stored before it
    @Test
    @Covers(operations = {Operation.HEARTBEAT, Operation.POLL}, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void polled_a_later_beat_of_another_instance_proves_the_own_one_arrived() {
        InternalHeartbeat polled = heartbeat(this::send, false);
        waited(polled);
        polled.received(version.get() + 1);

        waited(polled);

        assertThat(polled.isSilent()).isFalse();
        assertThat(polled.asks()).as("read where the commands write: nothing to look up").isFalse();
    }

    // polled: a beat heard in an earlier interval proves nothing about a later own one, however large its version (a
    // beat of another instance whose clock runs ahead, lost in a failover: the own beats after it come below it)
    @Test
    @Covers(operations = {Operation.HEARTBEAT, Operation.POLL}, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void polled_a_larger_beat_heard_before_the_own_one_was_sent_proves_nothing() {
        InternalHeartbeat polled = heartbeat(this::send, false);
        waited(polled);
        polled.received(Long.MAX_VALUE / 2);
        waited(polled);

        waited(polled);

        assertThat(polled.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    // an echo of an earlier beat arriving after the next one was sent: that beat was missed, and the late echo proves
    // nothing about the next one
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_late_echo_proves_nothing_about_the_next_beat() {
        waited(heartbeat);
        long first = version.get();
        waited(heartbeat);
        assertThat(silenced).hasValue(1);
        heartbeat.received(first); // resumes
        heartbeat.received(first);

        waited(heartbeat);

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.LOSS)
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.LOST)
    void a_missed_beat_silences_the_feed_once_and_the_next_announcement_resumes_it_once() {
        waited(heartbeat);
        waited(heartbeat);
        waited(heartbeat);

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
        waited(heartbeat);
        waited(heartbeat); // the first one missed, the second sent
        heartbeat.reestablished();
        heartbeat.received(version.get() + 1); // another instance's

        assertThat(waited(heartbeat)).as("the own proof is owed again").isTrue();

        assertThat(heartbeat.isSilent()).isFalse();
        assertThat(silenced).hasValue(1);
        waited(heartbeat); // the one sent since, missed
        assertThat(silenced).hasValue(2);
    }

    // the feed re-established while the instance only heard others: their beats prove nothing about it until its own
    // did
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.GAP)
    void after_the_feed_was_re_established_the_instance_beats_itself_first() {
        join(heartbeat);
        heartbeat.received(version.get() + 1);
        heartbeat.reestablished();
        environment.advance(Duration.ofSeconds(7));
        heartbeat.received(version.get() + 2);
        environment.advance(Duration.ofSeconds(5));

        assertThat(heartbeat.tick()).isTrue();
        assertThat(sent).hasValue(2);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.FEED, faults = Fault.GAP)
    void a_beat_on_its_way_while_the_feed_is_re_established_proves_nothing() {
        AtomicReference<@Nullable InternalHeartbeat> beating = new AtomicReference<>();
        InternalHeartbeat racing = heartbeat(beat -> {
            InternalHeartbeat reestablished = beating.getAndSet(null);
            if (reestablished != null) {
                reestablished.reestablished();
            }
            return beat;
        }, true);
        beating.set(racing);
        waited(racing);

        waited(racing);
        assertThat(silenced).hasValue(0);
        waited(racing);
        assertThat(silenced).hasValue(1);
    }

    // the guard open: no beat is asked for, and the store being down is the guard's business
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void no_beat_while_the_guard_is_open_and_so_no_silence() {
        InternalHeartbeat unasked = heartbeat(beat -> 0, true);

        waited(unasked);
        waited(unasked);
        waited(unasked);

        assertThat(unasked.isSilent()).isFalse();
        assertThat(silenced).hasValue(0);
    }

    // a beat failing proves nothing: once, it may be a passing failure; twice in a row, the feed's health cannot be
    // proven, and it counts as a missed beat (the guard does not see these failures). The next announcement resumes it
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void two_beats_failing_in_a_row_silence_the_feed_one_does_not() {
        AtomicBoolean failing = new AtomicBoolean();
        InternalHeartbeat flaky = heartbeat(beat -> {
            if (failing.get()) {
                throw new IllegalStateException("refused");
            }
            return send(beat);
        }, true);

        failing.set(true);
        waited(flaky);
        failing.set(false);
        join(flaky);
        assertThat(flaky.isSilent()).as("one failure").isFalse();

        failing.set(true);
        waited(flaky);
        waited(flaky);
        assertThat(flaky.isSilent()).as("two in a row").isTrue();
        assertThat(silenced).hasValue(1);

        flaky.received(version.get() + 1);
        assertThat(flaky.isSilent()).isFalse();
        assertThat(resumed).hasValue(1);
    }

    // the look at the stored beat

    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void only_beats_of_others_are_looked_up() {
        assertThat(heartbeat.asks()).as("nothing heard, the own proof owed").isFalse();
        waited(heartbeat);
        heartbeat.received(version.get() - 1);
        assertThat(heartbeat.asks()).as("the own one on its way").isFalse();
        heartbeat.received(version.get());
        assertThat(heartbeat.asks()).as("the own one proves the server too").isFalse();

        heartbeat.received(version.get() + 1);

        assertThat(heartbeat.asks()).isTrue();
        heartbeat.stored(version.get() + 1);
        assertThat(due).as("stored as heard").hasValue(0);
        assertThat(heartbeat.asks()).as("looked up already").isFalse();
    }

    // the reader on another server than the commands: what is heard is not what is stored
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_STATE, faults = Fault.SPLIT)
    void a_beat_heard_that_is_not_the_stored_one_makes_the_instance_beat_itself() {
        long[] stored = {0, 1, 3}; // none; an older one than heard; one never heard
        for (long found : stored) {
            join(heartbeat);
            long heard = version.get() + 2;
            heartbeat.received(heard);
            int before = due.get();
            assertThat(heartbeat.asks()).isTrue();

            heartbeat.stored(found == 0 ? 0 : version.get() + found);

            assertThat(due).as("stored %d", found).hasValue(before + 1);
            assertThat(heartbeat.untilDue()).isLessThanOrEqualTo(Duration.ZERO);
            heartbeat.received(heard + 5);
            assertThat(heartbeat.tick()).as("no beat of another puts it off").isTrue();
            assertThat(silenced).hasValue(0);
            heartbeat.received(version.get());
        }
        // one heard, but a larger one too, which the store never had: written elsewhere
        join(heartbeat);
        heartbeat.received(version.get() + 1);
        heartbeat.received(version.get() + 2);
        int before = due.get();
        assertThat(heartbeat.asks()).isTrue();
        heartbeat.stored(version.get() + 1);
        assertThat(due).hasValue(before + 1);
        // and once its own does not come either, the feed is silent
        waited(heartbeat);
        waited(heartbeat);
        assertThat(silenced).hasValue(1);
    }

    // beats and the look cross: a newer beat arriving during the read, or stored and heard right before it
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_beat_arriving_during_the_look_is_no_mismatch() {
        join(heartbeat);
        long own = version.get();
        heartbeat.received(own + 1);
        assertThat(heartbeat.asks()).isTrue();
        heartbeat.received(own + 2);
        heartbeat.stored(own + 1); // read before the second was written
        assertThat(due).hasValue(0);

        assertThat(heartbeat.asks()).as("the second still to be looked up").isTrue();
        heartbeat.received(own + 3);
        heartbeat.stored(own + 3); // read after the third was written
        assertThat(due).hasValue(0);
        assertThat(heartbeat.asks()).isFalse();
    }

    // an own beat sent and proven during the look says more than what the look found
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_look_overtaken_by_an_own_proof_or_a_resume_says_nothing() {
        join(heartbeat);
        heartbeat.received(version.get() + 1);
        assertThat(heartbeat.asks()).isTrue();
        join(heartbeat);
        heartbeat.stored(1);
        assertThat(due).hasValue(0);

        heartbeat.received(version.get() + 1);
        assertThat(heartbeat.asks()).isTrue();
        heartbeat.reestablished();
        heartbeat.notStored();
        assertThat(due).hasValue(0);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_look_that_fails_makes_the_instance_beat_itself() {
        join(heartbeat);
        heartbeat.received(version.get() + 1);
        assertThat(heartbeat.asks()).isTrue();

        heartbeat.notStored();

        assertThat(due).hasValue(1);
        assertThat(heartbeat.tick()).isTrue();
        assertThat(sent).hasValue(2);
    }
}
