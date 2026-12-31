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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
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
        joining.received(version.get(), environment.nanoTime());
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
            heartbeat.received(version.get() + i, environment.nanoTime());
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
        heartbeat.received(5, environment.nanoTime());
        environment.advance(Duration.ofSeconds(5));

        assertThat(heartbeat.tick()).isTrue();
        // nor does another's beat stand for the one on its way
        environment.advance(Duration.ofSeconds(7));
        heartbeat.received(version.get() + 1, environment.nanoTime());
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
        assigned.received(7, environment.nanoTime());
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
        heartbeat.received(version.get() + 1, environment.nanoTime());

        waited(heartbeat);

        assertThat(heartbeat.isSilent()).isTrue();
        assertThat(silenced).hasValue(1);
    }

    // the store answers after it committed, so the echo may arrive before the beat's version is known here
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void an_echo_arriving_before_the_store_answered_counts() {
        InternalHeartbeat early = heartbeat(beat -> {
            requireNonNull(echoTo.get()).received(beat, environment.nanoTime());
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
        polled.received(version.get() + 1, environment.nanoTime());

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
        polled.received(Long.MAX_VALUE / 2, environment.nanoTime());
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
        heartbeat.received(first, environment.nanoTime()); // resumes
        heartbeat.received(first, environment.nanoTime());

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

        heartbeat.received(version.get(), environment.nanoTime());
        heartbeat.received(version.get() + 1, environment.nanoTime());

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
        heartbeat.received(version.get() + 1, environment.nanoTime()); // another instance's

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
        heartbeat.received(version.get() + 1, environment.nanoTime());
        heartbeat.reestablished();
        environment.advance(Duration.ofSeconds(7));
        heartbeat.received(version.get() + 2, environment.nanoTime());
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

    // the guard open: no beat is asked for, and the store being down is the guard's business, so nothing is told or
    // re-established. But the copies are not trusted once the guard closes, until a beat arrived: the feed may have
    // died with the store (the review, 2026-12-30)
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void beats_not_sent_as_the_guard_is_open_leave_the_feed_unproven_and_tell_nothing() {
        AtomicBoolean open = new AtomicBoolean(true);
        InternalHeartbeat unasked = heartbeat(beat -> open.get() ? 0 : send(beat), true);

        waited(unasked);
        assertThat(unasked.isSilent()).as("once").isFalse();
        waited(unasked);
        waited(unasked);
        assertThat(unasked.isSilent()).isTrue();
        assertThat(silenced).hasValue(0);
        assertThat(stillSilent).hasValue(0);

        open.set(false);
        waited(unasked);
        assertThat(unasked.isSilent()).as("the first beat since on its way").isTrue();
        assertThat(silenced).hasValue(0);
        waited(unasked);
        assertThat(silenced).as("missed: the feed died meanwhile").hasValue(1);

        unasked.received(version.get(), environment.nanoTime());
        assertThat(unasked.isSilent()).isFalse();
        assertThat(resumed).hasValue(1);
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

        flaky.received(version.get() + 1, environment.nanoTime());
        assertThat(flaky.isSilent()).isFalse();
        assertThat(resumed).hasValue(1);
    }

    // the look at the stored beat

    @Test
    @Covers(operations = Operation.HEARTBEAT)
    void only_beats_of_others_are_looked_up() {
        assertThat(heartbeat.asks()).as("nothing heard, the own proof owed").isFalse();
        waited(heartbeat);
        heartbeat.received(version.get() - 1, environment.nanoTime());
        assertThat(heartbeat.asks()).as("the own one on its way").isFalse();
        heartbeat.received(version.get(), environment.nanoTime());
        assertThat(heartbeat.asks()).as("the own one proves the server too").isFalse();

        heartbeat.received(version.get() + 1, environment.nanoTime());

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
            heartbeat.received(heard, environment.nanoTime());
            int before = due.get();
            assertThat(heartbeat.asks()).isTrue();

            heartbeat.stored(found == 0 ? 0 : version.get() + found);

            assertThat(due).as("stored %d", found).hasValue(before + 1);
            assertThat(heartbeat.untilDue()).as("almost at once").isLessThanOrEqualTo(INTERVAL.dividedBy(10));
            heartbeat.received(heard + 5, environment.nanoTime());
            environment.advance(INTERVAL.dividedBy(10));
            assertThat(heartbeat.tick()).as("no beat of another puts it off").isTrue();
            assertThat(silenced).hasValue(0);
            heartbeat.received(version.get(), environment.nanoTime());
        }
        // one heard, but a larger one too, which the store never had: written elsewhere
        join(heartbeat);
        heartbeat.received(version.get() + 1, environment.nanoTime());
        heartbeat.received(version.get() + 2, environment.nanoTime());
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
        heartbeat.received(own + 1, environment.nanoTime());
        assertThat(heartbeat.asks()).isTrue();
        heartbeat.received(own + 2, environment.nanoTime());
        heartbeat.stored(own + 1); // read before the second was written
        assertThat(due).hasValue(0);

        assertThat(heartbeat.asks()).as("the second still to be looked up").isTrue();
        heartbeat.received(own + 3, environment.nanoTime());
        heartbeat.stored(own + 3); // read after the third was written
        assertThat(due).hasValue(0);
        assertThat(heartbeat.asks()).isFalse();
    }

    // an own beat sent and proven during the look says more than what the look found
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.MESSAGE, faults = Fault.REORDERED)
    void a_look_overtaken_by_an_own_proof_or_a_resume_says_nothing() {
        join(heartbeat);
        heartbeat.received(version.get() + 1, environment.nanoTime());
        assertThat(heartbeat.asks()).isTrue();
        join(heartbeat);
        heartbeat.stored(1);
        assertThat(due).hasValue(0);

        heartbeat.received(version.get() + 1, environment.nanoTime());
        assertThat(heartbeat.asks()).isTrue();
        heartbeat.reestablished();
        heartbeat.notStored();
        assertThat(due).hasValue(0);
    }

    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_look_that_fails_makes_the_instance_beat_itself() {
        join(heartbeat);
        heartbeat.received(version.get() + 1, environment.nanoTime());
        assertThat(heartbeat.asks()).isTrue();

        heartbeat.notStored();

        assertThat(due).hasValue(1);
        environment.advance(INTERVAL.dividedBy(10));
        assertThat(heartbeat.tick()).isTrue();
        assertThat(sent).hasValue(2);
    }

    // a look that failed did so for every cache of the table: their beats do not all go out in the same moment. One
    // that found another beat is answered at once, as the feed may be another server's
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void the_beats_after_a_look_that_failed_are_spread() {
        Set<Duration> waits = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            InternalHeartbeat one = heartbeat(this::send, true);
            join(one);
            one.received(version.get() + 1, environment.nanoTime());
            assertThat(one.asks()).isTrue();
            one.notStored();
            assertThat(one.untilDue()).isBetween(Duration.ZERO, INTERVAL.dividedBy(10));
            waits.add(one.untilDue());

            InternalHeartbeat other = heartbeat(this::send, true);
            join(other);
            other.received(version.get() + 1, environment.nanoTime());
            assertThat(other.asks()).isTrue();
            other.stored(1);
            assertThat(other.untilDue()).isEqualTo(Duration.ZERO);
        }
        assertThat(waits).hasSizeGreaterThan(10);
    }

    // the store answering slower than a wait: the echo has its time from when the beat was sent (the review,
    // 2026-12-30)
    @Test
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.STORE_CALL, faults = Fault.SLOWER_THAN_WINDOW)
    void a_beat_slower_than_the_wait_is_given_its_time_to_arrive() {
        InternalHeartbeat slow = heartbeat(beat -> {
            environment.advance(Duration.ofSeconds(13));
            return send(beat);
        }, true);
        assertThat(waited(slow)).isTrue();

        assertThat(slow.tick()).as("the next turn, at once as the core asks for it where no wait is left").isFalse();
        assertThat(slow.untilDue()).isPositive();
        slow.received(version.get(), environment.nanoTime());
        waited(slow);
        assertThat(silenced).hasValue(0);
    }

    // a cache far behind in processing what it was delivered, the beats of others among it: they put the own one off no
    // longer, and its own does not arrive in time either (the review, 2026-12-30)
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Covers(operations = Operation.HEARTBEAT, seams = Seam.EXECUTOR_HOP, faults = Fault.SLOWER_THAN_WINDOW)
    void beats_processed_long_after_they_arrived_do_not_put_the_own_one_off(boolean exact) {
        InternalHeartbeat behind = heartbeat(this::send, exact);
        join(behind);
        long last = version.get();

        for (int i = 1; i <= 4 && !behind.isSilent(); i++) {
            environment.advance(Duration.ofSeconds(8));
            // those of others, all older than the own one sent meanwhile
            behind.received(last + i, environment.nanoTime() - Duration.ofSeconds(60).toNanos());
            behind.tick();
        }

        assertThat(behind.isSilent()).as("within four intervals").isTrue();
        behind.received(version.get(), environment.nanoTime() - Duration.ofSeconds(60).toNanos());
        assertThat(behind.isSilent()).as("still that far behind").isTrue();
        behind.received(version.get(), environment.nanoTime());
        assertThat(behind.isSilent()).as("caught up").isFalse();
    }
}
