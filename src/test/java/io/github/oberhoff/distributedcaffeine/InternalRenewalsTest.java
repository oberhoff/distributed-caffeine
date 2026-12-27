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
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The renewals' timing (InternalRenewals), driven by hand: the clock, the scheduled checks and the executor are the
 * test's, so that when a key is due, how many touches go out and how they are batched are exact.
 *
 * @author Andreas Oberhoff
 */
class InternalRenewalsTest {

    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);

    // the core's part, by hand: checks and calls queued, the touches recorded, every touch applied
    static final class Host implements InternalRenewals.Host<String> {

        long now;
        // the next touch calls failing at once (the guard open), and how many
        int failing;
        final List<InternalValue.Extension> fellBack = new ArrayList<>();
        // read and filled by two threads in InternalInterleavingTest
        final Deque<Runnable> checks = new ConcurrentLinkedDeque<>();
        final Deque<Runnable> calls = new ConcurrentLinkedDeque<>();
        // the end the last touch gave its row
        long touchedUntil;
        final List<List<String>> touched = new ArrayList<>();

        @Override
        public int touch(List<Touch> touches) {
            if (failing > 0) {
                failing--;
                throw new StoreException("the guard is open", true);
            }
            touched.add(touches.stream().map(Touch::hash).toList());
            touchedUntil = now + touches.get(touches.size() - 1).expiresAfter().toNanos();
            return touches.size();
        }

        @Override
        public Map<String, Long> liveVersions(Collection<String> hashes) {
            return Map.of();
        }

        @Override
        public void renewed(InternalKey<String> key, InternalValue.Extension extension) {
            // nothing held here
        }

        @Override
        public void fellBack(InternalKey<String> key, InternalValue.Extension extension) {
            fellBack.add(extension);
        }

        // the copies a newer one replaced here
        final List<InternalValue<?>> superseded = new ArrayList<>();

        @Override
        public boolean superseded(InternalKey<String> key, InternalValue.Extension extension) {
            return superseded.stream().anyMatch(copy -> copy.extension() == extension);
        }

        @Override
        public long now() {
            return now;
        }

        @Override
        public void schedule(Runnable task, Duration delay) {
            checks.add(task);
        }

        @Override
        public void execute(Runnable task) {
            calls.add(task);
        }

        @Override
        public void counted(int renewed, int refused, int failed) {
            // not counted here
        }

        // a second passes: the check scheduled runs, and with it, unless held back, the call it started
        void second(boolean runCalls) {
            now += SECOND;
            Runnable check = checks.poll();
            if (check != null) {
                check.run();
            }
            if (runCalls) {
                runCalls();
            }
        }

        void runCalls() {
            while (!calls.isEmpty()) {
                calls.poll().run();
            }
        }

        List<String> flat() {
            return touched.stream().flatMap(List::stream).toList();
        }
    }

    static InternalKey<String> key(String name) {
        return new InternalHasher<String>(null).wrap(name);
    }

    // a copy of a row written now that lives the duration, installed now
    static InternalValue<String> copy(Host host, Duration lifetime) {
        InternalValue<String> copy = new InternalValue<>("v", 1, 0, Duration.ZERO, lifetime);
        copy.installed(host.now);
        return copy;
    }

    @Test
    @Covers(operations = Operation.RENEWAL)
    void the_lead_is_the_margin_from_the_operation_timeout_at_most_half_the_duration() {
        InternalRenewals<String> renewals = new InternalRenewals<>(new Host(), Duration.ofSeconds(10));
        // a check (1 s), a call in flight and its own: three attempts of 10 s and the back-offs (100 ms) each
        long margin = SECOND + 2 * InternalStoreGuard.longestCall(Duration.ofSeconds(10)).toNanos();
        assertThat(margin).isEqualTo(TimeUnit.MILLISECONDS.toNanos(61_200));
        assertThat(renewals.lead(TimeUnit.HOURS.toNanos(1))).as("a long duration: the margin").isEqualTo(margin);
        assertThat(renewals.lead(TimeUnit.SECONDS.toNanos(30))).as("a short one: half of it")
                .isEqualTo(TimeUnit.SECONDS.toNanos(15));
        assertThat(new InternalRenewals<>(new Host(), Duration.ofSeconds(2)).lead(TimeUnit.HOURS.toNanos(1)))
                .as("a shorter timeout, a shorter margin").isEqualTo(SECOND + 2 * TimeUnit.MILLISECONDS.toNanos(6_100));
    }

    // read a hundred times a second for a minute, a key of five seconds is touched about twice per duration: when its
    // row has half the duration left, not per read
    @Test
    @Covers(operations = Operation.RENEWAL)
    void a_hot_short_key_is_touched_twice_per_duration_not_per_read() {
        Host host = new Host();
        InternalRenewals<String> renewals = new InternalRenewals<>(host, Duration.ofSeconds(10));
        long duration = TimeUnit.SECONDS.toNanos(5);
        InternalValue<String> copy = copy(host, Duration.ofNanos(duration));
        InternalKey<String> key = key("hot");
        for (int second = 0; second < 60; second++) {
            for (int read = 0; read < 100; read++) {
                host.now += SECOND / 100;
                renewals.extended(key, copy, host.now + duration, duration);
            }
            host.now -= SECOND; // the reads took this second; the check at its end
            host.second(true);
        }

        assertThat(host.flat()).as("about two touches per duration of five seconds, 6000 reads").hasSizeBetween(20, 25);
    }

    @Test
    @Covers(operations = Operation.RENEWAL)
    void a_key_not_due_is_not_touched_and_a_key_not_read_is_left_to_run_out() {
        Host host = new Host();
        InternalRenewals<String> renewals = new InternalRenewals<>(host, Duration.ofSeconds(10));
        long duration = TimeUnit.MINUTES.toNanos(30);
        InternalValue<String> copy = copy(host, Duration.ofNanos(duration));
        renewals.extended(key("session"), copy, host.now + duration, duration);
        // due 61.2 s before minute thirty
        while (host.now < duration - TimeUnit.MILLISECONDS.toNanos(61_200) - SECOND) {
            host.second(true);
        }
        assertThat(host.touched).as("not due yet").isEmpty();
        host.second(true);
        host.second(true);
        assertThat(host.touched).as("due: one touch").hasSize(1);
        for (int second = 0; second < 120; second++) {
            host.second(true);
        }
        assertThat(host.touched).as("not read since: nothing more").hasSize(1);
    }

    // a renewal call outlasting the checks: no second call while it runs, and the keys due meanwhile go out together in
    // the next one, so that a slow store gets larger batches, not more calls at once
    @Test
    @Covers(operations = Operation.RENEWAL)
    void one_call_at_a_time_and_the_keys_due_meanwhile_in_the_next_batch() {
        Host host = new Host();
        InternalRenewals<String> renewals = new InternalRenewals<>(host, Duration.ofSeconds(10));
        long duration = TimeUnit.SECONDS.toNanos(10);
        for (String name : List.of("a", "b", "c")) {
            InternalValue<String> copy = copy(host, Duration.ofNanos(duration));
            renewals.extended(key(name), copy, host.now + duration, duration);
            host.now += 2 * SECOND; // due 2 s apart: a at 5 s, b at 7 s, c at 9 s
        }
        host.now = 0;
        for (int second = 0; second < 5; second++) {
            host.second(false);
        }
        assertThat(host.calls).as("a due: one call started, held").hasSize(1);
        for (int second = 0; second < 4; second++) {
            host.second(false);
        }
        assertThat(host.calls).as("b and c due meanwhile: no second call").hasSize(1);

        host.runCalls();

        assertThat(host.touched).as("a and the keys due meanwhile, all in the call's batch").hasSize(1);
        assertThat(host.touched.get(0)).hasSize(3);
    }

    // a touch failing fast (the guard open) while another call can still finish before the row's end: tried again by
    // the next check, the copy keeping its extension meanwhile; one failing when no call could finish any more: the
    // copy falls back at once
    @Test
    @Covers(operations = Operation.RENEWAL, seams = Seam.STORE_CALL, faults = Fault.FAILS)
    void a_renewal_failing_fast_is_tried_again_while_another_call_can_still_land() {
        Host host = new Host();
        InternalRenewals<String> renewals = new InternalRenewals<>(host, Duration.ofSeconds(1));
        long duration = TimeUnit.MINUTES.toNanos(30);
        InternalValue<String> copy = copy(host, Duration.ofNanos(duration));
        renewals.extended(key("session"), copy, host.now + duration, duration);
        host.failing = 2;
        // due 7.2 s before the row's end (a check, twice three attempts of a second and the back-offs)
        while (host.touched.isEmpty() && host.now < duration) {
            host.second(true);
        }

        assertThat(host.touched).as("tried again after two fast failures, then renewed").hasSize(1);
        assertThat(host.fellBack).as("never fallen back meanwhile").isEmpty();
        assertThat(copy.renewedUntil()).as("renewed to the read's end").isEqualTo(duration);

        Host late = new Host();
        InternalRenewals<String> lateRenewals = new InternalRenewals<>(late, Duration.ofSeconds(1));
        long shortDuration = TimeUnit.SECONDS.toNanos(4);
        InternalValue<String> shortCopy = copy(late, Duration.ofNanos(shortDuration));
        lateRenewals.extended(key("short"), shortCopy, late.now + shortDuration, shortDuration);
        late.failing = 1;
        // due at half its duration, 2 s left: less than a call of three attempts of a second
        late.second(true);
        late.second(true);
        assertThat(late.fellBack).as("no time for another call: fallen back").containsExactly(shortCopy.extension());
    }

    // a copy superseded by a newer one here since its read (a write here or elsewhere carried the time): its renewal
    // would only be refused and confirmed by a read, so it is left out
    @Test
    @Covers(operations = Operation.RENEWAL)
    void a_superseded_copy_is_not_renewed() {
        Host host = new Host();
        InternalRenewals<String> renewals = new InternalRenewals<>(host, Duration.ofSeconds(10));
        long duration = TimeUnit.SECONDS.toNanos(10);
        InternalValue<String> copy = copy(host, Duration.ofNanos(duration));
        renewals.extended(key("replaced"), copy, host.now + duration, duration);
        host.superseded.add(copy);
        // evicted here since its read, but not superseded: the read happened, so its row is renewed all the same
        InternalValue<String> evicted = copy(host, Duration.ofNanos(duration));
        renewals.extended(key("evicted"), evicted, host.now + duration, duration);
        for (int second = 0; second < 12; second++) {
            host.second(true);
        }

        assertThat(host.flat()).as("only the evicted one touched")
                .containsExactly(new InternalHasher<String>(null).wrap("evicted").hash());
        assertThat(host.fellBack).isEmpty();
    }

    // a backlog larger than a batch: each call touches at most a batch, those whose rows end first first
    @Test
    @Covers(operations = Operation.RENEWAL)
    void a_backlog_goes_out_in_batches_the_most_urgent_first() {
        Host host = new Host();
        InternalRenewals<String> renewals = new InternalRenewals<>(host, Duration.ofSeconds(10));
        long duration = TimeUnit.SECONDS.toNanos(10);
        int keys = InternalRenewals.BATCH + 500;
        for (int i = 0; i < keys; i++) {
            // the later the key, the earlier its row ends
            InternalValue<String> copy = copy(host, Duration.ofNanos(duration - i * 1_000L));
            renewals.extended(key("k" + i), copy, host.now + duration, duration);
        }
        for (int second = 0; second < 6; second++) {
            host.second(false);
        }
        host.runCalls();

        assertThat(host.touched).as("two calls").hasSize(2);
        assertThat(host.touched.get(0)).as("a batch").hasSize(InternalRenewals.BATCH);
        assertThat(host.touched.get(0)).as("the rows ending first").contains(new InternalHasher<String>(null)
                .wrap("k" + (keys - 1)).hash()).doesNotContain(new InternalHasher<String>(null).wrap("k0").hash());
        assertThat(host.touched.get(1)).hasSize(500);
    }
}
