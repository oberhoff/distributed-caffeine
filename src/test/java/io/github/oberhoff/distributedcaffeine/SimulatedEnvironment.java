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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.oberhoff.distributedcaffeine.testing.InMemoryDatabase;
import org.jspecify.annotations.Nullable;

import java.io.Serial;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static java.util.Objects.requireNonNull;

/**
 * A simulated environment of the core (VISION.md, "Deterministic simulation", B): its time moves only when a test
 * advances it, or when the core sleeps (a back-off, a pause: the clock moves on by the sleep, and what fell due
 * meanwhile runs at the next advance, not on the sleeping thread, which may be inside an operation, where a delivery
 * could not run with real threads); scheduled tasks run in the order they are due, on the thread that advances the
 * time; randomness comes from its choices (Choices: a seed, or every sequence in turn), the wall clock from a fixed
 * date. With the cache's executor direct ({@code Runnable::run}), what a task starts (a poll, a heartbeat,
 * maintenance, a resume) runs on that thread too, so one test thread drives virtual minutes in milliseconds.
 * <p>
 * Exploring ({@link #exploring}, VISION.md, step 9c, phase 3): the work that may run at any later moment, the hops to
 * the store executor ({@link #hop}) and the deliveries, waits as pending tasks, and at every point where more than one
 * task could run, the choices decide which one runs next: a pending one, at the time as it is, or the next scheduled
 * one due, the time moved on to it. The other randomness (jitter, an instance's node) comes from a fixed seed then,
 * as it decides no order.
 *
 * @author Andreas Oberhoff
 */
final class SimulatedEnvironment implements InternalEnvironment {

    // far more than the work due at once in any run (several instances' messages, polls, maintenance and their hops)
    private static final int TASKS_AT_ONE_INSTANT = 100_000;

    // 2026-11-03T00:00:00Z: a fixed wall clock, so that versions repeat with the seed
    private static final long EPOCH_MILLIS = 1_793_664_000_000L;

    // every choice of the simulation (Choices): seeded, or exhaustive
    private final Choices choices;
    // exploring: the order of the pending tasks and the ones due chosen; the other randomness from a fixed seed
    private final boolean exploring;
    private final Random fixed = new Random(0);
    // guarded by this, exploring only: the tasks that may run at any point from now, in the order handed over
    private final List<Runnable> pending = new ArrayList<>();
    // guarded by this, exploring only: settling, every task in one order (the pending ones as handed over, then the
    // ones due), no choice taken
    private boolean settling;
    // guarded by this: the tasks due, the time (nanoseconds since the start), the order of tasks due at once
    private final PriorityQueue<Task> due = new PriorityQueue<>();
    private long now;
    private long sequence;
    // guarded by this, while counted (countingSources): per source, the tasks it handed over, a source named by the
    // code that scheduled them (the liveness per task source, VISION.md, step 9c, phase 3)
    private @Nullable Map<String, Long> sources;
    // guarded by this: where a test injects errors
    private Faults faults = Faults.NONE;
    // guarded by this, exploring only: whether a hop may also run at once in the caller (hopOrRunHere)
    private boolean callerRuns;

    SimulatedEnvironment(long seed) {
        this(Choices.seeded(seed));
    }

    SimulatedEnvironment(Choices choices) {
        this(choices, false);
    }

    private SimulatedEnvironment(Choices choices, boolean exploring) {
        this.choices = choices;
        this.exploring = exploring;
    }

    /**
     * Returns an environment whose order of work the choices decide (see the class).
     *
     * @param choices the choices, exhaustive ones to go through every order
     * @return the environment
     */
    static SimulatedEnvironment exploring(Choices choices) {
        return new SimulatedEnvironment(choices, true);
    }

    /**
     * Lets every later hop through {@link #hopOrRunHere} run at once in the caller too, a choice at each (exploring).
     *
     * @param enabled whether hops may run in the caller
     */
    synchronized void callerRuns(boolean enabled) {
        this.callerRuns = enabled;
    }

    /**
     * A hop as an executor may make it: handed over ({@link #hop}), or, exploring with {@link #callerRuns}, run at once
     * in the caller, as an executor does that runs a task in the caller where it is saturated
     * ({@code ThreadPoolExecutor.CallerRunsPolicy}) or always (a direct executor): a choice at each hop, none while
     * settling.
     *
     * @param task the task
     */
    void hopOrRunHere(Runnable task) {
        boolean here;
        synchronized (this) {
            here = exploring && callerRuns && !settling && choices.next(2) == 1;
        }
        if (here) {
            task.run();
        } else {
            hop(task);
        }
    }

    /**
     * Hands over a task that may run at any later point: exploring, pending until the choices run it; otherwise right
     * after the tasks due now.
     *
     * @param task the task
     */
    @SuppressWarnings("FutureReturnValueIgnored") // a hop is never canceled
    synchronized void hop(Runnable task) {
        faults.beforeHop();
        Duration delay = faults.hopDelay();
        if (!exploring && !delay.isZero() && !delay.isNegative()) {
            schedule(task, delay); // a hop taking its time, the rest of the world going on meanwhile
        } else {
            pend(task);
        }
    }

    @SuppressWarnings("FutureReturnValueIgnored") // a hop is never canceled
    private synchronized void pend(Runnable task) {
        if (exploring) {
            counted();
            pending.add(task);
        } else {
            schedule(task, Duration.ofNanos(1));
        }
    }

    /**
     * Where a test injects errors: before a hop to the store executor, at the start of a thread of its own, at the
     * core's failure points. Each does nothing unless overridden.
     */
    interface Faults {

        Faults NONE = new Faults() {
        };

        // before a task is handed to the store executor: may throw (an OutOfMemoryError: no thread could be started)
        default void beforeHop() {
        }

        // how much later than at once the task handed over now starts (time-driven only)
        default Duration hopDelay() {
            return Duration.ZERO;
        }

        // whether a thread of its own can be started for a task the executor refused
        default boolean ownThreadStarts() {
            return true;
        }

        // at a failure point of the core (InternalEnvironment#failurePoint): may throw
        default void at(String where) {
        }
    }

    /**
     * Sets where the test injects errors.
     *
     * @param faults the injections
     */
    synchronized void inject(Faults faults) {
        this.faults = faults;
    }

    /**
     * Runs a task on a thread of its own, as the store executor's fallback: one more task that may run at any later
     * point, as a hop does.
     *
     * @param task the task
     * @return whether no thread could be started, the task refused
     */
    @Override
    public boolean refusedOnOwnThread(Runnable task) {
        Faults injected;
        synchronized (this) {
            injected = faults;
        }
        if (!injected.ownThreadStarts()) {
            return true;
        }
        pend(task);
        return false;
    }

    @Override
    public void failurePoint(String where) {
        Faults injected;
        synchronized (this) {
            injected = faults;
        }
        injected.at(where);
    }

    @Override
    public synchronized long nanoTime() {
        return now;
    }

    @Override
    public synchronized long currentTimeMillis() {
        return EPOCH_MILLIS + now / 1_000_000;
    }

    @Override
    public void sleep(Duration duration) throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
        synchronized (this) {
            now += Math.max(0, duration.toNanos());
        }
    }

    @Override
    public synchronized ScheduledFuture<?> schedule(Runnable task, Duration delay) {
        counted();
        Task scheduled = new Task(task, now + Math.max(1, delay.toNanos()), sequence++);
        due.add(scheduled);
        return scheduled;
    }

    /**
     * Counts from now on the tasks each source hands over, a source named by the method that scheduled them.
     */
    synchronized void countSources() {
        sources = new TreeMap<>();
    }

    /**
     * Returns the tasks each source handed over since {@link #countSources()}.
     *
     * @return per source, its tasks
     */
    synchronized Map<String, Long> sources() {
        return sources == null ? Map.of() : Map.copyOf(sources);
    }

    // a task handed over: counted for the first method on the stack that is no scheduling glue (this class, the JDK,
    // the core's executors and periodic scheduling, its hand-over to the store executor), a lambda named by its
    // enclosing method: a heartbeat is InternalCore#scheduleHeartbeat, however it reached the executor
    private void counted() {
        if (sources == null) {
            return;
        }
        String source = StackWalker.getInstance().walk(frames -> frames
                .filter(frame -> !isGlue(frame.getClassName(), frame.getMethodName()))
                .findFirst()
                .map(frame -> frame.getClassName().substring(frame.getClassName().lastIndexOf('.') + 1) + "#"
                        + frame.getMethodName().replaceFirst("^lambda\\$", "").replaceFirst("\\$\\d+$", ""))
                .orElse("unknown"));
        sources.merge(source, 1L, Long::sum);
    }

    private static boolean isGlue(String className, String methodName) {
        return className.startsWith(SimulatedEnvironment.class.getName()) || className.startsWith("java.")
                || className.startsWith("jdk.") || className.startsWith(InternalExecutors.class.getName())
                || className.startsWith(InternalMaintenance.class.getName())
                || methodName.equals("execute") || methodName.equals("onStoreExecutor")
                || methodName.equals("loopOnStoreExecutor");
    }

    @Override
    public synchronized long random(long bound) {
        return exploring ? fixed.nextLong(bound) : choices.next(bound);
    }

    /**
     * Returns this simulation for an in-memory database ({@link InMemoryDatabase#simulate}): its time, and its
     * deliveries as tasks of this simulation.
     *
     * @return the simulation
     */
    @SuppressWarnings("FutureReturnValueIgnored") // a delivery is never canceled
    InMemoryDatabase.Simulation forDatabase() {
        return new InMemoryDatabase.Simulation() {
            @Override
            public long nanoTime() {
                return SimulatedEnvironment.this.nanoTime();
            }

            @Override
            public void runAfter(Runnable task, Duration delay) {
                if (exploring) {
                    pend(task);
                } else {
                    schedule(task, delay);
                }
            }
        };
    }

    /**
     * Moves the time on by the duration, running every task due meanwhile at its time, in order (a task scheduled by
     * another one within the duration runs too).
     *
     * @param duration how far
     */
    void advance(Duration duration) {
        long target;
        synchronized (this) {
            target = now + duration.toNanos();
        }
        if (exploring) {
            explore(target);
            return;
        }
        long instant = -1;
        int atInstant = 0;
        while (true) {
            Task next;
            synchronized (this) {
                next = due.peek();
                // up to the target, or further where a task's sleep moved the clock past it: what fell due runs
                if (next == null || next.at > Math.max(target, now)) {
                    now = Math.max(now, target);
                    return;
                }
                due.poll();
                now = Math.max(now, next.at);
                atInstant = now == instant ? atInstant + 1 : 0;
                instant = now;
            }
            if (atInstant > TASKS_AT_ONE_INSTANT) {
                // the specification's liveness (VISION.md, "Specification", part 5): work that schedules itself again
                // without the time moving would run for ever, the test hanging instead of failing
                throw new AssertionError("liveness: more than " + TASKS_AT_ONE_INSTANT + " tasks at one instant of "
                        + "simulated time: a loop without a pause");
            }
            runTask(next::run);
        }
    }

    /**
     * Runs one task chosen among those that can run now, the pending ones and the scheduled ones due, without moving the
     * time on (exploring); none where none can run.
     */
    void step() {
        Runnable next;
        synchronized (this) {
            next = chosen(now);
        }
        if (next != null) {
            runTask(next);
        }
    }

    /**
     * Moves the time on as {@link #advance} does, but exploring, in one order without a choice: the pending tasks as
     * they were handed over, then the ones due. For the rest after a scenario, whose orders would multiply every run
     * by every order of the periodic work and the back-offs (a store down: a resume tried again and again).
     *
     * @param duration how far
     */
    void settle(Duration duration) {
        synchronized (this) {
            settling = true;
        }
        try {
            advance(duration);
        } finally {
            synchronized (this) {
                settling = false;
            }
        }
    }

    /**
     * Returns whether a pending task waits (exploring).
     *
     * @return whether one does
     */
    synchronized boolean hasPending() {
        return !pending.isEmpty();
    }

    // exploring: up to the target, every point a choice among the pending tasks and the next one due
    private void explore(long target) {
        int atInstant = 0;
        long instant = -1;
        while (true) {
            Runnable next;
            synchronized (this) {
                next = chosen(Math.max(target, now));
                if (next == null) {
                    now = Math.max(now, target);
                    return;
                }
                atInstant = now == instant ? atInstant + 1 : 0;
                instant = now;
            }
            if (atInstant > TASKS_AT_ONE_INSTANT) {
                throw new AssertionError("liveness: more than " + TASKS_AT_ONE_INSTANT + " tasks at one instant of "
                        + "simulated time: a loop without a pause");
            }
            runTask(next);
        }
    }

    // the task the choices take among the pending ones and the next scheduled one due by the given time (the time moved
    // on to it), taken out; null where none can run
    @GuardedBy("this")
    private @Nullable Runnable chosen(long by) {
        Task first = due.peek();
        boolean timer = first != null && first.at <= by;
        int options = pending.size() + (timer ? 1 : 0);
        if (options == 0) {
            return null;
        }
        int choice = options == 1 || settling ? 0 : (int) choices.next(options);
        if (choice < pending.size()) {
            return pending.remove(choice);
        }
        Task next = requireNonNull(due.poll());
        now = Math.max(now, next.at);
        return next::run;
    }

    // a task as a thread of a pool runs it: an injected error ends it, as it ends the thread it hits, and the pool goes
    // on (another thread takes the next task)
    private static void runTask(Runnable task) {
        try {
            task.run();
        } catch (InjectedError e) {
            // the thread's end, which the pool replaces
        }
    }

    /**
     * An {@code Error} a test injects (the heap full for a moment) where the code expects a {@code RuntimeException}:
     * one ending a task ends that task only, as on a thread of a pool.
     */
    static final class InjectedError extends OutOfMemoryError {

        @Serial
        private static final long serialVersionUID = 1L;

        InjectedError(String where) {
            super("injected: " + where);
        }
    }

    // a task due at a time; canceled, it does not run
    private final class Task implements ScheduledFuture<Void> {

        private final Runnable task;
        private final long at;
        private final long order;
        private volatile boolean canceled;
        private volatile boolean done;

        Task(Runnable task, long at, long order) {
            this.task = task;
            this.at = at;
            this.order = order;
        }

        void run() {
            if (!canceled) {
                try {
                    task.run();
                } finally {
                    done = true;
                }
            }
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(at - nanoTime(), TimeUnit.NANOSECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            Task that = (Task) other;
            return at == that.at ? Long.compare(order, that.order) : Long.compare(at, that.at);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            canceled = true;
            synchronized (SimulatedEnvironment.this) {
                due.remove(this);
            }
            return !done;
        }

        @Override
        public boolean isCancelled() {
            return canceled;
        }

        @Override
        public boolean isDone() {
            return done || canceled;
        }

        @Override
        public @Nullable Void get() {
            throw new UnsupportedOperationException("a simulated task is not waited for");
        }

        @Override
        public @Nullable Void get(long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException("a simulated task is not waited for");
        }
    }
}
