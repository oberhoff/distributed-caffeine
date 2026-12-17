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

import org.jspecify.annotations.Nullable;

import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The library's default store executor: a cached pool of daemon threads, shared by all caches of the JVM, whose idle
 * threads end after 60 s. Blocking store I/O must not run on ForkJoinPool.commonPool, which it would starve.
 *
 * @author Andreas Oberhoff
 */
final class InternalExecutors {

    private static final AtomicInteger THREADS = new AtomicInteger();
    private static final Executor STORE_EXECUTOR = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS,
            new SynchronousQueue<>(), runnable -> {
        Thread thread = new Thread(runnable, "distributed-caffeine-store-" + THREADS.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });

    private InternalExecutors() {
    }

    static Executor defaultStoreExecutor() {
        return STORE_EXECUTOR;
    }

    // the executor, a task it refuses run on a thread of its own instead (Accepting)
    static Executor accepting(Executor executor) {
        return accepting(executor, InternalEnvironment.REAL);
    }

    // the same, the thread of its own started by the environment (a simulation runs it as a task of its own)
    static Executor accepting(Executor executor, InternalEnvironment environment) {
        return new Accepting(executor, environment);
    }

    // whether the executor was shut down by its owner: what it refuses then is over, not to be tried again
    static boolean isShutdown(Executor executor) {
        Executor given = executor instanceof Accepting accepting ? accepting.executor() : executor;
        return given instanceof ExecutorService service && service.isShutdown();
    }

    // runs the task on a daemon thread of its own, the one returned; null where none can be started (the limit of
    // threads reached)
    @SuppressWarnings("java:S1181") // "unable to create native thread" is an OutOfMemoryError
    static @Nullable Thread runOnOwnThread(Runnable task) {
        try {
            Thread thread = new Thread(task, "distributed-caffeine-fallback");
            thread.setDaemon(true);
            thread.start();
            return thread;
        } catch (OutOfMemoryError e) {
            return null;
        }
    }

    // A bounded executor refuses tasks while it is full, and the default one fails with an OutOfMemoryError where no
    // thread can be started. The cache's tasks must run nevertheless: a load left out would hang its key, a heartbeat or
    // a poll its loop (found by the review of 2026-12-11, VISION.md, "Weighed and deferred"). So the task runs on a
    // thread of its own, beyond the executor's bound for as long as it takes (decided with the user: rather than
    // failing calls under load); refused only where that fails too, or the executor was shut down. Equal by the
    // executor (and the environment, the real one in use), so that caches sharing one share their polling
    // (InternalPollingStore)
    private record Accepting(Executor executor, InternalEnvironment environment) implements Executor {

        @Override
        @SuppressWarnings("java:S1181") // as above; a task's own error is passed on
        public void execute(Runnable task) {
            AtomicBoolean started = new AtomicBoolean();
            try {
                executor.execute(() -> {
                    started.set(true);
                    task.run();
                });
            } catch (RejectedExecutionException | OutOfMemoryError e) {
                if (started.get()) {
                    throw e; // the task ran in this thread and failed by itself
                }
                if (isShutdown(executor) || environment.refusedOnOwnThread(task)) {
                    throw new RejectedExecutionException("The store executor refuses tasks", e);
                }
            }
        }
    }
}
