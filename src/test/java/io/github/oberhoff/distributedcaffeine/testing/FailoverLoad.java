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
package io.github.oberhoff.distributedcaffeine.testing;

import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.StoredValue;
import io.github.oberhoff.distributedcaffeine.SynchronizationState;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.function.Executable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.awaitUpTo;
import static io.github.oberhoff.distributedcaffeine.testing.Awaiting.pause;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Several instances reading, loading, writing and removing many keys at once while the store fails over (VISION.md, the
 * plan's step 8): whatever became of the calls in flight, kept, lost or unknown, once the instances write again on the
 * new primary and the load ends, every cache agrees with the store on every key, and stays so. The other failover tests
 * write one key before and after; races show only with calls in flight. Some keys are only read from the failover on, as
 * a write after it would cover up one it lost.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
public final class FailoverLoad {

    private static final int KEYS = 40;
    private static final int THREADS = 2; // per instance
    private static final Duration WARM = Duration.ofSeconds(2);
    private static final Duration BACK = Duration.ofMinutes(2);
    private static final Duration POLL = Duration.ofMillis(200);

    private final List<DistributedCache<String, String>> caches;
    private final List<String> keys = IntStream.range(0, KEYS).mapToObj(index -> "load" + index).toList();
    private final AtomicBoolean running = new AtomicBoolean(true);
    // of each three keys, one is written to the end, one until the failover begins, one until it refuses a call
    private volatile boolean failingOver;
    private volatile boolean refusing;
    private final AtomicInteger values = new AtomicInteger();
    private final AtomicInteger refused = new AtomicInteger();
    private final Set<String> attempted = ConcurrentHashMap.newKeySet();
    private final List<AtomicInteger> written = new ArrayList<>();
    private final AtomicReference<@Nullable Throwable> unexpected = new AtomicReference<>();

    private FailoverLoad(List<DistributedCache<String, String>> caches) {
        this.caches = caches;
        caches.forEach(ignored -> written.add(new AtomicInteger()));
    }

    /**
     * Runs the load across the failover and checks that the caches agree with the store afterwards.
     *
     * @param caches   the instances of one cache
     * @param failover makes another server the primary; returns once it is, or later
     * @throws Throwable what the failover threw
     */
    public static void across(List<DistributedCache<String, String>> caches, Executable failover) throws Throwable {
        new FailoverLoad(caches).run(failover);
    }

    private void run(Executable failover) throws Throwable {
        List<Thread> threads = new ArrayList<>();
        for (int instance = 0; instance < caches.size(); instance++) {
            for (int thread = 0; thread < THREADS; thread++) {
                int of = instance;
                int seed = threads.size();
                threads.add(new Thread(() -> work(of, new Random(seed)), "load " + instance + "." + thread));
            }
        }
        threads.forEach(Thread::start);
        try {
            pause(WARM.toMillis());
            assertThat(written).as("every instance writes before the failover")
                    .allSatisfy(count -> assertThat(count.get()).isPositive());
            failingOver = true;
            failover.execute();
            refusing = true;
            int[] before = written.stream().mapToInt(AtomicInteger::get).toArray();
            assertThat(awaitUpTo(() -> IntStream.range(0, before.length)
                    .allMatch(index -> written.get(index).get() > before[index] + 20), BACK, POLL))
                    .as("every instance writes again on the new primary").isTrue();
        } finally {
            running.set(false);
            for (Thread thread : threads) {
                thread.join(BACK.toMillis());
            }
        }
        assertThat(threads).as("no call hangs").noneMatch(Thread::isAlive);
        assertThat(unexpected.get()).as("only the store's failures reach a caller").isNull();

        assertThat(awaitUpTo(() -> differences().isEmpty(), BACK, POLL))
                .as(() -> "every cache agrees with the store, after " + summary() + ": " + differences()).isTrue();
        pause(3_000); // a late message or check must not undo it
        assertThat(differences()).as(() -> "still agreeing, after " + summary()).isEmpty();
        for (DistributedCache<String, String> cache : caches) {
            for (String key : keys) {
                String stored = stored(key);
                assertThat(cache.getIfPresent(key)).as("read of " + key).isEqualTo(stored);
                assertThat(stored == null || attempted.contains(stored)).as("a value once written: " + stored).isTrue();
            }
        }
    }

    private String summary() {
        return values.get() + " values, " + refused.get() + " calls refused, "
                + caches.stream().map(cache -> cache.distributedStats().toString()).toList();
    }

    private void work(int instance, Random random) {
        DistributedCache<String, String> cache = caches.get(instance);
        while (running.get()) {
            int index = random.nextInt(KEYS);
            String key = keys.get(index);
            try {
                if (!writable(index)) {
                    cache.getIfPresent(key);
                    continue;
                }
                if (operation(cache, key, random)) {
                    written.get(instance).incrementAndGet();
                }
            } catch (StoreException e) {
                refused.incrementAndGet(); // while nobody is the primary
                if (failingOver) {
                    refusing = true;
                }
                pause(5);
            } catch (RuntimeException | Error e) {
                unexpected.compareAndSet(null, e);
                return;
            }
        }
    }

    private boolean writable(int key) {
        return key % 3 == 0 || !(key % 3 == 1 ? failingOver : refusing);
    }

    // one call; whether it wrote for certain
    private boolean operation(DistributedCache<String, String> cache, String key, Random random) {
        int choice = random.nextInt(1_000);
        if (choice < 300) {
            cache.put(key, value());
            return true;
        } else if (choice < 600) {
            cache.getIfPresent(key);
        } else if (choice < 750) {
            cache.get(key, ignored -> value());
        } else if (choice < 850) {
            cache.asMap().compute(key, (ignored, held) -> value());
            return true;
        } else if (choice < 930) {
            cache.invalidate(key);
        } else if (choice < 998 || failingOver) {
            Map<String, String> batch = new LinkedHashMap<>();
            for (int i = 0; i < 5; i++) {
                int index = random.nextInt(KEYS);
                if (writable(index)) {
                    batch.put(keys.get(index), value());
                }
            }
            cache.putAll(batch);
            return true;
        } else {
            cache.invalidateAll();
        }
        return false;
    }

    private String value() {
        String value = "v" + values.incrementAndGet();
        attempted.add(value);
        return value;
    }

    // what is wrong now, if anything: an instance not in step yet, or a copy other than the stored value
    private List<String> differences() {
        List<String> differences = new ArrayList<>();
        for (int instance = 0; instance < caches.size(); instance++) {
            DistributedCache<String, String> cache = caches.get(instance);
            SynchronizationState state = cache.distributedPolicy().synchronizationState();
            if (state != SynchronizationState.SYNCHRONIZED) {
                differences.add("instance " + instance + " is " + state);
            }
            for (String key : keys) {
                String held = cache.policy().getIfPresentQuietly(key);
                String stored;
                try {
                    stored = stored(key);
                } catch (StoreException e) {
                    differences.add("the store does not answer: " + e.getMessage());
                    return differences;
                }
                if (held != null && !Objects.equals(held, stored)) {
                    differences.add("instance " + instance + " holds " + key + "=" + held + ", the store " + stored);
                }
            }
        }
        return differences;
    }

    private @Nullable String stored(String key) {
        StoredValue<String> value = caches.get(0).distributedPolicy().store().get(key);
        return value == null ? null : value.value();
    }
}
