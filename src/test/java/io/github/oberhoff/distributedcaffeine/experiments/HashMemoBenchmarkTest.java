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
package io.github.oberhoff.distributedcaffeine.experiments;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.oberhoff.distributedcaffeine.hasher.Hash;
import io.github.oberhoff.distributedcaffeine.hasher.Hasher;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.Date;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * A key's hash computed on every access, as the core does, against a memo of the hashes of the held keys: weak keys
 * found by {@code equals}, so that an entry lives as long as the local cache holds its key object. Each call uses a new
 * key object equal to a held one, as Spring's {@code SimpleKey} and JCache's copies make them. Kinds: a built-in
 * {@code Long}; a composite key hashed by a {@link Hasher} over its fields (as a {@code Hashable}, or Spring's
 * {@code SimpleKey}); a {@code Date} hashed by its Java serialization (a JCache provider's last resort).
 *
 * @author Andreas Oberhoff
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@EnabledIfSystemProperty(named = "experiments", matches = "true")
// a measurement: it prints what it measures rather than asserting it
@SuppressWarnings("java:S2699")
public class HashMemoBenchmarkTest {

    private static final int KEYS = 10_000;

    @Param({"Long", "Composite", "Serialized"})
    public String keyType;

    // the held keys, as the local cache's InternalKeys keep them strongly: only referenced, so that the memo's weak
    // keys stay reachable, never read
    @SuppressWarnings({"MismatchedReadAndWriteOfArray", "FieldCanBeLocal"})
    private Object[] held;
    private Memo memo;
    private Cache<ByLongs, String> local;

    @State(Scope.Thread)
    public static class Cursor {
        int index = ThreadLocalRandom.current().nextInt(KEYS);

        int next() {
            index = index + 1 == KEYS ? 0 : index + 1;
            return index;
        }
    }

    record Composite(String region, long id) implements Serializable {
    }

    @Setup(Level.Trial)
    public void fill() {
        held = new Object[KEYS];
        memo = new Memo();
        local = Caffeine.newBuilder().maximumSize(2L * KEYS).build();
        for (int i = 0; i < KEYS; i++) {
            Object key = key(i);
            held[i] = key;
            Hash hash = compute(key);
            memo.put(key, hash);
            local.put(longs(hash), "value");
        }
    }

    // a new key object equal to the held one at i; a Date as the JCache TCK's keys are
    @SuppressWarnings("JavaUtilDate")
    private Object key(int i) {
        return switch (keyType) {
            case "Long" -> 1_000_000_000L + i;
            case "Composite" -> new Composite("region-" + (i % 16), i);
            default -> new Date(1_700_000_000_000L + i);
        };
    }

    // as the core computes it: built-in one shot, a Hasher over fields, or the serialized form
    private static Hash compute(Object key) {
        if (key instanceof Long) {
            return Objects.requireNonNull(Hasher.builtInHash(key));
        }
        if (key instanceof Composite composite) {
            return new Hasher().putString(composite.region()).putLong(composite.id()).getHash();
        }
        return new Hasher().putByteArray(serialize(key)).getHash();
    }

    private static byte[] serialize(Object key) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(key);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    private static ByLongs longs(Hash hash) {
        return new ByLongs(hash.mostSignificantBits(), hash.leastSignificantBits());
    }

    record ByLongs(long high, long low) {
        @Override
        public int hashCode() {
            return Long.hashCode(low);
        }
    }

    // the key object made per call outside the measured difference: both variants make it
    @Benchmark
    public Hash hashComputed(Cursor cursor) {
        return compute(key(cursor.next()));
    }

    @Benchmark
    public Hash hashMemo(Cursor cursor) {
        Object key = key(cursor.next());
        Hash hash = memo.get(key);
        return hash != null ? hash : compute(key);
    }

    @Benchmark
    public @Nullable String hitComputed(Cursor cursor) {
        return local.getIfPresent(longs(compute(key(cursor.next()))));
    }

    @Benchmark
    public @Nullable String hitMemo(Cursor cursor) {
        Object key = key(cursor.next());
        Hash hash = memo.get(key);
        return local.getIfPresent(longs(hash != null ? hash : compute(key)));
    }

    /**
     * Weak keys found by {@code equals}: a concurrent map of weak references comparing by their referent, cleared ones
     * removed through a reference queue when an entry is added.
     */
    static final class Memo {
        private final ConcurrentHashMap<Object, Hash> map = new ConcurrentHashMap<>();
        private final ReferenceQueue<Object> queue = new ReferenceQueue<>();

        @Nullable Hash get(Object key) {
            return map.get(new Probe(key));
        }

        void put(Object key, Hash hash) {
            expunge();
            map.put(new WeakKey(key, queue), hash);
        }

        private void expunge() {
            for (Reference<?> cleared; (cleared = queue.poll()) != null; ) {
                map.remove(cleared);
            }
        }

        static final class WeakKey extends WeakReference<Object> {
            private final int hash;

            WeakKey(Object key, ReferenceQueue<Object> queue) {
                super(key, queue);
                this.hash = key.hashCode();
            }

            @Override
            public int hashCode() {
                return hash;
            }

            @Override
            public boolean equals(Object other) {
                if (this == other) {
                    return true;
                }
                Object referent = get();
                return referent != null && other instanceof WeakKey that && referent.equals(that.get());
            }
        }

        // a lookup: ConcurrentHashMap calls the probe's equals with the held WeakKey
        record Probe(Object key) {
            @Override
            public int hashCode() {
                return key.hashCode();
            }

            @Override
            public boolean equals(Object other) {
                return other instanceof WeakKey held && key.equals(held.get());
            }
        }
    }

    @Test
    void run() throws Exception {
        for (int threads : new int[]{1, 4}) {
            Options options = new OptionsBuilder()
                    .include(HashMemoBenchmarkTest.class.getName() + "\\.(hash|hit).*$")
                    .forks(1)
                    .threads(threads)
                    .warmupIterations(3)
                    .warmupTime(TimeValue.seconds(1))
                    .measurementIterations(5)
                    .measurementTime(TimeValue.seconds(1))
                    .addProfiler(GCProfiler.class)
                    .build();
            Objects.requireNonNull(new Runner(options).run());
        }
    }
}
