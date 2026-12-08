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

import io.github.oberhoff.distributedcaffeine.DistributedCache;
import io.github.oberhoff.distributedcaffeine.DistributedCaffeine;
import io.github.oberhoff.distributedcaffeine.serializer.StringSerializer;
import io.github.oberhoff.distributedcaffeine.spi.Adapter;
import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import org.jspecify.annotations.NullMarked;
import org.testcontainers.containers.GenericContainer;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.ThreadInfo;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * What many caches on one store cost while idle (VISION.md, "Hibernate {@code RegionFactory}", "Many regions"):
 * Hibernate makes a region per cached entity class and collection role, 50 to 200 and more in a usual application,
 * and the design gives each region a cache of its own. The caches share the table (a discriminator each) and the
 * listening connection, but each has its own heartbeat, maintenance, feed subscription and worker, or its own poll.
 * <p>
 * Per number of caches: one instance builds them all (one entry written into each, as regions hold some), lets them
 * settle, then stays idle for a window, measured: the store calls by kind (counted at the {@link Store}, per second),
 * the server's operations where the backend can count them (which include the feed's reads, done outside the store
 * calls), the JVM's CPU time, its threads (by name, numbers stripped) and the heap the caches hold. Every cache is a
 * cache of one instance: with several instances the store's load multiplies by their number. Run per store by its
 * {@code *ManyCachesExperimentTest}, with {@code -Dexperiments=true}; {@code -Dmany.window=<seconds>} changes the
 * window (60 by default).
 *
 * @author Andreas Oberhoff
 */
@NullMarked
// a measurement: it prints what it measures rather than asserting it, and paces itself with pauses
@SuppressWarnings({"java:S2925", "java:S106", "JavaPrintToLogpoint"})
public final class ManyCachesExperiment {

    /**
     * The JUnit tag of the stores' tests running it, which the Linux baseline leaves out ({@code -DexcludedGroups}): it
     * counts calls, which the platform does not change, and takes about 6.5 minutes per store.
     */
    public static final String TAG = "many-caches";

    private static final Duration SETTLE = Duration.ofSeconds(15);
    private static final Duration WINDOW = Duration.ofSeconds(Long.getLong("many.window", 60));

    /**
     * The store under measurement.
     */
    public interface Backend {

        /**
         * Returns the adapter of one cache: the same table, collection or keyspace for every index, and the same
         * client, with a discriminator of the index's own.
         *
         * @param discriminator the cache's discriminator, a region's name as Hibernate makes it
         * @return the adapter
         */
        Adapter<String, String> adapter(String discriminator);

        /**
         * Returns the operations the server has executed so far, all clients together, or {@code -1} where the backend
         * cannot count them.
         *
         * @return the count
         */
        long serverOperations();

        /**
         * Returns the CPU time the server's container has used so far, in microseconds, or {@code -1} where the
         * backend cannot read it.
         *
         * @return the CPU time
         */
        default long serverCpuMicros() {
            return -1;
        }

        /**
         * Returns the operations the server has executed so far by kind (a command's name), all clients together, or
         * nothing where the backend cannot tell them apart.
         *
         * @return the counts by kind
         */
        default Map<String, Long> serverOperationsByKind() {
            return Map.of();
        }
    }

    /**
     * Reads the CPU time a container has used so far, from its cgroup ({@code usage_usec} of cgroup v2's
     * {@code cpu.stat}), for {@link Backend#serverCpuMicros()}: everything the server's processes did, counted by the
     * kernel, not sampled.
     *
     * @param container the server's container
     * @return the CPU time in microseconds
     */
    public static long cgroupCpuMicros(GenericContainer<?> container) {
        try {
            String stat = container.execInContainer("cat", "/sys/fs/cgroup/cpu.stat").getStdout();
            return stat.lines().filter(line -> line.startsWith("usage_usec "))
                    .mapToLong(line -> Long.parseLong(line.substring("usage_usec ".length()).trim()))
                    .findFirst().orElseThrow(() -> new IllegalStateException("no usage_usec in cpu.stat: " + stat));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private ManyCachesExperiment() {
    }

    /**
     * Reads a server's counter with SQL, for {@link Backend#serverOperations()}: the first column of the first row,
     * as a number.
     *
     * @param dataSource the database
     * @param sql        the query
     * @return the counter
     */
    public static long queryLong(DataSource dataSource, String sql) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            result.next();
            return result.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Measures each number of caches in turn, and prints a table.
     *
     * @param label   what is measured, for the output
     * @param backend the store
     * @param counts  the numbers of caches
     */
    public static void run(String label, Backend backend, int... counts) throws Exception {
        StringBuilder table = new StringBuilder(String.format(Locale.ROOT, "%n=== many caches, idle, %s, window %d s"
                        + " ===%n%n| %6s | %9s | %10s | %10s | %13s | %9s | %8s | %8s | %8s | %s |%n", label,
                WINDOW.toSeconds(), "caches", "build ms", "calls/s", "server/s", "server CPU ms/s", "CPU ms/s",
                "threads", "left", "heap MB", "store calls/s by kind"));
        table.append("|--------|-----------|------------|------------|---------------|-----------|----------|----------|"
                + "----------|------|\n");
        StringBuilder threads = new StringBuilder();
        for (int count : counts) {
            table.append(measure(backend, count, threads));
        }
        System.out.println(table + "\nthreads during the window, by name:\n" + threads);
    }

    private static String measure(Backend backend, int count, StringBuilder threadsOut) throws Exception {
        Map<String, LongAdder> calls = new ConcurrentHashMap<>();
        int threadsBefore = ManagementFactory.getThreadMXBean().getThreadCount();
        long heapBefore = usedHeap();
        List<DistributedCache<String, String>> caches = new ArrayList<>(count);
        long start = System.nanoTime();
        try {
            for (int i = 0; i < count; i++) {
                Adapter<String, String> adapter = backend.adapter(region(i));
                Adapter<String, String> counted = settings -> counted(adapter.createStore(settings), calls);
                DistributedCache<String, String> cache = DistributedCaffeine.newBuilder(counted)
                        .withSerializers(serializers -> serializers.withKeySerializer(StringSerializer.ofString())
                                .withValueSerializer(StringSerializer.ofString()))
                        .withCaffeine(caffeine -> caffeine.maximumSize(10_000))
                        .withStore(store -> store.expireEverywhereAfterWrite(Duration.ofHours(1))
                                .withMaximumSize(100_000))
                        .build();
                caches.add(cache);
                cache.put("k", "v");
            }
            long buildNanos = System.nanoTime() - start;
            Thread.sleep(SETTLE.toMillis());

            calls.clear();
            long cpuBefore = processCpuNanos();
            long serverBefore = backend.serverOperations();
            long serverCpuBefore = backend.serverCpuMicros();
            Map<String, Long> kindsBefore = backend.serverOperationsByKind();
            long windowStart = System.nanoTime();
            Thread.sleep(WINDOW.toMillis());
            double seconds = (System.nanoTime() - windowStart) / 1e9;
            long cpu = processCpuNanos() - cpuBefore;
            long serverAfter = backend.serverOperations();
            long serverCpuAfter = backend.serverCpuMicros();
            Map<String, Long> kindsAfter = backend.serverOperationsByKind();
            Map<String, Integer> byName = threadsByName();
            int threadsDuring = ManagementFactory.getThreadMXBean().getThreadCount();
            long heapDuring = usedHeap();

            long total = calls.values().stream().mapToLong(LongAdder::sum).sum();
            StringBuilder kinds = new StringBuilder();
            new TreeMap<>(calls).forEach((kind, n) -> kinds.append(String.format(Locale.ROOT, "%s %.1f ", kind,
                    n.sum() / seconds)));
            threadsOut.append(String.format(Locale.ROOT, "  %d caches: %s%n", count, byName));
            if (!kindsAfter.isEmpty()) {
                StringBuilder serverKinds = new StringBuilder();
                new TreeMap<>(kindsAfter).forEach((kind, after) -> {
                    long delta = after - kindsBefore.getOrDefault(kind, 0L);
                    if (delta > 0) {
                        serverKinds.append(String.format(Locale.ROOT, "%s %.2f ", kind, delta / seconds));
                    }
                });
                threadsOut.append(String.format(Locale.ROOT, "    server operations/s by kind: %s%n", serverKinds));
            }
            for (DistributedCache<String, String> cache : caches) {
                cache.close();
            }
            caches.clear();
            Thread.sleep(2_000); // the closed caches' threads end
            int threadsLeft = ManagementFactory.getThreadMXBean().getThreadCount() - threadsBefore;
            return String.format(Locale.ROOT, "| %6d | %9.0f | %10.1f | %10s | %13s | %9.1f | %8d | %8d | %8.1f | %s|%n",
                    count, buildNanos / 1e6, total / seconds, serverBefore < 0 ? "-"
                            : String.format(Locale.ROOT, "%.1f", (serverAfter - serverBefore) / seconds),
                    serverCpuBefore < 0 ? "-"
                            : String.format(Locale.ROOT, "%.1f", (serverCpuAfter - serverCpuBefore) / 1e3 / seconds),
                    cpu / 1e6 / seconds, threadsDuring - threadsBefore, threadsLeft,
                    (heapDuring - heapBefore) / 1024.0 / 1024.0, kinds);
        } finally {
            for (DistributedCache<String, String> cache : caches) {
                cache.close();
            }
        }
    }

    // a region's name as Hibernate makes it for an entity class
    private static String region(int index) {
        return "com.example.domain.Entity" + index;
    }

    // the store behind each counting proxy, for a group's scan (ChangeScan#changedWithin(Map)), which the store makes
    // only for scans of its own
    private static final Map<Object, Object> UNWRAPPED = Collections.synchronizedMap(new IdentityHashMap<>());

    // the store, counted: every call by its method's name (a proxy with every interface the store has, feed and scan),
    // the object's own methods left out (a group of polled caches keeps their scans in maps). A group's scan is counted
    // once and made by the stores behind the proxies, as one statement where they are polled together
    @SuppressWarnings("ReferenceEquality") // a proxy equals itself only, as the store behind it compares by identity
    private static Store counted(Store store, Map<String, LongAdder> calls) {
        Set<Class<?>> interfaces = new LinkedHashSet<>();
        for (Class<?> type = store.getClass(); type != null; type = type.getSuperclass()) {
            interfaces.addAll(List.of(type.getInterfaces()));
        }
        Store proxied = (Store) Proxy.newProxyInstance(Store.class.getClassLoader(),
                interfaces.toArray(Class<?>[]::new), (proxy, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> proxy == arguments[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            default -> "counted " + store;
                        };
                    }
                    calls.computeIfAbsent(method.getName(), name -> new LongAdder()).increment();
                    if (method.getName().equals("changedWithin") && arguments.length == 1
                            && arguments[0] instanceof Map<?, ?> scans) {
                        return groupScan((ChangeScan) store, scans);
                    }
                    try {
                        return method.invoke(store, arguments);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        UNWRAPPED.put(proxied, store);
        return proxied;
    }

    // the group's scan by the stores behind the proxies, its results handed back by proxy
    private static Map<ChangeScan, List<Change>> groupScan(ChangeScan store, Map<?, ?> scans) {
        Map<ChangeScan, Duration> unwrapped = new LinkedHashMap<>();
        IdentityHashMap<Object, Object> proxies = new IdentityHashMap<>();
        scans.forEach((proxy, within) -> {
            Object behind = UNWRAPPED.getOrDefault(proxy, proxy);
            unwrapped.put((ChangeScan) behind, (Duration) within);
            proxies.put(behind, proxy);
        });
        Map<ChangeScan, List<Change>> changes = new LinkedHashMap<>();
        store.changedWithin(unwrapped).forEach((behind, found) ->
                changes.put((ChangeScan) proxies.getOrDefault(behind, behind), found));
        return changes;
    }

    private static long processCpuNanos() {
        return ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean())
                .getProcessCpuTime();
    }

    @SuppressWarnings("java:S1215") // the heap the caches hold, measured after a collection
    private static long usedHeap() throws InterruptedException {
        MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
        System.gc();
        Thread.sleep(200);
        return memory.getHeapMemoryUsage().getUsed();
    }

    // the live threads by name, numbers stripped, so that a pool's threads count as one name
    private static Map<String, Integer> threadsByName() {
        Map<String, Integer> byName = new TreeMap<>();
        for (ThreadInfo info : ManagementFactory.getThreadMXBean().dumpAllThreads(false, false)) {
            byName.merge(info.getThreadName().replaceAll("\\d+", "#"), 1, Integer::sum);
        }
        return byName;
    }
}
