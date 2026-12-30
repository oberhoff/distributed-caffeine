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

import io.github.oberhoff.distributedcaffeine.InternalCore.Unchanged;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import org.jspecify.annotations.Nullable;

import java.util.AbstractCollection;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

/**
 * The {@code asMap()} view of an asynchronous cache: the semantics of the synchronous view (see
 * {@link InternalConcurrentMap}) with futures as values. A future in flight in L1 is returned as it is; otherwise
 * the methods answer as the synchronous view does, waiting for the store where the answer is synchronous (a value or
 * a boolean). {@code compute}, {@code computeIfPresent} and {@code merge} wait for the future their function returns,
 * since the condition is decided in the store; no other method waits for a future it is given. The views, sizes and
 * iteration show this instance's L1, loads in flight included, as in Caffeine.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @author Andreas Oberhoff
 */
@SuppressWarnings("java:S2160") // AbstractMap's equals and hashCode compare the entries, as Map requires
final class InternalAsyncConcurrentMap<K, V> extends AbstractMap<K, CompletableFuture<V>>
        implements ConcurrentMap<K, CompletableFuture<V>> {

    private static final String VALUE_FUTURE_CANNOT_BE_NULL = "valueFuture cannot be null";
    private static final String REMAPPING_FUNCTION_CANNOT_BE_NULL = "remappingFunction cannot be null";

    private final InternalCore<K, V> core;
    private final ConcurrentMap<K, V> synchronous;
    private final ConcurrentMap<InternalKey<K>, CompletableFuture<InternalValue<V>>> local;
    private final Set<Map.Entry<K, CompletableFuture<V>>> entrySetView = new EntrySet();
    private final Set<K> keySetView = new KeySet();
    private final Collection<CompletableFuture<V>> valuesView = new Values();

    InternalAsyncConcurrentMap(InternalCore<K, V> core, ConcurrentMap<K, V> synchronous) {
        this.core = core;
        this.synchronous = synchronous;
        this.local = core.l1().asMap();
    }

    // one key

    @Override
    @SuppressWarnings("unchecked")
    public @Nullable CompletableFuture<V> get(Object key) {
        // a key without a hash is absent (InternalCore#orAbsent); the synchronous map answers so too
        CompletableFuture<V> inFlight = core.orAbsent(requireNonNull(key), () -> inFlight((K) key), null);
        return inFlight != null ? inFlight : completed(synchronous.get(key));
    }

    @Override
    public boolean containsKey(Object key) {
        return synchronous.containsKey(key);
    }

    // does not wait for the future; the previous value is the one seen when called: held here, else the store's, read
    // without holding it. Read through get, the store's value was installed here and at once replaced by the put,
    // which Caffeine's listener took for a replacement plain Caffeine does not report (the fresh audit, 2026-12-23)
    @Override
    public @Nullable CompletableFuture<V> put(K key, CompletableFuture<V> valueFuture) {
        requireNonNull(valueFuture, VALUE_FUTURE_CANNOT_BE_NULL);
        CompletableFuture<V> previous = inFlight(key);
        if (previous == null) {
            InternalValue<V> held = core.l1().synchronous().policy().getIfPresentQuietly(core.wrap(key));
            previous = held != null ? completed(held.value()) : stored(key);
        }
        core.putAsync(key, valueFuture);
        return previous;
    }

    // the store's value, not held here; a store not answering is a miss, as for get
    private @Nullable CompletableFuture<V> stored(K key) {
        try {
            StoredValue<V> stored = core.getFromStore(key);
            return stored == null ? null : completed(stored.value());
        } catch (StoreException e) {
            return null;
        }
    }

    @Override
    public void putAll(Map<? extends K, ? extends CompletableFuture<V>> map) {
        requireNonNull(map, "map cannot be null").forEach(core::putAsync);
    }

    @Override
    public @Nullable CompletableFuture<V> remove(Object key) {
        return completed(synchronous.remove(key));
    }

    @Override
    public boolean remove(Object key, @Nullable Object value) {
        Object expected = value instanceof CompletableFuture<?> future ? InternalCore.completedValue(future) : null;
        return expected != null && synchronous.remove(key, expected);
    }

    @Override
    public @Nullable CompletableFuture<V> putIfAbsent(K key, CompletableFuture<V> valueFuture) {
        requireNonNull(valueFuture, VALUE_FUTURE_CANNOT_BE_NULL);
        CompletableFuture<V> inFlight = inFlight(key);
        if (inFlight != null) {
            return inFlight;
        }
        if (!valueFuture.isDone()) {
            // decided and held at once (InternalCore#putIfAbsentAsync), or the value present: the store's as just read,
            // or the one held here, read as any; gone by then, decided again
            CompletableFuture<V> present = null;
            while (present == null) {
                InternalCore.Present<V> found = core.putIfAbsentAsync(key, valueFuture);
                if (found == null) {
                    return null;
                }
                present = found.value() != null ? completed(found.value()) : get(key);
            }
            return present;
        }
        Deferred deferred = new Deferred(valueFuture);
        V value = joinedOrNull(valueFuture);
        if (value == null) {
            // a future completing with null or failing, which Caffeine holds and removes once it completes: absent
            // afterwards, so nothing put, and the present value returned as Caffeine returns it. Joined, the null
            // failed the synchronous putIfAbsent's check and the failure was rethrown (the fresh audit, 2026-12-23)
            CompletableFuture<V> present = get(key);
            deferred.stored(present == null, false);
            return present;
        }
        V present = synchronous.putIfAbsent(key, value);
        deferred.stored(present == null, true);
        return completed(present);
    }

    @Override
    public @Nullable CompletableFuture<V> replace(K key, CompletableFuture<V> valueFuture) {
        requireNonNull(valueFuture, VALUE_FUTURE_CANNOT_BE_NULL);
        if (!valueFuture.isDone()) {
            // decided and held at once; onto another future not completed, as put replaces it
            CompletableFuture<V> inFlight = inFlight(key);
            if (inFlight != null) {
                core.putAsync(key, valueFuture);
                return inFlight;
            }
            return completed(core.replaceAsync(key, valueFuture, null));
        }
        Deferred deferred = new Deferred(valueFuture);
        V value = joinedOrNull(valueFuture);
        // as above: Caffeine replaces a present value by it and removes it once it completes, so the key goes, and the
        // value replaced is returned (a removal of a key absent changes nothing visible)
        V replaced = value == null ? synchronous.remove(key) : synchronous.replace(key, value);
        deferred.stored(replaced != null, value != null);
        return completed(replaced);
    }

    // a future handed to putIfAbsent or replace: where it had no value yet, Caffeine defers the entry to its completion
    // and counts that as a load, if the entry was stored; one completed with a value counts nothing (LocalAsyncCache,
    // found by the parity operations given futures of every kind, 2026-12-24: such a load was not counted)
    private final class Deferred {

        private final boolean notReady;
        private final long startedAt = core.loadStarted();

        Deferred(CompletableFuture<V> valueFuture) {
            this.notReady = InternalCore.completedValue(valueFuture) == null;
        }

        void stored(boolean stored, boolean succeeded) {
            if (notReady && stored) {
                core.countDeferredLoad(startedAt, succeeded);
            }
        }
    }

    // the future's value once completed, waited for as the synchronous methods need it; null where it completes with
    // null or fails, with an Error too, which join passes on as it is (the review, 2026-12-24)
    @SuppressWarnings("java:S1181")
    private static <V> @Nullable V joinedOrNull(CompletableFuture<V> valueFuture) {
        try {
            return InternalCore.join(valueFuture);
        } catch (RuntimeException | Error e) {
            return null;
        }
    }

    @Override
    public boolean replace(K key, CompletableFuture<V> oldValue, CompletableFuture<V> newValue) {
        requireNonNull(oldValue, "oldValue cannot be null");
        requireNonNull(newValue, "newValue cannot be null");
        if (InternalCore.completedValue(oldValue) == null) {
            return false;
        }
        if (!newValue.isDone()) {
            return core.replaceAsync(key, newValue, oldValue.join()) != null;
        }
        Deferred deferred = new Deferred(newValue);
        V value = joinedOrNull(newValue);
        // as above: a new value completing with null or failing removes the old one, as Caffeine's does once it
        // completes
        boolean replaced = value == null ? synchronous.remove(key, oldValue.join())
                : synchronous.replace(key, oldValue.join(), value);
        deferred.stored(replaced, value != null);
        return replaced;
    }

    // like AsyncCache.get(key, function): does not wait, and completes with null when the value is absent, which
    // Caffeine's types cannot express for a value type that is not nullable
    @Override
    @SuppressWarnings("NullAway")
    public CompletableFuture<V> computeIfAbsent(K key,
                                                Function<? super K, ? extends CompletableFuture<V>> mappingFunction) {
        requireNonNull(mappingFunction, "mappingFunction cannot be null");
        // a mapping function returning no future means that nothing is cached
        return core.getAsync(key,
                k -> requireNonNullElse(mappingFunction.apply(k), CompletableFuture.completedFuture(null)));
    }

    @Override
    public @Nullable CompletableFuture<V> computeIfPresent(K key, BiFunction<? super K, ? super CompletableFuture<V>,
            ? extends @Nullable CompletableFuture<V>> remappingFunction) {
        requireNonNull(remappingFunction, REMAPPING_FUNCTION_CANNOT_BE_NULL);
        return computeAsCaffeine(key, (k, current) -> current == null ? null : remappingFunction.apply(k, current));
    }

    @Override
    public @Nullable CompletableFuture<V> compute(K key, BiFunction<? super K, ? super @Nullable CompletableFuture<V>,
            ? extends @Nullable CompletableFuture<V>> remappingFunction) {
        requireNonNull(remappingFunction, REMAPPING_FUNCTION_CANNOT_BE_NULL);
        return computeAsCaffeine(key, remappingFunction);
    }

    @Override
    public @Nullable CompletableFuture<V> merge(K key, CompletableFuture<V> valueFuture,
                                                BiFunction<? super CompletableFuture<V>, ? super CompletableFuture<V>,
                                                        ? extends @Nullable CompletableFuture<V>> remappingFunction) {
        requireNonNull(valueFuture, VALUE_FUTURE_CANNOT_BE_NULL);
        requireNonNull(remappingFunction, REMAPPING_FUNCTION_CANNOT_BE_NULL);
        return computeAsCaffeine(key, (k, current) -> current == null ? valueFuture
                : remappingFunction.apply(current, valueFuture));
    }

    // compute, computeIfPresent and merge of Caffeine's asynchronous map are one compute (AsyncAsMapView), counted in
    // its stats as it counts them: not the remapping function's run, as the synchronous map counts it
    // (InternalCore#countedAsLoad), but the future it returns, once complete: a load succeeded with a value, failed
    // without one. Nothing is counted where it returns null (a removal), throws, or hands back the future it was given
    // (found by the mutation sweep's parity operations, 2026-12-22: through the synchronous map, a removal counted as
    // a failed load and a merge onto an absent key as none)
    // A computed future failing or completing with null removes the key, as Caffeine removes its entry once that
    // future completes, counted as a failed load, and is what the call returns, as Caffeine returns it. Before, its
    // failure was rethrown and the value it replaced kept (the fresh audit's follow-up, 2026-12-23). The future given
    // is compared by identity, as in computedAsCaffeine
    private @Nullable CompletableFuture<V> computeAsCaffeine(K key, BiFunction<? super K,
            ? super @Nullable CompletableFuture<V>, ? extends @Nullable CompletableFuture<V>> remappingFunction) {
        Computing computing = new Computing(remappingFunction);
        V value = computing.run(key);
        return value == null && computing.computed != null ? computing.computed : completed(value);
    }

    // one compute: the function run inside the atomic operation, as the synchronous map runs it. A future it returns
    // not completed is waited for outside, for the operation timeout at most, and then written if the value it was
    // computed from still stands, or else the function runs again, as after a conflict. Waited for inside, it held the
    // clear lock: an invalidateAll waited for the future too, and behind it every atomic method of the instance (the
    // audit's second round, 2026-12-25)
    private final class Computing {

        private final BiFunction<? super K, ? super @Nullable CompletableFuture<V>,
                ? extends @Nullable CompletableFuture<V>> function;
        // the future of the last run, other than the one it was given; null where it returned none, or that one
        private @Nullable CompletableFuture<V> computed;
        // the value the last run computed from
        private @Nullable V from;
        // whether the last run's future is still to be waited for, or was
        private boolean waiting;
        private boolean waited;

        Computing(BiFunction<? super K, ? super @Nullable CompletableFuture<V>,
                ? extends @Nullable CompletableFuture<V>> function) {
            this.function = function;
        }

        @SuppressWarnings("java:S2583") // waiting: set by the function's run (remap)
        @Nullable V run(K key) {
            long deadline = 0;
            while (true) {
                // while waiting, nothing is written, and a run on the held copy is confirmed by a read all the same: on
                // a copy outdated or cleared elsewhere, the function ran on what is gone, and its future was waited for
                // in vain or its result stored (left out and put back, 2026-12-30: VISION.md, "Reads that only
                // confirm")
                V value = core.update(key, this::remap, current -> waiting ? Unchanged.NOTHING : Unchanged.WRITE)
                        .newValue();
                if (!waiting) {
                    return value;
                }
                deadline = deadline == 0 ? System.nanoTime() + core.operationTimeout().toNanos() : deadline;
                awaitComputed(deadline - System.nanoTime());
                waiting = false;
                waited = true;
            }
        }

        // the future given is compared by identity: handed back, the function changed nothing
        @SuppressWarnings("ReferenceEquality")
        private @Nullable V remap(K key, @Nullable V current) {
            // the same content is the same value: a type without equals (byte[]), read anew by every run, else was
            // another one each time, the function called again and again until the timeout (the review, 2026-12-30)
            if (!waited || !(Objects.equals(from, current) || core.sameContent(from, current))) {
                waited = false;
                waiting = false; // an earlier run of the same operation, on what was held, may have set it
                CompletableFuture<V> given = completed(current);
                CompletableFuture<V> returned = function.apply(key, given);
                computed = returned == given ? null : returned;
                if (computed == null) {
                    return returned == null ? null : current;
                }
                from = current;
                waiting = !computed.isDone();
                if (waiting) {
                    return current;
                }
            }
            CompletableFuture<V> done = requireNonNull(computed);
            return core.<K, @Nullable V>countedAsLoad((ignored, unused) -> joinedOrNull(done)).apply(key, current);
        }

        private void awaitComputed(long nanos) {
            try {
                requireNonNull(computed).get(nanos, TimeUnit.NANOSECONDS);
            } catch (ExecutionException | CancellationException e) {
                // completed: failed, which removes the key (joinedOrNull)
            } catch (TimeoutException e) {
                throw new CompletionException("The future computed did not complete within the operation timeout; "
                        + "nothing was changed", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            }
        }
    }

    // the values held, as by the synchronous view; a load in flight is left alone, as it is written when it ends. The
    // default would ask for its future again and again, calling the function each time, until then
    @Override
    @SuppressWarnings("FutureReturnValueIgnored") // each is waited for, and one failing removes its key
    public void replaceAll(BiFunction<? super K, ? super CompletableFuture<V>,
            ? extends CompletableFuture<V>> function) {
        requireNonNull(function, "function cannot be null");
        // each key as computeIfPresent, as Caffeine's asynchronous map replaces them, so counted as it counts them
        // (computeAsCaffeine; found by the parity operations, 2026-12-22: through the synchronous map, nothing)
        for (K key : synchronous.keySet()) {
            computeAsCaffeine(key, (k, current) -> current == null ? null
                    : requireNonNull(function.apply(k, current)));
        }
    }

    @Override
    public void clear() {
        synchronous.clear();
    }

    private @Nullable CompletableFuture<V> inFlight(K key) {
        CompletableFuture<InternalValue<V>> held = local.get(core.wrap(key));
        return held != null && !held.isDone() ? unwrap(held) : null;
    }

    private static <V> @Nullable CompletableFuture<V> completed(@Nullable V value) {
        return value == null ? null : CompletableFuture.completedFuture(value);
    }

    private static <V> CompletableFuture<V> unwrap(CompletableFuture<InternalValue<V>> future) {
        return InternalValue.valuesOf(future);
    }

    // the whole map, local, loads in flight included

    @Override
    public int size() {
        core.checkOpen();
        return local.size();
    }

    @Override
    public boolean isEmpty() {
        core.checkOpen();
        return local.isEmpty();
    }

    @Override
    public boolean containsValue(Object value) {
        requireNonNull(value);
        core.checkOpen();
        // the futures handed out are derived from L1's, so completed values are compared
        Object expected = completedValue(value);
        if (expected == null) {
            return false;
        }
        return local.values().stream().anyMatch(held -> {
            InternalValue<V> heldValue = InternalCore.completedValue(held);
            return heldValue != null && expected.equals(heldValue.value());
        });
    }

    // the value of a completed future, null for one in flight or failed, and for anything else
    private static @Nullable Object completedValue(@Nullable Object value) {
        return value instanceof CompletableFuture<?> future ? InternalCore.completedValue(future) : null;
    }

    // the values of the completed futures among them, for the views' bulk methods
    private static Set<Object> completedValues(Collection<?> futures) {
        Set<Object> values = new HashSet<>();
        for (Object future : futures) {
            Object value = completedValue(future);
            if (value != null) {
                values.add(value);
            }
        }
        return values;
    }

    @Override
    public Set<Map.Entry<K, CompletableFuture<V>>> entrySet() {
        return entrySetView;
    }

    @Override
    public Set<K> keySet() {
        return keySetView;
    }

    @Override
    public Collection<CompletableFuture<V>> values() {
        return valuesView;
    }

    // iterates what this instance holds; remove() invalidates the last key globally. Refused once the cache is closed,
    // also where taken before (close's contract), as the store's entries are
    private abstract class LocalIterator<T> implements Iterator<T> {

        private final Iterator<Map.Entry<InternalKey<K>, CompletableFuture<InternalValue<V>>>> iterator;
        private @Nullable K last;

        LocalIterator() {
            core.checkOpen();
            this.iterator = local.entrySet().iterator();
        }

        @Override
        public boolean hasNext() {
            core.checkOpen();
            return iterator.hasNext();
        }

        @Override
        public T next() {
            core.checkOpen();
            Map.Entry<InternalKey<K>, CompletableFuture<InternalValue<V>>> next = iterator.next();
            last = next.getKey().key();
            return map(next.getKey().key(), unwrap(next.getValue()));
        }

        abstract T map(K key, CompletableFuture<V> value);

        @Override
        public void remove() {
            if (last == null) {
                throw new IllegalStateException();
            }
            core.invalidate(last);
            last = null;
        }
    }

    // as InternalConcurrentMap#removeHeldIf; a load in flight has no value to compare, so it goes by its key
    private boolean removeHeldIf(Predicate<? super Map.Entry<K, CompletableFuture<V>>> filter) {
        boolean removed = false;
        for (Map.Entry<K, CompletableFuture<V>> entry : new EntrySet()) {
            // told before the filter runs: it may wait for the load
            boolean inFlight = completedValue(entry.getValue()) == null;
            if (!filter.test(entry)) {
                continue;
            }
            if (inFlight) {
                core.invalidate(entry.getKey());
                removed = true;
            } else {
                removed |= remove(entry.getKey(), entry.getValue());
            }
        }
        return removed;
    }

    private final class EntrySet extends AbstractSet<Map.Entry<K, CompletableFuture<V>>> {

        @Override
        public Iterator<Map.Entry<K, CompletableFuture<V>>> iterator() {
            return new LocalIterator<Map.Entry<K, CompletableFuture<V>>>() {
                @Override
                Map.Entry<K, CompletableFuture<V>> map(K key, CompletableFuture<V> value) {
                    return new WriteThroughEntry(key, value);
                }
            };
        }

        // the size counts what the iterator leaves out (expired, loading), so a stream must not take it for exact
        @Override
        public Spliterator<Map.Entry<K, CompletableFuture<V>>> spliterator() {
            return Spliterators.spliteratorUnknownSize(iterator(), Spliterator.DISTINCT | Spliterator.NONNULL | Spliterator.CONCURRENT);
        }

        @Override
        public int size() {
            return InternalAsyncConcurrentMap.this.size();
        }

        // by the value, as containsValue: the futures handed out are derived anew on every access. Looked up quietly,
        // as Caffeine's entry set looks: through the map view it was a read of the entry (its access time, the
        // Expiry's expireAfterRead, a refresh due), as the synchronous map's was until 2026-12-22 (the fresh audit,
        // 2026-12-23)
        @Override
        @SuppressWarnings("unchecked")
        public boolean contains(Object entry) {
            if (!(entry instanceof Map.Entry<?, ?> e) || e.getKey() == null) {
                return false;
            }
            Object expected = completedValue(e.getValue());
            InternalValue<V> heldValue = core.orAbsent(e.getKey(), () -> core.l1().synchronous().policy()
                    .getIfPresentQuietly(core.wrap((K) e.getKey())), null);
            return expected != null && heldValue != null && expected.equals(heldValue.value());
        }

        @Override
        public boolean removeIf(Predicate<? super Map.Entry<K, CompletableFuture<V>>> filter) {
            requireNonNull(filter);
            return removeHeldIf(filter);
        }

        // what the collection does not name by key and value goes; a load in flight, which it cannot name, stays
        @Override
        public boolean retainAll(Collection<?> entries) {
            Set<Map.Entry<?, ?>> retained = new HashSet<>();
            for (Object entry : entries) {
                if (entry instanceof Map.Entry<?, ?> e) {
                    Object value = completedValue(e.getValue());
                    if (value != null) {
                        retained.add(new SimpleImmutableEntry<>(e.getKey(), value));
                    }
                }
            }
            return removeIf(entry -> {
                Object value = completedValue(entry.getValue());
                return value != null && !retained.contains(new SimpleImmutableEntry<>(entry.getKey(), value));
            });
        }

        @Override
        public boolean remove(Object entry) {
            return entry instanceof Map.Entry<?, ?> e && e.getKey() != null
                    && InternalAsyncConcurrentMap.this.remove(e.getKey(), e.getValue());
        }

        // each entry of the collection, also one not held here, as for the keys
        @Override
        public boolean removeAll(Collection<?> entries) {
            boolean removed = false;
            for (Object entry : new ArrayList<>(entries)) {
                removed |= remove(entry);
            }
            return removed;
        }

        @Override
        public void clear() {
            InternalAsyncConcurrentMap.this.clear();
        }
    }

    private final class KeySet extends AbstractSet<K> {

        @Override
        public Iterator<K> iterator() {
            return new LocalIterator<K>() {
                @Override
                K map(K key, CompletableFuture<V> value) {
                    return key;
                }
            };
        }

        // the size counts what the iterator leaves out (expired, loading), so a stream must not take it for exact
        @Override
        public Spliterator<K> spliterator() {
            return Spliterators.spliteratorUnknownSize(iterator(), Spliterator.DISTINCT | Spliterator.NONNULL | Spliterator.CONCURRENT);
        }

        @Override
        public int size() {
            return InternalAsyncConcurrentMap.this.size();
        }

        @Override
        @SuppressWarnings("unchecked")
        public boolean contains(Object key) {
            return core.orAbsent(requireNonNull(key), () -> local.containsKey(core.wrap((K) key)), false);
        }

        @Override
        @SuppressWarnings("unchecked")
        public boolean remove(Object key) {
            K k = (K) requireNonNull(key);
            return core.orAbsent(k, () -> {
                boolean held = contains(k);
                core.invalidate(k);
                return held;
            }, false);
        }

        // each key of the collection, held here or not, in one write. AbstractSet's would go through this set instead
        // where that is the smaller one, leaving the keys not held here in the store and on the other instances. A key
        // without a hash is in no cache: left out, as remove answers it absent (the review, 2026-12-24)
        @Override
        @SuppressWarnings("unchecked")
        public boolean removeAll(Collection<?> keys) {
            List<K> all = new ArrayList<>(keys.size());
            keys.forEach(key -> {
                K k = (K) requireNonNull(key);
                if (core.hashable(k)) {
                    all.add(k);
                }
            });
            boolean held = all.stream().anyMatch(this::contains);
            core.invalidateAll(all);
            return held;
        }

        @Override
        public void clear() {
            InternalAsyncConcurrentMap.this.clear();
        }
    }

    private final class Values extends AbstractCollection<CompletableFuture<V>> {

        @Override
        public Iterator<CompletableFuture<V>> iterator() {
            return new LocalIterator<CompletableFuture<V>>() {
                @Override
                CompletableFuture<V> map(K key, CompletableFuture<V> value) {
                    return value;
                }
            };
        }

        // the size counts what the iterator leaves out (expired, loading), so a stream must not take it for exact
        @Override
        public Spliterator<CompletableFuture<V>> spliterator() {
            return Spliterators.spliteratorUnknownSize(iterator(), Spliterator.NONNULL | Spliterator.CONCURRENT);
        }

        @Override
        public int size() {
            return InternalAsyncConcurrentMap.this.size();
        }

        // by the value, as containsValue: the futures handed out are derived anew on every access. A load in flight
        // has none yet, so it is neither found nor removed by these
        @Override
        @SuppressWarnings("UndefinedEquals") // compares the values, not the futures
        public boolean contains(Object value) {
            return containsValue(value);
        }

        @Override
        public boolean remove(Object value) {
            Object expected = completedValue(value);
            if (expected == null) {
                return false;
            }
            for (Map.Entry<K, CompletableFuture<V>> entry : new EntrySet()) {
                if (expected.equals(completedValue(entry.getValue()))
                        && InternalAsyncConcurrentMap.this.remove(entry.getKey(), entry.getValue())) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean removeIf(Predicate<? super CompletableFuture<V>> filter) {
            requireNonNull(filter);
            return removeHeldIf(entry -> filter.test(entry.getValue()));
        }

        @Override
        public boolean removeAll(Collection<?> futures) {
            Set<Object> removed = completedValues(futures);
            return removeIf(future -> {
                Object value = completedValue(future);
                return value != null && removed.contains(value);
            });
        }

        @Override
        public boolean retainAll(Collection<?> futures) {
            Set<Object> retained = completedValues(futures);
            return removeIf(future -> {
                Object value = completedValue(future);
                return value != null && !retained.contains(value);
            });
        }

        @Override
        public void clear() {
            InternalAsyncConcurrentMap.this.clear();
        }
    }

    // setValue puts, like put
    private final class WriteThroughEntry extends SimpleEntry<K, CompletableFuture<V>> {

        WriteThroughEntry(K key, CompletableFuture<V> value) {
            super(key, value);
        }

        @Override
        public CompletableFuture<V> setValue(CompletableFuture<V> value) {
            requireNonNull(value, "value cannot be null");
            core.putAsync(getKey(), value);
            return super.setValue(value);
        }
    }
}
