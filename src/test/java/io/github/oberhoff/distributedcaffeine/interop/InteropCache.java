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
package io.github.oberhoff.distributedcaffeine.interop;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.function.BiFunction;

import static java.util.Objects.requireNonNull;

/**
 * The test's view of an {@link InteropPeer} of either version: typed methods over its commands.
 *
 * @author Andreas Oberhoff
 */
@NullMarked
final class InteropCache implements AutoCloseable {

    private final BiFunction<String, Object[], @Nullable Object> peer;

    @SuppressWarnings("unchecked") // the peer's class is another one per loader; the interface is the JDK's
    InteropCache(ClassLoader loader, String store, Object client, String name, String mode, Duration age, long size,
                 Duration beat) throws ReflectiveOperationException {
        this.peer = (BiFunction<String, Object[], @Nullable Object>) loader.loadClass(InteropPeer.class.getName())
                .getConstructor(String.class, Object.class, String.class, String.class, Duration.class, long.class,
                        Duration.class)
                .newInstance(store, client, name, mode, age, size, beat);
    }

    private @Nullable Object call(String command, Object... arguments) {
        return peer.apply(command, arguments);
    }

    void put(String key, String value) {
        call("put", key, value);
    }

    void putAll(Map<String, String> entries) {
        call("putAll", entries);
    }

    // one atomic update: an "x" more at the end of the value
    void lengthen() {
        call("append", "k", "x");
    }

    void invalidate(String key) {
        call("invalidate", key);
    }

    void invalidateAll() {
        call("invalidateAll");
    }

    @Nullable String get(String key) {
        return (String) call("get", key);
    }

    // the copy held in memory, without asking the store
    @Nullable String held(String key) {
        return (String) call("held", key);
    }

    // whether the store has a value, whatever is held
    boolean stored(String key) {
        return (boolean) requireNonNull(call("stored", key));
    }

    // null where the version has no shared size, or does not know it yet
    @Nullable Long storeSize() {
        return (Long) call("storeSize");
    }

    String state() {
        return (String) requireNonNull(call("state"));
    }

    long gaps() {
        return (long) requireNonNull(call("gaps"));
    }

    // where the library's classes come from
    String source() {
        return (String) requireNonNull(call("source"));
    }

    @Override
    public void close() {
        call("close");
    }
}
