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
package io.github.oberhoff.distributedcaffeine.serializer;

import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;
import tools.jackson.core.type.TypeReference;

import java.io.InvalidClassException;
import java.io.Serializable;
import java.lang.reflect.Constructor;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author Andreas Oberhoff
 */
@NullMarked
class SerializersTest {

    record Order(String id, List<String> items) implements Serializable {
    }

    record Other(String name) implements Serializable {
    }

    @Test
    void the_built_in_serializers_store_readably_and_round_trip() throws Exception {
        UUID uuid = UUID.randomUUID();

        assertThat(StringSerializer.ofString().serialize("ü€")).isEqualTo("ü€");
        assertThat(StringSerializer.ofLong().serialize(-42L)).isEqualTo("-42");
        assertThat(StringSerializer.ofLong().deserialize("-42")).isEqualTo(-42L);
        assertThat(StringSerializer.ofInteger().deserialize(StringSerializer.ofInteger().serialize(7))).isEqualTo(7);
        assertThat(StringSerializer.ofUUID().serialize(uuid)).isEqualTo(uuid.toString());
        assertThat(StringSerializer.ofUUID().deserialize(uuid.toString())).isEqualTo(uuid);
    }

    @Test
    void the_byte_array_serializer_copies_both_ways() throws Exception {
        byte[] original = {1, 2, 3};

        byte[] serialized = ByteArraySerializer.ofByteArray().serialize(original);
        original[0] = 9;
        byte[] deserialized = ByteArraySerializer.ofByteArray().deserialize(serialized);
        serialized[1] = 9;

        assertThat(deserialized).containsExactly(1, 2, 3);
    }

    @Test
    void fory_handles_any_class_by_default() {
        ForySerializer<Object> serializer = new ForySerializer<>();
        Order order = new Order("o2", List.of("a", "b"));

        assertThat(serializer.deserialize(serializer.serialize(order))).isEqualTo(order);
    }

    @Test
    void fory_with_an_allow_list_accepts_only_the_listed_classes() {
        ForySerializer<Object> serializer = ForySerializer.allowing(Order.class, Other.class);
        Order order = new Order("o3", List.of("a"));

        assertThat(serializer.deserialize(serializer.serialize(order))).isEqualTo(order);
        ForySerializer<Object> strict = ForySerializer.allowing(Order.class);
        assertThatThrownBy(() -> strict.serialize(new Other("y"))).isInstanceOf(Exception.class);
    }

    @Test
    void java_serialization_with_an_allow_list_rejects_other_classes() throws Exception {
        JavaObjectSerializer<Object> open = new JavaObjectSerializer<>();
        JavaObjectSerializer<Object> allowing = JavaObjectSerializer.allowing(Order.class);
        Order order = new Order("o4", List.of("a", "b"));

        assertThat(allowing.deserialize(open.serialize(order))).isEqualTo(order);
        byte[] other = open.serialize(new Other("x"));
        assertThatThrownBy(() -> allowing.deserialize(other)).isInstanceOf(java.io.InvalidClassException.class);
        assertThat(open.deserialize(other)).isEqualTo(new Other("x"));
    }

    @Test
    void java_serialization_loads_classes_by_the_class_loader_given() throws Exception {
        // a class loader of its own over the test classes, with only the JDK's above it, as an application's in an
        // application server: its Other is another class than the one this library's class loader sees
        URL testClasses = Other.class.getProtectionDomain().getCodeSource().getLocation();
        try (URLClassLoader application = new URLClassLoader(new URL[]{testClasses},
                ClassLoader.getPlatformClassLoader())) {
            Class<?> applications = application.loadClass(Other.class.getName());
            Constructor<?> constructor = applications.getDeclaredConstructor(String.class);
            constructor.setAccessible(true);
            byte[] bytes = new JavaObjectSerializer<>().serialize(constructor.newInstance("x"));

            assertThat(new JavaObjectSerializer<>().deserialize(bytes).getClass()).as("as Java resolves it")
                    .isSameAs(Other.class).isNotSameAs(applications);
            assertThat(new JavaObjectSerializer<>().withClassLoader(application).deserialize(bytes).getClass())
                    .as("by the class loader given").isSameAs(applications);
            JavaObjectSerializer<Object> allowing = JavaObjectSerializer.allowing(Order.class)
                    .withClassLoader(application);
            assertThatThrownBy(() -> allowing.deserialize(bytes)).as("its filter kept")
                    .isInstanceOf(InvalidClassException.class);
            assertThat(allowing.deserialize(new JavaObjectSerializer<>().serialize(1L))).as("a JDK class through it")
                    .isEqualTo(1L);
        }
    }

    @Test
    void jackson_handles_generic_types_through_a_type_reference() {
        JacksonSerializer<List<Order>> serializer = new JacksonSerializer<>(new TypeReference<>() {
        }, false);
        List<Order> orders = List.of(new Order("o5", List.of("a")), new Order("o6", List.of()));

        assertThat(serializer.deserialize(serializer.serialize(orders))).isEqualTo(orders);
    }

    @Test
    void jackson_says_how_its_json_is_stored() {
        JacksonSerializer<Order> asText = new JacksonSerializer<>(Order.class, false);
        JacksonSerializer<Order> asJson = new JacksonSerializer<>(Order.class, true);
        Order order = new Order("o1", List.of("a"));

        assertThat(asText.storeAsNativeJson()).isFalse();
        assertThat(asJson.storeAsNativeJson()).isTrue();
        assertThat(asJson.deserialize(asJson.serialize(order))).isEqualTo(order);
        assertThat(asJson.serialize(order)).contains("\"id\":\"o1\"");
    }
}
