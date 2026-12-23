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
package io.github.oberhoff.distributedcaffeine.adapter.mongodb;

import io.github.oberhoff.distributedcaffeine.serializer.JacksonSerializer;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The conversion of a value between the bytes the core hands over and the BSON value MongoDB stores
 * ({@link MongoLocation#toBson}, {@link MongoLocation#fromBson}), for native JSON above all: what another instance reads
 * back is what the writer holds (hunt area 3, VISION.md "Area 3"). No server: the conversion is the driver's BSON
 * library alone.
 *
 * @author Andreas Oberhoff
 */
class MongoLocationTest {

    // a price as an application caches it, a decimal as Jackson writes it, a JSON number
    record Price(BigDecimal amount) {
    }

    @Test
    void a_decimal_with_more_digits_than_a_double_carries_reads_back_as_written() {
        JacksonSerializer<Price> serializer = new JacksonSerializer<>(Price.class, true);
        Price written = new Price(new BigDecimal("12.345678901234567890123"));

        Price read = serializer.deserialize(roundTrip(serializer.serialize(written)));

        assertThat(read).as("the value another instance reads back").isEqualTo(written);
    }

    // numbers a double or a long carries, and the other JSON values, read back unchanged (a document in the BSON
    // library's spacing, which JSON ignores)
    @ParameterizedTest
    @ValueSource(strings = {"42", "-7", "9007199254740993", "1.0", "0.1", "2.5E-8", "\"text\"", "true", "null",
            "{\"a\": 1, \"b\": [1, 2.5, \"x\"]}"})
    void json_a_double_or_a_long_carries_reads_back_unchanged(String json) {
        assertThat(roundTrip(json)).isEqualTo(json);
    }

    // as written, where a double would round them: trailing zeros, an exponent, an integer beyond a long
    @ParameterizedTest
    @ValueSource(strings = {"12.345678901234567890123", "12.30", "1E+2", "-0.10000000000000000000001",
            "123456789012345678901234567890", "[1.10, \"1.10\", {\"p\": 2.50}]",
            "{\"q\": \"a \\\" 1.10 \\\\\", \"r\": 1.10}"})
    void json_a_double_would_round_reads_back_unchanged(String json) {
        assertThat(roundTrip(json)).isEqualTo(json);
    }

    @Test
    void a_number_beyond_what_a_decimal128_carries_fails_the_write() {
        String number = "1." + "1".repeat(40);

        assertThatThrownBy(() -> roundTrip(number))
                .isInstanceOf(StoreException.class).hasMessageContaining("Decimal128");
    }

    private static String roundTrip(String json) {
        byte[] stored = MongoLocation.fromBson(MongoLocation.toBson(json.getBytes(StandardCharsets.UTF_8),
                Format.JSON), Format.JSON);
        return new String(stored, StandardCharsets.UTF_8);
    }
}
