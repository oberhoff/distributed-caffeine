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

import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreMarker;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

import static java.util.Objects.requireNonNull;

/**
 * One cache's place in MongoDB: database, collection, discriminator and formats; the document ids (a row's {d, h},
 * reserved rows such as invalidateAll's control row included; the start document's {d, c}, written once per store to
 * seed its cluster time; the schema marker's string id), and the conversion of serialized keys and values to BSON per
 * format.
 *
 * @author Andreas Oberhoff
 */
final class MongoLocation {

    static final String MARKER_ID = "distributed-caffeine";
    // the marker document's schema: this version's layout and hash format (StoreMarker)
    static final String MARKER = StoreMarker.CURRENT;
    static final String START = "started";
    // a Decimal128 written back as the plain number it was parsed from (toBson), not in extended JSON
    private static final JsonWriterSettings JSON = JsonWriterSettings.builder().outputMode(JsonMode.RELAXED)
            .decimal128Converter((value, writer) -> writer.writeRaw(value.toString())).build();

    final String databaseName;
    final String collectionName;
    final String discriminator;
    final Format keyFormat;
    final Format valueFormat;
    final BsonDocument startId;

    MongoLocation(String databaseName, String collectionName, String discriminator, Format keyFormat,
                  Format valueFormat) {
        this.databaseName = databaseName;
        this.collectionName = collectionName;
        this.discriminator = discriminator;
        this.keyFormat = keyFormat;
        this.valueFormat = valueFormat;
        this.startId = new BsonDocument("d", new BsonString(discriminator)).append("c", new BsonString(START));
    }

    // always built in the same field order, so that equality on _id finds it
    BsonDocument id(String hash) {
        return id(discriminator, hash);
    }

    static BsonDocument id(String discriminator, String hash) {
        return new BsonDocument("d", new BsonString(discriminator)).append("h", new BsonString(hash));
    }

    static BsonValue toBson(byte[] bytes, Format format) {
        return switch (format) {
            case BINARY -> new BsonBinary(bytes);
            case TEXT -> new BsonString(new String(bytes, StandardCharsets.UTF_8));
            // the document always has its one field v (or the parse fails)
            case JSON -> requireNonNull(BsonDocument.parse("{\"v\": " + exactNumbers(new String(bytes,
                    StandardCharsets.UTF_8)) + "}").get("v"));
        };
    }

    static byte[] fromBson(BsonValue value, Format format) {
        return switch (format) {
            case BINARY -> value.asBinary().getData();
            case TEXT -> value.asString().getValue().getBytes(StandardCharsets.UTF_8);
            case JSON -> {
                String json = new BsonDocument("v", value).toJson(JSON);
                // the JSON of a document with the one field v: what follows its colon, without the closing brace
                yield json.substring(json.indexOf(':') + 1, json.length() - 1).trim().getBytes(StandardCharsets.UTF_8);
            }
        };
    }

    // the JSON with every number a double or a long would not write back as the very same text marked as a Decimal128
    // ({"$numberDecimal": "..."}, which the parse takes as one): the parse takes a number with a fraction or an
    // exponent as a double, so a decimal of more digits than a double carries (a BigDecimal, as Jackson writes it) lost
    // them silently, the writer holding the exact value and every other instance a rounded one, for good (hunt area 3,
    // VISION.md "Area 3"; MongoLocationTest). Kept as it is where the double writes back the same text, as every double
    // Jackson writes does, or where the integer fits a long; beyond the 34 digits a Decimal128 carries exactly, the
    // write fails rather than store another number
    static String exactNumbers(String json) {
        StringBuilder exact = null;
        int copied = 0;
        int at = 0;
        while (at < json.length()) {
            char c = json.charAt(at);
            if (c == '"') {
                at = afterString(json, at);
            } else if (c == '-' || (c >= '0' && c <= '9')) {
                int end = numberEnd(json, at);
                String number = json.substring(at, end);
                if (!keepsItsText(number)) {
                    if (exact == null) {
                        exact = new StringBuilder(json.length() + 32);
                    }
                    exact.append(json, copied, at).append("{\"$numberDecimal\": \"").append(decimal(number))
                            .append("\"}");
                    copied = end;
                }
                at = end;
            } else {
                at++;
            }
        }
        return exact == null ? json : exact.append(json, copied, json.length()).toString();
    }

    // the place after the string beginning at the quote, its escapes skipped
    private static int afterString(String json, int quote) {
        int at = quote + 1;
        while (at < json.length() && json.charAt(at) != '"') {
            at += json.charAt(at) == '\\' ? 2 : 1;
        }
        return at + 1;
    }

    // the place after the number beginning there
    private static int numberEnd(String json, int start) {
        int end = start + 1;
        while (end < json.length() && "0123456789.eE+-".indexOf(json.charAt(end)) >= 0) {
            end++;
        }
        return end;
    }

    // whether the parse's double or long writes the number back as the same text
    private static boolean keepsItsText(String number) {
        try {
            if (number.indexOf('.') < 0 && number.indexOf('e') < 0 && number.indexOf('E') < 0) {
                return Long.toString(Long.parseLong(number)).equals(number);
            }
            return Double.toString(Double.parseDouble(number)).equals(number);
        } catch (NumberFormatException e) {
            return false;
        }
    }

    // the number as a Decimal128 carries it exactly, or the write fails: a value the store does not take, refused
    // alone, as a document too large is (the guard counts no such failure, InternalStoreGuard)
    private static String decimal(String number) {
        try {
            return new Decimal128(new BigDecimal(number)).toString();
        } catch (NumberFormatException e) {
            throw StoreException.refusal("The JSON number " + number + " has more digits than MongoDB's "
                    + "Decimal128 carries exactly (34)", e, false, false);
        }
    }

    // the cache's name, as its log messages begin with it (the adapter's toString)
    static String name(String databaseName, String collectionName, String discriminator) {
        return "MongoDB " + databaseName + "." + collectionName + "/" + discriminator;
    }

    String name() {
        return name(databaseName, collectionName, discriminator);
    }

    @Override
    public String toString() {
        return databaseName + "." + collectionName;
    }
}
