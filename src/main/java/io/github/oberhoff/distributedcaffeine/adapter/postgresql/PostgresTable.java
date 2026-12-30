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
package io.github.oberhoff.distributedcaffeine.adapter.postgresql;

import io.github.oberhoff.distributedcaffeine.spi.StoreMarker;
import io.github.oberhoff.distributedcaffeine.spi.StoreSettings.Format;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;

/**
 * One cache's place in PostgreSQL: the quoted table, the discriminator, the column types of its formats, and the
 * derived names (index, version sequence, notification channel), shortened with a hash where PostgreSQL's 63-byte limit
 * requires it.
 *
 * @author Andreas Oberhoff
 */
final class PostgresTable {

    static final int MAXIMUM_NAME_BYTES = 63;
    // the table's comment: this version's layout and hash format (StoreMarker)
    static final String MARKER = StoreMarker.CURRENT;

    final String schemaName;
    final String tableName;
    final String discriminator;
    final Format keyFormat;
    final Format valueFormat;
    // "schema"."table", quoted, so case is kept
    final String qualified;
    final String indexName;
    // the index of the rows with an expiry of their own, for maintenance (PostgresStore#expire)
    final String expiryIndexName;
    // "schema"."table_versions", quoted: the floor of every version the store assigns (PostgresStore#write)
    final String sequence;
    final String channel;

    PostgresTable(String schemaName, String tableName, String discriminator, Format keyFormat, Format valueFormat) {
        this.schemaName = schemaName;
        this.tableName = tableName;
        this.discriminator = discriminator;
        this.keyFormat = keyFormat;
        this.valueFormat = valueFormat;
        this.qualified = quote(schemaName) + "." + quote(tableName);
        this.indexName = derivedName(tableName + "_maintenance");
        this.expiryIndexName = derivedName(tableName + "_expiry");
        this.sequence = quote(schemaName) + "." + quote(derivedName(tableName + "_versions"));
        this.channel = derivedName(channelName(schemaName, tableName, discriminator));
    }

    // the cache's own channel, one per schema, table and discriminator: joined by dots where no part holds a dot or a
    // quote, as every channel was named before; otherwise each part quoted, so that the parts are read back apart.
    // Joined by dots alone, names holding dots met on one channel, (a.b, c, d) and (a, b.c, d) for one, and each cache
    // took the other's changes, its invalidateAll included (the fresh audit, 2026-12-23). The quoted form holds a
    // quote, the plain one none, so the two never meet
    static String channelName(String schemaName, String tableName, String discriminator) {
        boolean plain = Stream.of(schemaName, tableName, discriminator)
                .noneMatch(part -> part.contains(".") || part.contains("\""));
        return plain ? "dc_" + schemaName + "." + tableName + "." + discriminator
                : "dc_" + quote(schemaName) + "." + quote(tableName) + "." + quote(discriminator);
    }

    static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    // the column type of a format
    static String columnType(Format format) {
        return switch (format) {
            case BINARY -> "bytea";
            case TEXT -> "text";
            case JSON -> "jsonb";
        };
    }

    // a derived name, kept if it fits, otherwise shortened to a prefix and a hash of the whole
    static String derivedName(String name) {
        if (name.getBytes(StandardCharsets.UTF_8).length <= MAXIMUM_NAME_BYTES) {
            return name;
        }
        String hash = sha256(name).substring(0, 16);
        StringBuilder prefix = new StringBuilder();
        for (int codePoint : name.codePoints().toArray()) {
            String next = Character.toString(codePoint);
            if ((prefix + next).getBytes(StandardCharsets.UTF_8).length > MAXIMUM_NAME_BYTES - hash.length() - 1) {
                break;
            }
            prefix.append(next);
        }
        return prefix + "_" + hash;
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // the next value of the version sequence, as an SQL expression
    String nextVersion() {
        return "nextval('" + sequence.replace("'", "''") + "')";
    }

    // the complete DDL, also for a migration tool or a DBA
    String ddl() {
        return """
                CREATE SEQUENCE IF NOT EXISTS %6$s;
                CREATE TABLE %1$s (
                    discriminator text NOT NULL,
                    id text NOT NULL,
                    key %2$s,
                    value %3$s,
                    state text NOT NULL,
                    version bigint NOT NULL,
                    write_time timestamptz NOT NULL,
                    expire_time timestamptz,
                    PRIMARY KEY (discriminator, id));
                ALTER SEQUENCE %6$s OWNED BY %1$s.version;
                %4$s;
                COMMENT ON TABLE %1$s IS '%5$s';""".formatted(qualified, columnType(keyFormat),
                columnType(valueFormat), String.join(";\n", indexes().values()), MARKER, sequence);
    }

    // the indexes beside the primary key: by their columns, the statement that creates each
    Map<String, String> indexes() {
        Map<String, String> indexes = new LinkedHashMap<>();
        String maintenance = "discriminator, state, write_time";
        String expiry = "discriminator, expire_time";
        indexes.put(maintenance, "CREATE INDEX " + quote(indexName) + " ON " + qualified + " (" + maintenance + ")");
        indexes.put(expiry, "CREATE INDEX " + quote(expiryIndexName) + " ON " + qualified + " (" + expiry
                + ") WHERE expire_time IS NOT NULL");
        return indexes;
    }

    // the cache's name, as its log messages begin with it (the adapter's toString)
    static String name(String schemaName, String tableName, String discriminator) {
        return "PostgreSQL " + schemaName + "." + tableName + "/" + discriminator;
    }

    String name() {
        return name(schemaName, tableName, discriminator);
    }

    @Override
    public String toString() {
        return schemaName + "." + tableName;
    }
}
