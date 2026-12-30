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
package io.github.oberhoff.distributedcaffeine.adapter.jdbc;

import io.github.oberhoff.distributedcaffeine.spi.Change;
import io.github.oberhoff.distributedcaffeine.spi.ChangeScan;
import io.github.oberhoff.distributedcaffeine.spi.PrimitiveStore;
import io.github.oberhoff.distributedcaffeine.spi.Row;
import io.github.oberhoff.distributedcaffeine.spi.ScanPage;
import io.github.oberhoff.distributedcaffeine.spi.State;
import io.github.oberhoff.distributedcaffeine.spi.Store;
import io.github.oberhoff.distributedcaffeine.spi.StoreException;
import io.github.oberhoff.distributedcaffeine.spi.StoreMarker;
import io.github.oberhoff.distributedcaffeine.spi.Touch;
import io.github.oberhoff.distributedcaffeine.spi.Write;
import io.github.oberhoff.distributedcaffeine.spi.WriteResult;
import org.jspecify.annotations.Nullable;

import javax.sql.DataSource;
import java.io.Serial;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.Objects.requireNonNull;

/**
 * The store of one cache on a table: the primitives, in plain JDBC and portable SQL (UPDATE then INSERT for an upsert,
 * a plain INSERT for a conditional one; VISION.md, "Design study", step 5), each statement committed as it runs.
 * Versions are the core's, stored as given and compared for equality, so a write needs no read back (SQL has no
 * portable RETURNING); the write time, for ages, is the database's clock, in UTC, and every read or scan measures the
 * ages of its rows against one reading of it, so that they compare with the control row's (invalidateAll). What SQL
 * does not standardise (the type of bytes and times, the time now) comes from the dialect of the adapter's database
 * (MariaDbAdapter, MySqlAdapter), which the schema's check confirms. Keys and values are stored as bytes, whatever the
 * format.
 *
 * @author Andreas Oberhoff
 */
// the SQL runs against the user's database, unknown to the IDE; what is formatted into it are quoted names only
@SuppressWarnings({"SqlNoDataSourceInspection", "java:S2077"})
final class JdbcStore extends PrimitiveStore {

    // the earliest time a DATETIME holds (MySQL's and MariaDB's range starts in the year 1000): the lower bound of a
    // count whose maximum age reaches before it
    private static final Instant EARLIEST_TIME = Instant.parse("1000-01-01T00:00:00Z");

    // the library's one logger, as the core's: the message names the adapter (README, "Deployment")
    private static final System.Logger LOGGER = System.getLogger("io.github.oberhoff.distributedcaffeine");
    // the schema marker, the table's comment: this version's layout and hash format (StoreMarker)
    static final String MARKER = StoreMarker.CURRENT;

    private static final int CHUNK = 1_000;
    // the core's reserved rows (Store): never touched by maintenance
    private static final String NOT_RESERVED = "id NOT LIKE '#%'";
    private static final String DISCRIMINATOR_COLUMN = "discriminator";
    private static final String STATE_COLUMN = "state";
    private static final String VERSION_COLUMN = "version";
    private static final String WRITE_TIME_COLUMN = "write_time";
    private static final String EXPIRE_TIME_COLUMN = "expire_time";
    // the time a row last counts as changed for the polls (ChangeScan#announce): set to the write time by every write,
    // and alone by an announcement, so that a late write is reported again without a new write time, which the control
    // row's cut-off and the maximum age read. For polling only, with its own index (ddl)
    private static final String ANNOUNCE_TIME_COLUMN = "announce_time";
    // an insert of rows (advanceRow, insertRow, write): the table formatted into it, then the rows, each the values
    // of ROW with the write time, the expiry time and the announce time formatted in
    private static final String INSERT = "INSERT INTO %s (discriminator, id, k, v, state, version, write_time, "
            + "expire_time, announce_time) VALUES ";
    private static final String ROW = "(?, ?, ?, ?, ?, ?, %s, %s, %s)";
    // the keys' and values' bytes of one batch statement at most (write)
    private static final int BATCH_BYTES = 1 << 20;
    // the indexes beside the primary key: created with the table (ddl), and looked for on one there already
    private static final List<Index> INDEXES = List.of(
            new Index(STATE_COLUMN, List.of(DISCRIMINATOR_COLUMN, STATE_COLUMN, WRITE_TIME_COLUMN),
                    "expiry, pruning and counting"),
            new Index("expiring", List.of(DISCRIMINATOR_COLUMN, EXPIRE_TIME_COLUMN),
                    "expiry of values with a time of their own"),
            new Index("announced", List.of(DISCRIMINATOR_COLUMN, ANNOUNCE_TIME_COLUMN), "polling"));
    // the error of a packet larger than max_allowed_packet, where the server still sends it (ER_NET_PACKET_TOO_LARGE)
    private static final int PACKET_TOO_LARGE = 1153;
    // a row from this size on may be beyond max_allowed_packet (tooLarge): smaller than any supported default
    private static final int LARGE_ROW_BYTES = 1 << 20;

    private final DataSource dataSource;
    private final Dialect dialect;
    // the identity of the server the last scan reached (Dialect#server), from the schema's check before the first
    // scan
    private volatile String server;
    // whether an upsert names the row it proposes by a row alias rather than VALUES(column) (Dialect#rowAlias)
    private final boolean rowAlias;
    private final String table;
    private final String discriminator;
    // as the column holds it: UTF-8, whatever the connection's character set, which a string parameter or column
    // would pass through, so that two discriminators differing in a character it lacks became the same bytes (the
    // fresh audit, 2026-12-23)
    private final byte[] discriminatorBytes;
    private final Duration timeout;
    private final int timeoutSeconds;
    // true while a single statement has run for less than one and a half timeouts, read when it reaches its row (after
    // any lock wait); null where the server cannot tell (Server#lateWritesRefusable). A write whose call failed by its
    // timeout must land within twice the timeout, if at all (StoreSettings), which the core's announcement waits for.
    // The client's cancel cannot bound that: MySQL times a statement out from the client, cancelling it over a second
    // connection, which a network cut off stops as well, and a write waiting for a row lock then committed once the
    // lock was released, three timeouts after its start in the test and up to innodb_lock_wait_timeout (50 s) on a
    // default server, too late for every poll and for the announcement (found 2026-12-20, phase 4, item 6:
    // JdbcRetryTest). MariaDB Connector/J times it out on the server, but this does not rely on the driver. Half a
    // timeout beyond the client's own: the client has given up before the server refuses, and the write still lands
    // within twice the timeout. A transaction (a batch's chunk) commits only by the client's COMMIT, so it cannot land
    // late
    private final @Nullable String fresh;
    // the start of a single statement that may insert a row (assign, insertRow), its lock waits bounded: an insert of a
    // key another session holds a lock on (its own insert of the key, uncommitted, or a gap lock) waits before any of
    // its expressions run, so fresh never sees it, and once that session rolls back it inserted up to
    // innodb_lock_wait_timeout (50 s by default) after its start, dated by it, past every poll (the fresh audit,
    // 2026-12-23). Bounded to the timeout's whole seconds, at least one, it fails as a lock wait timeout instead,
    // retryable and not applied, or at worst with its outcome unknown when the call's timeout comes first; never later
    // than one and a half timeouts. Half the timeout would refuse every write whose lock is released between the two,
    // which JdbcRetryTest#a_write_cut_off_while_waiting_for_a_lock_released_in_time_lands showed. On MariaDB by SET
    // STATEMENT, in the same round trip, to the shorter of the two: a session's own shorter setting (the pool's initial
    // SQL) is kept, never raised (found by JdbcRetryTest#a_real_lock_wait_timeout…, 2026-12-23). Compared by the
    // statement on whatever server runs it, not once at the build: a failover may lead to a server with a longer
    // setting (the review, 2026-12-24). MySQL takes no
    // such bound per statement (its SET_VAR hint refuses this variable, warning 3637): there the session's setting
    // bounds it, set by the pool's initial SQL (the adapter's README), warned of at the schema check where it is longer
    // (checkLockWait); setting it around every insert would cost two round trips, and a transaction per insert one more and
    // a lock held by a session cut off
    private final String boundedInsert;

    // server: the identity the schema's check found (ensure)
    @SuppressWarnings("java:S2637")
    // every field is assigned here, the volatile server included
    JdbcStore(DataSource dataSource, Dialect dialect, Server server, String table, String discriminator,
              Duration timeout) {
        this.dataSource = dataSource;
        this.dialect = dialect;
        this.server = server.id();
        this.rowAlias = dialect.rowAlias(server.version());
        this.table = table;
        this.discriminator = discriminator;
        this.discriminatorBytes = discriminator.getBytes(StandardCharsets.UTF_8);
        this.timeout = timeout;
        this.timeoutSeconds = seconds(timeout);
        this.fresh = server.lateWritesRefusable() ? "TIMESTAMPDIFF(MICROSECOND, NOW(6), SYSDATE(6)) < "
                + timeout.multipliedBy(3).dividedBy(2).toNanos() / 1_000 : null;
        this.boundedInsert = boundedInsert(dialect, lockWaitSeconds(timeout)) + INSERT.substring("INSERT ".length()).formatted(table);
    }

    // the start of a bounded insert, up to INSERT (see boundedInsert)
    private static String boundedInsert(Dialect dialect, long boundSeconds) {
        return dialect == Dialect.MARIADB ? "SET STATEMENT innodb_lock_wait_timeout = "
                + "LEAST(@@innodb_lock_wait_timeout, " + boundSeconds + ") FOR INSERT " : "INSERT ";
    }

    // the longest lock wait an insert of this store may take (boundedInsert): the timeout's whole seconds, at least one
    static long lockWaitSeconds(Duration timeout) {
        return Math.max(1, timeout.toSeconds());
    }

    // what SQL leaves to each database: the types of bytes and times, the time now, how a time comes back, and the
    // answering server's identity; with the product it is for, told by its version string, and the oldest version
    // supported. MySQL shares MariaDB's SQL (the MySQL trial, 2026-11-02, VISION.md "MariaDB and MySQL")
    enum Dialect {
        // MySQL Connector/J refused on MariaDB: neither Oracle nor MariaDB supports that pairing. MariaDB
        // Connector/J is taken on MySQL, which MariaDB supports and users choose for its license (LGPL, not GPL)
        MARIADB("MariaDB", "MariaDbAdapter", 10, 2, "MySQL Connector/J"),
        MYSQL("MySQL", "MySqlAdapter", 5, 7, null);

        // a BLOB holds 64 KB only. Every format (bytes, text, JSON) is stored as bytes here, so a table fits any
        // serializers. If a format ever gets a column type of its own (TEXT, JSON), check an existing table's column
        // types against the serializers at start, as PostgresSchema#checkShape does, or a cache with other
        // serializers writes into a table that cannot hold its values
        final String bytes = "LONGBLOB";
        // a DATETIME in UTC, with no time zone of the session in between
        final String timestamp = "DATETIME(6)";
        final String now = "UTC_TIMESTAMP(6)";
        // both need a distinct server_id on every server that replicates, so a failover changes it
        final String server = "@@server_id";
        // whether the server takes no writes, as a replica: as text, to share the state column of a scan's last row
        // (isReadOnly)
        final String readOnly = "CAST(@@read_only AS CHAR)";
        final String product;
        final String adapter;
        // the oldest version supported: the first with large index prefixes by default, without which the primary
        // key (two VARCHAR(200)) exceeds 767 bytes in utf8mb4, the character set of today's deployments (VISION.md,
        // "MariaDB and MySQL", step 4: older lines refuse the table)
        private final int major;
        private final int minor;
        // the driver refused (by the name it reports), null where every driver is taken
        private final @Nullable String refusedDriver;

        Dialect(String product, String adapter, int major, int minor, @Nullable String refusedDriver) {
            this.product = product;
            this.adapter = adapter;
            this.major = major;
            this.minor = minor;
            this.refusedDriver = refusedDriver;
        }

        // whether the driver of that name is taken; one of another name (a wrapper around a driver, a later one)
        // is, untested
        boolean takes(String driver) {
            return refusedDriver == null || !driver.startsWith(refusedDriver);
        }

        Instant time(ResultSet resultSet, int column) throws SQLException {
            return resultSet.getObject(column, LocalDateTime.class).toInstant(ZoneOffset.UTC);
        }

        Object parameter(Instant time) {
            return LocalDateTime.ofInstant(time, ZoneOffset.UTC);
        }

        // the product a server's VERSION() names: MariaDB's says so ("11.8.2-MariaDB-ubu2404"), MySQL's and its
        // builds' ("8.4.2", "8.0.36-28" of Percona Server) do not. Not the driver's product name: Connector/J names
        // MySQL whatever server it reaches
        static Dialect of(String version) {
            return version.contains("MariaDB") ? MARIADB : MYSQL;
        }

        // whether a server's VERSION() is this product's floor or later
        boolean supports(String version) {
            Matcher matcher = VERSION.matcher(version);
            if (!matcher.lookingAt()) {
                return false;
            }
            int foundMajor = Integer.parseInt(matcher.group(1));
            return foundMajor > major || (foundMajor == major && Integer.parseInt(matcher.group(2)) >= minor);
        }

        String floor() {
            return major + "." + minor;
        }

        // whether a server's VERSION() takes a row alias in INSERT ... ON DUPLICATE KEY UPDATE: MySQL 8.0.19 and later,
        // where VALUES(column) is deprecated since 8.0.20. MariaDB has no row alias and keeps VALUES() as its own
        // form, as MySQL before 8.0.19. A failover never goes back: a MySQL replica runs its source's version or later
        boolean rowAlias(String version) {
            Matcher matcher = RELEASE.matcher(version);
            if (this != MYSQL || !matcher.lookingAt()) {
                return false;
            }
            int foundMajor = Integer.parseInt(matcher.group(1));
            return foundMajor > 8 || (foundMajor == 8 && (Integer.parseInt(matcher.group(2)) > 0
                    || Integer.parseInt(matcher.group(3)) >= 19));
        }
    }

    private static final Pattern VERSION = Pattern.compile("(\\d+)\\.(\\d+)");
    private static final Pattern RELEASE = Pattern.compile("(\\d+)\\.(\\d+)\\.(\\d+)");

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_]\\w{0,50}");

    // the adapters' checks of what their builders are given: a table name formatted into SQL, so an identifier only
    static String requireTableName(String tableName) {
        requireNonNull(tableName, "tableName cannot be null");
        if (!IDENTIFIER.matcher(tableName).matches()) {
            throw new IllegalArgumentException("tableName must be letters, digits and underscores: " + tableName);
        }
        return tableName;
    }

    // the cache's name, as its log messages begin with it (the adapter's toString)
    static String name(Dialect dialect, String table, String discriminator) {
        return dialect.product + " " + table + "/" + discriminator;
    }

    // the server the schema's check reached: its identity (Dialect#server), VERSION(), and whether a single statement
    // can refuse itself once it ran too long (JdbcStore#fresh): SYSDATE() read when evaluated, not fixed with the
    // statement as with --sysdate-is-now, and no statement-based binary log, which would replicate the statement and
    // have each replica decide anew
    record Server(String id, String version, boolean lateWritesRefusable) {
    }

    // the schema: the table with its indexes and the schema marker, created where missing. A table without the marker
    // is refused, naming the remedy; each missing index of an existing one is warned of. First the server is checked:
    // the dialect's product (the other one refused, naming its adapter) at its floor or later, reached by a driver the
    // dialect takes. Returns the answering server's identity: taken before the store reads anything, as a value read
    // before the first scan may be lost by a failover too, which the first scan would not notice if it learnt the
    // identity itself (found: caches whose first poll came after the failover held the lost key). Bounded by the
    // timeout like every operation: the metadata calls by the network timeout only, they are no statements
    @SuppressWarnings("java:S1141") // the statement's failure is told apart from the connection's
    static Server ensure(DataSource dataSource, Dialect dialect, String table, String discriminator, Duration timeout) {
        try (Connection connection = dataSource.getConnection()) {
            int previousTimeout = bound(connection, timeout);
            try (Statement statement = connection.createStatement()) {
                statement.setQueryTimeout(seconds(timeout));
                return ensure(connection, statement, dialect, table, name(dialect, table, discriminator), timeout);
            } catch (SQLException e) {
                throw notOpened(table, e, passes(e, broken(connection)));
            } finally {
                unbound(connection, previousTimeout);
            }
        } catch (SQLException e) {
            throw notOpened(table, e, passes(e, false));
        }
    }

    // what passes by itself is worth another try, as in every operation: the store not reached or not answering in
    // time, a primary demoted (read-only), a statement rolled back for another one's sake. The last two were taken for
    // the setup's until 2026-12-27: a cache built at that moment was refused, one started without its store waited
    // minutes (DriverErrorContractTest). Anything else is the setup's
    private static boolean passes(SQLException e, boolean broken) {
        return !refused(e) && (broken || connectionLost(e) || timedOut(e) || rejected(e));
    }

    private static StoreException notOpened(String table, SQLException e, boolean retryable) {
        return new StoreException("Creating the table " + table + " failed: " + e.getMessage(), e, false, retryable);
    }

    private static Server ensure(Connection connection, Statement statement, Dialect dialect, String table, String name,
                                 Duration timeout) throws SQLException {
        String version;
        String server;
        try (ResultSet resultSet = statement.executeQuery("SELECT VERSION(), " + dialect.server)) {
            resultSet.next();
            version = resultSet.getString(1);
            server = resultSet.getString(2);
        }
        Dialect found = Dialect.of(version);
        if (found != dialect) {
            throw new StoreException("The data source reaches " + found.product + " (" + version + "), not "
                    + dialect.product + ": use " + found.adapter, false);
        }
        if (!dialect.supports(version)) {
            throw new StoreException(dialect.product + " " + version + " is older than the oldest supported, "
                    + dialect.floor(), false);
        }
        String driver = connection.getMetaData().getDriverName();
        if (!dialect.takes(driver)) {
            throw new StoreException(driver + " is not supported for " + dialect.product + ": use MariaDB "
                    + "Connector/J (org.mariadb.jdbc:mariadb-java-client)", false);
        }
        // Galera (MariaDB Galera Cluster, Percona XtraDB Cluster) allows lost updates and stale reads across nodes,
        // also in a healthy cluster (Jepsen 2026; MariaDB's own known limitations; MDEV-38977 and MDEV-38976 still
        // unresolved in 2026-11), which would break the conditional writes: refused rather than run on unknown ground.
        // A single writer behind a proxy is untested. Plain MySQL has no wsrep_on, so no row
        try (ResultSet resultSet = statement.executeQuery("SHOW VARIABLES LIKE 'wsrep_on'")) {
            if (resultSet.next() && "ON".equalsIgnoreCase(resultSet.getString(2))) {
                throw new StoreException(dialect.product + " " + version + " runs as a Galera cluster node (wsrep_on), "
                        + "which distributed-caffeine does not support: Galera allows lost updates and stale reads "
                        + "across nodes (MDEV-38977, MDEV-38976), which break the cache's conditional writes", false);
            }
        }
        // a replica (read_only, as replicas usually run) would fail every write later, with 1290; refused now, as
        // PostgreSQL's standby and Redis's replica are. Retryable: a primary is read-only for a moment while a failover
        // demotes it
        // MySQL and older MariaDB answer 0 or 1; newer MariaDB an enum (OFF, ON, NO_LOCK, NO_LOCK_NO_ADMIN), all but
        // OFF read-only
        try (ResultSet resultSet = statement.executeQuery("SELECT " + dialect.readOnly)) {
            if (resultSet.next() && isReadOnly(resultSet.getString(1))) {
                throw new StoreException(dialect.product + " " + version + " is read-only (read_only=ON, as a replica "
                        + "is); distributed-caffeine needs the primary (during a failover, try again)", null, false,
                        true);
            }
        }
        boolean lateWritesRefusable = lateWritesRefusable(statement, name);
        if (dialect == Dialect.MYSQL) {
            checkLockWait(statement, name, timeout);
        }
        if (exists(connection, table)) {
            requireMarker(connection, dialect, table);
            checkIndexes(connection, table, name);
            return new Server(server, version, lateWritesRefusable);
        }
        try {
            statement.execute(ddl(dialect, table));
            LOGGER.log(System.Logger.Level.INFO, "{0}: Created the table with its indexes and schema marker", name);
        } catch (SQLException e) {
            if (!exists(connection, table)) { // not just another instance creating it at the same time
                // most often a user without the right to create tables (as for PostgreSQL, the DDL to run instead)
                throw new StoreException("Table " + table + " is missing and could not be created (" + e.getMessage()
                        + "). Where the user may not create tables, create it with:\n" + ddl(dialect, table), e, false);
            }
        }
        return new Server(server, version, lateWritesRefusable);
    }

    // whether a statement can tell how long it has run (Server#lateWritesRefusable): SYSDATE(6) moved on over a sleep
    // within the statement, and no statement-based binary log (SYSDATE() is unsafe there; row-based, the default, and
    // mixed log such a statement as its rows). Warned of otherwise: a write whose call failed may then commit later
    // than every poll could report it
    private static boolean lateWritesRefusable(Statement statement, String name) throws SQLException {
        try (ResultSet resultSet = statement.executeQuery("SELECT SLEEP(0.002), TIMESTAMPDIFF(MICROSECOND, NOW(6), "
                + "SYSDATE(6)), @@binlog_format, @@log_bin")) {
            resultSet.next();
            boolean moving = resultSet.getLong(2) > 0;
            boolean statementLog = "STATEMENT".equalsIgnoreCase(resultSet.getString(3)) && resultSet.getInt(4) == 1;
            if (!moving || statementLog) {
                LOGGER.log(System.Logger.Level.WARNING, "{0}: {1}; a write whose call fails by its timeout may "
                        + "still commit later than the other caches' polls can report it", name, moving
                        ? "The binary log is statement-based (binlog_format=STATEMENT)"
                        : "SYSDATE() does not move within a statement (--sysdate-is-now)");
            }
            return moving && !statementLog;
        }
    }

    // warned of where the sessions' lock wait is longer than the bound of an insert (see boundedInsert): MySQL takes no
    // bound per statement. The same on every connection of the pool, which sets it by its initial SQL
    private static void checkLockWait(Statement statement, String name, Duration timeout) throws SQLException {
        try (ResultSet resultSet = statement.executeQuery("SELECT @@innodb_lock_wait_timeout")) {
            resultSet.next();
            long seconds = resultSet.getLong(1);
            long bound = lockWaitSeconds(timeout);
            if (seconds > bound) {
                LOGGER.log(System.Logger.Level.WARNING, "{0}: innodb_lock_wait_timeout is {1} s; a write of a new key "
                        + "held up by another session''s lock may commit up to that long after its call failed, later "
                        + "than the other caches'' polls can report it: set it to at most {2} s in the pool''s initial "
                        + "SQL (SET SESSION innodb_lock_wait_timeout = {2})", name, seconds, bound);
            }
        }
    }

    // the table with its indexes and the schema marker in one statement, so that another instance starting at the same
    // time finds all of them or nothing. The discriminator is bytes, compared exactly: as text in the table's default
    // collation, MariaDB and MySQL compared it without case and accents (and MariaDB without trailing spaces), so that
    // caches named "users" and "Users" shared their rows (found 2026-12-21 by the hunt of area 3, shown 2026-12-23 by
    // JdbcAdapterTest#discriminators_differing_only_in_case_accents_or_trailing_spaces_keep_caches_apart). 800 bytes
    // hold any 200 characters in UTF-8, the connection's character set binding and reading it alike
    static String ddl(Dialect dialect, String table) {
        return """
                CREATE TABLE %1$s (
                    discriminator VARBINARY(800) NOT NULL,
                    id VARCHAR(200) NOT NULL,
                    k %2$s,
                    v %2$s,
                    state VARCHAR(16) NOT NULL,
                    version BIGINT NOT NULL,
                    write_time %3$s NOT NULL,
                    expire_time %3$s NULL,
                    announce_time %3$s NOT NULL,
                    PRIMARY KEY (discriminator, id),
                    %5$s) COMMENT='%4$s'"""
                .formatted(table, dialect.bytes, dialect.timestamp, MARKER, INDEXES.stream()
                        .map(index -> "INDEX " + table + "_" + index.suffix()
                                + " (" + String.join(", ", index.columns()) + ")")
                        .collect(Collectors.joining(",\n    ")));
    }

    // a table this version did not create: of another version of this library (whose layout may not fit), of an
    // earlier one without a marker, or created by hand without it. Refused, naming the remedy and the DDL
    private static void requireMarker(Connection connection, Dialect dialect, String table) throws SQLException {
        String marker = null;
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
                        + "AND TABLE_NAME = ?")) {
            statement.setString(1, table);
            try (ResultSet resultSet = statement.executeQuery()) {
                if (resultSet.next()) {
                    marker = resultSet.getString(1);
                }
            }
        }
        // no reset here: a table of another version is dropped by hand, of an earlier one to go forward, of a later one
        // to go back
        StoreMarker.Relation relation = StoreMarker.relationOf(marker);
        if (relation == StoreMarker.Relation.EARLIER || relation == StoreMarker.Relation.LATER) {
            String version = relation == StoreMarker.Relation.EARLIER ? "an earlier" : "a later";
            throw new StoreException("Table " + table + " was created by " + version + " version of "
                    + "distributed-caffeine ('" + marker + "'; this one writes '" + MARKER + "'). Stop all instances "
                    + "of that version, then drop it or configure another name.", false);
        }
        if (!MARKER.equals(marker)) {
            throw new StoreException("Table " + table + " exists without the schema marker '" + MARKER + "' (e.g. "
                    + "created by hand without it). Stop all instances using it, then drop it or configure another "
                    + "name; to create it by hand:\n" + ddl(dialect, table), false);
        }
    }

    // a table created by hand, or an index of it dropped: maintenance or every poll then reads every row of the cache,
    // slower as it grows, so each missing index is warned of, with the statement to create it (as by the other
    // adapters). Not created here: on a large table that takes longer than the timeout, and needs a right the cache
    // does without
    private static void checkIndexes(Connection connection, String table, String name) throws SQLException {
        Map<String, Map<Integer, String>> found = new LinkedHashMap<>();
        try (ResultSet columns = connection.getMetaData().getIndexInfo(connection.getCatalog(), null, table, false,
                true)) {
            while (columns.next()) {
                String index = columns.getString("INDEX_NAME");
                String column = columns.getString("COLUMN_NAME");
                if (index != null && column != null) {
                    found.computeIfAbsent(index, ignored -> new LinkedHashMap<>())
                            .put((int) columns.getShort("ORDINAL_POSITION"), column);
                }
            }
        }
        for (Index index : INDEXES) {
            if (found.values().stream().noneMatch(index::leads)) {
                LOGGER.log(System.Logger.Level.WARNING, "{0}: Table {1} has no index on ({2}); {3} will be slow. "
                        + "Create it with: CREATE INDEX {1}_{4} ON {1} ({2})", name, table,
                        String.join(", ", index.columns()), index.purpose(), index.suffix());
            }
        }
    }

    // an index beside the primary key: the suffix of its name, its columns, and what is slow without it
    private record Index(String suffix, List<String> columns, String purpose) {

        // whether an index found (its columns by position) starts with this one's columns
        boolean leads(Map<Integer, String> found) {
            return IntStream.range(0, columns.size())
                    .allMatch(i -> columns.get(i).equalsIgnoreCase(found.get(i + 1)));
        }
    }

    // in the connection's own database only, where another may hold a table of the name. Looked up as requireMarker
    // looks up the marker, so that both compare the name by the server's rule: exactly where the case of table names
    // counts, without it where the server folds them (lower_case_table_names). Before, this one ignored the case
    // everywhere, so on a server where it counts a table differing only in case was taken for this one and refused as
    // lacking the marker (the fresh audit, 2026-12-23)
    private static boolean exists(Connection connection, String table) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?")) {
            statement.setString(1, table);
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next();
            }
        }
    }

    // reads

    // the server's clock, as every write time is set
    @Override
    public Instant time() {
        return run(Kind.READ, connection -> {
            try (PreparedStatement statement = prepare(connection, "SELECT " + dialect.now);
                 ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                return dialect.time(resultSet, 1);
            }
        });
    }

    // in chunks, each a statement with a time of its own, every age measured at the first one's (the first that found
    // a row), as the core compares them: measured each at its own, a row of the first chunk looked younger than the
    // control row of the last by the time in between, and a value invalidateAll had removed came back (2026-12-11)
    @Override
    @SuppressWarnings("java:S6909") // each chunk prepares a statement of its own, the discriminator set on each
    protected Map<String, Row> readRows(Collection<String> hashes) {
        Map<String, Row> rows = new LinkedHashMap<>();
        AtomicReference<@Nullable Instant> measuredAt = new AtomicReference<>();
        List<String> all = new ArrayList<>(hashes);
        for (int from = 0; from < all.size(); from += CHUNK) {
            List<String> chunk = all.subList(from, Math.min(all.size(), from + CHUNK));
            String sql = "SELECT id, k, v, state, version, write_time, %s, expire_time FROM %s WHERE "
                    .formatted(dialect.now, table) + "discriminator = ? AND id IN (" + String.join(", ",
                    Collections.nCopies(chunk.size(), "?")) + ")";
            rows.putAll(run(Kind.READ, connection -> {
                Map<String, Row> found = new LinkedHashMap<>();
                try (PreparedStatement statement = prepare(connection, sql)) {
                    statement.setBytes(1, discriminatorBytes);
                    for (int i = 0; i < chunk.size(); i++) {
                        statement.setString(i + 2, chunk.get(i));
                    }
                    try (ResultSet resultSet = statement.executeQuery()) {
                        while (resultSet.next()) {
                            State state = state(resultSet.getString(4));
                            byte[] key = resultSet.getBytes(2);
                            byte[] value = state == State.VALUE ? resultSet.getBytes(3) : null;
                            String hash = resultSet.getString(1);
                            measuredAt.compareAndSet(null, dialect.time(resultSet, 7));
                            found.put(hash, new Row(hash, key == null ? new byte[0] : key, value, state,
                                    resultSet.getLong(5), Duration.between(dialect.time(resultSet, 6),
                                    requireNonNull(measuredAt.get())), expiresAfter(resultSet, 6, 8)));
                        }
                    }
                }
                return found;
            }));
        }
        return rows;
    }

    // a page of the scan in one statement, its rows and the control row, so that every age is measured at the
    // statement's time (UTC_TIMESTAMP(6) is fixed per statement): a range of the primary key (discriminator, id) after
    // the cursor, ordered as the index is, so that InnoDB reads one contiguous stretch of the table and stops at the
    // LIMIT (keyset paging: OFFSET would read every row before the page). Hashes are lowercase hex, which every
    // collation orders alike; reserved rows and tombstones are filtered in the server, the ages here. Built from the
    // hashes and a read of them by IN instead (PrimitiveStore's way), a page took 40 ms against 5 on PostgreSQL
    // (JdbcScanExperimentTest)
    @Override
    public ScanPage scan(@Nullable String after, int limit, Duration maxAge) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return run(Kind.READ, connection -> {
            List<Row> read = new ArrayList<>(limit + 1);
            Row control = null;
            for (Row row : readPage(connection, after, limit + 1)) {
                if (CONTROL_HASH.equals(row.hash())) {
                    control = row;
                } else {
                    read.add(row);
                }
            }
            String next = null;
            if (read.size() > limit) {
                read = read.subList(0, limit);
                next = read.get(limit - 1).hash();
            }
            // as read reports it: a value past either maximum age is no value of the page, nor the control row's
            List<Row> rows = read.stream().filter(row -> live(row, maxAge)).toList();
            return new ScanPage(rows, control == null || control.state() != State.VALUE || live(control, maxAge)
                    ? control : new Row(CONTROL_HASH, control.key(), null, State.EXPIRED, control.version(),
                    control.age()), next);
        });
    }

    // the statement of a page (scan): up to that many value rows after the cursor, and the control row
    @SuppressWarnings("java:S4449") // the value is a nullable array (byte @Nullable []), which Sonar does not read
    private List<Row> readPage(Connection connection, @Nullable String after, int rows) throws SQLException {
        String select = "SELECT id, k, v, state, version, write_time, %s, expire_time FROM %s WHERE discriminator = ? "
                .formatted(dialect.now, table);
        String sql = "(" + select + "AND id > ? AND state = 'VALUE' AND id NOT LIKE '#%' ORDER BY discriminator, id "
                + "LIMIT ?) UNION ALL (" + select + "AND id = ?)";
        List<Row> read = new ArrayList<>(rows + 1);
        try (PreparedStatement statement = prepare(connection, sql)) {
            statement.setBytes(1, discriminatorBytes);
            statement.setString(2, after == null ? "" : after);
            statement.setInt(3, rows);
            statement.setBytes(4, discriminatorBytes);
            statement.setString(5, CONTROL_HASH);
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    State state = state(resultSet.getString(4));
                    byte[] key = resultSet.getBytes(2);
                    read.add(new Row(resultSet.getString(1), key == null ? new byte[0] : key,
                            state == State.VALUE ? resultSet.getBytes(3) : null, state, resultSet.getLong(5),
                            age(resultSet, 6, 7), expiresAfter(resultSet, 6, 8)));
                }
            }
        }
        return read;
    }

    // a value younger than the maximum age and its own, as PrimitiveStore#read counts it
    private static boolean live(Row row, Duration maxAge) {
        Duration own = row.expiresAfter();
        return row.age().compareTo(maxAge) < 0 && (own == null || row.age().compareTo(own) < 0);
    }

    // the values counted in the server, nothing transferred, as a range of the index by write time: the server's time
    // and the control row's write time read first (one statement), the lower bound the later of it and the time less
    // the maximum age, computed here and clamped to the earliest DATETIME (a maximum age of centuries, the core's
    // "never", would leave its range), then counted from the bound. With the age as TIMESTAMPDIFF and the control row
    // as a subquery per row instead, nothing could use the index. Exact but for a write between the two statements
    @Override
    public long countValues(Duration maxAge) {
        return run(Kind.READ, connection -> {
            Times times = times(connection);
            Instant now = times.now();
            Instant bound = times.cutoff();
            Instant aged = now.minus(maxAge);
            if (aged.isAfter(bound)) {
                bound = aged;
            }
            try (PreparedStatement statement = prepare(connection, countSql())) {
                statement.setBytes(1, discriminatorBytes);
                statement.setObject(2, dialect.parameter(bound));
                statement.setObject(3, dialect.parameter(now));
                try (ResultSet resultSet = statement.executeQuery()) {
                    resultSet.next();
                    return resultSet.getLong(1);
                }
            }
        });
    }

    // the server's time now and the write time of the control row, at or before which rows are hidden (EARLIEST_TIME
    // without one), as bounds in an index's range for the statements after it. A control row written in between hides
    // rows they still count, expire or prune: each a value about to go anyway
    private record Times(Instant now, Instant cutoff) {
    }

    private Times times(Connection connection) throws SQLException {
        try (PreparedStatement statement = prepare(connection, ("SELECT %s, (SELECT write_time FROM %s WHERE "
                + "discriminator = ? AND id = ?)").formatted(dialect.now, table))) {
            statement.setBytes(1, discriminatorBytes);
            statement.setString(2, CONTROL_HASH);
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                return new Times(dialect.time(resultSet, 1),
                        resultSet.getObject(2) == null ? EARLIEST_TIME : dialect.time(resultSet, 2));
            }
        }
    }

    // the count of countValues: binds the discriminator, the lower bound and the time now. Package-private for the
    // experiment explaining its plan
    String countSql() {
        return ("SELECT COUNT(*) FROM %s WHERE discriminator = ? AND write_time > ? AND state = 'VALUE' "
                + "AND id NOT LIKE '#%%' AND (expire_time IS NULL OR expire_time > ?)").formatted(table);
    }

    @Override
    protected List<PrimitiveStore.Head> scanRows() {
        String sql = "SELECT id, state, version, write_time, %s, expire_time FROM %s WHERE discriminator = ?"
                .formatted(dialect.now, table);
        return run(Kind.READ, connection -> {
            try (PreparedStatement statement = prepare(connection, sql)) {
                statement.setBytes(1, discriminatorBytes);
                return heads(statement);
            }
        });
    }

    // read_only as the server answers it: MySQL and older MariaDB 0 or 1, newer MariaDB an enum (OFF, ON, NO_LOCK,
    // NO_LOCK_NO_ADMIN), all but OFF read-only
    private static boolean isReadOnly(@Nullable String readOnly) {
        return readOnly != null && !readOnly.equals("0") && !readOnly.equalsIgnoreCase("OFF");
    }

    // a scan answered by a read-only server: a replica, reached as a read/write-splitting proxy (ProxySQL, MaxScale)
    // or a load balancer sends plain SELECTs there. Its rows show late, stamped at the primary's time, so a change
    // lagging past the poll's overlap would be missed by every poll, and a copy kept stale until its expiry, silently
    // (measured: InternalScanLagExperimentTest; the heartbeat's beats lag alike and notice only a lag past its
    // interval). Failed instead, as a failover in progress fails: the cache is degraded, every read checked, and
    // warned of until the polls reach the primary (VISION.md, "Weighed and deferred")
    private void requireWritable(@Nullable String readOnly, String answering) {
        if (isReadOnly(readOnly)) {
            throw new StoreException("The scan of " + table + " reached a read-only server (server_id " + answering
                    + ", read_only " + readOnly + "), as a replica behind a read/write-splitting proxy is: changes "
                    + "would be missed; the caches' connections have to reach the primary", null, false, true);
        }
    }

    // the threshold from the database's own clock, so that no instance clock is compared with a stored time. With it
    // the server's identity: a scan answered by another server than the last (a failover, which with asynchronous
    // replication, MySQL's and MariaDB's default, may lose writes the caches learned of) fails once, which the core
    // takes as a gap (VISION.md, "MariaDB and MySQL", step 4): what caches hold is checked against the store, also
    // keys the new server has no row of, which no scan could report.
    // One statement per poll, as every cache polls on its own every second (ManyCachesExperiment: two statements per
    // poll were 87 % of an idle MariaDB's load with 200 caches): the window's start from the statement's own reading
    // of the clock (constant within a statement, unlike SYSDATE()), and the server's identity in a last row of its
    // own, so that a scan finding no change still reports it. That row is told by its NULL id (no row has one), not
    // by its position, which UNION ALL does not promise
    @Override
    protected List<PrimitiveStore.Head> scanRowsChangedWithin(Duration within) {
        return run(Kind.READ, connection -> {
            // by the announce time, set by every write and by an announcement (ANNOUNCE_TIME_COLUMN); the control row
            // whatever its times (ChangeScan: a backdated one is stamped before every window),
            // by its primary key in a second part rather than an OR, which would leave both indexes unused
            String select = "SELECT id, state, version, write_time, %s, expire_time, NULL FROM %s "
                    .formatted(dialect.now, table) + "WHERE discriminator = ? AND ";
            String from = "DATE_SUB(%s, INTERVAL ? MICROSECOND)".formatted(dialect.now);
            String sql = select + "announce_time > " + from + " UNION ALL " + select + "id = ? AND announce_time <= "
                    + from + " UNION ALL SELECT NULL, " + dialect.readOnly + ", NULL, NULL, NULL, NULL, "
                    + dialect.server;
            long micros = within.toNanos() / 1_000;
            List<PrimitiveStore.Head> heads = new ArrayList<>();
            String answering = null;
            String readOnly = null;
            try (PreparedStatement statement = prepare(connection, sql)) {
                statement.setBytes(1, discriminatorBytes);
                statement.setLong(2, micros);
                statement.setBytes(3, discriminatorBytes);
                statement.setString(4, Store.CONTROL_HASH);
                statement.setLong(5, micros);
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        String id = resultSet.getString(1);
                        if (id == null) {
                            answering = resultSet.getString(7);
                            readOnly = resultSet.getString(2);
                        } else {
                            heads.add(new PrimitiveStore.Head(id, state(resultSet.getString(2)),
                                    resultSet.getLong(3), age(resultSet, 4, 5), expiresAfter(resultSet, 4, 6)));
                        }
                    }
                }
            }
            if (answering == null) {
                throw new StoreException("The scan of " + table + " returned no server_id", null, false, true);
            }
            requireWritable(readOnly, answering);
            String before = server;
            server = answering;
            if (!before.equals(answering)) {
                throw new StoreException("Another server answers for " + table + " (server_id " + before + ", now "
                        + answering + "): changes may have been missed", null, false, true);
            }
            return heads;
        });
    }

    // the caches of one table polled together (ChangeScan#scanGroup): the same data source (by identity), table and
    // operation timeout, so that one statement on one connection, bounded alike, serves them all. Polled alone, every
    // cache cost one statement per second of its own (ManyCachesExperiment: about 0.4 to 0.5 ms of MariaDB's CPU per
    // idle scan, 11 % of a core at 200 caches; VISION.md, "One poll per table, not per cache")
    @Override
    public Object scanGroup() {
        return new ScanGroup(new Same(dataSource), table, timeout);
    }

    private record ScanGroup(Same dataSource, String table, Duration timeout) {
    }

    // an object compared by identity: a data source is the same pool only as the same object
    private record Same(Object object) {

        @Override
        @SuppressWarnings("ReferenceEquality") // the same pool only as the same object, whatever its equals
        public boolean equals(@Nullable Object other) {
            return other instanceof Same same && same.object == object;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(object);
        }
    }

    // the caches whose reserved rows one statement reads (Store#placement): those polled together
    @Override
    public Placement placement() {
        return new Placement(scanGroup(), discriminator);
    }

    // one reserved row of each cache, by the primary key. Polled, so no server is told: a scan compares its own
    @Override
    public ReservedRows readReserved(String hash, Collection<String> discriminators) {
        String sql = "SELECT discriminator, k, v, state, version, write_time, %s, expire_time FROM %s "
                .formatted(dialect.now, table) + "WHERE discriminator IN (" + String.join(", ",
                Collections.nCopies(discriminators.size(), "?")) + ") AND id = ?";
        return run(Kind.READ, connection -> {
            Map<String, Row> rows = new LinkedHashMap<>();
            try (PreparedStatement statement = prepare(connection, sql)) {
                statement.setString(bindDiscriminators(statement, 1, discriminators), hash);
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        State state = state(resultSet.getString(4));
                        byte[] key = resultSet.getBytes(2);
                        rows.put(new String(resultSet.getBytes(1), StandardCharsets.UTF_8), new Row(hash,
                                key == null ? new byte[0] : key, state == State.VALUE ? resultSet.getBytes(3) : null,
                                state, resultSet.getLong(5), age(resultSet, 6, 7), expiresAfter(resultSet, 6, 8)));
                    }
                }
            }
            return new ReservedRows(rows, null);
        });
    }

    // the scans of a group in one statement: scanRowsChangedWithin's with the group's discriminators in an IN list (the
    // (discriminator, announce_time) index serves one range per discriminator) and the widest window, each store's rows
    // then taken by its own window (and its control row whatever its times) and handed to every store of a
    // discriminator (several in one JVM: tests run instances of one cache in one). The server's identity once, checked
    // against every store's: another server answering fails the scan as a whole, a gap for every member, as for a
    // shared feed connection. A scan of another kind (a store wrapping one of these, its group passed on) is scanned on
    // its own, through itself, as ChangeScan says
    @Override
    public Map<ChangeScan, List<Change>> changedWithin(Map<ChangeScan, Duration> scans) {
        Object group = scanGroup();
        Map<JdbcStore, Long> members = new LinkedHashMap<>();
        Map<ChangeScan, List<Change>> changes = new LinkedHashMap<>();
        scans.forEach((scan, within) -> {
            if (scan instanceof JdbcStore member && group.equals(member.scanGroup())) {
                members.put(member, within.toNanos() / 1_000);
            } else {
                changes.put(scan, scan.changedWithin(within));
            }
        });
        if (members.isEmpty()) {
            return changes;
        }
        long widest = members.values().stream().mapToLong(Long::longValue).max().orElse(0);
        Set<String> discriminators = new LinkedHashSet<>();
        members.keySet().forEach(member -> discriminators.add(member.discriminator));
        GroupScan scanned = run(Kind.READ, connection -> groupScan(connection, discriminators, widest));
        answeredBy(scanned.server(), members.keySet());
        members.forEach((member, micros) -> {
            Duration within = Duration.ofNanos(micros * 1_000);
            List<PrimitiveStore.Head> own = scanned.heads().getOrDefault(member.discriminator, List.of()).stream()
                    .filter(found -> Store.CONTROL_HASH.equals(found.head().hash())
                            || found.announced().compareTo(within) < 0)
                    .map(Scanned::head).toList();
            changes.put(member, changes(own));
        });
        return changes;
    }

    // what a group's statement found: the rows by discriminator, and the server that answered
    private record GroupScan(Map<String, List<Scanned>> heads, String server) {
    }

    // a row a group's statement found, and how long ago it was announced (written, or announced since)
    private record Scanned(PrimitiveStore.Head head, Duration announced) {
    }

    // the group's one statement, from the widest window (microseconds)
    private GroupScan groupScan(Connection connection, Set<String> discriminators, long widest) throws SQLException {
        String in = String.join(", ", Collections.nCopies(discriminators.size(), "?"));
        String select = "SELECT discriminator, id, state, version, write_time, %s, expire_time, announce_time, NULL "
                .formatted(dialect.now) + "FROM " + table + " WHERE discriminator IN (" + in + ") AND ";
        String from = "DATE_SUB(%s, INTERVAL ? MICROSECOND)".formatted(dialect.now);
        String sql = select + "announce_time > " + from + " UNION ALL " + select + "id = ? AND announce_time <= "
                + from + " UNION ALL SELECT NULL, NULL, " + dialect.readOnly + ", NULL, NULL, NULL, NULL, NULL, "
                + dialect.server;
        Map<String, List<Scanned>> byDiscriminator = new HashMap<>();
        String answering = null;
        String readOnly = null;
        try (PreparedStatement statement = prepare(connection, sql)) {
            int index = bindDiscriminators(statement, 1, discriminators);
            statement.setLong(index++, widest);
            index = bindDiscriminators(statement, index, discriminators);
            statement.setString(index++, Store.CONTROL_HASH);
            statement.setLong(index, widest);
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    String id = resultSet.getString(2);
                    if (id == null) {
                        answering = resultSet.getString(9);
                        readOnly = resultSet.getString(3);
                    } else {
                        byDiscriminator.computeIfAbsent(new String(resultSet.getBytes(1), StandardCharsets.UTF_8), ignored -> new ArrayList<>())
                                .add(new Scanned(new PrimitiveStore.Head(id, state(resultSet.getString(3)),
                                        resultSet.getLong(4), age(resultSet, 5, 6), expiresAfter(resultSet, 5, 7)),
                                        age(resultSet, 8, 6)));
                    }
                }
            }
        }
        if (answering == null) {
            throw new StoreException("The scan of " + table + " returned no server_id", null, false, true);
        }
        requireWritable(readOnly, answering);
        return new GroupScan(byDiscriminator, answering);
    }

    // the values bound from the index on; returns the index after them
    // as the column holds them (see discriminatorBytes)
    private static int bindDiscriminators(PreparedStatement statement, int from, Collection<String> discriminators)
            throws SQLException {
        int index = from;
        for (String discriminator : discriminators) {
            statement.setBytes(index++, discriminator.getBytes(StandardCharsets.UTF_8));
        }
        return index;
    }

    // the values bound after the discriminator, from the second parameter on
    private static void bindAfterDiscriminator(PreparedStatement statement, Collection<String> values)
            throws SQLException {
        int index = 2;
        for (String value : values) {
            statement.setString(index++, value);
        }
    }

    // the server that answered a group's statement, now every member's: another than a member's last fails the call
    // as a whole, a gap for every member (scanRowsChangedWithin's rule, once for all)
    private void answeredBy(String answering, Collection<JdbcStore> members) {
        String before = null;
        for (JdbcStore member : members) {
            if (!member.server.equals(answering)) {
                before = member.server;
            }
            member.server = answering;
        }
        if (before != null) {
            throw new StoreException("Another server answers for " + table + " (server_id " + before + ", now "
                    + answering + "): changes may have been missed", null, false, true);
        }
    }

    private List<PrimitiveStore.Head> heads(PreparedStatement statement) throws SQLException {
        List<PrimitiveStore.Head> heads = new ArrayList<>();
        try (ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                heads.add(new PrimitiveStore.Head(resultSet.getString(1), state(resultSet.getString(2)),
                        resultSet.getLong(3), age(resultSet, 4, 5), expiresAfter(resultSet, 4, 6)));
            }
        }
        return heads;
    }

    // the age against the statement's one reading of the clock, the same for every row it returns
    private Duration age(ResultSet resultSet, int writeTime, int now) throws SQLException {
        // negative for a row written after that reading (a clock stepped back), as it is (Store#read)
        return Duration.between(dialect.time(resultSet, writeTime), dialect.time(resultSet, now));
    }

    // the row's own expiry, from its write time to its expiry time; null for a row without one
    private @Nullable Duration expiresAfter(ResultSet resultSet, int writeTime, int expireTime) throws SQLException {
        if (resultSet.getObject(expireTime) == null) {
            return null;
        }
        // at most Write.MAX_EXPIRY: a touch keeps a later expiry time than its write's, so that the difference may
        // exceed the largest maximum age a write takes (the fresh audit, 2026-12-23)
        Duration own = Duration.between(dialect.time(resultSet, writeTime), dialect.time(resultSet, expireTime));
        return own.compareTo(Write.MAX_EXPIRY) > 0 ? Write.MAX_EXPIRY : own;
    }

    // the value's own expiry time (Write#expiresAfter): the statement's time plus its own maximum age, bound in
    // microseconds; NULL without one (DATE_ADD of NULL)
    private String expiryTime() {
        return "DATE_ADD(%s, INTERVAL ? MICROSECOND)".formatted(dialect.now);
    }

    private static void bindMicros(PreparedStatement statement, int index, @Nullable Duration duration)
            throws SQLException {
        if (duration == null) {
            statement.setNull(index, Types.BIGINT);
        } else {
            statement.setLong(index, duration.toNanos() / 1_000);
        }
    }

    // writes: each statement conditional by itself, committed as it runs (run); whether a conditional one applied is
    // its update count

    @Override
    public WriteResult write(Collection<Write> writes) {
        try {
            return writeAll(writes);
        } catch (StoreException e) {
            throw tooLarge(writes, e);
        }
    }

    // A value larger than the server takes (max_allowed_packet) is a refusal of that value, but the drivers do not say
    // so: MariaDB Connector/J sends it, the server drops the connection, and that is all the driver reports on newer
    // servers; MySQL Connector/J does not send it, with an exception carrying no code. So after a failure, and only
    // where the largest row may be beyond the limit, the server is asked for it. Not after a timeout (unknown, not
    // retryable) nor without a connection (retryable and not unknown, or a pool's vain wait): asking would wait as long
    // again. The outcome stays as classified, as the connection may have broken for another reason
    private StoreException tooLarge(Collection<Write> writes, StoreException failure) {
        long largest = writes.stream().mapToLong(write -> (long) length(write.key()) + length(write.value()))
                .max().orElse(0);
        if (largest < LARGE_ROW_BYTES || failure.isRefusal() || failure.isRetryable() != failure.isOutcomeUnknown()
                || (!failure.isOutcomeUnknown() && failure.getCause() instanceof SQLTransientConnectionException)) {
            return failure;
        }
        long limit;
        try {
            limit = run(Kind.READ, connection -> {
                try (PreparedStatement statement = prepare(connection, "SELECT @@GLOBAL.max_allowed_packet");
                     ResultSet resultSet = statement.executeQuery()) {
                    resultSet.next();
                    return resultSet.getLong(1);
                }
            });
        } catch (StoreException ignored) {
            return failure; // the server does not answer: the failure as it came
        }
        // twice the bytes: text may be sent escaped
        return 2 * largest <= limit ? failure : StoreException.refusal("Writing a row of " + largest + " bytes to "
                + table + " failed, probably as larger than the server's max_allowed_packet (" + limit + " bytes): "
                + failure.getMessage(), failure, failure.isOutcomeUnknown(), false);
    }

    // a batch of advancing writes (putAll, invalidateAll of keys) in one transaction per chunk, two statements
    // whatever its size, instead of a primitive per key, each committed (and flushed to disk) by itself: a putAll of
    // 100 took 50 ms on MariaDB 13 and 88 ms on MySQL 26 that way, against 1.5 ms on PostgreSQL (the Linux baseline,
    // VISION.md "Performance: the baseline on Linux"). A single write keeps the primitive, one statement; a batch with
    // conditional writes too, which have no multi-row form here. A chunk failing after earlier ones committed has its
    // outcome unknown, as PrimitiveStore's loop
    private WriteResult writeAll(Collection<Write> writes) {
        if (writes.size() < 2 || !writes.stream().allMatch(Write::isAdvance)) {
            return super.write(writes);
        }
        // in the order of their hashes, as the primitives' loop, so that concurrent batches lock rows in one order
        List<Write> ordered = new ArrayList<>(writes);
        ordered.sort(Comparator.comparing(Write::hash));
        Map<String, Long> assigned = new LinkedHashMap<>();
        int from = 0;
        while (from < ordered.size()) {
            List<Write> chunk = ordered.subList(from, chunkEnd(ordered, from));
            try {
                assigned.putAll(advanceChunk(chunk));
            } catch (StoreException e) {
                throw from == 0 ? e : e.afterPartlyApplied();
            }
            from += chunk.size();
        }
        return new WriteResult(Set.of(), assigned);
    }

    // a chunk of up to CHUNK rows and BATCH_BYTES of keys and values, at least one row: a statement stays well below
    // max_allowed_packet (4 MB on MySQL 5.7, the smallest default)
    private static int chunkEnd(List<Write> writes, int from) {
        int end = from;
        long bytes = 0;
        while (end < writes.size() && end - from < CHUNK) {
            Write write = writes.get(end);
            bytes += length(write.key()) + length(write.value());
            if (bytes > BATCH_BYTES && end > from) {
                break;
            }
            end++;
        }
        return end;
    }

    private static int length(byte @Nullable [] bytes) {
        return bytes == null ? 0 : bytes.length;
    }

    // one chunk in its transaction (run, Kind.BATCH): one upsert assigning each row its version, the larger of the
    // stored one plus one and the proposal, as a single write does (assignRow), then the versions read back: the
    // upsert locks every row it wrote until the commit, so each is read at the version the store gave it. Never
    // refused. A batch cannot return them through LAST_INSERT_ID (one value per statement), hence the read. Within the
    // transaction the read comes after the upsert, its snapshot showing its own changes (a consistent read before it
    // would fix the snapshot, and MariaDB with innodb_snapshot_isolation fail the upsert on rows another batch
    // committed since: 1020, "Record has changed since last read")
    private Map<String, Long> advanceChunk(List<Write> chunk) {
        Map<String, Long> versions = run(Kind.BATCH, connection -> {
            upsert(connection, chunk);
            return versions(connection, chunk);
        });
        Map<String, Long> assigned = new LinkedHashMap<>();
        for (Write write : chunk) {
            Long version = versions.get(write.hash());
            if (version == null) {
                // never expected, as the upsert holds the row's lock until the commit: a driver or server answering
                // otherwise than it should. Written, its version unknown
                throw new StoreException("A row written to " + table + " was not found right after", null, true,
                        false);
            }
            if (version != write.version()) {
                assigned.put(write.hash(), version);
            }
        }
        return assigned;
    }

    private Map<String, Long> versions(Connection connection, List<Write> writes) throws SQLException {
        Map<String, Long> versions = new HashMap<>();
        select(connection, writes, resultSet ->
                versions.put(resultSet.getString(1), resultSet.getLong(2)));
        return versions;
    }

    private interface RowReader {
        void read(ResultSet resultSet) throws SQLException;
    }

    // the id and the version of each write's row there is
    private void select(Connection connection, List<Write> writes, RowReader reader) throws SQLException {
        String sql = "SELECT id, %s FROM %s WHERE discriminator = ? AND id IN (%s)".formatted(VERSION_COLUMN, table,
                String.join(", ", Collections.nCopies(writes.size(), "?")));
        try (PreparedStatement statement = prepare(connection, sql)) {
            statement.setBytes(1, discriminatorBytes);
            for (int i = 0; i < writes.size(); i++) {
                statement.setString(i + 2, writes.get(i).hash());
            }
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    reader.read(resultSet);
                }
            }
        }
    }

    // the rows as assignRow writes them, the write time the statement's one reading of the clock
    private void upsert(Connection connection, List<Write> writes) throws SQLException {
        String row = ROW.formatted(dialect.now, expiryTime(), dialect.now);
        String sql = INSERT.formatted(table) + String.join(", ", Collections.nCopies(writes.size(), row))
                + onDuplicateKeyUpdate(proposed(WRITE_TIME_COLUMN),
                "GREATEST(%s.%s + 1, %s)".formatted(table, VERSION_COLUMN, proposed(VERSION_COLUMN)));
        try (PreparedStatement statement = prepare(connection, sql)) {
            int next = 1;
            for (Write write : writes) {
                statement.setBytes(next, discriminatorBytes);
                statement.setString(next + 1, write.hash());
                bind(statement, next + 2, write.key(), write.value(),
                        write.isTombstone() ? State.TOMBSTONE : State.VALUE);
                statement.setLong(next + 5, write.version());
                bindMicros(statement, next + 6, write.expiresAfter());
                next += 7;
            }
            statement.executeUpdate();
        }
    }

    // one upsert, the store assigning the version: the larger of the stored one plus one and the proposal (the
    // proposal for a new row), returned in the same round trip through LAST_INSERT_ID(expression), which the server
    // reports with the statement's answer and the drivers as its generated key (measured 2026-12-12 on MariaDB 10.2 and
    // 13 and MySQL 5.7 and 9, through both drivers). Never refused, so another instance's clock running ahead costs no
    // refusal, read and write again, and a new key one statement instead of an UPDATE finding nothing and an INSERT
    // (VISION.md, "Versions applied as well as each store can"). ON DUPLICATE KEY UPDATE assigns left to right, so the
    // version goes last
    @Override
    protected OptionalLong assignRow(String hash, byte @Nullable [] key, byte @Nullable [] value, State state,
                                     long version, @Nullable Duration expiresAfter) {
        return OptionalLong.of(assign(hash, key, value, state, version, null, expiresAfter));
    }

    // backdated: the last microsecond (DATETIME(6)) before the given time, never earlier than the row's write time
    @Override
    protected OptionalLong assignControl(byte[] key, byte[] value, long version, Instant before) {
        return OptionalLong.of(assign(Store.CONTROL_HASH, key, value, State.VALUE, version,
                before.minusNanos(1).truncatedTo(ChronoUnit.MICROS), null));
    }

    // the write time the server's clock, or the given one (and the row's if later)
    private long assign(String hash, byte @Nullable [] key, byte @Nullable [] value, State state, long version,
                        @Nullable Instant writeTime, @Nullable Duration expiresAfter) {
        String row = "(?, ?, ?, ?, ?, LAST_INSERT_ID(?), %s, %s, %s)".formatted(writeTime == null ? dialect.now : "?",
                expiryTime(), dialect.now);
        String sql = boundedInsert + row + guardedUpdate(writeTime == null
                        ? proposed(WRITE_TIME_COLUMN)
                        : "GREATEST(%s.%s, %s)".formatted(table, WRITE_TIME_COLUMN, proposed(WRITE_TIME_COLUMN)),
                "LAST_INSERT_ID(GREATEST(%s.%s + 1, %s))".formatted(table, VERSION_COLUMN, proposed(VERSION_COLUMN)));
        return run(Kind.WRITE, connection -> {
            try (PreparedStatement statement = prepare(connection, sql, true)) {
                statement.setBytes(1, discriminatorBytes);
                statement.setString(2, hash);
                bind(statement, 3, key, value, state);
                statement.setLong(6, version);
                int next = 7;
                if (writeTime != null) {
                    statement.setObject(next++, dialect.parameter(writeTime));
                }
                bindMicros(statement, next, expiresAfter);
                statement.executeUpdate();
                try (ResultSet generated = statement.getGeneratedKeys()) {
                    if (!generated.next() || generated.getLong(1) <= 0) {
                        throw new StoreException("Writing to " + table + " returned no version", null, true, false);
                    }
                    return generated.getLong(1);
                }
            }
        });
    }

    // the update of an upsert (assignRow, the batch's upsert) to the proposed row, its write time and version given.
    // ON DUPLICATE KEY UPDATE assigns left to right, each assignment seeing the ones before it: version goes last, so
    // that it compares with the stored version. A null key keeps the row's key (a tombstone)
    private String onDuplicateKeyUpdate(String writeTime, String version) {
        return (rowAlias ? " AS " + rowAliasName() : "") + (" ON DUPLICATE KEY UPDATE k = COALESCE(%1$s, %2$s.k), "
                + "v = %3$s, state = %4$s, write_time = %5$s, expire_time = %6$s, announce_time = %7$s, version = %8$s")
                .formatted(proposed("k"), table, proposed("v"), proposed(STATE_COLUMN), writeTime, proposed(EXPIRE_TIME_COLUMN),
                        proposed(ANNOUNCE_TIME_COLUMN), version);
    }

    // the update of a single upsert (assign), refused as a whole where the statement ran too long by the time it reached
    // the row (fresh): decided once, by its first assignment, the announce time, as SYSDATE() is read anew in every
    // expression, and separate tests could part at the limit and leave half a row. The rest apply where that one did,
    // the new announce time being the statement's own reading of the clock, which no earlier write of the row has (one
    // in the very same microsecond aside, which then applies the write as before). Refused, the version stays and
    // LAST_INSERT_ID is 0, so a caller still waiting gets no version, which fails the write (never expected: the
    // client gives up half a timeout before)
    private String guardedUpdate(String writeTime, String version) {
        String guard = fresh;
        if (guard == null) {
            return onDuplicateKeyUpdate(writeTime, version);
        }
        String applied = "%s.%s = %s".formatted(table, ANNOUNCE_TIME_COLUMN, proposed(ANNOUNCE_TIME_COLUMN));
        return (rowAlias ? " AS " + rowAliasName() : "") + (" ON DUPLICATE KEY UPDATE "
                + "announce_time = IF(%1$s, %2$s, %3$s.announce_time), "
                + "k = IF(%4$s, COALESCE(%5$s, %3$s.k), %3$s.k), v = IF(%4$s, %6$s, %3$s.v), "
                + "state = IF(%4$s, %7$s, %3$s.state), write_time = IF(%4$s, %8$s, %3$s.write_time), "
                + "expire_time = IF(%4$s, %9$s, %3$s.expire_time), "
                + "version = IF(%4$s, %10$s, LAST_INSERT_ID(0) + %3$s.version)")
                .formatted(guard, proposed(ANNOUNCE_TIME_COLUMN), table, applied, proposed("k"), proposed("v"),
                        proposed(STATE_COLUMN), writeTime, proposed(EXPIRE_TIME_COLUMN), version);
    }

    // a column of the row an upsert proposes: by the row alias where the server takes one, else by VALUES(column)
    // (Dialect#rowAlias), so that no server runs a deprecated form
    private String proposed(String column) {
        return rowAlias ? rowAliasName() + "." + column : "VALUES(" + column + ")";
    }

    private String rowAliasName() {
        return table + "_new";
    }

    // a row there already (1062, 1586), by the code: another constraint of the table (one the user added) has the same
    // SQLState class and exception class, and taken for a duplicate, an insert it refuses was answered as "the row is
    // there" and any other write tried again (JdbcDriverErrorTest, 2026-12-25)
    private static boolean isDuplicate(SQLException e) {
        return e.getErrorCode() == 1062 || e.getErrorCode() == 1586;
    }

    @Override
    protected boolean replaceRow(String hash, long expected, long version, byte @Nullable [] key,
                                 byte @Nullable [] value, State state, @Nullable Duration expiresAfter) {
        return replace(hash, expected, version, key, value, state, expiresAfter);
    }

    private boolean replace(String hash, long expected, long version, byte @Nullable [] key, byte @Nullable [] value,
                            State state, @Nullable Duration expiresAfter) {
        String sql = ("UPDATE %1$s SET k = COALESCE(?, k), v = ?, state = ?, version = ?, write_time = %2$s, "
                + "expire_time = %3$s, announce_time = %2$s WHERE discriminator = ? AND id = ? AND version = ?%4$s")
                .formatted(table, dialect.now, expiryTime(), freshOnly());
        return run(Kind.WRITE, connection -> {
            try (PreparedStatement statement = prepare(connection, sql)) {
                bind(statement, 1, key, value, state);
                statement.setLong(4, version);
                bindMicros(statement, 5, expiresAfter);
                statement.setBytes(6, discriminatorBytes);
                statement.setString(7, hash);
                statement.setLong(8, expected);
                return statement.executeUpdate() > 0;
            }
        });
    }

    // a plain INSERT: the primary key refuses a second row of the id, which is the answer
    @Override
    protected boolean insertRow(String hash, long version, byte @Nullable [] key, byte @Nullable [] value,
                                State state, @Nullable Duration expiresAfter) {
        String sql = boundedInsert + ROW.formatted(dialect.now, expiryTime(), dialect.now);
        try {
            return run(Kind.INSERT, connection -> {
                try (PreparedStatement statement = prepare(connection, sql)) {
                    statement.setBytes(1, discriminatorBytes);
                    statement.setString(2, hash);
                    bind(statement, 3, key, value, state);
                    statement.setLong(6, version);
                    bindMicros(statement, 7, expiresAfter);
                    return statement.executeUpdate() > 0;
                }
            });
        } catch (Duplicate e) {
            return false;
        }
    }

    // the rows announced again for the polls (ChangeScan#announce): their announce time set to the statement's one
    // reading of the clock, nothing else, in one statement per chunk; a missing row matches nothing
    @Override
    @SuppressWarnings("java:S6909") // each chunk prepares a statement of its own, the discriminator set on each
    public void announce(Collection<String> hashes) {
        List<String> all = new ArrayList<>(hashes);
        for (int from = 0; from < all.size(); from += CHUNK) {
            List<String> chunk = all.subList(from, Math.min(all.size(), from + CHUNK));
            String sql = "UPDATE %s SET announce_time = %s WHERE discriminator = ? AND id IN (%s)%s".formatted(table,
                    dialect.now, String.join(", ", Collections.nCopies(chunk.size(), "?")), freshOnly());
            run(Kind.WRITE, connection -> {
                try (PreparedStatement statement = prepare(connection, sql)) {
                    statement.setBytes(1, discriminatorBytes);
                    bindAfterDiscriminator(statement, chunk);
                    return statement.executeUpdate();
                }
            });
        }
    }

    // a single statement's condition that it has not run too long by the time it reaches a row (fresh), or none
    private String freshOnly() {
        return fresh == null ? "" : " AND " + fresh;
    }

    @Override
    protected void announceRow(String hash) {
        announce(List.of(hash));
    }

    // the silent renewal (Store#touch) in one UPDATE per chunk: each row's duration and version picked by CASE on its
    // id, the expiry time moved to the later of its own and now plus the duration (GREATEST of NULL stays NULL: a row
    // without one keeps none), only where the version still matches and the row holds a value not past its expiry
    // time. The write time stays, and the announce time, so polling does not see it. The count is of matched rows, as
    // both drivers report by default (useAffectedRows off), so a row whose time was later already counts too
    @Override
    @SuppressWarnings("java:S6909") // each chunk prepares a statement of its own, the discriminator set on each
    public int touch(Collection<Touch> touches) {
        List<Touch> all = new ArrayList<>(touches);
        int applied = 0;
        for (int from = 0; from < all.size(); from += CHUNK) {
            List<Touch> chunk = all.subList(from, Math.min(all.size(), from + CHUNK));
            String cases = String.join(" ", Collections.nCopies(chunk.size(), "WHEN ? THEN ?"));
            String sql = ("UPDATE %1$s SET expire_time = GREATEST(expire_time, DATE_ADD(%2$s, "
                    + "INTERVAL CASE id %3$s END MICROSECOND)) WHERE discriminator = ? AND id IN (%4$s) AND version = CASE id %3$s END "
                    + "AND state = 'VALUE' AND (expire_time IS NULL OR expire_time > %2$s)")
                    .formatted(table, dialect.now, cases, String.join(", ", Collections.nCopies(chunk.size(), "?")));
            applied += run(Kind.WRITE, connection -> {
                try (PreparedStatement statement = prepare(connection, sql)) {
                    int next = 1;
                    for (Touch touch : chunk) {
                        statement.setString(next++, touch.hash());
                        statement.setLong(next++, touch.expiresAfter().toNanos() / 1_000);
                    }
                    statement.setBytes(next++, discriminatorBytes);
                    for (Touch touch : chunk) {
                        statement.setString(next++, touch.hash());
                    }
                    for (Touch touch : chunk) {
                        statement.setString(next++, touch.hash());
                        statement.setLong(next++, touch.version());
                    }
                    return statement.executeUpdate();
                }
            });
        }
        return applied;
    }

    @Override
    protected boolean touchRow(String hash, long version, Duration expiresAfter) {
        return touch(List.of(new Touch(hash, version, expiresAfter))) > 0;
    }

    // maintenance: the rows due found by a range of an index (ddl), up to the limit, so that a run with nothing to do
    // reads next to nothing, whatever the cache's size (PrimitiveStore's would read every row of it into the instance,
    // up to three times a run); then each changed by its primitive, on the version found, so that a row written
    // meanwhile, or handled by another instance's run, is left alone. Neither reserved rows nor, for expiry and size,
    // rows the control row hides

    // a row due: its id and the version it was found at
    private record Due(String id, long version) {
    }

    // binds what a statement needs after the discriminator, from the second parameter on
    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    // the rows of the cache under a condition, at most the limit, in the given order (none: as the index has them)
    private List<Due> due(Connection connection, String condition, String order, int limit, Binder binder)
            throws SQLException {
        String sql = "SELECT id, version FROM " + table + " WHERE discriminator = ? AND " + NOT_RESERVED + " AND "
                + condition + order + " LIMIT " + limit;
        try (PreparedStatement statement = prepare(connection, sql)) {
            statement.setBytes(1, discriminatorBytes);
            binder.bind(statement);
            List<Due> rows = new ArrayList<>();
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    rows.add(new Due(resultSet.getString(1), resultSet.getLong(2)));
                }
            }
            return rows;
        }
    }

    // each row changed by a statement of its own; a failure after others changed reports the outcome unknown, as in
    // PrimitiveStore
    private static int change(List<Due> rows, Predicate<Due> change) {
        int changed = 0;
        try {
            for (Due row : rows) {
                if (change.test(row)) {
                    changed++;
                }
            }
        } catch (StoreException e) {
            throw changed == 0 ? e : e.afterPartlyApplied();
        }
        return changed;
    }

    // the rows past their own expiry time, the earliest first, then, within what is left of the limit, those at least
    // as old as the maximum age. A row past both is found twice, the second change refused by its version. Rows of a
    // version not below the given one are left for a later run
    @Override
    public int expire(Duration maxAge, long version, int limit) {
        List<Due> rows = run(Kind.READ, connection -> {
            Times times = times(connection);
            List<Due> own = due(connection, "expire_time <= ? AND state = 'VALUE' AND write_time > ? AND version < ?",
                    " ORDER BY expire_time", limit, statement -> {
                        statement.setObject(2, dialect.parameter(times.now()));
                        statement.setObject(3, dialect.parameter(times.cutoff()));
                        statement.setLong(4, version);
                    });
            if (own.size() < limit) {
                own.addAll(due(connection, "state = 'VALUE' AND write_time > ? AND write_time <= ? AND version < ?",
                        " ORDER BY write_time", limit - own.size(), statement -> {
                            statement.setObject(2, dialect.parameter(times.cutoff()));
                            statement.setObject(3, dialect.parameter(times.now().minus(maxAge)));
                            statement.setLong(4, version);
                        }));
            }
            return own;
        });
        return change(rows, row -> replace(row.id(), row.version(), version, null, null, State.EXPIRED, null));
    }

    // keeps the newest maxSize values (ties by id, the highest kept: the index read backwards); the rows beyond that
    // rank are the same for every instance pruning at once; of those, the ones younger than the minimum age stay. The
    // boundary (the newest row beyond the rank) by reading the index as far as the rank, then the oldest up to it
    @Override
    public int pruneToSize(long maxSize, Duration minAge, int limit) {
        List<Due> rows = run(Kind.READ, connection -> {
            Times times = times(connection);
            String sql = "SELECT write_time, id FROM " + table + " WHERE discriminator = ? AND state = 'VALUE' AND "
                    + "write_time > ? AND " + NOT_RESERVED + " ORDER BY write_time DESC, id DESC LIMIT 1 OFFSET "
                    + maxSize;
            Object boundary;
            String boundaryId;
            try (PreparedStatement statement = prepare(connection, sql)) {
                statement.setBytes(1, discriminatorBytes);
                statement.setObject(2, dialect.parameter(times.cutoff()));
                try (ResultSet resultSet = statement.executeQuery()) {
                    if (!resultSet.next()) {
                        return List.of();
                    }
                    boundary = dialect.parameter(dialect.time(resultSet, 1));
                    boundaryId = resultSet.getString(2);
                }
            }
            return due(connection, "state = 'VALUE' AND write_time > ? AND write_time <= ? AND write_time <= ? "
                    + "AND (write_time < ? OR id <= ?)", " ORDER BY write_time, id", limit, statement -> {
                        statement.setObject(2, dialect.parameter(times.cutoff()));
                        statement.setObject(3, boundary);
                        statement.setObject(4, dialect.parameter(times.now().minus(minAge)));
                        statement.setObject(5, boundary);
                        statement.setString(6, boundaryId);
                    });
        });
        return change(rows, row -> delete(row.id(), row.version()));
    }

    // the rows the control row hides, of every state and without a grace period (they count as missing already), then,
    // within what is left of the limit, tombstones and expired rows at least as old as the retention. The states named
    // in both, so that each is a range of the index per state. The second leaves out what the first found
    @Override
    public int pruneTombstones(Duration retention, int limit) {
        List<Due> rows = run(Kind.READ, connection -> {
            Times times = times(connection);
            List<Due> doomed = due(connection, "state IN ('VALUE', 'TOMBSTONE', 'EXPIRED') AND write_time <= ?", "",
                    limit, statement -> statement.setObject(2, dialect.parameter(times.cutoff())));
            if (doomed.size() < limit) {
                doomed.addAll(due(connection, "state IN ('TOMBSTONE', 'EXPIRED') AND write_time > ? "
                        + "AND write_time <= ?", "", limit - doomed.size(), statement -> {
                            statement.setObject(2, dialect.parameter(times.cutoff()));
                            statement.setObject(3, dialect.parameter(times.now().minus(retention)));
                        }));
            }
            return doomed;
        });
        return change(rows, row -> delete(row.id(), row.version()));
    }

    @Override
    protected boolean deleteRow(String hash, long version) {
        return delete(hash, version);
    }

    private boolean delete(String hash, long version) {
        return run(Kind.WRITE, connection -> {
            try (PreparedStatement statement = prepare(connection,
                    "DELETE FROM %s WHERE discriminator = ? AND id = ? AND version = ?".formatted(table))) {
                statement.setBytes(1, discriminatorBytes);
                statement.setString(2, hash);
                statement.setLong(3, version);
                return statement.executeUpdate() == 1;
            }
        });
    }

    @Override
    public void close() {
        // the data source is the user's
    }

    // helpers

    private static void bind(PreparedStatement statement, int index, byte @Nullable [] key, byte @Nullable [] value,
                             State state) throws SQLException {
        statement.setBytes(index, key);
        statement.setBytes(index + 1, value);
        statement.setString(index + 2, state.name());
    }

    private PreparedStatement prepare(Connection connection, String sql) throws SQLException {
        return prepare(connection, sql, false);
    }

    // returnsKeys: whether the statement's generated keys are read (LAST_INSERT_ID, assign)
    private PreparedStatement prepare(Connection connection, String sql, boolean returnsKeys) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(sql,
                returnsKeys ? Statement.RETURN_GENERATED_KEYS : Statement.NO_GENERATED_KEYS);
        try {
            statement.setQueryTimeout(timeoutSeconds);
            return statement;
        } catch (SQLException | RuntimeException e) {
            // the caller only closes what it received
            try {
                statement.close();
            } catch (SQLException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    // BATCH: a write of several statements in one transaction (write)
    private enum Kind {
        READ, WRITE, INSERT, BATCH
    }

    @FunctionalInterface
    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    // an insert finding the id taken
    private static final class Duplicate extends RuntimeException {
        @Serial
        private static final long serialVersionUID = 1L;

        Duplicate() {
            super(null, null, false, false);
        }
    }

    // one connection per primitive; failures classified for the core (VISION.md, "Write retries"). The connection
    // goes back as it came: a data source that does not reset its connections would otherwise hand
    // the next caller one in a transaction never ended, whose reads may see an old snapshot. A read on a connection
    // that came without auto-commit ends its transaction too, for the same reason
    private <T> T run(Kind kind, Work<T> work) {
        Connection connection;
        try {
            connection = dataSource.getConnection();
        } catch (SQLException e) {
            // a pool that found none (HikariCP's "Connection is not available") waited its whole timeout already:
            // waiting again only multiplies that
            throw new StoreException("Connecting to " + table + " failed: " + e.getMessage(), e, false,
                    !(e instanceof SQLTransientConnectionException));
        }
        try (connection) {
            return bounded(connection, kind, work);
        } catch (SQLException e) {
            throw classified(kind, e);
        } catch (StoreException | Duplicate e) {
            throw e;
        } catch (RuntimeException e) {
            // a driver failing unexpectedly: a store failure, not one of the caller's own, whatever became of a write
            throw new StoreException(accessing() + " failed: " + e, e, kind != Kind.READ, false);
        }
    }

    // the work under the timeout; a failure classified while the connection is still at hand, before it goes back to
    // the data source
    private <T> T bounded(Connection connection, Kind kind, Work<T> work) throws SQLException {
        int previousTimeout = bound(connection, timeout);
        long start = System.nanoTime();
        try {
            return run(connection, kind, work);
        } catch (SQLException e) {
            throw classified(kind, e, connection, System.nanoTime() - start);
        } finally {
            unbound(connection, previousTimeout);
        }
    }

    private static <T> T run(Connection connection, Kind kind, Work<T> work) throws SQLException {
        boolean autoCommit = connection.getAutoCommit();
        if (kind == Kind.READ) {
            try {
                return work.run(connection);
            } finally {
                if (!autoCommit) {
                    rollbackQuietly(connection);
                }
            }
        }
        // a write needs no transaction of its own: each of its statements is conditional by itself (a version, a
        // primary key), and on MariaDB and MySQL a statement that fails (an insert finding the row there) leaves the
        // session usable for the next, unlike PostgreSQL's aborted transaction. In auto-commit, each commits as it
        // runs: one round trip per statement, instead of two more to switch auto-commit off and on and one to
        // commit (measured: a put 874 µs on MariaDB 13 before, VISION.md "MariaDB and MySQL", step 6)
        if (autoCommit && kind != Kind.BATCH) {
            return work.run(connection);
        }
        // a batch needs its transaction: its statements decide together (write). Two round trips more to switch
        // auto-commit off and on, one per chunk, not per row; the connection goes back in auto-commit as it came
        if (autoCommit) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                rollbackQuietly(connection);
                throw e;
            } finally {
                autoCommitQuietly(connection);
            }
        }
        // a connection that came within a transaction: the write in it, ended, as before
        try {
            T result = work.run(connection);
            connection.commit();
            return result;
        } catch (SQLException | RuntimeException e) {
            rollbackQuietly(connection);
            throw e;
        }
    }

    // the timeout in whole seconds, rounded up, for the query timeout of a statement (at least one: zero means none)
    private static int seconds(Duration timeout) {
        return (int) Math.max(1, Math.min(Integer.MAX_VALUE, (timeout.toMillis() + 999) / 1_000));
    }

    // bounds every wait of the connection for the database by the timeout, where the driver supports it. The query
    // timeout of each statement alone does not do that: drivers enforce it by sending the database a cancel, which a
    // network that silently stopped carrying never delivers, so the statement would wait for good (and with it the
    // caller). The network timeout fires first (the query timeout is rounded up to whole seconds) and breaks the
    // connection, which the data source discards. Returns the bound to restore, or -1 where the driver has none and
    // the query timeout must do
    static int bound(Connection connection, Duration timeout) throws SQLException {
        try {
            int previous = connection.getNetworkTimeout();
            connection.setNetworkTimeout(Runnable::run,
                    (int) Math.max(1, Math.min(Integer.MAX_VALUE, timeout.toMillis())));
            return previous;
        } catch (SQLFeatureNotSupportedException e) {
            return -1;
        }
    }

    // restores the bound of a connection going back to its pool; a connection broken meanwhile is discarded anyway
    static void unbound(Connection connection, int previous) {
        if (previous < 0) {
            return;
        }
        try {
            connection.setNetworkTimeout(Runnable::run, previous);
        } catch (SQLException ignored) {
            // the connection is broken
        }
    }

    private static void rollbackQuietly(Connection connection) {
        try {
            connection.rollback();
        } catch (SQLException ignored) {
            // the connection is broken: the write did not commit, or its outcome is unknown, as classified
        }
    }

    // back in auto-commit after a batch; failing only on a broken connection, which the data source discards, and
    // the batch's own outcome (committed, or the failure as classified) stands
    private static void autoCommitQuietly(Connection connection) {
        try {
            connection.setAutoCommit(true);
        } catch (SQLException ignored) {
            // the connection is broken
        }
    }

    private static State state(String name) {
        try {
            return State.valueOf(name);
        } catch (RuntimeException e) {
            // written by hand or by another program: this row alone
            throw StoreException.refusal("A row has an unknown state: " + name, e, false, false);
        }
    }

    // how a failure message names the table
    private String accessing() {
        return "Accessing " + table;
    }

    private RuntimeException classified(Kind kind, SQLException e) {
        return classified(kind, e, false, false);
    }

    // a failure the exception does not explain is judged by what it left behind, the same for every driver: one
    // after waiting the whole timeout is a timeout, and one that left the connection unusable is a connection lost.
    // MySQL Connector/J 8 and 9 report both as "No operations allowed after statement closed." (SQLState S1009, the
    // statement closed under the call by the driver's own timeout or by the broken connection), which taken as a
    // plain failure would make a write that may have landed certainly not applied. Asked only then: the check of
    // the connection may cost a round trip, which a failure explained by the exception does not need
    private RuntimeException classified(Kind kind, SQLException e, Connection connection, long elapsedNanos) {
        if (isDuplicate(e) || rejected(e) || timedOut(e) || connectionLost(e)) {
            return classified(kind, e, false, false);
        }
        boolean waitedOut = elapsedNanos >= timeout.toNanos();
        return classified(kind, e, waitedOut, !waitedOut && broken(connection));
    }

    private static boolean broken(Connection connection) {
        try {
            return !connection.isValid(1);
        } catch (SQLException ignored) {
            return true;
        }
    }

    private RuntimeException classified(Kind kind, SQLException e, boolean waitedOut, boolean broken) {
        boolean write = kind != Kind.READ;
        if (isDuplicate(e)) {
            // a row inserted meanwhile: for an insert the answer, for an upsert a race lost, rolled back
            return kind == Kind.INSERT ? new Duplicate() : StoreException.refusal("Writing to " + table
                    + " was rejected (a row inserted meanwhile): " + e.getMessage(), e, false, true);
        }
        if (rejected(e)) {
            return notApplied(accessing() + " was rejected: " + e.getMessage(), e, !readOnly(e), true);
        }
        if (e.getErrorCode() == PACKET_TOO_LARGE) {
            // refused before it ran, the connection closed with it
            return StoreException.refusal(accessing() + " was refused: " + e.getMessage(), e, false, false);
        }
        if (waitedOut || timedOut(e)) {
            // no answer within the timeout, by the query timeout or the network timeout (which also breaks the
            // connection, so it comes as a connection lost): another attempt would most likely wait as long again
            return new StoreException(accessing() + " got no answer within " + timeout.toMillis() + " ms"
                    + (write ? ", the outcome unknown" : "") + ": " + e.getMessage(), e, write, false);
        }
        if (broken || connectionLost(e)) {
            return new StoreException(accessing() + " lost its connection" + (write
                    ? ", the outcome unknown" : "") + ": " + e.getMessage(), e, write, true);
        }
        return notApplied(accessing() + " failed: " + e.getMessage(), e, refusedAlone(e), false);
    }

    // a failure the server answered, so certainly not applied: a refusal of this call alone, or one that may meet
    // every call
    private static StoreException notApplied(String message, SQLException e, boolean refusal, boolean retryable) {
        return refusal ? StoreException.refusal(message, e, false, retryable)
                : new StoreException(message, e, false, retryable);
    }

    // The server's error decides, whatever the driver made of it: drivers differ in the exception classes and the
    // SQLStates they report for the same error (a lock wait timeout's own SQLState is HY000, which a driver may
    // remap to 40001 or not), the error codes MariaDB and MySQL share do not; the classes stay for what else the
    // driver knows

    // rolled back by the server, so certainly not applied, and worth another attempt: a deadlock (1213), a lock
    // wait timeout (1205; the store rolls back what the server left of the transaction), a write refused by a
    // read-only server (readOnly: a primary demoted by a failover, or a replica reached before the address moved), a row
    // changed after the transaction's snapshot (1020, MariaDB's innodb_snapshot_isolation; the store rolls back)
    static boolean rejected(SQLException e) {
        int code = e.getErrorCode();
        return e instanceof SQLTransactionRollbackException || sqlStateClass(e, "40") || code == 1213 || code == 1205
                || readOnly(e) || code == 1020;
    }

    // refused by a read-only server: after a failover, as good as a primary that does not answer. Told by the option
    // set (1290), by the storage engine (1836) or by the session's transactions made read-only (1792)
    private static boolean readOnly(SQLException e) {
        int code = e.getErrorCode();
        return code == 1290 || code == 1836 || code == 1792;
    }

    // refused for what this call carries, or for room only writes need: a value too long or not valid for its column
    // (SQLState class 22; 1366), a constraint of the user's (class 23), a row too large (1118), the table (1114) or the
    // disk (1021) full. Every other error may meet every call
    static boolean refusedAlone(SQLException e) {
        int code = e.getErrorCode();
        return sqlStateClass(e, "22") || sqlStateClass(e, "23") || code == 1366 || code == 1118 || code == 1114
                || code == 1021;
    }

    // the connection broke: SQLState class 08, or a class saying so
    static boolean connectionLost(SQLException e) {
        return e instanceof SQLTransientConnectionException || e instanceof SQLNonTransientConnectionException
                || e instanceof SQLRecoverableException || sqlStateClass(e, "08");
    }

    // the server refused the user or the database: SQLState class 28 (invalid authorization) or 3D (no such
    // database), or MariaDB's and MySQL's codes for them (1044, 1045, 1049), also behind a pool's timeout carrying it
    // as a cause (HikariCP's "Connection is not available", an SQLTransientConnectionException): a configuration
    // error for good, not a store out of reach (VISION.md, "Starting without the store")
    static boolean refused(SQLException e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sql && (sqlStateClass(sql, "28") || sqlStateClass(sql, "3D")
                    || sql.getErrorCode() == 1044 || sql.getErrorCode() == 1045 || sql.getErrorCode() == 1049)) {
                return true;
            }
        }
        return false;
    }

    private static boolean sqlStateClass(SQLException e, String sqlStateClass) {
        String sqlState = e.getSQLState();
        return sqlState != null && sqlState.startsWith(sqlStateClass);
    }

    // the database did not answer within the bound: the query timeout fired, or the network timeout (in the causes)
    private static boolean timedOut(SQLException e) {
        if (e instanceof SQLTimeoutException) {
            return true;
        }
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof SocketTimeoutException) {
                return true;
            }
        }
        return false;
    }
}
