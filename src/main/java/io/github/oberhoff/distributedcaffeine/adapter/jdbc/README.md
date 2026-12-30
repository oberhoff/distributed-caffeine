# MariaDB and MySQL adapters

Details of the `MariaDbAdapter` and the `MySqlAdapter` beyond their configuration, which the
[main README](../../../../../../../../../README.md) describes. Neither database announces changes to its clients, so
distribution works by polling. Building a cache fails right away with an explanation if the setup cannot support it.

## Databases and drivers

* `MariaDbAdapter`: MariaDB, through MariaDB Connector/J (`org.mariadb.jdbc:mariadb-java-client`). MySQL Connector/J is
  refused on MariaDB, as neither Oracle nor MariaDB supports it there.
* `MySqlAdapter`: MySQL, or a build of it such as Percona Server, through MySQL Connector/J
  (`com.mysql:mysql-connector-j`) or MariaDB Connector/J (`org.mariadb.jdbc:mariadb-java-client`).

Each adapter refuses the other database, naming the right adapter, and a version older than supported (see
[Requirements](../../../../../../../../../README.md#requirements); the table uses the character set `utf8mb4`, which
older versions cannot index). A driver of another name, such as a wrapper around one of these, is accepted but untested.

The data source must hand out connections of the cache's own: a plain pool, never a transaction-aware data source (such
as Spring's `TransactionAwareDataSourceProxy`), whose connection inside a transaction is the caller's, which the cache's
commit would then commit.

## Table

The table and its indexes are created if missing; several caches can share a table, told apart by their discriminator.
If the user lacks the right to create the table, building fails with the DDL to run instead, which also suits migration
tools. A table without this version's schema marker (a table comment, which also records the hash format of the keys) is
refused, naming the DDL; there is no `withSchemaReset()`. Each missing index of an existing table is warned of at every
start, with the statement to create it: the cache works without it, but slower.

Keys and values are stored as bytes whatever their format (bytes, text or JSON), so caches with different serializers
can share a table.

## Names

The table name consists of letters, digits and underscores and does not start with a digit; the discriminator is not
blank, has up to 200 characters and contains neither the character NUL nor half of a surrogate pair. A name outside
these is rejected when the adapter is built.

The discriminator is compared exactly: `users` and `Users` are two caches. The table name is taken as given, and the
server decides whether its case counts. On a server with `lower_case_table_names` set to 1 or 2 (the default on macOS
and Windows), table names that differ only in case name one table, so two such caches with the same discriminator share
their values.

## Values

A write has to fit into one packet, whose size the server bounds with `max_allowed_packet` (by default 16 MB on MariaDB
and 64 MB on MySQL, 4 MB on MySQL 5.7). Keep values below half of it, as the drivers may count a value twice. A write
with a larger value fails with a `StoreException`; other calls are not affected.

## Polling

Every poll interval (`withPollInterval(...)`, 1 second by default), each instance reads the changes made since its last
poll, so changes made elsewhere arrive within about an interval. That is one query per interval, instance and table: the
caches of an instance that share a table, with the same data source and operation timeout, are polled together. A
shorter interval delivers changes sooner. The interval must be at most half the heartbeat interval
(`withHeartbeatInterval(...)`, 10 seconds by default), which is checked when the cache is built. While polls fail, the
instance's state is `DEGRADED`, and after the next successful poll it checks what it holds against the store.

## Read-only servers and proxies

A read-only server (`read_only=ON`, as replicas usually run, and a primary briefly during a failover) is refused as
retryable: a cache built then starts without its store and connects once the address reaches a writable server (with
`withFailFast()` the build fails); writes reaching it fail and are retried.

Polls reaching a read-only server leave the cache `DEGRADED`, with a warning, until they reach a writable one again.
A read/write-splitting proxy (such as ProxySQL's query rules or MaxScale's readwritesplit) or a load balancer may send
the plain `SELECT`s of the polls to a replica, which shows changes late, so some would be missed. Route the caches'
connections to the primary, for example with a ProxySQL query rule for the cache's table or user. A replica that runs
without `read_only` cannot be recognized.

## Galera Cluster

Galera Cluster (MariaDB Galera Cluster, Percona XtraDB Cluster) is refused when a cache is built. Galera can lose
updates and serve stale reads across nodes even in a healthy cluster, as Jepsen found in 2026 and MariaDB now documents
among its known limitations; that would break the conditional writes the cache relies on. The fixes (MDEV-38977,
MDEV-38976) were still open in November 2026. A single writer behind a proxy is untested.

## Connection pool

Each operation on the store, and each poll, borrows one connection from the data source for as long as it runs. So the
pool's size bounds how many operations of all caches on the data source, and of the application's own queries, run at
once. Past it, misses and writes wait for a free connection, and that wait adds to each of them: on a 4-core host,
store reads per second stopped rising at about the pool's size (16 connections) and only grew slower past it. Size the
pool for the threads that miss or write at the same time, within the server's `max_connections`.

## Timeouts

The cache's operation timeout (`withOperationTimeout(...)`, 10 seconds by default) becomes the network timeout of each
connection borrowed for an operation, restored before the connection goes back, and the query timeout of each statement
(rounded up to whole seconds), so caches sharing a data source may have different ones. The wait for a pooled connection
is the pool's own (such as HikariCP's `connectionTimeout`, 30 seconds by default): set it no higher than the operation
timeout, or an exhausted pool keeps callers waiting longer. Opening a connection is the pool's or the driver's: a data
source without a pool needs the driver's own timeouts for connecting and logging in, or a server that accepts
connections but answers nothing (paused, or behind a network dropping packets) may hold every connect, the build's
included, beyond the operation timeout.

With MySQL Connector/J, set `socketTimeout` in the JDBC URL, also with a pool, for example `socketTimeout=10000` for the
default operation timeout. The driver has none by default. A connection that goes silent while it is being opened then
blocks the pool for good: the pool opens no other one, and the cache stays `DEGRADED` until the application restarts. The
cache replaces this timeout on every connection it borrows, while the application's own queries on the same pool are
bounded by it.

The network timeout bounds waiting for an answer, not sending: Java sockets have no write timeout, so a write too large
for the socket's buffer, such as a large `putAll`, sent to a server that vanished without closing the connection (a
crashed host, a cut network), waits until the operating system gives up (about 15 minutes on Linux,
`net.ipv4.tcp_retries2`) and fails only then. To shorten it, lower `net.ipv4.tcp_retries2` on the application's hosts
(8, the lowest value RFC 1122 allows, gives about 100 seconds), or keep batches small.

A write whose call failed by its timeout may still run on the server, for example while it waits for a row lock, since
the driver's cancel needs the network as well. So that it never commits later than the other caches' polls can report
it, each single write statement refuses itself on the server once it has run for one and a half operation timeouts.
That check reads `SYSDATE()`, so it needs a server whose binary log is row-based or mixed (the defaults) and that does
not run with `--sysdate-is-now`; otherwise the cache warns at start, and such a write may go unseen by the other caches
until their copies expire.

A write of a new key waits for a lock another session holds on that key before the statement's check runs. The cache
keeps that wait to the operation timeout's whole seconds, at least one. On MariaDB the cache sets that bound per
statement where the session's `innodb_lock_wait_timeout` is longer. On MySQL the session's `innodb_lock_wait_timeout`
bounds the wait (50 seconds by default), and the cache warns at start where it is longer than the bound. Set it in the
pool's initial SQL, for example HikariCP's `connectionInitSql = SET SESSION innodb_lock_wait_timeout = 10` for the
default operation timeout.

## Failovers

A failover that promotes an asynchronous replica, the default replication of both databases, may lose writes the primary
had confirmed. The instances notice that another server answers (each poll reads the server's `server_id`, which is
distinct on every server that replicates) and check what they hold against the store, so they drop the lost writes as
well. MySQL's semi-synchronous replication (`AFTER_SYNC`) loses no confirmed write.

After a switchover that leaves the old primary running, close the connections to it, for example by having the failover
tool kill them there. A connection left in the pool may still answer reads from the old primary. If that server lags
behind, an instance may take an old value for the current one, usually for seconds, in rare cases until the key is
written again or its copy expires. An expiry limits that time. A single server, or an old primary that stopped or
restarted, is not affected.

## Access rights

To create the table, the user needs the right `CREATE` on the database. On a table that exists already, `SELECT`,
`INSERT`, `UPDATE` and `DELETE` on it suffice.

## Managed and cloud databases

Managed MariaDB and MySQL services (such as Amazon RDS and Aurora, Azure Database for MySQL, or Cloud SQL) are servers
like any other, so the above applies (not tested against them). Reading and writing have to reach the primary or writer
endpoint; read replicas and reader endpoints take no writes. Where an endpoint is switched over by DNS,
`networkaddress.cache.ttl` of 60 seconds or less in the JVM lets reconnecting reach the new primary in time. Polling
costs one query per poll interval, application instance and table, also while nothing changes, which services billed
per request count.

By their documentation (not tested against them):

* PlanetScale: With safe migrations on, tables are created through deploy requests only, so the cache cannot create its
  table. Building fails with the DDL to run, which is then deployed like any other schema change.
* ProxySQL: In front of MySQL or Aurora, a query reading a server variable ends multiplexing for its connection, which
  then keeps a server connection of its own. Every poll reads two (`@@server_id`, `@@read_only`), so each connection of
  the pool that has polled keeps one.
* Azure Database for MariaDB is being retired and is not supported.
