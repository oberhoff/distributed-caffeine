# MongoDB adapter

Details of the MongoDB adapter beyond its configuration, which the [main README](../../../../../../../../../README.md)
describes. Distribution uses MongoDB's change streams. The adapter works with the client it is given, and building a
cache fails right away with an explanation if the setup cannot support it.

## Deployments

The adapter needs a replica set (a single node replica set is sufficient) or a sharded cluster through `mongos`, since
change streams and majority reads need one (versions: see
[Requirements](../../../../../../../../../README.md#requirements)). A standalone server is refused, as is an older
one. In a sharded cluster, the collection itself must not be sharded; a sharded collection is refused.

In a sharded cluster before MongoDB 9, set
[`periodicNoopIntervalSecs`](https://www.mongodb.com/docs/manual/administration/change-streams-production-recommendations/)
to `1` on every shard. Such a cluster delivers a change only once every shard has reported a later time, and a shard
without writes reports one every 10 seconds by default. With that default:

* **Late changes:** the other cache instances keep serving an old value for several seconds after a write (measured: 8
  seconds typically, up to 15; with `1` one to two seconds).
* **False alarms:** the heartbeat can take the change stream for silent. The cache instance is then `DEGRADED` and
  checks its copies against the store until the next change arrives. If the parameter cannot be changed, a longer
  heartbeat interval (`withHeartbeatInterval`) makes this rarer, but the changes stay late.

Replica sets are not affected.

## Collection

The collection and its indexes are created when the first cache is built. A collection created by another version of
this library is refused. `withSchemaReset()` drops and recreates one created by an earlier version, or an empty one;
never one of a later version or one holding other documents. Each missing index of an existing collection is warned of
at every start, with the command to create it: the cache works without it, but slower.

## Names

The database name has up to 63 bytes, without `/`, `\`, `.`, space, `"`, `$`, `*`, `<`, `>`, `:`, `|` or `?`; the
collection name has no `$` and does not begin with `system.`; together they have up to 255 bytes. The discriminator is
not blank and has up to 200 characters. No name contains the character NUL or half of a surrogate pair. A name outside
these is rejected when the adapter is built.

## Values

A document holds at most 16 MB, so a key and its value together have to stay a little below that. A write with a
larger value fails with a `StoreException`; other calls are not affected.

JSON stored in MongoDB's own representation (`storeAsNativeJson`) keeps its numbers exactly: a number a double carries
as written is a double, any other one (a `BigDecimal` with more digits, or with trailing zeros) a `Decimal128`, up to
its 34 digits; a write with a number beyond them fails with a `StoreException`. A field whose name MongoDB's extended JSON reserves, such as
`$date` or `$numberLong`, is read as that type, so such names need JSON stored as text.

## Consistency

The cache reads from the primary and reads and writes with majority concern, writes also journaled, whatever the
client's defaults are. A write the store has confirmed therefore survives a failover and a crash. Majority writes also
keep changes fast: change streams deliver only majority-committed writes, so with `w:1` every change would wait for a
periodic journal flush and arrive about a hundred times later.

## Change streams

The caches on one client share one change stream per database, whatever the number of caches and collections.

If an instance falls behind further than the oplog reaches, its change stream cannot resume. The instance notices,
checks what it holds against the store and goes on, which costs loads, never a wrong answer. A larger oplog
(`minSnapshotHistoryWindowInSeconds` on MongoDB 5.0 or newer, or the oplog size) lets instances fall further behind.

## Timeouts

The cache's operation timeout (`withOperationTimeout(...)`, 10 seconds by default) becomes the driver's client-side
operation timeout for the cache's own operations, so caches sharing a client may have different ones, and the driver
retries a write within it while the primary changes. A timeout set on the client itself (the connection string option
`timeoutMS`) applies instead. The driver's wait for a pooled connection is covered by the timeout as well.

The timeout does not bound sending: Java sockets have no write timeout, so with the driver's default transport a write
too large for the socket's buffer, such as a large `putAll`, sent to a primary that vanished without closing the
connection (a crashed host, a cut network), waits until the operating system gives up (about 15 minutes on Linux,
`net.ipv4.tcp_retries2`) and fails only then ([JAVA-1269](https://jira.mongodb.org/browse/JAVA-1269)). The driver's
Netty transport (`TransportSettings.nettyBuilder()`) bounds sending; otherwise, lower `net.ipv4.tcp_retries2` (8, the
lowest value RFC 1122 allows, gives about 100 seconds), or keep batches small.

## Failovers

While the primary changes, writes are retried by the driver until the operation timeout runs out, so a timeout above the
duration of an election lets them through. This needs `retryWrites`, the driver's default; with it turned off, a write
may fail whenever the primary changes. The default of 10 seconds covers a planned step-down, but not always a
primary that fails, which the others notice only after `electionTimeoutMillis` (10 seconds by default); 30 seconds lets
writes ride that out as well. Confirmed writes survive the failover (see [Consistency](#consistency)). On MongoDB 4.4.0,
a new primary waits for catching up with an unreachable old one indefinitely by default; `catchUpTimeoutMillis` bounds
that. A cache built while the replica set has no primary, such as without the majority of its members, starts without
its store and connects once one is elected (with `withFailFast()` the build fails).

## Access rights

The user needs the built-in role `readWrite` on the database (through `mongos`, also `read` on the `config` database);
without it, building a cache fails naming the role.

## Managed and cloud databases

MongoDB Atlas and other managed replica sets are replica sets like any other, so the above applies (not tested against
them). Where an endpoint is switched over by DNS, `networkaddress.cache.ttl` of 60 seconds or less in the JVM lets
reconnecting reach the new primary in time. Services that only speak MongoDB's protocol need change streams and majority
reads; where those are missing, building a cache fails. By their documentation (not tested against them), two such
services fall short: Azure Cosmos DB for MongoDB (RU-based) reports no deletions in its change streams, and Amazon
DocumentDB has change streams off until enabled and does not support `$$REMOVE`, which the change stream's pipeline
uses.
