# Redis adapter

Details of the Redis adapter beyond its configuration, which the [main README](../../../../../../../../../README.md)
describes. It serves Redis (also Valkey, Dragonfly, Kvrocks). Every operation runs as one Lua script, and distribution
uses Redis Streams (versions: see [Requirements](../../../../../../../../../README.md#requirements)). A server without
Lua scripts that call stream commands, such as Garnet, is refused. Building a cache fails right away with an explanation
if the setup cannot support it.

## Client libraries

The adapter works through the application's client, wrapped by the entry class of its library; only the library in use
has to be on the classpath:

| Library  | Entry class     | Clients                                                         |
|----------|-----------------|-----------------------------------------------------------------|
| Lettuce  | `LettuceRedis`  | `RedisClient` (single server or Sentinel), `RedisClusterClient` |
| Jedis 8+ | `JedisRedis`    | `RedisClient`, `RedisSentinelClient`, `RedisClusterClient`      |
| Redisson | `RedissonRedis` | `RedissonClient` (single server, Sentinel or cluster)           |

The client and its options (URI, TLS, credentials) stay the application's; what the cache opens through it, it closes
again.

* Lettuce: All caches of a client share one connection for their commands, opened through the client. A cache with very
  large values (about 10 MB) slows the others on it: give it a client of its own. In a cluster, Lettuce follows slot
  moves and failovers through adaptive topology refresh, on by default.
* Jedis: The cache borrows connections from the client's pool (see [Connection pool](#connection-pool)). A
  `RedisSentinelClient` or `RedisClusterClient` cannot be created while its servers are out, as its constructor connects
  and throws, so an application starting during such an outage fails before any cache exists. Create the client where
  that failure is retried, or use Lettuce or Redisson, whose clients can be created without a server.
* Redisson: `Redisson.create(...)` connects to the servers and throws while they are out; with
  `Config#setLazyInitialization(true)`, the client is created without them and connects on its first command. Behind
  Sentinel and in a cluster, Redisson reads from replicas by default (see [Listening](#listening)).

## Topologies

A single server, a primary behind Sentinel, or a cluster through the library's cluster client. A plain client of one
node of a cluster is refused, since it would reach only that node's slots. A replica is refused too, since its writes
would fail or vanish, but as retryable: behind Sentinel it is a failover in progress, so a cache built then starts
without its store and connects once the primary answers (with `withFailFast()` the build fails). A plain client of a
replica's address keeps the cache `DEGRADED` (logged every 5 minutes) until its address reaches a primary.

A keyspace is a hash tag (`{dc:<keyspace>}`), so in a cluster all caches of a keyspace live in one slot, on one node;
caches of different keyspaces spread over the nodes.

## Names

The keyspace name has 1 to 100 letters, digits, `-`, `_`, `.` and `:` (no braces, which would break its hash tag);
the discriminator has 1 to 100 letters, digits, `-`, `_` and `.` (no colon, so that one cache's keys never begin with
another's). A name outside these is rejected when the adapter is built.

A cache written by another version of this library is refused, naming its keys.

## Values

A value has at most 512 MB, Redis's own limit for a string by default. While the server is out of memory, writes fail
with a `StoreException`, and reads go on.

`store().entries()` reads the values in the order they were written, so it returns a value at least once: a key written
again while the stream runs can come again, with its new value.

## Memory and persistence

The cache's keys must never be evicted under memory pressure: set `maxmemory-policy` to `noeviction` or a `volatile-*`
policy, which spares the cache's keys (they have no TTL), and do not run Dragonfly with `--cache_mode`. An evicting
server is logged as a warning when the cache is built. Besides its keys, every write call leaves a small one for 60
seconds (`{dc:<name>}:request:<id>`, with a TTL), by which the server recognizes a write the client library sends twice.
Allow for them in `maxmemory`: 5,000 write calls a second keep about 300,000 of them. Without persistence, a restart of
the server loses the stored values; the instances notice and drop what they hold, which costs loads, never a wrong
answer.

## Listening

On a single server or behind Sentinel, all caches of a client share one connection for their changes; in a cluster, each
keyspace has one.

Behind Sentinel and in a cluster, Redisson listens on a replica by default (`ReadMode.SLAVE`), while the cache's own
reads and writes always run on the primaries. Changes then arrive later by the replication lag. A replica that stops
following is noticed as a silent feed, and one that takes over as the primary within about a heartbeat interval.
`ReadMode.MASTER` has Redisson listen on the primaries.

## Connection pool

This concerns Jedis. The cache borrows a connection per command and holds one for as long as it listens for changes, so
the pool needs one connection more (in a cluster, the pool of the node holding the keyspace).

The pool's size bounds how many commands run at once. Past it, misses and writes wait for a free connection, and that
wait adds to each of them: on a 4-core host, store reads per second stopped rising at the pool's default size of 8,
while Lettuce, sending every thread's commands over one connection, kept rising. Size the pool for the threads that miss
or write at the same time.

A command whose connection broke, such as one the server closed while it sat in the pool after a restart, is sent once
more on another, as Lettuce and Redisson do.

## Timeouts

Each command is bounded by the cache's operation timeout (`withOperationTimeout(...)`, 10 seconds by default), also
where caches with different timeouts share a client.

* Lettuce: On the connection it listens on, the cache raises Lettuce's command timeout above its own wait for changes,
  so a short timeout on the client does not cut that wait short.
* Jedis: The wait for a connection of the pool is the pool's own and has no limit by default: set one no higher than the
  operation timeout (`ConnectionPoolConfig#setMaxWait`), or an exhausted pool keeps callers waiting. Jedis also does not
  bound sending, as its sockets have no write timeout: a write too large for the socket's buffer, such as a large
  `putAll`, sent to a server that vanished without closing the connection, waits until the operating system gives up
  (about 15 minutes on Linux, `net.ipv4.tcp_retries2`). Lower `net.ipv4.tcp_retries2` (8, the lowest value RFC 1122
  allows, gives about 100 seconds), or keep batches small. Lettuce and Redisson bound it.
* Redisson: Its own timeouts and retries apply within the operation timeout. It replaces a connection the network
  silently stopped carrying only when its ping fails (`pingConnectionInterval`, 30 seconds by default); until then,
  commands on it time out. A shorter interval, such as 1 second, recovers sooner. With lazy initialization, its first
  command tries to connect on its own (`retryAttempts`, `retryInterval`), so building a cache while the servers are out
  waits for those attempts (about 16 seconds by default) before the cache starts without its store.

## Failovers

Writes fail while there is no primary. Once another server has taken over, the instances check what they hold against
it.

Replication is asynchronous, so a failover can lose writes the primary had already confirmed; the instances drop them as
well, which costs loads.

During a network split, two primaries may take writes for a while behind Sentinel. An instance follows the one its
client reaches: one still on the old primary serves that server's values until the split ends, and what it wrote
meanwhile is lost. In a cluster, a primary cut off from the majority stops taking calls after the node timeout.

## Dragonfly

Start Dragonfly with `--lock_on_hashtags`. Each of the cache's scripts touches several keys, which Dragonfly locks one
by one across its threads by default; with the flag, the keys of a keyspace are locked together, which makes writes
about twice as fast and keeps a hot key from slowing down by orders of magnitude. The cache stays correct either way.

Not supported: Dragonfly behind Sentinel, and failovers in a Dragonfly cluster.

## Kvrocks

Kvrocks keeps its data on disk (in RocksDB) and evicts nothing, so the advice on memory above does not apply; it has no
ACL users either, only a password. Behind Sentinel it works (tested, though Kvrocks does not document it). A Kvrocks
cluster takes its layout, and its failovers, from a controller such as `kvrocks-controller`; the cache follows them as
in any cluster (tested with the layout pushed by the tests, not with `kvrocks-controller` itself).

## Access rights

A user restricted by ACL needs, on the keys `{dc:*}` and no channels: `EVALSHA`, `EVAL`, `XREAD`, `INFO`, and for the
scripts `TIME`, `GET`, `SET`, `DEL`, `INCR`, `HGET`, `HMGET`, `HSET`, `HDEL`, `XADD`, `XREVRANGE`, `ZADD`, `ZCOUNT`,
`ZRANGEBYSCORE`, `ZREM`; besides what the client library sends on connecting (`HELLO`, `AUTH`, `PING`, `SELECT`,
`CLIENT SETNAME`, `CLIENT SETINFO`). `SCRIPT LOAD` is optional: where it is refused, a script the server lost is sent in
full.

## Managed and cloud services

By their documentation, Amazon ElastiCache (Serverless included) and MemoryDB, Google Memorystore for Redis and for
Redis Cluster, Redis Cloud, Azure Cache for Redis, Aiven for Valkey, DigitalOcean's managed Valkey and Upstash offer
what is needed (not tested against them yet). Azure Cache for Redis is being retired; its successor, Azure Managed
Redis, documents neither scripts nor streams. Where `CONFIG` is blocked (as on Memorystore), the eviction policy is
read from `INFO`.

* Eviction: The eviction policy must spare keys without a TTL. Azure's default, `volatile-lru`, does, as do Aiven's
  and Upstash's defaults (no eviction); Upstash's eviction, once switched on, may not.
* Failovers: MemoryDB writes to a transaction log across availability zones, so a failover loses no confirmed writes
  there. Elsewhere, count on asynchronous replication, as with Redis itself (see [Failovers](#failovers)).
* Reads across keyspaces: Redis Cloud, and Azure Managed Redis under its Enterprise cluster policy, refuse a command
  across hash slots (`CROSSSLOT`) behind one endpoint, as a cluster does. A cache instance reads the changes of several
  keyspaces in one command, so there it reads each keyspace's changes on its own.
* Billing: Where every command is billed (Upstash pay-as-you-go), reading the changes costs a blocking read per
  keyspace and application instance about every second.
