[![ci](https://img.shields.io/github/actions/workflow/status/oberhoff/distributed-caffeine/continuous-integration.yml?branch=main&logo=github&logoColor=ffffff&label=ci&style=for-the-badge&color=009539)](https://github.com/oberhoff/distributed-caffeine/actions/workflows/continuous-integration.yml?query=branch%3Amain)
[![maven central](https://img.shields.io/maven-central/v/io.github.oberhoff.distributed-caffeine/distributed-caffeine?logo=apachemaven&logoColor=ffffff&label=maven%20central&style=for-the-badge&color=009539)](https://central.sonatype.com/artifact/io.github.oberhoff.distributed-caffeine/distributed-caffeine)
[![javadoc](https://img.shields.io/maven-central/v/io.github.oberhoff.distributed-caffeine/distributed-caffeine?logo=openjdk&logoColor=ffffff&label=javadoc&style=for-the-badge&color=009539)](https://javadoc.io/doc/io.github.oberhoff.distributed-caffeine/distributed-caffeine)
[![license](https://img.shields.io/github/license/oberhoff/distributed-caffeine?logo=apache&logoColor=ffffff&label=license&style=for-the-badge&color=009539)](https://github.com/oberhoff/distributed-caffeine/blob/main/LICENSE)

# Distributed Caffeine

Distributed Caffeine adds distribution and a shared second level to [Caffeine](https://github.com/ben-manes/caffeine),
through a store the application may already use: MongoDB, PostgreSQL, Redis (also Valkey, Dragonfly, Kvrocks), MariaDB
or MySQL.

* **Distribution:** a change made on one instance reaches the copies held by all other instances.
* **Second level:** a miss on the local level is answered from the shared store, or else from the source.
* **Compatibility:** used like any Caffeine cache, and configured with Caffeine's builder methods for the local level.
* **Consistency:** all instances end up with the same, latest value for every key, even when writes and loads race.
* **Resilience:** the local level keeps serving when the store or distribution fails; instances recover automatically.

## Table of contents

* [Introduction](#introduction)
* [Usage](#usage)
* [Remarks](#remarks)
* [Requirements](#requirements)
* [Installation](#installation)

## Introduction

Each instance has its own local Caffeine cache (first level, L1), which answers hits with Caffeine's
[near optimal](https://github.com/ben-manes/caffeine/wiki/Efficiency) hit ratio. All instances share a store (second
level, L2). Behind both is the source, where values come from: the loader or mapping function, if the cache has one;
otherwise values enter only through writes such as `put`. The two levels split the work:

* **The store holds the values.** Its expiry decides how long a value is valid; its maximum size, how many values it
  keeps.
* **Each instance holds copies.** Caffeine's expiry and eviction decide which copies it keeps and for how long, by
  default never beyond their values' validity.
* **Without a copy, an instance asks the store,** and only if the store has no valid value, the source.

How the operations use the two levels:

* **Reads:** the local cache first, then the store, then the source. A value loaded from the source is written to the
  store for the other instances.
* **Writes:** the store first, then the local cache, removals included. A value the store did not take is never
  cached; a removal drops the local copy even then.
* **Changes:** a write or invalidation on one instance makes the other instances drop, replace or keep the copy
  they hold, depending on the [distribution mode](#distribution-mode).

**Important:** Expiry and eviction work differently than in a plain Caffeine cache:

* **The store's expiry ends a value's validity everywhere.** It counts from the value's write to the store, one for all
  values or one per entry: the store stops serving the value, every instance drops its copy at about the same moment,
  no matter when it got the copy and in every distribution mode, and the next read goes to the source. Without an expiry
  (the default), a value stays valid until it is overwritten or removed.
* **The store's maximum size acts on the store alone.** The store removes the values written longest ago, without
  telling the instances: their copies stay, and only an instance without a copy loads the value from the source again.
* **Caffeine's expiry and eviction act on this instance's copies alone.** They decide only how long this instance keeps
  a copy: a copy that goes leaves the store's value and the other instances' copies untouched, and the next read on this
  instance finds the value in the store again, not in the source. To have values loaded from the source again after a
  while, set the store's expiry.

With distribution, a change made on one instance reaches the others shortly after; until it has arrived there, they
still serve the previous value. If the distribution or the store fails, the instances keep serving what they hold and
recover automatically; only writes fail while the store does not answer (see [Remarks](#remarks)).

## Usage

### TL;DR

Configure and build an adapter for the store, configure and build the cache with the adapter, then use the built cache
like any Caffeine cache:

```java
MongoAdapter<UUID, Value> adapter = MongoAdapter.newBuilder(mongoClient, databaseName, collectionName)
        .build();

DistributedLoadingCache<UUID, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .withCaffeine(caffeine -> caffeine // each instance's copies
                .maximumSize(10_000)) // at most 10,000 copies
        .withStore(store -> store // the shared values
                .expireEverywhereAfterWrite(Duration.ofHours(1))) // valid an hour after each write, everywhere
        .build(key -> loadExpensiveValue(key)); // called on a miss in both

Value value = cache.get(key); // local cache, then the store, then the loader
cache.invalidate(key); // gone on every instance (with distribution, the default)
```

The other stores differ only in the adapter (see [Adapters](#adapters)); by default, a change drops the other
instances' copies (see [Distribution mode](#distribution-mode)); keys of type `String`, `Long`, `Integer` or `UUID` and
enum constants have a built-in hash, other key types need one (see [Hashing](#hashing-for-keys)); and keys and values
of any type are serialized for the store (see [Serialization](#serialization)).

### Adapters

An adapter connects a cache to its store and says where in the store the cache lives. Each store below has one, and
each adapter supports every distribution mode. MongoDB, PostgreSQL and Redis announce changes themselves; MariaDB and
MySQL are polled:

| Store                                   | Adapter                          | Distribution via                 | Details                                                                                                   |
|-----------------------------------------|----------------------------------|----------------------------------|-----------------------------------------------------------------------------------------------------------|
| MongoDB                                 | `MongoAdapter`                   | change streams                   | [MongoDB adapter](src/main/java/io/github/oberhoff/distributedcaffeine/adapter/mongodb/README.md)         |
| PostgreSQL                              | `PostgresAdapter`                | `LISTEN`/`NOTIFY`                | [PostgreSQL adapter](src/main/java/io/github/oberhoff/distributedcaffeine/adapter/postgresql/README.md)   |
| Redis (also Valkey, Dragonfly, Kvrocks) | `RedisAdapter`                   | Redis Streams                    | [Redis adapter](src/main/java/io/github/oberhoff/distributedcaffeine/adapter/redis/README.md)             |
| MariaDB, MySQL                          | `MariaDbAdapter`, `MySqlAdapter` | polling (each second by default) | [MariaDB and MySQL adapters](src/main/java/io/github/oberhoff/distributedcaffeine/adapter/jdbc/README.md) |

Every adapter is built from the client or data source the application might already use, and the place of the cache: a
collection, a table or a keyspace, created as needed. Instances with the same place share one cache; several caches can
share one place, each with its own discriminator. A setup that cannot work is refused right away with an explanation.

```java
MongoAdapter<Key, Value> adapter = MongoAdapter.newBuilder(mongoClient, databaseName, collectionName)
        .withDiscriminator(discriminator) // optional (used if different caches share a collection)
        .build();
```

```java
PostgresAdapter<Key, Value> adapter = PostgresAdapter.newBuilder(dataSource, schemaName, tableName)
        .withDiscriminator(discriminator) // optional (used if different caches share a table)
        .build();
```

```java
// with LettuceRedis, JedisRedis or RedissonRedis, whichever client library is in use
RedisAdapter<Key, Value> adapter = RedisAdapter.newBuilder(LettuceRedis.of(redisClient), keyspaceName)
        .withDiscriminator(discriminator) // optional (used if different caches share a keyspace)
        .build();
```

```java
MariaDbAdapter<Key, Value> adapter = MariaDbAdapter.newBuilder(dataSource, tableName) // or MySqlAdapter
        .withDiscriminator(discriminator) // optional (used if different caches share a table)
        .build();
```

Note: An adapter belongs to exactly one cache: building a second cache with it fails while the first is open.

### Caches

A cache is configured with the builder from `DistributedCaffeine.newBuilder(adapter)` instead of
`Caffeine.newBuilder()` and built as in Caffeine:

```java
DistributedLoadingCache<Key, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .build(key -> loadExpensiveValue(key));
```

#### Building and closing

The build method decides the kind of cache, each extending its Caffeine counterpart:

| Build method         | Cache                          | Extends             |
|----------------------|--------------------------------|---------------------|
| `build()`            | `DistributedCache`             | `Cache`             |
| `build(loader)`      | `DistributedLoadingCache`      | `LoadingCache`      |
| `buildAsync()`       | `DistributedAsyncCache`        | `AsyncCache`        |
| `buildAsync(loader)` | `DistributedAsyncLoadingCache` | `AsyncLoadingCache` |

Without any settings, both levels are unbounded and values never expire, as with `Caffeine.newBuilder()`, so most
caches set bounds (see [Configuration](#configuration)). A cache is closed with `close()`, which releases its
connections and threads: needed for a cache discarded while the application runs, not for one that lives as long as the
application.

Note: Building checks the store, and a store that answers but cannot be used fails it right away; one that cannot be
reached does not (see [Failures](#failures)).

#### Differences from Caffeine

A distributed cache behaves as the official [Caffeine documentation](https://github.com/ben-manes/caffeine/wiki)
describes, with these differences, which the Javadoc of each method concerned also states:

* Local lookups in Caffeine, such as `getIfPresent`, `getAllPresent`, `asMap().get(key)` or `asMap().containsKey(key)`,
  read the store on a local miss; only `policy().getIfPresentQuietly(key)` looks at the local copy alone.
* The asynchronous `getIfPresent` never returns `null`, as Caffeine's does when nothing is held: it returns a future,
  which completes with `null` if there is no value.
* Writes and removals, `invalidate` and `invalidateAll()` included, go to the store and, with distribution, to every
  instance.
* Values are held as objects locally but stored serialized: a change made to a value object after it was put or read
  reaches neither the store nor the other instances, and is lost when the copy goes. Treat values as immutable and
  write a change with `put`, `compute` or `merge`.
* Expiry and eviction by Caffeine's settings drop only this instance's copy, and the next read finds the value in the
  store again instead of loading it from the source. A copy also expires at the store's expiry, even without a local
  expiry configured (`policy()` then shows `expireAfterWrite` at the store's duration), and an `expireAfterWrite` or
  `expireAfterAccess` longer than the store's expiry fails the build (see [Configuration](#configuration)). With a
  store expiry per entry and no local expiry, each copy expires at its own time, so `policy()` shows
  `expireVariably()` instead, as Caffeine does for an `Expiry`.
* `refreshAfterWrite` counts from when this instance got the value, so a value is refreshed at an age of up to twice
  the duration.
* With distribution, the removal listener also reports copies dropped or replaced by changes made on other instances.
* Sizes, iteration and stats cover only the copies of the instance they are called on. In Caffeine's stats, a value
  found in the store counts as a miss and a load (see [Distributed stats](#distributed-stats)).
* While the store does not answer, reads go on from what is held or, on a miss, from the source; writes and removals
  throw the unchecked `StoreException`.
* Eviction by weak and soft references is not supported.

Note: A distributed cache can be passed wherever a Caffeine cache is expected. A framework that builds such caches
itself needs an integration instead (see [Integrations](#integrations)).

### Configuration

The builder configures the local cache with Caffeine's builder methods (`withCaffeine`) and the store with its own
settings (`withStore`):

```java
DistributedLoadingCache<Key, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .withCaffeine(caffeine -> caffeine
                .expireAfterWrite(Duration.ofMinutes(10))
                .maximumSize(10_000)
                .refreshAfterWrite(Duration.ofMinutes(5))
                .recordStats())
        .withStore(store -> store
                .expireEverywhereAfterWrite(Duration.ofHours(1)) // also caps the local copies
                .withMaximumSize(1_000_000)) // the store's values only, not the local copies
        .build(key -> loadExpensiveValue(key));
```

The two levels are configured apart but work together: the store's expiry decides how long a value is valid,
Caffeine's settings only how long an instance keeps its copy (see [Introduction](#introduction)). In detail:

* **Expiry:** a local copy goes at the local expiry (Caffeine's) or at the store's expiry, whichever comes first. The
  store's expiry counts from the value's write to the store, not from when the copy was taken, so a value already old
  when read leaves a short-lived copy. Without a store expiry, only the local expiry counts: copies go, but their values
  stay valid in the store until overwritten or removed. A fixed local expiry longer than the store's expiry would never
  apply and fails the build.
* **Size:** the two bounds are independent: the local size bound (Caffeine's) limits only this instance's copies, the
  store's maximum size only the store's values. When the store removes a value, its copies stay and still serve
  reads, but the atomic `asMap()` methods (`compute`, `merge`, `putIfAbsent`, ...) go by the store and treat the key as
  absent, as Caffeine does after an eviction.

#### Local cache

Caffeine's builder methods keep their meaning for this instance's copies, but a copy that goes sends the instance back
to the store, and to the source only if the store has nothing. The same settings can also come from a string in
Caffeine's spec format (as read by `Caffeine.from(...)`):

```java
.withCaffeine(caffeine -> caffeine.withSpec("maximumSize=10000,expireAfterWrite=10m,recordStats"))
```

#### Store

Most caches bound the store (unbounded by default):

* `expireEverywhereAfterWrite(...)`: how long a value is valid after its write, everywhere: the store serves it no
  longer, and the local copies go then too (default: none).
* `withMaximumSize(...)`: how many values the store keeps: trimmed each maintenance run to the most recently written
  ones (default: none).
* `expireEverywhereAfter(DistributedExpiry)`: how long each value is valid everywhere, decided per entry, as Caffeine's
  `expireAfter(Expiry)` decides it for the local copies (default: none). `DistributedExpiry` offers Caffeine's three
  factories, or takes an expiry of your own:
  * `creating(...)`: a lifetime from creation, set once and kept however often the value is updated.
  * `writing(...)`: a time set anew on every write.
  * `accessing(...)`: a time set anew on every write and every read, a sliding expiration across the cluster: a value
    read on any instance stays valid on all of them.

  A `put` with `creating(...)` or an expiry of your own may read the store first, to tell a creation from an update;
  reads with `accessing(...)` renew a value's time in the store in the background.
* `expireStoreOnlyAfterWrite(...)`: how long a value is valid after its write, in the store only (default: none). For
  local copies meant to live longer than the store keeps values: they go at the local expiry alone, and a miss after the
  store's time calls the source. Requires distribution and a duration of at least six heartbeat intervals (see
  `withHeartbeatInterval(...)` below): a minute with the default interval.

Note: A cache sets one store expiry. Only `expireEverywhereAfterWrite(...)` and `expireEverywhereAfter(...)` go
together: the first bounds the second from the outside, the earlier of the two ending a value, the fixed time counted
from the value's last write, which reads do not move. `expireStoreOnlyAfterWrite(...)` goes with neither.

Further settings, whose defaults suit most uses:

* `withOperationTimeout(...)`: how long a call waits for the store's answer before it fails (default: 10 seconds).
* `withFailFast()`: building fails when the store cannot be reached, instead of starting without it and connecting in
  the background (default: off). For applications that should not start while their store is out of reach, rather than
  run `DEGRADED` until it is reached (see [Failures](#failures) and the health checks under [Deployment](#deployment)).
* `withMaintenanceInterval(...)`: how often expired values and values beyond the maximum size are removed from the
  store, by one instance for all of them (default: 1 minute).
* `withSizeCountInterval(...)`: how often the store counts its values for `store().estimatedSize()` at most, for all
  instances together (default: 1 minute). The calls set the pace, so nothing is counted while nobody calls. It must be
  longer than the operation timeout.
* `withPollInterval(...)`: how often an instance polls for changes (default: 1 second). Only for adapters that poll to
  support distribution (see [Adapters](#adapters)).
* `withHeartbeatInterval(...)`: how often an instance checks that distribution still works (default: 10 seconds). A
  stop is noticed within about three intervals, and so are two checks in a row that the store refuses. After that, the
  instance checks its copies against the store until distribution works again. The instances share the checks: one small
  write per cache and interval does for all of them.
* `withExecutor(...)`: where the store calls of the asynchronous caches and of the background work run (default: daemon
  threads); a synchronous cache calls the store on the calling thread. Once `store().estimatedSize()` was called, its
  refresh runs there too, one at a time, for up to the operation timeout, so an executor with very few threads waits for
  it meanwhile.

#### Distribution mode

The distribution mode decides what a change made elsewhere does to the copies of an instance:

* `INVALIDATE` (the default): a change elsewhere drops the copy; the new value is read on demand.
* `UPDATE`: a write elsewhere replaces the copy right away; an invalidation or an expiry drops it.
* `NONE`: no change is distributed, not even a removal or `invalidateAll()`; a copy stays until it expires or is
  evicted.

```java
DistributedCache<Key, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .withDistributionMode(DistributionMode.UPDATE)
        .build();
```

Note: No mode creates a copy on an instance that doesn't hold the key yet; `UPDATE` only refreshes existing copies.

#### Hashing (for keys)

Keys are identified across instances by a hash. Keys of type `String`, `Long`, `Integer` or `UUID`, and enum constants,
have a built-in hash; other keys need one of the two ways below, or their first use fails with an
`IllegalStateException`.

If the key class cannot or should not be changed, a hash provider can be configured. The supplied hasher computes the
hash from the values of the key. For any other key it returns `null`, and the cache hashes that key itself.

```java
DistributedCache<Key, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .withHashProvider((key, hasher) -> key instanceof Key k
                ? hasher.get()
                        .putUUID(k.getId())
                        .putLong(k.getVersion())
                        ...
                        .getHash()
                : null)
        .build();
```

Alternatively, the key class can implement the `Hashable` interface.

```java
public class Key implements Hashable {
    ...
    @Override
    public Hash getHash(Supplier<Hasher> hasher) {
        return hasher.get()
                .putUUID(this.id)
                .putLong(this.version)
                ...
                .getHash();
    }
}
```

Note: A key's hash must follow its `equals()`. Keys that are equal must have the same hash, on every instance. So put
exactly the values `equals()` compares into the hasher, no more and no fewer. A hash provider is asked before `Hashable`
and the built-in hash, so it can also hash such keys itself. A key it returns `null` for is hashed as without it. The
methods of `asMap()` that take any object, such as `get`, `containsKey` and `remove`, answer a key without a hash as
absent, as Caffeine does.

#### Serialization

Keys and values are serialized for the store, as bytes, text or JSON:

* **Bytes:** `ForySerializer`, the default for both, handles every type without configuration, using
  [Apache Fory](https://github.com/apache/fory). `JavaObjectSerializer` uses
  [Java Object Serialization](https://docs.oracle.com/en/java/javase/17/docs/specs/serialization/index.html).
* **Text:** `StringSerializer.ofString()`, `ofLong()`, `ofInteger()` and `ofUUID()` store those types readably.
* **JSON:** `JacksonSerializer` stores JSON as text, using [Jackson](https://github.com/FasterXML/jackson). With
  `storeAsNativeJson` set, it stores JSON in the store's own JSON type on MongoDB and PostgreSQL.

A custom serializer implements `ByteArraySerializer`, `StringSerializer` or `JsonSerializer`, for bytes, text or JSON.

```java
DistributedCache<Key, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .withSerializers(serializers -> serializers
                .withKeySerializer(new JacksonSerializer<>(Key.class, false)) // as text
                .withValueSerializer(new JacksonSerializer<>(Value.class, true))) // as the store's JSON type, if any
        .build();
```

Note: The byte serializers create whatever classes the stored bytes name, so whoever can write to the store chooses
them. If the store's access cannot be trusted, use `ForySerializer.allowing(...)` or
`JavaObjectSerializer.allowing(...)`. Only where the cached classes come from another class loader than the
library's, give the serializer that class loader: `withClassLoader` on Fory's builder, or `JavaObjectSerializer`'s
`withClassLoader(...)`. Reads otherwise fail with a `ClassNotFoundException`, or a `ClassCastException` between two
classes of the same name.

#### Negative caching

Negative caching remembers keys whose load found nothing (no value in the store, and the loader or mapping function
returned `null`) for the duration set with `withNegativeCaching(...)`, so that repeated requests for a missing key reach
neither the store nor the source. A value written through any instance ends the absence at once (without distribution,
only through the same instance); a value that appears in the source only is found once the absence expired. While
distribution is interrupted (see [Failures](#failures)), an absence is checked against the store, as copies are. An
absence belongs to the key: it answers every later load of it, whichever loader or mapping function that load would
call.

```java
DistributedLoadingCache<Key, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .withNegativeCaching(Duration.ofSeconds(30))
        .build(key -> loadExpensiveValue(key));
```

Note: Negative caching is off by default, as Caffeine caches no missing value.

### Distributed policy

`distributedPolicy()` gives access to the distributed side of a cache instance, as Caffeine's `policy()` does to the
local one: its synchronization state, how it learns of changes made elsewhere (`distributionMode()`) and remembers
absent keys (`negativeCaching()`), and its view of the store.

#### Synchronization state

`synchronizationState()` tells whether the instance is in step with the store, for example for a health check:

* `SYNCHRONIZED`: the store answers and changes made elsewhere arrive.
* `DEGRADED`: the store does not answer or changes made elsewhere do not arrive (see [Failures](#failures)); the
  instance recovers by itself.
* `CLOSED`: the cache instance was closed.

#### Store contents

`store().get(...)` and `store().getAll(...)` read the store directly, never the instance's copies, and keep nothing
they read: to see what the store holds, for example while diagnosing. Expired values are not returned, nor values the
instance cannot read (counted as `unreadableRowCount`), as for every read.

`store().entries()` reads every value the store holds for the cache as the stream is consumed, likewise never from the
instance's copies, and keeps nothing. The stream is weakly consistent: a value stored while it runs is returned once,
or at least once where the adapter's details say so (a key written again meanwhile can come again). A value written,
invalidated or expired meanwhile may or may not be returned. The order is unspecified. The stream reads in pages, one
short store call each, and holds nothing open, so it never needs closing, even when left unconsumed.

`store().estimatedSize()` returns the number of values the store holds for the cache, an estimate, as Caffeine's
`estimatedSize()` counts the instance's copies. It answers from memory and never waits, so it suits a metric. Where the
count is older than the size count interval, a call refreshes it in the background for the next call, from another
instance's count or by counting. So the calls set the pace, and the store counts at most once per interval for all
instances together, and not at all while nobody calls. The answer is the count as of about the previous call anywhere in
the cluster. It is empty at the first call and while the last refresh failed, such as while the store does not answer,
and the failure is logged. Empty never means 0. After an `invalidateAll()` the answer is 0 until the next count. After
`invalidateAllBeforeMark(...)` and `invalidateAllOlderThan(...)`, which keep the values written since, it is the last
count until the next.

`store().estimatedSizeNow()` counts the store now, on the calling thread, for a caller that needs the number once, not
for a metric. It takes up to the operation timeout and throws a `StoreException` if the count fails. Its count is shared
with `estimatedSize()` on every instance.

`store().mark()` takes a mark of the store's time, and `store().invalidateAllBeforeMark(...)` then drops every value
written before it, on every instance (with distribution), and keeps every value written since (the caches stay hot,
unlike after `invalidateAll()`). `store().invalidateAllOlderThan(...)` drops every value written longer ago than a
duration, at the time of the call.

#### Store bounds

`store().expireEverywhereAfterWrite()`, `store().expireStoreOnlyAfterWrite()` and `store().maximumSize()` adjust the
store's bounds at runtime, as Caffeine's `policy().expireAfterWrite()` and `policy().eviction()` adjust the local ones.
`store().expireEverywhereVariably()` writes a value valid for a time of its own, as Caffeine's
`policy().expireVariably()` does. Each is present only if the cache was built with that bound. Each applies to the
instance it is called on, so a change is made on every instance, for example from a configuration service. An expiry
everywhere lowered below the local `expireAfterWrite` takes it down too, and a longer one set later lifts it back, up
to the duration set.

### Distributed stats

`distributedStats()`, next to Caffeine's `stats()` and like them only recorded with `recordStats()`, counts the
instance's store, synchronization and maintenance activity. Caffeine's stats count a value found in the store as a miss
and a load, so their `hitRate()` is the rate of local hits and their load counts and times include the store reads; the
distributed stats count these values as `storeHitCount`, and the calls to the source alone as `sourceLoadCount`.

### Settings by goal

Which setting serves which goal; the rest can stay at their defaults:

| Goal                                                                                            | Setting                                                                                        |
|-------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------|
| Every value loaded from the source again at the latest a given time after its write             | the store's `expireEverywhereAfterWrite(...)`                                                  |
| A value valid for a time from its creation, however often it is updated                         | the store's `expireEverywhereAfter(...)` with `DistributedExpiry.creating(...)`                |
| A value valid for a time of its own, such as a token ¹                                          | the store's `expireEverywhereAfter(...)` with `DistributedExpiry.writing(...)`                 |
| A value valid until no instance read it for a time, such as a session                           | the store's `expireEverywhereAfter(...)` with `DistributedExpiry.accessing(...)`               |
| Local copies kept longer than the store keeps values                                            | the store's `expireStoreOnlyAfterWrite(...)`                                                   |
| Read values reloaded in the background, the old value served meanwhile                          | Caffeine's `refreshAfterWrite(...)` (a loading cache)                                          |
| Other instances' copies dropped on a write, read again on their next access (the default)       | `withDistributionMode(DistributionMode.INVALIDATE)`                                            |
| Other instances' copies replaced on a write, not dropped                                        | `withDistributionMode(DistributionMode.UPDATE)`                                                |
| Other instances' copies kept on a write, until they expire or are evicted                       | `withDistributionMode(DistributionMode.NONE)`                                                  |
| Other instances' writes seen after a given time, without distribution (`DistributionMode.NONE`) | Caffeine's `expireAfterWrite(...)`                                                             |
| Missing keys not looked up in the store and the source again and again                          | `withNegativeCaching(...)`                                                                     |
| Less memory per instance                                                                        | Caffeine's `maximumSize(...)`, `maximumWeight(...)` or `expireAfterAccess(...)`                |
| No local copies, every read from the store ²                                                    | Caffeine's `expireAfterWrite(Duration.ZERO)` with `maximumSize(0)`, `DistributionMode.NONE`    |
| A smaller store                                                                                 | the store's `withMaximumSize(...)`                                                             |
| The store's fixed expiry or maximum size changed at runtime                                     | `distributedPolicy().store()`: `expireEverywhereAfterWrite()` or `maximumSize()`               |
| A value written with a time of its own, other than the function's                               | `distributedPolicy().store()`: `expireEverywhereVariably().put(...)`                           |
| Values written before a point in time dropped at once, e.g. after a refill while serving        | `distributedPolicy().store()`: `invalidateAllBeforeMark(...)` or `invalidateAllOlderThan(...)` |

¹ Caffeine's `expireAfter(...)` can't expire such a value: it drops only the local copy, and the next read finds the
value in the store again. The store's `expireEverywhereAfter(...)` does: the store serves the value no longer after its
time, and every instance drops its copy then.

² Both are needed: the expiry keeps copies from being served, the size removes them from memory at once instead of at
Caffeine's next cleanup. Simultaneous reads of a key on one instance still share one read of the store, and an
asynchronous cache may return a read that just finished.

### Integrations

An integration lets a framework build, use or monitor the caches like its own. The framework's dependencies are
optional, like the drivers; each integration's details say what it covers and which versions it needs:

| Framework     | Integration                                                                      | Details                                                                                                               |
|---------------|----------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------|
| Spring        | `DistributedCaffeineCacheManager`, `DistributedCaffeineCacheMeterBinderProvider` | [Spring integration](src/main/java/io/github/oberhoff/distributedcaffeine/integration/spring/README.md)               |
| Micrometer    | `DistributedCaffeineMetrics`                                                     | [Micrometer integration](src/main/java/io/github/oberhoff/distributedcaffeine/integration/micrometer/README.md)       |
| OpenTelemetry | `DistributedCaffeineTelemetry`                                                   | [OpenTelemetry integration](src/main/java/io/github/oberhoff/distributedcaffeine/integration/opentelemetry/README.md) |

## Remarks

### Local and shared

* **Local only:** `estimatedSize()`, the sizes and iteration of `asMap()` and its sets, `stats()`, `cleanUp()` and
  what `policy()` reports concern only the copies of the instance they are called on, as do the synchronization state
  of `distributedPolicy()` and `distributedStats()`.
* **Shared:** every write and removal goes to the store, and with distribution to the other instances, whichever
  method makes it: also the sets of `asMap()` (such as `keySet().remove(key)` or `values().removeIf(...)`), the writes
  of `policy().expireVariably()`, and `invalidateAll()` or `asMap().clear()`.
* **Eviction and expiry:** Caffeine's act on the instance's own copies, the store's maximum size on the store alone;
  only the store's expiry reaches every instance (see [Introduction](#introduction)).
* **`asMap()` of an asynchronous cache, given a future that has not completed:** `putIfAbsent` and `replace` decide and
  return at once, as Caffeine's do. The value is written once the future completes, unless the key was written or
  removed in between. `compute`, `computeIfPresent` and `merge` wait for the future their function returns, since the
  decision is made in the store. They wait for at most the operation timeout, then throw a `CompletionException` and
  change nothing.
* **Removal listener:** it reports only the copies of its own instance. With distribution, that includes a copy dropped
  or replaced because of a change made elsewhere; another instance evicting its own copy is not reported here.
* **First reads:** an instance starts with an empty local cache and loads nothing ahead, so its first read of a key
  goes to the store, and later reads of it are local. To warm an instance up with many keys at once, `getAll(keys)`
  reads them in one call to the store.

### Consistency

* **Versions:** every write carries a version, so a racing write, a slow load or a change arriving late never replaces
  a newer value, neither in the store nor in a copy.
* **Outdated copies:** a copy can be outdated until the change reaches its instance, and at the latest until its local
  expiry or the store's expiry.
  <details><summary>Details</summary>

  A copy is outdated at most until the first of:
    * the change reaches its instance: within milliseconds with MongoDB, PostgreSQL and Redis, within about one poll
      interval with MariaDB and MySQL, and never if it is lost unnoticed on its way or the distribution mode is `NONE`;
    * its local expiry (Caffeine's `expireAfterWrite`, `expireAfterAccess` or `expireAfter`);
    * the store's expiry (not with `expireStoreOnlyAfterWrite(...)`): every copy expires on its own at the store's
      expiry after its value's write, in every distribution mode and also if a change never arrives.

  Without local expiry and store expiry, a copy whose change never reaches its instance stays outdated for good.
  </details>
* **Changes only through the cache:** the store's data belongs to the cache. A change made to it directly, by hand, by
  a script or by another application, is not guaranteed to reach the instances, so their copies may stay outdated;
  use the cache instead, such as `invalidate(...)` or `invalidateAll()`.
* **Atomic operations:** `compute`, `merge`, `putIfAbsent`, `replace` and similar methods are atomic across instances:
  they write only if the value they decided on is still current, and decide again otherwise. The caller usually waits
  for the store, in an asynchronous cache too.
* **Loads:** shared within an instance only, as in Caffeine. Instances missing the same key at once each call the
  source; the value written first is kept, and the others return it.
* **Invalidating everything:** an operation still running on another instance can write after `invalidateAll()` if
  the `invalidateAll()` reaches that instance only after the write.
  <details><summary>Details</summary>

  On the instance that calls it, an atomic `asMap()` method is atomic with `invalidateAll()`, and a load or a refresh
  writes nothing it based on a value from before it, unless that write was already on its way to the store. On another
  instance the same holds once the `invalidateAll()` has reached it, usually within milliseconds. An operation there
  that writes before then can keep its result: a load that read the source before the `invalidateAll()`, or an atomic
  `asMap()` method (`compute`, `merge`, `replace`, ...) that decided on a value present before it. Such a result may
  even be older than a write made before the `invalidateAll()`; it stays until the key is written again or expires in
  the store. With `DistributionMode.NONE` the `invalidateAll()` never reaches the other instances, so this holds for all
  their operations running at the time. Caffeine, too, leaves loads in flight during `invalidateAll()` undefined.
  </details>
* **Refresh:** `refreshAfterWrite` counts from when an instance got its copy, so a value is refreshed at an age of up to
  twice the duration. Instances refreshing a key at once each call the loader; the first result written wins.

### Failures

* **Store not reached when building:** the cache starts without it, as during an outage, and connects in the
  background; `withFailFast()` makes building fail instead.
  <details><summary>Details</summary>

  Misses load from the source, writes fail, and the state is `DEGRADED` until the store is reached. Values loaded
  meanwhile are checked against the store then. So an application restarted during an outage still starts, while a
  misconfiguration (a wrong host, a blocked network) shows as a `DEGRADED` instance rather than a failed rollout,
  unless `withFailFast()` is set. A store that answers but cannot be used (a schema that does not match, missing
  rights, wrong credentials) fails the build either way.
  </details>
* **Store not answering:** reads keep working, writes fail, and the instances recover automatically once it answers
  again.
  <details><summary>Details</summary>

    * Reads serve the copies held. A miss loads from the source, or stays a miss without one; a refresh calls the
      loader as usual. A loaded value is kept locally without being written, and checked against the store once it
      answers.
    * Atomic `asMap()` methods that would write nothing for a held key (`putIfAbsent` on a present key, `replace` or
      `remove` whose value does not match) answer from the held value.
    * Writes and removals fail with the unchecked `StoreException` (`io.github.oberhoff.distributedcaffeine.spi`); a
      removal drops the local copy first. `store().get` and `store().getAll` fail too. `AsyncCache.put(key, future)`
      cannot report the failure to its caller: the key is left absent, and the failure is logged. If a later put of the
      key fails while the future is pending, the asynchronous put stays in place. It is dropped, and that is logged,
      only if the later value may have reached the store or the future completed meanwhile.
    * Loads go on while writes fail because a loaded value comes from the source, so any instance can load it again,
      while a written value or a removal exists only in the cache: kept locally, it would be lost, or the other
      instances would serve the old value without an error.
    * After three failures in a row, calls to the store are refused at once instead of waiting, and one call per
      second checks whether it answers again (`refusedCount`, `guardOpenCount`). A write the store answers with a
      refusal, such as a value too large for it, fails alone and does not count as one of the three.
    * `distributedPolicy().synchronizationState()` cannot tell beforehand whether a write will succeed: `DEGRADED`
      also covers interrupted distribution, and the store can fail right after the check. A caller that must not fail
      catches the exception: `try { cache.put(key, value); } catch (StoreException e) { ... }`.
  </details>
* **Unknown write outcome:** if the store may or may not have applied a write, the key is dropped locally, and the
  write is either repeated or reported.
  <details><summary>Details</summary>

  This happens on a timeout or on a connection lost after sending. `put` throws a `StoreException` whose
  `isOutcomeUnknown()` is `true`, since repeating it could overwrite a newer value. The atomic `asMap()` methods repeat
  the write and throw only if they cannot recognize their own write (on stores that assign versions themselves, or
  when another write raced), since deciding again would apply the remapping twice. Loads and refreshes repeat the
  write.
  </details>
* **Distribution interrupted:** while changes made elsewhere stop arriving (a lost connection, failing polls on
  MariaDB and MySQL, or a silent connection the heartbeat notices), the store still answers, but an instance checks
  every copy it reads against the store, and all of them once changes arrive again. Its state is `DEGRADED` meanwhile.

### Deployment

* **Same configuration:** all instances of a cache need the same store bounds (changed at runtime on every instance,
  see [Distributed policy](#distributed-policy)), serializers and hashing. After changing the key or value
  classes, their serializers or the hashing, remove the stored values (`invalidateAll()`) or give the cache a new
  place; on PostgreSQL, a serializer storing another format always needs a new place.
* **Unreadable values:** a value an instance cannot read, such as one written with other value classes or
  serializers, counts as a miss: it is loaded again and the loaded value replaces it in the store, so the cache keeps
  working, at the cost of loads (logged, and counted as `unreadableRowCount`). While instances with different
  serializers run side by side, they may replace each other's values in turn. `asMap().containsKey(key)` checks only
  whether a value exists, so it answers `true` for an unreadable one.
* **Text values:** stored as UTF-8, so a write of text holding a lone surrogate (half of a character) fails.
* **Clocks:** keep them synchronized (NTP). Correctness does not depend on the instances' clocks; only with a store
  that takes the versions the instances propose, one running ahead makes other instances' writes of the same keys take
  one more round trip (`versionRefusalCount`, `clockAheadCount`). The values' times run on the store's clock. After a
  failover onto a server whose clock is ahead, each instance checks its copies against the new times. If the clock
  steps forward without a failover (an NTP correction), a copy may be served up to the step past its value's end.
* **Health checks:** keep the store and the cache's state out of liveness checks. A store outage is what `DEGRADED`
  is for: running instances ride it out, and instances restarted meanwhile start without the store.
  <details><summary>Details</summary>

    * A liveness check that fails while the store does not answer (a health indicator of its database included, or
      `synchronizationState()` checked) has the instances restarted one after another during an outage, for
      nothing. With `withFailFast()` none can be built again until the store answers, and the whole application goes
      down, although the running instances would have served their copies and loaded misses from the source.
    * Building waits for the store up to the operation timeout per check when the network drops packets rather than
      refusing the connection (a partition, a firewall): allow for it in a startup probe. Caches sharing a client
      wait once: those built within an operation timeout after one that waited start without the store at once.
    * Readiness may reflect what the application needs to serve requests, such as the loader's source. Leave the store
      out of it too if `DEGRADED` instances should keep receiving requests.
  </details>
* **CPU:** synchronization runs in background threads, so platforms that allocate CPU only while a request is handled
  (common for serverless deployments) need it allocated permanently.
* **Logging:** through `System.Logger`, under `io.github.oberhoff.distributedcaffeine`. Each message begins with the
  cache's name (the store, the place and the discriminator), or for a connection that serves several caches with the
  names of those caches or the database.

## Requirements

* Java 17 or newer.
* One of the stores, with its Java driver on the classpath (the drivers are optional dependencies, so only the one in
  use is needed):
    * MongoDB 4.4 or newer, as a replica set or a sharded cluster, with `org.mongodb:mongodb-driver-sync` (5.2 or
      newer).
    * PostgreSQL 9.6 or newer, through a data source, with `org.postgresql:postgresql` (42.7.6 or newer).
    * Redis 6.2 or newer, Valkey 7.2 or newer, Dragonfly 1.4 or newer, or Kvrocks 2.16 or newer, with
      `io.lettuce:lettuce-core` (7.8 or newer), `redis.clients:jedis` (8 or newer) or `org.redisson:redisson` (4 or
      newer).
    * MariaDB 10.2 or newer with `org.mariadb.jdbc:mariadb-java-client` (3 or newer).
    * MySQL 5.7 or newer with `com.mysql:mysql-connector-j` (8 or newer) or `org.mariadb.jdbc:mariadb-java-client` (3.1
      or newer).
* Only if `JacksonSerializer` is used: `tools.jackson.core:jackson-databind` (3 or newer) on the classpath, optional
  like the drivers.
* Only if an integration is used: its framework's dependencies, in the versions its details name (see
  [Integrations](#integrations)), optional like the drivers.

## Installation

Go to
[Distributed Caffeine on Maven Central](https://central.sonatype.com/artifact/io.github.oberhoff.distributed-caffeine/distributed-caffeine),
select your preferred build tool, copy the snippet provided and paste it into your project at the appropriate location.
Then add the driver of your store (see [Requirements](#requirements)).
