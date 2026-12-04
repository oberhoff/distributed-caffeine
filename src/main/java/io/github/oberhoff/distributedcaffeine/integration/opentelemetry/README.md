# OpenTelemetry integration

Details of the OpenTelemetry integration, listed in the [main README](../../../../../../../../../README.md#integrations).

`DistributedCaffeineTelemetry` registers all of a cache instance's metrics with OpenTelemetry in one call, local and
distributed, under one cache name and the same attributes:

```java
DistributedCaffeineTelemetry telemetry = DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products",
        Attributes.of(AttributeKey.stringKey("region"), "eu"));
```

It works the same for an asynchronous cache. It is for applications that use OpenTelemetry without Micrometer: with
Micrometer, the [Micrometer integration](../micrometer/README.md) reaches OpenTelemetry through Micrometer's OTLP
registry.

The instruments are asynchronous: one callback reads them all at a collection, from one snapshot of the counts, so that
they agree with each other, and none is recorded on the cache's own path. They belong to the instrumentation scope
`io.github.oberhoff.distributed-caffeine`, with the library's version.

Every name, of the instruments and of their attributes, is in the library's own namespace, `distributed_caffeine.`, as
OpenTelemetry's naming guidelines ask of names outside its semantic conventions. So they differ from the names the
Micrometer integration sends. Every value carries the attribute `distributed_caffeine.cache.name` with the cache's name,
and every count its unit (`{call}`, `{key}`, `s` and the others).

## Local metrics

OpenTelemetry has no instrumentation of Caffeine, so the integration reports Caffeine's own stats too. They keep
Caffeine's meaning: a value found in the store counts as a local miss and a load (see
[Distributed stats](../../../../../../../../../README.md#distributed-stats)).

| Instrument                                                                           | Attributes                                          | Counts                                               |
|--------------------------------------------------------------------------------------|-----------------------------------------------------|------------------------------------------------------|
| `distributed_caffeine.cache.gets`                                                    | `distributed_caffeine.result`: `hit`, `miss`        | lookups that found a copy, or not                    |
| `distributed_caffeine.cache.loads`, `distributed_caffeine.cache.load.time`           | `distributed_caffeine.result`: `success`, `failure` | loads, and their time in seconds                     |
| `distributed_caffeine.cache.evictions`, `distributed_caffeine.cache.eviction.weight` |                                                     | copies evicted, and their weight                     |
| `distributed_caffeine.cache.size`                                                    |                                                     | copies this instance holds (up-down counter), always |

## Distributed metrics

The distributed metrics count from `distributedStats()`, in the tiers of the Micrometer integration. Each instrument's
description names what it counts. The ones a dashboard or an alert watches are always registered; those of a feature
only where the cache was built with it, so that none stays zero for good.

| Instrument                                                                      | Attributes                                                                          | Counts                                                      | Registered                     |
|---------------------------------------------------------------------------------|-------------------------------------------------------------------------------------|-------------------------------------------------------------|--------------------------------|
| `distributed_caffeine.synchronization.state`                                    | `distributed_caffeine.synchronization.state`: `synchronized`, `degraded`, `closed`  | 1 for the current state, 0 for the others (up-down counter) | always                         |
| `distributed_caffeine.store.size`                                               |                                                                                     | estimated number of values in the store (gauge)             | always                         |
| `distributed_caffeine.store.reads`, `distributed_caffeine.store.writes`         |                                                                                     | store calls                                                 | always                         |
| `distributed_caffeine.store.read.time`, `distributed_caffeine.store.write.time` |                                                                                     | the store calls' time in seconds                            | always                         |
| `distributed_caffeine.store.gets`                                               | `distributed_caffeine.result`: `hit`, `miss`                                        | keys a load found in the store, or not                      | always                         |
| `distributed_caffeine.source.loads`                                             | `distributed_caffeine.kind`: `load`, `reload`                                       | keys loaded from the source                                 | always                         |
| `distributed_caffeine.store.failures`, `distributed_caffeine.store.guard.opens` |                                                                                     | failed store calls, calls held back after them              | always                         |
| `distributed_caffeine.store.unreadable.rows`                                    |                                                                                     | rows that could not be deserialized                         | always                         |
| `distributed_caffeine.clock.ahead`                                              |                                                                                     | versions more than a minute ahead of the clock              | always                         |
| `distributed_caffeine.messages`                                                 | `distributed_caffeine.kind`: `written`, `invalidated`, `expired`, `invalidated_all` | messages received                                           | with distribution              |
| `distributed_caffeine.copy.drops`                                               | `distributed_caffeine.cause`: `written`, `invalidated`, `expired`                   | copies dropped for a change elsewhere                       | with distribution              |
| `distributed_caffeine.gaps`                                                     |                                                                                     | messages possibly missed                                    | with distribution              |
| `distributed_caffeine.interruptions`                                            | `distributed_caffeine.cause`: `lost`, `silent`                                      | delivery reported lost, or found silent                     | with distribution              |
| `distributed_caffeine.population.reads`                                         |                                                                                     | copies replaced                                             | in `UPDATE` mode               |
| `distributed_caffeine.negative.hits`                                            |                                                                                     | loads answered by negative caching                          | with negative caching          |
| `distributed_caffeine.store.maintenance`                                        | `distributed_caffeine.kind`: `expired`, `pruned`                                    | values the instance's maintenance removed                   | with an expiry, a maximum size |
| `distributed_caffeine.store.renewals`                                           | `distributed_caffeine.result`: `renewed`, `refused`, `failed`                       | values' times renewed after reads                           | with a `DistributedExpiry`     |
| `distributed_caffeine.store.expiry.reads`                                       |                                                                                     | keys a put read first for the `DistributedExpiry`           | with a `DistributedExpiry`     |

OpenTelemetry's asynchronous instruments have no timer, so each of the store's call counts has its time beside it, as
an instrument of its own: their quotient is the mean time of a call.

`distributed_caffeine.interruptions` tells the two causes apart: `lost` where the store's feed reported it (a
connection broken, polls failing too long), `silent` where the heartbeat found it (messages stopped arriving without an
error, or its checks were refused), which points at a connection left hanging.

`distributed_caffeine.synchronization.state` reports every state at each collection, 1 for the instance's current one.
It is an up-down counter, as is `distributed_caffeine.cache.size`, since both add up across instances: the sum counts
the instances in each state (unit `{instance}`), or the copies. `distributed_caffeine.store.size`, the same count on
every instance, is a gauge.

The other counts explain what happened rather than show it, and have no instrument: unconditional and conditional
writes, conflicts, version refusals, unknown outcomes, refused calls, ignored messages, revalidations and uncached
loads. Read them from `distributedStats()` where needed.

The counts are recorded only if the cache records stats (`recordStats()`), as with Caffeine. Without it, only
`distributed_caffeine.cache.size`, `distributed_caffeine.synchronization.state` and `distributed_caffeine.store.size`
are registered.

`distributed_caffeine.store.size` is `store().estimatedSize()`. A collection takes the last count from memory, so it
never waits for the store, and refreshes it in the background for the next collection. So a collection reports the
count as of about the previous one, and the store counts at most once per size count interval
(`withSizeCountInterval`, a minute by default) for all instances together. The gauge has no value at the first
collection, while the last refresh failed because the store does not answer or the count fails (logged), and once the
cache is closed.

## Lifecycle

`monitor` returns the registration: its `close()` unregisters the instruments, for a cache closed before the
application ends. The cache's own `close()` does not: until then the instruments keep answering with the cache's last
counts and the state `closed`. They hold the cache weakly, so registering it keeps no discarded cache in memory; once
it is garbage collected, they report nothing. Register a cache once, under a name of its own or with attributes of its
own: OpenTelemetry takes values with the same attributes from two registrations as duplicates.

## Versions

`io.opentelemetry:opentelemetry-api` 1.15 or newer. The instruments carry no schema URL: it names a version of
OpenTelemetry's semantic conventions, which these names do not follow.
