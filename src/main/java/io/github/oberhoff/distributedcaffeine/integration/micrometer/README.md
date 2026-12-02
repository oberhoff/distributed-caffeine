# Micrometer integration

Details of the Micrometer integration, listed in the [main README](../../../../../../../../../README.md#integrations).

`DistributedCaffeineMetrics` binds all of a cache instance's metrics to a Micrometer registry in one call, local and
distributed, under one cache name and the same tags:

```java
DistributedCaffeineMetrics.monitor(registry, cache, "products", "region", "eu");
```

It works the same for an asynchronous cache. With Spring Boot, the caches of `DistributedCaffeineCacheManager` are bound
without this call (see the [Spring integration](../spring/README.md#metrics)).

## Local metrics

The local metrics are Micrometer's own for Caffeine (`CaffeineCacheMetrics`): `cache.gets`, `cache.puts`,
`cache.evictions`, `cache.size` and the others. Dashboards built for Caffeine read them unchanged. They keep Caffeine's
meaning: a value found in the store counts as a local miss and a load (see
[Distributed stats](../../../../../../../../../README.md#distributed-stats)).

## Distributed metrics

The distributed metrics count from `distributedStats()`. Each meter's description names what it counts. The ones a
dashboard or an alert watches are always bound; those of a feature only where the cache was built with it, so that
none stays zero for good.

| Meter                                             | Tags                                                           | Counts                                             | Bound                          |
|---------------------------------------------------|----------------------------------------------------------------|----------------------------------------------------|--------------------------------|
| `cache.synchronization.state`                     | `state`: `synchronized`, `degraded`, `closed`                  | 1 for the current state, 0 for the others (gauges) | always                         |
| `cache.store.size`                                |                                                                | estimated number of values in the store (gauge)    | always                         |
| `cache.store.reads`, `cache.store.writes`         |                                                                | store calls and their time (timers)                | always                         |
| `cache.store.gets`                                | `result`: `hit`, `miss`                                        | keys a load found in the store, or not             | always                         |
| `cache.source.loads`                              | `kind`: `load`, `reload`                                       | keys loaded from the source                        | always                         |
| `cache.store.failures`, `cache.store.guard.opens` |                                                                | failed store calls, calls held back after them     | always                         |
| `cache.store.unreadable.rows`                     |                                                                | rows that could not be deserialized                | always                         |
| `cache.clock.ahead`                               |                                                                | versions more than a minute ahead of the clock     | always                         |
| `cache.messages`                                  | `kind`: `written`, `invalidated`, `expired`, `invalidated_all` | messages received                                  | with distribution              |
| `cache.copies.dropped`                            | `cause`: `written`, `invalidated`, `expired`                   | copies dropped for a change elsewhere              | with distribution              |
| `cache.gaps`                                      |                                                                | messages possibly missed                           | with distribution              |
| `cache.interruptions`                             | `cause`: `lost`, `silent`                                      | delivery reported lost, or found silent            | with distribution              |
| `cache.population.reads`                          |                                                                | copies replaced                                    | in `UPDATE` mode               |
| `cache.negative.hits`                             |                                                                | loads answered by negative caching                 | with negative caching          |
| `cache.store.maintenance`                         | `kind`: `expired`, `pruned`                                    | values the instance's maintenance removed          | with an expiry, a maximum size |
| `cache.store.renewals`                            | `result`: `renewed`, `refused`, `failed`                       | values' times renewed after reads                  | with a `DistributedExpiry`     |
| `cache.store.expiry.reads`                        |                                                                | keys a put read first for the `DistributedExpiry`  | with a `DistributedExpiry`     |

`cache.interruptions` tells the two causes apart: `lost` where the store's feed reported it (a connection broken,
polls failing too long), `silent` where the heartbeat found it (messages stopped arriving without an error, or its
checks were refused), which points at a connection left hanging.

The other counts explain what happened rather than show it, and have no meter: unconditional and conditional writes,
conflicts, version refusals, unknown outcomes, refused calls, ignored messages, revalidations and uncached loads. Read
them from `distributedStats()` where needed.

The counts are recorded only if the cache records stats (`recordStats()`), as with Caffeine. Without it, the distributed
counts are not bound, only `cache.synchronization.state` and `cache.store.size`, and Micrometer logs a warning about its
own meters. Every meter carries the tag `cache` with the cache's name. `cache.synchronization.state` serves alerts,
for example on `cache.synchronization.state{state="degraded"} == 1`.

`cache.store.size` is `store().estimatedSize()`. A scrape takes the last count from memory, so it never waits for the
store, and refreshes it in the background for the next scrape. So a scrape reports the count as of about the previous
one, and the store counts at most once per size count interval (`withSizeCountInterval`, a minute by default) for all
instances together. The gauge reports NaN at the first scrape, while the last refresh failed because the store does not
answer or the count fails (logged), and once the cache is closed.

## Lifecycle

The meters hold the cache weakly, so binding it keeps no discarded cache in memory. After `close()` they keep answering
with the cache's last counts and the state `closed`, so a scrape does not fail on a closed cache whose meters are still
registered.

## Versions

`io.micrometer:micrometer-core` 1.14 or newer (see [Requirements](../../../../../../../../../README.md#requirements)).
