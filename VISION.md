# Distributed Caffeine — vision

The design of the library, the decisions behind it and the work still open, kept current as the library is improved and
maintained. Measured by the experiments in `src/test/java/.../experiments`; what users need is in the README and the
adapters' READMEs. Open work, by kind and status: "Open work" below.

## Why this design

The instances do not keep their *contents* in step; they keep their *copies* correct. Each instance holds whatever
subset of keys it read, and a change made elsewhere only drops or replaces a copy it holds. Two facts make keeping
contents in step the wrong goal:

- Caffeine evicts per instance (W-TinyLFU decides from local access, access and variable expiry are local), so a
  distributed eviction would turn a local decision into a cluster-wide one.
- A value's age has to travel with it: a value read back from the store must not get a fresh lifetime, or it could
  circulate between an instance and the store for ever. So only a write sets a value's write time.

Keeping contents in step is also where a distributed cache's hardest defects come from (eviction echoes, races when
restoring, entries lost silently) and where most of its configuration would go. The lessons are kept as tests and as
the checklist under "Lessons checklist".

## Model

Two levels, as in JetCache:

- **L1** — a Caffeine cache per instance (internally an `AsyncCache` for every variant, see "Shared loads"). The
  user's Caffeine settings (size, weight, every kind of expiry, refresh, stats, listeners) work and stay strictly
  local; only weak and soft references are rejected. An instance holds whatever subset of keys it read.
- **L2** — a shared store (a MongoDB collection, a PostgreSQL table, a Redis keyspace, a MariaDB or MySQL table).
  Every row carries the value, its state, its **write time** and a **version** that orders writes per key. L2 has its
  own bounds: a maximum age counted from the write and a maximum size (oldest writes pruned first).
- **Distribution** — change streams, `LISTEN`/`NOTIFY`, Redis Streams, or polling (MariaDB, MySQL) carry
  invalidations (the default), optionally population, or nothing at all (`DistributionMode`, see "Distribution
  modes").

Operations:

| Operation                              | Behaviour                                                                                                                                                        |
|----------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| read                                   | L1 → L2 (only if younger than the maximum age) → loader / mapping function, then write L2 (conditionally) and L1; without a loader (`getIfPresent`) L1 → L2 only |
| refresh                                | source via `CacheLoader.reload`, then write L2 (conditionally) and distribute; never from L2                                                                     |
| write                                  | write L2, then distribute; L1 updated                                                                                                                            |
| invalidate                             | write L2 (removal), then distribute; L1 removed                                                                                                                  |
| local eviction                         | L1 only. Never distributed, never changes L2                                                                                                                     |
| received invalidation or expiry        | drop the key from L1                                                                                                                                             |
| received write, `UPDATE`               | **only if the key is held** and older: read the row (batched) and apply it; never adds a key                                                                     |
| received write, `INVALIDATE` (default) | drop the key if held                                                                                                                                             |
| `NONE`                                 | nothing is received: a copy changed elsewhere stays until Caffeine expires or evicts it                                                                          |

Two lifetimes, deliberately separate: Caffeine's expiry is local memory management, untouched by the library; the
L2 maximum age is how old a value may get anywhere. The store enforces it on reads and distributes it as an
expiry, so L1 copies are dropped too (see "Maximum age").

## Invariants

1. Correctness never depends on which keys an instance holds. Any subset is valid.
2. Local eviction (size, weight, expiry, reference) never produces a message and never changes L2.
3. L2 is the only shared state. Distribution is a hint to drop or replace a held copy, never the data of record.
4. A value older than the L2 maximum age is never served from L2 (checked in the query). L1 copies of it are
   dropped at the latest one pruning interval plus delivery later, however Caffeine is configured; with
   `DistributionMode.NONE` by Caffeine's expiry after write, which defaults to the maximum age.
5. Moving between levels never makes a value younger: only a write sets the write time; reading a row into L1
   never rewrites it, and an L1 copy is never written back.
6. Per key, an older write never replaces a newer one, in L2 or in L1, and a load overtaken by an invalidation or
   a newer write is discarded.
7. After any gap in distribution (reconnect, history lost, restart), held keys count as unconfirmed until checked
   against the store: reads check first, and a background pass drops what does not match (see "States and
   recovery").
8. Population never adds a key to an instance that does not hold it.
9. **Never late, then as little early as possible** (decided 2026-12-03): no instance serves a value past the end its
   store set for it (its own time, renewals included), as a late copy is a wrong answer. A copy ends early only where
   the store has lost or not yet got the time (a renewal failed, refused, late or lost, a dead instance), never in
   normal operation, and never at the cost of the first rule. Checked by the property test in its deterministic mode
   (`InternalPropertyTest#served`, confirmed copies against the in-memory store's row ends).

## Scope

In scope:

- feature parity with Caffeine's `Cache`, `LoadingCache`, `AsyncCache` and `AsyncLoadingCache` on every user-facing
  method, including `asMap()`, `synchronous()`, `policy()` and `stats()` (see "Feature parity with Caffeine")
- a distributed policy next to Caffeine's `policy()`: the synchronization state and a view of the store
  (`store().get`/`getAll`, its bounds at runtime, `mark()`, `invalidateAllBeforeMark`, `invalidateAllOlderThan`), and
  `distributedStats()` next to `stats()`
- a global `invalidateAll()`
- adapters behind a thin SPI: MongoDB, PostgreSQL, Redis (also Valkey, Dragonfly, Kvrocks; through Lettuce, Jedis or
  Redisson), MariaDB and MySQL
- distribution modes: `INVALIDATE` (default), `UPDATE`, `NONE`
- optional negative caching (a local set of recent misses)
- lifecycle: `build()` fails fast, `close()` (`AutoCloseable`)
- the store guard: a degraded state while the store does not answer, reads and writes guarded

Out of scope (and why):

- eviction distribution and contents synchronization: see "Why this design"
- an evicted tier and record statuses: a row is a value with a write time, nothing more
- configurable loading strategies: read-through L2 is always on
- a mode without a store: L2 is the model

## Configuration

As the README shows it, with every optional part:

```java
DistributedLoadingCache<Key, Value> cache = DistributedCaffeine.newBuilder(adapter)
        .withCaffeine(caffeine -> caffeine              // Caffeine's builder methods, one to one
                .maximumSize(10_000)
                .expireAfterWrite(Duration.ofMinutes(5)))
        .withSerializers(serializers -> serializers     // optional, default Fory; per cache
                .withKeySerializer(StringSerializer.ofString())
                .withValueSerializer(new JacksonSerializer<>(Value.class, true)))
        .withStore(store -> store
                .expireEverywhereAfterWrite(Duration.ofHours(1))
                .withMaximumSize(1_000_000))
        .withDistributionMode(DistributionMode.UPDATE)  // optional: INVALIDATE by default
        .withNegativeCaching(Duration.ofMinutes(1))     // optional: local set of recent misses
        .build(key -> source.load(key));                // a DistributedLoadingCache, AutoCloseable
```

No validation between Caffeine's expiry and the maximum age is needed: the maximum age is enforced independently
(see "Maximum age").

## How we work on it

The rules every change follows, beside the frame of "Positioning and the complexity budget":

1. **Robustness before performance.** Correctness under store failures and odd races comes before speed. A
   performance idea goes into "Open work" as *measure first* and is built only for a measured gap.
2. **The complexity is checked early.** Before a core mechanism is built, it is stated whether it gives a full
   guarantee or a partial one; for a partial one, "accept and document" is an option from the start. A core change
   counts as working only once the property test passes on every in-memory store profile. **Fault first:** what a
   mechanism assumes of the stores is a row of the fault catalogue (Testing) with a fault the tests inject before the
   mechanism is built, and a gap found gets its row and its fault before its fix (decided 2026-12-09).
3. **SPI changes are welcome while on 0.x.** Where changing the SPI makes a design cleaner or more usable (a default
   method that lets the core do the work for every adapter), it is proposed instead of worked around.
4. **Code comments explain the critical parts and the hard-won decisions,** so that the code reads without this
   document.
5. **Driver versions are named in the README's Requirements only** (majors or minors), the frameworks' versions of an
   integration in that integration's README only ("Versions"), which the Requirements point to. Exception messages
   name the artifact without a version; server version floors in a refusal ("Redis 6.2 or later") may stay.
6. **Before a change is done:** it compiles once with Error Prone (`-Werror`), the Javadoc builds, SonarQube reports no
   issue (a false positive suppressed with `@SuppressWarnings("java:S…")` and a reason), and IntelliJ's inspections are
   clean, the global ones included (unused declarations across the project and the like), which only a run over the
   whole project reports, not a check of the files changed. `src/test/scripts/quality-checks.sh` runs the three locally,
   without an account anywhere: SonarQube as a local server (the `sonarqube:community` image) whose default Java profile
   is set to "Sonar way comprehensive" (the server's own default has fewer than half its rules and misses most of what
   the IDE's SonarQube plugin shows), IntelliJ headless next to an open IDE, in directories of its own. No configuration
   of these tools lives in the repository; the findings accepted as known are listed in the script, each with its
   reason.
7. **Testing:** while working, the affected tests on the latest image of each store; the nightly full matrix on GitHub
   is the reference run, and local matrix runs fill the gaps of a change that needs them before the nightly. Each
   nightly's first-attempt failures go into the ledger ("Open work", Robustness, *Nightly failures*) before any is
   investigated; a race seen only on GitHub's runners is looped locally under conditions close to theirs
   (`ci-like-loop.sh`). A test whose premise is timing (a row that must stay young through a few calls) measures the
   premise and ends as inconclusive when a slow runner broke it (`Awaiting.assumeWithin`), rather than having its
   margins widened again.
8. **Documentation for users:** the READMEs name the level every time ("the store's …", "local (Caffeine's) …"),
   keep overviews free of method lists, say a thing once (in its own section), one point per sentence, the same words
   for the same thing in the READMEs and the Javadoc. Public Javadoc says what a method does, guarantees and throws,
   for a user, not the design (that goes into code comments); methods of Caffeine's interfaces keep Caffeine's text
   (`{@inheritDoc}`) and add only what differs; no "as {@link …}" in place of the text; every type carries `@author`.
   Until 1.0 the READMEs describe only what is: no migration stories or earlier versions, which go into the release
   notes. Two texts are kept word for word in two places: the README's opening on the Javadoc's start page
   (`src/main/javadoc/overview.html`), and the introduction's model of the two levels in the class Javadoc of
   `DistributedCaffeine`; `DocumentationTest` fails until both sides agree.

**Scripts** (`src/test/scripts/`, beside the tests and outside the build; each says in its header what it does and
how it is called):

- `quality-checks.sh`: the static checks of rule 6.
- `nightly-ledger.py`: the nightly runs' first-attempt failures by test, for the ledger (rule 7).
- `ci-like-loop.sh`: tests looped under conditions close to the nightly's: its JDK, a runner's CPUs, the host's other
  cores kept busy (rule 7).
- `baseline-summary.py`: a run of `linux-baseline.yml` as medians per metric ("The Linux baseline").

**With an AI agent** (any tool), the same rules, and these on top:

- **The maintainer commits and pushes.** An agent proposes a commit and makes it only when asked, each time anew (an
  earlier yes covers only that one); it never pushes branches or tags, nor creates refs through the API. Commits and
  pull requests carry no attribution of the tool (no `Co-Authored-By` line).
- **Uncommitted work is never thrown away in bulk:** no `git checkout`, `restore` or `reset` on files with changes;
  own edits are undone by editing again, and a scripted rewrite of many files backs them up first.
- **Long runs in the background,** with an estimate of their end, and the runs a change needs named when reporting.
- **Failures reported as they are:** a run that failed, a step skipped or a result not reproduced is said so; a
  finding is judged against the rules above (above all "never late" for the expiry) before it is called a defect.
- **Decisions stay the maintainer's:** a design change, new public API, a relaxed rule or a reversed earlier decision
  is proposed with its reasons and built once decided, and recorded here.

## Open work

What is left to do, by kind and status, kept current: done items leave the list, new ones join it. Each is judged on
its own, in the frame of "Positioning and the complexity budget". Status: *next*, a planned step; *in a later
release*, due once its condition holds; *measure first*, performance waiting for a measurement off Docker Desktop;
*waits for upstream releases*; *upstream reports*, ours to file, the user's call; *parked*, decided not now, with its
reasons; *on demand*, only if a user asks for it or hits it; *watch*, a failure seen once in a run and not reproduced,
acted on if it recurs. Done items move to History ("Built from the list of later work").

### Robustness

*Next:* **the assumption hunt** (decided with the user 2026-12-09, before performance or features): area by area,
each assumption the mechanisms make of the stores becomes a row of the fault catalogue (Testing) with a fault the
tests inject; what a fault breaks is fixed, and each area ends with a commit. After two or three areas: a review by
an agent without this document's context against the catalogue, and real-failover tests against the stores in
Docker (partitions and failovers with writes in flight) where the in-memory model is a guess. No outside reviewer
(the user's decision). Areas: expiry and the store's time (started), JDBC isolation and replication lag on reads,
serialization and format changes, the store guard and timeouts, the Hibernate and JCache semantics.

*Area 1, expiry and the store's time* (first pass 2026-12-09, from reading the code):
- holds: the ages of one read are measured at one instant (PostgreSQL `now()`, Redis `TIME` in the script, MongoDB
  `$$NOW` per command, MariaDB/MySQL `UTC_TIMESTAMP(6)` per statement);
- covered since 2026-12-09: maintenance against a failover restoring deleted rows, and renewals against a version
  reused for another value (the failover's gap revalidates by version and value);
- to build, fault first: a step back within the allowance on every wall-clock profile (only `postgresql-stepping`
  has one; MongoDB's time is a wall clock too, see "The clock"), a failover onto a server whose clock is behind by
  more than the allowance (showing the documented residual is the only damage), and the commit delay widened in some
  phases far beyond the allowance (real lock waits last seconds; the fault stops at 1 ms);
- to check: a row's end when the store's clock jumps forward (early) or back (late), against "never late".

*Open:* none (the heartbeat's exact versions built 2026-12-09, see History).

*Nightly failures* (the ledger, kept with every nightly): each test that failed in a nightly's first attempt, counted,
so that a failure is matched against what is known before anyone investigates it again, and a fix that recurs shows.
Collected from the runs' annotations and, for a job without one, its log (`src/test/scripts/nightly-ledger.py`); a run
deleted on GitHub drops out of its listing, so this table is the record. Kinds: *product*, the cache or a store wrong;
*test timing*, a premise of the test a slow runner breaks; *test model*, the test's own model of what is right racing;
*infrastructure*, no test ran. Since 2026-11-17, 20 nightlies, 8 of them with failures in the first attempt, all green
when rerun:

| Since 2026-11-17 | Seen | Last | Kind | Status |
|---|---|---|---|---|
| Maven Central refusing the jobs' downloads (HTTP 429), no test run | 9 jobs | 12-05 | infrastructure | fixed 12-07: resolved once before the groups |
| MongoDB 9.0.4 three-node, `without_a_majority…` (DEGRADED) | 2 | 11-28 | test timing | fixed 11-28: awaited, a second election allowed |
| MySQL 26, `CaffeineParity`, seeds 7 and 8 | 2 | 11-23 | test model | fixed 12-08: settling waits for refreshes |
| Valkey 9 Sentinel, `LettuceOutages.a_paused_store_starts…` | 1 | 12-02 | test timing | explained 12-07 (History) |
| In-memory, `InternalPolicyTest.emulated_fixed_expiration…` | 1 | 12-08 | product | fixed 12-08: a late echo counted as an access |
| MongoDB 9 sharded, `contract1_expire_announces_only_the_rows_it_expired` | 2 | 12-09 | test timing | fixed 12-09: subscribed before the writes |
| Redis 6.2 Cluster, `JedisFailover.a_write_lost_with_a_clock_ahead…` | 1 | 12-02 | product? | watch, below |
| PostgreSQL 9 and 12, property test, seed 4 | 2 | 12-09 | product? | watch, below; traced since 12-09 |

What it showed: half the failed jobs (9 of 18) ran no test; of the 10 test failures, 6 were the tests' own (4 timing
premises, such as a row that must stay young through a few calls or a failover finishing within a bound, and 2 of a
test's model), 1 a product bug found and fixed, 3 possible product races still open (two tests). Since 2026-12-09 a test
whose premise is that something stays young measures it (`Awaiting.assumeWithin`) and ends as inconclusive, skipped and
not failed, when the runner stalled past it, instead of having its margins widened once more; the contract tests'
young/old checks do. A row leaves the table once fixed and not seen for a month; its lesson stays in History.

*Watch:*
- **PostgreSQL 9 and 12, property test, seed 4** (nightly 2026-12-09, run 48233236307): in phase 20 an instance kept
  `k5#380` while the store held `k5#383`, on both versions alike. Both traces: the listening session terminated (the
  phase's fault), the three instances reconnected within 6 ms, the gap pass read k5 at 929 after the reconnect, and
  the next write of k5 (935) committed after that read, but its notification reached none of the instances.
  PostgreSQL documents that a new listener only gets extra notifications, never misses one, and reading the
  reconnect, the handover of the stream and the gap pass explained nothing; not reproduced locally (single server 9.6.5,
  12.0, 12 latest, every 12 topology, 25 repeats). The trace now names each listening connection by backend process
  id, when its LISTENs committed, when it ended, and which connection delivered each notification from which writer
  (`PostgresListener.observe`): if it recurs, it tells whether PostgreSQL sent the notification and our session lost
  it, or none arrived. Green on both versions in the rerun (2026-12-09), and looped close to the nightly's conditions
  (`ci-like-loop.sh`: JDK 17, the JVM told 4 CPUs, the host's other cores busy) on 2026-12-09 for 5 h: 349 runs each
  on 9 and 12 latest, all green; again overnight 2026-12-09/10 on develop a7b169d (the heartbeat's exact versions
  and the reset of the invalidateAll high-water mark in a gap among its changes) for 6 h: 238 runs each, all green.
- **MySQL 26 latest, `CaffeineParity`** (nightly 2026-11-23, run 45136195621): seeds 7 and 8 lost a key after a
  conditional write; green on rerun, not reproduced locally in 7 runs on the same 26.10.0 image with JDK 25. Read on
  2026-12-08: both failures followed a refresh in flight (`refresh(c)` in the async variant, `refreshAll([b, a])` a
  few steps before in the sync one), the key missing where Caffeine had it; Caffeine installs or removes a refresh's
  result in its own callback, which may run after the caller's future completed, on the store executor here and on
  the calling thread in the test's Caffeine, and the test's settling did not wait for it. It does since 2026-12-08
  (no refresh in flight in L1, `CaffeineParityTest#settle`), and the original variants then passed 100 seeds on MySQL
  26 locally (12 variants, JDK 25, the seeds 7 and 8 among them): most likely the test's race, not the cache's. If it
  recurs: reproduce on JDK 17, the nightly's.
- **Redis 6.2 Cluster, `JedisFailover.a_write_lost_with_a_clock_ahead_never_shadows_the_later_ones_below_it`**
  (nightly 2026-12-02, run 46925637289): "converges on kept, last lost", a cache keeping the write the failover lost.
  First seen. Not the Sentinel outage test's misreading (see History, 2026-12-07): this test describes the row under
  its hash. Read at the
  desk (2026-12-04): `converges` reads (`getIfPresent`), so the cache answered the lost value as a trusted copy for 60
  s; an unconfirmed one would have been checked and dropped (`check` drops a copy whose version the store lacks, also
  above the store's). So either no gap reached it after the failover, or a check confirmed the copy against the old
  primary; no path for either was found in the code (every way of the reader after the failover skips a number or
  breaks its read; the heartbeat, every 2 s here, finds a silent reader within seconds; reads after a role change are
  redirected to the new primary). The failure now tells which: the copy held, the store's value, the state and the
  stats (gaps, interruptions, revalidations kept and dropped). Looped locally on 2026-12-07 (develop e21406e, Redis 6.2
  latest Cluster, Jedis): 796 runs green in two loops side by side, the second as load (which brought the Sentinel
  outage test's failure out within 40 runs, see History). The failing nightly ran code from before 2026-12-04's
  heartbeat rule (two failed beats count as a missed one), which may cover the second way above: a cache left on a
  node that answers reads but takes no writes (not shown for this test). Looped again on 2026-12-09 close to the
  nightly's conditions (`ci-like-loop.sh`, beside the PostgreSQL seed-4 loop): 349 runs green, and overnight
  2026-12-09/10 on develop a7b169d for 6 h: 238 runs green. That develop also closed a path for the first way above:
  a reader whose stream position stood above a stream gone back in a failover resumed silently, skipping the new
  primary's entries until their numbers passed its position (`RedisFeed` now repositions and reports a gap), which
  the heartbeat could miss while other instances' beats at larger versions arrived (now only the own beat's exact
  version counts). Not shown to be this failure's cause. If it recurs: the failure's data first.
  The same night's MongoDB 4 and 6 three-node jobs failed before any test, Maven Central not answering for
  `central-publishing-maven-plugin`.
- **MongoDB 9.0.4 three-node, `without_a_majority_writes_fail_within_the_timeout_and_resume_once_it_is_back`**
  (DEGRADED; nightlies 2026-11-23 and 11-28, green on rerun): the failover's timing, a second election after the
  first write succeeds interrupting the feed once more; awaited since 2026-11-28, not seen since.

*In a later release:*
- **remove the cleanup of 0.7.x documents** on MongoDB (`MongoSchema#removeOldGeneration`, its test in
  `MongoAdapterTest` and the step in `MigrationExperimentTest`, the sentence in the MongoDB README; see "Schema
  markers and the reset", built 2026-11-07 as temporary) in a later release, once no rollout from 0.7.x is expected.

*Waits for upstream releases:*
- recheck Dragonfly's failover modes with later releases (recorded 2026-11-02, by the user: "check in future
  releases of libs and dragonfly"; see "Redis adapters", item 18). Not supported as of Dragonfly 2.0.2, Lettuce
  7.9.0, Jedis 8.0.2, Redisson 4.8.0: failover inside a Dragonfly cluster (Dragonfly's old primary answers
  `CLUSTER NODES` without itself for seconds after a takeover; Lettuce's refresh throws on that, Jedis's slot cache
  stays stale; Redisson rides it out) and Dragonfly behind Sentinel (undocumented by Dragonfly; a killed primary
  not always failed over). To recheck: a matrix entry `RedisClusterTests` with
  `RedisCluster.Kind.DRAGONFLY_REPLICATED` (the tests act as Dragonfly's operator), and one `RedisSentinelTests` on a
  Dragonfly image (`RedisSentinel` sets Dragonfly up already); run each a few times, with
  `-Dsurefire.skipAfterFailureCount=1` for the first failure;
- Redisson's silent-connection window (recorded 2026-11-02, left as it is by the user's choice, not to be
  forgotten): Redisson replaces a connection the network stopped carrying only when its ping fails
  (`pingConnectionInterval`, 30 s by default); commands time out within the cache's bound meanwhile, the cache
  serving what it holds. Documented in `RedissonRedis` (a shorter interval advised). Not possible without
  reflection: dropping the connection (no API), warning on a long interval (the server configs' getters are
  protected), setting it (the client is the user's). Revisit if Redisson offers either;

*Upstream reports (the user's call):*
- pgjdbc: a public way to read notifications without `processNotifies`' overhead (its 1 ms peek is hard-coded; see
  "PostgreSQL listening: pgjdbc's stream taken over");
- Dragonfly: `CLUSTER NODES` without `myself` mid-takeover ("Redis adapters", item 18);
- Kvrocks 2.17.0 crashing on `ROLE` while it resynchronises as a demoted replica ("Redis adapters", item 17).

*Parked:*
- the repair of loads, refreshes and atomic map methods racing `invalidateAll` (see "`invalidateAll`
  by the store's time", the repair): built and reverted 2026-11-05; options B (no hot path, a read per atomic
  method) and C (the control row checked in the store's write, free on Redis) recorded there. Narrowed since
  2026-12-05 to the delivery delay (an `invalidateAll` during a load counting as a removal, see History); the rest
  accepted until a user needs it, as Caffeine (loads), Redis, Hazelcast and FusionCache accept it for loads;
- size pruning in place instead of a silent delete (recorded 2026-10-29, for a later discussion; the silent delete
  was kept with a grace for young rows, see "In-memory store profiles", dimension 0, which leaves only a load
  slower than the grace): a pruned row keeps a marker, no value, state expired, at
  its own version (no new one), deleted later with the old tombstones. Holders of that version keep their copy
  (equal, never dropped), holders of an older one drop it (they missed its last write, which a poll now sees), a
  load's write on "missing" is refused by the marker, and the maximum size still holds (markers carry no value).
  Closes both limits; costs an update and a message per pruned row instead of a delete, and the contract of
  `pruneToSize` in every store. Deferred 2026-11-01: a message per pruned row on every instance for a rare case;
- the grace size pruning spares young rows (recorded 2026-10-29, for a later discussion; built as `max(4 s, 2 ×
  poll interval + 2 s if polled)`, see "In-memory store profiles", dimension 0): with a feed or without
  distribution it only protects slow loads, and 4 s leaves a load slower than that, meeting a cache that turns over
  its whole maximum size meanwhile, stale up to the maximum age. Longer (a minute)
  covers slower loads at the price of the store exceeding its maximum size by that much more while
  thrashing; or tied to something measured (the loads' durations);
- a periodic check of the local copies against the store, in case an announcement was missed (recorded
  2026-10-29, for a later discussion): today a copy goes by a message, a gap (feed or heartbeat), its local expiry
  (now at the store's maximum age at the latest, dimension 7) or size eviction; maintenance works on the store
  only. A check would bound a missed message by its round instead of the maximum age, at a version read of
  everything held per round. Deferred 2026-11-01: steady load on every instance for a rare case;
- **A deadline of the core's own for blocking store calls** (found 2026-11-09). Java sockets have no write timeout, so
  a driver writing through a blocking socket (the JDBC drivers, MongoDB's default transport, Jedis) cannot bound
  sending: a write too large for the socket's buffer, sent to a server that vanished without closing the connection,
  waits until the operating system gives up (about 15 minutes on Linux, `net.ipv4.tcp_retries2`). Seen in
  `MongoFailoverTest` (a 20,000-key `putAll` when the primary is killed: the thread stuck in the driver's
  `SocketStream.write`, the driver checking `timeoutMS` only after a write returns). MongoDB knows it
  ([JAVA-1269](https://jira.mongodb.org/browse/JAVA-1269), backlog since 2014;
  [JAVA-4664](https://jira.mongodb.org/browse/JAVA-4664); [JAVA-6302](https://jira.mongodb.org/browse/JAVA-6302)).
  Consistency holds (no lock held while writing; a late failure has an unknown outcome and drops the keys; a late
  arrival after a healed network is refused by its version if anything newer was written); what breaks is the
  bound on the caller's wait, so it is documented (`withOperationTimeout`, each adapter's Timeouts). The fix: run
  each blocking store call under a deadline (the operation timeout plus a margin) and, past it, fail the caller with
  an unknown outcome (the guard counts it) and leave the stuck thread to fail on its own, as Hystrix's thread
  isolation and Resilience4j's `TimeLimiter` do. Costs: a thread hop per store call (measure it, with platform and
  virtual threads), and a thread and pooled connection held until the operating system gives up. The Netty
  transports bound sending themselves (Lettuce, Redisson, MongoDB's `TransportSettings.nettyBuilder()`), but are not
  required of users.
  **Measured 2026-11-17** (`StoreDeadlineBenchmark`: the end-to-end benchmark direct, then every store call on a
  thread of a cached pool and on a virtual thread, waited for with a deadline; PostgreSQL 18, MongoDB 9, MariaDB 13 in
  local containers, both orders, the machine otherwise idle): on platform threads the hop stays within the noise
  between runs (latency within 10 %, throughput +1 to -7 %; one store measured direct in the two orders differs by up
  to 25 %); virtual threads somewhat worse (up to -10 %, once -23 % throughput on MongoDB). A first run with the
  machine busy, and the direct run always first, had suggested a cost of 10 to 20 %: the run order (JIT warm-up, data
  growing between runs) and the load, not the hop. So a deadline on every blocking store call, on platform threads,
  costs about nothing; to design before building: which adapters need it (the blocking ones), the threads a stuck call
  holds, and thread-bound context of the caller (a transaction bound to the user's `DataSource`).
  **Decided 2026-11-17: not built, documented instead** (option C). Designed: a core wrapper around the adapter's
  store, every adapter alike, a dedicated JVM-wide cached pool of daemon platform threads (not the user's store
  executor, which may be bounded), the deadline twice the operation timeout so that the drivers' own timeouts still
  report first, the stuck thread not interrupted. Its caveats outweigh the rare case: the documented bound becomes twice
  the timeout; every store call moves to another thread (a `DataSource` handing out the caller's transactional
  connection would be decoupled from the transaction, thread-local context lost); a call merely slow becomes an unknown
  outcome; stuck threads and connections are still held until the operating system gives up. The case is defused by
  configuration at its source, so each blocking adapter's README names the remedies: MongoDB's Netty transport, a lower
  `net.ipv4.tcp_retries2` (8, the lowest RFC 1122 allows, about 100 s), smaller batches. Revisit only if a user hits it.
  On Linux with 4 cores (third baseline run, 2026-12-08) the hop is no longer free: 25–35 µs a store call on platform
  threads, 50–80 µs on virtual ones, one-thread throughput 10–35 % lower ("Performance: the baseline on Linux"), one
  more reason against it.
  Found while designing: `PostgresStore`/`JdbcStore` commit a connection whose auto-commit is off, which with a
  `DataSource` handing out the caller's transactional connection (Spring's `TransactionAwareDataSourceProxy`) could
  commit the caller's transaction early. **Verified 2026-11-17** (an experiment with Spring 6.2 as a test dependency, both
  removed again; the regression test needs no Spring, see the plan): a `cache.put` inside a Spring transaction rolled back afterwards, the cache given a
  `TransactionAwareDataSourceProxy` over a Hikari pool: the application's row inserted before the put survived the
  rollback, the one after it did not, the cache's write stayed. `JdbcStore` (MariaDB, MySQL) commits the same way.
  Standard setups are not affected (a plain pool hands out a connection of its own; Spring's transactions bind a
  connection only for code asking through Spring); application servers with JTA forbid the commit on an enlisted
  connection, so there cache writes inside a transaction fail loudly instead. Joining the caller's transaction is no
  fix (the write rolled back while this instance holds it, and others have heard of it); nested transactions neither
  (savepoints commit with the outer transaction; PostgreSQL, MariaDB and MySQL have no autonomous ones). JDBC cannot
  tell whether a transaction is open (auto-commit off is also a legitimate pool setting); the databases report it in
  their protocols, pgjdbc exposes it (`getTransactionState()`), the MariaDB and MySQL drivers only internally.
  **Plan (decided 2026-11-17), built the same day:** the rule in the JDBC adapters' READMEs (a plain pool, never a
  transaction-aware data source); PostgreSQL refusing a borrowed connection with an open transaction, exactly and at no
  cost (`PostgresStore#requireNoTransaction`, for every operation and the schema check at start: pgjdbc's
  `getTransactionState()`, a connection not unwrapping to pgjdbc's left unchecked), with a `StoreException` that is no
  retry's business; `PostgresAdapterTest.a_connection_inside_the_callers_transaction_is_refused_and_the_transaction_left_alone`
  (a data source handing out one connection with an open transaction, as the proxy does inside one; mutation-checked). Not adopted: refusing known
  transaction-aware classes by name (brittle, incomplete, unusual among comparable libraries).

*On demand:*
- the property test's deterministic mode delivering messages, and running other operations, during a load's source
  call (recorded 2026-12-05): today each operation runs to completion and messages arrive between operations, so no
  race between a load and a message (a removal, a write or a clear elsewhere, a gap) is ever produced there, only in
  the threaded mode, which cannot check them exactly. Would give every such race random, replayable coverage, the
  narrowing of 2026-12-05 included; changes every seed's replay and the simulation's core, so a decision of its own;
- Redis `WAIT` as an opt-in (recorded 2026-11-02, left as it is by the user's choice, not to be forgotten): after
  each write, wait for N replicas (`withReplicaAcknowledgement(1, timeout)`), a write fewer confirm failing as
  outcome unknown. Narrows, not closes, the window in which a failover loses acknowledged writes (MongoDB writes
  with majority; Redis replicates asynchronously). Today a lost write is detected by every cache and dropped (a
  miss, never a wrong answer; tested, also with the old primary's clock ahead); only an application using the
  cache as the only copy loses data. Costs a round trip plus replica lag per write, and in a cluster per-node
  connections in all three bindings (`WAIT` has no key to route by). Only on demand;

### Performance

After the Linux baseline (see "Performance: the baseline"), each only if measured worth it.

*Next:*
- **The Linux baseline:** `EndToEndBenchmark`, `MissBenchmark` and the per-store experiments on Linux, against plain
  Caffeine as the floor. Runs on GitHub's runners (decided 2026-12-07; the one Linux host at hand, 1 core and 2 GB, is
  too small): `linux-baseline.yml`, by hand, one runner per group (in-memory with plain Caffeine, PostgreSQL, MongoDB,
  MariaDB and MySQL, the Redis servers), each running its classes several times, as neighbours on shared hardware
  vary: compare medians. Docker runs on Linux there, without Docker Desktop's VM; the store and the JVM share the
  runner's 4 cores, so not a real network yet. First run 2026-12-07 (see "Performance: the baseline on Linux"):
  quiet enough to decide on (most medians within 1–7 %), so no host of its own for the store for now. It decided the
  MariaDB and MySQL batch upsert (built, see History) and explained the Docker Desktop stall and MongoDB's write
  latency. Second run 2026-12-07 (same section), with the two scenarios the items below waited for, in
  `EndToEndBenchmark`: contention "10 hot keys, `putAll` of all 10 only" (concurrent batches on overlapping keys),
  and "store reads, threads rising" (`getIfPresent` of keys never written on 1 to 64 threads: ops/s, p50, p99). It
  confirmed the batch upsert and measured the pools; its runs, each on a runner of its own, landed on three CPU
  generations and differed by up to 2x, so the workflow runs a group's repetitions on one runner again (about 1 hour,
  without `ManyCachesExperiment`, JUnit tag `many-caches`: it counts calls, which Linux does not change). Third run
  2026-12-08 (same section), a group's runs on one runner again: the reference, most medians within 2–8 %. It points
  at the topics below, the first two flaws of the measurement itself (both fixed the same day; the next run measures
  with them).
  **What it is for from now on** (decided with the user 2026-12-08, after the fourth and fifth run): its first two
  aims are met, a picture on Linux without Docker Desktop's VM and the bottlenecks (the topics below); the third,
  following performance from run to run, it cannot serve: GitHub's runners came with at least four CPUs (AMD EPYC
  7763, 9V74, 9V45, Intel Xeon 8573C and 6975P-C), and the fifth run's MongoDB group, on a faster Intel than the
  fourth's, halved even the writes, which nothing had changed. So a change meant to affect performance is measured
  within one run, against a yardstick in the same JVM, and only that ratio is read: the hit path against plain
  Caffeine in one JMH run, the cache's store call against the store's own (the core's overhead), the variants of one
  change alternating in rounds (`MongoReadPathExperimentTest`), later the alternatives on the same runner (below). Run
  when such a change lands, not regularly. By default the experiments that serve that (`EndToEndBenchmark`, the miss
  split, the hit path, the MongoDB read path, about half the time); those measured for decisions taken
  (`StoreDeadlineBenchmark`, a deadline of the core's own not built; the refill; catching up after a gap) only with
  the workflow's input `everything`.

*Next, where the baseline points* (2026-12-08, the third run; in this order):
- **The benchmarks run with JaCoCo's agent attached** (found 2026-12-08): Surefire's `argLine` carries the
  `prepare-agent` goal's `-javaagent` into every test JVM and into the JMH forks (`HitPathBenchmarkTest`'s VM options
  show it), so every baseline so far ran instrumented, Caffeine's classes included. The store-bound numbers barely
  move (a probe per branch against a round trip of 150 µs and more); the in-memory and hit-path numbers do: plain
  Caffeine's hit 74 ns on one thread, 520–590 ns on four (the probe arrays, shared, written from every core). **Done
  2026-12-08:** `linux-baseline.yml` runs with `-Djacoco.skip=true`; the in-memory rows and the hit path of the
  runs before it tell the order, not the size, the fourth run's replace them (plain Caffeine 50–60 ns on four
  threads).
- **The first section of each store measured cold:** a hit held in L1 has a p50 of 8–11 µs in the first section of
  every benchmark class, 0.2–0.3 µs in the next ones of the same store (`StoreDeadlineBenchmark`'s direct run, the
  same benchmark on a fresh backend): the JIT's warm-up. So the microsecond numbers of the first tables (`get` held,
  the in-memory row throughout) are high. **Done 2026-12-08:** the JVM's first `EndToEndBenchmark` runs its
  operations once unreported before the table (the scenarios after it warm up for a second each anyway); with both
  fixes, on the M3 Pro, the first section's hit held in L1 takes 0.2 µs (8.8 before).
- **Store reads stop at the pool's size** (see "coalescing concurrent store reads" below): from 16 threads on
  PostgreSQL about 16,000 reads/s, MariaDB 20,000, MySQL 15,000, Jedis 17,000, Redisson 17,000–20,000, each queueing
  past its pool, while Lettuce, multiplexing, reaches 37,600 at 64. **Done 2026-12-08, the cheap part:** the
  PostgreSQL and the MariaDB and MySQL READMEs ("Connection pool") and the Redis README's Jedis entry say that the
  pool's size bounds the cache's concurrent misses and writes and what to size it by (the user's lever; every pool is
  the application's). Coalescing stays measure first until a user's load shows it.
- **MongoDB's reads, half of PostgreSQL's:** 2,400 reads/s on one thread (p50 410 µs against PostgreSQL's 205) and
  about 6,000 from 8 threads on (a third of PostgreSQL's), its server bound on the 4 shared cores. **Profiled
  2026-12-08** (`MongoReadPathExperimentTest`, the read built up a part at a time, and the store's read in place, on
  the M3 Pro, so ratios only): the core and the adapter add nothing (`MongoStore#read` 219–224 µs at p50,
  `getIfPresent` of an absent key 213–217 µs, the query alone about 220), and neither read concern majority, nor
  `$in` over the key and the control document, nor the causally consistent session per read costs measurably. The
  one part that does is the projection computing age, expiry and the hidden value from `$$NOW`
  (`MongoStore#projection`): on 8 threads 17,800 reads/s without it, 12,100 with it; projecting the fields as they
  are and `$$NOW` once, the age and expiry computed in the adapter, 14,500 (p50 220 → 203 µs). The rest is the
  server's own work per query. So one option, small and in the adapter only: that projection, an expired value then
  transferred and dropped by the adapter (rare: only rows past their age not yet deleted). About +20 % read
  throughput where the server is the bound. **Built 2026-12-08** (`MongoStore#READ_PROJECTION`, `#row`; `read`,
  `scan`, `readVersions` and pruning measure ages the same way): through the store on the M3 Pro, MongoDB 9, 8
  threads 11,000–11,900 reads/s before, 13,900–14,400 after, p50 224–234 → 206–223 µs; the MongoDB suites green on
  9 (single node, sharded) and 4.4.0. The next Linux baseline measures it. By version (the same
  experiment on MongoDB 4 to 9, 8 threads, reads/s without the projection / with it / `$$NOW` only): 4 19,200 /
  17,700 / 18,500; 5 18,700 / 17,200 / 18,200; 6 18,600 / 15,700 / 18,000; 7 18,300 / 16,900 / 17,900; 8 18,000 /
  12,200 / 14,800; 9 17,900 / 12,000 / 14,200. So the projection costs 8 % on 4, 5 and 7, 16 % on 6, a third on 8
  and 9, where even a projection computing nothing costs about 12 % (presumably MongoDB 8's fast path for simple
  lookups by `_id`, not taken with a projection; not verified).
- **Concurrent batches on MariaDB and MySQL:** of concurrent `putAll`s on 10 hot keys MariaDB refuses about 95 % of the
  writes (in memory 38–40 %, MongoDB 60–64 %, PostgreSQL and the Redis family none: they assign), and the batches per
  second vary between runs, MySQL 67 to 391, MariaDB 273 to 736 (PostgreSQL 1,400–1,900, the Redis family a steady
  3,000–3,500). **Counted 2026-12-08** (the scenario on MariaDB 13 and MySQL 26, the store's calls counted): no write
  failed, neither a snapshot conflict (1020) nor a deadlock; every refusal is a version refusal (MariaDB 93 % of the
  puts, MySQL 50 %), each refused key written again in the next batch. The cause: a `putAll` takes its versions from
  the clock when it starts (`clock.fresh()`), before it waits for a pooled connection and the rows' locks, so a batch
  of the other instance proposed later often commits first, and the earlier one is refused; the core then reads the
  rows and writes the keys above them (`clock.beyond`), so the earlier put lands on top after all. The outcome is the
  one a store assigning versions in commit order gives (PostgreSQL, the Redis family), at a read and a write more per
  refused key: under this contention about twice the writes. Not a fault, and the rate is not stable between servers
  or runs (how often batches overtake each other). An option if a user's load shows it: unconditional writes assigned
  in the store on MariaDB and MySQL as well (`GREATEST` of the proposed version and one above the stored, in the
  upsert), the refusal and its round trips gone; a change of the versioning profile (`jdbc`), so with the store
  contract's tests and the model checking.
- **MongoDB's batches:** `putAll` of 100 takes 14.0 ms in every run (the server's work, see above), and concurrent
  `putAll`s refuse 60–64 %: the numbers the two "MongoDB batches" options below waited for. Decided 2026-12-09:
  neither for now. The refusals are correct (the core retries a refused key as any refused write) and would end
  only as a store assigning versions would (see the batches on MariaDB and MySQL above), and parallel bulk writes
  gain only where the server has idle cores, which 4 shared cores cannot show; revisit with a user's load.
- **Kvrocks and Dragonfly on its defaults stall on one thread in single runs:** 18 and 117 reads/s against 1,938
  (Kvrocks), 6 against 2,979 (Dragonfly), the other thread counts of the same runs normal. In the fourth run Kvrocks
  did not stall, Dragonfly on its defaults did again (49 and 14 against 2,494): Dragonfly's own behaviour without
  `--lock_on_hashtags`, which its README section already advises (nothing to do in the library).

*Next* (decided with the user 2026-12-08; held back by the user on 2026-12-09, "no benchmarks yet"):
- **Benchmarks against the alternatives** (recorded 2026-12-08 with the user): the `EndToEndBenchmark` scenarios (hit,
  miss, write, propagation, contention, reads with the threads rising) run against each alternative through one small
  interface, in the same JVM and on the same runner, so that a user choosing sees the library next to what they would
  use instead. The comparable ones are near caches, a local cache kept current by a remote store, in this order:
  - first on the same store, against the Redis adapter: Redisson's `RLocalCachedMap` (a local cache and Redis,
    invalidated by pub/sub, the closest to this library) and Redis's client-side caching (`CLIENT TRACKING`, Redis 6
    and later, through Lettuce or Jedis);
  - then the data grids with a near cache: Hazelcast (its community edition) and Infinispan (a Hot Rod client with a
    near cache), where the grid is the store, not a database the application runs already;
  - as baselines: plain Redis (every read a round trip, what a local layer saves) and Caffeine with Redis pub/sub built
    by hand (what a team writes without a library).
  Speed alone would reward weaker guarantees, so every run reports them beside it: the time until another instance
  sees a write (as the benchmark's propagation), whether a value is ever served after a newer write elsewhere, what
  a reconnect loses, and whether a late write can overwrite a newer one (no versions). Each product on its documented
  defaults or its recommended setup, said which; setup and operation (a grid to run besides the database) named too.
  An experiment like the baselines until the results are understood; then, the licences checked before anything is
  published (Apache 2.0 for these, as far as known), the numbers go into the adapters' READMEs, each with the
  alternatives on its store, as relative numbers from one runner, never as absolutes.

*Measure first:*
- **Two readings from the Linux baseline runs** (left from 2026-12-08, see History; read in run 48268469273 on
  2026-12-09, JDK 25, three runs each, medians):
  - *MongoDB's propagation after the `put`'s return:* p50 847 µs (826, 974, 847), p99 5–90 ms, against about 90 µs
    locally and about 500 µs in Linux's third run; the other stores with a feed 270–580 µs. Slower only on the
    runner, likely its 4 shared cores (the server, the watcher and the worker waking on them). Still to measure with
    `MongoPropagationExperimentTest` in the MongoDB group, before anything is changed for it.
  - *The hit path against plain Caffeine* (`HitPathBenchmarkTest`, ns per hit): one thread, `Long` keys 79 against 54
    (1.5×), `String` keys 105 against 51 (2.1×, the 51 ns of the core's own as in the fourth run); four threads,
    `Long` 110 against 55 (2.0×), `String` 167 against 58 (2.9×). The core's share grows under contention, which
    plain Caffeine's does not: where it goes is the next question, if the hit path is ever worked on.
- **The heartbeat with many caches and instances** (worked out with the user 2026-12-09, not built): each instance of
  each cache beats once per interval (`InternalHeartbeat`), and every instance of that cache receives each beat, though
  only its sender needs it: caches × instances writes and caches × instances² deliveries per interval (50 caches on 20
  instances at 10 s: 100 writes/s, 2,000 deliveries/s). Only the caches' part is measured (`ManyCachesExperiment`, one
  instance, 2026-12-07). Without peers, with the store's own feed and an open SPI, the question is local to each
  instance: does its feed deliver what its command path sees. Two steps, in this order:
  - *Step 1, exact versions:* built 2026-12-09 ("Heartbeat: a silent feed is noticed by the core").
  - *Step 2, suppression with an exact read* (only once a measurement with several instances shows the deliveries
    matter): an instance that received a beat since its last tick reads the reserved row through its command path and
    expects that exact version among the beats received; otherwise it beats. About one beat per cache and interval:
    deliveries linear (the example: 5 writes/s, 100 deliveries/s, 95 reads/s, as many store calls as today), and a lost
    reserved row shows. Price: silence noticed within about three intervals instead of two (`withHeartbeatInterval`'s
    README promise; with the maximum age for the store only, the pruning grace from three intervals to four) and a
    less direct proof. Commands reach the primary in every adapter (checked), so the read sees what they see.
  - *Before building step 2:* its guarantee stated, and the property test's split (step 1's) passing with it.
  - *A limit:* an instance whose commands and reader both stay on a cut-off primary sees a consistent world; only peers
    or a store's own means (fencing, majority reads) notice it.
  - *Considered, not taken:* a beat per group of caches (commit order across channels, adapter-declared groups);
    filtering others' beats on the server (still quadratic in the server); read-first (slower than step 2); a store
    part and a feed part (the cross-check needs both; server identities are per store); a watermark over our versions
    (ordered per key only); a refused write as the confirmation (proves only "at least"); sequences per sender, "heard
    up to" per instance (message format, membership); the store's clock from `Row#age` (an age, not a time); fewer
    probes or a longer interval (robustness or bounds); own echoes as beats (little saved). No heartbeat without
    distribution.
- **the renewals' scan of every pending key** (`InternalRenewals#check`, recorded 2026-12-03): once a second, each
  check visits every key read since its last renewal to find the due ones, about 10–30 ms a second at a million active
  sessions per instance (estimated, not measured). If a measurement shows it matters, a `DelayQueue` of due times
  beside the pending map (the map stays the truth; a check drains what is due, `drainTo`, and skips entries renewed or
  replaced since): an insert per key and cycle, a check proportional to the keys due. Rejected for it: buckets by due
  second (a key due in a second already processed would need clamping against the check's progress, a race);
- coalescing concurrent store reads (recorded 2026-11-18, for later; performance, only if measured worth it): while a
  read of the cache is in flight, the single-key reads arriving on other threads (misses, read-throughs, revalidations
  on read) queue, and go as one batched `read` when it returns. Opportunistic, no batching window, so a lone read waits
  for nothing; the store's batched read exists already (`getAll`). Saves round trips and pooled connections where many
  threads read at once: the 8-thread throughput is store-bound (about 27,000 ops/s against millions in memory). Doubts:
  a pool runs reads in parallel already, so it gains only where the pool or the network is the bound; under moderate
  load a read waits for the one in flight first, which can be slower than its own round trip; a new core mechanism (the
  complexity budget), and each queued read keeps its own epoch and reservation. Measured on the Linux baseline
  (2026-12-07, "store reads, threads rising"): the pooled clients stop scaling at 8 to 16 threads (the benchmark's
  pools: 16 connections for PostgreSQL, MariaDB and MySQL, Jedis's default of 8) and p99 then grows with the queue, at
  64 threads PostgreSQL 10,600 reads/s at 37 ms, MariaDB 19,300 at 23 ms, MySQL 14,200 at 30 ms, Jedis 25,900 at 26 ms;
  Lettuce, multiplexing one connection, keeps scaling (Redis 51,700 at 2.1 ms). MongoDB stops at 8 threads with a pool
  of 100 (6,100 at 23 ms): its server, not the pool, on 4 shared cores. So it would help the pooled stores past their
  pool's size, where a larger pool is the user's simpler remedy; not built until a user's load shows it. If built, per
  client and table rather than per cache, the discriminator in the batched read: with many caches on one store (a region
  per entity in Hibernate, a cache per name in Spring) concurrent misses spread over the caches, and a queue per cache
  rarely has company (noted 2026-12-07, from `ManyCachesExperiment`). The writes' counterpart is write combining
  (below);
- write combining: concurrent single-key writes of one instance gathered into one batched store call, the writes'
  counterpart of read coalescing (above); only with a measured gap;
- striping the core's read-write lock between the atomic map operations and `invalidateAll` (recorded 2026-10-28):
  64 stripes by the key's hash, `invalidateAll` taking every stripe's write side in order. It spreads the read
  side's shared state over 64 cache lines; the gain is small while atomic map operations are store-bound
  (thousands per second per instance), so it waits for the benchmark (step 6). The stall around an
  `invalidateAll` (the atomic operations in flight draining, about one store round trip, at worst the store's
  timeout) stays the same with stripes;
- the cut-off remembered per instance instead of the control row read with every read (recorded 2026-10-28), only
  if the benchmark (step 6) shows the extra key matters (measured about +10–30 µs on a one-key PostgreSQL read;
  no round trip, it rides in the same batch):
  - needs an absolute time from the store: a read returning write times, or the store's "now" at the read, in
    place of the ages compared within one read (an SPI change);
  - the instance reads the control row once per `INVALIDATED_ALL` (the message carries its version, not its
    time), and again at start and after a gap or a loss; in `NONE` mode (no messages) it keeps reading it with
    every read;
  - it weakens a guarantee held now: a store read right after an `invalidateAll` elsewhere would serve rows from
    before it until the message arrives (store point 3 broken for `invalidateAll`), stale for the delivery
    delay, the bound already accepted for L1, now for store reads and loads too;
- **Async misses without a waiting thread** (measured, see "Cost of the direction" under Async variants). Decided
  2026-10-21: stay on Java 17 and the current design for now; until then, async users with many concurrent slow
  misses pass a virtual-thread executor themselves (`withStore(store -> store.withExecutor(...))`, Java 21+). Two options when it matters:
  1. **Virtual threads as the default store executor when the JVM has them** (detected at runtime, Java 21+): a few
     lines, no duplicated code, covers users who never set an executor. Check first that the drivers do not pin
     carrier threads in `synchronized` blocks on Java 21–23 (fixed in Java 24).
  2. ~~A non-blocking load path for the asynchronous caches~~: built 2026-10-21 (see Async variants).
- **A tie-breaker for equal versions, so that a check transfers no value again** (decided 2026-11-10). A version
  can repeat with other content after a failover that lost a write (dimension 4 of the in-memory store profiles), so
  a held copy is confirmed by its version and its value, compared serialized (`InternalCore#stillStored`): exact,
  free in normal operation, but a check after a gap or while delivery is interrupted transfers the value where it
  used to transfer the version only (100,000 held keys of 1 KB: about 100 MB instead of about 3 MB for the background
  pass after a gap). The two writes sharing a version always come from different instances (an instance proposes
  above every version it learned, its own writes' included), so anything telling writes apart breaks the tie: a
  128-bit hash of the serialized value (recomputed from the held copy, no memory per entry), or an ID drawn per
  instance or the Redis write's request ID (no hashing, but kept per entry and carried by reads and messages). Each
  needs a field per row and an optional one in `VersionsResult`; likely on Redis / Valkey only, the one store where
  the case occurs in practice (MongoDB's majority reads and writes rule it out; PostgreSQL's sequence repeats only if
  its own log record is lost too, unverified). Nothing in the store today breaks the tie (write time, stream counter,
  `xmin` and request keys are lost or repeat with the write). Measure the transfer after gaps first.

*Waits for upstream releases:*
- MongoDB 8's client-level bulk write with verbose results (recorded 2026-10-28): it reports per write whether it
  matched, as PostgreSQL's `RETURNING` does, so a write on a version whose document is gone would leave nothing
  behind (no tombstone, no announcement). Only on MongoDB 8.0 and later; worth it once 8.0 is the minimum, rather
  than as a second path beside the classic bulk write;

*Parked:*
- **MongoDB batches, two options** (recorded 2026-10-31; parked 2026-12-09, neither for now: see the Linux baseline's
  findings above, revisit with a user's load). A `putAll` is one unordered bulk write of `updateOne` upserts at the
  proposed versions, one round trip (step 5: 45.9 ms for 100 keys with 16 concurrent single writes before, about 19 ms
  on Docker Desktop; 13 ms on the Linux baseline, without the stall: the server's work on the 100 upserts, not the
  journal's flush). A bulk write returns no documents, so it cannot assign. Both only if measured worth it:
  - **refused keys retried in the store as single writes**: after the bulk write, each advance it refused is
    written again by `findOneAndUpdate`, which assigns and is never refused; one round trip per refused key
    instead of the core's read and write, and a MongoDB `putAll` never refused. Costs a second write path in
    `MongoStore#write` and a partly applied batch when the follow-ups fail. Worth it only if concurrent `putAll`s
    on overlapping keys refuse measurably (the benchmark's batch contention scenario, since 2026-12-07);
  - **large batches split into bulk writes in parallel** over the pool's connections: a batch is per row already
    (profile `mongodb`), so the guarantees stay; costs a thread pool or the asynchronous driver, a chunk size, and
    a batch failing in some chunks only. Worth it only if a batch measures server-bound off Docker Desktop: it does
    on Linux (13 ms for 100, the server's work), so it gains where the server has idle cores, which a contention
    scenario for batches would show.
- **A scan next to a feed, for catching up after a gap** (noted 2026-11-12; measured and parked 2026-11-24, see
  "Catching up after a gap"). A store offering both could answer `changedWithin(gap)` after a gap, so only the keys
  changed meanwhile are dropped (or, in `UPDATE` mode, read and replaced), instead of revalidating all held keys.
  Only within what the store still remembers: a gap longer than the tombstone retention, a start without the store or
  a failover that lost writes still needs the full revalidation, so an optimisation with a fallback; candidates
  PostgreSQL and MongoDB (write times, no repeated versions), not Redis. What it would save, the full check, measured
  as background work of 2.4 to 3.7 s at 100,000 held keys of 1 KB (100 store calls, 1 s of it pacing; about 100 MB,
  a second at 1 Gbit/s over a real network), on every gap only: not worth a new mechanism. It would even cost more
  where the window holds far more changes than the instance holds keys (a small L1 on a busy store after a long gap:
  the scan reads every change, not only the held keys), so it would need a limit falling back to the full check; and
  it trusts the store's write times to be complete for the window where the full check compares every copy. Revisit
  only with a deployment whose gaps cost measurably;
- write-behind for load results (proposed 2026-10-27): a loaded value is returned to the caller, and to the
  callers waiting on the same future, before its conditional write to the store has returned. The write follows
  in the background.
  - Saves one store round trip per miss on the caller's path. That matters little against a slow loader, but
    a lot with a slow store.
  - Safe, because a load result is not a user's write. Until the write returns, L1 holds it as unconfirmed, under
    the reservation. A conflict replaces or drops it, as now. Returning it early is a read linearized at the load,
    before a racing change.
  - Costs: other instances do not find the value in the store yet, so they load it themselves (see stampede
    protection across instances). A failed write leaves only the L1 copy, which is fine for a cache.
  - Not for user writes (`put`, `invalidate`, `compute`). Returning before the store confirms would break
    read-your-writes across instances, durability, and the conflict outcome of `compute`. At most an explicit
    opt-in with weaker, documented guarantees, together with write combining;
  - Designed and parked 2026-11-18: see "Write-behind for load results" under Decisions (only the owner answered
    early; the design points below were the first sketch, rejected there).
  - **Measured 2026-11-18** (`MissBenchmark`, experiments per store, local containers; one instance, one thread,
    fresh keys, the loader spinning 0, 1 or 5 ms, values of 3 B and 1 KB): the conditional write is one store call
    per miss and costs about as much as the read or more, 0.25 to 0.4 ms at a fast loader (PostgreSQL 18, MariaDB
    13, Redis 8), 0.7 to 0.8 ms on MongoDB 9 (majority, journaled); after a 5 ms loader both calls take two to three
    times longer (the connection idle meanwhile), the write 0.9 to 1.7 ms. Its share of a miss: over half at a
    loader of 0 ms (two thirds on MongoDB), 21 to 36 % at 1 ms, 13 to 23 % at 5 ms; the size of the value changes
    nothing. In memory 4 to 12 µs, 0.5 % at 1 ms. Docker Desktop's forwarding adds about what a network in one data
    centre would, so the shares should hold there; with a source slower than about 10 ms they fall below 10 %.
    Design points found before building (from `InternalCore#attempt` and `#writeLoaded`): the value must be held
    untrusted (`UNCONFIRMED`, dropped by any message) until the write returns, since later reads no longer wait on
    the load's future; the load's own echo may then drop it before the write's answer is processed; a refused write
    drops the copy instead of starting over (the caller has its value); the refill marks and the epoch apply to
    the held copy as to any;
- **Writes that do not wait, for the synchronous API** (an opt-in, recorded 2026-12-08 with the user, not decided): a
  `put`, `putAll` or `invalidate` updates the local copy and returns, its store write following in the background, as
  `AsyncCache.put` already lets a caller go on before the store answers. The question behind it: where an eventually
  consistent opt-in per adapter would buy speed. The library's knobs for that exist already (`DistributionMode.NONE`,
  staleness bounded by the local expiry; `INVALIDATE` reading nothing after a message; the poll interval on MariaDB and
  MySQL; the asynchronous API); this would be the one more.
  - Gain: a write costs microseconds on the caller's path instead of a store round trip (0.3 ms on PostgreSQL, about
    1 ms on MongoDB with its journal flush).
  - Costs: a failed write can no longer be thrown to its caller (logged and counted, the copy dropped or kept
    unconfirmed); another instance reads the old value a round trip longer; read-your-writes across instances, and
    the conflict outcome of `compute`, no longer hold for these writes (the atomic `asMap()` methods would keep
    waiting). Close to what the asynchronous API offers already, so worth it only for a user bound to the synchronous
    one; together with write combining (above), which it would make natural.
  - Rejected as the way to it: a weaker write concern per adapter, MongoDB's `w:1` in particular. It speeds up only
    the writer's call (0.55 ms against about 2 ms on the 1-core host, 2026-12-07) and slows propagation instead (change
    streams wait for the majority commit, which nothing forces then: 52 ms against 0.6 ms at p50, `MongoSchema`), and
    a write rolled back after a failover sends no change event, so instances would keep a value the store lost until
    its maximum age, a failure the core cannot see (unlike Redis's, which shows as a gap);
- **Refill while serving: the calling instance's own writes after the mark kept trusted** (noted 2026-11-17). After
  `invalidateAllBeforeMark` every copy is revalidated, also the ones this instance wrote after the mark, which are
  provably kept. A copy installed after the mark may still hold a row written before it (a read by traffic during the
  fill), so the install time does not tell; a flag per entry would (the local `nanoTime` the write was *sent* at, kept
  only if at least the clock allowance after the mark; replaced on any later install), at 8 bytes per entry on every
  cache and a walk over L1 at the call. Saves one batched read per 1,000 held keys on one instance: only with a
  measured cost. Related, also open: a future for the caller to wait until the local pass is done, and a pass reading
  versions only (see the tie-breaker below).
  **Measured 2026-11-17** (`RefillBenchmark`, experiments per store, local containers; 3 instances each holding every
  key, 90 % of them rewritten, small values): the call takes at most 10 ms whatever the size; the passes read each held
  copy once, 1,000 per read (300 reads for 3 x 100,000 copies), done after 1.7 s (PostgreSQL 18), 2.8 s (MongoDB 9),
  3.4 s (Redis 8) at 100,000 keys, of which 1 s is the pacing pause; the refill itself took 2.0 to 4.4 s. Hot afterwards:
  every rewritten key in `UPDATE` mode, the refilling instance's in `INVALIDATE` mode (the refill's messages dropped the
  others' copies before). Verdict: trusting the caller's own writes would save a third of the rows, about a second of
  background work at 100,000 keys: not needed. With values of 1 KB (same day): the passes at 100,000 keys took 2.9 s
  (PostgreSQL, +1.3 s), 3.9 s (Redis, +0.6 s), 3.0 s (MongoDB, +0.1 s), the refill itself 3.1 to 5.0 s, the call
  still at most 10 ms; in memory unchanged (1.4 s). A pass reading versions only would save at most that difference,
  background work, at about the refill's own cost: not needed either. Local containers: over a real network 100,000
  values of 1 KB are about 100 MB per instance, a second at 1 Gbit/s, still in the background. Both optimisations
  stay recorded, to revisit only with measurements from a real deployment.

- **The write telling what it replaced** (noted 2026-11-20, from the JCache draft; for every user; checked
  2026-12-01 in the code and against containers): an SPI extension of the write in three parts. (1) The result tells
  per write whether a value existed before, meaning what a read would show: a live value, not a tombstone, not older
  than the maximum age, not past its own expiry, not hidden by the control row. (2) It returns the old value. (3) Two
  conditions more, "only if a value exists" and "only if none exists" (any version), checked in the write.
  - **What it saves:** a held, trusted key is decided on its copy and written conditionally on its version, one round
    trip already. A round trip is saved only where the core reads first: `asMap().put(k, v)` on a key not held (read,
    then write; one write returning the old value), `asMap().remove(k)` held or not (a read confirms a held removal
    today; one tombstone returning the old value), `putIfAbsent` and `replace(k, v)` on a key not held (with the
    conditions of (3)). No gain for `replace(k, old, new)` and `remove(k, v)` (the core compares by `equals`, which no
    store does), `compute`, `merge` and `computeIfPresent` (the function needs the value first), nor for `Cache.put`,
    `invalidate`, `putAll` and the reads (one call already). For plain users that is the `asMap()` methods returning
    the previous value, mostly on keys not held; for a JCache provider also `getAndPut`, `getAndRemove`,
    `getAndReplace`, `remove(k)`'s boolean and created versus updated events.
  - **PostgreSQL 18:** `RETURNING old.state, old.value, old.version` in the upsert and the conditional update, inside
    the write's CTEs and for batches, `old IS NULL` for an insert; a refused write returns nothing. Everything a read
    checks, the control row included, can be decided in the same statement.
  - **PostgreSQL 9.6 to 17:** the old rows locked first in a CTE (`FOR UPDATE`), which must be the upsert's sorted
    source: as separate CTEs they run in no fixed order, the upsert changed the rows first, and `FOR UPDATE` skips a row
    its own statement changed (the old values came back empty). Under concurrent writes (two sessions, PostgreSQL 10 to
    18): a row updated meanwhile returns the other transaction's value, correctly; a key inserted meanwhile returns
    "not inserted" (`xmax <> 0`) with nothing locked, the old value unknown but detected, so the core reads. 9.6.5 fails
    the updated case with "ON CONFLICT DO UPDATE command cannot affect row a second time", 9.6.24 not (a fixed bug): to
    be taken as a refusal there.
  - **Redis (Valkey, Dragonfly, Kvrocks):** the write script reads every row (`HMGET`) before it decides, so it can
    return state, value and write time and read the control row in the same script. The result kept for a request sent
    again (the idempotency of the write) must then hold binary values, not today's comma-separated string.
  - **MongoDB 4.4 and 9:** for a single write, `findOneAndUpdate` returning the document before (`null` for an insert),
    the age computed by `$$NOW` in its projection as the reads do; an existing version at or above the proposed one
    ends in a duplicate key, the refusal. At the proposed version only: the version assigned with the server's floor is
    in the document after, so this path gives up the floor. The control row cannot be checked in the same call (an
    update pipeline has no `$lookup`): whether a row was hidden comes from what the core heard, the race accepted for
    updates in flight. Batches (`bulkWrite`) tell inserted from matched, not a tombstone from a value.
  - **MariaDB and MySQL: no.** `UPDATE ... RETURNING` exists from MariaDB 13 only (10.5 to 12 reject it) and returns
    the new values; the old ones caught in a user variable came back `NULL` once and right once (the order of
    evaluation is undefined); MySQL has no `RETURNING` (from its documentation, not run). The core keeps reading first
    there, so the extension is a capability a store may offer, with the read as the fallback. The conditions of (3)
    are another matter: a `WHERE` on the row's state and ages, or MongoDB's filter, checks them on every store.
  - **Cost:** a write variant in three adapters (two forms for PostgreSQL), the Redis request result made binary-safe,
    a second single-write path for MongoDB, the conditions of (3), and tests for each race above. Built with a JCache
    provider, or once a measurement shows the `asMap()` methods above matter: the share of these calls on keys not
    held, with today's `asMap()` tests as the reference.

*On demand:*
- **MongoDB's reactive-streams driver** was not measured against the sync driver (PostgreSQL's R2DBC was, and lost
  for statements). If it is reconsidered, measure it like the removed `PostgresJdbcVersusR2dbcExperimentTest`
  (writes, conditional writes, batched reads, same replica set) and check its dependencies; the SPI stays blocking
  either way.

### Features

*Next:* none decided (the metrics review done 2026-12-04, see History).

- **the change listener** (see "Change listener", parked 2026-11-23 by the user's decision): every instance's changes
  for an application to keep something of its own in step. Designed as far as the messages allow; parked because the
  key a listener wants is not in the messages (they identify a key by its hash), and every way to get it adds a
  mechanism or a caveat. A real use case decides between hashes and keys when it comes;
- with `DistributedExpiry` built (see "Built from the list of later work"), the JCache provider, which needs
  it and the store scan (built 2026-11-28, see "Inspection API", "The store's entries"): built first, they leave the
  provider mostly a mapping (see "JCache provider", "Reachable, in parts"). With both, listener events for other
  instances' changes stay the one functional gap to the near-cache JCache providers (Redisson's local caching,
  Hazelcast's and Infinispan's near caches), none of which delivers them without loss either; access expiry and
  statistics stay local as with theirs, and the differences left are of cost (two round trips for entry processors and
  keep updates, a database round trip for a miss or write);
- **a Quarkus extension** (see "Integrations", "Quarkus"): an artifact of its own, the one exception to the package
  rule, since a Quarkus extension has a runtime and a deployment module with build-time processing. First as a thin
  extension in JVM mode only, against Quarkus 4's build-time services (`CacheManagerInfo`); native images later, if at
  all (Fory generates code at runtime, and each driver has its own native configuration). Before designing it, read how
  `quarkus-redis-cache` and Redisson's extension implement the backend;
- **a Hibernate `RegionFactory`** in `...integration.hibernate` (see "Hibernate `RegionFactory`", designed
  2026-12-04): Hibernate's own plug-in point for its second-level cache, its soft locks one atomic `compute` each, a
  region cleared by its `invalidateAll`; the first of the integrations per framework once asked for. Its 50–200 regions
  per application meet "The heartbeat with many caches and instances" (Performance): its measurement with several
  instances, which decides step 2, before or with it;
- **the invalidation epoch** (`DistributedPolicy.Store#epoch()`, see "Hibernate `RegionFactory`", proposed 2026-12-05;
  recorded as a feature of its own with the user 2026-12-09): this instance's count of clears (the core's since change 1
  of "Narrowing the race by the epoch"), exposed opaque, per instance as `Mark` is, a getter over state the core keeps
  anyway. For code that loads first and writes later in two calls, where an `invalidateAll` in between lets a stale load
  land: the epoch noted at the miss, the write refused if it moved. Hibernate's `get` and `putFromLoad`; Spring's
  `@Cacheable` without `sync = true` (`get`, the method, `put`, on one thread, so the Spring integration can note and
  check it without any API of the user's changing) against an `@CacheEvict(allEntries = true)`; a user's own
  read-through by hand. Not needed where the core loads itself (`get(key, loader)`, Spring's `sync = true`, JCache's
  read-through): it closes the window there. Open only for the delivery delay of another instance's clear, the bound
  every change has. Built with the first integration that needs it, or when a user asks to guard writes of their own;
- **the store's time, public** (discussed with the user 2026-12-09, for the Hibernate `RegionFactory`'s timestamps and
  any code comparing times across instances without a clock of its own; see "Hibernate `RegionFactory`", "Timestamps
  from the store's clock"): `DistributedPolicy.Store#time()`, the store's time as an `Instant` to compute with, read
  with a round trip (`Store#time()`, the SPI's, which `mark()` reads already). Beside `mark()` on purpose, not merged
  with it: a `Mark` is an opaque token bound to its cache instance, for one job (`invalidateAllBeforeMark`), so that it
  is never compared with another clock; a getter on it would invite exactly that, and an opaque `time()` would be of no
  use to code that subtracts and compares timestamps. Two methods, one read underneath. The integration keeps its own
  offset from it (one per `SessionFactory`: the store's time against the midpoint of the read's round trip, Cristian's
  algorithm, its error at most half the round trip), renewed on its own schedule; after a failover the offset is stale
  until the next renewal, the servers' clocks normally apart by milliseconds (NTP) against Hibernate's 60 s lock
  timeout. Weighed and left for now (complexity without a need, as the shared size count grew step by step): an offset
  in the core, one per server shared by its caches and renewed by the heartbeat and after every gap, with a renewal of
  its own where no cache beats (no distribution). On demand: built with the Hibernate integration, or when another needs
  it;
- **a Micronaut integration** in `...integration.micronaut`, once asked for (see "Integrations", "Micronaut"): a
  `SyncCache` per configured cache, built through Micronaut's compile-time annotation processor in this library's
  build, Micronaut optional;
- **a JCache (JSR-107) provider** (see "JCache provider", designed 2026-11-20; moved from next to on demand on
  2026-11-23, the user's decision; its design paused 2026-12-01, see "Paused"): only if a user asks for JCache itself,
  with its per-instance parts documented. Jakarta EE, without a cache standard of its own, is the one framework left
  without an integration until then. When taken up, a spike against the TCK first, for the complete list of gaps;
- **CockroachDB** (planned 2026-11-02, see "CockroachDB adapter (planned, not built)"): the first distributed SQL
  database, chosen as the best fit (a native feed, versions assigned in one statement, no loss of committed writes on
  failover, PostgreSQL's wire protocol);
- an adapter per further SQL database (decided 2026-10-25 and 2026-11-02): no general JDBC adapter, since the SQL fits
  only where it happens to; `JdbcStore` takes a dialect per database, each with an adapter of its own, as MariaDB and
  MySQL have. Each needs its contract tests on that database;
- stampede protection across instances: one load per key cluster-wide, not only per instance (each instance
  already shares its loads through Caffeine's `AsyncCache`, see "Shared loads"). FusionCache has it as an opt-in
  distributed locker (a Redis lock), for efficiency, not correctness ("don't use the distributed stampede protection
  as a locking mechanism"; checked 2026-11-18): of 100,000 requests on 10 nodes, at most 10 loads per-node, 1 with
  the locker;
- tags: entries written with tags, and an invalidation of every entry of a tag (FusionCache's `RemoveByTag`, checked
  2026-11-18: a marker entry with the time of the call, entries created before it hidden on read, tags looked up
  lazily, untagged entries paying nothing; coherent across nodes only with its backplane). Here it would be a cut-off
  per tag, the control row of `invalidateAll` per tag, and a tag set per row; it goes beyond Caffeine's API. A use:
  everything of one tenant or one aggregate at once;
- fail-safe, an opt-in: when the loader fails, serve the last value past its maximum age for a bounded time instead
  of throwing (FusionCache's fail-safe: a maximum duration in total and a throttle before the source is asked again;
  cache2k's resilience policy: a loader exception suppressed for a window while a previous value exists; both checked
  2026-11-18). It contradicts the maximum age as a bound, so only as an explicit, documented weakening;
- loader timeouts, soft and hard: a slow loader answered with the last value after a soft timeout while it completes
  in the background, a hard timeout failing the call (FusionCache's factory timeouts with background completion,
  checked 2026-11-18). Close to `refreshAfterWrite`, which covers held keys; new for misses and expired values;
- a fourth distribution mode, `UPSERT` (replicate): a write elsewhere puts the key into every instance's L1, not
  only into the holders'. This breaks invariant 8 knowingly and only in this mode.
  - Cost: N store reads per write with N instances, because messages carry no values. L1 is polluted by keys that
    are never read here, and W-TinyLFU may reject them anyway.
  - Use case: small, read-mostly data that every instance needs.
  - The cheaper alternative to weigh first: a warm-up (`getAll` or a `warmUp(keys)`) plus `UPDATE`.
  - Reviewed 2026-11-05, not built: messages alone cannot make every instance hold every key. A new instance only
    gets the keys written after its start, and after a gap an instance knows which of its own keys to check, but
    not which keys it missed. A correct replicated mode needs a full load at start and a full resync after every
    gap: a store scan (a new SPI operation) and recovery around it, as Hazelcast's Replicated Map and Infinispan's
    replicated mode do (Redisson's `SyncStrategy.UPDATE` inserts best-effort only, with `preloadCache()` as a
    manual call). Against the warm-up plus `UPDATE`, it saves only the first read of a key created elsewhere (one
    store read per instance), at N reads per write. If a use case comes (small reference data every instance
    needs), designed as a replicated cache with full load and resync, not as a fourth message mode;
- a warm-up: filling L1 at startup, from given keys (`warmUp(keys)` or `getAll`) or from the store's most recent
  rows (by the write-time index). With `UPDATE`, the warmed keys then stay current. It is useful on its own, and it
  is the cheaper alternative to `UPSERT`. Given keys work today: `getAll(keys)` reads them in one bulk store read
  and loads only the missing ones. From the most recent rows (reviewed 2026-11-05, not built): a new store
  operation reading the newest N rows by that index; it fills L1 with recent writes rather than hot keys (the
  store knows no access frequency, and Caffeine's admission may reject them), and instances starting together
  read N rows each at once. Another form, Hazelcast's near-cache preloader (checked 2026-11-18): the client stores the
  keys (not the values) of its near cache to a local file in intervals and loads them again after a restart, so the
  instance gets back its own hot keys, which the store cannot know. Built only on demand: without it, the first access
  per key costs one store read;
- caches of different serializers in one PostgreSQL table (recorded 2026-10-31, for later): today a table's `key`
  and `value` columns take the type of its first cache's formats (`bytea`, `text`, `jsonb`), and a cache of other
  formats is refused at start. One column per format (`key_bytea`, `key_text`,
  `key_jsonb`, the same for `value`), each cache filling the pair of its formats, would allow it and keep `jsonb`
  queryable; it costs six sparse columns and the format in every statement and read. Rejected: everything as
  `bytea` with a format column (`storeAsNativeJson` meaningless on PostgreSQL), everything as `jsonb` (base64 for
  binary, a parse per access of the default format). Only if sharing a table is asked for (one table per
  application); MongoDB has no such limit;
- Garnet (recorded 2026-11-02, for later, only on demand; see "Redis adapters", item 15): it has no streams (every
  stream command listed as not supported), runs scripts only with `--lua`, and atomically only with
  `--lua-transaction-mode` (off by default; without it a script locks nothing, which every write script relies
  on). Everything else the scripts call works there (checked on 2.2.5: `TIME`, hashes, sorted sets, `INCR`,
  `SET … PX`). Verified there as well: `PUBLISH` from a script reaches subscribers; keyspace notifications
  (`notify-keyspace-events`) and client tracking (`CLIENT TRACKING`) do not exist. Two ways, either needing the
  transaction mode required and checked (the probe cannot see atomicity):
  - **polled** (`ChangeScan`, as the JDBC adapter on MariaDB): the write scripts without `XADD`, and one script
    ranging over the sorted sets of values and dead rows by write time, which exist already. Simplest; changes
    arrive within the poll interval, every instance scans each interval;
  - **a feed of a sorted set and pub/sub**, the same guarantees as the stream: the write script adds each entry to
    a sorted set scored by its number (from the counter, as now), its member the entry (hash, version, kind,
    number), and publishes the number on the cache's channel as a wake-up only; a reader waits for a wake-up (or
    a second, as `XREAD BLOCK` does) and reads the entries above its number (`ZRANGEBYSCORE`), so a lost wake-up
    costs at most a second, a skipped number is a gap, and trimming (`ZREMRANGEBYSCORE`, by number, with a time
    index if by age) is a gap too. Push latency like the stream, but a second reader per client library (each
    has its own pub/sub API), and the sorted set costs more memory per entry than a stream. Pub/sub alone (no
    replay, every disconnect a gap and a full revalidation) and lists (blocking pops consume, no fan-out) were
    considered and are weaker;
- native JSON values on Redis, Valkey and Dragonfly (recorded 2026-11-01, only on demand: for querying cached
  values on the server, as RediSearch over JSON documents would, not for the cache): today every format is stored
  as bytes there (`TEXT` and `JSON` as UTF-8 text, readable but not queryable). It would cost a JSON key per row
  beside its hash (or the whole row one document), every script changed, more memory per value (a parsed tree),
  a parse on every write, and two layouts (Redis 8 and Dragonfly have JSON built in, Valkey a module, Redis 6.2
  and 7 only with the module);
- further stores (DynamoDB, Cassandra, SQL Server, Oracle, ...): what each would need and lack is surveyed under
  "Design study: one number per write" (History), with a fallback for stores without a global counter;
- further store candidates (noted 2026-11-26, the user's question; from memory where not marked): **MyRocks**
  (RocksDB as MariaDB's or Percona Server's engine) and **TiDB** (MySQL's protocol over TiKV) as trials of the JDBC
  adapter as it is, no code; YugabyteDB and TiKV stay on the distributed SQL list after CockroachDB; **SurrealDB**
  (a change feed read since a versionstamp), **FoundationDB** (versionstamps, watches per key, no feed) and **NATS
  JetStream KV** (compare-and-set by revision, a watch from a revision; no index by write time, holes in the sequence
  by its history limit, so a counter of our own as on Redis) only on demand; not a fit: Hazelcast, Ignite,
  Infinispan (caches themselves), Kafka (no conditional write), ArangoDB (adds nothing over MongoDB). Pika and
  Tendis: "Redis adapters", item 19; managed services: "Managed services";
- session tokens: read-your-writes across instances for one's own writes (a token of the highest version written,
  passed along with a request), beyond the delivery delay that bounds it today;

## Positioning

The frame for every design decision, and the libraries compared with.

### Positioning and the complexity budget

*Decided 2026-10-26; the frame for every design decision.*

**What makes the library unique.** Caffeine's API, on the database an application already has, with no stale value
in L1 beyond the delivery delay, even under races and failures. No other library offers that combination:

| Gap                               | Redisson, JetCache    | Hazelcast, Infinispan    | This library                                                                                               |
|-----------------------------------|-----------------------|--------------------------|------------------------------------------------------------------------------------------------------------|
| Infrastructure                    | Redis required        | a cluster of their own   | the existing database (PostgreSQL, MongoDB) as L2 and feed                                                 |
| API                               | their own             | their own                | Caffeine's, as a drop-in                                                                                   |
| A load racing a write (stale set) | stale until the TTL   | protected                | protected                                                                                                  |
| Lost messages                     | stale until the TTL   | detected per partition   | detected; L1 distrusted until checked                                                                      |
| `compute` across instances        | local only, or a lock | atomic (entry processor) | atomic, one store operation on the hot path                                                                |
| `invalidateAll`                   | racy                  | cluster-wide             | exact, atomic per key as in Caffeine (since the decision for a sweep; before: O(1) and atomic across keys) |

A simpler design that bounds every rare race by a mandatory maximum age in L1 was considered and rejected: it would
be no better than the others.

**The complexity budget: the core's mechanisms, each tied to a guarantee that makes the library unique.**

| Mechanism                                                   | Guarantee                                                                |
|-------------------------------------------------------------|--------------------------------------------------------------------------|
| a version per key, counted by the store; conditional writes | atomic `compute`; no stale sets                                          |
| versions from reads and messages; one reservation registry  | no stale value in L1 beyond the delivery delay; hot keys stay cached     |
| stamp and cut-off, with the basis                           | exact `invalidateAll` in O(1)                                            |
| the epoch on gaps                                           | lost messages never leave stale values                                   |
| a fresh row's start value from the store's counter          | a recreated key is never confused with its old lifetime, without a clock |
| the store guard and retries                                 | robustness when the store fails                                          |

Revised the same day: with one number per write (a section below), the first, third and fifth collapse into one,
which gives four mechanisms.

Revised again the same day, with the thin SPI and `invalidateAll` by a sweep:

| Mechanism                                                                            | Guarantee                                                                             |
|--------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------|
| versions (incarnation, counter) computed by the core; compare-and-set in the store   | atomic `compute`; no stale sets; a recreated key never confused with its old lifetime |
| one reservation registry, ordered within an incarnation and conservative across them | no stale value in L1 beyond the delivery delay; hot keys stay cached                  |
| `invalidateAll` as a sweep of tombstones with one message                            | exact, with Caffeine's semantics (atomic per key)                                     |
| the epoch on gaps                                                                    | lost messages never leave stale values                                                |
| the store guard and retries                                                          | robustness when the store fails                                                       |

The stamp, the cut-off, the basis and start values from the store are gone.

**The rule.** A new mechanism goes in only if it strengthens one of these guarantees or closes a measured
performance gap. The store focus follows from it: databases with a global counter and a native feed (see the
database focus).

**What it means for the alternatives worked through on 2026-10-26.**

- **Kept, as a simplification of today's core** (not a redesign):
  - one reservation registry instead of `minimumVersions` and `writing`/`writeMinimums`;
  - the scattered "drop older" cases folded into one check at release;
  - versions read from the store, as now.
- **Kept as it is:** writes return their version. PostgreSQL returns it for free with `RETURNING`; MongoDB keeps its
  16 concurrent calls per batch.
- **Out:**
  - op ids only for recognising echoes;
  - writes without versions as the rule;
  - parking until the echo;
  - starting fresh rows at 1, with revalidation by age;
  - the stamp as an optional tier for stores without a global counter;
  - the stamp as the version;
  - Lamport and hybrid logical clocks;
  - leases for linearizable L1 reads;
  - the simple design bounded by a maximum age.
- **Later, only if measured or needed:**
  - MongoDB batches in one bulk write: an optional version in write results, and op ids for the unknown ones;
  - op ids for resolving unknown outcomes, making `put` safe to retry: a robustness gain, judged on its own;
  - the polling feed scanning by stamp instead of store time: needed once a store without a native feed is in focus
    again;
  - a periodic scan as a safety net;
  - write combining;
  - session tokens for read-your-writes across instances.

### Comparable libraries: FusionCache (.NET)

*Read 2026-10-26.*

FusionCache keeps an L1 in memory and an L2 behind `IDistributedCache` (Redis, SQL Server and others), with a
backplane (usually Redis pub/sub) to keep the L1s consistent. Like JetCache, it is a comparison point. This summary is
based on its docs (`Tagging.md`, `Clear.md`, `AutoRecovery.md`, `Backplane.md`), not its code.

- **Same as ours:** backplane messages carry no value, only key, action and timestamp. A node acts only if it holds
  the key, and it reloads from L2.
- **Weaker than ours:** a missed message is not detected. The docs advise a short L1 duration and describe no resync.
  There is no documented check that drops a message older than the copy held. Races between a load and a remove are
  not addressed. Our epoch on gaps, our versions and our conflicts cover these cases.
- **`Clear` and `RemoveByTag` in O(1)** (relevant to plan B, the O(1) `invalidateAll`):
  - Each one writes a marker entry with a timestamp. `Clear` uses two special tags: `*` to expire and `!` to remove.
  - A read hides an entry created before the marker. The check is lazy, and untagged entries pay nothing.
  - Hidden entries are not deleted in bulk; they disappear by their own expiry.
  - It confirms that plan B works in practice, and that the O(n) cleanup can be left to maintenance.
  - Its weak points, which we would avoid:
    - It compares wall clocks, and the docs do not mention clock skew. We would use a generation (a counter).
    - The markers are ordinary entries that can expire or be evicted, which would drop an invalidation. Our
      generation would be durable.
- **Ideas worth a look later, each opt-in and judged against the guarantee:**
  - Tags (`RemoveByTag`) built on the same generation mechanism. This goes beyond Caffeine's API.
  - Fail-safe: serving an expired value when the store fails. It contradicts the guarantee, so it could only exist
    as an explicit opt-in.
  - Soft and hard timeouts for loaders.
  - Auto-recovery: failed L2 writes and publishes are queued, only the last per key is kept, and before a replay
    the node checks whether L2 changed in the meantime. This could matter for the later bus SPI (failed publishes).
    Our writes fail to the caller with an unknown outcome, by design.

Checked and not adopted: JetCache's per-key refresh tasks (Caffeine refreshes on access), its non-strict
distributed lock (not a cache concern), result codes instead of the Caffeine API (the store guard covers failures),
per-call TTLs in L2 (Caffeine's `Expiry` covers L1), and custom annotations (a thin Spring `CacheManager` is the route
taken, see "Integrations"). Its local sync (keys only, no versions, at-most-once pub/sub, instance clocks) and
its lock on every L1 hit are weaker than this design.

**Features of the others, checked 2026-11-18** (their documentation; the ones worth having are in "Open work":
tags, fail-safe, loader timeouts, a JCache provider (under further integrations), a preloader of hot keys, stampede
protection across instances).
Not adopted:
- **Write-through and write-behind to a system of record** (Ehcache 3's `CacheLoaderWriter`, with write-behind
  batching and coalescing; Infinispan's cache stores): the store here is a cache, not the system of record, and
  Caffeine removed its `CacheWriter` in 3.0 (map computations and the eviction listener instead). Terracotta's own
  docs say Ehcache clustering is not compatible with cache-through.
- **Max idle per entry in the store** (Redisson's `RMapCache`: an entry expires by its TTL or its max idle time,
  checked on every read): every read would become a store write. Infinispan warns that max idle with a near cache is
  unsupported.
- **Distributed locks** (JetCache, Redisson) and **queries over cached values** (Infinispan, Hazelcast): not a cache
  concern.
- **Reconnection by an invalidation log** (Redisson's `ReconnectionStrategy.LOAD`: invalidated hashes kept 10 minutes
  and replayed after a reconnect): the same idea as "a scan next to a feed" in "Open work", there best effort; here a
  gap revalidates, exact.
- **Eager refresh at a share of the duration** (FusionCache's `EagerRefreshThreshold`, acting only on a request
  after the threshold): Caffeine's `refreshAfterWrite` does the same, and is supported.
- **Auto refresh stopping after the last access** (JetCache's `stopRefreshAfterLastAccess`): Caffeine refreshes on
  access only, so a key not accessed is not refreshed anyway.
- **A Micrometer binder for `distributedStats()`**: decided against before (the value can be polled); Caffeine's own
  binder covers `stats()`. Whether others ship one was not checked; to ask users again.
No Java library named HyperCache was found (only Go libraries of that name).

## Keys, versions and clocks

### Key identity: hashes

A row is identified by a hash of its key. Java's `hashCode()` is not stable across
JVMs, and keys are not required to be readable by the store, so the identity must be computed deterministically on
every instance:

- XXH3-128 via hash4j, rendered as the row id together with the cache discriminator (MongoDB `_id` as `{d, h}`,
  PostgreSQL primary key `(discriminator, id)`; see "Adapter setup"), held compactly in `InternalKey` (see "How a
  message finds the held key").
- Out of the box for `String`, `Long`, `Integer`, `UUID` and enum constants; other keys implement `Hashable` or the
  cache is given a `HashProvider`. Other value types (dates and the like) stay the application's: each has several
  plausible encodings, and every built-in kind is a stored format to keep.
- **The stored format, fixed for good** (`Hasher.builtInHash`, recorded in every store as `xxh3-128/1`; built
  2026-11-19, see "The stored hash format" below): a value's hash is XXH3-128, seeded by its kind, over its bytes.
- Messages identify keys by hash (all kinds except `INVALIDATED_ALL`), which also keeps PostgreSQL notification
  payloads small.
- Collisions are treated as impossible (128 bits); this is stated in the docs rather than handled.
- The serialized key is still stored in the row, for diagnostics and readability of the store; nothing in the
  library reads it back (keys are matched by hash).

#### The stored hash format

*Built 2026-11-19, for 0.10.0, a breaking change.*

Stored hashes must stay unchanged for years, so the format specifies every input of a stored hash: the bytes that go
into XXH3, not the code that produces them. XXH3 hashes the same bytes alike streamed or in one shot, so any later
implementation (one-shot, a lighter `Hasher`, a pool) changes no stored hash; a built-in kind added later was refused
before, so it changes none either. Only another algorithm would break again, and XXH3-128 is frozen.

- **Why:** before, the built-in types were encoded with hash4j's stream conventions and no type marker, so values of
  different types collided: `""` and `Integer` `0` hash alike (both the four zero bytes: a string is its chars, then
  its length as an `int`), as do a 2-char `String` and some `Long`s from 2^33 up, or a 6-char `String` and some
  `UUID`s; and a `Hashable` hashing `putString(id)` equals the built-in `String` key `id`. Two colliding keys in one
  cache share a row: one gets the other's value, and a key from untrusted input could aim at another key's row.
  It needs keys of several kinds in one cache, rare in typed caches, common under Spring (one cache for
  `findById(Long)` and `findByName(String)`, `SimpleKey` params). Since 0.7.x. And those conventions are hash4j's,
  with no stability promise (its README makes none) and no outside reference.
- **The specification** (in `Hasher`'s Javadoc as the stored format, and here), one rule:
  **every built-in value's hash is XXH3-128, seeded by its kind, over its natural bytes.** One shot, the length is
  part of the input, so no length is added; the seed separates the kinds, so bytes alike in two kinds never hash
  alike.
  1. **Form:** the stored hash is the 32 lowercase hex characters of the 16 bytes, as `Hash.toHex()` gives them.
     Ids beginning with `#` are the library's own rows; no key's hash can take that form.
  2. **Kinds and their bytes** (each a fixed seed, listed in the Javadoc):
     - `String`: its chars, UTF-16LE;
     - `Long`, `Integer`: its 8 or 4 bytes, little-endian (the order the usual CPUs and XXH3's own reading use, so
       nothing is swapped); `UUID`: its least significant `long`, then its most significant, each little-endian;
     - enum constant: the name of its declaring class (a constant with a body of its own is an anonymous subclass),
       the char U+0000 (which no class name contains), the constant's name, as chars;
     - `SimpleKey` (Spring) is no kind here: `SimpleKeyHashProvider` is a hash provider, so its hash is a custom
       one, built with a `Hasher` (see "Spring" under "Integrations"). It was a composite kind of this format first
       (its params' 16-byte hashes under a seed of its own, `null` and custom hashes as element kinds), which made
       the format class public API for one integration (decided 2026-11-20); the integration was not released, so no
       stored hash changed.
  3. **`hasher.putHash(Hasher.builtInHash(part))`:** puts the part's 16-byte hash into the hasher, the same idea for a
     provider combining built-in parts; `putHash` puts any `Hash`, a part's own `Hashable` hash too, an instance
     method like every `put…` (decided 2026-11-20).
  4. **Custom hashes of whole keys:** the `Hash` a `Hashable` or hash provider returns, built with a `Hasher`
     (`getHash()`), in the same 32-hex form, so every row id has one form (decided 2026-11-20; custom hashes were
     strings of any form before, which kept a second key representation and a reserved-prefix check). `Hasher`'s
     `put…` methods write hash4j's stream encoding themselves, pinned by golden values (see "Custom hashes: `Hasher`
     encodes them itself" below).
- **What hash4j provides:** XXH3, whose output is fixed by its specification (frozen since xxHash 0.8.0, seeded variant
  included) and cross-checked by hash4j against the reference implementation; nothing else, since `Hasher` encodes
  custom hashes itself. hash4j stays: pure Java, no `sun.misc.Unsafe` (byte-array `VarHandle`s), maintained;
  Zero-Allocation-Hashing builds on `Unsafe`, Guava and Commons Codec lack XXH3-128. XXH3-128 stays the algorithm: the
  fastest measured, as stable as Murmur3-128 (36.6 / 6.3 ns against 34.8 / 4.7 ns one-shot over an encoded `String` /
  `Long`); SHA-256 took 92 / 47 ns and about 300 bytes, worth it only against deliberately crafted collisions, which is
  not the goal.
- **Known answers in the build:** the official xxHash XXH3-128 sanity vectors (seeded and unseeded, every length
  class: 0, 1–3, 4–8, 9–16, 17–128, 129–240 and longer, with the boundaries), an independent oracle for hash4j's
  XXH3; golden values for every part of the specification (each kind and edge case: empty, BMP and surrogate chars,
  long strings, extreme numbers, an enum constant with a body of its own, `SimpleKey`s with every kind of param) and
  for `Hasher`'s common `put…` methods. A change of stored hashes, ours or a hash4j upgrade's, fails the build.
- **A known-answer check at runtime:** an application's build may resolve another hash4j version than ours (Maven
  takes the nearest declaration, Gradle the highest). The first cache build of a JVM hashes its known answers
  (every length class and kind, every common `put…` method, a chain) and refuses to start on a mismatch, naming the
  hash4j version this release accepts. Microseconds, once; the README's Requirements say so.
- **Migration by the hash format recorded in the schema marker** (decided 2026-11-19): the schema version stays 1
  until 1.0, and every marker records the hash format of the row ids (`Store.HASH_FORMAT`, in the SPI, since the
  adapters see nothing else): `distributed-caffeine schema=1 hash=xxh3-128/1` (see "Schema markers and the reset"). A
  marker without it is a place of an earlier version, whose ids are hashed in the earlier format: refused with the
  remedies named, or, on PostgreSQL and MongoDB, dropped and recreated with `withSchemaReset()` (Redis and
  MariaDB/MySQL have no reset: stop the instances, delete the keys or drop the table). A later format stays refused
  even with the reset: the newer version wins. Old and new instances never share a place (a silent hash change
  would let each serve values the other changed), and a forgotten migration is a refused start, not stale values. Rows
  are not re-hashed in place: the stored key is for diagnostics, not read back, and a cache may be emptied. The release
  notes: one cold start per cache (also for custom hashes, whose values do not change, since the reset drops the whole
  place), a provider putting built-in parts uses `putHash(Hasher.builtInHash(part))`, `Hashable` and
  `HashProvider` return a `Hash` (a hash of another form, such as `"order-42"`, is built with a `Hasher` now), the
  steps per store.
  Tests: `PostgresAdapterTest` and `MongoAdapterTest` (`a_..._of_an_earlier_version_is_refused_unless_it_is_reset`,
  `a_reset_never_drops_a_..._of_a_later_hash_format_revision`).
- **The first implementation:** built-in values hashed one-shot (no stream, so no
  thread-local, no `Thread.isVirtual()` check and no pool; virtual threads hash as fast as platform threads),
  measured (`HashStreamBenchmarkTest`, JDK 25, a loaded laptop, 1 / 4 threads): a 19-char `String` 15.9 / 16.3 ns
  against 23.0 / 21.5 ns with the stream per thread before, a `Long` 4.6 / 4.9 against 7.3 / 7.2 ns, a 100-char
  `String` 66.2 / 70.1 against 62.0 / 62.1 ns (hash4j reads chars four at a time through `charAt`); the way before on a
  virtual thread, a fresh stream, takes 31–42 ns and 416 bytes.

- **Decided in the build:** the seeds are the 64-bit XXH3 hashes of the kinds' names (`"distributed-caffeine:String"`
  and so on), computed once and written into the code and the Javadoc as literals: self-explaining, clash-free, never
  computed at runtime (`HasherBuiltInTest` recomputes them). The runtime check accepts any hash4j version that gives the
  known answers and names the version it resolved. The xxHash vectors come from xxHash v0.8.2's own sanity test data
  (`Xxh3VectorsTest`: 63, every length class boundary with its three seeds; BSD license), checked into the tests with
  attribution.
- **Custom hashes: `Hasher` encodes them itself** (built 2026-11-19, no stored hash changes): the `put…` methods write
  hash4j's stream encoding (every value little-endian, a string's chars then its length, UTF-8 with `?` for an unpaired
  surrogate, and so on; an unordered iterable through a funnel is encoded our own way, see below) into a small array (64
  bytes, doubling, sized to a string at once), hashed by `getHash()` in one shot; beyond 4 KB the array goes into a
  hash4j stream as raw bytes, so memory stays bounded. hash4j then contributes XXH3 alone, so another hash4j version can
  change no encoding. Before, every hasher was a fresh hash4j stream with a 264-byte buffer, which the core creates for
  every access to a key with a custom hash.
  - Bit for bit hash4j's: `HasherDifferentialTest` puts random sequences of every put method (sizes across
    both buffers, every kind of char, every way hash4j takes for unordered iterables) into both and compares (3,000
    sequences per build, 100,000 in the nightly); the known answers in the build and at runtime hold the common methods.
  - A string's chars are copied in bulk (`String.getChars` into a scratch array of up to 256 chars, made on first
    use), then written little-endian through the `VarHandle`, plain stores: char by char through `charAt` took about
    1.5 ns per char, slower than the stream, and a little-endian `CharBuffer` view took two objects (about 100 bytes)
    per string; the one-shot XXH3 itself took 6 / 17 / 117 ns for 19 / 100 / 1000 chars against the stream's
    31 / 69 / 509.
  - Measured (`HashStreamBenchmarkTest`, JDK 25, a loaded laptop, `putString(id)` then `putLong`, the `Hash` as the
    result, 1 thread): a 19-char id 18.7 ns and 200 bytes against 37.5 ns and 520 bytes with a fresh hash4j stream; a
    100-char id 44.0 ns and 664 bytes against 77.4 ns and 520 bytes; a 1000-char id 253 ns and 2736 bytes against
    520 ns and 520 bytes (the bytes held at once, short-lived).
  - Not taken: a pool of hashers (needs a lifetime rule for user code, a hasher valid only during the call, which
    cannot be enforced, and brings back the question of threads: measured 19.4 / 20.5 ns for the short id with a
    reused stream, but every key writing shared memory or a free list per thread).
- **No hash4j type in the API** (decided 2026-11-20): hash4j computes XXH3 inside `Hasher`, and nothing of it shows, so
  that a change of hash4j's API (or another XXH3 library) changes none of ours. `Hasher` returns `Hash`, a record of the
  two `long`s with the stored form (`toHex`), and offers the put methods of hash4j's `HashSink` by the same names and
  encodings without implementing it, with its own nested `Hasher.Funnel` in place of hash4j's `HashFunnel`. Left out:
  bytes read through hash4j's `ByteAccess` (a `ByteBuffer`'s, a memory segment's), a type of their own for one method
  (decided 2026-11-20). Public in the `hasher` package: `Hasher` (with `Funnel`), `Hashable` and `HashProvider` for
  users, and `Hash`. All XXH3 logic is in `Hasher` (decided 2026-11-20): the custom hashes and the built-in kinds
  (`builtInHash`), so the stored format is specified and computed in one place. The runtime check of the resolved hash4j
  is the core's (`InternalHasher.verify`, run on the first cache build): its known answers go through `Hasher`'s public
  methods, so it needs no API of its own.
  - **Unordered iterables:** equal sets must hash alike whatever their iteration order, so each element is hashed on its
    own and the element hashes are sorted. hash4j lets the element hash be a function (to 64 bits, sorted as signed
    `long`s, then their number: kept here as hash4j encodes it, a JDK type), or a hasher or stream of its own over a
    funnel, which could only be named with hash4j's types. That one is `putUnorderedIterable(Iterable, Funnel)` here, an
    encoding of our own (decided 2026-11-20): each element's XXH3-128 over its encoding, as two `long`s (the least
    significant first), sorted as signed `long`s by that one, then by the other (a private comparator, so `Hash` has no
    `compareTo` that would be part of the format), then their number. 128 bits, so that a key that is a set keeps the
    guarantee of every other key: with 64-bit element hashes a set of one element would be as unique as 64 bits (a
    collision about every 2³² keys by the birthday bound). XXH3-128, so that every hash here uses one algorithm, and a
    port of XXH3, should hash4j ever fall away, is of XXH3-128 alone (XXH3-64 differs in the short-input paths and the
    final mix). `HasherDifferentialTest` writes the encoding out on hash4j's stream as the oracle; a known answer pins
    it.
  - **A hint on hash4j's API:** `HasherApiTest` compares `Hasher`'s put methods with `HashSink`'s, hash4j's types
    mapped to ours, and fails when hash4j adds one (to be added here with its encoding, or listed as left out) or
    drops one (kept here, its encoding being ours, and listed as own); it also checks that no public signature of the
    `hasher` package names a hash4j type.

### Clocks: ages from the store, versions from the instances

Ages and expiry run on the store's clock alone; no instance clock is compared with a stored write time. The instances'
clocks only propose versions (a hybrid logical clock per instance, see "Monotonic versions"), whose order
the store enforces, so a wrong instance clock costs refused writes, never a wrong answer; a version seen more than a
minute ahead of the instance's clock is reported, one more than a day ahead is not followed (`InternalVersion`).

- The **write time** is set by the store in the write itself (`$$NOW` in a Mongo update pipeline, `now()` in
  PostgreSQL, `TIME` in a Redis script, the server's time in the JDBC statements).
- The **maximum-age check** runs inside the query against the store's clock
  (`write_time > now() - max_age`, `$expr` with `$$NOW`).
- Where an instance needs the age (refresh rule 2, `store().get`), the store returns the **age**
  (`now() - write_time`), not the timestamp.
- Messages carry no time. A holder that reads a row after a message gets its age like any other read.
- Accepted: on Mongo the clock is the current primary's, so a failover may shift it slightly. Harmless for ages,
  irrelevant for ordering (below).

### Ordering: per-key versions, enforced by the store

**Updated 2026-11-18.** A row's version only ever grows: the core proposes it and the store enforces the order, or
assigns it where it can (see "Monotonic versions" and "Versions applied as well as each
store can"). A write not decided on a read applies only above the stored version; a write decided on a read keeps its
equality condition, at a version above the one read. So commit order equals version order, and any two versions of a
key compare: the larger is the newer state. Until 2026-10-28 the store assigned `old.version + 1`, a new row starting
at the server's time in microseconds; the rules below kept their numbers (the code cites them, see `InternalCore`).

Rules on the instance:

1. Every L1 value carries its version: the one its write applied at (proposed, or assigned and returned by the store),
   or the one read.
2. A message or a load result is applied only if its version is higher than the version held. This covers
   out-of-order delivery, duplicates, and the writer's own echo (same version, so ignored).
3. Local writes to the same key commit through `compute` with the same comparison, so a slower thread cannot
   overwrite a newer value. A write in flight is registered by hash before it goes to the store: a message for the
   key arriving before the write has committed to L1 records its version (whether or not the key is held), and
   after the commit a value older than it is dropped again. Otherwise a key not held yet would keep the older value
   forever (the newer message found nothing to drop, the writer's own echo is not newer). The epoch is taken before
   the write, so an `invalidateAll()` landing in between leaves the committed value untrusted. Found while building
   `asMap()`; it affected `put` and `putAll` too.
4. A load overtaken by a message with a higher version is discarded. A key with a load in flight is not held yet,
   so a message for it records the version as the minimum the load must reach; a load result below it is discarded.
   The version marks overtaken single-key loads, so no separate tokens are needed.
5. A write that fails with an unknown outcome drops the key from L1. If it landed, the next read finds it in L2.
6. Puts are written to L2 unconditionally; results of loads and refreshes only if the row still has the version
   seen when the load started, or is still missing (`... WHERE version = $expected` on PostgreSQL; a filter on `_id`
   and version on MongoDB, where a duplicate-key error counts as a conflict). Otherwise an older source value could
   overwrite a newer put that landed meanwhile. On a conflict, a refresh discards its result (the newer value
   arrives through its own message) and a load on a miss reads the row and returns it (it is newer).
7. The writer's own writes need no bookkeeping: a confirmed write is durable, or lost only in an event every
   subscription sees as a loss or gap (store contract point 3), and every resume is a gap (see "Supervision"), so
   whatever the writer holds is checked like everything else. Until 2026-10-23 the writer remembered its writes until
   their own message arrived and dropped those still waiting on a gap; that covered MongoDB with journal default
   `false`, where the crash test lost an acknowledged write that the stream resumed past silently. Dropped because the
   bookkeeping raced with fast messages (a message arriving before its write call returned left the write
   unconfirmed for good, found by a flaky recovery test on PostgreSQL 13), and because the store contract now
   excludes the case: the MongoDB adapter writes journaled.

Invalidation writes a **tombstone** (state `TOMBSTONE`, no value, new version) instead of deleting the row, because
deleting loses the version that later messages and in-flight loads are compared against. Tombstones are pruned after a
retention window; a message delayed beyond that window only happens with a gap, and revalidation after a gap
catches it anyway (invariant 7).

`invalidateAll` writes one control row and sends one message (see "`invalidateAll` by the store's
time, hidden on read"). Receivers clear L1 and increment the revalidation epoch (see "States and recovery"); a load
started before the increment completes with an older epoch, so it counts as unconfirmed and is checked against the
store on its next read. One counter serves revalidation and `invalidateAll`; global ordering is needed only locally.

So none of these is needed: operation ids, activation ids, an ordering remembered by the publishing instance, echo
handling, refresh or load tokens.

**A put starved on a hot key** (found and built 2026-11-17). On a store applying proposed versions
conditionally (MariaDB, MySQL, MongoDB's batches), a refused advancing write read the row and proposed just above it
(`InternalVersion#next`), in the same millisecond, where the versions' node bits order two instances: one instance
lost every tie to the other while both wrote the key, and its put failed after its 100 attempts (8 threads on 2
instances putting one key: 1 put in 10^4 to 10^6 failed at store latencies up to 50 µs, every failure on one
instance; `HotKeyPutExperimentTest`). A retry now proposes in the millisecond after the row read
(`InternalVersion#beyond`), the clock following: no failure since, the refusals of first attempts unchanged.
Rejected: giving the put up after a second refusal as overwritten by a concurrent write (that write can be a load
that read the source before the put, whose stale value would then stay).

### Monotonic versions, proposed by the core, enforced by the store

*Decided and built 2026-10-28, build plan step 6a; superseded the incarnations of step 2.*

**Why.** The benchmark of step 6 showed that versions of incarnations and counters (step 2) do not hold under
contention: when several instances write the same few keys, their versions belong to different incarnations, no
instance can order them, and L1 drops instead of keeping. Measured (2 instances x 4 threads, 5 s, local containers):

| Scenario                                | Store                | Before step 2 (store versions) | Incarnations    | + draining, unconditional puts |
|-----------------------------------------|----------------------|--------------------------------|-----------------|--------------------------------|
| 1 hot key, 80 % gets / 20 % puts: ops/s | PostgreSQL 18        | 29,043                         | 21,194          | 16,552                         |
|                                         | MongoDB 8            | 25,324                         | 14,620          | 11,545                         |
| the same: store reads per get           | PostgreSQL / MongoDB | 0.00 / 0.01                    | 1.00 / 1.00     | 0.77 / 0.84                    |
| 10 hot keys, 80/20: ops/s               | PostgreSQL / MongoDB | 34,586 / 25,499                | 25,438 / 17,511 | 25,618 / 17,724                |
| the same: store reads per get           | both                 | 0.15                           | 0.30–0.32       | 0.31                           |
| 1 key, `compute` increments: ops/s      | MongoDB              | 337                            | 779             | 725                            |

Every write of a key not held started a new incarnation (1,000 of 1,000 on the hot key); the version hint (conditional
puts on the last version seen) brought that to about 210, but the conditional puts became a compare-and-set storm and
halved the throughput again; draining the reservation's poison by tickets helped L1 only a little. Each was a
workaround for one root: versions of one key that are not comparable. Elsewhere (single operations, the 1,000-key mix,
propagation) nothing changed, and MongoDB's bulk write (step 5) gained clearly.

**The concept.** A row's version only ever grows, enforced by the store; the versions come from the core.

1. **The store accepts only larger versions.** Every write carries the version the core chose. A write that is not
   decided on a read (a `put`, a tombstone, expiry, the control row) applies only if its version is larger than the
   stored one, or no row exists ("advance": `WHERE version < :new`, MongoDB's `{version: {$lt: new}}` with an upsert,
   a DynamoDB condition expression, a Lua comparison on Redis). A write decided on a read keeps its equality condition
   (only if the version is still the one read, or the row still missing), with a version above it. The store
   compares numbers and nothing else: no `+1`, no start values, no returns.
2. **The core's versions come from a hybrid logical clock per instance.** A version is the time in milliseconds, a
   logical counter and a few random bits per instance (so that two instances never propose the same one). Every
   version the instance sees (a message, a read, its own write) moves its clock forward, so whatever it writes is
   larger than whatever it has seen.
3. **A refused advance is retried above what is stored.** A writer whose clock is behind, or that raced a write with a
   larger version, learns the stored version (from the refusal's read, or its message), moves its clock past it and
   writes again: one more round trip, only then.

**Why it is enough.**

- **Commit order equals version order, guaranteed by the store:** a write going backwards is refused, so the stored
  version only increases, and any two versions of a key are comparable; the larger is always the newer state. No
  incarnations, no order unknown.
- **Correctness does not depend on clocks:** a clock behind only costs refusals and retries. The clocks decide how
  often that happens, never what a reader sees.
- **A put is one write, never a compare-and-set storm:** it is refused only by a stored version larger than its own,
  and its retry wins.
- **Ordering in L1 is the plain rule of before step 2:** the newer version wins, an older message is ignored. The
  reservation registry of step 4 stays, holding the highest version announced meanwhile.

**What goes:** incarnations and the order unknown, dropping both values of an unknown order, the "anything" poison and
its tickets, the version hint, puts conditional on the held version with their retries. **What stays:** the thin SPI
(conditions instead of computed versions; "unconditional" becomes "advance"); `invalidateAll` by the store's time with
the control row and the clear lock (step 3); MongoDB's bulk write in one round trip (a stored larger version makes the
advance fail on the duplicate key, reported per write, as for "missing"); the reservation registry.

**The edge, stated in the contract.** A deleted row cannot defend its version: after maintenance deleted a tombstone,
a write could go below the version it had. That needs a clock behind by more than the tombstone retention (minutes),
and holders dropped the key when the tombstone was announced. A bound like the clock allowance of step 3.

**Compared.** Hazelcast and Infinispan order versions per key through a cluster that issues them; here the store is the
only arbiter and the clocks only propose. Hybrid logical clocks for the same purpose: CockroachDB, and MongoDB's own
cluster time.

**Built and measured (2026-10-28).** The version is one `long`: 43 bits of milliseconds since 2020 (until 2298),
10 bits of logical counter, 10 random bits per instance. One clock per cache instance, not per JVM (changed
2026-10-29): versions are compared only within one key of one store, so sharing adds nothing, and with one clock per
JVM two instances of a cache in one JVM (every test and benchmark) ordered their versions for free, hiding the case of
two JVMs. It showed at once what the common clock had hidden (Lincheck, two instances): two instances may propose
the same version (the same millisecond and counter, node bits drawn alike, one pair in 1,024); the second is refused
as not larger, and a refused write that found its own version stored took it for its own (a retry after an unknown
outcome) and was lost. Now the content decides too: the same version, state and value are the same state, whoever
wrote them. The base cannot move with time: stored versions are compared
with new ones forever, so a later base would make new versions smaller and refused. A clock jumping far ahead would
push every version of the keys it writes ahead of all other instances (each of their writes then refused once and
retried above it); the milliseconds are clamped to the 43 bits, and every refusal is counted
(`DistributedStats#versionRefusalCount`), so a clock far off shows as a steady count. Contention, as in the table above
(local containers, 2 instances x 4 threads, 5 s):

| Scenario                                   | Store                | Before step 2      | Incarnations     | Monotonic versions |
|--------------------------------------------|----------------------|--------------------|------------------|--------------------|
| 1 hot key, 80/20: ops/s                    | PostgreSQL / MongoDB | 29,043 / 25,324    | 21,194 / 14,620  | 17,364 / 23,801    |
| the same: store reads per get, L1 hit rate | PostgreSQL / MongoDB | 0.00 / 0.01, 100 % | 1.00 / 1.00, 0 % | 0.24 / 0.09, 100 % |
| 1 hot key, 50/50: ops/s                    | PostgreSQL / MongoDB | 11,442 / 9,067     | 10,787 / 10,785  | 7,000 / 9,306      |
| the same: store reads per get              | PostgreSQL / MongoDB | 0.00 / 0.02        | 1.00 / 1.00      | 0.94 / 0.35        |
| 10 hot keys, 80/20: ops/s                  | PostgreSQL / MongoDB | 34,586 / 25,499    | 25,438 / 17,511  | 33,738 / 27,033    |
| throughput, 8 threads, 80/20               | PostgreSQL / MongoDB | 35,476 / 25,786    | 34,251 / 26,883  | 35,408 / 26,995    |

L1 holds the hot key again (hit rate 100 %, no new incarnations); 10 hot keys are back at the level before step 2. The
single hot key still reads the store more than before. Measured by where the reads come from (2026-10-29): nearly all
are the reads of refused puts. Concurrent puts of one key propose their versions when called and land in any order;
one landing after a larger one is refused, reads the row and writes again above it (PostgreSQL: 15,575 refusals of
16,236 puts in 5 s; MongoDB: 7,843 of 18,457). Before step 2 the store counted the version up itself, so no put was
ever refused. Not a correctness question; resolved by "Versions applied as well as each store can".

**Separate from it:** a load whose conditional write conflicts again and again (a removal of its key on every attempt)
gives up after three attempts and returns its value without storing it; decided 2026-10-29 in "The uncached load".

### Versions applied as well as each store can

*Decided 2026-10-29, built 2026-10-29 to 2026-10-31, build plan step 6b; refines monotonic versions.*

**Decided 2026-10-29:** one version domain, one `write`, and every store applies an advancing write as well as it can
within its one round trip. Stores that can assign and return a version are never refused; stores that cannot keep
proposal and refusal. The core sees one result for both.

**Why.** Monotonic versions (above) hold under every store, but their price showed with the clocks per instance (one
hot key, 2 instances x 4 threads, 5 s, local containers):

| ops/s                                                     | Versions assigned by the store (before step 2) | Proposed by the core, refused by the store |
|-----------------------------------------------------------|------------------------------------------------|--------------------------------------------|
| 1 hot key 80/20, PostgreSQL                               | 29,043                                         | 14,297 (17,857 refusals of 14,262 puts)    |
| 1 hot key 80/20, MongoDB (single-document updates before) | 25,324                                         | 16,343 (10,697 refusals of 16,354 puts)    |
| 10 hot keys 80/20, PostgreSQL / MongoDB                   | 34,586 / 25,499                                | 30,919 / 23,268                            |

A store assigning versions decides under its lock of the row: each write takes "stored + 1" and is never refused. A
version proposed before the write knows nothing of the writers racing it; the store can only refuse the loser, which
reads and writes again. Not every store can return what it assigned, which is why step 2 left store versions: MongoDB
returns only per document (no bulk), generic JDBC and DynamoDB batches not at all. Two ways of resolving a refusal
without writing again were measured and dropped: deciding by the row's age (written after the put began: ordered just
before it) resolves 4–10 % of the hot-key refusals at the store's clock allowance of 10 ms (83–96 % only without any
allowance, which a store clock stepping back would turn into lost puts); a rule for races within one instance covers
only those.

**The requirements**, as set 2026-10-29: a thin SPI; the best performance for each store; stores that can return
versions and stores that cannot; stores with a global counter and stores without.

**The design.**

1. **The invariant the core relies on (unchanged):** a key's version is a 64-bit number that only grows, enforced by
   the store; any two versions of a key are comparable, the larger the newer state. The core needs nothing else, and
   to know the version of what it wrote or read.
2. **One domain.** Every version has the format of the core's clocks (milliseconds since 2020, logical counter, node
   bits), whoever chose it: the ways one store writes (MongoDB's single put and its bulk `putAll`, on the same key)
   must give comparable numbers.
3. **One `write`, two ways to apply an advance.** The core sends `Write(hash, key, value, proposed version,
   condition)`, the condition one of advance, missing, or equal to a version. The store answers per write: **applied
   at version v**, or **refused**. How it applies an advance is its choice, per call:

   | Applied     | Rule                                                        | Version                 | Refused                                    |
   |-------------|-------------------------------------------------------------|-------------------------|--------------------------------------------|
   | conditional | only if proposed > stored                                   | v = proposed            | when a version at least as large is stored |
   | assigning   | always: v = max(stored + 1, proposed, server time if any)   | v returned by the store | never                                      |

   The core treats both alike: it takes the version reported back (in L1, in its clock, as what its messages announce);
   on a refusal it reads and proposes again above (as now). No capability flags: a store that can do more is simply
   never refused. Missing and equal conditions apply as now, at the proposed version (a store may assign there too).
4. **Each store does its best per call:**
   - PostgreSQL: always assigning, single and bulk (`ON CONFLICT … SET version = GREATEST(r.version + 1,
     excluded.version) … RETURNING`);
   - MongoDB: assigning for a single write (`findOneAndUpdate` with a pipeline: `$max` of version + 1 and the
     proposal), conditional for `putAll` (the bulk write of step 5, one round trip);
   - Redis / Valkey (a candidate): assigning in bulk (one Lua script, the server's `TIME`);
   - generic JDBC, DynamoDB batches: conditional; dialects with `RETURNING` / `OUTPUT` may assign later.
5. **A global counter is a way to assign, not a dimension of the SPI.** It helps only inside the write (an extra round
   trip to draw it costs more than a refusal). Its cheapest form is the server's clock in the version format, taken
   into the maximum of an assigning write. It adds two guarantees the instances' clocks cannot give: the edge of a
   deleted row that cannot defend its version closes (a new row lands above everything the server issued), and
   instances' clock skew no longer matters for that store. A true counter leaves the version domain, so it serves
   only a store whose every path assigns: PostgreSQL's sequence did, before step 2, drawn with every write (`nextval`
   is not transactional and cheap; a single key counted up with Redis `INCR` would be a hot spot, `TIME` serves
   better there). See point 6 for which source each store takes.

6. **The floor of a new row** (added 2026-10-29). A row created anew, above all after maintenance deleted the old
   one's tombstone, has no stored version: "stored + 1" alone would start it at 1, below what holders still hold (a
   value at 57 ignores a message at 1 as older, and is served stale forever). Something global must lie above every
   earlier version of the key. Before step 2 the stores had it themselves, without a clock of the instances
   (ee681c4): PostgreSQL started a new row at `nextval()` of the table's sequence and drew `nextval()` for every
   write's stamp too, so the sequence ran ahead of every count of a key ("so that neither depends on a clock: a clock
   stepping back, a failover to a standby whose clock is behind"); MongoDB started a new document at the server's
   `$$NOW` in microseconds (above every earlier version while a key is written less than once a microsecond on
   average), every later write adding 1, returned by `findOneAndUpdate` one document at a time. Hence two cases:
   - **A store that assigns on every path and has a floor of its own** (PostgreSQL with its sequence, Redis / Valkey
     with `TIME`) ignores the proposal: its versions may be a domain of their own (sequence numbers), as no
     conditional path writes into it, and no instance's clock reaches its rows. The core sends the proposal anyway;
     the SPI does not change.
   - **A store that mixes assigning and conditional paths** (MongoDB: single writes assigning, `putAll` conditional)
     needs one domain for both: its floor in the format of the core's versions (the server's milliseconds shifted as
     theirs, not microseconds), and the proposal in the maximum.

   Conditional stores have only the proposal.
7. **A bound on clocks far ahead** (added 2026-10-29). Where the proposal counts, one instance's clock far ahead puts
   its numbers into rows; the other instances observe them and follow, and stored versions are compared for as long
   as their rows live, so the whole domain moves, for good. Harmless for minutes or hours (278 years of range); not
   for a clock grossly wrong: the milliseconds are clamped at the end of the range (2298), but the counter goes on,
   and there only about 1,000 versions are left before `last + TICK` overflows and the clock repeats one version
   (every write then refused until the attempts give up, as a store failure), reached by every instance that
   observes one such version (found 2026-10-29, in the clamp of 6a). As hybrid logical clocks do elsewhere
   (CockroachDB's maximum clock offset):
   - in the core, a version more than a maximum offset ahead of the instance's own time is neither observed nor
     proposed, but counted and logged; the store still enforces the order (a write lands above such a row), the clock
     only does not follow it into the future (built 2026-10-29 with two thresholds: reported from a minute ahead, not
     followed from a day ahead, a write on such a row just above it; see step 6b);
   - in an assigning store that keeps the proposal, `v = max(stored + 1, min(proposed, server time + offset))`, so that
     no instance's clock moves its rows (a conditional store cannot portably, the condition would need the server's
     time);
   - the end of the range an explicit error instead of a version repeated.

**Why it is the best under these requirements.** Assigning in the store is the only way a racing put costs no extra
round trip; proposing is the only way stores without returns can order at all. Each store gets the first wherever it
can, the second only where it must, and the core one code path for both. Correctness needs only the invariant on
every path, no clock: the clocks only decide how often a conditional store refuses. Expected (to be measured): one hot
key back to the level before step 2 on PostgreSQL, on Redis / Valkey, and for single MongoDB writes; stores without
returns keep the measured cost of one more read and write per race.

**What changes:** the SPI's result, from conflicting hashes to applied version or refused per write; the core takes
the reported version (advance, the L1 install, messages); PostgreSQL and MongoDB (single writes) get the assigning
path; the contract tests check both ways, and the in-memory store runs in both modes, so that Lincheck and the property
tests cover both.

## Distribution

### Distribution: messages carry no values

On both stores a message is only **(kind, hash, version)**. A holder that needs the new value reads the row; values
never travel through change streams or notifications.

| Kind              | Holders do (only if the key is held and the message version is higher)                         |
|-------------------|------------------------------------------------------------------------------------------------|
| `WRITTEN`         | population on: read the row and apply what it holds (value or tombstone); population off: drop |
| `INVALIDATED`     | drop, no read                                                                                  |
| `EXPIRED`         | drop, no read (the maximum age was exceeded; distinct from `INVALIDATED` for stats only)       |
| `INVALIDATED_ALL` | clear L1, increment the epoch (no hash, no version)                                            |

- **Reads happen in the delivery path, batched:** per delivered batch, keep the held and older hashes and read them
  in one query (`WHERE id = ANY(...)` / `$in`). This does not stall delivery on a dead store in a way that
  matters: the messages come from the same store. A failed read drops the affected keys.
- **The read decides, the kind is a shortcut.** Whatever the row holds is applied under the version rule, so a
  message of the wrong kind costs at most one read, never correctness.
- **Age expiry sends a message (`EXPIRED`); size pruning, tombstone pruning and local eviction do not.** Only facts
  the whole cluster agrees on are distributed: an exceeded maximum age is decided by the store's clock and is the
  same for everyone, while size pruning only concerns the store's space and eviction is a local decision.
- **Rows carry an explicit state** (`VALUE` / `TOMBSTONE` / `EXPIRED`) rather than "value is null", which also keeps
  the pruning queries simple (one index on discriminator, state and write time). `EXPIRED` behaves like a
  tombstone.

How the adapters derive the kind:

- **PostgreSQL:** the library writes the `NOTIFY` itself, so the payload is `kind|hash|version`.
- **MongoDB:** from the event itself (measured, see below). A pipeline upsert is reported as `insert`, `update` or
  `replace`, so the adapter handles all three: `insert` and `replace` carry the whole document, so the state is
  read from `fullDocument`; `update` carries `updatedFields`, where the version is always present and the state
  only when it changed. `TOMBSTONE` means `INVALIDATED`, `EXPIRED` means `EXPIRED`, anything else (including no
  state in an `update`) means `WRITTEN` (two tombstones in a row look like a write; the read finds the tombstone).
  The value is projected out of events on the server (`fullDocument.value` and
  `updateDescription.updatedFields.value`), so watchers never receive it. No `UPDATE_LOOKUP`, no pre-/post-images.
- **Deletes carry no meaning, on both stores.** A delete event does not say why a row was deleted, so one from size
  pruning would look exactly like one from expiry, and dropping L1 copies on it would distribute size pruning after
  all. The Mongo watcher filters deletes out on the server (`operationType` in `insert`, `update`, `replace`);
  PostgreSQL does not notify them. Size pruning, tombstone pruning and the cleanup of expired rows delete
  silently. A key written again after its row was deleted gets the server time as its version, which is higher
  than the old one because time has passed since that write.

Why not values in messages: they spare holders one round trip, but PostgreSQL cannot carry them (`NOTIFY` is limited
to about 8 KB), every watcher would receive every value whether held or not, and "no value" would become ambiguous
(tombstone or omitted). (The 16 MB event limit turned out not to matter for this write shape, see the measurement.)
For comparison, today's MongoDB delivery already reads on every event (`UPDATE_LOOKUP`, per watcher, held or not).

Accepted cost: with population on, a write to a key held by N instances causes N reads (batched per instance), and
holders serve their old value for one round trip longer than with values in messages.

Measured (`MongoChangeEventExperimentTest`, MongoDB 4.4.29, 5.0.31, 6.0.28, 7.0.45, 8.3.13, 9.0.4, single-node replica
set):

1. **Event types of a pipeline upsert** (`$set` with `$$NOW` and the version expression, `$unset` of the value for
   tombstones and expiry):
   - 4.4 reports every pipeline update as `replace`, with the whole document.
   - 5.0 and later report it as `update` when the set of fields stays the same (same or new value, tombstone after
     tombstone) and usually as `replace` when fields are added or removed (value → tombstone or expired, and back).
     Not deterministic: 8.3 once reported "value after expired" as `update` with the state in `updatedFields`.
   - The version is always present (`updatedFields` or `fullDocument`); the state is in `fullDocument` for `insert`
     and `replace`, and in `updatedFields` exactly when it changed. Fields set to an unchanged value are omitted from
     `updatedFields` (a `writeTime` within the same millisecond was missing), so the key never appears in `update`
     events.
   - The server-side projection removes the value from all event types on all versions.
   - `upsert = true` changes neither the event types (identical sequences with and without it, every write of the
     sequence repeated with both settings) nor the time per write (differences within noise, 2,000 writes per
     variant). What triggers `replace` is adding or removing fields, not the flag.
2. **The 16 MB limit:** a document at the maximum size, written with a new value and then turned into a tombstone,
   produced `insert`, `update`/`replace` events without errors on every version, raw and projected. Without
   `UPDATE_LOOKUP` and pre-images an event is the document plus a little metadata, which the server accepts.

Measurement 2 (`MongoPopulationExperimentTest`, MongoDB 8.3, single-node replica set, one writer, N holders of one hot
key, each with its own client and change stream, 1 KB values changing on every write, 1,000 writes per variant,
each variant twice; "applied" is the time from the write's start until a holder has the new value, over all
holders; A takes the value from the event, B projects it out and reads the rows of each delivered batch in one
query):

| Journal default | Holders | A applied p50 / p99          | B applied p50 / p99          | B reads per write | Writer's ack p50, A / B  |
|-----------------|---------|------------------------------|------------------------------|-------------------|--------------------------|
| `true`          | 1       | 762–920 / 2,175–2,517 µs     | 1,067–1,071 / 2,107–2,259 µs | 1.00              | 707–862 / 778–824 µs     |
| `true`          | 4       | 1,064–1,069 / 2,266–2,871 µs | 1,305–1,310 / 2,297–4,508 µs | 4.00              | 988–1,001 / 995–1,009 µs |
| `true`          | 16      | 1,195–1,215 / 2,392 µs       | 1,940–2,089 / 3,106–3,840 µs | 15.94             | 971–976 / 1,206–1,307 µs |
| `false`         | 1       | 270–272 / 417–469 µs         | 603–613 / 970–991 µs         | 0.55              | 211–215 / 202–207 µs     |
| `false`         | 4       | 381–399 / 614–705 µs         | 791–802 / 1,233–1,409 µs     | 2.27              | 281–304 / 276–281 µs     |
| `false`         | 16      | 774–812 / 2,192–2,409 µs     | 1,511–1,681 / 4,673–5,757 µs | 8.79–8.94         | 520–545 / 519–581 µs     |

- **B costs holders about one read round trip more:** +0.15–0.3 ms with the default journal setting at 1–4
  holders, +0.8 ms at 16; about twice A's time with journal default `false`. Small in absolute terms,
  1.2–2 times in relative terms.
- **B loads the store with one read per holder and write** (fewer when events arrive in batches), and at 16
  holders this slows the writer itself by about 25 % with the default journal setting.
- **A measurement trap, fixed:** a holder's read can return a later write that is applied in memory but not yet
  majority-committed (no event yet). Counting that as applied made B look faster than A; only writes whose events
  arrived are counted.
- **Here every holder held the key**, the best case for A and the worst for B; the follow-up below measures the
  realistic case.

Follow-up for non-holders (`MongoNonHolderExperimentTest`, MongoDB 8.3, single-node replica set, 10,000 keys, 8
instances each holding 1 % or 10 % of them, 4 writers writing 20,000 times to random keys; A raw reads events as
raw BSON and decodes only held keys, A decoded decodes every event, B as before; each variant twice):

| Value | Held | Writes/s, A raw / A decoded / B         | CPU per instance, A raw / A decoded / B | Received per instance, A / B | Held p50, A / B    | B reads per write |
|-------|------|-----------------------------------------|-----------------------------------------|------------------------------|--------------------|-------------------|
| 1 KB  | 1 %  | 3,539–3,750 / 3,651–3,710 / 3,617–3,623 | 324–347 / 313–358 / 320–342 ms          | 29.6 / 8.8 MB                | ~1,300 / ~1,670 µs | 0.08              |
| 1 KB  | 10 % | 3,582–3,612 / 3,637–3,650 / 3,553–3,690 | 329–358 / 350–365 / 324–338 ms          | 29.6 / 8.8 MB                | ~1,330 / ~1,620 µs | 0.70              |
| 10 KB | 1 %  | 2,982–3,144 / 3,096–3,119 / 3,272–3,285 | 428–437 / 467–470 / 355–359 ms          | 214 / 8.8 MB                 | ~1,470 / ~1,690 µs | 0.08              |
| 10 KB | 10 % | 2,852–3,057 / 2,705–2,823 / 2,719–3,008 | 444–451 / 449–500 / 429–466 ms          | 214 / 8.8 MB                 | ~1,500 / ~1,880 µs | 0.70              |

- **Holders gain about 0.2–0.4 ms with A** (20–25 %), as in measurement 2.
- **Every instance pays for it in bytes:** A sends each instance every value, 3.4 times B's traffic with 1 KB values
  and 24 times with 10 KB. Here that is localhost; across a network, 8 instances at 3,000 writes/s of 10 KB values
  are about 240 MB/s leaving the store, against about 10 MB/s with B.
- **CPU and writer throughput barely differ;** raw versus decoded events makes no clear difference. With 10 KB
  values A costs instances up to about 25 % more CPU at 1 % held.
- **B's store reads follow the holders** (0.08 reads per write at 1 % held, 0.70 at 10 %), negligible unless many
  instances hold the same hot keys (measurement 2: at 16 holders of one key the writer slowed by about 25 %).

**Conclusion (confirmed 2026-10-21): messages carry no values, on MongoDB too.** Values in events win only when many
instances hold the same keys, and cost traffic that grows with instances × writes × value size; reading held keys
costs in proportion to what instances actually hold. Values in events could become a MongoDB opt-in for hot keys
if there is ever demand; not built in advance.

### Distribution modes

*Decided 2026-10-21.*

`withDistributionMode(DistributionMode)`, set at most once, replaces `withPopulation()`:

| Mode                   | Subscription                   | A write elsewhere           | An invalidation or expiry elsewhere |
|------------------------|--------------------------------|-----------------------------|-------------------------------------|
| `NONE`                 | none (no listening connection) | not seen                    | not seen                            |
| `INVALIDATE` (default) | yes                            | held copy dropped           | held copy dropped                   |
| `UPDATE`               | yes                            | held copy re-read (batched) | held copy dropped                   |

- **One setting, three levels:** population is built on invalidation (same subscription, same messages; only a
  write is applied differently), so "population without invalidation" would distribute writes but not removals.
  An enum makes that combination unrepresentable and leaves room for a level.
- **Names (renamed 2026-10-22, were `INVALIDATION` and `POPULATION_AND_INVALIDATION`):** each value says what a
  holder does on a change elsewhere, and a write is a change too. That is how comparable libraries name it: Redisson's
  `SyncStrategy` (`NONE`, `INVALIDATE`, `UPDATE`), Infinispan's invalidation mode, Hazelcast's
  `invalidate-on-change`. The combined name read as if invalidation were a feature added on top. `UPDATE` rather than
  `UPSERT`: a holder's copy is updated, never inserted (invariant 8; Redisson's `UPDATE` does insert), and upsert
  already names the store write.
- **`INVALIDATE` is the default:** the cheapest level that keeps L1 correct (a dropped key costs a store read only
  if it is read again), with the versions, gap detection and revalidation that JetCache's best-effort sync lacks.
- **Population stays opt-in:** it reads eagerly, one store read per write and holding instance, whether the copy is
  read again or not (measured on MongoDB: 16 holders, 16 reads per write, the writer about 25 % slower).
- **`NONE` is JetCache without `syncLocal`:** for short-lived local copies or data that rarely changes, saving the
  listening connection and its cost on the store (on PostgreSQL about 33 µs of CPU per write and listening session).
  Nothing bounds how long a copy changed elsewhere is served except Caffeine's expiry, so if neither
  `expireAfterWrite` nor `expireAfter` is configured, L1 gets `expireAfterWrite` of the store's maximum age (JetCache
  goes further: a copy filled from Redis gets the value's remaining time, its local expiry ignored unless
  `useExpireOfSubCache`, checked in `MultiLevelCache` 2026-11-23); `policy()` shows it. `expireAfterAccess` alone
  does not bound the age, so the default is added next to it. Without a subscription there are no gaps, no
  revalidation and no messages for negative caching; held values count as trusted. `invalidateAll()` and `invalidate` reach only the store and this instance's L1.
- The property test covers `INVALIDATE` and `UPDATE`; its convergence oracle does not
  apply to `NONE` by design, which has unit tests of its own.

### How a message finds the held key: `InternalKey` compares by hash

Messages carry only the hash, so L1 must be searchable by it. `InternalKey` compares by its hash instead of by
key: a message builds a lookup key from the hash alone and finds the held entry directly in Caffeine, and the
registry of minimum versions for loads in flight is keyed the same way. Whatever Caffeine holds is exactly what
messages find, including during evictions, expirations and loads in flight.

- **Identity is the `Hash`; `InternalKey` holds its two `long`s** (decided after the benchmark below):
  - Every key's hash is a `Hash` of 128 bits (built-in key types, and custom ones from the `Hasher`), whose two `long`s
    the `InternalKey` copies and compares; its hex is made once, on demand, from a `Hash` of them. Copied rather than
    the `Hash` kept (measured 2026-11-20, `HitPathBenchmarkTest`, one session): the JIT allocates no `Hash` on a hit
    then (escape analysis), 24 bytes less per hit (72 against 96 bytes per `String` key), and a held key is one object,
    not two; the time per hit was the same, the cache of the benchmark fitting the CPU's caches. Built-in key types
    (`String`, `Long`, `Integer`, `UUID`, enums) are hashed by `Hasher.builtInHash`, one shot, seeded per kind (see "The
    stored hash format"), and the bits are read directly, so no string is created on the hit path; the hex the stores
    see is the same `Hash`'s (`toHex()`). One shot needs no stream, so no thread-local, no `Thread.isVirtual()` check
    and no pool. Measured 2026-11-19 (`HashStreamBenchmarkTest`, JDK 25, a loaded laptop: numbers to repeat on the Linux
    baseline), the ways before and those considered:
    - one shot, as built: 16 ns per 19-char `String` key, 5 ns per `Long` key, alike on platform and virtual threads;
    - a stream per platform thread, as before: 20–23 ns per `String` key, 7 ns per `Long` key, 32 bytes (the result);
    - a fresh stream: 33–42 ns and 416 bytes (a 264-byte buffer inside), what a virtual thread would pay per key;
    - a stream per thread on virtual threads too: never reused, so a stream per request kept for the thread's life,
      about 416 bytes per live virtual thread, which JEP 444 advises against;
    - a pool of streams striped by thread id: 10 to 18 times slower under 4 threads unpadded (slots sharing cache
      lines), padded close for `Long` but twice the time for `String`; every key writes shared memory.
    Custom keys return their `Hash`, which the core holds alike; no hex is made or parsed on the hit path.
  - A whole hit (`HitPathBenchmarkTest`, 2026-11-20, JDK 25, a laptop, 1 thread, `getIfPresent` on 10,000 keys): plain
    Caffeine 22 / 22 ns per `String` / `Long` key; a `DistributedCache` with built-in hashing 72 / 48 ns and 72 / 96
    bytes; with a hash provider 76 / 47 ns and 208 / 152 bytes; the hex string the way before, as a model, 118 / 91 ns
    and 497 bytes. To repeat on the Linux baseline, where 4 threads can be measured too.
  - A lookup by another string, one of the library's own rows (`#…`, such as the heartbeat's), is kept and compared
    as the string. Which representation a lookup uses follows from the hash string alone, so every instance decides
    it the same way, and a 32-hex string never equals any other string, so the two never need to be compared.
  - The hex string is produced only for the store and messages, and cached in the wrapper. Row ids and messages
    carry it; a message lookup parses it back into the `Hash`.
- **The user API:** `Hashable` and `HashProvider` return a `Hash`, computed with the supplied `Hasher`, so every row
  id has one form (see "The stored hash format").
- **Documented contract:** keys that are `equals` must produce the same hash (already required in practice).
- **Cost:** hashing on every user call, since a new wrapper has no cached hash: 2–4 times a plain hit and 32 bytes
  per call (measured below), against 5–7 times and about 500 bytes for the hash string.
- **Possible refinements, only if needed:** avoiding the `HashValue128` allocation, or a faster hash for built-in
  key types, which would have to give the same bits as today's stream so that stored rows stay compatible.

Measured (`HitPathBenchmarkTest`, JMH 1.37, JDK 25, `getIfPresent` on a filled cache of 10,000 keys, keys like
`user:000123:profile` or random `Long`s, one fork, 3 × 1 s warm-up, 5 × 1 s measurement, average time per call
and thread):

| Variant                                               | `String` key, 1 / 4 threads | `Long` key, 1 / 4 threads | Allocated per call  |
|-------------------------------------------------------|-----------------------------|---------------------------|---------------------|
| plain Caffeine                                        | 21.1 / 17.3 ns              | 17.0 / 15.0 ns            | 0                   |
| wrapper compared by key (today)                       | 18.1 / 14.3 ns              | 18.1 / 12.8 ns            | 0 (escape analysis) |
| by hash string, as today's `Hasher.getHash()`         | 117.9 / 102.6 ns            | 85.0 / 76.3 ns            | 496 B               |
| by hash string, reused stream, hex from the two longs | 186.7 / 168.4 ns            | 149.2 / 130.4 ns          | 168 B               |
| by the two longs (compact form)                       | 65.9 / 62.5 ns              | 45.5 / 29.0 ns            | 32 B                |

- **The hash string costs too much on the hit path:** 5–7 times a plain hit and about 500 bytes of garbage per
  call (at a million hits per second, 500 MB/s). Formatting the hex from the two longs is even slower.
- **The two longs cost 2–4 times a plain hit** (about 30–65 ns instead of 15–20) and 32 bytes per call, most of it
  hashing the key through the stream. Small next to a write (0.5–1 ms), so the compact form is the decision.

Rejected alternatives:

- **A side index from hash to `InternalKey`:** every L1 change, including evictions and expirations inside
  Caffeine, would have to update it in the same step; a path that forgets it makes an invalidation miss a held
  key, which then serves an outdated value without any error.
- **Reading every notified row to get the key, as the old version does:** it keeps comparing by key, but store
  reads then grow with instances × writes whether anyone holds the key or not (16 instances at 5,000 writes/s are
  80,000 row reads/s), invalidations and expiries need reads too, and with population off all of them only serve
  to drop keys. Not needed: the compact form keeps hashing on the hit path affordable.
- **The key in the message:** Mongo update events contain only changed fields, so the key would need `UPDATE_LOOKUP` or
  post-images.
- **A memo of the hashes, weak keys found by `equals`** (measured 2026-12-01, `HashMemoBenchmarkTest`, the user's idea
  while the JCache spike's serialized keys were weighed): a hash computed once per key value, kept while the local cache
  holds the key object (weak keys, so the memo is bounded by the cache and needs no rule of its own, and, a memo of a
  pure function, cannot go stale: equal keys must hash alike by contract), looked up by the key's `equals`/`hashCode`
  before computing. No ready concurrent map has weak keys found by `equals` (Caffeine's and Guava's compare weak keys by
  identity, `WeakHashMap` is not thread-safe), so a small one of its own. Measured with a new key object per call equal
  to a held one, as `SimpleKey` and JCache's copies make them (1 thread; JMH, JDK 25, a laptop; the 4-thread run too
  noisy to read): a `Long` hashed in 14 ns and 112 B, from the memo in 11 ns and 40 B, a local hit 66 against 72 ns; a
  two-field key hashed by a `Hasher` 30 ns and 254 B, from the memo 44 ns, a hit 121 against 121 ns; a `Date` hashed by
  its Java serialization 288 ns and 2,688 B, from the memo 13 ns and 40 B, a hit 411 against 67 ns and 2,721 against 73
  B. Not in the core: for built-in keys and keys hashed over their fields the lookup costs as much as the hash or more.
  Only a serialized key gains (six times on a hit, and the garbage, 2.7 GB/s at a million hits per second), so the memo
  would belong only where keys are hashed that way; the one such place weighed, a JCache provider's last resort, was
  decided against the same day (keys hashed as in the Spring integration, see "JCache provider").

### Connection sharing: always per database

Listening connections are shared between caches, always per database: one session per listener `DataSource` on
PostgreSQL, one change stream cursor per `MongoClient` and database on MongoDB, one stream reader per Redis driver
(per keyspace in a cluster). There is no sharing mode to choose. Narrower levels (per cache instance, per table or
collection) have no case left: on PostgreSQL their reason was pgjdbc's limit of about 750 notifications/s per
session, which the listener taking over pgjdbc's stream does not have (nor had R2DBC, used until 2026-10-28: one
session carried 30,000/s, below); on MongoDB per database is what one cursor needs anyway; what remains is
"isolation", with no concrete case behind it.

- **Sharing keys, by identity:** PostgreSQL's is the listener `DataSource`; MongoDB's is the `MongoClient` and the
  database; Redis's is the driver, and in a cluster the keyspace. The polled stores, MariaDB and MySQL, share their
  polls the same way since 2026-12-08: one statement per table, its data source and timeout, for all its caches (see
  History, "One poll per table").
- **One shared session / cursor / reader per key**, reference-counted in a registry; every cache has its own
  subscription with its own worker queue (coalescing hash set, generous overflow limit with drop and `onGap()`). The
  shared thread never calls into a cache, so it cannot deadlock on a cache's lock.
- **PostgreSQL: a channel per cache** (table and discriminator), dispatched by channel name, so the payload stays
  `kind|hash|version`. Channel names are limited to 63 bytes, longer ones are shortened with a hash. No extra
  PostgreSQL CPU: every `NOTIFY` wakes every listening session anyway. As few sessions as possible is also cheapest
  for PostgreSQL: every listening session costs it about 33 µs per write.
- **PostgreSQL: joining without a poll:** a join is a `LISTEN` sent on the shared session's stream, answered through
  the listener's thread.
- **MongoDB: widening and narrowing reopen with `resumeAfter`;** no discriminator filter on shared cursors (the client
  drops scopes nobody subscribed to); a cache whose collection is already covered registers directly.
- **Redis: one reader per driver**, each on a connection of its own, reading every stream of the driver's caches with
  one blocking `XREAD` on a single server or behind Sentinel. One `XREAD` may only read streams of one hash slot,
  which a keyspace's hash tag is, so in a cluster there is one reader per keyspace; a server that answers as a single
  one but refuses `CROSSSLOT` (Azure Managed Redis under its Enterprise cluster policy) splits its reader the same way
  the first time it refuses. A stream subscribed meanwhile is read within the block time (one second), from the
  position taken when it subscribed, so it misses nothing.
- **A lost connection reaches every subscriber:** a failed session, cursor or read means `onLost()` for every cache
  on it; the first cache to ask (`resume()`, "Supervision") re-establishes it, and the core counts the resume as a gap
  for each cache resuming. Missed history is a gap for every cache it concerns: on MongoDB a stream that can no longer
  resume (errors 280 and 286), on Redis a skipped entry number (trimmed, or lost with a failover).
- **A suspected silent connection costs the others only what the store's history forces:** when one cache's
  heartbeat suspects the shared connection went silent, it is reconnected for everyone. MongoDB reopens from the
  resume token and Redis reads on from each stream's position, so the other caches miss nothing and are told nothing;
  PostgreSQL keeps no history, so the others get `onGap()`.
- **Failed applies are dropped:** dropping a key is always safe, as for failed reads.

Measured (`PostgresR2dbcCeilingExperimentTest`, removed 2026-10-28 with R2DBC; PostgreSQL 18, one R2DBC session
listening on 20 channels as for 20 caches, writes spread over all channels by 8 or 16 paced writers, each rate twice):

| `synchronous_commit`     | Target writes/s         | Reached             | Arrival p50 / p99                        | Lost | PostgreSQL CPU per 1,000 writes |
|--------------------------|-------------------------|---------------------|------------------------------------------|------|---------------------------------|
| `on` (default)           | 5,000 / 10,000–40,000   | 5,000 / 7,370–7,610 | 0.3 / 1.3–1.5, then 1.0–1.1 / 1.4–1.5 ms | 0    | 91–101 ms                       |
| `off` (measurement only) | 5,000 / 10,000 / 20,000 | as targeted         | 0.5–0.6 / 1.0–1.6 ms                     | 0    | 95–110 ms                       |
| `off` (measurement only) | 40,000 / 80,000         | 29,700–30,300       | 0.5–0.6 / 1.2–1.5 ms                     | 0    | 88–90 ms                        |

- **One session carried every rate PostgreSQL could write** (about 7,500 single-row writes/s with default commits
  on this machine, about 30,000/s without commit flushes) at about 0.5–1 ms p50, under 1.5 ms p99, nothing lost.
  Its own limit lies above 30,000 notifications/s; PostgreSQL's write path is the bottleneck, not the listener.
- **So sharing per database has no throughput downside on PostgreSQL** with R2DBC.

### Heartbeat: a silent feed is noticed by the core

*Decided 2026-10-23.*

A change feed can stop delivering without any error (a silent feed: a network that silently stopped carrying, a
cursor or listening session stuck without failing), and the cache would believe it is in step while it misses every
change. Only a heartbeat notices that, and it sits in the core, so that no adapter has to build one:

- **The beat is an ordinary write:** every interval (`withHeartbeatInterval`, 10 s by default, ±20 % jitter) each
  instance with distribution invalidates a reserved key (hash `#heartbeat`, which no built-in hash can be; a custom
  hash equal to it is refused) and expects the announcement before its next beat. No SPI method: any `ChangeFeed`
  that fulfils its contract carries it. One tombstone row per cache, pruned and recreated like any other.
- **The own beat's exact version:** only the announcement at the very version this instance's beat was applied at
  (the store's, where it assigns one) proves that its own beat arrived; a key's versions only grow and an equal one is
  refused, so no other beat has it. Not "it or a larger one": with two writable primaries (a split brain, a failover
  that left the old primary taking writes) an instance's commands may reach one and its reader the other, whose beats
  of other instances, at larger versions, would pass for its own while it misses every write of its own side (decided
  2026-12-09, see History). The versions announced are kept as they arrive, as the echo may come before the store's
  answer, and the delivery keeps every beat when it compacts or drops a backlog. **Polled stores keep "or larger":** a
  poll returns a key's latest version only, read where the commands write, so a later beat there proves the own one
  was stored; only one announced since the last tick counts (one heard before, lost later in a failover, would count
  for every own beat below it). **A beat refused** (another instance's stored at an equal or larger version, possible only where the
  core's version is applied conditionally: the stores with a feed built in assign theirs) is sent once more above the
  stored version, read through the commands' path; refused again, none this interval.
- **A missed beat** makes the feed silent: counted as an interruption, the state `DEGRADED`, nothing held trusted
  (every read checks the store), as when an adapter reports `onLost()`; and the core resumes the subscription, which
  re-establishes it although it seems alive (see Supervision). The next announcement of the reserved key ends the
  silence with a gap: what was announced meanwhile may be lost, so what is held is revalidated.
- **No beat while the store guard is open:** the store being down is the guard's business, not the feed's. **Two beats
  failing in a row** (the guard closed) count as a missed one (decided 2026-12-04, revising "a store that does not
  answer is the guard's business"): a beat bypasses the guard, which so never saw these failures, and a cache whose
  beats fail cannot prove its feed's health. Found while chasing a Redis Sentinel test failure (later explained as the
  test's own, see History, 2026-12-07): a cache left on a node
  that takes no writes, its reads answering and its reader receiving nothing, stayed `SYNCHRONIZED` and served a value
  its store had lost (`InternalSimulationTest#a_silent_feed_is_found_also_while_the_beats_fail`, which failed before).
- **Beats are invisible:** neither applied to L1 nor counted in the message stats.
- **Bound:** a silent feed is noticed within about two intervals; until then, copies changed elsewhere can be served
  (as without the heartbeat, but bounded).
- **Tested:** the decisions per tick (unit), a paused in-memory delivery (fails with the beats disabled), a MongoDB
  change stream held from reading, and two writable primaries: the deterministic property test's split (the plain
  instance's reader on the other primary for three intervals, ended without a gap; with "or larger" 250 of 300 runs
  fail, all on profiles with a feed) and `InternalSimulationTest#with_two_writable_primaries_…` (every first beat
  refused; fails without the beat sent again, and with a refused beat counted at its proposal).

### Supervision: the core resumes the feed

*Decided 2026-10-23.*

A feed does not heal itself: it reports a lost delivery (`Listener.onLost(cause)`) and re-establishes it when asked
(`Subscription.resume()`). When to ask, how long to wait, and noticing a feed that stopped without a word are the
core's, the same for every adapter:

- **On `onLost`:** the cache is interrupted (`DEGRADED`, every access checks the store) and resumes at once, then
  with backoff (250 ms, doubling, at most 30 s, ±20 % jitter) until `resume()` returns. **Every resume is a gap**
  (revalidation): the feed need not deliver what was written meanwhile, and the core keeps no second, lossless path.
  Until 2026-10-23 `resume()` returned whether nothing was missed (MongoDB from its token), which saved one
  version-only pass over the held keys per resume at the cost of a second recovery path in the core and in every
  adapter. A loss reported during an attempt asks for another.
- **On a missed heartbeat:** the same resume, although the feed seems alive: a connection the network stopped
  carrying without a word is re-established instead of waited for.
- **Shared sessions:** a feed shared by several caches re-establishes it once per loss, whoever asks first; the
  others find it done (a generation per connection or stream). Only a cache not told of a loss can suspect the
  session of silence: for one told, a session there now is a newer one (otherwise a cache resuming after another
  already reconnected tore down the fresh session, failing the probe of a cache joining meanwhile; found by
  `PostgresConnectionTest`). One that re-establishes a session that seemed alive tells the other caches still
  delivering on it a gap where the store keeps no history (PostgreSQL).
- **What went from the adapters:** both reconnect loops with their backoff, and the PostgreSQL listener's own
  heartbeat (a self-notification every 10 s, with its timer and worker threads); the probe on subscribing stays (it
  detects a transaction-mode pooler). MongoDB still reopens from the token, so that the other caches on the shared
  stream miss nothing.
- **Contract:** `ChangeFeed` point 5, tested by the change feed contract (a loss induced, `resume()` restores
  delivery; resuming a delivery that seems alive keeps it delivering).

### The polling feed

*Worked through 2026-10-24.*

A generic `ChangeFeed` for stores without a native one, from the musts only. One poller per instance and cache.

**What it polls:** the rows of the cache written since its cursor, by write time, without values: key, state,
version. The kind comes from the state (`VALUE` → `WRITTEN`, `TOMBSTONE` → `INVALIDATED`, `EXPIRED` → `EXPIRED`), a
change of the control key is `INVALIDATED_ALL`. **Every write must set the write time, also expiry:** today expiry
keeps the old write time (so an expired row is already old enough for the next tombstone pruning, and its grace
period is in effect zero); with the poll it must take the store's time, so that the poll finds it and the grace
period counts from the expiry. Ages only matter for value rows, so nothing else changes. Size pruning and the delete
of hidden rows are silent, and the poll does not see them, as intended.

**One index for poll and maintenance:** `(discriminator, write_time)` instead of today's
`(discriminator, state, write_time)`. The poll is a range on it; expiry (value rows older than the maximum age) and
tombstone pruning become ranges with the state as a filter, scanning the few tombstones and expired rows along.

**The overlap: why, and how small.** A write gets its time when its statement runs and becomes visible at commit, a
moment later (the window found for `invalidateAll`). A poll advancing its cursor to "now" would miss a row committed
just after with an earlier write time. So each poll reads from `cursor - overlap`, and duplicates are no-ops by the
version rule. **The overlap stays small (default 2 s), and the writers cover what it does not:** a write whose call
took longer than the overlap, or failed with its outcome unknown, may have committed too late for every poll; the
writer recognises that (it timed its own call) and touches the key again once the write must be over (after twice
the store timeout for an unknown outcome): an invalidation, announced through the next poll. A rare case, one extra
write, a miss for holders.

**Loss without loss:** a failed poll keeps its cursor and tries again; nothing is lost, since rows persist. The only
limit is the grace period: tombstones and expired rows are deleted after it (5 minutes), so a poller that could not
poll for longer than the grace period minus the overlap may have missed some, and reports `onLost`; the core
resumes, which is a gap. Below that limit, a failing poller stays silent, and the core's heartbeat notices the
silence after its interval and checks every access against the store meanwhile, as for any silent feed. **The poll
interval must be well below the heartbeat interval** (defaults: poll 1 s, heartbeat 10 s), checked at build time.

**The contract of `ChangeFeed`:** points 1, 2, 4, 6 and 7 hold as they are (a message per change found, its version,
from subscribing until closing, reads through the same store, the own cache only). **Point 3 does not:** a poll sees
only the latest state of a key, not every write since the last poll. The core needs no more than that: the version
rule, the minimum versions of loads and writes in flight, the heartbeat and negative caching all compare with the
highest version, and population reads the row anyway. So point 3 can be relaxed to "per key, at least the latest
write since the last delivery arrives, and none older after a newer one", which the native feeds fulfil as well.
**This weakens the contract; it adds no condition.**

**Cost, core side: depends on the write rate, and can be high.** Every instance runs one indexed range query per
interval, returning every change of the last interval plus overlap: about `instances × write rate × (interval +
overlap)` rows of key and version per second across the cluster. With 10 instances and 100 writes per second:
3,000 small rows per second; with 50 instances and 1,000 writes per second: 150,000. Polling suits moderate write
rates and few instances; above that a native feed is the way (both databases here have one). Latency: up to the poll
interval, against milliseconds for a native feed.

**Built 2026-10-24 (step 4), in the core:** `InternalPollingStore` wraps a store that offers a `ChangeScan` (the new
optional SPI primitive: the changes of the cache's rows written within a window, by the store's clock, as messages
without values) but no `ChangeFeed`, and is one: the core chooses a native feed first, else the poller, else only
`DistributionMode.NONE`. Departures from the study above, found while building it:

- **The scan reports no `INVALIDATED_ALL`:** every poll reads the cut-off (a read of no keys) and announces a change of
  it itself, so a slow `invalidateAll` cannot slip past the overlap (re-announcing it would mean another
  `invalidateAll`, which hides the writes in between).
- **The touch rewrites a key as it is, conditionally on its version** (a value with the same bytes, a tombstone or
  expired row as a tombstone), not with an invalidation, so a slow put keeps its value; rows hidden by the cut-off
  are skipped (rewritten, they would come back). A slow expiry, which returns no keys, touches the expired rows a
  scan of its window finds.
- **An `invalidateAll` landing during the touch** (found 2026-11-28 by `InternalCoreTest` on MariaDB and MySQL: a
  `putAll` of 1,500 values, one row per transaction, was touched in the background while the test's `invalidateAll` ran,
  and values came back after it returned): the touch reads, finds nothing hidden, and rewrites after the control row was
  written, so the rows get a write time after the cut-off. Fixed in two parts. **The touch of a write that returned late
  runs as part of that write, before it returns**, not in the background: an `invalidateAll` its caller issues
  afterwards comes after the touch, so it cannot race (a slow write takes about twice as long, rare and the price of
  correctness). **The touch checks the cut-off after its rewrite, as a load does**, for what remains (an `invalidateAll`
  running concurrently with the write, here or on another instance, and the later touch of a write whose outcome was
  unknown): if the control row moved, every row the rewrite applied is invalidated, conditionally on the version it
  applied, so that a newer write meanwhile stays. The undo alone, the first fix, was not enough: on MySQL the rewrite of
  1,500 rows takes seconds, all visible until it. Where the new cut-off is a backdated one that may not have hidden the
  row, the undo costs a load of it, never a value that should be gone (the absolute write times the exact check would
  need are not in the SPI, ages only). No SPI change. Reproduced first by
  `InternalPollingTest#a_row_touched_while_an_invalidate_all_lands_does_not_come_back`.
- **A failed poll reads from the same point next time;** only failures longer than the grace period of tombstones
  minus the overlap report a loss. `withPollInterval` (1 s by default) must be at most half the heartbeat interval,
  checked at build.

Tests: `ChangeScanContractTest` (the in-memory store: within the window, no deletes, own cache only, no control row),
`InternalPollingTest` (distribution, `invalidateAll` through the cut-off, an expiry older than a poll's window, the
touch of a slow write and of an unknown outcome, a hidden row not touched back, the grace period and resume, the
interval check), and the property test with stores offering only a scan. Mutation-checked: nothing delivered, no
overlap, no touch, no cut-off read, an expiry keeping its old write time each make tests fail. PostgreSQL and MongoDB
keep their native feeds and implement no scan yet (a plain JDBC adapter would).

**Built 2026-10-24 (step 5), the two levels:**

- **`Store`** stays the rich contract, implemented natively by PostgreSQL and MongoDB (one round trip per batch,
  their own feeds); nothing changed for them.
- **`PrimitiveStore`** (after the refactoring below; built as `RowStore` and `GenericStore`) is the floor: the primitives only (read by id with ages, upsert, replace on a version, insert if
  absent, delete on a version, scans without values), atomic per row, versions, write times and stamps by the store.
  It builds the whole `Store` and a `ChangeScan` from them: one primitive per key, maintenance by
  scans in memory (expiry and size pruning read the heads of all value rows of the cache per run: fine for moderate
  sizes, the cost a native adapter avoids), the cut-off as a reserved row. With the core's poller, an adapter
  implementing the primitives only has a distributed cache.
- **The proof: `jdbc.JdbcAdapter`**, plain JDBC in standard SQL (`MERGE` with `NEXT VALUE FOR`, `UPDATE`/`DELETE ...
  WHERE version = ?`, an `INSERT` failing on a duplicate key, `CURRENT_TIMESTAMP`), tested on H2 in memory, so in
  every build without Docker. Versions and stamps come from one sequence: a new row starts above every earlier
  version without any clock, which closes the clock residual of step 3 for it. The table, its index on the write
  time and the sequence are created if missing.
- **Tests:** the store contract (33) and the change scan contract (5) on H2, the property test on H2 with
  distribution by polls only (4 seeds), an adapter test (schema, discriminators, distribution, `invalidateAll`).
  Mutation-checked: old values read, hidden rows counted in size pruning, an upsert keeping its version, an insert
  starting at 1 (the last one survived until a contract test for a key created conditionally after its row was
  deleted was added, which every store now runs).
- **Not done:** the core suites (`InternalCoreTest` and the others) on H2: they wait for messages in milliseconds,
  which polls do not deliver; the property test covers the core on it instead. Databases other than H2 are
  untested; the SQL is standard, but `SELECT CURRENT_TIMESTAMP` without `FROM` and the duplicate-key `SQLState` 23
  are where others may need a dialect.
- **Moved to MariaDB (2026-10-25)**, instead of H2: the tests run on `mariadb:11.8` in a container behind HikariCP
  (so they need Docker now). MariaDB has no `MERGE`, no `TIMESTAMP WITH TIME ZONE`, a `BLOB` of 64 KB, and before
  10.3.2 refused a subquery on the table an `UPDATE` writes: the SQL became portable (an upsert as `UPDATE`, then `INSERT`
  where nothing matched, a concurrent insert updated after all in the same transaction; a conditional insert as
  `INSERT ... SELECT ... FROM (SELECT 1 AS x)` without casts; the cut-off through a derived table), and what SQL
  leaves open comes from a dialect by the product name (MariaDB: `LONGBLOB`, `DATETIME(6)` in UTC,
  `UTC_TIMESTAMP(6)`; otherwise the standard's). All 50 JDBC tests pass on it. The standard dialect (H2, HSQLDB) is
  untested since H2 went. Not supported: MySQL (no sequences), PostgreSQL through JDBC (`nextval`, `bytea`, and a
  duplicate key aborts the transaction; it has its own adapter), SQL Server (`datetimeoffset`, `varbinary(max)`),
  Oracle, DB2, Derby (`SELECT` without `FROM`, their sequence syntax): a dialect each, if ever wanted.
- **Saved for later (2026-10-25): an adapter per SQL database.** A "general JDBC" adapter choosing its dialect
  behind the user's back promises too much. The plan: `JdbcStore` as an internal base (the store logic on the
  primitives, the portable SQL, transactions, error classification), parameterised by a dialect; a small public
  adapter per database (`MariaDbAdapter` first, others only on demand), each with its own documentation and test
  container; the standard dialect dropped, or kept only with H2 back as a tested target. (MySQL would need a counter
  table instead of a sequence: outdated since the thin SPI, which uses no sequence in the JDBC store.) Native
  adapters stay where a database has notifications or `RETURNING`. **Decided 2026-11-02 (user):** MariaDB and MySQL
  are dialects of the one JDBC store, each with a public adapter of its own (see "MariaDB and MySQL: dialects of one
  store, an adapter each"). **The focus
  first: databases that support every distribution mode natively** (a change feed of their own, as PostgreSQL and
  MongoDB), not ones polled. Candidates with a feed of their own, to look into on demand: CockroachDB
  (changefeeds, speaks the PostgreSQL protocol), SQL Server (Query Notifications, Change Data Capture), Oracle
  (Continuous Query Notification), Redis (keyspace notifications: fire and forget, no replay), DynamoDB Streams,
  Couchbase (DCP), etcd (watch).

**SPI refactoring (2026-10-24, after step 5), names only, no behaviour changed:**

- **Feed vocabulary:** `Message` → `Change`, `Kind` → `ChangeKind`, `Listener` → `ChangeListener` (`onMessages` →
  `onChanges`), `Subscription` → `ChangeSubscription`, next to `ChangeFeed` and `ChangeScan`.
- **Row fields:** `Row.written`/`RowHead.written` → `stamp`, `RowHead.id` → `hash`; `ReadResult`/`VersionsResult`
  `invalidatedAll` → `cutoff`, `VersionsResult.written` → `stamps`.
- **Types for loose maps:** `invalidateIfUnchanged` takes `Collection<Expected>` (`Expected.ifVersion(hash, v)`,
  `Expected.ifMissing(hash)`) instead of `Map<String, Long>` with a magic `MISSING`; `WriteResult` has three fields,
  `version` being the written version or, on a conflict, the current one (`0` if none).
- **One abstract class for the floor:** `PrimitiveStore` (implements `Store` and `ChangeScan`) replaces the interface
  `RowStore` and the class `GenericStore`: the primitives are its protected abstract methods, the `Store` methods are
  built on them and an adapter may override any with a native one. `JdbcRowStore` → `JdbcStore`.
- **Fewer files (22 → 18):** `StoreFactory` folded into `Adapter` (which only extended it); nested where a type has one
  owner: `ChangeKind` → `Change.Kind`, `RowHead` → `PrimitiveStore.Head`, `Format` → `StoreSettings.Format`. The
  core's own `InternalCore.Change` (what an atomic update found and left), which hid `spi.Change`, is now `Update`.

**Fixed: the polling store's touch re-stamped the control row (found and fixed 2026-11-12).**
`InternalPollingStore#touch` rewrites the keys of a write that may have come too late for every poll, "as they are
now", conditionally on their version: at once for a write slower than the overlap, two operation timeouts later (20 s
by default) for one with an unknown outcome. The control row of `invalidateAll` is among them when that write was
one. Writing it again gives the row a new write time, and every value row written at or before the control row counts
as missing: so the touch hides every value written between the control row's write and the touch, by any instance
(confirmed writes lost from the store). Twenty seconds later the row may even be a newer `invalidateAll`'s, which the
touch re-stamps all the same. Value rows touched get a new write time too, so they live another maximum age (milder).
Only the polled stores (MariaDB, MySQL). The deterministic test at 40 phases lasts about 17 simulated seconds, so the
20 s touch rarely fired within a run; at 120 phases the existing test fails on jdbc in 49 of 50 seeds, every failure
a lost confirmed write, the profiles with a feed green. Options were a reserved row announcing a late `invalidateAll`
(a new row kind) or re-stamping the rows written since; **the second was built (the user's choice, b):**
`InternalPollingStore#touchValues` never rewrites the control row (a value row the control row hides stays hidden);
`#touchControl` reads the control row and the rows changed since its write in one read (their ages comparable),
rewrites the control row conditionally (refused: a newer `invalidateAll` announces itself, nothing re-stamped), waits
the store's clock allowance (as `invalidateAll` does: a clock counting in milliseconds would stamp the next write
alike), rewrites the rows that were younger than it, then reads once more for rows committed meanwhile. A row whose
commit becomes visible later than the overlap stays hidden (the race accepted, as the scan's overlap is accepted
elsewhere). Found on the way: the test's in-memory clock counted milliseconds where the jdbc profile says
microseconds, and the harness clock ran ahead of simulated time on reads in the MILLIS profiles (capped within the
simulated millisecond). `InternalSimulationTest` covers the late touch (a microsecond clock); the deterministic
property test green on every profile at 600 phases over several batches of seeds.

## Expiry and `invalidateAll`

### Maximum age: expiry is distributed, the copies capped by it

The store's maximum age (for all values; per entry, see "Maximum age per entry") decides
how long a value is valid, counted from its row's last write on the store's clock; Caffeine's settings decide how long
this instance keeps its copies, within it. Enforced in three places:
- **On read:** the store returns rows older than the maximum age as expired, so a store read never serves an expired
  value, even before maintenance ran.
- **On the copies:** every local copy is capped at what its row had left when read (`InternalExpiry`, from the row's
  age, `InternalValue#age`): its install plus the remaining age, so a copy of a row read when already old expires
  sooner, and a read never lengthens a copy beyond. Counted from the install alone, such a copy would live up to twice
  the maximum age after the write, and with `DistributionMode.NONE`, or a message lost unnoticed, it would be served all
  along.
- **By maintenance:** rows past the maximum age are marked `EXPIRED` with a new version (a state update on every store;
  a MongoDB TTL index could only delete, and deletes carry no meaning), which sends an `EXPIRED` message, so that
  holders drop the key; expired rows are deleted later, silently. Several instances run it at once, so the update is
  conditional (the row still a value and older than the maximum age). Maintenance is not needed for the bound: it
  announces and cleans up.

**Bound:** a value is served at most the maximum age after its write, on every instance, whatever the Caffeine
configuration, late by the time between the store's read and the install, a round trip at most.

**The user's Caffeine settings keep their meaning:** a fixed `expireAfterWrite` or `expireAfterAccess` is emulated by
`InternalExpiry` (Caffeine cannot combine a fixed expiry with a variable one, and the cap is variable), and `policy()`
shows it as set (`InternalPolicy`); a user's own `Expiry` runs inside the cap. A local expiry longer than the maximum
age fails the build (it would never apply); a maximum age lowered at runtime below `expireAfterWrite` lowers it, as
`policy()` shows; without a local expiry, `policy()` shows `expireAfterWrite` at the maximum age. The README's "Local
cache" states it for users.

**Chosen over leaving Caffeine untouched** (the first design, which counted on maintenance alone, with the bound the
maximum age plus the maintenance interval plus delivery, and rejected the cap because it translates fixed expiry into
variable expiry): without the cap, a hot copy outlived its maximum age by one Caffeine period, or indefinitely without a
Caffeine expiry, and with `NONE` or a lost message nothing ended it; the emulation keeps the user's settings visible as
set, so the cost the first design feared did not come (JetCache sets a copy filled from Redis to the value's remaining
time, overriding its local expiry by default instead of taking the shorter of both, checked 2026-11-23).

### Expiry in the store only

*Built 2026-11-05.*

`withStore(store -> store.expireStoreOnlyAfterWrite(duration))`: a value expires in the store after the duration, which
answers misses within it; later misses call the source, and the local copies follow their Caffeine
expiry alone. For a store too small or too expensive for the working set, or local copies kept far longer than the
store should keep values. Built first as `withDistributionOnly()` with a fixed internal retention of five minutes,
then expressed through the existing setting: on the store's side it is exactly a maximum age, and the decoupling of
the copies is what is new.

- **A method of its own, not a switch** (since 2026-12-02, see "Built from the list of later work"): one of the three
  expiries, beside `expireEverywhereAfterWrite`. It requires distribution (without messages every held value counts as
  trusted, which the atomic methods rely on).
- **Misses read the store:** the load path is unchanged, so a key loaded or written elsewhere within the maximum age is
  not loaded again (and `UPDATE` re-reads it). Skipping the read would save one round trip per miss but needs a second
  load path with its own version and trust rules.
- **The store's expiry is not a change:** `EXPIRED` messages are ignored, and L1 gets no cap.
- **Atomic `asMap()` methods stay atomic across instances:** they always read (no hot path on the held value, whose row
  has usually expired), and a row the store let go of (expired, pruned to size, or an expired row cleaned up) counts as
  the trusted copy held here, at the row's version, so that the write is conditioned on it. Sound because a trusted
  holder has heard every write older than about two heartbeat intervals with their jitter (the heartbeat notices a
  silent feed), and the store lets go of no younger row: the heartbeat interval is at most a fifth of the maximum age
  and at most a minute (three intervals within the tombstones' five minutes), and size pruning spares three intervals
  in this mode (`DistributedCaffeine#pruneGrace`; the store briefly holds those writes beyond its maximum size). The
  first build took missing rows for the held copy without that grace, which size pruning seconds after a write would
  have broken; found while switching. A removal leaves a tombstone and an `invalidateAll` hides rows as tombstones, so
  neither is taken for the held value; a row deleted by an `invalidateAll` not heard of yet is the race accepted for
  updates in flight. An instance without a copy decides on an absent value, as on a miss.
- **Accepted:** nothing bounds how long a copy is served if a change never reaches its instance (a message lost
  without a gap noticed), as with an unbounded maximum age. After a gap noticed, copies are checked by version and
  those whose row has expired are dropped.
- **Tests:** `InternalCoreTest` (on every store: sharing within the age, copies kept after it, atomic methods on
  expired and on pruned rows) and `DistributedCaffeineTest` (validation, prune grace). Not in the property test.

### Maximum age per entry

*Designed 2026-11-20 as the store's expiry like Caffeine's (fixed or variable, creation and update), built 2026-11-21 in
its slimmest form for 0.10.0, decided with the user the same day.*

**What:** `withStore(store -> store.withMaximumAgePerEntry((key, value) -> age))`: each value's own maximum age,
computed per key and value on every write, instead of one for all (`expireEverywhereAfterWrite`; refused together, and
with `expireStoreOnlyAfterWrite`, whose trust rules rest on one time for all). The store keeps it as the row's
expiry time; reads count a row past it as expired; maintenance expires it, announced (`EXPIRED`); every copy is capped
at it, as at the maximum age (`InternalExpiry`), whatever the distribution mode. `distributedPolicy().store()
.expireEverywhereVariably()` writes a value with an age of its own (`VariableExpiry#put`), as Caffeine's
`policy().expireVariably()`.

**Every write sets it anew, whatever the row held:** the one rule that makes it cheap. The writing instance knows the
age before the write, so its copy gets exactly the row's time; no write branches on the row's state, no write reads.

**A lifetime from the first write is kept in the value,** not in the store: a creation time in the value, carried over
by `asMap().compute(...)`, the function returning what is left of it (README, "Store"). `compute` sees a key an
`invalidateAll` hid as absent, so it starts anew there, as it should, and is atomic across instances. The read moves to
the application, visible and chosen; the clocks of the writing instance and the store differ by their skew.

**Three levels weighed (2026-11-21):**
1. *This one,* one age per write. Accepted: no expiry from creation kept by the store (the pattern above instead), no
   separate creation and update durations.
2. *Creation, update and keep in the SPI, the public API as 1:* the store branch built and tested for a later JCache
   provider. Not taken: built ahead of a JCache decision no one has made; SPI changes are welcome in 0.x.
3. *Creation, update and keep public* (`DistributedExpiry` with `writing` and `creating`, as Caffeine's `Expiry`): built
   first and green on every store, then removed. Keep (an update leaving the row's time) made a write of a key not held
   here unable to know its copy's time (fixed by a read after the write, the same on every store; a report of the time
   with the write's result was rejected as a mix by store: MariaDB/MySQL and MongoDB's bulk write cannot give it), and
   a row an `invalidateAll` hid still held a value for the store, so an update kept its earlier time (no uniform fix:
   MongoDB's update pipeline cannot read the control row). `currentDuration` would make `put` a conditional write.
   Adding 3 later breaks no one; removing it would. Saved as a patch (the scratchpad's
   `level3-store-expiry.patch`, to be kept with the JCache work).

**Names:** the maximum age stays (the rename to `withExpireAfterWrite` decided earlier that day reversed): distinct
names for the store's values and the copies, Caffeine's `expireAfterWrite`, keep the central point visible (the maximum
age is the lifetime of a value, not of a copy), and match `StoredValue.age` and `invalidateAllOlderThan`.

**As built:**
- **SPI:** `Write#expiresAfter` (`expiring(age)`; values only, at most `Write.MAX_EXPIRY`, the 292 years of a long in
  nanoseconds the core takes for "never"); `Row#expiresAfter` and `PrimitiveStore.Head#expiresAfter`, from the row's
  write time like the age; `read`, `readVersions` and `expire` keep their signatures and take a row past either age as
  expired. `PrimitiveStore`'s primitives take the age.
- **Adapters:** the store's time plus the age, cleared by tombstones, expiries and writes without one. PostgreSQL:
  `expire_time` (`checkShape` requires it), a partial index on `(discriminator, expire_time)`, `expire` first by it.
  MariaDB/MySQL: `expire_time`, no index (maintenance scans the cache's rows). MongoDB: `expireTime` with a partial
  index, `expire` first by it; a missing field is tested with `$ifNull`, as BSON orders it before every date. Redis:
  hash field `x` and a sorted set `expiring` (`KEYS[6]` of the writing and maintenance scripts, the rows after it),
  touched only by rows with an age of their own. The marker stays `schema=1 hash=xxh3-128/1`, new in 0.10.0.
- **Core:** `valueWrite` calls the function (negative ages taken as zero, longer ones as `MAX_EXPIRY`); every copy
  carries its row's lifetime (`InternalValue#lifetime`; `InternalExpiry#latestExpiry` caps at the shorter of it and the
  maximum age), a copy of its own write the write's age. Maintenance calls `expire` also without a maximum age for all.
  The polling store's touch carries what is left of a row's age.
- **Tests:** the store contract (`contract7_read_returns_value_rows_past_their_own_expiry_...`,
  `contract7_every_write_sets_the_rows_own_maximum_age_anew_or_clears_it`, `contract7_expire_marks_...`,
  `contract5_concurrent_expiry_expires_every_row_past_its_own_expiry_once`) on every store; `InternalCoreTest` on every
  store (a copy read late capped at its row's time, a rewrite renewing it and the creation time in the value, the
  policy's write, maintenance); `DistributedCaffeineTest` (the refused combinations); the property test's variant with
  ages of 30 ms, 100 ms and an hour per value, threaded and deterministic on every profile.

### Store bounds at runtime

*Built 2026-11-11.*

`distributedPolicy().store().expireEverywhereAfterWrite()`, `expireStoreOnlyAfterWrite()` and `maximumSize()`
(`Optional<FixedExpiry>` / `Optional<MaximumSize>`, nested in `DistributedPolicy`; named `storeMaximumAge()`/
`storeMaximumSize()` until 2026-11-17, `maximumAge()` until 2026-12-02) get and set the store's bounds
while the cache runs, as Caffeine's `policy().expireAfterWrite()` and `eviction()` do for its own; empty if the cache
was built without the bound, so that bounded or not stays a decision of the build (L1 gets its capping expiry only with
a maximum age). Asked for by a real use: a TTL kept in ZooKeeper and set on every instance at runtime. Caffeine's own
`setExpiresAfter` alone does not do it: it counts from the install and is lowered to the maximum age, so the store's
maximum age is the actual bound of staleness.

- **Per instance, not shared:** the setter changes the instance it is called on; the configuration service sets every
  instance. Storing the bounds in the store (one call for the cluster) would need a control row, change messages and a
  rule for conflicting local configuration: not built without a need (complexity budget).
- **Disagreement is safe, it only costs loads.** Every atomic decision is conditioned on the row's version, and a read
  of a value too old for the reader reports it as `EXPIRED` at that version (`Store#read`), so instances that see the
  same row as present and absent still decide on one referee: the outcome is that of the age changing between the two
  operations. Expiry is a conditional state update, so pruners with different ages coexist; the shortest expires
  values for everyone. With the age for the store only, `InternalCore#read`'s trust rule needs only the reader's own
  age (or the pruner's) to be at least five heartbeat intervals, which the setter checks against the instance's
  heartbeat (the same on every instance by the configuration rule). A lasting split (an instance restarted with a
  static default) churns: values expired by the shortest, reloaded by the others.
- **The copies held follow:** `InternalExpiry` computes a copy's latest expiry from its install, its row's age and the
  maximum age *now* (no longer stored per value), and `InternalExpiry#reapply` reschedules every held copy, the loop
  `setExpiresAfter` already used. `expireAfterWrite` is kept as set and lowered to the age where read, so a longer age
  lifts it again up to what was set; without one set it follows the age. Under the user's `Expiry`, whose durations
  cannot be computed again, a copy keeps what is left of it, lowered to its new latest expiry: a longer age lengthens
  none. With the age for the store only, L1 is not touched.
- **Stays in `withStore` (decided 2026-11-11, confirmed 2026-11-23, see "The configuration kept" below):** moving the
  maximum age to the top-level builder would show its cache-wide scope (it is the cluster's bound of staleness and caps
  the copies too), but changes the API; the compromise accepted is documentation: `expireEverywhereAfterWrite`,
  `expireAfterWrite` and the README say that without a local expiry the copies expire at the maximum age
  (`policy().expireAfterWrite()` shows it and follows it), and that a duration set through the policy is lowered to it.
  Counting `expireAfterWrite` from the store's write was rejected: a row older than it would install already expired
  unless the reads filtered by it too, which merges it into the maximum age and gives up Caffeine's meaning.
- **The two-level model, and the alternatives rejected (decided 2026-11-12):** the store decides how long a value is
  valid (its maximum age), each instance which copies it keeps and for how long (Caffeine's settings, never beyond the
  validity), and a copy that goes sends the instance to the store, not the source. That is a second level's role: it
  keeps values longer than the first. Stated at the top of the README, in the class Javadoc and in each Caffeine
  setter, with a goal-first table in the README. Rejected:
  - Symmetric levels (store-only as the default, the age bounding the store alone): a store age alone would no longer
    bring a source change to the copies, a TTL would have to be set twice (and changed twice, in order, at runtime),
    the bound would be their sum, a lost change unbounded, and the trust rule's limits (distribution, at least five
    heartbeat intervals) would apply to everyone.
  - Enforcing a store age longer than every local expiry instead of capping: it covers only `expireAfterWrite`;
    `expireAfterAccess` has no end to compare, an `Expiry` no duration known at build, a copy read late still outlives
    its row, and a staggered runtime change would throw. Taken from it: `expireAfterWrite` or `expireAfterAccess`
    longer than the maximum age fails the build (the inverted hierarchy, almost certainly a mistake: such a duration
    never applies); at runtime it is still lowered.
  - Deriving the store age from `expireAfterWrite`: shrinks the second level to the first's lifetime.
  - A distribution-only mode (the store as a bus, Caffeine's semantics unchanged): gives up shared loads, the atomic
    methods' atomicity across instances and warm starts, and needs rows for the feeds anyway; invalidation buses exist
    elsewhere. Per-entry validity, the one gap it closes, is a check on read plus `invalidate`; an `Expiry`'s time
    written into the row is the targeted fix, if ever needed.
- **The configuration kept, the README extended (decided 2026-11-23):** asked how to move a Caffeine cache with
  `expireAfterAccess` over, the answer needed four caveats: Caffeine's names mean the local copies here, the validity
  is configured in `withStore` but caps every copy, and rules span both levels. The fix is documentation: the README's
  "Important" in the introduction contrasts the two (the store's maximum age ends a value's validity everywhere, its
  maximum size acts on the store alone, Caffeine's expiry and eviction only on an instance's copies, and the maximum
  age, not Caffeine's expiry, brings values back from the source), "Settings by goal" maps the goals, and the setters' Javadoc uses the same wording; a section mapping each Caffeine setting would
  only repeat these. Rejected:
  - The configuration of up to 0.7.0 (Caffeine's settings unchanged, evictions distributed): aligned in name only, as
    one instance's idle or size eviction dropped the copies of instances still reading them; and its persistence
    options (cached and evicted entries, residency, cold start, loading strategies) were more to learn than two levels.
  - The maximum age on the top-level builder alone: configured there, adjusted through `distributedPolicy().store()`,
    which breaks the policy's alignment with Caffeine.
  - The store configured in Caffeine's vocabulary as it is (`store.expireAfterWrite`, `store.maximumSize`, the policy as
    Caffeine's `FixedExpiration`/`Eviction`; the names taken since 2026-12-02 with the scope in them,
    `expireEverywhereAfterWrite`, and views of their own, see "Built from the list of later work"): only two methods
    map, `Expiry` has a read hook the store cannot honour, Caffeine's policy interfaces bring methods that would throw,
    and `expireAfterWrite` capping every copy would mean more than in Caffeine, the 0.7.0 mistake again.
  - `withCaffeine` renamed `withLocalCache`, and three scopes each with a place of its own (the validity and
    `distributedPolicy().maximumAge()` at the top, `withLocalCache` for the copies, `withStore` for the store's own
    running): consistent, but a breaking change to builder and policy for what the README section already explains.
  - A cluster-wide idle expiry, as JetCache has none either: every read would become a store write.
- **Not adjustable:** whether the expiry is for the store only (a mode: the trust rule of the atomic methods), the
  heartbeat and poll intervals (`pruneGrace` and the five-heartbeat rule are computed from them by the instance that
  prunes, for every instance), the operation timeout (fixed into the drivers when the adapter is built) and the
  executor; the maintenance interval could be, but nobody tunes it live.
- **Tested:** unit tests for the policy (local expiry following, lifted, capped; validation) and the core (one
  instance's shorter age expiring the values for every instance, on every store), and a property-test variant: three
  times a phase one instance's age is set to 50 ms, 200 ms, 1 s or an hour while the instances work, maintenance every
  5 ms, all back at an hour before the check; freshness and convergence hold (presence is not asked for: a confirmed
  write may expire), threaded and deterministic on every store profile (304 runs green), each run asserting that
  values expired.

### `invalidateAll` by the store's time, hidden on read

*Decided and built 2026-10-28, build plan step 3; superseded the sweep.*

**Decided 2026-10-28:** `invalidateAll` writes one time and hides every row written at or before it; maintenance
deletes those rows later. This replaces the synchronous sweep of "The thin SPI" below, and the stamp, the
basis and the basis check of today's cut-off. It is what memcached's `flush_all` and Varnish's bans do, applied to the
store.

**Why not the sweep.** It is O(n) for the caller (about 4–9 µs per row, a minute or so for 10 million rows). An O(1)
`invalidateAll` only moves that work into the background, but the caller no longer waits, and nothing is unusual
about that: every O(1) design in the industry cleans up lazily.

**What others do and accept** (researched 2026-10-28):

| System                                   | Invalidate-all                                                                        | A write pays                    | Accepted                                                                |
|------------------------------------------|---------------------------------------------------------------------------------------|---------------------------------|-------------------------------------------------------------------------|
| memcached `flush_all`                    | one server time ("oldest live"); older items expired on access, reclaimed by the LRU  | nothing                         | the server clock; racing sets survive                                   |
| Varnish bans                             | a ban list with times, checked on lookup; the ban lurker cleans in the background     | nothing                         | the server clock                                                        |
| FusionCache `Clear()`                    | a special tag's timestamp; older entries hidden on read; no purge, entries die by TTL | nothing                         | the writers' clocks (skew loses or keeps entries); racing loads survive |
| Redisson local cached map                | deletes the hash, publishes a clear message                                           | nothing                         | O(n) in Redis; local copies stale for the message delay                 |
| Spring `RedisCache.clear()`              | `SCAN` plus `DEL` in batches                                                          | nothing                         | O(n), half cleared while it runs                                        |
| Hazelcast, Infinispan                    | removes every entry, near caches invalidated by events                                | nothing                         | O(n), not atomic across keys                                            |
| Caffeine, Guava                          | key by key                                                                            | nothing                         | O(n); loads in flight explicitly undefined                              |
| namespace versioning (memcached pattern) | bump a version key carried by every key                                               | **an extra read per operation** | old entries die by TTL                                                  |

Common ground: racing loads and writes survive everywhere; the O(1) designs trust a server clock and clean up lazily;
none of them makes a write read anything extra, except namespace versioning. Requirement here too: **a `put` reads
nothing extra.**

**How.**

1. **`invalidateAll()`:** an unconditional `write` of the cache's control row, a reserved key (the core refuses `#`
   hashes). The time the store writes it at is the cut-off. It announces one `INVALIDATED_ALL`, which clears every
   L1 and moves the epoch on. O(1), whatever the size of the cache.
2. **A `put`** writes as now, stamped with the store's time (its write time). It reads nothing extra.
3. **Reads** carry the control row: the core adds its key to every batch it reads (Redis `MGET`, DynamoDB
   `BatchGetItem`, SQL `IN`, MongoDB `$in`), so it costs no round trip; a read reports the cut-off even when no row
   is found. A row **at least as old as the control row** counts as missing. The comparison uses the ages every store
   already reports for the maximum age, all from one clock reading within one read, so the core needs no absolute
   time and the SPI no new field.
4. **Maintenance** deletes the hidden rows in small paced batches, in the background; size pruning ignores them.
   Nothing stays in the store for ever, and nobody waits for it.

It fits the thin SPI: the control row is one more key, written and read through `write` and `read`. A store has
nothing new to implement.

**What goes:** the stamp column and its sequence (PostgreSQL), the basis and `Store#checksBasis`, the cut-off and
stamps in `ReadResult`/`VersionsResult`/`Row`, `Store#invalidateAll` as a method of its own, `Row#visible`, and the
2ε wait. Ages replace stamps for the comparison.

**What we accept, as the industry does.**

- **A racing load:** one that read before the clear and commits after it is stamped after it, so its
  value survives, stale until the maximum age or the next write of the key. Only the writer knows its decision is
  older than the clear; a timestamp says when a row was written, not when its value was decided. Caffeine documents
  loads in flight during `invalidateAll` as undefined; Redis, Hazelcast and FusionCache let them survive.
  Rare (a load must overlap the clear) and bounded. The same for a racing `compute` (any atomic map method deciding on
  a present value): a repair was built and reverted on 2026-11-05, see below.
- **The clock.** A store with a time that never goes backwards (a monotonic counter) would have no caveat; every
  adapter's store uses a wall clock (PostgreSQL's `now()`, Redis `TIME`, MongoDB's `$$NOW`, MariaDB's and MySQL's
  `UTC_TIMESTAMP(6)`; MongoDB's cluster time serves only its causal reads), so a step back (an NTP correction, a
  failover to a standby whose clock is behind) could make a `put` just after a clear look older than it and hide it
  (corrected 2026-12-09: this named MongoDB's cluster time as such a time).
  `invalidateAll` therefore waits the documented maximum skew (milliseconds) before returning: still O(1), the `put`
  untouched. memcached and Varnish trust the server clock the same way.
- **PostgreSQL's `now()`** is the transaction's start: a write whose statement began before the clear but committed
  after it counts as before it. Linearizable, since the two overlapped; the window is one short statement.
- **Other instances** clear L1 within the delivery delay, the bound every change has.

**The repair: built and reverted 2026-11-05 (too complex for a partial guarantee).** Reproduced first: five of
`InternalInvalidateAllRaceTest`'s disabled tests failed on every profile (`compute` stored `v+`, `merge` `v1`,
`replace` `x`); `computeIfAbsent` and `merge` on an absent key are valid in both orders (only the source's freshness
is open, as for loads). Built: a log per instance of the atomic methods' writes derived from a present value (hash,
version applied, the cut-off the decision knew), repaired by a conditional tombstone when a newer cut-off was
learned, settled by the reads the instance made anyway (every read carries the control row; a feed orders per key
only, so messages cannot settle), with a capacity after which the next operation read instead of taking the hot
path. Its tests found two more windows (a settling read returning the row under repair; a message between a decision
and its write), both closed. **Then the property test found the flaw:** a decision on a held value (the hot path, and
every refresh) knows the cut-off this instance had heard of, not when its value was written against an
`invalidateAll` not heard of yet. A value this instance wrote after such an `invalidateAll` and then decided on was
tombstoned, a confirmed write lost without any race (23 of 50 deterministic seeds failed). Only decisions that read
the store can be judged exactly; repaired alone, they pass, but they close only the window between one read and one
write, while the hot path's window (the delivery delay) stays open. Reverted by the user's choice ("it's getting
complex"), the race accepted and documented in the README. To close it fully, if a user needs it:
- **B: no hot path for the atomic methods**, every one reads first (one more store read each), plus the log above for
  the window between read and write; a refresh would read before it writes too.
- **C: the store checks the control row in the conditional write**, with no window and no log: free in a Redis
  script; `FOR SHARE` on the control row in SQL (a lock hotspot, a MultiXact per operation on PostgreSQL); a
  transaction on MongoDB. An SPI capability; Redis alone would be the cheap start.
- **Others (from memory, 2026-11-05):** memcached (`flush_all` makes a later `cas` fail) and Redis (`FLUSHDB` touches
  watched keys) close it in the store, Hazelcast serializes `clear` and entry processors per partition, Caffeine
  holds the bin's lock from read to write; FusionCache, JetCache and Redisson have no atomic `compute` across
  instances. Caffeine discards a refresh whose entry was invalidated meanwhile; here a refresh racing an
  `invalidateAll` elsewhere survives it.
- **Reaching further back (found 2026-11-06 by the property test with size pruning, accepted the same day):** a load
  whose write is conditioned on "missing" is refused by a newer write elsewhere, but maintenance deletes the rows an
  `invalidateAll` hides at once (`pruneTombstones`, no grace), that write's row too; the load's value then lands,
  older than the write before the `invalidateAll`. Reproduced in `InternalInvalidateAllRaceTest` (disabled as
  accepted); the property test's freshness oracle allows every value the source held before an `invalidateAll`; the
  README says so. Closing it: `pruneTombstones` sparing hidden rows for the prune grace, an SPI change in every
  adapter that narrows the race without ending it.

**Narrowing the race by the epoch (analyzed 2026-12-05; change 1 built the same day).** Two changes to the
core, each judged on its own merits, without the Hibernate integration that raised them (see "Hibernate
`RegionFactory`", the invalidation epoch). The core's epoch moves on every cut-off this instance makes or learns of
and on every gap (`invalidateAll()`, the backdated cut-off, an announced control row, `gap()`), and once more after the
store clock's allowance, to distrust what was installed meanwhile; checked in `InternalCore`.

*1. An `invalidateAll` during a load counts as a removal of the key (decided 2026-12-05, built the same day).* Until
this change, a load whose basis an `invalidateAll` overtook still wrote: `ifMissing` (or `ifVersion`) finds the key as
it was, an `invalidateAll` writing no row per key, so a value read from the source before it landed after it. A
per-key removal during the load is a conflict (its tombstone refuses the write), and the load starts over, three
attempts at most, then its value goes to the caller uncached ("The uncached load"); the near caches of Hazelcast and
Infinispan, Redis's client-side caching and memcache's leases treat an invalidation during a fetch the same way. Now an
`invalidateAll` since the decision's basis counts the same, in every write that decides on a basis:
- **The count of clears** (`InternalCore#clears`): moved by this instance's own `invalidateAll` (before its control
  row), by an announced control row and by a gap (which may have lost one). Not the epoch: it also moves where nothing
  was cleared (one allowance after an `invalidateAll`), and a load straddling that move would start over in vain, which
  changed results and stats against Caffeine (found by the parity tests on every store but MariaDB and MySQL). The
  backdated cut-off of this instance does not move it: its cut-off lies before its mark, so a load writing after it
  keeps its value anyway ("Refill while serving"); announced, it moves the count, as the message does not tell the
  kind, restarting a few loads in vain.
- **Loads** (`writeLoaded`, so `get` with a loader and `computeIfAbsent`): the count taken before the store read
  compared before the conditional write; moved, the conflict path (read again, load again, uncached after the
  attempts).
- **Refreshes** (`asyncReload`, deciding on the held value): moved, the branch for a write elsewhere (the refresh
  answers what the store holds now, or nothing).
- **Bulk loads** (`writeAll`): moved, nothing is written; the requested values go to the caller held unconfirmed, as
  when the store does not answer, so the first read checks them, and the unasked extras are dropped. Not loaded again
  one by one, which would call the source once per key.
- **The atomic map methods** (`update`: `compute`, `computeIfPresent`, `merge`, `replace` and their kin): the count
  taken before the basis was read (or, for a trusted held copy, before it was found: trusted means no clear since it
  was held) compared before the conditional write; moved, a fresh read and a new decision, as after a conflict. They
  hold the clear lock's shared side from decision to commit already, so this instance's own `invalidateAll` falls
  before the decision or after the write.
- **Loads take no lock.** Three ways were tried and each failed a test: waiting for the shared side deadlocks (a
  remapping holding it may wait for the load, and an `invalidateAll` waiting for the exclusive side blocks new shared
  holders); taking it without waiting and loading again when refused spins until the `invalidateAll` is done (the
  model checker's livelock); answering uncached when refused lets a `get` answer a value the cache then does not hold
  after a write it did not see (the linearizability stress test). Hence the count moving *before* the control row:
  a load checking it after that sees the move; one that counted after it also read the source after it.
- **What it closes:** every race with another instance's `invalidateAll` whose message arrived before the write, and
  with this instance's own except a load whose write is already on its way when the control row is written (a store
  round trip). **What stays open:** that round trip, and another instance's `invalidateAll` whose message is still on
  its way at the write (the conditional write does not read the control row; closing both is option C above). The
  window shrinks from the whole load (the source's time and two store round trips) to the delivery delay, so the
  guarantee stays partial, stated as such: "a load or update racing an `invalidateAll` leaves no value from before it,
  unless the `invalidateAll` reaches this instance only after the write".
- **Robustness:** no new thread, lock or store call, one counter; the existing conflict path with its bound of three
  attempts, so a storm of `invalidateAll`s ends in uncached loads, as a storm of removals does. Unlike the repair of
  2026-11-05 it never deletes or tombstones anything: it only declines a write, so no confirmed write can be lost, the
  flaw the property test found then.
- **Performance:** one volatile read per conditional write. Extra source calls only for loads in flight while the
  count moves, which is rare (an `invalidateAll` or a gap) and bounded by the loads in flight.
- **Tests:** `InternalInvalidateAllRaceTest`'s disabled tests run the other instance's `invalidateAll` inside the
  conditional write, before its message can arrive, the case left open, so they stay disabled; the tests "heard of
  before the write" run it inside the source or the remapping and wait until this instance heard of it (a load, this
  instance's own `invalidateAll`, a refresh, `computeIfAbsent`, `compute`, `computeIfPresent`, `merge`, a bulk load).
  The property test's freshness oracle still allows every value from before an `invalidateAll`: it cannot check the
  narrowing (tried 2026-12-05, each against a mutant with the checks disabled). Its deterministic mode runs each
  operation to completion and delivers messages between operations, so no load hears of a clear between its source
  read and its write, the one interleaving that matters (14,700 mutant cases, none failing); its threaded mode
  produces it but cannot tell it from the window left open (a clear between the core's check and the write), an exact
  check failing there for nothing. The race tests force that interleaving and fail without the change.
- **Verdict: a real improvement on its own, modest,** for every user of `invalidateAll`, at no measurable cost and
  without new robustness risk: it makes an `invalidateAll` behave as the per-key removal already does and shrinks the
  race to the delivery delay (a store round trip for this instance's own). The README's caveat narrows accordingly.

*2. A read reporting a newer cut-off moves the epoch (not proposed on its own).* Reads carry the control row, so a
read can reveal another instance's `invalidateAll` before its message arrives. Today that read hides the older rows
(itself correct); the epoch moves only when the message comes. Moving it on the read too would mean applying the
control row on a second path besides the message (clearing or revalidating L1, `controlVersion` so that the later
message counts as applied, the kind of cut-off, the clock's allowance), in the most delicate part of the core; and
whether a read result carries the control row's version, not only the ages compared, is to be checked.
- **What it would gain without an epoch consumer: almost nothing.** Loads read before the source, not between source
  and write, so it does not narrow change 1's window (only option C does). The reads that would reveal the cut-off are
  already correct by themselves (hidden rows). Held copies are dropped by the message within the delivery delay; the
  read would drop them a few milliseconds sooner, and only on an instance that happens to read the store in that
  window, while hot-path reads do not read the store at all.
- **What it gains with one:** a consumer checking the epoch after a read, as the Hibernate integration's
  `putFromLoad` does inside its `compute`, catches a clear not yet delivered.
- **Verdict:** a robustness risk (a second path applying control rows) for a gain only an epoch consumer sees; tied to
  the Hibernate integration and optional there, not built on its own.

**Compared.**

|                 | Caller waits | Extra per `put` | Extra per row                           | Racing loads                                                                                                                           |
|-----------------|--------------|-----------------|-----------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------|
| today's cut-off | no           | nothing         | stamp and basis                         | exact                                                                                                                                  |
| the sweep       | yes, O(n)    | nothing         | nothing                                 | exact                                                                                                                                  |
| **this design** | **no**       | **nothing**     | **nothing (write time and age reused)** | **survive until the maximum age, as everywhere; the repair later makes them exact on SQL and bounded by the delivery delay elsewhere** |

### Conditional writes racing an `invalidateAll`

*Worked through 2026-10-24.*

**The yardstick: Caffeine.** Its `invalidateAll` is weakly consistent across keys, but per key every operation is
atomic: a `compute` and the removal by `invalidateAll` happen in one order or the other. So for one key the outcome
must equal either "the operation, then `invalidateAll`" (the key is absent) or "`invalidateAll`, then the operation"
(the operation as on an absent key). The race (the operation reads before T, writes after it) gives a third outcome
unless something prevents it.

| Operation                                                 | Race outcome without a check                                             | Valid?                                                                     |
|-----------------------------------------------------------|--------------------------------------------------------------------------|----------------------------------------------------------------------------|
| load, refresh, `get(k, fn)`, `computeIfAbsent`            | a value from the source or function as it was before the `invalidateAll` | no: the source may have changed before it (the reason for `invalidateAll`) |
| `compute`, `computeIfPresent`, `merge` on a present value | `f(old)`: the old value survives in what is written                      | no: after the `invalidateAll`, `f` would have seen no value                |
| `compute`, `merge` on an absent key                       | `f(null)` or the given value                                             | yes as values go, but `f` may read a source like a loader                  |
| `replace(k, v)`, `replace(k, old, new)`                   | written because a value was present                                      | no: after the `invalidateAll` the key is absent and nothing is written     |
| `putIfAbsent` on an absent key                            | the caller's value                                                       | yes: "`invalidateAll`, then `putIfAbsent`"                                 |
| `remove(k)`, `remove(k, v)`, `invalidate`                 | a tombstone                                                              | yes: absent in both orders                                                 |
| `put`, `putAll` (unconditional)                           | linearised at their write                                                | yes                                                                        |

**Rule: every conditional write of a value is checked; tombstones and unconditional writes are not.** Exact would be
"only where the written value depends on a present value or on a function", which exempts `putIfAbsent` on an absent
key; one rule for every value written conditionally keeps a single code path (`writeConditionally`), and costs
`putIfAbsent` the check where the adapter cannot fold it in.

**The check, and the repair:**

- **Folded in** (SQL adapters): the conditional write carries the cut-off it read,
  `... WHERE id = ? AND version = ? AND (SELECT write_time FROM ... WHERE id = <control>) = ?`. If T moved before the
  write, nothing is written: a conflict, handled as every conflict (read again, start over). If T moves after the
  write, the write is at or before T, so hidden: the order "operation, then `invalidateAll`". Exact, no extra round
  trip.
- **After the write** (stores that cannot read another key inside a write: MongoDB, DynamoDB, most key-value
  stores): read the control key again (one primary-key read). Unchanged: done. Moved: **undo and start over**:
  tombstone the own write conditionally on its version (announced, so holders that took it drop it), then run the
  operation again from its read, which now finds the tombstone (absent) and gives "`invalidateAll`, then the
  operation". A load calls its source again; that is the cost of the rare case.
- **No clock comparison:** only whether T changed. A T that moved after the write as well is handled the same way
  (start over), which is also a valid order.
- **Bounded:** at most 3 starts; after that a load returns its value without holding it (as today on a conflict that
  persists), a compute method fails with a retryable `StoreException`.
- **Without a feed:** unchanged; the check never needs a message. **With a feed:** L1 is cleared by `INVALIDATED_ALL`
  anyway, and the result of the repeated operation is held as usual.

**Residual:** the instance dies between its write and the check (only where the check is not folded in): the written
value stays until the maximum age. Accepted, documented; the folded check has no such window.

**Built 2026-10-24** with the check after the write on every store (`InternalCore.writeConditionally`, and for bulk
loads `checked`): one read of no keys per conditional write of a value. Folding it into PostgreSQL's statement (with
the share lock) is left as an optimisation. Tested by `InternalInvalidateAllRaceTest` (one test per row of the table,
plus the commit window of the two-write `invalidateAll`, deterministic) and the property test; mutation-checked: a
single control write, no check, a check without the undo each make tests fail.

**Three corrections the property test forced while building it:**

- **The check compares with the cut-off of the read the decision was based on, never a remembered one.** A value an
  instance wrote itself after another instance's `invalidateAll`, whose message was still on its way, carried the old
  cut-off: a compute on it was undone although it raced nothing, and with it the value it replaced (found by
  `presence`). So the compute methods decide on a read from the store, not on a held value (one read more where L1
  held it trusted), and a load starting over after a conflict reads again instead of deciding on the conflict's row
  (one read more per conflict, which a conflict's row does not carry the cut-off of). This changes "`asMap()` compute
  methods read through L2": through L2 always. A refresh, which starts from a held value as well, reads the cut-off
  (a read of no keys) before it calls the source (found in step 4 by the property test: a refresh of a value this
  instance had put after another's unannounced `invalidateAll` was undone, and the put's value with it).
- **A conditional write with its outcome unknown is checked too.** It may have landed after an `invalidateAll`
  without telling its version: if the cut-off moved, a row written after it that holds exactly the value written is
  taken for it and undone (someone else's equal value costs a miss; a different one is left alone).
- **The in-memory store takes a version when it applies a write,** not when a delayed write took its time: pinned to
  the start, a key recreated after a prune started below a version written meanwhile, a window of microseconds in
  PostgreSQL (the version is computed in the statement that finds the row) that the 1 ms delay widened to a failure
  every few runs. The stamp and the write time stay pinned, which is the window the cut-off is about.

**What the store must add for this: nothing, after one correction.** The check needs a read that sees every
confirmed `invalidateAll` (must 4), a conditional tombstone (must 3), and one clock for write times (must 5). But a
write's time is taken when the statement runs, and the write becomes visible at commit, a moment later: a load
writing between the `invalidateAll`'s time and its commit, and checking before that commit, would find T unchanged
and keep a value from before it. Excluding that in the store would need write times taken at commit, which hardly
any store guarantees. **Closed in the core instead: `invalidateAll` writes the control key twice.** The first write
marks the change (every check after it starts over); the second, after the first is committed, sets the effective
cut-off T. A load write in the first write's window happened before that commit, so it lies below the second write's
time: hidden (as long as the store's clock does not go backwards, the residual under "Clocks"). Between the two
commits a racing value is visible for a moment: instances with a feed drop it on the second `INVALIDATED_ALL`;
without one, a copy taken in that moment stays until the maximum age, the staleness `NONE` accepts anyway. **The
folded SQL check** has the same window under READ COMMITTED (the subselect sees the state at the statement's start);
exact only with the control row locked in share mode (`FOR SHARE` on PostgreSQL, `LOCK IN SHARE MODE` on MySQL), so
that the write waits for a running `invalidateAll` and sees its T. An adapter's matter, not a store condition.

### Rows hidden by the cut-off: deleted silently

*Worked through 2026-10-24.*

**Silently, without announcing them as `EXPIRED`.** An announcement would tell nobody anything new: holders with a
feed have cleared L1 on `INVALIDATED_ALL` already, a holder that missed it is in a gap and revalidates (the store
reports the row missing), and holders without a feed are not reachable anyway. Announcing would bring back the storm
of one event per row the cut-off removed. Each case of a silent delete:

| Who                                                                      | What happens                                                                                                                        | Valid?                    |
|--------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------|---------------------------|
| a reader                                                                 | the row counted as missing before the delete, and after it                                                                          | unchanged                 |
| a load in flight that read the row before T                              | its conditional write finds no row: a conflict, it reads again (or, if the write came first, its check finds T moved and undoes it) | yes                       |
| a load that read the row after T (as missing, with its physical version) | its conditional write conflicts, it reads again                                                                                     | yes, one extra round trip |
| a holder in a gap                                                        | revalidates, the row is missing, the copy dropped                                                                                   | yes                       |
| a later write of the key                                                 | starts at the store's time, above every earlier version                                                                             | yes                       |

**No grace period:** tombstones keep a grace period so that loads in flight conflict; a hidden row needs none, since
any load that read it either conflicts on the missing row or is caught by its check against T.

**Maintenance, from the musts only:** an indexed query by write time (must 6) finds rows at or before T, deleted in
batches by key and version (must 3), so that a row rewritten meanwhile is kept; rate-limited, in the background, like
expiry today. **Size pruning counts only visible rows** (`write_time > T`), so that rows waiting for this delete do not
push visible ones out. **The control key is never deleted:** without it T would be lost and hidden rows would come
back; it is one row per cache.

**Cost, core side: acceptable.** One indexed range query and one batch delete per maintenance run while hidden rows
remain, proportional to the cache's size once per `invalidateAll` but spread over runs; the sweep it replaces did
the same amount of work at once, in the caller's thread, with one event per row. Nothing on the common paths.

### Refill while serving: `invalidateAllBeforeMark` and `invalidateAllOlderThan`

*Decided 2026-11-14, revised 2026-11-16 and 2026-11-17, built 2026-11-17.*

**The use case:** a job refills the cache with many puts (it does not load through the cache; where its values come
from is its own business) and drops whatever it did not put, while the cache keeps serving. An `invalidateAll()` first
is not an option: every instance would miss until the refill got to its keys.

```java
StoreMark mark = cache.distributedPolicy().markStore();   // the store's time, read from the store
for (Map<K, V> batch : batches) {
    cache.putAll(batch);
}
cache.distributedPolicy().invalidateAllBeforeMark(mark);   // only after a complete fill
```

Two methods, one mechanism (the backdated cut-off below), differing in where the cut-off comes from:

| Method                               | Cut-off                                        | For                                                              |
|--------------------------------------|------------------------------------------------|------------------------------------------------------------------|
| `invalidateAllBeforeMark(StoreMark)` | just before a time read from the store earlier | a refill: exact against latency, the store's clock on both sides |
| `invalidateAllOlderThan(Duration)`   | a mark taken by the call, minus `olderThan`    | a one-off sweep ("drop everything not written within 24 hours")  |

A `retainOnly(keys)` (`invalidateAllExcept`) was considered and not adopted: with the values put anyway, the cut-off
covers it; it would only pay for "valid keys known, values unchanged", by renewing the retained rows' ages (rewritten
conditionally on their version, churning every holder's copy, or a store-side touch that must not revive hidden or
too old rows).

**How.** It is the cut-off of "`invalidateAll` by the store's time", backdated:

- **In the store:** one write of the control row, its write time `max(current cut-off, cut-off asked for)` by the
  store's clock. Every row the refill did not rewrite is older, so it is hidden at once, on every read of every
  instance (reads carry the control row), and `pruneTombstones` deletes it. No scan, no tombstone and no message per
  row, whatever the size of the cache.
- **Every write renews a row's age** (checked 2026-11-14): `put` and `putAll` advance every key unconditionally at a
  fresh version (`InternalCore#putValues`), equal values included, and every adapter sets the write time from the
  store's clock. Loads by traffic during the refill write too, so they are younger than the cut-off and kept, which
  is right: they came from the source. Reads renew nothing.
- **On every instance, the calling one included: no clear, the epoch moves and the pass after a gap runs (decided
  2026-11-17).** The goal is a cache that stays hot, so L1 keeps its copies. The epoch move makes every held copy
  untrusted, which is what keeps it correct: an untrusted copy is never served while the store answers without being
  checked against it (`InternalCore#confirmOrDrop`, one row read, the new control row with it), so a hidden row drops
  it and a row the refill wrote confirms it. The background pass of a gap (`InternalCore#revalidateAll`) then makes
  the cache hot again ahead of the accesses: the held keys in batches of 1,000 per read, paced, every copy the store
  still has confirmed, the others dropped; an access before the pass reaches its key pays the single check. Its work
  is bounded by what an instance holds, not by the store. It runs in the background on the calling instance too, so
  that the call does not grow with the cache: correctness does not wait for it, only hotness. While the store does
  not answer, copies are served unconfirmed rather than missed. Loads from the source only for the keys hidden.
  Rejected: clearing as `invalidateAll()` does (correct, but cold: every key one read again, and an outage right after
  the call turns every access into a miss); the pass inside the call (a round trip per 1,000 held keys before it
  returns); keeping the calling instance's own writes after the mark trusted (a flag per entry; see "Options for
  later").
- **On the calling instance** the rest is `invalidateAll()`'s: the atomic map operations wait (`clearing`), the epoch
  moves. **The cut-off lies one clock allowance before the mark** (built 2026-11-17, replacing a wait measured from
  the mark): a fill write stamped before the mark by the store's clock stepping back within its allowance is never
  hidden (found while building: the stepping profile hid it), and a write after the call, sent after the mark was
  read, is always later than the cut-off by more than the allowance, so the call never waits and moves the epoch once.
  A row written within the allowance before the mark is kept: as current as the refill.
- **Polling stores (MariaDB, MySQL; found 2026-11-17):** a poll reports the rows written within its window by the
  store's clock, and a backdated control row is stamped before every window, so no poll would ever report it.
  Re-stamping it (`InternalPollingStore#touchControl`) would make the cut-off "now" and rewrite every row the refill
  wrote; a cut-off of its own beside the write time would change every comparison in every adapter and schema; a read
  of the control row per poll is a round trip per poll forever. So every scan reports the control row, whatever its
  write time (a rule of `ChangeScan`, one `OR` on the primary key in the poll's query), and the poller keeps the
  control row's last version to deliver each new one once. It also covers a full `invalidateAll()` committed later
  than the overlap, so the control-row part of `touchControl` goes, with its accepted race. Instances of a release
  without marks on these stores miss a backdated call until their copies expire or a gap revalidates them.
- **`NONE`:** the store hides the rows, and the calling instance moves its epoch and runs the pass (without a
  subscription `InternalCore#feedUp` is true, so trust is the epoch alone). Other instances keep their copies until
  they expire locally, as for `invalidateAll()` and for the refill's writes themselves.
- **`expireStoreOnlyAfterWrite(...)`:** a hidden row reads as a tombstone there too (see that section), so the copies
  go.

**Why a mark from the store for a refill, not a duration measured by the caller (2026-11-16).** A duration is turned
into a cut-off by the store when the control write *executes* (`now − olderThan`). Whatever lies between measuring it
and that execution (network latency, queueing in the store, a GC pause after measuring) moves the cut-off later than
the refill's start, always in the same direction: into the refill's first writes, which are then hidden. Without a
loader a hidden key is gone until its next write. Widening by the clock allowance only bounds this by an assumption
(10 ms by default), never guarantees it. A mark read from the store before the first write does not have this error:
every write of the fill is sent after `markStore()` has returned, so the store stamps it at or after the mark, and a
cut-off just before the mark never hides it, whatever the latency. The two remaining sources of error compare as
follows; the mark wins because latency is common and a clock step is rare:

|                           | Duration (`invalidateAllOlderThan`)                        | Mark (`invalidateAllBeforeMark`)      |
|---------------------------|------------------------------------------------------------|---------------------------------------|
| Latency, pause            | cut-off moved into the fill, bounded only by an assumption | no effect                             |
| Store clock steps forward | fill rows hidden (misses)                                  | stale rows kept (the safe direction)  |
| Store clock steps back    | stale rows kept (the safe direction)                       | fill rows hidden (misses)             |
| Cost                      | none                                                       | one store round trip at `markStore()` |

A duration also stays a duration: an `Instant` would compare the caller's wall clock with the store's, the skew this
design never takes on ("Clocks: ages from the store, versions from the instances"). The mark is the store's own time, so
the same holds for it.

**The mark.** `StoreMark` is opaque: the store's time as the adapter reads it, with the same clock expression it uses
for write times (so mark and write times are comparable), plus the local `System.nanoTime()` of the read (for skipping
the allowance wait). Not an `Instant` in the API, so that nobody compares it with a wall clock. A mark belongs to the
cache instance it was taken from (decided 2026-11-17: the coordinator takes it and makes the call; relaxable to every
instance of the cache later); one of another instance is rejected. A mark older than the current cut-off changes
nothing (the maximum keeps the later one). `markStore()` fails while the store does not answer, like the fill's writes
would.

**`invalidateAllOlderThan(olderThan)` is a mark minus the duration** (decided 2026-11-17): the call takes a mark and
backdates it by `olderThan`. One form of the backdated write in the SPI, and the latency error of a duration
(below) is gone too, for one round trip a sweep does not notice.

**The SPI change: two `Store` methods.**

- **Reading the store's time** for the mark: `now()` or `clock_timestamp()` as the adapter's write times
  (PostgreSQL, JDBC), `$$NOW` (MongoDB, cluster time), `TIME` (Redis). On a Redis cluster, from the node holding the
  control row, the clock the cut-off is compared against there; how rows on other nodes compare follows what
  `invalidateAll()` does today, to check when built. Checked 2026-11-17: a cache's keys share one hash tag
  (`RedisKeys`), so they live on one node, one clock.
- **Writing the control row backdated:** as `write` does (the version proposed by the core, advanced as for any row,
  announced as one change), but with the write time `max(current write time, cut-off)`, atomically, so that the
  cut-off only ever moves forward: a backdated call landing just after a concurrent full `invalidateAll()` must not
  reveal the rows that one hid. The cut-off is the mark (the adapter writes one unit of its write-time resolution
  before it, since rows written at or before the control row are hidden: a fill row stamped at the mark's very tick
  stays visible, and a stale row at that tick survives, the safe direction). Per adapter: `GREATEST` in the statement
  (PostgreSQL; JDBC through `PrimitiveStore`'s primitives), the maximum in the Redis script, a pipeline update with
  `$max` on MongoDB.
- A field on `Write` instead was rejected: it would mean something for one hash only.

**Built 2026-11-17.** `Store#time()` and `Store#writeControl(Write, Instant before)` (PrimitiveStore:
`advanceControl`; PostgreSQL an upsert with `GREATEST`, JDBC `GREATEST` in its update, MongoDB `$max` in the pipeline,
Redis condition `B` of the write script, its time from a `TIME` script on the cache's node, MongoDB's from `$$NOW` by a
write to the start document on the primary), `ChangeScan` point 2 (JDBC: the control row by a second `SELECT` of a
`UNION ALL`, so both indexes are used), `touchControl` removed. In the core: `markStore()`, `invalidateAllBeforeMark`,
`invalidateAllOlderThan`, the pass of a gap reused (`revalidateAfter`, `revalidateInBackground`). An announced
`invalidateAll` moves the epoch at once and starts the pass one allowance later (the second epoch move, so that the pass
is not stopped by it); its first read tells the kind, and a **full one drops only the copies from before its message**
(`dropOlder`), not all of L1: a clear that late would also drop values written after it (found by
`InternalSimulationTest`). A poller delivers the control row's version found by its first poll even if it is older
than the subscription (nothing tells; once more is safe). Tests: the contracts (`time`, `writeControl` hiding and
keeping, never moving back, creating; the scan reporting the control row; the feed announcing it), every adapter on its
latest image; `InternalRefillTest` (every profile, both distribution modes, `NONE`, the maximum age for the store
only, a foreign mark, a later full `invalidateAll` not undone, the clock stepping back within its allowance; each
mechanism mutation-checked); a refill operation in `InternalPropertyTest` (presence oracle: no value of the fill
hidden); two Lincheck scenarios (a read through racing a backdated call, a backdated call racing a full one).
Failover on the real stores (latest images): a refill riding out the primary failing between the fill and the call,
the call retried (MongoDB replica set, Redis Sentinel and cluster per library, PostgreSQL, MySQL replication); a
backdated control row the failover loses (PostgreSQL's asynchronous standby, MySQL replication): the caches converge on
the store, which hides nothing again, and a later call takes effect on every cache, also where the new primary may give
the control row a version a cache saw already.

**Decided 2026-11-17: the kind in the control row's value, read by the pass.** A control-row message carries only a
version, so an instance cannot tell a full `invalidateAll()` (clear L1) from a backdated one (keep L1, revalidate).
The kind goes into the control row's value (today `controlBytes`, never read; empty, or JSON `null`, means full, so
that the control rows of instances of a release without marks read as full ones, and those instances clear on every
control message, which is correct for both). On the message, an instance moves the epoch and starts the pass; its first
read carries the control row anyway (`readRows`), so the kind costs no read of its own: full clears L1 and ends the
pass, backdated continues it. A remote full `invalidateAll()` thus clears one read later than before, its copies
untrusted meanwhile, never served unchecked. Any mix-up errs on the safe side: an instance reading a backdated value
written over a full one keeps revalidating, which is correct for both. Rejected: always revalidating (after a full one,
a read of every held row only to drop it).

**When to call it.**

- **A refill job:** `markStore()` before its first write, `invalidateAllBeforeMark(mark)` after its last write has
  returned. Rows written between the mark and the first write are other writers' or loads', as current as the
  refill's, and kept.
- **A refill spread over several workers or machines:** one coordinator takes the mark before it starts the first
  worker, and makes the call after the last one has finished. The workers' clocks do not matter, nor does the
  coordinator's.
- **A one-off sweep without a refill:** `invalidateAllOlderThan(duration)`, a one-off maximum age that also works on a
  cache built without one, and hides at once instead of expiring by maintenance. Its latency error (milliseconds)
  does not matter against a duration of hours.
- **Only after a complete fill.** A `put` that failed or ended with an unknown outcome is retried until it succeeds
  (it is idempotent); if the fill cannot complete, the call is skipped. Called after a partial fill, the cut-off hides
  every key the fill did not reach: without a loader, missing until their next write. Relevant at startup, where a pod
  may start without the store and its puts fail.
- A wrapper `refill(Supplier<Map<K, V>>)` (mark, call the supplier, `putAll`, the call only if every put succeeded)
  is possible later, so that the order cannot go wrong; the two methods stay the primitives.

**The motivating case (2026-11-14, clarified 2026-11-16):** a database is the source of truth, about 1,000 entries,
and every pod used to read all of them into a local cache at every restart. Changes go directly to the database and
are announced over a pub/sub the application cannot change, each event reaching only one pod (at most once, no
replay). All pods can be down at once, so events can be lost unnoticed. No loader (a miss is a miss), no maximum age,
no source versions, and the entries should always be hot. The coordination across pods is the cache's job. The
recipe (the README keeps one row in "Settings by goal", decided 2026-11-17; the Javadoc has the details):

1. `UPDATE` mode: a write on one pod replaces the copies the others hold.
2. On start: `markStore()`, read all entries from the database, `putAll`, then `invalidateAllBeforeMark(mark)` once
   the fill has completed. Keys deleted while nobody listened are hidden on every pod; the filling pod's L1 is hot.
3. On an event (one pod): `asMap().compute(key, (k, current) -> database.find(k))`, `null` removing the key. The
   value is read from the database inside the atomic operation (atomic across instances), so events handled out of
   order or twice never leave an older value: whichever applies last reads the database last.

Costs per restart at this size: 1,000 writes and, on each running pod, at most 1,000 copies dropped or read again. A
key created by an event on another pod costs one store read on its first access here (`UPDATE` replaces held copies,
it adds none); zero store reads would take a replicated mode (see "Open work", `UPSERT`). Rolling deploys: an
old-version pod restarting after new ones fills with its values and hides keys only the new version writes, until the
next new-version start or event.

**Windows left open (worked through 2026-11-14 and 2026-11-16, by reasoning; the property-test variant below is to
confirm them):**

1. **A refill's put over a newer value** (inherent to any refill, not to the drop): the job computes K's value,
   another writer puts or invalidates K (in the motivating case, an event handled on another pod between the fill's
   database read and its put), then the job's `put` lands. `put` is unconditional, so the job's older value wins,
   until K's next write or its expiry. Absent if the job is the only writer; otherwise reading each batch right before
   putting it keeps the window short (milliseconds at 1,000 entries); closing it needs source versions and a
   conditional write (`compute` keeping the newer version), not part of this design. Documented with the method.
2. **A racing load** (only with a loader): a load that read the source before a key was deleted there and writes
   after the cut-off counts as touched and is kept. It has to overlap the call itself (a load writing during the
   refill is written after the cut-off and kept, rightly). The race accepted for `invalidateAll()` (2026-10-28), with
   its bound: the key's next write or the maximum age.
3. **The delivery delay:** other instances serve their copies until the control-row message arrives: milliseconds
   with a native feed, up to a poll interval on MariaDB and MySQL, until local expiry in `NONE`. The bound every
   change has; a gap moves the epoch, so a lost message is covered by the revalidation.
4. **The store's clock stepping** by J during the refill. With a mark: back by more than its allowance (within it,
   nothing: the cut-off lies one allowance before the mark), up to J of the refill's earliest writes are stamped
   before the cut-off and hidden (misses); forward, nothing is hidden wrongly. With a duration (beyond its
   allowance): forward, up to J of the refill's earliest writes are hidden; back, untouched rows written up to J
   before the start are kept. Not on MongoDB (cluster time); possible on PostgreSQL and Redis, for example on a
   failover to a server whose clock differs. Documented, as for `invalidateAll()`.
5. ~~**`invalidateAllOlderThan` only: the time between measuring and executing**~~: closed 2026-11-17, the call
   takes a mark and backdates it by the duration.

**Windows closed, provided it is built as described:**

6. **A concurrent full `invalidateAll()`** is never undone by a backdated call landing after it, only because each
   store applies `max(current cut-off, cut-off asked for)` atomically; never the core reading the cut-off and writing
   it back. The refill's writes before the full one are lost, which is what `invalidateAll()` means.
7. **A read in flight on another instance** that read a now hidden row before the control write and installs it after
   the epoch moved installs it at the older epoch, untrusted, checked on its next read: the mechanism that covers it
   for `invalidateAll()`.
8. **A mix-up of the two kinds** (the kind in the control row) ends in a revalidation, always correct; an instance
   clears only where a full one was written.
9. **Overlapping refills:** each call's cut-off is its own mark, and it only moves forward, so the later call hides
   only rows written before its mark, none it wrote itself.
10. **A write with an unknown outcome:** if it never landed, its key is hidden, a miss (without a loader, until its
    next write: hence the retry before the call, see "Only after a complete fill"); if it lands later, it is written
    after the cut-off and kept, with the refill's value.
11. **Latency for a refill:** closed by the mark (see "Why a mark from the store").

**Alternatives considered (2026-11-14, 2026-11-16):**

- **Enumerating the store (a `store().getAll()` without keys), then invalidating what the refill did not write:** a
  scan with keys and values is a new SPI method in every adapter (per node on a Redis cluster), the result can be
  millions of rows on the heap, and traffic's writes during the refill need tracking. Rejected.
- **Tombstones for every row older than the age** (`Store#expire` with the target state `TOMBSTONE`, returning the
  hashes so that the caller drops its copies at once): exact, and every instance drops only what goes, but a tombstone
  and a message per dropped row, and four adapters to change, plus the polling window
  (`InternalPollingStore#expiredWithin` selects `EXPIRED` only) and PostgreSQL's `expireCursor` (one per state). The
  fallback if the backdated cut-off proves unworkable. `Store#expire` itself, unchanged, is not a removal: under
  `expireStoreOnlyAfterWrite(...)` its messages are ignored and an expired row leaves the trusted copy in place
  (`InternalCore#ignoredExpiry`, `InternalCore#read`), sound only because no row expires younger than the maximum age.
- **A duration for the refill too** (the 2026-11-14 version, `System.nanoTime()` around the fill, later with a local
  mark and widening by the clock allowance): no extra round trip and SPI method, but the latency error above, in the
  harmful direction. Replaced by the store mark.
- **A second cache, switched over (blue-green):** no library change, but the store holds two copies, and the switch
  needs coordination across instances, which then read different generations while it spreads.
- **The application remembering the previous refill's key set** and calling `invalidateAll(previous − current)`:
  keys loaded by traffic are in neither set, so a key deleted at the source stays until it expires.
- **Waiting for the maximum age:** no code, but only with a maximum age and only if waiting that long is acceptable.

**To test when built:** per store, rows written before the mark (or older than the age) hidden and later ones kept,
including a row stamped at the mark's own tick; the cut-off never moving back under a concurrent full
`invalidateAll()` or an older mark; copies on other instances revalidated (hidden dropped, rewritten kept) in
`INVALIDATE`, `UPDATE` and with the maximum age for the store only; `NONE` on the calling instance; a mark of another
cache rejected; a property-test variant with a refill phase under traffic and injected store latency: after the call,
no value served that was written before the mark, none of the fill's values hidden, except the racing load accepted
above.

## L1 and loads

### Wrappers in L1: `InternalKey` and `InternalValue`

L1 is a Caffeine `AsyncCache` of `InternalKey<K>` to `InternalValue<V>` (wrappers), so
metadata travels with keys and values without changing Caffeine's types.

- **`InternalKey<K>` caches the key's hash**, computed at most once per wrapper or taken over from a row. The hash
  is needed for every L2 call and every message match.
- **`InternalValue<V>` carries the version** (replacing today's `operation` and `activationId`), which every
  comparison under the ordering rules uses, and the epoch at which it was last confirmed (see "States and
  recovery").

### Shared loads: Caffeine's `AsyncCache` as L1 for every variant

L1 is a Caffeine `AsyncCache<InternalKey, InternalValue>` internally, for the synchronous variants too; the core uses
it directly (future, then `join()` for the synchronous API) rather than through `synchronous()`.

- **One load per key and JVM, outside any lock:** on a miss Caffeine puts an incomplete future into the map
  atomically and the load runs outside the lock; every other caller for the key gets the same future, so one L2
  read and one loader call per key and JVM. This replaces today's own single-flight map with Caffeine's.
- **Messages find loads in flight through the same map:** an incomplete future is a load in flight, and the
  minimum-version registry of ordering rule 4 attaches to it. When a newer message arrives during the load, the load
  reads L2 again before completing the future, since the callers waiting on it still need a value, and the newer one.
- **One code path:** "async-first, synchronous waits" reaches down to L1.
- **Recursive loads:** a loader requesting its own key in the same thread would wait on its own future forever. The
  map of the synchronous loads in flight by their thread (`InternalCore#loadOwners`, which also finds cycles of loads
  waiting for each other across threads) makes such a request throw "Recursive load of ..." at once; nothing is kept
  per thread (no `ThreadLocal`), so no pool thread holds anything of a cache between loads. Recursion across threads
  (a loader on the executor waiting for the same key, as an asynchronous loader's `asyncLoad` asking synchronously for
  its own key) cannot be detected; Caffeine has the same limitation and documents it, and so does this library.
- **Cycles of synchronous loads across threads** (the load of a waits for b, whose load waits for a) are resolved:
  the core knows which thread runs each synchronous load and which load each waiting
  thread waits for, and a thread whose wait would close a cycle asks the source itself instead, without holding or
  writing the answer (the owner's load does both). Without it, every thread of the cycle hung for good.
- **`getAll`:** L1 hits first; keys already in flight wait for their futures (`AsyncCache.getAll` does that); the
  rest in one batched L2 read (rows younger than the maximum age); what is still missing goes to `loadAll` if the
  loader overrides it, else to `load` per key, as today; the results are written to L2 in one batch, conditionally
  on the versions read (ordering rule 6), the newer row winning on a conflict.
- **Extra keys `loadAll` returns unasked** (Caffeine caches them) have no version to compare against, since they
  were never read: they are written only if no row exists for them (`ifMissing`), and discarded, not held,
  otherwise, so an older source value never overwrites a newer put. This replaces today's write counter for extras.
  **Corrected by the property test (2026-10-21):** the first version wrote them wherever L2 held no value (missing,
  tombstone or expired), but a tombstone written after the loader read the source means the key was changed or
  deleted meanwhile, so the extra's value may be outdated; it stayed in L2 until the maximum age. A tombstone or an
  expired row now prevents the write (a missing row is only possible once tombstones are pruned, after a retention
  no loader outlasts). The written extras are held by the core under the write registry, not handed to Caffeine:
  Caffeine inserts a `getAll` result's extras with a plain put, outside the version rule and unseen by messages
  announced during the load, which left a stale extra held for good. `ExpectedEntry.ifNoValue` had no other user and
  is gone from the SPI.
- **`refresh`** is single-flight per key in Caffeine already.

**The internal `AsyncCacheLoader<InternalKey, InternalValue>`** wraps the user's loader, so Caffeine runs `get`,
`getAll`, `refresh`, `refreshAll` and `refreshAfterWrite` natively through it and the distributed logic sits in one
place:

- **`asyncLoad`:** L2 first (maximum-age filter); only on a miss the user's loader; then the conditional write
  (ordering rule 6); returns an `InternalValue` with version and epoch. An L2 value at least R old is refreshed at
  once (refresh rule 2).
- **No `asyncLoadAll`:** Caffeine's `refreshAll` refreshes key by key, and every `getAll` passes the core's own
  function, so Caffeine never loads through the wrapper in bulk. Bulk loads (one batched L2 read, `loadAll` for the
  rest, one batched conditional write, extra keys only where no row exists) run in the core's `getAll`. A test guards
  that Caffeine keeps refreshing key by key.
- **`asyncReload`:** no L2 read (a refresh goes to the source); the user's `reload` / `asyncReload` with the old
  value; the write is conditional on the held version, and a conflict discards the result.
- **Recursion detection:** the per-thread set above.
- **Both kinds of user loader:** Caffeine's `CacheLoader` extends `AsyncCacheLoader` (its async methods run the
  synchronous ones on the executor), so the wrapper calls the user's async methods and covers both alike.
- **Bulk loading only if the user's loader overrides it:** Caffeine checks by reflection whether `loadAll` /
  `asyncLoadAll` is overridden and otherwise loads key by key. The core's `getAll` checks the user's loader the same
  way and, if not overridden, loads key by key itself.
- **Executors:** the user's loader runs on the executor Caffeine passes (the user's); store I/O on the store
  executor.
- **Exceptions and `null`:** a loader exception fails the future, so Caffeine caches nothing and nothing is written;
  `null` means absent, as in Caffeine (remembered as an absence if negative caching is on).
- **Mapping functions of non-loading caches** (`get(key, function)`, `getAll(keys, function)`) are wrapped into the
  same pipeline, in Caffeine's `BiFunction<K, Executor, CompletableFuture<V>>` form.

Measured (`HitPathAsyncBenchmarkTest`, JMH 1.37, JDK 25, precomputed two-long keys so only the cache differs, filled
cache of 10,000 keys, average time per call, 1 / 4 threads; no allocation in any variant):

| Variant                            | `getIfPresent` | `get(key, function)` on a hit |
|------------------------------------|----------------|-------------------------------|
| plain `Cache`                      | 16.9 / 13.2 ns | 15.6 / 13.0 ns                |
| `AsyncCache`, future then `join()` | 18.8 / 14.3 ns | 20.2 / 14.5 ns                |
| `AsyncCache.synchronous()`         | 23.6 / 17.8 ns | 22.1 / 15.1 ns                |

The `AsyncCache` costs 1–5 ns per hit used directly (up to 7 ns through `synchronous()`), against 30–65 ns for
hashing the key; negligible.

### The uncached load

*Decided 2026-10-29.*

**Decided 2026-10-29:** a load met by a removal of its key on every one of three attempts returns its last loaded
value without caching it, as before; now documented (`DistributedLoadingCache#get`, `DistributedCache#get(K,
Function)`), counted (`DistributedStats#uncachedLoadCount`), and the one exception the Lincheck tests leave out.

**What it is.** A load reads the store, calls the source on a miss, and writes the loaded value only if the row is
still at the version read (or still missing). The condition keeps a slow load from writing a value an invalidation
during it made outdated (the stale set, which keeps an old value cached until it expires). A conflict reads again: a
value written meanwhile is returned (a put causes no retry); no value (a removal) means loading again. After three
attempts the value goes to the caller uncached. Viewed from outside it was never a state of the key, so a scenario
with three removals inside one load is not linearizable (Lincheck finds it, as it puts every operation of three
threads on one key).

**What others do** (verified 2026-10-29), each after the first removal, none retrying:

| System                                    | An invalidation during the load                                                                         | Source                                                   |
|-------------------------------------------|---------------------------------------------------------------------------------------------------------|----------------------------------------------------------|
| Caffeine 3.3.1 `AsyncLoadingCache`        | the waiter gets the value, the cache keeps nothing                                                      | measured against the jar                                 |
| Caffeine 3.3.1 synchronous `LoadingCache` | the removal waits for the load (the key's lock), then removes: linearizable, within one JVM             | measured                                                 |
| Hazelcast Near Cache                      | the fetched value is returned, published only if the reservation still holds                            | `NearCachedMapProxyImpl`, `AbstractNearCacheRecordStore` |
| Infinispan Hot Rod near cache             | a placeholder before the fetch, `replace(key, placeholder, value)` after; the value returned either way | `InvalidatedNearRemoteCache`                             |
| Redis client-side caching                 | a placeholder; an invalidation deletes it, the reply is not stored                                      | redis.io, "Avoiding race conditions"                     |
| Facebook memcache leases                  | a delete invalidates the lease, the later set is ignored                                                | MIT 6.824 FAQ on the paper                               |

**Why three attempts, not a time limit.** Every attempt calls the source again (after a removal the value may be
outdated). A count bounds the calls to the source; a time limit bounds only the caller's wait and lets a storm of
removals hammer the source until it expires. Any finite bound is exceeded by a storm long enough, so the count stays.

**How rare.** Removals of one key at a rate λ, an attempt open for W (the source's time and the store's round trips):
a conflict per attempt p = 1 − e^(−λW), three in a row about p³ (removals assumed independent; bursts make it more
likely). With a source taking 10 ms: one removal a minute, about one load in 120 million; one a second, one in
580,000; ten a second, one in 700. With 100 ms: one a second, one in 1,100. Noticeable only for a key removed about as
often as it loads, where a cached value would hardly outlive its load anyway. The counter shows such keys.

**Tested:** the exception on its own (`InternalCoreTest`, with the counter); the Lincheck tests raise the attempts
above the operations of a scenario (`withLoadAttempts`, package-private), so that they check every other case.

### Refresh

Caffeine's `refreshAfterWrite` stays as configured; the library adds four rules around it.

1. **A refresh always goes to the source.** It calls the user's `CacheLoader.reload`, never takes the value from L2
   (which would usually return the same value), writes the result to L2 under ordering rule 6 and sends `WRITTEN`.
   The same applies to explicit `refresh(key)` and `refreshAll`, also for a key this instance does not hold (it
   reads the store only for the version to write on), and a source answering `null` removes the value everywhere,
   as Caffeine's refresh removes it. The result is committed to L1 by the core as a write in flight, not left to
   Caffeine: Caffeine installs a refresh only over the value it started from, and the write's own echo would drop that
   value first (found by the parity suite).
2. **A value read from L2 that is at least R old is served and refreshed at once** (`cache.refresh(key)` in the
   background), where R comes from `policy().refreshAfterWrite()`. Without this, Caffeine would count R from the
   insertion into L1, so a value loaded at 50 minutes old with R = 10 minutes would only be refreshed at 60. The
   age comes with every read from the store.
3. **A refresh resets the timers on every instance** through the usual messages: with population, holders read the
   new row and replace their copy (a write for Caffeine); without, they drop the key and the next access loads the
   fresh value.
4. **Concurrent refreshes on several instances** each call the source, but only the first conditional write wins;
   the others discard their result. No distributed lock.

Accepted: a value younger than R when loaded is refreshed at an age below 2R rather than at R (Caffeine has no
per-entry refresh interval), documented as "refreshed by an age of at most 2R". Parallel source calls across
instances happen only when timers line up.

While the store does not answer, a refresh degrades as a load does: the source's value is held unconfirmed (checked on
the first read with the store back, which takes the store's value unless the write landed after all), and `null`
removes the key on this instance only. Failing the refresh instead would keep the old value with its timer, so that
every read past R called the source again.

### Negative caching: a local set of recent misses (opt-in)

For keys that do not exist but are requested repeatedly (unknown IDs, optional per-user data, slow "not found"
answers, deliberate cache penetration with random keys). Off by default, so the default behaves exactly like
Caffeine, which never caches `null`; switched on with `withNegativeCaching(Duration)` (named `withAbsentCaching` until 2026-11-01).

- **A separate, purely local set per cache:** a small Caffeine cache of hashes (two `long`s) with its own short
  `expireAfterWrite` and a size limit. Not in L1, not in L2, not distributed.
- **Filled when a load finds nothing:** neither L2 nor the loader (or mapping function) has a value, the loader
  returning `null`, or a bulk loader not returning the key; also while the store does not answer, from the loader
  alone. An exception records nothing.
- **Checked before every L2 read:** in the internal loader, in `getAll`, in `getIfPresent` and in `containsKey`; a
  hit answers `null` (or `false`) at once, without an L2 read and without the loader. Only while the feed delivers,
  as a held value is trusted only then: otherwise the store is read first (a value found wins and ends the absence,
  none confirms it without the loader), and while the store does not answer the absence is served unconfirmed. A
  refresh asks the source regardless (refresh rule 1) and ends the absence.
- **Only loads fill it; `getIfPresent`, `getAllPresent` and `containsKey` only read it.** An entry means "the source
  had nothing recently, and nobody has written the key since" (any write anywhere would have removed it by its
  message), so L2 holds no value either and the read paths may answer from it, saving the round trip. Without a
  loader, though, a read path only learns that the key is not cached, not that the source lacks it; recording that
  would make a later `get(k, loader)` return `null` without loading a value the source has.
- **Consistency by existing mechanisms:** a value appearing through the cache anywhere (a `put`, or another
  instance's load writing L2) produces a `WRITTEN` message, which removes the hash from the set (messages for keys
  not held, ignored otherwise, are checked against the set by hash); a local `put` removes it at once; if a message
  for the key arrives while the load runs (the minimum-version registry of rule 4), the absence is not recorded;
  after a gap the set is cleared (small, cheap to rebuild, messages may have been missed). A message reaches a load
  only through its future in L1, so an absence is also not recorded if that future was dropped meanwhile
  (`invalidate`, `invalidateAll`) or the epoch moved (a gap during the load; the gap moves the epoch before it
  clears the set), and never by loads Caffeine runs itself (property test, 2026-10-21). A value appearing only in
  the source is found after the set's expiry, which is negative caching's semantics, so the expiry should be short.
- **Each instance learns its own absences:** a key that does not exist costs one load per instance and expiry
  interval instead of one per cluster; the price of distributing nothing.
- **Stats:** a hit in the set counts as `negative hits` in the distribution stats; Caffeine's `stats()` sees a load
  returning `null`, as Caffeine counts it.

Rejected alternatives: an absent marker in L1 plus an `ABSENT` row state in L2 (JetCache's `cacheNullValue`): a new
row state, a second maximum age in the read filter, markers hidden in the views, sizes counting them, listeners and
weigher special-cased, all as a feature Caffeine deliberately does not offer. Caching `Optional<V>` as the value (the
pattern Caffeine recommends) works with the library unchanged and stays documented, but absences then share the
store's maximum age.

### Write-behind for load results (parked)

*Designed 2026-11-18, parked the same day: the owner answered at the source's answer.*

**Parked 2026-11-18 by the user.** A small win: only the owner of a miss everywhere gains, misses are a minority of
calls at a healthy hit rate, and with sources slower than about 10 ms the write is under 10 % of a miss (MongoDB
gains most, its majority write 0.8 to 1.7 ms). Against it: a guarantee users can reason about gets a "shortly after"
(the store holds the loaded value only a moment after `get` returns, so a read on another instance or of the table
right after misses), Caffeine's `totalLoadTime` no longer matches the caller's wait, and a second load path (a thread
hop for synchronous caches, a bound, close waiting, logging) with its tests. FusionCache offers the same as an
opt-in, off by default (`AllowBackgroundDistributedCacheOperations`); an opt-in here would double the load paths
(complexity budget). Revisit only if users report miss latency with fast sources, or the Linux baseline shows misses
to be where the library loses time; `MissBenchmark` measures it again. Caveats found in the review, to fold in if it
is built: serialize the value in the owner's thread before answering (else a serializer failure turns into a success
for the owner and an error for later readers); no further attempt once the owner is answered and L1 no longer holds
the load's future (else an invalidation by the owner right after its `get` makes the background call the source again
and write the key back); a failed write behind nobody waits for logged at most once a minute, as `asyncWriteLost`; the
bound measured with a burst of misses (pooled connections: the owner's next call and the write behind each hold one);
with a hung store, outages surface to callers only once the bound is full; tests reading another instance or the
store right after a `get` (about 60 places read within three lines of one) must wait for the write.

**The gain, measured** (`MissBenchmark`; numbers under "Open work", "write-behind"): a miss everywhere is a
store read, the loader, and a conditional write of the loaded value, which the caller waits for today. The write
costs about as much as the read or more (0.25 to 0.4 ms on PostgreSQL, MariaDB and Redis, 0.7 to 0.8 ms on MongoDB at
a fast loader; 0.9 to 1.7 ms after a 5 ms loader, the connection idle meanwhile): 21 to 36 % of a miss at a loader of
1 ms, 13 to 23 % at 5 ms.

**The rule: only the load's owner returns early; L1, the reservation, messages and the attempts stay as they are.**
The owner is the caller whose miss created the future in L1 (`getOrLoad`, `getOrLoadAsync`). It gets the loaded value
as soon as the source answers; the store steps after it (the conditional write, a conflict's read, further attempts)
run on as today, and the future in L1 completes when they are done, as today. So:
- **Nothing held changes.** Readers arriving meanwhile, on this instance, find a load in flight and wait for its
  outcome, as now; a message meanwhile raises the reservation and is decided at the release, as now; a conflict reads
  again, and an invalidation in between calls the source again for those waiting, as now. No new L1 state, no change
  to `apply`, the trust rules or the epoch. The load is reserved until its future completed, as now.
- **The owner's answer is linearizable.** Its call spans the loader's call, so the loaded value is the source's at an
  instant within the owner's call; a write or invalidation racing the load is concurrent with the call, so either
  order is valid (Caffeine answers a load racing an invalidation the same way). What the conditional write protects,
  the store and L1 from a value outdated by an invalidation during the load, it still protects.
- **The other instances see no difference.** The row lands when it does today: the write starts at the source's
  answer either way, only the owner no longer waits for it. A miss elsewhere meanwhile loads, as it does today until
  the write lands.
- **Not early:** the waiters on the same future (they arrived during the loader's call; see "Not taken" for
  them); a refresh (Caffeine runs it in the background, nobody waits); a load finding nothing (no write follows, except
  a refresh's tombstone); a load while the store does not answer (`sourceOnly`, no write); a hit in the store.

Rejected first (sketched 2026-11-18 before reading the paths): completing L1's future early with the value held
untrusted. Then later readers no longer wait for the write, so `apply` would have to drop a completed copy despite the
reservation, the load's own echo could drop it before the write's answer, and a refusal could no longer start over
for those waiting (a waiter arriving after an invalidation elsewhere would get the value from before it, where today
the attempt calls the source again). A new L1 state and its rules, for no gain to the owner.

**Where it goes** (`InternalCore`):
- `load` and `attempt` take an `answered` future, completed with the loaded value in `attempt` when the source answers
  a value (the first answer only; not for `fromSource`). The owner waits on `answered` or the load's result,
  whichever comes first: an absence, a store hit or `sourceOnly` completes the result without `answered`.
- Synchronous caches run the load's steps inline (`INLINE`), so that the write would block the owner: after the
  source's answer, `attempt` continues on the store executor (the measured hop costs about nothing on platform threads,
  `StoreDeadlineBenchmark`). `getOrLoad` then waits on the earlier of the two; `loadOwners` and the cycle check end with
  the owner's return (the rest no longer waits for anything this thread does).
- Asynchronous caches run the steps on the store executor already: `getOrLoadAsync` returns the earlier of the two to
  the creating caller only, every other caller L1's future.
- Bulk loads (`getAll` with `loadAll`): the same split in `loadAll` and `writeAll`, the owner answered with the loaded
  map; a second step, once the single-key path is in.
- **A bound on writes behind:** today the owner's thread is the back-pressure; a thread missing in a loop could pile up
  writes on an unbounded executor (Redis multiplexes, no pool limits it). At most a fixed number of writes behind per
  cache (64, or the store executor's own bound); beyond it the owner waits for its write, as today. Counted.
- **Close:** writes behind still running when the cache closes fail against the closed store (a lost write of a load
  result, nothing wrong: the next miss loads); `close()` waits for them at most the operation timeout, so that a
  short-lived application leaves its loads in the store.
- **Stats:** Caffeine's load time (`totalLoadTime`) keeps measuring L1's future, so it still includes the write;
  documented. The store counters count as now (the write is still a `CONDITIONAL_WRITE`).

**No setting.** Nothing held or written changes and the owner's answer is one of the answers it may get today, so it
is the behaviour, not an option (the complexity budget: a toggle would double the paths to test).

**Tests:**
- `InternalLoadTest` (or the distribution suite): the owner returns before the write (a store whose write blocks until
  released: `get` returns, a reader on the same instance waits, then gets the stored value); a conflict after the
  owner returned (a write elsewhere between read and write): the owner got the loaded value, the instance holds the
  store's; an invalidation elsewhere during the write: a waiter gets the source's answer of the next attempt; the
  bound (writes beyond it block the owner); close waits.
- Lincheck (`InternalInterleavingTest`): the existing load scenarios with the owner's answer as an operation of its
  own; the invariant unchanged (what a read of the holder serves once delivered is nothing or the store's value), plus
  the owner's answer one the source held during its call.
- Property test, both modes: unchanged oracles; the owner's answer checked against the source's history (any value
  the source held during the call).
- Mutations: L1's future completed early (with the owner's answer): caught by the waiting reader and the conflict
  scenario; the reservation released at the owner's return: caught by the message scenarios; `answered` completed on a
  later attempt for a waiter: caught by the invalidation-during-write test.
- `MissBenchmark` again: the owner's p50 should drop by about the write's time.

**Not taken (measured first if ever):** the waiters answered early too. They arrived during the loader's call, so the
loaded value is linearizable for them as well, but only while no message has raised the reservation (the delivery
bound holds then, not after), and answering them without completing L1's future means a second future per load in
flight. Only with a measured stampede of one key on one instance.

## The API

### Reading and writing methods

**Principle:** the distributed cache contains what L2 holds. Methods about a single key read through L2; methods
about the whole local map (views, sizes, iteration) show this instance's L1.

**Reading through L2:**

| Method                                                         | Behaviour                                                                                                                                                                                                                                                                                                   |
|----------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `getIfPresent`, `getAllPresent`, `asMap().get`, `getOrDefault` | L1, then L2 (a hit is held in L1), never the loader                                                                                                                                                                                                                                                         |
| `asMap().containsKey`                                          | L1 if held and trusted; otherwise an existence check (`readVersions`: a `VALUE` row younger than the maximum age, version only, no value transferred); nothing is held; an unconfirmed copy is confirmed or dropped by the same query; a store that does not answer counts as a miss, as for `getIfPresent` |

Today `getIfPresent` stays local because L1 holds everything; with L1 a subset it would be almost useless without
L2. Caffeine's "without loading" still holds: only the loader is skipped. JetCache's `get` without a loader goes
local, then remote, and fills the local level the same way (`MultiLevelCache.do_GET`); JetCache has no
`containsKey`, and Redisson's `RLocalCachedMap` and Hazelcast's Near Cache (from memory, not verified here) check
locally first and otherwise ask the shared level for existence only, without filling the local level.

**Conditional `asMap()` methods, atomic across instances** (like `merge`: read the current value through L1 and L2,
decide, write conditionally on the version read; on a conflict read again and decide again):

| Method                                                    | Condition                       | Effect                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
|-----------------------------------------------------------|---------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `putIfAbsent(k, v)`                                       | L2 holds no value               | written (`putIfUnchanged` with "missing" or on the version of a tombstone); otherwise the existing value is returned (not held: a raw read held without a load in flight would escape ordering rule 4)                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `replace(k, v)`                                           | L2 holds a value                | written conditionally on its version                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `replace(k, old, new)`                                    | the current value `equals(old)` | written conditionally on its version                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `remove(k, v)`                                            | the current value `equals(v)`   | tombstone conditionally on its version (`invalidateIfUnchanged`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `computeIfAbsent`, `compute`, `computeIfPresent`, `merge` | see `asMap()` compute methods   |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `asMap().put(k, v)`, `asMap().remove(k)`                  | none                            | written / tombstone conditionally on the version read, so the returned previous value is exact across instances; `put` always writes, also an equal value, so the row's age renews; `remove` always writes a tombstone, also where there is no value (conditionally on the tombstone's version, or on no row existing), because like Caffeine's `remove` it must defeat a load in flight: without it, a record deleted at the source and removed from the cache while a load was in flight was cached again from the load's older source read (found by the property test). `invalidateIfUnchanged` therefore matches a row of any state by its version, or `MISSING` |

A remapping that returns the current value instance unchanged writes nothing; if that decision was made on a held
value, it is first checked against the store (a read: the same version and value), and on a mismatch the decision is
made again on the store's row. Without that check a decision that writes nothing never meets the conflict that corrects
an outdated held value, so `replace(k, old, new)` answered `false` and `putIfAbsent` returned a value invalidated
elsewhere while the messages were on their way (found by an intermittent test failure). The cost is that of a read and a
conditional write, the same as reading the previous value and writing unconditionally; a trusted held value saves the
read. Built: deciding on an outdated held value (its message not yet arrived) made a non-atomic `put` return the
outdated previous value, which the conditional write corrects through its conflict.

**Unconditional writes,** as decided: `put`, `putAll`, `asMap().putAll`, `invalidate`, `invalidateAll(keys)`, and
`clear()` as a global `invalidateAll()`.

**Views and sizes are local** (documented deviation): `keySet`, `values`, `entrySet`, iteration, `size`,
`estimatedSize` and `isEmpty` show what this instance holds; iterating L2 would mean millions of rows and is not
what a local view is for. Removals through the views (`iterator.remove`, `removeIf`, `removeAll`, `retainAll`,
`keySet().remove`) invalidate globally; `entrySet().remove(entry)` is conditional on the value, like
`remove(k, v)`; `entry.setValue(v)` writes, like `put`.

**`AsyncCache`:** its `asMap()` (`ConcurrentMap<K, CompletableFuture<V>>`) has the same semantics, with writes and
conditional checks once the futures complete. As built: a future in flight in L1 is returned as it is; otherwise the
map answers as the synchronous view does, waiting for the store where the answer is synchronous (`get` returns
`null` for absence, as a map must; `containsKey`, `remove`), and the conditional methods wait for the futures they are
given, since the condition is decided in the store. `put` (returning the previous value seen when called) and
`computeIfAbsent` do not wait. Views, sizes and iteration show L1 including loads in flight, as in Caffeine. `put(k, future)` writes L2 when the future completes; a failed future
(or `null`) is removed and writes a tombstone, because in Caffeine the put has replaced the previous value at once,
so it must be gone everywhere (changed 2026-10-22 after the parity suite; it used to write nothing, leaving the
previous value readable through L2). Two `put`s whose futures complete in reverse order behave like
two concurrent `put`s: the store's order decides and L1 follows it through the version comparison; Caffeine's local
"last call wins" does not hold across instances (documented).

**`policy()`:**

| Method                                                                                                 | Behaviour                                                                                            |
|--------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------|
| `VarExpiration.put` / `putIfAbsent` / `compute` with a duration                                        | written like `put` / `putIfAbsent` / `compute`; the duration applies to this instance's L1 copy only |
| `eviction().setMaximum`, `setExpiresAfter`, `setRefreshesAfter`, `VarExpiration.setExpiresAfter(k, d)` | local, as in Caffeine (L1 configuration)                                                             |
| `getIfPresentQuietly`, `getEntryIfPresentQuietly`                                                      | L1 only: "quietly" means without side effects, so no L2 read                                         |
| `refreshes()`                                                                                          | L1's refreshes in flight, unwrapped                                                                  |
| `refreshAfterWrite().setRefreshesAfter(d)`                                                             | local; refresh rule 2 follows the new duration                                                       |
| `coldest`, `hottest`, `oldest`, `youngest`, `getEntryIfPresentQuietly`                                 | L1 snapshots, unwrapped and immutable                                                                |

`VarExpiration.setExpiresAfter(k, d)` leaves entries resident but invisible (memory note
`caffeine-setexpiresafter-stuck-entries`); it is Caffeine's behaviour, passed through unchanged and never used
internally.

**SPI additions:** `readVersions(hashes, maxAge)` (shared with revalidation) and `invalidateIfUnchanged` (any
state by version, or `MISSING`).

### Feature parity with Caffeine

**Goal:** the user-facing methods of Caffeine's `Cache`, `LoadingCache`, `AsyncCache` and `AsyncLoadingCache` (and
their `asMap()`, `synchronous()` and `policy()`) are all supported and behave as in Caffeine, plus the distributed
semantics of this document. Deviations exist only where the model forces them, and each is documented.

- **The caches implement Caffeine's interfaces**, as today (`DistributedCache extends Cache`,
  `DistributedLoadingCache extends LoadingCache`), now also `DistributedAsyncCache extends AsyncCache` and
  `DistributedAsyncLoadingCache extends AsyncLoadingCache`, so code written against Caffeine's types works unchanged.
- **Every Caffeine builder setting the user passes keeps its meaning for L1** (size, weight, every expiry, refresh,
  listeners, scheduler, executor, ticker, stats); see "The builder: Caffeine's methods, no reflection".
- **`stats()` is Caffeine's,** counted from the user's view (an L2 hit is a successful load, as for any loader);
  the per-level detail is in the distribution stats.
- **A parity test suite** (`CaffeineParityTest`, built 2026-10-22) runs differentially: the same random sequence of
  about 45 calls (`Cache`, `LoadingCache`, `AsyncCache`, `asMap()` and its views, `policy()`, null arguments,
  failing and `null` loaders and functions) goes to a plain Caffeine cache and to distributed caches with the same
  settings, and every result (value or exception type) is compared after every call; for a single instance also the
  map, `stats()` and the removal events. Variants: synchronous and asynchronous loading caches (with and without a
  bulk loader), and two instances answering for one Caffeine cache in both distribution modes (global methods only).
  12 seeds × 150 calls per variant by default (`-Dparity.seeds=300` for more; 300 passed). Not compared: size
  eviction (Caffeine's admission is randomized) and expiry itself (L1 on Caffeine's ticker, L2 on the store's clock).
  **The policy variants** (built 2026-12-08, after the late echo counted as an access, see History): both sides on one
  ticker with `expireAfterWrite` and `expireAfterAccess`, time passing between the calls (at least a second, beyond
  Caffeine's own tolerance, `EXPIRE_TOLERANCE`) but never as far as an expiry, and after every call each key's ages
  and its place in the order of either expiry compared too. Meanwhile the cache's own background work runs between
  and across the calls, which must change none of it: the echoes of a call's writes held back until after the next
  call (settled in between were they never late), a revalidation of every copy (a backdated `invalidateAll` keeping
  every value), and a gap where the store has a feed. Synchronous and asynchronous, in both distribution modes, with
  Caffeine's fixed expiries or a variable `Expiry` whose three answers differ (each key's time left then tells which
  was asked last, and when). The steps also wait until no key is reserved and no refresh is in flight in L1: a
  caller's future may complete before Caffeine's own callback has timed the entry or installed the refresh (a future
  runs its dependents latest first), a race of microseconds that the test's ticker would stretch. 100 seeds pass on
  the in-memory store's default, PostgreSQL, MongoDB and hostile Redis profiles.
- **Found and fixed by it:**
  - `asMap().get` counted a hit or miss (Caffeine counts nothing for `asMap()` reads);
  - `compute`, `computeIfPresent` and `merge` counted no load (Caffeine counts each remapping as a load, failed on
    `null` or an exception); the core now records into Caffeine's stats counter, which it captures when L1 is built
    (wrapped, `InternalCaffeineStats`);
  - an `AsyncCache.put` of a completed future counted a load (the core holds an incomplete future until the write
    has its version); the async `getAll` fast path counted no hits;
  - a refresh of a key held only elsewhere returned the store's value instead of the source's (refresh rule 1), and a
    `null` from the source left the value in place;
  - a refresh's own echo dropped the refreshed key (see refresh rule 1);
  - a failed `put(k, future)` left the previous value readable (see `AsyncCache` above);
  - a `put` of the identical instance reported `REPLACED` (Caffeine does not, also not for two completed futures of
    the same instance): the replaced wrapper is marked silent;
  - **removal events of message-driven removals were lost** whenever L1 is Caffeine's unbounded cache (no
    `maximumSize`): it reports the key the caller passed, which for a message is a lookup key holding only the hash,
    so the listener wrapper threw and Caffeine logged and dropped the event. Each L1 value now carries its user key.
  - by the policy variants (2026-12-08): `containsKey` and a non-matching `replace(k, old, new)` or `remove(k, value)`
    counted as an access; a `compute`, `computeIfPresent`, `merge` or `replace` of the same instance did not count as
    a write; a confirmed provisional copy counted as accessed again; the core's own lookups reached a user's `Expiry`
    as reads; an async `put` of a completed future was timed as a create (see History).

Known deviations, each forced by the model:

- **Functions may run more than once** in `compute`, `computeIfPresent` and `merge` after a conflict (see `asMap()`
  compute methods).
- **Recursion across threads** cannot be detected (same as Caffeine).
- **Writes are refused while the store is down** (see States and recovery); Caffeine never refuses a write.
- **After `close()`** every operation throws, except the reads metrics use; Caffeine has no `close()`.
- **`weakKeys()`, `weakValues()` and `softValues()` are rejected** (see the builder section).

How each method behaves distributed: see "Reading and writing methods".

### The builder: Caffeine's methods, no reflection

**Decision:** the library mirrors Caffeine's builder methods one to one in a nested configurer,
`DistributedCaffeine.newBuilder(adapter).withCaffeine(caffeine -> caffeine.maximumSize(...).expireAfterWrite(...))`
(the configurer pattern, which keeps the top-level builder small and keeps Caffeine's method names unchanged), instead
of taking the user's Caffeine builder and rewriting its private fields by reflection. Built:
`CaffeineConfigurer` passes every setting at once to a real Caffeine builder of `InternalKey` to `InternalValue`, so
Caffeine's own validation applies unchanged (a setting made twice, `maximumSize` with `maximumWeight`, ...), and wraps
callbacks at the call.

- **Why:** L1 is an `AsyncCache<InternalKey, InternalValue>`, while the user's callbacks are typed for `K` and `V`;
  passed through unwrapped they would fail with a `ClassCastException`, and Caffeine's builder has no public getters
  to read and wrap them in a supported way. Reflection breaks with any change to Caffeine's private fields (today's
  "Incompatible Caffeine version"), fails on the module path unless the package is opened (Caffeine 3 is a named
  module), and needs the `<K1 extends K, V1 extends V>` workaround in `build()`. Building the user's builder once and
  reading `policy()` yields sizes and durations but no callbacks.
- **Generic types:** `newBuilder(adapter)` fixes `K` and `V` as today, so callbacks are typed correctly and the
  `K1`/`V1` workaround disappears.
- **Parity enforced by a test:** it checks by reflection (in the test only) that the configurer has a counterpart
  with the same name and parameter types for every public configuration method of Caffeine's builder (21 in
  Caffeine 3.3.1); a method added by Caffeine fails the build until it is followed.
- **Caffeine's spec strings, parsed (decided 2026-11-18, built 2026-11-20):**
  `caffeine.withSpec("maximumSize=10000,expireAfterWrite=10m")`, or `withSpec(CaffeineSpec)`, applies a spec as
  `Caffeine.from(String)` does (the configurer's own methods, beside the parity, which leaves Caffeine's static `from`
  out). A spec carries no callbacks, so it can be read without reflection, unlike a builder; Spring Boot configures
  Caffeine this way (`spring.cache.caffeine.spec`), which the Spring manager applies to every builder (see
  "Integrations"). Checked by `CaffeineSpec.parse` first, so that a malformed spec fails with Caffeine's own message,
  then read by the configurer, by the grammar Caffeine accepts (comma-separated options, empty ones ignored, `key=value`
  trimmed; numbers with `_` and a sign; durations ISO-8601 or an integer with `d`, `h`, `m` or `s`, either case):
  `initialCapacity`, `maximumSize`, `maximumWeight`, `expireAfterAccess`, `expireAfterWrite`, `refreshAfterWrite`,
  `recordStats`, each applied through the configurer's own method, so that the core sees each setting and a setting made
  twice fails as in Caffeine; `weakKeys`, `weakValues` and `softValues` rejected as their methods are; a key Caffeine
  accepts that this release does not know refused as unsupported. `CaffeineConfigurerTest` compares the result with
  `Caffeine.from(spec)` for specs over every key and form. Not chosen: building a throwaway cache from
  `Caffeine.from(spec)` and reading its `policy()` (no parser, but `initialCapacity` lost and weak or soft references
  unseen), reading `CaffeineSpec`'s package-private fields, and `toParsableString()` as a canonical form (it returns the
  spec as given).
- **Both optional since 2026-11-05 (the user's choice: a required age can be set to 100 years anyway), as Caffeine's
  bounds are:** without a maximum age the store keeps values until written again (internally the cap
  `Duration.ofNanos(Long.MAX_VALUE)`, about 292 years, the largest every path computes with: `Duration#toNanos` in
  the core, PostgreSQL and the in-memory store; MongoDB milliseconds, Redis microseconds as Lua doubles and
  PostgreSQL intervals all hold it; a larger value is lowered to it); without a maximum size no size pruning runs.
  Maintenance skips a bound not set. Tested on every store's latest image with neither bound and with
  `ChronoUnit.FOREVER`. Was:
- **The store's maximum age and maximum size are both required**
  (`withStore(store -> store.expireEverywhereAfterWrite(...).withMaximumSize(...))`), the maintenance interval optional:
  without a maximum age the store would serve arbitrarily old values, without a maximum size it would grow without
  bound, and implicit defaults would hide either bound.

| Setting                                                                                                          | Handling                                                                           |
|------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------|
| `maximumSize`, `maximumWeight`, `initialCapacity`, `expireAfterWrite` / `expireAfterAccess`, `refreshAfterWrite` | passed through to L1                                                               |
| `executor`, `scheduler`, `ticker`                                                                                | passed through                                                                     |
| `weigher`                                                                                                        | wrapped: unwraps `InternalKey` / `InternalValue` before calling the user's weigher |
| `expireAfter(Expiry)`                                                                                            | wrapped (as today's `InternalExpiry`)                                              |
| `removalListener`, `evictionListener`                                                                            | wrapped, with the causes below                                                     |
| `recordStats(...)`                                                                                               | passed through; the distribution stats come on top                                 |
| `weakKeys`, `weakValues`, `softValues`                                                                           | rejected with a clear error                                                        |
| `build(...)` / `buildAsync(...)`                                                                                 | always `buildAsync` internally, with the internal `AsyncCacheLoader`               |

**Why weak and soft references are rejected** (invariant 1 alone would allow them): `weakKeys()` compares keys by
identity (`==`), which cannot hold across instances where keys are identified by hash; `weakValues()` /
`softValues()` would reference the `InternalValue` wrapper, which only L1 holds, so with weak values the collector
would take it at the next GC however long the user keeps the value. Supporting them would need a wrapper holding
the value weakly itself, and Caffeine's `COLLECTED` cause would be lost.

**Removal causes for the user's listeners:**

| Event                                         | Cause                                                 |
|-----------------------------------------------|-------------------------------------------------------|
| own `invalidate`, or a received `INVALIDATED` | `EXPLICIT` (invalidated, here or elsewhere)           |
| received `EXPIRED` (maximum age)              | `EXPIRED`                                             |
| population replaces a held value              | `REPLACED`                                            |
| revalidation drops an outdated copy           | `EXPLICIT`                                            |
| a load or refresh result discarded by version | `REPLACED` (as Caffeine does for discarded refreshes) |
| L1's own eviction and expiry                  | as Caffeine reports them (`SIZE`, `EXPIRED`)          |

### `asMap()` compute methods read through L2

Answered from L1 only, `asMap().computeIfAbsent(k, f)` would behave differently from `get(k, f)`, which Caffeine
treats as the same operation, and `compute`, `merge`, `computeIfPresent` would compute against a missing L1 value
while L2 holds one, then overwrite it (a `merge` counter would lose updates).

- **`computeIfAbsent`** behaves exactly like `get(k, f)`: L1 → L2 → function, the result written conditionally
  (ordering rule 6).
- **`compute`, `computeIfPresent`, `merge`** read the current value from L2 (since 2026-10-24 always, not from a trusted
  L1 copy: the check against `invalidateAll` needs the read's cut-off), write conditionally on the version read, and on
  a conflict read again and retry. This makes them **atomic across instances** (optimistic concurrency): two instances
  merging into the same counter do not lose an update.
- **Store I/O runs outside Caffeine's lock** ("loads outside the lock"); atomicity comes from the conditional write
  in L2.
- **Documented deviation from Caffeine:** Caffeine applies the function at most once per call. After a conflict it
  can run again (as with `ConcurrentMap`'s default implementations), so the function must be free of side
  effects. Throwing on a conflict instead was rejected as awkward to use.

### Inspection API

`distributedPolicy().store().get(key)` and `getAll(keys)` read L2 directly, without filling L1: for debugging, for
batch jobs that should not pollute L1, and to see how old a value is. The distributed policy follows Caffeine's
`policy()` (aligned 2026-11-17, see "The distributed API aligned with Caffeine's" below): a
direct query of the instance (`synchronizationState()`) next to views per concern (`store()`, with the bounds, `mark()`,
`invalidateAllBeforeMark`, `invalidateAllOlderThan`), and `distributedStats()` on the cache next to `stats()`.

- They return `StoredValue<V>`: the value and its age.
- They return what a miss would get: only `VALUE` rows younger than the maximum age.
- No state, version or tombstones: those are internals and would become part of the contract.
- Costs no new SPI method: `Store.read` plus deserialization.

**The store's entries: a scan in pages (built 2026-11-28).** `store().entries()` streams every value the store holds for
the cache, beside `get`/`getAll` and like them without filling L1, read a page of 1,000 at a time as the stream is
consumed. One public method, not conveniences beside it (`size()`, `invalidateAll(predicate)`): the uses are a line on
top of the stream (`entries().count()`, filtering keys for `invalidateAll(keys)`, export, warm-up, diagnostics), and
each convenience would be API to keep. The local views stay local by decision (see "Conditional `asMap()` methods").
- **The SPI:** `Store.scan(after, limit, maxAge)`, a `ScanPage` of rows, the control row measured at the same instant
  (as `read` returns it), and an opaque cursor, `null` once done. Abstract, not a default: every store implements it
  (0.x, SPI changes welcome). Live value rows only, filtered in the store: no tombstones, nothing past either maximum
  age, no reserved rows; rows the control row hides are returned, and the core leaves them out, comparing ages within
  the page as for every read. `PrimitiveStore` builds it from its head scan (`scanValueHashesAfter`, which an adapter
  with an index by hash overrides) and one `readRows` of the page with the control row.
- **Paging by key, never by offset or server cursor:** `OFFSET` reads every row before the page, so a whole scan is
  quadratic; a server cursor (`DECLARE CURSOR`, JDBC streaming, a MongoDB cursor) holds a connection, a transaction and
  on PostgreSQL its snapshot (vacuum's horizon) across pages, breaks behind a pooler in transaction mode, outlasts the
  operation timeout, times out when idle (MongoDB) and dies with a failover. A keyset page is one short call that
  resumes after a failure, at one round trip per 1,000 rows. PostgreSQL: one statement, the page by the primary key
  `(discriminator, id)` ordered as the index (an index range stopped by `LIMIT`) and the control row by `UNION ALL`, so
  both share `now()`. MariaDB/MySQL: one statement too, the page by the primary key (InnoDB's clustered order) and the
  control row by `UNION ALL`, so both share the statement's `UTC_TIMESTAMP(6)`, the ages checked in Java; hashes are
  lowercase hex, which every collation orders alike (built first from the hashes and a read of them by `IN`,
  `PrimitiveStore`'s way: 40 ms a page, 16 ms in one statement). MongoDB: one `find` over an `_id` range of `{d, h}`
  (the built- in index) or the control document, sorted by `_id`, the first bound after every reserved hash. One row
  more than the limit tells whether another page follows.
- **Tombstones are skipped in the store, not by an index of value rows:** a partial index (`WHERE state = 'VALUE'`,
  PostgreSQL and MongoDB; none on MariaDB/MySQL) would cost every write a second index for a rare operation, and
  tombstones live only for their grace period. Rows an `invalidateAll` hid are value rows until maintenance deletes
  them, so scans after a large one return mostly empty pages until then.
- **Redis: by write time, at least once.** Its rows have no order by hash; the sorted set of values is ordered by write
  time (then hash), so a page is read from it after the cursor (the last write time and hash: the hashes of that write
  time after it, then the later write times), in one script, then the rows and the control row in a second one, as
  maintenance does (every script declares its keys). `ZRANGEBYSCORE` only, which the documented ACL grants already: a
  first version with `ZRANGE`, `ZRANK` and `ZSCORE` failed every restricted user in the tests, and would have made users
  with a least-privilege ACL change it. A row rewritten during the scan moves to a later score and comes again with its
  new value. Exactly once would need a second sorted set by hash, a `ZADD` on every write for a rare operation: not
  taken.
- **Weakly consistent, stated so** (the full guarantee would need a snapshot across pages, a transaction or lock on
  every store): a value stored for the whole scan is returned once, on Redis at least once; one written, invalidated or
  expired meanwhile may or may not be; each value as read on its page; the order the store's. A row whose key or value
  this instance cannot read is skipped and counted (`unreadableRowCount`). Each page goes through the guard (timed,
  counted as a store read, refused while the store is out); a closed cache's stream throws.
- **Tests:** the store contract on every store (`contract7_scan_...`, `contract6_a_scan_reads_only_its_own_caches_rows`:
  once each in pages of 1 to 100, the exclusions, the control row on every page with ages that compare, paging on while
  rows change, `scansOnce()` false for Redis); `InternalCoreTest` on every store (pages, nothing kept, the hidden rows,
  one read per page and only as far as consumed, unreadable rows, a closed cache); the property test compares
  `entries()` with a read of every key at each check, on every profile.
- **Measured 2026-11-28** (`PostgresScanExperimentTest`, `MongoScanExperimentTest`, `JdbcScanExperimentTest` the next
  day: a million rows, a tenth tombstones, containers on Docker Desktop on macOS, so relative rather than a baseline):
  PostgreSQL 18 plans a page as an index scan of the primary key under the `LIMIT`, the control row by its key, 5.7 ms a
  page at the start and in the middle alike; a whole scan of 900,000 values 4.2 s. MongoDB 9 and 4.4.0 plan it as a
  `SORT_MERGE` of two `_id` index scans under the `LIMIT`, no blocking sort (the concern with `$or` and a sort), 1,113
  keys and 2,115 documents examined for 1,002 returned, 5 to 6 ms a page; a whole scan 18 s (the transfer and the
  projection per page).  MySQL 9 and MariaDB 13: a whole scan 37 s with the hashes and a read by `IN` per page, 14.6 s
  in one statement per page.

**The store's estimated size (built 2026-11-28, on the user's request the day it was noted).**
`store().estimatedSize()`, Caffeine's name and meaning for the store, beside the local `cache.estimatedSize()`: without
it the size is `entries().count()`, correct but transferring and deserializing every value to count it. One SPI
operation, `Store.countValues(maxAge)`, counting in the store what a read would show: value rows younger than the
maximum age, not past their own expiry, written after the control row, no reserved rows.
- **Per store:** PostgreSQL one `COUNT(*)` over the cache's rows, each checked as a read would and the control row
  looked up by its primary key, exact, O(n) in the server without transfer. MariaDB/MySQL: the server's time and the
  control row's write time read first (one statement), the lower bound the later of it and the time less the maximum
  age, computed in Java and clamped to the earliest `DATETIME` (year 1000: a maximum age of centuries, the core's
  "never", leaves its range), then a `COUNT(*)` from the bound on the index by write time, exact but for a write between
  the two. The first version, the age by `TIMESTAMPDIFF` and the control row as a subquery per row, could use no index
  (built 2026-11-28, rewritten unmeasured the next day after the question whether the count was as fast as it could be;
  the server still chooses a full scan where nearly every row counts, 270 to 310 ms for 900,000). MongoDB: one
  aggregation reads the server's time (`$$NOW` on the schema marker, which every collection of the cache has) and the
  control document's write time, then `countDocuments` counts a plain range of the maintenance index (discriminator,
  state, write time above the later of the two bounds, hash past the reserved ones), less the values past their own
  expiry (the partial index of expiry times): every condition answered by the index, no document fetched (an `IXSCAN`,
  no `FETCH`). The first version, the conditions as `$expr` on `$$NOW`, fetched and evaluated every document (see the
  measurements). Exact but for a write between the reads. Redis: one script (`TIME`, `HGET`, `ZCOUNT`, all in the
  documented ACL), the sorted set of values from the later of the control row's write time and now less the maximum age,
  less the rows past their own expiry from their sorted set; O(log n), an estimate, as a row past its own expiry older
  than the bound is subtracted though not counted. `PrimitiveStore` counts from its head scan.
- **An estimate by contract,** so that a store takes its cheap path: a value past its own maximum age may be counted, or
  another left out, until maintenance expires it. No counting in ranges for now, one statement each; should a count over
  millions outlast the operation timeout, it counts in ranges as maintenance batches ("Maintenance in paced batches").
- **Measured 2026-11-28 and 2026-11-29** (the same experiments): PostgreSQL 18 counts 900,000 values in 56 ms (a
  parallel sequential scan, the right plan when nearly every row counts); MySQL 9 in 310 ms and MariaDB 13 in 280 ms (a
  full scan, chosen alike). MongoDB with the conditions as `$expr`: 1.0 s on 9 and 1.5 s on 4.4.0 (an `_id` index scan
  with a fetch per document); with the index-only range: 88 ms on 9 and 300 ms on 4.4.0 (an `IXSCAN` of the maintenance
  index, no `FETCH`). So the shared count pays off most on MongoDB and the SQL stores alike only at scale; against the
  default operation timeout of 10 s, one count reaches it at about 30 million values on MongoDB 4.4.0 and about 100
  million on MongoDB 9 here (PostgreSQL about 150 million): counting in ranges stays unbuilt until a cache that large
  asks for it, and a count that fails is logged naming the timeout. **An index for the count on MariaDB/MySQL, measured
  and declined** (2026-11-29, the user's question whether the full scans could be improved): with `(discriminator,
  state, write_time)` and `(discriminator, expire_time)` added by hand, the count as it is got no faster (MariaDB 13 380
  ms, MySQL 9 330 ms: the planner still scans the table), and split as MongoDB's (the value rows from the bound,
  answered by the first index alone, `Using index`, less those past their own expiry by the second) MariaDB counted in
  180 ms, MySQL in 310 ms as without. A gain of 1.5 times on one of the two does not pay for a schema change (two more
  indexes every write maintains, 2.4 s to add them to a million rows, a migration of existing tables) for a count that
  runs at most once an interval in the background; the scan of the table stays, about a third of a second per million
  values.
- **Shared by every instance, at most once per size count interval** (decided 2026-11-28: every instance's gauge would
  otherwise count, N counts a minute on the SQL stores and MongoDB, where a count checks every value of the cache). The
  count lives in a reserved row, `#size`, read with the control row by the store's clock in one key read. The row's age
  decides, not a timer of the instance, so the interval is the same for all instances and a starting one counts nothing:
  it reads what the others counted. Fresh (younger than the interval, written after the last `invalidateAll`), its count
  is taken, if it is a count and not a claim (below). Stale, the instance writes it back at once with what it held, so
  that every instance reading after it takes it as fresh and leaves the count to this one, then counts and writes the
  count; the old count stays the answer meanwhile. No claim by a conditional write (the first design): two instances
  count together only if both read it stale within one round trip, one count more with the same answer. Its messages are
  ignored (the row, read on the calls, carries the rhythm, also in `NONE`), as the heartbeat's are handled apart;
  maintenance, scans and counts leave reserved rows alone. The row holds the count and its own age when written, in
  milliseconds, as a JSON array (`[count, age]`, valid in every value format); a reader adds the row's age. **The
  count's own age** (found 2026-11-30, when the user saw that "younger than the interval" and "a count that failed"
  collide): the claim before a count resets the row's age, so after a failed count the old count looked fresh to every
  instance for another interval, and after repeated failures an hours-old count passed as current. The row's age decides
  who counts when; the count's own age tells a count from a claim. The interval is `withSizeCountInterval` (configurable
  since 2026-11-29 on the user's request; a minute by default, as the maintenance interval), checked at build to be
  longer than the operation timeout, as a count taking the timeout would otherwise overlap the next one. A setting of
  its own rather than the maintenance interval (weighed and declined): that one governs how promptly the store expires
  and prunes, and shortening it for prompt expiry would make every instance count that often; the maintenance interval
  is not public either. Each instance judges the shared row by its own setting, so instances set differently coexist.
- **Refreshed by the calls, answered from memory** (decided 2026-12-01 after a series of the user's questions). The
  call answers from memory only and never asks the store, so it never waits and never throws but on a closed cache.
  Where the count it knows is older than the interval (or none is known, or the last refresh failed), it refreshes it
  on the store executor, one refresh at a time per instance: it reads the row and takes the count another instance made
  since, or counts where the row is stale. So the callers set the pace, on all instances together, and the interval is
  only the floor: at most one count per interval for the cluster, and none while nobody calls, without a schedule, an
  idle stop or a learned rhythm. The answer is the count as of about the previous call anywhere in the cluster: up to
  about an interval old for a metric, as old as the gap for callers further apart; a caller that needs the count of now
  counts (`estimatedSizeNow()`). It works the same in every distribution mode, `NONE` too, as the row carries the
  rhythm, not the messages: an instance learns a count one of its own calls late, which a message would save, at the
  price of a second path for some modes only. The way there, each step answering a question:
  - **A read on the caller's thread** (the first built version) could make a scrape wait for a hanging store, three
    attempts of up to the operation timeout each, and so fail the scrape of every meter. Another wait in its place, a
    bound of a second on the first call, was declined by the user as a workaround: the first call can be the scrape.
  - **The answer can be unknown** (the user's idea: unknown as NaN in the gauge, coming back by itself once the store
    answers), so the return type is `OptionalLong`. With `long` the only honest answers without a count were a wait or
    an exception, and 0 misleads. **One rule for it, the failure rule:** empty before this instance's first count and
    while its last refresh failed (the store not answering, the count failing or outlasting the operation timeout, or
    `estimatedSizeNow()` failing), until one succeeds. A failure is logged, at most once an interval, naming the
    operation timeout. The rule holds no interval, so the interval stays a floor and nothing else: the earlier rule, a
    count answered while under three intervals old, assumed a count every interval and gave callers further apart than
    three intervals nothing but empty, though each of their calls renewed the count.
  - **A schedule, declined** (built 2026-11-29 to 11-30, dropped 2026-12-01): a background count once an interval from
    the first call on kept the count fresh without waiting, but counted for nobody once the callers stopped; every stop
    rule needed an exception (a fixed window assumes the callers' rhythm, a learned rhythm needed a cap, a floor and a
    reset). Of never waiting, a fresh count and no counting without callers, a design gets two: the schedule gave up the
    third, the calls give up freshness (one call behind), `estimatedSizeNow()` gives up never waiting. For a metric,
    one call behind is what a gauge shows anyway (the previous scrape's value). **A refresh planned just before the
    expected next call** (weighed 2026-12-01: the last gap, minus the count's duration and a margin learned from the
    jitter and duration peaks) would make a metric's count practically fresh, at three learned values, two decay rules
    and a planned task for a fresher estimate on a dashboard where a minute's lag is invisible; declined under the
    complexity budget, as was the middle way of refreshing at half the gap.
  - **Two calls, one per caller** (decided 2026-11-30 after a series of the user's questions): `estimatedSize()` for
    metrics, from memory, never waiting, and `estimatedSizeNow()` for a caller that needs the number once (an admin
    endpoint, a CLI, a test), which counts on the caller's thread, up to the operation timeout, and throws
    `StoreException`. As MongoDB's `estimatedDocumentCount` beside `countDocuments`, PostgreSQL's `reltuples` beside
    `count(*)`. Both are estimates (a count is a snapshot while writes go on, and values past their own maximum age are
    miscounted until maintenance), so both names say so; they differ in age and cost, and "Now" says the work is done in
    the call. Calls at the same time on an instance share one count, also with a refresh (`countShared`), and the result
    is known here at once and written to the shared row. Weighed and declined: one call returning a future
    (`CompletableFuture<Long>`, completed while known, otherwise with the next count), as it needed two states and an
    idiom (`thenApply(Long::doubleValue).getNow(Double.NaN)`) just to read it, and the user found its behaviour hard to
    follow from the docs; a second method waiting up to a duration (`estimatedSize(Duration)`, which waits only while
    nothing is known, not for a fresh count as its name suggests); a flag selecting the cached or the counted number
    (two behaviours, blocking or not, and two return types behind one signature, Sonar's S2301); and a read of the row
    at build (a store call for every cache, and still unknown where nobody counted).
  - **Nothing counted unasked:** a cache whose size nobody asks for is never counted. A count costs, per cache and
    interval for the whole cluster, 56 to 300 ms at 900,000 values on the SQL stores and MongoDB (an index entry per
    value, about 3 s for 10 million on MySQL), next to nothing on Redis; counted at build for every cache, every user
    would pay it unasked. `entries().count()` is no substitute for `estimatedSizeNow()`: it reads every row to find a
    number held in one.
  - **Skipping a count when nothing changed, declined** (noted 2026-11-29, the user's idea; dropped by the user
    2026-12-01): before counting, index probes (a write, aging past the bound, expiry since the last count) would have
    told whether the count could have changed. The gain is narrow: a single hit forces the full count, so a busy cache,
    where the count costs most, always counts, and only a large cache standing still saves; with the calls setting the
    pace, nothing is counted while nobody asks anyway. The cost: an SPI change, four implementations, no index on
    `expire_time` on MariaDB/MySQL, and tests for every reason to count. Counting differences instead would drift, as a
    write does not tell whether it replaced a value, a tombstone or nothing.
  - **A claim is not a count:** the row written back before a count resets the row's age but keeps the count's own
    age, so a reader of a fresh row takes its count only where the count's own age is under the interval too; else
    (a claim, `[-1, 0]` while none is known, or an old count written back by a count that may yet fail) it is counted
    elsewhere, nothing is learned, and the next call reads again. A count that fails leaves the row claimed, which keeps
    the others from counting for an interval, after which one counts again: a count that keeps failing (a cache too
    large for the timeout) is tried once an interval. A count is tried once (`InternalStoreGuard#readOnce`: one
    outlasting the timeout outlasts it again at once).
  - **After an `invalidateAll`, 0 at once:** on the invalidating instance when it returns, on the others when they hear
    of it (the pass that tells the kind of the control row), then counted at the first refresh after the interval,
    which finds the row from before the cut-off. An `invalidateAll` counts nothing itself (the user's question whether
    its instance must count at once: it need not). A refresh or count in flight meanwhile is discarded, as the epoch
    moved (a count may hold values the cut-off hid). **Not 0 after a backdated cut-off** (found 2026-11-29 when asked
    whether a running cache drops to 0 without an `invalidateAll`): `invalidateAllBeforeMark` and
    `invalidateAllOlderThan` keep the values written since and the cache hot, so the old count (too high by the values
    hidden, near the truth) is answered until the next count; only a full `invalidateAll` answers 0.
- **Compared:** the others split in two camps (from memory, 2026-11-29). Data APIs wait and throw: Redisson's
  `RMap.size()`, Hazelcast's `IMap.size()`, Infinispan's `size()` (documented as expensive) ask the server on every
  call. Metrics read memory or report nothing: Caffeine's `estimatedSize()`, Micrometer's Hazelcast binder (the local
  member's owned entries), its JCache binder and Spring's Redis cache metrics (no size). Exporters that query on every
  scrape cache an expensive result in the background. A store-wide size that never waits is ours alone; it follows the
  metrics camp's pattern. Beyond caches (looked at 2026-11-30, partly from memory): a counter kept on every write
  answers at once (Redis `DBSIZE`, MongoDB's `estimatedDocumentCount` from metadata), which a portable store cannot keep
  (one row written by every write, and blind to expiry); a cached count recomputed on the caller's thread when stale
  makes the first caller wait (Dropwizard's `CachedGauge`, Infinispan's cluster stats with `staleStatsThreshold`); a
  count kept up to date in the background is unknown until the first (PostgreSQL's `reltuples`, -1 since 14 to tell
  never counted from empty; Elasticsearch's cluster info, refreshed every 30 s), as ours, which the calls refresh in the
  background instead of a timer; async APIs let the caller decide whether to wait (Redisson's `sizeAsync`, Kafka's admin
  futures). Systems serving both metrics and one-shot callers offer two calls (`estimatedDocumentCount` and
  `countDocuments`, `reltuples` and `count(*)`), as we do.
- **The gauge:** `cache.store.size` in `DistributedCaffeineMetrics` reads `estimatedSize()` on every scrape, from
  memory, so a scrape never waits for the store; bound with or without `recordStats()` (a size, as Caffeine's
  `cache.size`), which refreshes the count for the next scrape; NaN at its first scrape, while the last refresh failed,
  and once the cache is closed.
- **The pattern beyond the count** (weighed 2026-11-28, the user's question): sharing work through a reserved row fits
  work whose every run is expensive (O(n)), whose result is the same whoever does it, and which may be late or skipped
  harmlessly (an interval late, or the earlier result kept). The count has all three. Maintenance has none: its runs are
  cheap when nothing is due (indexed ranges by write time, N small queries an interval rather than N scans), and its
  work is shared already (each row expired or deleted once, `SKIP LOCKED`, conditional writes); its result depends on
  who runs it, since the store bounds can be set per instance at runtime (during a rollout the strictest wins today; one
  coordinating instance would make the bound flap); and a backlog (after an `invalidateAll`, a lowered size) is worked
  off by every instance in paced batches, by one alone if coordinated, delayed an interval by one that dies mid-run. The
  heartbeat fails the second: each instance proves its own subscription by its own beat's version arriving, which
  another's beat does not prove as exactly, and one write per instance and interval is cheap for a check correctness
  rests on. Revalidation after a gap and the start's checks concern each instance's own state. So the count only, for
  now; maintenance becomes a candidate only if its idle runs are measured as a cost with very many instances, and the
  per-instance bounds would need an answer first.
- **Tests:** the store contract (`contract7_countValues_...`, `contract6_countValues_...`) on every store;
  `InternalCoreTest` on every store (the count of every instance's values, the hidden ones not; the lazy start; the
  shared count read by another instance without a count of its own; the rhythm; a failing count, a failing read; 0
  after an `invalidateAll`, the last count after a backdated one; an unreadable and a very old row; a closed cache); the
  property test compares the store's count with a read of every key at each check (exact but in the expiring variant);
  `DistributedCaffeineMetricsTest` (the shared count, NaN once closed).

**The distributed API aligned with Caffeine's** (decided and built 2026-11-17, after the refill was committed):
`cache.distributedStats()` next to Caffeine's `cache.stats()` (moved from `distributedPolicy().stats()`);
`distributedPolicy()` as Caffeine's `policy()`, a direct query of the instance next to views per concern:
`synchronizationState()` (was `getSynchronizationState()`) and `store()`, a view `DistributedPolicy.Store` with
`get`/`getAll` (were `getFromStore`/`getAllFromStore`), `maximumAge()`/`maximumSize()` (`Optional` views, were
`storeMaximumAge()`/`storeMaximumSize()`), `mark()`, `invalidateAllBeforeMark(mark)`, `invalidateAllOlderThan(d)`.
The synchronization state is no stat: always available (not only with `recordStats()`), a condition, not a counter.
`spi.Store` keeps its name (adapter authors never meet the view). No deprecated delegates: an old-to-new table in
the release notes. Considered: `store()` on the cache instead of the policy (the state would be misfiled), views only
(`synchronization().state()`: aligned with itself, not with Caffeine).
`distributedStats()` is on `DistributedCache` only: an asynchronous cache reaches it through `synchronous()`, as
Caffeine's `AsyncCache` reaches `stats()`. The nested types lost their prefix (`Store`, `MaximumAge`, `MaximumSize`,
`Mark`, as Caffeine's `Policy.Eviction`). Old to new: the release notes.

### Change listener (parked 2026-11-23, on demand)

*First designed 2026-11-20 (kinds with created-free semantics, a value future, a gap callback); reworked with the user
on 2026-11-23 to fewer concepts, each with one meaning; then parked the same day, the user's decision: the key it
should hand out is not in the messages, and no way to get it was clean (see "Parked: the key" at the end of this
section). What is below is the state reached, kept for the decision when a user asks.*

**What:** a listener of the changes every instance makes, on the builder, for an application to keep something of its
own in step with the cache: a derived local index or view, another cache layer (an HTTP cache, a CDN, a search index),
clients told of changes, metrics. It exposes the messages the instances exchange already, so it adds no store mechanism.
Caffeine's `removalListener` stays what it is: this instance's local copies leaving, for any cause. **Not for** an
audit or a replication log: it reports changes as the messages carry them, not every write (below), and says so.

**API (agreed 2026-11-23):**

```java
public interface DistributedChangeListener<K> {
    void onChange(DistributedChange<K> change);   // WRITTEN or REMOVED of one key
    void onResync(ResyncCause cause);             // what was derived from earlier changes may be stale
}

public interface DistributedChange<K> {
    enum Kind { WRITTEN, REMOVED }
    K key();          // never null
    Kind kind();
    long version();   // increasing per key: to order and to tell duplicates
}

public enum ResyncCause { EXPLICIT, PARTIAL, MISSED }
```

- **`onChange`:** a key's value was written or removed by an operation, on any instance, this one's included (through
  the same messages, after the store's echo, so one path and the store's order per key). A key is taken from this
  instance's copy, or read once from the row; a removal of a key that never existed changed nothing and is not
  reported.
- **`onResync(cause)`:** a point in time, not a duration: what the listener derived from changes reported before it may
  be stale; changes after it are reported as before. The cache itself needs nothing (its copies are brought up to date
  by the core); the listener drops or rebuilds what it derived, for instance by re-reading the keys it needs from the
  cache. Causes: `EXPLICIT` (`invalidateAll()` on any instance: every value written before it is gone), `PARTIAL`
  (`invalidateAllBeforeMark` or `invalidateAllOlderThan`: values written before a time are gone, which ones is
  unknown), `MISSED` (changes may not all have been reported: an interrupted feed, a failover, polls failing longer than
  their grace, the listener's own queue overflowing, a key that could not be resolved). Rare in normal operation:
  `invalidateAll` is explicit, and the rest happens around incidents, which the log and `distributedStats()` record for
  operators. Named after the listener's view, not the cache's values: "invalidated" was rejected, as for `MISSED` and
  `PARTIAL` the cache's values stay valid and served; "resync" as in Kubernetes informers and replication.
  `ResyncCause` mirrors Caffeine's `RemovalCause`, so a listener can branch on it or log it, and a cause added later
  is an enum value, not a method.

**Why this shape (2026-11-23):** the 2026-11-20 design carried a caveat per feature (a `value()` future that could be
newer than the change, a nullable key, a hash for unknown keys, `onGap()` sounding as if incidents were frequent and
called for reactions). Weighed: a slim form (`onChanged(key)`, `onAllChanged()`; aligned, but no kinds, which a JCache
provider or a listener telling removals from writes would need) and the full one; the middle keeps the kinds that have
one reliable meaning and folds every uncertainty into `onResync`. Rejected on the way: `onAllRemoved` and `onAllChanged`
as two methods (a listener reacts to both the same way: drop what it derived), replaying the core's revalidation as
`onChange` after a gap (unneeded once the listener drops everything), and a default `onResync` doing nothing (a user who
never thought about it would keep stale derived state after an incident; it is abstract, one conscious line).

**Operations only, the housekeeping not reported (decided 2026-11-23):** the listener reports changes made by
operations on any instance; the store's own housekeeping, expiry (the maximum age, for all or per entry) and pruning to
the maximum size, is not a change of the data and is not reported. A pruned value is still correct, the store only no
longer keeps it (the instances keep their copies for the same reason); an expired value has passed the validity the
user configured for the cache, while whether the data is still valid is the source's, which a reload asks. One rule
instead of two exceptions. This instance's copies leaving for any reason, every expiry included at its exact moment,
are the `removalListener`'s, so the two listeners split cleanly: time and memory there, operations on the shared data
here. Changes made directly in the store are not reported either, as the instances do not see them.

- **Why (2026-11-23):** an `EXPIRED` kind, first designed, collided with the removal listener's `RemovalCause.EXPIRED`:
  the same word for a held key's expiry, reported twice at different moments (the copy at the expiry time, the store's
  maintenance up to an interval later), while a purely local expiry came once. Documenting the difference left it
  confusing; it also needed the store-only mode as a special case (the core keeping copies past their store expiry).
  Announcing pruning was weighed and rejected for its cost: pruning in place (a state `EVICTED`) would cost every cache
  with a maximum size about expiry's price per pruned row (PostgreSQL 18 per million rows: about 7–9 s against 2 s,
  batches of 10,000 instead of 100,000, a message per pruned row to every instance).
- **Aligned, and where it falls short:** the contract is now uniform (operations, never housekeeping) and the
  listeners do not overlap in meaning; the one overlap left is natural (a write or removal of a key held here changes
  the data and replaces or drops the copy). It serves well what mirrors the *data*: other cache layers purged on a
  write or removal (an HTTP cache, a CDN, a search index entry), clients told of changes, an index derived lazily from
  cache reads (a read after expiry returns nothing, so it corrects itself), metrics of writes and removals. It falls
  short for what must mirror the *cache's contents* exactly: an eagerly derived view of which keys the store holds
  (expired and pruned keys stay in it until the listener applies the same rule itself: the fixed age or the per-entry
  function, which it knows; pruning it cannot predict), a count of live entries, a downstream copy without its own
  expiry (it needs the same age configured). Those users apply the expiry rule themselves, avoid `withMaximumSize`, or
  re-read the cache. Should a use need the housekeeping reported, an `EXPIRED` kind can be added later without
  breaking anyone (an enum value; reported when maintenance runs, with the caveats above), and pruning only with
  pruning in place.

**Properties the meaning absorbs** (no caveat of their own): at least once (duplicates told by the version); coalesced
per key on polled stores (MariaDB, MySQL: one report for several writes between polls); no order across keys; no
created or updated, no old value, no origin instance (not reliably knowable for a `put`, which reads nothing, nor on a
polled store, where a creation and an update between two polls arrive as one write); a change reported shortly before a failover undoes it
(PostgreSQL with an asynchronous standby, Redis), followed by `onResync(MISSED)`.

**The distribution mode (decided 2026-11-23):** `INVALIDATE` and `UPDATE` send the same messages (they carry no
values in either), so the listener reports the same changes in both; `NONE` sends none, so a build with a listener and
`NONE` is refused. The mode decides only what a listener finds when it reacts by reading the cache, the natural reaction
as a change carries no value: with `INVALIDATE` the copy here is dropped already, so `cache.get(key)` reads the store
(a round trip); with `UPDATE` the core has read the new rows of held keys in the same pass (`populate`) and installed
them, so the read is a local hit. `UPDATE` makes a listener's reactions cheap for the keys this instance holds.

**Reading in `onChange` sees the change (decided 2026-11-23):** when `onChange` is called, this instance's cache
reflects the change or a later one: each change is handed to the listener after the core has applied it (the copy
dropped, or replaced and populated). A change of a key with an operation in flight here (a `put` or a load, the key
reserved), whose copy the core decides when the operation releases it, waits in the listener's queue for that release,
so the guarantee has no exception.

**The store-only mode:** nothing special: the listener reports operations, and the mode only changes what the
core does with expiry, which the listener does not report.

**Delivery:** what the cache's delivery processes (`InternalDelivery`, serially on the store executor) is handed to a
queue of the listener's own, drained one change at a time on Caffeine's executor (which runs the removal listener too),
so that a slow listener holds up neither the cache nor other caches. Bounded as the core's own delivery is
(`InternalDelivery.MAXIMUM_PENDING`, 100,000): unbounded would risk the JVM, blocking would leave the cache's copies
stale behind a slow listener, so overflow drops what is pending and calls `onResync(MISSED)`. A key not held here waits
for its row read in that queue, keeping the order. A listener's exception is logged at most once a minute per cache
and the next change delivered; it changes nothing in the cache. (`DistributionMode.NONE`: see above.)

**Extension path, should a JCache provider ever be built** (on demand): its own operations' events come from the
`compute` deciding each operation, other instances' from `onChange`; created vs. updated and old values stay partial
there.

**Tests:** two instances on every store (writes, removals, expiry and pruning not reported, every form of
`invalidateAll` with its cause, a gap,
a slow listener overflowing, a failing listener, a key not held, a key whose row is gone); the property test with a
listener-driven derived view that converges on the store's after each phase.

**Parked: the key (2026-11-23).** The messages identify a key by its hash and version, never the key: that keeps them
small and the stores simple (the core matches messages to its copies by hash, `InternalKey`). A listener handing out
keys has three sources only: this instance (a copy, or a key it saw), the message, or the row in the store. Each way
weighed left something not right:
- **Keys by reading the row** (one batched read per delivery batch for keys not held here): the reads grow with writes
  times instances (10 instances, 1,000 writes per second: about 10,000 row reads per second only for keys), so the
  listener would become the store's largest client.
- **Keys in the messages** (an optional serialized key in `spi.Change`): an SPI change for every adapter; every message
  grows, for every instance and also for caches without a listener; PostgreSQL's payload is limited to 8,000 bytes
  (larger keys falling back to a read); MongoDB's change stream carries the key for inserts but not reliably for
  updates (unset if unchanged), so `fullDocument: updateLookup` (a server-side read per event) or post-images (MongoDB
  6, the floor being 4.4), unchecked. Bounded by a size cap (keys up to about 256 bytes, larger read) and enabled only
  on caches built with a listener (a setting every instance shares, as the maximum age), it is workable but a pile of
  conditions.
- **Hashes only** (`onChange(hash, kind, version)`, `distributedPolicy().hashOf(key)` for the application to relate its
  keys): no read, no SPI change, every change reported; matches the core's own model. Unusual for users (they hash
  their own keys), and it cannot say which key changed where the application does not know it beforehand.
- **Keys of the keys this instance has seen** (a bounded memory of hash to key, kept past the copies): no read, but not
  every change, and fuzzy at the memory's bound; with a nullable `keyOf(hash)` beside hashes, the null the design had
  removed comes back.

**When it is asked for:** the use decides. Subscriptions to known keys, state derived about keys the application knows,
downstream entries it created, metrics: hashes suffice (the cleanest variant). Reporting arbitrary changed keys (a
feed of every change to clients that do not subscribe by key): keys in the messages, with the cap and the shared
setting. The rest of this section (operations only, `onResync` and its causes, delivery, the distribution mode) holds
for either.
### Async variants

`AsyncCache` and `AsyncLoadingCache` are supported from the start, because they shape decisions that would
be expensive to change later.

- **The core is built async-first:** every load, store read and conditional write is internally "submit and
  complete" on the configurable executor. The synchronous caches use the same paths and wait for the result, so
  ordering, versions and the store guard exist once, not twice.
- **The SPI stays blocking.** JDBC is blocking anyway, and a blocking SPI keeps adapters simple; the core runs SPI
  calls on the executor (with virtual threads on 21+ if the user passes such an executor). A reactive SPI is not
  planned.
- **L1 holds futures** (as Caffeine's `AsyncCache` does; for every variant, see "Shared loads"). An incomplete future
  counts as a load in flight: messages for its key set the minimum version the load must reach (ordering rule 4); a
  load result below it is discarded. Messages for a key whose future has completed apply as for any held value.
- **Failed futures are not cached** (Caffeine's behaviour) and write nothing to L2.
- **Loaders and mapping functions in their async forms** (`AsyncCacheLoader`, `BiFunction<K, Executor,
  CompletableFuture<V>>`) feed the same read-through and conditional-write path.
- **`invalidateAll`'s epoch increment** also covers incomplete futures: a future started before it completes with
  an older epoch and is checked against the store on its next read.
- **The future-valued `asMap()` of an async cache** follows the same semantics as the synchronous one (below);
  see the `AsyncCache` paragraph under "Reading and writing methods" for how it maps onto futures.

Built (2026-10-21): the core's paths are the synchronous ones, and the asynchronous caches run them on the store
executor; one code path either way, as intended, with the direction reversed ("synchronous paths, run
asynchronously" rather than "async-first, synchronous waits"):

- **Hits stay non-blocking:** a trusted completed value or a load in flight is answered with L1's future at once;
  only a miss (load on the store executor) or an untrusted value (checked there) involves the store executor.
- **The user's code runs on Caffeine's executor,** as in Caffeine: `AsyncCacheLoader` methods get it, a
  `CacheLoader`'s async methods run the synchronous ones there, and `get(key, Function)` / `getAll(keys, Function)`
  run the function there; the store executor waits for the result. Recursion across threads is not detected (as in
  Caffeine).
- **`AsyncCache.getIfPresent` never returns `null`** (documented deviation): a miss in L1 is read through L2, so
  absence is known only when the future completes, with `null`. Caffeine's contract already lets a returned future
  complete with `null` (a load in flight that finds nothing), and Spring's `Cache.retrieve` treats such a future as
  a miss.
- **`getAll`** is answered at once if every key is held, completed and trusted; otherwise the synchronous bulk path
  runs on the store executor.
- **`put(key, future)`** holds the future at once; it is in flight until it completes, so ordering rule 4 covers it
  without the write registry.

**Cost of the direction, measured** (`AsyncLoadThreadsExperimentTest`, JDK 25, a burst of N concurrent misses on
distinct keys, the loader completing after 100 ms without holding a thread, every store call blocking for 1 ms; two
runs each, both shown where they differ):

| N      | as built, platform pool: all done / peak threads | as built, virtual threads | non-blocking load, platform pool |
|--------|--------------------------------------------------|---------------------------|----------------------------------|
| 100    | 107 ms / 102–103                                 | 108–109 ms / 1            | 111 ms / 48–72                   |
| 1,000  | 167–172 ms / 1,002–1,003                         | 117–124 ms / 1            | 121–126 ms / 110–157             |
| 5,000  | 777–781 ms / 1,651–1,652                         | 158–194 ms / 1–2          | 156–157 ms / 226–257             |
| 10,000 | 1,369–1,462 ms / 1,750–1,865                     | 179–187 ms / 1            | 196–207 ms / 273–327             |

- **With platform threads the cost is real:** one store-executor thread waits per async miss in flight, so a burst
  of 1,000 holds about 1,000 threads, and from 5,000 on, creating them dominates (5–7 times slower than either
  alternative).
- **Virtual threads remove it completely** (as fast as the non-blocking load, no platform threads), on Java 21 or
  later.
- **A non-blocking load** (store read on the pool, the loader's future, the write on the pool) also removes it, on
  Java 17 with platform threads; what remains are the threads for the blocking store calls themselves.
- Hits and the synchronous caches are not affected either way.
- **Decided (2026-10-21): the non-blocking load is built (Java 17); virtual threads as a default stay under
  "Open work".**

**Built: one load implementation, chained steps.** `load` and `loadAll` are chains of store steps around the user's
future: the store read, then the source, then the conditional write (and its retries). The steps run on a step
executor: `INLINE` (`Runnable::run`, the current thread) for the synchronous caches, the store executor for the
asynchronous ones. The synchronous loaders are wrapped as already completed futures, so a synchronous cache runs
the whole chain in the caller's thread as before (recursion detection included); an asynchronous cache waits for
the user's future without a thread, the same for `getAll` (bulk and per key), the mapping-function variants, the
loads Caffeine runs itself and `asyncReload`. The synchronous view of an asynchronous cache (`synchronous()`) still
waits in the caller's thread. The ordering-critical logic (conditional writes, conflicts, retries, extras, absences)
exists once; only the retry skeleton is written as a chain.

Measured again with it (same experiment, two runs):

| N      | before: all done / peak threads | non-blocking load, as built | modelled non-blocking load |
|--------|---------------------------------|-----------------------------|----------------------------|
| 1,000  | 167–172 ms / 1,002–1,003        | 117–131 ms / 146–238        | 129–130 ms / 178–236       |
| 5,000  | 777–781 ms / 1,651–1,652        | 157–160 ms / 365–451        | 155–158 ms / 215–232       |
| 10,000 | 1,369–1,462 ms / 1,750–1,865    | 229–242 ms / 703–834        | 195–206 ms / 267–328       |

The remaining threads serve the blocking store calls (the SPI stays blocking); the core's own message processing
runs on the same executor. Tests assert that pending loader futures hold no store-executor thread (single, bulk,
reload); a mutant waiting for the future instead fails them.

**A pending `AsyncCache.put` kept against messages** (built 2026-11-17: the held future is a `PendingPut`, which a
message leaves in L1; `InternalAsyncTest.a_message_while_a_put_is_pending_leaves_the_put_held`, mutation- checked)
(found 2026-11-16, `InternalAsyncTest` flaking under load on GitHub). `putAsync` holds its future in L1 at once but
reserves the key only when the store work starts, on the store executor; a message arriving in between finds a future in
flight without a reservation and drops it, like a load's (see reservations, build plan step 4). The written value is
then not held here, though nothing stale is served (the next read loads it). Seen with the instance's own echo of an
earlier write, delivered late. Unlike a load's, a put's future needs no drop: its write applies above whatever version
is stored, so a message arriving before its store work starts announces an older write (one arriving after meets the
reservation, as now). Options: reserve in `putAsync` before the future enters L1 (a reservation for a future that may
never complete must then end with it), or mark put futures for `apply` to leave alone. Costs a missed cache entry per
race, so not urgent; the test waits for its own echoes instead.

### Serialization: part of the cache configuration

The serializer describes the user's types, not the store, so it is configured per cache (one for keys, one for
values), not on the adapter. Caches sharing a table or collection each bring their own.

Shipped serializers: `ForySerializer`, `JavaObjectSerializer`,
`JacksonSerializer`, and the interfaces `ByteArraySerializer`, `StringSerializer`, `JsonSerializer` for custom
ones.

**Defaults: a cache runs with no serializer configured.**

- **Keys and values default to `ForySerializer` without required class registration**, stored as `BINARY`. It
  handles every type, the built-in ones included (compactly and fast), as today.
- **No type-dependent default:** the format is fixed per cache, and `K` and `V` are erased at runtime, so a built-in
  `TEXT` default would need either declared types or a type marker per value (which destroys the readability that
  is `TEXT`'s point). Declared types (`newBuilder(adapter, String.class, Value.class)`) were rejected: they lengthen
  the most common call, and generic value types (`List<Order>`) cannot be expressed as a `Class` cleanly.
- **Readable or native storage is a one-line choice** for keys and values, with simple serializers shipped for
  `String`, `Long`, `Integer` and `UUID` (`TEXT`) and `byte[]` (`BINARY`, unchanged), and Jackson (`JSON`) for other
  types, e.g. `.withKeySerializer(StringSerializer.ofString())`, `.withValueSerializer(new
  JacksonSerializer<>(Value.class))`.

**Hardening is optional and prominently documented** (this closes the JetCache proposal of a deserialization
filter; out of the box wins over secure by default, with the threat stated plainly):

- `ForySerializer` with class registration (only registered classes are deserialized);
  `JavaObjectSerializer` with an `ObjectInputFilter` allow list; `JacksonSerializer` is safe as long as polymorphic
  (default) typing stays off.
- The README states the threat: values come from a shared store, so with the default, whoever can write to the store
  can make every instance deserialize arbitrary classes. The store's access rights are part of the trust boundary;
  whoever cannot guarantee that registers classes. Fory logs its own warning when registration is not required.

**Built:** the serializer API carried over unchanged (`Serializer`, `ByteArraySerializer`, `StringSerializer`,
`JsonSerializer`, `ForySerializer`, `JacksonSerializer`, `JavaObjectSerializer`), plus
`StringSerializer.ofString()`, `ofLong()`, `ofInteger()`, `ofUUID()` and `ByteArraySerializer.ofByteArray()`,
`ForySerializer.allowing(...)`, and `JavaObjectSerializer.allowing(...)` / a constructor taking an `ObjectInputFilter` (the allow list also admits
`java.lang`, `java.util` and `java.time`, which the objects commonly contain; the known gadget chains need classes
outside the JDK). `withSerializers(serializers -> serializers.withKeySerializer(...).withValueSerializer(...))` in the
builder; the core's `InternalSerializer` derives the format and moves text as UTF-8.

**Unreadable rows** (a class changed after a deploy, a switched serializer, corrupt data) are a miss: the loader
runs and its result is written conditionally on that row's version (ordering rule 6), so the fresh value replaces
the unreadable row without separate repair logic. A population read of an unreadable row drops the held key;
`store().get` throws a clear exception, since the inspection API
reports what is there. Visible as a counter in the distribution stats and one rate-limited warning per cache naming
the class or format. Switching the serializer of an existing table works the same way: old rows are replaced one by
one as they are accessed.

The core serializes and deserializes, and only what it uses (held keys, misses). The adapter never sees
`K` or `V`; the core translates the serializer once into a **format**, passed when the cache's adapter creates its
store:

| Serializer                                                               | Format   | MongoDB    | PostgreSQL | Redis, Valkey, Dragonfly; plain JDBC |
|--------------------------------------------------------------------------|----------|------------|------------|--------------------------------------|
| `ByteArraySerializer` (Fory, Java object)                                | `BINARY` | `BinData`  | `bytea`    | bytes                                |
| `StringSerializer`, `JsonSerializer` with `storeAsNativeJson() == false` | `TEXT`   | string     | `text`     | UTF-8 bytes                          |
| `JsonSerializer` with `storeAsNativeJson() == true` (Jackson)            | `JSON`   | BSON value | `jsonb`    | UTF-8 bytes                          |

`storeAsNativeJson` was `storeAsBinaryJson` until 2026-11-01: named after MongoDB's BSON, it chose `jsonb` on
PostgreSQL as well and nothing on the stores without a JSON type of their own, so it was renamed after what it means on
every store, its Javadoc a table per store.

How often it happens, and three rules that keep it at the minimum:

| Operation                         | Serialize           | Deserialize                                          |
|-----------------------------------|---------------------|------------------------------------------------------|
| L1 hit                            | –                   | –                                                    |
| put                               | key and value, once | –                                                    |
| miss answered by L2               | –                   | value, once (not the key; the caller has it)         |
| population read by a holder       | –                   | value, once per holder, only if the version is newer |
| invalidation, expiry, any message | –                   | – (messages carry no values)                         |
| `putIfUnchanged` conflict         | –                   | value of the newer row, once                         |

1. **Keys are matched by hash and never deserialized.**
2. **Compare the version before deserializing.** `Row` holds bytes; the core deserializes only what it applies.
3. **Messages never carry values**, so receiving costs nothing; only holders that actually read deserialize.

Why the core serializes rather than the adapter (with plain objects and the serializer in the SPI):

- **Only the core knows what a row is needed for.** An adapter returning objects would deserialize every row it
  reads, including those the core then discards (version not newer, key not held), unless it returned lazy rows,
  in which case it only carries the serializer around for the core.
- **Listening sessions and cursors are shared between caches** (listener/watcher sharing, discriminator), each
  cache with its own adapter. With the core serializing, the shared layer handles bytes and a format tag per cache
  instead of a serializer per cache to pick for every row.
- **Serialization code exists once, not per adapter**: null handling, exceptions, and a stored value that can no
  longer be read after a deploy changed a class (handled once in the core, e.g. as a miss). Today's shared
  `SerializerAware` helper exists because both adapters need exactly that.
- **The adapter contract stays small**: bytes, strings and a format, no serializer interfaces.

The one real advantage of adapter-side serialization: the adapter knows the store's native form. With `JSON` on
MongoDB the serializer produces JSON text and the adapter parses it into BSON (as `convertJsonToBson` does today),
and the reverse on reads, so one extra parse per write and per read. PostgreSQL parses `jsonb` on the server, so no
client cost there. Accepted for now and measured while building; if it matters, a `JsonSerializer` may
optionally produce BSON directly (e.g. via Jackson's BSON support) and the SPI carries that tree for the format,
still without the adapter seeing a serializer.

Kept simple on purpose: the key is serialized on every put, although only an insert needs it, so the upsert stays
one statement.

### Settings: configured on the cache, handed to the store

*Decided 2026-10-23.*

What the cache needs from every store is configured once on the cache, not per adapter, and handed to the adapter
when it creates the store: `createStore(StoreSettings(keyFormat, valueFormat, operationTimeout))`. So far the
formats (from the serializers) and the operation timeout (`withStore(store -> store.withOperationTimeout(...))`, 10 s
by default since 2026-11-06, 30 s before: a hung store costs a caller up to the timeout until the store guard opens,
and a cache read slower than that is worse than the source; 10 s still rides out a typical failover and is twice the
longest maintenance batch measured; it was `withTimeout` on each adapter's builder before, then `withTimeout` on the store configurer). The
adapter applies the timeout to every operation and to its checks on creation, to the cache's own operations only, so
caches sharing a client or data source may have different ones: MongoDB as the client-side operation timeout of the
cache's database handle, unless the client sets its own (`timeoutMS`), PostgreSQL as the network timeout of each
borrowed connection, restored before it goes back, JDBC likewise (where the driver supports it) plus the query
timeout of each statement. The query timeout alone is no bound on a silent network: drivers enforce it by sending a
cancel, which such a network never delivers. The core relies on the bound where it polls (a write with an unknown
outcome has landed or never will twice the timeout later), so a store implementing `ChangeScan` must keep it. What only one kind of store has (a discriminator, a
listener connection factory, the schema reset) stays on its adapter. Timings internal to an adapter (MongoDB's
watcher answering within 10 s, the PostgreSQL listener's connect and probe timeouts) are not settings: the core's
heartbeat and supervision bound what they would otherwise have to.

## Lifecycle and failures

### Lifecycle: build, run, close

**Start: `build()` connects synchronously within a timeout.**

- Within a timeout (10 s by default, 30 s until 2026-11-06) `build()` checks the connection, the table's schema marker
  and the subscription, and returns a cache in `SYNCHRONIZED` state when all of it is in place.
- Configuration errors always throw: a missing driver, wrong credentials, a schema that does not match, no DDL
  rights without an existing table.
- An unreachable store returns a cache in `DEGRADED` that connects in the background, unless `withFailFast()`, with
  which it throws (see "Starting without the store", built 2026-11-12/13).
- A failed `build()` leaves nothing behind (sessions and threads released), so a retry starts clean.

**End: the distributed caches implement `AutoCloseable`.**

- `close()` unsubscribes, stops maintenance and releases the shared sessions and cursors (counted per user; the
  last one closes them). It is idempotent; loads in flight are discarded.
- After `close()` every operation throws `IllegalStateException`, including `asMap()` and its views: a closed cache
  that went on working locally would serve outdated values without any error.
- Except the reads that metrics use (decided 2026-11-28, with the Micrometer integration): `stats()`,
  `estimatedSize()`, `policy().isRecordingStats()` beside `synchronizationState()` and `distributedStats()`. A
  registry keeps a cache's meters after it is closed (Spring drops and closes caches on `resetCaches` and
  `removeCache` while Spring Boot's meters stay), and Micrometer's function counters pass a reader's exception on, so
  one closed cache would fail every scrape of the registry. They read local state only and serve no value. `policy()`
  itself answers, and each of its methods but `isRecordingStats()` checks.
- Frameworks close it themselves (Spring calls `close()` on `AutoCloseable` beans; tests use try-with-resources).

**No stop and restart.** Today's `stopSynchronization()` / `startSynchronization()` are dropped: a stopped cache
would get no invalidations and serve outdated values without any error, "close and build anew" does the same more
clearly, and it removes a state (`STOPPED`) and the class of errors behind the partial-activation freeze.

**JVM shutdown:**

- Background threads are daemon threads, so a forgotten `close()` never keeps the JVM alive.
- **No shutdown hook.** At process exit the operating system closes every socket, so MongoDB and PostgreSQL release
  the sessions at once; there is nothing to flush, since writes are synchronous; and on `kill -9` no hook runs
  anyway. A hook would cost more than it gains: hooks run concurrently, so one closing the user's `MongoClient` or
  `DataSource` first makes ours fail at every shutdown, and a registered hook keeps the cache and its classloader
  alive across redeploys until it is removed, which needs `close()` anyway.

**Ownership:** the user owns what they pass in (`MongoClient`, `DataSource`, executor)
and closes it; the library owns only what it opens (listening sessions, cursors, threads) and closes it with the
last cache using it.

### Starting without the store (the default; `withFailFast()` opts out)

*Decided 2026-11-12, built 2026-11-12 and 2026-11-13.*

**The case, seen in practice:** the store goes down; the running instances turn `DEGRADED` and serve through the
loader, as designed. But a health check that includes the store (or the cache's state) marks the pod unhealthy,
Kubernetes restarts it, and the new pod cannot `build()` and loops in `CrashLoopBackOff`. Pod by pod the application
goes down completely, although its loader's source is fine: the instances that would have ridden out the outage are
the ones killed. Restarts happen during an outage for other reasons too (an OOM kill, a node drained, a deploy, the
autoscaler). Retrying `build()` is no answer for users: the application holds the cache from its start (a bean, a
field), so it would need a wrapper switching from a fallback to the real cache.

**Two parts:**

1. **Documentation:** liveness must never depend on the store or on the cache's state; a store outage is what
   `DEGRADED` is for. Readiness may reflect the source the application needs. This prevents the restarts that the
   cache's own health causes, not the others.
2. **Starting without the store becomes the default; `withFailFast()` opts out** (decided 2026-11-12). The cascade
   hits exactly the users who do not know of an option, and starting lazily and healing on their own is what the
   database clients do (Spring's convention). `withFailFast()` keeps today's behaviour, for users who want a
   misconfiguration to stop the rollout.

**Scope: every adapter** (MongoDB, PostgreSQL, Redis, MariaDB, MySQL). Polled adapters need nothing more in the
core than fed ones: `InternalPollingStore` only delegates to the store and its `ChangeScan` (`changedWithin`), and it
already copes with failing polls (`Poller#isFailing`: degraded meanwhile; failed past the grace period, a loss and
then a gap). What the polled adapters add is tests.

**Behaviour:**

- `build()` throws whatever is told without the store or by a store that answered (configuration, a missing driver,
  credentials, a schema that does not match, missing rights). Only "the store was not reached" returns a cache in
  `DEGRADED`, the guard open from the start, and connects in the background.
- Until connected the cache behaves as in any outage ("States and recovery", `DEGRADED`, store down): misses go to
  the loader only and are held unconfirmed (`InternalCore.UNCONFIRMED`, single and bulk through `sourceOnly`),
  nothing is written to L2, writes are refused.
- Once connected, the checks of `Adapter#createStore` have run, the feed is subscribed (or polled), the guard
  closes, and the connect counts as a gap: the epoch moves on and the background pass checks what is held.
- A check that fails once the store answers (another layout, missing rights, a MongoDB standalone, a Redis cluster
  reached by a plain client) leaves the cache `DEGRADED` for good: logged at `ERROR` on every attempt, retried every
  5 minutes (rights can be granted while it runs). **The reason is not exposed** (decided 2026-11-12): no API
  beyond `DEGRADED`. Nothing automatic can act on it (a restart grants no rights and fixes no layout), so it is for
  humans, who read the log; a state per reason was rejected in "States and recovery" for the lack of such a use.
  Added later if a health indicator shows a real need; API taken away is harder.

**Design:**

1. **A switching stand-in store** (core-internal), used only when `build()` does not reach the store; a store that
   answers at `build()` is wired as today. The stand-in is always a `Store` and a `ChangeFeed`: the core sees only
   feeds anyway, since `InternalPollingStore` turns a scan into one. Until connected, every operation fails at once,
   retryable and with nothing sent (so never an unknown outcome), and its subscription reports a loss at once, so
   the existing resume supervision takes over (`superviseResume`, 250 ms doubling to 30 s). The order holds as
   today: `attemptResume` resumes first and announces the gap after, so the background pass reads after the
   subscription.
2. **The kind of change source is decided at connect, by the created store, as `DistributedCaffeine#core` decides
   today:** a `ChangeFeed` is delegated to directly; a `ChangeScan` without a feed is wrapped in
   `InternalPollingStore` first (its name, executor and environment as in `core`), then delegated to; a store
   implementing both gets its feed. Neither is a late configuration error (`DEGRADED` for good, `ERROR`). No SPI
   change: a declaration on `Adapter` (considered first) is not needed, and could not express a kind that depends on
   the server, which only connecting tells: a MongoDB standalone without change streams, or a PostgreSQL behind a
   pooler that cannot hold a `LISTEN` session, could be polled rather than refused, should a store ever choose by
   what it reached. The kind is decided once per cache, as today: `createStore` runs once, reconnects happen inside
   the store, and a server losing its feed later fails as any feed does (interruption, resume, `DEGRADED`).
   **One decision, in one place:** the rule moves out of `DistributedCaffeine#core` into an internal function taking
   the created store and the builder's settings and returning what the core subscribes to (the store's feed, or its
   scan wrapped in `InternalPollingStore`). The normal `build()` and the stand-in at connect both call it, so they
   cannot drift apart. A future choice of the user plugs in there: a flag forcing polling (`withPolling()`, say)
   would wrap a store's scan even where it has a feed, and refuse a store without a scan (thrown from `build()` with
   the store up, a late configuration error when started without it). An explicit flag rather than "a poll interval
   is set": the interval has a default and tunes the scan adapters, so setting it in a shared configuration must not
   switch a feed store to polling. Not built until a use case comes (no store is both feed and scan today). A
   message bus, once built ("What follows: pluggable message buses"), plugs in there too: a bus configured, else the
   store's feed, else its scan polled. The stand-in stays the store's alone; a bus not reached at start is a
   subscription lost, resumed by the existing supervision.
   What the stand-in covers for it:
   - **the prune grace**, final in the core today and depending on polling (`DistributedCaffeine#pruneGrace`),
     becomes adjustable and is set at connect; nothing is pruned before, as maintenance fails until then;
   - **the poller's status**: `InternalCore#feedUp` asks `subscription instanceof InternalPollingStore.Poller`
     whether the latest poll failed, so the stand-in's subscription passes that status through from the poller it
     wraps;
   - **the polled checks at connect**: the poll interval at most half the heartbeat interval, checked at `build()`
     today once the store is known to be polled.
3. **A connector of its own** in the background (on the store executor, timed by the `InternalEnvironment`, so the
   simulation reaches it): calls `Adapter#createStore` with backoff (250 ms doubling to 30 s, with jitter), installs
   the real store in the stand-in, closes the guard. Not the guard's probe: `createStore` waits up to the operation
   timeout per check and may run DDL, which must never block a user's read; the guard's probe is refused at once by
   the stand-in until then.
4. **"Not reached" defined for `createStore`:** a retryable `StoreException` from it means the store was not
   reached (refused, unknown host, timeout); anything else throws from `build()`. Adapters align on it, as the build
   checks are idempotent and a timeout is as good as a refusal there: Redis marks `TIMEOUT` not retryable today
   (`RedisStore#failure`), so a Redis behind a partition dropping packets would throw; the JDBC adapters classify by
   SQL state `08` plus elapsed time and `Connection#isValid`, to be checked for creation. A Redis replica (a failover
   in progress behind Sentinel) is retryable and so starts degraded, which is right.
5. **A bound on copies loaded without the store** (decided 2026-11-12). A pod that never connects sees no writes of
   other instances, so only the lifetime of its copies bounds their staleness. That lifetime: Caffeine's expiry if
   set, else the maximum age, also under `expireStoreOnlyAfterWrite(...)`. The maximum age is a local bound per se;
   the store-only mode relaxes it because messages keep the copies current, which does not hold for a copy no store
   confirmed. So copies at version `UNCONFIRMED` expire at the maximum age at the latest, in any outage, not only
   after a start without the store. With the store-only mode, L1 is built with Caffeine's fixed expiry today
   (`CaffeineConfigurer#applyExpiry`): it then needs `InternalExpiry` to cap only unconfirmed copies (to check).
   `withSchemaReset()` stays allowed (refusing it was planned first, but the core cannot see an adapter's setting,
   and need not): the reset acts only on a table or collection without the current marker (one of 0.x, or empty and
   unmarked, `PostgresSchema#requireResettable`, `MongoSchema#requireResettable`), so a deferred reset never meets
   one that current instances have used since; on one of 0.x it does what it would have done at `build()`. **A cache bounded neither way** (no maximum age, no
   Caffeine expiry: the builder's default) starts without the store like any other (decided 2026-11-12): its copies
   then live until the store is reached. Refusing it (proposed first) would make two defaults, the builder's own
   configuration landing on the exception, and would guard only the start: the risk, copies missing writes of
   other instances, needs a partial partition (in a full outage nobody writes), and a running instance cut off by
   one is in exactly that state today ("States and recovery", accepted until recovery). A start adds only a new way
   into it, a misconfiguration at deploy; no bound is the user's choice of copies that live for good. The repeated
   warning says so (step 6).
6. **Logs:** one `WARNING` at the start ("started without the store"), repeated every 5 minutes while not connected,
   so a misconfiguration does not hide; for a cache bounded neither way it says that copies live until the store
   is reached. Maintenance, heartbeat and resume do not each warn before the first connect;
   `INFO` once connected. The name in messages: the adapter's `toString()` is taken after `createStore` today
   because Redis names the product (Valkey, Kvrocks) only after asking the server, so a name without the product
   until connected.
7. **`withFailFast()` lives under `withStore(...)`** (decided 2026-11-12): `withStore(store -> store.withFailFast())`,
   next to `withOperationTimeout`, which bounds the first connect too. It is about how the cache treats its store at
   `build()`; on the builder itself it would sit among Caffeine's settings and read as one of them.
8. **The first attempt stays in `build()`, bounded by the operation timeout** (decided 2026-11-12). A store that
   answers is wired as today and configuration errors throw from `build()`. A refused connection or a name not
   resolving (a pod down, a service gone) fails within milliseconds; dropped packets (a partition, a firewall) take
   up to the operation timeout per check, per cache, one cache after another: five caches during a partition delay
   the start by 50 s or more, which a Kubernetes startup probe must allow for (documented). Rejected: a shorter
   timeout for the first attempt (another constant, and a slow but healthy store would start degraded), and no
   attempt in `build()` (configuration errors would no longer throw even with the store up, and the normal path
   would change). **Built 2026-11-13, at the user's request:** caches sharing a client reuse the first
   one's "not reached" instead of each waiting. An adapter names the client it shares (`Adapter#client()`, a default
   method returning `null`: an addition to the SPI, the user's choice over a public helper each adapter would wrap
   its `createStore` in), and the core applies the rule around every creation, at `build()` and at a connect
   (`InternalReachability`, on the `InternalEnvironment`'s clock): a creation that failed retryable after waiting at
   least a tenth of the operation timeout is remembered per client (a weak map, by the client's equality, identity
   for every driver's client); for one operation timeout after it, creations through the client fail at once as not
   reached. A creation that reaches the store, or that the store answers otherwise, forgets it; a fast failure (a
   refusal, an unknown host) is not remembered. The adapters name `MongoClient`, the `DataSource`, and the Redis
   library's client, which `RedisDriver#client` now carries, so that caches wrapping one client in drivers of their
   own are known. While the store is silent, one creation per client and operation timeout asks it; once it answers,
   the caches connect within about one operation timeout and their backoff. Tested: `InternalReachabilityTest` (on
   the simulated clock), and in `AdapterConformanceTest` four caches on one client built behind a silenced proxy (the
   first waits, the others start at once, all connect).
   That test found a race older than this work, in creating a new table or collection while caches start together
   (pods of a rollout, say): one read "no marker", then saw the table another had just committed, and refused it for
   good as a table without the marker. PostgreSQL creates table and marker in one transaction, so `PostgresSchema`
   reads the marker again once it sees the table. MongoDB's marker upsert creates the collection a step before the
   marker, so `MongoSchema#markerArrives` gives an empty collection without a marker up to a second for it (one with
   documents answers at once). MariaDB and MySQL create table, index and marker in one statement and recognised a
   concurrent creation already.
9. **`close()` during a connect** closes a store created after it and releases the claim; a failed connect leaves
   nothing behind, as a failed `build()` does.

**Where it is built** (2026-11-12, build step 2):

- `DistributedCaffeine#core`: a retryable `StoreException` from `createStore` (and not `withFailFast()`) builds the
  core on an `InternalPendingStore` with an `InternalCore.Connector`; `#distributing` is the one decision of feed or
  scan, for `build()` and for `#connect` (which closes a store it cannot use).
- `InternalPendingStore`: fails every call at once, not retryable (a retry would only wait) and never with an unknown
  outcome; its subscription subscribes the store's feed (or poller) on the first resume after the connect and passes
  the poller's status on (`InternalPollingStore.PollStatus`, which `InternalCore#feedUp` asks instead of the
  `Poller` class).
- `InternalCore`: the guard open from the start (`InternalStoreGuard#openWithoutStore`), the feed taken for lost
  by the core itself (the stand-in reporting `onLost` made `InternalDelivery` log a warning with a stack trace at
  every start); `#attemptConnect` with the resumes' backoff and jitter, `#notReached` warning every 5 minutes,
  `#failedCheck` at `ERROR` (with a stack trace only for what is neither a `StoreException` nor the core's own
  `IllegalStateException`) and again after 5 minutes; on success the prune grace set, the guard closed quietly
  (`InternalStoreGuard#connected`), the feed resumed at once (`#resumeNow`, also from an attempt that failed while the
  connect happened); resume failures not logged before the connect; the start warning names the unbounded case.
- `InternalExpiry#unconfirmedMaximumAge`, through `CaffeineConfigurer#caffeine(maximumAge, unconfirmedMaximumAge)`:
  with the maximum age for the store only, L1 now always runs on the library's expiry, so copies at version
  `UNCONFIRMED` expire at the maximum age (and follow it when set at runtime).
- `StoreConfigurer#withFailFast()`; `CaffeineConfigurer#hasExpiry()` for the unbounded case.
- `InternalStartWithoutStoreTest` (in-memory, feed and polled): the degraded start, the connect taking the store's
  value and distributing both ways under a partial partition, `withFailFast()`, a non-retryable failure still
  throwing, an unusable store found at the connect (`ERROR`, closed, `DEGRADED`), `close()` before the connect, the
  unbounded warning, and the cap on unconfirmed copies.

**Accepted:**

- **Two configuration checks come late when started without the store:** a distribution mode the created store
  cannot support (neither feed nor scan; none of the shipped adapters), and the poll interval at most half the
  heartbeat interval. Both depend on the kind of change source, known only at connect; both fail on every start with
  the store up, so they show in any environment where it is.
- **A misconfiguration looks like an outage.** A firewall or `NetworkPolicy` blocking the store, or a wrong host
  name, no longer stops the rollout: the pod runs `DEGRADED`, logged and visible in its state, its copies bounded by
  L1's lifetime (see design step 5). The price of the default; `withFailFast()` restores the stop.
- **A change of behaviour on upgrade:** `build()` no longer throws when the store is not reached. An application
  retrying `build()` itself, or relying on its exception to stop the start, gets a `DEGRADED` cache instead: in the
  release notes, with `withFailFast()` as the way back. The README's "Building connects to the store and checks it,
  so a misconfiguration fails at once" changes with it.
- **The recovery is a deferred cold start.** Every value loaded meanwhile has version `UNCONFIRMED` (0), which
  `InternalCore#stillStored` never matches, so the background pass drops all of L1 once connected and every key
  costs an L2 read again (a source load where the store lacks it). Pods restarted during an outage do this together
  when the store returns; the pass is rate-limited per instance, not across them.
- **Only caches that load gain:** puts and invalidations are refused until connected, so a cache filled by `put`,
  or startup code writing to it, gains nothing; and with the loader's source in the store's database, misses fail
  anyway.
- **The user's client must be creatable while the store is down.** MongoDB's `MongoClients.create` connects lazily;
  a `HikariDataSource` built from a `HikariConfig` fails at construction with the default
  `initializationFailTimeout` (Spring Boot's lazily started one does not); Redisson connects in `Redisson.create`.
  To verify per driver and document in each adapter's README.
- **It helps only where the application itself starts without the database.** Spring Boot, for instance, starts
  without MongoDB (the client connects lazily) and with plain JDBC on HikariCP (its pool starts on the first
  connection), but not with Flyway or Liquibase (migrations at startup) and usually not with JPA (Hibernate reads
  JDBC metadata at bootstrap unless the dialect is configured). A cache whose store is the database the application
  migrates or maps with JPA gains nothing from starting without it; it gains with MongoDB, plain JDBC, or a store
  separate from the application's main database. The README remark says so. `build()` today behaves like Flyway (a
  schema check at startup); the new default moves it to the clients' model (start, degrade per operation, heal on
  its own), Spring's convention.

**For later** (see "Open work"): a flag forcing polling and the message bus, plugging into the decision of design
step 2. Since 2026-11-24 the check after the connect holds what it read in `UPDATE` mode (see "Catching up after a
gap"); a scan next to a feed was measured and parked.

### Adapter ownership: one adapter per cache

- **An adapter describes where one cache lives in the store:** the user's client (`MongoClient`, or `DataSource`),
  database, table or collection, and discriminator. At `build()` it creates the cache's internal `Store` (the SPI,
  invisible to users).
- **What is shared is not the adapter but what is expensive underneath:** listening sessions and cursors, through
  the registry keyed by client identity and database ("Connection sharing"). A shared adapter object was
  rejected: a second lifecycle object (who closes it, what happens to caches still attached), sharing done twice
  (explicitly and through the registry), more API for no gain.
- **One adapter per cache is enforced**, as today by a global claim: an adapter object used for two caches is almost
  always a mistake (two caches, possibly with different types and serializers, on the same table and
  discriminator, corrupting each other's rows), so `build()` rejects it with a clear error. The claim is released on
  `close()` and on a failed `build()`, so the adapter can be reused afterwards.
- **Two caches on the same location with separate adapter objects stay allowed:** they behave like two instances,
  which is useful in tests and consistent with the model.
- **`DistributedPolicy.getAdapter()` is dropped:** it exposed `activate()`/`deactivate()`, the cause of the
  partial-activation freeze, and the adapter is now pure configuration that whoever needs it already has.

### States and recovery

Three states: `SYNCHRONIZED`, `DEGRADED`, `CLOSED`. What the cache does while degraded depends on which side fails;
both report `DEGRADED`, and the reason goes into the log (a state per reason would add API without a clear use).

|                | `SYNCHRONIZED`     | `DEGRADED`, store down                                                                                              | `DEGRADED`, subscription down     | `CLOSED` |
|----------------|--------------------|---------------------------------------------------------------------------------------------------------------------|-----------------------------------|----------|
| L1 hits        | served (confirmed) | served unconfirmed                                                                                                  | each access checks its copy first | throws   |
| Misses         | L1 → L2 → loader   | loader only, held in L1, not written to L2                                                                          | L2 → loader                       | throws   |
| Writes         | normal             | refused (`invalidate` drops the local copy, then throws); an atomic method writing nothing answers from a held copy | normal                            | throws   |
| Back to normal | –                  | guard closes, reconnect, revalidation                                                                               | reconnect, revalidation           | –        |

- **Store down** (the store guard is open; the subscription is usually down too): nobody can write, so held values
  rarely go stale; in a partial partition, where others still reach the store, they can, until recovery (accepted,
  as today). A miss goes to the loader at once, because the guard refuses store calls without waiting for timeouts;
  the result is held in L1 and confirmed or dropped by revalidation later. Writes are refused: a put kept only
  locally would be lost, and a lost invalidation would leave others serving the old value without any error. A held
  value awaiting its check still tries the store on every access: the guard refuses at once or lets it through as
  its probe, so the first access after the store is back checks it (found by a PostgreSQL failover that loses a
  confirmed write: otherwise the cache served the lost value until the next maintenance run).
- **Only the subscription down, the store answering:** every access checks the held copy against the store (its
  version and value, see below), because a copy confirmed now can go stale the next moment while no message can
  arrive. Writes work normally; the store announces them to the others.
- **`CLOSED`:** after `close()` every cache operation throws, except `distributedPolicy().synchronizationState()`, so
  health checks can query a closed cache without catching exceptions.

**Revalidation instead of clearing L1** (after a short interruption almost everything held is still correct):

- Each instance has an epoch counter; every `InternalValue` records the epoch at which it was last confirmed. A held
  value is trusted only if its epoch is current and the subscription is up.
- On a gap the counter is incremented, which makes everything held unconfirmed without touching an entry.
- An unconfirmed value is checked when read: the store returns the row, under the maximum-age filter. Same version
  and the same value (compared serialized, as the store holds it) → kept and confirmed; another value → the row read
  is held and answers the read (`InternalCore#confirmOrDrop`, `#replaceWithRead` for batches), as the read through the
  store that followed did, so a changed copy costs one round trip, not two (built 2026-11-24, see "Catching up after
  a gap" under Performance); too old or missing → a miss (L2, then the loader, as usual). The version alone does not
  tell: after a failover that lost a write, a store assigning versions can give a later write the lost one's version
  (found 2026-11-10, see dimension 4 of the in-memory store profiles). So the single read removes the copy before it
  holds the row (`readThrough`'s path, the key reserved before the read), and a batch replaces only by the version
  rule, a row at the copy's version holding other bytes dropping it.
- A background pass checks all held keys in batches (rows, e.g. 1,000 per query, rate-limited so it does
  not load a store that has just recovered) and drops what does not match (in `UPDATE` mode, replaces it by the row
  read, as the missed messages would have: see "Catching up after a gap"), so `asMap()`, iteration and
  `estimatedSize()` are clean again soon, not only once each key has been read. It covers what never goes through a
  read: views and iteration, sizes, quiet reads (`getIfPresentQuietly`, L1 only), the user's removal listener, and
  memory held by outdated entries. Before dropping, it compares the version again under `compute`, like every other
  path. Kept after reviewing it as possible over-engineering: without it, views would either show possibly outdated
  entries after a gap until read (a deviation visible only in rare, hard-to-understand moments) or hide unconfirmed
  entries (and look almost empty right after a gap); its cost arises only after gaps and reuses the read path's
  batched reads.
- **Order:** subscribe again first, then check. Every change after the check arrives as a message and is handled by
  the version comparison; checking first could miss a change in between.
- After a crash that lost acknowledged writes, the lost versions held by peers no longer match the store and are
  dropped.
- A MongoDB resume within the token's reach is no gap, so the epoch stays; while the cursor is down, the per-access
  check applies anyway, since messages are delayed.
- Costs: one `int` per `InternalValue`; a row read (its value transferred) on the first access per key after a gap,
  and on every access while the subscription is down; one query per 1,000 held keys per gap for the background
  pass (measured 2026-11-24: 2.4 to 3.7 s at 100,000 held keys of 1 KB, of which 1 s pacing).

**Store guard, as today (measured and tested):** opens after 3 consecutive failures; while open, store calls are
refused at once; after 1 s the next call is the probe; a successful call, or the maintenance worker's success,
closes it. It covers reads as well as writes.

### Write retries

A retry is safe when the outcome is known (certainly not committed) or does not matter (the write is conditional);
it is unsafe for an unconditional put whose outcome is unknown. (The PostgreSQL adapter once retried deadlocked or
aborted writes assuming every write is idempotent; with versions that assumption does not hold.)

**The core retries, the store classifies** (2026-10-23, step 2 of the SPI rework): a store tries once and reports a
failure as `StoreException` with two flags, `isOutcomeUnknown()` (a write may have been applied, wholly or in part)
and `isRetryable()` (another attempt may succeed soon). The core (`InternalStoreGuard`) tries a call up to 3 times
with jitter (20 ms base) while the failure is retryable and repeating it is safe by the table below; a write whose
outcome was unknown in any attempt stays unknown; anything else a store throws is a failure that is not retryable,
with a write's outcome unknown. One logical call counts once for the store guard and in the stats. So an adapter
contains no retry policy, and every adapter gets the same one. A store reports a batch that failed after part of it
was written as unknown (`StoreException.afterPartlyApplied()`), since repeating a partly written `put` could
overwrite a newer write of another instance.

**Two kinds of failure:**

- **Certainly not committed:** on PostgreSQL the server rejected the statement, which in autocommit rolls it back
  completely (deadlock `40P01`, serialization failure `40001`, lock not available `55P03`), or the connection could
  not be established (`08001`, `08004`), so nothing was sent. On MongoDB errors before sending and those the driver
  labels retryable.
- **Outcome unknown:** a timeout or broken connection after sending (on PostgreSQL the other `08...` errors during
  execution and socket timeouts); the write may have committed.

| Write                                                                                                         | Certainly not committed | Outcome unknown                                                                                                                                                                                                                                                                                                                                                        |
|---------------------------------------------------------------------------------------------------------------|-------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| conditional write of a load or a refresh                                                                      | retry                   | retry: if the first attempt landed, the retry sees a changed version, a conflict, and reads the row (the "newer" row is then its own, the value it loaded)                                                                                                                                                                                                             |
| conditional write of an atomic map method (`putIfAbsent`, `replace`, `remove(k, v)`, `compute`, `merge`, ...) | retry                   | retry (since 2026-11-04): a refusal after an attempt of unknown outcome is checked against the row. At the write's version with its content it is the write itself, applied; otherwise the call throws, the key dropped from L1, as for `put`. Deciding again on its own row would apply the remapping twice (`merge` adding twice, reproduced by `InternalRetryTest`) |
| `invalidate`                                                                                                  | retry                   | retry: at worst it removes a value written in between, which costs that key one load from the source but never leaves an outdated value                                                                                                                                                                                                                                |
| `put` (unconditional)                                                                                         | retry                   | **no retry:** if the first attempt landed and another instance wrote in between, the retry would overwrite their newer value with the older one. The key is dropped from L1 (ordering rule 5), and the call throws, since the caller cannot know whether the write happened                                                                                            |
| expiry, pruning, `invalidateAll`                                                                              | retry                   | retry: all are conditional (`state = VALUE`, ...) and idempotent, and maintenance runs again anyway                                                                                                                                                                                                                                                                    |

**MongoDB: the driver retries.** Single-document writes are retryable writes: the driver retries them and the server
deduplicates by the session's transaction number, so a retry never applies twice, which removes the unknown case
even for unconditional puts. With CSOT, every read iterates its cursor with the timeout per batch
(`TimeoutMode.ITERATION`), not for the whole read, which a large pruning would exceed. Without a client timeout,
every store operation gets the cache's (`withStore(store -> store.withOperationTimeout(...))`, 10 s by default), since the driver waits for good on a
silent network otherwise. Nothing that timed out is retried (it waited its whole time already: for a server, a
pooled connection, or the answer); a write that timed out has an unknown outcome, because the driver's timeout
does not tell waiting for a server from waiting for the answer. The README recommends CSOT
(`timeoutMS`), since without it the driver retries only
once, and that retry can still land inside a failover (a lesson, see the checklist). A CSOT timeout may strike
after sending, so it is an unknown outcome. Multi-document updates
(`invalidateAll`, expiry, pruning) are not retryable writes; the core repeats those, safely, since they are
conditional. The adapter classifies what the driver labels transient as retryable, a write broken after sending as
unknown, and a timeout as neither.

**PostgreSQL: classified by SQLState:** a rejected statement (`40P01`, `40001`, `55P03`) or a connection that could
not be obtained is retryable and certainly not applied; a connection lost during a statement is retryable with a
write's outcome unknown; a statement without an answer within the timeout, a pool that waited its whole timeout for a
connection, and every other error are not retryable. A missing table is not retryable either (see "The PostgreSQL
adapter": changing the table by hand is not supported).

**Closed 2026-11-04 (was the open point):** a conditional write whose outcome was unknown and that the core repeated
could not tell its own row from another writer's. For loads and refreshes that is harmless (deciding again returns the
value written); for the atomic map methods it applied the remapping twice, a wrong value in the store and every cache.
Fixed in `InternalCore#decide` (the guard tells it that an attempt of unknown outcome was repeated): a refused
repetition reads the row, and the row at the write's version with its content counts as the write itself (the check
`advance` makes); anything else throws, outcome unknown. So it throws only where the store applied a version of its
own (PostgreSQL, Redis; MongoDB mostly applies the proposal, and its driver's retryable writes absorb most lost
answers) or another write raced the lost answer. Rejected first, the small fix (never repeating these writes after an
unknown outcome): it threw also where the repetition would have applied cleanly. Accepted: two instances proposing
the same version and content (one pair in 1,024 within one millisecond and counter) read as one write there, one
remapping lost; it needs a lost answer and such a race together. Never throwing would need an id of the write in the
row, returned with a refusal (as DynamoDB returns the item on a failed condition): an SPI and schema change in every store, only if throwing on an unknown outcome turns out too strict.

### Operations

**Logging** (`System.Logger`, named after the package, derived from `DistributedCaffeine` or the adapter class;
settled 2026-11-06): every message of a cache begins with its name, its adapter's `toString()` (`MongoDB
orders.cache/default`: product, place, discriminator, never connection details); what is thrown is not logged, the
caller decides; what happens without a caller is logged once per incident, not per call, with the
recovery at INFO: the change feed lost and resumed, polling failing and succeeding again, listener callbacks
failing, the store not answering (the store guard opening; reads fall back to the source without a trace, so an
outage would go unnoticed otherwise) and answering again, and maintenance failing as many runs in a row as the guard
needs to count the store down, while the store otherwise answers (a batch always timing out, a missing right to
delete), and succeeding again. Plus one-off notices (a schema reset dropping a table, a missing index, an evicting
Redis, a clock far ahead).

**Threads** (all library threads daemon, named `distributed-caffeine-<role>`):

- One listening thread per shared session or cursor, not per cache (follows from connection sharing).
- One shared maintenance scheduler per JVM for all caches (expiry, pruning, background revalidation), instead of one
  thread per cache as today; it only triggers, the store calls run on the store executor.
- No delivery thread per cache: each cache's subscription processes its messages serially on the store executor
  (an ordered queue per cache), with the same ordering guarantees and fewer threads.

**Executors:**

- **Store executor** (blocking store I/O): configurable (e.g. virtual threads on 21+, see Java baseline); default a
  library-owned cached daemon pool whose idle threads end after 60 s, concurrency bounded by the callers and the
  user's connection pool. Not `ForkJoinPool.commonPool`, which blocking I/O would starve.
- **Caffeine's executor** (the user's loader, listeners, refresh) stays the user's choice as in Caffeine (default
  `commonPool`); the internal `AsyncCacheLoader` hands store calls to the store executor, so a user loader never
  waits behind store I/O.

**Logging:** `System.Logger` as today (no dependency, routed to SLF4J or Log4j by the usual bridges), one logger per
component (`...distributedcaffeine.core`, `....mongodb`, `....postgresql`) instead of one shared logger.

- `WARNING`: entering `DEGRADED` with the reason (store or subscription); retries exhausted; unreadable rows
  (rate-limited per cache).
- `INFO`: leaving `DEGRADED`; the summary of a revalidation (checked, kept, dropped); a resume after a reconnect.
- `DEBUG`: the configuration at `build()`.
- Never per operation; repeated warnings of one kind are rate-limited (e.g. once a minute, with a count). Tests do
  not count log lines (a lesson, see the checklist); they check states and stats.

**Stats:** `stats()` stays Caffeine's. `distributedStats()` returns a `DistributedStats` value (`plus` /
`minus`), gated by `recordStats()`, with counters re-derived for this model; no Micrometer binder (the value
can be polled and exported).

| Area               | Counters                                                                               |
|--------------------|----------------------------------------------------------------------------------------|
| L2 reads           | hits, misses, rejected by maximum age, read time                                       |
| Source             | loads (distinct from Caffeine's load count, which includes L2 hits), reloads           |
| Writes             | puts, conditional writes, conflicts, refused (store down), unknown outcome, write time |
| Messages           | received by kind, applied, ignored (version not newer), population reads               |
| Removals by others | invalidated, expired, replaced                                                         |
| Recovery           | gaps, reconnects, revalidated (checked, kept, dropped), store guard openings           |
| Data               | unreadable rows, negative hits                                                         |

Built (2026-10-21), 31 counters as named accessors on an immutable `DistributedStats` (`empty()`, saturating
`plus`, `minus` never below zero):

- **Store calls** are counted and timed in the store guard (`storeReadCount` / `totalStoreReadTime`,
  `storeWriteCount` / `totalStoreWriteTime`; each time with its own matching count, for window averages), plus
  `storeFailureCount`, `unknownOutcomeCount`, `refusedCount` (all calls refused while the guard is open, not only
  writes) and `guardOpenCount`. Maintenance calls the store directly and is not counted: which instance prunes is
  timer luck (the lesson of `prunedEntryCount`).
- **Per key:** `storeHitCount` / `storeMissCount` (loads and `getIfPresent`), `sourceLoadCount`,
  `sourceReloadCount`, `putCount`, `conditionalWriteCount`, `conflictCount`, `populationReadCount`,
  `revalidatedCount` = `revalidationKeptCount` + `revalidationDroppedCount`.
- **Messages:** received by kind (`written`, `invalidated`, `expired`, `cutoff`), and what they did to a
  held completed value: `replacedCount`, `invalidatedCount`, `expiredCount` (the "removals by others"), or
  `ignoredMessageCount` (not newer: echoes, duplicates, delayed messages). "Applied" is their sum, so it is not a
  counter of its own. A message for a key with a load in flight counts only by kind.
- **Not built:** "rejected by maximum age" (the store omits value rows older than the maximum age from reads, so
  they are indistinguishable from missing rows without an SPI change; they count as misses).

**Caffeine's `stats()` from the user's view,** two corrections found while building:

- `getIfPresent` and `getAllPresent` no longer read the store through Caffeine's loading `get` (which counted every
  miss as a miss plus a failed load): a key not held is read through the store directly and its value held under the
  write registry, so each key counts exactly one hit (found, locally or in the store) or one miss, never a load.
- L1 writes (commits of puts, held store values, population) use compare-and-swap on `putIfAbsent` / `replace` /
  `remove(k, v)`. Measured on Caffeine 3.3.1: on an `AsyncCache`'s map, `compute`, `computeIfPresent` and `merge`
  count a successful load; `put`, `putIfAbsent` and `replace(k, old, new)` count nothing. So every `put` showed up as a
  load.

**Messages for a key with a write in flight** (the write registry) are not applied to L1 directly: the version rule
is applied when the write commits. The writer's own echo, often faster than its commit to L1, then costs neither a
drop nor a population read (it did before, wasted but correct). Within a delivery batch, a key is read for
population once, however many messages it has.

**Timings** (only what affects the semantics is configurable; the rest stays internal and is re-measured with R2DBC
before the release, the heartbeat in particular):

| Timing                                         | Default                                                         | Configurable                                      |
|------------------------------------------------|-----------------------------------------------------------------|---------------------------------------------------|
| Maintenance interval (expiry, pruning)         | 1 min ±20 % jitter                                              | yes: part of the maximum-age bound                |
| Tombstone retention                            | 5 min                                                           | no                                                |
| `build()` timeout                              | 10 s                                                            | yes                                               |
| Store guard                                    | opens after 3 failures, probe after 1 s                         | no                                                |
| Feed heartbeat (reserved-key invalidate, core) | every 10 s ±20 % jitter                                         | yes: bounds how long a silent feed goes unnoticed |
| Resume after a loss (core)                     | at once, then from 250 ms, doubling, at most 30 s, ±20 % jitter | no                                                |
| MongoDB shared watcher `maxAwaitTime`          | 100 ms                                                          | no                                                |

**README for operations,** carried forward and updated: CSOT (`timeoutMS`) for MongoDB, socket timeouts, DNS TTL,
managed services, `writeConcernMajorityJournalDefault` (graded), R2DBC and poolers, the cost of `NOTIFY` per
listening session, the store as a trust boundary, and the DDL for migration tools.

### Delivery and cleanup details

- **Tombstone retention:** decided under Operations (5 minutes, fixed).
- **PostgreSQL delivery:** the notification carries hash and version, the receiver reads the row; if the row is
  already newer than the notification, the newer row is taken (consistent with rule 2).
- **`putAll`:** each key gets its own version, no atomicity across keys, as in Caffeine.
- **Cleanup on MongoDB:** the maintenance worker deletes tombstones and expired rows, as on PostgreSQL. A partial TTL
  index was considered and dropped: its filter would need "state is not `VALUE`", which partial indexes do not
  support as `$ne`, and the worker is needed anyway.
- **Pruning interval:** decided under Operations (1 minute ±20 %, configurable, since it is part of the age bound).

## Stores

### SPI: a write is the message

The stores derive messages from the write itself (change streams see only committed writes, `NOTIFY` is sent in the
writing transaction, a Redis script appends to its stream in the same step), so there is no separate publisher: an
adapter is a store whose writes announce themselves, plus a subscription. An adapter binds one kind of store
(connection, statements, conditional writes, sharing of listening connections, the discriminator).

**Capabilities, each optional beyond storage** (`spi`, authoritative over this summary):
- **`Store`:** storage only: reads, writes, maintenance. Every store has it.
- **`ChangeFeed`:** a store that announces its writes (MongoDB, PostgreSQL, Redis). Every distribution mode.
- **`ChangeScan`:** a store that can list what was written within a window (MariaDB, MySQL); the core polls it
  (`InternalPollingStore`, see "The polling feed"), so every distribution mode works there too.
- Neither: only `DistributionMode.NONE`; `build()` with another mode fails at once, naming the adapter.
- **`PrimitiveStore`:** a base class for a store offering only portable primitives (read rows, advance or replace one
  conditionally, delete, scan), which implements `Store` and `ChangeScan` on top of them (see "Two levels").

```java
interface Adapter<K, V> {                                    // typed for the builder only
    Store createStore(StoreSettings settings);               // checks connection, schema marker and shape; fails fast
    default @Nullable Object client() { return null; }       // caches sharing a client wait for an outage once
}
record StoreSettings(Format keyFormat, Format valueFormat, Duration operationTimeout) {}

interface Store extends AutoCloseable {                      // one per cache instance; non-generic, bytes and hashes
    Map<String, Row> read(Collection<String> hashes, Duration maxAge);           // value rows younger than maxAge
    VersionsResult readVersions(Collection<String> hashes, Duration maxAge);    // versions and ages, no values
    default Duration clockAllowance() { ... }                // how far the store's clock may step back or how coarse
    Instant time();                                          // the store's clock (marks)
    WriteResult write(Collection<Write> writes);             // per key: advance, ifVersion or ifMissing
    WriteResult writeControl(Write control, Instant before); // the control row of invalidateAll and the marks
    int expire(Duration maxAge, long version, int limit);    // maintenance, in batches, idempotent across instances
    int pruneToSize(long maxSize, Duration minAge, int limit);
    int pruneTombstones(Duration retention, int limit);
}
record Write(String hash, byte @Nullable [] key, byte @Nullable [] value, long version, long expected) {}
                                                     // a value or a tombstone; expected: ADVANCE, MISSING, a version
record WriteResult(Set<String> refused, Map<String, Long> assigned) {}  // refused keys; versions a store assigned
record Row(String hash, byte[] key, byte @Nullable [] value, State state, long version, Duration age) {}
record VersionsResult(Map<String, Long> versions, Map<String, Duration> ages) {}

interface ChangeFeed { ChangeSubscription subscribe(ChangeListener listener); }
interface ChangeScan { List<Change> changedWithin(Duration within); }
interface ChangeListener { void onChanges(List<Change> changes); void onGap(); void onLost(Throwable cause); }
interface ChangeSubscription extends AutoCloseable { void resume(); }
record Change(Change.Kind kind, String hash, long version) {}     // WRITTEN, INVALIDATED, EXPIRED
class StoreException extends RuntimeException { boolean isOutcomeUnknown(); boolean isRetryable(); }
```

- **Writes:** an *advancing* write (a put, a tombstone, expiry, the control row) applies only above the stored version
  or where no row exists; a write decided on a read applies only if the row still has the version read, or is still
  missing, at a version above it. A store applies the version the core proposed, or assigns one itself (above the
  stored one) and reports it in `assigned`; refused keys are listed. See "Versions applied as well as each store can".
- **Reserved rows:** hashes starting with `#` are the core's (the control row, `Store.CONTROL_HASH`, and the
  heartbeat's row); a store reads and writes them like any other, and maintenance never touches them.
- **Batch methods only:** a single key is a collection of one; keys of a batch are independent (a result per key).
- **Maintenance runs on every instance, idempotently,** no leader election; in batches of `limit` rows, paced by the
  core (build plan, step 6d, "Maintenance in paced batches").
- **No `start`/`stop`:** subscribing starts, `close()` ends; the synchronization state follows.
- **`client()`** (an SPI default method, 2026-11-13): caches whose adapters share a client do not each wait for a store
  that does not answer (`InternalReachability`).

**The contracts,** written out on the interfaces (authoritative) and checked by the tests named after each point
(`contractN_...`):

| Store | Point                                                                                                                                                                                          | Tests                                                    |
|-------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------|
| 1     | Versions: a row's version only grows; a write applies at the proposed version (only above the stored one) or at one the store assigns and reports; a deleted row no longer defends its version | `StoreContractTest.contract1_*`                          |
| 2     | Clock: ages from the store's clock, set by every write; one read measures every age at the same instant, a negative age reported as it is; `time()` reads the same clock                       | `contract2_*`                                            |
| 3     | Visibility and durability: a read on any instance reflects every write confirmed before it began; a confirmed write is lost only in an event every subscription sees as a loss or gap          | `contract3_*` (durability per adapter)                   |
| 4     | Atomic conditional writes: of concurrent writes conditioned on one version, or on the key missing, one wins                                                                                    | `contract4_*`                                            |
| 5     | Idempotent maintenance on several instances at once                                                                                                                                            | `contract5_*`                                            |
| 6     | Keys and values byte for byte, in the formats of `StoreSettings`; only the store's own cache, also in a shared table or collection                                                             | `contract6_*`                                            |
| 7     | Every method as documented, for every state of a row                                                                                                                                           | `contract7_*`                                            |
| 8     | Failures only as classified `StoreException` (applied or not, retryable or not), a write applied in part reported unknown, no retries in the store                                             | each adapter's own, and `InternalRetryTest` for the core |
| 9     | The `StoreSettings` applied: no operation waits longer than the timeout                                                                                                                        | each adapter's silent-connection tests                   |

| ChangeFeed | Point                                                                                                                                                   | Tests                                |
|------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------|
| 1          | Exactly the committed writes: never before the commit, never a rolled-back or refused write; deletes announce nothing                                   | `ChangeFeedContractTest.contract1_*` |
| 2          | The version the write got, as returned to the writer                                                                                                    | `contract2_*`                        |
| 3          | Per key at least the latest write since the last delivery, none older after a newer one; duplicates and reordering across keys allowed; otherwise a gap | `contract3_*`                        |
| 4          | Every write committed after `subscribe` returned, nothing after closing                                                                                 | `contract4_*`                        |
| 5          | A loss reported (`onLost`), restored only by `resume()`, from then on (the core counts every resume as a gap)                                           | `contract5_*`                        |
| 6          | A read after a delivered change reflects the announced write                                                                                            | `contract6_*`                        |
| 7          | Only the own cache's writes, also in a shared table or collection                                                                                       | `contract7_*`                        |

| ChangeScan | Point                                                                                                             | Tests                                |
|------------|-------------------------------------------------------------------------------------------------------------------|--------------------------------------|
| 1          | Every row written within the window, by the store's clock, with its latest version and kind; earlier ones allowed | `ChangeScanContractTest.contract1_*` |
| 2          | The control row in every scan, whatever its write time                                                            | `contract2_*`                        |
| 3          | Deletes report nothing                                                                                            | `contract3_*`                        |
| 4          | Only the own cache's rows                                                                                         | `contract4_*`                        |

Every store runs the store contract, every store with a feed the feed contract, every scanning store the scan contract;
the fixtures open a second cache in the same table or collection (another discriminator) for the "own cache" points.
Store point 3 and feed point 6 are what MongoDB needs causally consistent sessions for; feed point 7 is what a shared
change stream or listening session must filter for.

**The reference store** (`src/test/java/.../testing`, `InMemoryDatabase`): an in-memory database shared by several
stores as several instances share one store, with an injectable clock, controllable faults (write failures before or
after the commit, the store down, gaps, paused, delayed, duplicated and reordered delivery) and profiles acting as each
kind of real store (see "In-memory store profiles"). It runs every contract, also as a storage-only wrapper
(`StorageOnlyStore`) and as a scan-only one (`ScanOnlyStore`).

| Core                                                                     | Adapter                                                                  |
|--------------------------------------------------------------------------|--------------------------------------------------------------------------|
| hashes, serialization, L1, versions (proposed, compared), loads, refresh | storage per format, statements, conditional writes                       |
| when maintenance runs (interval with jitter, paced batches)              | how it runs, safe on several instances at once                           |
| the store guard and retries (exceptions → degraded state)                | classifying failures, reconnecting when asked                            |
| revalidating after a gap; the heartbeat; resuming the feed; polling      | reporting losses (Mongo: resume token lost; PostgreSQL: every reconnect) |
|                                                                          | sharing listening connections between caches, the discriminator          |

### The thin SPI, versions in the core

*Decided 2026-10-26, built 2026-10-28, build plan step 2; superseded the earlier target designs (see History).*

**Superseded in part 2026-10-28:** `invalidateAll` by a sweep is replaced by the store's time, hidden on read; see
"`invalidateAll` by the store's time, hidden on read" above. The rest of this section stands, and
its part on versions in the core is built (build plan, step 2).

**Decided the same day: `invalidateAll` with Caffeine's semantics, by a sweep.** This supersedes, below:

- the control row;
- visibility in the core;
- the cut-off and the basis;
- the 2ε wait and the measured skew;
- the capabilities "checks the cut-off when writing" and "global counter" (for `invalidateAll`).

Why:

- `invalidateAll` is the only operation that spans keys. Every store makes a single key atomic cheaply, but a
  statement about all keys at once needs a global barrier, and a global barrier is always coordination.
- Every rule that existed only for an atomic O(1) `invalidateAll` goes:
  - a stamp and a basis on every row, and the rules for visibility;
  - the control row read with every store read;
  - the cut-off check and the hot path depending on it;
  - the 2ε wait and the skew check;
  - purging hidden rows.
- What remains is what Caffeine itself promises: atomic per key, not across keys.

How:

- **A tombstone for every key**, written by the store, in batches the core controls and paces. In SQL that means
  batches, not one `UPDATE` holding locks over the whole table.
  - Tombstones, not physical deletes: a load decided before the sweep must conflict with the tombstone's version, as
    with any `invalidate`. A physical delete would let it through.
  - Tombstones carry no value, and are purged after the grace period as now.
- **Synchronous by default**, as in Caffeine: `invalidateAll()` returns when the sweep is complete, so no instance
  reads an older value from the store afterwards. The asynchronous caches get it as a future.
  - During the sweep, a mixed state is allowed: some keys removed, some not yet. Caffeine behaves the same.
- **One message instead of n.**
  - The sweep's writes are marked so that they produce no per-key messages: a flag in the row that the trigger or
    the change-stream filter skips, settled per adapter.
  - At the end, one `INVALIDATED_ALL` clears every L1. After the call returns, the other instances are cleared within
    the delivery delay, the same bound as for any write.
- **A failure partway** leaves the cache partly invalidated, and the call fails with its outcome unknown, as any
  failed write does. Another `invalidateAll` completes it; no sweep state is kept to resume.

What it gives:

- Still exact: no stale value. A racing load conflicts with its key's tombstone.
- **The hot path on every store,** no cut-off to check: MongoDB's `compute` drops to one operation.
- No extra key on store reads.
- Every store equal for `invalidateAll`; no clock, no counter.

What it costs:

- O(n) writes in the store on a rare operation, typically an admin action (after a deployment, a migration, a
  reset).
  - Reconsidered for very large caches (2026-10-26), with the sizes of future users unknown: at about 4–9 µs per row
    (measured at 100,000 rows), 10 million rows take a minute or so. An O(1) generation would not remove that work;
    it would move it, because the old rows still have to be deleted by maintenance, which is O(n) in the store as
    well. What an O(1) `invalidateAll` changes is who waits (the caller or the background) and how long the mixed
    state lasts. The total work in the store stays about the same.
  - So the sweep stays, and it is built like maintenance: in batches the core paces, so that it does not overload
    the store. The store-side bulk sweep (optional capability) keeps round trips down. An O(1) generation is kept
    as plan B, a nice-to-have for later ("Open work").
- The two-instance Lincheck test assumes an atomic `invalidateAll`. Its model changes to Caffeine's semantics: for
  example, `invalidateAll` checked only together with operations on one key, or modelled as a series of removals.

The SPI after this decision:

- Required: `read(keys)`; `write(entries)` with "if the version is X / if absent / unconditionally", returning
  applied or conflict; `delete(keys)` for the purge; a way to enumerate a cache's keys in batches, for the sweep.
- Optional capabilities:
  - a native feed;
  - a scan by time, for the polling feed and gap repair;
  - server time;
  - a global counter, only as an optimisation of the scan's order;
  - a bulk sweep done in the store (SQL `UPDATE … WHERE` in batches, MongoDB's `updateMany`), instead of the core
    enumerating and writing.

**Accepted the same day: L1 is stale for at most the delivery delay** (in `NONE`, until expiry), as the distribution
modes already work.

- That is the best a cache with a local copy can do without slowing writes. Attiya and Welch (1994): with a message
  delay d, a linearizable register cannot make both reads and writes faster than d.
- Closing the window would cost one of these:
  - every write waiting for every instance's confirmation, or for their leases to run out;
  - reads from the store (`store().get`);
  - for one's own writes only, session tokens (an option for later).
- Others (JetCache, Redisson's local cached map, Hazelcast's near cache) have the same window in the normal case,
  but they leave it under lost messages and racing loads, often until the TTL. Holding the bound under races and
  failures too is what sets this library apart.

**Why.** The library should stay open to many stores, and new ones keep coming. So either fallbacks, or one solution
that fits all, and either way a thin SPI. The answer: **the store only does compare-and-set on a version it does not
interpret; the core does everything else, once, for every store.** The model built for stores without a global
counter becomes the default. The global counter becomes an optional upgrade.

**The SPI.** Required, which every key-value store can do:

1. `read(keys)`: the rows as stored (value, state, version, time). The control row is one more key in the same
   batch.
2. `write(entries)`: per entry, "write this row if the stored version is X / if absent / unconditionally". It returns
   applied or conflict, nothing else.
3. `delete(keys)`: for the purge.

The store does not interpret versions: no `+1`, no returns, no rules for visibility. MongoDB, DynamoDB (condition
expressions), Cassandra (lightweight transactions), Redis (Lua or `WATCH`), etcd and every SQL database can do this.

Optional capabilities, each an upgrade:

| Capability                                              | Gain                                                                                                                                                                                 |
|---------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| a native feed                                           | `INVALIDATE` and `UPDATE` without polling                                                                                                                                            |
| a scan by time                                          | the polling feed, gap repair                                                                                                                                                         |
| server time                                             | the cut-off from the store's clock instead of the instance's                                                                                                                         |
| a global counter (sequence, cluster time, `rowversion`) | an exact `invalidateAll`, without the wait and without an assumption about skew                                                                                                      |
| checks the cut-off when writing                         | the hot path: `compute` on a value held in L1 in one operation, a decision under an older cut-off refused. Without it, `compute` reads first (two operations), as MongoDB does today |

**The core.**

- **Versions:** (incarnation, counter), computed by the core.
  - A conditional write sends `expected` and `(inc, c + 1)`.
  - An insert, or a `put` on a key not held, sends `(new random incarnation, 1)`.
  - A `put` on a key held writes conditionally on its known version.
  - The core always knows what it wrote, so nothing is returned.
  - Across incarnations the order is unknown, so L1 acts conservatively: a message removes what is held, a
    reservation counts as poisoned, a read from the store wins.
- **The control row:** the record of the last `invalidateAll`, holding the cut-off.
  - It is written only by `invalidateAll`, as one write whatever the cache's size. Normal writes never touch it.
    Rows the cut-off hides are purged later by maintenance.
  - Its value is the time plus ε, with a wait of 2ε, or a counter value with the global counter capability.
- **Visibility, decided in the core.** A row is visible if it was written after the cut-off and its basis (the
  cut-off its decision was made under, a field of the row) is not older.
  - The control row is read with every batch from the store, so that a read from the store never returns a value
    just invalidated by another instance whose `INVALIDATED_ALL` has not arrived yet.
  - The SQL adapters can join it into the statement, as today. Filtering in the store is only an optimisation.
- **Reservations, the epoch, the store guard:** as decided.

**What it solves.**

- **MongoDB's bulk writes in one round trip:**
  - conditional: `updateOne({_id, v: expected}, {$set: {v: new, …}})`;
  - insert: an upsert, where a duplicate key means conflict;
  - unconditional: `replaceOne` with upsert.
  - No read back, no marker.
- DynamoDB's batches, Cassandra, Redis: the same pattern, without special cases.
- A new store implements three methods, and adds capabilities when it has them.

**What it costs.**

| Cost                                                                                                                         | Weight                                                                                 |
|------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------|
| a `put` on a key not held starts a new incarnation, so its order against other writes is unknown, and L1 acts conservatively | low: a hot key is usually held, and then the `put` is conditional on the known version |
| without the global counter, `invalidateAll` waits 2ε and is exact only while the measured skew stays within ε                | only on the rare operation; PostgreSQL and MongoDB declare the counter                 |
| without the cut-off check, `compute` reads first                                                                             | as MongoDB today                                                                       |
| the control row read with every batch                                                                                        | one more key in the same round trip                                                    |
| the refactor: versions move from the store to the core                                                                       | high, once                                                                             |

**Compared with the designs below.**

|                                             | One number from the store                   | A thin SPI, versions in the core                   |
|---------------------------------------------|---------------------------------------------|----------------------------------------------------|
| what a store must do                        | count, return, filter                       | compare-and-set on a version it does not interpret |
| returns                                     | mandatory (MongoDB's bulk: two round trips) | none                                               |
| stores without a global counter             | a fallback, a special case                  | the normal case                                    |
| exact `invalidateAll` without an assumption | everywhere with a counter                   | where the counter capability exists                |

The one-number design and its fallback below remain as the reasoning, and as what the global counter capability
gives.

### What a store must deliver

1. **A batch read** by key, returning per row: key, value, state, version, write time; and the store's current time.
2. **An atomic upsert with a per-key counter:** a new row gets the store's time (microseconds) as its version, an
   existing one `version + 1`; the version comes back. One statement on PostgreSQL (`ON CONFLICT`), MySQL
   (`ON DUPLICATE KEY UPDATE`, the version through `LAST_INSERT_ID(...)`), Oracle and SQL Server (`MERGE ...
   RETURNING` / `OUTPUT`), MongoDB (`findOneAndUpdate`, an update pipeline), DynamoDB (`UpdateItem` with
   `if_not_exists` and `ReturnValues`, the start value from the client), Redis (a Lua script).
3. **Conditional writes and deletes on the version** (compare-and-set): `UPDATE ... WHERE version = ?`, an insert
   that fails on an existing key; every store above has them (Cassandra through lightweight transactions).
4. **Read-your-writes across instances once a write is confirmed, and durability:** guarantees of the store that no
   instance can repair (MongoDB: causal sessions, majority journaled writes).
5. **The write time set by the store** in the write itself, for ages and for `invalidateAll`.
6. **Indexed queries for maintenance:** by state and write time.

**The scan adds no must** (noted 2026-11-28, `Store.scan`, see "Inspection API", "The store's entries"): it pages over
what musts 1 and 6 need anyway. A store with an order by key, the index its read by key runs on (PostgreSQL's and
MariaDB/MySQL's primary key, MongoDB's `_id`), pages by it and returns every row once; a store with only the order by
write time of must 6 (Redis's sorted set of values, which maintenance reads the same way) pages by that and returns a
row rewritten during the scan again, at least once. Redis needs neither a new structure nor a new command
(`ZRANGEBYSCORE` only, which the documented ACL grants), and its scripts declare every key, as for the cluster and
Dragonfly. Of the candidates, DynamoDB (`Scan` or `Query` with `LastEvaluatedKey`) and Cassandra (paging by token range)
would page so too; a store without any range read fails must 6 already.

**Can,** used where available: a monotonic counter (a PostgreSQL sequence, `$$CLUSTER_TIME`) instead of the clock for
the start value; a change feed. **Not native expiry (TTL):** it deletes hard and silently, so holders are not told
and loads in flight do not conflict; expiry stays a soft delete by maintenance (decided 2026-10-24).

**Why the counter starts at the store's time:** a key recreated after its row was deleted must get a version above
every earlier one. Otherwise a holder still holding version 5 would take the new row's version 1 for an older one and
serve its copy for good, and a load that read version 3 could, after a deletion and recreation, write conditionally
on a *different* row that reached version 3 again (ABA). The start value closes both; `+1` keeps every later write
of the key strictly ordered without any clock. Instances never make versions; their clocks are not used at all.

**Built 2026-10-24 (step 3):** all three stores start a new row at the store's time and add 1 for every later write
(PostgreSQL `INSERT ... ON CONFLICT DO UPDATE SET version = r.version + 1`, MongoDB `$cond` on a missing version in
the update pipeline, the in-memory store likewise); a contract test covers a key written again after size pruning
removed it silently, and a mutant starting new rows at 1 makes six tests fail. **No monotonic counter for the start
yet:** MongoDB cannot turn `$$CLUSTER_TIME` into a number inside an update pipeline before 5.1 (`$tsSecond`,
`$tsIncrement`), and 4.4 is supported; a PostgreSQL sequence needs a schema change (marker 2). Both stay candidates
for closing the clock residual below.

### Deletes

- **Invalidation:** a tombstone, announced (`INVALIDATED`), deleted after the grace period (5 minutes), so that loads
  in flight conflict and holders are told.
- **Expiry:** soft (`EXPIRED`, announced, with the store's time as its new write time, so that the grace period
  counts from the expiry), deleted after the grace period.
- **Size pruning: silent and immediate, no stubs** (decided 2026-10-24). A holder's copy is still the last value
  written; a later write of the key starts above it (the store's time), so its message is newer and the copy is
  dropped; a load in flight finds no row and conflicts; a revalidation finds nothing and drops the copy. Nothing piles
  up with high-cardinality keys.

### Distribution: optional

- **Without a feed** (`NONE`): everything above holds; other instances' copies age out, as today.
- **Native feeds** stay as they are; their contract (ChangeFeed points 1-7) is unchanged. `INVALIDATED_ALL` is the
  control key's change.
- **A generic polling feed** for stores without one: an indexed query of rows written since the last poll, minus an
  overlap of the store timeout (a write still in flight cannot take longer before it fails, so nothing commits
  later with an earlier write time); messages from the rows' states (`WRITTEN`, `INVALIDATED`, `EXPIRED`), the
  control key's change as `INVALIDATED_ALL`; duplicates are harmless (the version rule), a failed poll is a gap.
  Latency: the poll interval; cost: one indexed query per instance and interval. Needs an index on the write time per
  cache.

### Two levels

1. **The contract:** operations with guarantees, phrased so that a store with only the primitives above can meet
   them.
2. **A generic base implementation** builds the operations from the primitives (upsert, compare-and-set, batch read,
   scans). A plain JDBC or key-value adapter implements only the primitives; PostgreSQL and MongoDB override the
   operations with their native statements (one round trip each, `NOTIFY` in the same statement, the feed).

### Adapter setup

For MongoDB and PostgreSQL; Redis, MariaDB and MySQL follow the same rules in their own sections ("Redis adapters",
"MariaDB and MySQL").

**Layout and indexes.**

- **MongoDB: the discriminator is part of `_id`, as a subdocument `{d: discriminator, h: hash}`.** With several caches
  in one collection, an `update` event must be dispatched to its cache, but unchanged fields are left out of
  `updatedFields` and `documentKey` holds only `_id`; only `UPDATE_LOOKUP` would supply the discriminator, a lookup
  per event. With the discriminator in `_id` every event's `documentKey` carries it, and upserts by `_id` are
  atomic, so the duplicate-key retry disappears. Point reads filter on `_id` (always built in the same field order);
  one index `{"_id.d": 1, state: 1, writeTime: 1}` serves expiry, size pruning and tombstone cleanup. The reasons
  against it in earlier layouts (memory note `upsert-duplicate-key-retry-cost`) do not apply: no `ObjectId`
  documents (fresh tables), no separator ambiguity (a subdocument, not `"hash@discriminator"`); a slightly
  larger `_id` index remains, accepted.
- **PostgreSQL:** primary key `(discriminator, id)` and one index `(discriminator, state, write_time)` for the same
  three queries; no partial indexes.

**Setup without DDL rights.** The documentation carries the complete DDL (table, indexes and the schema marker
`COMMENT ON TABLE ...` for PostgreSQL; indexes and the marker document for MongoDB) for setups where a migration tool or
a DBA creates the schema. On start the library checks the marker and the table's shape (columns and types): matching →
used; missing and not creatable → refuse with an error pointing to the DDL. Missing indexes only warn, since they cost
speed, not correctness. (The library once created the table, falling back to an existing one when `CREATE` was refused.)

**Replicas: reads from the primary.**

- PostgreSQL refuses standbys: `pg_is_in_recovery()` once per physical connection (a standby lags, so its
  reads would contradict the version rules; writes and `LISTEN` fail there anyway).
- MongoDB forces read preference primary and read concern `majority` on the library's own operations, whatever the
  user's client defaults to (measurement 2: a holder must not read writes that may still be rolled back). Writes stay
  `majority`. Start fails fast if `majority` read concern is not supported.
- MongoDB reads are also **causally consistent**: every operation of a store runs in a causally consistent session
  advanced to the latest cluster time the store knows of (its own operations', and that of every change event,
  recorded before the event's message is handed to the cache), so a member answers only once its majority snapshot
  includes everything the cache already saw. Found by the rollback test on MongoDB 5: a member that rolled back and
  was elected primary again answered majority reads from a snapshot older than a majority-committed write whose event
  the cache had already received, and the cache would have held the older value for good. A store also seeds its
  cluster time at creation with a majority write of its own (a start time on the control document, which announces
  nothing): the primary acknowledging it has a majority snapshot including everything majority-committed before, so
  even a cache that has seen nothing yet cannot read older than that.

**PostgreSQL probe:** on start the listener notifies itself and waits for it; if it does not arrive, `build()` fails
("the listener connection received no notification (transaction-mode pooler?); listen through a data source that
reaches the database directly or through a session-mode pooler (`withListenerDataSource`)"). A silently dead
connection is found by the core's heartbeat (it was a periodic self-notification of the listener until the core
supervised the feed).

**MongoDB: sharded collections are refused**; a sharded cluster through `mongos` with an unsharded collection
works. The composite `_id` could become the shard key later; out of scope for now.

**Names:** mandatory (PostgreSQL schema and table, MongoDB database and collection; the discriminator optional,
`default` if not given, and not blank). A default name would hide where the data lives.

- **User-given PostgreSQL names** (schema, table) over 63 bytes are rejected with an error: PostgreSQL would
  truncate them silently, and shortening them with a hash would leave the user unable to find the table under the
  name they gave. They are quoted, so case is kept as given.
- **Derived PostgreSQL names** (indexes, notification channels) are shortened with a hash when over 63 bytes;
  channel names derive from schema, table and discriminator.
- **MongoDB database and collection names** are checked against MongoDB's limits (namespace length, forbidden
  characters), with a clear error at `build()`.

### Schema markers and the reset

**Names: given by the user.** The place of a cache is a mandatory adapter parameter (PostgreSQL schema and table,
MongoDB database and collection, a Redis keyspace, a MariaDB or MySQL table); only the discriminator has a default.
So there are no default names that two layouts could collide on. What users do when moving from 0.x is in
the adapters' READMEs.

**A schema marker per place,** one string on every store (`StoreMarker` in the SPI, decided 2026-11-20): a table comment
on PostgreSQL, MariaDB and MySQL, the `schema` field of a metadata document on MongoDB (a string `_id`, which never
equals the `{d, h}` subdocuments of rows, filtered out of reads and change streams), the marker key's value on Redis.
Each store keeps it in the place's own metadata where it has some: a table comment, created with the table (one
statement on MariaDB and MySQL, one transaction on PostgreSQL) and out of reach of row operations (`DELETE`, `TRUNCATE`,
scans, counts); otherwise in a reserved entry, which reads and feeds filter out and which a race at creation and a
user's delete must be handled for (MongoDB has no metadata of a collection to hold it, a Redis keyspace is no
container). It is the library's name, then `key=value` pairs: `distributed-caffeine schema=1 hash=xxh3-128/1`, the
layout and the hash format of the row ids (see "The stored hash format"), which change independently. One line, values
of letters, digits and `-./`, written in a fixed order, parsed by a few lines of the SPI; a later version adds pairs and
never changes the meaning of one. `java.util.Properties` was weighed and not taken: a pair per line, `store()` writes
the date and no fixed order, an escaping language of its own, and the library's rules (the name, the order of versions)
are ours anyway.
The numbering starts at 1 (set back on 2026-11-05: the numbers 2 and 3 named layout changes during development, none
released); a later layout change counts up from there.

- On start: nothing there → create the place and its marker; a matching marker → use it; a place without a matching
  marker → **refuse to start** with a clear error, naming the remedy (stop the instances of the other layout, then
  drop it or configure another name, or `withSchemaReset()`).
- **Opt-in `withSchemaReset()`** drops and recreates the place when no matching marker is found. Concurrent starts are
  serialized with an advisory lock on PostgreSQL; on MongoDB the drop is idempotent, and creating the collection plus
  inserting the marker is safe to race.
- **The newer version wins (decided 2026-11-20):** versions are ordered by the schema, then by the hash format's
  revision (the number after its `/`); a marker this version cannot order or read (another algorithm of the same
  revision, a pair it does not know) counts as later. The reset drops a place of an **earlier** version (a marker of a
  lower order; the markers without pairs of the versions before the hash format, `distributed-caffeine schema 1` and
  Redis's `1`; a table or collection without one but of the earliest layout: MongoDB a document with a top-level
  `discriminator`, or one of the current layout whose marker was lost, `_id.d`; PostgreSQL no comment and the columns
  `discriminator`, `hash`, `status`, `timestamp`; MongoDB's top-level `discriminator` came with 0.3.0, so collections of
  0.1.0 and 0.2.0 count as foreign, which the user decided on 2026-11-21: no rollout from them is expected) or an empty
  one. A place of a **later** version is never dropped, also with the option, so that two versions left with it on
  cannot drop each other's place in turns; the older one fails, naming the later marker, and going back means dropping
  the place by hand. Foreign data is refused, with or without the option. Redis and MariaDB/MySQL have no reset: they
  refuse a place of another version, naming whether it is earlier or later. Tests: `StoreMarkerTest` (the order),
  `MongoAdapterTest` and `PostgresAdapterTest` (`a_..._of_an_earlier_version_is_refused_unless_it_is_reset`,
  `a_reset_never_drops_...`).
- **Why not drop automatically:** instances of the other layout still running on the place fail (errors on
  PostgreSQL, an `invalidate` event ending their change streams on MongoDB) and may recreate it, so the two layouts
  would drop each other's place in turns; caches sharing the place through the discriminator would be hit too;
  concurrent new instances would race; a foreign table of the same name could be deleted; and the application's user
  often has no `DROP` permission.

**Instances of 0.x and of this layout do not see each other.** Different places and messages: an invalidation in one
does not reach the other. A bridge is out of scope: it would bring the old protocol back. A rolling update on the
same MongoDB collection with `withSchemaReset()` was tested (2026-11-05, `MigrationExperimentTest`, the published 0.7.0
in a class loader of its own against MongoDB 8): the first new instance drops the old collection; the old instances
still running resume their change streams and go on among themselves (their documents filter on a top-level
`discriminator`, which new ones lack); the new ones ignore old documents (an ObjectId `_id`, no `{d, h}`); neither
sees the other's writes. An old instance starting after the reset fails: the new layout has two documents at once
(marker and start document), so the old unique index on `(discriminator, hash)` finds two `null` pairs and its build
fails (E11000), creating nothing; the new instances are unaffected. So going back to 0.x needs the collection dropped
first.

**The leftovers of 0.x removed on every start (MongoDB, built 2026-11-07, temporary):** each `build()` of a MongoDB
cache, with or without `withSchemaReset()`, deletes the documents with an ObjectId `_id` after the marker check
(`MongoSchema#removeOldGeneration`). Only 0.x documents have one (the server assigns it to their upserts; the current
layout's are the marker's string and `{d, h}` documents). The built-in `_id` index bounds `$type: "objectId"` to the
ObjectId range: `explain` on MongoDB 4.4 and 9 with 100,000 new and 1,000 old documents examined the 1,000 old ones
only, and no key once they were gone, so a start costs one index probe. Considered first: the cleanup in the reset
(finds nothing: the drop has just removed everything, the leftovers come later), with `withSchemaReset()` only (a
one-time switch users remove after the upgrade, so the starts after the rollout, which find the last leftovers, would
not clean) and in maintenance (a run forever for
a one-time migration). Running old instances lose their store copies, as with the drop, so no grace period; a start
after the rollout removes what the last old instances wrote. Best effort: a failure (a timeout after a long rollout)
only warns, the next start goes on. Deletes are outside the change stream's filter, so no new cache hears of them;
0.7.0 instances keep their local copies (`MigrationExperimentTest`, and `MongoAdapterTest` without the release). To be
removed once no rollout from 0.x is expected (listed under "Open work").

**Upgrading from 0.8 and 0.9 to 0.10.0 (the hash format; decided 2026-11-21, not yet tested against the published
0.9.0):** every place of an earlier version needs the reset, as the row ids changed: 0.10.0 refuses to start on one. The
reset is complete (the place dropped and recreated with the new marker); only a rolling update's window, old instances
still writing after the first new start dropped the place, leaves something behind, and only on the stores with a reset.
0.8 and 0.9 share the layout, so their rows land in the recreated place under their old ids: never read (an id no key
has under the new hash), but value rows like any other for maintenance, which works on every row of the discriminator
whatever its id: expired at the maximum age and deleted after the tombstone retention, ranked by write time for the
maximum size; one `invalidateAll()` after the rollout removes them at the next maintenance run (the control row hides
them, no grace period). Without a maximum age or size they stay until that or the place's drop. 0.9 instances, running
maintenance with their own settings, expire and prune the new rows the same way; 0.9 never drops a collection with
another marker, also with `withSchemaReset()` (its `requireResettable`), so the versions cannot drop each other's place.
During the window neither version sees the other's single-key writes: copies can be stale across versions until they
expire or the rollout ends. From 0.7 on PostgreSQL the old instances' writes fail in the recreated table (other
columns), so they leave nothing but fail during the window; on MongoDB the cleanup above removes what they write.

**The upgrade paths, for the release notes and the READMEs:** stop all instances of the earlier version, then start with
`withSchemaReset()` or drop the place by hand (nothing old, no staleness, a pause); a rolling update with
`withSchemaReset()` on the same place (the leftovers age out, or go with one `invalidateAll()` afterwards; stale copies
across versions during the window, bounded by the maximum age; not from 0.7 on PostgreSQL); or a rolling update onto a
new place, the old one dropped by hand afterwards (nothing old in the new place, the same staleness, on every store;
Redis and MariaDB/MySQL have no reset anyway).

**Weighed and not taken:** both versions coexisting in one place without the reset (a "compatible" relation of markers
differing only in the hash format, in every adapter; no way to tell when to switch the marker, as 0.10.0 cannot see the
last 0.9 instance go; pruning shared between the versions; the leftovers removable only by a scan recomputing each row's
id from its stored key), and a bridge removing the staleness across versions (0.9's hash algorithm kept to tombstone the
old id, a second feed matching the old ids by hashing the held keys the old way). Both are code in every adapter for a
one-time upgrade, returning with every later hash format, while a pause or a new place covers the need (complexity
budget).

### Supported store versions

Newer store features are used whenever they simplify the design; old MongoDB and PostgreSQL versions are dropped
without hesitation. Concretely so far: **MongoDB 4.4 or later** (server-computed values in `find` projections; 4.2 is
end of life anyway), **PostgreSQL 9.6 or later** (decided 2026-10-22). PostgreSQL: the floor is what the adapter
needs, not what PostgreSQL still supports. It needs `jsonb` (9.4), `INSERT ... ON CONFLICT` (9.5) and
`to_regclass(text)` (9.6; 9.5 has only a `cstring` variant, and below 9.5 the writes would need a rewrite). The
others, with their reasons in their sections: Redis 6.2, Valkey 7.2, Dragonfly 1.4, Kvrocks 2.16 ("Redis adapters"),
MariaDB 10.2 and MySQL 5.7 ("MariaDB and MySQL"). The README's Requirements list them with the drivers' minimums.

### Managed services

*Read from the providers' documentation 2026-11-26, not run against them; the Redis services first on 2026-11-02
("Redis adapters", item 16). Points not stated there are marked unverified.*

The adapters run on the managed services of their databases unchanged where these are the database itself; what
differs is the endpoint, a pooler, a disabled feature or the durability on failover.

| Family         | Unchanged                                                                                              | With a rule                                                                     | Not supported                                                              |
|----------------|--------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------|----------------------------------------------------------------------------|
| PostgreSQL     | RDS, Aurora, Cloud SQL, Azure Flexible Server, Crunchy Bridge, Aiven, on the direct endpoint           | Neon, Supabase, Cloud SQL's pooling, Azure's PgBouncer: the listener not pooled | none                                                                       |
| MongoDB        | Atlas, Percona Server for MongoDB                                                                      | open: Amazon DocumentDB, Azure DocumentDB (vCore)                               | Cosmos DB for MongoDB (RU)                                                 |
| MariaDB, MySQL | RDS, Aurora, Cloud SQL, Azure MySQL Flexible Server, Aiven, DigitalOcean (little documented)           | PlanetScale (the schema beforehand), TiDB Cloud (unverified)                    | Azure Database for MariaDB (being retired)                                 |
| Redis          | MemoryDB, Memorystore for Redis and Redis Cluster, Redis Cloud, Aiven and DigitalOcean Valkey, Upstash | Azure Managed Redis (scripts and streams not documented)                        | Azure Cache for Redis (retired 2027-03-31 Enterprise, 2028-09-30 the rest) |

- **Poolers in transaction mode are the default endpoint on several PostgreSQL services:** Neon's connection string
  (pooled unless switched), Supabase's port 6543, Cloud SQL's managed pooling and Azure's PgBouncer (port 6432). The
  start's probe finds them and names `withListenerDataSource`; the direct or session endpoint per provider belongs in
  the README (Supabase's direct endpoint is IPv6 only without an add-on, its session pooler on 5432 carries `LISTEN`).
- **RDS Proxy pins on every write, not only the listener:** `LISTEN` and `nextval` both pin the session to one
  backend (`pg_advisory_xact_lock` does not), and every write takes its version from a sequence, so the proxy's
  multiplexing is gone for the cache's connections. It works, but the instance endpoint is the advice.
- **Scale to zero:** Neon suspends after 5 minutes idle, Aurora Serverless v2 pauses only without connections. The
  listener and the heartbeat every 10 s likely keep both awake (inferred, not documented): a cost to state.
- **Failover without loss of commits:** RDS Multi-AZ instance (synchronous standby), Aurora (storage written
  synchronously to six copies), Cloud SQL HA (synchronous to both zones); RDS Multi-AZ DB cluster semi-synchronous.
  MemoryDB is the one Redis service that keeps acknowledged writes across a failover (its multi-AZ transaction log).
- **Cosmos DB for MongoDB (RU)** reports no deletes and no `operationType` in its change streams, and a dropped
  collection as an error instead of an `invalidate`: the feed cannot work there.
- **Amazon DocumentDB:** change streams enabled per collection or database by hand, kept 3 hours by default (7 days
  at most); `$$REMOVE`, which the watcher's pipeline uses, listed as not supported; MongoDB API 5.0 and 8.0 (no 4.4);
  pipeline updates with `$$NOW` not documented. It would need a pipeline of its own and a run against it.
- **Azure DocumentDB (vCore):** `$$NOW`, `$$REMOVE` and the operators used listed as supported, the `bulkWrite`
  command not (the Java driver's bulk write sends `update` commands, unverified); change streams not documented.
  Its engine is open source with a local image (unverified), so it can be tried without an account.
- **PlanetScale:** with safe migrations, schema changes only by deploy requests, so the table is created beforehand
  from the documented DDL. **ProxySQL** (in front of MySQL and Aurora): a query with `@` (the start's `@@server_id`,
  `@@read_only`) ends multiplexing for that connection for good; small, as only the start asks.
- **Redis:** Memorystore blocks `CONFIG` (the adapter reads `INFO`); Redis Cloud refuses an `XREAD` across slots (the
  reader splits on `CROSSSLOT`, item 16); Upstash and Aiven evict nothing by default.

The adapters' READMEs carry these per provider (section "Managed …"). **Open:** local trials of Percona Server for
MongoDB, FerretDB and Azure's DocumentDB engine (the MongoDB suites on another image); runs against DocumentDB,
MemoryDB and Neon (accounts needed); whether DocumentDB is worth a second watcher pipeline.

### MongoDB write concern: majority, journaled

The library writes with majority and `j: true`, always (since 2026-10-23, see ordering rule 7: the store contract
requires durable confirmed writes). There is no w:1 option. Until then it left journaling to the server's
`writeConcernMajorityJournalDefault`, and the README was to recommend `false` for faster writes and propagation; the
measurements below are kept for that history and for a possible opt-in later.

Measured (`MongoWriteConcernExperimentTest`, MongoDB 5.0.31, 6.0.28, 7.0.45, 8.3.13, 9.0.4, single-node replica set,
1,000 sequential writes to one hot key per variant, each variant twice; 8.3 shown, the others alike):

| Variant                                              | Writer's ack p50 / p99 | Event at a watcher p50 / p99 |
|------------------------------------------------------|------------------------|------------------------------|
| majority, journal default `true` (MongoDB's default) | 546 / 1,641 µs         | 590 / 1,687 µs               |
| w:1, journal default `true`                          | 168 / 332 µs           | 52,174 / 103,886 µs          |
| majority, journal default `false`                    | 196 / 309 µs           | 244 / 404 µs                 |
| w:1, journal default `false`                         | 198 / 300 µs           | 246 / 377 µs                 |

- **w:1 makes propagation about 100 times slower.** Change streams deliver only majority-committed writes, which
  with journal default `true` means journaled. Without a majority write nothing forces a journal flush, so events
  wait for the periodic one (every 100 ms by default). This corrects the earlier assumption that w:1 merely does
  not speed propagation up; a w:1 option (and its safeguard of waiting for the writer's own message) would slow
  down exactly what a distributed cache needs.
- **Journal default `false` gives the writer the speed of w:1 and delivers events faster than today**: majority is
  then reached in memory, the journal no longer sits in the path.
- **Its cost:** acknowledged majority writes can be lost if a majority of nodes crash at the same time (on a single
  node: any crash, up to the writes of one journal interval, about 100 ms). Peers may already have received
  messages for those writes; the crash test below shows they revalidate. It is a server setting, so the user
  decides, and managed services may not allow changing it.
- No warning about the setting appeared in the server log.

Crash test (`MongoCrashExperimentTest`, MongoDB 8.3, single node, `mongod` killed with `kill -9` after about 1,000
majority writes and restarted on the same data, three rounds per setting):

| Journal default | Round | Last acknowledged     | Stored after restart | Acknowledged lost | Events delivered for lost writes | Change stream afterwards                                                                                  |
|-----------------|-------|-----------------------|----------------------|-------------------|----------------------------------|-----------------------------------------------------------------------------------------------------------|
| `false`         | 1     | 1,052                 | 832                  | 220               | 220                              | error 280 `ChangeStreamFatalError` ("resume token was not found"), resuming from the last token fails too |
| `false`         | 2     | 1,071                 | 1,070                | 1                 | 0                                | resumes silently, next event arrives                                                                      |
| `false`         | 3     | 1,051                 | 659                  | 392               | 391                              | error 280, as in round 1                                                                                  |
| `true`          | 1–3   | 1,018 / 1,018 / 1,021 | same                 | 0                 | 0                                | resumes silently                                                                                          |

- **Peers are protected by the gap path:** whenever events for lost writes had been delivered, the resume token
  points into the lost part of the oplog and the stream fails with error 280, so the adapter reports `onGap()` and
  the peer revalidates its L1: the lost versions it holds no longer match the store and are dropped (contract
  point 4).
- **The writer had a hole (round 2):** no event for the lost write was delivered, the stream resumed silently,
  nobody reconciled, and only the writer held the lost value. Closed by ordering rule 7 then, by journaled writes
  now.
- **Former README recommendation:** journal default `false` for faster writes and propagation, at the cost of losing
  up to the writes of one journal interval per crash of a majority of nodes. Withdrawn: the adapter writes
  journaled.

3-member replica set (`MongoReplicaSetExperimentTest`, MongoDB 5.0.31, 8.3.13, 9.0.4, all members on one Docker host,
same writes and variants, each twice; 8.3 shown, 9.0 alike, 5.0 slower across the board):

| Variant                           | Writer's ack p50 / p99 | Event at a watcher p50 / p99 |
|-----------------------------------|------------------------|------------------------------|
| majority, journal default `true`  | 725 / 1,119 µs         | 801 / 1,260 µs               |
| w:1, journal default `true`       | 361 / 569 µs           | 1,342 / 2,590 µs             |
| majority, journal default `false` | 545 / 867 µs           | 637 / 930 µs                 |
| w:1, journal default `false`      | 377 / 597 µs           | 830 / 1,855 µs               |

- **w:1 still delivers events later than majority** (about 1.7 times), though no longer 100 times: the secondaries'
  replication moves the majority point along without a periodic journal flush. The decision against a w:1 option
  stands.
- **Journal default `false` gains much less with three members:** about 25 % on the writer's ack and 20 % on the
  event, against about 2.8 and 2.4 times on a single node. With replication in the path, the journal is no longer
  the main cost. Across a real network, replication time grows and fast disks make the journal cheaper, so the
  gain there is likely smaller still; Docker Desktop's slow fsync inflates it here.
- **So the README recommendation is graded:** worth it mainly for single-node deployments; for replica sets a
  moderate gain that has to be weighed against losing acknowledged writes when a majority crashes.

### The MongoDB adapter

*Built 2026-10-22.*

`io.github.oberhoff.distributedcaffeine.adapter.mongodb`, using nothing of the library but the SPI (enforced by
`ArchitectureTest`):

```java
// names checked against MongoDB's limits
MongoAdapter<Key, Value> adapter = MongoAdapter.newBuilder(mongoClient, databaseName, collectionName)
        .withDiscriminator("orders")  // optional, "default"
        .withSchemaReset()            // optional
        .build();
```

- **Documents:** `_id: {d: discriminator, h: hash}`, `key`, `value` (by format: `BinData`, string, BSON parsed from
  the JSON), `state`, `version`, `writeTime` (the primary's `$$NOW`); one index `{"_id.d": 1, state: 1, writeTime: 1}`;
  the schema marker and a start document per cache with a string `_id`. Serialized keys and values enter update
  pipelines as `$literal`, so a value such as `"$set"` is never read as a field path or operator (a test covers it).
- **The control row** of `invalidateAll` and the marks (`Store.CONTROL_HASH`) is a document like any other: the core
  writes it and reads it with the keys and compares the ages of one read, all from one `$$NOW`; maintenance never
  touches reserved documents and leaves the documents it hides to `pruneTombstones`. Until 2026-10-24 `invalidateAll`
  swept every document with `updateMany`; from 2026-10-24 to 2026-10-28 every write also carried a stamp from
  `$$CLUSTER_TIME` (see History).
- **Writes:** a single write assigns its version under the document's lock and returns it (`findOneAndUpdate` with an
  update pipeline: `max(stored + 1, floor, min(proposed, floor + 1 min))`, the floor the server's milliseconds in the
  core's format), so a racing advance is never refused; a batch is one unordered bulk write of `updateOne` upserts at
  the proposed versions, one round trip, whose outcome MongoDB reports per write (a duplicate key on "missing" is the
  conflict). See "Versions applied as well as each store can". Size pruning deletes the documents beyond the newest
  `maxSize`, each conditional on the version it had when found.
- **One change stream per client and database**, filtered on the server to the subscribed collections and to inserts,
  updates and replaces, values and keys projected out; a cache joining with another collection reopens it from the
  resume token (widening), and when the last cache of a collection (all discriminators) closes, the watching thread
  reopens it the same way without that collection (narrowing; closing does not wait for it, and a cache joining the
  collection again before the reopen finds it still covered). A lost connection is `onLost()`, and the stream reopens from the token when a cache resumes it (a gap for that
  cache, as every resume);
  errors 280, 286 and 136
  are a gap, whether the server reports them when opening or resuming the stream or on a getMore of the open one
  (CappedPositionLost there arrives as a query exception; taken for an interruption, it cost a failed resume
  before the gap). Every operation of the watcher answers within 10 s, so a getMore on a network that silently
  stopped carrying fails and the stream resumes on a new connection, instead of blocking for good. Tested with a
  real oplog rollover (1 MB oplog, a checkpoint every second, no snapshot history kept: otherwise MongoDB holds the
  truncation back for minutes). Dropping or renaming a subscribed collection removes every document without a write to announce it, so
  the stream also carries those events and reports them as a gap to the caches of that collection; dropping the
  database ends the stream (an invalidate event), which reopens fresh, a gap for every cache. A cache joining with
  another collection while the stream recovers cuts the backoff short and waits for
  that attempt (failing if it fails), as on PostgreSQL. Documents of no cache in the collection (an unknown state, a
  discriminator that is no string) are ignored by the stream; an event that still cannot be dispatched is a gap, and
  should the watching thread ever end unexpectedly, every cache is interrupted rather than left trusting it. Reads of
  such documents fail as a `StoreException`, like every unexpected failure of either adapter.
- **Found by the property test on MongoDB 4.4 (about one run in four):** a stream opened without a token starts at
  the latest *applied* write, while the reads use the *majority* snapshot; a write applied but not yet
  majority-committed when the stream opened was then in neither (lost to the stream as before its start, invisible
  to the revalidation read after the gap). Not the server's fault in isolation (`MongoFreshStreamExperimentTest`: 0 of
  200 writes after a fresh open lost on 4.4 and 8). **Fix:** a fresh stream (first open and after a lost history)
  starts at the operation time of a majority read in a causally consistent session (`startAtOperationTime`), and so
  does the per-subscription "since" filter (a shared stream may still carry events of writes before a cache
  subscribed): every write outside that snapshot is in the stream, every write inside is visible to the following
  reads; at worst an event arrives twice. 0 of 20 runs on 4.4 afterwards.
- **Refused at start:** standalone servers, deployments without majority read concern, sharded collections (a sharded
  cluster through `mongos` with an unsharded collection works).
- **Tested** on every topology of "Test setup" (single-node and three-node replica sets, with an arbiter, a sharded
  cluster, a 1 MB oplog for a real rollover): the contracts, the adapter's own tests, failover, the property test; the
  change stream's widening, narrowing and resuming were mutation-checked (resuming, widening or narrowing without the
  token needed the event-counting tests, and narrowing only after a lag hook held the watching thread back, since a
  thread that is never behind loses nothing even when it reopens fresh). Versions: see "Supported store versions".

### The PostgreSQL adapter

*Built 2026-10-22.*

`io.github.oberhoff.distributedcaffeine.adapter.postgresql`, using nothing of the library but the SPI (enforced by
`ArchitectureTest`):

```java
// names mandatory, at most 63 bytes, quoted
PostgresAdapter<Key, Value> adapter = PostgresAdapter.newBuilder(dataSource, schemaName, tableName)
        .withDiscriminator("orders")                 // optional, "default"
        .withListenerDataSource(listenerDataSource)  // optional: behind a transaction-mode pooler
        .withSchemaReset()                           // optional
        .build();                                    // the timeout is the cache's (see Settings)
```

- **A full NOTIFY queue** (a session listening in the database, any application's, left in a transaction) makes
  PostgreSQL refuse every write that notifies at its commit: nothing is written unannounced, and the write fails as
  certainly not committed, with a message naming the cause and how to find the session. Open: PostgreSQL 18 kept
  refusing after that session ended, in every recovery attempted (another session listening anew, VACUUM, both;
  the queue's usage already back near 0); only no listening session at all and a VACUUM freed it. Nothing the
  adapter could do on its own did so reliably.
- **The table is the library's; changing it by hand is not supported** (decided 2026-10-24). A `TRUNCATE` is not
  announced, and a table dropped under the caches fails every statement with a clear, non-retryable error until a
  cache is built again, which creates it. Until then a statement trigger announced a `TRUNCATE` as invalidateAll on a
  channel of the whole table (a second subscription per cache), and the first statement missing the table created it
  again; dropped because operations the library does not initiate cannot be covered fully anyway (an `UPDATE` or
  `DELETE` by hand announces nothing either), and each case cost DDL, a channel and a code path. MongoDB keeps
  treating a dropped or renamed collection as a gap: its change stream reports it at no cost.
- **Every statement waits at most the timeout** (the connection's network timeout, set per statement and restored
  for the pool): a connection the network silently stopped carrying would otherwise block its caller for good, since
  pgjdbc has no socket timeout by default. A timed-out statement is not retried (another attempt would most likely
  wait as long again); a timed-out write has an unknown outcome. The listener's JDBC probe is bounded by the probe
  timeout the same way.
- **Listening goes through the `DataSource`** (built 2026-10-28, see "PostgreSQL listening: pgjdbc's stream taken
  over"): one of its connections, whose pgjdbc stream the listener takes over, held while a cache listens through it and
  shared by every cache given the same `DataSource` object. With `DistributionMode.NONE` nothing subscribes and nothing
  is held. A pool's leak detection reports the held connection; at the end it is aborted and closed, which hands it back
  to a pool as broken (HikariCP evicts it). A transaction-mode pooler cannot carry `LISTEN`, which the start's probe
  detects: such a setup gives the adapter a listener `DataSource` of its own (`withListenerDataSource`), reaching the
  database directly or through a session-mode pooler. Later `LISTEN`s and `UNLISTEN`s go over the taken stream as simple
  queries, answered through the listener's thread; an `ErrorResponse` ends the session as a loss.
- **Table:** `(discriminator, id, key, value, state, version, write_time)`, primary key `(discriminator, id)`, one
  index `(discriminator, state, write_time)`, the marker as table comment; `key` and `value` typed by the formats
  (`bytea`, `text`, `jsonb`), so a table refuses caches with other serializers, naming the column. `key` is nullable:
  a tombstone for a key never written has no key. Created with its schema under an advisory lock; without the right
  to create it, the start fails with the complete DDL in the message.
- **Table:** besides the columns above, a version sequence of its own (created with the table, checked at start).
- **Statements:** every kind of write in one statement per chunk of 1,000 rows, so that a batch mixing them is one round
  trip: advancing writes as an upsert (never refused), writes conditioned on a version as an `UPDATE` matching it,
  writes conditioned on no row as an `INSERT ... ON CONFLICT DO NOTHING`, each one atomic step per key, in hash order
  (concurrent batches lock in the same order). Every write applies at a version assigned under the row's lock,
  `GREATEST(stored + 1, nextval())`, the proposed version ignored: the sequence is drawn by every write, so it lies
  above every version of the table, and a row created anew starts above whatever an instance still holds. The write time
  is the server's `now()`, which the control row's is compared with. Every row written is announced (`pg_notify` over
  the rows the CTE returns, payload `kind|hash|version`) and returned at its version in the same statement; the ids not
  returned conflicted. Size pruning keeps the newest `maxSize` values by `OFFSET`, so overlapping runs on several
  instances never prune more. Until 2026-10-24 `invalidateAll` gave every row a new version; until 2026-10-28 every read
  also returned a cut-off stamp (see History).
- **Retries** as decided (SQLState `40P01`, `40001`, `55P03` and a failed `getConnection` retried; `08...` during a
  statement: unknown outcome, retried except for `put`); the standby check once per physical connection
  (`PGConnection` unwrapped from the pool's proxy).
- **Listener:** one session per listening `DataSource` (the adapter's, or `withListenerDataSource`), a channel per
  cache (`dc_<schema>.<table>.<discriminator>`, shortened with a hash past 63 bytes), dispatched by channel; a probe
  notification sent through JDBC must arrive within 5 s on every subscription (a transaction-mode pooler fails the build
  with the message decided above); a lost session tells every cache (`onLost`) and is reconnected when the first of
  them resumes it (see Supervision), a gap for each. A subscription while the session is down (or broken before its
  loss was noticed) connects at once, so the build waits for it; a broken connection is closed without waiting. A pool
  that timed out waiting for a connection is not asked again (it waited its whole timeout already). Until 2026-10-28
  the session was R2DBC's (see History).
- **The core merges consecutive message batches while draining** (up to 1,000 messages, never across a gap or
  interruption marker): PostgreSQL delivers one notification at a time, and population reads stay batched.
- **A cache fallen too far behind** (more than 100,000 messages pending: its executor busy, its store slow) drops
  what is pending, keeps the markers in order, and revalidates as after a gap, instead of queueing without bound.
- **Tested** on every topology of "Test setup" (single server, asynchronous and synchronous standbys, PgBouncer in
  transaction mode, a small notification queue) and every PostgreSQL major from 9.6 to 18: the contracts (a gap induced
  by terminating the listening backend), the adapter's own tests (every mode and format, discriminators, async, schema
  creation, refusal, reset, other serializers, missing rights, names, a broken session degrading and revalidating, a
  connection inside the caller's transaction refused), the retry rules with injected SQLStates, failover, and the
  property test (faults: terminated session, rejected statement, connection broken after the statement committed); a
  conditional write ignoring the expected version fails the property test and the contract.

### PostgreSQL listening: pgjdbc's stream taken over

*Measured 2026-10-26: notifications after the commit, batched.*

**Why.** R2DBC brings Reactor, Netty and SCRAM (about 20 artifacts) and a second connection configuration. pgjdbc
alone hands out only about 750 notifications/s per listening session.

**Drained pgjdbc: no help.** After the first notification, a query was run to read every notification that arrived
before its response, repeated while more kept coming. Measured with an empty query and with `SELECT 1`, 4 instances:

- p50 at 208–947 ms (1,500 writes/s), 617–2,002 ms (3,000/s) and 712–3,075 ms (6,000/s);
- a hot key at 489–1,878 ms.

**Notifications after the commit, batched per writer.**

- The write's statement no longer calls `pg_notify`.
- After the commit, each writer queues its writes. It sends at most one notification per window, carrying every write
  queued meanwhile (up to 8000 bytes, about 150 writes).
- When idle it sends at once.
- The listener is plain pgjdbc.

Measured with `PostgresR2dbcListenerExperimentTest` (now `PostgresListenerExperimentTest`), PostgreSQL 18, 4
instances, 2 writers:

| Variant                         | 1,500 writes/s | 3,000 writes/s | 6,000 writes/s (reached) | hot key, 1,500/s | PostgreSQL CPU per 1,000 writes |
|---------------------------------|----------------|----------------|--------------------------|------------------|---------------------------------|
| batched, 2 ms window            | 3.7 / 7.7 ms   | 3.6 / 6.0 ms   | 3.3 / 5.5 ms (5,678/s)   | 3.4 / 5.4 ms     | 95–215 ms                       |
| batched, 5 ms window            | 5.1 / 9.1 ms   | 4.9 / 8.3 ms   | 4.7 / 8.1 ms (5,990/s)   | 5.0 / 8.6 ms     | 68–111 ms                       |
| R2DBC, `pg_notify` in the write | 0.5 / 1.7 ms   | 0.5 / 0.7 ms   | 0.5 / 0.8 ms (3,934/s)   | 0.4 / 0.6 ms     | 161–194 ms                      |

The figures are p50 / p99 arrival.

- **Latency:** a few milliseconds, which is about the window, at every rate and for a hot key. R2DBC stays at 0.5 ms.
  pgjdbc's limit no longer bites: it counts notifications, not writes.
- **Writes get faster:** writers reached about 6,000/s, against R2DBC's 3,900/s with `pg_notify` inside the write.
  Notifying is no longer part of the transaction.
- **PostgreSQL's CPU falls by up to about two thirds** (68 against 194 ms per 1,000 writes at 6,000/s). Every
  notification wakes every listening session, and there are far fewer notifications.

**What it needs: a writer's death counts as a gap.**

- A write committed and not yet announced is lost if its writer dies before sending, and nobody notices.
- So every instance tracks the last heartbeat it saw from every other instance; the heartbeats reach the others
  through the feed. A heartbeat silent longer than a timeout moves the epoch.
- The cases:
  - a crash: detected by the silence;
  - a writer cut off from the database: silent too, and it keeps its queue, sending once it reconnects;
  - a long pause: a needless but harmless gap;
  - a clean shutdown: the queue is sent first.
- The bound in that case: the heartbeat timeout (seconds), instead of the delivery delay. It holds only for the rare
  crash between a commit and its notification.
- General: it works for every store where the library sends its own messages (Redis's `PUBLISH`, own streams), not
  only for PostgreSQL.

**Not decided yet:** whether to build it, and so drop R2DBC; and the window (2 ms gives lower latency, 5 ms less
CPU; or adaptive, by the number of writing instances).

**pgjdbc's stream taken over: as fast as R2DBC (measured 2026-10-26).**

- How it works:
  - the listening connection is taken from the user's `DataSource` (HikariCP in the measurement, so through a pool's
    proxy);
  - pgjdbc runs `LISTEN`;
  - the listener then reads pgjdbc's own stream (`PGStream`) through its public methods (`receiveChar`,
    `receiveInteger4`, `receiveString`, `skip`), parsing notifications (`A`) and skipping every other message;
  - at the end, the connection is aborted (`Connection.abort`), not closed, so the pool evicts it.
- Reuse: authentication and TLS stay pgjdbc's, with whatever the `DataSource` is configured for. No bytes are lost at
  the handover, since pgjdbc's buffer is read as it is.
- Reaching the stream: `QueryExecutorBase.pgStream` is `protected`, with no getter, so it takes reflection on that
  one field. The executor is reached through `unwrap(BaseConnection.class).getQueryExecutor()`.
- Measured with the writes notifying inside their transaction, as with R2DBC:

| Listener (4 instances)   | 1,500 writes/s | 3,000 writes/s | 6,000 writes/s (reached) | hot key, 1,500/s | PostgreSQL CPU per 1,000 writes |
|--------------------------|----------------|----------------|--------------------------|------------------|---------------------------------|
| pgjdbc stream taken over | 0.4 / 0.6 ms   | 0.5 / 0.7 ms   | 0.5 / 0.8 ms (3,914/s)   | 0.4 / 0.6 ms     | 155–194 ms                      |
| R2DBC                    | 0.4 / 0.7 ms   | 0.5 / 0.8 ms   | 0.5 / 0.8 ms (3,873/s)   | 0.4 / 0.6 ms     | 156–198 ms                      |

  The figures are p50 / p99 arrival.

- So the limit was in pgjdbc's `getNotifications` path (`processNotifies`), not in PostgreSQL, the socket or the
  protocol.
- Taking over the stream gives R2DBC's latency with no dependency, no second configuration, and the exactness of
  notifying inside the transaction (no crash window, no tracking of writers' liveness).
- Costs:
  - reflection on one internal field, checked at startup with a clear error, and tested against the pgjdbc version
    in use;
  - one pool connection held per instance (to document, with HikariCP's leak detection);
  - transaction poolers still cannot carry `LISTEN`.
- Worth reporting upstream: a public way to read notifications without `processNotifies`' overhead.

**Decided (2026-10-26): R2DBC is ruled out. Sources of changes, by kind.**

| Source                                                                                        | Used                                                                                       | How                                                                                                                                                                                      |
|-----------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| PostgreSQL: `NOTIFY` inside the write's transaction, the listener taking over pgjdbc's stream | the PostgreSQL adapter's default                                                           | the listening connection from the user's `DataSource`; exact (no crash window), 0.5 ms; no dependency beyond pgjdbc                                                                      |
| a generic message bus                                                                         | stores without a native feed; or, optionally, to save PostgreSQL's CPU with many instances | the library sends after the commit, batched, numbered per sender, with heartbeats. Gap detection, including a writer's death, is in the core. A thin bus SPI: publish a batch, subscribe |
| a native feed                                                                                 | where a store has one (MongoDB's change streams, a binlog, DynamoDB Streams)               | an optional capability of the store SPI; it sees writes from outside the library too                                                                                                     |

Consequences, to build:

- **The PostgreSQL listener on pgjdbc.**
  - The adapter takes only the `DataSource`. `withListener(ConnectionFactory)` and the URL convenience go; listening
    is switched on without a second configuration.
  - The listener takes over one connection's stream.
  - At startup it checks the field it reaches through reflection, with a clear error if pgjdbc changed.
  - Its connection is aborted, not closed.
- **The pom:** `r2dbc-postgresql`, `r2dbc-pool`, and the managed Reactor, Netty and SCRAM versions go.
- **The experiments built on R2DBC** stay as recorded measurements, but their R2DBC code goes with the dependency:
  - `PostgresJdbcVersusR2dbcExperimentTest` and `PostgresR2dbcCeilingExperimentTest` are removed;
  - the listener experiment keeps the pgjdbc variants.
- **The README** documents one held pool connection per instance (and HikariCP's leak detection), and that
  transaction poolers cannot carry `LISTEN`.
- **Later:** the bus SPI and its first implementations. In-transaction `NOTIFY` with pgjdbc's own `getNotifications`
  is not offered, being limited to about 750 notifications a second.

**What follows: pluggable message buses (recorded 2026-10-26, not built).** When the library sends its own messages
after the commit, the transport no longer has to be the store. It can be a bus of the user's choice, as JetCache's
broadcast manager is: Kafka, NATS, RabbitMQ, Redis pub/sub, JGroups, a Hazelcast topic, or `LISTEN/NOTIFY` itself.

- **The bus SPI stays thin:** publish a batch of bytes, and subscribe. Optionally the bus reports a lost connection
  itself.
- **Gap detection is the core's job, whatever the bus.**
  - Every instance numbers its batches (a sequence per sender) and publishes heartbeats over the bus, carrying its
    last number.
  - A receiver that sees a number missing, or a sender's heartbeat silent, moves the epoch.
  - So even a bus that drops messages without a word (Redis pub/sub, core NATS) keeps our guarantee: no stale value
    beyond the delivery delay, and a loss always detected. That is what JetCache's broadcast lacks; Hazelcast does
    the same with its sequences per partition.
  - Order across senders comes from the versions in the messages, as now.
- **Two kinds of source, side by side:**
  - a store's native feed (change streams, triggers that notify, binlog) sees every write, including writes from
    outside the library;
  - a bus sees only the library's own writes, but is fast, cheap, and works for any store.
  - Writes from outside the library (a manual fix) reach the instances through a bus only after expiry. That is as
    with JetCache, and to be documented.
- **What it opens up:** a store without a native feed plus any bus gives every distribution mode, without the
  polling feed: MariaDB plus Redis pub/sub, MySQL plus Kafka, DynamoDB plus SNS.
- **It fits the thin SPI:** the store SPI is unchanged (a native feed stays an optional capability), and the bus is a
  second, equally thin SPI. Sequences, heartbeats, batching and gap detection are built once, in the core.
- **The source is chosen per cache, whatever the store (added 2026-10-29).** By default a store's own feed, else its
  scan (polled); a bus instead where the user configures one, also for a store that has a feed. One source per
  cache: a feed and a bus at once would work (the versions drop the duplicates) but serve no purpose beyond a
  migration. Why a PostgreSQL user would choose a bus over `LISTEN/NOTIFY`: transaction poolers cannot carry
  `LISTEN` (today a separate listener data source); `NOTIFY` goes through one queue for the whole server and
  serializes commits, and every instance holds a listening connection; a bus may already run anyway.
- **What a feed and a bus differ in.** Not in what they see, for PostgreSQL: its feed is the library's own too (the
  write and its `pg_notify` are one statement, no trigger), so a manual `UPDATE` is announced by neither; MongoDB's
  change streams do see every write. They differ in atomicity with the commit: `pg_notify` is part of the
  transaction (committed, announced), a bus publishes after the commit.
- **Open: an instance failing between its commit and its publish.** The write is stored and never announced. Sequences
  and heartbeats detect messages lost on the way, not messages never sent; the others notice the sender's heartbeat
  falling silent, but not which keys it wrote. Two ways, to be decided when the bus is built: an outbox (the message
  written in the same transaction as the write, forwarded by a relay: atomic again, at the cost of a second write
  and a relay), or revalidating what is held when a sender falls silent (no extra write, but all of it is checked,
  for every instance that stops, crashes or is merely partitioned).

### Redis adapters

*Decided 2026-10-26, settled and built 2026-11-01.*

Redis gets adapters. JetCache keeps Caffeine as L1 and nothing but Redis as L2 (Jedis, Lettuce, Redisson or Spring
Data Redis as the client), and keeps L1 consistent by Redis pub/sub on a best-effort basis: no versions, no replay, no
repair after a lost message. Redisson's `RLocalCachedMap` is the other comparison on Redis. Two points set us apart:
our guarantee on the same store, and more stores beyond it.

Sketch, to be settled against the thin SPI ("The thin SPI, versions in the core"):

- **Write and message in one Lua script:** compare the version, write the row (a hash: value, state, version, write
  time), then `XADD` to the cache's stream. The script is atomic, so the feed's order is the write order, and no write
  goes without its message.
- **The feed is a Redis Stream,** not pub/sub and not keyspace notifications (both fire and forget, no replay; see
  "The polling feed"). The listener runs `XREAD BLOCK` from the last ID it has seen, and the stream is trimmed with
  `MAXLEN ~`.
  - A gap is detected, not prevented: the stream was trimmed past the last seen ID, or its last ID is below ours
    after a failover. Either one means an epoch.
- **Durability:** replication is asynchronous, so a failover can lose acknowledged writes. That loss shows up as the
  gap above. `WAIT` is optional.
- **Cluster:** a script may only touch keys in one slot. A hash tag `{cache}` puts a whole cache
  in one slot, so the cache is not sharded. Several streams per cache (`{cache:i}`) can come later.
- **No native TTL,** as for every store (see "What a store must deliver").
- **Clients:** one internal Redis store over a small command interface (scripts by SHA, `XREAD`, `SCAN`), with one
  thin binding per client. Lettuce comes first (asynchronous, cluster support, Spring Boot's default), then Jedis and
  Redisson on demand.
- **When:** later. MongoDB and PostgreSQL come first (decided 2026-10-26). Not before the thin SPI (step 2 of the
  build plan), so the adapter is built once and against the target. The exact place in the order and a binding for
  Spring Data Redis are decided when Redis comes up.

**Settled 2026-11-01** (the sketch above stands where not changed here):

- **Layout:** per cache, in one slot (`{dc:<cache>}`): a hash per row (`…:r:<hash>`: key, value, state, version,
  write time), a sorted set of the rows by write time (`…:t`, for expiry, pruning and tombstones without a `SCAN`),
  and the stream (`…:s`). The control row and the heartbeat row are ordinary rows with the reserved `#` prefix.
- **A full `Store`,** not a `PrimitiveStore`: one Lua script per operation, so a batch is atomic and the version
  and the write time (`TIME`, microseconds) are assigned in the same step, like MongoDB's single writes (profile
  `redis`: assigning in the core's domain).
- **Trimming by age:** `XADD … MINID ~ <now − retention>`, the retention of tombstones; an instance falling further
  behind sees a gap. Not `MAXLEN`, which a write burst would turn into gaps under load.
- **Failover:** nothing beyond detecting the gap. A write lost by the failover leaves instances holding its version;
  the revalidation after the gap keeps a held value only at exactly the store's version and value
  (`InternalCore#confirmOrDrop`), so they drop it, as on MongoDB and PostgreSQL. `WAIT` is not built (see "Open work").
  To check in the failover tests: a write after the failover never gets the version of a lost one (a new primary's
  clock behind the old one's).
- **Eviction:** at start, `maxmemory_policy` from `INFO memory` (since 2026-11-01; `CONFIG GET` before, which managed
  services often block); an `allkeys-*` policy, or Dragonfly's `eviction` in its `--cache_mode`, is logged as a
  warning (rows may then vanish silently, profile `redis-hostile`), and the cache starts (user's choice: warn, not
  refuse). The requirement (`noeviction` or `volatile-*`, which never touch our keys without a TTL; Dragonfly not in
  `--cache_mode`) is documented.
- **Versions:** Redis 6.2 or later (`MINID`) and Valkey. Matrix: Redis 6.2 and latest, Valkey latest; a single server,
  a replica with Sentinel failover, a cluster with the cache in one slot.
- **Drivers:** one artifact, the drivers optional Maven dependencies (as for MongoDB and PostgreSQL), one
  `RedisAdapter` over one internal `RedisStore`, and one small entry class per driver (`LettuceRedis.of(client)`,
  `JedisRedis.of(jedis)`), so only the driver in use must be on the classpath; no overloads by client type, which
  would break compiling without the other drivers. A binding runs scripts (`EVALSHA`, `EVAL` on a miss) and the
  blocking `XREAD` on a connection of its own, and checks the server at start. Lettuce and Jedis first; Redisson and
  Spring Data Redis on demand. JetCache, for comparison (checked 2026-11-01): one artifact per client
  (`jetcache-redis` for Jedis, `jetcache-redis-lettuce`, `jetcache-redisson` since 2.7.0.M2, Spring Data since 2.6.0),
  each a full cache implementation of its own, with its own local-cache invalidation broadcast.

**Build steps** (agreed 2026-11-01), each green before the next:

1. The command interface and the Lettuce binding. **Built 2026-11-01:** `RedisDriver` (opaque, made by
   `LettuceRedis.of`), `RedisSession` (scripts by SHA with the full script once on `NOSCRIPT`, the server's
   description, stream readers on connections of their own), failures classified driver-neutrally
   (`RedisCommandException`). Each command bounded by the cache's timeout, also on a shared client; a connection that
   timed out is dropped and opened anew. Redis 6.2 wraps an error of a command a script called in its own
   ("ERR Error running script …: -OOM …"), so the code is looked for inside it too (matters for `READONLY`).
2. `RedisStore` without a feed. **Built 2026-11-01:** one Lua script per operation; versions as two exact Lua numbers
   (milliseconds, low 20 bits), since Lua's doubles hold 53 bits and a core version needs 63; every number stored
   with `%.0f`, as Lua's default keeps 14 digits; rows as hashes, indexed by write time in a sorted set of values and
   one of dead rows (reserved rows in neither); every write assigned like MongoDB's single writes; a schema marker
   (`{dc:<name>}:schema`). The store contract green on Redis 6.2, Redis 8 and Valkey 9 (a mutation of the version
   arithmetic caught).
3. The stream feed. **Built 2026-11-01:** every write and expiry appends an entry in its script (`XADD … MINID ~`,
   5 minutes, the core's grace period of tombstones), numbered by a counter the same script increments; a number
   skipped is a gap (entries trimmed before they were read, or lost with a failover), which a stream ID alone would
   not show. One reader per driver (`RedisFeed`) reads every subscribed stream with one `XREAD BLOCK` (1 s) on a
   connection of its own, its commands bounded by a fixed 10 s (as MongoDB's watcher); a subscription starts at the
   stream's position taken in one script, so it misses nothing while the reader picks its stream up. A failed read
   is a loss for every subscription; the first `resume` opens a new connection; a resume while delivering (the
   heartbeat's suspicion) replaces the connection and tells no one of a loss. The change feed contract green on all
   three images (a mutation of the gap check caught).
   **Found:** Lettuce works at least once by default: after a connection reset it reconnects by itself and sends
   again what was sent and not answered. For the reader that is harmless (the read is repeated from the same
   position), so a reset is no loss with Lettuce (the contract's loss is simulated by closing the reader's
   connection). For a write it is not: a script that ran before the reset runs again, and a conditional write then
   finds its own result and reports a conflict although it applied (an advance is applied twice, at two versions).
   A timeout closes the connection first, so only a reset between running and answering does it. **Decided and built
   2026-11-01:** a request ID per call of `write` (a UUID): the script keeps its result under
   `{dc:<name>}:request:<id>` for a minute and answers a request found there from it, writing nothing, so a write is
   applied at most once whatever the client library sends again (rather than Lettuce's client-wide `replayFilter`,
   which is the user's). A retry by the core is a new call, a new ID. Maintenance needs none (run again, it only
   maintains once more). Tested by sending a request twice; without the kept result the two replay tests fail. Under
   a `volatile-*` eviction policy a kept result may be evicted early, which only reopens this rare case.
4. The core suites on Redis. **Built 2026-11-01:** core, distribution, recovery, Caffeine parity and the property test
   (four seeds, faults: a gap, round trips slowed by a proxy) on Redis 6.2, Redis 8 and Valkey 9, beside the binding,
   the store's own tests and both contracts: 465 tests, 63 skipped (21 per image: those needing the in-memory store's
   faults, the parked repair of loads racing `invalidateAll`, the contract test of a conditional store), green twice,
   about 3.5 minutes. The backend's barrier (`RedisFeed.barrier`) passes once every subscription of the stream has
   handed its listener the stream's last entry; a subscription's position moves only after its listener ran.
5. Failover (Sentinel; a lost write, a new primary's clock behind), the cluster with the cache in one slot, the
   eviction warning. **Built 2026-11-01, without the cluster:** the eviction decision tested (an `allkeys-*` policy
   warned of, the cache still starting; `volatile-*` not). A primary, a replica and one Sentinel per image (Redis
   6.2, Redis 8, Valkey 9), each node on a free host port published as the same port, Lettuce's resources mapping
   every address Sentinel reports to `127.0.0.1` with its port. Two caches ride out a failover; a write the failover
   loses is dropped by both, and the next write gets a higher version. A write is lost by running the store's write
   script with replication switched off (`redis.set_repl(redis.REPL_NONE)`): pausing the replica's container does
   not lose it, as the kernel keeps taking the replication stream and the replica applies it once resumed (found:
   the first version of the test kept the "lost" write). Not tested: a new primary's clock behind the old one's
   (the nodes share the host's clock); a write after such a failover may get a version below a lost one, which a
   holder drops anyway (a message below its version is checked against the store, a revalidation keeps only the
   store's exact version); only an exactly equal version with another value would be kept, which needs the same
   millisecond and the same low bits on both primaries. 474 tests green, about 5 minutes.
   **The cluster deferred (2026-11-01, user's choice: later).** It adds no guarantee (a cache lives in one slot
   anyway; Sentinel covers availability), and costs: an `XREAD` cannot span slots (`CROSSSLOT`), so the shared
   reader becomes one per cache (a thread and a connection each) or one per node (following slot moves on
   resharding); a second Lettuce entry (`LettuceRedis.of(RedisClusterClient)`, another connection type); a topology
   of at least three primaries announcing reachable addresses. The adapter refuses a cluster until then.
   **Superseded 2026-11-01:** the user asked for the cluster after all; built as item 11.
6. The Jedis binding, the contract suites over it. **Built 2026-11-01:** Jedis 8 (`redis.clients:jedis`, optional),
   `JedisRedis.of(RedisClient)` and `JedisRedis.of(RedisSentinelClient)` (the current primary's pool). A command
   borrows a pooled connection, runs under the cache's timeout as its socket timeout, restored before it goes back;
   one that timed out or broke goes back broken. Commands through Jedis's `CommandObjects` for the connection's
   protocol (RESP2 or RESP3); a script's Lua false read as nil either way. The server-error classification moved to
   `RedisCommandException`, shared by both bindings. The binding tests and both contracts run over Lettuce and Jedis
   on every image. **Found:** Jedis 8 brings `slf4j-api` 1.7, which broke the tests' SLF4J 2 bridge (pinned in this
   build's `dependencyManagement`); Jedis waits for a blocking command (`XREAD BLOCK`) with no socket timeout (its
   client-wide one for blocking commands), so the reader has a watchdog disconnecting a connection that did not
   answer within block time and timeout (the first run hung there); Jedis's typed stream reads decode fields as
   UTF-8, so stream entries are text in both bindings (the store writes nothing else into them); a pool failing to
   take a broken connection back threw over the command's own failure (now given back quietly). Sentinel refused a
   failover right after another (`NOGOODSLAVE`, its view of the new replica stale): the tests ask again. All Redis
   suites: 660 tests, 66 skipped, about 6 minutes; the Sentinel suites green twice more after the fix.
7. The Redisson binding (decided 2026-11-01, built after Lettuce and Jedis, before any demand: its own retries,
   3 by default and possibly past the cache's timeout, put the request IDs to a real test). No Spring Data Redis
   binding (decided 2026-11-01): Spring Data's `RedisConnectionFactory` sits on Lettuce or Jedis, and Redisson has its
   own Spring Data connector, so a Spring application passes the client underneath (`LettuceConnectionFactory`'s
   native client, Jedis's client, or its `RedissonClient` bean). **Built 2026-11-01:** Redisson 4.8 (optional),
   `RedissonRedis.of(RedissonClient)`, a single server or one behind Sentinel (a cluster configuration refused).
   Commands through Redisson's async API, bounded by the cache's timeout and cancelled after it; scripts on the
   primary, their replies decoded by the type each script now declares (`RedisScript.Reply`: array, integer, bulk),
   which Lettuce and Jedis ignore; Redisson's typed exceptions classified directly. The contracts passed at once, so
   it decodes the nested script replies as the others do. **Found:** Redisson replaces a connection the network
   silently stopped carrying only when its own ping fails (`pingConnectionInterval`, 30 s by default), and offers no
   way to drop one: commands on it time out meanwhile, within the cache's bound (documented, a shorter interval
   advised; the binding tests wait up to 10 s for recovery and ping every second); a server it cannot reach fails as
   a timeout, as it retries past the bound.
8. The version matrix (agreed 2026-11-01), as for MongoDB and PostgreSQL: each major version's first release and its
   latest, Redis 6.2, 7, 8 and Valkey 7.2, 8, 9. A first release runs the suites where versions differ
   (`RedisCompatibilityTests`: the three bindings, both contracts over each, the store's own tests), the latest every
   suite (`RedisServerTests`) and the failover behind Sentinel, which also runs on Redis 6.2.0. Valkey 7.2.4 was never
   published as an image: 7.2.5 stands for it. Two matrix groups, Redis and Valkey, about 10 minutes each in
   parallel, green: per latest image 280 tests (23 skipped), per first release 192 (3 skipped).
9. Dragonfly, chunking and declared keys (2026-11-01). A trial on Dragonfly 2.0.2 passed everything but two things:
   tests setting `maxmemory-policy` (Dragonfly has none; its eviction is `--cache_mode` at start), and a batch of
   25,000 writes, one script of 250,000 arguments, which Dragonfly refuses (Redis takes it, and runs nothing else
   meanwhile). **Built:** reads and writes in chunks of 1,000 keys per script (a read's later chunks measure ages at
   its first chunk's instant; each write chunk a request of its own, a failure after the first leaving the outcome
   unknown). **Decided and built (option A of three):** every script declares every key it touches, as Redis
   documents and Dragonfly enforces (it refuses undeclared keys unless started with
   `--default_lua_flags=allow-undeclared-keys`, a server-wide default that would lock more broadly for all scripts):
   maintenance in two steps, the candidates read from the sorted sets, then a script per operation with those rows
   declared, each checked again before acting (still due, not hidden, still beyond the size), so it stays idempotent
   across instances; one more round trip per maintenance batch, on every server alike, which also prepares the
   cluster. Rejected: requiring the flag (C), and flagging only the maintenance scripts (`#!lua flags=…`, Redis 7
   syntax that 6.2 rejects: two versions of each script, B). **Built:** the eviction policy from `INFO memory`
   (above); Dragonfly recognised (`dragonfly_version`, supported by the Redis version it implements, 7.4). Matrix:
   Dragonfly 2.0.0 (the compatibility suites) and 2.0.2 (every suite), on its defaults, single server only (no
   `redis.set_repl` for the lost-write failover test, its Sentinel support young). Green: Redis, Valkey and Dragonfly
   groups, about 10 minutes each in parallel.
10. Benchmark and the remaining setups (2026-11-01). **Benchmark** (`RedisBenchmarkExperimentTest`, single servers in
    local containers on Docker Desktop): per store call about 0.2–0.3 ms through each library (Redis 8: a read from
    the store 0.19–0.23 ms, a put 0.26–0.29 ms, propagation to another instance 0.30 ms p50); under load Lettuce
    carries about 40 % more (8 threads, 80 % gets: 62,900 ops/s against 43,700 with Jedis and 47,200 with Redisson; one
    hot key on two instances 101,500 against 72,500 and 77,500), as it multiplexes one connection; Valkey 9 as
    Redis 8; Dragonfly 2.0.2 about a third of Redis (18,300 ops/s, `getAll` of 100 3.1 ms against 0.6, 45 µs of server
    time per script against 16–22), which this setup cannot tell from its strengths on many cores. A `putAll` of 100
    takes about 16 ms on every library and server alike: the Docker Desktop stall above (the server spends 16–22 µs per
    script on average); to confirm on Linux or a native server. **Tested since:** Sentinel through Jedis and Redisson
    (their address mappers: Jedis's `hostAndPortMapper`, Redisson's `NatMapper`), and a restart with persistence (every
    value kept, both caches going on) and without (every row lost, both caches dropping what they held at the next
    entry's restarted number, then going on), on Redis and Valkey through Lettuce. **Found:** right after a failover
    the new replica resynchronises with its link down; a test writing then and failing over again lost its own value
    (the caches answered "absent", correctly): the tests now wait for the replica in sync before a failover. **Not
    tested** (documented in `RedisAdapter`): Dragonfly's cluster modes (its emulated mode, a single server answering as
    a cluster, may be refused needlessly if it reports cluster mode: to probe), replication without Sentinel,
    Dragonfly with replicas, TLS and authentication, managed services, other servers speaking the protocol.
    **Rerun 2026-11-03** (after the cluster, the CROSSSLOT split, `SCRIPT LOAD` on `NOSCRIPT`, READONLY, Kvrocks),
    p50 per store call and 8 threads at 80 % gets:

    |                                          | `getIfPresent` | `put`  | 1 hot key    | 10 hot keys  |
    |------------------------------------------|----------------|--------|--------------|--------------|
    | Redis 8, Lettuce                         | 261 µs         | 323 µs | 93,781 ops/s | 62,680 ops/s |
    | Redis 8, Jedis                           | 175 µs         | 263 µs | 58,836 ops/s | 43,601 ops/s |
    | Redis 8, Redisson                        | 206 µs         | 304 µs | 68,547 ops/s | 45,051 ops/s |
    | Valkey 9, Lettuce                        | 193 µs         | 293 µs | 92,237 ops/s | 58,667 ops/s |
    | MariaDB 13 (after step 6's first change) | 251 µs         | 489 µs | 21,631 ops/s | 47,093 ops/s |

    No regression: ten hot keys as on 2026-11-01 (62,900, 43,700, 47,200), one hot key 8–19 % lower (101,500,
    72,500, 77,500), within what the order of back-to-back runs moves. `putAll` of 100 still ~16 ms everywhere (the
    Docker Desktop stall). **Dragonfly 2.0.2 unstable here:** the same scenario in three runs gave 330, 8,689 and
    14,826 ops/s (one hot key) and 11,414, 9,005 and 3,747 (ten), its L1 hit rate 90–94 % (others 100 %), 67 µs of
    server time per script (Redis 16–23) and 958 µs per `XREAD` (Redis 6); the image is native arm64. **Traced (the
    user's request, 2026-11-03): Dragonfly's locking per key across its threads.** Fewer threads helped
    (`--proactor_threads=2`: 24,862 and 29,926 ops/s, 28 µs per script) but four were worse than two (23,827, 42
    µs): not starvation alone. Each script touches several keys (the row, the stream, the counter), which Dragonfly
    shards over its threads by hash and locks one by one, a transaction across threads for every write, queued on a
    hot key. **`--lock_on_hashtags`** locks by hashtag, and a cache's keys share `{dc:<keyspace>}`: one hot key
    94,669 ops/s, ten 58,734, L1 hit rate 100 %, 4.7 µs per script, a put 317 µs (691 before), as on Redis (BullMQ
    advises the same for its scripts). With `--cluster_mode=emulated` too, the plain client is refused, as it should
    be. **Built:** `RedisAdapter` advises the flag (correct either way: a script stays atomic); the matrix keeps
    Dragonfly on its defaults and adds `Dragonfly_2_latest__LockOnHashtags` (every suite: 346 tests, 30 skipped,
    green); the benchmark measures Dragonfly both ways; `RedisTestServer` takes Dragonfly's flags.
11. Keyspace, discriminator and the cluster (2026-11-01, user's choice: support the cluster, every library and
    server). **Keyspace and discriminator,** as on MongoDB and PostgreSQL: `RedisAdapter.newBuilder(driver, keyspace)
    .withDiscriminator(…)` (default `default`); keys `{dc:<keyspace>}:<discriminator>:…`, so a keyspace's caches share
    one slot, and caches of other keyspaces spread over the nodes (layout marker 2). **The feed:** an `XREAD` cannot
    span slots (`CROSSSLOT`), even on one node, so one reader per keyspace in a cluster, one per client otherwise
    (`RedisSession#clustered`, the route passed on subscribe). Sharing a thread across readers was asked for: reads
    are asynchronous where the library allows (Lettuce's futures, Redisson's `RFuture`, both bounded by
    `orTimeout`), the answer handed to a shared pool; Jedis blocks a thread per read in flight (a cached pool). A
    keyspace costs a connection, a thread only on Jedis. **Bindings:** `LettuceRedis.of(RedisClusterClient)` (one
    connection type for both, commands through `RedisClusterAsyncCommands`; Lettuce routes by key, follows redirects,
    and refreshes adaptively by default since Lettuce 7); `JedisRedis.of(RedisClusterClient)` (a connection from the
    pool of the slot's node, given back by `close()`; a `MOVED`/`ASK` answer refreshes Jedis's view and the command
    goes once more, as nothing ran; a reader holding a connection to the old owner gives it back);
    `RedissonRedis.of` accepts a cluster configuration (Redisson routes by first key, `INFO` from a primary). `MOVED`
    and `ASK` count as unavailable (nothing applied, retryable) where a library passes them on. A plain client of a
    cluster node is refused at store creation (it would reach that node's slots only). **Tests:** `RedisCluster`
    (three primaries with a replica each, `redis-cli --cluster create` by container IPs, every address mapped to
    `127.0.0.1` by each client; Dragonfly: three nodes configured by `DFLYCLUSTER CONFIG`, or one in
    `--cluster_mode=emulated`), `RedisClusterTests` beside each Sentinel entry and for Dragonfly: both contracts and
    the failover tests through each library, core, distribution and recovery through Lettuce, and a new failover
    test, the cache's slot moving to another primary while a writer writes (`MIGRATING`/`IMPORTING`, `MIGRATE`,
    `SETSLOT NODE`). The failover tests now run on a `RedisTopology` (Sentinel or cluster). Not on Dragonfly: its
    failover and slot moves are the control plane's work. Green: Redis 6.2 latest, 8 and Valkey 9 clusters (241 tests
    each, 23 skipped), both Dragonfly clusters (9 more skipped: the failover tests); Redis 8 and Dragonfly single and
    Sentinel suites after the reader restructuring.
12. Dragonfly 1.x (2026-11-01, user's question "why not v1.x"). Probed: 1.0–1.2 lack `XADD … MINID`, 1.3 lacks
    `XREAD` (the feed failed for good, the cache started anyway), 1.4 has every stream command the store uses; before
    1.7 Dragonfly reports `dfly_version` (not `dragonfly_version`) beside Redis 6.2.11, and in `--cache_mode` only
    `cache_mode:cache` (no `maxmemory_policy`). **Built:** a probe at store creation (`RedisScripts.PROBE`: `XREAD`,
    `XREVRANGE`, `XADD … MINID` in a script on a scratch stream, deleted again) refuses a server lacking one, whatever
    version it reports; both Dragonfly fields recognised. Matrix: Dragonfly 1.4.0 (compatibility suites; the lost
    script test skipped, no `SCRIPT FLUSH` before 1.7), 1.40.2 (every suite, both cluster modes), 1.3.0 (refused,
    through each library). Found on the way: Jedis's Sentinel client failed to build right after Sentinel logged its
    monitor ("All sentinels down"); the test topology builds it again until it does. Green: every Dragonfly 1.x entry,
    Redis 6.2.0 with the probe.
13. Aligned with the other adapters' tests (2026-11-02, user's choice of four gaps). **Built:** (1) the stream trimmed
    (`XTRIM MINID`) past a cache held back on its reader: a gap, after which the changed value is found (as MongoDB's
    oplog rolling over); (2) on the shared reader, a listener failing leaves the others undisturbed, and a cache slow
    to apply (a value deserialised in 2 s, `UPDATE` mode) holds up no other (as PostgreSQL's and MongoDB's); both in
    `RedisFeedTests`, on single servers and clusters; (3) the primary killed (`docker kill`, no handover) behind
    Sentinel and in the cluster, through each library, the node started again as a replica (`RedisTopology#kill`,
    `#revive`); (4) a replica refused at store creation (`INFO replication` role; a replica accepting writes,
    `replica-read-only no`, would keep them alone), through each library behind Sentinel; cluster clients exempt
    (they send writes to primaries). **Found:** Jedis's cluster view was refreshed on redirects only, so after a
    primary died its cache never recovered (Jedis's own executor refreshes on connection failures; the binding
    bypasses it): now refreshed after a connection failure or timeout as well, the command not sent again. Sentinel
    kept a stale entry of a revived node (`:<port>`, no address), which later failovers picked and timed out on: the
    test topology resets Sentinel after a revive (`SENTINEL RESET`, as its docs advise after topology changes).
    Redis 6.2.0's Sentinel never registers the old primary as a replica after the switch, so never converts it when
    it returns; under the full matrix's load the topology then stayed broken (Sentinel naming a replica as the
    primary): the kill test is skipped on 6.2.0 (`RedisTopology#revives`), and runs on every later release. The
    replica refusal is retryable (decided 2026-11-02): behind Sentinel a replica reached at store creation is a
    failover in progress. A manual cluster failover gives up silently when the replica does not catch up in time
    (found twice under the matrix's load): the test topology asks again every few seconds.
14. The setups marked "not tested", three of them tested (2026-11-02, user's choice). **A lost write from a clock
    ahead:** the old primary's version floor raised by an hour (its script's `floor`, the write time and the stream's
    trimming left alone), so every write after the failover gets a lower version than the lost one; every cache drops
    the lost value and takes the later, lower writes, behind Sentinel and in the cluster through each library (the
    nodes share the host's clock, so a container's clock cannot be set). **A restricted user:** an ACL user with only
    the adapter's commands (its own, those its scripts call, which Redis checks against the user too, and the client
    libraries' handshakes) on `{dc:*}`, both contracts through Lettuce and a cache pair through each library, on
    every single server; the permissions are documented in `RedisAdapter`. Dragonfly takes no subcommand rules
    (`+client|setname`), so `CLIENT` as a whole there, and no `reset` in `ACL SETUSER`. **MongoDB: a batch the primary dies under**
    (`MongoFailoverTest`, 20,000 keys rewritten, the primary killed 100 ms in): every key old or new in the store,
    both caches agreeing with it, whether the driver carried the batch over or it failed as outcome unknown. Green:
    Redis 8 (Sentinel, cluster, single server), Redis 6.2 and Dragonfly 2 single servers, MongoDB 9 three-node.
15. Garnet (2026-11-02, a trial; KeyDB left out, its development stalled). Garnet 2.2.5 reports Redis 7.4.3 but runs
    no scripts on its defaults ("Lua scripting support disabled") and, started with `--lua`, has no streams (`XADD`,
    `XREAD` unknown, also from a script). Both refused at store creation by the probe, through each library; the
    refusal now names both requirements ("Lua scripts calling XREAD, XREVRANGE and XADD with MINID"). Garnet is not in
    the matrix (decided the same day): the case it stood for, a server running no scripts, is tested on every single
    server with users instead (`RedisAclTests`, a user without `EVALSHA` and `EVAL`, refused at store creation through
    each library); a stream command missing in a script is covered by Dragonfly 1.3.0 and Kvrocks 2.15.0. Its docs list every stream command
    as not supported, with no reason or roadmap given. A further gap the probe cannot see: Garnet runs a script as a
    transaction (its keys locked) only with `--lua-transaction-mode`, off by default; otherwise a script is not
    atomic, which every write script here relies on. Should Garnet gain streams, or be wanted without them (a polled
    store), it would need that flag required and checked, not only the probe.
16. Managed services (2026-11-02, read from their documentation, not run against them). Amazon ElastiCache
    Serverless: Lua, `XADD`, blocking `XREAD`, `XREVRANGE`, `INFO` supported (`SCRIPT FLUSH` a no-op); blocking
    timeouts, `INFO` sections and the eviction policy not documented. Azure: Azure Cache for Redis (being retired)
    disables `CONFIG`, `ACL` and others (none we use), defaults to `volatile-lru` (sparing our keys), Lua implied
    by its settings; Azure Managed Redis's pages say nothing of Lua, streams or eviction, but its Enterprise cluster
    policy refuses commands across slots (`CROSSSLOT`) behind one endpoint. Upstash: Lua atomic by default (a global
    lock), `XADD … MINID` and `XREAD BLOCK` documented, eviction off by default (its own policy when on,
    "optimistic-volatile", may evict our keys), $0.20 per 100,000 commands on pay-as-you-go: the reader's blocking
    read about every second, about 86,400 a day per keyspace and instance (some $5 a month), timed-out reads' billing
    not documented. **Built:** the shared reader splits by keyspace on `CROSSSLOT` (`RedisFeed#split`: each
    subscription moves with its position, nothing missed or reported; the driver's later subscriptions go per
    keyspace at once), tested with a driver refusing reads across hash tags (`RedisSlotEnforcingDriver`) on a single
    server and in the cluster; the services' notes in `RedisAdapter`; `RedisManagedServiceTest`, both contracts, the
    feed tests and the core suite against a URI given (`-Dredis.external`, `-Dredis.external.cluster`), the run's
    keys deleted after it (test cache names now carry a run id), skipped without the URI; tried against a local
    Redis with a password (196 tests, no keys left). Open: running it against the services themselves (needs accounts).
17. Kvrocks (2026-11-02, a trial on 2.17.0, Apache's server on RocksDB, on disk). It reports Redis 7.0.0 and its own
    `kvrocks_version` (recognised as "Kvrocks"), passes the probe, runs every command the scripts use and blocking
    `XREAD`, reports no eviction policy (nothing to evict), keeps a failing script's earlier writes as Redis does.
    **Found and fixed:** Kvrocks caches no script `EVAL` runs (only `SCRIPT LOAD`), so every call would have missed
    by digest and sent the script in full, two round trips per write: on `NOSCRIPT` every binding now loads the
    script where the key is served (`SCRIPT LOAD`; Lettuce's cluster client on every node, Jedis and Redisson by key)
    and runs it by digest again, falling back to `EVAL` where loading is refused or the script is still missing; a
    failing script's reply on Kvrocks (`ERR running script …`, not Redis's `Error running script`) is now classified
    as a script failure (outcome unknown). Tests skip what Kvrocks lacks: `maxmemory-policy`, the restart with
    Redis's persistence flags, users (`ACL`; Kvrocks has a password and namespaces). Matrix: Kvrocks 2.17.0, every
    suite (340 tests, 82 skipped). **Releases and modes (same day, user's choice: a matrix of its own and the modes as
    robust as the others):** images exist from 2.7.0; before 2.15 they report Redis 4.0.0 (refused by the version),
    2.15 reports 7.0.0 but refuses an approximate `MINID` (refused by the probe: a refusal test), 2.16.0 is the first
    working release (compatibility suites), 2.17.0 the latest (every suite). Behind Sentinel (Redis's, monitoring two
    Kvrocks nodes, the replica given its primary by IP, `slaveof` one argument): the failover, the primary killed and
    revived, the replica refused, through each library; the lost-write tests skipped (no `redis.set_repl`). As a
    cluster of three primaries with a replica each, which Kvrocks runs only by a pushed layout (no gossip, no failover
    of its own): `RedisCluster.Kind.KVROCKS` acts as its controller (node IDs by `CLUSTERX SETNODEID`, the layout by
    `CLUSTERX SETNODES` under a version, a failover and a kill by the roles swapped in a new layout, a slot moved by
    `CLUSTERX MIGRATE` and `SETSLOT … NODE`), both contracts, the core and feed suites, failover, kill, revive and the
    slot moving, through each library. **Found:** Kvrocks 2.17.0 crashed (segmentation fault in
    `Storage::LatestSeqNumber`, from `ROLE`) when asked `ROLE` while it resynchronised as a demoted replica; the
    adapter never sends `ROLE` (it reads `INFO replication`), the test topology now does the same; anything else
    sending `ROLE` then would crash such a node (worth an upstream report, the user's call). Kvrocks's replicas refuse
    `SCRIPT LOAD` (`READONLY`), which Lettuce's cluster client sends to every node: the load now goes to the primary
    serving the key (`LettuceConnection#run` with a key), and any refusal of it falls back to `EVAL` in all three
    bindings. Green: the Sentinel entry four runs in a row, the cluster entry (251 tests, 29 skipped). Not tested:
    Kvrocks's own controller (`kvrocks-controller`), only its effect.
18. Dragonfly's modes, as robust as the others? (2026-11-02, user's choice; tried, partly kept.) **Behind Sentinel:**
    Dragonfly does not document Sentinel as supported (its HA is the Dragonfly Operator, or `REPLICAOF NO ONE` by
    hand), though it works with Redis's Sentinel in principle (replica by `--replicaof`, failover, conversion of the
    old primary, kill and revive all seen by hand). In the test sequence a killed primary was sometimes not failed
    over: Sentinel found "no good slave", the replica answering its pings too late while its primary was gone, and
    the restarted, empty node became primary again, the replica following it. Not in the matrix. **Found on the way,
    a bug of ours, fixed:** after a failover the Lettuce binding stayed on the demoted primary, every write refused
    with `READONLY` and the cache's store guard refusing calls; Redis's Sentinel closes a demoted primary's client
    connections, Dragonfly does not: `LettuceConnection` now drops a connection answered `READONLY`, the next
    command reconnecting to the primary Sentinel names. **A cluster with replicas:** every operation works by hand
    (replicas named in `DFLYCLUSTER CONFIG` and started by `REPLICAOF`; a planned failover by `REPLTAKEOVER`, which
    locks the old primary until it is told to follow, through `redis-cli`, as Lettuce cannot even connect to a node
    answering `LOADING`; a kill by `REPLICAOF NO ONE` and a new layout; a revive by `REPLICAOF`; a slot moved by a
    `migrations` entry, then the final layout once `SLOT-MIGRATION-STATUS` says `FINISHED`), and the tests can play
    the operator (`RedisCluster.Kind.DRAGONFLY_REPLICATED`, kept, no matrix entry). But after a takeover Lettuce's
    cluster client found no usable view for over a minute: its topology refresh failed ("Cannot determine own
    partition", a node's `CLUSTER NODES` without itself, at some moment of the takeover), also when forced once no node
    answered `LOADING` any more (a bounded experiment). **Checked further (same day):** (1) `CLUSTER NODES` polled
    every 50 ms through a takeover: the old primary answers `LOADING` for about 1.3 s, then, following the new
    primary, lists only it, without itself (no `myself`), until the controller pushes it the new layout (about 3 s
    here). Redis never answers so; a protocol deviation of Dragonfly's, which makes Lettuce's refresh throw, and
    worth reporting to Dragonfly (the user's call). (2) The failover tests through each library alone: Redisson
    rides out the failover, the kill and the slot moving (seconds each); Jedis does not (its slot cache stays on the
    old primary, `MOVED` on every command although the binding asks it to refresh after each, the store guard
    refusing calls for over a minute), nor does Lettuce. So two of three libraries fail to recover from Dragonfly's
    transient state, which a few seconds of it would not explain alone: their refreshes are strict (Lettuce discards
    a refresh with a view lacking itself) or not repeated soon enough (Jedis). The Dragonfly
    cluster without replicas stays as tested before (contracts, core suites; green again). **Support levels stated
    plainly** (`RedisAdapter`): Kvrocks behind Sentinel is tested and green but not documented by Kvrocks either (its
    HA is the cluster with a controller); Dragonfly behind Sentinel is not supported; failover inside a Dragonfly
    cluster is not supported.
19. Pika and Tendis (2026-11-26, the user's question): neither runs the adapter, and neither is worth a port. Both
    keep their data in RocksDB, a place Kvrocks fills with the full adapter. **Pika 4.0.2** (probed, native arm64
    image): no scripts at all (`ERR unknown command "eval"`, `"script"`); streams (`XADD … MINID`, `XREAD BLOCK`) and
    `WATCH`/`MULTI`/`EXEC` work. A transaction cannot take the place of the scripts: a command inside it cannot use an
    earlier one's result, so neither the version from `TIME` nor the entry's number from the counter can be written,
    and watching the counter would serialise a cache's writes across instances. **Tendis 2.8.4** (from its sources;
    its amd64-only image crashes under emulation here): `EVAL`, `EVALSHA` and `SCRIPT LOAD` exist, streams do not (no
    stream commands or tests in the repository), so it could only be polled, a second Redis store for one server.

### MariaDB and MySQL: dialects of one store, an adapter each

*Decided 2026-11-02, built 2026-11-02 to 2026-11-03.*

The question: own adapters for MariaDB and MySQL, or dialects of the JDBC store, given that the JDBC store already
does without what MariaDB could offer (`RETURNING`, sequences, a native upsert)? A store of its own is justified here
by a capability the shared path cannot use; PostgreSQL got one for two: a native feed (`LISTEN`/`NOTIFY`) and
versions assigned in one statement (`RETURNING`, about twice the throughput on one hot key). Neither MariaDB nor
MySQL has a feed reachable through JDBC (the binlog needs external CDC), so both stay polled whatever the adapter;
what remains are performance gains, unmeasured: a one-statement upsert (`ON DUPLICATE KEY UPDATE`, both), versions
assigned by the store (MariaDB only, `UPDATE … RETURNING` from 13.0; MySQL has neither `RETURNING` nor sequences). By
the complexity budget (a mechanism only for a guarantee or a measured gap), no store of their own.

**Decided:**
- **One internal store, dialects:** `JdbcStore` stays the store, parameterised by a dialect (the types of bytes and
  times, the time now, and what a benchmark may later justify: a native upsert, assigned versions on MariaDB 13+, as
  dialect capabilities, not separate stores). Versions stay the core's, conditional, as now (profiles `mariadb`,
  `mysql`: conditional).
- **A public adapter per database:** `MariaDbAdapter` and `MySqlAdapter`, each with its documentation (supported
  versions, polling, replication caveats) and its tested matrix, choosing its dialect itself, not by the product name
  behind the user's back; a data source of another product refused at the start, naming the right adapter.
  `JdbcAdapter` and the untested standard dialect go (then unreleased: no deprecation needed). Another database
  (SQL Server, Oracle, H2) gets a dialect and an adapter only on demand, tested.
- **MySQL's caveats documented:** changes polled (the poll interval, not milliseconds); committed writes lost on a
  failover unless semi-synchronous replication (`AFTER_SYNC`) or Group Replication; Galera's known anomalies stay
  documented for MariaDB (above).

**Build order:**
1. **MySQL trial:** MySQL images in the JDBC matrix (8.0, 8.4 LTS, the latest 9.x), the store and change scan
   contracts and the core suites under polling, the MariaDB dialect chosen for "MySQL" as a first guess; what differs
   (error 1093 on a subquery of the table written, error codes, isolation) fixed in a dialect of its own.
2. **The split:** `MariaDbAdapter`, `MySqlAdapter` in the `jdbc` package over the package-private `JdbcStore`,
   `JdbcAdapter` and the standard dialect removed, tests and documentation moved; the product check at the start.
   **Built (2026-11-03):** `MariaDbAdapter` and `MySqlAdapter` (public, the same builder: table name,
   discriminator) over `JdbcStore`, whose `Dialect` (`MARIADB`, `MYSQL`, the same SQL for now) carries the product,
   its adapter's name and its floor. The schema's check reads `SELECT VERSION(), @@server_id`: the product told by
   the version string (MariaDB's names itself; not the driver's product name, which Connector/J gives as "MySQL"
   whatever it reaches), the other product refused naming its adapter, a version below the floor (MariaDB 10.2,
   MySQL 5.7) refused. Javadoc per adapter: polling, the refusals, failovers (lost writes dropped by the
   server-identity check; MySQL's semi-synchronous `AFTER_SYNC` loses none; Galera unsupported). Tests pick the
   adapter by `-Djdbc.image` (`JdbcTestDatabase.adapter`), the failover topology by its own image; new: the other
   product's adapter refused, versions parsed. Green: the JDBC suites (49) on MariaDB 11.8 with `utf8mb4` and
   MySQL 8.4, the failover test on both.
   **Driver floors tested 2026-11-05** (each adapter's suites on the latest image, the first release of each driver
   major and bisected where it failed): MongoDB driver 5.2 (5.0 and 5.1 lack API the adapter uses), pgjdbc 42.7.6
   (42.7.5 and older hang on concurrent size pruning, below 42.3.1 it does not compile), Lettuce 7.8 (7.0 to 7.7
   fail about half the suites, "script marker failed"; the test classpath needs one Netty version for all three
   clients), Jedis 8.0, Redisson 4.0, MariaDB Connector/J 3.0 on MariaDB and 3.1 on MySQL (3.0 refuses MySQL 8.4's
   `caching_sha2_password`), MySQL Connector/J 8.0.31 (the first release of `com.mysql:mysql-connector-j`). Connector/J
   8 and 9 failed two robustness tests at first: they report a killed session and a silent connection both as "No
   operations allowed after statement closed." (SQLState S1009), which `JdbcStore` took as a plain failure, a write
   that may have landed then certainly not applied. Fixed driver-neutrally: a failure the exception does not explain
   is a timeout if it waited the whole timeout, and a connection lost if the connection is no longer valid
   (`Connection#isValid`, asked only then, before the connection goes back); both branches mutation-checked.
   **Drivers: strict plus one (the user's decision, 2026-11-03).** MariaDB through MariaDB Connector/J only (MySQL
   Connector/J refused by its driver name: neither Oracle nor MariaDB supports that pairing); MySQL through MySQL
   Connector/J or MariaDB Connector/J (MariaDB supports it, and its LGPL licence is why users pick it over the GPL
   Connector/J). A driver of another name (a wrapper such as AWS's) is taken, untested. Failures are classified by
   the server's error, not the driver's mapping of it: SQLState classes 08 (connection lost), 40 (rolled back),
   23 (duplicate) and the shared codes 1213 (deadlock), 1205 (lock wait timeout, SQLState HY000, which a driver may
   remap or not) and 1290 (read-only server: a failover in progress) as rejected, retryable; the exception classes
   stay as a fallback. Tests: `-Djdbc.driver=mariadb` for MySQL through MariaDB Connector/J; the refusal of
   Connector/J on MariaDB; the classification on fabricated errors. Green: the JDBC suites (51) on all three
   pairings (MariaDB 11.8 with `utf8mb4`, MySQL 8.4 with either driver).
3. **Matrices:** each adapter's Javadoc listing what is tested. **The schema (the user, 2026-11-03): each major
   version's earliest and latest release**, from the floor (step 4: MariaDB 10.2, MySQL 5.7, below which `utf8mb4`
   keys are refused), with `utf8mb4`:
   - MariaDB: 10.2.6 (the floor's first GA; 10.2.31 tested, below), 10.11.19, 11.0.2, 11.8.9, 12.0.2, 12.3.3,
     13.0.2;
   - MySQL: 5.7.9 (the floor's first GA; 5.7.29 tested, below), 5.7.44, 8.0.11 (8.0.19 tested), 8.4.13, 9.0.0,
     9.7.4, 26.7.0, 26.10.0.
   MySQL with both drivers (MySQL Connector/J, MariaDB Connector/J) on each version.
   10.2.6, 5.7.x and 8.0.11 have x86 images only (MySQL native on arm64 from 8.0.29): emulated on Apple Silicon. The
   JDBC suites on every version; the core suites and robustness tests on each product's latest; the failover test
   on each floor and latest (MySQL 5.7 needing `CHANGE MASTER`/`START SLAVE`, renamed in 8.0.22/8.0.23). Not yet
   run on these exact tags.
   **Built (2026-11-03): `JdbcIntegrationTest`**, as Redis's: per image a nested class, one at a time; a first
   release runs `JdbcCompatibilityTests` (the contracts, the adapter tests, the property test), the latest of a major
   (floating tags: `mariadb:10`, `mysql:8`, ...) `JdbcServerTests` (those and the cache suites, polled:
   `JdbcCacheBackend`, idle once every store scanned twice after the last write, a gap induced by a failing poll),
   `JdbcReplicationTests` the failover on the floor and on each latest (MySQL 26 also through MariaDB Connector/J).
   Every MySQL entry twice, once per driver. Found on the way:
   - **First releases that do not start:** MariaDB 10.2.6 to 10.2.30, MySQL 5.7.9 to 5.7.28 and 8.0.11 to 8.0.18
     crash in their gosu (`fatal error: newosproc`) when emulated (x86 only; on Apple Silicon), MySQL before 5.7.13
     cannot even be pulled (manifest v1). As PostgreSQL's 9.6.5, the first that starts stands for each: **MariaDB
     10.2.31, MySQL 5.7.29, 8.0.19**; on x86 the true first releases would start. **Both kept (the user, 2026-11-03):**
     each such entry twice, the true first release (10.2.6, 5.7.13 as the first pullable, 8.0.11) with
     `@DisabledOnOs(architectures = "aarch64")`, the stand-in with `@EnabledOnOs(architectures = "aarch64")`
     (disabled on ARM rather than enabled on x86, which Java names `amd64` or `x86_64`). The x86 entries run in the
     nightly full matrix on GitHub. **Changed 2026-11-13:** MySQL 5.7.13 cannot be pulled on GitHub's Ubuntu 26.04
     runners (the containerd image store fails to unpack the 2016 image: "failed to extract layer … NotFound"), so
     5.7.29 runs on every architecture and 5.7.13 is gone; and MongoDB 9.0.2 refuses to start on Linux 6.19 and
     newer (SERVER-121912, a tcmalloc fix), so 9.0.4 is the first MongoDB 9 tested (locally the arm64 image started).
     Found by the nightly of 2026-11-12, with the timing failures of the contracts (windows of 60 to 300 ms that a
     slow runner overruns: every "still younger than" window in the store, feed and scan contracts widened to 1 s
     after a pause of 1.5 s) and model checking cancelled at the 120-minute limit (now two groups of its own).
   - **MySQL Connector/J on MariaDB 11.0 does not connect** (it asks for `transaction_isolation`, MariaDB's from 11.1):
     the refusal test accepts a failed connection too.
   - **Writing one row per transaction is slow:** 25,000 rows took about 2 minutes alone on MariaDB 13 (a few round
     trips each: auto-commit off, the write, commit, auto-commit and network timeout restored), up to 20 under the
     matrix's load; the store's maximum size pruned the oldest rows meanwhile, which the core test of large batches
     took for a loss. The test now sizes its batch by the backend (`CacheBackend#largeBatch`: 5,000 on MariaDB and
     MySQL, five read chunks) and has room for every row. The gap goes to step 6, measured.
   **Green (2026-11-03):** all 35 entries in eight parallel groups (~40 min), MySQL 26's group after a rerun alone
   (`contract7_pruneTombstones_keeps_values_and_young_tombstones` failed once under the load, the ages test known to);
   each adapter's Javadoc lists the tested versions.
4. **Robustness as for the other adapters** (the user's request, 2026-11-02; the JDBC side has only the contracts,
   the property test, a polling smoke test and the silent network so far), for both:
   - version matrices: MariaDB's LTS lines from the oldest supported (10.6, 10.11, 11.4, 11.8) and the latest,
     MySQL 8.0, 8.4 LTS and the latest 9.x, each line's first release and its latest as elsewhere. **Outdated
     (2026-11-03):** Docker Hub has MariaDB 12.3 and 13.0, MySQL 9.7 and 26.10 (year.month numbering); and the
     floor was upstream's support, not the code's, unlike PostgreSQL 9.6.5, MongoDB 4.4.0, Redis 6.2. Probed
     (the JDBC suites, 47 tests, 1 skipped as on every version): green on MariaDB 10.0, 10.1, 10.2, 10.3, 10.5,
     12.3, 13.0 and MySQL 5.6, 5.7, 9.7, 26.10 (5.6 and 5.7 under x86 emulation). The 5.5 images of both cannot
     start here (their Go entrypoint helper crashes under emulation, `fatal error: newosproc`); MySQL 5.5 lacks
     `DATETIME(6)` anyway (5.6.4). Those older lines passed only because their images default to `latin1`:
     **with `utf8mb4` (`-Djdbc.charset=utf8mb4`), MariaDB 10.0 and 10.1 and MySQL 5.6 refuse the table**
     ("Specified key was too long; max key length is 767 bytes": the primary key, discriminator and id of
     `VARCHAR(200)` each, is up to 1,600 bytes), while MariaDB 10.2 and MySQL 5.7, the first lines with large index
     prefixes by default, pass. **Floors proposed (2026-11-03): MariaDB 10.2, MySQL 5.7**, without
     narrowing the key columns for lines long out of support. Matrices to run with `utf8mb4`, as deployments do. MySQL
     has native arm64 images from 8.0.29 only: 5.7 and early 8.0 run emulated on Apple Silicon (green, slower);
   - the core suites under polling (core, distribution, recovery, Caffeine parity) on the latest of each;
   - retries as `PostgresRetryTest` does them: a deadlock (1213) and a lock wait timeout (1205) retried, certainly
     not applied; a connection lost during a statement an unknown outcome; a batch failing in part an unknown outcome;
   - a server restart (InnoDB durable: every value kept, the caches going on);
   - **a failover with a replica promoted** (asynchronous replication by default): writes ride it out, and a write
     the failover loses is held by no cache. **Open question, the most important of these:** with polling, a lost row
     never shows in a scan (no newer write replaces it); a failed poll counts as a loss only past the grace of
     tombstones, so an outage shorter than that may leave a holder of the lost version stale up to the maximum age.
     If the test shows it, the fix is the core's, for every polled store (a revalidation after a poll failed at all,
     or after the store's identity changed, for instance);
   - Galera (MariaDB, several writers) stays documented as unsafe (Jepsen), not supported, not tested.
   **Built (2026-11-03), in the compatibility suites (every version, both drivers):** `JdbcRetryTest`, injected
   failures as PostgreSQL's (rejected, no connection, broken connection, other errors, a batch failing after its
   first row, the core's retries through a cache) and the server's own, through the driver under test: a deadlock
   between two sessions (1213), a lock wait timeout on the store's write (1205, sessions waiting 1 s; not applied),
   the store's session killed while its write waits (outcome unknown, retryable). Sessions are found by
   `CONNECTION_ID()` and the process list as root sees it (MariaDB Connector/J's server-prepared statements do not
   show their text; `INNODB_TRX` is a snapshot naming sessions gone). `JdbcRestartTest`: the server stopped and
   started on its data (a fixed host port, as PostgreSQL's): writes fail within 15 s, hits served, what was written
   kept, writing and polling resume. **Found:** a cache that only reads stayed SYNCHRONIZED while the server was down
   (failed polls count only past their grace; the heartbeat leaves a store that does not answer to the store guard,
   which only the cache's own operations open). **Fixed (the user's go, a small core change):** a polled cache is
   DEGRADED while its latest poll failed (`InternalPollingStore.Poller#isFailing`, read by `InternalCore#state`; no
   SPI change), and the run of failed polls is logged once, as its end. Green: the oldest (MariaDB 10.2.31, MySQL
   5.7.29 and 8.0.19 through both drivers) and newest first releases, the in-memory suites on the `jdbc` profile.
   **The JDBC matrix with all of this (2026-11-03, eight groups, ~45 min):** green but for one timing failure on
   emulated MySQL 5.7 under the load, `a_slow_load_does_not_block_other_keys` (100 loads in 2.16 s against a 2 s
   bound); green rerun alone. The bound measured the store's speed rather than blocking (blocked, the loop waits out
   the slow loader's 5 s): widened to 4 s.
   The failover test early, right after the trial: if polling misses lost writes, the fix is the core's and comes
   before the adapters built on it.
   **Trial done (2026-11-02):** with the MariaDB dialect chosen for the product name "MySQL" too, the JDBC tests
   (store contract 31, change scan contract 5, adapter 7, property 4) pass unchanged on MySQL 8.0, 8.4 and 9
   (Connector/J 26.10.0) and still on MariaDB 11.8; the only failure was a test looking the table up by its name in
   upper case, which MySQL on Linux keeps case-sensitive (the test fixed). The test database is chosen by
   `-Djdbc.image` until the matrix comes with the split. **Found by reading `InternalPollingStore`, before the
   failover test:** polls failing for less than the grace (5 minutes minus the overlap) count as nothing, and a write
   a failover loses never shows in a scan (the row falls back to its older version and write time), so a holder of
   the lost value keeps it up to the maximum age; with a driver or proxy switching fast, the polls may not even fail.
   The guarantee of no stale value beyond the delivery delay is broken for every polled store whose failover can
   lose writes. Options (to decide after the failover test shows it): A. the server's identity read with each poll
   (MySQL `@@server_uuid`; MariaDB has none, another identity needed), a change a gap; B. numbered writes as on Redis
   (a hot row per cache, serialising writers on SQL); C. any failed poll a loss (misses a fast switch). Proposed: A.
   **Confirmed by the failover test (`JdbcFailoverTest`, MySQL 8.4 primary with an asynchronous replica, the
   applications' address a proxy the failover moves):** with the value the failover falls back to written 6 s before
   the lost write, the holder served the lost value for the whole 30 s of the check, with the heartbeat at its 10 s
   default and with it practically off alike (its beats after the failover went through as usual). Written moments
   before, it passed: the fallen-back row was still within the polls' overlap, reported again, and the holder
   checked its newer version against the store; timing luck, which the test now excludes.
   **Fixed without an SPI change (the user's decision, 2026-11-02; A and C together):** (1) the core: any failed
   poll is a gap, reported at the next poll that succeeds (`InternalPollingStore`; the poll reads from the same
   point as before, the gap makes the core check what caches hold against the store); (2) the JDBC store: each scan
   reads `@@server_id` with the clock (MySQL and MariaDB alike: replication needs a distinct one on every server),
   and a scan answered by another server than the last fails once, retryably, which the core takes as a gap by (1).
   `ChangeScan` only gained documentation: a store may fail a scan for this purpose alone. The identity is first
   taken by the schema check, before the store reads anything (found: with it learnt by the first scan, caches whose
   first poll came after the failover held a key the failover lost, intermittently in a full-class run). Cost: one
   more column per scan, a check of the held values per outage of the store. `JdbcFailoverTest` covers a lost update
   of an existing key and a lost first write of a key (no row on the new primary, so no scan could report it); green
   five runs in a row, the JDBC suites still green on MariaDB 11.8 and MySQL 8.4. **MariaDB's own replication
   (2026-11-03):** `JdbcReplication` builds either product's topology by the image (`-Djdbc.failover.image`, MySQL
   8.4 by default): MariaDB with its GTIDs (`gtid_slave_pos`, `CHANGE MASTER … MASTER_USE_GTID = slave_pos`,
   `MASTER_GTID_WAIT` for being in sync, `read_only` as it has no `super_read_only`). The same three tests pass
   unchanged on MariaDB 11.8 and 10.6 (`@@server_id` serves as the identity there too); MySQL 8.4 still green. Both
   products in the failover test's matrix with the split's matrices (step 3).
5. **Checkpoint: one store or two?** (the user's question, 2026-11-02, whether differing robustness justifies
   adapters of their own.) After the trial and the robustness tests, each difference between MariaDB and MySQL is
   sorted: data (error codes, the replica check's query, documentation of failover URLs) stays in the dialect; a
   different algorithm (a write path one of them needs to stay safe, a feed for one, a failover detection only one
   supports) gives that product a store of its own. Expected so far: data only (both share the error codes 1213 and
   1205 and SQLState `08…` for lost connections, REPEATABLE READ and 50 s lock waits by default; either driver may
   reach either server, so nothing ties to a driver's exception classes). The public adapters are separate anyway,
   so the outcome changes no API.
   **Outcome (2026-11-03): one store.** Every difference found in steps 1 to 4 is data or none:
   - data, in `Dialect`: the product (told by `VERSION()`), its adapter's name, its floor (10.2, 5.7), the driver
     refused (MySQL Connector/J on MariaDB);
   - none: the SQL (types, clock, `@@server_id`), the error codes and SQLStates (1213, 1205, 1290; 08, 40, 23), the
     failover detection (the server's identity, a failed poll a gap), the polling and its DEGRADED state;
   - outside the store: the replication statements differ in the test topology only; Galera's and semi-synchronous
     replication's properties are documentation.
   No algorithm differs: no write path one of them needs to stay safe, no feed for one (both polled), no failover
   detection only one supports. The one candidate is a performance capability, not safety: MariaDB 13's
   `UPDATE … RETURNING` for assigned versions (step 6, only if measured worth it), which stays an optional
   capability of the dialect as decided above. Revisit only if a difference appears that one product needs for
   correctness; a feed (the binlog) would be such a one, and would justify a store of its own.
6. **Later, only measured:** writes in fewer round trips (measured 2026-11-03: one transaction per row, 25,000 rows
   in about 2 minutes on MariaDB 13; a JDBC batch per chunk, or no auto-commit toggling per row); the native upsert
   and MariaDB 13's assigned versions, benchmarked against today's path.
   **Step 1 built (2026-11-03): writes in auto-commit, no transaction per row.** Every write statement is
   conditional by itself, and on MariaDB and MySQL a failed statement (the upsert's insert finding the row) leaves
   the session usable, so the transaction added three round trips (auto-commit off, commit, on) and no safety. A
   connection that comes without auto-commit is still committed or rolled back and goes back as it came.
   `JdbcBenchmarkExperimentTest` (`EndToEndBenchmark`, `-Dexperiments=true`), p50 before → after:

   |                        | MariaDB 13            | MySQL 26              |
   |------------------------|-----------------------|-----------------------|
   | `put`                  | 874 → 489 µs          | 1,312 → 720 µs        |
   | `invalidate`           | 708 → 283 µs          | 1,007 → 518 µs        |
   | `compute`, hot         | 677 → 249 µs          | 1,048 → 451 µs        |
   | `putAll` of 100        | 88.0 → 45.8 ms        | 136.0 → 75.9 ms       |
   | 1 hot key, 80 % gets   | 10,329 → 21,631 ops/s | 6,975 → 11,645 ops/s  |
   | 10 hot keys, 80 % gets | 19,786 → 47,093 ops/s | 12,439 → 21,410 ops/s |
   | `compute` increments   | 418 → 1,913 /s        | 311 → 870 /s          |

   Reads unchanged (`getIfPresent` ~200–250 µs, as PostgreSQL's 253). Left: a batch is still a round trip or two per
   row (`putAll` of 100 at 46 ms against PostgreSQL's 18 ms with Docker Desktop's stall); fewer would need a JDBC
   batch or the native multi-row upsert, each needing a per-row outcome (refused or applied) that both drivers report
   differently (`continueBatchOnError`, rewritten batches): a design step of its own, only on demand
   (the hot-key scenario, as for PostgreSQL in 6b(4)).

### CockroachDB adapter (planned, not built)

*Planned 2026-11-02; to be approved.*

The first of the distributed SQL databases (the user's list: CockroachDB, YugabyteDB, TiDB, TiKV, ScyllaDB; chosen
first as the best fit: a native feed, versions assigned in one statement, no loss of committed writes on failover,
PostgreSQL's wire protocol). Facts from CockroachDB's documentation (v26.4, read 2026-11-02) unless marked
**unverified**.

- **Entry and dependency:** `CockroachAdapter.newBuilder(dataSource, schemaName, tableName)`, the same shape as
  `PostgresAdapter` (discriminator, schema reset; names as there), over pgjdbc (PostgreSQL's driver, which CockroachDB
  documents for Java; no driver of its own needed). Its own package, depending on nothing of the library but the
  SPI, as every adapter.
- **Code: its own store, written from `PostgresStore`, not shared with it** (proposed): the statements differ in the
  feed (no notification in the write), in retries and locks (below), and PostgreSQL's adapter keeps its tuning
  (`SKIP LOCKED`, `OFFSET` pruning, `pg_notify` per row). A shared internal base only once a third SQL store asks for
  it, as for JDBC dialects.
- **Table:** as PostgreSQL's (`discriminator, id, key, value, state, version, write_time`, primary key
  `(discriminator, id)`, an index on `(discriminator, state, write_time)`, the marker as table comment); `BYTES`,
  `STRING`, `JSONB` by format. Created with `CREATE TABLE IF NOT EXISTS`: CockroachDB has only transaction-scoped
  advisory locks, not session-scoped ones, which `PostgresStore` uses for its creation.
- **Versions, assigned:** each write one statement, `greatest(old + 1, the transaction's timestamp in µs)`, as on
  PostgreSQL (there `clock_timestamp()`); the row read in the same serializable statement keeps it increasing per
  key, whatever the timestamps of concurrent transactions (`now()` "has no relationship with the commit order of
  concurrent transactions"). Not `cluster_logical_timestamp()` (**unverified** in the docs read; it would also pin the
  commit timestamp and cause retries), not a sequence (a single hotspot). Profile `cockroachdb` as the survey names it
  (`StoreProfile.Clock.MONOTONIC` only if the version ever comes from the commit timestamp; with the transaction's
  timestamp the clock is `MICROS`, decided when built).
- **Writes:** `INSERT … ON CONFLICT … DO UPDATE … RETURNING` (**unverified** in combination; `RETURNING` and
  `ON CONFLICT DO UPDATE` each documented), conditional writes as on PostgreSQL; batches in chunks (CockroachDB warns
  of large multi-row inserts: "transaction deadline exceeded"); single statements, so the server retries contention
  itself; a `40001` ("restart transaction") reaching the client is retried by the store as on PostgreSQL (already in
  its retry rules), its outcome certainly not applied.
- **Feed: a sinkless changefeed** (`CREATE CHANGEFEED FOR TABLE …` without a sink: rows streamed "to the SQL client
  indefinitely" over one connection; `EXPERIMENTAL CHANGEFEED FOR` is deprecated since v25.2), with `updated`,
  `resolved` and `min_checkpoint_frequency` (both at about a second), on a dedicated connection taken from the
  `DataSource` and held (the docs: "dedicated connections … instead of using a connection pool"), shared per
  `DataSource` like PostgreSQL's listener; one changefeed may watch several tables, so tables are added by reopening
  it at the last resolved timestamp (as MongoDB's stream widens). Guarantees, and what they mean here:
  - **at-least-once, per-key order, duplicates in any order, no order across keys:** fine for the core, which orders
    by version and checks a message below what it holds against the store;
  - **a resolved timestamp** "guarantees that no previously unseen rows with an earlier update timestamp will be
    emitted": the position. After a disconnect the feed reopens with `cursor` at the last resolved timestamp, missing
    nothing; a cursor older than the garbage collection window fails, which is a gap (default window
    **unverified**); a resolved timestamp missing for longer than the heartbeat is a silent feed;
  - **deleted rows** (pruning, expiry's deletes) are emitted as deletes, which the store ignores (the SPI: deletes
    report nothing);
  - **the value columns** travel with every change, which a cache's message does not need: a changefeed over a query
    (`CREATE CHANGEFEED … AS SELECT id, version, state …`, documented for sinks; for sinkless **unverified**)
    would keep them off the feed; failing that, the whole row, its value ignored;
  - **all discriminators of a table** arrive on its changefeed, filtered by the store (or by the query's `WHERE`).
- **Prerequisites, checked at the start:** `kv.rangefeed.enabled` must be on (on by default only in CockroachDB's
  cloud; self-hosted needs `SET CLUSTER SETTING kv.rangefeed.enabled = true`, costing "about a 5–10% increase in
  write latencies"): the start refuses with that statement in the message, as it does for a missing table right; the
  user needs `SELECT` on the table for a sinkless changefeed.
- **Licensing** (the user's decision for the documentation, not the adapter's): since 24.3 CockroachDB runs under its
  own software license; a self-hosted cluster without a key is throttled to five concurrent transactions seven days
  after initialisation (single-node clusters are exempt, and need no key); "Enterprise Free" for businesses under
  $10M revenue requires telemetry. Tests: single-node without a key; multi-node test clusters live minutes, far
  within the grace period. The adapter states this in its documentation and does nothing about it.
- **Failover:** committed writes are not lost (consensus), so no lost-write test as on Redis; a node killed under a
  three-node cluster: writes ride it out (retries), the changefeed is reopened at its resolved timestamp, nothing
  missed; tested as on MongoDB (`MongoFailoverTest`'s cases where they apply).
- **Test matrix** (to be fixed when built, by the supported releases then): the oldest supported release with
  sinkless `CREATE CHANGEFEED` (from v25.2; earlier only the deprecated form) and the latest, single node (every
  suite) and three nodes (failover).
- **To verify before building:** `ON CONFLICT DO UPDATE … RETURNING`; a sinkless changefeed over a query; resolved
  timestamps on a sinkless changefeed; the error of a cursor past the garbage collection window, and the default
  window; `SKIP LOCKED` and `FOR SHARE`; `COMMENT ON TABLE`; how a changefeed connection behaves on a node failure.
- **Build order** (as for Redis): 1. the verifications above, by hand against a container; 2. the store and its
  contract tests on one node; 3. the changefeed and the change feed contract; 4. the core suites; 5. three nodes and
  failover; 6. the version matrix, documentation, benchmark against PostgreSQL.

## Packaging

### Coordinates, packaging and version

- **One artifact:** `io.github.oberhoff.distributed-caffeine:distributed-caffeine`.
- **The store drivers (MongoDB, PostgreSQL, Lettuce, Jedis, Redisson) and Jackson are `optional` dependencies.**
  Users add what they use (usually they have the driver already); the driver version is always the user's own.
  Minimum supported versions are documented and covered by the test matrix.
- **Fory is a regular dependency** (about 2.7 MB plus Janino), because it is the default serializer that lets a cache
  run with no configuration (see Serialization).
- **A clear error when a driver is missing:** an adapter checks on construction that its driver is present and
  names the missing dependency (e.g. "MongoAdapter requires org.mongodb:mongodb-driver-sync 5.x on the
  classpath"), instead of a `NoClassDefFoundError` later. Same for the Jackson serializer.
- **Packages:** the base package stays `io.github.oberhoff.distributedcaffeine`; the SPI gets its own package, the
  adapters live under `...adapter` (`...adapter.mongodb`, `.postgresql`, `.redis`, `.jdbc`), the integrations with
  frameworks under `...integration` (`...integration.spring`; see "Integrations").
- **The boundary is enforced by a test** instead of separate build modules: an architecture test (ArchUnit or a
  plain check over the class files) fails if an adapter package uses anything but the SPI package.
- **Version: the 0.x line** until the API is settled for 1.0; a minor may break the API, and the breaking
  changes and how to move are in the release notes. Two versions cannot be on one classpath (same coordinates
  and packages); an application moves all its caches at once, and the compile errors show what to
  change.
- **Splitting later stays possible** without breaking anything (e.g. with many adapters or adapters on their own
  release cadence): the core artifact keeps its name.
- **The Javadoc inherits Caffeine's text (decided 2026-10-27):**
  - The rule: methods that override Caffeine's interfaces keep Caffeine's text through `{@inheritDoc}`, and add
    only what differs or happens in addition. A method where nothing differs gets no comment at all.
  - What the build needs: the javadoc tool copies inherited text only from source files. Caffeine's doc comments
    are only in its sources jar, and by default `maven-javadoc-plugin` puts only our own `src/main/java` on the
    sourcepath. Without configuration, `{@inheritDoc}` comes out empty, leaving our addition and a "Specified by"
    link (checked 2026-10-27).
  - The fix: unpack `caffeine-<version>-sources.jar` (`dependency:unpack`, classifier `sources`) into `target/`, and
    add that directory to the plugin's `sourcepath`. With `-Dsourcepath=src/main/java:<the unpacked sources>`,
    Caffeine's text appeared, followed by ours (checked 2026-10-27). `includeDependencySources` given on the
    command line did not help.
  - `-link` to Caffeine's Javadoc only makes "Specified by" a link and copies no text. It is still useful on top.
  - IDEs resolve `{@inheritDoc}` from Caffeine's sources jar by themselves. Only the published Javadoc needs this.
  - When: together with the javadoc plugin, which this module does not have yet and which Maven Central requires
    for a release.

### Integrations: one subpackage per framework

Decided 2026-11-18. `DistributedCache` is a Caffeine `Cache`, so code using the cache needs no change; a framework
that builds its caches itself from a `Caffeine` builder (Spring's `CaffeineCacheManager`) does, since that builder
knows nothing of a store. An integration closes that gap for one framework: a drop-in for Caffeine's configuration
there, not only for Caffeine's API.

- **Layout:** `...integration.<framework>` (`spring` first, after the 0.9.0 release; `jcache` next, on demand, see "Open
  work"), in the one artifact, like the adapters. The exception is a framework whose integration has a form of its own,
  as a Quarkus extension does (below): an artifact of its own, depending on this one.
- **Its framework is an `optional` dependency**, as the drivers are: users without it get none of its classes. An
  integration whose entry point is a framework subclass (Spring's manager) cannot check for its framework itself,
  since the class fails to load without it; an integration that can check fails on construction with a message
  naming the artifact (without a version, as for the drivers).
- **Public API only:** an integration uses `DistributedCaffeine`, the `Distributed*` interfaces, hashers and
  serializers, never an `Internal*` class or the SPI. It stays thin, and could move to an artifact of its own
  without a change in the core. `ArchitectureTest` is extended to enforce it, as it does the adapters' boundary. One
  exception, by reflection: the Spring manager reads and replaces the builder's hash provider (see "Spring" below). An
  integration may use another's public classes (Spring Boot's provider binds `DistributedCaffeineMetrics`).
- **A framework's quirks stay in its package:** the core knows no framework type. What a framework needs of the cache
  (Spring's `SimpleKey` as a key, its `NullValue` as a value) is handled in its integration.
- **No mechanism of its own:** an integration adds no guarantee and no store access; it builds caches, registers
  them, and closes them.

**Spring: `DistributedCaffeineCacheManager`.**

*Built 2026-11-19; specs applied 2026-11-20. Tested on Spring 7.0 and 6.2, the oldest supported.*

A subclass of Spring's `CaffeineCacheManager`, which builds each cache
in protected methods made for this (checked on Spring 6.2's and 7.0's source: `createNativeCaffeineCache(String name)`,
`createAsyncCaffeineCache(String name)` since 6.1, and `adaptCaffeineCache` to wrap it). The manager overrides the
two creating methods and takes a function from a cache's name to a `DistributedCaffeine` builder, a new one with a new
adapter on every call (see "Adapter ownership"). The name usually becomes the cache's collection, table or keyspace
(decided 2026-11-19): Spring's caches are separate regions, as Spring Data Redis's `name::` prefix has them, each can
be inspected and dropped in the store on its own, and the discriminator stays free to keep applications sharing a
database apart. It costs no feed: listening is shared per database (see "Connection sharing"), and a polled cache
polls on its own either way. The cost is the store's naming rules (MariaDB and MySQL tables: letters, digits and `_`),
documented in the Spring integration's README; the name as discriminator in one shared table had the same rules on
Redis and none of the other gains.
- **Kept from Spring:** caches created by name on first use (or fixed by `setCacheNames`), `setAllowNullValues`,
  `setAsyncCacheMode` (a `DistributedAsyncCache` then, for `CompletableFuture` and reactive return types),
  `registerCustomCache`, and a loader set with `setCacheLoader` or `setAsyncCacheLoader` (the distributed cache built
  with it). Spring keeps the loader in a private field, so the manager overrides both setters to remember it.
- **Closing:** the manager closes every cache it built at shutdown (`DisposableBean`), which `CaffeineCacheManager`
  does not need and does not do. Spring also drops caches without closing them: `removeCache`, `resetCaches` (the
  caches created on demand), `registerCustomCache` under a name it built, and every setter that rebuilds the caches
  it created (`setAllowNullValues`, `setAsyncCacheMode`, `setCacheLoader`; checked on 6.2, `refreshCommonCaches`).
  The manager closes a cache it built once Spring has let go of it, else its connections and feed subscription would
  leak: it keeps the caches it built by name (Spring's map is private), closes the previous one when it builds a
  name again, and after `removeCache`, `resetCaches` and `registerCustomCache` those Spring no longer holds.
- **The builder refused, specs applied:** `setCaffeine` throws: a builder handed over cannot be read without reflection
  (the reason the library takes a configurer, not a builder), so it would be ignored silently otherwise; its message
  points to the function's builder (`withCaffeine`). A spec (`setCaffeineSpec`, `setCacheSpecification`) applies to
  every builder after the function's own settings, through `CaffeineConfigurer.withSpec` (built 2026-11-20, see "The
  builder: Caffeine's methods, no reflection"); the manager remembers it and lets Spring's setter rebuild the caches,
  which it closes as it does for any setter. A setting made by both fails when the cache is built, naming the cache, the
  spec and Caffeine's message. Spring Boot backs off with a manager bean of the application's, so
  `spring.cache.caffeine.spec` is handed over by the application
  (`setCacheSpecification(cacheProperties.getCaffeine().getSpec())`), as the README says.
- **Keys:** Spring's default key generator passes a single argument as it is and wraps several, or none, in a
  `SimpleKey`, which no built-in hasher takes (a key without a hasher fails on first use, checked by `SpringTypesTest`;
  once hashed, a `SimpleKey` crosses the store, its serialized form included). Where the builder sets no key serializer,
  the manager sets `SimpleKeyForySerializer` (decided 2026-11-20): a `ForySerializer` (extending it, so its defaults
  stay one place's) that registers a Fory serializer factory, asked for every class Fory meets, at the top or nested,
  which gives a `SimpleKey` of any class (a subclass of a key generator of the application's included) a serializer
  writing its params (an `Object[]`, as Fory writes any) and reading `new SimpleKey(params)` (a subclass is read back as
  a `SimpleKey`, its own fields aside); every other type, the params included, as by the default `ForySerializer`. Fory
  would write a `SimpleKey` through its Java serialization path (it customizes Java serialization), logging a warning
  once per JVM that it does, in every application on the defaults. The key serializer is read from the builder by
  reflection, as its hash provider; one set on the builder is kept. Keys are serialized for diagnostics only, so the
  bytes are no stored format. Rejected: a serializer registered for the class `SimpleKey` alone (Fory registers by exact
  class, so a subclass would still warn), a text serializer writing `toString()` (quiet and readable, but `toString()`
  is no defined, faithful form of a key). `ForySerializer` gives a subclass its Fory (`fory()`, protected) to register
  serializers of its own, and `JacksonSerializer` its JSON mapper (`jsonMapper()`), an accessor rather than a protected
  field, so the classes keep how they hold them.
  The manager sets `SimpleKeyHashProvider` on every builder, which hashes a key in this order: a `Hashable` by its own
  hash (a `SimpleKey` subclass of a key generator of the application's included); a `SimpleKey` by its params, a custom
  hash built with a `Hasher` as any provider's: `"distributed-caffeine:SimpleKey"` (so that no other provider's input
  begins alike), the number of params, then per param a tag and its data (`0` for `null`; `1` and its 16-byte built-in
  hash, as `putHash` puts it; `2` and a `Hashable`'s or the fallback's hash; `3` and a nested `SimpleKey`'s hash;
  each hash as its 16 bytes), the tag keeping params of different kinds apart; a built-in kind as the core hashes it
  (`Hasher.builtInHash`); anything else by its fallback, if constructed with one, or refused naming the type and the
  fixes (`Hashable`, an explicit `@Cacheable(key = ...)`, a hash provider on the builder). So the provider changes no
  hash the core computes itself. Its output is part of the stored hashes, pinned by a test against hash4j's stream fed
  the same bytes, so it stays stable across JVMs and releases.
  - `SimpleKey` offers no access to its parts: they are read by reflection, a `VarHandle` on its private `params` looked
    up once, `static final` so that the JIT treats it as a constant on the hit path (Spring on the classpath, or as an
    automatic module, is open to it); a renamed field fails on first use, and the tests pin it. Rejected:
    `SimpleKey.hashCode()` (32 bits, so colliding keys would share a row, and built from the parts' `hashCode()`, which
    is per JVM for enums and identity-hashed classes); `toString()` (types lost, `"a, b"` and `"a", "b"` alike); hashing
    Java-serialized bytes (not canonical, every part `Serializable`); a key generator of the library's own (one more
    setup step); reading the parts by a serialization round trip (a full serialization on every access); encodings of
    further part types in the integration (each a stored format to keep forever; enums are built in, in the core, and
    dates and the like are the application's, by `Hashable` or a fallback); reading `InternalHasher` by reflection for
    the built-in types (a package-private class, a method and an internal key type, against `Hasher.builtInHash`, public
    and shared).
  - Hashing is configured where users know it, on the builder, and only for what the integration cannot hash (decided
    2026-11-19): a key of a supported type, a `Hashable` or a `SimpleKey` of these needs no configuration; a hash
    provider set on the builder becomes the fallback of the `SimpleKeyHashProvider` the manager sets, asked only for
    keys and parts of other types. The core's builder has no getter for its hash provider and refuses a second one, so
    the manager reads and replaces the field by reflection, a `static final` `VarHandle` looked up once (a renamed field
    fails on the manager's first use, and the tests pin it). It is the one exception to "Public API only": the builder
    is ours and in the same artifact, and the alternatives cost more. Rejected: public getters on the builder
    (Caffeine's builder has none, and getters for one integration's defaults would be arbitrary among a dozen settings);
    a hash provider passed to the manager's constructor (a second place to configure hashing); a public
    `SimpleKeyHashProvider` the user wraps their provider in (configuration for what the manager can do itself);
    catching the builder's refusal of a second provider (a builder's own provider then replaced the `SimpleKey`
    hashing).
- **`null` results:** with `allowNullValues` (Spring's default), Spring stores its `NullValue` marker for a `null`
  result, serialized into the store like any value. Settled by `SpringTypesTest` (2026-11-19, Spring 7.0): a null
  written by one instance reads as a cached null on another, with Fory (the default) and with Java serialization,
  synchronous and in async mode, since both honor `NullValue`'s `readResolve` and Spring checks the marker by
  identity. So the manager keeps Spring's default, `allowNullValues=true`; `withNegativeCaching` stays the
  library's own way to remember misses of a loader.
- **What changes for the user,** documented in the Spring integration's README (`integration/spring/README.md`):
  `@CacheEvict` and `allEntries = true` act on every instance (an `invalidate` and an `invalidateAll` through the
  store), as does `resetCaches`; values are serialized; in an outage, writes fail with `StoreException`, so a plain
  `@Cacheable` fails on its write after a miss unless a `CacheErrorHandler` logs it, while `@Cacheable(sync = true)`
  loads through the cache and keeps working (tested in `DistributedCaffeineCacheManagerTest`).
- **Spring versions:** 6.2.14 or newer (Spring Boot 3.4.12 and 3.5.8 on); the build compiles and tests against the
  latest (7.0). 6.2.14 is the first with `resetCaches()`, which the manager overrides: 6.2.0 to 6.2.13 do not compile
  it (found 2026-12-04, when the nightly check of the oldest versions was set up; the README said 6.2 until then, as
  the check by hand had used 6.2.19). The overridden methods are protected API, not a formal SPI, so the oldest is
  tested nightly since 2026-12-04 (the user's decision, replacing the check by hand of 2026-11-20): the job "Test
  integrations, oldest versions" (nightly-full-matrix-tests.yml) compiles against 6.2.14 and runs the Spring tests
  but the provider's.

**Rejected:** a separate `CacheManager` from scratch (it would redo what `CaffeineCacheManager` does, and differ from
it); `SimpleCacheManager` with hand-built caches as the documented way (no caches by name, nobody closes them);
`SimpleKey` hashing in the core (a Spring type in the core).

**Micrometer: `DistributedCaffeineMetrics`.**

*Built 2026-11-28. Tested on Micrometer 1.18 and 1.14 (the binder; Spring Boot 3.4's), the provider on Spring Boot
4.2.*

One binder for all of a cache's metrics, in `...integration.micrometer`, `micrometer-core` optional:
`DistributedCaffeineMetrics.monitor(registry, cache, "products", tags)`, shaped like Micrometer's
`CaffeineCacheMetrics.monitor`, for `DistributedCache` and `DistributedAsyncCache` (its synchronous view).
- **Combined, not a binder of the distributed metrics only** (decided 2026-11-23): one registration that cannot be
  half forgotten, tags guaranteed to match, and no code of ours for the local part. The local part is Micrometer's
  `CaffeineCacheMetrics` on the cache as it is (a `DistributedCache` is a Caffeine `Cache`), so dashboards built for
  Caffeine work unchanged and follow Micrometer's changes.
- **Names:** under `cache.`, as Micrometer's cache meters, with the tag `cache`. Micrometer's binders put their
  implementation's own meters there too (checked 2026-12-04 in its source: Hazelcast's `cache.partition.gets`,
  `cache.near.requests`, `cache.entries`; Ehcache's `cache.xa.commits`, `cache.local.offheap.size`), none under a
  library prefix; libraries outside that family prefix theirs (`hikaricp.connections`, `lettuce.command.completion`).
  Micrometer's naming docs say nothing on prefixes. So no `distributed_caffeine.` prefix here, unlike the
  OpenTelemetry integration. A tag where its values partition one
  count that sums sensibly (`cache.store.gets` by `result`, `cache.messages` by `kind`, `cache.copies.dropped` by
  `cause`, `cache.revalidations` by `result`, `cache.source.loads` and `cache.store.maintenance` by `kind`); a name of
  its own otherwise. Store reads and writes are function timers (count and total time). `revalidatedCount` has no
  meter, being the sum of its two tags. `DistributedCaffeineMetricsTest` checks that every count has a meter, so a new
  counter in `DistributedStats` cannot be left out.
- **The synchronization state** is a gauge per state (`state` tag, 1 for the current one), so an alert reads one series
  (`state="degraded"`) and the states stay readable without a value mapping.
- **The store's size,** `cache.store.size`, is a gauge of `store().estimatedSize()`: from memory, refreshed in the
  background for the next scrape, NaN at the first scrape, while the last refresh failed and once closed (see "The
  store's estimated size").
- **Without `recordStats()`** only the state and the store's size are bound (a size, as Caffeine's `cache.size`, not a
  count of the stats), as Micrometer binds nothing of Caffeine's counts then (zeros would read as idle). What Micrometer
  binds of its own then differs by its version (1.14 binds no `cache.size`).
- **Reading:** every meter reads one `distributedStats()` snapshot (a sum of each counter), at a scrape's pace. The
  meters hold the cache weakly (Micrometer's function meters), and the reads they use answer after `close()` (see
  "Lifecycle: build, run, close").

**Spring Boot: `DistributedCaffeineCacheMeterBinderProvider`**, in `...integration.spring`, a bean beside the manager.
Spring Boot binds every cache of every `CacheManager` at startup through `CacheMetricsRegistrar`, which asks the
`CacheMeterBinderProvider` beans in order and binds the first binder returned (checked on 4.2's classes); its own
`CaffeineCacheMeterBinderProvider` binds any `CaffeineCache`, and so the manager's caches with the local metrics alone.
Ours returns the combined binder for a `CaffeineCache` whose native cache is a `DistributedCache` (the synchronous
view in async mode too), `null` for any other, and comes first (`Ordered.HIGHEST_PRECEDENCE`), so each meter is bound
once, from one place; `DistributedCaffeineCacheMeterBinderProviderTest` runs Boot's auto-configuration with and
without it. The names are Spring's: the binder tags `cache` with the cache's name, and Spring Boot adds `name` (the
same) and `cache.manager` (the manager's bean name, less a trailing `CacheManager`). Spring Boot binds the caches known
at startup only, so a cache the manager creates on first use later has no meters; the README advises fixing the names
with `setCacheNames`. Spring Boot 4 only: the interface moved from `spring-boot-actuator`
(`org.springframework.boot.actuate.metrics.cache`) to `spring-boot-cache` (`org.springframework.boot.cache.metrics`)
in 4.0, and one class cannot implement both. A bean rather than an auto-configuration of ours (the user's decision,
2026-11-28): the application decides whether its caches report the distributed metrics, as it declares the manager.
The nightly check on Spring 6.2.14 leaves out the provider's test, as Spring Boot 4 needs Spring 7.

**OpenTelemetry: `DistributedCaffeineTelemetry`.**

*Built 2026-12-04 (the user's decision, lifting "on demand"). Tested on OpenTelemetry 1.68 and 1.15, the first with
`Meter.batchCallback`; 1.15 nightly, with Micrometer 1.14 and Spring 6.2.14, in the job "Test integrations, oldest
versions" (nightly-full-matrix-tests.yml), compiled against them as OpenTelemetry's library guide advises.*

All of a cache's metrics through OpenTelemetry's metrics API, in `...integration.opentelemetry`, `opentelemetry-api`
optional: `DistributedCaffeineTelemetry.monitor(openTelemetry, cache, "products", attributes)`, for
`DistributedCache` and `DistributedAsyncCache` (its synchronous view), returning the registration. For applications
using OpenTelemetry without Micrometer; with Micrometer, its OTLP registry carries the Micrometer integration's meters
there. Shaped after OpenTelemetry's guidelines and its own libraries where they differ from Micrometer (checked
2026-12-04, the user's request, against: the semantic conventions' naming and metrics guidelines, the hardware and
Kubernetes conventions, the attribute registry and the conventions' model, the metrics API, the telemetry schemas, the
library instrumentation guide, the Java instrumentation's `RuntimeTelemetry`, OSHI and HikariCP modules, and
FusionCache, the one cache library found with OpenTelemetry metrics of its own).
- **The library's own namespace, `distributed_caffeine.`** (the user's decision, 2026-12-04, replacing `cache.`): the
  naming guidelines ask a name outside the conventions to start with the system's name, and advise against an official
  namespace as a prefix. `cache` is none yet, but an open proposal (semantic-conventions #1747, cache operations)
  introduces `cache.*` attributes. No cache found with OpenTelemetry metrics uses a generic `cache.*` (checked
  2026-12-04): FusionCache prefixes all of its names (`fusioncache.cache.hit`, `fusioncache.cache.name`, the shape of
  our `distributed_caffeine.cache.name`), the Collector's receivers theirs (`redis.keyspace.hits`,
  `memcached.operations` with hit and miss as an attribute, as ours), foyer its Prometheus names (`foyer_`), and
  go-redis follows the database conventions (`db.client.connections.*`). Snake case for the two words, as the guidelines write multi-word parts. The price: other
  names than on the Micrometer path. The local metrics under `distributed_caffeine.cache.`, the store's under
  `distributed_caffeine.store.`, the rest directly under the prefix; `cache.copies.dropped` becomes
  `distributed_caffeine.copy.drops`, as namespaces stay singular.
- **The same tiers as the Micrometer integration:** always, by feature, none for the counts that explain rather than
  show. The tags become attributes in the namespace: `distributed_caffeine.cache.name`, `distributed_caffeine.result`,
  `distributed_caffeine.kind`, `distributed_caffeine.cause`, and `distributed_caffeine.synchronization.state`, the
  metric's own name, as the Kubernetes conventions name a state attribute after its metric
  (`k8s.pod.status.phase`). `DistributedCaffeineTelemetryTest` checks the same sets of instruments as the Micrometer
  test (with the two time instruments), whose check that every count is decided covers both.
- **Asynchronous instruments, one batch callback** (`Meter.batchCallback`, as the HikariCP module registers its pool's
  instruments): one snapshot per collection (`distributedStats()` and `stats()` summed once each), so that related
  values agree (a call count and its time), one registration to close, and nothing recorded on the cache's path, as
  with Micrometer's function meters. It raises the minimum from 1.14 to 1.15. The spec forbids duplicate observations
  across callbacks, so the Javadoc asks for one registration per cache under its own name or attributes.
- **Store call times as counters of their own** (`distributed_caffeine.store.read.time` and `.write.time`, in
  seconds): OpenTelemetry's asynchronous instruments have no timer and no histogram. `.time` is the guidelines' name
  for a growing total time; `.duration` is kept for histograms.
- **The local metrics of our own,** from Caffeine's `stats()` (gets, loads and their time, evictions and their weight,
  the size), as OpenTelemetry has no instrumentation of Caffeine to reuse. Micrometer's `cache.puts`, which counts
  loads, has no counterpart.
- **Units** as OpenTelemetry's conventions write them: `s`, and singular annotations, `{call}`, `{key}` and the others.
- **By additivity,** as the guidelines, the conventions and the OSHI and HikariCP modules choose the instrument:
  up-down counters for the copies (`distributed_caffeine.cache.size`, adding up across instances) and the state
  (`distributed_caffeine.synchronization.state`, unit `{instance}`: every state reported at each collection, 1 for the
  current one, so that the sum counts the instances in each, as the hardware conventions' `hw.status` and the
  Kubernetes `k8s.pod.status.phase` do), a gauge for the store's size (`distributed_caffeine.store.size`, the same
  shared count on every instance).
- **The store's size** has no value where Micrometer's gauge reports NaN: an asynchronous instrument may record nothing.
- **A registration to close,** as OpenTelemetry's `RuntimeTelemetry` and its OSHI metrics hand back: `monitor` returns
  it, and its `close()` unregisters every instrument, once (the SDK logs a second close). The cache's `close()` does not
  call it, so the meters answer with the last counts until then, as with Micrometer. The callbacks also hold the cache
  through a `WeakReference` and report nothing once it is collected.
- **The scope** is the Maven group's name with the library's version, read from the jar's manifest
  (`Implementation-Version`, which the jar plugin now adds); none when run from the classes. **No schema URL:** it
  names a version of the semantic conventions, which these names do not follow, and a schema of our own serves
  renames between versions, nothing to describe before 1.0. `RuntimeTelemetry` sets one for its conventional `jvm.*`
  metrics; FusionCache, with names of its own, none. Set it once conventional cache names are adopted.

**Which framework through which integration** (checked 2026-11-18, their documentation; EclipseLink and Cayenne
added 2026-11-28 from knowledge, see below):

| Framework                                   | How its caches plug in                                                                                                          | Served by                                                         |
|---------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------|
| Spring                                      | its `Cache` abstraction; `CaffeineCacheManager` builds Caffeine caches                                                          | `DistributedCaffeineCacheManager` (after 0.9.0)                   |
| Micronaut                                   | `micronaut-cache-caffeine` builds caches from `micronaut.caches.<name>.*`; a backend is a set of `SyncCache` beans              | an integration of its own, once asked for (*on demand*)           |
| Hibernate (second-level cache)              | `hibernate-jcache`, or a `RegionFactory` of its own                                                                             | a `RegionFactory`, once asked for (*on demand*)                   |
| EclipseLink (shared cache)                  | no cache SPI and no JCache binding; `CacheInterceptor` around its identity maps, or its own cache coordination                  | a `CacheInterceptor`, on a concrete request only (*on demand*)    |
| Apache Cayenne (query cache)                | its `QueryCache`, with a JCache implementation of its own; the object cache has no plug-in point                                | a JCache provider (*on demand*)                                   |
| Jakarta EE                                  | no cache standard of its own; JCache with the JSR-107 annotations through CDI                                                   | none: only a JCache provider would serve it (*on demand*)         |
| Quarkus                                     | `quarkus-cache` (Caffeine by default; Redis and Infinispan as extensions of their own)                                          | an extension of its own, an artifact apart (*on demand*)          |
| Vert.x, Dropwizard, Ktor and the like       | no cache abstraction: the application uses a cache directly                                                                     | the plain API, a Caffeine `Cache`, already a drop-in              |

**Integrations per framework, not JCache first (decided 2026-11-23).** A JCache provider would serve several
frameworks with one integration, but JSR-107 describes a cache whose state is the same everywhere, and here every
instance holds copies of the store: expiry on access (`AccessedExpiryPolicy`, `TouchedExpiryPolicy`) extends only the
accessing instance's copy, `iterator()` and `removeAll()` reached this instance's copies only (until the scan of the
store, built 2026-11-28), other instances' events cannot always tell created from updated, and statistics are per instance. The
TCK runs one instance and would not show any of it: passing it would hide the difference, not remove it, and the
provider would promise a standard it keeps only in part. The frameworks themselves use little of it: Hibernate's
second-level cache, Spring and Micronaut call `get`, `put`, `remove` and `clear` with eternal or fixed expiry, and
neither iterate nor listen. So each gets a thin integration at its own plug-in point when asked for, as Spring has,
promising what the library keeps; the JCache provider stays designed (below) and on demand, for a user asking for
JCache itself. The cost: Jakarta EE, whose only cache standard is JCache, has no integration until then.

**The other ORMs: EclipseLink and Apache Cayenne (noted 2026-11-28, from knowledge, to verify against their sources
before building).** A Hibernate integration does not call for one per ORM: each is judged on its own and built on
demand, and the three plug in differently.
- **Hibernate** has an SPI made for third-party caches (`RegionFactory`), and caches entities disassembled (arrays of
  plain values, associations as ids), a form made to be serialized, which is what a store holds. Its providers are
  many: any JCache provider through `hibernate-jcache` (Ehcache 3, Hazelcast, Infinispan, Redisson, Coherence CE,
  Caffeine's `jcache`, local only), and native ones from Infinispan (WildFly's default), Hazelcast, Redisson,
  Coherence and Ignite (less active); Ehcache 2's left with Hibernate 6. A crowded field: ours would stand out by
  Caffeine locally over the databases teams run already, with no cache cluster to operate.
- **EclipseLink** has no SPI of that kind. Its one hook into the shared cache is `CacheInterceptor`
  (`@CacheInterceptor`), wrapping its identity maps, and it fits a store poorly: the identity map holds `CacheKey`s with
  the built entity objects (references to other cached entities, lazy-loading value holders, woven fields), so a store
  would hold serialized live object graphs; `CacheKey` carries read and write locks taken while a transaction merges
  into the shared cache, per JVM, which a store-backed cache cannot make cluster-wide; and its methods follow
  EclipseLink's internals, documented mainly by the one product using them. That product is Oracle's TopLink Grid
  (Coherence), commercial, and the only distributed shared cache for EclipseLink known; Hazelcast, Infinispan, Redisson
  and Ehcache offer none. Everyone else uses EclipseLink's own cache coordination (invalidations or changes sent between
  instances over JMS, RMI, JGroups since 2.6, Hazelcast on Payara; the last two less certain). Coordination with a
  transport of ours (`TransportManager`) would use the library as a message channel, not as a cache: there is no public
  message bus, the messages carry hashes only, and it would add a mechanism without the store's guarantees (see
  "Positioning and the complexity budget"). So: possible through `CacheInterceptor`, at the cost of serializing live
  entity graphs and an answer to the per-JVM locks; harder than Hibernate for less gain. On demand, for a concrete
  request only.
- **Apache Cayenne** has a query cache behind its `QueryCache` interface, with a JCache implementation of Cayenne's
  own, and an object cache that is internal, kept in step across instances by its own event bridges (JMS, JGroups),
  with no plug-in point. A JCache provider would serve the query cache with nothing Cayenne-specific.

Through JCache: Hibernate (`hibernate-jcache`), Cayenne's query cache, Spring's `JCacheCacheManager`, Micronaut's JCache
module and Jakarta EE applications would be served by one provider; EclipseLink not (its shared cache has no JCache
binding, and JPA's `Cache` interface is a control API, evicting and asking, not a plug-in point), nor Quarkus (`quarkus-
cache` does not use JCache). The JCache provider's costs stay as designed: events for this instance's own changes only,
access expiry and read statistics local, an explicit registration. For Hibernate the native `RegionFactory` stays the
better way (access strategies mapped onto the cache's guarantees, none of JCache's per-instance parts in between). The
order stays as decided: Hibernate first, natively, once asked for; a JCache provider once JCache itself is asked for, or
users of Cayenne or Jakarta EE come; EclipseLink only on a concrete request, through `CacheInterceptor`.

**Documentation first, integrations only at runtime plug-in points (decided 2026-11-23).** How heavy an integration
gets depends on what the framework offers, not on the library. Every framework can already use the library as what
it is, a Caffeine cache built in code and shared as a bean; annotations such as `@Cacheable` or `@CacheResult` are a
convenience, not a capability, and calling the cache directly loses none of its guarantees. So: a documented usage
pattern for every framework (a CDI producer for Quarkus in JVM mode and Jakarta EE, a `@Factory` bean for Micronaut,
the Spring integration); integrations only through runtime plug-in points, each built on demand; build-time
integrations (a Quarkus extension, native images) only on explicit demand, their cost stated.

| Framework  | How its caches plug in                                                                                        | Integration effort                                                                                                                                           |
|------------|---------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Spring     | a runtime interface (`CacheManager`, `Cache`) any bean implements                                             | light: built (`DistributedCaffeineCacheManager`), nothing special in the build                                                                               |
| Micronaut  | caches are beans: `micronaut-cache-core`'s `SyncCache`/`AsyncCache` per named cache, found by name at runtime | light at runtime; the package compiled with Micronaut's annotation processor (its DI is resolved at compile time), Micronaut an optional dependency, one jar |
| Hibernate  | a runtime SPI (`RegionFactory`)                                                                               | heavy: access strategies of its own (Hibernate's lock is per JVM), about 2–3× Spring's code, more in tests (see "Hibernate `RegionFactory`")                 |
| Quarkus    | build-time registration of cache backends                                                                     | an extension: a runtime and a deployment module, following Quarkus's internals                                                                               |
| Jakarta EE | JCache only                                                                                                   | none: the JCache provider is on demand                                                                                                                       |

**Micronaut (checked from knowledge 2026-11-23, to verify against its sources before building):** caching is
`micronaut-cache-core` (`SyncCache`, `AsyncCache`, a `CacheManager`, `@Cacheable`, `@CachePut`, `@CacheInvalidate`),
backends separate modules maintained by the Micronaut team (Caffeine the default, Hazelcast, Infinispan, Ehcache,
JCache, Coherence; Redis in `micronaut-redis` with Lettuce) or by vendors (Redisson). A backend is a set of beans: each
named cache a bean implementing `SyncCache`, created from configuration (`<prefix>.caches.<name>.*` through
`@EachProperty`), looked up by name by the annotations. Ours would be a package about the Spring integration's size: a
`SyncCache` wrapping a `DistributedCache`, a factory creating one per configured name (for example
`distributed-caffeine.caches.products.maximum-age`) with the adapter's data source or client injected, and closing on
shutdown. Unlike Spring, Micronaut's dependency injection is generated at compile time, so the package needs
Micronaut's annotation processor in this library's build; the generated bean definitions ship in the one jar, inert
without Micronaut. First step when asked: read the current `SyncCache` and how the Caffeine or Redisson module
registers its beans.

**Quarkus (checked 2026-11-23):** `quarkus-cache` selects its backend with `quarkus.cache.type` (several backends since
3.29, quarkusio/quarkus PR 50007), registered at build time: through `CacheManagerInfoBuildItem` in 3.x, through
Quarkus's build-time services (`CacheManagerInfo`) from 4.0 (PR 57687, merged for 4.0.0.CR1, the build item deprecated
for removal). A jar on the classpath cannot register a backend; an extension's deployment module must. Backends today:
Caffeine (default), `quarkus-redis-cache` and `quarkus-infinispan-cache` (both preview), Redisson's own extension (with
a local cache, its selling point); Hazelcast's client extension offers its own API, not `quarkus-cache`. The lightest
integration would be a thin extension in JVM mode only: a `CacheManagerInfo` and Quarkus's cache interface over
`DistributedCache` (blocking store calls kept off the event loop), and one build step registering it; without native
images, Dev Services or Dev UI, which are most of the weight. Its cost is following Quarkus's internals across major
versions. Without any extension, the library works in a Quarkus application in JVM mode as a CDI bean produced from
Agroal's data source or the MongoDB client extension's client (Redis: Lettuce, Jedis or Redisson added by the
application, Quarkus's own client being Vert.x-based), called directly rather than through `@CacheResult`, from worker
threads.

**Peers (checked 2026-11-23):** JetCache, the closest comparable two-level cache (Caffeine and Redis, local copies kept
in step by broadcast), integrates with Spring only (starters, its own annotations); with Micronaut or Quarkus it is used
through its API, the same position as this library. Broad framework coverage comes from vendors whose product is a data
platform (Redisson: Spring, Micronaut, Quarkus; Hazelcast: Spring, Micronaut's modules, a Quarkus client extension,
JCache), each with a team maintaining those modules; matching JetCache needs nothing more, matching them would mean
taking on a vendor's maintenance.

### Hibernate `RegionFactory` (designed 2026-12-04, not built; on demand)

*Checked 2026-12-04 against the sources of Hibernate ORM 7.4.17 and 8.0.0.CR2 (the cache SPI the same in both, 8.0
adding nullness annotations) and of the native integrations of Infinispan (`infinispan-hibernate-cache-commons`
16.3.2), Hazelcast (`hazelcast-hibernate53` 5.2.0) and Redisson (`redisson-hibernate-7` 4.8.0); to check again
against the Hibernate version current when it is built.* The design answers what every distributed provider must: how
the soft locks of `READ_WRITE` stay correct across instances, how a region is cleared, which clock the timestamps
come from, and what a transaction can rely on.

**What the others do (read in their sources).**
- **Redisson and Hazelcast** use Hibernate's support classes (`EntityReadWriteAccess` and its siblings) over a
  `DomainDataStorageAccess` whose `putIntoCache` is a plain map put (`RMapCache#fastPut`, `IMap#put`). Their soft locks
  are therefore atomic per JVM only (below). Both take the timestamps from a shared clock: Redisson from a Lua script
  keeping a counter in Redis at `max(local time, last + 1)`, a round trip per `nextTimestamp()`; Hazelcast from its
  cluster time. Redisson keeps no local copies in its Hibernate integration; Hazelcast's local region factory keeps
  them in a Caffeine of its own (shaded) and invalidates them by messages, asynchronously.
- **Infinispan** writes its own access delegates: no soft locks in the cache, but a `PutFromLoadValidator` per node
  (a load registers before it reads the database and may put only if no invalidation of its key or region began
  meanwhile; a put without registration, a "naked put", is refused when its transaction's `nextTimestamp()` is not
  after the last invalidation's end) and invalidations sent to every node synchronously (an RPC awaiting the others'
  answers, begun before the database is changed and ended after the commit).

**Regions as caches.** One `DistributedCache` per region and kind of data (entities, collections, natural ids, query
results, timestamps), named after the region, as the Spring integration names caches; its keys hashed with a
`HashProvider` for Hibernate's `CacheKeyImplementation` (entity name, id, tenant), its values Hibernate's disassembled
entries, serializable by design. Each region thereby has a control row of its own, which makes clearing it O(1).
Distribution modes per kind: `INVALIDATE` for entities, collections, natural ids and query results (a write drops the
other copies, the next read fetches the row); `UPDATE` for timestamps, read by every cached query and so better
replaced than missed.

**Why not Hibernate's support classes.** `RegionFactoryTemplate` builds the access strategies on a
`DomainDataStorageAccess` (`getFromCache`, `putIntoCache`, `removeFromCache`, `evictData`, `contains`).
`AbstractReadWriteAccess` stores the soft locks as ordinary values (`Item`, `SoftLockImpl`) and makes each
read-check-write atomic with a `ReentrantReadWriteLock` of the JVM: across instances two of them interleave, one
instance overwrites the other's lock, and a stale load lands over a lock. Redisson, Hazelcast and `hibernate-jcache`
all inherit that. So this integration implements `EntityDataAccess`, `CollectionDataAccess` and `NaturalIdDataAccess`
itself, as Infinispan does, each step one atomic map method.

**The soft locks: one `compute` per step.** `asMap().compute(...)` is atomic across instances (see "`asMap()` compute
methods read through L2"): it reads the row from the store, never from a held copy, writes conditionally on the
version read, and on a conflict reads again and retries. Hibernate's protocol (`AbstractReadWriteAccess`,
`EntityReadWriteAccess`) maps onto it step by step, its rules kept exactly; the values are two records of the
integration's own, `Entry(value, version, timestamp)` and `Lock(owner, id, count, concurrent, timeout,
unlockTimestamp, version)`:
- **`lockItem`**, before the statement changes the row in the database: `compute` turns a missing value into a new
  `Lock`, an `Entry` into one carrying its version, and a `Lock` into the same lock with the count raised, marked
  concurrent and its `timeout` renewed (`nextTimestamp() + timeout`). Hibernate hands the second locker the same lock
  (same owner and id), so either can unlock it. Readers on every instance miss from then on and go to the database,
  and every `putFromLoad` is refused: the row in the store is the lock, whichever instance holds which copy.
- **`afterUpdate`**, after the commit: `compute` replaces the caller's lock with the new `Entry` (timestamp
  `nextTimestamp()`), unless the lock was taken concurrently, in which case it only lowers the count (two writers, the
  second's value unknown to the first: the row stays a lock). **`afterInsert`** writes the `Entry` only into a missing
  value. `insert` and `update`, inside the transaction, write nothing.
- **`unlockItem`**, after a rollback and for collections: `compute` lowers the count; at zero the `Lock` stays, with
  `unlockTimestamp = nextTimestamp()`. A lock that is gone or not the caller's becomes a fresh `Lock` unlocked now and
  timing out `timeout` later (Hibernate's `handleLockExpiry`).
- **`putFromLoad`**: `compute` writes the loaded `Entry` (timestamp: the session's caching timestamp) into a missing
  value, an `Entry` whose version is older than the load's (an `Entry` without a version is never replaced by a load),
  or a `Lock` that has timed out (`start > timeout`) or, released (count zero), is older than the load: by version, or
  without one by `start > unlockTimestamp`. `start` is the session's caching timestamp, taken by
  `CacheTransactionSynchronization#transactionJoined` when the session joins its transaction. With minimal puts and no
  version, a present value is kept. `get` answers only an `Entry` written before `start`.
- **`remove`** leaves a lock in place; **`removeAll`** does nothing for `READ_WRITE` (see "Clearing a region").
- **The function may run twice** after a conflict; every step above is a pure function of the value read, as
  `compute` requires. The lock's `count` and `concurrent` live in the stored value, not in a JVM's object, which is
  what makes them hold across instances.
- **A crashed instance** leaves its locks behind: they time out after `timeout` (Hibernate's default 60 s), the keys
  answered by the database meanwhile. Lock rows expire in the store a little after their `timeout`
  (`DistributedExpiry` per value), so none outlives its purpose.
- **Store bounds.** A lock pruned by the store's maximum size would let a stale load in, as an evicting cache does
  with Hibernate everywhere; regions with `READ_WRITE` run without the store's `withMaximumSize(...)`, and the
  integration's README says so.

**Timestamps from the store's clock.** Every rule above compares timestamps written on one instance (an `Entry`'s,
a lock's `timeout` and `unlockTimestamp`) with a session start on another; with each instance's own clock the
comparison is off by their skew, which for unversioned entities and collections decides whether a stale load lands.
Hibernate asks of `nextTimestamp()` only that it increase (its `SimpleTimestamper`: milliseconds shifted left by 12
bits, a counter in the low bits; the timeout 60 s in those units), and Redisson and Hazelcast both take it from a clock
shared by the instances. Here: the store's time, read as `markStore()` reads it, kept as an offset to the instance's
monotonic clock and renewed periodically, and `nextTimestamp()` that offset applied, never below its last value. One
store read per renewal rather than per call (Redisson's choice), the remaining error half a round trip plus the
drift between renewals, milliseconds against a timeout of a minute. Versioned entities (`@Version`) are decided by
their versions regardless.

**Clearing a region.** Hibernate clears a region when the application evicts it (`Cache#evictEntityData` and the
like) and around bulk operations (an HQL `update` or `delete`, a native query naming the tables;
`BulkOperationCleanupAction`): `lockRegion` and `removeAll` before the statement, `unlockRegion` after the
transaction completes. For `READ_WRITE`, `lockRegion` returns nothing and `removeAll` does nothing, so the region is
cleared once, after the completion (`unlockRegion` calls `evictAll`); `NONSTRICT_READ_WRITE` and `READ_ONLY` clear it
before and after. Each clear is the region's `invalidateAll()`: one write of its control row, O(1) whatever the size,
every instance's copies dropped within the delivery delay (see "`invalidateAll` by the store's time, hidden on
read"). Two races stay open in Hibernate's design:
- **A load racing the bulk operation:** a session that read the database before the commit and puts after the clear
  writes a stale value. Hibernate's `get` and `putFromLoad` are separate calls, so the read of the cache and the write
  of the load cannot be one conditional write (option C of the `invalidateAll` repair would not reach it).
- **Locks dropped by the clear:** the cut-off hides lock rows too, so a stale load for a locked key can land.
Both are closed by Infinispan's rule for naked puts: `putFromLoad` refuses a load whose session began before the
region's last clear as this instance knows it (its own, or the `INVALIDATED_ALL` message of another). Open only for
the delivery delay of the clear's message, the bound every change here has. How the instance knows it:

**The invalidation epoch: an accessor in the core (proposed 2026-12-05, not built).** The core keeps a count of the
clears this instance made or heard of (`InternalCore#clears`, built 2026-12-05 for its own loads, change 1 of
"Narrowing the race by the epoch"): moved by its own `invalidateAll()` before the control row, by an announced control
row and by a gap. One method on the store view exposes it, opaque and per instance as `Mark` is, a getter over state
the core keeps anyway. Not the core's epoch, as first proposed: that also moves where nothing was cleared (once more
after the store clock's allowance, to distrust what was installed meanwhile, and on this instance's backdated
cut-offs), so a `putFromLoad` checking it would refuse loads in vain after every clear; the core's own loads did exactly
that until the parity tests caught it:

```java
interface Store<K, V> {
    /** This instance's present point in its sequence of clears (its own invalidateAll, announced ones, gaps). */
    Epoch epoch();
}

/** A point in one instance's sequence of invalidations: opaque, never compared with another instance's. */
interface Epoch {
    /** Whether this instance invalidated, learned of an invalidation or missed messages since it was taken. */
    boolean invalidatedSince();
}
```

The integration takes the epoch in `transactionJoined` (its own `CacheTransactionSynchronization`) and checks it
inside `putFromLoad`'s `compute` function, after the core's read, returning the current value unchanged (nothing
written) when it moved. Its properties:
- **No clock:** a count of events, not a time, so neither skew nor the store-clock offset enters; it replaces the
  per-region time of the last clear.
- **Conservative where it cannot tell:** gaps count (after lost messages the instance cannot tell whether it missed a
  clear), and so does every announced cut-off, its message not telling a full one from a backdated one: a few loads
  refused that could have been kept, never a stale one let through. This instance's own backdated cut-offs
  (`invalidateAllBeforeMark`, `invalidateAllOlderThan`) do not count: their cut-off lies before the mark, so a write
  after them keeps its value anyway ("Refill while serving").
- **Checked after the read:** only the moment between the core's read and its conditional write stays open, and
  nothing at all if a read reporting a newer cut-off moved the count too (to check in the code: the triggers above
  include no read).
- **Inside an atomic method, never a load:** `putFromLoad` checks it in its `compute`, which holds the clear lock's
  shared side from decision to commit, so this instance's own clear falls before the check or after the write. A load
  cannot do the same: change 1 tried three ways to let loads take the lock, and each failed a test (a deadlock with a
  remapping waiting for the load, a livelock when refused loads loaded again, a `get` answering a value the cache did
  not hold when refused loads answered uncached). Whatever needs a load atomic with an `invalidateAll` must get it from
  the store (option C of the repair, the control row checked in the conditional write), not from the instance.
- **Without it** (no core change at all): a marker key per region, written after each clear with the clear's
  store-derived timestamp, read before each `putFromLoad` (mostly from the local copy) and compared with the session's
  start; within the same delivery delay, at the cost of an extra key and read, and of a reserved key the integration
  must hide from statistics, size and iteration. The integration can be built either way.

**A feature of its own?** It can be built and released on its own: an interface, a method and a few lines exposing
state the core keeps, with no dependency on Hibernate. Its general use is cache-aside code that reads a source outside
the cache and writes the result: taking the epoch before the read and checking it in a `compute` before the write
keeps a value read before an `invalidateAll` out of the store, the racing load that "`invalidateAll` by the store's
time" accepts, closed for that code by its own choice. No user has asked for that, and Hibernate is its one known
consumer, so it is built with the integration, or on its own when a user asks to guard writes of their own. The
core's own loads use the count already: see "Narrowing the race by the epoch" in "`invalidateAll` by the store's time"
(an `invalidateAll` during a load counting as a removal: built 2026-12-05, narrowing the race to the delivery delay
and, for this instance's own clears, to a store round trip; a read moving the count: only with a consumer).

**Local copies: the delivery window.** After a commit, another instance serves its copy of the old `Entry` until the
invalidation reaches it (the delivery delay, milliseconds as a rule), so a session starting on it after the commit
can read the old entity; the store itself never serves it. Hazelcast's local region factory has the same window;
Redisson's integration has none, holding no local copies (a round trip per read); Infinispan closes it by invalidating
synchronously, the commit waiting for every node. Synchronous delivery (writes waiting for the other instances'
acknowledgement) is a mechanism this library does not have and the complexity budget argues against. If a user needs
the window closed: a setting per region whose reads go to the store (Redisson's position, a key lookup still cheaper
than the database's query), the local copies kept for the other regions.

**The query cache and the timestamps region.** A query's results are stored with the session's caching timestamp
(`QueryResultsCacheImpl`); before answering them Hibernate checks each table ("space") in the timestamps region, and
a space updated at or after that timestamp makes the results stale. `preInvalidate` sets a space ahead
(`nextTimestamp() + timeout`) before a statement and `invalidate` sets it back to the present after the completion:
plain `put`s, the second lowering the first on purpose, so a "never backwards" merge would be wrong. **A space missing
from the region counts as up to date** (`TimestampsCacheEnabledImpl#isSpaceOutOfDate`), so the timestamps region must
never lose a row while query results that predate it live: no store maximum size and no expiry for it, and a clear of
it followed by a clear of the query results. A missing local copy is harmless (the read goes to the store).

**Transactions.** The cache never takes part in the database's transaction: `READ_WRITE` and `NONSTRICT_READ_WRITE`
are Hibernate's asynchronous strategies, writing the cache before the statement (the lock) and after the completion
(the value), never inside it. A rollback leaves the lock to `unlockItem`, so the old value is not served and the next
load fills the key; a commit followed by a crash leaves the lock to its timeout. What the region keeps: no instance
serves a value from before a committed change once the change's message reached it, and the store never holds one
(per key exact; across a bulk operation within the delivery delay, see above).
- **On the application's own PostgreSQL** (or MariaDB, MySQL), nothing changes: the adapter writes on connections of
  its own, in auto-commit, and refuses one with an open transaction (`PostgresStore#requireNoTransaction`; a plain pool,
  never a transaction-aware data source). That is what the asynchronous strategies need: the `Lock` commits at once and
  is seen by every instance before Hibernate's `UPDATE` runs; written inside the transaction, it would stay invisible
  to the others until the commit and protect nothing.
- **Joining the transaction instead** (the entity row and the cache row committed together, `TRANSACTIONAL` in effect)
  was considered and rejected, as for the adapters in general (see "A deadline of the core's own"): a rollback leaves
  the writing instance's copy and version on a value that never existed, the others having heard of it; the cache
  rows stay locked until the commit, and the timestamps region, one row per table updated by every writing
  transaction, would queue the writers of a table behind each other; PostgreSQL's `now()` is the transaction's start,
  so a long transaction's rows look older than they are against the `invalidateAll` cut-off; and it would work only
  when the store is the very database Hibernate writes to.
- **A pool of the cache's own** (the integration's README states it): sharing Hibernate's pool, a transaction holds its
  connection and borrows a second for `lockItem`; with every connection held by transactions waiting for one, the pool
  deadlocks until its connection timeout. A small separate pool, or a shared one sized with headroom.
- **With JTA** (Jakarta EE), the container's data source enlists its connections, so the cache takes the non-JTA one
  (`<non-jta-data-source>`) or a pool of its own; otherwise its writes inside a transaction fail loudly (the open
  transaction refused, or the commit forbidden by the container).
- **The same server's load:** a store in Hibernate's database still saves work (a lookup by key instead of the
  query and its joins, most reads answered from the local copies), but misses and writes land on the server the
  second-level cache relieves; a database of its own, even on the same server, keeps them apart.
- **`READ_ONLY`:** `get` and `putFromLoad`, no locks; Hibernate refuses updates of the entities.
- **`NONSTRICT_READ_WRITE`:** no locks; `update` removes the key inside the transaction and `afterUpdate` removes it
  again after the completion; an insert caches nothing. A load racing the commit can land, as Hibernate documents.
- **`TRANSACTIONAL`:** not offered. Hibernate's support class (`EntityTransactionalAccess`) writes the cache inside
  the transaction (`insert`, `update`), correct only for a cache enlisted in it, which none of the stores' adapters is
  (their connections are their own, even on the application's own PostgreSQL). Hazelcast maps the strategy onto that
  class without enlisting, so a rolled-back change stays in its cache; Infinispan enlists for real, in its
  transactional configuration.

**Effort and open questions (estimated 2026-12-04).** Bigger than a thin integration: Spring's is 641 lines of main
code and 1,037 of tests, Micrometer's 389 and 288, OpenTelemetry's 551 and 346. This one needs about 1,300–1,600 lines
of main code (the `RegionFactory`; the domain data, query results and timestamps regions; access classes of its own
for the three strategies over entities, collections and natural ids, the read-write logic in one base; the `Entry` and
`Lock` records; the timestamper on the store's clock; the per-region record of clears; configuration per region; key
hashing) and likely 3,000–4,000 of tests (the three layers below). Weeks, not days. Open before building:
- **Many regions** (resolved: one cache per region holds, each its own discriminator in a shared table): Hibernate makes
  a region per cached entity class by default, 50–200 caches in a usual application. Tables are shared between caches (a
  discriminator per cache) and listening connections per database (see "Connection sharing: always per database"), but
  each cache's own costs (its heartbeat, maintenance, feed subscription and worker) times a hundred and more were
  unmeasured. Measured 2026-12-07 (`ManyCachesExperiment`, see History, "One poll per table"): one cache per region
  holds; threads, heap and CPU stay flat, and the store's idle load grows by about 0.15 calls/s per cache and instance.
  On MariaDB and MySQL it grew by one scan per second per cache as well, until their caches shared a poll per table
  (built 2026-12-08). The heartbeat's part grows with the instances as well, quadratically in its deliveries: see "Open
  work", Performance, "The heartbeat with many caches and instances".
- **The store's clock as an offset:** `markStore()` reads it once; an offset renewed periodically is new code. Discussed
  2026-12-09: kept in the integration, from a public `time()` of the store view (see "Open work", Features, "the store's
  time, public").
- **Serialization of Hibernate's entries:** `ForySerializer` without class registration, to be tested with real
  `StandardCacheEntryImpl` values and collection entries.

**Tests: no TCK to pass.** Hibernate publishes none for cache providers (checked 2026-12-04 on Maven Central):
`hibernate-testing` carries only `CachingRegionFactory`, a map-backed factory its own tests run against, and
`hibernate-dialect-testkit` is for dialects; the JSR-107 TCK tests JCache providers, on one instance. Hibernate's cache
tests live in its source repository; Infinispan and Hazelcast carry suites of their own (Infinispan's adapted from
Hibernate's, with concurrency tests for stale reads across nodes; from knowledge), and the Jakarta Persistence TCK
touches the shared cache only through `jakarta.persistence.Cache` on one instance. So the tests are ours, in three
layers:
1. **Hibernate's functional cache tests**, adapted to this `RegionFactory`: the access strategies, versions, minimal
   puts, bulk operations and the query cache on one instance, Hibernate's rules kept. The nearest to a TCK.
2. **Scenario tests across instances:** two or more `SessionFactory`s over one database and one store, on every
   adapter's topologies, one per race the design closes: two writers locking one key, a load racing a commit, a load
   racing a bulk clear, the lock of a crashed instance timing out, a space's row in the timestamps region never
   missing while results that predate it live.
3. **A property test with an oracle**, as `InternalPropertyTest`: random interleavings of transactions, loads,
   rollbacks and clears across instances, checking the invariant of "Transactions" above (the store never holds a value
   from before a committed change, no instance serves one once the change's message reached it); deterministic seeds
   and simulated time make the delivery window reproducible. This layer backs the correctness claims of the comparison
   below, which no one else's tests check.

**Compared with the others** (the design against shipped products; from their sources as read above):

|                                     | This design                                           | Infinispan                            | Hazelcast                                     | Redisson                               | `hibernate-jcache`     |
|-------------------------------------|-------------------------------------------------------|---------------------------------------|-----------------------------------------------|----------------------------------------|------------------------|
| `READ_WRITE` locks across instances | atomic (`compute` in the store)                       | atomic (validator, sync invalidation) | per JVM only                                  | per JVM only                           | per JVM only           |
| Clearing a region                   | O(1), the control row                                 | O(n), cluster-wide                    | O(n), `evictAll`                              | O(n) in Redis                          | provider's `clear()`   |
| Loads racing a bulk operation       | refused (Infinispan's rule)                           | refused                               | land                                          | land                                   | land                   |
| Timestamps                          | the store's clock, an offset (ms error)               | per node, synchronous invalidation    | cluster time                                  | a Redis counter, a round trip per call | each JVM's clock       |
| Reads                               | local copy                                            | local (invalidation mode)             | local (local factory) or the cluster          | a round trip each                      | provider's             |
| Window after a commit               | the delivery delay; closable per region (store reads) | none (the commit waits)               | the delivery delay (local factory)            | none (no local copies)                 | provider's             |
| Writes (`lockItem`, `afterUpdate`)  | a read and a conditional write, more on conflict      | a synchronous RPC to every node       | one put                                       | one put                                | one put                |
| `TRANSACTIONAL`                     | not offered                                           | enlisted in JTA                       | offered, not enlisted (rollbacks stay cached) | not offered                            | not offered            |
| To operate                          | the database already run                              | a cluster (embedded or servers)       | a cluster (embedded or servers)               | Redis                                  | the provider's         |
| Maturity                            | not built                                             | WildFly's default                     | years in production                           | years in production                    | Hibernate's own module |

Better on correctness (atomic locks, bulk races closed) and operations (no cluster, O(1) clears), on par with Infinispan
there; worse where JTA or synchronous invalidation is needed, slower to write than a single put, and on a SQL store
the timestamps region's row per table is a hot row (contention, and dead tuples on PostgreSQL) under query-cache-heavy
writing, which a Redis store or an in-memory grid takes better. In short: the one `READ_WRITE` cache correct across
instances and local-read fast, over the database already run.

### JCache provider (designed 2026-11-20, brought up to date 2026-12-01, not built; on demand since 2026-11-23)

*Kept as the design for a user asking for JCache itself; the frameworks get integrations of their own first (see
"Integrations per framework, not JCache first"). Its per-instance parts, marked partial below, would be documented
as such.*

*Paused (2026-12-01, the user's decision).* Bringing the design up to date turned up a gap in each round (keep on update
needing core support, access expiry against the copies' cap, the bound of rows written for access expiry, the last two
settled the same day, after the TCK spike by the access written through to the row in the background), since JSR-107
describes a cache with one central state and each of its rules that assumes it meets copies on several instances. More
are likely (`Duration.ZERO` on update as a removal, the `CacheWriter` called again when a conflict decides once more,
expired events timed by the copies rather than the rows, entry processors and `loadAll` with `replaceExisting` against
read, decide and conditional write, the statistics and MXBeans per instance), each a round of its own, while nobody has
asked for JCache and the frameworks need little of it. So the design stops here, as it stands below. What it produced
for every user stays in "Open work": Caffeine's `Expiry` for the store's age (under creation, update and keep), and the
findings on the write telling what it replaced. **Open when it is taken up**, besides what the spike finds: keep on
update for `CreatedExpiryPolicy` (the core's `expireEverywhereAfter(DistributedExpiry)`, not built), and the suspected
gaps not yet analysed: `Duration.ZERO` on update or access (a removal, by a write or by a read), the `CacheWriter` and
entry processors run again when a conflict decides once more (decided 2026-12-01, see the spike's findings), expired
events timed by the copies' lazy expiry (and none for a row expiring with no copy held), `loadAll` with
`replaceExisting` false (existence per key, a read), `destroyCache` and the store's data while other instances use the
cache (decided 2026-12-02: emptied for every instance, closed here, the table kept), the configuration against how
Hibernate and Spring create caches (checked 2026-12-02 from knowledge: the design holds, the frameworks served by their
native integrations), and store-by-reference over a serialized store. Known partial guarantees, to document: other
instances' changes fire no events, access expiry renewed in the store before the row runs out, early only where the
renewing instance dies first, statistics and MXBeans per instance, `iterator()` weakly consistent (a key twice on
Redis), and `removeAll()` with a writer, removed-event listeners or statistics, whose scan misses keys written before
its cut-off. **When it is taken up: a spike against the TCK first** (a minimal provider on the public API, run once
against the TCK), whose failing tests give the complete list of gaps at once, to decide on with all of them in view,
rather than one gap per round of design.

*The spike (2026-12-01, the user's request): 475 of the TCK's 479 tests pass,* a provider of about 1,300 lines on the
public API only (`asMap().compute` for every write, so each decides atomically and knows created against updated and
the old value; `store().entries()` for `iterator()` and `removeAll()`; statistics and MXBeans of its own; events through
Caffeine's eviction listener for expiry), on the in-memory store, the annotation tests left out; kept in the session's
scratchpad, not in the repository. The four failures: `CachingTest.dummyTest` (a self-check implementations exclude by
an exclude list), two statistics of entry processors (the spike's counting), and one real gap below. The TCK showed:
- **The policy cannot be probed.** The TCK counts every call of the `ExpiryPolicy` (`CacheExpiryTest`), so neither a
  call at build time nor a second call per operation (the provider's and the copy's `Expiry`) passes: the provider
  calls the policy once per operation and hands the decision to the copy's expiry on the same thread, and applies
  access by `policy().expireVariably().setExpiresAfter` (public API, Caffeine's). "The provider compares the durations
  once" (above) is wrong.
- **Nor can the mode be told by the policy's class.** The TCK wraps policies (`ExpiryPolicyServer` and its client), so a
  `CreatedExpiryPolicy` arrives as an unknown class; taken for one extending on access, its cache used the maximum age
  for the store only with a fixed bound (the policy's duration being unknown without a call), its rows outlived the
  entries, and `removeAll()` over the scan removed 100 entries already expired (`testCacheStatisticsRemoveAll`, the one
  real failure). The mode decided per cache at build needed a policy's behaviour before its first call. Settled the same
  day without a mode: the access carried to the row in the background, renewed at its deadline since 2026-12-02 ("Keep
  on update", 1), weighed against the rows aged per entry with the copies not capped by them (the maximum age for the
  store only allows that for one age for all only, its trust rules resting on rows living at least five heartbeat
  intervals) and the mode chosen by configuration (one setting cannot serve the TCK's caches). Its messages are open: a
  silent touch is the remedy considered.
- **Keys need a hash.** JCache keys are arbitrary objects, and a key type other than the built-in ones fails without
  `Hashable` or a `HashProvider` (`Date`, the TCK's `domain.Identifier`). The spike hashed the serialized key
  (`withHashProvider`, public), correct only where equal keys serialize to equal bytes (not for every type, a set's
  order, say). **Decided 2026-12-01 (the user's choice): as the Spring integration does, no serialized hash.** A key is
  hashed by the user's `HashProvider` from the provider's configuration where it gives a hash, else by `Hashable`, else
  by the built-in hash; any other key is refused with the core's message (implement `Hashable`, or set a
  `HashProvider`). One rule for both integrations, no serialization on the hit path, no hidden requirement on how equal
  keys serialize, and an unsuitable key fails at its first use instead of landing in two rows. The cost: keys the
  library does not know need that step, unlike Hazelcast and Redisson, where any serializable key works, so the error
  message and the README make it a short fix; and the TCK runs with a `HashProvider` in the builder function its caches
  are created with (for `Date` and `domain.Identifier`), its compliance holding with that configuration, which the
  documentation names as what such keys need. Weighed the same day: **(c) the serialized key as the last resort,** as
  the distributed providers do (Hazelcast compares map keys by their serialized form and documents that equal keys must
  serialize to the same bytes, naming an unsorted set as a bad key; Redisson's `RMap` uses "serialized state of key
  instead of hashCode or equals"; Infinispan's remote client compares marshalled bytes, from memory), which they get for
  free, shipping the key as bytes anyway, and which here costs a serialization per access (a `Date` 288 ns and 2.7 KB, a
  local hit 411 ns), and so a memo of its own (weak keys found by `equals`: 67 ns and 73 B, see "How a message finds the
  held key", its rejected alternatives); and built-in hashing widened to records (component-wise, as their `equals` is
  by specification) and the JDK's value types, a core feature on its own for plain users, not taken up. With the hash
  provider's `null` leaving a key to the core (built 2026-12-02, see "Built from the list of later work"), the provider
  passes the user's provider on and adds nothing of its own.
- **Invisible to the TCK in one JVM:** keep on update (the spike kept the copy's remaining time,
  `expireVariably().getExpiresAfter`, which passes where the copy is held; the row's keep across instances still needs
  the core's `expireEverywhereAfter(DistributedExpiry)`), and the writer and entry processors run inside the decision,
  so a conflict deciding once more runs them twice (no conflicts in one JVM). The keep is the core's `Expiry` (decided);
  the writer and entry processors below.
- **The writer and entry processors after a conflict (decided 2026-12-01).** JSR-107 calls the `CacheWriter` before the
  entry changes and leaves the entry unchanged where it fails; entry processors run atomically on one entry. The core
  decides optimistically (read, decide, write conditionally on the version), and a conflict decides again, so whatever
  runs in the decision runs again. For an entry processor that is its nature here, as for `asMap().compute` ("may run
  more than once"): documented, its logic idempotent and without side effects outside the cache. For the writer it is
  worse than twice: it can be told a decision that then does not happen (`putIfAbsent` finding the key absent writes `v`
  through, the conditional write is refused by another instance's `w`, the second decision writes nothing, the database
  holding `v` or `w` by the order of the two writers). **Taken: the writer called again where a conflict changed the
  decision** (provider only: it keeps what it last told the writer and calls it again with the new decision, or after
  `compute` with the value that stands, or a delete), so the writer ends with what the cache holds; it may be called
  more than once, which `write(entry)` and `delete(key)` bear; a plain `put` without listeners or a keep goes through
  the advancing write, one call and no rerun. The invariant kept: the cache never holds, at any moment, a value the
  writer rejected. A writer failure is mostly the database refusing a value (a constraint, a rule), and a cache ahead of
  its database does not heal and spreads (another instance builds on the value and writes its own through), while a
  database ahead of or apart from the cache heals at the next miss. What remains: two instances writing a key at the
  same moment reach the database in either order (a plain `put` each), the limit of write-through without a lock,
  documented; a follow-up call that fails after a conflict leaves the two apart. As in Caffeine, whose `CacheWriter`
  left in 3.0 for write-through inside `Map.compute` (once, under the entry's lock, in one JVM), and its JCache adapter
  (every operation inside such a `compute`): the same once per operation here unless instances conflict. The writer runs
  while the key is reserved on this instance, so a slow writer delays other operations on that key here, as Caffeine's
  entry lock does. Weighed: **the cache written first, the writer after, the cache reverted where it fails** (the writer
  exactly once and only for decisions that happened, no store operation more but on a failure), rejected: between the
  write and the revert other instances see a value the database may refuse and can build on it (a `replace` conditioned
  on it succeeds, the revert then yields to it, and its writer writes a value derived from one never stored), and a
  revert the store does not take leaves it; **a lock per key across instances** for caches with a writer (exactly once
  and serialized, as Hazelcast runs the writer and entry processors on the partition owner, at least once on failures by
  its own account), two store writes more per operation, on demand only. Redisson's `JCache` (its `JCache.java`, read
  2026-12-01) runs, by default, one script per operation without a lock, the writer after the update and asynchronously,
  removing the value where it fails, and entry processors in the caller's JVM, not atomic across clients; a per-key
  `RLock` only where the TCK's `org.jsr107.tck.management.agentId` is set, so it passes the TCK in another mode than it
  runs in, which this provider does not do. **Built as a proxy around the writer** (noted 2026-12-02, the user's idea):
  per operation, the provider wraps the user's writer; the first call goes through at once, before the cache changes; a
  rerun with the same decision is swallowed, one with another decision goes through, and after `compute`, where the
  decision wrote nothing because another instance's value stands, that value (or a delete) once: option taken, in one
  place. A proxy holding the call back until the decision is final would run the writer after the change, the reverting
  option rejected above. **On demand, the step up without a core change: a writer that keeps its change open.** Where
  the writer can hold a transaction (JDBC, JPA, Spring's `PlatformTransactionManager`), the proxy begins one, the writer
  writes into it (a constraint or a rule failing here, before the cache changes), the conditional write follows, then a
  commit, or a rollback on a conflict and a fresh attempt: the database gets exactly the decision that happened, once,
  and the cache runs ahead of it only where a commit fails after the store write, an infrastructure failure, not a
  refused value; a database lock held for the store write meanwhile. JSR-107's `CacheWriter` knows no transaction, so an
  optional interface of the provider (`begin`, `commit`, `rollback`, or an adapter to Spring's transaction manager),
  plain writers keeping the option taken; a candidate for the first version after the provider itself, most writers
  writing to a transactional database. **Exactly once for every writer only with a deep change:** a reservation in the
  store, the row marked as pending with this instance's decision by a first conditional write (readers keep the old
  value, others conflict), the writer once, then a second write making it final or removing the reservation: two store
  writes per operation with a writer and a row state of its own in every store and every feed, with recovery where an
  instance dies between them; the lock per key above built into the row, on demand as that one. A hook for the writer in
  the core instead of the provider (weighed the same day) changes the order no more than the provider does: a decision
  is final only after the conditional write, and the writer runs before it; it would add write-through to the core,
  which Caffeine dropped in 3.0 for `Map.compute`. So: a plain writer, no core change: the proxy; a writer with a
  transaction, no core change: the transactional proxy; exactly once for any writer: the reservation.
- **Registration:** the class-loader tests (`CachingProviderClassLoaderTest`) find the provider only through
  `META-INF/services`, against the decision to leave it out ("Registration"): the file on the TCK run's test class
  path only (decided 2026-12-02, see there).
- **Passing as designed:** expiry and its events (Caffeine's eviction listener on the copies), `Duration.ZERO` on
  creation, update and access, read-through and `loadAll`, write-through and its partial failures, entry processors,
  listeners with filters and old values, store-by-value by Java serialization, `iterator()` and `removeAll()` through
  the scan, statistics and MXBeans on the platform MBean server, type checks and the provider's life cycle.

*Events across instances (noted 2026-11-23, after the change listener was parked):* JCache's listeners need, per event,
the key, the value, created vs. updated as separate types, optionally the old value, and expired events. Other
instances' events depend on the change listener's key problem (see "Change listener", "Parked: the key"), in a stricter
form: values are in the messages even less than keys (a read per event, or values in every message, far larger than
keys), created vs. updated is not knowable for a `put` nor on polled stores, old values are gone once overwritten, and
expiry is housekeeping the listener deliberately does not report. Only this instance's own events are clean: the
`compute` deciding each operation knows key, value, old value and created vs. updated without any message. A provider
with events for its own operations only is possible, as in-process implementations behave, but in a cluster users
expect every instance's events, which this design cannot deliver cleanly.

*Reachable, in parts (noted 2026-11-28):* the provider is on demand by decision, not blocked; what cannot be reached is
JSR-107's full behaviour across instances, and only in parts:
- across instances already: `get`, `put`, `remove`, `clear`, `removeAll()` (both `invalidateAll`, every entry on every
  instance) and the atomic operations (`putIfAbsent`, `replace`, ...); expiry on creation and update through the
  store's maximum age per entry, and keep on update by a read and a conditional write in the provider ("Keep on
  update", below), which needs more of the core than the public API gives;
- reachable with the store scan (`Store.scan`, built 2026-11-28, see "Inspection API"): `iterator()` over every
  entry, and the writer calls (`CacheWriter.deleteAll(keys)`) and removed events of `removeAll()` for every key, at
  least once on Redis (a key rewritten during the scan comes again; the provider would document it);
- local only, as with every near cache: expiry on access (a read served from a copy reaches no store; shared, it
  would cost a store write per read) and statistics;
- not reachable cleanly: listener events for every instance's changes (above), the one part weaker than the near-cache
  providers it would stand beside. None of them promises cluster-wide events without loss either (see "How others
  deliver events").
So a provider would stand at the level of Redisson's local caching and Hazelcast's and Infinispan's near caches, events
the one weaker point and the consistency of the copies the stronger one. The TCK runs one instance and would hide the
per-instance parts, not remove them, so they would be documented as such, not covered by a claim of compliance.

**What:** a JSR-107 provider in `...integration.jcache` (`javax.cache:cache-api` 1.1, optional), for the frameworks that
plug in caches through JCache: Hibernate's second-level cache (`hibernate-jcache`), Micronaut, and Spring on
`JCacheCacheManager` (see "Which framework through which integration").

**Positioning: a near cache behind JCache, over any store (researched 2026-11-20).** Local copies in front of shared
state behind the standard API are an established kind of JCache provider: Redisson's JCache with local caching, the near
caches of Hazelcast's and Infinispan's clients (Ehcache 3's tiers are local storage tiers, not copies of shared state).
JSR-107 defines no two-tier API, so the tiers are the provider's configuration, and applications see one flat
`Cache<K, V>`, as they would here. In those providers the JCache semantics come from the central side (events, per-entry
expiry and entry processors run in the grid or on the server); the near cache only speeds up reads, and a read served
from it reaches the central side as little as one served from L1 here: access expiry, read statistics and read events
stay local with any near cache. Their weak point is staleness: copies invalidated fire-and-forget (Hazelcast documents
invalidations lost and a reconciliation task, 60 seconds by default, for copies that would otherwise stay stale
indefinitely). Here the truth is any store (PostgreSQL, MongoDB, Redis, MariaDB, MySQL), and the copies are kept
consistent by versions and conditional writes, messages delivered at least once with gaps detected and copies
revalidated, the heartbeat, and the maximum age as the final bound: consistent near caching over any store is the
distinguishing feature, not a cheaper copy of a grid.

**How others deliver events:**

- **Caffeine's adapter (one JVM):** each operation runs as a `compute` on its own map, whose remapping function sees the
  entry before and stages the event that applies (created, updated with the old value, expired, removed); an
  `EventDispatcher` publishes after the commit, a queue per listener and key (ordered per key, parallel across keys, on
  a shared executor), synchronous listeners awaited before the operation returns; evictions through Caffeine's eviction
  listener. Complete because data and changes are in one map.
- **Redisson:** every operation's Lua script publishes its event on Redis pub/sub with key, value and old value (the
  store producing the event with the change), expired events from a background eviction task over a per-entry timeout
  set; pub/sub is fire-and-forget, so a disconnected subscriber misses events.
- **Hazelcast:** listeners cluster-wide; its documentation warns that events may get lost on failover.
- **Infinispan:** events raised only where they happen by default; cluster-wide listeners opt-in, at least once, long
  without expiry events.
- **Ehcache 3 clustered (Terracotta):** "clustering is not yet compatible with event listeners" (Ehcache 3.2, Terracotta
  Ehcache 10.3); nothing found that this changed.

So no provider promises cluster-wide events without loss; where they are complete with values, the store produces them
with the change (Redisson). Sources: Hazelcast's manual ("Distributed Events", "Near Cache Consistency"), Red Hat Data
Grid's developer guide (listeners, clustered listeners), Ehcache's "Cache Event Listeners" (3.2) and Terracotta Ehcache
10.3's listener introduction, Redisson's `JCache.java` and its blog on JCache with Valkey or Redis, Caffeine's `jcache`
sources (3.3.1).

**Our own implementation, not Caffeine's adapter (decided 2026-11-20):** Caffeine's `jcache` artifact implements JSR-107
in `CacheProxy` on a Caffeine `Cache<K, Expirable<V>>`, and a `DistributedCache` is one, but its expiry times come from
the ticker (`System.nanoTime()`, meaningless in another JVM), access expiry changes the held object in place (never
reaching the store or other instances), its events are this JVM's only, and it needs its internal classes
(`CacheManagerImpl`, `CaffeineConfiguration`, a constructor changed within 3.x). So the provider is built on
`DistributedCache`, with Caffeine's adapter the reference to read for each JSR-107 detail.

**Registration:** no `META-INF/services/javax.cache.spi.CachingProvider` in the artifact: every application with the
library on its classpath would register the provider, and one with another JCache provider (Ehcache, Hazelcast,
Caffeine's) would then fail on `Caching.getCachingProvider()` (more than one provider). The provider is named
explicitly, as the frameworks let it be: `Caching.getCachingProvider("...DistributedCaffeineCachingProvider")`,
`hibernate.javax.cache.provider`, Spring Boot's `spring.cache.jcache.provider`. One artifact stays (the package rule),
unlike Caffeine's separate `jcache` artifact, which can register itself. **Confirmed 2026-12-02 after the TCK spike**
(whose class-loader tests find a provider only through the file): the file on the TCK run's test class path only,
documented as such (the cache behaves the same, only how it is found differs). Naming the provider costs users
nothing extra: a provider found without its configuration cannot build a single cache (the adapter and its client,
the serializers, the hash provider), so they configure it anyway, programmatically (`register(...)`) or by the
`CacheManager`'s URI naming a builder class, and name it beside that (Spring Boot's `spring.cache.jcache.config` and
`spring.cache.jcache.provider`, Hibernate's `hibernate.javax.cache.uri` and `hibernate.javax.cache.provider`), or add
the file to their own resources for discovery without arguments, a one-line opt-in. Used without configuration, the
provider fails at the first `createCache` with what to do ("No builders for cache manager <URI>: call register(...)
or use a URI naming a builder class"). Weighed: the file in the artifact, as Ehcache 3, Hazelcast and Redisson ship
it, with "Multiple CachingProviders" their users' known stumbling block (from memory), where adding this library would
break another provider's lookup without arguments; a separate artifact holding only the file, as Caffeine's and
Infinispan's are, which would spare one line beside a configuration needed regardless, for a second artifact.

**Configuration, both ways (decided 2026-11-20), as Caffeine has both:** JSR-107's calls carry no store, while
frameworks create caches by name with standard configurations (`createCache(region, new MutableConfiguration<>())`,
`getCache(name)`). So, as in the Spring integration, a function gives each cache name its builder, and the JSR-107
configuration is applied on top (read-through, write-through, expiry, statistics, listeners):
- **Programmatic:**
  `DistributedCaffeineCachingProvider.register(name -> DistributedCaffeine.newBuilder(adapter(name))...)`, per
  `CacheManager` URI or as the default, at startup before the framework creates its caches: for applications with
  dependency injection, whose clients are at hand (Caffeine's counterpart: `TypesafeConfigurator.setFactoryCreator` and
  `setConfigSource`, static, the first `@Inject`).
- **Declarative:** the `CacheManager`'s URI names a class giving the builders
  (`distributed-caffeine:com.example.CacheBuilders`, a no-argument constructor), the channel every framework exposes
  (`hibernate.javax.cache.uri`, Spring Boot's `spring.cache.jcache.config`): for setups without dependency injection,
  the class building its own clients (Caffeine's counterpart: a Typesafe Config file found by the URI,
  `caffeine.jcache.<name>`, with class names for loaders, writers and listeners).
- A `DistributedCaffeineConfiguration` (a `MutableConfiguration` carrying one cache's builder) for programmatic use;
  specs (`withSpec`) for settings read as strings. No Typesafe Config.

**Against how the frameworks create caches (checked 2026-12-02 from knowledge; their sources to be read before
building).** Hibernate (`hibernate-jcache`) takes `hibernate.javax.cache.provider` and `hibernate.javax.cache.uri`, gets
the `CacheManager` by the URI and per region `getCache(name)`, creating a missing one by
`hibernate.javax.cache.missing_cache_strategy` with `new MutableConfiguration<>()`; its keys are its own classes
(`CacheKeyImplementation`: entity name, id, tenant; the id alone with `hibernate.cache.keys_factory=simple`; natural ids
a class of their own). Spring Boot (`JCacheCacheManager`) takes `spring.cache.jcache.provider` and
`spring.cache.jcache.config`, creates each of `spring.cache.cache-names` with a `Configuration` bean or
`new MutableConfiguration<>()`, and lets `JCacheManagerCustomizer` beans create caches of their own; its keys are method
arguments, several or none a `SimpleKey`, and null values Spring's `NullValue`. So both create caches by name with a
default configuration, which the function from cache name to builder serves; the design holds. Three things with it:
- **Dependency injection:** a builder class named by the URI is made by its no-argument constructor and cannot get a
  framework's beans (the `DataSource`, the `MongoClient`). With Spring, a `JCacheManagerCustomizer` bean, injected,
  creates the caches with a `DistributedCaffeineConfiguration`; Hibernate inside Spring, `register(...)` in a bean the
  `SessionFactory` depends on; the URI class only without injection, building its own clients. The others take the
  same way: Hazelcast names an existing `HazelcastInstance` by a property (`hazelcast.instance.name`), Redisson carries
  the client in its configuration (`RedissonConfiguration.fromInstance`), Ehcache 3 has a programmatic configuration
  (`Eh107Configuration`), Caffeine a `FactoryCreator` for the container (from knowledge).
- **Keys:** keys are hashed as in the Spring integration (see the spike's findings), so Hibernate's
  `CacheKeyImplementation` and Spring's `SimpleKey` are refused through JCache without a `HashProvider`; Hibernate's
  simple keys work where the ids are built-in types. The others serialize keys for the network anyway (Hazelcast,
  Redisson, Infinispan's remote client) or compare them in the heap (Ehcache), so any key works there: the one
  difference this provider has, the cost of the hashing chosen.
- **Store-by-value:** `new MutableConfiguration<>()` stores by value, a copy on every `get` and `put`, for Hibernate's
  entries a serialization each read on top of the library's (Caffeine's adapter copies alike by default), and through
  Hibernate's default configuration not easily switched off.
So the frameworks are served by their native integrations, not through JCache: Spring's
`DistributedCaffeineCacheManager` hashes `SimpleKey` and handles `NullValue` itself, and the planned Hibernate
`RegionFactory` would hash Hibernate's keys without copies. The distributed providers do likewise, each with a Hibernate
integration of its own (`hazelcast-hibernate`, `redisson-hibernate`, `infinispan-hibernate-cache`) and Redisson a Spring
cache manager of its own, while Ehcache 3, local first, left its own Hibernate integration for `hibernate-jcache` (from
knowledge). The provider's documentation says it: for Spring and Hibernate the native integration; JCache for code using
it directly and for frameworks without one (Jakarta EE, Micronaut's JCache module).

**Mapping onto the core:**
- `get`, `put`, `remove`, `getAll`, `putAll`, `containsKey`: the core's operations, distributed as they are.
- `putIfAbsent`, `replace`, `getAndPut`, `getAndRemove`, `getAndReplace`, `remove(k, v)`, `invoke` and `invokeAll`
  (entry processors): `asMap()`'s atomic methods, decided against the store by conditional writes.
- Read-through (`CacheLoader`) and `loadAll`: the cache's loader. Write-through (`CacheWriter`): called by the instance
  making the change, before its store write, as JSR-107 has it.
- `ExpiryPolicy`: the creation and update durations as the write's maximum age per entry (`Write#expiresAfter`, built in
  0.10.0), an expiry time on the store's clock, so an entry expires alike on every instance, also one reading it later,
  maintenance expires the row at its time and announces it; `Duration.ZERO` a row expired at once (no created event at a
  creation, an expired one at an update; see "Open work", creation, update and keep); a keep on update (`null`) as
  below. Access extends the accessing instance's copy at once and the row before it runs out, renewed in the background
  ("Keep on update", 1, and "Open work", creation, update and keep).
- `clear()` and `removeAll()`: `invalidateAll`, on every instance. They differ in what JSR-107 tells: `clear()` calls
  no writer, fires no event and counts no removal, so it is `invalidateAll` exactly; `removeAll()` calls
  `CacheWriter.deleteAll(keys)` with every key, fires a removed event per entry and counts each in the statistics, so it
  needs the keys, which `invalidateAll` (a cut-off, no keys) does not know: it scans them first, then invalidates. Only
  where something listens: without a writer, a listener for removed events and statistics, `removeAll()` is
  `invalidateAll` alone, without a scan. With one, weakly consistent: a key written between the scan and the cut-off is
  removed but neither written to the writer nor announced, and on Redis a key rewritten during the scan can come
  twice (noted 2026-12-01 on the user's question whether `removeAll()` is not just `invalidateAll`).
- `iterator()`: `store().entries()`, every entry the store holds, weakly consistent (a key rewritten meanwhile can
  come again on Redis); `Iterator.remove()` as `remove(k)`.
- `CacheManager.destroyCache(name)` (decided 2026-12-02): JSR-107 makes it the cache's `clear()` and `close()`, the
  name free again, also for another configuration. So `invalidateAll`, empty for every instance as `clear()` is; the
  cache closed here (its resources and background tasks released, its MXBeans unregistered) and its name released in
  this manager; the table or collection kept, which the other instances go on writing to (removing it is an
  administrator's act, not the cache API's). The other instances' caches stay open (another JVM's manager holds them)
  and find the cache empty, as after a `clear()`. A cache created again by the name maps to the same table, which is
  how the instances find each other, so it starts empty by that `invalidateAll` (the spike gave each created cache a
  table of its own, so it started empty for nothing). Created again with another configuration (another value type or
  serializer), it cannot read what an instance still on the old one writes (unreadable rows, counted and taken as
  missing, as for any two instances set differently): documented, a cache's configuration changed on every instance.
  Weighed: closing it here only, the data kept (against JSR-107's `clear()`: a cache created again would find the old
  values); closing it on every instance too (no JSR-107 requirement, a control message of its own, other parts of an
  application broken without warning); dropping the table (every other instance's next write failing). Caffeine's
  adapter clears and closes in its one JVM; Hazelcast and Redisson remove the data cluster-wide (from memory).
- Store-by-value (JSR-107's default): copies through the cache's value serializer; store-by-reference as configured.
  **The serializers (decided 2026-12-02):** the builder's, as every cache's, so with nothing set the library's default,
  Fory, "out of the box over secure by default", its hardening documented as everywhere (`ForySerializer.allowing`,
  `JavaObjectSerializer.allowing`); no default of the provider's own. JSR-107 asks of store-by-value copies, not Java
  serialization (Caffeine's adapter copies by it, its own choice; the spike used it as a shortcut). Fory takes
  `Serializable` classes too (the TCK's domain) and others besides, is much faster and more compact, which counts twice
  here, at every store access and at every copy, and keeps a JCache cache in the same format as a plain one on the same
  store; Java serialization carries the same threat and needs an allow list as much. Documented: store-by-value needs no
  `Serializable` with the default, unlike other providers; a class changed between deployments is read as everywhere (a
  row an instance cannot read counted as unreadable, taken as missing, loaded again); Java serialization a line in the
  builder (`JavaObjectSerializer`) for objects with their own `writeObject` and `readObject`. **Their class loader
  (decided 2026-12-02):** JSR-107 gives each `CacheManager` a class loader for loading the classes of keys and values.
  Fory fixes its class loader when it is built (one given by `ForyBuilder.withClassLoader`, else the building thread's
  context class loader, else its own; read from its bytecode, 1.7.8), so the default `ForySerializer` takes the context
  class loader of the thread building the cache; `JavaObjectSerializer` reads through a plain `ObjectInputStream`, so
  effectively the library's own class loader, with no other to give. In an application server, where the library may sit
  in a shared directory and the cached classes in one application, the first holds where the cache is built on that
  application's thread, the second fails (`ClassNotFoundException`, for plain users of it today as well). So the
  provider sets, where the user's builder sets no serializers, the default itself, Fory built with the manager's class
  loader, JSR-107's expectation kept by construction; serializers the user sets are the user's, documented (built with
  the manager's class loader in an application server), as the provider cannot reach into any serializer; copies take
  the value serializer's. A test with a class only a class loader of its own can load (a `URLClassLoader`), as the spike
  passed the TCK's class-loader tests on a flat class path where the library's class loader saw every class. The
  library's part, `JavaObjectSerializer` given a class loader, was built 2026-12-02 (`withClassLoader`).
- Statistics and the management MXBeans: per instance, from `stats()` and `distributedStats()`.
- Events for the changes made through this instance only, complete as JSR-107 has them (created, updated, removed,
  expired, with old values where asked), as Infinispan's listeners are by default; the TCK runs one JVM and is passed
  so. Other instances' changes fire no events: the change listener they would come from is parked ("Events across
  instances", above), documented as the provider's one weaker point.

**Event flow, after Caffeine's adapter (2026-11-20):** there, `CacheFactory` registers the configuration's listeners and
`CacheProxy.registerCacheEntryListener` later ones with an `EventDispatcher`, a registration each: the listener wrapped
in an `EventTypeAwareListener` (calling `onCreated`, `onUpdated`, `onRemoved` or `onExpired` as the listener implements
them), its filter, and whether it is synchronous and wants old values. Every operation runs as a `compute` whose
remapping function sees the entry before and publishes the event that applies (`publishCreated` without,
`publishUpdated` with the old value; created after an expired event where the entry before had expired); the events are
staged until the computation commits, then chained per registration and key (each waiting for the key's previous one)
and run on the executor; synchronous ones are awaited after the operation, a listener's exception thrown to the caller;
evictions arrive through Caffeine's eviction listener as quiet events (nobody waiting). The dispatcher is a public
class, but internal: the jar declares only `...jcache.configuration`, `.copy` and `.spi` as its exported packages (its
manifest; no `module-info`, an automatic module). So the provider has a dispatcher of its own after that one (about 400
lines), the seam where this instance's events and, later, other instances' (from the change listener, quiet, as updated,
removed or expired) meet.
**Asynchronous listeners (decided 2026-12-02):** that dispatcher, ported from Caffeine's `EventDispatcher` with its
attribution (Apache 2.0, as this library), adapted: events staged in the operation and published after its commit,
chained per registration and key, asynchronous ones on the cache's executor (the builder's Caffeine setting,
`ForkJoinPool.commonPool()` by default; no setting of its own), synchronous ones awaited, their exception the caller's.
The order per key holds as the core reserves a key on this instance for an operation, so its events arise in the
order of the commits. Documented: a slow asynchronous listener lengthens its keys' chains in memory, without a bound at
first, as in Caffeine; on close, pending asynchronous events are delivered as far as the executor still runs, then
dropped (JSR-107 leaves it open). Weighed: every event synchronous, as the spike delivered them and the TCK passed
(allowed, asynchronous meaning only that the caller need not wait), which would let a slow asynchronous listener slow
every write, the opposite of what one is chosen for; a thread per listener (the order kept, but one slow key holding
every other up).

**What an event costs here (decided 2026-11-20):** Caffeine's adapter decides every operation by a `compute` on memory;
here the atomic methods decide against the store: a plain `put` is one round trip (an advancing write, no read), an
atomic method on a trusted held copy one (a conditional write on its version), on a key not held two (a read, then the
conditional write). Deciding every `put` by a `compute`, only to tell created from updated, would double the store time
of many. So the entry before is decided only where something needs it: a registration for created or updated events or
one wanting old values, an expiry policy treating creation and update apart (`CreatedExpiryPolicy` keeps an entry's
expiry on update, so needs the entry before; `EternalExpiryPolicy`, the default, needs nothing), and the methods that
return or compare it (`getAndPut`, `getAndRemove`, `getAndReplace`, `putIfAbsent`, `replace`, `remove(k, v)`, atomic in
the core already). Per operation, as the registrations and the policy stand:
- nothing needs it: the plain write, one round trip (Hibernate's, Spring's and Micronaut's usual case);
- needed, the key held as a trusted copy: a conditional write on its version, one round trip, the copy giving updated
  and the old value;
- needed, the key not held: a read and a conditional write, two round trips, paid only by caches whose configuration
  asks for it.

**How others avoid the read:** they decide where the data is, in the write itself. Redisson's `put` script checks
`hexists` on the server (created or updated in the one round trip) and fetches the old value only while a counter in
Redis says a registered listener wants it (`oldValueRequired`), publishing on a channel per event type (its
`JCache.java`); Hazelcast and Infinispan run each operation on the partition owner holding the entry, which sees it
before the change and skips events and previous values nothing needs (from their designs, not checked again). None adds
a read to a `put`.

**The write telling what it replaced, not in the first version (checked 2026-12-01, see "Open work", "The write telling
what it replaced"):** the store reporting in the write whether a value existed and the old value would make the third
case one round trip: possible in the same call on PostgreSQL (`RETURNING old` from 18, a locking CTE before), Redis
(the write script) and MongoDB for single keys (the document before, at the proposed version), not on MariaDB and
MySQL, nor in MongoDB's bulk write. The first version reads where the answer is needed, on every store alike; the
extension comes as a speedup once measured, the read staying its fallback. Not lazily: once written, the old value is
gone from the store, so the read is made before the write, while a registration wants old values or for a `getAnd...`
method. A trusted held copy needs no read at all.

**What JSR-107 needs beyond the core (checked 2026-11-20, every method of `Cache`, `MutableEntry`, `CacheWriter` and the
`CacheManager`'s switches):** besides the entry before for events and expiry (above), six places ask for what the core
cannot answer cheaply, or at all:
- **Whether a value existed:** `remove(k)` returns `true` only if a value was removed, an answer every caller gets, so
  always decided: a read and a conditional tombstone (two round trips, one with a trusted copy); with the write result
  reporting "existed before" (above) one, except on MariaDB and MySQL.
- **Writing only if a value exists:** `replace(k, v)` and `getAndReplace` write only if the key is mapped: today a read
  and a conditional write on its version; with a write condition "only if a value exists" (any version) one round trip,
  a check every store can make in the write (Redis and PostgreSQL on the row's state, MongoDB by a filter on it, MariaDB
  and MySQL by a `WHERE` on it), an SPI change in the same spirit.
- **The old value:** `getAndPut`, `getAndRemove`, `getAndReplace` and listeners wanting it, as above: a read before the
  write in the first version; in the write later on Redis, PostgreSQL and MongoDB for single keys.
- **Every key of the cache:** `iterator()` over all entries, and `removeAll()` without keys, which calls
  `CacheWriter.deleteAll(keys)` and fires a removed event per entry (unlike `clear()`, silent by definition), need the
  cache's keys, and `asMap()` iterates this instance's copies. Settled by the store scan (`Store.scan` and
  `store().entries()`, built 2026-11-28): `iterator()` reads every entry, and `removeAll()` scans the keys before its
  `invalidateAll`, so the writer and the events cover every key, at least once on Redis. Before the scan, both would
  have reached this instance's copies only.
- **An expiry time per entry, kept across updates:** `CreatedExpiryPolicy` (an update does not extend it),
  `Duration.ZERO` at creation (not added, which the TCK checks: here a row expired at once, which every read finds
  missing), and every policy treating creation and update apart. Settled: the time is a field of the row, built as the
  maximum age per entry (0.10.0, an expiry time on the store's clock, set by every write), so that maintenance expires
  and announces each row at its own time and reads filter it in the store; chosen over an envelope around the value (the
  store not knowing the time, no `EXPIRED` at it, a stored format of its own, the instances' clock skew). Keeping it
  across updates: a read and a conditional write ("Keep on update", below).
- **Statistics switched at runtime:** `CacheManager.enableStatistics(name, flag)` (and `enableManagement`), while the
  core records statistics as built (`recordStats`): the provider builds every cache recording and reports only while
  enabled; no SPI change.

Nothing to change for entry processors (`invoke`, `invokeAll`): arbitrary Java code cannot run in the store as
Redisson's scripts do, so they read and write conditionally, two round trips (one with a trusted copy), as `compute`
does; Hazelcast takes one, running them on the owner. Access expiry stays per instance: extending it everywhere would
take a write per read.

**Keep on update (noted 2026-11-28): read and write conditionally, planned; a guarded keep in the store, the
optimization.** JSR-107's `ExpiryPolicy` keeps an entry's expiry where `getExpiryForUpdate()` returns `null`:
`CreatedExpiryPolicy`, `AccessedExpiryPolicy` and any custom policy doing so (`ModifiedExpiryPolicy`,
`TouchedExpiryPolicy` and `EternalExpiryPolicy` need no keep). The TCK tests them, so a provider without them is no
JCache implementation; skipping them with a refusal suits only a provider for frameworks, which the framework
integrations serve better. The others keep it centrally: each entry carries an absolute expiry time, and an update
replaces or leaves it (Caffeine's `Expirable`, Hazelcast's record on the owning member, Redisson's sorted set left alone
by its Lua script, Ehcache 3's own `ExpiryPolicy`; from knowledge). Here the store holds that time already (the maximum
age per entry), but a keep decided by the store failed on 2026-11-21 (see "Maximum age per entry", level 3): a write of
a key not held here cannot know its copy's time, and a row an `invalidateAll` hid still holds its time, which an update
would keep. The others have neither problem, as their central side decides and knows the time, and their `clear`
deletes.
- **Planned: a read, then a conditional write, in the core** (since 2026-12-01 through Caffeine's `Expiry` for the
  store's age, below), for every write whose expiry depends on whether the entry exists: where the policy's
  `getExpiryForCreation()` and `getExpiryForUpdate()` differ (a keep, `null` on update, or two different durations; both
  take no arguments, so the provider compares them once and keeps the plain function where they agree), and where a
  listener on this instance's changes needs created against updated, whatever the policy. A write of a key not known to
  exist pays as well, as only the read tells creation from update. The read shows whether the row is visible through the
  cut-off, its age and its own maximum age; a hidden or missing row is a creation; the write sets the duration that
  applies, for a keep what is left (the maximum age less the age, both on the store's clock, so no skew), explicitly and
  conditional on the version read. Exact, the same on every store, no SPI change and no branch in the store: every write
  still sets its time, the rule that keeps the maximum age per entry cheap (a store choosing between two durations by
  the row's state would meet the hidden rows as a keep does). Two round trips (one with a trusted copy), paid only
  there, as `replace` and the entry processors pay them; operations reading anyway (`getAndPut`, `replace`,
  `putIfAbsent`, the entry processors) pay nothing extra. One write per `put`, as today, where creation and update agree
  and no listener asks: `EternalExpiryPolicy`, `ModifiedExpiryPolicy`, `TouchedExpiryPolicy`, fixed durations, what the
  frameworks use. To prove by a property test before relying on it: an `invalidateAll` or a write between the read and
  the write (the version should catch both).
- **The optimization, if that round trip is measured as a cost: a keep in the store, guarded by the cut-off the instance
  knows.** The write carries the instance's cut-off, and the store keeps the row's time only for a row written after it,
  else sets the creation duration: a comparison with a parameter on every store (SQL `CASE`, MongoDB's update pipeline,
  the Lua script), no read of the control row. A key held here keeps its copy's time; a key not held installs no copy,
  so the next read fetches the row's time. One round trip. Its races err early, never late: a newer `invalidateAll` not
  yet known keeps an earlier time (a miss and a load); a held copy older than a rewrite elsewhere keeps its time until
  that write's message or the row's expiry drops it, a new race to analyse. An SPI change for every adapter.
  `currentDuration` (level 3's third problem) does not arise: JSR-107's policy never gets the current duration.
- **Pruning changes neither.** Rows hidden by the cut-off are deleted in the background already (see "Rows hidden by the
  cut-off: deleted silently"), so they exist until maintenance reaches them, and the guard stays needed; pruning only
  makes the race rarer. A pruning inside the call, as the sweep before 2026-10-28, leaves them during the sweep (deleted
  by key and version, so a keep landing meanwhile rewrites an old row with its old time and survives), unless writes
  waited for it (a lock across instances), and brings back what the cut-off removed (an O(n) call in the caller's
  thread, an event per row on MongoDB).
- **Caffeine's `Expiry` with `currentDuration`, the core's form (noted 2026-11-28, decided 2026-12-01 on the user's
  question; its form revised 2026-12-02 to a type of its own with Caffeine's names, `DistributedExpiry`, see "Open
  work", creation, update and keep):** `expireEverywhereAfter(DistributedExpiry<K, V>)` for the store's age,
  `expireAfterUpdate(key, value, currentDuration)` fed the row's remaining time by the read the keep needs anyway. Held
  back first because, unlike JSR-107's `null`, it does not say when the remaining time is needed (the function may
  return, halve or ignore it), so every update of such a cache reads, against the rule that a `put` reads nothing extra
  (2026-10-28). That cost is no difference: a cache whose lifetime depends on whether the entry exists reads on every
  update with JSR-107's `null` as well, and one whose creation and update agree keeps the plain function of key and
  value, one write. So the general form, Caffeine's own API (`Expiry.creating(...)` for a lifetime from creation),
  serving plain users and the provider with one setting; a declarative "creating" of our own is not needed. The provider
  maps `getExpiryForCreation()` to `expireAfterCreate` and `getExpiryForUpdate()` to `expireAfterUpdate`, `null`
  returning `currentDuration`, as Caffeine's JCache adapter maps its policies. Two questions, decided 2026-12-01 (the
  user's choice, 1a and 2a):
  - **1. `expireAfterRead`: ignored for the store (a), revised the same day: honored, in the core, the row renewed in
    the background.** A read served from a copy reaches no store, so access cannot move the row's time without a store
    write per read. Options: (a) ignored for the store, documented, the copies keeping their own local expiry
    (`expireAfterAccess`, `expireAfter` in the Caffeine settings, inside the row's time as today); (b) driving the
    copies' expiry on read with it, inside the row's time, which can then only shorten a copy, as the cap allows no copy
    beyond its row; (c) a store write per read for caches whose `expireAfterRead` extends (shared access expiry,
    declined so far for its cost: a write per read on every instance). Taken: (a), documented on the method, as the
    store's age is a lifetime of the value and the copies have access expiry of their own. Open for the provider, as its
    access expiry needs more than any of them: JSR-107's `AccessedExpiryPolicy` extends an entry past its creation time
    on access, while the row keeps its time (the update keeps it) and the cap ends every copy with it, so in one JVM an
    accessed entry would still expire at its creation time, which the TCK checks. **Decided 2026-12-01, after the TCK
    spike: the access written through to the row in the background, throttled, like Caffeine's `refreshAfterWrite` for
    the row's time instead of the value; in the core, as part of `expireEverywhereAfter(DistributedExpiry)`
    (`expireAfterRead`), rather than in the provider, so that plain users get sliding expiration across the cluster and
    the provider only translates (the user's question why it was the provider's: no reason left once the write is
    throttled).** A read extending the entry sets its copy's time (`policy().expireVariably().setExpiresAfter`, public),
    and where the row has less than half the access duration left, it starts one write of the row's new time in the
    background, at most one per key in flight, conditional on the row's version (dropped where another write came
    between, which set its own time); the read returns at once. So no mode is chosen in advance (the spike found it
    cannot be: the policy may not be called to tell, nor told by its class, see "Paused"), access reaches the store and
    so every instance, and rows stay bounded by their own time. Cost: about one write per key and half duration, paid
    only by caches whose policy extends on access, decided by its answer at each read; the write answers the provider's
    own `Expiry` without calling the policy again, fires no updated event and calls no writer. The limit then: the row
    trails the copy by up to the threshold, so another instance (or this one after an eviction) may see the entry end up
    to half the duration early, never late; replaced on 2026-12-02 by renewing the row at its deadline, exact for every
    observer, at most one write per duration (see "Open work", creation, update and keep). **The messages:** written as
    a value, each such write is announced, and in `DistributionMode.INVALIDATE` every other instance drops its copy of
    exactly the keys being read, its next read going to the store: up to N-1 store reads per write of a hot key. Not
    acceptable. So a **silent touch** (decided 2026-12-01, its SPI and stores in "Open work", creation, update and
    keep), a store operation moving only the row's expiry time, conditional on its version, without a new version and
    without an announcement, so the other instances keep their copies (each capped at the row's time it read, then
    reading the row again and finding the later one). Each store can do it: PostgreSQL and Redis announce in the
    statement or the script, so they leave it out; MongoDB's watcher already inspects the updated fields and would pass
    over an update of the expiry time alone; MariaDB and MySQL poll by write time, which the touch leaves as it is. An
    SPI extension (one operation in every adapter and `PrimitiveStore`, contract tests), useful beyond JCache as a
    keep-alive for plain users (a session's lifetime extended without rewriting its value). Weighed and replaced the
    same day: the maximum age for the store only with the copies carrying the access expiry (the user's idea, itself
    replacing a row written without an age of its own), which needs the mode chosen when the cache is built, before the
    policy can be asked; (A) as Hazelcast's near cache, whose hits "are not reflected as hits to the original keys on
    the primary members", so an accessed key "may expire" there (its documentation, 5.6): no cost, but a TCK failure
    here; (C) unthrottled, as Redisson's `JCache`, whose every `get` is a round trip to Redis and, for a policy
    extending on access, a write script moving the entry's time (`zadd` on its timeout set; its `JCache.java`): exact,
    but a store write per read where a copy would serve. Policies that do not extend on access (`Eternal`, `Created`,
    `Modified`, what the frameworks use) keep one lifetime for the row and the copies; `CreatedExpiryPolicy` keeps it in
    the row, through `expireEverywhereAfter(DistributedExpiry)` (below), since without access expiry the row is what
    every instance reads.
  - **2. `currentTime`: none (decided 2026-12-04, revising (a)).** Caffeine passes its ticker's nanoseconds,
    meaningful only relative to that ticker. Options were: (a) this instance's `nanoTime`, as Caffeine does, relative
    only to this instance; (b) the store's clock, the same for every instance, which the read delivers but a write
    decided on a trusted copy, without a read, does not have, so two sources of time behind one parameter; (c) the wall
    clock in nanoseconds, comparable across instances within their skew but not Caffeine's contract. (a) was built
    first and then dropped with the rename to `DistributedExpiry`: the result applies to every instance, so a time of
    one instance only invites deadlines that mean nothing on the others; fixed points in time come from a clock of the
    user's. The provider's `ExpiryPolicy` needs no time either (JSR-107 returns durations).

**What the provider needs of the core, beyond the public API (noted 2026-12-01).** "Public API only" (see
"Integrations") holds for everything but the keep: the atomic methods, the reads, the scan and the per-entry age are
public. The keep's read needs the row's own remaining time and its version, and its write a duration of its own
conditional on that version; `StoredValue` carries the value and its age only, and a write's age comes from the cache's
`withMaximumAgePerEntry` function of key and value. Weighed: an addition to the public API, or the provider as a second
exception to the rule (a public class marked internal, public API in all but name, or reflection, invisible to the
compiler; either ties the provider to the core and gives plain users nothing). Decided 2026-12-01: the public API, in
Caffeine's form (a `DistributedExpiry` of its own with Caffeine's names since 2026-12-02),
`expireEverywhereAfter(DistributedExpiry<K, V>)` (above), so the provider only translates its `ExpiryPolicy` when it
builds a cache, and the rule holds without exception. The version stays inside the core, as in every atomic method.
Everything else maps onto the public API as it is.

**So the extensions it would use are core features of their own** (see "Open work": "The write telling what it replaced"
under Performance, the creation, update and keep of the maximum age per entry under Features, and "Inspection API" for
the scan of all of a cache's rows, built 2026-11-28), each judged and measured for every user, JCache becoming cheaper
and more complete with them. The first version builds neither of the two left: reads where the answers are needed, keep
on update by a read and a conditional write (above); `Duration.ZERO` at creation is a row expired at once, announced, so
that instances still holding the key drop it.

**Acceptance: the JSR-107 TCK (decided 2026-11-20), as in Caffeine's build** (its `tckTest` suite unpacks the TCK test
jar and runs it against the provider, with `org.jsr107.tck.management.agentId` for the MBean server). Here a Surefire
execution scanning the TCK test jar (`dependenciesToScan`), with system properties naming the provider and its classes,
against the in-memory store. The TCK runs one JVM, so the partial guarantees across instances do not touch it;
distribution is tested by two-instance tests of our own, as for Spring. The whole `Cache` API, no operation left
unsupported.

**The TCK in the build (decided 2026-12-02, after the spike):** test scope only, `javax.cache:cache-tests:1.1.1` (its
jar with the domain classes and its `tests` jar), JUnit 4 and Hamcrest, run on the project's JUnit Platform by the
Vintage engine; Surefire scanning the TCK jar (nothing to leave out: its annotation tests are abstract, see below);
system properties naming the provider, the implementation classes for the `unwrap` tests (`javax.cache.Cache`,
`javax.cache.Cache.Entry`, `javax.cache.CacheManager`), the loopback for the TCK's loader and writer servers and the
statistics timeout; in the test resources the services file (see "Registration") and the TCK's `ExcludeList` with
`dummyTest`. The management tests on the platform MBean server, without the TCK's `agentId`, so the TCK runs in the mode
users get. Its builders: the TCK creates its caches itself, by the default URI and `new MutableConfiguration<>()`, with
no hook for `register(...)`, so the provider takes, where none is registered, a builder class named by a system property
(a third channel beside `register(...)` and the URI, for setups that can neither run code nor pass a URI); the TCK's
class builds on the store a property names (in memory by default, else a container of that store's latest image through
the project's test setup), with a `HashProvider` for `Date` and `domain.Identifier` (see "Keys need a hash"). Weighed: a
JUnit `LauncherSessionListener` calling `register(...)` (test-only machinery where a product channel serves). Where it
runs: locally and in CI's in-memory job in memory; in each CI job per store family (MongoDB, PostgreSQL, Redis, Valkey,
Dragonfly, Kvrocks, MariaDB, MySQL) against its latest image, through a small suite class each, as the stores' own paths
meet the TCK's surface (value formats, the touch per store, `invalidateAll` for `clear()` and `destroyCache`, the scan
for `iterator()` and `removeAll()`) and CI gates the release; not on the older images, as JSR-107's behaviour does not
depend on a store's version and the store contract covers each image. Its time, from the spike: 43 s for 479 tests, 41
of them `CacheMBStatisticsBeanTest`, whose assertions poll up to the statistics timeout and whose two failures there
waited it out (with them fixed, about 30 to 35 s; against a store about a minute, estimated). The spike's leftovers, the
statistics of entry processors, are fixed, not excluded. **Tests of our own, for what one JVM does not show,** on every
store as `InternalCoreTest`, beside the TCK: across two instances the keep on update kept where the other one updates,
access renewing the row so the other sees the entry end at the last access plus the duration, zero on update dropping
the others' copies; events only for the own instance's changes; `clear()`, `removeAll()` and `destroyCache` emptying
every instance, `destroyCache` closing only here, a cache created again starting empty; the writer after a conflict (two
instances' `putIfAbsent` on one key: called again on the changed decision and ending with what the cache holds; a plain
`put` once); entry processors running again, the last run counting. In one instance: the class loader (a value class
only its own `URLClassLoader` loads, the default serializer on the manager's); a key the library does not know refused
with its message, and taken with a `HashProvider` configured; registration (`getCachingProvider()` without arguments not
finding the provider without the file, the named lookup finding it), no configuration failing at the first `createCache`
with what to do, the system-property channel; asynchronous listeners in order per key under concurrent operations and a
slow one not slowing writes; Spring Boot through `JCacheCacheManager` with a `JCacheManagerCustomizer` and
`DistributedCaffeineConfiguration`, the documented path (Hibernate stays with its native `RegionFactory`).

**The JSR-107 annotations, supported, not implemented (decided 2026-12-02).** `@CacheResult`, `@CachePut`,
`@CacheRemove`, `@CacheRemoveAll` and their companions are carried out by interceptors in the container, which compute
a key and call `get`, `put` and `remove` on a JCache `Cache`; JSR-107 does not ask a provider to implement them. Spring
has its own support for them (`JCacheInterceptor`), on any Spring `CacheManager`, so with the native
`DistributedCaffeineCacheManager` too, no JCache provider involved; CDI (Jakarta EE) has the reference
implementation's interceptors (`cache-annotations-ri-cdi`), which find the provider by `Caching.getCachingProvider()`
without arguments and use the default `CacheManager`, so they need the one-line registration (the services file in the
application's resources, or `javax.cache.spi.CachingProvider`) and the builders by `register(...)` or the
system-property channel; Micronaut and Quarkus have annotations of their own. Tested by an integration test through
the CDI reference interceptors, Jakarta EE's path, the registration with it; Spring's support goes through the Spring
cache abstraction, which the Spring integration's tests cover. The TCK's `tests` jar holds only abstract annotation
tests (`AbstractInterceptionTest`, `AbstractBlogManagerInterceptionTest`), the concrete ones living in harness modules
(CDI with Weld, Guice, Spring), so a TCK run has none to leave out. As Caffeine does (its `build.gradle.kts`, read
2026-12-02): its `tckTest` runs the whole unpacked `tests` jar, with no exclusion and no harness, and its own tests
depend on Guice and a catalog entry `jcache.guice` (the reference Guice interceptors, by its name), an integration test
of its own; it supports the annotations, as this provider, without implementing them. Its build also sets the TCK's
`agentId` and an `MBeanServerBuilder` of its own for the management tests, which the spike passed without on the
platform MBean server.

**Size:** about 1,500 to 2,500 lines and their tests, comparable to Caffeine's adapter without Typesafe Config; the
largest integration so far, most of it the whole API, the TCK and the MXBeans. Self-contained: the first version needs
no change listener (parked since 2026-11-23).

### Java baseline: 17

Java 17. None of the dependencies (Caffeine, Jackson 3, the MongoDB and PostgreSQL
drivers, Fory, hash4j) require more
without upgrading Java.

- **What 17 already has:** records, sealed interfaces, `switch` expressions, `instanceof` patterns, and exhaustive
  `switch` over enums. Wherever completeness matters (message kinds, row states, formats, conflict results), use
  enums so the compiler checks every case.
- **What is given up:** `switch` over sealed types and record patterns (21). Convenient, not needed by the design.
- **Virtual threads stay the user's choice:** the executor for store I/O (delivery reads, background work)
  is configurable, so users on 21 or later can pass `Executors.newVirtualThreadPerTaskExecutor()`; the library
  does not depend on them.
- **Re-check before the release:** raise the baseline only if a dependency or a needed feature requires it.

### Releasing

A release is the continuous-delivery workflow (`.github/workflows/continuous-delivery.yml`, "Run workflow"): it always
releases the head of `develop`, with the version and the next snapshot as inputs (defaults: the pom's version without
`-SNAPSHOT`, the next minor) and a pre-release checkbox. It requires CI green on that commit and the nightly's marker
`nightly-passed-<sha>` (a cache entry its last job saves), then sets the version, commits and tags, deploys to Maven
Central, pushes `develop`, `main` and the tag at once, creates the GitHub release and commits the next snapshot.
Writes use the secret `REPOSITORY_TOKEN`, a fine-grained token with an expiry: a push failing after the deploy usually
means it expired. Central still needs the publishing confirmed by hand. Actions are pinned by SHA. No changelog; the
release notes carry what changed for users (breaks before 1.0, SPI changes for third-party adapters).

Releases are signed (key fingerprint `78D75247797F6E5DA405B793D512C2E1D201A85A`, no expiry; the workflow gets it from
the secret `GPG_PRIVATE_KEY`). The public key is on `keyserver.ubuntu.com` and `keys.openpgp.org`. Central rejecting a
deployment with "Could not find a public key by the key fingerprint" means its keyserver did not answer (found with
0.8.0): drop the failed deployment in the Central Portal and run the workflow again.

## Testing

### Test setup: one store at a time, per image and topology

*Decided 2026-10-23.*

`MongoIntegrationTest`, `PostgresIntegrationTest`, `RedisIntegrationTest` and `JdbcIntegrationTest` hold one `@Nested`
class per image and topology (for Redis: servers, Sentinel, cluster, failover, restarts, ACLs, each client library; for
MariaDB and MySQL: servers, replication, compatibility), which starts its store in `@BeforeAll` and stops it in
`@AfterAll` (`MongoTopologyTests`, `PostgresTopologyTests`, ...); the suites are nested in it and find the running store
(`MongoTestDatabase.get()`, `PostgresTestDatabase.get()`). No store outlives its class, and no two run at once (the
shared per-JVM databases before, stopped only by a shutdown hook, ran next to the containers of single test classes).

- **Images:** each major version's first release and its latest tag, from MongoDB `4.4.0` and PostgreSQL `9.6.5` (9.6.0
  to 9.6.4 crash in their `gosu`, built with a Go runtime of 2016) to `mongo:9` and `postgres:18`. With
  `-DrunsOnGitHub=true` only the latest image of each store runs, every topology of it.
- **MongoDB topologies:** single-node replica set; three-node replica set (fixed host ports, members announced as
  `memberN:port` and resolved to localhost, member 0 preferred, elections and catch-up shortened to 2 s); the same
  with an arbiter; a sharded cluster (config server, two shards writing a no-op every second, router); a single node
  with a 1 MB oplog.
- **PostgreSQL topologies:** single server (fixed host port); primary with an asynchronous standby, and with a
  synchronous one (`pg_basebackup -R`, promoted by `pg_ctl promote`, which every version has); single server behind
  PgBouncer in transaction mode (the listener directly); single server with a notification queue of 256 pages (17 or
  later).
- **Which suite where** (`Topology.suites()`): the contracts on every topology; core, distribution, recovery, parity,
  property and the adapter's own tests on the single node or server; failover on the replica set and the standbys;
  sharding, oplog, pooler and notification queue on their own topology. A suite that breaks its topology (a promoted
  standby) has it built anew after each test. `-DallSuites=true` runs the general suites on every topology;
  `-Dsuites=STORE_CONTRACT,FAILOVER` runs only those, and a topology with none of them starts no store.
- **What the oldest images found** (2026-10-23): MongoDB 4.4.0 and 4.4.1 do not know `hello` (the adapter's deployment
  check and its clock fallback now ask `isMaster` there); MongoDB 4.4.0 refuses `$$NOW` in the filter of a delete
  (pruning tombstones now finds first and deletes by version, as pruning to size did); a new primary on 4.4.0 waits
  for catch-up with an unreachable old primary indefinitely by default (`catchUpTimeoutMillis`; the replica set of the
  tests bounds it, an operations note for the README).
- **Version-bound tests:** losing a confirmed write in a failover needs an asynchronous standby and PostgreSQL 13
  (`primary_conninfo` reloaded); `minSnapshotHistoryWindowInSeconds` exists from MongoDB 5.0 (the small oplog
  truncates without it on 4.4).

The full matrix runs nightly on GitHub (`nightly-full-matrix-tests.yml`, the reference run, in parallel groups, model
checking included); while working, the image and suites a change touches
(`-Dtest='MongoIntegrationTest$Mongo_9_latest*' -Dsuites=...`), and local matrix runs fill a change's gaps before the
nightly (see "How we work on it").

### Running and reading the tests

- **Which tests a change needs:** while working, the classes and topologies it touches, on the latest image of each
  store. A change every adapter sees (keys, hashing, schema markers, the feed's or the expiry's core paths) also runs
  the model checking (`-Dmodelchecking=true`: the interleavings, and the linearizability classes in shards,
  `-Dlincheck.shard=k/n`), each database's oldest image, the failover suites (Redis Sentinel and Cluster, the MongoDB
  replica sets) and the in-memory store profiles (`-Dinmemory.profile=…`). The nightly is the full run; its workflow
  (`.github/workflows/nightly-full-matrix-tests.yml`) is the list of jobs for a full run by hand, which hand-written
  lists drifted from.
- **Error Prone:** test runs skip it for speed (`-DskipErrorProne`), so a green run does not stand for the compile
  with it, which a change still needs once before it is done (rule 6 of "How we work on it").
- **Reading failures:** the test listener `testing.FailureLog` writes one line per failed test or container to
  `target/test-failures/<pid>.txt`: the display path including the topology, a tab, the message. Surefire's XML
  reports lose failures, as each topology's JVM rewrites its class's report. To run one again:
  `-Dtests.only=<the line up to its tab>` (`testing.OnlyFilter`; also `Class$Nested#method`, several separated by `;`)
  together with `-Dtest='XIntegrationTest$Topology'`, so that only that topology starts; Surefire's `-Dtest` alone
  cannot select below the topology.
- **Local runs, pitfalls:** pull the floating image tags first (`redis:8`, `valkey:9`, …), or a run tests stale images
  (found: Redis 8.12 failed the nightly while the local images passed). Never compile in a tree whose tests run. A
  scratch copy synced with `rsync -a` keeps the sources' older times, so after a mutation there only a `mvn clean`
  makes the next run trustworthy. Keep the machine awake for the whole run, not per job (a Mac idle-sleeps in the
  seconds between two jobs, which stretches them and fails container starts). The Redis-family jobs fail under load:
  at most about three at a time. A job list separates tests and flags with a tab, as the in-memory pattern contains
  `|`. A failure in a run that slept or ran crowded is judged by its timing first.
- **The nightly's results:** the public API lists runs, jobs and annotations; `gh run download <id> -p
  'failed-tests-*'` fetches every job's failure lines (artifacts kept 14 days), `gh run view --job <id> --log` a job's
  log. A run whose groups are all skipped only marks the commit as tested already: look at the run before it. A run
  listed under `main` tests `develop`'s commit (its jobs' "Checkout the commit" says which). `gh run rerun <id>
  --failed` reruns the failed jobs.
- **SonarQube, locally:** the Community edition in a container (port 9000), its default Java profile set to "Sonar way
  comprehensive", which matches the IDE's plugin. Scan after `mvn test-compile` with the
  `org.sonarsource.scanner.maven:sonar-maven-plugin:sonar` goal (host, token, project key `distributed-caffeine-next`),
  read with `api/issues/search`; from a Git working tree, as the scanner reads Git (a scratch copy without `.git` fails
  the scan). Findings are fixed in code, never resolved on the server; S125 (commented-out code)
  fires on prose with a keyword before a parenthesis (`meanwhile (`, `for (`) or a comment line ending in `;`, so the
  comment is reworded.

### The property test

*Built 2026-10-21.*

`InternalPropertyTest`: three instances (a plain one with a 4-entry L1 and a bulk loader returning an extra key, one
with population and negative caching, an asynchronous one) on the reference store; per instance a writer and a loader
thread, 40 phases of 6 operations, every store call and the source with up to 200-300 µs latency; per phase one
fault at a random moment (paused delivery, gap, interruption with the missed messages delivered after the resume or lost, a failed write with
known or unknown outcome, a failed read), plus duplicates, reordering and delivery delay at random. After each phase
the threads are joined, the faults healed, and the test waits until neither the store nor any instance has anything
left to deliver or revalidate (test-only idle checks), then checks two oracles:

- **Freshness (L2):** the source is modelled; writers change it and then the cache under a lock per key (an
  application serializes the writes to one record; `invalidateAll` takes every lock, since the conditional methods
  update the source after the cache), loaders read it. Values are unique tokens. For every key the store holds no
  value or the source's current one.
- **Convergence (L1):** every instance answers `getIfPresent` with exactly what the store holds.

On failure it prints the trace of the key (source changes, every store call with its result, faults). 8 seeds,
about 7 s. It found five defects at once, all fixed with regression tests: `remove(k)` without a value did not
defeat a load in flight (above); extras were written over tombstones and held by Caffeine outside the version rule
(Shared loads); an absence was recorded by a load whose future `invalidateAll` had dropped from L1, so a write
announced meanwhile could not reach it, and likewise across a gap (Negative caching).

Mutation scores (seeds failing of 16, two runs of 8): loads writing unconditionally 15, no minimum version for loads
in flight 11, no write-registry check 4, `remove(k)` without a tombstone 3, everything trusted 3, the
`invalidateAll` message not moving the epoch 1; the absence checks, L1 installs ignoring versions and extras handed to
Caffeine 0. Every one of them is killed by a targeted unit test, and for the last group the defences overlap (the
write registry also covers a commit ignoring versions; the epoch also covers an `invalidateAll` dropping a load's
future). The property test is a net with a low rate per run for rare interleavings (the absence defect showed up
in about one run in eight before it was fixed), not a substitute for the targeted tests: a finding becomes one.

### Fault catalogue: the environment's assumptions and the faults that break them

*Recorded 2026-12-09*, after two writable primaries broke the heartbeat's "it or a larger version" and a sequence set
back by a failover made instances skip a later `invalidateAll` (History). Both mechanisms were right under an
assumption nobody had written down, and no test model could break it. Each assumption about the stores is listed
with the fault that breaks it; a mechanism states which ones it relies on, and the deterministic property test
injects every fault the in-memory store can model, so that a mechanism relying on an assumption a store does not keep
fails there first.

| Assumption | Broken by | Fault (where) | Injected |
|---|---|---|---|
| One history per key: the commands and the reader see the same writes | two writable primaries (split brain, a demoted primary still taking writes) | the split: an instance's reader on the other primary (`InternalPropertyTest`, every deterministic run; `InternalSimulationTest`) | in the model; on a real store not yet: planned in the real-failover tests (`RedisFailoverTests` on Sentinel and Cluster: an instance left reading the old primary goes silent within about two beats, then a gap). The conformance test of the own beats runs on single servers only, as it injects no failover |
| A key's versions only grow | a failover losing writes onto a primary whose clock or sequence stands behind | versions reused (`reuseVersion`), a failover setting the sequence back (`InternalPropertyTest` failover, `InternalStoreProfileTest`) | yes |
| What was announced stays in the store | a failover losing acknowledged writes | the failover (`InternalPropertyTest`, `InternalStoreProfileTest`) | yes |
| A feed delivers every write once, per key in order | lost, duplicated, delayed or reordered messages; a silent feed | the delivery faults and drops (`InternalPropertyTest`, `InMemoryDatabase#setDropProbability`) | yes |
| A feed's position only moves forward | a stream's tail lost onto a server whose clock is behind | the stream gone back (`RedisFeedTests`) | Redis only |
| The clocks agree within a bound | skewed instances, a store clock stepping back | the clock faults (`InternalPropertyTest` skews, `stepClockBack`) | partly: a store's step back on one profile only |
| Rows stay until removed | eviction, pruning | eviction, pruning (`InternalStoreProfileTest`, the pruning variant) | yes |

*Two review rules* (Lessons checklist): a version mark that only grows (a maximum, a position) says in its comment
what resets it when the history changes (a gap); and a mechanism inferring from an observation ("a larger version
arrived, so mine did") names the assumptions the inference needs, checked against this table before it is built.
Mutation testing checks the tests against the model, never the model against the world: only this table does that.

### In-memory store profiles

*Decided 2026-10-29.*

**Decided 2026-10-29:** the in-memory store can act as every kind of store met so far, each behaviour found in a real
store a parameter, so that the core is built and tested against all of them in seconds, before PostgreSQL and MongoDB
are changed. One table with parameters (a `StoreProfile` that `InMemoryDatabase` takes), not a class per store, so
that the variants do not drift apart.

**Already there** (`InMemoryDatabase`, `StorageOnlyStore`, `ScanOnlyStore`): the store down; reads and writes failing,
writes also with their outcome unknown (applied, the answer lost); the feed interrupted (missed messages delivered on
resume or not), a gap, delivery paused, duplicates, reordering across keys, delivery and commit delays; hooks before a
conditional write and before an `invalidateAll` applies; a controllable store clock and a seed; stores without a feed
and with a scan only (polled).

**Missing, as found in real stores so far:**

| Dimension                                 | Values                                                                       | Found in                                                                      |
|-------------------------------------------|------------------------------------------------------------------------------|-------------------------------------------------------------------------------|
| Applying an advance                       | conditional / assigning, chosen per call (single, batch)                     | all; MongoDB mixes (single assigning, bulk conditional)                       |
| Floor of a new row                        | the proposal / a sequence of its own / the store's time in the core's format | generic JDBC / PostgreSQL / MongoDB, Redis                                    |
| Batch                                     | atomic / per row, partly failing                                             | PostgreSQL / MongoDB's unordered bulk write                                   |
| Version-conditioned write on a purged row | nothing / a tombstone                                                        | MongoDB (step 5)                                                              |
| Store clock                               | resolution (micro- or milliseconds), stepping back by up to an amount        | PostgreSQL µs, MongoDB ms; NTP                                                |
| Read of several keys                      | one snapshot / not one                                                       | PostgreSQL / MongoDB's `$in` (matters for the control row read with the keys) |
| Failover                                  | acknowledged writes lost, versions back to older ones, a gap in the feed     | MongoDB with `w:1`, Redis's asynchronous replication                          |
| Eviction                                  | none / rows deleted silently, without tombstone or message                   | Redis with `maxmemory`                                                        |
| Feed                                      | per key in commit order / lossy / history lost                               | all / Redis pub/sub / MongoDB's `CappedPositionLost`                          |

**How it is used:**

1. A named profile per real store (PostgreSQL, MongoDB, generic JDBC, Redis / Valkey as a candidate) and hostile ones
   (a store clock stepping back, a failover losing writes, silent eviction, a client clock far ahead).
2. The contract tests run against every profile; Lincheck and the property tests against the real-store and the
   hostile profiles.
3. The contract tests of the real stores check that each behaves as its profile, as far as it can be checked: the
   profile is the documented, tested description of the store.
4. A behaviour newly found in a real store enters as a dimension or a value of the profile first, so that the core is
   fixed against it in seconds, then on the store.

**Not covered:** performance. The in-memory store is more ideal (atomic batches, no lock waiting, no network);
correctness carries over through the contract tests, the cost of a hot key only shows on containers.

**The remaining dimensions, designed 2026-10-29** (versioning is built, see build step 6b; one option of it is still
to add: a refusal that reports what is stored, as Cassandra's lightweight transactions return the current row when
they do not apply, and PostgreSQL could with `RETURNING`, so that a conditional store saves the read after a
refusal; added 2026-10-29). Each is a field of
`StoreProfile` with the value the named profiles take, a fault the tests can trigger where the behaviour is an event
rather than a property, what the core must do, and the tests that should hit it. In the order to build them, by the
risk they carry for the core:

0. **Change source** (`changes`: a feed, a scan the core polls, or none). Added 2026-10-29: until now polling was
   tested beside the profiles (`ScanOnlyStore`, `InternalPollingTest`, a variant of the property tests), and
   `-Dinmemory.profile=jdbc` still ran with a feed, which no JDBC store has. Values: a feed (`postgresql`, `mongodb`,
   `redis`), a scan polled by the core through `InternalPollingStore` (`jdbc`, and every store without a feed of its
   own), none (only `DistributionMode.NONE`, as `StorageOnlyStore`). Built from what exists (the in-memory store
   offering only its scan, as `ScanOnlyStore` does), so that every suite run under a polled profile goes through
   the polling store. Its sensitive points follow the other dimensions, and each of them gets a polling test:
   - the poll window is measured in the store's time (since the last poll, plus an overlap of 2 s): a store clock
     stepping back by more than the overlap puts writes before the window (dimension 1). Expected: less than the
     overlap costs nothing; more, a write of another instance is missed until its maximum age (one of this instance,
     late, is touched again). **Corrected 2026-10-29, when it was built:** the window is a duration back from the
     store's now (the instance's time since its last poll, plus the overlap), open towards the future, so a step
     *back* costs nothing at all (a write after it is young, one before it has a negative age: both inside;
     `InternalStoreProfileTest`). The edge is a step *forward* by more than the overlap: the writes between the last
     poll and the step look older than the window and are missed, by another instance until something else about
     the key arrives (an L1 copy has no age bound of its own, see dimension 7);
   - a write visible only after its time left the window (a long transaction; `setCommitDelay` exists): this
     instance's own late writes are touched again, those of others are bounded by the overlap;
   - a scan that is not one snapshot sees a write and the control row in either order (dimension 2);
   - a row deleted without a tombstone (eviction, dimension 6) never appears in a scan: stale until the maximum age,
     a cost of polling as of a lossy feed; **found when built (2026-10-29), open:** size pruning is such a deletion
     too. The property test with pruning (at most 4 rows for 8 keys, maintenance every 5 ms) fails under the polled
     `jdbc` profile: a row written again and pruned before the next poll never shows in a scan, and the holder keeps
     its older value with no bound (an L1 copy has none, see dimension 7). It needs the cache to turn over its whole
     maximum size within one poll interval. Option: size pruning spares rows younger than the poll window (interval
     plus overlap) under polling, an SPI parameter (`pruneToSize(maxSize, minAge)`); the variant is skipped under
     polled profiles until then. **Found 2026-10-29, same root, also with a feed (open):** the variant failed once on
     the `mongodb` profile: a slow load found the key missing, a put wrote a newer value, size pruning deleted that row,
     and the load's write on "missing" then applied, leaving the stale loaded value in the store (freshness). A silent
     deletion erases what a condition relies on, as an eviction does (dimension 6). Sparing young rows from size
     pruning narrows it to loads slower than the spared age. **Also found and fixed with it:** a poll reports every
     change within its overlap again, and a re-report arriving while an operation on its key was in flight dropped
     that operation's value (the core cannot compare versions yet), seen as a parity failure under `jdbc`; a polled
     subscription now delivers each change (hash and version) once. **Decided 2026-10-29: both let go, documented.**
     Size pruning takes the oldest rows first (contract 7), so a just-written row goes only when the cache turns over
     its whole maximum size within one poll window (the first) or within one load (the second): a maximum size far
     below what is written per second, a cache dropping everything almost as soon as it is written. A pruned row's
     value was valid, its copies elsewhere stay (as Caffeine's own size eviction leaves other caches alone). Since
     every copy expires at the store's maximum age at the latest (dimension 7), both are bounded: a polled holder
     keeps an older copy, and the store an older loaded value, up to the maximum age. The property test's pruning
     variant (at most 4 rows for 8 keys, pruned every 5 ms, thrashing on purpose) allows any value the source once
     held, and is skipped under polling. Researched first: Redis (client-side caching) and Hazelcast (near caches)
     announce an eviction as an invalidation, their protocols knowing only "changed"; the marker below is the
     version-aware form of it, kept for a later discussion (Later). **Revised and built the same day: a grace for
     young rows, older ones let go.** `Store#pruneToSize(maxSize, minAge)`: the rank still counts every value (the
     newest `maxSize` kept), but a row beyond it goes only once it is `minAge` old; the maximum size is exceeded
     meanwhile, by at most what was written within that age. The core passes `max(4 s, 2 × poll interval + 2 s if
     polled)`: polled, the window in which a poll can still find a write (the poll interval with its jitter and the
     poll's own time, plus the overlap for writes committed after their time); with a feed or without distribution
     only the floor, for slow loads, since a message carries its version and needs no row (a design
     whose notifications name a record must keep every written record a while, for each instance to read it). That
     closes the first fully and the second for every load shorter than the grace (a slower one stays bounded
     by the maximum age). Normal operation is unchanged: pruning reaches rows that young only when
     the cache turns over its whole maximum size within the grace. In the four stores a condition on the deleting
     side (PostgreSQL's `DELETE`, MongoDB's found documents by their projected age, the primitive store and the
     in-memory store by the row's age); a new contract test. The property test's pruning variant runs strict again,
     under polling too;
   - a scan failing longer than the tombstones' grace minus the overlap may have missed deletes, reported as a loss
     (tested in `InternalPollingTest`; then under the profile too).

   A fourth value, planned with it but built only after step 6b (robustness first): **a bus**, the library's own
   messages over a transport of the user's choice ("What follows: pluggable message buses"). It needs an in-memory
   bus with faults of its own (messages dropped silently, reordered across senders, duplicated, delayed), and
   tests that writes from outside the library reach the instances only at expiry. A bus message carries the version
   the store reported (`WriteResult`), so an assigning store works with it unchanged; across senders the versions
   order the messages, as with any feed. Polling and a bus stay alternatives for a store without a feed of its own:
   polling also sees writes from outside, slower and at the store's cost; a bus is fast and cheap but sees only the
   library's writes.
1. **Store clock** (`clock`: resolution and stepping back). Today the in-memory store hands out write times strictly
   increasing; a real one counts in its unit and its wall clock can step back. Values: microseconds, repeats allowed
   (`postgresql`, `jdbc`, `redis`), milliseconds, repeats allowed (`mongodb`); none, the writer's time within a bound
   (added 2026-10-29: DynamoDB, partly Cassandra, which take no server time in a write: the fallback "for stores
   without a global counter", decided 2026-10-26, where the writing instance stamps and `invalidateAll` waits 2ε);
   a fault `stepClockBack(Duration)`.
   The core relies on it for the control row (`invalidateAll` waits `clockAllowance()` so that no later write is
   stamped at or before it) and for ages. **Found when built (2026-10-29):** the wait was `toMillis()`, so an
   allowance below a millisecond (a clock in microseconds) was not waited at all; now in nanoseconds. **Found when built, open:** the allowance covers a write after `invalidateAll`
   returns, not one concurrent with it. A load that read the control row while `invalidateAll` still waited out its
   allowance, and wrote then, was stamped before the control row when the clock stepped back between the two (the
   property test under `postgresql-stepping`; a clock repeating within its unit does the same, more rarely): the
   store hides the row, the writing instance holds the value at the version applied, with no bound (an L1 copy has
   none). Option: for the allowance after an `invalidateAll` it applied (its own or announced), an instance installs
   what it writes as untrusted, checked on its next read. The property test steps the clock between phases until
   then. Seen again on the plain `mongodb` profile (2026-10-29, two property cases of 20 in one run, none in
   the run before): a clock in milliseconds stamps a load written in the same millisecond as the control row equal
   to it, which hides it alike; not a hostile case, then. **Fixed 2026-10-29** (`distrustWithinAllowance`): one allowance after an instance
   applied an `invalidateAll` (its own, or announced), its epoch moves once more, so that whatever it installed
   meanwhile is untrusted and checked on its next read (one row read; a hidden row dropped). An operation that
   begins later commits more than the allowance after the control row, since the instance applied it no earlier
   than it was written; one that began before installs under the older epoch anyway. A store without allowance (a
   monotonic clock) needs nothing. Tested deterministically (a clock standing still, a put on another instance right
   after the announcement: served for good without it, dropped after the allowance with it), and the property test
   steps the clock within the phases again. Tests: an `invalidateAll` and a write in the same millisecond, a clock
   stepping back by less than the allowance (nothing may change) and by more (the edge the allowance bounds, stated
   in the contract: a later write hidden as if before the `invalidateAll`). The contract tests of the store clock
   (point 2) run against both resolutions.
2. **Read of several keys** (`snapshotReads`: true or false). Values: true (`postgresql`, `jdbc`: one statement;
   `redis`: one script), false (`mongodb`: a `find` with `$in` reads document by document; `$$NOW` stays one instant
   for the ages, the documents do not). In the in-memory store: a read row by row with a hook between the rows, where
   a test commits a write. What the core must hold: the control row is read with the keys, and a read that saw the
   control row before an `invalidateAll` and a key after a write following it must still decide each key correctly
   (the age compare within one read, Store point 2). Tests: a hook between rows writing the key, the control row,
   or both; the property tests with the hook firing at random. **Found when built (2026-10-29):** PostgreSQL,
   MongoDB and the JDBC store raised a negative age to zero (a row written after the read's instant: MongoDB's
   `$in`, or a clock stepped back). Two such rows then tie, and a tie hides the younger behind the control row: an
   `invalidateAll` and a put landing between the rows of one read hid the put, and a load conditioned on the row
   replaced it (the test fails with the clamp put back). Now every store reports an age as it is (the SPI says so,
   `Store` point "Clock", `Row#age`), and the core raises it to zero only where it shows it or derives an expiry
   from it (`StoredValue`, a load's age).
3. **Batch** (`batch`: atomic, or per row and partly failing). Values: atomic (`postgresql`: one statement; `redis`:
   one script), per row (`mongodb`: the unordered bulk write; `jdbc`: the primitive store writes row by row). A fault
   `failNextWritesPartly(count)`: a batch fails after applying some of its writes, reported with
   `StoreException#afterPartlyApplied` (in the SPI already). What the core must do: treat every key of the batch as
   outcome unknown (`dropOlder` at `ANYTHING`, built 2026-10-29). Tests: `putAll`, `invalidateAll(keys)` and a bulk
   load with a partly applied batch, then a read on every instance.
4. **Failover losing writes** (`failover`: none, or acknowledged writes lost). Values: none (`postgresql` with a
   synchronous standby, `jdbc`), writes of a recent window lost (`mongodb` with `w:1`, `redis`: asynchronous
   replication). A fault `failover(Duration window)`: the rows go back to their state before the window (versions
   back to older ones, rows written in it gone) and every subscription is told about a gap. What the core must do:
   revalidate after the gap and drop what the store no longer holds, also a value at a version the store no longer
   has (equality, not order, decides a revalidation). Tests: a put acknowledged and then lost, held on two
   instances; a write after the failover at a version below the lost one (the clocks are ahead of the store now); a
   write after the failover at the lost one's very version (found 2026-11-10 on Valkey, a test's virtual machine
   resumed: a store assigning versions, onto a clock no further than the old primary's, gives a later write of an
   instance that never saw the lost version that version again), which a holder of the lost value took for its own
   until the value aged out, and a decision to write nothing made on it (`replace` answering `false`) was confirmed
   by the later write's version. So a revalidation, and the read confirming such a decision, compare the value too,
   serialized as the store holds it, not the version alone: exact, at the cost of reading values instead of versions
   when copies are checked (after a gap, while delivery is interrupted). Tests: two in `InternalStoreProfileTest`, and
   the situation in `InternalPathParityTest` (fault `reuseVersion`) through every read path and every atomic decision
   writing nothing, on the profiles with a feed of their own: comparing versions only, 111 of 125 cases failed. In
   the deterministic property test's faults too (a version reused for another value, and instance clocks off the
   store's by up to 90 s): comparing versions only, 399 of 600 runs failed. And a model of the version protocol whose
   every reachable state is searched (`InternalVersionModelTest`: two instances, a store with a replica, writes,
   reads, messages, clocks, a failover, a restart, versions assigned as on Redis or proposed as on the conditional
   stores): comparing versions only, a four-step counterexample (a write, a failover losing it and its message, a
   write by the other instance at its version, a decision on the stale copy); comparing versions and values, none in
   about a million states per way of assigning versions. A
   rule that made assigned versions unique by the proposing instance's node was tried and dropped: it left one case in
   1024, and versions decide what a reader sees only where they are exact.
5. **Version-conditioned write on a purged row** (`tombstoneOnPurgedRow`: true or false). Values: true (`mongodb`,
   the bulk write's upsert, step 5), false (the others). The contract allows both; today the in-memory store only
   produces the second, so the first is tested only on MongoDB's containers. Tests: the contract tests (they accept
   both already) and the property tests with maintenance purging tombstones under writes.
6. **Eviction** (`eviction`: none, or rows deleted silently). Values: none (all but one), silent (`redis` with
   `maxmemory` and an eviction policy, the hostile profile). A fault `evict(hash)`: the row deleted, no tombstone, no
   announcement. What the core must do: nothing wrong follows from a holder keeping a value the store forgot (no
   newer write exists), but the row's version is gone: the floor of a new row must come from elsewhere (the
   proposal, or the store's own sequence or time). Tests: evict, then write on another instance; the holders must
   take the new value. **Found when built (2026-10-29), fixed the same day (below):** a write after an eviction
   applies at whatever its writer proposes (a conditional store; an assigning one at its floor). A proposal from the same
   millisecond as the evicted write, or within the clocks' skew of it, can be *below* the version a holder keeps; the
   holder takes the message for one of an older write and keeps its value until something else about the key
   arrives. Seen on the `jdbc` profile in about one run in two when the write follows within the millisecond; a write
   a few milliseconds later is safe (the test writes so). The same holds for rows deleted by size pruning, though
   pruning deletes the oldest rows, far from that window. Options: a message below the held version makes the holder
   read the version (one `readVersions` per such message, which also arrive for reordered echoes of its own writes);
   or a store with its own floor (a sequence, the server's time beyond the skew); or accepting it for evicting stores,
   as documented. **Fixed with the first:** a message below the held version (`apply`) is no longer
   only ignored; the key is checked against the store in one read per delivered batch (`check`, as after a gap): the
   same version and value are kept and confirmed, anything else dropped, and a store that does not answer leaves the
   value held. It covers a lower tombstone or expiry after an eviction too. Tested deterministically (a write straight
   to the store below the held version after an eviction; the holder kept `v1` for good without it) and by the eviction
   test without its pause. Cost: such messages also come as late echoes of an instance's own quick successive writes to
   one key, each then one read; to be measured with the contention benchmark.
7. **Feed losing messages silently** (`feed`: per key in commit order, or silently lossy). The losses of real feeds
   are reported (a gap, an interruption: `gap()`, `interruptSubscriptions()` exist); a feed losing messages without
   telling (Redis pub/sub across a disconnect it did not notice) is the hostile case. A fault
   `dropMessages(probability)`. What the core must do depends on the change source (dimension 0), and so do the
   tests:
   - a store's feed: the heartbeat notices a silence only if a beat is lost too; otherwise a holder is stale until
     its value's maximum age. Tests: the bound itself (no value older than the maximum age is served), stated as
     what such a feed costs, not as a guarantee the core can give. **Corrected 2026-10-29, when it was built:** with
     distribution, an L1 copy has no age bound of its own (the store's maximum age bounds rows, not copies; only
     `DistributionMode.NONE` sets one by default). The bound is the expiry the application sets
     (`expireAfterWrite`); without one, a holder is stale until the next message about the key or a gap. Tested
     with an expiry. Open: whether a store declaring a lossy feed should make the core bound copies by the maximum
     age. **Decided and built 2026-10-29:** every copy expires locally at the store's maximum age at the latest, in
     every distribution mode, whatever the feed (`CaffeineConfigurer#caffeine(Duration)`): no expiry set gives
     `expireAfterWrite(maximumAge)` (as `DistributionMode.NONE` had), a longer `expireAfterWrite` is lowered to it,
     and a user's `Expiry` is capped at what is left of it since the copy was installed (a read never lengthens it
     beyond). With a reliable feed nothing changes but the lag of up to one maintenance interval: maintenance expires
     the row at that age and its message drops the copy anyway; where that message is lost, the local expiry does
     it. Counted from the install, so a copy of a row already old lived up to twice the maximum age after the write.
     **Made exact 2026-11-11:** every held value carries its row's age as read (`Row#age`, 0 for a value written
     here), and the copy goes at the install plus what was left of the maximum age then: the maximum age after the
     write, late by at most the round trip between the store's read and the install. Caffeine's fixed expiry is one
     duration for all copies, so with a maximum age L1 always expires variably (`InternalExpiry`), emulating
     `expireAfterWrite`/`expireAfterAccess`; `InternalPolicy` shows them as Caffeine's fixed policies (durations,
     ages, order, a new duration applied to the held copies at once) and hides the variable policy unless the user
     set an `Expiry`, whose `setExpiresAfter` is capped too. Without a bound (none set, or for the store only),
     Caffeine's own fixed expiry as before. `policy().expireAfterWrite()` is present on every cache without an
     `Expiry`. Rejected: a periodic check of the held copies against the store (a version read of everything held, every
     round, for nothing with a reliable feed); kept for a later discussion (Later);
   - a bus (once built): every loss is detected, by the sequence each sender numbers its batches with and its
     heartbeats; the epoch moves and what is held is revalidated. Tests: a dropped message noticed within a
     heartbeat, and no stale value beyond the delivery delay.

The named profiles then read: `jdbc` (conditional, polled through its scan, microseconds, snapshot reads, per-row
batch, no failover loss); `postgresql` (its own versions, microseconds, snapshot reads, atomic batch, no failover loss,
feed in commit order); `mongodb` (mixed, milliseconds, no snapshot reads, per-row batch, failover loss, tombstone on a
purged row, feed whose history can be lost); `redis` (the core's domain, microseconds, snapshot reads, atomic batch,
failover loss, feed whose history can be lost, eviction only in its hostile variant). A hostile profile is a real one
with one dimension at its worst.

**The stores surveyed, mapped onto the dimensions (2026-10-29).** Researched from vendor documentation for 18 stores
(Redis, one of the four profiles, checked against its documentation for the first time): MySQL 8, SQL Server, Oracle, CockroachDB, YugabyteDB, Spanner, DynamoDB, Cassandra,
ScyllaDB, Aerospike, etcd, Cosmos DB, Redis 7, Valkey 8, Couchbase, Firestore, Dragonfly, KeyDB. Many single points
the sources did not confirm are marked so in the research and taken here as likely, not as fact; only PostgreSQL,
MongoDB and MariaDB were tested by us.

| Dimension             | Options confirmed                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | New options the survey adds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
|-----------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Versioning            | conditional: every store; assigning with return, one item: PostgreSQL, CockroachDB, YugabyteDB, SQL Server (`OUTPUT`), Oracle (`RETURNING INTO`), MongoDB, Redis/Valkey/Dragonfly (script), Aerospike (`operate`), DynamoDB (`UpdateItem`, an increment only: no `max`), Firestore (`maximum` transform); in a batch: PostgreSQL family, SQL Server, Redis family (one slot), Aerospike (per key), Firestore (`commit`); none: MySQL (no `RETURNING`; `LAST_INSERT_ID` for one row), Cassandra | **create-then-update**: the advance (`stored < new`, or no row) is two steps where a missing row fails the condition (Cassandra/ScyllaDB `IF v < ?`, Cosmos patch with a filter, Couchbase without a transaction): an insert-if-missing, then an update guarded by the version, the second possibly refused; **refusal reports the row**: DynamoDB (`ReturnValuesOnConditionCheckFailure`), Cassandra LWT, etcd (failure branch), Redis family (script), but none of the SQL databases (at most "0 rows"; MySQL only the 1/2/0 code) |
| Store clock           | microseconds, wall clock: PostgreSQL, MySQL, Oracle, YugabyteDB, Redis family (`TIME`); 100 ns, wall clock: SQL Server; milliseconds: MongoDB, Firestore, Aerospike (last-update time)                                                                                                                                                                                                                                                                                                         | **monotonic store clock**: CockroachDB (HLC, `cluster_logical_timestamp()`), Spanner (TrueTime commit timestamp), Couchbase (CAS: an HLC per vBucket, which a future CAS can poison), etcd (revision: logical, no time at all); **none in a write**: DynamoDB, Cosmos (only in a stored procedure), Cassandra (client timestamps by default)                                                                                                                                                                                         |
| Change source         | feed: PostgreSQL, MongoDB, CockroachDB changefeeds, Spanner change streams, SQL Server CDC, MySQL binlog, Oracle LogMiner, YugabyteDB CDC, DynamoDB Streams, ScyllaDB CDC, etcd watch, Cosmos change feed, Couchbase DCP, Firestore listeners, Redis Streams (written by the script); scan: any SQL database                                                                                                                                                                                   | feeds with **a retention that runs out**, each with a detectable error: DynamoDB 24 h, YugabyteDB 8 h (at most 24), SQL Server CDC 72 h, ScyllaDB 24 h, Spanner 1–30 days, MySQL binlog 30 days, etcd until compaction (`compact_revision`); feeds that **miss changes silently**: Cosmos latest-version mode (no deletes, no intermediate versions), Aerospike XDR (skips versions under lag, ships no expirations), DynamoDB (no record for a write that changes nothing), Redis keyspace notifications (fire and forget)          |
| Read of several keys  | one snapshot: PostgreSQL, MySQL, Oracle, CockroachDB, YugabyteDB, Spanner, etcd, Redis family (`MGET` or a script, one slot), DynamoDB `TransactGetItems`                                                                                                                                                                                                                                                                                                                                      | item by item: MongoDB, DynamoDB `BatchGetItem`, Cassandra, Aerospike, Couchbase, Cosmos; **SQL Server only with snapshot isolation** (READ COMMITTED takes locks; Azure SQL has RCSI on)                                                                                                                                                                                                                                                                                                                                             |
| Batch                 | atomic: every SQL database (per statement), etcd, Redis family (one slot), DynamoDB `TransactWriteItems` (100 items, one outcome), Firestore `commit`, Cosmos (one partition key)                                                                                                                                                                                                                                                                                                              | per item, partly failing: MongoDB, DynamoDB `BatchWriteItem`, Cassandra unlogged, Aerospike, Couchbase, Firestore `batchWrite`                                                                                                                                                                                                                                                                                                                                                                                                       |
| Failover              | no loss of committed writes by default: CockroachDB, YugabyteDB, Spanner, etcd (consensus); by setting: MySQL (semi-sync `AFTER_SYNC`, Group Replication), SQL Server (synchronous commit), Oracle (Maximum Protection), Couchbase (durability levels, with failover limits), Cassandra (`QUORUM`), Aerospike (strong consistency)                                                                                                                                                             | **loss whatever the setting**: Redis and Valkey (`WAIT` and `WAITAOF` do not prevent it, says Redis), Dragonfly; **several writers, the last by time wins**: DynamoDB global tables (default mode: conditions checked against the local copy only), Cosmos with several write regions, KeyDB multi-master. There the store cannot enforce that versions only grow: such a setup is unsupported (documented), or a hostile profile                                                                                                    |
| Deletion by the store | TTL with a delete in the feed: CockroachDB, Spanner, DynamoDB, Cosmos (all-versions mode), Couchbase, etcd (leases), Firestore                                                                                                                                                                                                                                                                                                                                                                 | **late TTL**: DynamoDB ("within a few days"), Firestore (24 h), Couchbase and Redis (on access or in a sweep): an expired item stays readable and writable until then; **eviction**: Redis family (`maxmemory`), Aerospike, Couchbase ephemeral buckets                                                                                                                                                                                                                                                                              |

What follows for the plan:
- **Versioning** gets two options: create-then-update (the advance in two steps) and a refusal that reports the row.
- **The store clock** gets "monotonic" as a value besides "wall clock" and "none": a store with one needs no clock
  allowance for `invalidateAll` at all.
- **The feed** gets "retention runs out, detectably" (a gap, as now) and "misses changes silently" (dimension 7).
- **Failover** gets "several writers, last by time" as a configuration the library refuses or at least documents.
- **Caches are no stores** (recorded 2026-11-02, the user's questions on Pelikan and memcached-compatible servers):
  the memcached protocol has no change feed, no scan by write time (so no polling either), `CAS` on one key only (no
  atomic batch, no version check with an announcement), no ordered structures for maintenance, and no replication;
  its servers (memcached, Pelikan, ElastiCache for Memcached, mcrouter in front of them) evict by design. Even
  `DistributionMode.NONE` needs the store's atomic writes and maintenance. No adapter for them. Couchbase speaks
  memcached's binary protocol too, but is a candidate only through its own SDK (DCP feed, CAS with durability), as
  listed above.
- **Profiles worth naming besides the four**: `cockroachdb` (assigning, monotonic clock, snapshot reads, no loss,
  changefeed), `dynamodb` (conditional with the row on refusal, no store clock, item-by-item reads, per-item batch,
  streams of 24 h), `cassandra` (create-then-update, row on refusal, client clock, item by item, per-row batch, CDC
  hard to consume), `etcd` (row on refusal, a logical clock only, snapshot reads, no loss, watch until compaction).
  Dragonfly fits `redis` (only `EVAL`, no Functions; keys declared; `disable-atomicity` must stay off); KeyDB too,
  but only with one master, and it has not been released since 2023.
- **MySQL and MariaDB differ in assigning** (checked 2026-10-29): MySQL has no `RETURNING` (`LAST_INSERT_ID(expr)`
  returns one value per statement) and no sequence, so `mysql` stays conditional; MariaDB has `INSERT … RETURNING`,
  multi-row and syntactically with `ON DUPLICATE KEY UPDATE` (whether the updated values come back is not stated),
  `UPDATE … RETURNING` only from 13.0 (single-table), and sequences, so `mariadb` could assign from 13.0 and stays
  conditional below, as our JDBC store is now. Both: `NOW(6)` in microseconds (a wall clock), one snapshot per
  statement, atomic statements, the binlog only through external CDC, asynchronous replication by default.
- **Galera Cluster (MariaDB, several writers) is a hostile case**: Jepsen's analysis of 12.1.2 (2026) found lost
  updates and stale reads in a healthy cluster without faults ("read-modify-write patterns … are likely unsafe"),
  and lost committed writes under crashes and partitions; a conditional write by version is exactly such a
  pattern. Its value is "several writers": unsupported, or a hostile profile.

### Thread safety and linearizability

*Since 2026-10-24.*

**Static: `@GuardedBy`** (Error Prone's check; its annotations, `error_prone_annotations`, which Caffeine brings too,
declared in the POM since 2026-12-02, at the version of the Error Prone compiler) on the lock-guarded state of
`InternalStoreGuard`, the poller, `MongoClusterTime`, `MongoWatcher` and `PostgresListener`, and on the helpers that run
under a lock. A registration's `generation`/`lost` are guarded by its watcher's or session's lock, which the check
cannot express: a comment says so. Found and fixed: `MongoWatcher.Watcher.register` read the watcher's `generation`
without its lock (a registration during a reopen could get an old one), and the watching thread wrote `resumeToken`
without the lock that a reopen on another thread reads it under (now only the current cursor's position, locked).

**Dynamic: Lincheck** (4.0, test scope; `AbstractLinearizabilityTest`): one instance without background threads
(`DistributionMode.NONE`, store and Caffeine tasks on the caller, the key as its hash since model checking does not
support hash4j's `VarHandle`s), its operations from 3 threads against a plain map with a loader. Stress mode in every
build (seconds), model checking on request (`-Dmodelchecking=true`, about 3 minutes). `invalidateAll` only on one key:
like Caffeine's, it is not atomic across keys (model checking showed a reader seeing it on one key, not yet on another).
Found and fixed, all on one instance:

- **A removal racing a write in flight** (`invalidate`, `invalidateAll(keys)`, a compute removing): the write's
  commit put its older value back into L1, where nothing held the removal's version; without distribution nothing
  ever corrected it (until expiry). A removal now records its version for the writes in flight, as a message does
  (`dropOlder`).
- **A window between a commit and `endWrite`:** a reader could see a value older than a removal that had returned.
  Installing into L1 now checks the write registry's minimum under the registry's lock of the key.
- **A load replaced while in flight** (a write's commit replaces a load) completed a future no longer held, leaving
  the older value although it had read the newer: it now installs its value under the version rule.
- **`getIfPresent` during a load in flight** answered `null` after another reader had seen the load's value in the
  store (monotonic reads broken): it now reads the store then.

**Was open, closed by the decision's cut-off (next section): a load racing `invalidateAll`, and a compute between its
write and its check.** The load read the store (and
the source) before the cut-off, writes after it, and its check after the write undoes it by a conditional tombstone;
in between, a compute (any instance) reads the value, builds on it, and its write survives, so the undo conflicts.
A value the load disowned survives through the compute (Lincheck: `compute` and `get` both answer the compute's result
built on the load's). `InternalLinearizabilityInvalidateAllTest` is disabled until decided.

### Linearizability across two instances

*Since 2026-10-25.*

`AbstractTwoInstanceLinearizabilityTest`: two instances on one store, without distribution (they learn of each other
only through the store, so L1 is as stale as it gets, the hot path's hardest case; nothing runs in the background),
three threads, each operation on either instance, three keys. The operations: the ones atomic across instances (the
`asMap()` compute methods, `putIfAbsent`, `put` returning the previous value, `remove`, `remove(k, v)`, `replace`,
`replace(k, old, new)`), `put`, a read of the store (`store().get`), and `invalidateAll`, on several keys this time:
its cut-off is one write, atomic for the store's readers (L1 reads are not among the operations: across instances
they are eventually consistent, by design). Against one plain map. Two variants: a store checking the basis (the hot
path taken) and one not (as MongoDB). Both pass ten stress runs in a row; a mutant store claiming the check without
refusing (the hot path unprotected) fails in every run. Model checking (on request, as for one instance) passes
for both, about two minutes each.

### Deterministic simulation

*Built 2026-11-03.*

**The goal:** a failure reproducible from its seed, the paths that wait for time
(the polls' grace of 5 minutes, the heartbeat's 10 s, the store guard's suspension, the pruning grace, the clock
allowance) tested in milliseconds, and the message timing of the store under one seed.

**The constraint found first:** the core blocks (about a hundred joins, locks and waits in `InternalCore`): a
single-threaded simulation on virtual time, FoundationDB's way, would need the core rewritten around asynchrony. Out
of proportion; the threads stay real, and what they depend on becomes controllable:

- **A. The environment seam** (core, package-private, no API): `InternalEnvironment` gives the time (`nanoTime`, the
  wall clock), sleeping, scheduling and randomness; real by default, a simulated one injected by tests in the core's
  package (`DistributedCaffeine#withEnvironment`, package-private). Its users: `InternalVersion` (wall clock, the
  random node), `InternalStoreGuard` (timing, back-off), `InternalPollingStore` (timing), `InternalCore` (timing, the
  allowance's sleep, the revalidation's pauses), `InternalMaintenance` (the shared scheduler, jitter). Caffeine's own
  clock and scheduler are set through `withCaffeine` already.
- **B. Simulated time** (tests): time moves when a test advances it; sleeps and scheduled tasks wait for it. First
  uses: the tests of time-bound paths that are slow or missing today.
- **C. One seed for the store:** every fault decision of `InMemoryDatabase` (delays, duplicates, reordering, drops)
  drawn from the test's seed.
- **D. Reproducible interleavings:** a spike comparing Lincheck's general-purpose mode (a dependency already) with
  Fray on one property scenario; adopted only if it replays a failure from its seed.

**A and B built (2026-11-03).** `InternalEnvironment` (`REAL`: `System`, the shared scheduler, `ThreadLocalRandom`)
threaded through `DistributedCaffeine` into `InternalCore`, `InternalStoreGuard` (its retries now an instance method),
`InternalVersion`, `InternalPollingStore` and `InternalMaintenance`'s scheduling; no API, no behaviour changed (the
in-memory suites: 422 tests green). `SimulatedEnvironment` (tests): time moves when a test advances it or the core
sleeps; scheduled tasks run in order on the advancing thread; the wall clock from a fixed date, randomness from the
seed. With the store executor direct (`withExecutor(Runnable::run)`), one test thread drives polls, heartbeats,
maintenance and resumes. `InternalSimulationTest`: a polled cache at the production defaults (polls every second,
heartbeat 10 s, the polls' grace about 5 minutes) riding out a store outage of six minutes, DEGRADED at once, its
delivery lost past the grace and not before, a hit served throughout, resumed with a gap, a write reaching it again:
0.3 s instead of minutes; and the same seed proposing the same versions. Then the store guard (three failed calls
open it, calls refused also once the store answers, until its second of suspension has passed, then a probe closes
it) and the heartbeat (a feed answering nothing while writes are made: silenced after the missed beat, every held
value checked against the store meanwhile, so a write elsewhere is not served stale; resumed with a gap). Four tests in
0.34 s. **Mutation-checked:** the heartbeat never silencing, the guard never opening, the polls never counting as
lost: each caught by its test alone.

**C built (2026-11-03).** `InMemoryDatabase#simulate` takes a simulation (`SimulatedEnvironment#forDatabase`): its
time for the journal a failover undoes (it read `System.nanoTime` in the table and the failover), and its deliveries
without threads, each batch a simulated task after the delay drawn from the seed, run on the advancing thread; the
real-thread mode stays the default. Caffeine's executor direct in the simulation's caches. **The replay test:** a
feed delivering up to 50 ms late and 20 % twice, 100 writes on 5 keys at random simulated steps: the holder's view
after every step is the same in two runs of one seed, and differs with another seed; five runs of the class, all
green. Within one JVM; across JVMs not yet checked (nothing hashed by identity is in the trace).

**D's spike: Lincheck's general-purpose mode works (2026-11-03, the user's go; Fray not needed).**
`InternalInterleavingExperimentTest` (`-Dexperiments=true`), `Lincheck.runConcurrentTest` on threads started in a
block:
1. A lost update planted on an `AtomicInteger` (read, then set): found, with the interleaving printed thread by
   thread. On a plain `int` field it was not found in 1,000 runs (the object created in the block, perhaps taken as
   thread-local): races on plain fields are out of its reach.
2. The core: two instances on the simulated in-memory store (Redis profile), a put, a load (`get` with a loader) and
   a delivery (the simulated time advanced) on three threads: 1,000 interleavings green in 59 s.
3. A race planted in the core (a message no longer raising a load's reservation, `reservations.containsKey` for
   `computeIfPresent(… raised …)`): found in both of two runs ("held after the race: old"), **the same interleaving
   both times**; the targeted tests (`InternalDistributionTest`, four) and the property test (four seeds) catch it
   too. A `getIfPresent` instead of the load did not find it in 200: the scenario must reach the mechanism.
Limits found: Lincheck 3.7 fails on hash4j's `VarHandle` on byte arrays (the spike hashes by the key itself), and on
AssertJ inside the block (its instrumentation calls `equals`, which AssertJ's assertions refuse: plain checks
there).

**Scenarios built (2026-11-03): `InternalInterleavingTest`** (`-Dmodelchecking=true`, the spike's file removed): a
writer and a holder on the simulated store, a delivery thread beside the scenario's, 500 interleavings each; one
invariant: once delivered, what a read of the holder serves (not what L1 holds: a value held but untrusted is checked
before it is served; peeking at L1 failed the invalidateAll scenario wrongly) is nothing or the store's value. Five
scenarios, a load racing: a write elsewhere, an invalidation, `invalidateAll` (on a clock without allowance), a write
lost in a gap; and two instances writing one key. Green, about 3 minutes. **Mutations:** a message not raising a
load's reservation, caught ("served old, the store has new"); a gap not moving the epoch, caught; **`invalidateAll`'s
message not moving the epoch (`InternalCore#apply`): survives, here and in every suite** (linearizability,
distribution, property, core, recovery, store profiles). Either redundant (the message also clears L1, and a load
registers its future there before it reads, so a load in flight loses its entry) or guarding a path no test reaches
(negative caching's absences?). **Decided the same day: needed.** Not for absences (`rememberAbsence` drops one whose
load's future left L1, which the clear does), but for a read through the store: `getIfPresent` reads first and
installs after, with no future the clear removes, so a value read before the cut-off stays trusted without the epoch.
A sixth scenario, a read-through racing `invalidateAll`, catches the mutation ("served old, the store has null"), the
first test of that line anywhere; the line's comment now says why.

**Three more (2026-11-03):** a refresh racing a write (the reservation mutation caught: "served loaded, the store has
new"); a load racing a failover that loses the latest write (the gap mutation caught: "served old, the store has
null"); two `compute` increments racing (`compute`'s write made unconditional caught: "two increments, the store has
1"). A refused `compute` installed as if applied was not caught, rightly: the store kept the other write, and its
message or the next revalidation corrects the holder; what the conditional write protects is the store from a lost
update, hence that scenario's own check beside the invariant. Nine scenarios, about 6 minutes, green.

**Two more (2026-11-03):** a load finding nothing (an absence) racing a write elsewhere, with its own check (the key
found afterwards: the invariant passes a stale absence); two `putIfAbsent`s racing (exactly one wins, the store holds
its value, the other is told it). **Found on the way, fixed in the core:** the absences cache (negative caching) was
built on Caffeine's defaults, the common pool and `System.nanoTime`, outside the seam: Lincheck reported a hang (a
thread it did not control), and absences would not expire on simulated time. Now on the store executor and the
environment's clock. **Mutations:** an absence kept despite a raised reservation, caught in 3,000 interleavings within
36 s, missed in 500 (that scenario now runs 3,000; its window: the write's message between the load's read and its
recording the absence); `compute`'s write on an absent key unconditional (the path of `asMap().putIfAbsent`), caught,
though Lincheck 3.7 then failed rendering the trace (an `IndexOutOfBoundsException` in its trace reporter: found, not
shown). Eleven scenarios, about 9.5 minutes, green.

**Timed paths and replay (2026-11-03):** `InternalSimulationTest` now also runs `invalidateAll` on a clock counting
in milliseconds (the call waits out the allowance on simulated time; a value another instance installs just after
applying the message is checked against the store once the allowance has passed: removing the sleep, or the epoch's
move after it, each fails it) and the maximum age of an hour (the copy gone from L1, Caffeine on the simulated clock
through `withCaffeine`; the row expired and announced by maintenance; expiry disabled in maintenance fails it). Seven
tests, 0.25 s. **Replay across JVMs:** the replay test's trace in three separate JVMs, the same hash each time.

**Left, by judgment:** maintenance's pacing (each batch's pause is the last batch's duration, zero on simulated time:
nothing to test there; covered by the real-time tests); the polling store touching a slow write again (covered by
`InternalPollingTest` at shortened times); the core's fallback thread (only when an executor refuses a task, never on
the simulation); an expiry racing a read under Lincheck (the timed test covers the expiry; a race would need
maintenance on a thread of the scenario).

**The property test's deterministic mode (2026-11-03, decided with the user: not a port to Lincheck).** Lincheck's
strength is small scenarios; the property test's breadth (25 to 40 phases, every operation, faults) would explode
under it, and most of this library's bugs were of the protocol (messages late, lost, twice; gaps; failovers; clocks),
not within an operation. So `InternalPropertyTest` has two modes: the threaded one as before (real threads, the net
for what nobody modelled), and a deterministic one: the same operations, faults and oracles on one thread, each
instance's writer and loader taking a step at a time in an order drawn from the seed, simulated time moving 0 to 4
ms between steps (deliveries, polls, maintenance, resumes there), the fault after a step; every store profile in
every run (50 seeds each by default, `-Dproperty.seeds`): 601 runs in 37 s, a run replayed event by event from its
seed. The rule: a bug either mode finds becomes a Lincheck scenario or a simulation test. **Found on the way:**
- the store's clock had to move at least a microsecond per reading (writes stamped equal to an `invalidateAll`'s
  control row were hidden: most seeds failed);
- the fault had to come after a step and without its threaded-mode moment of waiting (else everything was delivered
  before it, and a gap lost nothing);
- only the polled profile (jdbc's, the default) ran at first, where a gap has no feed to interrupt: the gap
  mutation survived 1,000 seeds; across every profile it fails 176 of 600;
- Caffeine's admission breaks ties with `ThreadLocalRandom` (not settable): no small L1 in this mode (the threaded
  mode keeps evicting), or a replay differed one run in four;
- a simulated sleep only moves the clock now (what fell due runs at the next advance, not inside an operation);
- the core logged a stack trace with every failed resume of the feed, every 30 s of an outage: now with the first
  only, the later attempts a line each; and the in-memory store's injected faults carry no stack trace (traces 170
  frames deep on one thread took 95 % of the runs' time).
The reservation mutation survives this mode, as designed (its window lies within an operation): Lincheck's.

**Open:** nothing planned. Candidates on demand: more Lincheck scenarios as bugs are found (the rule above); the property test's scenarios ported, rather than its free threads; the clock allowance
after `invalidateAll`, maintenance's pacing, the polling store touching a slow write again; Caffeine's ticker and the
core's fallback thread on the simulation; replay across JVMs checked.

## Performance

### Performance: the baseline

*Measured 2026-11-26, every store in one run.*

`EndToEndBenchmark` (core test package; run per store by `PostgresBenchmarkExperimentTest`,
`MongoBenchmarkExperimentTest`, `JdbcBenchmarkExperimentTest`, `RedisBenchmarkExperimentTest` and
`InMemoryBenchmarkExperimentTest`, `-Dexperiments=true`): two instances on one store, a single server in a fresh local
container (Docker Desktop, Apple M3 Pro, JDK 25), the stores back to back on an otherwise idle machine; per operation
p50/p99, the store calls it costs and the time inside them, the propagation of a put to a holder, the throughput of 8
threads on 1,000 keys and the contention of 2 instances x 4 threads on hot keys (80 % gets, 20 % puts unless noted).
Local containers have almost no network latency: the store calls per operation tell what a network adds (one per
operation, two for a miss and a cold `compute`, on every store).

| ops/s                                     | 8 threads | 1 hot key | 10 hot keys | 1 hot key, 50/50 |
|-------------------------------------------|-----------|-----------|-------------|------------------|
| Dragonfly 2.0.2, `--lock_on_hashtags`     | 62,604    | 99,696    | 63,922      | 40,451           |
| Redis 8, Lettuce                          | 60,455    | 96,500    | 62,032      | 39,517           |
| Valkey 9, Lettuce                         | 59,250    | 95,504    | 61,495      | 38,560           |
| MariaDB 13                                | 58,342    | 23,712    | 43,199      | 9,498            |
| Redis 8, Redisson                         | 44,684    | 73,265    | 45,744      | 29,417           |
| Redis 8, Jedis                            | 44,446    | 73,065    | 43,970      | 29,624           |
| Kvrocks 2.17.0, Lettuce                   | 39,579    | 62,472    | 40,009      | 20,877           |
| PostgreSQL 18                             | 27,776    | 24,777    | 27,555      | 10,179           |
| MySQL 26                                  | 24,681    | 12,782    | 21,875      | 5,231            |
| MongoDB 9 (single-node replica set)       | 19,308    | 20,406    | 16,674      | 7,534            |
| Dragonfly 2.0.2, defaults                 | 15,392    | 15,629    | 14,565      | 2,649            |
| in memory (the core alone)                | 1,896,873 | 1,597,190 | 1,792,389   | 901,112          |

| p50, µs                 | `getIfPresent` | miss | `put` | `compute` hot | `putIfAbsent` | `getAll` 100 | `putAll` 100 | propagation |
|-------------------------|----------------|------|-------|---------------|---------------|--------------|--------------|-------------|
| Redis 8, Lettuce        | 192            | 465  | 300   | 292           | 188           | 1,940        | 15,762       | 300         |
| Redis 8, Jedis          | 193            | 464  | 277   | 253           | 169           | 630          | 14,076       | 283         |
| Redis 8, Redisson       | 223            | 488  | 301   | 299           | 189           | 1,035        | 16,268       | 332         |
| Valkey 9                | 198            | 463  | 286   | 284           | 188           | 1,586        | 16,531       | 319         |
| Dragonfly, hashtags     | 189            | 465  | 305   | 260           | 189           | 1,457        | 16,056       | 322         |
| Dragonfly, defaults     | 313            | 926  | 597   | 624           | 209           | 3,184        | 25,996       | 629         |
| Kvrocks                 | 243            | 593  | 343   | 342           | 203           | 1,439        | 19,457       | 378         |
| PostgreSQL 18           | 235            | 545  | 293   | 285           | 177           | 1,109        | 1,341        | 317         |
| MariaDB 13              | 189            | 409  | 430   | 258           | 152           | 16,980       | 42,442       | ~1 s (poll) |
| MySQL 26                | 255            | 707  | 692   | 462           | 205           | 16,895       | 72,563       | ~1 s (poll) |
| MongoDB 9               | 325            | 836  | 429   | 463           | 259           | 16,594       | 19,009       | 464         |
| in memory               | 9              | 18   | 5     | 4             | 2             | 150          | 123          | –           |

A `get` held in L1 is 0.1 to 5 µs everywhere, no store call. `invalidateAll` takes 14 to 16 ms on every store: the
call waits out the store clock's allowance (10 ms by default) before returning, so that no later put pays for it; its
store call is 1.3 to 4 ms.

- **The Redis family through Lettuce is the fastest**, Redis 8, Valkey 9 and Dragonfly with `--lock_on_hashtags`
  alike within the noise; Lettuce carries about a third more than Jedis and Redisson on the same server, as it
  multiplexes one connection. Kvrocks (on disk, RocksDB) reaches two thirds of Redis, at about 70 µs of server time per
  script against 16. Dragonfly on its defaults is the slowest store: its locking per key across threads ("Redis
  adapters", item 10); stable this run, unlike the earlier ones.
- **PostgreSQL leads the databases under contention** and has the fastest batches of every store; MariaDB has the
  higher throughput on spread keys but loses on a hot key, MySQL's writes take about 1.6 times MariaDB's, MongoDB's
  p99 is the widest (majority, journaled). The polling stores propagate by their poll interval.
- **Single reads differ little** (190 to 325 µs): the stores differ in writes, batches and contention. The core's own
  costs are negligible against a store's round trip.
- **Batches of 100 at about 15 to 20 ms** on most stores are mostly the Docker Desktop stall below, not the stores;
  the Linux baseline tells them apart (see "Performance: the baseline on Linux").

- **Fixed: PostgreSQL's reads by key scanned the whole cache.** With statistics behind a table that grew fast (the
  planner estimated 127 rows of 60,300), it took the discriminator's prefix of the maintenance index and filtered
  every row (`id = ANY (?)`, also when the ids were joined from `unnest`): 60,200 rows read for 100 hits, `getAll` of
  100 at 43.7 ms, growing with the cache. Now each id a lookup of its own (`LATERAL`, kept apart by `LIMIT 1`): 0.64
  ms, independent of the statistics; `read`, `readVersions` and the conflicts' read.
- **Not the library: a constant ~16 ms stall for requests above a few KB, after heavy traffic, on Docker Desktop
  (macOS).** PostgreSQL's `putAll` has jumped from 0.7 ms (50 rows) to 17 ms (100 rows), though not in every run,
  MongoDB's `getAll` from 0.5 ms (25 ids) to 16 ms (50, 75 and 100 alike), only after a burst of large writes, and the
  server is idle meanwhile (every session `ClientRead`, the listener not behind, the notification queue empty) while the
  client waits on its socket; a fresh store after the instances closed is fast again. Both drivers set `TCP_NODELAY`.
  The signature of a stall in the forwarding between the host and Docker's VM; confirmed on Linux (below): no stall
  there, batches of 100 at 0.9 to 3.4 ms where the store does them in one statement or pipeline.

### Performance: the baseline on Linux

*Measured 2026-12-07 (`linux-baseline.yml`, the commit of that day), each number the median of 3 runs.*

The same benchmarks on GitHub's runners (`ubuntu-latest`, 4 cores, 16 GB, JDK 25): Docker on Linux itself, without
Docker Desktop's VM, one runner per group (in-memory, PostgreSQL, MongoDB, MariaDB and MySQL, the Redis servers), the
store and the JVM sharing the runner's cores. The three runs of a group agree within 1–7 % for most numbers; MongoDB's
contention within 20–55 %, and Dragonfly on its defaults not at all (50/50: 176, 723 and 5,947 ops/s). A run takes
12 to 31 minutes per group.

| ops/s                                     | 8 threads | 1 hot key | 10 hot keys | 1 hot key, 50/50 |
|-------------------------------------------|-----------|-----------|-------------|------------------|
| MariaDB 13                                | 42,225    | 15,249    | 37,827      | 6,099            |
| Redis 8, Lettuce                          | 34,803    | 54,196    | 35,039      | 22,235           |
| Valkey 9, Lettuce                         | 33,855    | 51,406    | 33,908      | 21,155           |
| Dragonfly 2.0.2, `--lock_on_hashtags`     | 32,961    | 49,232    | 32,347      | 19,888           |
| Redis 8, Jedis                            | 31,706    | 49,548    | 32,032      | 19,937           |
| Redis 8, Redisson                         | 29,531    | 46,668    | 30,353      | 18,739           |
| PostgreSQL 18                             | 25,432    | 21,356    | 26,463      | 8,656            |
| MySQL 26                                  | 21,847    | 9,694     | 20,761      | 3,928            |
| Kvrocks 2.17.0, Lettuce                   | 14,008    | 18,984    | 13,702      | 7,472            |
| MongoDB 9 (single-node replica set)       | 13,850    | 12,524    | 9,153       | 5,135            |
| Dragonfly 2.0.2, defaults                 | 11,667    | 13,531    | 11,373      | 723              |
| in memory (the core alone)                | 2,149,656 | 2,086,781 | 2,357,393   | 1,040,301        |

| p50, µs                 | `getIfPresent` | miss  | `put` | `compute` hot | `putIfAbsent` | `getAll` 100 | `putAll` 100 | propagation |
|-------------------------|----------------|-------|-------|---------------|---------------|--------------|--------------|-------------|
| Redis 8, Lettuce        | 216            | 557   | 333   | 329           | 205           | 1,037        | 2,822        | 337         |
| Redis 8, Jedis          | 245            | 604   | 271   | 283           | 168           | 968          | 2,279        | 317         |
| Redis 8, Redisson       | 283            | 608   | 354   | 342           | 210           | 1,133        | 3,370        | 358         |
| Valkey 9                | 216            | 560   | 336   | 337           | 205           | 1,064        | 3,184        | 343         |
| Dragonfly, hashtags     | 214            | 563   | 327   | 325           | 201           | 938          | 2,861        | 387         |
| Dragonfly, defaults     | 313            | 889   | 584   | 588           | 256           | 3,373        | 17,512       | 656         |
| Kvrocks                 | 247            | 681   | 437   | 459           | 252           | 2,029        | 7,599        | 467         |
| PostgreSQL 18           | 242            | 595   | 275   | 293           | 84            | 867          | 1,488        | 329         |
| MariaDB 13              | 256            | 536   | 496   | 335           | 244           | 1,177        | 50,530       | ~1 s (poll) |
| MySQL 26                | 415            | 975   | 876   | 644           | 298           | 1,490        | 88,352       | ~1 s (poll) |
| MongoDB 9               | 470            | 1,998 | 1,000 | 1,001         | 323           | 1,422        | 13,025       | 1,497       |
| in memory               | 17             | 55    | 7     | 8             | 4             | 330          | 184          | –           |

`invalidateAll` takes 10.6 to 12 ms on every store (the clock allowance, as above).

- **The order holds, the throughput is lower:** 4 shared cores against the M3 Pro's 12, so the faster the store, the
  more it loses (Redis through Lettuce 60,455 → 34,803 ops/s, MariaDB 58,342 → 42,225, PostgreSQL 27,776 →
  25,432). Absolute numbers compare only within one of these tables.
- **Batches are fast where the store takes them at once:** PostgreSQL, the Redis family and every `getAll`, 0.9 to 3.4
  ms for 100 keys. The Docker Desktop numbers of 15 to 20 ms were the stall above.
- **MariaDB's and MySQL's `putAll` are slow by themselves:** about 0.5 and 0.9 ms per key, slower than on Docker
  Desktop (42 and 73 ms). A batch is written row by row, up to three statements per row (`JdbcStore#advanceRow`):
  the native upsert in "Open work" (Performance) is measured worth it; built the same day (History): on Docker
  Desktop 42.4 → 2.7 ms on MariaDB 13 and 72.6 → 4.0 ms on MySQL 26.
- **MongoDB's writes wait for the journal's flush to disk:** a `put`, a hot `compute` and an `invalidate` are 1.0 ms
  in every run (429 µs on Docker Desktop, whose VM flushes almost for free), a miss 2.0 ms (one write). The cause,
  measured with pymongo on a 1-core Linux server (2026-12-07): `w:1` 0.55 ms, `w:1, j:true`, `majority` and
  `majority, j:true` all about 2.0 ms; on a single-node replica set `majority` waits for the journal anyway. On that
  same disk PostgreSQL's commit flush costs 0.36 ms (`synchronous_commit` off 161 µs, on 519 µs), MongoDB's about
  1.5 ms. The price of the store contract's durability (point 3; `MongoSchema#database`): nothing in the adapter
  to cut. Concurrent writes share a flush, so it costs latency, not throughput.
- **MongoDB's `putAll` of 100 is the server's work:** 13 ms on the runner; on the 1-core server 11.3 ms with `w:1`
  and 13.8 ms journaled, so the 100 upserts, not the flush. For "large batches split into bulk writes in parallel"
  in "Open work".

*Second run 2026-12-07* (commit 7b2beb3, after the MariaDB and MySQL batch upsert; each of the 3 runs of a group on a
runner of its own, which the workflow no longer does, see below), with two new scenarios:

- **Runs on runners of their own land on different hardware:** AMD EPYC 7763 (Zen 3), 9V74 (Zen 4) and 9V45 (Zen 5)
  in one run, the numbers of a group differing by up to 2x (MariaDB's 8 threads 34,500, 44,400 and 81,000 ops/s),
  against 1–7 % for runs one after another on one runner. So the workflow keeps a group's runs on one runner; numbers
  compare within a run, or as medians of runs on one runner.
- **The batch upsert holds on Linux:** `putAll` of 100 on MariaDB 13 2.1 to 3.5 ms (50.5 before), on MySQL 26 3.7 to
  5.9 ms (88.4 before), the range over the three CPUs.
- **Store reads, threads rising** (`getIfPresent` of keys never written, each a store read): see "coalescing
  concurrent store reads" in "Open work" for the numbers. The pooled clients stop at their pool's size and queue
  past it; Lettuce keeps scaling.
- **Concurrent `putAll`s of 10 hot keys refuse where the store compares versions:** in memory 41 % of the writes,
  MongoDB 59 %, MySQL 50 %, MariaDB 95 %; PostgreSQL and the Redis family assign versions (none refused). A refusal
  there is the store keeping a later write of another instance, as designed; MariaDB's share is the highest of these,
  not an error. On Docker Desktop MariaDB had counted 91 % against MySQL's 10 %, which made it look like one.

*Third run 2026-12-08* (commit 2a6a17c, a group's 3 runs one after another on one runner; the reference for the
scenarios of the second run): in-memory, PostgreSQL, MariaDB and MySQL on AMD EPYC 9V74, the Redis servers on 7763,
MongoDB on an Intel Xeon Platinum 8573C. Most medians within 2–8 %. Every number of this section so far was taken with
JaCoCo's agent attached and the first section of each store cold ("Open work", Performance): the store-bound numbers
stand, the in-memory ones tell the order only.

| store reads, ops/s, threads   | 1         | 16        | 64        |
|-------------------------------|-----------|-----------|-----------|
| Redis 8, Lettuce              | 4,957     | 27,957    | 37,617    |
| Valkey 9, Lettuce             | 4,931     | 27,480    | 36,761    |
| Dragonfly, hashtags           | 4,876     | 27,265    | 35,228    |
| Redis 8, Redisson             | 4,716     | 17,047    | 20,467    |
| MariaDB 13                    | 6,033     | 20,328    | 19,114    |
| Kvrocks                       | (stalled) | 15,683    | 18,340    |
| Redis 8, Jedis                | 6,476     | 16,968    | 16,937    |
| MySQL 26                      | 4,703     | 15,443    | 14,406    |
| PostgreSQL 18                 | 4,782     | 16,363    | 14,039    |
| Dragonfly, defaults           | 2,979     | 8,573     | 9,194     |
| MongoDB 9                     | 2,421     | 5,981     | 5,940     |
| in memory                     | 1,230,513 | 1,868,662 | 2,075,344 |

| 10 hot keys, `putAll` of all 10 only | batches/s (3 runs)  | refused         |
|--------------------------------------|---------------------|-----------------|
| Redis 8, Jedis                       | 3,523 (3,503–3,563) | none (assigned) |
| Redis 8, Lettuce                     | 3,484               | none            |
| Dragonfly, hashtags                  | 3,130               | none            |
| Valkey 9                             | 3,052               | none            |
| Redis 8, Redisson                    | 2,982               | none            |
| PostgreSQL 18                        | 1,862 (1,397–1,876) | none            |
| MariaDB 13                           | 613 (273–736)       | 94–99 %         |
| Kvrocks                              | 583 (527–790)       | none            |
| MongoDB 9                            | 322 (213–331)       | 58–63 %         |
| MySQL 26                             | 243 (67–391)        | 30–53 %         |
| Dragonfly, defaults                  | 217 (194–448)       | none            |
| in memory                            | 98,119              | 36–40 %         |

- **The batch upsert holds:** `putAll` of 100 on MariaDB 13 2.8–3.1 ms, MySQL 26 5.0 ms, within 3–9 % over the
  runs (50.5 and 88.4 ms before it).
- **The pooled clients stop at 16 threads, Lettuce goes on, MongoDB's server stops first:** the topics in "Open
  work" (Performance, "Next, where the baseline points").
- **A thread hop per store call shows on 4 cores** (`StoreDeadlineBenchmark`, for "A deadline of the core's own"):
  a store read on one thread takes 25–35 µs more on a platform thread and 50–80 µs more on a virtual one
  (PostgreSQL 205 → 229 / 276 µs, MariaDB 158 → 182 / 229, Jedis 150 → 186 / 229), its throughput 10–35 % lower;
  in memory, where a read costs about a microsecond, 1.2 million reads/s become 56,000 / 52,000. On Docker Desktop's
  12 cores it had stayed within the noise.

*Fourth run 2026-12-08* (commit ad5f685, the first without JaCoCo's agent and with the benchmark's warm-up; MongoDB
still with the read projection computed in the server). Runners again of other CPUs than in the third: in-memory,
MariaDB and MySQL, MongoDB on AMD EPYC 7763, PostgreSQL on 9V74, the Redis servers on an Intel Xeon 6975P-C, so the
stores' numbers compare within the run, not with the third.

- **The warm-up works:** a hit held in L1 in the first section 0.4–0.7 µs (8–10 before), the in-memory store's
  `getIfPresent` 7.5 µs (18 before).
- **The hit path without JaCoCo** (`HitPathBenchmarkTest`, String keys): plain Caffeine 49–53 ns on one thread and
  50–60 ns on four (520–590 with the agent), the cache 137–138 ns and 197–200 ns. Of the 85–90 ns added on one
  thread, about 40 are hashing the key (`byHasher` 94 ns against a wrapper compared by key, 32 ns), as decided for
  the compact hash ("The hash string costs too much on the hit path" above).
- **Kvrocks no longer stalls** (one thread 8,500 reads/s); **Dragonfly on its defaults still does** (2,494, 49 and 14
  reads/s on one thread in the three runs, the other thread counts normal): its own behaviour without
  `--lock_on_hashtags` rather than the benchmark's, as the other servers of the same JVM do not stall.

### Catching up after a gap

*Measured and built 2026-11-24 (`GapBenchmark`).*

**What a check reads, it holds.** A copy that does not match the store was dropped, and the next access read the same
row again. Now the row read replaces it where that has the same effect as what the copy missed:

- **On a read, in every mode** (`InternalCore#confirmOrDrop`, and `#replaceWithRead` for batched reads): while
  delivery is interrupted every read checks its copy, and a changed one used to cost two round trips, the check and
  the read through the store after it. The check's row answers the read, as that read would have.
- **In the background pass and the late-message check, in `UPDATE` mode only:** catching up after a gap has the
  effect the missed messages would have had. `UPDATE` replaces a held copy (never inserts one, invariant 8), so the
  pass replaces too; `INVALIDATE` drops, so the pass drops, even though the row was read: installing there would turn
  the mode into `UPDATE` (memory kept for copies nobody asks for again, the removal listener reporting `REPLACED`
  where the mode promises a drop). `NONE` has no gaps and no checks.
- **The safety rules:** the single read removes the copy before holding the row, under a reservation taken before the
  read (`readThrough`'s path), so a racing message or removal wins and, after a failover that lost a write, the store's
  bytes win at the copy's own version; batches replace only by the version rule and never insert (`populate`'s path),
  so a row at the copy's version holding other bytes drops it. A row without a value drops the copy, as before (the
  caller then reads through again: a removal while delivery is interrupted still costs two reads, left as rare).

**Measured** (local containers, PostgreSQL 18, Redis 8, MongoDB 9; one instance holding 100,000 keys of 1 KB, 1 to
50 % of them changed while it missed the messages, then 10 % of all keys read once):

| Scenario                                                | Before                                                | Built                                 |
|---------------------------------------------------------|-------------------------------------------------------|---------------------------------------|
| Delivery down, 50 % changed: store calls for the reads  | 14,913 (2.9 s PostgreSQL, 3.0 s Redis, 5.5 s MongoDB) | 9,956, one per read (1.9, 2.0, 3.4 s) |
| `UPDATE`, after a gap with 50 % changed: reads after it | 4,957 (1.0 to 1.5 s)                                  | none, every changed copy replaced     |
| `UPDATE`, after a start without the store               | 9,956 (2.0 to 3.8 s)                                  | none                                  |
| `INVALIDATE`, after a gap or a start                    | one read per changed key accessed                     | the same, by the mode rule            |
| The background pass                                     | 2.4 to 3.7 s, 100 calls (1 s pacing)                  | the same, within noise                |

The store calls are counted at the store and hold off Docker Desktop; the times are local. A scan next to a feed,
the other idea for catching up, would save only the background pass: parked (see "Open work").

**Tested:** `InternalRecoveryTest` (a changed copy replaced by its check in one store read, a batched check likewise,
the `UPDATE` pass replacing what changed and dropping what was removed, nothing inserted), each mutation-checked; the
version rule refusing a row at the copy's own version makes a separate check there an equivalent mutant, so there is
none. Every in-memory profile (`redis-hostile` with failovers losing writes included), the property tests.

## Open design questions

New ones go here as they come up while building; decided ones move to their section. None open at the moment.

## Costs, accepted knowingly

- The first read of a key on each instance is one store round trip (population pushes no value to an instance not
  holding the key).
- With population on, a write to a key held by N instances causes N batched reads.
- Every row that exceeds its maximum age costs one write plus a message to every instance.
- The maximum age is precise to one pruning interval plus delivery, not to the millisecond.
- `refreshAfterWrite` refreshes by an age of at most 2R; concurrent refreshes may call the source once per instance.
- No warm-up: L1 starts empty, so the first access per key and instance after a start reads L2.
- A store is mandatory.
- Two lifetimes to configure.
- No global eviction across instances; L2 is the global bound.
- Writes are refused while the store is down; an unconditional put with an unknown outcome throws.
- Starting without the store (the default since 2026-11-12): a misconfiguration that looks like an outage (a blocked
  port, a wrong host name) no longer stops a rollout but runs `DEGRADED`; the recovery is a deferred cold start (every
  copy loaded meanwhile dropped once connected, an L2 read per key again); two configuration checks come late; a build
  waits the client's own connect attempts (Redisson with lazy initialization: about 16 s). Caches sharing a client whose
  store went silent connect up to one operation timeout later than they could (one creation per client asks the store
  per operation timeout). `withFailFast()` restores the old behaviour.
- Hashing on every user call: 2–4 times a plain Caffeine hit (30–65 ns), 32 bytes per call.
- After a gap, a row read per held key, its value transferred (lazily and in a rate-limited background pass).
- With negative caching, each instance learns its own absences.
- Dependencies: Fory always (about 2.7 MB plus Janino); for PostgreSQL only pgjdbc (R2DBC with Reactor and Netty,
  about 6.6 MB, gone 2026-10-28).
- PostgreSQL's listener reads pgjdbc's stream through reflection on one internal field (`QueryExecutorBase.pgStream`),
  checked at the first subscription; a pgjdbc release could change it.
- Every PostgreSQL `NOTIFY` wakes every listening session (about 33 µs of PostgreSQL CPU each).
- No events across instances, by design (accepted 2026-11-23): changes travel as invalidation messages carrying a key's
  hash, its version and the kind, over what each database's feed offers (PostgreSQL's notifications, a MongoDB change
  stream, a Redis stream, polling), not as events carrying keys and values. That keeps copies in step cheaply,
  correctly and portably across five stores, the library's goal; rich events would need a store that is an event
  system (a data grid, as Hazelcast's or Infinispan's), which the library deliberately is not. Hence no change listener
  for now and no cluster-wide JCache events (see "Change listener", "Parked: the key", and the note in "JCache
  provider"). Apart from that, the two levels limit what any near cache can make cluster-wide (access expiry,
  iteration over every entry, statistics): those are per instance.

## Lessons checklist

Each lesson from the library's history is a test, a design rule, or recorded as not applying; a change is checked
against it. Names refer to the working notes where the lesson was learned.

| Lesson                                                                                                                                                                              | Note                                                                                                                                             | Carries over as                                                                                                                                      |
|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------|
| Overtaken refreshes and loads must be discarded (tokens; the null-operation trap)                                                                                                   | refresh-in-flight-discard                                                                                                                        | test; mechanism replaced by versions (Ordering, rules 4 and 6)                                                                                       |
| Loads run outside the lock; commit rules for extras                                                                                                                                 | refresh-in-flight-discard                                                                                                                        | design rule: `AsyncCache` loads outside the lock; extras only where L2 holds no value (see Shared loads)                                             |
| Stale loads are only visible to a freshness oracle, not to a convergence oracle                                                                                                     | convergence-loads-freshness-oracle                                                                                                               | central test oracle                                                                                                                                  |
| Property tests need publish latency and phased checks to see concurrency                                                                                                            | convergence-property-test-and-its-blind-spots                                                                                                    | test harness: built as `InternalPropertyTest` (below)                                                                                                |
| The store guard must cover the read path, not only writes                                                                                                                           | store-guard-and-health-state                                                                                                                     | test (SPI: `read`, and the read after a `putIfUnchanged` conflict)                                                                                   |
| A failed write may still land; forget its operation                                                                                                                                 | failed-write-suppresses-landed-echo, postgres-single-statement-publish                                                                           | test; mechanism replaced by dropping the key (Ordering, rule 5)                                                                                      |
| `invalidateAll` needs a global marker and global, not per-key, ordering                                                                                                             | invalidate-all-marker-design, publisher-repository-adapter-split                                                                                 | design rule                                                                                                                                          |
| Replayed invalidations can be dropped past ~1 min; history can be lost; revalidate after gaps                                                                                       | store-downtime-robustness-plan, read-based-synchronization-design                                                                                | invariant 7, test                                                                                                                                    |
| Starting synchronization on a partially activated instance froze                                                                                                                    | partial-activation-freeze                                                                                                                        | does not apply: no stop/start and no `getAdapter()` (see Lifecycle, Adapter ownership)                                                               |
| Overlapping size pruning over-prunes                                                                                                                                                | concurrent-size-pruning-over-prunes                                                                                                              | test                                                                                                                                                 |
| Async publishes need one ordered drain per cache                                                                                                                                    | async-publish-single-drain                                                                                                                       | writes are synchronous now; the ordered queue per cache carries over for delivery (see Operations)                                                   |
| The write is the round trip; the global lock caps throughput (fair lock, striping)                                                                                                  | write-path-cost-measured                                                                                                                         | benchmark baseline                                                                                                                                   |
| Duplicate-key retry on upsert is needed though rarely hit                                                                                                                           | upsert-duplicate-key-retry-cost                                                                                                                  | does not apply on MongoDB: upserts by the composite `_id` are atomic (see Adapter setup); a duplicate key on `putIfUnchanged` stays a conflict       |
| Mongo: one connection pair per watcher; filter server-side; watcher sharing; majority write concern, no w:1 (measured: w:1 slows propagation about 100x, see MongoDB write concern) | change-stream-watcher-connection-cost, change-stream-match-pushdown, mongo-watcher-sharing, postgres-single-statement-publish                    | adapter design (sharing: see Connection sharing; failed applies now dropped, not re-queued; dispatch by the discriminator in `_id`)                  |
| Postgres: stream reads in a transaction; heartbeat for half-open listeners; poolers need a listener data source; one session delays above ~750 notifications/s; listener sharing    | postgres-streaming-and-ordered-reads, postgres-listener-half-open-heartbeat, postgres-listener-sharing, pgjdbc-single-session-notification-cliff | adapter design (listener taking over pgjdbc's stream, so the ~750/s limit no longer applies; heartbeat in the core; sharing: see Connection sharing) |
| Multiple caches per collection/table via discriminator                                                                                                                              | discriminator-and-watcher-sharing-design                                                                                                         | adapter design                                                                                                                                       |
| Stats counting rules                                                                                                                                                                | distributed-stats-design                                                                                                                         | design rule                                                                                                                                          |
| Entries expired via `setExpiresAfter` stay resident and invisible                                                                                                                   | caffeine-setexpiresafter-stuck-entries                                                                                                           | design rule: never used internally; passed through to users as Caffeine's behaviour                                                                  |
| `weightedSize()` needs `cleanUp()` first                                                                                                                                            | caffeine-weightedsize-needs-cleanup                                                                                                              | test harness                                                                                                                                         |
| Log-counting tests break on any new log line                                                                                                                                        | logging-breaks-log-counting-tests                                                                                                                | avoid that test style                                                                                                                                |
| 3-member replica set; javadoc verification                                                                                                                                          | mongo-three-member-test-replica-set, javadoc-verification-gotcha                                                                                 | test harness, build                                                                                                                                  |
| Mongo < 4.4 namespace limit (120 bytes)                                                                                                                                             | mongo-namespace-limit-test-names                                                                                                                 | does not apply: MongoDB 4.4 or later                                                                                                                 |
| Eviction echoes race persistence tests                                                                                                                                              | eviction-echo-races-persistence-tests                                                                                                            | does not apply: no eviction distribution                                                                                                             |
| The own-echo re-add is load-bearing                                                                                                                                                 | own-echo-readd-is-load-bearing                                                                                                                   | does not apply: no contents synchronization                                                                                                          |
| Restore marking a value Caffeine is evicting                                                                                                                                        | restore-mark-race-loses-store-backed-keys                                                                                                        | does not apply: no restore                                                                                                                           |
| Silent entry loss (parked)                                                                                                                                                          | silent-entry-loss-open-lead                                                                                                                      | does not apply: any subset is valid (invariant 1)                                                                                                    |
| Store owns values, the mode owns residency; `pruningStatus()`                                                                                                                       | extended-persistence-no-eviction-mode                                                                                                            | does not apply: no statuses                                                                                                                          |
| `PartialCacheEntry` / `CacheEntry` projections                                                                                                                                      | cache-entry-projection-design                                                                                                                    | does not apply: the SPI has plain rows, no projections                                                                                               |
| A version mark that only grows says what resets it when the history changes (a gap)                                                                                                 | fault-catalogue                                                                                                                                  | design rule: "Fault catalogue" (Testing)                                                                                                             |
| An inference from an observation names the assumptions it needs, checked against the fault catalogue                                                                                | fault-catalogue                                                                                                                                  | design rule: "Fault catalogue" (Testing)                                                                                                             |

## History

Superseded designs, studies not built, and the build log, condensed where superseded. Kept because the current design
cites them and because they record what was tried and why it was left; the code cites some of them by title.

### `invalidateAll` and loads in flight (decided and built 2026-10-22; replaced 2026-10-24 by the cut-off, see "Design study")

**Condensed 2026-11-18.** The race: a load reads, calls the source, then writes conditionally; `invalidateAll` then
tombstoned only value rows, so a load that had read a tombstone, an expired row or no row still wrote a value from
before the `invalidateAll`, kept until the maximum age. Built then: the sweep gave *every* row a new version, a row
created on "missing" took the read's time as its version, and `INVALIDATED_ALL` carried the sweep's time T; instances
kept the highest T and treated value rows below it as missing (tombstoned in the background). Residuals: under `NONE`
other instances never learn T; an instance that missed the message may serve such a row. Rejected on the way: a marker
row checked by every conditional write (a cross-row check inside a write, hard on MongoDB and custom stores);
compensation relying on messages in commit order (not a contract custom stores can meet); comparing with records of
recent own load writes (not crash-safe); a generation per cache and per row; a placeholder tombstone written by every
cold load (exact, but a write per cold load). Seven mutants of the property test's freshness oracle were all killed.
Replaced by the cut-off ("`invalidateAll`: a cut-off time"), today by "`invalidateAll` by the store's
time, hidden on read".

### `invalidateAll`, logical: one counter and the cache's time T (designed 2026-10-24, not built; parked 2026-10-28 for `invalidateAll` by the store's time)

**Condensed 2026-11-18.** Designed to replace the sweep (a write and, on MongoDB, a change event per row; it also
relied on the store's wall clock never stepping back, which a failover or a clock step breaks). The idea:
1. **One counter of the store for versions and read times,** never going backwards, failovers included: (a) a write's
   version is above every version committed before it began and above the key's old one (`max(old + 1, counter)`);
   (b) a read's time is above every version committed before it began and at most the version of any write beginning
   after it. MongoDB: `$$CLUSTER_TIME` (measured, `MongoClusterTimeExperimentTest`, 4.4.0 and 9, 2,000 rounds with 9
   step-downs: never violated; logical, unlike `$$NOW`; a BSON timestamp, so no formula may add to it). PostgreSQL:
   a sequence per table (`CACHE 1`), whose record is in the WAL before the commit, so a promoted standby continues
   above it (one load racing an `invalidateAll` can survive a failover at worst).
2. **The cache's time T** in one control row: rows at or below T count as missing for every operation, filtered in the
   same query; `invalidateAll` writes only the control row; a conditional write takes its read's time, so a write based
   on a read before the `invalidateAll` lands invisible. No message, memory or clock in the core needed.

**Measured** (`PostgresLogicalInvalidateAllExperimentTest`, `MongoLogicalInvalidateAllExperimentTest`, Docker Desktop,
10,000 keys): common paths unchanged within the noise, except PostgreSQL's single-key read (+10–30 µs) and MongoDB's
`readVersions` (+50–100 µs); `invalidateAll` 70–380 times faster (PostgreSQL 43 ms → 0.65 ms at 10,000 rows, 438 ms →
1.2 ms at 100,000; MongoDB 77 ms and 10,001 events → 2.1 ms and 1 event). Found on the way, valid regardless: MongoDB's
first batch holds 101 documents, so 100 rows plus the control document cost another round trip (+300 µs): the adapter
sets `batchSize(ids + 1)`; and reading 100 values of 100 bytes takes 1–16 ms through Docker Desktop on macOS against
0.4 ms on the server (to check on Linux). Parked for the pragmatic store direction; the cut-off by the store's time
(today's design) took over its T and its visibility filter, not its counter.

### PostgreSQL: statements and propagation measured

**Condensed 2026-11-18** (the statements then wrote and notified in one statement, versions from the server's clock;
today's are in "The PostgreSQL adapter" and "PostgreSQL listening: pgjdbc's stream taken over"). **Statements**
(`PostgresStatementExperimentTest`, PostgreSQL 13 to 18), all checks passed on every version: versions strictly
increasing; no notification before the commit, one after it, none after a rollback; of 8 concurrent conditional writes
on one expected version (`ON CONFLICT ... DO UPDATE ... WHERE r.version = ?`) or 8 creations of a missing row
(`ON CONFLICT DO NOTHING`) exactly one wins, with one notification; invalidating 5 rows in one statement gives 5
notifications; two concurrent expiries expire and notify each row once (the second update re-checks the condition after
the first one's row lock); the read filters by maximum age and returns the age.

**Propagation** (`PostgresPopulationExperimentTest`, PostgreSQL 18, one hot key, 1 KB values): the notification costs
the writer nothing measurable (145–154 µs alone, 143–148 µs with `pg_notify`); below about 750 writes/s holders had
the value within 2–3 ms (p99 5–6 ms); above it propagation collapsed to hundreds of milliseconds (p99 up to 665 ms at
1,500/s). Cause, pgjdbc's (memory note `pgjdbc-single-session-notification-cliff`): `getNotifications` returns only
after a 1 ms gap in incoming notifications, so one session cannot hand out more than about 750/s. It matters more in
this model, as every instance listens to every write of the table: the limit is on the cluster-wide write rate per
table. Removed by taking over pgjdbc's stream ("PostgreSQL listening: pgjdbc's stream taken over").

### PostgreSQL listening: R2DBC

**Superseded 2026-10-26, condensed 2026-11-18:** R2DBC is ruled out; the listener takes over pgjdbc's stream instead,
just as fast (see "PostgreSQL listening: pgjdbc's stream taken over"). What was decided and measured on the way:
- **R2DBC as the whole store path, rejected** (`PostgresJdbcVersusR2dbcExperimentTest`, removed with the dependency;
  PostgreSQL 18, pgjdbc with HikariCP against r2dbc-postgresql 1.1.1 with r2dbc-pool 1.0.2, pools of 10, 8 concurrent):
  upserts with `pg_notify` 142–146 against 313–403 µs p50 (24,100–26,800 against 13,200–14,400/s), conditional
  writes 138–144 against 308–310 µs, a read of 100 rows 356–359 against 1,277–1,307 µs. R2DBC is about half as fast
  for writes and 3.6 times slower for batched reads; functionally it worked (arrays, `bytea`, SQLState `23505`, a
  `postAllocate` hook for the standby check).
- **Channel partitioning, rejected** (`PostgresChannelPartitioningExperimentTest`, 4 instances, a session per channel):
  it fixes the latency once every channel stays below about 750 notifications/s (1.5 ms p50 at 1,500/s with 2
  channels), but every `NOTIFY` wakes every listening backend: about 20 µs of PostgreSQL CPU per write and session, so
  32 sessions cost 0.7 s of CPU per 1,000 writes and the writers reached 3,200 of 6,000/s. A single hot key stays on
  one channel anyway.
- **R2DBC as the listener, measured** (`PostgresR2dbcListenerExperimentTest`, now `PostgresListenerExperimentTest`):
  0.3 ms p50 at every rate up to 6,000 writes/s, the hot key included, one session per instance, the CPU at the
  single-session level; against pgjdbc's 28 ms to 2 s p50 above the cliff. It cost Reactor and Netty (about 20
  artifacts) and connection settings of its own (a `DataSource` cannot be turned into an R2DBC factory: opaque, and
  dynamic credentials such as IAM tokens are computed inside it).
- **What holds for any listener:** every `NOTIFY` wakes every listening session, about 33 µs of PostgreSQL CPU per write
  and session (16 instances at 3,000 writes/s are about 1.6 cores), which listener sharing keeps to one session per
  JVM; transaction-mode poolers cannot carry `LISTEN`.

### Design study: portable store primitives (started 2026-10-24; build order: steps 0 to 5 built 2026-10-24)

**Aim:** a store needs only what many stores offer (plain JDBC/ANSI SQL, the common operations of key-value and
document stores). Distribution is an **optional** feature of an adapter, never a must: a native feed where the store
has one (MongoDB change streams, PostgreSQL `LISTEN/NOTIFY`), a generic polling feed otherwise, or none
(`DistributionMode.NONE`). Races are solved by versions and by the instances themselves; a rare edge case only has
to be recognised, and repairing it may cost something. Adapters with smarter means (PostgreSQL, MongoDB) implement
the same operations natively, so they lose nothing (see "Two levels"). Its parts still in force are under "Stores"
("What a store must deliver", "Deletes", "Clocks: what is left", "Distribution: optional", "Two levels"), under
"Distribution" ("The polling feed") and under "Expiry and `invalidateAll`"; the superseded ones follow here.

### The SPI as first built (2026-10-23)

**Superseded by the thin SPI (build step 2), condensed 2026-11-18.** The first SPI had a method per kind of write, the
version always assigned by the store (`old + 1`, a new row at the server's time) and returned: `read` (with the store's
time), `readVersions`, `put`, `putIfUnchanged` (taking the maximum age, so that a value row older than it, not yet
marked expired, counts as missing: otherwise a load would loop), `invalidate` (a tombstone for a missing row too, so the
version reaches loads in flight elsewhere), `invalidateIfUnchanged`, `invalidateAll` (every row a new version, one
`INVALIDATED_ALL` message, which a store could also announce per row), and the maintenance calls returning counts.
`ChangeListener` had `onChanges` and `onGap`. Its contract tests began as 30 tests in one class; splitting them into a
storage and a feed contract found MongoDB announcing a tombstone or expired row given a new version by `invalidateAll`
as `WRITTEN` (an update leaving the state as it was names no state in its change event): the change stream now flags,
before projecting the value out, whether an update wrote a value. 13 deliberate errors in the reference store were
caught by the contract, after one gap was closed (a young tombstone under "if no value").

### Clocks: what is left

**Superseded in part, moved here 2026-11-18:** versions come from the instances' clocks now, enforced by the
store ("Monotonic versions"); the cut-off's dependence on the store's clock is bounded by the clock allowance
("`invalidateAll` by the store's time, hidden on read").

- Instances use no clock for versions or cut-offs; only the store's clock, and only for write times and the start
  value of recreated keys.
- **A store clock going backwards** (failover to a member with a slower clock, a clock step) can: hide a put right
  after an `invalidateAll` (its write time at or before T; the writer recognises it when it knows T, otherwise a
  loading cache reloads it from the source, a cache without a loader loses that write); and start a recreated key
  below a holder's copy (served until the maximum age). Both need a regression within the skew window at that moment.
  An adapter with a monotonic counter uses it for the start value and the cut-off, and both residuals are gone.

### `invalidateAll`: a cut-off time, repaired by the loaders

**Superseded, condensed 2026-11-18.** The first cut-off: `invalidateAll` upserted a reserved control key whose write
time T hid every row written at or before it (`write_time > max(now - maximumAge, T)`), no row touched, maintenance
deleting hidden rows later; every read included the control key, so instances learned T without a message. A load
racing it was recognised by the loader (a re-read of the control key after its write, or a condition folded into an SQL
write) and undone by a conditional delete; residual: a loader dying in between. Replaced the same day by the cut-off
on every row (option A, below), and later by "`invalidateAll` by the store's time, hidden on read",
which keeps the control row and the hiding.

### The current contract, point by point

**Condensed 2026-11-18.** The study's comparison of the store contract then (versions `max(old + 1, server time)`,
`ifMissing(entry, readTime)` and the sweep) with the study's (a per-key counter starting at the store's time, read
times no longer compared with versions, deleting rows hidden by the cut-off added to maintenance, the polling feed
beside native feeds); points 3, 4, 6, 8 and 9 unchanged. Today's contract: "The thin SPI, versions in the
core" and "What a store must deliver".

### The decision's cut-off on every row (2026-10-24, option A)

**Superseded, condensed 2026-11-18** (the basis, the stamp and `checksBasis` are gone since steps 2 and 3 of the build
plan). Every row carried `basis`, the cut-off its write was decided under, and a row was visible iff
`stamp > cutoff and basis >= cutoff`: a value decided before an `invalidateAll` was hidden whenever written, which
removed the check after every conditional write, its undo and a second control write (that one also made the operation
non-linearizable). Step 2 (built 2026-10-25): `Store.checksBasis()`, the store refusing a conditional write whose basis
is below the cut-off in the same statement (PostgreSQL, JDBC, in memory; MongoDB cannot condition an update on another
document), so a compute on a trusted held value was one store operation.

Still valid, found on the way and kept in the code:
- **The epoch before the read** for every value held from a decision (loads, updates, bulk loads, refreshes), so a value
  racing this instance's own `invalidateAll` is held untrusted and checked on its next read.
- **Lincheck on one key with `invalidateAll`** found a read that saw the store ahead of L1 leaving L1 behind (a later
  read of the same thread answered older). Fixed: an update writing nothing (a compute returning the current value,
  `putIfAbsent` on a present key, `remove(k, v)` not matching) brings L1 up to what it read; `readThrough` finding no
  value at a row's version drops anything older from L1, and what L1 holds at that very version too; `dropOlder` drops
  a load in flight, as Caffeine's `remove` discards it (its waiters get its value, its owner holds it only if the key is
  still there).
- **A hot path deciding on a held value failed twice** before the store checked the basis: a decision writing nothing
  answered from L1 against a newer write elsewhere whose message had not arrived (`InternalMapTest`); and a write
  decided on a held value after a remote `invalidateAll` had returned but before its message arrived was hidden by its
  old basis, a lost `asMap().put` (the property test's presence oracle). See "Atomic `asMap()` methods stay atomic
  across instances" for today's rule (no hot path).
- **How others do it** (sources read 2026-10-25): every near cache decides on its local value on the hot path.
  Hazelcast's near-cached `compute` writes `replace(key, old, new)` on the owner, which fails after a `clear()` because
  that deletes, and answers a decision writing nothing unvalidated from the near cache; Redisson's
  `RLocalCachedMap.compute` takes the key's lock and writes unconditionally (a value derived before a `DEL` survives);
  generation namespaces (memcached style) lose a write decided under an old generation. A write committing at once with
  an `invalidateAll` may land and be hidden: the two overlap, so either order is linearizable.

### Robustness fixes before the performance part (2026-10-25)

**Condensed 2026-11-18.** Still in place: **PostgreSQL's sequence per table** (`<table>_stamps` then; a sequence never
goes back, not after a failover either, so a row created again starts above every earlier version of its key; today
the floor of the versions PostgreSQL assigns, see "Versions applied as well as each store can");
**JDBC hands a connection back as it came** (a write switched auto-commit off and left it so, and a data source not
resetting connections then gave the next caller one in an open transaction, reading an old snapshot: restored after
every write, and a read on a connection without auto-commit ends its transaction). Gone with the basis: MongoDB
documents without one counted as decided on nothing read in maintenance too. The full matrix of 2026-10-25 (six
parallel groups, 31 minutes instead of about three hours, 19,804 tests) found only test timing under load and MongoDB
4.4.0's three-node replica set electing no primary within 60 s, older than this work.

### Performance step 1: MongoDB's batches concurrently (2026-10-25)

**Superseded by step 5 (one unordered bulk write per batch), condensed 2026-11-18.** A MongoDB batch was a round trip
per key, one after another; up to 16 calls in flight cut a put of 100 keys from 45.5 to 13.6 ms on the store alone
(45.9 to 28.0 ms through the core with change streams open; 64 in flight was slower again, 36.5 ms, as each write waits
for the journal under `majority`).

### Design study: one number per write, the stamp as the version (recorded 2026-10-26, not built)

**Not built, condensed 2026-11-18** (versions became monotonic and proposed by the core instead: "Monotonic versions").
The idea, as etcd's `revision` or a log sequence number: one number from the store per write as the per-key version, the
order in L1, the cut-off and the feed's position, with writes returning it. Checked on PostgreSQL 17: a waiting `UPDATE`
draws from the sequence again once it has the row lock, so per key the number follows commit order. Ways a writer learns
its write's place in the order: the store returns it (etcd, Spanner, Kafka, TAO); it arrives with the echo (Hazelcast:
an op id in every message, unknown in `NONE` mode); the writer keeps nothing (Redis client-side caching: fewer hits);
the writer decides the order (Cassandra, Lamport and hybrid logical clocks: the path taken later). Costs found:
PostgreSQL's sequence must keep `CACHE 1`; MongoDB's bulk writes return no numbers (a write marker and a read back, two
round trips); a global counter is a point of coordination that grows with scale-out (free on one primary, cheap with
MongoDB's cluster time, expensive on distributed SQL, a 1,000-writes/s hotspot as a DynamoDB counter row). Not adopted:
a version from 1 plus a server timestamp (a clock behind after a failover hides writes after an `invalidateAll`; `now()`
is the transaction's start in PostgreSQL); starting at the last version seen plus one (needs the version after the
tombstone's purge).

**The fallback for stores without a global counter** (decided 2026-10-26, not built; for DynamoDB, Cassandra,
distributed SQL): per key a counter and a random 64-bit incarnation (a different incarnation means the order is
unknown, and L1 acts conservatively); `invalidateAll` by server time plus ε, waiting 2ε before it returns (as Spanner's
commit wait), with the skew measured by the heartbeat (a warning above ε/2, `invalidateAll` refused above ε). Writes
unchanged; `invalidateAll` O(1) but taking 2ε. Not adopted for these stores: a sweep, a generation checked on every
write, a generation in the key alone, one acknowledged by every instance (needs membership with leases).

**Drawbacks per store** (as known on 2026-10-26; "to check" not verified), for "capabilities for further stores":
- **PostgreSQL:** `NOTIFY` payloads capped at 8,000 bytes; a connection per instance stays open for `LISTEN`.
- **MongoDB:** bulk writes return no versions; a write cannot read a second document (so no cut-off check in a filter).
- **MariaDB:** no `RETURNING` on `UPDATE`; no native feed (the binlog through a replication client, or polling);
  sequences not globally ordered under Galera.
- **MySQL:** no sequences (a ticket table on `AUTO_INCREMENT`); no native feed.
- **SQL Server:** `rowversion` as a global counter; the feed is Change Tracking or CDC, seconds behind.
- **Oracle:** a sequence keeps its order under RAC only with `ORDER`; the feed depends on edition and licence (to
  check).
- **CockroachDB:** `cluster_logical_timestamp()` pins the transaction (more restarts, `SERIALIZABLE` only); a sequence
  is a hotspot of one range; changefeeds need `kv.rangefeed.enabled`. See "CockroachDB adapter".
- **DynamoDB:** the fallback; no server time in writes; `BatchWriteItem` cannot increment; Streams keep 24 hours.
- **Cassandra:** the fallback; increments only through lightweight transactions (Paxos); no usable feed; `TRUNCATE`
  removes without tombstones.
- **Redis:** a script does counter, row and message atomically; in a cluster one slot per cache; asynchronous
  replication can set the counter back on a failover (a new `run_id` or primary must count as a gap); keyspace
  notifications carry no version, so the script appends to a stream (built so: "Redis adapters"). Of the Redis-like
  stores, AWS MemoryDB fits best (a durable log before the acknowledgement); stores with several writable primaries
  (KeyDB active replication, Redis Enterprise Active-Active) can hand out a counter value twice.

### Versions known to the writer instead of reported by the store: not adopted (decided 2026-10-26)

**Not adopted then, condensed 2026-11-18** (taken up in another form two days later: "Monotonic
versions", versions proposed by the core). The question: must a store report the version it wrote, or may the writer
work it out (`expected + 1` for a conditional write, an incarnation from the writer's hybrid logical clock for a fresh
row)? Pros: MongoDB batches in one bulk write (a conflict as a duplicate-key error at its index); stores without
`RETURNING`; a smaller SPI. Against it then: correctness would depend on clocks for the first time (no jump larger than
the grace); the change would land in the Lincheck-verified write registry; unconditional writes held with an unknown
version; a new version format; PostgreSQL gains nothing. What holds either way: "highest version wins" orders by
arrival, not decision, so the conditions stay (a load must lose against a removal after its read; `compute` needs a
compare-and-set); a timestamp never orders, as a clock can go back after a failover; a fresh row must start above every
version its key had. Decided then: the store reports the version; MongoDB's batches by a bulk write plus a read back of
an op id inside the adapter (later built differently, step 5).

### Design study: L1 by invalidation and reservation instead of version order (recorded 2026-10-26; only its reservation registry built, build plan step 4)

**Only the reservation registry built (step 4), condensed 2026-11-18.** The goal was a simpler L1, following others in
production:

| System                              | L1 kept current by                          | Loads racing writes                                                       | Lost messages                                       |
|-------------------------------------|---------------------------------------------|---------------------------------------------------------------------------|-----------------------------------------------------|
| Redis client-side caching           | invalidations from the server, no versions  | a "load in progress" placeholder; an invalidation removes it              | clear L1 on reconnect                               |
| Hazelcast Near Cache                | invalidations with a sequence per partition | a reservation with an id; installed only if still one's own               | gaps in the sequence detected; a repair task clears |
| Facebook memcache                   | deletes                                     | a lease per miss; a set counts only with a valid lease; a delete revokes  | (no L1)                                             |
| Redisson local cached map, JetCache | pub/sub invalidation or update, no versions | none (accepted)                                                           | clear, or replay a log of 10 minutes                |

None of them orders versions inside L1: they protect a load by a reservation and treat a gap by clearing. The study's
mechanism: a held value's version as a token compared for equality only; every operation that installs reserves the
key first, and a message, a local removal, the epoch or a second reservation of the same key poisons the reservation;
an operation installs only if unpoisoned. Safe because every message arrives after its commit and the reservation is in
place before the read or write is sent; two operations on one key in one instance poison each other (otherwise the one
whose write committed first could install last). Its cost: extra misses under contention (a late older message removes
a newer value; two operations on one key install nothing). Kept: the one reservation registry (in place of
`minimumVersions` and `writing` with `writeMinimums`), raising a minimum version instead of a poison flag, since the
versions stayed ordered (`InternalCore#reservations`).

### Further alternatives (recorded 2026-10-26, not built)

**Not built, condensed 2026-11-18.**
- **Revalidation by version** (as HTTP's ETag): a value older than T checked in the background by a read of versions
  only, bounding staleness even after a message lost without notice; it works without a feed. After a failover that
  lost a write an equal version can hold another value, so it would need the value or a fingerprint too. Replaced as
  the safety net by the polling feed and the heartbeat.
- **Writes never install in L1** (cache-aside, delete on write): simplest, but a read after every write goes to the
  store; an option for read-heavy workloads.
- **Leases in the store** (Facebook memcache): one load per key across instances; a write on every miss and lease logic
  in every adapter. Only if stampedes across instances are measured ("Open work", stampede protection).
- **Not a fit:** one ordered log as the only truth (PostgreSQL logical replication: heavy to run, one's own writes wait
  for the log); ownership per key (Hazelcast, Infinispan: needs cluster membership beside the store, which is meant to
  be the only coordinator); order by timestamp (correctness would depend on clocks).

### Target design: reservations in L1, versions read but never returned by writes (recorded 2026-10-26; only its reservation registry built, build plan step 4)

**Only its reservation registry built, condensed 2026-11-18.** After the complexity budget the same day, only the one
reservation registry and versions read from the store were kept; writes kept returning their version. The target had
four parts: reservations in L1, versions from reads and feeds, op ids to recognise one's own unconditional writes and
resolve unknown outcomes, and writes returning only applied or conflict. Why not op ids alone: without order a reload
under a reservation is cancelled by every message during it, so a key written by others faster than one round trip
would never be cached; parking a result until its echo needs commit order, which the polling feed's re-scan breaks.
Settled then and still true:
- **One registry, a reservation per key** (operations in flight and the highest version announced meanwhile), replacing
  `minimumVersions` for loads and `writing` with `writeMinimums` for writes; a load's future is compare-and-removed if
  older than the reservation's highest version, a write installs under the registry's lock only if not older; a gap or
  `invalidateAll` is the epoch. With versions read from the store this was today's core simplified, not a rebuild.
- **The polling feed scans by a store-assigned position, not by store time** (a clock stepping back further than the
  overlap would lose changes silently); the overlap measured on the scanner's own monotonic clock (`System.nanoTime`),
  and a write slower than the overlap, or with an unknown outcome, touched again by its writer (`InternalPollingStore`).
  The index `(discriminator, stamp)` cost about 1 µs per single-row update inside PostgreSQL 17 (200,000 rows).
- **Store first, then L1** costs one miss per write elsewhere in `INVALIDATE` mode and one reload per holder in `UPDATE`
  mode in every design; avoiding it would need values in messages, not adopted.
- **A scan is a bonus, not needed for correctness, beside a native feed:** correctness needs every lost message noticed,
  not replayed, and the native feeds report their losses (a broken `LISTEN` connection, a resume point gone from the
  oplog, a full `NOTIFY` queue failing the writer's transaction, a silent feed caught by the heartbeat); every reported
  loss moves the epoch on. See "Open work" for a scan next to a feed.
Left out on purpose then: op ids, writes without versions, 128-bit op ids replacing versions in rows (16 bytes per row
and message, a rebuild of contract, adapters and tests), for later only if MongoDB's bulk writes were measured worth it.

### Costs of the cut-off, and optimisation candidates (recorded 2026-10-24, after step 2)

**Superseded 2026-10-25, condensed 2026-11-18:** the cut-off as built then cost a read of no keys after every
conditional write, a read before a compute on a held key and before a refresh, two control writes, messages and L1
clears per `invalidateAll` (the commit window), and the cut-off with every read. Option A removed most of it, and the
store-time cut-off the rest. Of its candidates, the one still open in spirit: a conflict reporting what a load needs, so
that a load starting over saves its read; and folding a check into PostgreSQL's conditional write. The performance part
started from a new baseline ("Performance: the baseline").

### What the property test needs (worked through 2026-10-24)

**Built since, condensed 2026-11-18** (see "The property test" and "In-memory store profiles"). The list, as worked out
then: a presence oracle (a key last set by a confirmed write, not invalidated since, must be in the store with exactly
that value), besides freshness, which allows "no value"; a commit-delay fault in the in-memory store, so that the window
between a write taking its time and becoming visible opens; deterministic tests for conditional writes racing an
`invalidateAll` (a pause between read and write), since the property test's compute methods hold their key's lock;
size pruning and the deletion of hidden rows exercised with a small maximum size and fast maintenance; the polling feed
as a backend, with the commit delay above and below the overlap and collapsed messages; clock regressions tested on
their own, not in the property test; and a mutation check of each mechanism.

### Open in the study

Nothing: the study was decided and built (build plan, steps 1 to 6).

### Build plan (recorded 2026-10-26; steps 1 to 6 built 2026-10-28 to 2026-10-31; what follows: "Open work")

The decisions of 2026-10-26, in the order to build them. Every step stays green under the existing tests: the
contract, the property test, Lincheck on one and on two instances, the minimal runs per change, and the full matrix
at the end.

1. **The PostgreSQL listener without R2DBC.** Built 2026-10-28. Deviation: an optional listener `DataSource`
   (`withListenerDataSource`) stays, for a `DataSource` behind a transaction-mode pooler; by default listening goes
   through the one `DataSource`. The README items are in the adapter's Javadoc (there was no README yet). See
   "PostgreSQL listening: pgjdbc's stream taken over" and its decision.
   - `PostgresListener` reads pgjdbc's stream: reflection on `QueryExecutorBase.pgStream`, reached through
     `unwrap(BaseConnection.class).getQueryExecutor()`, and checked at startup.
   - It parses `A` and skips other messages; `E` ends it with a loss.
   - Its connection comes from the `DataSource` and is aborted at the end.
   - The prototype is in `PostgresR2dbcListenerExperimentTest` (the `TAKEOVER` variant).
   - `PostgresAdapter`: `withListener(ConnectionFactory)` and the URL convenience go.
   - The pom drops `r2dbc-postgresql`, `r2dbc-pool`, and the managed Reactor, Netty and SCRAM versions.
   - Tests: the PostgreSQL tests that build an R2DBC factory are `PostgresConnectionTest`, `PostgresFailoverTest`,
     `PostgresPoolerTest`, `PostgresPropertyTest`, `PostgresRestartTest` and `PostgresTestDatabase`. Also
     `simplelogger.properties`.
   - The R2DBC experiments are removed; their results stay recorded here.
   - The README documents one held pool connection per instance, and that transaction poolers cannot carry `LISTEN`.
2. **The thin SPI, with versions in the core.** See "The thin SPI, versions in the core", with the
   decisions at its start. Built 2026-10-28, with these decisions:
   - The cut-off, the stamp, the basis and the control row stay until step 3, which replaces them with the sweep;
     only the store's versions go now.
   - One write method, `write(Collection<Write>)`: a value or a tombstone per key, at the core's version, conditioned
     on a version, on the key missing, or on nothing; it returns only the hashes that conflicted. It replaces `put`,
     `putIfUnchanged`, `invalidate` and `invalidateIfUnchanged` (and `Entry`, `ExpectedEntry`, `Expected`,
     `WriteResult`). `expire` takes the version its rows get.
   - Superseded 2026-10-28 by "Monotonic versions" (the incarnations do not hold under contention,
     measured in step 6).
   - Versions are packed into the one `long` (`InternalVersion`): 39 random bits of incarnation, 24 bits of counter.
     Schemas, messages and the polling feed are unchanged. Incarnation 0 is below every other (a value from the
     source alone); a new incarnation once the counter is exhausted.
   - Compared with others (checked 2026-10-28 in their sources): the epoch plus a counter within it is an
     established pattern. What differs is who issues the epoch, and so whether epochs are ordered:

     |                      | Epoch                                                  | Order across epochs                                                               | Issued by                        |
     |----------------------|--------------------------------------------------------|-----------------------------------------------------------------------------------|----------------------------------|
     | Hazelcast near cache | partition UUID, plus a sequence per partition          | none: a new UUID resets the tracking, the data is distrusted (`RepairingHandler`) | the cluster                      |
     | Infinispan           | topology id, plus a counter (`SimpleClusteredVersion`) | yes: compared topology first, then counter                                        | the cluster                      |
     | Raft                 | term, plus an index                                    | yes: terms increase                                                               | an election                      |
     | this library         | random incarnation, plus a counter                     | none: L1 drops what it cannot order                                               | the writer, without coordination |

     Increasing epochs need a coordinator or the store to issue them; that is what store-assigned, returned versions
     (memcached's and Couchbase's CAS, DynamoDB's ETags, the earlier design here) buy back: every version ordered, no
     drop for an unknown order. Without them this is about the best available, and close to Hazelcast's. How often
     the drops across incarnations happen is for the benchmark (step 6).
   - A read returns a value row older than the maximum age as `EXPIRED` at its version, instead of omitting it, so
     that a write can be conditioned on it without a conflict reporting the row.
   - A conflict reports no row: a load starts over with a read, a refresh reads the row to answer the newer value.
   - A `put` on a held key writes conditionally on the held version, continuing its incarnation; on a conflict it
     reads the rows' versions and writes on them again, at a new incarnation only after the third conflict. So
     nearly every write continues the key's one incarnation, and L1 can order it.
   - L1 across incarnations: a value not known to be at least as new is dropped (a message, a refused commit, two
     held values meeting). A commit refused or dropped for an unknown order also drops a load in flight and blocks
     every write still in flight on the key until they have all ended (the minimum becomes "anything").
   - The heartbeat beats at versions of an incarnation of its own and counts only its own beats as arrived.
   - Required: `read`, `write` with a condition, returning applied or conflict; `delete`; `keys` in batches.
   - Versions are (incarnation, counter), computed by the core.
   - The stamp, the cut-off, the basis and start values from the store go.
3. **`invalidateAll` by the store's time, hidden on read** (decided 2026-10-28, replacing the sweep). See "Target
   design: `invalidateAll` by the store's time, hidden on read". Built 2026-10-28, with these decisions:
   - The control row is a value row under `Store.CONTROL_HASH` (`#invalidated`), written by the core through `write`
     and added to every read; its write is announced as an ordinary `WRITTEN`, which the core takes as
     `invalidateAll` (`Change.Kind.INVALIDATED_ALL` is gone). Reserved rows (`#` hashes) are never expired or pruned.
   - `read` returns the rows only (`ReadResult` is gone); `VersionsResult` carries versions and ages; `Row` and
     `Write` have no stamp and no basis. PostgreSQL and MongoDB refuse tables of the previous layout (schema
     marker 2) unless reset; the JDBC adapter refuses a table with a `stamp` column.
   - `Store#clockAllowance()` (10 ms by default, zero for the in-memory store): what `invalidateAll` waits before it
     returns, so that no `put` pays for a wall clock's skew or millisecond resolution.
   - The atomic map operations of one instance are atomic per key against its own `invalidateAll`, as in Caffeine:
     they hold the shared side of `InternalClearLock` from decision to commit, `invalidateAll` the exclusive side
     while it writes the control row and clears L1. Monitor-based, not `ReentrantReadWriteLock`: Lincheck 3.7's model
     checker reports correct uses of the latter as hung once more locking happens inside (reproduced with a probe),
     and models monitors correctly. `invalidateAll` from inside an atomic operation is refused with a clear error.
     Puts, reads and loads take no lock; loads keep the accepted race, as in Caffeine.
   - The hot path (deciding on a trusted held value) applies on every store now.
   - Tests: the race tests that closed the accepted race are disabled with a reason (the acceptance tests of its
     repair); the two-instance Lincheck model no longer has `invalidateAll` (an instance not having heard of one is
     the accepted race); the property test's freshness oracle allows a token the source held when an
     `invalidateAll` began, and a held copy of one after size pruning.
   - The control row becomes a reserved key the core writes through `write` and adds to every read; a row at least as
     old as it counts as missing (ages, not stamps).
   - `invalidateAll` waits the maximum skew of a wall clock before returning (not with MongoDB's cluster time).
   - Maintenance deletes hidden rows in paced batches.
   - The stamp, its sequence, the basis, `checksBasis`, `Row#visible`, the cut-off fields and `Store#invalidateAll`
     go.
   - A racing load is accepted as the industry does (its repair is under "Later"); the Lincheck models and the
     property test's oracle change to Caffeine's semantics: atomic per key, loads in flight during `invalidateAll`
     allowed to survive.
4. **One reservation registry,** in place of `minimumVersions` and `writing` with `writeMinimums`. See "Design study:
   L1 by invalidation and reservation", with the order rules of "Target design: reservations in L1, versions read but
   never returned by writes". Built 2026-10-28:
   - One map per hash of (holders, minimum): the operations in flight that will put into L1, and the least version L1
     must hold when they do ("anything" where the order is not known). Messages and removals raise the minimum; an
     install checks it under the key's entry; every release drops what is held below it.
   - Every operation that installs reserves: loads (single, bulk, and Caffeine's own refresh load), `putAsync`,
     writes, reads of the store and refreshes. A load reserves right after its future entered L1; a message finding a
     future in flight without a reservation (that window) drops it: its waiters still get its value, its owner does
     not hold it, at most one miss.
   - Gone: `checkMinimumVersion` and its callback per message on a load in flight; negative caching asks the
     reservation's minimum instead of `minimumVersions`.
   - Order stays by version within an incarnation (the design study's equality-only rule is not adopted): a late
     message of an older version still leaves a newer held value in place.
5. **MongoDB's bulk writes in one round trip:** a filter on the version, an upsert, a duplicate key meaning conflict.
   The hot path becomes one operation on every store.
   Built 2026-10-28:
   - One unordered `bulkWrite` per batch of single-document upserts, in place of one `updateOne` per key (up to 16
     concurrently, on a thread pool of their own, now gone). MongoDB's classic bulk write reports per write only its
     errors and its upserts (by index), not whether an update matched, so every write is an upsert whose filter
     carries its condition: unconditional on the id; "missing" on the id and a missing version; a version on the id
     and that version. A document with another version, or any for "missing", fails the insert on the duplicate key:
     the conflict, by index.
   - A write on a version whose document is gone (deleted by maintenance since it was read) inserts, reported as an
     upsert: a conflict too. Its pipeline, finding no write time (only the filter's fields), writes a tombstone at the
     write's version instead of the value, and the change stream announces it. The store contract allows exactly this
     (`Store#write`): it reads as missing, holders only drop a key whose row is gone, maintenance prunes it.
   - Rejected: updates without upsert and a read when fewer matched than sent: a write applied and at once
     overwritten by another instance would look like a conflict, and a `compute` would run twice.
6. **The benchmark:** `EndToEndBenchmark` with a hot key and a contention scenario, before and after. Run 2026-10-28,
   with a contention section added (one hot key, ten hot keys, `compute` on one key; throughput, store reads per get,
   conflicts, new incarnations per 1,000 writes). Result: versions of incarnations do not hold under contention; see
   "Monotonic versions". The interim fixes measured there (the version hint, draining by tickets,
   unconditional puts on keys not held) are not kept.
6a. **Monotonic versions** (decided 2026-10-28): see "Monotonic versions, proposed by the core,
   enforced by the store". Built first on the core and the in-memory store, measured with the benchmark's contention
   section; ported to PostgreSQL, MongoDB and JDBC only if the hot-key numbers return to the level before step 2.
   **Built 2026-10-28**, on all stores; measured in "Built and measured" under the target design. Found with it, older
   than it (step 4): a deadlock between L1 and the reservation registry. Caffeine calls the loader of a refresh of a
   key not held under its lock of the key, and the loader reserved and released there, while install, release and
   messages take the registry's lock before L1's (both ConcurrentHashMap bins, so even two keys could meet). Both now
   run on the store executor; the store executor must run tasks on other threads (stated in its Javadoc). The property
   tests had hung about once in two to five runs; 25 runs in a row after the fix without one.
6b. **Versions applied as well as each store can** (decided 2026-10-29): see "Versions applied as well
   as each store can". In this order:
   1. the SPI's result per write (applied version or refused) and the core taking the reported version, all stores
      conditional, nothing measured to change;
   2. the in-memory store profiles (see "In-memory store profiles"): `StoreProfile`, the missing dimensions, a named
      profile per real store and hostile ones; contract tests across every profile, Lincheck and property tests across
      the real-store and hostile profiles; fixing what they find. **(1) built 2026-10-29**: `WriteResult` (refused, and
      the versions a store assigned), the core taking the reported version (advance, conditional writes, bulk loads,
      refresh), every store still conditional; verified on the full in-memory suite with model checking and on
      PostgreSQL and MongoDB. **First dimension of (2) built 2026-10-29**: versioning (conditional, assigning in a
      domain of its own, assigning in the core's, mixed per call), the profiles `jdbc`, `postgresql`, `mongodb`,
      `redis`, the whole in-memory suite runnable under one (`-Dinmemory.profile=…`), the contract tests asking the
      fixture whether it assigns. Found and fixed with it: the heartbeat compared the version it proposed with the one
      announced, never equal where the store assigns its own (now the version the beat was applied at); `UNCONFIRMED`
      was 1, the first version of a store numbering its own, so a value loaded while the store was down was confirmed
      by the first row written (now 0: below every version a store issues, equal to none; a refresh of such a value
      is conditioned on no row). The other dimensions follow. **Cleanup checked 2026-10-29**: every helper structure
      that could grow (the reservation registry, the claims of adapters, PostgreSQL's listening sessions, MongoDB's
      watchers, the loads per thread, the remembered absences, the delivery queue) is bounded or emptied on every
      path. Fixed: a store executor refusing a task left a reservation behind (the release now runs on a thread of
      its own then, never the caller's), a future put reserved its key while pending, for ever if never completed
      (now only for its store work), and Caffeine's stats counter of a failed build stayed on its thread. Tested as
      invariants: the registry is empty after every Lincheck invocation (`@Validate`) and every property phase, no
      session or watcher is left after every adapter test, and an adapter is released on close and on a failed build;
      the one bound by design is a user's loader future that never completes, whose key stays reserved while
      Caffeine holds that future; **A stale read found and fixed 2026-10-29**: `invalidate` (and
      `invalidateAll(keys)`) removed whatever L1 held at its end, a value written after its tombstone too; a slower
      put written between the tombstone and that value then installed its older value in the gap, served stale on
      this instance (without distribution no echo corrects it). Hidden among the Lincheck failures counted as the
      uncached load (about one stress run in five) until that one was left out; caught by a trace of every install
      and removal in L1. Now only what is older than the tombstone goes; with the outcome unknown, everything goes and
      nothing in flight installs (`dropOlder` at `ANYTHING`), also for `update` and `putAll`;
      **The other dimensions of (2) built 2026-10-29** (0 to 7, `StoreProfile` and `InMemoryDatabase`): the change
      source (a polled profile hands out stores with a scan only, the core polls them, and the database counts as
      idle once every polled store began two scans after the last commit; `jdbc` is polled now), the store clock
      (monotonic, microseconds or milliseconds with repeats, a declared step back, the fault `stepClockBack`), reads
      row by row with a hook between rows (`mongodb`), batches applied in part (`failNextWritesPartly`), a failover
      undoing the last window's writes with a gap (`failover`), the tombstone on a purged row (`mongodb`), silent
      eviction (`evict`) and messages lost silently (`setDropProbability`); named hostile profiles `redis-hostile`
      and `postgresql-stepping`. `InternalStoreProfileTest` pins each behaviour; the property test adds the faults
      its oracles hold under (clock steps within the allowance, pauses between rows, partial batches). Found with
      it: the allowance below a millisecond was not waited, three stores raised negative ages to zero (a put hidden
      and replaced by a load), the direction of the polling edge (a step forward, not back), no age bound on L1
      copies under a lossy feed, and a write after an eviction below a held version (open; see the dimensions).
      And, by running the whole suite polled (the parity tests failed): a poll reports every change within its
      overlap of 2 s again, the control row's too, and the core applied every message of the control row as a new
      `invalidateAll`, so a polled instance cleared its L1 on every poll for 2 s after any `invalidateAll`, dropping
      what it put meanwhile. Now each control row's version is applied once (the latest remembered, its own write
      included), which also settles the double clear by its own echo (Later). Tests of the feed's own faults or of
      its messages counted one by one run only under a profile with a feed (`CacheBackend#requireFeed`).
      Not built yet: create-then-update, a refusal reporting the row, a store without a clock, feed retention, the
      bus, and the real stores' contract tests checking their profile;
   3. the bound on clocks far ahead and the end of the range as an error, in the core, tested on the controllable
      clock (its hole exists today). **Built 2026-10-29**, with two thresholds instead of one (a single bound would
      have left a key written by a clock beyond it unwritable: the retry after a refusal, still below the row,
      refused until its attempts ran out): a version seen more than a minute ahead is counted
      (`DistributedStats#clockAheadCount`) and logged at most once a minute; up to a day ahead the clock follows it,
      beyond it does not, and a write decided on such a row (`next`, also the retry after a refusal) goes just above
      it, the clock left where it is; the end of the range throws instead of repeating a version. The skew meant is
      between the writers' clocks, the instances' and a store server's where it assigns in the core's domain; a store
      numbering its own versions takes no clock into its rows;
   4. PostgreSQL assigning, single and bulk, its own sequence as the floor and the proposal ignored (as before step 2),
      checked against its profile, measured with the contention section. **Built 2026-10-31**: a sequence per table
      (`<table>_versions`, in the DDL, owned by the `version` column, so dropped with the table; its absence refuses
      the start with the DDL); every write, conditional ones and the expiry included, applies at
      `GREATEST(r.version + 1, nextval())` (a new row at `nextval()`), returned with `RETURNING` into `WriteResult`;
      the proposal is no longer bound, the version given to `expire` ignored. As every write draws the sequence, it
      stays above every version of the table, so the `GREATEST` is the sequence itself except over a row above it
      (by hand, a sequence set back). Schema marker 3: a table of marker 2 holds the core's versions, far above a new
      sequence, so a row created anew there would start below what instances hold; it is refused (`withSchemaReset`
      drops it) instead of migrated, as with marker 1 to 2. A failover to an asynchronous standby may promote a
      sequence below the version of a lost write; the gap of the failover revalidates what is held
      (`a_confirmed_write_the_failover_loses_is_held_by_no_cache` green). Contract fixture: assigns, own versions.
      Verified on PostgreSQL 18 (single server, small notify queue, transaction pooler, both standbys).
      Measured (2026-10-31, local container, 2 instances x 4 threads, 5 s; the commit before, c561c9b, measured
      right before on the same machine, slower today than in the tables above):

      | Scenario                                       | Proposed (c561c9b) | Assigned    |
      |------------------------------------------------|--------------------|-------------|
      | 1 hot key, 80/20: ops/s                        | 12,737             | 23,569      |
      | the same: store reads per get, refusals in 5 s | 0.31, 15,550       | 0.00, 0     |
      | 1 hot key, 50/50: ops/s, store reads per get   | 4,625, 1.27        | 9,923, 0.00 |
      | 10 hot keys, 80/20: ops/s                      | 22,097             | 25,781      |
      | compute (increment) only: ops/s                | 1,118              | 1,266       |
      | throughput, 8 threads, 80/20 (1,000 keys)      | 27,073             | 25,735      |
      | put, p50 µs                                    | 313                | 319         |

      A racing put no longer reads and writes again: the single hot key nearly doubles, as before step 2 (29,043
      against 14,297 then); the uncontended rows are unchanged within the noise (`nextval` per write costs nothing
      measurable);
   5. MongoDB assigning for single writes, the server's milliseconds in the core's format as the floor and the bounded
      proposal in the maximum, checked against its profile, measured. **Built 2026-10-31**: a write of one key is a
      `findOneAndUpdate` (a pipeline, returning the document after) at `max(stored + 1, floor, min(proposed, floor +
      1 min))`, the floor `($$NOW - 2020) × 2^20`, the core's format with counter and node bits zero; the bound is the
      core's `WARN_AHEAD_MILLIS`, so an instance's clock more than a minute ahead no longer carries a key's versions
      with it (where a batch, still conditional at the proposal, does not write it). Its condition is its filter: an
      advance filters on the id alone and always applies (a concurrent upsert of a new id the server retries); on
      "missing" a duplicate key is the conflict; on a version there is no upsert, so a document pruned since its read
      is left absent instead of written as a tombstone (only the bulk write needs that, to report the conflict per
      write). The in-memory `mongodb` profile follows: its tombstone on a purged row only in a batch, and the
      assigning profiles (`mongodb`, `redis`) bound the proposal the same way. Contract fixture: assigns for one write.
      Verified: MongoDB 9 (every topology, sharded included, 339 tests) and 4.4.0 (single node and sharded, 243),
      the in-memory suite under `mongodb` and `redis` (the two clock-ahead tests of `InternalStatsTest` now write
      their row ahead in a batch, which a store assigning single writes keeps at the proposal; a new test checks the
      bound of an assigning store). Measured (2026-10-31, local containers, 2 instances x 4 threads, 5 s; c561c9b,
      unchanged for MongoDB, in three runs, the change in two):

      | Scenario                                       | Proposed (c561c9b) | Single writes assigned |
      |------------------------------------------------|--------------------|------------------------|
      | 1 hot key, 80/20: ops/s                        | 14,505–14,954      | 21,398–22,012          |
      | the same: store reads per get, refusals in 5 s | 0.17, 9,592        | 0.01, 0                |
      | 1 hot key, 50/50: ops/s                        | 4,257–6,136        | 8,647–8,878            |
      | 10 hot keys, 80/20: ops/s                      | 19,370–20,383      | 20,086–21,269          |
      | compute (increment) only: ops/s                | 571–680            | 437–692                |
      | throughput, 8 threads, 80/20 (1,000 keys)      | 19,852–21,430      | 18,644–21,157          |

      Compute looked a fifth slower at first; it was the order of the runs (the second of a pair ran faster, either
      way round: 571 before against 692 after, reversed). Assigning only single advances, conditional ones left on
      the bulk path, measured the same (compute 491–692, the rest within the ranges), so conditional single writes
      assign too, which gives a load creating a document anew the server's floor.
6c. **A review of the two adapters** (2026-10-31; robustness, performance, cleanness). Fixed:
   - MongoDB's watcher: a subscription's generation was taken before the stream opened for it raised the generation,
     so the first `resume()` of a cache suspecting the stream silent took itself for outdated (another cache having
     reopened) and did nothing, the stream silent until the next suspicion; now taken once the stream covers it.
   - MongoDB's watcher: a resume reopens the stream on a cache's thread while the watching thread's read waits on the
     old cursor; that read failing later (its timeout on a silent connection) was blamed on the current cursor, the
     one just reopened, which was then lost and every cache on it told. Now a failure counts only for the cursor read.
     `MongoAdapterTest.the_read_of_a_cursor_replaced_by_a_resume_failing_later_loses_nothing` (a silencing proxy)
     fails without either fix, each on its own; the contract test
     `contract5_resuming_a_delivery_that_seems_alive_tells_no_one_of_a_loss` pins the behaviour on every feed.
   - MongoDB's expiry assigns as its single writes do (`max(stored + 1, floor, bounded proposal)`), so a document
     written above the maintaining instance's clock (the server's floor) is expired anyway; the in-memory assigning
     profiles follow, and the contract accepts an assigned expiry.
   - The SPI's Javadoc (`Store`, its versions point and `expire`; `Write`) still said that the store stores the
     core's version and computes none; it now describes both ways of applying.
   - `InternalStoreProfileTest` waited for the database only, not for the caches applying what it delivered (a
     flake, about 1 in 10 runs); now for both, as the property and parity tests do.
   Left: maintenance in paced batches (built since, 6d); a closing cache holding the PostgreSQL listener's global
   lock while its `UNLISTEN` waits up to 10 s on a silent session; fully qualified names in `MongoWatcher` and
   `PostgresListener`; MongoDB 4.4's `$expr` filters of maintenance possibly not using the index (not measured).
6d. **Maintenance in paced batches** (built 2026-10-31, recorded in the review of 6c). Measured first, one call on a
   million rows (local containers, a concurrent put every 20 ms): PostgreSQL 18 `expire` 6.6–9.0 s, `pruneTombstones`
   1.8–3.2 s, `pruneToSize` 1.7–2.0 s; MongoDB 9 12.9–24 s, 36–38 s, 39–44 s. The concurrent puts barely noticed
   (at most 40 ms on PostgreSQL, a few slower ones on MongoDB); the problem was the length of one call against the
   store's default timeout of 30 s: a MongoDB `expire` of more than about 2.5 million rows, a PostgreSQL one of more
   than about 4 million, would have failed every run, the backlog never worked off (reads hid the rows meanwhile, but
   no message went out). Built:
   - the SPI: a limit per call on `expire`, `pruneToSize` and `pruneTombstones`; the core calls again while a call
     reaches it, the next batch after a pause as long as the last took, the run ended by a failure. Two limits
     (`InternalMaintenance`, measured 2026-11-01 on a million rows): 10,000 for expiry, whose messages land in every
     instance at once (beyond 100,000 pending an instance drops them and revalidates); 100,000 for both prunings,
     which are silent, which brought their totals close to one call (PostgreSQL `pruneToSize` 2.7 s against 1.7,
     MongoDB 43 s against 38; with 10,000 up to twice that), the longest call below 5 s; a store whose every change is a step of its own may change more (`PrimitiveStore`, JDBC: a
     limit would only make it scan every row again per batch);
   - PostgreSQL: `LIMIT … FOR UPDATE SKIP LOCKED` for expiry and tombstones (concurrent instances take other rows
     instead of waiting); a keyset cursor per store, where the last full batch ended (expiry by write time,
     tombstones by id), kept only after a full batch committed, so that a batch does not read past the dead index
     entries the batches before it left (from the start each time: 30 and 27 s for a million); pruning to size by the
     rank boundary first, then the oldest beyond it (the newest beyond the rank first read past what earlier batches
     had deleted: 26 s);
   - MongoDB: ids found with a limit, then the update by `_id` (hinted: the planner took the maintenance index and read
     every due document per chunk, 565 s), in chunks of 1,000 (a million ids in one filter exceed the 16 MB of a
     command); the maintenance index extended by the hash, `(_id.d, state, writeTime, _id.h)`, so that pruning to
     size ranks by the index alone, ties now kept by the highest hash (every batch sorted all values in memory
     before: 194 s); a collection with the old index logs the warning about a missing index.
   Paged, a million rows (total, longest call): PostgreSQL `expire` 8.9 s / 0.14 s (one statement 9.0 s),
   `pruneTombstones` 15.3 s / 0.22 s (3.2 s), `pruneToSize` 5.7 s / 0.12 s (1.7 s); MongoDB 29.2 s / 0.37 s (23.9 s),
   46.1 s / 0.72 s (37.6 s), 79.4 s / 1.37 s (39.0 s). Every call is now far below the timeout whatever the backlog
   (the longest grows slowly with it on MongoDB's pruning to size), the messages of an expiry come in batches of
   10,000, and the core's pauses double the time a backlog takes in the background. A lesson of the measurements:
   rows written by one statement share one write time, which no cache has; the experiment writes them apart
   (`MaintenanceExperiment`, `*MaintenanceExperimentTest`, `-Dexperiments=true`).
7. **Later:** see "Open work" (moved there 2026-11-18).

The frame for every step: "Positioning and the complexity budget".

### Starting without the store: the build log (2026-11-12 and 2026-11-13)

**Condensed 2026-11-18;** the design is under "Starting without the store". Built in five steps: the README on liveness
and readiness under a store outage; the stand-in store, the connector and `withFailFast()` on the in-memory store; per
adapter, "not reached" at creation aligned and tested (`AdapterConformanceTest` through `SilencingProxy`: paused,
stopped, unresolvable, unreachable, wrong credentials; `AdapterOutageTest` on topologies of several addresses and
without a primary, with parity to the outages while running); the property test's restarting variant (an instance
closed and built again while its adapter refuses, others writing meanwhile; threaded and deterministic on every
profile) and `InternalSimulationTest` (an hour without the store: about 130 attempts, a warning every 5 minutes);
and the client notes, costs entry, README and release notes. Found and fixed on the way, each kept in the code:
- **Wrong credentials started the cache without its store** on MariaDB/MySQL (HikariCP reports a refused login as its
  own timeout) and on Redis (every library reports `WRONGPASS` as a failure to connect): `JdbcStore#refused`,
  `PostgresStore#refused` (SQLState classes 28 and 3D, codes 1044/1045/1049, through the causes),
  `RedisCommandException#credentialsRefused`.
- **A paused PostgreSQL held `build()` for 65 s** with a pool-less `PGSimpleDataSource` (pgjdbc's `connectTimeout`
  bounds the TCP connect only): documented ("Timeouts"), `loginTimeout`; a pool's `connectionTimeout` bounds it already.
- **A paused MongoDB held `build()` for good, even under `withFailFast()`:** the deployment check's `hello` on `admin`
  and, through mongos, `config` carried no timeout: `MongoSchema#bounded`.
- **Redisson with lazy initialization** throws a failure to connect while submitting the first command, not through its
  future: `RedissonSession#eval` and `#server` classify it as one the future reports.
- **Creation during an outage classified as for a running cache:** MongoDB without its majority (the cluster-time seed
  write timing out), Redis with every server paused (`INFO server` unanswered), a PostgreSQL table created by a collided
  attempt (`duplicate_table`, `duplicate_schema`, a catalog `unique_violation`), MongoDB 4 and 5 stepping the primary
  down during the schema check (codes 11602 and 189), PostgreSQL starting up (57P01 to 57P03): all retryable at
  creation now. A pooler in statement mode (08P01) is a configuration error again, failing the build. A PostgreSQL
  standby is refused as retryable (the user's decision), like MariaDB `read_only` and a Redis replica.
- **Limits of the libraries,** in the client notes: Jedis cannot create a Sentinel or cluster client while the servers
  are out; Redisson with lazy initialization waits its own retries (about 16 s) inside the first command; PgBouncer
  hands out connections broken by a server restart once more (the first statement on each fails, outcome unknown).
- **In the tests only:** Sentinel's restore after an outage without a primary (Redis 6.2.0 lists no replica after
  `+switch-master`, so the restore sends `REPLICAOF` after 15 s; the outage waits until Sentinel left TILT mode);
  Kvrocks has no users, so the credential tests skip it; the property test's backend kept closed polled stores among
  those it waits for; `-Dproperty.phases` added for longer runs.

### Built from the list of later work

**Moved here 2026-11-18** from "Open work", where done items leave the list:
- **built 2026-12-09** (found the same day, auditing what two writable primaries and failovers break, with the user):
  three version marks that only grew. (1) `invalidateAll` messages were applied once per version against the largest
  control version ever heard: a failover losing a control row onto a standby whose own sequence stood behind
  (PostgreSQL with an asynchronous standby) made every instance skip later `invalidateAll`s until the sequence passed
  it, serving copies from before them; a gap now lets go of that mark (`InternalStoreProfileTest#a_later_invalidate_
  all_at_or_below…`, and the property test's failover fault, which failed without it). (2) The polled heartbeat's
  "or larger" counted the largest beat ever heard; only one since the last tick counts now. (3) A Redis subscription
  resumed for silence kept its stream position even where the stream had gone back behind it (its tail lost onto a
  server whose clock is behind, no read failing), so it stayed degraded until the server's clock passed the position;
  it now goes on from the stream's position with a gap (`RedisFeedTests#a_stream_gone_back…`). MongoDB (a change
  stream announces only majority-committed writes, resumes by majority time), PostgreSQL (no position: every reconnect
  is a gap) and the polled stores (delivered changes remembered by exact version, for the overlap only) were audited
  and keep nothing of the kind. From it: the fault catalogue (Testing) and two review rules (Lessons checklist);
- **built 2026-12-09** (found with the user 2026-12-09, from Robustness, *Open*): **the heartbeat's exact versions.**
  With two writable primaries, an instance's commands on one and its reader on the other, the heartbeat counted the
  other side's larger beat versions as its own echo and stayed quiet while the instance served copies missing its own
  side's writes. Now only the own beat's exact version counts (polled stores keep "or larger"); the versions are kept
  as they arrive, and `InternalDelivery` keeps every beat when compacting or dropping a backlog; a refused beat is sent
  again above the stored version. The guarantee: an instance whose reader does not deliver its own commands' writes
  finds its feed silent within about two intervals, whatever else its reader delivers. Its limit as before: an
  instance whose commands and reader both stay on a cut-off primary sees a consistent world. Tested by a split in the
  deterministic property test, a simulation with every first beat refused, and unit tests; each fails under its
  mutation (the old rule, no second beat, a refused beat counted at its proposal, the arrivals cleared after the beat,
  beats compacted or dropped). A Lincheck scenario of the echo racing its tick was tried and left out: model checking
  switches no thread inside the arrivals' set, so it could not fail the clearing mutation, which the unit test with
  the echo inside the beat does. Against real stores: a conformance test that every instance receives its own beats at
  the versions its writes reported, looped overnight 2026-12-09/10 (`ci-like-loop.sh`, 6 h) on PostgreSQL 12 and
  Redis 6.2.0, 238 runs each, all green;
- **built 2026-10-29 with 6b(2)** (a polled instance cleared on every poll of the overlap, see there): an
  `invalidateAll` not cleared twice by its own echo (recorded 2026-10-29): the sending instance clears its L1
  before the call returns, and clears it again when the control row's message comes back (`apply` does not tell
  its own from another's), dropping what it held meanwhile and moving the epoch once more (store reads and
  revalidations, nothing wrong: what it put meanwhile was written after the control row and is read again).
  Remembering the version of its own control row and skipping exactly that message avoids it; a control row of
  another instance has another version and still clears. Safe because whatever this instance holds after its
  own clear was decided after the control row was written: a message of a write before it is older than what
  is held, and a read hides the rows before it anyway;
- **built 2026-11-01** (see "Redis adapters", item 11): the Redis cluster;
- **built 2026-11-01** (see "Redis adapters"): the Redis adapters; no Spring Data Redis binding (decided);
- **built 2026-11-05** in another form: a distribution-only store mode (proposed 2026-10-27), as
  `expireStoreOnlyAfterWrite(...)` (see "Expiry in the store only"): the store keeps values for its maximum
  age, and the local copies are no longer bounded by it. Not taken from the proposal: misses skipping the store (a
  second load path with its own version and trust rules, for one round trip per miss), and values not written
  with `INVALIDATE` (`UPDATE`, the atomic methods and the misses within the age read them);
- **built 2026-11-21** (see "Maximum age per entry"): the store's expiry per entry, in its slimmest form (one age per
  write, `withMaximumAgePerEntry`); an SPI and layout change in 0.10.0;
- **built 2026-11-24** (see "Catching up after a gap"): installing what a check read (noted 2026-11-12), on every
  read in every mode and in the background pass in `UPDATE` mode only;
- **built 2026-11-28** (see "Integrations", "Micrometer"): the Micrometer integration, one combined binder
  (`DistributedCaffeineMetrics`) and a Spring Boot provider beside the manager;
- **built 2026-12-04** (see "Integrations", "OpenTelemetry"): the OpenTelemetry integration
  (`DistributedCaffeineTelemetry`), the Micrometer integration's tiers through OpenTelemetry's metrics API, under the
  library's own namespace;
- **built 2026-11-28** (see "Inspection API", "The store's entries"): a scan of all of a cache's rows (noted 2026-11-20
  from the JCache draft), `Store.scan` paged by key on every store and `store().entries()`, weakly consistent, at least
  once on Redis;
- **built 2026-11-28** (see "Inspection API", "The store's estimated size"): `store().estimatedSize()` with
  `Store.countValues` on every store, shared by the instances through a reserved row and counted at most once per
  `withSizeCountInterval` (a minute by default), answered from memory and refreshed in the background by the calls
  (2026-12-01), empty while the last refresh failed, `estimatedSizeNow()` counting on the caller's thread (2026-11-30),
  and the `cache.store.size` gauge of the Micrometer binder;
- **built 2026-12-02** (found 2026-12-01 in the JCache spike, decided the same day): the hash provider's Javadoc and
  code agreeing. The provider is asked first, for every key, and a `null` it returns leaves the key to the cache's own
  hashing (`Hashable`, then the built-in hash, else refused), where it was an error; its Javadoc said it was asked only
  for the keys the cache could not hash, the README already that it came first. So a provider for one key type returns
  `null` for every other, and one may still give a built-in type a hash of its own (the tests' `TestHashes` do, for
  `String` keys); a provider always returning a hash behaves as before. Weighed: the Javadoc alone changed (every
  integration delegating back to `Hashable` and the built-in hash itself); the core first and the provider only for the
  rest, as the Javadoc said (no built-in type's hash given by a provider, so no older or foreign format reproducible,
  and the hashes of users with a provider of their own changed). Spring's `SimpleKeyHashProvider` keeps its order and
  message, a `null` from the builder's own provider now ending in that message, for a key and for a part of a
  `SimpleKey`. `InternalKeyTest` (a provider for one type, `null` for the rest: built-in, `Hashable` and refused as
  without one; a `Hashable` returning no hash still an error) and `SimpleKeyHashProviderTest` (the fallback's `null`
  refused, naming the type). For the release notes: `HashProvider#getHash` may return `null`;
- **built 2026-12-02** (found the same day for JCache, a plain user's need too): `JavaObjectSerializer` given a class
  loader, `withClassLoader(ClassLoader)`, a serializer like the one it is called on (its filter kept) that resolves the
  classes it reads by that class loader (`resolveClass`), Java's own resolution where that one finds nothing
  (primitive types). Without it, a plain `ObjectInputStream` resolves by the nearest class loader on the stack,
  effectively the library's, so in an application server whose applications hold the cached classes while the library
  sits in a shared directory, reads failed or took another class of the same name. A wither rather than more
  constructors, as it combines with `allowing(...)` and the filter. Fory needed nothing: `ForySerializer(ForyBuilder)`
  takes a builder with `withClassLoader`, and by default Fory takes the context class loader of the thread that builds
  the cache. `SerializersTest` (a class loaded by a `URLClassLoader` of its own over the test classes, with only the
  JDK's above it: without the option the library's class of that name comes back, with it the application's; the
  filter kept; a JDK class through it). The README's serialization section says it for both;
- **built 2026-12-02** (see "Features", creation, update and keep, for the design and the tests left):
  `DistributedExpiry` with Caffeine's names and factories (`writing`, `creating`, `accessing`), set by
  `expireEverywhereAfter(DistributedExpiry)`, which replaces `withMaximumAgePerEntry(fn)`
  (`DistributedExpiry.writing(fn)` is the same, written at once, recognized by its type, `InternalDistributedExpiry`);
  allowed beside `expireEverywhereAfterWrite` as its outer bound, not beside `expireStoreOnlyAfterWrite`. The core asks
  it once per write decided (`valueWrite`): loads create, refreshes update from the copy, the atomic methods from what
  they decide on, and a `put` of any expiry but `writing` decides on a trusted copy or reads first, the keys not held in
  one batch (`putDecided`), each write conditional, decided again on a conflict. Reads: L1's expiry tells the core
  (`InternalExpiry.Access`), which asks `expireAfterRead`; a longer time extends the copy (`InternalValue#extend`) and
  is renewed by a silent touch shortly before the row's time, batched once a second (`InternalRenewals`); a failed
  renewal sends the copy back to its row's time; a shorter time cuts the copy alone. `Store#touch` on every store
  (`Touch`; PostgreSQL one `UPDATE ... FROM unnest` per chunk without `pg_notify`, MariaDB/MySQL one `UPDATE` with
  `CASE` per chunk, Redis a script, MongoDB a bulk write with the change stream passing over updates of the expiry time
  alone, `PrimitiveStore` a primitive per row), the polling store's own rewrite of late writes renamed from "touch".
  Counted: `renewedCount`, `renewalRefusedCount`, `renewalFailedCount` (`cache.store.renewals` by `result`) and
  `expiryReadCount` (`cache.store.expiry.reads`). Tested: the contract (`StoreContractTest`, `ChangeFeedContractTest`,
  `ChangeScanContractTest`) on the latest image of every store; `InternalCoreTest` in memory (creation, update and
  keep, the remaining time from a copy and from a read, the reads a put makes, a conflict asking again, loads and atomic
  methods, zero, the sliding expiration across instances, a failed renewal, a cut copy). For the release notes:
  `withMaximumAgePerEntry(fn)` became `expireEverywhereAfter(DistributedExpiry.writing(fn))`, and `Store#touch` is new
  in the SPI;
- **built 2026-12-02** (the first runs of `DistributedExpiry`'s further tests): found and fixed, (1) MongoDB before 5.0
  logs an update pipeline's update as the whole document, so the change stream announced every renewal as a write (the
  other instances would drop their copies at every renewal): the touch reads the server's time once per batch and
  updates by a classic `$max`, logged as the expiry time alone; (2) a read whose row was within its renewal's margin
  already waited for the next check, a second later, past the row's time with short durations: renewed at once now; (3)
  a put refused on a trusted copy decided on the same copy again, refused a hundred times where the copy was stale
  (always trusted with `DistributionMode.NONE`; found by `InternalLinearizabilityDistributedExpiryTest`): a trusted copy
  is taken on the first attempt only, then the store is read; (4) a later read with the same shorter time took the
  copy's cut for its end and "extended" it, undoing the cut and sending a needless renewal: an extension compares with
  the value's time without the cut (found on PostgreSQL, where an extra read of the copy happens). Tests to run one test
  inside a topology (`-Dtests.only`, `testing.OnlyFilter`) and floating image tags pulled once per test JVM
  (`FloatingTagPullPolicy`) came with it;
- **built 2026-12-02** (`DistributedExpiry`'s tests, the design's steps 3 to 5): the property test's variants `creating`
  and `accessing` (threaded and deterministic on every profile, asserting that rows were renewed; the renewing one on
  every store, `*PropertyTest#with_an_expiry_renewed_by_reads...`); `InternalLinearizabilityDistributedExpiryTest` (two
  instances, every put through the decision; stress, and model checking in three nightly jobs); a renewal while the
  primary dies (`RedisFailoverTests` on Sentinel and Cluster with every client, `MongoFailoverTest` on a replica set):
  renewed or fallen back, never a copy outliving the stored value; the access at the production scale on simulated time
  (`InternalSimulationTest`: a 30-minute session over an hour of reads, the outer bound, a failed renewal). Left to the
  stores' contract, each atomic per row: a touch against a write, two instances renewing at once; the renewal itself
  runs on the scheduler's thread, outside Lincheck's control. Also fixed: `nothing_is_counted_between_calls...` wrote
  while a slow store's first count still ran (Redis Cluster, MongoDB). A review of the code after: a renewal refused
  was taken for applied (the store reports only how many applied), which left a copy past its row where the row had
  expired before a late renewal and no message came (`DistributionMode.NONE`): where some were refused, the versions are
  read (`readVisibleVersions`), and a copy whose row no longer counts at its version falls back; a decided put counted
  as an unconditional one (`putCount`) besides its conditional write: counted as the latter only. Coverage (JaCoCo,
  in memory): the new core code as the core's average (about 95 % of lines); tests added for an expiry failing on a
  read, a refresh's update, the asynchronous put, and both parity suites with a deciding expiry
  (`CaffeineParityTest`, one and two instances; `InternalPathParityTest`, with and without distribution). From
  IntelliJ's Inspect Code: a test that `currentTime` is this instance's clock (`InternalSimulationTest`) found that the
  core's own lookups of L1 (a put's look at its copy, the install after a write, a removal's look) told the store's
  expiry of a read, as Caffeine counts every lookup as one: a put would have extended a copy under an expiry that
  extends on read. The core's lookups are marked (`InternalCore#peek`, a thread-local the access hook skips); only the
  user's reads (`getIfPresent`, `getAllAsync` answering held keys, and Caffeine's own reads) count. The design, as
  decided:
  - **creation, update and keep for the maximum age per entry** (noted 2026-11-21, see "Maximum age per entry", levels 2
    and 3; a feature of its own since 2026-11-28; built 2026-12-02 as `DistributedExpiry`): an expiry set at a key's
    creation and kept across its updates (Caffeine's `Expiry.creating`, JSR-107's `CreatedExpiryPolicy`), and separate
    creation and update ages, held by the store for every instance. For plain users: a lifetime from creation (a session
    or token ending a fixed time after it was created, however often it is updated), Caffeine's creation semantics for
    the store's age and not only the copies, and no more creation time kept in the value with `compute` (the pattern
    that covers it until then). **The form (decided 2026-12-01 as Caffeine's `Expiry`; revised 2026-12-02: a type of its
    own with Caffeine's names, `DistributedExpiry`, replacing the function of key and value, see "The form, final"
    below):** `expireEverywhereAfter(DistributedExpiry<K, V>)`: `expireAfterCreate` for a key without a live value
    (missing, a tombstone, expired, or hidden by an `invalidateAll`), `expireAfterUpdate` with `currentDuration` (the
    row's own maximum age less its age, both on the store's clock, or the trusted copy's remaining time) for one with,
    so that `DistributedExpiry.creating(...)` keeps a lifetime from creation and returning `currentDuration` keeps in
    general. Each write of such a cache reads first (a read and a conditional write, one round trip with a trusted
    copy), paid only by caches configured so; for those, the cost is the same as JSR-107's `null` would have, since a
    cache whose lifetime depends on whether the entry exists needs the read on every update either way, and the familiar
    API and the general case come with it. The JCache provider maps its `ExpiryPolicy` onto it as Caffeine's adapter
    does (see "JCache provider", "Keep on update"). `expireAfterRead` extends the row's time too, renewed in the
    background before it runs out (decided 2026-12-01, revising the same day's "ignored for the store"), and
    `currentTime` is this instance's `nanoTime`, as Caffeine's ticker (both with the options weighed in that section).
    How the core calls it (decided 2026-12-01 after the JCache spike, which counted every call of the policy): **once
    per decided write,** the one result applied to the row and to the copy, so that a provider translating JSR-107's
    `ExpiryPolicy` calls it once per operation without a hand-off of its own (the spike's, through the calling thread,
    rests on where the core installs a copy); **on writes only,** never for a copy installed from a read of the store (a
    value written elsewhere, or read again after an eviction), which is no creation and takes its row's remaining time
    as copies do today; **again on a conflict,** as the decision runs again, documented as for a remapping function;
    **zero is expired at once, as today** (decided 2026-12-02, replacing the day before's "nothing written at a
    creation, a tombstone at an update"): the write happens with the row's time now, for the function of key and value
    as for the `Expiry`, one rule. On an update that is JSR-107's "expired" (a tombstone would say "removed", and
    writing nothing would leave the old value); at a creation every reader finds the key missing, as JSR-107's "not
    added" and Caffeine's zero have it. Decisive (the user's point): a creation in the store's view is not one on every
    instance. An instance can hold a copy of a key whose row is gone: the store's maximum size prunes rows without
    notifying the instances, rows past their time read as missing before maintenance announces them, and with the
    maximum age for the store only copies outlive their rows by design. The write's announcement makes those instances
    drop their copies; written nothing, they would serve the old value after an explicit `put`. So the write and its
    message are needed, not a waste; their cost, a row expired at once where a cache is configured to keep nothing, is
    rare. The provider decides its events from the `Expiry`'s answer (no created event for zero at a creation, an
    expired one at an update). **Which operations read first (decided 2026-12-02):** `expireAfterCreate` needs nothing
    of the row, `expireAfterUpdate` its remaining time, and telling the two apart whether a live value exists; a read of
    the store gives both, and so does a trusted copy here (its row's version and lifetime known, its remaining time
    counted down by this instance's clock, as the copies' cap is). So a `put` of a key held as a trusted copy is decided
    on it and written conditionally on its version, one round trip as today's `put` (two only where a write elsewhere,
    not yet heard, makes it conflict); a `put` of a key not held, or not trusted (another epoch, the feed down), reads
    first, two round trips; `putAll` decides its held keys on their copies and reads the others in one batch (chunked as
    reads are), then writes one batch of conditional writes; a load writes "only if missing", a creation by definition
    (a row there conflicts and is read instead), so nothing more; a refresh writes conditionally on the held version,
    its remaining time from the copy; the atomic methods read anyway; removals write tombstones without the `Expiry`; a
    hit calls `expireAfterRead` on the copy, the row following by the touch; a copy installed from a read calls nothing.
    Only caches built with the `Expiry` change: the others (no age, the maximum age for all, the function of key and
    value) write a `put` as today, one advancing write, so the rule that a `put` reads nothing extra (2026-10-28) holds
    for every setting there is, the `Expiry` its one documented exception. Its `put` becomes conditional, decided again
    after a conflict, the `Expiry` with it, as `asMap().put` is today. Documented: the `Expiry` only where creation and
    update differ (`Expiry.writing(...)` is the function of key and value, one write, without the read; recognizing
    Caffeine's factory classes, internal, would be fragile). The race of the hot path, an `invalidateAll` elsewhere not
    heard of yet, reaches the lifetime too: a trusted copy decides "update, keep", where after the cut-off it is a
    creation, so the row gets the old remaining time instead of the creation's, the value right, until the instance
    hears of it, as accepted for updates in flight ("invalidateAll by the store's time"). **Access through it too**
    (decided 2026-12-01, moved from the JCache provider into the core): a read calls `expireAfterRead` once and sets the
    copy's time at once, and notes locally that the key was accessed and when; the row is not written on access.
    **Renewed at its deadline** (decided 2026-12-02, replacing a write on access throttled by a trail): the other
    instances notice a row's time only when it runs out, so it need not follow each access, only be extended before it
    runs out where the key was accessed since. Shortly before the row's time (less a lead, the smaller of half the
    duration and a margin covering a slow store, see "the renewals' timing" in History), the instance renews it to the
    last access plus the duration where the key was accessed since its last renewal, and leaves it to run out otherwise;
    renewals due about the same time go out as one batch touch, checked once a second, from the keys accessed and not
    yet renewed, every one of them until its renewal, also after its copy was evicted (its memory, without the value,
    follows the distinct keys read per duration, see "no bound" in History). So every observer sees the row run out
    exactly when JSR-107 says (the last access plus the duration), only too early where the renewing instance dies
    before its deadline, and a key is written at most twice per duration and accessing instance, and only where
    accessed: 100,000 active sessions of a 30-minute timeout make about 55 row writes a second, about 550 with a trail
    of 10 %. Weighed and replaced the same day: the write on access where the row had less than half the duration left,
    then a trail of 10 % and at least a second, through a coalescing queue drained in batches (the user's question: a
    queue saves round trips, not row writes, every touch being a row write in the store), which left the row trailing
    the copy, another instance seeing a session end up to the trail early (half a 30-minute timeout with the first), and
    a setting to tune it; with the renewal there is nothing to tune but the internal margin. See "JCache provider",
    "Keep on update", 1, for the options before. **With the copies' own expiry (decided 2026-12-02):** today's rule
    stays, the store's age the value's lifetime and every copy capped at its row's time, a local expiry
    (`expireAfterWrite`, `expireAfterAccess`, `expireAfter`) running inside it: the `Expiry` decides an entry's lifetime
    on every instance (creation, update and keep set the row's time, the copy taking the same), and a local expiry only
    makes copies leave earlier (a copy living the shorter of the two, read again from the store as at any miss; useful
    for memory, a local `expireAfterAccess` of 5 minutes beside sessions of 30). The one exception, for access: a copy
    extended by `expireAfterRead` runs to the access plus the duration, past its row's time until the renewal at the
    deadline, so a copy may exceed its row's time only while this instance has a renewal pending for it, which it
    guarantees itself; where that renewal fails (the store not answering), the copy falls back to its row's time and
    ends with it, so that it serves no value its row no longer has. The build's check of a local expiry longer than the
    maximum age has no counterpart for a variable `Expiry` (its durations known per entry only): documented, a longer
    local setting has no effect beyond the store's time. Caffeine combines no fixed and variable expiry in one cache, so
    `InternalExpiry` composes the store's `Expiry` with the local settings as it emulates the fixed ones today;
    `policy()` shows the copies' variable expiry. Weighed: a local expiry refused beside the `Expiry` (simpler, the
    memory use lost); the two independent (copies outliving their rows without a guarantee, the stale values the cap is
    there to prevent). **With the other age settings (decided 2026-12-02):** the maximum age for all is allowed beside
    the age per entry, as an outer bound: the earlier of the two ends an entry (its own time, renewals included, or its
    last write plus the maximum age), and a copy is capped at the earlier too. The exclusion had no reason recorded, and
    reads and maintenance check both bounds already (a cache with an age per entry sets the maximum age to unbounded
    today). It serves the classic session: ended after 30 minutes without access, and at the latest 12 hours after its
    last write, as an idle and an absolute timeout; the silent touch leaves the write time, so renewals do not move the
    outer bound, which counts from the last real write (from creation where a value is never rewritten), documented; the
    maximum age stays adjustable at runtime, lowering it shortening entries alike. The maximum age for the store only
    stays refused beside an age per entry: its trust rules rest on every row living at least five heartbeat intervals,
    which ages per entry, down to zero, do not keep, and nothing asks for it now that a JCache provider renews rows
    instead. **The form, final (decided 2026-12-02):** a public type of its own, `DistributedExpiry`, with Caffeine's
    names (`expireAfterCreate`, `expireAfterUpdate`, `expireAfterRead`; factories `writing`, `creating`, `accessing`),
    in `java.time.Duration` rather than nanoseconds, as the rest of the API, and `withMaximumAgePerEntry((key, value) ->
    age)` removed: `DistributedExpiry.writing((key, value) -> age)` replaces it, recognized by the core as the same on
    every write, so it reads nothing, one write as the function today (migration in the release notes, a break before
    1.0). Of its own rather than Caffeine's `Expiry`: the core knows its own factory, where recognizing Caffeine's
    `Expiry.writing` means testing for a class internal to Caffeine, pinned per version; its Javadoc says when it is
    called here (once per decided write, again after a conflict, never for a copy installed from a read, which
    Caffeine's `expireAfterCreate` is called for), what zero does (expired at once, announced), that `expireAfterRead`
    renews the row at its deadline, and that `currentTime` is this instance's clock, where Caffeine's Javadoc would
    mislead on each; and the local copies' `CaffeineConfigurer.expireAfter(Expiry)` and the store's
    `expireEverywhereAfter(DistributedExpiry)` are told apart by their types. Caffeine's `Expiry` offered familiarity
    and no new type, which its names keep. The name had been level 3's (2026-11-21, built and removed). So one source of
    an age per entry, `DistributedExpiry`, beside the maximum age as an outer bound, and the maximum age for the store
    only on its own. **Counted (decided 2026-12-02):** four counts in `DistributedStats`, each with a meter: renewals
    applied, refused (a write between, or the row expired: normal in small numbers, many expired ones meaning renewals
    land late) and failed (the store not answering, the copies falling back to their rows' time: the warning that
    sessions may end early), as one meter `cache.store.renewals` tagged `result` (`renewed`, `refused`, `failed`), as
    `cache.store.gets` is by `result`; and the reads a `DistributedExpiry` causes (a `put` of a key not held),
    `cache.store.expiry.reads`, which shows what the feature costs and how far trusted copies spare it. A batch touch is
    a write call, counted with every other in `cache.store.writes`, no timer of its own; no gauge of the renewals
    pending (their memory follows the keys read, see History, and `DistributedStats` holds counts). A leaner form was
    weighed (two meters, bound only for caches whose `DistributedExpiry` uses access) against a surface already large
    (36 counts, 22 meter names, about 35 series a cache): taken as proposed, the surface to be reviewed as a whole
    afterwards (see "Features", the metrics as users expect them). **Tested (decided 2026-12-02), in this order, the
    tests more than the code, as for any core mechanism:** (1) the store contract for `touch` on every store, before the
    core uses it: the time moved to the later of the two, version and write time kept, nothing announced (the feed sees
    nothing, MongoDB's watcher passing it over), refused on another version, a tombstone, an expired or a missing row,
    batches and chunks, the count applied, polling stores not seeing it, Redis Cluster in one slot; (2) the core with
    the code, `InternalCoreTest` on every store: creation, update and keep (`currentDuration` from a trusted copy and
    from a read), zero expired at once and announced (an instance holding a copy whose row was pruned dropping it), the
    round trips counted (a `put` with a trusted copy one, without two, `putAll` one batch read, loads and atomic methods
    nothing more, `DistributedExpiry.writing` and `accessing` no read at all, an expiry of the user's a read with a copy
    held too), a conflict running the `DistributedExpiry` again, access (the copy at once, the row renewed before its
    deadline and in batches, run out without access, two instances taking the later time, a failed renewal sending the
    copy back to its row's time), the outer bound (ending the entry, not moved by a renewal), the local expiry (only
    shortening copies, but for a pending renewal), the builder's refusals and permissions, the counts; on simulated time
    (`InternalEnvironment`), as deadlines and margins under real sleeps would be slow and flaky; (3) before calling it
    done, a variant of the property test with `DistributedExpiry` (creating, accessing, random durations, accesses
    across instances, failures injected), threaded and deterministic on every profile, its invariants never late (no
    instance serving a value past its end), never early but where a failure was injected, a lifetime from creation not
    extended by updates, the outer bound kept; (4) model checking of the races (a touch against a write, maintenance
    expiring the row and an `invalidateAll`; a decision on a trusted copy against a write; two instances renewing at
    once); (5) failover last, one scenario of a renewal in a store's failover (Redis Sentinel, a MongoDB replica set),
    counted as failed and the copies falling back. A JCache provider adds the TCK and two-instance tests of its own. So
    plain users get sliding expiration across the cluster (a session expiring after inactivity wherever it is read,
    where `expireAfterAccess` today acts on this instance's copies only), and a JCache provider translates
    `getExpiryForAccess()` to `expireAfterRead` with nothing of its own. Reads causing writes only in caches using this
    setting, a new API, so no cache writes on reads today that did not. **The silent touch, with it (decided
    2026-12-01):** announced as a write, each such write would make every other instance (`DistributionMode.INVALIDATE`)
    drop its copy of exactly the key being read, up to N-1 store reads per write of a hot key. So the background write
    is a store operation of its own, `Store#touch(Collection<Touch>)`, each `Touch` a hash, the version expected and the
    duration from now (the last access plus the access duration less the time since, by this instance's clock, so
    without skew): it sets the row's expiry time to **the later** of its own and the store's now plus the duration
    (SQL's `GREATEST`, MongoDB's `$max`, a comparison in the script), so that instances renewing one key in either order
    never shorten each other's renewal, where the row still has that version, is a value and is not past its expiry time
    (an expired entry must not come back, the other instances having taken it as gone), and changes nothing else: no new
    version (no conditional write elsewhere refused by a time alone), no write time, no announcement. The other
    instances keep their copies, each capped at the row's time it read, then reading the row once and finding the later
    one. Races: a write between refuses it by the version (the write set its own time), maintenance expiring the row
    gives it a new version, a row hidden by an `invalidateAll` counts as missing whatever its time, and touches of
    several instances each conditional and taking the later time. A refused touch needs nothing done, so the result is
    the number applied (statistics, tests), not which. **Abstract** in the SPI, as `scan` and `countValues` (no
    third-party adapters yet). **A batch,** as reads are (a `getAll` can need several): PostgreSQL one statement per
    chunk, `UPDATE ... FROM (VALUES ...)` with the conditions and without `pg_notify` (the expiry time indexed, so no
    HOT update: a dead tuple per touch for vacuum); Redis one script per chunk, checking each row, setting `x` and the
    `expiring` sorted set, no stream entry (a cache's keys share one hash slot, so Redis Cluster too); MongoDB an
    unordered `bulkWrite` of `updateOne`s with the condition in each filter, as its batches of writes are (a bulk result
    gives counts only, which is all a touch needs), and its change stream's pipeline passing over updates of the expiry
    time alone, so the watchers are not even sent them; MariaDB and MySQL one `UPDATE` per chunk (`SET expire_time =
    CASE id WHEN ? THEN ... END WHERE (id, version) IN ((?, ?), ...) AND ...`, the update count the result), which
    polling does not see, as it goes by write time; `PrimitiveStore` a primitive per key, looped as its `write` is,
    `JdbcStore` overriding it with that one statement. The polling store's own "touch" (writing a row again after a slow
    write) is renamed, so that the two are not confused. Contract tests: the time moved, version and write time kept,
    nothing announced, refused on another version, a tombstone, an expired row or none. Weighed: the write announced as
    it is (the dropped copies); in `UPDATE` mode only (the other instances read the value again, as many reads, the
    copies kept); a message kind "time only" (the others learning the new time at once, but a kind of its own in every
    feed, which polling stores cannot carry). **Later, on demand:** a public touch,
    `distributedPolicy().store().expireEverywhereVariably().touch(key, duration)`, a keep-alive for plain users (a
    session's lifetime extended without rewriting its value). Beside it, on demand only: the maximum age for all allowed
    beside the age per entry, as an outer bound for every row (noted 2026-12-01 for JCache's access expiry, which the
    maximum age for the store only serves instead; left as an option for lifetimes from creation under a global limit).
    Level 3's keep decided by the store, built once and removed (the scratchpad patch `level3-store- expiry.patch`, to
    be kept outside the scratchpad), is no longer the plan; its guarded form is the optimization recorded there.
    Additive to the API as it is;
- **built 2026-12-03** (the renewals' timing, discussed with the user step by step): a key read since its last renewal
  is due once its row has the lead left, the smaller of half the read's duration and the margin; the margin is a check's
  interval (1 s) plus twice the store guard's longest call (`InternalStoreGuard#longestCall`: its three attempts, each
  up to the operation timeout, and its back-offs), about 61 s with the default timeout of 10 s. Checks once a second
  only collect the keys due; one renewal call at a time, the keys due meanwhile in the next batch, so a slow store gets
  larger batches, not more calls at once (the reason for twice the call: a key may wait for the call in flight, then
  needs its own). Renewals no longer go out at the read. Why so: with the old margin (the larger of a second and 5 %)
  and checks scheduled after the previous call finished, a renewal could start a second after its due time with a second
  of margin left, and a call through the guard may take three timeouts, during which the copy kept its extension past
  its row; a renewal due at the read went out at once, so a short key read a hundred times a second was touched about as
  often. The margin from the timeout guarantees, from about twice it on, that a renewal lands before the row's end or
  fails visibly before it; a measured write time was weighed and left (it predicts, so a sudden stall, the case the
  margin is for, misses it, and it would be a mechanism of its own for durations under two minutes). Half the duration
  below that: at most two touches per duration and key however often read, half the duration to land, the balance
  between writes and headroom (a quarter would save a third of the writes for half the headroom); continuous with the
  margin where both meet. The 5 % went: with the guard's attempts inside one call, a larger margin bought nothing
  without a retry loop of its own. Short durations end early in a stall longer than half themselves, never late;
  durations under about two seconds can end between two checks (half the duration must cover a check's interval of a
  second and the call). `InternalRenewalsTest` (driven by hand: the lead, a hot key of 5 s read 6,000 times touched
  about twice per duration, one call at a time with the keys due meanwhile in its batch), the property test's renewing
  variant with a renewable duration of 3 s (the 30 and 100 ms ones run out between checks). Then, from a review of it
  with the user: a renewal failing fast (the guard open, a connection refused) is tried again by a later check while
  another call can still finish before the row's end, the copy keeping its extension meanwhile, so a hiccup of a second
  or two costs no value; a call touches at most a batch, the stores' chunk of 1,000 (each chunk a statement or script
  bounded by the timeout, so a call stays within the margin), the keys whose rows end first first; the pending entry
  holds the copy and the duration only, the copy its end (raised lock-free by compare-and-set, `InternalValue#extend`),
  so a hot key's read costs a map read, an entry added only once per renewal. Weighed and left: the checks on the
  scheduler's thread instead of the store executor (the call needs the executor anyway, and the check's scan of every
  pending key does not belong on the thread every cache shares; `StoreConfigurer#withExecutor` says a saturated executor
  delays renewals); a time-ordered index of the pending keys instead of the scan (a `DelayQueue`, see Performance,
  measure first); learning another instance's renewal from the touch's result (an SPI change for a touch per cycle and
  instance, which is cheap and a no-op where the row's time is later already). Accepted limits, values ending early,
  never late: an instance dying before its renewal, a pause of the whole JVM longer than the margin; Then the update
  side, reviewed the same way with the user: `accessing` writes a put at once like `writing` (its update is its
  creation, so there is nothing to decide; a put of a key not held cost a read and a conditional write); an expiry of
  the user's decides every update on the row read, never on a held copy (`InternalCore#heldTimeTrusted`), since reads
  elsewhere renew rows silently and a copy's time falls short of its row's, so an update keeping `currentDuration` would
  cut the row short where the value is still read (`creating` never renews, `writing` and `accessing` ignore
  `currentDuration`, so their copies stay trusted); what a held copy tells an update is the value's time without a
  read's cut (`InternalExpiry#validLeft`), a cut being the copy's alone (this matters for a refresh, which decides on
  its copy under every expiry: a refresh under an expiry of the user's still does not see renewals elsewhere, accepted,
  as its write is conditional on the copy's version and a later read renews again); a renewal of a copy superseded here
  by a newer one (written here or elsewhere, carrying the time) is left out (`InternalRenewals.Host#superseded`), where
  it would have been refused and confirmed by a read; first built as "no longer held", which the property test's
  renewing variant caught: a copy evicted or expired here after its read still needs its row renewed, as the read
  happened; a written copy counts its time from when the write was sent (`InternalValue#written`, sentAt), so it ends no
  later than its row however long the answer took. Then, by the rule never late first, the same for a copy read from the
  store, which counted from its install, after the store measured the row's age, so it could outlive its row by the
  read's answer: every copy of a row read counts from when the read was sent (`InternalValue#readSince`, on the direct
  read, loads single and bulk, population, refresh, the revalidations, and the atomic methods through `Current#sentAt`),
  and what an update keeps of a row read is less the time since the read was sent, so that updates under `creating` that
  read first no longer add their reads' answers to the value's lifetime (`InternalSimulationTest`, a reply 300 ms on its
  way, failing without it); Then the creation side, reviewed the same way: a put after a miss decides "creation" on the
  miss (`InternalCore#misses`: the version each recent miss of a user's read found, 0 for no row, taken out by the put,
  the write conditional on it), so cache-aside (Spring's `@Cacheable`: a miss, the value computed, a put) costs two
  store calls instead of three under `creating` and an expiry of the user's (a creation needs no time from the row, so
  this holds for the user's expiries too); a write elsewhere in between has the write refused and the key read and
  decided again, so the memory needs no forgetting for correctness, only bounds for memory (10,000 entries, 10 seconds,
  about 1 MB). Recorded, not built: a write decided as an update on a value that ends before the write lands (the
  decision at the read or from the copy, `Write#ifVersion` applying whatever the row's state) keeps the little time left
  under `creating` and expiries keeping `currentDuration`, where it should have been a creation with a full lifetime:
  the value ends right after its write, early, never late, within one round trip at the end of the old value's life;
  exact only with a condition "this version and still live" in every store family (an SPI change), not worth it for that
  window; Then, from a review of every structure's bound with the user: the keys awaiting renewal were not bounded by
  the cache's size, as the design passage once said: a copy evicted after its read is renewed all the same (the read
  happened), so they follow the distinct keys read per duration, and each kept its copy with the value. Now an entry
  holds `InternalValue.Extension` (the version, the row's end as read, the extended and renewed times, a few dozen
  bytes), not the copy, so an evicted value is freed at once, about 200 bytes and the key per entry. "No bound", decided
  with the user: a bound was built (the cache's maximum size, at least 100,000, reads beyond not tracked and not
  extending the copy, counted and logged; first built extending the copy, which would have outlived its row, late) and
  removed again: it served memory alone, at the price of ignoring reads, while the memory grows only with keys actually
  read, each a renewal the store makes anyway, a correlation users see. Weighed besides: renewing at eviction (an
  evicted copy's pending renewal sent at once, so the entries follow L1's own bound), not needed without a bound. Then
  "never late" as an invariant of the property test (`InternalPropertyTest#served`, asked for by the user after the
  reviews kept finding late copies): in the deterministic mode, every value a read answers is checked against its row's
  own expiry time on the store's clock at that instant (`InMemoryDatabase#pastOwnEndMicros`, the latest own end of any
  row that held the value, kept past expiries, removals and undone writes, so it never reports a false "late"; 2 ms for
  the store's clock, which moves a microsecond per reading and counts in milliseconds under some profiles); only the
  row's own time, as a value replaced or removed elsewhere may be answered until its message arrives. Proven by a
  mutation (reads extending the copy without a renewal): caught with copies up to 0.9 s past their rows, in about one
  seed in five, a seed drawing its durations and timings. Reasoning about what it tolerates found a late case listed
  above as an accepted early one: a failover losing a touch leaves the renewing instance's copy counting on the lost end
  while the row ends earlier, and the gap's check kept the copy for its version. Now a check that keeps a copy caps it
  to the row it just read (`InternalCore#capToRow`, `InternalValue.Extension#cap`, lifted by the next renewal applied),
  so it ends with its row (`InternalSimulationTest`, failing without the cap). Left: the moments between the failover
  and the gap's check, which no instance can know of earlier; and the invariant still tolerates undone touches for that
  reason. Its first full run then found late answers in every expiry variant, the last commit's code alike: most a false
  alarm of the check (it compared values only, and a copy no store confirmed, a value the source loaded while the store
  did not answer, carries a row's bytes without being its copy; now only a confirmed copy is judged, the one served),
  and 21 seeds of the renewing variant real ones: a copy counting on its read's extension past its row's end while the
  renewal could not land in time (durations of 30 ms, checks once a second; the same with a stall longer than the lead,
  or a pause of the renewing instance). Labelled "early" before, they were late. Now a copy is served until its row's
  confirmed end only (`InternalExpiry#servingEnd`: as read, written or renewed, cut by a shorter read, never an
  extension still pending), and a renewal applied raises L1's expiry of it (`InternalCore.RenewalHost#renewed`, the
  counterpart of the lowering on failure; not where the user's own `Expiry` gives the copy its time, which it cannot ask
  again without a read: early there at worst). In normal operation nothing changes, as renewals land before the row's
  end; a renewal late, failed or lost now ends the copy with its row, early, never late. Read decisions (whether a read
  extends, `currentDuration`, what an update keeps) still count the pending extension. The rule behind it, decided with
  the user: never late first, then as little early as possible, early only where the store has lost or not yet got the
  time. Also from that review: `RedisFeed.SPLIT` (the drivers whose server refused a read across slots) kept every such
  driver and its client for good; now only while a reader uses the driver, one refusal again for a reader started later;
  And the delivery queue (`InternalDelivery`), whose bound stays (its growth comes from writes elsewhere, which this
  instance does not control, and a full queue changes no result, only costs a revalidation): past 100,000 pending
  messages it first compacts each run of batches between two markers to the newest message per key and kind, in version
  order, so a write storm on few keys never overflows; only that many different keys still pending drop the batches for
  a gap, as before. Sound because applying a message raises the key's minimum and drops older copies, which a newer one
  of the same kind does at least as far, and every observation is of the newest version (clock, heartbeat, control row);
  per kind, as an expiry may be ignored (maximum age for the store only) where a write is not. Under a lock now (a
  `ReentrantLock` around an `ArrayDeque`) instead of a lock-free queue, as the compaction rewrites it in place; taken
  for a moment per batch. The message counts in `DistributedStats` count the compacted messages then. Weighed and left
  for the other two bounds: `absences` already admits by W-TinyLFU, so a scan of one-off keys does not push out absences
  asked for again; `misses` is used once and only where a put decides, and merging it into `absences` would turn every
  miss into a negative hit;
- **built 2026-12-08** (from *Next*, decided with the user 2026-12-08): **the hit path apart from hashing.** A hit costs
  137 ns against plain Caffeine's 53 (`String` keys, one thread, the fourth baseline run, without JaCoCo); hashing the
  key into the 128-bit hash is about 33 of the 84 added (`byBuiltIn` 86 ns), the core's other work on a hit the other
  51: likely the trust check (epoch, feed state), the `InternalValue` unwrapped, L1's variable expiry asked on every
  read (`InternalExpiry#expireAfterRead` and its time left computed) also where neither `expireAfterAccess` nor a store
  expiry per entry needs it, the stats, and the allocations (72 bytes per hit, 2026-11-20). Profile one hit first (JMH's
  allocation profiler and a CPU profiler), then cut what the configuration does not need; a guess until then: 137 to
  90–100 ns. Hashing itself only where its bytes stay the same (the stored format is fixed: XXH3-128 over the key's
  natural bytes), for example a `String` key encoded without a new array per call; the compatibility tests of the stored
  format check it. Polish rather than a bottleneck (about 7 million hits per second and thread, the store paths a
  thousand times slower), but every hit pays it. **Profiled and built 2026-12-08** (JMH with its stack and allocation
  profilers, `String` keys, one thread, the M3 Pro, JaCoCo off; ratios to plain Caffeine in the same run): plain
  Caffeine 24 ns and 1 byte per hit, Caffeine keyed by the 128-bit hash (`byBuiltIn`) 57 ns and 35 bytes, the cache 78
  ns and 75 bytes. The largest part of the core's own: every hit looked the key up twice in L1, a quiet `containsKey`
  first (so that Caffeine's stats count an absent key once, in `readThrough`) and then Caffeine's `getIfPresent`. Now
  one `asMap().get`, the hit counted by the core into Caffeine's stats counter as `getIfPresent` counted it, a load in
  flight too (`InternalCore#getIfPresent`, as `getAllPresent` already counted): 57 ns, as fast as the hash alone; the
  core suites and the parity test (stats compared after every call) unchanged. On this CPU hashing is now what a hit
  adds, about 33 ns for a `String` key (XXH3-128 over its chars, no encoding, one `HashValue128` of 32 bytes per call).
  Weighed and left: the hash's result object (hash4j's 128-bit methods all return one, and reimplementing XXH3-128 for a
  fixed format is not worth it); `InternalKey`'s two rare fields (`text`, `hexString`) in a subclass, 8 bytes per hit
  and no time; a numeric key hashed through a `ByteAccess` instead of a new byte array (measured: 4.6 to 4.0 ns and 56
  to 32 bytes per `Long` hash, the same hash on 100,000 random values and the edges; about 1 % of a hit, below the 5 %
  set beforehand). Linux's split (51 ns of the core's own on the fourth run) to be read in the next run, the hit path's
  ratio to plain Caffeine in it;
- **investigated 2026-12-08** (from *Next*, decided with the user 2026-12-08): **MongoDB's propagation.** A write
  reaches another instance in about 1.5 ms at p50 on the Linux baseline, against PostgreSQL's 0.33 ms. Part of it is the
  journal's flush, as change streams deliver only majority-committed writes (nothing to cut: a weaker write concern
  makes delivery about 100 times later, see "Writes that do not wait"); how the change stream cursor waits for the next
  event (its `getMore` round trips and their await settings) and the core's handling may be the rest. Split it the way
  the read was (`MongoReadPathExperimentTest`): commit, cursor wait, delivery to the core, applied in L1; then decide
  whether the adapter has anything to tune. **Investigated 2026-12-08** (`MongoPropagationExperimentTest`: writes as the
  store makes them, majority and journaled, and their events on a plain change stream cursor read with `tryNext()` as
  `MongoWatcher` reads, the cursor awaiting 10, 100 or 1,000 ms per `getMore`; then the same split through two caches;
  locally, MongoDB 9): the event reaches the cursor 17–35 µs after the write returned (p99 about 200–300 µs), whatever
  the await time, so the server wakes the cursor at the majority commit and nothing polls; with `w:1` it comes about 100
  ms later (the journal's commit interval), as `MongoSchema` says. Through two caches the holder drops its copy 86–91 µs
  after the writer's `put` returned, the watcher's hand-off to the cache's worker and L1 about 60 µs of it. So the
  benchmark's propagation, counted from the `put`'s start, is mostly the write itself (600–960 µs locally, about 1 ms on
  Linux: the majority commit and the journal's flush, nothing to cut); after it MongoDB delivers as fast as PostgreSQL
  (about 55 µs on Linux). Nothing in the adapter to tune. Open: Linux's third run left about 500 µs after the `put`'s
  return, not 90; likely the 4 shared cores (the server, the watcher and the worker waking on them), to measure in a run
  with the experiment in the MongoDB group;
- **built 2026-12-08** (planned 2026-12-07, on demand until the user's decision of 2026-12-08: the polled stores were
  the only ones without the per-database sharing every store with a feed has, "Connection sharing"): **one poll per
  table, not per cache**, on MariaDB and MySQL. Before, every cache polled on its own, a statement per second each
  (`ManyCachesExperiment`: 231 store calls/s at 200 caches on MariaDB against 30 on the stores with a feed, about 0.4
  to 0.5 ms of the server's CPU per idle scan, 11 % of a core at 200 caches, 1.1 cores at 200 caches on 10 instances);
  the caches of a table read the same rows by discriminator, so one scan serves them all. Measured after
  (`ManyCachesExperiment`, MariaDB 13, one instance, idle, 60 s): at 200 caches 31 store calls/s (1 scan per second,
  whatever the number of caches; the rest heartbeats and maintenance) and 25 ms/s of the server's CPU, against 231
  calls/s and 111 ms/s before: what PostgreSQL costs (28 ms/s), the stores with a feed's 30 calls/s. Found on the way:
  a store wrapping one of the group's that passes its group on (a decorator forwarding every method, as the
  experiment's counting proxy) was refused by the group's call, and every poll of its cache failed; now scanned on its
  own, through itself (`ChangeScan#changedWithin(Map)`, the contract test
  `a_group_scan_scans_a_wrapping_scan_through_itself`). Found reviewing the change on 2026-12-09, before any nightly ran
  it: the group's call went through the scan of the cache that made the group, also after that cache had closed, so an
  adapter releasing what its store holds on close would have failed every later poll of the others, and the call broke
  `changedWithin(Map)`'s promise that the scan called is among the scans given; now made through a member polled in that
  poll (`InternalPollingTest`, `a_group_outlives_the_store_it_was_made_with`, which fails without it).
  - *SPI* (`ChangeScan`, two defaults, nothing changes for a store using neither): `scanGroup()`, equal for scans one
    call can serve (`null`: polled alone), and `changedWithin(Map<ChangeScan, Duration>)`, each scan's changes by its
    own window in one call (default: each in turn); `PrimitiveStore.changes(List<Head>)` for an adapter building them.
  - *Core* (`InternalPollingStore.PollGroup`): the subscriptions of a group on one schedule, one call per interval,
    its result handed to each, which keeps everything else of its own (its last poll and so its window, its failures,
    its loss after the grace, what it delivered, its resume); reference-counted in a registry, the schedule ending with
    the last close. The key holds what decides when and where a poll runs besides the scan's group: the poll interval,
    the overlap, the store executor and the environment (each by identity but the durations), so caches differing in
    any of them poll apart, one with an executor of its own alone. A scan without a group is a group of one, so every
    polled store runs the shared path. An executor refusing ends the group, as it ended a lone poller.
  - *Adapter* (`JdbcStore`): the group is the data source by identity, the table and the operation timeout; one
    statement, `scanRowsWrittenWithin`'s with the group's discriminators in an `IN` list (the `(discriminator,
    write_time)` index serves one range per discriminator) and the widest window, each store's rows then taken by its
    own window and its control row whatever its write time, handed to every store of a discriminator. The server's
    identity once, checked against every store's: another server answering fails the call as a whole.
  - *Failure:* a failed group call is a failed poll of every member, another server answering a gap for every member,
    the rule of a shared feed connection; a member joined after a failover takes a needless gap, holding nothing.
  - *No setting* (decided 2026-12-07, as for connection sharing): nothing a cache can observe changes.
  - *Tests:* `ChangeScanContractTest` (a group call gives each scan its own rows by its own window, the control row
    whatever its write time; and what the scans give alone) on MariaDB and MySQL, skipped where the fixture's other
    cache is not of the same group (the in-memory store's other cache is another table); `InternalPollingTest` (the
    stores of one table in one call, each its own changes, no poll after the last close; one joining later polled in
    the same call, one leaving not stopping the others; a failed group call a gap for every member); the in-memory
    store's polled profile grouped by table (`InMemoryStore#scanGroup`), so that the property tests, the deterministic
    simulation and every suite on that profile run the shared path; the test stores wrapping a scan
    (`ScanOnlyStore`) forward the group call to their delegates, counting each scan, and take a change of the results
    through a hook both paths use (`scanned`: the simulation's silenced feed). The JDBC suites: MariaDB 13 and MySQL 26
    (latest), MySQL 5.7.29 (oldest), MariaDB 13 with replication and failover;
- **built 2026-12-08** (found by a nightly failure, `InternalPolicyTest#emulated_fixed_expiration_behaves_as_caffeines`,
  decided with the user): the core's work in the background no longer counts as an access of a copy. Its lookups
  (`InternalCore#peek`, `asMap().get`) were reads to Caffeine: a message for a held key (its own echo, late, after a
  later read of another key) moved the copy in the access order, and a revalidation after a gap extended every copy's
  `expireAfterAccess`. Messages, checks and revalidation now read the finished value quietly
  (`InternalCore#heldQuietly`, Caffeine's `getIfPresentQuietly`), `check` takes values, and a future is looked up only
  to remove the copy (`removeHeld`), an access it does not outlive. A load in flight may still be looked up: Caffeine
  times its entry anew when it completes. Rejected: a fix in the test (it would have hidden the gap) and a quiet
  lookup of a future (Caffeine's public API has none for an asynchronous cache);
- **built 2026-12-08** (found by the parity test's policy variants, which were built for it the same day, see "Feature
  parity with Caffeine"): six more calls whose effect on a copy's times differed from Caffeine's. `containsKey`, and a
  `replace(k, old, new)` or `remove(k, value)` without a match, counted as an access (Caffeine leaves the entry as it
  is); `compute`, `computeIfPresent`, `merge` and `replace` returning or putting the same instance did not count as a
  write (Caffeine counts it as an update, its write time and a variable `Expiry` told); and the provisional copy of an
  async load or write, confirmed at the version the store gave it, counted as accessed again. The atomic `asMap()`
  methods now look at the copy quietly and apply what Caffeine's method of the same name does to an unchanged entry
  (`InternalCore.Unchanged`, a rule from the current value: `replace(k, old, new)` writes on a match and does nothing
  otherwise); an install that keeps the copy looks quietly too (`installNow`). A write that reached no store moves the
  copy's write time in Caffeine's sense only (`InternalValue#writtenAt`), not the time the store's maximum age counts
  from (`installedAt`), so no copy outlives its row; a confirmed provisional copy takes over its predecessor's times
  (`InternalValue#succeeding`). The variable variant (a user's `Expiry`) found two more: the core's own lookups
  (`peek`) reached the user's `Expiry` as reads (a refresh's lookup of the refreshed copy), now quiet to L1's expiry
  altogether (`InternalExpiry#expireAfterRead` leaves the copy's times while `InternalCore.peeking()`), the one call
  that reads, `putIfAbsent` of a present key, reading for real (Caffeine asks `expireAfterRead` there too); and an
  `AsyncCache.put` of a completed future over a held value asked `expireAfterCreate`, as the future the core holds
  until the store gave the write its version completes later and Caffeine times a late completion as a create, where
  Caffeine's own put updates at once: the time the replaced entry had left, read quietly before the put, now makes it
  `expireAfterUpdate` (`InternalValue#updating`);
- **built 2026-12-07** (measured on the Linux baseline, decided with the user): a MariaDB or MySQL batch of advancing
  writes (`putAll`, `invalidateAll` of keys) is a transaction of three statements per chunk (1,000 rows or 1 MB of keys
  and values) instead of a primitive per key, each committed and flushed by itself (`JdbcStore#write`): the stored
  versions read first, outside the transaction (an equal or larger one refuses, as the primitive does, and stays
  refused, as versions only grow); then one `INSERT ... ON DUPLICATE KEY UPDATE`, every column guarded by `version <`
  the proposed one, version assigned last; then the versions read again in the transaction, a row carrying the write's
  version having taken it (the update count cannot tell an insert from a refusal with found rows, the drivers'
  default). The first read sits outside the transaction because MariaDB's `innodb_snapshot_isolation` (on in MariaDB
  13) fails an upsert on a row changed after the transaction's snapshot (1020, found by the concurrent batch test;
  now also classified as rolled back, retryable). The proposed row is named by a row alias on MySQL 8.0.19 and later
  and by `VALUES(column)` elsewhere (MariaDB's own form; deprecated on MySQL since 8.0.20), from the server's version
  at the schema's check (`Dialect#rowAlias`; a failover never goes to an older MySQL), so that no server runs a
  deprecated form. Single and conditional writes keep the primitives (a put of a held key is one statement already).
  `putAll` of 100 on Docker Desktop: MariaDB 13 42.4 → 2.7 ms, MySQL 26 72.6 → 4.0 ms. New contract tests for every
  store: a batch of advances mixing smaller, equal and larger stored versions, a new key and a tombstone; one beyond
  the chunks by count and bytes (1,500 rows, 3 MB); six concurrent batches on the same keys ending at the largest
  version, its writer told so. Verified: the store contract on MariaDB 13, 11 and 10.2.31, MySQL 26 (both drivers),
  8.0.19 and 5.7.29 (8.0.11 does not run on ARM), the new tests on PostgreSQL 18, MongoDB 9, Redis 8 and in memory,
  Error Prone;
- **built 2026-12-07** (found with `ManyCachesExperiment`, decided with the user, the first step before "One poll per
  table, not per cache"): a MariaDB or MySQL poll is one statement instead of two. `JdbcStore#scanRowsWrittenWithin`
  read the clock and the server's identity first (`SELECT UTC_TIMESTAMP(6), @@server_id`), then scanned from that
  time; with 200 idle caches the two statements per poll were 400 of MariaDB's 430 statements/s. Now the window starts
  at the statement's own reading of the clock (`DATE_SUB(UTC_TIMESTAMP(6), INTERVAL ? MICROSECOND)`, constant within a
  statement), and the server's identity comes in a last row of its own (`UNION ALL SELECT NULL, …, @@server_id`), so
  that a scan finding no change still reports it; that row is told by its NULL id, not its position. The failover
  check is unchanged, made after the scan instead of before it. Verified: MariaDB 13 latest and its replication with
  failover, MariaDB 10.2.31 (the oldest on ARM), MySQL 5.7.29, MySQL 26 latest and its replication through MariaDB
  Connector/J (the failover detected as before), Error Prone;
- **built 2026-12-07** (found with the Sentinel outage test below, decided with the user): a Lettuce client whose
  command timeout is no longer than the feed's block time (1 s) no longer fails the feed's reads. Lettuce times a
  command out by the connection's own setting, the client's, before the bound `LettuceConnection` keeps (the cache's
  timeout plus the block time), so a read finding nothing for a second failed as a timeout: the delivery reported
  lost, resumed and a gap revalidated every few seconds while nothing was written (the tests' clients of Sentinel and
  of a cluster, at 1 s). Correct, but noise and needless store reads. Now a blocking command raises the timeout of
  its connection beyond that bound (`LettuceConnection#outlast`, on every command, as a connection opened anew has
  the client's again), and in a cluster also of the node connection the command is routed to (the slot's primary,
  by host and port), which times it out by its own setting; both are the reader's own. Chosen over a block time
  below the client's timeout (more reads while idle, and a timeout of milliseconds would still fail them) and a
  warning (the noise stays). Jedis and Redisson were not affected: their blocking reads already wait the block time
  out. Tested by `RedisChangeFeedContractTest#a_client_timing_out_within_the_block_time_reads_a_quiet_stream_without_a_loss`
  (a client at 500 ms, five quiet seconds, per library on a single server and a cluster), which failed for Lettuce
  on both before. The README's Lettuce note says so;
- **explained 2026-12-07** (from *Watch*): the Sentinel outage test
  `LettuceOutages.a_paused_store_starts_the_cache_without_it_which_connects_once_it_answers`, failed in the nightly on
  Valkey 7.2 (2026-11-24) and Valkey 9 (2026-12-02) and once locally on Redis 8: the test's error, not the cache's.
  Pausing every container for a second sets off a failover once Sentinel runs again (down-after one second), and
  Sentinel turns the old primary into the new one's replica only about ten seconds later: meanwhile both take writes.
  The other instance's put went to the old primary, was acknowledged, and was lost in its resynchronisation, as Redis
  replicates asynchronously; the store kept "stored", both caches converged on it (the other dropping its lost write at
  its next check), and the test waited a minute for the lost change to reach the started one. What hid it: the failure
  described the row under the key (`…:r:held`), which never exists, where rows are stored under the key's hash, so
  every failure showed both nodes without the row and read as a cache serving a value its store had lost. Found by
  looping the test on Valkey 9 beside a second loop as load (1 failure in about 40 runs, the code before 2026-12-04's
  heartbeat rule failing as often) with the checks' reads logged: every check read the stored value. Fixed in the
  tests: the description hashes the key (`RedisOutage#describe`), and `Outage#awaitSettled` waits after each pause,
  and before it once the value is put, for one primary as Sentinel names it, its replica in sync, for two seconds on
  end (`RedisSentinel#awaitSettled`; nothing to wait for in a cluster). Found with it: a Lettuce client timing out
  the feed's blocking read (built the same day, see above);
- **built 2026-12-05** (decided with the user the same day, from the Hibernate design): an `invalidateAll` during a
  load counts as a removal of the key (see "Narrowing the race by the epoch" in "`invalidateAll` by the store's
  time"). Loads, refreshes, bulk loads and the atomic map methods compare a count of clears (`InternalCore#clears`)
  before their conditional write and take the conflict path when it moved; the race with an `invalidateAll` narrows
  from the whole load to the delivery delay, a store round trip for this instance's own, closed only by option C.
  Three designs failed a test on the way: the core's epoch as the count (parity tests), loads taking the clear lock
  without waiting and loading again when refused (the model checker's livelock), and answering uncached when refused
  (the linearizability stress test). The README's caveat narrowed with it;
- **built 2026-12-04** (decided with the user, before its first release): the expiry per entry renamed to
  `DistributedExpiry` (and `InternalDistributedExpiry`, `InternalLinearizabilityDistributedExpiryTest`), and its
  methods no longer told a current time: `expireAfterCreate(key, value)`, `expireAfterUpdate(key, value,
  currentDuration)`, `expireAfterRead(key, value, currentDuration)`. Why the name: it works everywhere only (it goes
  with `expireEverywhereAfter`, never with `expireStoreOnlyAfterWrite`), so "Store" pointed at the wrong mode;
  `DistributedExpiry` is Caffeine's `Expiry` for the distributed cache, as `DistributedCache` and `DistributedPolicy`
  are. "Everywhere" stays in the configurer's names, where the modes are told apart, and the methods keep Caffeine's
  names, as the type says where. Why without the time: Caffeine's `currentTime` is its ticker, comparable within one
  JVM, while the result here applies to every instance; a deadline kept in nanoseconds on one instance means nothing on
  another, and fixed points in time come from a clock of the user's (the Javadoc shows `Duration.between`). The cache
  counts the duration from the write or read it decides anyway. `InternalSimulationTest`'s test of the time told went
  with it. For the release notes: nothing, as the type was not released;
- **built 2026-12-04** (a review of the whole expiry feature with the user, after the rename; the mechanics found
  sound: the touch sends what is left of the latest read's extension, so the store does not overshoot; the outer bound
  holds for copies; `Store#touch` is in the store contract): (1) the bound for short durations corrected in
  `DistributedExpiry`'s Javadoc and above, about two seconds, not one (the keys due are collected once a second, so
  half the duration must cover that second and the call; early only). (2) The failover renewal tests (Redis Sentinel,
  MongoDB) killed the primary at three seconds, tuned for the old timing; the renewal now goes out at the check about
  three seconds after the write, so it had often landed before the failover: killed at two and a half, between due and
  sent. (3) A lifetime from creation checked mechanically: `InMemoryTable` notes an update that replaced a value live by
  its own time and ended later (`takeLaterEnds`), and the property test's deterministic `creating` variant fails on one
  beyond the clock's resolution; the other oracles cannot see it, as the row and every copy agree on the longer time.
  It found a defect at once, there since the expiry per entry: an explicit `refresh(key)` reads the store only for the
  version (refresh rule 1) and wrote the reloaded value as a creation, so a refresh of a key whose row held a value
  restarted its lifetime from creation (the refresh of a held copy in the background decided right). Now it decides on
  the row it read: an update with what is left of the row's time where the row holds a value
  (`InternalCoreTest#an_explicit_refresh_updates_a_value_the_store_holds`, on an instance holding no copy and on the
  holder).
  (4) An expiry failing on a write documented and tested
  (`InternalCoreTest#an_expiry_failing_on_a_write_fails_the_write_and_changes_nothing`): the caller gets the exception
  before anything is sent, nothing changes, no key stays reserved. (5) The messages naming the user's expiry say
  `DistributedExpiry` now. Left for the metrics review: a gauge of the keys awaiting renewal;
- **built 2026-12-04** (the metrics review, decided with the user, the item "The metrics as users expect them"): the
  Micrometer binder binds from what a user watches, not from what the core counts, the rule "every count has a meter"
  relaxed into a decided list (`DistributedCaffeineMetricsTest#every_count_has_a_meter_or_is_kept_for_diagnosis`).
  Always: the state and the store's size (gauges), the store's calls (timers), hits and misses in the store, the
  source's loads, failures and guard openings, unreadable rows, clocks ahead. Only where the cache was built with the
  feature, so that none stays zero for good: the messages, dropped copies, gaps and interruptions with distribution,
  the population's reads in `UPDATE` mode, negative hits with negative caching, maintenance by kind with an expiry or a
  maximum size, renewals and the expiry's reads with a `DistributedExpiry`. Without a meter, read from
  `distributedStats()`: unconditional and conditional writes, conflicts, version refusals, unknown outcomes, refused
  calls, ignored messages, revalidations, uncached loads (they explain why, nobody alerts on them; Micrometer's Caffeine
  binder, Hazelcast's and Redisson's offer nothing like them). New: `cache.interruptions` tagged by `cause`, `lost`
  (the feed reported it) or `silent` (the heartbeat found it, also its checks refused; `DistributedStats#silenceCount`),
  as the two point at different troubles (a network broken, a connection left hanging); `DistributedPolicy`'s
  `distributionMode()` and `negativeCaching()`, read-only, for the binder and for inspection. Not built: a gauge of the
  keys awaiting renewal (a diagnostic value behind new API, no measured need; additive if asked for). Not released
  before, so no dashboard breaks;
- **built 2026-12-02** (asked by the user: where are `ThreadLocal`s, and do they trouble virtual threads): the four
  (`InternalCore.LOADING`, `InternalCore.PEEKING`, `InternalClearLock.holds`,
  `CaffeineConfigurer.CREATED_STATS_COUNTER`) are correct on virtual threads, a value per virtual thread, never pinning;
  those kept per thread allocate once per virtual thread, freed with it. The trouble was beside them: a virtual thread
  blocked inside a monitor, or waiting to enter one, pins its carrier on Java 21 to 23 (JEP 491 lifted it in 24), and
  three monitors were held or waited on across a store's round trip. `InternalClearLock` (the atomic methods waiting for
  an `invalidateAll`, each for its store call, through `wait`), `LettuceConnection` (a connect under the lock, up to the
  connect timeout, every command waiting to enter) and `InternalPollingStore`'s poller (a poll's query under the
  monitor, on the store executor, which may run on virtual threads): each on a `ReentrantLock` now, the same scope and
  behaviour, waits uninterrupted as before. Lincheck models it correctly (the `invalidateAll` linearizability's model
  checking in full, the interleavings with `invalidateAll`), unlike `ReentrantReadWriteLock`, which it took for hung
  once Caffeine locked inside it. The other monitors change state only, or run on the adapters' own platform threads.
  `InternalVirtualThreadsTest` (Java 21 and later): atomic methods racing `invalidateAll` on virtual threads with a slow
  store, none hanging, no pinning in the cache's code by JFR's `jdk.VirtualThreadPinned` (class loading left out, which
  pins on every version). Not verifiable here: the pinning itself, which shows on Java 21 to 23 only (installed: 25; the
  nightly runs 17);
- **built 2026-11-24** (nightly 45374218328): `redis:8` became 8.12.0 that morning, which refuses cluster mode without
  `tls-cluster` unless `cluster-bus-port-protected-mode no` (a fatal configuration error, the container exiting);
  `RedisCluster` (tests) passes the option from 8.12 on, probed per image by `--version`, as older Redis and Valkey
  refuse it. The local matrix had passed on a cached 8.10.3: floating tags are pulled once per test JVM since
  2026-12-02 (`FloatingTagPullPolicy`);
- **built 2026-12-02** (decided the same day, before `DistributedExpiry`, so that it lands on them): the names of the
  store's expiry settings, Caffeine's with the scope in them. `withMaximumAge(Duration)` became
  `expireEverywhereAfterWrite(Duration)`, `withMaximumAge` with the switch `withMaximumAgeForStoreOnly()` became
  `expireStoreOnlyAfterWrite(Duration)`, the policy view `maximumAge()` (`MaximumAge`, `get`/`setMaximumAge`) became
  `expireEverywhereAfterWrite()` and `expireStoreOnlyAfterWrite()` (`FixedExpiry`, `get`/`setExpiresAfter`, as
  Caffeine's `FixedExpiration`), and `maximumAgePerEntry()` (`MaximumAgePerEntry`) became `expireEverywhereVariably()`
  (`VariableExpiry`, as Caffeine's `VarExpiration`); `withMaximumAgePerEntry(fn)` stays until `DistributedExpiry`
  replaces it with `expireEverywhereAfter(DistributedExpiry)`, so that it is not renamed twice. Why: the words were
  split (a "maximum age" set, values counted as "expired", a per-entry type named `DistributedExpiry`), Caffeine's names
  are known, and "Everywhere" says what tells them apart from the copies' own expiry (the store's row and every copy, at
  the latest; a shorter Caffeine expiry still drops a copy earlier). "AfterWrite" for the fixed time, as Caffeine's:
  every write sets the same time, creation or update alike, where `DistributedExpiry` needs `expireAfterCreate` and
  `expireAfterUpdate` apart, as Caffeine's `Expiry` does. "StoreOnly" rather than "InStore", which could read as "in the
  store too", the opposite of "Everywhere" in one word. A method with the duration rather than a switch
  (`expireStoreOnly()`): a switch beside `expireEverywhereAfterWrite` contradicts it and needs it to mean anything, and
  its runtime view would be returned as `expireEverywhereAfterWrite()` where it is not everywhere; Caffeine's switches
  (`recordStats()`, `weakKeys()`) turn on features of their own, none changes another setting. Rules: at most one of the
  three expiries per cache, refused when the second is set, naming both (the build's checks for the store only lost
  "requires an age" and "not per entry", which cannot happen any more); `expireStoreOnlyAfterWrite` keeps its
  requirements (distribution, at least five heartbeat intervals); a method mirroring a Caffeine setting takes Caffeine's
  form without `with`, the store's own settings keep it (`withMaximumSize` stays: it bounds the store only). The prose
  says "the store's expiry", in the Javadoc, the README and the Spring README, and the meters' descriptions "expired
  in the store"; `expiredCount()` and the meters' names fit already. The core keeps its internal names (`maximumAge`,
  `maximumAgeForStoreOnly`) and the SPI its "maximum age" of a row. Rejected before (see "The configuration kept"):
  the store in Caffeine's vocabulary, as `expireAfterWrite` capping every copy would mean more than in Caffeine;
  "Everywhere" in the name says exactly that, and the views are types of their own, so no method throws.
  `DistributedCaffeineTest` (each pair of the three, either order and twice, by message), `InternalPolicyTest`,
  `InternalRefillTest` and `InternalPathParityTest` (the store only through its own method). For the release notes:
  the renames above, a break before 1.0.
