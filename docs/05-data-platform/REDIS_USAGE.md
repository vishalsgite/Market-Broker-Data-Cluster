# Redis Usage — Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service)

> Grounded in the only three source files that reference Redis in this codebase (confirmed by grepping for
> `RedisTemplate`, `StringRedisTemplate`, `@RedisHash`, and `RedisRepository` across
> `src/main/java/com/marketdata`):
> [`config/redis/RedisConfig.java`](../../src/main/java/com/marketdata/config/redis/RedisConfig.java),
> [`persistence/writer/RedisQuoteCacheWriter.java`](../../src/main/java/com/marketdata/persistence/writer/RedisQuoteCacheWriter.java),
> and
> [`observability/tracing/NumericTraceIdAllocator.java`](../../src/main/java/com/marketdata/observability/tracing/NumericTraceIdAllocator.java).
> There is no Spring Cache (`@Cacheable`/`@EnableCaching`) usage, no Redis-backed session store, and no
> Redis-backed rate limiter anywhere in the codebase — Redis is used for exactly the two purposes below.

## 1. Connection configuration

`RedisConfig` configures a single Lettuce connection factory and a single generic `RedisTemplate<String, Object>`:

| Setting | Value | Source |
|---|---|---|
| Host/port | `spring.data.redis.host` (default `localhost`) / `spring.data.redis.port` (default `6379`) | `RedisConfig` |
| Password | `spring.data.redis.password` (optional, blank = no auth) | `RedisConfig` |
| Connection pool | Lettuce pooling: `maxTotal=32`, `maxIdle=16`, `minIdle=4` | `RedisConfig` |
| Command timeout | 2000 ms | `RedisConfig` |
| Key serializer | `StringRedisSerializer` | `RedisConfig` |
| Value serializer | `GenericJackson2JsonRedisSerializer` (uses the app's shared Jackson `ObjectMapper`) | `RedisConfig` |

A second, separate `StringRedisTemplate` (Spring Data Redis's own auto-configured bean, not defined in
`RedisConfig`) is used directly by `NumericTraceIdAllocator` for its plain string counter operations.

## 2. Usage 1 — Latest-quote cache (`RedisQuoteCacheWriter`)

**Purpose:** a two-tier (L1 in-process + L2 Redis) cache of the latest `QuoteSnapshot` per instrument, used to
serve fast quote reads without hitting Postgres, while tolerating a Redis outage gracefully.

**Key naming pattern:**

| Key shape | When used |
|---|---|
| `mds:quote:<canonicalInstrumentId>` | When the Phase 1 canonical-mapping resolver has resolved a canonical id for the tick's provider token. |
| `mds:quote:token:<instrumentToken>` | Fallback, when no canonical id is resolvable (mapping-cache miss) — "a mapping-cache miss must never block or drop a quote update," per the class Javadoc. |
| `mds:quote:...:ts` | A companion key holding the epoch-millis timestamp of the stored quote, used for the atomic out-of-order check (see below). |

**TTL:** `QUOTE_TTL = Duration.ofHours(18)` — applied to both the data key and its companion `:ts` key, set via
the Lua script's `SET ... EX <seconds>` (18 hours ≈ one full trading day plus buffer, so a quote naturally
expires rather than growing unbounded, even if a provider stops sending updates for an instrument).

**Write path:**
1. An in-process `ConcurrentHashMap<Long, QuoteSnapshot>` (L1) is updated first via a lock-free
   `merge()` compare-and-swap: an incoming update is rejected if its `lastUpdated()` timestamp is not strictly
   after the currently cached value's timestamp.
2. If accepted, the L2 Redis write is dispatched **asynchronously** on a virtual-thread executor — the tick
   ingestion hot path never blocks on Redis latency or availability.
3. The L2 write itself is a single atomic Lua script (`CAS_SCRIPT`) executed via `EVAL`, performing a
   GET-compare-SET in one round trip: it rejects the write (returns `0`) if the stored timestamp is already
   `>=` the incoming one, otherwise it `SET`s both the timestamp and data keys with the shared TTL in one
   call. This avoids a GET-then-SET race window across concurrent writers for the same key.

**Read path (`getLatestQuote`):** checks L1 first; on an L1 miss, falls back to a Redis `GET` for the
**token-namespaced** key only (`mds:quote:token:<instrumentToken>`) — the code comment explicitly notes this
cannot find canonical-id-namespaced L2 entries, since no canonical-id-aware read caller exists today. A
successful L2 hit is promoted back into L1.

**Failure handling:** Redis read/write failures increment metrics
(`incrementRedisQuoteWriteFailures`/`incrementRedisQuoteStaleRejected`/`incrementRedisQuoteWrites`) and are
logged at `WARN`, throttled to at most once per 30 seconds (`FAILURE_LOG_THROTTLE_MILLIS`) to avoid log
flooding during a sustained outage. This describes legacy quote projection only. Managed quote reads must withhold an unverifiable latest value, including after a cache restart, until the authorized state is established again. The trace allocator below has a separate dependency on Redis.

**Value shape:** `QuoteSnapshot` objects, serialized via the shared `GenericJackson2JsonRedisSerializer`
(standard JSON with embedded type metadata, as configured in `RedisConfig`).

## 3. Usage 2 — Distributed numeric trace-ID allocator (`NumericTraceIdAllocator`)

**Purpose:** allocate globally-unique, purely numeric 10-digit trace identifiers across multiple service
instances, without a central coordinator other than Redis itself.

**Key:** a single fixed key, `market-platform:trace-id-counter:v1` (`COUNTER_KEY`). **No TTL** — this is a
persistent, ever-increasing counter, not a cache entry.

**Mechanism:**
- Each instance uses Redis `INCRBY` on the persistent counter. The range size is `marketdata.ingestion.trace-range-size`, default 16384 and allowed from 2 to 1048576. Unused IDs can be skipped at restart. Never reset this key or roll it back across deployments. Each live allocator rejects a range that overlaps its own previous reservation. This local guard cannot detect all counter loss across processes.
- At half a range remaining, the allocator requests one subsequent range on a virtual thread. Allocation stays serialized and only returns positive IDs from confirmed reservations up to 9,999,999,999. A failed refill can be retried after `marketdata.ingestion.trace-retry-ms` (default 1000 ms). When exhausted, callers wait at most `marketdata.ingestion.trace-wait-ms` (default 2000 ms) on the single refill once inside the allocator lock. Both settings must be between 1 and 60000 ms. Other callers can still queue behind the synchronized method.
- Short coordination outages consume previously reserved numbers. Cold start, sustained outages and namespace exhaustion can still prevent intake before durability. An unsuccessful reservation must never mint a fallback trace number. See the [Kite lane diagnostics](../09-operations/CONFIGURATION_REFERENCE.md#kite-ordering-and-refusal-diagnostics).
- `isValid(String)` is a static helper validating the 10-digit numeric format, usable by any consumer that
  receives a trace id without needing a Redis round trip.

**This is the only Redis-backed ID-allocation/counter mechanism in the codebase** — it is not used for rate
limiting (no token-bucket/sliding-window Redis keys exist anywhere in the source).

## 4. What Redis is explicitly NOT used for

Based on the grep across the full source tree, Redis in this service does **not** provide:

- **Kite session storage** belongs to BSS's dedicated PostgreSQL schema. S1 keeps a bounded in-memory consumer cache.
  is the system of record for auth sessions; no `spring-session-data-redis` usage was found.
- **Rate limiting** — `HistoricalRateLimiter` and `ProviderRateLimitPolicy`/`DhanRequestRateLimiter` exist in
  the codebase but do not reference Redis in their imports; they appear to be in-process rate limiters, not
  distributed ones.
- **General-purpose application caching** — there is no `@Cacheable`/`@CacheEvict`/`@EnableCaching` usage
  anywhere in the source tree.
- **Pub/Sub or streaming** — no `RedisMessageListenerContainer`, `StreamOperations`, or similar Redis
  Streams/Pub-Sub usage was found; all cross-service eventing in this codebase goes through Kafka.

## 5. Known issues / open items for the known-issues register

- **No explicit TTL/expiry on the trace-ID counter key** (`market-platform:trace-id-counter:v1`) — by design
  (it must persist indefinitely as a monotonic counter), but this means a Redis instance reset/flush would
  restart reservations from 1 and could reissue previously used trace IDs. The existing in-process
  high-water check detects local overlap. A fresh process has no prior local range to check. Retain the
  original coordination data and fence issuers on suspected counter loss.
- **Canonical-id-namespaced L2 quote cache entries (`mds:quote:<canonicalInstrumentId>`) are currently
  write-only from the read side** — `getLatestQuote`'s Redis fallback only ever reads the
  `mds:quote:token:<instrumentToken>` key shape; a canonical-id-keyed entry written to L2 can only ever be
  served again via the L1 cache (same process), not via a cross-instance L2 read keyed by canonical id. This is
  explicitly called out in the code's own comment as "no caller today," but it means any future caller
  attempting a canonical-id-based cross-instance quote lookup would need new code, not just a new call site.
- **No connection-pool metrics or health-check wiring is visible in `RedisConfig`** beyond the pool-size
  settings themselves; Lettuce's own auto-reconnect is relied upon implicitly (per `RedisQuoteCacheWriter`'s
  class Javadoc) rather than any explicit circuit breaker around Redis calls.
