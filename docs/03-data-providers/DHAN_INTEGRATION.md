# DhanHQ Integration Reference

Dhan is off by default. Follow the [DHAN-03 activation guide](../verification/VYT-E2E-DHAN-03/03-CONFIGURATION-AND-ACTIVATION.md) for the explicit Java route, entitlement checks and specialist products. Kite remains the default. The independent historical switch is `marketdata.provider.historical-selection=dhan`.

## 1. Capabilities summary

| Capability | Status | Evidence |
|---|---|---|
| Live WebSocket connection/session management | Supported | `DhanWebSocketConnectionManager`, `JavaNetDhanWebSocketClient` |
| Live binary decoding | Java, offline | DhanGateway, NativeSemantics and NativeWire |
| Feed Disconnect (error) decoding | Supported (Java) | `DhanFeedDisconnect.java` |
| Historical daily/intraday candles | Supported | `DhanHistoricalClient.java` (`POST /v2/charts/historical`, `POST /v2/charts/intraday`) |
| Historical rolling ATM-relative options (`/v2/charts/rollingoption`) | Supported (request/response client) + durable ingestion orchestration (Batch 4 / Task 2.1-2.4) | `DhanRollingOptionClient.java`, `historical.rollingoption` package |
| Exact-contract (expired option) historical data | **Blocked by design** — explicit source guard rejects it | `DhanHistoricalClient.fetchCandles()` expired-contract check |
| Instrument master (scrip master CSV) | Supported | `DhanInstrumentProvider`, `DhanScripMasterParser` |
| Auth | Static access token + client ID (no OAuth) | `DhanAuthServiceImpl` |

## 2. Authentication

MBDC consumes an externally authorized Dhan session. `DhanAuthService`
(`../../src/main/java/com/marketdata/auth/service/DhanAuthService.java`) and its impl
`DhanAuthServiceImpl` document and enforce a static-credential model:
- `getAccessToken()` / `getClientId()` return the configured values only if non-blank and
  whitespace-free; `hasUsableCredentials()` requires both.
- `markCredentialsRejected()` records a rejection and logs that the static token must be
  manually regenerated in Dhan's web console — **the application cannot refresh it itself**.
- REST calls: the token is sent via `DhanHistoricalHttpTransport.post(endpoint, accessToken, body)`
  (`../../src/main/java/com/marketdata/historical/dhan/DhanHistoricalHttpTransport.java`).
- WebSocket calls: the token and client ID are placed directly in the connection URL query string
  (`token`, `clientId`, `authType=2`) by `JavaNetDhanWebSocketClient.buildConnectUri()`
  (`../../src/main/java/com/marketdata/connectivity/websocket/JavaNetDhanWebSocketClient.java`),
  which deliberately avoids logging the full URI since it embeds the token.

### Configuration properties (`marketdata.provider.dhan.*`)

| Property | Env var | Default | Purpose |
|---|---|---|---|
| `enabled` | — | `false` | Historical client switch. Live selection uses `live-selection` and `live-feed-enabled`. |
| `access-token` | `DHAN_ACCESS_TOKEN` | — | Static access token (no refresh mechanism) |
| `client-id` | `DHAN_CLIENT_ID` | — | Dhan client ID |
| `timestamp-unit` | `DHAN_TIMESTAMP_UNIT` | — | `SECOND` or `MILLISECOND` — historical response epoch unit |
| `timestamp-epoch` | `DHAN_TIMESTAMP_EPOCH` | — | `UNIX_1970` or `EPOCH_1980` |
| `intraday-end-boundary` | `DHAN_INTRADAY_END_BOUNDARY` | — | Whether the intraday `toDate` is inclusive/exclusive |
| `request-timezone` | `DHAN_REQUEST_TIMEZONE` | — | Zone used to format request dates |
| `max-requests-per-second` | `DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND` | `0` | Historical REST rate limit (`DhanRequestRateLimiter`) |
| `live-feed-enabled` | `DHAN_LIVE_FEED_ENABLED` | `false` | Gate for the live WebSocket adapter |
| `websocket-url` | `DHAN_WEBSOCKET_URL` | `wss://api-feed.dhan.co` | Live feed endpoint |
| `max-websocket-connections` | `DHAN_MAX_WEBSOCKET_CONNECTIONS` | `5` | Dhan's documented per-user WS connection cap |
| `max-tokens-per-connection` | `DHAN_MAX_TOKENS_PER_CONNECTION` | `5000` | Dhan's documented per-connection instrument cap |
| `subscription-mode` | `DHAN_SUBSCRIPTION_MODE` | `QUOTE` | `TICKER` (RequestCode 15) / `QUOTE` (17) / `FULL` (21, depth+OI) |
| `instruments-url` | `DHAN_INSTRUMENTS_URL` | `https://images.dhan.co/api-data/api-scrip-master.csv` | Scrip master CSV source |

## 3. Live WebSocket protocol and tick handling

- `JavaNetDhanWebSocketClient.connect()` builds the WS URL with token/clientId/authType query
  params and attaches `DhanWebSocketFrameListener`.
- `buildInstrumentMessages()` emits JSON subscribe/unsubscribe messages with `RequestCode`,
  `InstrumentCount`, and an `InstrumentList` of `{ExchangeSegment, SecurityId}` entries, batched at
  **100 instruments per message**. Request codes map from `DhanSubscriptionMode`:
  TICKER=15, QUOTE=17, FULL=21 (unsubscribe uses the mode's corresponding unsubscribe code).
- `DhanWebSocketConnectionManager` (`../../src/main/java/com/marketdata/connectivity/manager/DhanWebSocketConnectionManager.java`)
  creates the configured number of connections only when `live-feed-enabled=true`; `subscribe()`
  allocates instruments across connections up to `max-tokens-per-connection`, throwing
  `IllegalStateException` if aggregate configured capacity (`connections × tokens-per-connection`)
  is exceeded. It replays subscriptions after reconnect, schedules reconnects via the shared
  `ReconnectManager`, and suspends connections on non-retryable Feed Disconnect reasons.

### Java operational receiver

DhanWebSocketFrameListener forwards reassembled packets to DhanGateway on the selected route. NativeSemantics supplies the common wire traversal. Typed evidence and raw packets commit with an outbox intent. The live selector excludes the Rust shadow sidecar. A separate subscription carries each specialist channel. The [current capability matrix](../verification/VYT-E2E-DHAN-03/02-PROVIDER-CAPABILITY-MATRIX.csv) lists the distinct outputs.

### Feed Disconnect (error) decoding

`DhanFeedDisconnect` (`../../src/main/java/com/marketdata/connectivity/dhan/DhanFeedDisconnect.java`)
models response code `50`: a 10-byte minimum packet; the disconnection reason is a little-endian
`int16` at bytes 8–9. Documented reason codes include:

| Code | Meaning | Non-retryable? |
|---|---|---|
| 800 | Internal Server Error | No |
| 804 | Instrument subscription limit exceeded | Yes |
| 805 | Too many requests/connections | Yes |
| 806 | Data APIs not subscribed | Yes (auth) |
| 807 | Access token expired | Yes (auth) |
| 808 | Client ID or access token invalid | Yes (auth) |
| 809 | Access token invalid | Yes (auth) |
| 810 | Client ID invalid | Yes (auth) |
| 811–814 | Invalid expiry/date/security-id/request | No |

Non-retryable reasons (804–810) suspend the connection for operator action instead of
auto-reconnecting; reasons 806–810 additionally mark the static Dhan token as rejected via
`DhanAuthServiceImpl.markCredentialsRejected()`.

**Caveat:** `../DHAN_ENDPOINT_VALIDATION_REPORT.md` states Dhan's live WebSocket protocol has not
been verified against a live production feed in this project to date (no credentials were
available during that investigation) — treat the above as a code-level/documented-protocol
description, not a production-feed-verified one.

## 4. Historical data

Client: `DhanHistoricalClient` (`../../src/main/java/com/marketdata/historical/dhan/DhanHistoricalClient.java`),
active only when `marketdata.provider.historical-selection=dhan`.

| Endpoint | Purpose | Request fields |
|---|---|---|
| `POST /v2/charts/historical` | Daily candles | `securityId`, `exchangeSegment`, `instrument`, `fromDate`, `toDate`, optional `oi` |
| `POST /v2/charts/intraday` | Intraday candles | Same + `interval` (minutes) |

Behavior:
- Supported intervals: `MINUTE`(1), `FIVE_MINUTE`(5), `FIFTEEN_MINUTE`(15), `SIXTY_MINUTE`(60),
  `DAY`. **Dhan's documented 25-minute interval is not supported** by this client.
- Intraday requests are chunked at 90 days per call (`MAX_INTRADAY_REQUEST`) — an **implementation
  choice** in this codebase, not a confirmed Dhan-imposed limit.
- `continuous=true` (continuous-contract) requests are explicitly rejected
  (`HistoricalClientException("Dhan historical continuous-contract requests are unsupported")`).
- Daily requests must be date-aligned (midnight-to-midnight); intraday boundaries must have
  whole-second precision.
- Rate limiting via `DhanRequestRateLimiter.acquire()/release()` — a single shared `@Component`
  bean (Batch 4 / Task 2.5) bounding both `DhanHistoricalClient` and `DhanRollingOptionClient`
  under one `max-requests-per-second` budget, not two independent limiters; retries up to 2 times
  (100ms, then 200ms delay) for retryable `DhanHttpException`s; HTTP 429 is mapped to a
  rate-limited `HistoricalClientException`.
- Response validation (`mapResponse()`): rejects inconsistent array lengths, duplicate/out-of-order
  timestamps, negative prices/volume, and missing OI when `fetchOpenInterest=true`.

### Fixed-contract vs. ATM-relative rolling options — verified distinction

`../DHAN_HISTORICAL_API_COVERAGE.md` and `../EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` document four
distinct historical-options dataset shapes and conclude, for Dhan specifically:

1. **Exact-contract (already-expired option by its own security ID)**: Dhan's OpenAPI spec for
   `POST /v2/charts/historical` does not itself forbid an expired `securityId` in the request
   schema — but this repo's **instrument-mapping layer blocks it architecturally**: the only
   Dhan scrip-master sync path (`DhanInstrumentMappingSyncService.sync()`, backed by
   `DhanInstrumentProvider` hitting `instruments-url`) ingests only Dhan's **current, live** scrip
   master snapshot; there is no historical scrip-master archive, so an expired contract's
   `securityId` cannot be resolved once it drops out of the live file. **Verified in current
   source**: `DhanHistoricalClient.fetchCandles()` contains an explicit guard — for `CE`/`PE`/`FUT`
   instrument types with an `identityExpiry()` before the current date, it throws
   `HistoricalClientException("Dhan historical expired-contract requests are not supported")`
   before ever calling the API.
2. **ATM-relative rolling options** (`/v2/charts/rollingoption`, selecting expiry by relative
   ordinal + a strike band around ATM rather than an absolute strike): this is Dhan's documented
   mechanism for retrieving *some* historical options data despite gap #1. **Batch 4 (Task
   2.1-2.4)**: `DhanRollingOptionClient` (verified against the official `dhanhq` Python SDK's
   `expired_options_data()`, see `RollingOptionDataField`'s javadoc) now implements the request
   mapping/response parsing for this endpoint, and a dedicated orchestration/persistence pipeline
   (`historical.rollingoption` package, below) durably ingests, archives and reconciles its
   output. This remains a structurally distinct, non-canonical-identity dataset (see
   `RollingOptionObservation`'s javadoc) — it is never merged into exact-contract candle storage.
3. **Retained chain snapshots** can be queried in V61 from acquisition onward. Past ladders before collection remain unavailable.

**Net effect**: today, this service can fetch ordinary (non-expired, non-continuous) daily/intraday
candles from Dhan for equities, indices, and *currently active* F&O contracts, **plus**
ATM-relative rolling-option series via the dedicated pipeline below, but still **cannot**
retrieve exact-expired-contract history by absolute strike/contract identity.
This is a currently-accurate description of source behavior, not merely inherited documentation.

## 4a. ATM-relative rolling-option historical ingestion (Batch 4)

Dedicated package: `historical.rollingoption` (`../../src/main/java/com/marketdata/historical/rollingoption/`).
Mirrors the proven `historical.backfill` (job/chunk/coordinator/worker) and `historical.archive`
(transactional outbox) patterns, kept in a **parallel schema and package** rather than merged into
either, because a rolling-option series has no canonical listed-instrument identity.

- **Identity**: `RollingOptionIdentity.computeRollingSeriesId` — a deterministic
  (`UUID.nameUUIDFromBytes`) identity over `(provider, underlying, exchange segment, instrument
  type, expiry flag/code, ATM-relative strike label, option type, interval)`. Never a random UUID;
  the same request tuple always resolves to the same `rolling_series_id` across retries/restarts.
- **Schema** (`V40__rolling_option_ingestion.sql`): `rolling_option_ingestion_jobs` (one row per
  submitted request, may fan out across multiple strike selections),
  `rolling_option_chunk_executions` (one row per (job, strike, date-chunk) attempt, audit trail),
  `rolling_option_observations` (durable OHLCV+IV+OI data, `UNIQUE (rolling_series_id,
  observation_time, schema_version)` idempotency constraint), `rolling_option_publication_outbox`
  (transactional outbox, inserted in the **same transaction** as the observation batch upsert via
  `JdbcRollingOptionIngestionRepository.batchUpsertObservationsWithArchiveIntent`).
- **Orchestration**: `RollingOptionIngestionCoordinator` (submit/resume/cancel, bounded provider
  concurrency via `historical.backfill.max-concurrent-requests`, reusing `HistoricalDateChunker`)
  fans out one `RollingOptionIngestionWorker` (`Callable<Result>`) per strike selection; only the
  coordinator — never an individual worker — persists the job's final terminal state, avoiding a
  multi-worker race on last-writer-wins job status. A separate unbounded `supervisorExecutor` runs
  the one per-job supervisory task so that `max-concurrent-requests=1` cannot deadlock the
  supervisor against its own child workers.
- **Outbox dispatch**: `RollingOptionOutboxDispatcher` + `JdbcRollingOptionOutboxRepository` use
  `FOR UPDATE
  SKIP LOCKED` batch claim, a 2-minute stale-lease reclaim window, and `ON CONFLICT (logical_event_id)
  DO NOTHING` insert so a retried chunk never duplicates its archive event.
- **Kafka contract**: `RollingOptionArchiveEvent`, published to the new
  `marketdata.topics.rolling-option-archive` topic (default
  `marketdata.historical.rolling-option-archive`), carries an explicit
  `datasetCategory=ATM_RELATIVE_ROLLING_OPTION` discriminator so downstream consumers never
  confuse it with exact-contract candle archive events.
- **REST API**: `RollingOptionIngestionController` — `POST /api/v1/historical/rolling-options`
  (submit), `GET /api/v1/historical/rolling-options/jobs/{jobId}` (status),
  `POST .../resume`, `POST .../cancel`.
- RollingOptionArchiveJob consumes the dedicated stream. Check Iceberg commitment separately from Kafka delivery.
- DhanRollingOptionClient reads side-specific arrays and legacy single series. Each vendor request covers at most 30 days. Verify the configured end-date convention before activation.

### Endpoint validation status

Per `../DHAN_ENDPOINT_VALIDATION_REPORT.md`: no live Dhan credentials were available during that
investigation; all endpoint findings are classified `DOCUMENTED_NOT_LIVE_VERIFIED`, sourced from
Dhan's fetched OpenAPI spec rather than authenticated live calls. Unresolved-from-docs items
include: exact intraday multi-day retention behavior, published rate limits, and `toDate`
inclusivity. `../archive/service-1-phase4/PHASE_4_PROVIDER_CAPABILITY_MATRIX.md` separately cites a
secondary (non-official) Dhan source claiming up to 5-year intraday/rolling-option retention and
5 req/sec + 100,000 req/day rate limits — **these are secondary-source claims, not live-validated
or reflected as hard limits in this client's code** (the only hard-coded limiter value is the
configured `max-requests-per-second`, default `0`).

## 5. Instrument master

- `DhanInstrumentProvider` (`../../src/main/java/com/marketdata/instrument/dhan/DhanInstrumentProvider.java`)
  downloads the configured `instruments-url` scrip-master CSV as a stream.
- `DhanScripMasterParser` (`../../src/main/java/com/marketdata/instrument/dhan/DhanScripMasterParser.java`)
  identifies columns by header, maps supported exchange/segment pairs (e.g. `NSE|E` → `NSE_EQ`,
  `NSE|D` → `NSE_FNO`), and parses security ID, symbol, expiry, strike, option type, lot size, and
  tick size into `(DhanInstrumentKey, CanonicalInstrumentAttributes)` pairs; unsupported/malformed
  rows are counted and skipped.
- DhanInstrumentMappingSyncService records the downloaded catalogue. DhanRoster qualifies the selected contracts and pins the roster in V61. Historical chart authority still needs independent period evidence.

## 6. Error handling and connection health

- `DhanWebSocketFrameListener` tracks binary/text/ping/pong activity against the connection health
  monitor; oversized fragmented messages are discarded; `onClose()`/`onError()` reset fragment
  state.
- `DhanConnectionStateManager` scopes connection-state events to Dhan.
- `DhanWebSocketConnectionManager` uses the shared `ReconnectManager` for retryable disconnects,
  and `DhanFeedDisconnect.isNonRetryable()` to decide when to suspend instead of retry.

## 7. Relevant tests

- `../../src/test/java/com/marketdata/auth/service/DhanAuthServiceImplTest.java`
- `../../src/test/java/com/marketdata/connectivity/websocket/DhanWebSocketFrameListenerTest.java`
- `../../src/test/java/com/marketdata/connectivity/manager/DhanWebSocketConnectionManagerTest.java`
- `../../src/test/java/com/marketdata/connectivity/provider/DhanLiveMarketDataProviderTest.java`
- `../../src/test/java/com/marketdata/connectivity/dhan/DhanProtocolTypesTest.java`
- `../../src/test/java/com/marketdata/instrument/dhan/DhanInstrumentMappingSyncServiceTest.java`
- `../../src/test/java/com/marketdata/instrument/dhan/DhanInstrumentMappingSyncServiceSnapshotTest.java`
- `../../src/test/java/com/marketdata/instrument/dhan/DhanScripMasterParserTest.java`
- `../../src/test/java/com/marketdata/historical/dhan/DhanRequestRateLimiterTest.java`
- `../../src/test/java/com/marketdata/historical/dhan/DhanRequestRateLimiterSharingTest.java` (Batch 4 / Task 2.5: proves a single shared `DhanRequestRateLimiter` bean bounds concurrency across both `DhanHistoricalClient` and `DhanRollingOptionClient`)
- `../../src/test/java/com/marketdata/historical/dhan/DhanHistoricalClientTest.java`
- `../../src/test/java/com/marketdata/historical/dhan/DhanRollingOptionClientTest.java`
- `../../src/test/java/com/marketdata/historical/rollingoption/RollingOptionIngestionPostgresTest.java` (Batch 4: identity stability/collision-avoidance, atomic persistence + durable archive intent, idempotent retry, concurrency-safe outbox claim, stale-lease reclaim, publication-count reconciliation)

## 8. Runtime verification status

See the [DHAN-03 integration evidence](../verification/VYT-E2E-DHAN-03/04-TEST-RESULTS-AND-REMAINING-GAPS.md). The ordinary live route uses controlled socket callbacks, PostgreSQL and Kafka in tests. No authenticated provider session was exercised.

## 9. Known issues / open items

- Real provider activation, shared entitlements and delivery continuity remain unverified.
- Exact-contract (expired option) historical data by absolute strike/contract identity remains
  unavailable; ATM-relative rolling-option series are now supported (Batch 4, section 4a).
- Dhan's documented 25-minute interval is unsupported by `DhanHistoricalClient` (daily/intraday);
  the rolling-option pipeline's `HistoricalInterval` placeholder passed to the date chunker is
  cosmetic only (chunk sizing depends solely on `historical.backfill.max-chunk-days`, not this
  value) and does not functionally constrain the rolling-option interval set `{1,5,15,25,60}`.
- The 90-day intraday chunking window is an implementation choice, not a confirmed Dhan-imposed
  limit — needs confirmation against live API behavior.
- All endpoint behavior is `DOCUMENTED_NOT_LIVE_VERIFIED` per `../DHAN_ENDPOINT_VALIDATION_REPORT.md`;
  no authenticated Dhan API/feed call evidence exists in this repository's history reviewed. This
  includes the Batch 4 rolling-option client and ingestion pipeline — no live Dhan credentials were
  available to verify the actual `/v2/charts/rollingoption` response shape against this code's
  parsing.
- Secondary-source claims (5-year retention, 5 req/sec + 100,000 req/day) in
  `../archive/service-1-phase4/PHASE_4_PROVIDER_CAPABILITY_MATRIX.md` conflict with the official OpenAPI
  spec's "current day" intraday wording — unresolved.
- RollingOptionArchiveJob consumes the independent rolling archive stream. Live delivery and deployment still require separate qualification.
