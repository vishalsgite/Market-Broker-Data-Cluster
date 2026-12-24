# Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service) — REST API Reference

This document enumerates every `@RestController` HTTP endpoint actually defined in
`src/main/java` as of this writing. It does not describe proposed/future endpoints.
Each endpoint links to its controller source file. Request/response shapes are taken
verbatim from the corresponding Java record/DTO classes.

> No OpenAPI/Swagger annotations (`@Operation`, `@Schema`, etc.) exist on these
> controllers today; `springdoc`/`swagger-ui` paths are allowlisted in
> `WebSecurityConfig` (`/v3/api-docs/**`, `/swagger-ui/**`) but no springdoc
> dependency was found in `pom.xml` — treat any live Swagger UI as unverified.

## Hybrid reference API

With `marketdata.hybrid.enabled=true`, authenticated [HybridAuthority](../../src/main/java/com/marketdata/dhan/HybridAuthority.java) serves POST `/api/v1/hybrid/current/{token}` with the required canonical UUID and GET under the same prefix for `decisions/{id}`, `dhan/{canonical}/{product}` and `context/{product}`. [HybridHistory](../../src/main/java/com/marketdata/dhan/HybridHistory.java) serves GET `fixed/{token}`. A replay preserves original evidence and grants no current eligibility. See [parameters and adoption](../verification/VYT-E2E-07/04-CONFIGURATION-AND-REMAINING-GAPS.md).

## Global conventions

### Base path and transport
- All business endpoints are mounted under `/api/v1/...`.
- Server port / context path: see `src/main/resources/application.yml` (`server.port` default, Spring Boot default `8080` if unset).

### Authentication
Source: [`src/main/java/com/marketdata/config/security/WebSecurityConfig.java`](../../src/main/java/com/marketdata/config/security/WebSecurityConfig.java)
and [`ServiceApiTokenFilter.java`](../../src/main/java/com/marketdata/config/security/ServiceApiTokenFilter.java).

| Path pattern | Rule |
|---|---|
| `/actuator/**` | `permitAll()` — health/metrics/prometheus exposed without auth |
| `/v3/api-docs/**`, `/swagger-ui/**` | `permitAll()` |
| everything else | `.anyRequest().authenticated()`, enforced by `ServiceApiTokenFilter` |

`ServiceApiTokenFilter` is a static bearer-token check (no JWT/OAuth2, no per-route
role distinctions beyond the single `ROLE_SERVICE_API` authority):
- Reads `Authorization: Bearer <token>` and compares it (constant-time,
  `MessageDigest.isEqual`) against `marketdata.security.service-api-token`.
- **Known issue:** if `marketdata.security.service-api-token` is unset/blank, the
  filter never authenticates *any* request (including ones that supply a Bearer
  header), so every non-permitted endpoint returns `401/403` for all callers until a
  token is configured. There is no "open" fallback mode.
- There is only one token/one role for the whole service — no distinction between
  read-only and mutating endpoints, or between internal services and operators.

All example commands below assume:
```
$Token = "<service-api-token>"
$BaseUrl = "http://localhost:8080"
```

### Error handling / status codes
Business exception status codes come from per-exception `@ResponseStatus` annotations.

| Exception | `@ResponseStatus` | Used by |
|---|---|---|
| `historical.controller.exception.HistoricalJobNotFoundException` | `404 NOT_FOUND` | Historical/ResearchDataset/Export/Lineage controllers |
| `historical.controller.exception.InvalidHistoricalRequestException` | `400 BAD_REQUEST` | ResearchDataset/Export controllers |
| `instrument.controller.exception.InstrumentNotFoundException` | **none** | `InstrumentController` |
| `subscription.controller.exception.SubscriptionNotFoundException` | **none** | `SubscriptionController` (via `SubscriptionService`) |
| `calendar.controller.exception.CalendarDataNotFoundException` | **none** | `TradingCalendarController` (via `TradingCalendarService`) |

**Known issue:** `InstrumentNotFoundException`, `SubscriptionNotFoundException`, and
`CalendarDataNotFoundException` carry no `@ResponseStatus` and are not caught by any
`@ExceptionHandler`, so Spring's default mapping returns **HTTP 500** for what are
logically "not found" (404) conditions — e.g. looking up an unknown instrument token
or symbol via `InstrumentController`.

Bean-validation failures (`@Valid` on request bodies annotated with
`jakarta.validation.constraints.*`) return Spring's default `400 Bad Request` via
`MethodArgumentNotValidException` (no custom validation-error body format was found).

---

## 1. Instrument Discovery

Controller: [`InstrumentController`](../../src/main/java/com/marketdata/instrument/controller/InstrumentController.java)
— base path `/api/v1/instruments`.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/instruments/master/sync` | Trigger a manual instrument-master sync |
| `GET` | `/api/v1/instruments/master/active` | Get the currently active instrument-master version |
| `GET` | `/api/v1/instruments/token/{instrumentToken}` | Resolve instrument by broker instrument token |
| `GET` | `/api/v1/instruments/symbol/{tradingSymbol}` | Resolve instrument by trading symbol |
| `GET` | `/api/v1/instruments/derivatives/chain` | Get the active option/derivative chain for an underlying+expiry |
| `GET` | `/api/v1/instruments/derivatives/expiries` | List available expiries for an underlying |
| `POST` | `/api/v1/instruments/master/rollback/{versionId}` | Roll back the active instrument master to a prior version |

### `POST /api/v1/instruments/master/sync`
- Controller method: `InstrumentController.triggerManualSync()`
- Response: `202 Accepted`, body `MasterSyncResponseDto` (`versionId`, `versionNumber`, `status`, `totalInstruments`, `totalDerivatives`, `activatedAt`)

```bash
curl -X POST "$BaseUrl/api/v1/instruments/master/sync" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/instruments/master/sync" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/instruments/master/active`
- Controller method: `getActiveMaster()`
- Response: `200 OK` with `MasterSyncResponseDto`, or (bug, see above) `500` if no active version exists (`InstrumentNotFoundException`, no `@ResponseStatus`).

```bash
curl "$BaseUrl/api/v1/instruments/master/active" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/instruments/master/active" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/instruments/token/{instrumentToken}`
- Path param: `instrumentToken` (`long`)
- Response: `200 OK` with `InstrumentLookupResponseDto` (`instrumentToken`, `exchangeToken`, `tradingSymbol`, `name`, `tickSize`, `lotSize`, `instrumentType`, `exchange`, `segment`); `500` if not found (known issue above).

```bash
curl "$BaseUrl/api/v1/instruments/token/256265" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/instruments/token/256265" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/instruments/symbol/{tradingSymbol}`
- Path param: `tradingSymbol` (`string`)
- Response: same `InstrumentLookupResponseDto` shape as above.

```bash
curl "$BaseUrl/api/v1/instruments/symbol/NIFTY%2050" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/instruments/symbol/NIFTY%2050" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/instruments/derivatives/chain`
- Query params: `underlying` (string, required), `expiry` (ISO `yyyy-MM-dd`, required)
- Response: `200 OK` with `List<DerivativeContract>`.

```bash
curl "$BaseUrl/api/v1/instruments/derivatives/chain?underlying=NIFTY&expiry=2025-06-26" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/instruments/derivatives/chain?underlying=NIFTY&expiry=2025-06-26" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/instruments/derivatives/expiries`
- Query param: `underlying` (string, required)
- Response: `200 OK` with `List<LocalDate>`.

```bash
curl "$BaseUrl/api/v1/instruments/derivatives/expiries?underlying=NIFTY" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/instruments/derivatives/expiries?underlying=NIFTY" -Headers @{ Authorization = "Bearer $Token" }
```

### `POST /api/v1/instruments/master/rollback/{versionId}`
- Path param: `versionId` (`UUID`)
- Response: `200 OK`, empty body.

```bash
curl -X POST "$BaseUrl/api/v1/instruments/master/rollback/11111111-1111-1111-1111-111111111111" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/instruments/master/rollback/11111111-1111-1111-1111-111111111111" -Headers @{ Authorization = "Bearer $Token" }
```

---

## 2. Subscription Management

Controller: [`SubscriptionController`](../../src/main/java/com/marketdata/subscription/controller/SubscriptionController.java)
— base path `/api/v1/subscriptions`. (Operational/live-feed-management area, included
here for completeness even though not explicitly named in the task's grouping list.)

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/subscriptions` | List all active subscriptions |
| `GET` | `/api/v1/subscriptions/summary` | Capacity/utilization summary |
| `GET` | `/api/v1/subscriptions/{token}` | Get one subscription's detail |
| `POST` | `/api/v1/subscriptions/manual` | Manually subscribe a set of instruments |
| `DELETE` | `/api/v1/subscriptions/manual` | Manually unsubscribe a set of instrument tokens |
| `POST` | `/api/v1/subscriptions/reconcile` | Force a subscription reconciliation pass |

### `GET /api/v1/subscriptions`
Response: `200 OK`, `List<SubscriptionDetailResponse>` (`id`, `instrumentToken`, `tradingSymbol`, `exchange`, `currentMode`, `status`, `connectionId`, `subscribedAt`, `lastUpdatedAt`).
```bash
curl "$BaseUrl/api/v1/subscriptions" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/subscriptions" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/subscriptions/summary`
Response: `200 OK`, `SubscriptionSummaryResponse` (`totalActiveSubscriptions`, `maxAllowedLimit`, `capacityUtilizationPercent`, `countByMode`, `countByExchange`).
```bash
curl "$BaseUrl/api/v1/subscriptions/summary" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/subscriptions/summary" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/subscriptions/{token}`
Path param: `token` (`long`). Response: `200 OK` `SubscriptionDetailResponse`, or `500` if not found (`SubscriptionNotFoundException` has no `@ResponseStatus`).
```bash
curl "$BaseUrl/api/v1/subscriptions/256265" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/subscriptions/256265" -Headers @{ Authorization = "Bearer $Token" }
```

### `POST /api/v1/subscriptions/manual`
Request body: `List<ManualSubscriptionRequest>` — each item `{ instrumentToken (long, >0), tradingSymbol (non-blank), exchange (non-blank), mode (SubscriptionMode, required), priority (SubscriptionPriority, optional) }`.
Response: `202 Accepted`, empty body.
```bash
curl -X POST "$BaseUrl/api/v1/subscriptions/manual" -H "Authorization: Bearer $Token" -H "Content-Type: application/json" \
  -d '[{"instrumentToken":256265,"tradingSymbol":"NIFTY 50","exchange":"NSE","mode":"FULL"}]'
```
```powershell
$body = @(@{ instrumentToken = 256265; tradingSymbol = "NIFTY 50"; exchange = "NSE"; mode = "FULL" }) | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/subscriptions/manual" -Headers @{ Authorization = "Bearer $Token" } -ContentType "application/json" -Body $body
```

### `DELETE /api/v1/subscriptions/manual`
Request body: `Set<Long>` instrument tokens. Response: `204 No Content`.
```bash
curl -X DELETE "$BaseUrl/api/v1/subscriptions/manual" -H "Authorization: Bearer $Token" -H "Content-Type: application/json" -d '[256265]'
```
```powershell
Invoke-RestMethod -Method Delete -Uri "$BaseUrl/api/v1/subscriptions/manual" -Headers @{ Authorization = "Bearer $Token" } -ContentType "application/json" -Body "[256265]"
```

### `POST /api/v1/subscriptions/reconcile`
Response: `202 Accepted`, empty body.
```bash
curl -X POST "$BaseUrl/api/v1/subscriptions/reconcile" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/subscriptions/reconcile" -Headers @{ Authorization = "Bearer $Token" }
```

---

## 3. Connectivity (WebSocket health)

Controller: [`ConnectivityController`](../../src/main/java/com/marketdata/connectivity/controller/ConnectivityController.java)
— base path `/api/v1/connectivity`.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/connectivity/status` | All broker WebSocket connection health snapshots |
| `GET` | `/api/v1/connectivity/status/{connectionId}` | One connection's health snapshot |
| `POST` | `/api/v1/connectivity/reconnect` | Force-reconnect a WebSocket connection |

### `GET /api/v1/connectivity/status`
Response: `200 OK`, `List<ConnectionStatusResponseDto>` (`connectionId`, `state`, `totalFramesReceived`, `totalBytesReceived`, `totalReconnections`, `connectedSince`, `lastHeartbeatAt`, `silenceDurationMs`, `isStalled`).
```bash
curl "$BaseUrl/api/v1/connectivity/status" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/connectivity/status" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/connectivity/status/{connectionId}`
Path param: `connectionId` (string). Response: `200 OK`, single `ConnectionStatusResponseDto`.
```bash
curl "$BaseUrl/api/v1/connectivity/status/WS_CONN_0" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/connectivity/status/WS_CONN_0" -Headers @{ Authorization = "Bearer $Token" }
```

### `POST /api/v1/connectivity/reconnect`
Query param: `connectionId` (string, optional, default `WS_CONN_0`). Response: `202 Accepted`, `ForceReconnectResponseDto` (`connectionId`, `status`, `message`, `timestamp`).
```bash
curl -X POST "$BaseUrl/api/v1/connectivity/reconnect?connectionId=WS_CONN_0" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/connectivity/reconnect?connectionId=WS_CONN_0" -Headers @{ Authorization = "Bearer $Token" }
```

---

## 4. Trading Calendar

Controller: [`TradingCalendarController`](../../src/main/java/com/marketdata/calendar/controller/TradingCalendarController.java)
— base path `/api/v1/calendar`.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/calendar/status/{segment}` | Current market session state for a segment |
| `GET` | `/api/v1/calendar/schedule/{segment}` | Trading schedule for a segment/date |
| `GET` | `/api/v1/calendar/expiry/resolve` | Resolve a theoretical expiry to the actual trading-holiday-adjusted expiry |
| `GET` | `/api/v1/calendar/holidays/{year}` | List trading holidays for a year |
| `POST` | `/api/v1/calendar/sync/{year}` | Force-sync holiday calendar for a year |

### `GET /api/v1/calendar/status/{segment}`
Path param: `segment` (`MarketSegment` enum, e.g. `NSE_EQUITY`, `NSE_FNO`). Response: `200 OK`, `CurrentMarketStatusResponse` (`segment`, `currentState`, `isLiveFeedActive`, `isOrderExecutionAllowed`, `timestamp`).
```bash
curl "$BaseUrl/api/v1/calendar/status/NSE_EQUITY" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/calendar/status/NSE_EQUITY" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/calendar/schedule/{segment}`
Path param: `segment`. Query param: `date` (ISO `yyyy-MM-dd`, optional, defaults to today). Response: `200 OK`, `TradingScheduleResponse` (`date`, `segment`, `state`, `isTradingDay`, `tradingStart`, `tradingEnd`).
```bash
curl "$BaseUrl/api/v1/calendar/schedule/NSE_EQUITY?date=2025-06-26" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/calendar/schedule/NSE_EQUITY?date=2025-06-26" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/calendar/expiry/resolve`
Query params: `theoreticalExpiry` (ISO date, required), `segment` (`MarketSegment`, required). Response: `200 OK`, `ExpiryDateResolutionResponse` (`segment`, `theoreticalExpiry`, `actualSettlementExpiry`, `wasAdjustedForHoliday`).
```bash
curl "$BaseUrl/api/v1/calendar/expiry/resolve?theoreticalExpiry=2025-06-26&segment=NSE_FNO" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/calendar/expiry/resolve?theoreticalExpiry=2025-06-26&segment=NSE_FNO" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/calendar/holidays/{year}`
Path param: `year` (`int`). Response: `200 OK`, `List<TradingHoliday>`; `500` if none found (`CalendarDataNotFoundException` has no `@ResponseStatus`, known issue).
```bash
curl "$BaseUrl/api/v1/calendar/holidays/2025" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/calendar/holidays/2025" -Headers @{ Authorization = "Bearer $Token" }
```

### `POST /api/v1/calendar/sync/{year}`
Path param: `year` (`int`). Response: `202 Accepted`, empty body.
```bash
curl -X POST "$BaseUrl/api/v1/calendar/sync/2025" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/calendar/sync/2025" -Headers @{ Authorization = "Bearer $Token" }
```

---

## 5. Historical Backfill (Job Submission)

### Qualified candles

`GET /api/v1/historical/qualified-candle` accepts the required query parameters `canonical` (UUID), `provider` (provider enum), `frame` (TimeFrame enum), `start` and `cutoff` (ISO instants). The response uses `Cache-Control: no-store` and `X-MBDC-Candle-Scope: LOCAL_INVENTORY_V1`.

A 200 response contains the eligible candle, coverage, diagnostic availability, session alignment, evidence IDs and evidence time. A 409 has a null `eligibleCandle`. Unavailable storage and missing proof must also block use. The cutoff limits both financial knowledge and inventory evidence. Decision time uses current safety checks. A superseded projection can become ineligible even when a raw earlier revision is readable. The scope covers only the specified local captured inventory. Daily and partial-session authorization remain unavailable.

Existing SQL and research candle responses use `X-MBDC-Candle-Scope: UNVERIFIED_V1`. Raw records, exports and absent headers convey no acquisition assurance. Existing coverage endpoints count bars or dataset constituents. Even a COMPLETE daily count threshold does not qualify individual candles.

Controller: [`HistoricalController`](../../src/main/java/com/marketdata/historical/controller/HistoricalController.java)
— base path `/api/v1/historical`.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/historical/backfill/discover` | Discover and submit backfill jobs for a basket of underlyings/derivatives |
| `POST` | `/api/v1/historical/backfill` | Submit a single-instrument backfill job |
| `GET` | `/api/v1/historical/jobs/{jobId}` | Job status |
| `POST` | `/api/v1/historical/jobs/{jobId}/resume` | Resume a job |
| `POST` | `/api/v1/historical/jobs/{jobId}/cancel` | Cancel a job |
| `GET` | `/api/v1/historical/jobs/{jobId}/reconciliation` | Reconciliation/audit record |
| `GET` | `/api/v1/historical/jobs/{jobId}/failures` | Failed chunk list |
| `GET` | `/api/v1/historical/jobs/{jobId}/manifest` | Build (not publish) the dataset manifest |
| `POST` | `/api/v1/historical/jobs/{jobId}/manifest/publish` | Build and reliably publish the dataset manifest to Kafka |
| `GET` | `/api/v1/historical/coverage/{instrumentToken}` | Coverage ledger query |
| `GET` | `/api/v1/historical/candles/{instrumentToken}` | Query persisted candles (TimescaleDB) |

### `POST /api/v1/historical/backfill/discover`
Request body `DiscoverBackfillRequestDto`: `{ underlyings: string[] (non-empty), includeUnderlying: bool, includeOptions: bool, includeFutures: bool, expiries: LocalDate[], strikes: BigDecimal[], fromTimestamp: Instant (required), toTimestamp: Instant (required), timeFrame: TimeFrame }`.
Response: `202 Accepted`, `List<UUID>` (one job id per discovered instrument).
```bash
curl -X POST "$BaseUrl/api/v1/historical/backfill/discover" -H "Authorization: Bearer $Token" -H "Content-Type: application/json" \
  -d '{"underlyings":["NIFTY"],"includeUnderlying":true,"includeOptions":false,"includeFutures":false,"fromTimestamp":"2025-01-01T00:00:00Z","toTimestamp":"2025-01-31T00:00:00Z","timeFrame":"ONE_MINUTE"}'
```
```powershell
$body = @{ underlyings = @("NIFTY"); includeUnderlying = $true; includeOptions = $false; includeFutures = $false
           fromTimestamp = "2025-01-01T00:00:00Z"; toTimestamp = "2025-01-31T00:00:00Z"; timeFrame = "ONE_MINUTE" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/historical/backfill/discover" -Headers @{ Authorization = "Bearer $Token" } -ContentType "application/json" -Body $body
```

### `POST /api/v1/historical/backfill`
Request body `TriggerBackfillRequestDto`: `{ instrumentToken: long (>0), tradingSymbol: string (non-blank), fromTimestamp: Instant (required), toTimestamp: Instant (required), timeFrame: TimeFrame, isDerivative: bool }`.
Response: `202 Accepted`, body `UUID` (job id).
```bash
curl -X POST "$BaseUrl/api/v1/historical/backfill" -H "Authorization: Bearer $Token" -H "Content-Type: application/json" \
  -d '{"instrumentToken":256265,"tradingSymbol":"NIFTY 50","fromTimestamp":"2025-01-01T00:00:00Z","toTimestamp":"2025-01-31T00:00:00Z","timeFrame":"ONE_MINUTE","isDerivative":false}'
```
```powershell
$body = @{ instrumentToken = 256265; tradingSymbol = "NIFTY 50"; fromTimestamp = "2025-01-01T00:00:00Z"
           toTimestamp = "2025-01-31T00:00:00Z"; timeFrame = "ONE_MINUTE"; isDerivative = $false } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/historical/backfill" -Headers @{ Authorization = "Bearer $Token" } -ContentType "application/json" -Body $body
```

### `GET /api/v1/historical/jobs/{jobId}`
Path param: `jobId` (`UUID`). Response: `200 OK`, `BackfillJobStatusResponseDto` (`jobId`, `instrumentToken`, `tradingSymbol`, `timeframe`, `startTime`, `endTime`, `totalChunks`, `completedChunks`, `totalCandlesPersisted`, `progressPercent`, `state`, `errorMessage`, `updatedAt`); `404` via `HistoricalJobNotFoundException`.
```bash
curl "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111" -Headers @{ Authorization = "Bearer $Token" }
```

### `POST /api/v1/historical/jobs/{jobId}/resume`
Response: `202 Accepted` on success, `409 Conflict` if the job cannot currently be resumed.
```bash
curl -X POST "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/resume" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/resume" -Headers @{ Authorization = "Bearer $Token" }
```

### `POST /api/v1/historical/jobs/{jobId}/cancel`
Response: `202 Accepted` on success, `409 Conflict` if the job cannot currently be cancelled.
```bash
curl -X POST "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/cancel" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/cancel" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/historical/jobs/{jobId}/reconciliation`
Response: `200 OK`, `BackfillAuditRecord`.
```bash
curl "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/reconciliation" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/reconciliation" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/historical/jobs/{jobId}/failures`
Response: `200 OK`, `List<BackfillChunkFailure>`; `404` if `jobId` unknown.
```bash
curl "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/failures" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/failures" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/historical/jobs/{jobId}/manifest`
Response: `200 OK`, `DatasetManifest` (built on demand, **not** published).
```bash
curl "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/manifest" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/manifest" -Headers @{ Authorization = "Bearer $Token" }
```

### `POST /api/v1/historical/jobs/{jobId}/manifest/publish`
Builds the manifest and reliably publishes it to the `marketdata.historical.dataset-manifest`
Kafka topic (see `KAFKA_TOPICS_REFERENCE.md`). This is a manual trigger — manifest
publication is **not** automatically wired into job completion (see that doc for why).
Response: `202 Accepted`, body `DatasetManifest`.
```bash
curl -X POST "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/manifest/publish" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/historical/jobs/11111111-1111-1111-1111-111111111111/manifest/publish" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/historical/coverage/{instrumentToken}`
Path param: `instrumentToken` (`long`). Query params: `from` (Instant, required), `to` (Instant, required), `timeFrame` (`TimeFrame`, default `ONE_MINUTE`). Response: `200 OK`, `HistoricalCoverage`.
```bash
curl "$BaseUrl/api/v1/historical/coverage/256265?from=2025-01-01T00:00:00Z&to=2025-01-31T00:00:00Z&timeFrame=ONE_MINUTE" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/coverage/256265?from=2025-01-01T00:00:00Z&to=2025-01-31T00:00:00Z&timeFrame=ONE_MINUTE" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/historical/candles/{instrumentToken}`
Path param: `instrumentToken` (`long`). Query params: `from`, `to` (Instant, required), `timeFrame` (default `ONE_MINUTE`). Response: `200 OK`, `List<CandleBar>` (unpaginated — reads directly from TimescaleDB).
```bash
curl "$BaseUrl/api/v1/historical/candles/256265?from=2025-01-01T00:00:00Z&to=2025-01-02T00:00:00Z&timeFrame=ONE_MINUTE" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/candles/256265?from=2025-01-01T00:00:00Z&to=2025-01-02T00:00:00Z&timeFrame=ONE_MINUTE" -Headers @{ Authorization = "Bearer $Token" }
```

---

## 6. Research Datasets (Discovery, Coverage, Quality, Bounded Query)

Controller: [`ResearchDatasetController`](../../src/main/java/com/marketdata/historical/controller/ResearchDatasetController.java)
— base path `/api/v1/historical/research-datasets`. Read-only: all state is produced
by backend dataset-derivation services, never mutated via this controller.

Pagination: all list endpoints use 0-based `page`/`size` query params (`size`
default `50`, max `200`, validated — `400` via `InvalidHistoricalRequestException`
for invalid values) and return `PageResponseDto<T>` = `{ items, page, size,
totalElements, totalPages }`.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/historical/research-datasets` | Paginated dataset listing |
| `GET` | `/api/v1/historical/research-datasets/{datasetId}` | Single dataset detail |
| `GET` | `/api/v1/historical/research-datasets/{datasetId}/revisions` | Paginated revision listing |
| `GET` | `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}` | Single revision detail |
| `GET` | `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/constituents` | Paginated constituent listing |
| `GET` | `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/coverage` | Constituent availability-status breakdown |
| `GET` | `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/quality` | Alias of `/coverage` |
| `GET` | `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/data` | Bounded, snapshot-pinned Iceberg OHLCV/OI query |

### `GET /api/v1/historical/research-datasets`
Query: `page` (default `0`), `size` (default `50`). Response: `200 OK`, `PageResponseDto<ResearchDatasetResponseDto>` (`id`, `datasetKey`, `instrumentScope`, `timeframeSet`, `providerScope`, `createdAt`, `latestRevisionNumber`).
```bash
curl "$BaseUrl/api/v1/historical/research-datasets?page=0&size=50" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets?page=0&size=50" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/historical/research-datasets/{datasetId}`
Response: `200 OK`, `ResearchDatasetResponseDto`; `404` if unknown.
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET /api/v1/historical/research-datasets/{datasetId}/revisions`
Response: `200 OK`, `PageResponseDto<ResearchDatasetRevisionResponseDto>` (`id`, `researchDatasetId`, `revisionNumber`, `datasetSchemaVersion`, `coveredFrom`, `coveredTo`, `completenessStatus`, `outputContentHash`, `status`, `producedByJobId`, `createdAt`, `publishedAt`).
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions?page=0&size=20" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions?page=0&size=20" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET .../revisions/{revisionId}`
Response: `200 OK`, `ResearchDatasetRevisionResponseDto`; `404` if dataset/revision unknown or revision doesn't belong to dataset.
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET .../revisions/{revisionId}/constituents`
Response: `200 OK`, `PageResponseDto<ResearchDatasetConstituentResponseDto>` (`id`, `instrumentToken`, `canonicalInstrumentId`, `timeframe`, `tradingDate`, `availabilityStatus`, `sourceJobId`, `recordCount`).
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/constituents?page=0&size=50" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/constituents?page=0&size=50" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET .../revisions/{revisionId}/coverage` and `.../quality`
Response: `200 OK`, `ResearchDatasetRevisionCoverageResponseDto` (`revisionId`, `completenessStatus`, `totalConstituents`, `countsByAvailabilityStatus` — a map keyed by `ConstituentAvailabilityStatus`). `/quality` calls the identical handler as `/coverage`.
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/coverage" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/coverage" -Headers @{ Authorization = "Bearer $Token" }
```

### `GET .../revisions/{revisionId}/data`
Query: `instrumentId` (UUID, required), `timeframe` (string, required), `from`/`to` (Instant, required, `to` exclusive), `page`/`size` (pagination over an internally-capped 10,000-row bounded query). Response: `200 OK`, `HistoricalCandleQueryResponseDto` = `{ page: PageResponseDto<HistoricalCandleResponseDto>, resolvedSnapshotId, truncated }`. `resolvedSnapshotId` is the exact Iceberg snapshot id the (pre-pagination) scan was pinned to.
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/data?instrumentId=44444444-4444-4444-4444-444444444444&timeframe=1m&from=2025-01-01T00:00:00Z&to=2025-01-02T00:00:00Z&page=0&size=50" -H "Authorization: Bearer $Token"
```
```powershell
$uri = "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/data?instrumentId=44444444-4444-4444-4444-444444444444&timeframe=1m&from=2025-01-01T00:00:00Z&to=2025-01-02T00:00:00Z&page=0&size=50"
Invoke-RestMethod -Uri $uri -Headers @{ Authorization = "Bearer $Token" }
```

---

## 7. Exports

Controller: [`ExportController`](../../src/main/java/com/marketdata/historical/controller/ExportController.java)
— base path `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/exports`.
Asynchronous Parquet export of a bounded instrument/timeframe/date-range scope from a
**published** revision only.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `.../exports` | Request (or idempotently return an existing) export job |
| `GET` | `.../exports/{exportJobId}` | Export job status |

### `POST .../exports`
Request body `CreateExportRequestDto`: `{ canonicalInstrumentId: UUID (required), timeframe: string (non-blank), from: Instant (required), to: Instant (required, must be after from — else 400), idempotencyKey: string (optional; if omitted, deterministically derived via SHA-256 over scope) }`.
Preconditions enforced: revision must exist and belong to the dataset (`404` otherwise) and must be `PUBLISHED` (`400 InvalidHistoricalRequestException` otherwise).
Response: `202 Accepted`, `ExportJobStatusResponseDto`.
```bash
curl -X POST "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/exports" \
  -H "Authorization: Bearer $Token" -H "Content-Type: application/json" \
  -d '{"canonicalInstrumentId":"44444444-4444-4444-4444-444444444444","timeframe":"1m","from":"2025-01-01T00:00:00Z","to":"2025-01-02T00:00:00Z"}'
```
```powershell
$body = @{ canonicalInstrumentId = "44444444-4444-4444-4444-444444444444"; timeframe = "1m"
           from = "2025-01-01T00:00:00Z"; to = "2025-01-02T00:00:00Z" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/exports" `
  -Headers @{ Authorization = "Bearer $Token" } -ContentType "application/json" -Body $body
```

### `GET .../exports/{exportJobId}`
Response: `200 OK`, `ExportJobStatusResponseDto` (`exportJobId`, `researchDatasetId`, `researchDatasetRevisionId`, `canonicalInstrumentId`, `timeframe`, `from`, `to`, `status`, `resolvedSnapshotId`, `rowCount`, `sizeBytes`, `truncated`, `downloadUrl`, `downloadUrlExpiresAt`, `failureReason`, `createdAt`, `startedAt`, `completedAt`); `404` if the job doesn't exist or doesn't belong to the given dataset/revision.
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/exports/55555555-5555-5555-5555-555555555555" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/exports/55555555-5555-5555-5555-555555555555" -Headers @{ Authorization = "Bearer $Token" }
```

---

## 8. Dataset Lineage

Controller: [`DatasetLineageController`](../../src/main/java/com/marketdata/historical/lineage/DatasetLineageController.java)
— base path `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/lineage`.

### `GET .../lineage`
Read-only. Response: `200 OK`, `DatasetLineageService.DatasetLineageResponse`:
`{ researchDatasetId, researchDatasetRevisionId, revisionNumber, revisionStatus, outputContentHash, revisionProducedByJobId, constituentCount, distinctSourceJobCount, constituents: ConstituentLineage[] }`, where each `ConstituentLineage` carries `instrumentToken`, `canonicalInstrumentId`, `timeframe`, `tradingDate`, `availabilityStatus`, `sourceJobId`, `supersededByJobId`, `sourceJobType`, `sourceJobStatus`, `sourceJobIdempotencyKey`, `sourceJobFlinkJobId`, `sourceJobProducedSnapshotId`, `triggeredByCorrection`, `correctionClaimedGeneration`.
```bash
curl "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/lineage" -H "Authorization: Bearer $Token"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/api/v1/historical/research-datasets/22222222-2222-2222-2222-222222222222/revisions/33333333-3333-3333-3333-333333333333/lineage" -Headers @{ Authorization = "Bearer $Token" }
```

---

## 9. Broker session consumer status

`GET /api/v1/broker-session/kite/status` requires the S1 service API bearer. The no-store JSON response includes `state`, `generation`, `expiresAt` and `usable`. Use this with `GET /api/v1/connectivity/status` to distinguish feed connectivity from an authorized cache. The previous S1 owner routes under `/api/v1/auth/kite` are retired. Owner login, callback and logout run in [BSS](https://github.com/vishal-gite/broker-session-service/blob/main/docs/OPERATIONS.md).


## 10. Health / Metrics (Spring Boot Actuator)

No custom controller — Spring Boot Actuator, configured in
[`application.yml`](../../src/main/resources/application.yml):
```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      probes:
        enabled: true
```

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/actuator/health` | Liveness/readiness (Kubernetes probes enabled) |
| `GET` | `/actuator/info` | Build/app info |
| `GET` | `/actuator/metrics` | Micrometer metrics index |
| `GET` | `/actuator/prometheus` | Prometheus-scrape-formatted metrics |

All `/actuator/**` paths are `permitAll()` (see Global conventions) — **known issue:**
metrics/health are exposed without authentication; this is a common Prometheus
scraping pattern but should be restricted at the network layer (ingress/firewall) in
production since it is not gated by `ServiceApiTokenFilter`.

```bash
curl "$BaseUrl/actuator/health"
curl "$BaseUrl/actuator/prometheus"
```
```powershell
Invoke-RestMethod -Uri "$BaseUrl/actuator/health"
Invoke-RestMethod -Uri "$BaseUrl/actuator/prometheus"
```

---

## Endpoint count summary

| Area | Endpoints |
|---|---|
| Instrument discovery | 7 |
| Subscription management | 6 |
| Connectivity | 3 |
| Trading calendar | 5 |
| Historical backfill/jobs | 11 |
| Qualified candle | 1 |
| Research datasets | 8 |
| Exports | 2 |
| Dataset lineage | 1 |
| Kite session consumer status | 1 |
| Actuator (framework-provided) | 4 |
| **Total** | **49** |
