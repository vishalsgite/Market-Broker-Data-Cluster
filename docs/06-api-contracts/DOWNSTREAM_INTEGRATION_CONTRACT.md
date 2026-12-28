# Downstream Integration Contract (S1 → S2/S3)

For separately authorized offline Service 3 development, use the [joint upstream inventory](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/architecture/SERVICE_3_UPSTREAM_CONTRACTS.md) to retain market, knowledge and consumer availability clocks plus canonical instrument and exact source coordinates. The interrupted live epoch cannot establish unavailable Kafka source coordinates from surviving SQL rows. See the [MBDC F.4/F.4R reconciliation](../01-overview/NIFTY_F4_F4R_QUALIFICATION.md).

## Broker session boundary

BSS owns Kite authentication. MBDC uses the BSS session for its live and historical adapters and continues to serve the established REST, Kafka, reference and manifest contracts for QFAE and other downstream consumers. BSS session readiness and the actual MBDC feed each have their own status checks. [BSS extraction and S1 boundaries](../07-implementation/BROKER_SESSION_EXTRACTION.md) · [Live connectivity evidence](../08-testing/BSS_LIVE_VERIFICATION.md)

The future NIFTY 50 Sentinel has a separate BSS service identity and socket allocation for its independently configured index-constituent cash-equity feed. The v1 contract covers exact binding, generation reconciliation, bounded cache use and process-level socket ownership. Its independent feed was exercised with a mock. An owner-authorized deployment needs TLS, provisioned identity and allocation, market-data egress and its own verified instrument scope. [Sentinel consumer handoff](https://github.com/vishalsgite/broker-session-service/blob/main/docs/API.md#sentinel-consumer-handoff)

## Restricted live scope pin

The initial `SINGLE_UNDERLYING` policy requires one primary plus authoritative India VIX context. Both services validate the declared policy against effective scope and the shared manifest. NIFTY is the current qualification scope. Future BANKNIFTY activation needs external configuration, compatible manifest preparation, a controlled gateway replacement and its own qualification. [Deployment policy](../09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment)

### Responsibilities and live wire boundary

MBDC owns canonical mappings, event time and quality, normalized observations, finalized candles and authoritative candle corrections. QFAE owns value calculations, cuts, independent knowledge time, analytics coverage and revisions. Service 3 adoption requires an explicitly selected serving contract and qualified eligibility and recovery evidence. [QFAE data and event contracts](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/architecture/DATA_AND_EVENT_CONTRACTS.md)

| Boundary | Implemented contract |
| --- | --- |
| Source market topics | `marketdata.ticks.normalized`, `marketdata.candles.1m`, `marketdata.candles.5m`, `marketdata.candles.15m`, `marketdata.candles.corrected`. The Java event envelope has `metadata` and `payload` with an event ID, type, schema version and provider/instrument lineage as applicable. Use the [topic reference](KAFKA_TOPICS_REFERENCE.md) for names and partition details. |
| Keys and time | Publisher resolves the canonical UUID key when possible, with the Java publisher's provider-qualified `kite:<token>` fallback for compatibility. Broker ordering is by partition and the consumer retains the original topic/partition/offset. Market clock provenance distinguishes actual exchange time from last-trade and receipt fallback. QFAE validates provider-qualified binding against the pinned evidence and records local knowledge time. Neither offset order nor receipt time proves exchange time. |
| Quality and changes | Missing wire fields stay unknown. Finalized exchange candles and corrections retain timeframe and bucket identity. Sequenced correction carries original/revised values and authoritative identity. Shadow dedup uses source event identity and detects conflicting observations. Missing evidence prevents causal certification. |
| Startup and transition | One fenced restricted gateway first, same immutable manifest bytes, authenticated digest/role/status, QFAE epoch pin and prepared topics/offsets. Pinned subscription membership stays stable at ATM changes. Expiries and effective reference intervals are re-evaluated by MBDC. Out-of-envelope selection is withheld. A new envelope requires coordinated gateway replacement and QFAE epoch. |
| QFAE outputs | Legacy `analytics.*` remains authoritative externally. The private shadow writes chain and child revisions in Kafka and independently projects to PostgreSQL with observed-prefix checks. Current views, analytical as-of reads and SQL visibility are distinct. Future Service 3 consumption is deferred. |

For the field checks, manifest preparation, actual enrollment, restart and safe shutdown, use the [shared controlled test checklist](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/09-operations/CONFIGURATION_REFERENCE.md#controlled-nifty-market-data-test).

Service-token-authenticated `GET /api/v1/subscriptions/live-scope` returns `gateway`, `restricted`, `manifestSha256` and `deploymentPolicy`. The flags identify a process that owns the live gateway and has enabled the restricted adaptive universe. The SHA-256 identifies the exact bytes of the immutable manifest shared with QFAE. An unrestricted process returns a null digest. The response is configuration and ownership evidence. It carries no implication that a provider session is authenticated or any particular quote has reached Kafka. Public market-data event schemas are unchanged.

The [pre-10.2A data assessment](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md#pre-102a-data-scope-and-provider-evidence) distinguishes current provider support, retained archives, and scope limits. The legacy series-level rate endpoint filters declared availability. Use the exact-date contract for correction evidence. QFAE uses the separate latest-applicable endpoint for managed bootstrap and refresh.

QFAE may acquire recorded contract specifications and validated rates by their existing authenticated reads. The legacy calendar schedule remains operational guidance. The evidence APIs below provide bounded qualification for analytical replay.

### Candle and calendar evidence

`COMMITTED_TICK_RECONSTRUCTION` uses the existing `CANDLE_CORRECTED` schema for 1m, 5m and 15m, with the actual persisted before image and the next sequence for its canonical bucket. The repaired image can change open, close, volume, OI and tick count. A broker retry keeps the event ID. A base close still uses the existing timeframe topic. The correction timestamp describes new knowledge, while the exact bucket retains market time. Retain both clocks and isolate quote state from candle revisions. [Reconstruction and recovery](../04-data-processing/CORRECTIONS_AND_RECONCILIATION.md#committed-live-candle-reconstruction)

`POST /api/v1/historical/candle-correction-evidence` takes the canonical UUID, live provider and numeric token, timeframe enum, exact bucket bounds, first/last sequence, last correction UUID and `knownBy`. It returns `COMPLETE` only for a contiguous, identity-qualified prefix of up to 32 revisions. A first sequence of zero uses the actual before image of correction one. No original Kafka position is reported. Recorded and publication timestamps describe the outbox. Legacy payloads without persisted identity, unavailable rows, missing sequences and identity conflicts return `UNAVAILABLE`.

`POST /api/v1/calendar/evidence/{segment}` records up to 64 verified `REGULAR`, `SPECIAL` or `CLOSED` dates with a source reference, exact session bounds and optional publication instant. The server assigns its own recorded time. `GET /api/v1/calendar/evidence/{segment}/sessions?endDate=...&knownBy=...&count=...` scans at most 64 consecutive explicitly recorded calendar dates and returns up to 32 ordered trading sessions and their supporting closed dates. A coverage gap returns `UNAVAILABLE`. These routes use the existing service-token authentication. Only authorized reference-data operators should import checked exchange or equivalent evidence.

The V46 field expiringIndexContractsEnd records the separately published NSE equity-derivative cutoff for expiring index contracts. It falls after the session open and at or before its close. It is absent on closed days and other segments. The evidence read returns it separately from the segment session end. Operational schedules carry no verified knowledge boundary. [NSE expiry timing](https://nsearchives.nseindia.com/web/mediaattachment/2026-11/FAQs_for_CM_and_FO_FOR_CAS_2.0_20261109152618.pdf#page=6)

Kite instruments retain their provider venue and segment. With V47, non-tradable index identities can carry provider zero lot and tick values. Omit those inapplicable quantities in QFAE manifests. A zero Kite future strike represents an absent strike. Tradable lot and tick sizes and option strikes still require positive values.

The [2026 NSE F&O holiday circular](https://nsearchives.nseindia.com/content/circulars/FAOP71777.pdf) and [2026 NSE Capital Market holiday circular](https://nsearchives.nseindia.com/content/circulars/CMTR71775.pdf) establish published holiday evidence. Session times and amendments require verification before import. The default calendar and these circulars alone do not supply a complete verified 2026 timeline.

For CANDLE_CORRECTED, correctionSequence is the persisted bucket ordinal. Concurrent late-tick corrections derive their before/after values under the same row lock as the mutation. Redelivery uses the original correction identity. A consumer must tolerate out-of-order delivery and withhold replacement while its predecessor is missing. Normalized quote snapshots carry no correction or retraction operation. Consecutive observations with equal normalized provider fields are deduplicated per instrument. Ingress time by itself does not create a new provider observation. Changed depth, trade quantities, reported totals or provenance fields remain independently admissible under the quality rules. A connection or per-instrument snapshot stream does not establish exchange-wide completeness. The [joint qualification report](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/11-roadmap/NIFTY_SERVICE_1_2_FINAL_QUALIFICATION_REPORT.md) records the remaining cash and derivative candle gates before Feature Engineering consumes corrected data.

**Purpose:** a single, concise onboarding document for Codex or any other independent
coding assistant beginning Service 2 (Analytics) or Service 3 (Feature Engineering)
development against Service 1 (Market Broker Data Cluster, MBDC; formerly Market
Data Service, this repository). It summarizes every consumer-facing contract
Service 1 actually exposes today, with links to the authoritative deep-dive
documents for full detail.
Every fact below is sourced from this repository's current code and documentation —
nothing here is aspirational or proposed-but-unimplemented unless explicitly marked.

---

## 1. Service 1 architecture summary

Service 1 ingests, normalizes, validates, aggregates, corrects, persists and
distributes Indian-equity/derivatives market data. Two parallel paths exist:

- **Live path:** broker WebSocket → binary decode → normalize → canonical-instrument
  resolve → quality-validate/dedup → candle aggregate → persist (TimescaleDB/Redis)
  → publish (Kafka).
- **Historical path:** broker REST backfill (candles) / ATM-relative rolling-option
  REST backfill (Dhan) → chunking/checkpointing → normalize/validate → persist →
  Kafka archive event → Flink streaming archival (`flink-datalake` module) →
  Iceberg/Parquet tables in Garage (S3-compatible object storage) → bounded REST
  query/export/lineage APIs.

Full detail: [`../13-ai-enablement/PROJECT_CONTEXT.md`](../13-ai-enablement/PROJECT_CONTEXT.md),
[`../02-architecture/`](../02-architecture/).

## 2. Supported live data categories

Published via Kafka only (no REST pull for live data):

- Normalized ticks (`marketdata.ticks.normalized`) — LTP, volume, OI, up to 5
  bid/ask depth levels (provider-dependent — see §20), exchange/last-traded/local
  receipt timestamps.
- Live candles at 1m/5m/15m (`marketdata.candles.{1m,5m,15m}`).
- Candle corrections (`marketdata.candles.corrected`) — see §12.

Full topic list/schemas: [`KAFKA_TOPICS_REFERENCE.md`](./KAFKA_TOPICS_REFERENCE.md).

## 3. Supported historical data categories

Two independent bulk-data categories, each with its own Iceberg table and access
path (not interchangeable — see §14):

- **Candles (OHLCV + OI)** — `historical.candles` Iceberg table, snapshot-pinned via
  `ResearchDatasetRevision` publication.
- **Rolling-option observations (Dhan ATM-relative)** — `historical.rolling_option_observations`
  Iceberg table (deliberately namespace-distinct from the live/short-retention
  Postgres table of the same base name). **Not** snapshot-pinned — no
  `ResearchDatasetRevision`-equivalent exists for this category yet (Part 5 D1).
- **Market depth is not available historically to S2/S3** — see §21.

## 4. Kafka topic names and event contracts

Authoritative source: [`KAFKA_TOPICS_REFERENCE.md`](./KAFKA_TOPICS_REFERENCE.md) (13
topics total, each with purpose/producer/consumer/payload/partition-key/retention
documented). Key topics for downstream consumption:

| Topic | Carries |
|---|---|
| `marketdata.ticks.normalized` | Live normalized ticks |
| `marketdata.candles.{1m,5m,15m}` | Live candles |
| `marketdata.candles.corrected` | Live candle corrections (internal-facing today, see §12) |
| `marketdata.historical.archive` | Candle archive events → consumed by Flink only, not an S2/S3-facing topic |
| `marketdata.historical.dataset-manifest` | Per-backfill-job dataset readiness |
| `marketdata.historical.research-dataset-revision` | Per-revision dataset readiness (the recommended "new data ready" signal) |
| `marketdata.historical.rolling-option-archive` + `.dlq` | Rolling-option archive events → consumed by Flink only |

## 5. Event keys and partitioning semantics

- Live ticks/candles are keyed by `canonicalInstrumentId` (stable per-instrument
  ordering within a partition).
- `RollingOptionOutboxDispatcher` keys by `rollingSeriesId` (preserves per-series
  ordering for archival).
- Dataset-manifest/research-dataset-revision events are keyed by dataset/revision
  identity, not instrument — no per-instrument ordering guarantee across these topics.

## 6. Message ordering guarantees and limitations

- Per-partition ordering only (standard Kafka guarantee); no cross-partition/
  cross-topic ordering guarantee.
- Delivery is **at-least-once everywhere** — no transactional producer, no
  `read_committed` consumer isolation level anywhere in this module. Both Kafka
  producer factories set `acks=all` + `enable.idempotence=true` (broker-level
  dedup of producer retries), but this does not make application-level delivery
  exactly-once. See §22 for consumer-side idempotency obligations.

## 7. Schema versions

Plain JSON (Jackson-serialized Java `record`s) everywhere — **no Avro/Protobuf, no
schema registry**. Compatibility is maintained by an explicit numeric
`schemaVersion` field on each payload, additive-only evolution, and a discriminator
`eventType` field where one topic carries multiple logical event kinds:

- `HistoricalArchiveRecord.schemaVersion` — currently `2`.
- `DatasetManifest.schemaVersion` — currently `2`.
- `EventMetadata.schemaVersion` (live events) — currently `1`.
- No MAJOR/MINOR compatibility policy is enforced in code (no producer/consumer
  contract test exists) — consumers must defensively tolerate unknown additional
  fields and check `schemaVersion` before assuming field semantics.

Full detail: [`S2_S3_DOWNSTREAM_INTEGRATION.md`](./S2_S3_DOWNSTREAM_INTEGRATION.md) §3.

## 8. Canonical instrument identity

Every live/historical record carries a stable `canonicalInstrumentId`
(cross-broker, point-in-time identity resolution — see
[`CODEBASE_NAVIGATION.md`](../13-ai-enablement/CODEBASE_NAVIGATION.md) for the
resolver). This is the join key S2/S3 should use, not any single provider's own
instrument token, since provider tokens can be remapped over time.

## 9. Provider-specific provenance

Every record also carries `provider` (enum: `KITE`/`DHAN`/`ANGEL_ONE`) and the
originating `providerInstrumentToken`/`providerInstrumentId`, preserved
end-to-end from decode through archival, so a consumer can always trace a
canonical record back to its literal upstream source. See
[`PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md)
for exactly which provider is active for live vs. historical data today (Kite is
the fixed active live broker; historical provider selection is independently
configurable, default Kite, Dhan also supported).

## 10. Timestamp definitions

Three distinct timestamps are preserved, never conflated:

- **Exchange timestamp** — the provider's wire-supplied exchange timestamp, when
  actually present on the wire.
- **Last-traded timestamp** — the provider's last-trade timestamp field.
- **Local receipt timestamp** — when S1's own process received the packet.

**Provenance labeling (Part 5 E1, closes KI-62):** when a provider omits the
dedicated exchange-timestamp field, S1 substitutes the last-traded timestamp as a
best-effort fallback, but now labels it `TimestampSource.LAST_TRADED_FALLBACK`
rather than misrepresenting it as `TimestampSource.EXCHANGE_WIRE`. Consumers that
filter or weight observations **by provenance** (e.g., preferring genuine wire
timestamps for latency-sensitive calculations) must check this label; consumers
that only need the `Instant` value itself are unaffected, since the value is
unchanged by this fix.

## 11. Candle and rolling-option semantics

- **Candles:** standard OHLCV + OI, 1m/5m/15m live plus Flink-derived additional
  timeframes (30m/1h/1d), session-aware (trading-calendar/special-session
  resolution — see `TradingCalendarService`).
- **Rolling-option observations:** Dhan ATM-relative option series, identified by a
  deterministic `rollingSeriesId` (stable across ingestion job retries — Part 5
  A2) carrying explicit `intervalMinutes` (Part 5 C2, previously only recoverable
  from the series-id hash). Observation upsert bumps the stored `revision` only
  when values genuinely differ; `logicalEventId` folds in `MAX(revision)` so a
  true retry is a no-op while a genuine correction republishes as a new archive
  event (Part 5 A2).

## 12. Correction and revision behavior

- Live candle corrections originate on S1's live path (`CandleCorrectionEngine`)
  and reach two parallel channels: `marketdata.candles.corrected` (internal
  reconciliation only — **no evidence of an established external S2/S3 consumer
  group**, not yet a documented S1 commitment for sub-minute correction
  notification) and an archive re-publish (`sourceSystem: "S1-LIVE-CORRECTION"`)
  that eventually flows through to the Iceberg table via the same Flink pipeline.
- **Known gap:** there is no dedicated "a previously published revision has since
  been corrected, re-consume it" push notification distinct from publishing an
  entirely new revision — see
  [`S2_S3_DOWNSTREAM_INTEGRATION.md`](./S2_S3_DOWNSTREAM_INTEGRATION.md) §2 for
  the exact mechanism and its limitation.
- A `ResearchDatasetRevision` is immutable once published; reprocessing always
  produces a new revision number. The rolling-option category has **no**
  equivalent revision/pinning concept (§3 above).

## 13. Dataset readiness requirements

Wait for `DATASET_READY` (dataset-manifest topic) or `REVISION_PUBLISHED`
(research-dataset-revision topic) before treating a dataset as safe to fully
consume — `JOB_COMPLETED` may correspond to a `PARTIAL` `completenessStatus`.
Dedupe guidance differs per topic — see §22.

## 14. Historical query APIs

- `GET /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/data`
  — bounded (â‰¤10,000 rows/request, paginated), snapshot-pinned OHLCV/OI query.
- `GET /api/v1/historical/rolling-options/data` — bounded, paginated
  (`truncated`-flagged) rolling-option query (Part 5 D1, closes KI-59); **not**
  snapshot-pinned (§3, §12).
- `GET /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/coverage`,
  `/quality`, `/constituents` — coverage/quality/constituent metadata for a
  published revision.

Full detail with example requests:
[`REST_API_REFERENCE.md`](./REST_API_REFERENCE.md) §6.

## 15. Parquet export interfaces

- `POST /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/exports`
  — asynchronous Parquet export job, scoped to one canonical instrument/timeframe/
  date-range, only from a `PUBLISHED` revision; poll
  `GET .../exports/{exportJobId}` for a `downloadUrl`/`downloadUrlExpiresAt` once
  `COMPLETED`.
- **No equivalent export job exists for rolling-option data** — only the bounded
  query endpoint (§14) is available for that category.

Full detail: [`REST_API_REFERENCE.md`](./REST_API_REFERENCE.md) §7.

## 16. Reference-data interfaces

REST-only (JSON batch-import style — no automated external data-source
integration for RBI rates / NSE corporate actions / index constituents in this
sandbox, see KI-52):

- `GET/POST /api/v1/reference-data/index-catalog`
- `GET/POST /api/v1/reference-data/index-constituents`
- `GET/POST /api/v1/reference-data/risk-free-rate`
- `GET /api/v1/reference-data/risk-free-rate/{seriesId}/latest-applicable?valuationDate=<date>&knownBy=<instant>&maxAge=PT168H` is the authenticated pricing lookup. It requires a positive freshness limit and a nonfuture knowledge cut. Observation and effective dates must be on or before the supplied valuation date. Declared availability, actual MBDC retrieval and stated publication (when present) must be on or before the knowledge cut. Only VALID revisions participate. Select by observation date descending, then revision descending. The chosen observation retains its distinct clocks and is classified AVAILABLE, STALE or UNAVAILABLE. A stale latest eligible observation is not replaced with an older candidate. The legacy availability-ordered series route and the exact-date correction route keep their existing semantics.
- `GET /api/v1/reference-data/risk-free-rate/{seriesId}/observations/{date}?knownBy=<instant>&maxAge=PT168H` returns the highest valid revision of that exact observation date. The caller must supply the knowledge boundary. The source availability timestamp, publication timestamp when present, and MBDC retrieval timestamp must be within the boundary. The response retains `AVAILABLE`, `STALE`, and `UNAVAILABLE`. This lookup lets QFAE detect corrections to an older rate while keeping the newer observation active. The existing latest lookup keeps its selection semantics.
- `GET/POST /api/v1/reference-data/corporate-actions`

Instrument contract-spec history (effective-dated contract specs) is recorded
through `InstrumentContractSpecHistoryRecorder`. QFAE can read the selected recorded version using
`GET /api/v1/reference-data/contract-specs/{canonicalId}?provider=KITE&observedAsOf=<instant>`.
The authenticated endpoint requires the provider and explicit observation boundary. It returns
404 when no version matches. The response includes the recorded provider token, lot size, tick
size, status, effective start, source observation and optional publication clocks, lineage and
version. It omits the closing boundary because a later sync can set it. These are sync-observed
facts. Exact exchange-effective expiry and historical consumer visibility require separate evidence.

`POST /api/v1/reference-data/contract-specs/observed-batch` applies the same observed-as-of rule to 1 to 128 distinct `canonicalInstrumentIds` with a shared `provider` and `observedAsOf` in the JSON request. Each result uses the same fields as the single lookup. A missing record is omitted, so consumers requiring full evidence must match returned IDs against the request. Invalid input returns HTTP 400. The operation is read-only and uses the existing service-token authentication. QFAE requests one batch per provider per expiry cohort.

## 17. Authentication

Every endpoint except Spring Boot Actuator health/info requires
`Authorization: Bearer <token>`, enforced by `ServiceApiTokenFilter` — a static,
constant-time bearer-token comparison (no JWT/OAuth2, no per-route scoping). See
[`REST_API_REFERENCE.md`](./REST_API_REFERENCE.md) "Global conventions" for the
exact mechanism and the Actuator caveat.

## 18. Missing-value semantics

- Market depth: an absent depth level must never be interpreted as an empty
  order book, and an observed zero quantity must be distinguished from an
  unavailable quantity — see
  [`KAFKA_TOPICS_REFERENCE.md`](./KAFKA_TOPICS_REFERENCE.md) and the quality
  validation rules under `src/main/java/com/marketdata/quality/**` for the
  exact validators applied.
- Reference data (OI, corporate actions, etc.): absence is represented as a
  genuinely missing/null field, never a fabricated default — see
  `CRITICAL_INVARIANTS.md` invariants 1-2 (never fabricate or silently alter
  data).

## 19. Data-quality and availability semantics

Dedup/quality validators (`src/main/java/com/marketdata/quality/**`) reject or
flag duplicate, out-of-order, crossed/locked, and otherwise invalid observations
per provider/session semantics before publication; rejected observations are
preserved (DLQ/quarantine), not silently dropped, where existing recovery
infrastructure requires it. See `REQUIREMENTS_TRACEABILITY.md` FR-03 and the
dataset `/quality` endpoint (§14) for a published revision's own completeness
status (`FULL`/`PARTIAL`).

## 20. Known provider limitations

Full matrix: [`PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md).
Headline points:

- Select the approved Kite, Dhan or hybrid route explicitly. Only Kite has analytical candle authority.
- Kite Full and Dhan Full carry up to five levels per side. Dhan also supplies dedicated 20 and 200 side products with independent clocks. Check capacity and observed ranks.
- Historical coverage depends on the specific dated contract and provider. Dhan continuous-contract history remains unsupported.
- See the [versioned R1 handoff](../verification/VYT-E2E-10A-R1/09-HANDOFF.md) for entitlement, clock, depth, amendment, eligibility and interruption semantics.
- ATM-relative rolling-option history is Dhan-only; `/v2/charts/rollingoption`
  response shape has **not** been verified against a live Dhan API call (no
  credentials available, KI-51).
- Public broker depth/quote data never provides: exact queue position,
  individual institutional orders, hidden liquidity, actual dealer inventory,
  exact cancellation intensity, complete exchange trade-aggressor identity, or
  private stop-loss clusters. Do not assume otherwise in downstream analytics.

## 21. Retention and archive availability

- TimescaleDB retention (live `market_ticks`/`market_depth`/candle tables):
  bounded, chunk-drop gated on independently-verified (SHA-256 readback) remote
  archive promotion for **every** distinct trading date with expired data (Part
  5 B1); chunk drop is **disabled by default**
  (`marketdata.archive.remote.enabled=false`).
- Candle cold archive: Iceberg/Parquet in Garage, queryable via §14/§15.
- Rolling-option cold archive: Iceberg/Parquet in Garage, queryable via §14 only
  (no export).
- **Market-depth cold archive has no retrieval path at all** (Part 5 D3, KI-61):
  depth observations are already captured in the existing GZIP-JSONL cold
  tick-archival pipeline once a chunk ages out, but there is currently no code
  path to read that archive back. S2/S3 must not assume historical market-depth
  is accessible beyond TimescaleDB's live retention window.

## 22. Consumer idempotency obligations

- `marketdata.historical.dataset-manifest`: safe to dedupe on `eventId` alone —
  deterministic hash of `(datasetId, datasetVersion, eventType)`.
- `marketdata.historical.research-dataset-revision`: **not** safe to dedupe on
  `eventId` (random UUID per publish attempt) — dedupe on
  `(researchDatasetId, revisionNumber, eventType)` instead.
- Rolling-option archive events: dedupe on `logicalEventId`, which is stable
  across retries and only changes on a genuine revision bump (Part 5 A2).
- General rule: S1 guarantees it will eventually *attempt* delivery (durable
  outbox + recovery scheduler), not that a consumer will receive exactly one
  copy — all consumers must be idempotent on the identity fields above, not on
  "I received this topic message exactly once."

## 23. Snapshot reproducibility

- Candle data: `resolvedSnapshotId` (REST query response) / `icebergSnapshotId`
  (manifest) let a consumer deterministically re-read the exact same bytes —
  this is the real mechanism for safe replay/reprocessing, independent of Kafka
  delivery semantics.
- Rolling-option data: **no equivalent snapshot-pin exists** (§3, §12) — repeated
  queries may observe newly appended data; already-returned rows will not be
  silently mutated (revision-gated upsert, Part 5 A2), but there is no pinning
  guarantee across repeated calls.

## 24. Responsibilities explicitly assigned to Service 2 and Service 3

Per [`ADR-008`](../12-decisions/ADR-008-service-boundaries.md):

- **S2** owns pricing, implied volatility, Greeks, options/futures/volatility/
  liquidity analytics.
- **S3** owns feature engineering, feature serving, dataset/label generation for
  ML training.
- S1 must never implement pricing, Greeks, feature computation, or forecasting
  logic — any apparent instance inside S1 is a mislabeled/legacy artifact, not
  an intentional capability.
- S1's "dataset" (versioned OHLCV/OI slice) and S3's "dataset" (ML feature/label
  training set) are different concepts sharing a name — do not conflate them.

## 25. Pending cross-service runtime validation

No live, end-to-end S1→S2/S3 integration has been executed (S2/S3 do not yet
exist as running services in this environment). Specifically not yet exercised:

- A live consumer actually subscribing to `marketdata.historical.rolling-option-archive`,
  `marketdata.historical.dataset-manifest`, or
  `marketdata.historical.research-dataset-revision` from outside this repository.
- A live Kafka+Flink+Iceberg-JDBC-catalog+Garage end-to-end run for either the
  candle or rolling-option archival pipeline (both are only unit/H2-Iceberg
  tested as of this pass — see `IMPLEMENTATION_STATUS.md`).
- Live Dhan rolling-option API response-shape verification (no credentials
  available, KI-51).

## 26. Relevant implementation references and example payloads

- Kafka topic schemas, partition/retention config, and example JSON payloads for
  every topic: [`KAFKA_TOPICS_REFERENCE.md`](./KAFKA_TOPICS_REFERENCE.md).
- REST endpoint catalog with example `curl`/PowerShell requests:
  [`REST_API_REFERENCE.md`](./REST_API_REFERENCE.md).
- Deep-dive S1→S2/S3 integration narrative (corrections, schema-compatibility
  gaps vs. the proposed design, idempotency rationale):
  [`S2_S3_DOWNSTREAM_INTEGRATION.md`](./S2_S3_DOWNSTREAM_INTEGRATION.md).
- Field-level provider→canonical mapping: [`FIELD_MAPPING_REFERENCE.md`](../03-data-providers/FIELD_MAPPING_REFERENCE.md).
- Requirement-to-implementation traceability (status, tests, limitations per
  FR): [`REQUIREMENTS_TRACEABILITY.md`](../01-overview/REQUIREMENTS_TRACEABILITY.md).
- Known defects/limitations register: [`KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md),
  [`KNOWN_LIMITATIONS.md`](../11-knowledge-base/KNOWN_LIMITATIONS.md).

---

This document reflects repository state as of Part 5 (Prompt 5 of 5) of the
Service 1 final development-closure effort. It intentionally defers to the
documents linked above for exhaustive field-by-field detail rather than
duplicating them — update those documents first when implementation changes,
then update the relevant section reference here if the summary above becomes
stale.

## Java tick evidence extension (02A.2b)

Live normalized tick schema v1 gains optional payload.wireObservation. Existing consumers can ignore it. No key, event ID, topic or type changes. A missing object means unknown provenance for the additional fields.

- protocol identifies the decoder convention (KITE_V3). masterVersion is the resolved local UUID. packetIndex is zero-based in the frame and counts unsupported packets.
- fields.packetLength records actual bytes. fields.divisorPowerOfTen describes conversion of integer prices. dayOpen, dayHigh, dayLow and close are normalized decimals or absent. Use close as a provider reference only.
- fields.indexChangeRaw and extensionRaw preserve signed 32-bit patterns without claiming units. exchangeSeconds and lastTradeSeconds distinguish a present zero word from an absent field. Use timestampSource for effective time. systemIngressTimestamp records application ingestion before asynchronous work.
- The extension supplies neither exchange sequence nor subscription intent. Never infer venue time from receipt, cache freshness, Kafka time or publication. Replay of rows lacking V49 evidence marks source MISSING.

## IPC v3 isolation

The disabled [native evidence contract](../verification/VYT-E2E-DHAN-02C/09-IPC-PROTOCOL.md) requires its own Kafka topic and group. It carries raw integral words and partial observations. Never bind an existing downstream trade or quote reader to it. Existing topic names, event IDs and keys remain unchanged.
