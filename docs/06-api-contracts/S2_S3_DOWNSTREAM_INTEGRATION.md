# S1 → S2/S3 Downstream Integration (Analytics & Feature Engineering)

For provider selection, contract schedules and revision handling, use the [consumer handoff](../verification/VYT-E2E-10A-R1/09-HANDOFF.md). Legacy topic availability alone does not establish authority.

This document describes **only the S1-side integration boundary**: what Service 1
(Market Broker Data Cluster, MBDC; formerly Market Data Service, this repo) publishes that Service 2 (Analytics) and Service 3
(Feature Engineering) are positioned to consume. S2/S3 internal implementation is out
of scope and lives in their own repositories.

Grounding sources:
- [`KafkaTopicConfig`](../../src/main/java/com/marketdata/config/kafka/KafkaTopicConfig.java) / [`KafkaTopicProperties`](../../src/main/java/com/marketdata/config/kafka/KafkaTopicProperties.java)
- [`HistoricalArchiveEventPublisher`](../../src/main/java/com/marketdata/historical/archive/HistoricalArchiveEventPublisher.java), [`HistoricalArchiveRecord`](../../src/main/java/com/marketdata/historical/archive/HistoricalArchiveRecord.java)
- [`KafkaDatasetManifestEventPublisher`](../../src/main/java/com/marketdata/historical/manifest/KafkaDatasetManifestEventPublisher.java), [`DatasetManifest`](../../src/main/java/com/marketdata/historical/manifest/DatasetManifest.java), [`DatasetManifestEvent`](../../src/main/java/com/marketdata/historical/manifest/DatasetManifestEvent.java)
- [`KafkaResearchDatasetRevisionEventPublisher`](../../src/main/java/com/marketdata/historical/dataset/KafkaResearchDatasetRevisionEventPublisher.java), [`ResearchDatasetRevisionEvent`](../../src/main/java/com/marketdata/historical/dataset/ResearchDatasetRevisionEvent.java)
- `flink-datalake` module (`DataLakeArchiveJob`) — the Flink consumer that materializes `marketdata.historical.archive` into the Iceberg `historical.candles` table
- [`docs/archive/HISTORICAL_S2_S3_DATASET_CONTRACT.md`](../archive/HISTORICAL_S2_S3_DATASET_CONTRACT.md) — the **proposed/recommended design** this implementation is a verified subset of (clearly marked `PROPOSED` in that document; treat anything here that cites it as "design intent," and anything cited from source code as "actually implemented")
- Historical REST query surface: `ResearchDatasetController`/`ExportController` (see `REST_API_REFERENCE.md`)

---

## 1. What S1 actually publishes for downstream consumption

There are **three distinct mechanisms** by which data crosses the S1 → S2/S3
boundary today. They are independent and not interchangeable:

### 1.1 Bulk historical data — via the Iceberg data lake (not Kafka)
- **Path:** `HistoricalArchiveEventPublisher` publishes one `HistoricalArchiveRecord`
  JSON event per persisted/corrected candle onto `marketdata.historical.archive`
  (Kafka) → consumed exclusively by the Flink `DataLakeArchiveJob`
  (`flink-datalake` module) → written to the Iceberg table `historical.candles`
  (Garage/S3-compatible object storage).
- **This is the actual bulk data transfer mechanism for S2/S3.** Kafka here is an
  internal implementation detail of S1's own data-lake ingestion pipeline, not a
  topic S2/S3 are expected to subscribe to directly — the durable, queryable surface
  S2/S3 consume from is the **Iceberg table itself** (time-travel-queryable by
  `icebergSnapshotId`), plus the bounded REST query API
  (`GET /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/data`,
  which is explicitly snapshot-pinned via its `resolvedSnapshotId` response field —
  see `REST_API_REFERENCE.md` §6) and the asynchronous Parquet export API
  (`POST .../exports`, §7) for bulk extraction.
- Every archived record carries `canonicalInstrumentId` (cross-broker stable
  identity), `provider`/`providerInstrumentToken` (full upstream traceability),
  `sourceJobId`/`sourceChunkId` (links back to the originating backfill job/chunk or
  live-correction event), and `schemaVersion` (currently `2`) for forward
  compatibility.

### 1.2 Dataset lifecycle/readiness signaling — via Kafka
Two **distinct, non-overlapping** topics signal "this bulk dataset is ready to
consume," each covering a different S1-side dataset concept:

| Topic | Covers | Trigger |
|---|---|---|
| `marketdata.historical.dataset-manifest` | One `(datasetId, datasetVersion)` = one historical **backfill job**'s output (single instrument/timeframe/date-range) | **Manual only** — `POST /api/v1/historical/jobs/{jobId}/manifest/publish` |
| `marketdata.historical.research-dataset-revision` | One **research dataset revision** = a possibly multi-instrument, versioned, published dataset scope (`ResearchDatasetRevision`) | Automatic, as part of `ResearchDatasetRevisionPublicationService`'s revision-publication workflow |

Both reuse the same envelope convention (`eventId`, `eventType`, dataset identity,
`emittedAt`, payload) and the same at-least-once delivery model described in
`KAFKA_TOPICS_REFERENCE.md`.

**Consumption guidance for S2/S3 (per source + the proposed contract doc):**
- Wait for `DATASET_READY` / `REVISION_PUBLISHED` (not `JOB_COMPLETED`) before
  treating a dataset as safe to fully consume — `JOB_COMPLETED` may correspond to a
  `PARTIAL` `completenessStatus`.
- Dedupe on `eventId`, not `(datasetId, datasetVersion)` alone — see
  "Idempotency/exactly-once caveats" below for which topics actually make this safe.
- A manifest/revision is immutable once published; reprocessing always produces a
  **new** version/revision number rather than mutating a prior one in place.

### 1.3 Point-in-time/bounded REST query and export (synchronous pull)
For consumers that prefer pull-based access over Kafka event-driven ingestion:
- `GET /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/data`
  — bounded (≤10,000 rows per request, paginated), snapshot-pinned OHLCV/OI query.
- `POST /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/exports`
  — asynchronous Parquet export job, scoped to one canonical instrument/timeframe/date-range,
  **only from a `PUBLISHED` revision**; polling `GET .../exports/{exportJobId}`
  returns a `downloadUrl`/`downloadUrlExpiresAt` once `COMPLETED`.
- `GET /api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/lineage`
  — per-constituent provenance. The sourceJobId field is the acquisition
  identifier. The processing metadata and Iceberg snapshot identify the first
  publication of that exact contribution. The top-level revisionProducedByJobId
  identifies the requested revision's publisher. A correction link applies only
  to its matching instrument, trading date and timeframe.

All of the above require the same `ServiceApiTokenFilter` bearer-token
authentication as every other non-permitted endpoint (see `REST_API_REFERENCE.md`).

### 1.4 Rolling-option (Dhan ATM-relative) historical data (Part 5 / D1)
A second, structurally parallel but **independent** bulk-data surface exists for
Dhan ATM-relative rolling-option observations (`RollingOptionObservation`,
ingested via `DhanRollingOptionClient`/`RollingOptionIngestionCoordinator`, see
`REQUIREMENTS_TRACEABILITY.md` FR-10a/FR-23):

- **Path:** `RollingOptionOutboxDispatcher` publishes `RollingOptionArchiveEvent`
  JSON events onto `marketdata.historical.rolling-option-archive` (Kafka) →
  consumed exclusively by the Flink `RollingOptionArchiveJob` (`flink-datalake`
  module) → written to the Iceberg table `historical.rolling_option_observations`
  (deliberately namespace-distinct from the live/short-retention Postgres table of
  the same base name — see `IMPLEMENTATION_STATUS.md` Batch 8 note).
- **Bounded query/export access (added Part 5, closes KI-59):**
  `GET /api/v1/historical/rolling-options/data` provides a bounded,
  resource-safe (paginated, `truncated`-flagged) read path backed by
  `IcebergRollingOptionHistoricalQueryReader` / `RollingOptionHistoricalQueryService`.
  Unlike the candle path (§1.1/1.3), this is **not** snapshot-pinned via a
  `ResearchDatasetRevision`-equivalent publication/pinning concept — there is no
  rolling-option analogue of `resolvedSnapshotId`/revision immutability yet. A
  consumer repeating the same query later may observe additional data appended
  since the prior call; it will not observe already-returned rows mutated, since
  observation upsert only bumps `revision` on a genuine value change (Part 5 A2),
  but there is no pinning mechanism to *guarantee* a stable read across repeated
  calls the way the candle revision/export path does.
- Every archived observation carries `canonicalInstrumentId`, `provider`,
  `rollingSeriesId` (deterministic series identity, stable across ingestion job
  retries — Part 5 A2), `intervalMinutes` (added Part 5 C2, previously only
  recoverable from the series-id hash, not from the archived record itself), and
  `logicalEventId` (idempotency key, folds in `MAX(revision)` so retries are
  no-ops while genuine corrections republish).
- **Known limitation:** downstream consumers must not assume parity with the
  candle path's snapshot-pin/export/lineage guarantees for this data category —
  only the bounded query endpoint exists; there is no Parquet async-export job,
  no dataset-manifest/revision publication, and no lineage endpoint for
  rolling-option data as of Part 5.

### 1.5 Market-depth and tick-level provenance limitations (Part 5)
- **Market-depth historical retrieval is not available to S2/S3.** Market-depth
  observations captured on the live path (embedded in `market_ticks.market_depth`
  JSONB) are already included in the existing GZIP-JSONL cold tick-archival
  pipeline once a TimescaleDB chunk ages out, but **no retrieval/restore path
  exists for that archive** (confirmed Part 5 D3, documented as **KI-61**). S2/S3
  must not assume historical market-depth is queryable beyond TimescaleDB's live
  retention window; chunk drop is disabled by default, so in practice the data is
  not yet lost, but it is also not currently *accessible* downstream once
  archived.
- **Exchange-timestamp provenance now distinguishes a genuine wire timestamp from
  a last-traded-timestamp fallback (Part 5 E1, closes KI-62).** Consumers of
  `NormalizedTick.exchangeTimestamp()`/`exchangeTimestampSource()` (or the
  equivalent persisted/archived field) should check
  `TimestampSource.LAST_TRADED_FALLBACK` vs. `TimestampSource.EXCHANGE_WIRE`
  rather than assuming every populated exchange timestamp reflects a genuine
  provider-supplied wire value — for ticks where the provider omitted the
  dedicated exchange-timestamp field, S1 substitutes the last-traded timestamp
  and now labels it accordingly. The underlying `Instant` value itself is
  unchanged by this fix; only its provenance label changed, so no downstream
  numeric/ordering logic needs to change, but any logic that filters or weights
  observations **by provenance** should be updated to recognize the new label.

---

## 2. How corrections propagate downstream

Corrections originate on the **live** ingestion path (`CandleCorrectionEngine`,
outside this document's scope) and reach S2/S3 through two parallel, not fully
synchronized, channels:

1. **Live correction event** → `marketdata.candles.corrected` (Kafka). This is
   consumed in-repo by `CandleCorrectionReconciliationConsumer`, which marks the
   affected Iceberg partition stale and triggers automatic re-derivation
   (`StalePartitionReprocessingScheduler` → `DerivationOrchestrationService`). This
   topic is **not currently positioned as an S2/S3-facing contract** — no evidence of
   an external consumer group was found; S2/S3 would need their own listener on this
   topic if they want sub-minute correction notification, which is not yet an
   established/documented S1 commitment.
2. **Archive re-publish** — `HistoricalArchiveEventPublisher.publishCorrectedCandle`
   republishes the corrected candle onto `marketdata.historical.archive` with
   `sourceSystem: "S1-LIVE-CORRECTION"` and a fixed sentinel `sourceJobId`
   (`LIVE_CORRECTION_PSEUDO_JOB_ID`), carrying `archiveSequence` so a consumer can
   order multiple corrections to the same bucket. This flows through the same Flink
   → Iceberg path as regular backfilled candles, so **S2/S3 consuming from the
   Iceberg table will eventually see the corrected value**, but only after:
   - the stale-partition reprocessing scheduler picks it up (polling cadence, not
     instantaneous),
   - the Flink job's own consumption/compaction cadence catches up.
3. **Lineage visibility:** `DatasetLineageController`'s `triggeredByCorrection` /
   `correctionClaimedGeneration` fields let a consumer determine, after the fact,
   whether a given published revision's constituent was produced as a correction
   reprocessing rather than an original backfill — this is the only explicit,
   queryable signal that a correction occurred, since there is no dedicated
   "correction occurred" Kafka event aimed at S2/S3.

**Known gap:** there is no dataset-manifest-style "this previously published
dataset/revision has since been corrected, re-consume it" push notification distinct
from publishing an entirely new revision/version. A consumer that only watches
`DATASET_READY`/`REVISION_PUBLISHED` for *new* datasets will not learn that an
*already-consumed* revision's underlying Iceberg data was corrected in place at the
storage layer unless S1 publishes a new revision for it — verify this against
`ResearchDatasetRevisionPublicationService`'s actual revisioning trigger conditions
before assuming correction-driven re-publication is guaranteed for every correction.

---

## 3. Schema compatibility

**There is no Avro/Protobuf and no schema registry anywhere in this module.**
Compatibility is maintained entirely by convention:

| Mechanism | How it works | Where |
|---|---|---|
| Plain JSON, POJO/record-based | Every Kafka payload is a Jackson-serialized Java `record`; consumers deserialize JSON directly (no IDL/binary schema negotiation) | All topics, `JsonSerializer`/`JsonDeserializer` |
| Explicit `schemaVersion` field | Numeric version on the payload itself; consumers must check it before assuming field semantics, and must tolerate unknown additional fields (forward-compatible parsing) | `HistoricalArchiveRecord.schemaVersion` (currently `2`), `DatasetManifest.schemaVersion` (currently `2`), `EventMetadata.schemaVersion` (per `EventType`, currently `1` for all live event types) |
| Additive-only evolution policy | New fields are added as nullable/defaulted rather than breaking existing ones (explicitly documented, e.g. `HistoricalArchiveRecord.archiveSequence` added in schema v2 as an additive field under a stated "D7 schema-evolution policy") | `HistoricalArchiveRecord`, `DatasetManifest` |
| `eventType` discriminator | Lets one topic (`dataset-manifest`) carry multiple logical event kinds (`DATASET_READY`/`JOB_COMPLETED`/`JOB_FAILED`) without a schema split | `DatasetManifestEventType`, `ResearchDatasetRevisionEventType` |
| Independent envelope vs. payload versioning | `MarketEventEnvelope<T>` itself has no version field distinct from `EventMetadata.schemaVersion`; the proposed contract doc recommends a separate `envelopeVersion` but this is **not implemented** | `MarketEventEnvelope` |

**Known gap vs. the proposed contract:** `docs/archive/HISTORICAL_S2_S3_DATASET_CONTRACT.md`
§2.8 recommends MAJOR/MINOR semantic versioning rules and an explicit "S1 guarantees
at least N-1 schemaVersion MAJOR support" policy; neither is enforced in code today
(no version-compatibility check exists on the producer or consumer side — a producer
bumping `schemaVersion` does not currently trip any compile-time or run-time
contract test against known S2/S3 expectations, since no such contract test exists in
this repository).

**Known gap vs. the proposed contract (topic split):** the proposed design (§3 of
that document) recommends *two* separate topics —
`historical.dataset.events` (lifecycle) and `historical.dataset.manifests`
(full payload, optionally compacted) — to bound message size and give lifecycle
events independent retention/compaction from full manifests. The actual
implementation uses a **single combined topic**
(`marketdata.historical.dataset-manifest`) carrying the full manifest inline on every
lifecycle event, and that topic is **not** compacted (relies on broker default — see
`KAFKA_TOPICS_REFERENCE.md` Topic 10's known-issue). If manifest payload size grows
significantly (e.g. very large multi-instrument `missingDataSummary` arrays), this
is a scaling risk the proposed split was meant to avoid.

---

## 4. Idempotency / exactly-once caveats for downstream consumers

S1's Kafka delivery is **at-least-once everywhere**, never exactly-once (see
`KAFKA_TOPICS_REFERENCE.md` for the full explanation: no transactional producer, no
`read_committed` consumer isolation level anywhere in this module). Concretely, for
S2/S3 integration:

- `marketdata.historical.dataset-manifest`: **safe to dedupe** — `eventId` is a
  deterministic hash of `(datasetId, datasetVersion, eventType)`, so a retried
  publish (producer retry, recovery-scheduler resubmission, or manual
  re-publish via the REST endpoint) reproduces the identical `eventId`.
- `marketdata.historical.research-dataset-revision`: **not** safe to dedupe on
  content alone — `eventId` is a random `UUID` per publish attempt, with **no**
  deterministic-regeneration guarantee; a retried publish after a transient Kafka
  failure could in principle appear as a "new" event to a naive consumer. S2/S3
  should instead dedupe on `(researchDatasetId, revisionNumber, eventType)`, which
  is logically unique even though `eventId` is not stable across retries.
- Both topics' *publication itself* (not the Kafka delivery) is tracked via a
  durable outbox table in S1's own Postgres database
  (`dataset_manifest_publications` / `research_dataset_revision_publications`) with
  an automatic recovery scheduler that retries publication after a crash or Kafka
  outage — this guarantees **S1 will eventually attempt to publish**, not that
  S2/S3 will receive exactly one copy.
- The underlying Iceberg data itself is the one place S1 gives a genuinely strong
  consistency guarantee: `resolvedSnapshotId` (REST) / `icebergSnapshotId` (manifest,
  proposed) let a consumer re-read the exact same bytes deterministically, which is
  the real mechanism for safe replay/reprocessing, independent of Kafka delivery
  semantics.

---

## 5. Summary: integration surface at a glance

| Concern | Mechanism | Topic / endpoint |
|---|---|---|
| Bulk historical OHLCV+OI data | Iceberg table (via internal Flink pipeline) + bounded REST query/export | `historical.candles` Iceberg table; `GET .../data`; `POST .../exports` |
| Bulk historical rolling-option data (Part 5 / D1) | Iceberg table (via internal Flink pipeline) + bounded REST query (no export/revision-pinning yet) | `historical.rolling_option_observations` Iceberg table; `GET /api/v1/historical/rolling-options/data` |
| "New dataset ready" signal (single backfill job) | Kafka, manual trigger | `marketdata.historical.dataset-manifest` |
| "New dataset ready" signal (research dataset revision) | Kafka, automatic on publish | `marketdata.historical.research-dataset-revision` |
| Correction propagation | Internal reprocessing + archive re-publish; no dedicated external-facing correction event | `marketdata.candles.corrected` (internal only) → re-derivation → Iceberg update |
| Provenance/audit | REST, read-only | `GET .../lineage` |
| Live tick/candle streaming | Kafka (not established as an S2/S3 contract today) | `marketdata.ticks.normalized`, `marketdata.candles.{1m,5m,15m}` |
| Historical market-depth | **Not available downstream** — captured in cold archive, no retrieval path (KI-61) | n/a |
