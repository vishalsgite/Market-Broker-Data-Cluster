# Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service) — Kafka Topics Reference

Every topic below is grounded in:
- Topic name constants/defaults: [`KafkaTopicProperties`](../../src/main/java/com/marketdata/config/kafka/KafkaTopicProperties.java) + [`application.yml`](../../src/main/resources/application.yml) `marketdata.topics.*`
- Partition/replication/retention provisioning: [`KafkaTopicConfig`](../../src/main/java/com/marketdata/config/kafka/KafkaTopicConfig.java) (`@Bean NewTopic` definitions)
- Producer factories/serialization/delivery settings: [`KafkaProducerConfig`](../../src/main/java/com/marketdata/config/kafka/KafkaProducerConfig.java)
- Consumer factory/listener settings: [`KafkaConsumerConfig`](../../src/main/java/com/marketdata/historical/derivation/KafkaConsumerConfig.java)

**Configured values below are the dev/default `docker-compose.yml` single-broker
setup** (`apache/kafka:3.9.0`, one KRaft node, `KAFKA_PROCESS_ROLES: broker,controller`).
Every topic is provisioned with `replicas(1)`. This is explicitly flagged as a
known-issue per topic below — **recommended production value is `replicas ≥ 3`**
(with `min.insync.replicas ≥ 2`) for any topic whose producer uses `acks=all`,
otherwise the "durability" the idempotent/`acks=all` producer settings imply is not
actually backed by broker-level redundancy.

## Serialization format (all topics)
JSON, via `org.springframework.kafka.support.serializer.JsonSerializer` /
`ErrorHandlingDeserializer`-wrapped `JsonDeserializer`, backed by the application's
shared Jackson `ObjectMapper`. There is **no Avro/Protobuf and no schema registry**
anywhere in this module — see `S2_S3_DOWNSTREAM_INTEGRATION.md` for how schema
compatibility is instead maintained by convention (additive-only fields +
`schemaVersion`/`eventType` discriminators).

## Producer factories (shared across topics)
Two `KafkaTemplate` beans, selected per-topic by the publisher:

| Bean | Used for | `acks` | Idempotence | Compression | Notes |
|---|---|---|---|---|---|
| `tickKafkaTemplate` (`@Primary`) | `normalized-ticks` | `all` | `true` | `snappy` | Low-latency: 64 KB batch, 5 ms linger, `MAX_IN_FLIGHT=5` (ordering preserved per KIP-185 since Kafka 1.0), 30s delivery timeout, falls back to disk spool on failure. |
| `durableKafkaTemplate` | all other producer topics | `all` | `true` | `zstd` | `MAX_IN_FLIGHT=1` (strict per-partition ordering), 60s delivery timeout, falls back to disk spool on failure. |

Both templates merge Spring Boot's `spring.kafka.*` properties (so
`spring.kafka.security.*`/`spring.kafka.ssl.*`/`spring.kafka.sasl.*` are respected if
set) with explicit reliability overrides. **`spring.kafka.producer.acks: 1`** is set
in `application.yml`, but both `KafkaProducerConfig` factories override it to `all`
in Java — the Java-side config always wins since it's applied after the base map.

## Delivery semantics (actual, not aspirational)
**At-least-once**, not exactly-once, for every topic. The idempotent producer
(`enable.idempotence=true`) prevents **duplicate publishes from producer retries**
within a single producer session, and `MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION` bounds
preserve ordering — but there is no transactional/exactly-once-semantics (EOS)
producer-consumer pipeline (no `transactional.id`, no `read_committed` isolation
level configured anywhere). Specifically:
- A publish that fails after retries falls back to on-disk spooling
  (`PublishingDlqHandler`/`FallbackDiskSpooler`) and is
  replayed later by a dedicated replay engine — this replay can reintroduce a
  duplicate if the original publish actually succeeded but the ack was lost.
  `DatasetManifestEventFactory` mitigates this one topic's duplicates via a
  **deterministic `eventId`** (hash of `datasetId|datasetVersion|eventType`) so
  consumers can dedupe; most other topics do not have this mitigation.
  `CandleCorrectionRecord.correctionId` (a `UUID`) offers the same dedupe key for the
  corrected-candles topic if a consumer chooses to use it.
  `ResearchDatasetRevisionEvent.eventId` is a plain random `UUID` with **no**
  deterministic-dedup guarantee on retry.
  The historical-archive topic (Topic 8) instead uses a database-backed
  transactional outbox (`historical_archive_outbox`, `V38`) with a deterministic
  `logicalEventId`, giving the same dedupe-on-retry guarantee as the
  dataset-manifest topic — see Topic 8 below (Batch 2 / R1.10-R1.14; replaces the
  prior `HistoricalArchiveSpooler`/`HistoricalArchiveSpoolReplayEngine` disk-spool
  mechanism).
- The sole consumer in this module (`CandleCorrectionReconciliationConsumer`) uses
  manual, at-least-once acknowledgment (`AckMode.MANUAL_IMMEDIATE`) and relies on the
  downstream operation (`StaleCandlePartitionService.markStale`) being idempotent,
  not on exactly-once Kafka delivery.

## Ordering guarantees (actual)
Partition key = **canonical instrument id** where resolvable
([`PartitionKeyResolver`](../../src/main/java/com/marketdata/publishing/kafka/PartitionKeyResolver.java)),
falling back to `"kite:" + instrumentToken` when no canonical mapping exists yet (a
metric `recordCanonicalIdFallback()` is incremented so this is observable). This
guarantees per-instrument ordering **within a partition**, not global ordering across
instruments. Exceptions: `marketdata.system.events` is keyed by `MarketSegment` name,
and `marketdata.historical.dataset-manifest` / `marketdata.historical.research-dataset-revision`
are keyed by `datasetId`/`researchDatasetId` respectively (ordering is per
dataset/revision lineage, not per instrument).

---

## Topic 1 — `marketdata.ticks.normalized`

| Property | Value |
|---|---|
| Purpose | Live, normalized (validated/quality-checked) market ticks |
| Producer | [`KafkaTickEventPublisher`](../../src/main/java/com/marketdata/publishing/kafka/KafkaTickEventPublisher.java) (via `tickKafkaTemplate`) |
| Consumer(s) in this repo | **None** — consumed only by external services (per `KafkaConsumerConfig` Javadoc: "every topic in this module has only producers" except the one correction-reconciliation listener documented below) |
| Payload | `MarketEventEnvelope<NormalizedTick>` |
| Partition key | Canonical instrument id (fallback `kite:<token>`) |
| Partitions (configured) | `16` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `172,800,000 ms` (48 hours) |
| Compression | `snappy` |
| Delivery semantics | At-least-once; idempotent producer prevents retry-duplicates only |
| Serialization | JSON (`JsonSerializer`) |

Example payload (`MarketEventEnvelope<NormalizedTick>`):
```json
{
  "metadata": {
    "eventId": "a1b2c3d4-0000-0000-0000-000000000001",
    "eventType": "TICK_NORMALIZED",
    "schemaVersion": 1,
    "instrumentToken": 256265,
    "timestamp": "2025-06-26T09:15:01.234Z",
    "producerEpochNanos": 123456789000,
    "traceId": "1234567890",
    "sourceInstanceId": "s1-ingest-01",
    "canonicalInstrumentId": "NSE_EQUITY:NIFTY50:INDEX"
  },
  "payload": {
    "instrumentToken": 256265,
    "systemIngressTimestamp": "2025-06-26T09:15:01.200Z",
    "lastPrice": 23500.15,
    "lastTradedQuantity": 75,
    "totalVolume": 1520300,
    "averagePrice": 23498.40,
    "openInterest": null,
    "oiDayHigh": null,
    "oiDayLow": null,
    "exchangeTimestamp": "2025-06-26T09:15:01.100Z",
    "timestampSource": "EXCHANGE",
    "lastTradedTimestamp": "2025-06-26T09:15:01.100Z",
    "marketDepth": null,
    "totalBuyQuantity": 42000,
    "totalSellQuantity": 39500
  }
}
```

The gateway appends `/<provider>/accepted-live-v1` to the existing `metadata.sourceInstanceId` when a tick passes live acceptance. Historical replay uses the ordinary instance identifier. The suffix survives the existing disk spool envelope and lets the topic-pinned MBDC SQL recovery consumer distinguish accepted live input from historical replay and legacy envelopes.

**`marketDepth` is `null` whenever the subscription mode for this instrument did not
request depth** (`MODE_LTP`/`MODE_QUOTE`), or when the provider's packet type carries no
depth (see `FIELD_MAPPING_REFERENCE.md`'s depth-capability matrix) — this is never
interpreted downstream as "observed empty order book". When depth **is** captured
(`MODE_FULL`/`FULL` subscription), the same field looks like this (`OrderBookDepth`,
`DepthEntry[]`, up to 5 levels per side as actually supplied by the provider; a level
genuinely absent from the provider packet is represented by `DepthEntry.EMPTY`
(`price=0`, `quantity=0`, `orders=0`), which is **not** the same claim as "observed zero
liquidity at a real price level" — see Batch 7 provider capability notes below):
```json
"marketDepth": {
  "bids": [
    { "price": 23499.95, "quantity": 150, "orders": 3 },
    { "price": 23499.90, "quantity": 225, "orders": 5 },
    { "price": 23499.85, "quantity": 80,  "orders": 2 },
    { "price": 23499.80, "quantity": 310, "orders": 7 },
    { "price": 23499.75, "quantity": 60,  "orders": 1 }
  ],
  "asks": [
    { "price": 23500.20, "quantity": 120, "orders": 2 },
    { "price": 23500.25, "quantity": 200, "orders": 4 },
    { "price": 23500.30, "quantity": 95,  "orders": 3 },
    { "price": 23500.35, "quantity": 180, "orders": 6 },
    { "price": 23500.40, "quantity": 50,  "orders": 1 }
  ]
}
```

Batch 7 provider capability notes (depth):
- Kite Connect `FULL` mode packets supply exactly 5 bid + 5 ask levels per
  update, always as a **complete replacement snapshot** of those 5 levels (never an
  incremental delta against a prior snapshot) — see `KiteBinaryPacketDecoder.parseFullPacket`.
  There is no sequence number on the depth sub-block itself; ordering/staleness
  relies on the tick's own `exchangeTimestamp`/`systemIngressTimestamp`.
  Kite does **not** expose individual order identities, queue position within a
  price level, or a complete exchange order-event stream — `orders` is an
  aggregate order *count* at that price level only.
- Angel One/Dhan have no Java-side binary tick decoder at all (KI-18) — their live
  ticks depend entirely on the Rust sidecar (off by default), and whether
  sidecar-decoded packets for these providers re-enter this same
  `DefaultTickNormalizationMapper`/`DepthNormalizationMapper` pipeline — and therefore
  whether `marketDepth` is ever populated for them — is itself unresolved and
  explicitly tracked as **not yet traced** (KI-25). Only `KiteBinaryPacketDecoder`
  is confirmed, in this Java codebase, to construct `RawMarketDepth`/populate
  `marketDepth`. Do not infer provider depth capability from this document alone;
  see `docs/03-data-providers/PROVIDER_CAPABILITY_MATRIX.md` and `KNOWN_ISSUES.md`
  for the verified, current status per provider.

---

## Topic 2 — `marketdata.candles.1m`

| Property | Value |
|---|---|
| Purpose | Finalized (closed) 1-minute OHLCV candles |
| Producer | [`KafkaDurableEventPublisher`](../../src/main/java/com/marketdata/publishing/kafka/KafkaDurableEventPublisher.java) (via `durableKafkaTemplate`) |
| Consumer(s) in this repo | None |
| Payload | `MarketEventEnvelope<CandleBar>` |
| Partition key | Canonical instrument id (fallback `kite:<token>`) |
| Partitions (configured) | `8` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `2,592,000,000 ms` (30 days) |
| Compression | `snappy` |
| Delivery semantics | At-least-once |
| Serialization | JSON |

Example payload (`CandleBar` fields):
```json
{
  "metadata": { "eventId": "...", "eventType": "CANDLE_ONE_MINUTE", "schemaVersion": 1,
                "instrumentToken": 256265, "timestamp": "2025-06-26T09:16:00Z",
                "traceId": "1234567890", "canonicalInstrumentId": "NSE_EQUITY:NIFTY50:INDEX" },
  "payload": {
    "instrumentToken": 256265,
    "bucketStartTime": "2025-06-26T09:15:00Z",
    "bucketEndTime": "2025-06-26T09:16:00Z",
    "timeFrame": "ONE_MINUTE",
    "open": 23498.00, "high": 23502.50, "low": 23497.10, "close": 23500.15,
    "volume": 184200, "openInterest": null, "tickCount": 312,
    "isClosed": true, "isSynthetic": false,
    "generatedAt": "2025-06-26T09:16:00.050Z"
  }
}
```

---

## Topic 3 — `marketdata.candles.5m`

| Property | Value |
|---|---|
| Purpose | Finalized 5-minute OHLCV candles |
| Producer | `KafkaDurableEventPublisher` (routes by `CandleBar.timeFrame()`/`EventType`) |
| Consumer(s) in this repo | None |
| Payload | `MarketEventEnvelope<CandleBar>` (same shape as above, `timeFrame: "FIVE_MINUTE"`) |
| Partition key | Canonical instrument id (fallback) |
| Partitions (configured) | `8` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `2,592,000,000 ms` (30 days) |
| Compression | `snappy` |
| Delivery semantics | At-least-once |
| Serialization | JSON |

Known issue (documented in-code, see `KafkaTopicConfig.candles5mTopic()` comment,
"G19"): this topic previously had **no explicit `@Bean`** and relied on broker
auto-creation; it now has an explicit `NewTopic` bean, but verify broker
`auto.create.topics.enable` is not silently masking a future similar gap for other
topics (see `marketdata.historical.dataset-manifest` below, which still has none).

---

## Topic 4 — `marketdata.candles.15m`

| Property | Value |
|---|---|
| Purpose | Finalized 15-minute OHLCV candles |
| Producer | `KafkaDurableEventPublisher` |
| Consumer(s) in this repo | None |
| Payload | `MarketEventEnvelope<CandleBar>` (`timeFrame: "FIFTEEN_MINUTE"`) |
| Partition key | Canonical instrument id (fallback) |
| Partitions (configured) | `8` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `2,592,000,000 ms` (30 days) |
| Compression | `snappy` |
| Delivery semantics | At-least-once |
| Serialization | JSON |

---

## Topic 5 — `marketdata.candles.corrected`

| Property | Value |
|---|---|
| Purpose | Late-tick correction events amending a previously published 1m candle |
| Producer | [`KafkaCandleCorrectionEventPublisher`](../../src/main/java/com/marketdata/publishing/kafka/KafkaCandleCorrectionEventPublisher.java) (via `durableKafkaTemplate`) |
| Consumer(s) in this repo | [`CandleCorrectionReconciliationConsumer`](../../src/main/java/com/marketdata/historical/derivation/CandleCorrectionReconciliationConsumer.java) (group `s1-correction-reconciliation`) |
| Payload | `MarketEventEnvelope<CandleCorrectionRecord>` |
| Partition key | Canonical instrument id (fallback) — same resolution as original candle/tick topics so correction ordering is consistent |
| Partitions (configured) | `4` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `2,592,000,000 ms` (30 days) |
| Compression | `snappy` |
| Delivery semantics | At-least-once; consumer uses manual ack + idempotent downstream `markStale` so redelivery is a safe no-op |
| Serialization | JSON |

Example payload (`CandleCorrectionRecord`):
```json
{
  "metadata": { "eventId": "...", "eventType": "CANDLE_CORRECTED", "schemaVersion": 1,
                "instrumentToken": 256265, "timestamp": "2025-06-26T09:20:00Z",
                "traceId": "1234567890", "canonicalInstrumentId": "NSE_EQUITY:NIFTY50:INDEX" },
  "payload": {
    "correctionId": "c0rr3ct1-0000-0000-0000-000000000001",
    "instrumentToken": 256265,
    "bucketStartTime": "2025-06-26T09:15:00Z",
    "timeFrame": "ONE_MINUTE",
    "originalCandle": { "open": 23498.00, "high": 23502.50, "low": 23497.10, "close": 23500.15, "volume": 184200, "...": "CandleBar fields" },
    "correctedCandle": { "open": 23498.00, "high": 23503.80, "low": 23497.10, "close": 23501.00, "volume": 184950, "...": "CandleBar fields" },
    "reason": "LATE_TICK_ARRIVAL",
    "appliedAt": "2025-06-26T09:20:00.010Z",
    "correctionSequence": 1
  }
}
```

**Consumer details** (`CandleCorrectionReconciliationConsumer`):
- Container factory: `correctionReconciliationContainerFactory` (`KafkaConsumerConfig`)
- Group id: `s1-correction-reconciliation` (explicit, not derived from `spring.kafka.consumer.group-id`)
- `auto.offset.reset: earliest`, `enable.auto.commit: false`, `AckMode.MANUAL_IMMEDIATE`
- Deserialization: `ErrorHandlingDeserializer` wrapping `JsonDeserializer`, trusted packages `com.marketdata.publishing.model,com.marketdata.candle.model`, default type `MarketEventEnvelope`
- Micrometer `MicrometerConsumerListener` wired for consumer-lag (`records-lag-max`) observability
- Action: marks the corresponding Iceberg partition (`instrumentToken`, trading date, base `1m` timeframe) as stale via `StaleCandlePartitionService.markStale`, so `StalePartitionReprocessingScheduler` re-derives all downstream timeframes
- Malformed/unexpected-shape records are acked and skipped (cannot become valid on retry); genuine processing failures are **not** acked (safe redelivery)

---

## Topic 6 — `marketdata.quality.dlq`

| Property | Value |
|---|---|
| Purpose | Quarantined ticks that failed quality validation (dead-letter queue) |
| Producer | [`KafkaDlqQuarantineHandler`](../../src/main/java/com/marketdata/quality/quarantine/KafkaDlqQuarantineHandler.java) (via `durableKafkaTemplate`) |
| Consumer(s) in this repo | None |
| Payload | `QuarantineEnvelope` (not wrapped in `MarketEventEnvelope` — self-contained) |
| Partition key | Canonical instrument id (fallback) |
| Partitions (configured) | `3` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `1,209,600,000 ms` (14 days) |
| Compression | none configured explicitly (topic-level default) |
| Delivery semantics | At-least-once; on Kafka publish failure, falls back to `FallbackDiskSpooler`; if that *also* fails the tick is logged as permanently lost (metric `recordSpoolWriteFailure`) |
| Serialization | JSON |

Example payload (`QuarantineEnvelope`):
```json
{
  "quarantineId": "q1234567-0000-0000-0000-000000000001",
  "instrumentToken": 256265,
  "quarantinedAt": "2025-06-26T09:15:01.300Z",
  "rejectedTick": { "instrumentToken": 256265, "lastPrice": -5.00, "...": "NormalizedTick fields" },
  "violations": [
    { "violationType": "NEGATIVE_PRICE", "severity": "CRITICAL", "ruleName": "price-positivity",
      "description": "lastPrice must be > 0", "observedValue": "-5.00", "thresholdValue": "0" }
  ],
  "pipelineSource": "KITE_WEBSOCKET",
  "provider": "KITE",
  "canonicalInstrumentId": "NSE_EQUITY:NIFTY50:INDEX",
  "retryCount": 0,
  "firstFailureAt": null,
  "lastFailureAt": null
}
```

---

## Topic 7 — `marketdata.system.events`

| Property | Value |
|---|---|
| Purpose | Market session state transitions (open/close/pre-open/etc.) broadcast to other services |
| Producer | [`MarketStateEventPublisher`](../../src/main/java/com/marketdata/calendar/event/MarketStateEventPublisher.java) (via `durableKafkaTemplate`) |
| Consumer(s) in this repo | None (also dispatched in-process via Spring `ApplicationEventPublisher`) |
| Payload | `MarketStateTransitionEvent` (not wrapped in `MarketEventEnvelope`) |
| Partition key | `MarketSegment` name (e.g. `"NSE_EQUITY"`) — **not** instrument-keyed |
| Partitions (configured) | `3` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `604,800,000 ms` (7 days) |
| Compression | none configured explicitly |
| Delivery semantics | At-least-once; failures are logged only (no disk-spool fallback for this topic) |
| Serialization | JSON |

Example payload (`MarketStateTransitionEvent`):
```json
{
  "segment": "NSE_EQUITY",
  "previousState": "PRE_OPEN",
  "newState": "OPEN",
  "tradingDate": "2025-06-26",
  "transitionTimestamp": "2025-06-26T09:15:00Z",
  "triggeredBy": "SCHEDULED_TRANSITION"
}
```

---

## Topic 8 — `marketdata.historical.archive`

| Property | Value |
|---|---|
| Purpose | Per-record historical/live-corrected candle events feeding the Phase 7 Flink → Parquet → Iceberg → Garage data-lake pipeline |
| Producer | [`HistoricalArchiveEventPublisher`](../../src/main/java/com/marketdata/historical/archive/HistoricalArchiveEventPublisher.java) (via `durableKafkaTemplate`) |
| Consumer | `DataLakeArchiveJob` (Flink, `flink-datalake` module) — [`DataLakeArchiveJob.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/DataLakeArchiveJob.java), reads topic via env var `ARCHIVE_TOPIC` (default `marketdata.historical.archive`) |
| Payload | `HistoricalArchiveRecord` (plain versioned JSON, deliberately not a shared binary class with the Flink module) |
| Partition key | Canonical instrument id string |
| Partitions (configured) | `8` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `1,209,600,000 ms` (14 days) — shorter than TimescaleDB's retention; TimescaleDB is the durable source of record if Flink falls behind this window |
| Compression | `snappy` |
| Delivery semantics | At-least-once; durably recorded as `PENDING` in the `historical_archive_outbox` transactional outbox (`V38`, Batch 2 / R1.10-R1.14) in the SAME database transaction as the candle's own persistence (historical-backfill and live-normal-close paths) before any Kafka send is attempted, so a crash between DB commit and Kafka ack always leaves a recoverable row; identity is a deterministic `logicalEventId` (not a random UUID), so retried/replayed publishes are idempotent rather than new logical observations; `HistoricalArchiveOutboxDispatcher` claims rows with `FOR UPDATE SKIP LOCKED` (low-latency `dispatchNow` nudge plus an independent `sweepPending` recovery sweep) — replaces the prior disk-spool mechanism (`HistoricalArchiveSpooler`/`HistoricalArchiveSpoolReplayEngine`) |
| Serialization | JSON, `schemaVersion` field for consumer-side forward compatibility (currently `2`) |

Example payload (`HistoricalArchiveRecord`, schema v2):
```json
{
  "schemaVersion": 2,
  "recordId": "r3c0rd00-0000-0000-0000-000000000001",
  "canonicalInstrumentId": "NSE_EQUITY:NIFTY50:INDEX",
  "provider": "KITE",
  "providerInstrumentToken": 256265,
  "exchange": "NSE",
  "segment": "NSE_EQUITY",
  "tradingSymbol": "NIFTY 50",
  "interval": "ONE_MINUTE",
  "bucketStartTime": "2025-06-26T09:15:00Z",
  "bucketEndTime": "2025-06-26T09:16:00Z",
  "open": "23498.00", "high": "23502.50", "low": "23497.10", "close": "23500.15",
  "volume": 184200, "openInterest": null,
  "sourceJobId": "11111111-1111-1111-1111-111111111111",
  "sourceChunkId": "66666666-6666-6666-6666-666666666666",
  "ingestedAt": "2025-06-26T09:16:05Z",
  "sourceSystem": "S1-HISTORICAL-BACKFILL",
  "archiveSequence": 0
}
```

---

## Topic 9 — `marketdata.historical.archive.dlq`

| Property | Value |
|---|---|
| Purpose | Dead-letter queue for the historical/archive pipeline (consumed by the same `DataLakeArchiveJob` Flink job for records it cannot process) |
| Producer | `DataLakeArchiveJob` (Flink) routes unprocessable records here; S1 itself does not publish to this topic directly |
| Consumer(s) in this repo | None (no S1 Spring consumer) |
| Payload | Same `HistoricalArchiveRecord` JSON shape, or a wrapped failure envelope depending on the Flink job's DLQ routing logic (see `flink-datalake` module for exact failure-wrapping) |
| Partition key | n/a (not produced by this module's Spring code) |
| Partitions (configured) | `3` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `2,592,000,000 ms` (30 days) |
| Compression | none configured explicitly |
| Delivery semantics | At-least-once |
| Serialization | JSON |

---

## Topic 10 — `marketdata.historical.dataset-manifest`

| Property | Value |
|---|---|
| Purpose | Dataset lifecycle/readiness events for backfill jobs (`DATASET_READY`/`JOB_COMPLETED`/`JOB_FAILED`) — the implemented subset of the proposed Capability I / `HISTORICAL_S2_S3_DATASET_CONTRACT.md` contract |
| Producer | [`KafkaDatasetManifestEventPublisher`](../../src/main/java/com/marketdata/historical/manifest/KafkaDatasetManifestEventPublisher.java) (via `durableKafkaTemplate`) |
| Consumer(s) in this repo | None — intended consumers are S2/S3 (external repos) |
| Payload | `DatasetManifestEvent` (envelope wrapping a full `DatasetManifest`) |
| Partition key | `datasetId` (string) |
| Partitions (configured) | **No explicit `NewTopic` `@Bean` exists** — relies on broker `auto.create.topics.enable` default partition/replication settings |
| Replication factor (configured) | n/a — broker default (single-broker dev cluster ⇒ effectively `1`) |
| Retention (configured) | n/a — broker default |
| Compression | n/a — broker default (none explicitly requested) |
| Delivery semantics | At-least-once; deterministic `eventId` (UUIDv3-style hash of `datasetId|datasetVersion|eventType`) lets consumers dedupe repeated publishes of the same logical outcome; publication itself is tracked in a durable outbox table and auto-retried by `DatasetManifestPublicationRecoveryScheduler` after a Kafka outage |
| Serialization | JSON |

**Known issue:** unlike every other topic in this service, `dataset-manifest` has no
explicit `NewTopic` bean in `KafkaTopicConfig` — it is created with whatever
partition count/replication factor the broker's auto-create default uses (and will
fail outright in any cluster with `auto.create.topics.enable=false`). This is the
same class of gap previously present on `candles.5m` (flagged "G19" in-code) and
should be remediated the same way: add an explicit `NewTopic` bean.

**Trigger is manual, not automatic:** publication happens only via
`POST /api/v1/historical/jobs/{jobId}/manifest/publish` — it is *not* auto-wired into
backfill job completion (an explicit, documented scoping decision pending a
negotiated S2/S3 consumer contract).

Example payload (`DatasetManifestEvent`, `DATASET_READY`):
```json
{
  "eventId": "e1e1e1e1-0000-0000-0000-000000000001",
  "eventType": "DATASET_READY",
  "datasetId": "256265:ONE_MINUTE:2025-01-01T00:00:00Z:2025-01-31T00:00:00Z",
  "datasetVersion": 1,
  "jobId": "11111111-1111-1111-1111-111111111111",
  "emittedAt": "2025-02-01T00:05:00Z",
  "manifest": {
    "datasetId": "256265:ONE_MINUTE:2025-01-01T00:00:00Z:2025-01-31T00:00:00Z",
    "datasetVersion": 1,
    "schemaVersion": 2,
    "jobId": "11111111-1111-1111-1111-111111111111",
    "instrumentToken": 256265,
    "tradingSymbol": "NIFTY 50",
    "isDerivative": false,
    "exchangeSegment": "NSE_EQUITY",
    "provider": "KITE",
    "canonicalInstrumentId": "44444444-4444-4444-4444-444444444444",
    "timeframe": "ONE_MINUTE",
    "fromTimestamp": "2025-01-01T00:00:00Z",
    "toTimestamp": "2025-01-31T00:00:00Z",
    "chunksSucceeded": 30, "chunksFailed": 0, "chunksPending": 0,
    "recordCount": 11232000,
    "completenessStatus": "COMPLETE",
    "missingDataEvaluationStatus": "EVALUATED",
    "missingDataSummary": [],
    "jobCreatedAt": "2025-01-31T23:50:00Z",
    "generatedAt": "2025-02-01T00:05:00Z"
  }
}
```

---

## Topic 11 — `marketdata.historical.research-dataset-revision`

| Property | Value |
|---|---|
| Purpose | Research-dataset-revision publication/supersession events (Batch 5.4), mirroring the dataset-manifest contract for research datasets |
| Producer | [`KafkaResearchDatasetRevisionEventPublisher`](../../src/main/java/com/marketdata/historical/dataset/KafkaResearchDatasetRevisionEventPublisher.java) (via `durableKafkaTemplate`) |
| Consumer(s) in this repo | None — intended consumers are S2/S3 |
| Payload | `ResearchDatasetRevisionEvent` |
| Partition key | `researchDatasetId` (UUID, as string) |
| Partitions (configured) | `4` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `2,592,000,000 ms` (30 days) |
| Compression | `snappy` |
| Delivery semantics | At-least-once; publication tracked in a durable outbox table (`V28__research_dataset_revision_publications.sql`) for recovery after a Kafka outage; `eventId` is a plain random `UUID` (no deterministic-dedup guarantee on retry, unlike the dataset-manifest topic) |
| Serialization | JSON |

Example payload (`ResearchDatasetRevisionEvent`, `REVISION_PUBLISHED`):
```json
{
  "eventId": "7777777a-0000-0000-0000-000000000001",
  "eventType": "REVISION_PUBLISHED",
  "researchDatasetId": "22222222-2222-2222-2222-222222222222",
  "revisionNumber": 3,
  "datasetSchemaVersion": 1,
  "completenessStatus": "COMPLETE",
  "coveredFrom": "2025-01-01T00:00:00Z",
  "coveredTo": "2025-02-01T00:00:00Z",
  "outputContentHash": "sha256:9f86d08188...",
  "emittedAt": "2025-02-01T00:10:00Z"
}
```

---

## Topic 12 — `marketdata.historical.rolling-option-archive`

| Property | Value |
|---|---|
| Purpose | Archive events for Dhan ATM-relative rolling-option observation chunks (Batch 4 / Task 2.3-2.4), feeding the separate `RollingOptionArchiveJob` Flink → Iceberg (`historical.rolling_option_observations` table) pipeline — deliberately a distinct topic from Topic 8, since `RollingOptionArchiveEvent` carries a batch (`observations: List<RollingOptionObservation>`) per message rather than one record per message, and its `datasetCategory` discriminator (`ATM_RELATIVE_ROLLING_OPTION`) must never be conflated with exact-contract candle history |
| Producer | [`RollingOptionOutboxDispatcher`](../../src/main/java/com/marketdata/historical/rollingoption/RollingOptionOutboxDispatcher.java) (via `durableKafkaTemplate`) |
| Consumer | `RollingOptionArchiveJob` (Flink, `flink-datalake` module) — [`RollingOptionArchiveJob.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/RollingOptionArchiveJob.java), deserialized via [`RollingOptionArchiveRecordDeserializationSchema`](../../flink-datalake/src/main/java/com/marketdata/datalake/serde/RollingOptionArchiveRecordDeserializationSchema.java) |
| Payload | `RollingOptionArchiveEvent` (plain versioned JSON; parsed on the Flink side by a Jackson-only mirror class, `RollingOptionArchiveEventJson`, never a shared binary class with the main module) |
| Partition key | `rollingSeriesId` (UUID, as string) — keeps one series' chunks ordered relative to each other within a partition |
| Partitions (configured) | `4` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `1,209,600,000 ms` (14 days) |
| Compression | `snappy` |
| Delivery semantics | At-least-once; tracked in a durable outbox table (`rolling_option_publication_outbox`) mirroring `HistoricalArchiveOutboxDispatcher`'s dual-path design (fast-path `dispatchNow` nudge + scheduled `sweepPending` recovery sweep with stale-claim reclaim) — a crash between DB commit and Kafka ack always leaves a recoverable row; `logicalEventId` is deterministic (derived from source chunk + schema version, not random), so retried/replayed publishes are idempotent for any consumer that dedupes by it. On the consuming side, each Kafka message is flattened into one envelope per observation (closes KI-50), each independently validated and independently routable to the Iceberg sink or the DLQ topic below — a single bad observation in an otherwise-valid chunk never discards its valid siblings; a `null` envelope or a `null` individual observation entry (a distinct malformed-JSON shape from a parse failure) is also routed to DLQ rather than crashing the job (Part 5 / E2, closes KI-63) |
| Serialization | JSON, `schemaVersion` field for consumer-side forward compatibility (currently `1`) |

Example payload (`RollingOptionArchiveEvent`, schema v1):
```json
{
  "logicalEventId": "8888888a-0000-0000-0000-000000000001",
  "rollingSeriesId": "99999999-9999-9999-9999-999999999999",
  "datasetCategory": "ATM_RELATIVE_ROLLING_OPTION",
  "sourceJobId": "11111111-1111-1111-1111-111111111111",
  "sourceChunkId": "66666666-6666-6666-6666-666666666666",
  "schemaVersion": 1,
  "intervalMinutes": 5,
  "observations": [
    {
      "underlyingSecurityId": "13",
      "exchangeSegment": "NSE_FNO",
      "instrumentType": "OPTIDX",
      "expiryFlag": "CURRENT",
      "expiryCode": 0,
      "strike": "ATM",
      "optionType": "CE",
      "observationTime": "2025-06-26T09:15:00Z",
      "open": 100.00, "high": 110.00, "low": 95.00, "close": 105.00,
      "volume": 5000, "openInterest": 1200,
      "actualStrike": 22000.00, "underlyingSpot": 21980.50,
      "impliedVolatility": 0.1852,
      "sourceProvider": "DHAN"
    }
  ],
  "publishedIntentAt": "2025-06-26T09:00:00Z"
}
```

---

## Topic 13 — `marketdata.historical.rolling-option-archive.dlq`

| Property | Value |
|---|---|
| Purpose | Dead-letter queue for the rolling-option archive pipeline (consumed by the same `RollingOptionArchiveJob` Flink job for individual observations/envelopes it cannot process) |
| Producer | `RollingOptionArchiveJob` (Flink) routes unprocessable `RollingOptionParsedEnvelope` entries here; S1 itself does not publish to this topic directly |
| Consumer(s) in this repo | None (no S1 Spring consumer) |
| Payload | `DlqEvent` — raw original record bytes plus a specific failure reason (e.g. `"parse error: ..."`, `"unsupported event schemaVersion ..."`, `"missing rollingSeriesId/sourceJobId/sourceChunkId at event level"`, `"observation rejected: ..."`, `"null rolling-option archive event envelope"`, `"null observation entry (series=..., chunk=...)"`) |
| Partition key | n/a (not produced by this module's Spring code) |
| Partitions (configured) | `3` |
| Replication factor (configured) | `1` — **recommended production value: 3** |
| Retention (configured) | `2,592,000,000 ms` (30 days) |
| Compression | none configured explicitly |
| Delivery semantics | At-least-once |
| Serialization | JSON |

---

## Event-flow diagram

```mermaid
flowchart LR
    subgraph S1["Service 1 (this repo)"]
        TickPub["KafkaTickEventPublisher"]
        CandlePub["KafkaDurableEventPublisher"]
        CorrPub["KafkaCandleCorrectionEventPublisher"]
        DlqPub["KafkaDlqQuarantineHandler"]
        StatePub["MarketStateEventPublisher"]
        ArchivePub["HistoricalArchiveEventPublisher"]
        ManifestPub["KafkaDatasetManifestEventPublisher"]
        RevisionPub["KafkaResearchDatasetRevisionEventPublisher"]
        RollingOptionPub["RollingOptionOutboxDispatcher"]
        CorrConsumer["CandleCorrectionReconciliationConsumer\n(group: s1-correction-reconciliation)"]
    end

    subgraph Kafka["Kafka Topics"]
        T1["marketdata.ticks.normalized"]
        T2["marketdata.candles.1m"]
        T3["marketdata.candles.5m"]
        T4["marketdata.candles.15m"]
        T5["marketdata.candles.corrected"]
        T6["marketdata.quality.dlq"]
        T7["marketdata.system.events"]
        T8["marketdata.historical.archive"]
        T9["marketdata.historical.archive.dlq"]
        T10["marketdata.historical.dataset-manifest"]
        T11["marketdata.historical.research-dataset-revision"]
        T12["marketdata.historical.rolling-option-archive"]
        T13["marketdata.historical.rolling-option-archive.dlq"]
    end

    subgraph FlinkModule["flink-datalake (same repo, separate Flink runtime)"]
        FlinkJob["DataLakeArchiveJob"]
        RollingOptionJob["RollingOptionArchiveJob"]
        Iceberg[("Iceberg historical.candles table\n(Garage/S3-compatible storage)")]
        RollingOptionIceberg[("Iceberg historical.rolling_option_observations table\n(Garage/S3-compatible storage)")]
    end

    subgraph External["External consumers (other repos)"]
        S2["Service 2 — Analytics"]
        S3["Service 3 — Feature Engineering"]
    end

    TickPub --> T1
    CandlePub --> T2
    CandlePub --> T3
    CandlePub --> T4
    CorrPub --> T5
    DlqPub --> T6
    StatePub --> T7
    ArchivePub --> T8
    ManifestPub --> T10
    RevisionPub --> T11
    RollingOptionPub --> T12

    T5 --> CorrConsumer
    T8 --> FlinkJob
    FlinkJob --> Iceberg
    FlinkJob -. unprocessable records .-> T9
    T12 --> RollingOptionJob
    RollingOptionJob --> RollingOptionIceberg
    RollingOptionJob -. unprocessable records .-> T13

    T2 -. not yet consumed in-repo .-> S2
    T10 --> S2
    T10 --> S3
    T11 --> S2
    T11 --> S3
    Iceberg --> S2
    Iceberg --> S3
    RollingOptionIceberg --> S2
    RollingOptionIceberg --> S3
```

---

## Consumer group registry

| Group ID | Consumer class | Topic | Ack mode | Offset reset |
|---|---|---|---|---|
| `s1-correction-reconciliation` | `CandleCorrectionReconciliationConsumer` | `marketdata.candles.corrected` | `MANUAL_IMMEDIATE` | `earliest` |

This is the **only** `@KafkaListener` consumer in the main Spring Boot application.
Every other topic above is either producer-only from this module's perspective, or
consumed exclusively by the separate `flink-datalake` Flink job (`DataLakeArchiveJob`
or `RollingOptionArchiveJob`, plain `KafkaSource`, not a Spring `@KafkaListener` — no
Spring consumer-group registry entry applies to either).

## Relevant configuration properties

| Property | Default | Source |
|---|---|---|
| `marketdata.topics.normalized-ticks` | `marketdata.ticks.normalized` | `application.yml` |
| `marketdata.topics.candles-1m` | `marketdata.candles.1m` | `application.yml` |
| `marketdata.topics.candles-5m` | `marketdata.candles.5m` | `application.yml` |
| `marketdata.topics.candles-15m` | `marketdata.candles.15m` | `application.yml` |
| `marketdata.topics.candles-corrected` | `marketdata.candles.corrected` | `application.yml` |
| `marketdata.topics.quality-dlq` | `marketdata.quality.dlq` | `application.yml` |
| `marketdata.topics.system-events` | `marketdata.system.events` | `application.yml` |
| `marketdata.topics.dataset-manifest` | `marketdata.historical.dataset-manifest` | `application.yml` |
| `marketdata.topics.historical-archive` (code default only) | `marketdata.historical.archive` | `KafkaTopicProperties` constructor default |
| `marketdata.topics.historical-archive-dlq` (code default only) | `marketdata.historical.archive.dlq` | `KafkaTopicProperties` constructor default |
| `marketdata.topics.research-dataset-revision` (code default only) | `marketdata.historical.research-dataset-revision` | `KafkaTopicProperties` constructor default |
| `marketdata.topics.rolling-option-archive` (code default only) | `marketdata.historical.rolling-option-archive` | `KafkaTopicProperties` constructor default |
| `marketdata.topics.rolling-option-archive-dlq` (code default only) | `marketdata.historical.rolling-option-archive.dlq` | `KafkaTopicProperties` constructor default |
| `spring.kafka.bootstrap-servers` | `localhost:9092` | `application.yml` |
| `spring.kafka.producer.acks` | `1` (**overridden to `all` in Java**, see above) | `application.yml` / `KafkaProducerConfig` |
| `marketdata.rust-sidecar.default-topic` | `marketdata.rust.sidecar.live` | `application.yml` — a separate Rust-sidecar-only live topic, not provisioned by `KafkaTopicConfig` and out of scope for this Java-side reference; see the Rust sidecar's own `kafka_publisher.rs` for its contract |

## Topic count summary

| Category | Topics |
|---|---|
| Live tick/candle | 4 (`ticks.normalized`, `candles.1m`, `candles.5m`, `candles.15m`) |
| Corrections/quality | 2 (`candles.corrected`, `quality.dlq`) |
| System events | 1 (`system.events`) |
| Historical/data-lake | 2 (`historical.archive`, `historical.archive.dlq`) |
| S2/S3-facing dataset lifecycle | 2 (`historical.dataset-manifest`, `historical.research-dataset-revision`) |
| Rolling-option archive/data-lake | 2 (`historical.rolling-option-archive`, `historical.rolling-option-archive.dlq`) |
| **Total** | **13** |

## Candle coverage header

The durable live candle and correction publishers, archive dispatcher and archive spool replay attach the ASCII header `mbdc-candle-scope` with value `UNVERIFIED_V1`. Keys, payloads, revision numbers and topics remain unchanged. This permits inspection and replay. Neither these messages nor messages missing the header grant analytical eligibility. Require a separate positive [qualified read](REST_API_REFERENCE.md#qualified-candles) and disable trusted consumption by clients lacking that gate.

### Normalized tick evidence and recovery

The envelope version and partition keys are unchanged. For identified observations, retain the full wireObservation.delivery including generation, frame, packet and component. Compare payload evidence on retries. Neither eventId nor instrument plus price and time proves capture equality. Preserve wireObservation.fields.indexChangeRaw as a signed integer. Preserve lastTradedTimestamp independently of exchangeTimestamp and honor timestampSource. Use systemIngressTimestamp for local receipt. Broker CreateTime and replay time are separate.

Committed recovery rejects duplicate JSON names, fractional values targeting integers, malformed canonical identities and inconsistent Kite clock evidence. A conflict must remain uncommitted. The optional V49 exactLastTrade field is SQL and local archive evidence. It adds no new Kafka tick property. A candle message alone carries no V60 trusted-coverage authorization. See the [consumer matrix](../verification/VYT-E2E-02A.2e/consumers.csv).

The IPC v3 sidecar uses kafka 0.10.0. Its tested records carried CreateTime with the NO_TIMESTAMP sentinel (-1). Treat this as unknown. Do not turn -1 into a date or assign the receipt, exchange time or replay time to the transport field. The Java producer and native shadow have distinct transport semantics. See KI-104.
