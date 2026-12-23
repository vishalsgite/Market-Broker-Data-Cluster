# Key Flows

The [F.4/F.4R deployed evidence](../01-overview/NIFTY_F4_F4R_QUALIFICATION.md) distinguishes the normalized topic, committed TimescaleDB persistence, candle corrections and archive checkpoint. A mounted Kafka volume and a healthy process establish neither power-loss retention nor source position continuity. Preserve authoritative MBDC contracts and the established separation from QFAE eligibility.

## Broker integration / live-tick flow


```mermaid
flowchart LR
    K["Kite WebSocket"] --> Q["Bounded frame inbox"]
    Q --> P["One binary decoder"]
    P --> R["Instrument-ordered processing lanes"]
    R --> N["Normalize, resolve identity, validate and deduplicate"]
    N --> T["Normalized tick Kafka publisher"]
    N --> C["Candle aggregation"]
    N --> L["Local quote and persistence listeners"]
    L --> D["TimescaleDB buffer and Redis latest"]
    C --> S["Persist finalized candle"]
    S --> E["Finalized candle publication"]
    S --> O["Archive intent for eligible one-minute bars"]
```

`IngestionWorker` and `InstrumentPartitionRouter` preserve lane order per instrument. Queue or lane rejection is observable. `MarketDataNormalizationServiceImpl` sends qualifying tick events through the separate Kafka tick publisher and raises local events for buffering and cache updates. These sinks do not share one commit. Finalized candles use persistence-before-publication, and eligible one-minute bars atomically record archive intent with their TimescaleDB write. Corrections use their own transactional outbox. See [Kafka topics](../06-api-contracts/KAFKA_TOPICS_REFERENCE.md) and [quality and dedup](../04-data-processing/DATA_QUALITY_AND_DEDUP.md).

## Restricted gateway subscription lifecycle

```mermaid
flowchart LR
    A["V45 singleton gateway ownership"] --> B["BSS credential and S1 WebSocket"]
    P["Profile, shared manifest and current identity"] --> S["Adaptive selection and exact expiry"]
    B --> R["Restore only matching saved identity and current mode"]
    S --> R
    S --> C["Reconcile and apply anti-churn within scope"]
    M["Manual request"] --> S
    C --> W["Subscribe, change mode or unsubscribe"]
    R --> W
    W --> F["First eligible observation confirms data arrival"]
```

`RestrictedLiveUniverse` constrains `AdaptiveSubscriptionSelectionEngine`; `SubscriptionServiceImpl` and `WebSocketConnectionManagerImpl` use the authorized selection for dispatch and replay. The ordinary and warmup schedulers still reconcile. Test cold-context recovery separately. [Operator procedure](../09-operations/RUNBOOKS.md#nifty-first-restricted-gateway)

## Historical ingestion flow

```mermaid
sequenceDiagram
    participant Sched as Backfill Orchestration
    participant Broker as Broker REST API
    participant Norm as Normalize/Validate
    participant DB as TimescaleDB
    participant Outbox as Outbox
    participant Kafka as Kafka (archive topic)
    participant Flink as Streaming Archive Job
    participant Iceberg as Iceberg/Garage

    Sched->>Broker: chunked historical request
    Broker-->>Sched: OHLCV/tick data
    Sched->>Norm: normalize/validate
    Norm->>DB: persist + checkpoint progress
    Norm->>Outbox: enqueue archive event
    Outbox->>Kafka: publish archive event
    Kafka->>Flink: consume
    Flink->>Iceberg: write Parquet / commit snapshot
```

## Correction / reconciliation flow

```mermaid
sequenceDiagram
    participant Eng as Candle Correction Engine
    participant Outbox as Correction Outbox
    participant Kafka as Kafka (correction topic)
    participant Cons as Reconciliation Consumer
    participant Sched as Stale-Partition Scheduler
    participant Derive as Bounded Derivation Job
    participant Iceberg as Iceberg

    Eng->>Outbox: persist correction (same transaction)
    Outbox->>Kafka: publish correction event (retry on failure)
    Kafka->>Cons: consume (dedup by durable event identity)
    Cons->>Sched: mark affected partition stale (generation-tagged)
    Sched->>Derive: trigger reprocessing for stale partitions
    Derive->>Iceberg: RowDelta replace (authoritative candle selection)
```

## Research dataset generation / query / export flow

```mermaid
sequenceDiagram
    participant API as Dataset API
    participant Dataset as Research Dataset Service
    participant Iceberg as Iceberg (pinned snapshot)
    participant Pub as Publication Outbox
    participant Kafka as Kafka (research-dataset-revision topic)
    participant Query as Bounded Query API
    participant Export as Export Service
    participant Garage as Garage (Parquet)

    API->>Dataset: request dataset revision (instruments, range, timeframes)
    Dataset->>Iceberg: resolve/pin snapshot, reconcile coverage
    Dataset->>Pub: persist immutable revision (content hash)
    Pub->>Kafka: publish revision event

    Query->>Iceberg: query pinned snapshot (revision-specific)
    Iceberg-->>Query: OHLCV/OI rows (partition-pruned)

    Export->>Iceberg: bounded read for export job
    Export->>Garage: write Parquet, generate presigned URL
```

## Docker topology

See [`../09-operations/DEPLOYMENT_TOPOLOGY.md`](../09-operations/DEPLOYMENT_TOPOLOGY.md)
for the full service/port/dependency diagram in table form (reflects the
actual `docker-compose.yml` services).

## Optional native shadow

A complete message receives one Java capture. The optional [v3 path](../verification/VYT-E2E-DHAN-02C/04-NATIVE-DATA-FLOW.md) syncs it before IPC. Rust publishes per-packet evidence to a separate internal topic. Java reconciles it in V53 and projects approved components into V51. Kite continues through Java for live effects. Shadow recovery cannot feed candles, live Redis or subscribers.

## DHAN-02C-R3

The optional Dhan shadow listener can return demand while custody is still pending. Socket ownership is checked at dispatch. Only a completed force, rename and index install grant local durable admission. Replay selects an ordered snapshot of pending members. Interrupted partial retirement can resend original observations. The consumer reconciles exact evidence. See [replay order](../verification/VYT-E2E-DHAN-02C-R3/05-REPLAY-ORDERING-CONTRACT.md) and [mixed control handling](../verification/VYT-E2E-DHAN-02C-R3/07-DHAN-CONTROL-EVIDENCE.md).

## DHAN-02C-R4

[Custody](../verification/VYT-E2E-DHAN-02C-R4/06-CUSTODY-STATE-CONTRACT.md) now records an owner interval before accepting work. A surviving marker indicates possible missing coverage. The writer drains queued submissions under its original owner. Shutdown leaves the lock held through outstanding operations. Replay checks the original binding and the storage format ceilings independently of new acquisition limits.

## DHAN-02C-R4.1

The [R4.1 directory owner](../verification/VYT-E2E-DHAN-02C-R4.1/04-LOCAL-OWNERSHIP-ARCHITECTURE.md) reserves its canonical identity in the platform MBean server before opening a dedicated OS lock channel. Never inspect native.lock with another channel in that JVM. Every successful file retirement advances the counters independently. The native consumer reconciles stored JSONB against the supplied batch inside the evidence and journal transaction.

## DHAN-02C-R4.2

Shadow startup resolves serialization resources, verifies the evidence and journal schema through a read-only transaction and registers fixed meters before ordinary delivery. The [path and measurement boundaries](../verification/VYT-E2E-DHAN-02C-R4.2/04-END-TO-END-CRITICAL-PATH.md) distinguish listener return from independent SQL visibility and final offset reconciliation.

## DHAN-02C-R5A

The live role registers before gateway admission. A database counter and execution row survive active-row deletion. The committed tick and native inbox transactions pin the exact owner and generation. The native sender checks each batch before IPC. This cannot fence a producer already executing. Read the [mutation matrix](../verification/VYT-E2E-DHAN-02C-R5A/05-OWNERSHIP-MUTATION-MATRIX.csv) before replacement.
