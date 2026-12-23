# Performance Characteristics

## Qualification boundary

### R5A-R1 repeatability

[Controlled comparisons](../verification/VYT-E2E-DHAN-02C-R5A-R1/12-CONTROLLED-HOST-COMPARISON.md) and [mandatory decisions](../verification/VYT-E2E-DHAN-02C-R5A-R1/mandatory.csv) cover scheduled to independently observed SQL latency on a single synthetic Windows host. Two exported durable 1,030/s runs reached p99 85.254 and 71.558 ms. The former recorded 1,242 observations over 250 ms. A third durable attempt refused 236 of 927,000 offers and failed before timing export. Five of ten cold openings failed the 250 ms gate. Warm mixed 1,000/s and hot 1,030/s each failed once in three trials. Repeated four-socket p99 stayed below 68 ms.

The result is FAILED for mandatory repeatability. [Preferred targets](../verification/VYT-E2E-DHAN-02C-R5A-R1/preferred.csv) are separate engineering objectives. No production sizing, service-level promise or broker throughput guarantee follows from these runs.

The [December 16 F.4/F.4R measurements](../01-overview/NIFTY_F4_F4R_QUALIFICATION.md#comparison-and-performance) record 35.19 accepted Kafka observations/s on average and a 160/s one-second peak in a 66.43-minute partial window. Paired MBDC receipt to read-committed observation p99 was 0.174 s across 132,571 pairs. The public evidence includes source-side histogram coverage and active lag. The interrupted window does not establish sustained deployment capacity or close recovery gates.

The restricted NIFTY deployment is not production-capacity-qualified. Distinguish broker packets, normalized Kafka records, durable publication, persistence and QFAE eligible cut coverage. Existing benchmarks are scoped by revision, fixture, tier and observation window. A developer configuration, queue size, provider connection cap or a successful drain does not establish sustained capacity. [QFAE offer, drain and recovery evidence](https://github.com/vishal-gite/market-analytics-service/blob/main/docs/architecture/PERFORMANCE_ARCHITECTURE.md#102b2b3-nifty-first-target)

**Read this document literally.** It distinguishes what has actually been
measured from what is architecturally expected but unmeasured. Do not
upgrade an "expected" claim to a "measured" one without a reproducible
benchmark.

## What has been measured (this project)
Per `docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md` and
`EXECUTION_TRACKER.md`:
- A real end-to-end `DatasetDerivationJob` run completed (`FINISHED`) against
  a live Flink cluster — proven on the **empty-result path** (no matching
  archived rows for the test instrument/date range). This proves job
  submission, lifecycle tracking, and Iceberg commit reconciliation work
  end-to-end. It does **not** prove multi-timeframe OHLCV aggregation
  correctness against populated data at any throughput or latency figure.
- A real Garage presigned-URL generation/retrieval round-trip, verified via
  boto3.
- A full regression suite pass (667/667 at that time) with real Docker
  infrastructure running.

No dedicated load-test harness, JMH microbenchmark suite, or production
throughput/latency measurement was found in the repository as of this
documentation pass. Do not state specific latency/throughput numbers for
live ingestion, candle aggregation, or dataset derivation as "measured" —
none were found as reproducible benchmark artifacts.

### Decode + normalize hot-path benchmark (added this pass)

`rust/bench-java/TickPipelineLatencyBench.java` is a standalone, std-only
(no JMH, no Spring context, no Docker) harness wiring the real production
`KiteBinaryPacketDecoder` → `DefaultTickNormalizationMapper` path
(single producer thread, JIT-warmed, `System.nanoTime()` per-event timing;
paced to a target sustained rate via busy-wait spin, matching the
single-worker-per-instrument model confirmed by
`IngestionWorkerBatchIsolationTest`). Run via the same pattern as the
existing `DecodeBench` (see that file's header for exact commands).

**Measured** (this machine, single run, Windows dev host — not a dedicated
benchmark rig; treat as directional, not a production SLA):

| Sustained rate | mean (us) | p50 | p95 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|
| 1,000/sec | 4.64 | 1.70 | 4.90 | 8.90 | 41.40 | 24,381.90 |
| 5,000/sec | 2.75 | 1.00 | 3.20 | 16.00 | 36.70 | 17,502.70 |
| 10,000/sec | 2.48 | 0.70 | 1.50 | 4.50 | 27.70 | 32,393.10 |
| Unthrottled (max single-thread throughput) | — | — | — | — | — | 2,290,473 events/sec |

Occasional multi-millisecond `max` outliers are consistent with JVM
safepoint/GC pauses and OS scheduler jitter on a shared, non-isolated dev
host — not representative of a tuned production JVM (pinned cores, G1/ZGC
tuning, no co-located processes). The mean/p50/p95 figures are the more
reliable signal of steady-state behavior for this slice.

**Scope of this benchmark — explicitly NOT measured:** quality validation,
candle aggregation, Kafka publish serialization, Redis/TimescaleDB
persistence, or any multi-threaded/worker-pool behavior. Those stages have
stateful collaborators (repositories, Kafka templates, windowed in-memory
state) that require either live infrastructure or carefully-scoped test
doubles; adding them without live Kafka/Postgres (not running in this
environment at the time of writing) would risk silently misrepresenting a
partial-path benchmark as an end-to-end pipeline SLA. Extending this
harness to cover those stages, and to a true multi-instrument/multi-thread
load profile against a live broker/DB stack, remains unmeasured future
work.

## What is architecturally expected (unmeasured)
These follow from documented design choices, not from a benchmark:
- In-memory tick processing / candle aggregation is expected to have lower
  latency than any design routing ticks through an extra network hop,
  because it avoids serialization and network round-trips for the hot path.
- TimescaleDB hypertable partitioning + compression (see
  [`../05-data-platform/DATABASE_ARCHITECTURE.md`](../05-data-platform/DATABASE_ARCHITECTURE.md))
  is expected to keep query performance stable as historical data volume
  grows, compared to a single unpartitioned table.
- The transactional outbox pattern (ADR-004) trades some write latency and
  extra storage for reliability — a deliberate correctness-over-raw-speed
  choice that should not be "optimized away" without replacing the
  reliability guarantee it provides. Batch 2 (R1.12) generalized this
  pattern from `candle_correction_outbox` to a new `historical_archive_outbox`
  (`V38`), replacing a disk-spool design whose acknowledgment path read and
  rewrote the entire pending-backlog file per acknowledged record — an
  architecturally unbounded cost as the backlog grows. The outbox's
  acknowledgment/claim operations are single-row, indexed updates instead,
  which is expected to scale independently of backlog size, though this has
  not been benchmarked against a large synthetic backlog in this batch beyond
  the functional bounded-processing tests in `HistoricalArchiveOutboxPostgresTest`.
- Single-broker Kafka topics (KI-04) are a development-environment
  performance/availability trade-off, not a production target.

## How to establish a real baseline (if asked to optimize)
1. Identify the specific bottleneck with profiling/metrics — do not guess.
2. Measure CPU, memory, allocation rate, and GC behavior for the JVM
   components under realistic load.
3. Measure network and serialization overhead separately from
   compute-bound processing.
4. Record the baseline **before** changing anything, and the same
   measurement methodology **after**, so the comparison is reproducible by
   someone else.
5. Never claim an optimization worked without a reproducible before/after
   benchmark — see [`../13-ai-enablement/CRITICAL_INVARIANTS.md`](../13-ai-enablement/CRITICAL_INVARIANTS.md)
   invariant 17 (do not conflate an empty-path proof with a populated-data
   correctness/performance proof).

## Scale/capacity notes
See `docs/archive/service-1-phase5/EXECUTION_TRACKER.md`'s "scale/honesty
note" for prior explicit caveats about claims that outran actual evidence —
this is cited here specifically so future performance claims do not repeat
that pattern.
