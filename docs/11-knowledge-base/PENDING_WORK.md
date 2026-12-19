# Pending Work

## NIFTY-first qualification

- Verify derivative wire fields for the required analytics. The current tier policy can request `QUOTE` for extended options. Its implemented tradable packet has no wire exchange timestamp, OI or depth, which are expected by corresponding QFAE calculations. Measure the actual mix and approve targeted mode/coverage changes before qualifying those outputs.
- Establish how moving MBDC membership matches the epoch-pinned QFAE reference cohort. A common digest verifies configured scope at startup. It does not assert that all pinned contracts are subscribed at a given cut. Verify omissions, ATM movements and expiry transitions with recorded coordinates.
- Reproduce temporarily skipped subscriptions after a reconnect with cold spot context. Saved rows excluded from immediate replay can still be present in the ledger. Verify that a subsequent eligible selection re-enrolls them and receives ticks. A dispatched/active row alone cannot prove socket membership.
- Preserve the [QFAE live eligibility and recovery gates](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/blob/main/docs/11-roadmap/EXECUTION_TRACKER.md). Complete the controlled NIFTY test before considering BANKNIFTY activation, multi-host qualification or final consumer authority.

Work that is approved/scoped but not yet complete, distinct from
[`KNOWN_ISSUES.md`](KNOWN_ISSUES.md) (confirmed defects) and
[`KNOWN_LIMITATIONS.md`](KNOWN_LIMITATIONS.md) (deliberate/unverified scope
boundaries).

| Item | Scope | Blocked by |
|---|---|---|
| Populated-data live Flink derivation run | Prove multi-timeframe OHLCV correctness at real volume on a live cluster | Needs archived production-shaped 1m data in a non-production environment |
| Spring-app-initiated Flink submission | Exercise `FlinkRestClient`/`DerivationOrchestrationService` end-to-end against a live cluster (not just the Flink CLI path) | Needs a rebuilt, non-stale app image deployed against the live compose stack |
| Spring-app-initiated Parquet export | Exercise `ParquetExportClient`/`ExportJobExecutionService` end-to-end against live Garage | Same as above; needs a populated research-dataset revision |
| Live Kafka consumer-lag sampling | Confirm `MicrometerConsumerListener` surfaces real `records-lag-max` values | Needs sustained live Kafka consumer traffic during observation |
| Correction reconciliation end-to-end integration test | Prove the Kafka consumer → stale-partition scheduler → Flink reprocessing → Iceberg reconciliation loop against real Kafka+Flink together | Test infrastructure (embedded/Testcontainers Kafka) not yet added |
| Iceberg instrument-dimension partitioning | Add partition evolution for instrument, not just day | Requires a scheduled maintenance window / explicit approval given it changes query-planning behavior |
| Explicit `NewTopic` beans for all Kafka topics | Replace broker auto-create reliance | Low-risk, unscheduled |

This list should be reconciled whenever `IMPLEMENTATION_STATUS.md` changes.
