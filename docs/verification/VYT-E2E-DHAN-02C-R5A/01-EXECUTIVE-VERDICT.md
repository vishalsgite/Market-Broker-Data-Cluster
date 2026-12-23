# DHAN-02C-R5A consolidated handoff

**Distributed ownership PARTIALLY VERIFIED. Numerical qualification FAILED. Automatic broker failover and production activation BLOCKED.** [Implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/95e1c7497a46f00bd6e2a21e0f35d3240726fbdd) follows the exact [R4.2 evidence](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/f2cf6b6879d9267f81992bbbfbb39a97c5b00d34/docs/verification/VYT-E2E-DHAN-02C-R4.2). Report 26 inventories implementation and test changes. The separate commit containing this report is the R5A evidence checkpoint.

## What changed

V54 advances a singleton PostgreSQL generation and preserves an unresolved incumbent across upgrade. A claim does not expire. Periodic confirmation governs admission. A standby cannot promote itself. A missed check cannot authorize replacement. A stale SQL caller cannot use its old registration to commit. Gateway transfer still requires verified process and socket fencing. [Architecture](07-DISTRIBUTED-OWNERSHIP-IMPLEMENTATION.md), [effects](05-OWNERSHIP-MUTATION-MATRIX.csv), [BSS](09-BSS-AUTHORITY-COMPATIBILITY.md) and [runbook](22-OPERATOR-RUNBOOK.md) specify those distinct controls.

The unchanged R4.2 counterexample let two objects report authority after a raw delete while rejecting an old SQL pin. R5A retains an open execution that blocks the same replacement. Each stress series recorded 101 unique generations with five rounds of ten contenders. Each round had one winner. Windows child termination left an obligation. Independent Linux JVM containers on one host verified a network partition, resumption on the same claim and rejection of a stale SQL effect after replacement. No independent physical hosts or real broker were involved.

[Failure injection](16-CROSS-PROCESS-FAILURE-MATRIX.csv) includes deliberately unsupported physical overlap. [Handover](18-FAILOVER-AND-RECOVERY-RESULTS.csv) reconciled 104 Kafka records to 102 unique observations, retained predecessor uncertainty and lost no confirmed evidence in the fixture. A separate paced test confirmed 1,200 observations including 77 temporarily withheld by the synthetic source. Neither fixture proves provider replay. See [private storage](11-CROSS-GENERATION-CUSTODY.md) and [shared visibility](12-COVERAGE-LEDGER.md).

## Comparison

| Result | R4.1 | R4.2 | R5A |
|---|---|---|---|
| Main, Flink, Rust | 1198, 103, 120 | 1210, 103, 120 | 1221, 103, 120 |
| Ordinary cold p99 ms | 320.137 | 301.324 to 394.423 across five | 293.893 |
| Synchronous cold p99 ms | Unverified | 308.519 to 501.567 across three | 304.819 |
| Historical 900 s p99 ms | 73.766 and 79.515 | 2078.018 | Not repeated |
| Synchronous 900 s p99 ms | Unverified | 5700.013 | 70.810 |
| Custody | Local witness | Plus observed read readiness | Plus shared execution snapshots |
| Eligibility | Restricted | Restricted | Restricted |

The [matched table](19-PERFORMANCE-COMPARISON.csv) pairs the named R4.2 trials with their R5A counterparts. Across 12 measured series, 1,340,400 scheduled events reached durable confirmation and observed SQL with 1,424,242 typed components. Zero refusal, unresolved pending, unexpected quarantine or ordering discrepancy. The final offsets matched. There were 721 individual misses and 440 post-window observations. The ordinary and durable openings failed independently with 320 and 288 misses. The warmed 240/s trial had the other 113 misses despite a passing p99. No warmup was counted as opening.

The durable 900-second trial processed 927,000 offers with 984,937 typed components. PostgreSQL 14.10 reported fsync, synchronous_commit and full_page_writes on. P50, p95, p99, p99.9 and maximum were 41.449, 59.864, 70.810, 96.871 and 144.124 ms, respectively. There were zero deadline misses, 41 post-window observations, backlog growth of -5.3 and 39.237 ms to drain. It used 34,401 forced groups, 422.953 JVM CPU seconds, 1.797 GC seconds and 3,933,777,065 observed WAL bytes. Peak pending was 123 at periodic sampling. The faster observer loop saw a peak durable-minus-observed count of 128. See [raw counters](20-RESOURCE-CONSUMPTION.csv), [coordination](coordination.csv) and [scopes](scopes.csv).

All 295 scheduled observation checks succeeded. Median and p99 duration were 1.204 and 13.437 ms. Final stress winner median and p99 were 56.104 and 153.513 ms. The on-disk check, IPC barrier and consumer pin are additional transactions or statements per batch. Exact database load per query and live Redis dispatch cost are unverified. The R5A workstation was on AC. Its R4.2 comparator was discharging. The timings do not isolate a code effect or establish repeatability. The 250 ms objective remains an engineering target only. The corrected backlog formulas and independent integrity and qualification decisions are unchanged.

## Verification

Source fingerprint 9868906d4abe42607f946a0dc44e04edd0a76b40860f567804d8f744167abd2d matched across 1,120 inputs. [All 1,444 cases](23-COMPLETE-TEST-INVENTORY.csv) passed. All 1,433 earlier occurrences were retained with 11 additions. No failed, errored, skipped or zero-execution test classes were found. The existing V45 ownership test now applies V54 and requires a qualified generation and owner match for successful release. Its wrong-owner rejection remains. A separate assertion covers bare deletion. Gated Maven, Flink, Rust, Spring, TimescaleDB, committed Kafka, JDBC modes, Redis restart, debug and release sidecars, semantic and numerical controls and A through L are recorded in the inventory, observed.txt and interruptions.txt. Rust workspace format exit 1 matches the exact previous report. Clippy exits 0 with existing warnings. No Rust source changed.

The [requirements](24-REQUIREMENT-TRACEABILITY.csv) retain previous obligations. [Open items](25-REMAINING-GAPS.md) block automatic takeover and production. [Reproduction](27-REPRODUCTION-INSTRUCTIONS.md) separates offline verification from service execution. R5B, R5C, DHAN-02D, live activation and downstream changes have not begun. Independent acceptance is pending.
