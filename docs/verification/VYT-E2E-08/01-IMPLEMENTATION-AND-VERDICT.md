# VYT-E2E-08 | Standalone MBDC

**PARTIAL overall.** Offline corrections cover independent snapshot clocks, committed readback, Dhan receipt custody, native shadow timestamps, restricted dual admission and historical interval checks. Proceed to isolated BSS integration subject to review. Live operation remains blocked.

Reviewed [Phase 7](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/c634dac4f2cb22990c48834ae3668f769ccac959) includes [da71bab](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/da71bab79d1c2a7565f0b15965779b737b09e0ca). The initial main checkout matched origin with no owner changes. [Phase 8 production and tests](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/36fb55fecd7dd5bdb6259c6dc61fe523b7840ccf).

## Counterexamples

| Executed case | Reviewed behaviour | Corrected result |
|---|---|---|
| HybridSelectionTest.fullOpenInterestAgesIndependentlyOfTrade, new FULL, 15 s rule | OI 5,000,000 available for trade ages 0, 5, 14 s. Withheld at 15, 16, 60 s | OI present at all six ages. Price still withheld at 15, 16, 60 s |
| unrelatedTradeCannotEraseReceiptOnlyEvidence, OI_ONLY at +59, FULL at +60 with last trade +40 | CLOCK_UNAVAILABLE_OR_STALE erased valid OI | The FULL itself supplies 5,000,000. It expires at +75. A price-only update at +74 does not renew it |
| JdbcCoverageLedgerRepositoryPostgresTest.equalCountsCannotHideMissingMinute | 375 rows and 375 expected passed as COMPLETE | PARTIAL, missing 10:45 IST, duplicate 10:46 |
| MultiTimeFrameAggregatorTest.tenMinuteWindowsStartAtSessionOpen | First ten-minute start 09:10 IST with five minutes present | 09:15 to 09:25, ten minutes |
| Native shadow on a CreateTime broker | 45 of 45 timestamps absent | 45 of 45 present, original receipt retained |

[HybridSelection](../../../src/main/java/com/marketdata/dhan/HybridSelection.java) checks receipt and knowledge, then the applicable exchange or provider-update clock. Only price can use last-trade time. The [Dhan SDK](https://github.com/dhan-oss/DhanHQ-py/blob/main/src/dhanhq/marketfeed.py) carries OI independently of FULL last trade. [Kite](https://kite.trade/docs/connect/v3/websocket/) distinguishes exchange from last-trade time. Sources checked 24 December 2026. RECEIPT_ONLY limits local freshness without asserting an economic update time.

[HybridSources](../../../src/main/java/com/marketdata/dhan/HybridSources.java) retains the newest receipt per eligible shape plus the strongest Dhan price witness. Explicit invalidity, counter decrease and stale delivery positions still withhold. A revised test separates genuine position regression from increasing position with older trade time. Both paths have assertions. Dedicated book sides and REST references retain independent semantics. Old recorded decisions remain unchanged.

[HistoricalCoverageGapDetectionService](../../../src/main/java/com/marketdata/historical/coverage/HistoricalCoverageGapDetectionService.java) checks closed nonsynthetic bucket coordinates against the dated grid, including duplicates and unexpected coordinates. A count ratio only indicates severity. V65 marks checked ledger entries. A populated legacy COMPLETE stays stored and appears as a gap until rechecked. Presence alone cannot attest acquisition quality. The 375 requirement belongs to the specific normal session fixture. [TimeFrameBucketResolver](../../../src/main/java/com/marketdata/candle/builder/TimeFrameBucketResolver.java) anchors both live and committed rollups to the session. Segmentless input needs matching equity and F&O sessions. Holidays, off-grid input and unfinished tails cannot create full rollups. A missing nominal tail may still need review. No daily or provider-specific truncation authority was invented.

## Verification

Use a clean isolated environment with no broker credentials, cached dependencies, disposable Docker test resources and the loopback brokers. This run used Windows, JDK 21.0.9, Maven 3.9.12 and Rust/Cargo 1.100.0.

```powershell
Push-Location rust
cargo test --locked --offline --workspace
Pop-Location
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
```

| Inventory | Passed | Failed / errors / skipped | Evidence |
|---|---:|---|---|
| Java fresh | 1368 | 0 / 0 / 0 | Exit 0 in 33 min 12 s. 223 suites, none empty. All 1355 Phase 7 occurrences from 221 suites retained, 13 added |
| Rust fresh | 127 | 0 / 0 / 0 | Exit 0. All 126 previous case names with multiplicity plus the shadow creation-time test |
| Flink retained | 115 | 0 / 0 / 0 | [Prior inventory](../VYT-E2E-02A.2e/tests.csv). All 60 module inputs identical. No change to archive schema, IPC, Flink job or Iceberg interface. V65 is internal to the SQL ledger. No new Flink execution |

The 1495 fresh passes exclude focused repeats. The Java inventory is SHA-256 `ec1a9541ddf4668a250607e928fabbb6070baa8c48755c8331130fb047b3200b` over sorted UTF-8 rows of class, test name and occurrence count, tab separated with LF. Build inputs use sorted repository paths under src, rust, flink-datalake/src and .mvn plus the two POMs. Hash each LF-normalized file and then the UTF-8 list of lowercase SHA-256, two spaces, path and LF.

- Phase 7, 1175 inputs, `c193701ae1b209ad5225ea200e026f1da70b17dbf36559559261dbac1adbaa0d`.
- Phase 8, 1182 inputs, `669de945fcf30f8bf1195d48ad1b34911910019f3038e8dae4a043713cff5c6c`.
- Flink subset, `983938c6ab0d891e224c172fd0fc5e7b373914be45ae711f6081b27a0c956a4f`.

The [matrix](02-FINANCIAL-FIELD-AND-TEST-COVERAGE.csv) separates 28 field groups from the 366 owner catalog IDs across 18 areas. Catalog SHA-256 `aeab713e7034d7d714ed6ca8fa58be6c0a3e4f568a4d26950c7f91609b9fb862`. Direct 27, existing regression 66, partial 232, controlled live 26, downstream 5, BSS 3, external reference 3 and inapplicable 4. A related test names the demonstrated boundary only. These assessments do not increase the execution count.

See [delivery and recovery](03-ACQUISITION-AND-RECOVERY-RECONCILIATION.md), [native and restricted operation](04-NATIVE-AND-OPERATIONAL-READINESS.md) and [remaining work](05-REMAINING-GAPS-AND-BSS-HANDOFF.md).
