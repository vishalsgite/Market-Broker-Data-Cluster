# VYT-E2E-02A.2c | Historical identity and archive recovery

**PARTIAL. Production BLOCKED.** The tested interval, correction, conflict and replay controls passed on synthetic infrastructure. G24 remains open. Broker history, old master completeness, real object storage and all-destination exactly-once processing remain unqualified.

| Decision | Scope | Evidence |
|---|---|---|
| PASS | A 10:00?10:05 bucket crossing a 10:02:30 token reassignment creates zero archive intents. Both original bindings survive C removal. | 06, 08 and edges.log.txt |
| PASS | IV and rolling identity stay separate from fixed-contract requests in the tested adapters. Continuous fixed-contract misuse is refused. | 12 and rolling tests |
| PASS | The exercised SQL archive retains every distinct version, detects payload conflicts, and preserves the original explicit zero, absent OI and declared clock. | 07, 09, 13 and 16 |
| PASS | PostgreSQL replay over 10,000 submissions and 7,500 distinct versions had zero missing versions, extra versions or mismatched asserted fields. The independent digest and three mutation controls agree. | ArchiveReplayTest and verify.py |
| PASS | The gated Flink transaction preserved two committed versions with source and exact clock strings. One aborted record stayed out. | 14 |
| PARTIAL | Financial processing across all routes. One forced status fault produced two equal physical records and one confirmed acquisition. Global raw downstream uniqueness remains unproved. | 10 and 15 |
| PARTIAL | Original provider availability, point-in-time eligibility and historical completeness outside the tested SQL contract. | 05, 11 and 21 |
| PASS | Regression preservation with 1,294 newly executed main and 105 newly executed Flink occurrences. 122 unchanged Rust occurrences are retained, giving 1,521 cumulative. | 19 and attempts.csv |

The final clean main build and the gated Flink run had zero failures, errors and skips. The initial full run failed during six partial schema setups. The R2.3 counterexamples, partial-schema failures, two focused context errors and failed offline build preparation remain recorded. ArchiveEdges is additional verification outside those counts. No live provider or production data participated. This is a correctness exercise with no throughput verdict.
