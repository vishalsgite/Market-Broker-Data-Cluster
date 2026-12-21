# Regression ledger

The verified source fingerprint remained `001a29a84df80fa33f1a6ad604374a9b5b896d601379219705d1ac6a79aed8aa` after verification. The R1 inventory is compared by class, individual name and multiplicity in [main-tests.csv](main-tests.csv) and [flink-tests.csv](flink-tests.csv). The occurrence number distinguishes duplicate names. XML properties, system output and large build products stay outside Git.

| Execution | Cases | Failures | Errors | Skipped |
|---|---:|---:|---:|---:|
| R1 negative controls | 13 | 8 | 1 | 0 |
| R2 initial focused | 91 | 0 | 0 | 0 |
| R2 final focused | 34 | 0 | 0 | 0 |
| Main verify, 193 classes | 1105 | 0 | 0 | 0 |
| Flink archive gate, 16 classes | 103 | 0 | 0 | 0 |
| Supplemental isolated Spring route | 1 | 0 | 0 | 0 |

Main took 8m58s. All 1,080 R1 occurrences and all 103 Flink occurrences matched. No zero-test classes, renamed cases or missing occurrences. Main added 14 R2ReviewTest cases, six R2BoundaryTest cases, four R2CustodyTest cases and one committed-volume integration test. Focused and supplemental runs are not added to the full-suite totals. An intermediate replay equality failure exposed decimal scale normalization and an extra tree conversion in the test setup. The final check sends the captured original producer value and compares both Kafka values with the file using scale-preserving readers. An intermediate raw-type compilation error was corrected before the final run.

* [Recovery observations](results/recovery.txt) cover T1?T7, 5,000 and 12,000 seeded steps, retirement, stale writers, clock floors, canonical mapping transitions, registry migration and 10,001 tied records. The accepted Java frame tests cover the 207 truncated prefixes. Both PostgreSQL batch rewrite settings reconciled two distinct deliveries, including driver counts of -2. The committed consumer saw two authoritative records with next offsets 2 and 5 after restart. Disposable database, TimescaleDB, Redis and Spring tests ran with both gates enabled.
* The isolated Spring A?B?A probe accepted two, retained bid 120.01 and cache position 1, and counted two bucket observations. The [separate restart gate](probes/RestartGate.java) confirmed the ordered winner after 100 concurrent writes. The [authority matrix](09-CACHE-AUTHORITY-MATRIX.csv) concerns an internal read path. DefaultPersistenceEntityMapper captures the active instrument exchange and segment only with matching token and master. PersistenceEventListener supplies canonical mapping under live owner controls. Neither a caller-supplied scope nor a UUID alone proves the listing. Missing authority, mismatches and non-live roles cannot qualify. Prior fields from different venue or segment evidence are not inherited.
* The golden runner produced six shapes plus 121 one-bit mutations. All 127 matched the earlier synthetic vectors when the newly allocated delivery coordinate was excluded. The [consumer check](results/compatibility.txt) confirmed configured receipt, price and depth presence for all six shapes. A numeric-tree negative control remains open.
* Disposition rows count separate tests. A duplicate refused before fresh admission is not another market observation. No unexplained residual remained in those fixtures. The 10,000 uncompleted synthetic reservations in PendingCost are an intentional separate stress control. Each forecast, rights, broker-live and native obligation remains outside these totals.
