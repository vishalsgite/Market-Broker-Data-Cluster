# R5A-R2 review decision

**VERIFIED FOR TESTED SCOPE** for the two corrected MBDC boundaries. **BLOCKED** for production activation and independent-host guarantees.

| Boundary | Observed before | Final outcome |
|---|---|---|
| R2-01 admission | Direct and controlled socket fixtures refused 236 additional frames on R1. An intermediate demand implementation refused an inline callback. | Final direct and socket fixtures each retained all 781 original frames in order. The integrated pressure run reconciled 12,360 deliveries and 13,133 typed components with zero refusals. A terminal transport gap stayed visible. |
| R2-02 quote authority | 48 local entries after revocation, 24 external writes. Cold and successor readers could see 24. | 24 confirmed before fencing, zero unauthorized visible through tested token, bound, aggregate, cold or successor reads. Two delayed commands could not replace the new winner. |
| Recovery | Memory can disappear at process death. Availability can lag custody. | Abrupt JVM halt replayed the single durable frame. Three submissions remained unconfirmed and coverage stayed uncertain. The restart with delayed dependencies recovered two pending and processed 2,000 more. |
| Data integrity | Counts alone could miss substitutions. | Independent wire, identity, clocks and typed checks passed on the seven completed socket runs and 13 multi-packet golden inputs. Forced duplicate publication produced 26 physical records and 12 distinct typed journal effects. |

The five requested rate runs reconciled 612,600 frames and 650,895 typed components. Across all seven completed socket runs, 645,960 frames matched SQL, 686,343 typed components matched expected projections and 216 observations first became visible after offers stopped. No unexplained missing, incorrect, duplicate business, pending or quarantined deliveries were found within these completed runs. Of 3,979 observations over 250 ms, 3,917 belonged to deliberate writer stalls, 5 to reconnect and 57 to the 1,000/s run. The last 300-second workload verified all three requested PostgreSQL settings, 309,000 deliveries, 328,315 typed components and zero deadline misses. Latency remains a separate deferred finding. This is synthetic correctness evidence only.

The [failed attempts](failed-attempts.csv) include a genuine failed initial pressure run. The historical 236 and the intermediate interrupted process are excluded from successful denominators and remain unresolved. No earlier history was repaired or overwritten.

Final Java 1,244 across 208 suites, gated Flink 103 across 16 suites, Rust 121. All 1,450 historical occurrences retained, 18 new, total 1,468. Zero failure, error or skipped occurrences in the final inventory. Both Rust builds and Clippy completed. The same 26 warning headers as R1 occurred in a different order. Formatting returned exit 1 with the identical 142 historical differences. Rust inputs were unchanged.

Review the [architecture](04-ADMISSION-AND-CUSTODY-ARCHITECTURE.md), [cache boundary](07-CACHE-AUTHORITY-REMEDIATION.md), [observations](11-OBSERVATION-RECONCILIATION.csv), [measurements](15-CORRECTNESS-WORKLOADS.csv), [individual tests](17-COMPLETE-TEST-INVENTORY.csv), [limits](19-REMAINING-GAPS.md) and [reproduction procedure](21-REPRODUCTION-INSTRUCTIONS.md). The 90 historical decisions are carried forward separately from 25 R5A-R2 rows. KI-76, KI-77 and distributed authority gates retain their original scope. External reviewer acceptance is pending.
