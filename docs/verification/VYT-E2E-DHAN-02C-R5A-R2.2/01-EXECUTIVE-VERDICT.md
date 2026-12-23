# R5A-R2.2 identity and convergence verdict

**PASS for the controlled master, mapping and quote scenarios. Production remains BLOCKED.** A newer master could lose its mapping notification or be overwritten by delayed work. The application now qualifies the latest recorded activation with a complete committed roster. A rollback receives its own activation, including a return to the same master UUID.

| Question | Verdict | Evidence |
|---|---|---|
| Did the original defect reach actual registration? | PASS | The [pre-fix run](04-PRE-FIX-COUNTEREXAMPLES.csv) forced overlap in the asynchronous listener. The active resolver switched to B while registrations still represented A. |
| Did the corrected authority converge? | PASS | [Ten comparisons](07-ACTIVATION-AND-ROLLBACK.csv) cover overlap, reversed entry, four decisions, rollback, repeated use of A, three registration failures, a missed notification and child process termination. No missing or extra active members at the final check in each case. |
| Did independent checks cover the full synthetic roster? | PASS | The [application test](10-FULL-ROSTER-RECONCILIATION.csv) compared 30,001 eligible identities, three reference indices, 29,997 equities and one option. All matched. The separate switch after registration 501 converged to 1,024 of 1,024 after reopening. |
| Can a token change the interpretation of an earlier observation? | PASS within recorded evidence | [50001](08-TOKEN-REUSE-AND-HISTORICAL-IDENTITY.csv) retained its A contract under authorized historical lookup. An unknown original master or a premature knowledge cut produced no identity. |
| Can an old quote become eligible for another contract? | PASS in tested interleavings | The [cross-regression](14-R2.1-CROSS-REGRESSION.csv) checked PostgreSQL, Redis and the managed reader through reassignment and owner change. A second regression discovered during this work required a canonical clock after alias eviction. |
| Can a stale native acknowledgement grant readiness? | PASS in tested interleavings | [Rust and Java](11-JAVA-RUST-MAPPING-PARITY.csv) verified versions, incarnation, installed keys and identifiers. Full-roster native transfer is UNVERIFIED. |
| Is historical and external coverage complete? | PARTIAL | [Limits](18-REMAINING-GAPS.md) include provider changes, legacy vintages, crash boundaries and cross-host operation. Live activation stays disabled. |

The [implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/7c98c776bdb5d5a53c8e23b51d3606919ef3b04d) includes V56 and the permanent tests. The final source manifest contains 1,135 inputs and hashes to `bdfbae4e83e5c3f92dd4a4220ea8802f20c92c2cb912838116e374468ed1d5bb`. [Reproduction](20-REPRODUCTION-INSTRUCTIONS.md) includes both counterexamples. [All Java attempts](attempts.csv), [unsuccessful cases](failed-cases.csv), [native attempts](rust-attempts.csv) and the [consolidated handoff](21-CONSOLIDATED-R2.1-R2.2-HANDOFF.md) preserve the verification boundary.

No live broker, subscription, real reference download, production storage or downstream service was used. BANKNIFTY remains disabled. Its synthetic reference row confers no acquisition permission.
