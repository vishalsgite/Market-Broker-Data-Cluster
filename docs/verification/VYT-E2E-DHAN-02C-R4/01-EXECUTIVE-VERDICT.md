# DHAN-02C-R4 independent review submission

**PARTIALLY VERIFIED. Production activation remains BLOCKED.** [Implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/f4efa774925f123f9e46ebf90fd6826007529d27) on main. The evidence commit is the containing revision. No live providers or production resources were used.

| Finding | Verdict | Evidence |
|---|---|---|
| R4-01 Repeat quarantine | VERIFIED | [Counterexamples](03-INDEPENDENT-COUNTEREXAMPLES.md) and [collision policy](04-QUARANTINE-IDENTITY-AND-RECOVERY.md). Valid neighbour progressed after restart |
| R4-02 Limit changes | VERIFIED | [Recovery policy](05-CONFIGURATION-CHANGE-RECOVERY.md). Same original interpretation after reduced limits |
| R4-03 Pre-durability | PARTIALLY VERIFIED | [Termination matrix](07-PROCESS-INTERRUPTION-MATRIX.csv). Uncertainty detected. Memory can be lost |
| R4-04 Cold startup | PARTIALLY VERIFIED | [Measurements](09-STARTUP-AND-READINESS.md). 255 over 250 ms in matched 10,000 versus 7,834 in R3. Three opening p99 misses. All 10,300 additional cold burst events exceeded 250 ms |
| R4-05 Readiness | PARTIALLY VERIFIED | Local settlement and coverage signals. No global readiness guarantee |
| R4-06 Shutdown | PARTIALLY VERIFIED | [Local lock containment](10-GRACEFUL-SHUTDOWN.md). Explicit timeout possible |
| R4-07 Combined faults | PARTIALLY VERIFIED | [Fault matrix](11-COMBINED-FAILURE-MATRIX.csv). Temporary read and SQL outage exercised sequentially |
| KI-76 | PARTIALLY VERIFIED | Local acknowledged recovery. [Open coverage intervals](08-COVERAGE-GAP-ACCOUNTING.md) |
| KI-77 | FAILED | [Mandatory trials](aggregate.csv). 1,425,600 offers fully reconciled. Sustained p99 705.471 ms exceeded the proposed 250 ms objective. Lag also exceeded the R3 screen. [Stage comparison](capacity-notes.md) |
| Regression | VERIFIED | [1,402 occurrences](14-COMPLETE-TEST-INVENTORY.csv), all 1,382 retained |
| Distributed ownership | UNVERIFIED | Process lock does not establish host fencing |
| Production activation | BLOCKED | [Outstanding requirements](16-REMAINING-GAPS.md) |

Run [the offline verifier](verify.py) from this exact evidence revision. See [instructions](18-REPRODUCTION-INSTRUCTIONS.md) and [R5 handoff](19-R5-TECHNICAL-HANDOFF.md). No acceptance or release decision is implied.
