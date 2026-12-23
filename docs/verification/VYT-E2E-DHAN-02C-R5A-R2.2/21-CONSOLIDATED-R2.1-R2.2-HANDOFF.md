# R2.1 and R2.2 independent review

## First publication

R2.1 started at [452448f0](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/452448f0df8160aaec00e93a56dab46eca7aba83). The [implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/4f89d8daa92de57c5c58b3a340098897d791ca0b) and [publication](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/a808e7bc3b15aa536907eeabdf59c376cb7ca31b) form the first checkpoint. Its [separate report](../VYT-E2E-DHAN-02C-R5A-R2.1/17-INDEPENDENT-REVIEW-HANDOFF.md) and [12 comparisons](../VYT-E2E-DHAN-02C-R5A-R2.1/06-BEFORE-AFTER-PERMUTATIONS.csv) remain unchanged. That revision was independently checked on main before work began on instrument identity.

**PASS for quote ordering.** Lock acquisition after dispatch let the LTP outrun a prior FULL. Both managed and validator paths lost history on attempts 132, 312 and 321. The upstream validator blocked the regressive fourth packet, but could not repair the lost history. A bounded token FIFO now admits dependent operations before dispatch. The corrected observations retain delivery 3 and price 103 with absent current OI, volume and OHLC. Delivery 2 supplies prior OI 1,000, volume 200, OHLC 101/106/92/100 and the 10:00:02 IST floor. All attempts rejected 99 and later accepted 105. Recovery is PARTIAL because pending projections and their failure state can be lost on hard process exit.

## Second publication

The exact R2.2 baseline is `a808e7bc3b15aa536907eeabdf59c376cb7ca31b`. The implementation and permanent tests are in [7c98c776bdb5d5a53c8e23b51d3606919ef3b04d](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/7c98c776bdb5d5a53c8e23b51d3606919ef3b04d). The direct child carries this evidence. At that revision the offline [verifier](verify.py) checks both parents, the changed files, original and cumulative test identities, normalized inputs, evidence and mapping comparisons. To identify this publication from a later checkout, use

```powershell
git log -1 --format=%H --diff-filter=A -- docs/verification/VYT-E2E-DHAN-02C-R5A-R2.2/21-CONSOLIDATED-R2.1-R2.2-HANDOFF.md
```

**PASS for the isolated convergence and identity checks.** The [original failures](04-PRE-FIX-COUNTEREXAMPLES.csv) include a stale activation after rollback. A complete-result check also caught partial rosters even when the example derivative was correct. The [corrected comparisons](07-ACTIVATION-AND-ROLLBACK.csv) use the authority recorded during the database switch. They distinguish generation from the master UUID. A stale worker cannot install its transaction after supersession. The [restart and failure tests](12-RESTART-AND-FAULT-RECOVERY.csv) keep readiness withheld through failed registration and prove convergence from retained local reference data. The three-entry native mirror followed A, B and A at versions 3, 6 and 9. Dhan retains independent provider keys and serialized refresh within one service. [Provider comparisons](09-KITE-DHAN-IDENTITY-MATRIX.csv) distinguish a legitimate equivalent contract from native spelling differences and incompatible terms.

## Regression inventory

| Revision | Java | Rust | Flink | Cumulative | Decisions |
|---|---:|---:|---:|---:|---:|
| R2 | 1,244 | 121 | 103 | 1,468 | 115 |
| R2.1 | 1,251 | 121 | 103 | 1,475 | 127 |
| R2.2 | 1,265 | 122 | 103 | 1,490 | 154 |

R2.1 executed the gated Java suite. It retained R2's unchanged Rust and Flink results. R2.2 executed the gated Java suite and Rust workspace, built debug and release, and ran debug sidecars. The [inventory](16-TEST-INVENTORY.csv) keeps 103 unchanged Flink results separate. No earlier occurrence disappeared. The final Java run recorded zero failures, errors or skips. The [raw summary](results.txt) retains the R2.1 ordering outcomes, saturation checks with 781 unique deliveries each and the revocation check with 24 authorized publications and no revoked visibility. The [attempt ledger](attempts.csv) includes the expected pre-fix failure, the withdrawn clock candidate, fixture errors and initial failed clean verification. The final rerun used the frozen sources.

## Decision boundary

The [154 decisions](17-REQUIREMENT-TRACEABILITY.csv) keep prior decisions intact. **PARTIAL** describes broader archive, Dhan equivalence, continuous live transition and recovery qualification. **BLOCKED** applies to production. Preserve the original 236 unresolved coordinates and all independent operational gates. Expired clocks, old unqualified masters, skipped installations, earlier missing ticks and pending cache operations cannot be recovered by assuming the current mapping. The [migration procedure](15-DATABASE-MIGRATION-VERIFICATION.md) requires compatible Java and Rust binaries and coordinated writers. No new phase or provider activation follows from these results.
