# Verification results ? 2026-12-21

| Gate | Reconciled | Implementation | Added | Missing | Failed / errors / skipped |
|---|---:|---:|---:|---:|---|
| Java main | 1,105 / 193 classes | 1,108 / 194 classes | 3 | 0 | 0 / 0 / 0 |
| Standalone gated Flink | 103 / 16 classes | 103 / 16 classes | 0 | 0 | 0 / 0 / 0 |
| Rust workspace | 113 | 119 | 6 | 0 | 0 / 0 / 0 |

Main verify took 8m38s at the merge and 9m37s at the checkpoint. Test lists preserve multiplicity. Counts use the classes in the respective run log and corresponding Surefire XML, excluding stale standalone files. No zero-test Java suite in those runs. Some crates have no doctests. The three additions in NativeContractTest include the compiled process gate under isolated.test.infrastructure. Four Rust legacy controls are diagnostics and two cover v3. Cargo clippy completed with warnings, including an existing derivable Default. New Rust modules pass rustfmt. Whole-workspace fmt check remains non-clean including inherited formatting in unrelated crates and changed modules. No broad reformat.

The previous 127 fixtures matched freshly exported Java data after excluding only delivery. The sidecar matched all vectors, 121 mutations and 207 truncation boundaries including the one-byte heartbeat. Seven synthetic Dhan forms, 154 payload-byte changes and nine depth sizes were checked. SQL used embedded PostgreSQL for V51/V53. Existing main tests also exercised isolated TimescaleDB, Redis, Spring, JDBC rewrite modes, committed Kafka, 10,001 ties, predecessor volume and the 5,000 and 12,000 step reducers. See regression-observations.txt. No continuous native-to-Timescale-to-cache route is claimed.

Additional probes outside suite counts exercised an isolated Spring configuration with real IPC and SQL, the three sidecar IT bodies on ephemeral ports, the Redis restart, storage cost, JVM exit and restoration. The IT runner substitutes the debug binary and isolated broker/ports only. QFAE 7031f001a1f75923cbd139f1b599b1cdd34fff54 accepted six existing shapes. A numeric JSON tree changed 123456789 nanos to 123456700. No new QFAE reader was installed.

Early probe iterations hit a compilation error in the test helper, an unregistered test socket correctly blocked by the stale socket guard, and duplicate registration of the Rust settings bean in ContextProbe. Fixed the harnesses, then reran. No previously accepted assertion was removed. Raw build logs remain local.
