# Independent review of 02A.2d

Read this package at its evidence commit. Its parent is the implementation in implementation.txt. Its grandparent is the published 02A.2c-R1 baseline. The four operator and status documents are part of the evidence commit. The normalized source manifest has SHA-256 e7fa354678fd5f9018860b164a64661482910bbc6259cfbc4b9cf1e0c88d47cb.

## Priority checks

1. Follow [26](26-REPRODUCTION-INSTRUCTIONS.md) for a clean, isolated audit. Check the expected and observed packet multisets, every mutation and the refusal bitmap. Repeat the three failing baseline assertions against the exact pinned overlay. Keep the two intermediate transport assertions separate.
2. Inspect [07](07-KI87-ROOT-CAUSE-AND-REMEDIATION.md) and logs/beforeD.txt alongside logs/finalD.txt. Distinguish missing recovery evidence from expired cache eligibility. Verify the independent capability check and monotonic canonical floor. The previous owner cannot supply the missing maximum after a crash with no surviving record.
3. Trace every cut in [10](10-PROCESS-INTERRUPTION-MATRIX.csv). Check which files are quarantine candidates and which can be replayed. At the Kafka cut, producer flush is the controlled point. It cannot establish the instant the broker wrote an acknowledgement.
4. Compare the original R1 failed run and R2 volatile handoff with [14](14-OBSERVATION-RECONCILIATION.csv). Keep unknown upstream cardinality separate from known rejected frames. Do not sum frames, packet effects, committed offsets and corrections.
5. Inspect probes/CandleBridge.java and logs/bridgeD.txt. Two deliveries of the same 105 produce one new eligible contribution. The correction becomes visible exactly at its own cutoff. The gap is deliberately injected. No production detector inferred an absent price from the shape of the candle.
6. Verify all 265 decisions in [23](23-REQUIREMENT-TRACEABILITY.csv), including the unchanged prefix of 236 prior decisions. The historical failure, case coverage and operational readiness are separate questions.

## Execution exceptions

See attempts.csv for each selector, input digest and exit. The original three failing assertions and subsequent two transport assertions were retained. A development packet comparison exposed array identity semantics. The repeat compares the full serialized values. No interrupted full-suite attempt was silently replaced. Deliberate child exits are part of fault injection. Eight console warnings from child output in the main run did not remove any test identity. Seven stale Flink reports were excluded by matching the current invocation. All 216 main and 16 Flink suites in the inventory executed tests. Empty Rust targets in rust-results.csv are two unit binaries with tests exercised elsewhere and four documentation suites with zero tests. They add no occurrences.

Correctness and production verifier modes must reject general qualification. Review [21](21-OPERATIONAL-RECOVERY-RUNBOOK.md) before using any result to investigate a real gap. Retain the evidence and keep activation blocked pending independent review.
