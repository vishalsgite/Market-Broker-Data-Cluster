# Reviewed baseline

The Veryathis MBDC checkout tracked vishalsgite/Market-Broker-Data-Cluster on main. Fetch, remote head inspection, branch tracking and status agreed on [030b6ca350b6a4213eea576b57bd6d9148cc9fb2](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/030b6ca350b6a4213eea576b57bd6d9148cc9fb2) with no staged work, local edits or untracked additions. Only main was maintained. Its R3 implementation parent was 8fe47807ac3f75509cc167900814022cc4183678. The legacy checkout was excluded. Baseline experiments used disposable source material from Git archive.

The R3 offline verifier and independent input comparison reconciled 1,108 LF-normalized inputs. The manifest digest was 2a2ef159ebe4a8ad8ca5e24f97d2874a4bc08b2d72fbb3636ee256ab47e9cb1f. Prior verification directories remain unchanged. The final R4 manifest contains 1,109 inputs. Before and after clean verification its digest was 4eaef80e27dd15fc57ed4c58fc22ff2f04cb792054a8f43a29cd62744fa7971e. The inventory compares baseline with the implementation commit. The evidence directory authenticates its separate text files through checksums.sha256.

### Test identity reconciliation

| Module | Previous | Retained | New | Final |
|---|---:|---:|---:|---:|
| Main Java | 1,159 | 1,159 | 20 | 1,179 |
| Gated Flink | 103 | 103 | 0 | 103 |
| Rust | 120 | 120 | 0 | 120 |
| All | 1,382 | 1,382 | 20 | 1,402 |

The [inventory](14-COMPLETE-TEST-INVENTORY.csv) includes occurrence numbers. Final Surefire XML reconciled to the executed class list, 198 main and 16 standalone. No zero-execution class, missing identity, failure, error or skip in the executed suites. Rust passed with no ignored or filtered cases. Both main gates were enabled during clean verify. The first R4 attempt failed one historical test, as recorded in report 04. The final attempt passed it unchanged. Independent probes are excluded from these counts.

The compiled debug and release sidecars, Spring context, read-only consumer checks, TimescaleDB, PostgreSQL, Kafka, Redis restart, T1?T7, mutation, authority and replay checks are linked in [observed results](observed.txt), [counterexamples](counterexamples.txt) and the inventory. The SQL rewrite tests returned different driver counts and the same two persisted rows. See DeliveryIntegrityTest and SegmentReviewTest.batchConflictOrInvalidMiddleRollsBackWholePoll for transaction and invalid-middle controls. Additional checks used isolated temporary services and synthetic data only.

Cargo fmt --all -- --check still reports 142 differences. The entire diff matches R3 after removing shifted source line numbers. Standalone rustfmt check of evidence.rs passed. Workspace Clippy completed successfully with the same warning messages as R3 across targets. No formatting sweep was applied.
