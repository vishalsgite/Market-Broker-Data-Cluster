# Retained test identities

|Module|R1 passed and retained|R2 passed|Suites or targets|
|---|---:|---:|---:|
|Main|1120|1138|196|
|Flink|103|103|16|
|Rust|119|120|7|

Results use exact class, case and occurrence. Zero failures, errors or skips. Java results reconcile class names in the run logs to the matching Surefire XML and exclude stale report files. Rust inventories use individual workspace test names. Empty doc targets add no cases. Standalone probes are separate.

See observed.txt for original R1 counterexamples, Spring binding and activation guards, restart cases, semantic receipts, reference and genuine zero OI updates, R2 volume regressions, QFAE compatibility and SQL offsets. Existing suites also exercise window expiry, stale writers, cache cold admission, migrations, deterministic replay, 24 cross-bucket permutations with redelivery and both randomized reducers. The QFAE time precision limitation remains.

The R1 disabled route and the one-file control remain supported. The new grouped test discards one of three real replies after killing the sidecar. Six physical messages reconcile to three SQL and typed rows. The independent backlog probe covers a separate process halt, offline publication and SQL blocking.

Clippy completed with warnings. The changed Rust evidence module passed rustfmt. The workspace-wide formatting gate is non-clean, including sidecar main and protocol files and inherited differences in other crates. No mass formatting was applied. No failed runtime assertion was excluded.
