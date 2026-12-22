# DHAN-02C-R3 independent review submission

**PARTIALLY VERIFIED. Production activation remains blocked.** Implementation [8fe47807ac3f75509cc167900814022cc4183678](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/8fe47807ac3f75509cc167900814022cc4183678) follows the reviewed main revision [a81f84f1db3ccc308bee68a63562722334f062dd](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/a81f84f1db3ccc308bee68a63562722334f062dd). The evidence commit is the revision containing this report and the offline verifier. The comparison is relative to [R2](../VYT-E2E-DHAN-02C-R2/01-EXECUTIVE-VERDICT.md). No provider or downstream activation.

| Finding | Verdict | Direct evidence |
|---|---|---|
|R3-01 pending order|VERIFIED|Both restarted Kafka/SQL prefixes now end at 2 and 64. [Scope](05-REPLAY-ORDERING-CONTRACT.md)|
|R3-02 malformed isolation|VERIFIED|Invalid Kite zero grouped with a valid LTP formerly stalled. The recovered neighbour is 120.01. [Evidence](counterexamples.txt)|
|R3-03 mixed controls|VERIFIED|Both complete packet orders retained in shadow with no control authority. [Protocol uncertainty](07-DHAN-CONTROL-EVIDENCE.md)|
|R3-04 workload|VERIFIED|48 of 48 synthetic instruments visit all required types and edges. [Matrix](transitions.csv)|
|R3-05 socket measurement|PARTIALLY VERIFIED|Real Dhan listener and loopback qualified. Separate replay lanes and production demand unverified. [Results](09-WEBSOCKET-INGRESS-QUALIFICATION.md)|
|KI-76 custody|PARTIALLY VERIFIED|Positive confirmation retains its force boundary. Loss before confirmation, exact power-loss windows and distributed handoff remain open.|
|KI-77 capacity|PARTIALLY VERIFIED|Single-owner 1030/s synthetic objective VERIFIED on this host. R2 and the small-group configuration remain limiting. No operational closure.|
|Regression|VERIFIED|All 1361 prior identities and 21 additions passed. [Inventory](19-COMPLETE-TEST-INVENTORY.csv)|
|Distributed ownership|UNVERIFIED|One local lock does not fence competing nodes.|
|Production activation|BLOCKED|See [open gates](21-REMAINING-GAPS.md).|

The 12 primary trials and 900-second run together reconciled 1,425,600 offers. Fifteen individual observations exceeded the proposed 250 ms budget. No primary trial exceeded the proposed p99 threshold. Read the [measured denominators](16-END-TO-END-CAPACITY.csv), [controlled comparisons](10-ROOT-CAUSE-PROFILING.md), [fault matrix](13-CRASH-RECOVERY-MATRIX.csv) and [reproduction procedure](23-REPRODUCTION-INSTRUCTIONS.md). No independent acceptance is asserted.

## Clean regression

Windows offline Maven clean verify with both integration gates passed in 10 minutes 36 seconds. Main ran 1159 occurrences in 197 classes, including 20 OrderedReplayTest cases and one new bounded-reader test. Standalone gated Flink ran 103 in 16 classes. No skipped tests, zero-execution Java classes, failures or errors. Rust ran 120 across seven populated test targets with no failures or ignored tests. The demo binary, Kite library unit target and four documentation targets define no tests and contribute zero. Clippy completed with warnings. Workspace cargo fmt --check still fails on previously unformatted Rust files. No Rust source changed. The individual sidecar evidence file passed rustfmt.

Build inventory before and after clean verification contained 1108 entries with normalized manifest SHA-256 `2a2ef159ebe4a8ad8ca5e24f97d2874a4bc08b2d72fbb3636ee256ab47e9cb1f`. The manifest includes test sources. [Observed results](observed.txt) include the compiled sidecar corpus, redis restart, read-only QFAE compatibility, actual Spring startup, Kafka recovery, pressure and authority probes. PostgreSQL, TimescaleDB and Redis gates are separate from the paced SQL workload. Rust and Java probe executions are outside permanent test totals. The historical timestamp precision limitation is unchanged.
