# DHAN-02C-R4.1 ? PARTIALLY VERIFIED

Implementation [0722426615e4a1b008805e0fc726639f468a3790](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/0722426615e4a1b008805e0fc726639f468a3790). Review requested. The isolated native route remains disabled by default.

| Gate | Verdict | Direct evidence and limits |
|---|---|---|
| R4.1-01 | VERIFIED | Cooperating local JVMs on Windows NTFS and Linux tmpfs. Reports 03?05 |
| R4.1-02 | VERIFIED | Owner-qualified cleanup, durable uncertainty through successive crashes and modified or missing markers within the documented private-directory boundary. Report 06 |
| R4.1-03 | VERIFIED | Partial failure, cursor, recovery, physical receipt and successful retirement counters. Report 07 |
| R4.1-04 | PARTIALLY VERIFIED | Replay file access dominates selection. R4 sustained variance remains unattributed. Report 10 |
| R4.1-05 | VERIFIED | All 12 measured minutes and two 900 s runs met the synthetic gates. Report 13 |
| R4.1-06 | VERIFIED | Bounded tested concentration, burst and multi-socket screens. Report 14 |
| R4.1-07 | FAILED | Cold opening p99 320.137 ms. Functional startup and recovery partially verified. Report 15 |
| R4.1-08 | PARTIALLY VERIFIED | Independent relay and consumer signals. No economic freshness certificate. Report 16 |
| R4.1-09 | VERIFIED | Real independent Java 21 processes on both tested local filesystems. Report 08 |
| KI-76 | PARTIALLY VERIFIED | Unconfirmed offers remain exposed. Report 18 |
| KI-77 | PARTIALLY VERIFIED | Repeatable warm synthetic capacity. Cold, production and distributed limits remain |
| Regression | VERIFIED | All 1,402 occurrences retained and 19 added. Report 19 |
| Production activation | BLOCKED | No live qualification, distributed ownership or complete retention evidence |

## Results at 1,030/s over 900 seconds

| Source | SQL p99 ms | Above 250 ms | Last minus first mean backlog |
|---|---:|---:|---:|
| R3 published | 74.516 | 0 | -6.7 |
| R4 initial historical only | 72.758 | 0 | -7.1 |
| R4 final published | 705.471 | 118,611 | +143.3 |
| R4.1 long | 73.766 | 410 | -5.4 |
| R4.1 fresh repeat | 79.515 | 277 | -3.5 |

All five historical or current runs include 927,000 offers each. The first three rows are recorded references on different occasions. Matched fresh short comparisons and all new individual misses are in [capacity](13-SUSTAINED-CAPACITY.csv) and [misses](misses.csv). R4.1 adds observer work and host snapshots. See [method](methodology.md) and [conditions](09-HOST-AND-BENCHMARK-CONDITIONS.csv).

The mandatory denominator was 1,425,600. Every offer reached the listener, durable admission, verified receipt, committed SQL evidence and committed offset. There were 1,514,698 typed components including reference components. A total of 388 SQL completions followed their offer window and 410 individual observations exceeded 250 ms. The extra repeat stands separately. The largest repeatable tested warm rate was 1,030/s. Neither saturation nor headroom above it was established.

Every measured pressure scope reconciled. Hot traffic ranged from 429 to 21,030 messages per scope, with a worst scope p99 of 74.819 ms. The dominant scope received 16,566 of 20,600. Minority scopes received at least 85 each. Worst per-scope p99 was 83.445 ms dominant and 109.572 ms shifting. This excludes starvation in those finite schedules. A shared ordered lane and SQL poll can still delay other scopes.

See [traceability](20-REQUIREMENT-TRACEABILITY.csv), [limits](21-REMAINING-GAPS.md) and [reproduction](23-REPRODUCTION-INSTRUCTIONS.md). The offline verifier checks recorded integrity and reports failed latency gates separately. It does not execute Java, Rust or infrastructure tests.
