# Capacity method

Use the [unchanged R3 protocol](../VYT-E2E-DHAN-02C-R3/methodology.md). SocketLoad reuses the production listener and existing TransitionTape test generator. Independent counters cover callback completion, relay entry, submitted future, post-force confirmation or refusal, verified receipt, observed SQL row, typed row and offsets. The cold workload starts after observable assignment. No trial is removed. Every thirteenth frame is fragmented. The proposed 250 ms scheduled-to-observed-SQL p99 is an engineering comparison only.

All 1,425,600 mandatory offers reconciled to the corresponding SQL and offset counts. There were 1,514,698 typed components including compound references. No refused, displaced, missing, quarantined or pending capture was observed in those runs. Byte comparisons and per-lane order checks run on actual committed data. The workload checks evidence and component counts. Exact historical reconstruction is a separate probe.

## Sustained latency gate FAILED

The final 900-second result had 33,321 flushes, 227 peak sampled unconfirmed, 1,220 peak durable less SQL, 686,697 peak spool bytes and 72 ms final drain. There were 524 completions after the offer windows across all mandatory trials. Separately, 118,625 offers exceeded 250 ms from scheduled offer. This includes 118,611 in the sustained trial and 14 in one 240/s run. Final sustained p50, p95, p99, p99.9 and max were 75.138, 412.079, 705.471, 1,096.792 and 1,218.465 ms. The 15-minute R3 comparison was 74.516 ms at p99. Passing the 60-second screens cannot establish repeatable latency.

| 15-minute stage | R3 | First R4 build | Final R4 |
|---|---:|---:|---:|
| Scheduled to visible SQL p99 ms | 74.516 | 72.758 | 705.471 |
| JVM CPU ms | 518906 | 488579 | 891203 |
| JVM GC ms | 4715 | 4692 | 9495 |
| Listener allocation B per message | 8726 | 8750 | 8750 |
| Write, force and rename s | 109.05 | 103.58 | 142.32 |
| Selection s | 451.87 | 435.26 | 627.26 |
| IPC s | 58.74 | 57.99 | 106.06 |
| Receipt verification s | 2.40 | 2.33 | 5.74 |
| Retirement s | 30.28 | 28.60 | 61.67 |
| SQL transactions s | 239.21 | 235.64 | 551.31 |

Stage timers overlap. Selection includes waiting for shared locks. Final SQL time more than doubled, while replay reconciliation used 801.69 s of the 900 s interval. At p99 the listener had received data in 27.627 ms. Delay accumulated downstream. Peak scheduled less SQL was 1,150 during minute seven, falling to at most 304 during the last minute. There is no evidence of permanent loss in these runs. The observed pressure reduces headroom across multiple stages.

The [first R4 trials](initial-END-TO-END-CAPACITY.csv) used manifest 645c67299516a8726d7091a2703160b41fda25a215f04d7665ffd2aef817f637. A regression then required reserving abandoned temporary names at startup and adding a regression case. Both measurements used empty storage at startup. The final measurements control the verdict. The final run progressed more slowly across several independent subsystems. A host sample after that run during diagnostics showed battery discharge at 22 percent and 1,346 MHz. No continuous clock, thermal or background activity trace was recorded. Causation is unresolved. Repository verification work overlapped the separate pressure diagnostics, outside the primary tests.

[Resources](resources.csv) reports cumulative microseconds. [Samples](process-samples.csv) cover the JVM with embedded Kafka and the supervised sidecar. Process write transfers are not device I/O totals. Database relation sizes include earlier trials in the same JVM. Further qualification needs matched host power, CPU frequency, garbage collection, PostgreSQL and storage latency telemetry. Keep acquisition disabled. No operational rate or higher sustainable ceiling is established.

## Pressure and startup

The sustained mean scheduled less SQL over the last ten seconds was 143.3 higher than the first ten, outside the R3 64-observation screen. This independently fails the matched lag check despite eventual drain. With 48 synthetic scopes and a single owner, counts reconcile and repeatable service quality remains unqualified.

The separate 60-second hot, burst and four-socket workloads each reconciled 61,800 offers. SQL p99 reached 17,310.764 ms, 811.946 ms and 946.013 ms respectively. During the hot workload, observed durable minus SQL reached 17,999. The local 8,192-capture spool bound does not include downstream Kafka and SQL backlog. Health and capacity must be assessed across all boundaries.

An additional independent cold opening sent bursts of 64 at 1,030/s for ten seconds after assignment. All 10,300 observations exceeded 250 ms. P99 reached 3,479.717 ms with 3,456 ms of drain. All 10,300 reconciled with 10,946 typed components. Never discard opening observations to create an apparent latency pass.
