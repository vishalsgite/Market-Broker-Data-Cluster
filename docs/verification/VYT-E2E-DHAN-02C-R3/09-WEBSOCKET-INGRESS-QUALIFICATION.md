# Socket qualification

**VERIFIED within the frozen isolated synthetic workload. KI-77 remains PARTIALLY VERIFIED overall.** Maximum demonstrated rate in this design is 1030 messages/s. The upper ceiling is unknown. The [protocol](methodology.md) and [aggregates](16-END-TO-END-CAPACITY.csv) use a single real Dhan listener. A loopback server writes paced binary messages, every thirteenth fragmented. The JDK client and production connection, listener, bridge, writer, disk, IPC, release sidecar, Kafka and PostgreSQL listener are real. Heartbeat, gateway authorization and unused Java fallback dependencies are isolated. A separate application-context gate exercises startup.

Three measured 60-second trials per rate with fresh processes and one 900-second trial produced 1,425,600 scheduled, received, durably admitted, broker-confirmed and SQL-committed messages and matching offset advances. No refusals, unaccounted records, duplicate economic keys, raw substitutions, per-lane order discrepancies, quarantines or pending captures were observed. Typed counts differ because each reference generates two components. The harness verifies both IDs, raw equality and aggregate counts. Historical as-of reconstruction is separately checked on the forced-restart fixtures, not individually timed for all 1,425,600 messages.

| Rate and duration | Trials | SQL after window | Worst trial SQL p99 | Maximum SQL | Over 250 ms | Worst extra drain |
|---|---:|---:|---:|---:|---:|---:|
|240/s for 60 s|3|43|73.552 ms|96.440 ms|0|51 ms|
|500/s for 60 s|3|80|75.815 ms|108.603 ms|0|71 ms|
|1000/s for 60 s|3|156|74.525 ms|109.287 ms|0|53 ms|
|1030/s for 60 s|3|157|86.895 ms|264.307 ms|15|38 ms|
|1030/s for 900 s|1|67|74.516 ms|230.699 ms|0|65 ms|

The sustained run recorded 927,000 broker and SQL confirmations, 984,937 typed components, a peak estimated 203 scheduled messages ahead of SQL at second boundaries and a final ten-second mean 6.7 lower than the initial mean. All primary trial lag changes stayed within the proposed one-poll bound. The highest observed p99 passed the proposed 250 ms target. Individual misses are still visible. Partial last polls and the 5 ms SQL observer interval contribute to the distinction between the offer window and a latency miss.

The 60-second two-hot-scope, 64-message burst and four-socket diagnostics each committed 61,800 with no refusal. SQL p99 was 74.597, 76.921 and 71.491 ms respectively. See pressure-6 through pressure-8. Fresh socket connections between windows exercise demand restart. They do not simulate an authenticated production reconnect or distributed lane transfer.

Only primary2, primary3 and primary4 are the three final repetitions. Primary1 ran before a recovery-only collision guard was compiled. Keep that result and all tuning runs separate. Set warm identifies excluded warmups. For all measured socket runs the source tape is finite and precomputed. Pending storage, grouping and receiver throughput are measured under these conditions. Do not extrapolate to provider bursts, differently provisioned disks, multiple consumers or externally approved service levels.
