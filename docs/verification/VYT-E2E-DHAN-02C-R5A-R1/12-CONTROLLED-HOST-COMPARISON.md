# Matched controls and operating conditions

Windows 11 Home, NTFS, i7-1355U, 12 logical processors, Java 21.0.9, Maven 3.9.12 and Rust/Cargo 1.100.0. See [host](host.csv), [power](power.csv), [process samples](process.csv), [database](database.csv), [WAL samples](checkpoints.csv) and report 18. Clock speed is a snapshot, commonly 1,366 MHz. The thermal sensor was unavailable. No plan change was made. No unrelated application was stopped. Background activity and filesystem cache state are uncontrolled. Emptied test roots and isolated brokers provide separate starting data. The host is shared, including Docker and other ongoing system activity.

R4.2 and R5A initially differed by seconds under different power conditions. On AC with the same 48-scope durable 60-second workload after 2,500 warmup packets, unchanged R4.2 reached p99 77.889722 ms and R5A 75.507865 ms. Each had 61,800 offers and zero misses. These runs bound the short comparison only. Neither duration nor host state reproduces the old R4.2 15-minute slowdown.

| Run | Offers | SQL p99 ms | Misses | Mean growth | Interpretation |
|---|---:|---:|---:|---:|---|
| Published R4.2 durable | 927000 | 5700.012581 | 493662 | +4939 | Began on battery |
| Published R5A durable | 927000 | 70.809747 | 0 | -5.3 | AC |
| Matched R5A syncBefore-2 | 927000 | 68.904073 | 187 | -13.0 | AC. One cluster around 75.28 s, max 356.693020 ms |
| R1 syncLong1-2 | 927000 | unavailable | unavailable | unavailable | AC. 236 refusals, assertion failed |
| R1 historical mode long-2 | 927000 | 65.208098 | 0 | -15.7 | AC. Embedded fsync and synchronous commit off |
| R1 syncLong2-2 | 927000 | 85.253599 | 1242 | -6.7 | AC. Four clusters |
| R1 syncLong1Retry-2 | 927000 | 71.557965 | 0 | +3.0 | AC. Distinct replacement process |

Real PostgreSQL 14.10, ten maximum pooled connections, 30 s acquisition timeout, read committed, five-minute checkpoint timeout, 128 MB shared buffers, 1 GB max WAL, replica WAL level. All sync trials checked effective fsync, synchronous_commit and full_page_writes on. One isolated KRaft broker with one partition and replication factor one. The Rust publisher awaits acknowledgements. Java reads committed records, disables auto commit and synchronously commits successful polls after SQL. No hardware power-failure or replica durability claim.

## Overhead and resources

The four supplementary 30-second rows used on / off / off / on tracing at 1,030/s after independent warmups. P99 was 74.528 / 74.462 / 80.175 / 69.796 ms, all without misses. The JDBC wrapper was present for both modes. Capturing events, acquisition of process counters, class loading and JIT effects are included. The overlapping ranges do not justify a numerical correction. R5A used the original instrumentation, not the new wrapper. No latency subtraction or power normalization is applied.

In the two completely exported R1 durability runs the JVM used 469.734 and 445.469 CPU seconds, with GC totals of 1.417 and 1.178 s. Maximum sampled Java working sets were about 790 and 905 MiB. The sidecar sampled near 9 MiB. Each generated about 3.93 GB WAL. Final relation sizes included warmup traffic, approximately 1.39 GB native and 2.42 GB typed. The independent observer made 127,779 and 142,735 queries. Timings overlap. The process I/O field includes other writes and is not a physical disk bandwidth counter.

The production selection timers were 205.175 s on matched R5A and 231.219 / 211.761 s in the two exported R1 durable runs. Their nested read timers measured 200.063 and 225.005 / 206.467 s. The new JFR handle-open intervals alone total 221.71 / 203.53 s. This identifies an expensive operation on the tested host. It does not establish an end-to-end improvement from the local buffer change. JFR interval counts include cursor-related work and can differ from physical seals. Additional file access, authority transactions, asynchronous queue occupancy and cumulative SQL wall time must not be summed as serial latency.

## Ordinary Java ownership costs

[RouteCost](probes/RouteCost.java) measures real PostgreSQL coordination with isolated work or inert business sinks. Per 100 candidate calls, periodic confirmation, checkBatch, 32-event tick transaction and empty candle sweep each used 100 registration queries. 32-event fallback replay used 200. Candidate route medians were 1.280, 0.631, 0.794, 0.706 and 3.050 ms respectively. [Report 10](10-OWNERSHIP-OVERHEAD.csv) separates checkout, registration and the enclosing route. The periodic confirmation includes custody recording. The native durable runs separately recorded 34,509 / 34,468 seal checks, 34,435 / 34,424 IPC checks and 34,433 / 34,423 batch SQL pins. A nested pin is not a separate transaction.

[CacheCost](probes/CacheCost.java) ran 5 seconds per rate and reader condition with actual isolated Redis and synchronous PostgreSQL. The eight candidate rows total 27,700 scheduled updates with the same number of preflights, queries and command calls. Cold means a separate L1 reader over populated Redis. Warm means the preloaded reader. Final L1 and Redis quote comparisons cover all 48 keys. One out-of-order command was rejected on the 240/s cold row. All 5,150 updates at 1,030/s in each reader arm were accepted. For cold / warm, p99 checkBatch was 4.565 / 11.120 ms, queue 0.812 / 1.615 ms, Redis 12.924 / 12.999 ms and dispatch to return 17.791 / 23.278 ms. The 48 final reads in each arm had p99 0.896 / 0.003 ms. Heap changes include GC and peak outstanding is sampled by the fixture. No sustained live cache throughput claim is made.

Revocation halfway through 48 queued commands allowed the first 24 and rejected the remaining 24. The local cache still held 48. There is a real check-to-external-write interval and a divergence risk. Removing the per-command check or authorizing future dispatches with an old batch check would expand exposure. The external restriction remains. The native workload bypasses this ordinary cache path.
