# Sustained correctness

## Initial run before additive ordinary status and outbox age reporting

**PASS after drain for tested Dhan observations. In-window target unproven.** The synthetic workload drove two real JDK loopback connections through DhanWebSocketFrameListener and DhanGateway. The hot case sent on one. DhanRig supplied the synthetic roster, assigned sockets and a static grant. Each of 5,550 frames was checked by connection count and every one of 329,950 scheduled observations was transmitted, received, decoded, accepted, forced through DhanCustody, journalled in PostgreSQL and confirmed in a read_committed Kafka consumer by delivery. No missing, extra, mismatched, duplicate, pending or quarantined rows after drain. These source observations have zero authorized analytical candle contributions. This component run makes no broker or deployed service capacity claim.

| mode | target/s | s | frames | planned | sent at cut | consumer at cut | observed/s at cut | after drain | drain ms | peak pending | JVM CPU s | sampled heap MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| broad | 240 | 60 | 600 | 14400 | 14400 | 14376 | 239.6 | 14400 | 131 | 240 | 62.14 | 94 |
| broad | 300 | 60 | 600 | 18000 | 18000 | 17940 | 299.0 | 18000 | 126 | 180 | 47.5 | 103 |
| broad | 500 | 60 | 600 | 30000 | 30000 | 29950 | 499.2 | 30000 | 270 | 200 | 62.11 | 116 |
| broad | 700 | 60 | 600 | 42000 | 42000 | 41860 | 697.7 | 42000 | 362 | 350 | 75.34 | 134 |
| broad | 1000 | 60 | 600 | 60000 | 60000 | 56400 | 940.0 | 60000 | 7790 | 3900 | 81.38 | 166 |
| broad | 1030 | 60 | 600 | 61800 | 61800 | 54075 | 901.2 | 61800 | 9383 | 7931 | 83.5 | 190 |
| hot | 1000 | 60 | 600 | 60000 | 31800 | 26800 | 446.7 | 60000 | 72447 | 6100 | 86.41 | 204 |
| soak | 300 | 120 | 1200 | 36000 | 36000 | 35940 | 299.5 | 36000 | 213 | 360 | 74.62 | 204 |
| burst | 500 | 15 | 150 | 7750 | 7750 | 7650 | 510.0 | 7750 | 269 | 1550 | 14.03 | 203 |

Cut is the scheduled end of each window. 44,959 observations reached the consumer after the cut, including 28,200 whose socket write completed after the cut. Peak pending counts work from the start of a frame send through consumer polling. It excludes scheduled work waiting for an earlier send. SQL and acknowledgement timestamps were checked after drain. The burst adds 250 observations at opening and pauses publication for 2.5 s. The soak issues a PostgreSQL CHECKPOINT halfway through the run. Each new window restarts source frame numbering at one. The hot-symbol run exercised one future with a higher FULL fraction. No per-symbol in-window fairness claim.

Each planned identity includes a connection UUID, frame, packet ordinal and component. Expectations were built before send. Original bytes, price and product were checked against SQL and Kafka, and the SQL journal was joined by delivery and JSON evidence. Checks included known-at, the roster's canonical key, independently planned security IDs, zero OI, volume, LTQ, ATP, and five ranks of both quantities when present. Canonical UUIDs were read from the installed roster. Independent contract mapping is exercised separately. No consumer assertion implies live trade coverage or provider maximums.

## Observation delay

Times are microseconds from sender monotonic clock just before frame write to consumer poll return, including loopback blocking, storage and publication. Nearest-rank percentiles. One sample per planned observation, no exclusions or discarded warmup, zero missing samples. Windows ran in order in one test JVM. Intel i7-1355U, 10 cores, 12 logical processors, 15.7 GiB host RAM, Samsung Mode observed at reporting, concurrent build activity. Power over time was not sampled.

| mode | target/s | samples | p50 | p95 | p99 | p99.9 | max | over 250 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| broad | 240 | 14400 | 136790 | 202746 | 593625 | 1069565 | 1084227 | 360 |
| broad | 300 | 18000 | 147697 | 213870 | 409891 | 513072 | 517314 | 407 |
| broad | 500 | 30000 | 221079 | 314720 | 350132 | 396909 | 405544 | 8642 |
| broad | 700 | 42000 | 251907 | 351069 | 420778 | 491311 | 508057 | 21454 |
| broad | 1000 | 60000 | 1043938 | 6610140 | 7405293 | 7748587 | 7753530 | 56501 |
| broad | 1030 | 61800 | 4729197 | 8301343 | 9035108 | 9465602 | 9467990 | 61800 |
| hot | 1000 | 60000 | 10964983 | 12924492 | 13739897 | 14308629 | 14316609 | 60000 |
| soak | 300 | 36000 | 177947 | 281950 | 731728 | 1044400 | 1093045 | 3480 |
| burst | 500 | 7750 | 276400 | 2471130 | 2666808 | 2684805 | 2686980 | 4774 |

## Separate checks

DhanProductTest.concurrentLiveChainAndFixedHistoryKeepSeparateResults ran 1,200 packets on 50 frames over five seconds. All 1,200 were sent within the window and matched at the first post-cut SQL read. A concurrent chain response produced a CE leg with price 12.5 and zero OI. A fixed historical HTTP response produced one dated equity candle with close 100.25 and volume 75. Mapping resolution was supplied for that dated historical fixture. No extra live observation came from either REST product. This case ends at SQL for live data and at the chart client for the fixed candle.

QuotePairedLoadIT used a real isolated Redis server and a PostgreSQL owner, stopped only its fixture Lettuce client, then restarted that client. Each period updated and read the same 24 keys. Elapsed timings below include authority checks. Unavailable writes and reads fail closed, so these different work paths cannot establish a Redis overhead per tick.

| Redis connectivity | written attempts | exact fresh reads | writer batch ms | bound reads ms |
|---|---:|---:|---:|---:|
| online | 24 | 24 | 4970.498 | 2395.802 |
| unavailable | 24 | 0 | 4609.997 | 2231.367 |
| restored | 24 | 24 | 4587.795 | 2556.616 |

The first Redis probe expected every failed update to invalidate all prior data. QuoteOrder.material distinguishes price-only updates. After the client restarted the price-only test explicitly verified the exact earlier confirmed receipt and UNCERTAIN state before replacement. A separate mapped FULL failure withheld the prior quote even after reconnection until a complete eligible successor. Both corrected fixture tests passed.

## Reproduction

Run from MBDC with Java 21, disposable Docker and cached dependencies. Supply isolated test configuration only.

    mvn -o "-DargLine=-Xmx680m -Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" "-Dtest=DhanLoopbackIT,QuotePairedLoadIT,DhanProductTest#concurrentLiveChainAndFixedHistoryKeepSeparateResults" test

The two IT classes are explicit runs outside the ordinary test count. Preflight load attempts without the normal gateway registration scheduler lost ownership at its deadline. DhanRig now invokes the production registration check periodically. No ownership timeout was changed. Each completed E10LOAD line follows the barrier checks for its individual window. Earlier failed fixture attempts and focused method retries are excluded from the nine windows above.

## Confirmation after ordinary status and outbox age diagnostics

Run with `-Dqualification.seconds=30` to fit the isolated host alongside final suite setup. This separate execution uses the same verified input builder. No counts are combined with the preceding run.

**PASS after drain for tested Dhan observations. In-window target unproven.** The synthetic workload drove two real JDK loopback connections through DhanWebSocketFrameListener and DhanGateway. The hot case sent on one. DhanRig supplied the synthetic roster, assigned sockets and a static grant. Each of 2,850 frames was checked by connection count and every one of 168,850 scheduled observations was transmitted, received, decoded, accepted, forced through DhanCustody, journalled in PostgreSQL and confirmed in a read_committed Kafka consumer by delivery. No missing, extra, mismatched, duplicate, pending or quarantined rows after drain. These source observations have zero authorized analytical candle contributions. This component run makes no broker or deployed service capacity claim.

| mode | target/s | s | frames | planned | sent at cut | consumer at cut | observed/s at cut | after drain | drain ms | peak pending | JVM CPU s | sampled heap MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| broad | 240 | 30 | 300 | 7200 | 7200 | 7176 | 239.2 | 7200 | 167 | 480 | 44.16 | 87 |
| broad | 300 | 30 | 300 | 9000 | 9000 | 8970 | 299.0 | 9000 | 218 | 90 | 26.73 | 92 |
| broad | 500 | 30 | 300 | 15000 | 15000 | 14950 | 498.3 | 15000 | 189 | 200 | 32.3 | 102 |
| broad | 700 | 30 | 300 | 21000 | 21000 | 20860 | 695.3 | 21000 | 195 | 280 | 36.23 | 106 |
| broad | 1000 | 30 | 300 | 30000 | 30000 | 28200 | 940.0 | 30000 | 1920 | 1900 | 51.47 | 125 |
| broad | 1030 | 30 | 300 | 30900 | 30900 | 27810 | 927.0 | 30900 | 3480 | 3109 | 49.8 | 132 |
| hot | 1000 | 30 | 300 | 30000 | 15600 | 10900 | 363.3 | 30000 | 47266 | 6100 | 59.72 | 134 |
| soak | 300 | 60 | 600 | 18000 | 18000 | 17971 | 299.5 | 18000 | 119 | 90 | 29.69 | 133 |
| burst | 500 | 15 | 150 | 7750 | 7750 | 7650 | 510.0 | 7750 | 127 | 1550 | 12.08 | 133 |

Cut is the scheduled end of each window. 24,363 observations reached the consumer after the cut, including 14,400 whose socket write completed after the cut. Peak pending counts work from the start of a frame send through consumer polling. It excludes scheduled work waiting for an earlier send. SQL and acknowledgement timestamps were checked after drain. The burst adds 250 observations at opening and pauses publication for 2.5 s. The soak issues a PostgreSQL CHECKPOINT halfway through the run. Each new window restarts source frame numbering at one. The hot-symbol run exercised one future with a higher FULL fraction. No per-symbol in-window fairness claim.

Each planned identity includes a connection UUID, frame, packet ordinal and component. Expectations were built before send. Original bytes, price and product were checked against SQL and Kafka, and the SQL journal was joined by delivery and JSON evidence. Checks included known-at, the roster's canonical key, independently planned security IDs, zero OI, volume, LTQ, ATP, and five ranks of both quantities when present. Canonical UUIDs were read from the installed roster. Independent contract mapping is exercised separately. No consumer assertion implies live trade coverage or provider maximums.

### Confirmation delay

Times are microseconds from sender monotonic clock just before frame write to consumer poll return, including loopback blocking, storage and publication. Nearest-rank percentiles. One sample per planned observation, no exclusions or discarded warmup, zero missing samples. Windows ran in order in one test JVM. Intel i7-1355U, 10 cores, 12 logical processors, 15.7 GiB host RAM, Samsung Mode observed at reporting, concurrent build activity. Power over time was not sampled.

| mode | target/s | samples | p50 | p95 | p99 | p99.9 | max | over 250 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| broad | 240 | 7200 | 151812 | 1167053 | 1845235 | 2104671 | 2117210 | 788 |
| broad | 300 | 9000 | 147030 | 206371 | 221898 | 240442 | 240442 | 0 |
| broad | 500 | 15000 | 193447 | 259485 | 289853 | 330445 | 341325 | 1133 |
| broad | 700 | 21000 | 221898 | 293131 | 316093 | 331777 | 335397 | 5725 |
| broad | 1000 | 30000 | 667187 | 1805384 | 1992513 | 2048926 | 2050917 | 29042 |
| broad | 1030 | 30900 | 1135677 | 3377443 | 3549089 | 3631400 | 3633990 | 30280 |
| hot | 1000 | 30000 | 12123301 | 14816801 | 15276322 | 15555467 | 15558064 | 30000 |
| soak | 300 | 18000 | 130295 | 194681 | 205402 | 259821 | 262734 | 30 |
| burst | 500 | 7750 | 211592 | 2401750 | 2584934 | 2600018 | 2600018 | 2232 |

## Managed handovers

The initial RateBridge run used separate three-second windows on each side of four managed-session transitions. The synthetic sender offered 300, 700, 1000 and 500/s, the last pair with one 250-observation burst. Two windows per rate yielded 1800, 4200, 6000 and 3250 scheduled and accepted observations. The SQL cut samples were 900/900, 1680/1120, 2800/1200 and 1700/1500. Each set finished after drain. Publication was deliberately held, with 900, 2100, 3000 and 1750 pending across the boundary. Additional measured drain times were 1018, 1443, 1908 and 948 ms. The committed reader reconciled all 15250 authorized delivery IDs and the four separate retired callback attempts created no new output. This test isolates rotation correctness.
