# DHAN-02C-R4.2 standalone execution report

**Engineering qualification FAILED. Production activation BLOCKED.** Implementation efaeade74713847ecb73098f24ad54ca335f3c3f follows the verified 74ba9dc86e7b57fd18980b27fe5c06bfc7a15f12 baseline. The separate evidence commit containing this report is the review checkpoint. R4.1 source, tests and historical files are preserved. See [baseline](02-R4.1-BASELINE-RECONCILIATION.md), [source changes](22-CHANGED-FILE-INVENTORY.csv) and [tests](19-COMPLETE-TEST-INVENTORY.csv).

## Scope and results

All 2,805,800 mandatory synthetic observations across 31 trials were offered, received, submitted, durably admitted, verified, retired and independently observed in SQL. Final offsets reconcile. The journal contained 2,981,260 typed components. No final pending work, quarantine, coverage warning, duplicate SQL identity, raw substitution, order violation or refusal was observed. There were 1,063,454 individual deadline misses and 15,044 observations at or beyond their offer window. These are different metrics. Single-owner loopback with one partition and one broker cannot demonstrate provider coverage or operational capacity.

The historical burst's first second contained 1,088 scheduled obligations. The old sample implied 96 outstanding instead of 38. The corrected driver uses timestamps strictly before each cutoff. Ten-second intervals compare disjoint five-second halves. A one-sample trace is insufficient. Growth above 64 records fails independently of p99 above 250 ms. This is a proposed engineering objective only. [Measurement](05-BACKLOG-MEASUREMENT-CORRECTION.md) and [fixed protocol](method.md) define the comparison.

R4.1 recorded opening p99 of 320.137 ms. Three independent reruns on unchanged sources measured 572.638, 256.710 and 350.555 ms. [Preparation](09-PRODUCTION-IMPLEMENTATION-CHANGES.md) moved codec resolution and a read-only transaction before acquisition. All eight comparable fresh single-socket opening trials still failed. [Attribution](08-FIRST-USE-LATENCY-ANALYSIS.md) separates the consumer and observer clocks. No attribution to power state or an infrastructure ceiling is proven.

## Measured series

Times in milliseconds, growth in observations. Every mandatory row retains its own result. The sync prefix requires all three database durability settings on. Process arguments are in commands.csv. Series numbers count each preceding warmup in the same JVM. [Full distributions including warmups](capacity.csv) retain exact nanoseconds. The last column covers timing and growth only.

| Series | Scheduled | Typed | First | p99 | p99.9 | Max | Misses | After window | Growth | Gate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| open1-1 | 10300 | 10946 | 337.1159 | 394.4235 | 398.0936 | 398.0936 | 960 | 28 | -84.0 | FAILED |
| open2-1 | 10300 | 10946 | 273.1280 | 315.9305 | 319.6458 | 319.6458 | 640 | 28 | -52.0 | FAILED |
| open3-1 | 10300 | 10946 | 303.8201 | 365.2882 | 367.6715 | 367.6715 | 1088 | 28 | -77.6 | FAILED |
| open4-1 | 10300 | 10946 | 262.7771 | 301.3236 | 314.9477 | 314.9477 | 512 | 28 | -26.4 | FAILED |
| open5-1 | 10300 | 10946 | 262.2444 | 305.2818 | 316.7920 | 316.7920 | 448 | 28 | -26.4 | FAILED |
| syncOpen1-1 | 10300 | 10946 | 276.0427 | 308.5190 | 316.9782 | 316.9782 | 448 | 124 | -32.8 | FAILED |
| syncOpen2-1 | 10300 | 10946 | 371.8176 | 501.5668 | 505.9578 | 505.9578 | 1344 | 28 | -116.0 | FAILED |
| syncOpen3-1 | 10300 | 10946 | 277.8186 | 320.6101 | 329.4609 | 329.4609 | 448 | 28 | -39.2 | FAILED |
| run1-2 | 14400 | 15298 | 72.9490 | 76.4156 | 135.2233 | 160.3689 | 0 | 16 | 1.8 | PASS |
| run1-3 | 30000 | 31874 | 63.4017 | 76.7600 | 89.8762 | 106.1938 | 0 | 20 | -3.2 | PASS |
| run1-4 | 60000 | 63751 | 77.3083 | 80.2339 | 108.6055 | 127.9389 | 0 | 53 | -0.1 | PASS |
| run1-5 | 61800 | 65664 | 66.5127 | 81.1454 | 107.7433 | 125.0088 | 0 | 50 | -4.1 | PASS |
| run2-2 | 14400 | 15298 | 68.2661 | 72.2678 | 86.7443 | 102.2492 | 0 | 7 | -1.5 | PASS |
| run2-3 | 30000 | 31874 | 56.0482 | 76.5728 | 90.9035 | 112.5728 | 0 | 26 | 2.0 | PASS |
| run2-4 | 60000 | 63751 | 65.1683 | 83.3585 | 186.3138 | 223.3328 | 0 | 65 | 8.0 | PASS |
| run2-5 | 61800 | 65664 | 67.9295 | 75.5435 | 89.8418 | 107.3175 | 0 | 55 | -0.1 | PASS |
| run3-2 | 14400 | 15298 | 82.0381 | 75.1070 | 89.4057 | 97.1373 | 0 | 12 | -1.1 | PASS |
| run3-3 | 30000 | 31874 | 81.1656 | 76.9010 | 89.7327 | 104.1111 | 0 | 22 | -3.6 | PASS |
| run3-4 | 60000 | 63751 | 79.6948 | 244.2752 | 520.5400 | 572.5400 | 572 | 48 | 28.3 | PASS |
| run3-5 | 61800 | 65664 | 73.9151 | 75.5289 | 83.8007 | 93.8119 | 0 | 61 | -5.8 | PASS |
| long-2 | 927000 | 984937 | 113.2105 | 2078.0177 | 2236.1992 | 2285.1670 | 383909 | 125 | -512.9 | FAILED |
| syncLong-2 | 927000 | 984937 | 174.9901 | 5700.0126 | 6198.2583 | 6279.0980 | 493662 | 6433 | 4939.0 | FAILED |
| syncStress-2 | 61800 | 65662 | 149.8962 | 2835.9801 | 2874.0512 | 2904.0034 | 55623 | 851 | -314.2 | FAILED |
| syncStress-3 | 61800 | 65664 | 108.5078 | 219.4785 | 263.2177 | 263.2177 | 128 | 40 | -2.4 | PASS |
| stress-2 | 61800 | 65662 | 164.9660 | 1788.7783 | 1840.0654 | 1854.3658 | 53157 | 873 | 510.0 | FAILED |
| stress-3 | 61800 | 65664 | 106.9013 | 226.5699 | 265.1083 | 284.6316 | 230 | 40 | 25.7 | PASS |
| stress-4 | 61800 | 65664 | 147.0319 | 1364.6456 | 1392.0810 | 1414.5273 | 24945 | 1366 | 528.9 | FAILED |
| stress-5 | 20600 | 21918 | 160.6800 | 795.4874 | 813.6579 | 819.1509 | 10480 | 746 | 359.4 | FAILED |
| stress-6 | 20600 | 21918 | 128.5957 | 1205.4252 | 1248.6932 | 1261.6978 | 14260 | 1002 | 597.6 | FAILED |
| startHot-1 | 10300 | 10959 | 619.9717 | 1820.2544 | 1842.3452 | 1848.4097 | 10300 | 1857 | 580.4 | FAILED |
| startFour-1 | 10300 | 10946 | 587.4983 | 963.1618 | 969.2186 | 969.2186 | 10300 | 956 | 101.6 | FAILED |

See [durable trials](13-DURABLE-CAPACITY-RESULTS.csv), [effective settings](12-DATABASE-DURABILITY-SETTINGS.csv), [resources](18-RESOURCE-CONSUMPTION.csv), [incident coordinates](11-SUSTAINED-LATENCY-INCIDENTS.csv), [scopes](15-PER-INSTRUMENT-RESULTS.csv) and misses-* for each late obligation. Temporary PostgreSQL and embedded Kafka do not establish hardware or replicated durability.

## Correctness and disposition

The build fingerprint b4a51bd1636fe8179f0a3b7df54223c2c4748ee5f2ea4877d226556fad256bb6 covers 1,116 inputs. Both main gates ran. The clean run recorded 1,210 Java tests, 103 gated Flink tests and 120 Rust tests. All 1,421 old occurrences were retained, with 12 additions and zero failed, errored, skipped or empty executed classes. Workspace rustfmt still exits 1 with unchanged historical differences. Clippy exits 0. No Rust implementation changed. Debug and release binaries, real IPC, Spring, isolated PostgreSQL and TimescaleDB, Redis restart, Kafka recovery, both JDBC rewrite settings, 127 Kite vectors, 121 mutations, 207 prefixes, seven Dhan forms, 154 mutations, 16,973 negative semantic checks, six QFAE shapes and interruption tests are covered by the inventories, observed.txt and interruptions.txt.

The [fault matrix](16-RECONNECT-AND-RESTART-MATRIX.csv) includes partial and unverified cases. The [health contract](17-HEALTH-AND-READINESS-CONTRACT.md) keeps freshness unknown and shadow eligibility isolated. [Traceability](20-REQUIREMENT-TRACEABILITY.csv) retains KI-76 and KI-77 and every earlier requirement. Reproduce using [report 23](23-REPRODUCTION-INSTRUCTIONS.md). Integrity checks the record offline. Qualification must return nonzero. The [remaining gaps](21-REMAINING-GAPS.md) permit only isolated [ownership investigation](24-R5A-READINESS-ASSESSMENT.md). No live activation or independent reviewer acceptance is claimed.
