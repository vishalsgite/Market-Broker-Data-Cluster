# First use and sustained delay

Control used R4.1 with extra telemetry. Screen was an intermediate preparation diagnostic. They had different host conditions. A single instrumented control versus uninstrumented baseline trials is insufficient to isolate instrumentation cost. JVM class loading and compilation, custody serialization and file access overlap first use. A profile recording on before3 sampled Jackson, seal and retirement paths. An exact partition of CPU, storage, safepoint, metadata, preparation and driver overhead is unavailable. No time was subtracted.

## First observations

All values below are milliseconds. Wiring includes schema checks and spool setup after provisioning. The next two columns measure sidecar startup and post-mapping listener assignment including relay construction. The remaining columns use the scheduled workload origin. Durable and verified are first positive samples, which can trail actual completion. Poll denotes batch listener entry. Return follows the database commit. Visibility is an independently timed query result. The control spent about 214 ms in the first listener. The screen spent about 107 ms and its wiring took 549 ms versus 288 ms. These measurements motivated preparation but do not demonstrate repeatable improvement. The first six prefixes appear in report 14. startup.csv includes process, configuration, broker, database provisioning, mapping, retirement and offset samples.

| Run | Wiring | Sidecar | Assigned | Durable | Verified | Poll | Return | Visible |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| control-1 | 288 | 616 | 948 | 162.6494 | 295.3693 | 253.0614 | 467.2278 | 473.3815 |
| screen-1 | 549 | 806 | 850 | 60.7691 | 170.9365 | 150.7674 | 257.3279 | 263.1977 |
| open1-1 | 942 | 984 | 1105 | 82.8976 | 212.7402 | 196.1333 | 328.0721 | 337.1159 |
| open2-1 | 736 | 594 | 1041 | 65.3604 | 182.0565 | 153.7752 | 265.4700 | 273.1280 |
| open3-1 | 861 | 590 | 1400 | 65.1295 | 197.1651 | 173.6519 | 297.9389 | 303.8201 |
| open4-1 | 643 | 582 | 1104 | 67.8482 | 176.3308 | 157.2471 | 255.6679 | 262.7771 |
| open5-1 | 727 | 600 | 1112 | 56.7651 | 171.3627 | 145.4544 | 256.1270 | 262.2444 |
| syncOpen1-1 | 553 | 576 | 976 | 62.5337 | 176.4844 | 158.8128 | 274.2583 | 276.0427 |
| syncOpen2-1 | 578 | 578 | 1044 | 64.9077 | 227.9378 | 183.9671 | 359.3674 | 371.8176 |
| syncOpen3-1 | 577 | 579 | 982 | 54.1374 | 199.2536 | 163.0852 | 276.7191 | 277.8186 |
| startHot-1 | 1432 | 679 | 2185 | 128.5908 | 466.7642 | 420.0728 | 616.8216 | 619.9717 |
| startFour-1 | 1130 | 670 | 1775 | 136.0729 | 390.8515 | 325.3788 | 585.0863 | 587.4983 |

## Where the deadline passed

On one lane, checked Kafka order and exact monotonic receipt matching permit matching each listener offset range to scheduled indices. Each missed observation falls into its earliest late boundary. Before entry includes upstream work and all time waiting for earlier consumer transactions. Late by return includes transaction and listener overhead. Only late on observation means the transaction had already returned within budget. Concurrent observation may also precede listener return. Multi-lane offsets are excluded from this calculation. Peaks are sampled independently and cannot be added.

| Run | Already late at entry | First late by return | Only late on observation | Pending peak | Verified minus returned | Returned minus observed | WAL bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| open1-1 | 704 | 192 | 64 | 256 | 195 | 64 | 42862196 |
| open2-1 | 256 | 384 | 0 | 192 | 256 | 64 | 42348716 |
| open3-1 | 832 | 192 | 64 | 192 | 256 | 64 | 41260100 |
| open4-1 | 64 | 384 | 64 | 192 | 256 | 64 | 42363696 |
| open5-1 | 64 | 320 | 64 | 192 | 256 | 64 | 41537841 |
| syncOpen1-1 | 128 | 256 | 64 | 192 | 229 | 64 | 42097554 |
| syncOpen2-1 | 1152 | 192 | 0 | 256 | 320 | 64 | 41801746 |
| syncOpen3-1 | 256 | 192 | 0 | 192 | 256 | 64 | 42846469 |
| run1-2 | 0 | 0 | 0 | 28 | 14 | 15 | 60811864 |
| run1-3 | 0 | 0 | 0 | 22 | 22 | 22 | 125656497 |
| run1-4 | 0 | 0 | 0 | 63 | 32 | 32 | 250778898 |
| run1-5 | 0 | 0 | 0 | 80 | 48 | 48 | 261679984 |
| run2-2 | 0 | 0 | 0 | 15 | 11 | 10 | 60855240 |
| run2-3 | 0 | 0 | 0 | 25 | 23 | 23 | 125729486 |
| run2-4 | 0 | 0 | 0 | 115 | 80 | 32 | 250624505 |
| run2-5 | 0 | 0 | 0 | 66 | 48 | 32 | 261955219 |
| run3-2 | 0 | 0 | 0 | 11 | 11 | 11 | 61646521 |
| run3-3 | 0 | 0 | 0 | 25 | 25 | 25 | 126057935 |
| run3-4 | 436 | 118 | 18 | 188 | 452 | 64 | 251011168 |
| run3-5 | 0 | 0 | 0 | 62 | 32 | 32 | 261220119 |
| long-2 | 356624 | 24124 | 3161 | 2287 | 96 | 64 | 3933968759 |
| syncLong-2 | 467215 | 23753 | 2694 | 6347 | 132 | 64 | 3935621555 |
| syncStress-2 | 54733 | 775 | 115 | 2887 | 128 | 64 | 260244451 |
| syncStress-3 | 0 | 64 | 64 | 192 | 128 | 64 | 260252941 |
| stress-2 | 52432 | 635 | 90 | 1829 | 64 | 64 | 258934309 |
| stress-3 | 0 | 154 | 76 | 197 | 64 | 64 | 261398702 |
| stress-5 | 9453 | 857 | 170 | 790 | 64 | 64 | 89008718 |
| stress-6 | 13899 | 204 | 157 | 1227 | 64 | 64 | 86810496 |
| startHot-1 | 10300 | 0 | 0 | 1833 | 192 | 64 | 41642437 |

Attribution uses single-second scheduled buckets in attribution.csv. Contiguous late indices in report 11 carry sampled maxima and counter movement within 100 ms around each interval through last visibility. Samples capture query, heap, pool, JIT, class, GC, IPC, queue and selection counters. Checkpoint snapshots are about five seconds apart. See host.csv for start conditions and process.csv for the sampled Java and Rust processes. File force, selection, consumer, IPC and observer totals overlap. Read them separately. The two sustained runs completed after drain. Compare late-at-entry totals and durable pending to see whether SQL observation alone could explain them. Original R4.1 incidents remain unattributed. Trial order, battery discharge, system load and changing database size prevent a causal estimate of the incremental cost of fsync.
