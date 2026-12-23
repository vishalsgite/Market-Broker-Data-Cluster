# R5A-R1 execution verdict

**FAILED** for mandatory repeatability. **VERIFIED** for the 1,450 recorded regression occurrences on the frozen source. **BLOCKED** for production. One 900 s process failed the zero-refusal requirement. No timing result compensates for that failure.

[Implementation 59c7fbc](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/59c7fbcac6230d489c751f710352c28f8e7c4f93) follows [R5A](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/81d5c3bd55ba245c380972619bfd994a37e44584). The 1,124 build inputs hash to `0527ca86a6007a9b49676f803535ceb81b9b0bc2a6377908bb961807ea79a980`. The [baseline and power recovery](02-BASELINE-RECONCILIATION.md) describe the interruption between processes. [Changes](09-IMPLEMENTATION-CHANGES.md) include prepared codecs, direct framed serialization, a bounded verified segment read and optional timing diagnostics. The spool format and ownership checks are unchanged.

## What happened to the offered observations

[Mandatory inventory](mandatory.csv) contains 42 measured attempts including one independent replacement for missing timing evidence. Across 41 fully exported trials, 4,093,300 offers reconciled through socket receipt, admission, broker receipt, retirement, SQL, 4,349,345 typed components and offsets. No refusal, unexplained duplicate, ordering error, unreported gap, quarantine or residual pending work was seen in those trials. There were 1,299 observations first seen after the offer window and 17,138 scheduled-to-observed SQL deadline misses in 42 clusters. These counts overlap.

The other 927,000 offers belong to [syncLong1-2](failed-drain.csv). Only 926,764 reached verified retirement and completed the consumer. The shortfall of 236 is attributable to bounded admission refusals. A 732.597 ms post-force writer close blocked progress. The Rust discontinuity agrees with 32 held and 512 queued frames. The physical-count assertion stopped final export. Exact SQL latency, final typed audit and independent offset readback are unavailable. [Report 07](07-REPLAY-STALL-ANALYSIS.md) gives the inference and its limits. The complete offer denominator including that failed attempt is 5,020,300.

| Workload | Scheduled to observed SQL p99 ms, in run order | Decision |
|---|---|---|
| Fresh historical settings | 253.495 / 243.515 / 272.014 / 237.780 / 292.801 | FAILED |
| Fresh durable | 277.506 / 316.345 / 235.561 / 232.771 / 249.312 | FAILED |
| Warm 240/s | 66.849 / 68.930 / 63.848 | VERIFIED |
| Warm 500/s | 69.338 / 78.838 / 68.229 | VERIFIED |
| Warm 1,000/s | 71.319 / 506.090 / 72.408 | FAILED |
| Warm 1,030/s | 67.552 / 78.033 / 77.733 | VERIFIED |
| Hot | 69.309 / 1193.940 / 175.141 | FAILED |
| Burst | 67.791 / 84.693 / 73.641 | VERIFIED |
| Four sockets | 67.622 / 66.391 / 66.579 | VERIFIED |
| Dominant | 75.435 / 67.086 / 67.173 | VERIFIED |
| Shifting | 77.220 / 64.755 / 75.268 | VERIFIED |
| Reconnect | 70.861 | VERIFIED |
| Historical settings, 900 s | 65.208 | VERIFIED |
| Durable, 900 s | unavailable / 85.254 / 71.558 | FAILED |

Decisions use individual measured rows and the [frozen protocol](method.md), including the 250 ms qualification threshold and mean backlog growth at most 64. run2-4 also failed growth at +103.8. The threshold is an engineering target. [Preferred targets](preferred.csv) remain distinct. None of the ten fresh processes achieved 100 ms. Of the exported durable runs only the last met every preferred sustained objective. Neither the owner's historical 300 ticks/s observation nor the 700 ticks/s planning estimate is an established provider limit.

## Review map

* [Counterexamples](03-REVIEWER-COUNTEREXAMPLES.md), [path](04-CRITICAL-PATH-ANALYSIS.md), [first use](05-COLD-OPENING-ATTRIBUTION.md), [prefix results](06-FIRST-USE-TRANSACTION-RESULTS.csv) and [storage choices](08-STORAGE-ALTERNATIVES.md) separate local improvements from end-to-end repeatability.
* [Host comparison](12-CONTROLLED-HOST-COMPARISON.md), [coordination](10-OWNERSHIP-OVERHEAD.csv), [cache](11-REDIS-COORDINATION-RESULTS.csv), [opening](13-COLD-OPENING-REPEATABILITY.csv), [sustained](14-SUSTAINED-CAPACITY.csv), [durable](15-DURABLE-CAPACITY.csv), [scopes](16-PER-INSTRUMENT-LATENCY.csv), [clusters](17-CORRELATED-INCIDENTS.csv), [individual misses](misses.csv), [resource data](18-RESOURCE-CONSUMPTION.csv) and [restart](19-RECONNECT-AND-RESTART.csv) cover independent workloads. Tables 13 to 18 contain exported observations. Read together with [failed attempts](failed-attempts.csv).
* [Tests](20-COMPLETE-TEST-INVENTORY.csv), [traceability](21-REQUIREMENT-TRACEABILITY.csv), [gaps](22-REMAINING-GAPS.md), [change inventory](23-CHANGED-FILE-INVENTORY.csv), [reproduction](24-REPRODUCTION-INSTRUCTIONS.md) and [readiness](25-R5A-R2-READINESS.md) define the review boundary. Integrity and qualification are separate executable checks.
