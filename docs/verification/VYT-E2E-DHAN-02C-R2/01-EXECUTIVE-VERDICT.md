# VYT-E2E-DHAN-02C-R2 | Partially verified

[Implementation](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/b47d664e8c905f3c74f187b203e0d273e5871a47) on the [verified R1 checkpoint](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/41bb441f45aba7b41259bc1c1fc4abf58f7c31a2). Submitted for independent consolidated review. Production activation remains disabled. KI-77 failed.

The bounded writer waits for forced storage, replay validates every acknowledged packet and SQL atomically reconciles each poll. The [crash controls](11-CRASH-RECOVERY-MATRIX.csv) and [A through T comparison](fault-crosswalk.csv) bound the recovery claim. Three real group deliveries survived an incomplete reply, producing six physical Kafka records but only three typed records. The independent locked-database test held the offset at zero until the database could commit.

## Release results for the 48-instrument planning fixture

Three independently paced 60-second trials per row, one partition and isolated fixtures. The [detailed outcomes](14-END-TO-END-CAPACITY.csv) separate scheduled arrivals, admissions, acknowledgements, visible SQL and completed offsets. Counts are summed across trials.

|Scheduled per second|Offered|Refused|Durable, acknowledged and typed|SQL visible within window|After window|
|---:|---:|---:|---:|---:|---:|
|240|43,200|0|43,200|43,170|30|
|500|90,000|0|90,000|89,972|28|
|1,000|180,000|28,806|151,194|116,759|34,435|
|1,030|185,400|24,542|160,858|151,694|9,164|

All 445,252 admitted observations reconciled after drain. The 53,348 explicit refusals are missing coverage. The highest tested rate with all offers admitted across the three trials was 500/s. Even this rate has end-window completions and is not a live capacity commitment. The 1,030/s R1 comparison admitted 27,713 across three trials. R2 improved that result substantially but failed repeatability. See [profiling and limits](05-ROOT-CAUSE-PROFILING.md) and [remaining work](20-REMAINING-GAPS.md).

## Verification

The final build retained all 1,342 R1 test identities including occurrence counts. See [full test results](17-R1-NON-REGRESSION.md) and [machine-readable inventory](18-COMPLETE-TEST-INVENTORY.csv). The executable verifier checks normalized hashes, ancestry, source inventory, fixture outcomes and performance arithmetic. The [reproduction guide](21-REPRODUCTION-AND-ROLLBACK.md) separates recorded verification from fresh runtime tests.
