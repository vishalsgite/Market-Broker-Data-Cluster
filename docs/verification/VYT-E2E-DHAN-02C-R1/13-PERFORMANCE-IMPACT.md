# Serial gate remains failed

Reused CustodyRate under Windows, Java 21 and a debug sidecar on loopback Kafka with no concurrent Maven or Rust build. Each rate scheduled one second of OI with a 25-record warmup. The caller waits for disk and a verified broker response before retiring the original. Scheduled latency includes queueing at this serial caller. See [paired results](serial.csv). No SQL or external traffic was in this timing boundary.

At 1,000 offered the same host baseline reached 212 within schedule and 788 late with 4,668 ms total. R1 reached 146 on time and 854 late in 6,217 ms. Scheduled p99 increased from 3,635,230 to 5,177,957 microseconds. Caller allocation increased from 23,995 to 34,937 bytes. File size increased from 471 to 550 bytes. R1 replayed 250 pending files in 427 ms. All measured runs drained. Preserve the [older benchmark](../VYT-E2E-DHAN-02C/timing.csv) separately.

ReceiptCost measures validation only after warmup. See observed.txt for thread CPU and allocated bytes per call. It ran during regression, so scheduler conditions are uncontrolled. It excludes Kafka transport and mapping lookup. No causal estimate of SQL, peak memory or release-build sustainable capacity follows. See report 18 for the next experiment.
