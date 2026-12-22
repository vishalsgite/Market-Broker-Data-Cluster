# Cold opening and readiness

The unchanged R3 pilot recorded 1,985 of 2,500 over the proposed 250 ms threshold and SQL p99 of 2,493.207 ms. Its cumulative native request timer was 2,208,964 microseconds versus 272,488 in the next equal-size window. The R4 pilot measured 341,266 microseconds in native requests and 236.081 ms cold p99. The pilots were exploratory and overlapped other checks. See [matched startup samples](startup.csv) and all warm-labelled rows in [the trials](12-END-TO-END-CAPACITY.csv) for the primary comparison.

Rust Route used lazy producer creation on the first actual publish. The handshake now starts a bounded metadata connector for a configured destination. A process-wide flag limits concurrent speculative initialization. The first publish uses the resulting producer, or reports retryable failure if creation failed. Startup never sends a dummy tick. The same required acknowledgements, topic check, timeout and response verification still apply. An unavailable broker can still delay first publish. This is not a broker health promise.

### R3 and R4 comparison

Fresh JVM per series, 500/s for 5 s after the same fixture setup and assigned consumer. The original four openings had 7,834 of 10,000 over 250 ms. R4 measured 255 of 10,000. P99 values were 291.006, 303.516, 249.034 and 266.696 ms. Three exceeded the proposed objective. The separate pressure opening had 2,396 of 2,500 over and 1,058.245 ms p99. All opening records count in their own rows.

The four primary setups took 3,602?3,988 ms through Kafka setup, 11,560?12,625 ms for disposable PostgreSQL and schema, 363?513 ms for wiring and disk, 682?754 ms to sidecar health, 19?45 ms for mapping and 1,042?1,392 ms through listener assignment. The measured opening interval starts after assignment. Fixture startup includes mock gateway ownership and disposable schema creation. It does not measure deployment boot to first market observation. Class loading, JIT, pool initialization, SQL plans, WAL and scheduler stalls were not isolated causally. Redis is outside the native shadow SQL path.

### Observable conditions

| Signal | Interpretation |
|---|---|
| Process and configuration | Live JVM, validated NativeSettings and separate shadow topic are prerequisites |
| Source | LiveGatewayOwnership, current listener generation and existing deployment fences |
| Roster and sidecar | Manager requires handshake and mapping sync. Stale authority can still withhold individual files |
| Writer | Thread running, accepting, queue below capacity, file writer usable. A force can stall with outstanding submissions |
| Work | Monitor unconfirmed, pending, oldest local file age, withheld files, rejected submissions and quarantine separately |
| Broker | Last reconciliation age and recent flag are historical. Only an actual confirmed outcome proves publication |
| Consumer | nativeConsumerHealth requires running container and nonempty assignment |
| SQL | Observe native.shadow.sql failures, transaction completion, evidence and committed offset convergence |
| Coverage | A surviving marker or refused acquisition requires investigation independently of backlog |
| Economic eligibility | Existing known-at, quality and role gates still apply. Shadow has no live economic authority |

NativeRelay health is a conservative local settlement indicator. Even healthy in-flight work can temporarily produce DOWN. Never use this detail as a restart loop or sole source of readiness. On prolonged unsettled state inspect progress, queue, oldest age, sidecar availability, broker offsets and SQL before taking action. A stalled replay clears after actual progress. A refusal or prior owner gap requires audited offline reconciliation. Health reads volatile observations without waiting behind a disk force. These are observations across threads, not an atomic financial checkpoint.

Verified fresh startup, repeated socket sessions, pending recovery, delayed mapping, broker and SQL failure fixtures exercise different boundaries. Dedicated slow-sidecar injection, process restart at peak concentration and a full live market-opening readiness guarantee remain open.
