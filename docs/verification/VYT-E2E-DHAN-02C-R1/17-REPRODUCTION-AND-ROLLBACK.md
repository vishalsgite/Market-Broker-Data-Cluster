# Reproduction

Use the [02C Windows toolchain and sandbox procedure](../VYT-E2E-DHAN-02C/20-REPRODUCTION-AND-ROLLBACK.md) at this revision. Run verify.py here instead of the historical verifier. Use a fresh disposable class output and a new data directory. Repeat both gated modules, Rust workspace, compiled lifecycle, ContextProbe, ReductionProbe, CrashProbe, oracle.py, Redis RestartGate and read-only compatibility checks. The serial paired driver is the original CustodyRate.java. With the same Java test classpath, compile probes/ReceiptCost.java and run the following with a fresh temporary file.

~~~text
python probes/corpus.py <absolute-debug-executable> <new-temporary-jsonl>
java com.marketdata.rustsidecar.nativefeed.ReceiptCost <temporary-jsonl>
~~~

Compile RoutePolicy and StorageFault in the same isolated classpath and run their main methods. StorageFault injects ENOSPC at the channel boundary and reopens an unbound v3 fixture twice. No real disk exhaustion is needed.

For the original five assertions materialize baseline.txt separately and copy only the first five cases and shared helpers from AuthorityReviewTest, excluding later cases that depend on new types. Run the focused class with the same isolated flags. The expected safety failures appear in report 03.

Stop acquisition and preserve pending, bad and writing files plus roster, topic and offsets. Reconcile Kafka and SQL before any isolated recovery. Never point an older reader at bound pending work. Revert code through a reviewed forward commit only after isolating custody. Do not modify existing migrations or historical evidence.
