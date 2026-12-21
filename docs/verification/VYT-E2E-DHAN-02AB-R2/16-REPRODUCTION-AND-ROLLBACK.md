# Reproduce the checkpoint

Use a fresh development clone with JDK 21, cached Maven dependencies and disposable local containers. Keep broker credentials and service endpoints out of the process environment. Allow only OS, filesystem, JVM and build variables. Use loopback test services. Do not target owner databases or real gateways.

```powershell
python docs/verification/VYT-E2E-DHAN-02AB-R2/verify.py
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" "-Dtest=R2*Test,InMemoryCandleAggregatorTest,CommittedCandleReconstructionPostgresTest" test
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" verify
```

Use the evidence commit's parent for R2 and its grandparent for the verified R1 import. For the 13 initial cases use an isolated R1 source copy and add R2ReviewTest from R2 excluding only the subsequently added method oldProjectionIsEvidenceOnly and its annotation. The original failure ledger is results/Spre.txt. This is a negative control, separate from final discovery.

The probes directory is outside Maven test discovery. Compile its individual runners with javac -proc:none into temporary storage on the resolved Maven test classpath including target/test-classes and target/classes. Run ArchiveGate from the project root using IPv4. It creates a disposable embedded Kafka broker and launches offline gated Flink tests on Windows. For WiredReplayTest use an isolated copy of src and pom.xml, add the fixture under src/test/java/com/marketdata, and use the same Maven gates with -Dtest=WiredReplayTest. RestartGate uses a disposable Redis image and the test Docker API flag. GoldenExport generates 127 synthetic cases. Compare JSON after omitting only the per-capture delivery member. ConsumerCheck requires isolated QFAE IncomingMarketEvent and NormalizedTickDeserializer sources at 7031f001a1f75923cbd139f1b599b1cdd34fff54. No downstream source is distributed here.

Run com.marketdata.observation.CustodyCost and RateProbe (compile with StateCost) on the same R2 test classpath, swapping only target/classes to an independently compiled R1 production output for comparison. PendingCost is R2-only. Use a disposable temporary directory. Keep machine logs and XML properties out of Git. No test requires a live provider.

## Rollback

Fence writers, account for outstanding receipts and unresolved reservations, preserve the spool and offsets, and reconcile unknown appends by delivery identity. Do not hand new spool files to older replay code without confirming partition and precision compatibility. Rebuild projections only from verified bindings and reconcile committed candle successors. R2 changes no migration. Retain V49?V52 and their data. For a reviewed code rollback use the R1 import in an isolated environment and a new corrective commit. No history rewrite, manual offset advance or destructive schema reversal is part of this procedure.
