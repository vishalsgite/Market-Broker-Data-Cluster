# Independent verification

Use this evidence publication in a clean checkout. Run from the repository root with Python 3.11+, Java 21, Maven, Docker, PostgreSQL test dependencies, cached test images and the project's existing native binaries. Use only the isolated test host, without secret environment variables or local broker services. The R2.2 reproduction instructions describe native prerequisites. No live provider or production infrastructure is required.

```powershell
$e='docs/verification/VYT-E2E-DHAN-02C-R5A-R2.3'
python -B "$e/verify.py" integrity
python -B "$e/verify.py" execution
python -B "$e/verify.py" ledger
python -B "$e/verify.py" production
```

Integrity verifies source, file inventory, ancestry, normalized hashes and cumulative test and requirement identities. Execution audits the recorded results and reconstructs the independent control stream. Neither runs Java. Ledger additionally prints each generated obligation in seed order. Its mode and generated quantities precede partial-field, duplicate and stale substitutions in QuoteTransitionTest. Each line contains series/step, generated packet length, generated volume and OI, expected disposition and uncertainty. The Java test independently compares complete snapshots and readable state per step. Production must return nonzero. All text digests normalize CRLF to LF. Do not use optimized Python.

Reproduce each red trial in its own disposable detached materialization of the baseline in 02. Copy only the corresponding before/red23, red23b or red23c Java fixture to src/test/java/com/marketdata/connectivity/ownership/QuoteRecoveryTest.java in that materialization. Use the selector in attempts.csv. For red23c run only the named method. The failures are required observations. Preserve recorded runs separately.

For the candidate, use the tested implementation in implementation.txt. The evidence commit has the identical source manifest. In an isolated checkout the following PowerShell commands use both integration gates.

```powershell
$gates=@('-o','-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC','-Dmbdc.recovery.kafka-test=true','-Disolated.test.infrastructure=true')
mvn @gates '-Dtest=QuoteRecoveryTest,QuoteTransitionTest,QuoteActivationTest,QuoteOrderingTest,RedisQuoteCacheWriterTest' test
mvn @gates '-Dtest=QuoteRecoveryTest#interruptedSecondLookupAfterValidation,CommittedTickPersistenceTest' test
mvn @gates clean verify
```

Use separate saved report directories. Fail on nonzero exit, missing cases, skips or unexpected fingerprints. The final main inventory enumerates Surefire XML by class, name and occurrence. The unchanged Rust and Flink source sets retain their prior evidence. The actual native lifecycle is exercised from Java. No throughput experiment is part of this qualification.
