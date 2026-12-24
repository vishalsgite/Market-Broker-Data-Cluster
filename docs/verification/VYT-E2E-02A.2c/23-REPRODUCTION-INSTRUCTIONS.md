# Reproduce without live services

Use the exact publication with parent recorded in implementation.txt and grandparent R2.3. The offline verifier requires Python 3.11+ and Git history. Run from the checkout root. A newer commit requires a detached materialization of this exact publication.

```powershell
$e = 'docs/verification/VYT-E2E-02A.2c'
python -B "$e/verify.py" integrity
python -B "$e/verify.py" execution
python -B "$e/verify.py" ledger
python -B "$e/verify.py" production
```

Integrity reads normalized SHA-256 manifests, checks history, compares the changed-file set outside this package, checks the entire inherited requirement prefix and reconciles individual test multiplicities. Execution compares sanitized outputs and input fingerprints, reconstructs both pre-fix harnesses and runs the independent deterministic ledger checks. Ledger additionally prints projected verification coordinates. Production must exit nonzero. None of these commands starts a database, broker, build or external connection. The verifier cannot prove a run occurred solely from a hash.

## Test workstation

Use disposable Windows test infrastructure with JDK 21, Maven with cached project artifacts, Python, Docker with the existing test images and local prerequisites in the R2.3 reproduction instructions. Preserve isolated PostgreSQL, TimescaleDB, Redis and embedded Kafka only. Keep broker activation off. Do not load real credentials, use a working production environment or publish test data. Check power and space. Reserve separate scratch paths for different attempts. Use one test workload at a time. The scripts are test helpers. They write raw local logs and checkpoint information to scratch. Keep it private and outside Git.

```powershell
$w = Join-Path ([IO.Path]::GetTempPath()) ("a2c-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $w | Out-Null
Copy-Item -Path "$e/probes/*" -Destination $w
& "$w/java.ps1" -Work $w -Stage finalReproduction
python "$w/classpath.py"
& "$w/flink.ps1" -Work $w -Stage flinkReproduction
& "$w/edges.ps1" -Work $w -Stage edgeReproduction
```

Stop on any unexpected failure. The Java wrapper uses `mvn -o -DargLine="-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" -Dmbdc.recovery.kafka-test=true -Disolated.test.infrastructure=true clean verify`. A focused selection uses `-Tests` with the literal Surefire selector in attempts.csv and runs test. For deterministic red runs, use two separate clean, detached R2.3 materializations without branches, keep the evidence and wrapper paths absolute outside those materializations and run `python -B <absolute-path-to-before.py> redVintage` or `redEvidence` there before the corresponding focused command. Each must fail with the recorded protective assertions. Never apply to owner work. The full fingerprints in attempts.csv include the exact added tests.

For inventory use only the TEST XML files named by the matching Maven [INFO] Running lines. Require the exact Maven total, zero final failures, errors or skips, and the full prior multiset. Seven unrelated debug XML files from December 9 in the non-clean Flink directory (including one historical error) were absent from both the tracked source and December 24 execution. They were left intact and excluded. Review the 16 executed Flink suites and 105 cases in the inventory. The first Flink clean invocation did not reach tests because the offline cache lacked clean-plugin 3.2.0. A separate offline power preflight launched no test process.

The local classpath helper reads a successful Surefire XML privately and writes a local JVM argument file. ArchiveGate starts synthetic loopback KRaft and invokes `mvn -o -f flink-datalake/pom.xml -Dmbdc.archive.kafka-test=true -Dmbdc.archive.test-bootstrap=<ephemeral-loopback> test`. ArchiveEdges runs against compiled main and test classes. The recorded probe followed the focused run on the final source, before the complete clean rerun. The classpath helper reproduces the same dependencies using the clean output. ArchiveEdges uses only a newly created embedded PostgreSQL cluster and an embedded KRaft broker. It removes the token in C and restarts mapping, renames a disposable binding table for an outage, installs a transient SQL trigger to reject a status update and reads back both broker records. It also checks equal-availability revisions with controlled order 2, 0, 1. The extra probe is separate from Maven totals.

Historical assertions were retained at the new boundaries. Point-lookup tests now assert the whole interval and provider. The correction mock must observe the pinned intent before success. The replay mock receives the original tick plus SQL identity and supplies a receipt. The original tick comparison is retained. The Iceberg shape assertion increases from 21 to 24 with explicit sequence ID and independent extended-schema checks. See report 17 for isolation-fixture changes.

The deterministic SQL fixture starts at 2026-11-11 10:00 IST. Series i uses day floor(i/240) and minute i modulo 240. These are synthetic clock coordinates and can include non-trading days. The eight slots and per-slot totals are in report 13. For i=0 choose slot 4, price 100 and zero fractional time. Otherwise use Java Random seed 20261224 with consecutive draws bounded by 8, 4096 and 1000. Base price adds 100. OHLC is base, base+10, base?10 and base plus 0, 2 or 1 by revision. Volume is zero every thirteenth bucket, otherwise 5000+i. The first three slots lack OI. Other slots have zero every eleventh bucket or 1000+i. KnownAt adds 1, 300 or 600 seconds plus the nanosecond draw. Submit revisions in order 0,2,1,1 and replay the 7,500 distinct versions in descending sequence after restart. Verify all direct Java assertions plus the independent projected ledger and the exact missing, changed and equal-count substitution controls.

The 10,000 observations exercise the SQL archive and revision route. Token rotation, mapping faults, Kafka acknowledgements, cold storage and Flink are separate counterexamples. This is no claim about actual broker history, end-to-end throughput or live activation.
