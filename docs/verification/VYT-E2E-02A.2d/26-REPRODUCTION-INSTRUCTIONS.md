# Reproduce in a disposable environment

Use a full Git checkout pinned to this publication. The verifier expects two commits above 39a88dc0739cd8d878f83fd5653d776f97a139c4. Use Windows PowerShell 5.1, Git, Python 3.12.10, Java 21.0.9 with the JDI module, Maven 3.9.12, the locked Rust workspace, local dependencies and Docker Desktop with isolated test images. This run used Windows 11 build 26300 and Docker 29.9.3. Do not supply provider settings or production service addresses. Use AC power. Run one expensive verification at a time.

## Audit without starting services

```powershell
$e = (Resolve-Path 'docs/verification/VYT-E2E-02A.2d').Path
python -B "$e/verify.py" integrity
python -B "$e/verify.py" execution
python -B "$e/oracle.py"
python -B "$e/before.py"
python -B "$e/verify.py" correctness
python -B "$e/verify.py" production
```

Integrity checks Git relationships, package membership, hashes, historical decisions and test identities. Execution also checks recorded failure and success evidence, receipt gaps, outputs and independent expectations. Neither reruns services. Correctness returns nonzero while coverage obligations are unresolved. Production returns nonzero while release gates remain blocked. A nonzero result due to an integrity exception is a separate error.

Use `python -B "$e/oracle.py" expected` to stream the expected packet CSV. The seed is 20261224. Row hashes use ordered comma-separated values with a final LF per row. The observed ledger records one original processing per valid packet. The test separately decodes the same capture a second time and compares complete serialized ticks. The two expiry and option controls use bindings.csv only. The last three custody controls test deliberate bookkeeping errors. None of these extras adds observed provider packets.

## Isolated verification

The wrappers scrub inherited configuration and preserve raw logs, current XML, fingerprints and local checkpoints outside the checkout. Keep attempts in separate folders or use distinct stage names. Flink and the bridge consume the resolved Surefire classpath. Use them only after the main suite finishes. A fresh main clean removes its previous target output.

```powershell
$w = Join-Path ([IO.Path]::GetTempPath()) ("custody-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $w | Out-Null
Copy-Item -Path "$e/probes/*" -Destination $w
& "$w/java.ps1" -Stage finalReproduction -Work $w
& "$w/rust.ps1" -Stage nativeReproduction -Work $w
& "$w/flink.ps1" -Stage flinkReproduction -Work $w
& "$w/bridge.ps1" -Stage bridgeReproduction -Work $w
```

Inspect the recorded status before each next command. Save target/custody-packets.csv and target/archive-revisions.psv. The former must equal observed.csv after normalizing line endings. To reconstruct the latter, take the earlier 02A.2c-R1 observed.csv, remove the header, serialize each row in order with pipe separators and append LF. This was compared for all 7,500 rows. Historical readiness still depends on provenance and time evidence.

The main wrapper runs `mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" -Dmbdc.recovery.kafka-test=true -Disolated.test.infrastructure=true clean verify`. A selector in attempts.csv uses -Dtest with the test goal instead. The archive launcher runs Maven offline against flink-datalake/pom.xml with mbdc.archive.kafka-test, mbdc.archive.test-bootstrap and mbdc.archive.dispatch-probe connected to its disposable fixtures. Native tests run `cargo test --locked --offline --workspace` under rust. The seal test sets local breakpoints by matching specific statements in the source, checks actual bytecode locations and kills only the test JVM it created. This requires source and debug line tables from the same build.

## Reproduce the original three red cases

Use a separate disposable checkout detached at the R1 publication. From the verified publication run `python -B "$e/before.py" $detached` where $detached points to that checkout. This prepares the exact two test additions, checks the entire overlay fingerprint and refuses a branch or dirty checkout. Change location to the detached repository. Run the same java.ps1 wrapper with a new scratch location, stage beforeReproduction and -Tests set to the beforeD selector in attempts.csv. Expect three assertion failures. ringBefore was a subsequent intermediate run before transport remediation. It is kept separately. See 08 and logs for the original observations. A new run cannot repair the historical incident.

Detailed local logs may contain private paths and connection information. The published text excerpts use selected result lines. Test duration, temporary service ports, generated fixture identities and ranks at the last offer can vary. Never use speed as a correctness oracle.
