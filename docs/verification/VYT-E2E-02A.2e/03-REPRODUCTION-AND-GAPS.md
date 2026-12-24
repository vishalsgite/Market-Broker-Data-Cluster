# Reproduce and review

Use a full clone at the evidence commit. Its first parent is the implementation. Its second ancestor is the verified [02A.2d-R1 publication](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/c81b55f11c59ed01f9927b6ff0f0054a9cc52fd4/docs/verification/VYT-E2E-02A.2d-R1). Keep earlier packages intact.

## Offline

From the pinned checkout root, use Python 3.12 without optimization.

```powershell
$e = (Resolve-Path 'docs/verification/VYT-E2E-02A.2e').Path
python -B "$e/verify.py" integrity
python -B "$e/verify.py" execution
python -B "$e/oracle.py"
python -B "$e/oracle.py" transport
python -B "$e/verify.py" correctness
python -B "$e/verify.py" production
```

Integrity checks the manifests, Git parents, changed paths, prior test occurrences and inherited decisions. Execution compares the stored outcomes, reconstructs the two earlier oracle inputs referenced by replay.csv and rechecks the field ledger including deliberate mutations. Neither mode starts services. The transport command reproduces KI-104 and exits 1 on the recorded native timestamps. The final two commands deliberately exit nonzero for PARTIAL and BLOCKED. Matching stored evidence cannot independently authenticate a runtime.

## Disposable execution

The host used Windows build 26300, PowerShell, JDK 21.0.9, Maven 3.9.12, Python 3.12.10, Rust and Cargo 1.100.0, Docker 29.9.3, and local dependency caches. Use an isolated local Docker daemon, ample disk and mains power. No live settings are needed. Use a new output directory outside the checkout. The prepare mode reuses the previous wrappers and applies the small bridge edits in verify.py. The generated tool digests must match tools.csv. Each stage refuses to replace a prior log.

```powershell
$w = Join-Path ([System.IO.Path]::GetTempPath()) ("mbdc-fields-" + [guid]::NewGuid())
python -B "$e/verify.py" prepare $w
function Invoke-MbdcFieldCheck([string]$Runner,[string]$StageName,[string]$Selection='') {
    $body = Get-Content -LiteralPath (Join-Path $w $Runner) -Raw
    & ([scriptblock]::Create($body)) -Stage $StageName -Work $w -Tests $Selection
    if ($LASTEXITCODE -ne 0) { throw "Inspect $StageName before proceeding" }
}
Invoke-MbdcFieldCheck 'rust.ps1' 'nativeE'
Invoke-MbdcFieldCheck 'java.ps1' 'focus2E' 'DhanHistoricalClientTest,CommittedTickPersistenceTest#lastTradePrecisionAndDeliveryConflicts+quantitiesAndWireClocksMustNotBeCoerced,KiteObservationTest,NativeContractTest,HistoricalIntervalTest'
Invoke-MbdcFieldCheck 'java.ps1' 'lockE' 'AdmissionContinuityTest#realProcessTerminationAtSealingAndRetirement'
Invoke-MbdcFieldCheck 'bridge.ps1' 'bridgeE'
Invoke-MbdcFieldCheck 'flink.ps1' 'flinkE'
Invoke-MbdcFieldCheck 'fieldlake.ps1' 'fieldLakeE' 'bridgeE'
Invoke-MbdcFieldCheck 'java.ps1' 'finalE2'
```

Run each on its own. The wrappers run the following commands from the module directories. ArchiveGate starts a disposable Kafka broker and supplies its loopback bootstrap and topic to the Flink build. The linked archive read uses fresh Flink test classes and the original SQL outbox export. Copy only the selected lines from successful runs into a separate scratch audit.

```text
cargo test --locked --offline --workspace
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" -Dmbdc.recovery.kafka-test=true -Disolated.test.infrastructure=true clean verify
mvn -o -f flink-datalake/pom.xml -Dmbdc.archive.kafka-test=true -Dmbdc.archive.test-bootstrap=<isolated> -Dmbdc.archive.dispatch-probe=<topic> org.apache.maven.plugins:maven-clean-plugin:3.3.2:clean test
```

The separate shadow phase of this replay uses the exact Kite byte strings from the pinned logs/linked.txt and their captured clocks. It adds the 188-byte extension and a Dhan mixed frame. Run the command below after finalE2. It rebuilds the offline sidecar binary, creates a new storage directory, and starts a disposable broker and PostgreSQL instance. Set the working directory to the repository root.

```powershell
Invoke-MbdcFieldCheck 'shadow.ps1' 'shadowE'
```

```powershell
New-Item -ItemType Directory -Path "$w/logs"
Copy-Item -LiteralPath "$e/oracle.py" -Destination $w
Get-Content -LiteralPath "$w/bridgeE.log","$w/fieldLakeE.log" | Where-Object {
    $_ -match '^(E (?!OUTBOX )|D1 (BRIDGE|VIEW|GATE) )'
} | Set-Content -LiteralPath "$w/logs/linked.txt" -Encoding ASCII
Get-Content -LiteralPath "$w/shadowE.log" | Where-Object {
    $_ -match '^S (RAW|KAFKA|TYPED|COUNT) '
} | Set-Content -LiteralPath "$w/logs/shadow.txt" -Encoding ASCII
python -B -c "import runpy,sys; runpy.run_path(sys.argv[1])['run'](True)" "$w/oracle.py"
```

Compare reconciliation.csv, native.csv and mutations.csv against the package. Event UUIDs, Kafka times and actual ingestion timestamps vary. Compare those within the same run. The verifier ignores no financial discrepancies. Raw process logs stay in local scratch.

## Counterexamples and retention

Prepare also creates four test overlays matching the original red source digests. In a separate detached materialization of the reviewed parent copy only those test files to their relative paths. The Java rows redE and redHttpE in attempts.csv specify the selections for java.ps1. Run rust.ps1 for the combined redDhanE probes. Each is expected to exit unsuccessfully. The Dhan transport test was originally added after the unrelated Java and Rust fixes and before changing the adapter or DTO. Its two boundary inputs were unchanged at execution. The earlier redRustE preceded the extra Dhan probe.

The first clean build (finalE) completed 1,332 tests with one error. After a forced child exit the native lock was still held when the test attempted its first reopen. The exact cause of the release delay remains unknown. The parent now also requires that the existing OS lock can be acquired within 15 seconds after confirmed exit. No file replacement, retry of recovery, change to native fencing or change to any custody assertion. The revised test interrupted a new child at each of eight positions. This test-only barrier is the sole input change from nativeE, focus2E and finalE to the final manifest, checked offline. The full clean retry is finalE2.

The initial native comparison expected positive creation time on both producers. It failed on the first shadow record. The dedicated transport check retains the positive timestamp requirement and fails on the recorded data. The financial ledger independently requires all 45 sentinel observations to remain classified as unknown. Verify the shadow assertion using the pinned Cargo.lock dependency kafka 0.10.0 in src/producer.rs and src/protocol/produce.rs of that crate. Its producer record has no timestamp parameter and the wire magic is zero.

The initial Java book check compared array references. Both failed even after the clock fix. The permanent check now compares all entries on both sides. The previous Rust characterizations that asserted lost index words, aliased trade clocks and ignored OHLC were inverted to require preservation. The same tests still execute. Unsupported v2 numeric behavior remains characterized and blocked. Test inventory rows marked retained denote matching historical identities. The Execution column distinguishes fresh results. The four doc-test targets, publish_demo and the Kite library with zero unit tests are explicit in rust-results.csv.

## Open gates

* Require authorized provider evidence for the signed index unit, quantity domains, chart periods, vendor SDK presence, reference vintages, actual segment and tick grids, provider clocks and delivery continuity. Kite REST snapshots are outside the active collection route. A validated normalized payload cannot prove the sender supplied correct evidence.
* The ordinary Dhan path remains transport and native shadow. Specialist 20/200 books, endpoint entitlements, rolling-option parity and full Pro qualification require a later dedicated review. No price projection implies order-book reconstruction or participant attribution.
* V50 supports identified deliveries. Legacy aggregate identity, pre-upgrade precision, retention outside MBDC, pre-admission intervals, remote object-store restore and distributed cutoff certification remain open. The 236 original receipts and three separate unconfirmed memory obligations remain unresolved.
* G04, G16, G24, G25, KI-69 through KI-76, KI-87 and KI-98 retain their earlier limits. V60 still requires independent scope receipts. Existing financial readers alone cannot authorize analytics. Apply the [operating procedure](../../09-operations/RUNBOOKS.md) before resolving any uncommitted batch.
* Review the exact source at the first parent, rerun both linked boundaries and compare independently generated expected words and clocks. Consumer and broker checks require separate authorization. No deployment or next phase is included.
