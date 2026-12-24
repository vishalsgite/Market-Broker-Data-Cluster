# Reproduction and reviewer handoff

Use a full checkout pinned to this evidence commit. HEAD^ is the implementation in [implementation.txt](implementation.txt). HEAD^^ is the reviewed 02A.2d publication. The six project references in [changes.csv](changes.csv) belong to the evidence commit. No other service, branch or external market access is required.

## Offline audit

From the checkout root in PowerShell run each mode separately.

```powershell
$e = (Resolve-Path 'docs/verification/VYT-E2E-02A.2d-R1').Path
python -B "$e/verify.py" integrity
python -B "$e/verify.py" execution
python -B "$e/verify.py" correctness
python -B "$e/verify.py" production
```

Integrity checks the Git chain, exact changes, normalized LF hashes, package membership, duplicate contract bodies, reproducible initial overlay, receipt of every prior test identity and unchanged requirement rows. Execution adds fault outcomes, independent financial expectations, selectors and two existing large ledgers. It checks stored outputs without starting services. Correctness and production deliberately return nonzero while operational gates remain open. An assertion traceback is a separate verification failure.

## Repeat in disposable storage

This run used Windows build 26300, Windows PowerShell, Git 2.46.2, Python 3.12.10, JDK 21.0.9, Maven 3.9.12, Rust and Cargo 1.100.0, Docker 29.9.3 and cached dependencies. Use isolated infrastructure with no live endpoints or broker settings. Preserve the scratch directories. Run one suite at a time. Inspect the recorded status after each step before continuing.

```powershell
$s = Join-Path ([IO.Path]::GetTempPath()) ("candles-" + [guid]::NewGuid())
python -B "$e/verify.py" prepare $s
$w = Join-Path $s 'final'
function Invoke-LocalCandleProbe([string]$ScriptName,[string]$StageName,[string]$Selection='') {
    $cmd = [scriptblock]::Create((Get-Content -Raw -LiteralPath (Join-Path $w $ScriptName)))
    & $cmd -Stage $StageName -Work $w -Tests $Selection
    if ($LASTEXITCODE -ne 0) { Write-Output "Nonzero exit $LASTEXITCODE for $StageName" }
}
Invoke-LocalCandleProbe 'java.ps1' 'finalDR'
Invoke-LocalCandleProbe 'flink.ps1' 'flinkDR2'
Invoke-LocalCandleProbe 'rust.ps1' 'nativeDR'
Invoke-LocalCandleProbe 'bridge.ps1' 'bridgeDR'
```

The wrappers run the commands below. ArchiveGate supplies the ephemeral Kafka bootstrap and topic, starts PostgreSQL, exercises interrupted claims and invokes the gated lake tests. The last probe requires compiled main and test classes. Keep target/custody-packets.csv and target/archive-revisions.psv for comparison with [replay.csv](replay.csv) before any repeat clean build. Large matching files are represented by exact prior bytes and their new digests.

```text
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" -Dmbdc.recovery.kafka-test=true -Disolated.test.infrastructure=true clean verify
mvn -o -f flink-datalake/pom.xml -Dmbdc.archive.kafka-test=true -Dmbdc.archive.test-bootstrap=<isolated> -Dmbdc.archive.dispatch-probe=<topic> org.apache.maven.plugins:maven-clean-plugin:3.3.2:clean test
cargo test --locked --offline --workspace   (from rust)
```

For the red comparison use a **new disposable detached worktree**. The preparation command reuses the immutable 02A.2d probe files with zero-based half-open replacements in [probe-edits.csv](probe-edits.csv), checks the resulting hashes and extracts the two initial test files from the final permanent tests. The red worktree contains the original production source.

```powershell
$w = Join-Path $s 'baseline'
$red = Join-Path $s 'disposable'
git worktree add --detach $red 29c465acc502190c7736e8e40a5a9b308c04c401
if ($LASTEXITCODE -ne 0) { throw 'Need a fresh baseline worktree' }
Push-Location $red
try {
    if (git status --porcelain) { throw 'Baseline must be clean' }
    Copy-Item -Path "$s/red-tests/*" -Destination . -Recurse -Force
    Invoke-LocalCandleProbe 'java.ps1' 'redJava' 'HistoricalArchiveOutboxPostgresTest#declaredWidthsProtectBothNewAndImportedRows+absenceOfKnowledgeCannotRelaxHistoricalDuration'
    Invoke-LocalCandleProbe 'lakefocus.ps1' 'redFlink' 'ArchiveRecordDeserializationSchemaTest#oneSecondDoesNotRepresentAnySupportedCandle'
    Invoke-LocalCandleProbe 'baseline.ps1' 'baseBridge'
} finally { Pop-Location }
```

Expected exits are 1, 1 and 0. Compare the attempt fingerprints and printed D1 lines. The first two tests deliberately assert the correct contract on the old implementation. The baseline bridge demonstrates ordinary raw availability.

## Review priorities

Recheck the byte-preserving red overlay, the legacy SQL injection and both null-clock paths. Compare all six prices and delivery positions before checking the continuous cumulative baseline. Review the authority to issue independent receipts, scope of unidentified frames and legacy clients before authorizing any wider consumption. No provider or external consumer is qualified by this run.
