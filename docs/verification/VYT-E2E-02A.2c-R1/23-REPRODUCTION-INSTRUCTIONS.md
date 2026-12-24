# Offline checks and isolated runtime

Use the exact publication on main or its detached worktree. The audit binds the implementation to its parent and evidence child, so later commits need an isolated checkout of this publication. Run from the MBDC root with Python 3.12 and Git history.

```powershell
$e = (Resolve-Path 'docs/verification/VYT-E2E-02A.2c-R1').Path
python -B "$e/verify.py" integrity
python -B "$e/verify.py" execution
python -B "$e/oracle.py"
python -B "$e/verify.py" production
```

Integrity checks membership, normalized source hashes, SHA-256 checksums, changed files, historical decisions and test occurrences. Execution also rebuilds both baseline overlays in memory, compares recorded outputs and independently verifies the full ledger. Production exits nonzero by design. These checks start no services and cannot attest deployment or create proof of a new execution. The command `python -B "$e/oracle.py" expected` streams the complete expected CSV. Compare with observed.csv as multisets.

## Runtime

Use a disposable environment with the versions in 02, cached Maven dependencies, local Docker test images, Java 21 and the prerequisite local tools from the retained 02A.2c reproduction guide. Disable external acquisition. Use no real credentials. Check AC and space. Test wrappers restrict environment variables, write local logs, save XML and checkpoint outside Git. The scripts require the correct repository origin. Use a fresh location and unique stage names. Stop after any unexpected failure.

```powershell
$w = Join-Path ([IO.Path]::GetTempPath()) ("c1-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $w | Out-Null
Copy-Item -Path "$e/probes/*" -Destination $w
& "$w/java.ps1" -Work $w -Stage finalReproduction
& "$w/flink.ps1" -Work $w -Stage flinkReproduction
& "$w/lifetime.ps1" -Work $w -Stage lifetimeReproduction
```

The main command is `mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" -Dmbdc.recovery.kafka-test=true -Disolated.test.infrastructure=true clean verify`. The replay exports target/archive-revisions.psv, a headerless pipe-separated file. Preserve it before another clean. Convert with the field order in oracle.py. The Flink helper derives the main test classpath from the new Surefire reports and compiles ArchiveGate into scratch. The launcher uses embedded PostgreSQL and an isolated KRaft cluster on loopback, child JVMs and `mvn -o -f flink-datalake/pom.xml -Dmbdc.archive.kafka-test=true -Dmbdc.archive.test-bootstrap=<loopback> -Dmbdc.archive.dispatch-probe=marketdata.historical.archive test`. Direct execution without these properties cannot reproduce the complete gate.

## Baseline reproduction

Use a separate disposable detached worktree at a1d4debdd28a544e9c615106aac153fea327a677 for each stage. Retain the published absolute $e and $w paths. From that clean detached worktree run the matching pair only. Both test commands must fail the two indicated assertions on the reviewed code. The main red run uses the independent main module. Its checkpoint contains standalone Flink work in progress. Only redIce compiles the Flink module.

```powershell
python -B "$e/before.py" redSQL
& "$w/java.ps1" -Work $w -Stage redSQL -Tests 'HistoricalArchiveOutboxPostgresTest#legacyCompletedCandleCannotLeak+staleClaimDoesNotChangeSuccessor'
```

```powershell
python -B "$e/before.py" redIce
& "$w/flunit.ps1" -Work $w -Stage redIce -Tests 'ArchiveRecordDeserializationSchemaTest#prematureFinalBarMustNotEnterArchive,IcebergRowDeltaWriterTest#conflictingClocksAndLineageAreNeverRetries'
```

attempts.csv gives the exact selector or goal and exit per stage. A recorded input digest is a stage completion checkpoint. Only the final frozen runs qualify the release candidate. Logs contain selected synthetic outputs and totals. Do not publish local runtime logs or copy an older Surefire directory into a new run.
