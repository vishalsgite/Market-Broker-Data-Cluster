# Reproduce R5A-R1

## Offline review

Use a fresh detached materialization of this evidence commit with Git history available. Run in the repository root with Git and Python 3.12, standard library only. Do not enable Python optimization.

~~~powershell
$e='docs/verification/VYT-E2E-DHAN-02C'
$d="$e-R5A-R1"
$p="$d/probes"
python "$p/Review.py"
python "$d/verify.py" integrity
python "$d/verify.py" qualification
python "$d/detect.py" --threshold-ns 250000000 --gap-ns 20000000
~~~

Expected integrity exit 0. Qualification recomputes the data then exits 2 for mandatory failure. A malformed record, dropped individual, changed source or arithmetic discrepancy fails integrity. An otherwise clean numerical series still exits 3 when deployment prerequisites remain blocked. The offline programs never start a service. The Git revision anchors the manifests. SHA-256 uses LF normalization. Report 23 covers the implementation and project documents outside this evidence package. checksums.sha256 inventories the package except itself. inputs.sha256 contains the sorted build inputs. freeze.csv covers the frozen protocol and driver. export-version.csv identifies the later failure-only exporter. The release Rust executable in the original candidate run hashed to `c9dce8ed8bfb9f46eb62bd2e81a2f19bb6c96de3fab18481c6ee6402acceee32`. No binaries or machine logs are distributed.

Reconstruct the scheduled coordinates in [method.md](method.md). Expand ranges.csv by exclusive index end and use types.csv for the cyclical scope and typed pattern. A row in permutations.csv overrides the single-lane identity mapping between Kafka offset and ordinal. Align consumer transactions by offset. observedNs is the return of independent SQL observation. Compare the unrounded integer difference to 250000000, rank sorted values with the nearest-rank rule, and recompute lag at strict cutoffs. Check all individual misses and the first 1,024 observations. The detector groups consecutive late scheduled slots separated by at most 20 ms and retains isolated slots. Run coordinates for pre-offer preparation can be negative. Raw JFR and machine logs stay private. histograms.csv includes fast events, intervals.csv retains detailed early and slow spans and failure-specific samples. For the failed trial use the lower-bound calculation in verify.py and the rationale in report 07.

## Isolated runtime and regression

Use Windows PowerShell 5.1 on AC with ample free disk and memory, Java 21.0.9, Maven 3.9.12, Rust/Cargo 1.100.0 and Docker Desktop. Use pre-cached dependencies and fixtures in a clean process environment with no production settings, credentials, live profiles or remote endpoints. Use a new writable scratch directory W outside the Git tree. Keep separate classpaths per revision. No shared data directories. Never run builds during timed workloads.

~~~powershell
Push-Location rust
cargo build --offline --locked -p sidecar --release
cargo build --offline --locked -p sidecar
cargo test --locked --offline --workspace
cargo fmt --all -- --check
cargo clippy --offline --locked --workspace --all-targets
Pop-Location
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
~~~

Use [02C](../VYT-E2E-DHAN-02C/), [R4.1](../VYT-E2E-DHAN-02C-R4.1/23-REPRODUCTION-INSTRUCTIONS.md), [R4.2](../VYT-E2E-DHAN-02C-R4.2/23-REPRODUCTION-INSTRUCTIONS.md) and [R5A](../VYT-E2E-DHAN-02C-R5A/27-REPRODUCTION-INSTRUCTIONS.md) for the test classpath, isolated TimescaleDB and Redis, ArchiveGate, RestartGate, golden/mutation checks, semantic and reducer oracles, QFAE, A to L termination points, Spring startup and ownership probes. ArchiveGate starts an isolated Kafka and passes its bootstrap with `-Dmbdc.archive.kafka-test=true` to the standalone offline Maven test. For the container exercise substitute this package's containers.py, which includes PathTiming in the copied runtime. The first attempt using the old container file list failed. No application claim was relaxed.

Read the class names actually executed in each successful Maven log. Require each corresponding Surefire XML to be nonempty and free of failures, errors, skips or reruns. Count testcases by class and individual name with a one-based occurrence. Compare totals to the log. Parse each Rust runner and successful name with no ignored or filtered tests. The merged inventory matches both the per-module CSVs and the previous occurrence sets. Do not mix stale XML with the current run. Main verified 1,226 across 206 suites in 13 min 50 s with both integrations. Flink verified 103 across 16. Native verified 121. Added ReplayTimingTest (3), CompactRequestTest (2), and the native budget check (1). See [observed.txt](observed.txt), [interruptions.txt](interruptions.txt) and [rotations.csv](rotations.csv). Five ten-contender rounds are included in 101 sequential ownership generations. Check the failure ledger too. Workspace rustfmt reported 142 difference sections on both versions. The existing module-order hunk also moves the new timing declaration. The evidence.rs file passed its individual check. Clippy exited 0 with 26 warning lines in each inventory.

## Probe preparation

Let W be an absolute path. Make cp.args with `-classpath` and one double-quoted path list containing W first, then the appropriate target/test-classes and target/classes and the Maven test jars. In a separate scratch copy for each historical control use its original TimedPath and matching binary. R4.2 and R5A hashes and revisions are in report 02. Never compile candidate production classes over historical inputs.

~~~powershell
$pkg='com.marketdata.rustsidecar.nativefeed'
$own='com.marketdata.connectivity.ownership'
$cp="@$W/cp.args"
$flags=@('-Xmx1400m','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC','-Dapi.version=1.44',$cp)
$probes=Get-ChildItem -LiteralPath $p -Filter '*.java' -File | Select-Object -ExpandProperty FullName
javac -proc:none $cp -d $W "$e-R2/probes/OpenLoop.java" "$e-R4/probes/RecoveryProof.java" "$e-R5A/probes/Handover.java" "$e-R5A/probes/CommitOutcome.java" "$e-R5A/probes/PacedTransfer.java" src/test/java/com/marketdata/rustsidecar/nativefeed/Cutoff.java @probes
java @flags "$own.CommitOutcome"
java @flags "$pkg.Handover"
java @flags "$pkg.PacedTransfer"
python "$p/containers.py" "$W/cp.args"
java @flags "$pkg.FaultSignature"
java @flags "$pkg.PauseStudy" "$W/cp.args"
java @flags "$pkg.RestartMarket" "$W/cp.args"
java @flags "$own.RouteCost"
java @flags "$own.CacheCost" 5
java @flags "$pkg.CodecCost" 2048
java @flags "$pkg.StorageTrial" 320 16384
java @flags "$pkg.StorageTrial" 320 16384 json
java @flags "$pkg.OpenCost" 120
java @flags "$pkg.ReplayFiles"
~~~

The last two storage and codec comparisons use the unchanged baseline materialization where marked R5A. The JSON path determines its size from actual serialization. The synthetic buffer size in the command is a reproduction input. Use [buffers.csv](buffers.csv), [reads.csv](reads.csv), [opens.csv](opens.csv) and [codecs.csv](codecs.csv) for the original samples. Fixtures retain original force, restart and receipt checks. The pause study attaches only to its disposable child.

## Timed series

Use commands.csv as the exact sequential list of process arguments. Run.ps1 supplies the JVM options, deferred collection, UTC, output paths, effective durable switch and trace mode. Each row starts in its own JVM. Start Watch.ps1 in another PowerShell console on just the same process list. It samples the fixture while it runs. Redirect with Windows PowerShell UTF-16 output. Select revision and classpath before each group. On the frozen candidate, a single-process example is

~~~powershell
$names=@('open1')
& "$p/Watch.ps1" -Directory $W -Runs $names > "$W/controlWatch.log"
~~~

In the driver console, using the same W, run

~~~powershell
& "$p/Run.ps1" -Directory $W -ClassPathFile "$W/cp.args" -Runs @('open1')
java @flags "$pkg.PathProfile" extract "$W/open1"
python "$p/assemble.py" "$W" "$W/export-open1" open1
~~~

Repeat extraction after the measured series for traced names using the corresponding classpath. Do not extract or compile during a measurement. Use distinct folders for new campaigns. Run all mandatory rows in order. Rows with phase diagnostic or development were taken before final freeze and should only be interpreted as exploratory. traceControl and traceOff tested the initial tracing wrapper. screenFast was an intermediate screening run. baseTrace failed at a post-drain typed-date representation assertion. Its preserved metrics are in development-failure.txt. The controlled on/off comparison on the final source is meter1 to meter4.

The original controlWatch, monitor1, monitor2 and monitor3 logs divide controls, the first 13 candidate processes, the resumed series through the first failed durable attempt and the remaining jobs. The historical assembly code recognizes this exact failure and will reject a different outcome for syncLong1. For a new outcome preserve the original process name in a separate inventory, record actual successes and failures, and adapt the historical failure branch in a disposable analysis copy. Do not substitute the old shortfall into new data. The single supplemental invocation is separately recorded in supplement.csv. Its arguments are `48 warm/500/5/1 mixed/1030/900/1`, with all three durability settings on.

The failed assertion and subsequent export change can be independently examined with

~~~powershell
java @flags MissingExport "$W/syncLong1"
python "$p/FailureExport.py" "$W/export-driver"
javac -proc:none $cp -d "$W/export-driver" "$W/export-driver/TimedPath.java"
~~~

For the post-assertion runs long, syncLong2, meter1 to meter4 and syncLong1Retry, place this additional class directory first in a new classpath argument file. For the supplemental name, append the row from supplement.csv to a disposable copy of commands.csv used by a copy of Run.ps1. Keep the original protocol files unchanged. No production class, timing boundary or numerical rule changed. Review aggregate integrity on published data separately from any new execution. Preserve adverse results even when new measurements differ.
