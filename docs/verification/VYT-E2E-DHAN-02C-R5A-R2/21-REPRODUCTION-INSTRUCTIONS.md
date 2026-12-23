# Reproduce VYT-E2E-DHAN-02C-R5A-R2

## Offline and read-only

Use Python 3.12 with assertions enabled and Git history. From a fresh detached materialization of this evidence commit run the following commands at the repository root.

~~~powershell
$e='docs/verification/VYT-E2E-DHAN-02C'
$d="$e-R5A-R2"
python -B "$d/verify.py" integrity
python -B "$d/probes/negative.py"
python -B "$d/verify.py" qualification
~~~

Integrity expects exit 0. Negative controls deliberately corrupt the published synthetic SQL evidence in memory. Qualification repeats integrity and returns 3 while production gates remain open, 2 for a failed current obligation, or an error on malformed evidence. None launches services. The checksums and normalized source inventory are integrity aids anchored by the Git revision. They cannot prove that a runtime test was run.

## Isolated verification

Use an isolated Windows PowerShell 5.1 session with no live settings, Java 21, Maven 3.9, cached offline Maven and Cargo dependencies, Docker Desktop with the existing isolated test images and the adjacent QFAE repository available read-only. Do not provide application credentials or launch a production profile. Use a fresh empty writable folder W outside Git, AC power and enough disk for temporary SQL proofs. Preserve failed logs. The supplied runner protects an existing stage log. Run each selected stage in its own PowerShell process so that the clean environment and changes of directory apply only to that stage. Examples use the following variables.

~~~powershell
$p="$d/probes"
$W=Join-Path $env:TEMP ("mbdc-r2-"+[guid]::NewGuid())
New-Item -ItemType Directory -Path $W | Out-Null
function Invoke-MbdcFixture([string]$Name) {
    powershell.exe -NoProfile -File "$p/run.ps1" -Stage $Name -Work $W
    if ($LASTEXITCODE -ne 0) {throw "Check stage $Name and retain its log"}
}
foreach ($step in 'release','debug','native','clippy','final') {Invoke-MbdcFixture $step}
python -B "$p/classpath.py" $W
foreach ($step in 'compiled','inline','quoteFields','flink','consumer','reduce','truth','storage','v3','semantic','life','redis','crash','context2','back','finalpair','cutsFinal','restoreFinal','partialFinal','compoundFinal','overlapFinal','handover','lost','containersWithTiming','paced','restartFinal') {
    Invoke-MbdcFixture $step
}
powershell.exe -NoProfile -File "$p/run.ps1" -Stage fmt -Work $W
~~~

The fmt deviation is expected and separately recorded. In this run the initial clean Java execution used the already-built matching Rust sidecar. Rust sources did not change during remediation. Both builds and the workspace tests completed before the final clean main run. The two Java integration gates are mbdc.recovery.kafka-test and isolated.test.infrastructure. ArchiveGate provisions an isolated broker for the Flink gate. Run from MBDC with the normalized consumer model and deserializer of QFAE revision 7031f001a1f75923cbd139f1b599b1cdd34fff54 available in the adjacent repository. Compiled consumer classes go only to scratch. The classpath helper recovers the exact test list of jars from local Surefire XML. Keep unredacted XML private.

## Bounded correctness workloads

~~~powershell
foreach ($step in 'golden','pressure','link','flow300','flow700','flow1000','flow1030','sync300') {
    Invoke-MbdcFixture $step
}
~~~

Exact commands and flags are in [run.ps1](probes/run.ps1) and [workload-plan.csv](workload-plan.csv). The runner applies one spec per JVM and a field audit immediately after each SQL export. Run serially without competing builds. Every timed fixture uses 48 scopes, one loopback socket at a time, a 32-member limit, 22,000 microsecond collection, 512 queued, 8,192 pending, 64 replay, deferred socket, 4,000 ms acknowledgement and default admission wait, 1,400 MiB heap. Actual settings are in database.csv. The final run requires fsync, synchronous_commit and full_page_writes all on. A single Kafka partition and replica cannot establish replicated durability. Observe startup independently of the offer window. Cold work is included. Broker test utilities and durable database options are in TimedPath.java.

The pressure run used the corrected source compiled with javac on a separate classpath ahead of the initial classes. Its driver digest was 53ba89a6127ee3854559df459c7f37ef55266a27a0537183c67df6dafb7e4948. It closed the transport uncleanly after all callbacks. For exact driver reproduction in a disposable source materialization use probes/stall.diff.txt against the final TimedPath.java with git apply --unidiff-zero before compiling. The current command uses abruptEnd for the same traffic and close. Later healthy runs use an explicit close frame. The subsequent clean build and workloads use identical production inputs. If only the Python field audit is interrupted, preserve the SQL export and invoke its command from the runner without repeating traffic.

## Original counterexamples

Use only a disposable, detached materialization of 2f047cd36ff02823e232d37f34b0ee1744f84d90. Copy probes/baseline/AdmissionContinuityTest.java under src/test/java/com/marketdata/rustsidecar/nativefeed and QuoteAuthorityTest.java under src/test/java/com/marketdata/connectivity/ownership in that disposable copy. Use the main gate flags shown in the runner with -Dtest=AdmissionContinuityTest,QuoteAuthorityTest and test in place of clean verify. The two reproduced safety assertions and socket assertion fail on R1 production code. The retained socket variant isolates 236 refusals. Omitting the explicit unconfirmed-zero wait before the final send reproduces the immediate follow-up experiment whose refusal count depends on scheduling. The R1 history audit is separately executable as probes/history.py.

To reproduce the intermediate reentrant failure, apply probes/pre-inline.diff.txt and probes/interrupted.diff.txt to a different disposable R2 materialization using git apply --unidiff-zero. Compile the Java sources and DemandProbe against that materialization and run its inline stage. Use the published candidate classpath instructions with a separate output directory in each case. Expect three confirmed and one refused. This deterministic check avoids repeating the HTTP cleanup hang. All deltas point from the final version to the prior fixture. Never apply these patches in an implementation checkout.

## Arithmetic and boundaries

A run's types file records the first 16 visits of all 48 scopes. The schedule and first reference per scope fix the phase. The independent Python implementation recreates exact raw bytes, including repeats, and hashes length-prefixed packets in order. During execution PostgreSQL COPY exported joined raw and typed JSON in first offset order to a private gzip file. The oracle checks every row with decimal arithmetic, identity, receipt, knowledge, original roster, component presence, admission ordering and every populated field. Normalized golden SQL results are published for independent corruption tests. Full high-volume SQL exports remain private. The published packet digest, per-scope counts and timings support offline reconstruction. Rechecking every actual high-volume SQL field requires a fresh isolated execution.

Range rows are start index, exclusive end and observed nanoseconds since the offer origin. Scheduled time is floor(index times one billion divided by rate). Use nearest rank on observed minus scheduled with strict deadline comparison greater than 250,000,000 ns. Within-window means observed strictly before duration. late.csv lists every individual exceedance. Cross-check exact ranks and the per-instrument subsequences. Raw-results includes counters before the proof export. Consumer completion does not substitute for SQL visibility. Attributable effects here are typed journal rows. The Dhan and Kite golden control deliberately repeats every packet after withholding the first response. Reference components and non-market controls have different cardinality. Never add partial or fault-injection runs to healthy denominators.
