# Offline reproduction

Use the exact published revision on Windows x64 with cached dependencies, Java 21, compiled release and debug Rust sidecars, disposable Docker services and a fresh external temporary directory. See [02C procedure](../VYT-E2E-DHAN-02C/20-REPRODUCTION-AND-ROLLBACK.md) for the OS-only environment allowlist, Java argument file and gated standalone Flink launcher. Use no broker inputs. Do not point at any existing spool. All traffic in the probes is synthetic.

~~~powershell
$d = 'docs/verification/VYT-E2E-DHAN-02C-R3'
python "$d/verify.py"
Push-Location rust
cargo build --offline --locked -p sidecar
cargo build --offline --locked --release -p sidecar
cargo test --offline --locked --workspace
cargo clippy --offline --locked --workspace --all-targets
cargo fmt --all -- --check
Pop-Location
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
$pkg = 'com.marketdata.rustsidecar.nativefeed'
$cp = "@$W/cp.args"
$b = 'docs/verification/VYT-E2E-DHAN-02C-R2/probes'
javac -proc:none $cp -d $W "$b/OpenLoop.java" "$d/probes/SocketLoad.java" "$d/probes/OrderProof.java"
$flags = @('-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',$cp)
java @flags "$pkg.OrderProof" "$W/cp.args"
java @flags "$pkg.TransitionTape"
$load = @('-Xmx1400m','-Dgrouped=true','-Ddefer=true','-Drecords=32','-Dcapacity=512','-DwaitMicros=22000')
1..3 | ForEach-Object {
    java @load @flags "$pkg.SocketLoad" 48 warm/500/5/1 mixed/240/60/1 mixed/500/60/1 mixed/1000/60/1 mixed/1030/60/1
}
java @load @flags "$pkg.SocketLoad" 48 warm/500/5/1 mixed/1030/900/1
java @load @flags "$pkg.SocketLoad" 48 warm/500/5/1 plain/80/1/1 plain/240/2/1 plain/1030/2/1 plain/1030/2/4 hot/1030/60/1 burst/1030/60/1 mixed/1030/60/4
~~~

Run serially with no competing build. Do not copy probe output containing host paths or raw JVM logs into Git. Optional Monitor.ps1 reads the supervised Rust PID from the local log and samples only that process and its parent JVM. Follow [R2](../VYT-E2E-DHAN-02C-R2/21-REPRODUCTION-AND-ROLLBACK.md) for BacklogProbe and the historical drivers including Redis and the six read-only consumer shapes. The offline verifier authenticates internal consistency against Git and independent arithmetic. It cannot prove the machine was isolated or rerun timed processes.

For the negative replay control, export the baseline in baseline.txt with git archive, compile that revision in isolation, then compile OrderProof alongside historical OpenLoop with the baseline classpath. Expect discrepancies. For direct controls run the unchanged OpenLoop with -Xmx1g -Dgrouped=true and 48 followed by mixed/100/2 mixed/240/60 mixed/500/60 mixed/1000/60. A refusal terminates that historical driver. Run mixed/100/2 mixed/1030/60 in a fresh JVM. The synchronous socket comparison omits the deferred settings and uses the R2 three-field Flush constructor. The R2 baseline probe can omit the new optional timer accesses.

Rollback starts by keeping all activation flags off, quiescing ingress, recording in-flight outcomes and preserving all custody bytes. Drain with the matching R3 reader and original settings. R2 cannot interpret partial cursor names. Never open populated R3 custody with an older reader or discard a quarantine. Revert via a reviewed forward commit only after reconciliation. No schema change or database rollback.

## Additional reproduction details

For the pre-change socket driver, copy the probe into scratch and omit the optional defer constructor block and LOCAL counter reads, including their initial snapshots. Keep all offer, listener and SQL checks. The original R2 run used no deferred option. In order, request plain/80/1/1 plain/240/2/1 plain/1030/2/1 plain/1030/2/4. That cold comparison started without the extra 500/s warmup. The paired direct pilot and repeat used mixed/100/2 mixed/240/4 mixed/500/4 mixed/1000/8 mixed/1030/8 and the original driver. JFR profile settings were enabled for the pilot. Tables include all controls, tuning screens and excluded warmups.

For the isolated historical pre-test, the first eleven JUnit occurrences were crossSegmentPrefixAndRestart, independentRandomSegmentSchedules, invalidBoundariesCannotJoinGroup, legacyMalformedMemberKeepsBytesAndValidNeighbours, mixedControlIsSymmetricEvidenceOnly and sequentialCallsMeasurePhysicalForces. The later deferred socket, cursor and leader collision assertions require R3. Use OrderProof for the executable baseline against original public and package methods. Its final ordered assertion should fail on R2. The same fixture on R3 must return success and reconstruct the additional valid Kite neighbour. The executable verification script checks test identity with multiplicity and normalizes Git text to LF for hashing.
