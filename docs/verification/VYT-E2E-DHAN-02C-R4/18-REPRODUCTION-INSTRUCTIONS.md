# Offline reproduction

Use the exact published revision on Windows x64 with cached dependencies, Java 21, compiled release and debug Rust sidecars, disposable Docker services and a fresh external temporary directory. See [02C procedure](../VYT-E2E-DHAN-02C/20-REPRODUCTION-AND-ROLLBACK.md) for the OS-only environment allowlist, Java argument file and gated standalone Flink launcher. Use no broker inputs. Do not point at any existing spool. All traffic in the probes is synthetic.

~~~powershell
$d = 'docs/verification/VYT-E2E-DHAN-02C-R4'
$r3 = 'docs/verification/VYT-E2E-DHAN-02C-R3'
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
javac -proc:none $cp -d $W "$b/OpenLoop.java" "$d/probes/SocketLoad.java" "$r3/probes/OrderProof.java" "$d/probes/Boundaries.java" "$d/probes/RecoveryProof.java" "$d/probes/Combined.java" "$d/probes/ProducerLoss.java" "$d/probes/PartialWrite.java"
$flags = @('-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',$cp)
java @flags "$pkg.OrderProof" "$W/cp.args"
java @flags "$pkg.TransitionTape"
java @flags "$pkg.Boundaries" "$W/cp.args"
java @flags "$pkg.RecoveryProof" "$W/cp.args"
java @flags "$pkg.PartialWrite" "$W/cp.args"
java @flags "$pkg.Combined"
java @flags "$pkg.ProducerLoss"
$load = @('-Xmx1400m','-Dgrouped=true','-Ddefer=true','-Drecords=32','-Dcapacity=512','-DwaitMicros=22000')
1..3 | ForEach-Object {
    java @load @flags "$pkg.SocketLoad" 48 warm/500/5/1 mixed/240/60/1 mixed/500/60/1 mixed/1000/60/1 mixed/1030/60/1
}
java @load @flags "$pkg.SocketLoad" 48 warm/500/5/1 mixed/1030/900/1
java @load @flags "$pkg.SocketLoad" 48 warm/500/5/1 plain/80/1/1 plain/240/2/1 plain/1030/2/1 plain/1030/2/4 hot/1030/60/1 burst/1030/60/1 mixed/1030/60/4
java @load @flags "$pkg.SocketLoad" 48 burst/1030/10/1
~~~


Use the R3 monitor with the local output directory. Run qualification serially away from the build. The probe expects a JDK with JDI. Launch from the repository root and compile with debug information. The child process probes use external breakpoints, so preserve source layout and the complete classpath argument file including the external probe directory. Use fresh disposable directories with no other writers. A released process can briefly leave an OS lock held. The parent retries only the explicit owned result, within five seconds. Counts of pressure refusals and shutdown timing can vary.

For red controls materialize baseline.txt via git archive to a separate empty directory. Compile the first three JUnit occurrences by copying RecoveryReviewTest through the end of existingFilesSurviveTighterAcquisitionLimit and appending the class closing brace. Run mvn -o -Dtest=RecoveryReviewTest test in that disposable copy. Use the same Boundaries driver with the R3 classpath. Compile the original R3 SocketLoad for the baseline pilot. Use the R4 probe for the updated pilot. Both pilot arguments are 48 warm/500/5/1 mixed/500/5/1.

Run the [R3 instruction chain](../VYT-E2E-DHAN-02C-R3/23-REPRODUCTION-INSTRUCTIONS.md) for Redis, Flink ArchiveGate, QFAE, crash, lifecycle and semantic probes. The [offline script](verify.py) checks committed source, historical directories, retained identities, proof markers and workload reconciliation. It does not execute services.

Rollback requires disabled acquisition, a quiescent owner, preservation of original bytes and marker history, and disposition of every pending, diagnostic and uncertain interval. Drain with the matching R4 reader under the original binding. Do not open unresolved custody using an older binary. Use a reviewed forward change after reconciliation. There is no schema rollback.
