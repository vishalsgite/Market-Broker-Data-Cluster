# Independent reproduction

Work on this exact Git revision using the [Windows offline procedure](../VYT-E2E-DHAN-02C/20-REPRODUCTION-AND-ROLLBACK.md). Python, Java and git run from the repository root. Use Java 21, Windows x64, the Maven and Cargo caches, only disposable Docker resources and the environment allowlist in that procedure. Never pass real broker configuration. All runtime inputs here are synthetic. Run the local verifier at this revision. Run historical verifiers at their own recorded commits.

~~~powershell
$d = 'docs/verification/VYT-E2E-DHAN-02C-R2'
python "$d/verify.py"
Push-Location rust
cargo build --locked --offline -p sidecar
cargo build --locked --offline --release -p sidecar
cargo test --locked --offline --workspace
cargo clippy --locked --offline --workspace --all-targets
cargo fmt --all -- --check
Pop-Location
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" verify
~~~

Use the 02C ArchiveGate launcher for standalone gated Flink. Reuse the documented test classpath, external temporary W, compiled CustodyRate, CrashProbe, flags and cp.args. Run the R1 and 02C drivers unchanged. The following adds R2 controls.

~~~powershell
$b = "$d/probes"
$pkg = 'com.marketdata.rustsidecar.nativefeed'
javac -proc:none $cp -d $W "$b/OpenLoop.java" "$b/StageCost.java" "$b/BacklogProbe.java"
java @flags "$pkg.BacklogProbe" "$W/cp.args"
java @flags "$pkg.StageCost"
$screen = @('oi/25/1','oi/100/1','ticker/100/1','quote/100/1','full/100/1','mixed/100/1','mixed/240/1','mixed/250/1','mixed/500/1','mixed/1000/1','mixed/1030/1','mixed/1200/1','mixed/2000/1')
java -Xmx1g "-Dgrouped=true" @flags "$pkg.OpenLoop" 48 @screen
foreach ($trial in 1..3) {
    foreach ($rate in 1030,1000,500,240) {
        java -Xmx1g "-Dgrouped=true" @flags "$pkg.OpenLoop" 48 oi/25/1 "mixed/$rate/60"
    }
}
~~~

The sustained trials begin in a fresh process, with a new database, directory and broker after every drain. Use a dedicated machine and stop competing builds. Supply -DdrainSeconds=360 for the R1 overload control. To repeat the baseline, materialize baseline.txt separately, build its release executable and classes, compile the same external OpenLoop driver with its test classpath and omit -Dgrouped=true. Do not reuse a custody directory, group, database or file from a previous run. The driver checks its count and committed offset after each window. It stops after a refusal window. Reproduction does not require matching latency to the microsecond.

If a segment cannot be reconciled, stop admission, keep the complete directory and preserve original settings. Verify the exact application, sidecar and roster fingerprints. Resolve integrity faults and reconcile all packet IDs and committed offsets before draining on a compatible isolated reader. Roll back with a forward Git change after draining. R1 cannot consume grouped files or group IPC. Never downgrade a pending directory in place. No schema rollback is needed.

Run the R1 and R2 release decoder controls separately using the original 02C probes/oracle.py with each release executable. The R1 long control uses 48 oi/25/1 mixed/1030/60 with the same Java process flags, no grouped flag and a 360-second post-window safety timeout. Repeat three times with clean fixtures. The R2 long runs used the default 100-second timeout. Timeout is outside the offered window. Preserve all deadlines, refusals and incomplete trials.
