# Offline reproduction

Windows x64, i7-1355U (12 logical CPUs), Java 21.0.9, Maven 3.9.12, Rust and Cargo 1.100.0, Python 3.12.10. Run in a clean disposable extraction with Git history. Use cached dependencies and disposable Docker infrastructure. Do not supply broker settings or inherit owner service overrides. Use a process allowlist for OS paths, tool paths, temp and home. No private runtime inputs are required.

From the repository root run the following in PowerShell. The verifier checks recorded evidence, Git and files. Runtime checks are separate.

```powershell
$d = 'docs/verification/VYT-E2E-DHAN-02C'
python "$d/verify.py"
Push-Location rust
cargo build --offline --locked -p sidecar
cargo test --locked --offline --workspace
cargo clippy --offline --locked --workspace --all-targets
cargo fmt --all -- --check
Pop-Location
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" verify
python "$d/probes/oracle.py" rust/target/debug/rust-sidecar.exe
```

For the exact R2 verifier use a detached materialization of the prior development parent from 02, not the latest tree. Build a v2 debug binary at the reconciled merge. Use the new BrokerFixture with v2.py and this old executable for the original batch route. Copy just legacy_controls.rs and its cfg(test) module declaration into a disposable merge materialization for the component controls. Run cargo test --locked --offline -p sidecar legacy_controls -- --nocapture --test-threads=1. The final crate also retains these controls.

For Java probes, create an external temporary directory W and a Java argument file W/cp.args containing -classpath and one double-quoted absolute test classpath with forward slashes. Include W, target/test-classes, target/classes and dependencies in Surefire order. The java.class.path property of a local main Surefire XML supplies the last three. Never commit that file. From the project root run the following with W set to the temporary directory.

```powershell
$r = 'docs/verification/VYT-E2E-DHAN-02AB-R2/probes'
$p = "$d/probes"
$exe = 'rust/target/debug/rust-sidecar.exe'
$cp = "@$W/cp.args"
$flags = @('-Dapi.version=1.44','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',$cp)
javac -proc:none $cp -d $W "$p/BrokerFixture.java" "$p/CustodyRate.java" "$p/RateProbe.java" "$p/CrashProbe.java" "$p/ReductionProbe.java" "$p/ContextProbe.java" "$r/StateCost.java" "$r/ArchiveGate.java" "$r/RestartGate.java"
java @flags ArchiveGate
java @flags RestartGate
java @flags BrokerFixture "$p/oracle.py" $exe
java @flags com.marketdata.rustsidecar.nativefeed.CrashProbe "$W/cp.args"
java @flags com.marketdata.rustsidecar.nativefeed.ReductionProbe
java @flags com.marketdata.rustsidecar.nativefeed.ContextProbe
java @flags com.marketdata.rustsidecar.nativefeed.CustodyRate
java @flags com.marketdata.observation.RateProbe
python "$p/lifecycle.py" "$W/cp.args"
```

ArchiveGate starts disposable Kafka and invokes mvn -o -f flink-datalake/pom.xml -Dmbdc.archive.kafka-test=true with its loopback bootstrap and test goal. Follow the historical R2 reproduction notes for GoldenExport and the isolated QFAE reader. Check observations against observed.txt, compare testcase occurrences and investigate deviations. Measure timing again on quiet hardware. No fixed performance acceptance is implied.

Rollback by fencing experimental intake, preserving all captures, Kafka evidence, DB records and offsets and disabling both optional switches. Confirm no consumer is still progressing, preserve the pinned versions and investigate pending records before any authorized version rollback. Pair Java and Rust binaries. Leave V53 and historical migration checksums intact. Use a reviewed forward Git revert on main if source reversal is separately authorized. Never automatically feed v3 evidence to a v2 sidecar.
