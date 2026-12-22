# Reproduction and rollback

Run python docs/verification/VYT-E2E-DHAN-02C-R4.1/verify.py from the exact evidence commit with Git and Python 3.12. This offline command checks normalized input and evidence hashes, ancestry, paths, test occurrence retention and the numerical gates from recorded rows. A zero exit means the evidence is consistent. Read the separate FAILED and unverified lines. No live execution is inferred.

## Runtime reproduction

Use isolated disposable directories, no credentials, a clean OS-only environment, Windows Java 21.0.9, Maven 3.9.12, Git 2.46.2, Cargo and Rust 1.100.0, local cached dependencies, Docker and the R4 [runtime procedure](../VYT-E2E-DHAN-02C-R4/18-REPRODUCTION-INSTRUCTIONS.md). Keep the isolated PostgreSQL, TimescaleDB HA pg16, Redis and Kafka fixtures. Follow the linked 02C procedure for the external test classpath argument file and standalone gated ArchiveGate and RestartGate. Use separate argument files per source copy with the fixture's external compiled probes first. Never target an existing spool. All short and full jobs used synthetic input.

~~~powershell
$d = 'docs/verification/VYT-E2E-DHAN-02C-R4.1'
$pkg = 'com.marketdata.rustsidecar.nativefeed'
Push-Location rust
cargo build --offline --locked -p sidecar --release
cargo build --offline --locked -p sidecar
cargo test --locked --offline --workspace
cargo fmt --all -- --check
rustfmt --edition 2021 --check sidecar/src/evidence.rs
cargo clippy --offline --locked --workspace --all-targets
Pop-Location
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
$cp = "@$W/cp.args"
$flags = @('-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',$cp)
java @flags "$pkg.OwnershipReviewTest"
java @flags "$pkg.TransitionTape"
javac -proc:none $cp -d $W docs/verification/VYT-E2E-DHAN-02C-R2/probes/OpenLoop.java "$d/probes/SocketTrial.java"
$load = @('-Xmx1400m','-Dgrouped=true','-Ddefer=true','-Drecords=32','-Dcapacity=512','-DwaitMicros=22000')
java @load "-Dout=$W/long" @flags "$pkg.SocketTrial" 48 warm/500/5/1 mixed/1030/900/1
~~~

For the full matrix substitute the argument sets in commands.csv. Give each fresh process a unique external output prefix. Include -DsyncDb=true for syncdb, and use -XX:StartFlightRecording=filename=sample.jfr,settings=profile for the profiled controls. Use probes/Host.ps1 before each invocation and probes/Watch.ps1 with the external log directory and process run names to record the controlled jobs. Organize per-run logs outside Git. For each LOAD line retain its INGRESS, STORE, LOCAL, STAGES, COST, DETAIL where present, LAG, SCOPE and DIST lines. misses.csv concatenates each driver CSV with its run ID. The first warm segment has index 1. Zero submissions and untracked gap on A indicate unavailable R3 metrics. Colon-separated Java classpaths apply inside Linux.

For A and B materialize the R3 and R4 pins from report 02 separately with git archive in tar format. Verify each original inputs.sha256. Use mvn -o test-compile and the corresponding release build. Compile only the comparison probe against that revision's classpath. The R4 counterexample uses the standalone OwnershipReviewTest source from this revision compiled into a separate test directory on the unmodified R4 classes. Pass red as its only argument. It records baseline outcomes instead of requiring the corrected ones. Keep LeaseRecoveryTest on the new code only. For Linux mount Java classes and jars using the names and hashes in linux-jars.csv. The test launches real java subprocesses inside the container.

~~~text
docker run --rm --network none --read-only --tmpfs /tmp:rw,size=128m -v TEST_CLASSES:/test:ro -v MAIN_CLASSES:/main:ro -v JARS:/libtest:ro eclipse-temurin:21-jre java -cp "/test:/main:/libtest/*" com.marketdata.rustsidecar.nativefeed.OwnershipReviewTest
~~~

Replace uppercase mount sources with disposable absolute directories. Image ID sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b, Linux amd64 JRE 21.0.13.1. Append red for B. Use a new directory per process experiment. A child halt with code 19 is intentional.

Rerun the linked R4 interruption probes against the same source, compiling RecoveryProof before PartialWrite or together. Run the previous OrderProof, R2 BacklogProbe, R1 receipt, storage and routing probes, 02C oracle, lifecycle, Spring, crash and reduction probes. Compare interruptions.txt and observed.txt. Historical QFAE and Sentinel checks used read-only copied classes and the existing 02A compatibility harness. No service changes or external broker are needed.

## Attempts and static checks

* First instrumental launch profile0 stopped before offers with SocketTrial missing from its classpath. Compiling the harness into that external directory fixed it. The first PartialWrite compilation lacked RecoveryProof. Both setup failures were corrected without production changes. The historical R4 counterexamples and the cold opening failure remain recorded.
* Profile1 preceded read and SQL changes. Profile2 preceded final minor accounting and test changes. They are descriptive development observations without independent release pins. Restrict direct source comparisons to A, B and C. Initial short controls preceded the extra generator branches and sync switch. They use the same balanced and hot path. No raw JFR, machine paths, executables or build directories are published.
* Focused runs passed 75, 25 and 19 cases on successive iterations. The clean main build passed 1,198 in 200 classes. Gated Flink passed 103 in 16 classes. Rust passed 120. No missing, skipped, ignored, zero-execution Java suites, errors or failures in the final inventories. The workspace format check still exits 1 with output identical to R4. evidence.rs passed rustfmt. Clippy exited 0 with no new warning lines against the R4 log. No Rust source or dependency changed.

## Rollback

Fence and stop acquisition first. Preserve the entire spool, witnesses, diagnostics, Kafka retention and SQL evidence. Resolve pending custody and archive the incident per report 06. Revert using a reviewed forward commit with activation fenced. Older software is unsafe for continued operation on the same directory because it can clear another execution's interval. Never roll back by removing markers, resetting offsets or rewriting history.
