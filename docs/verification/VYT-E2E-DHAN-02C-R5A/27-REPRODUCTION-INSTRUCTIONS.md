# Independent reproduction

Use the published R5A evidence commit for offline verification and isolated fixture execution. The previous package must be verified from its own commit. Python 3.12 and Git suffice for the offline verifier. LF-normalized checksums cover build inputs and files in this package except the checksum manifest. Report 26 lists implementation changes and their hashes. No verification mode starts services.

~~~powershell
$d='docs/verification/VYT-E2E-DHAN-02C-R5A'
python "$d/verify.py" integrity
python "$d/verify.py" qualification
~~~

A consistent record returns zero from integrity. Qualification exits 2 on any required timing or backlog failure. If numerical checks pass but broader prerequisites remain blocked, it exits 3. A source, data or assertion mismatch is a separate error. Review the numerical and deployment verdicts separately.

## Runtime

Use Java 21, Maven 3.9.12, Cargo and Rust 1.100.0 on an isolated Windows host with Docker Desktop, TimescaleDB HA pg16, PostgreSQL and Redis images, embedded KRaft and cached dependencies. No live provider, broker authentication or production resources. Follow [R4.2](../VYT-E2E-DHAN-02C-R4.2/23-REPRODUCTION-INSTRUCTIONS.md) and [R4.1](../VYT-E2E-DHAN-02C-R4.1/23-REPRODUCTION-INSTRUCTIONS.md) for clean environment, test classpath, gated main, ArchiveGate, RestartGate, Rust checks and all supplemental interruption, semantics, numerical, Spring and QFAE probes. Use a new writable directory W first on the external test classpath. Keep the driver output outside the checkout. For PreviousOwner compile and execute on a disposable R4.2 materialization with its own classpath. Do not point these fixtures at a real database.

~~~powershell
$old='docs/verification/VYT-E2E-DHAN-02C'
$pkg='com.marketdata.rustsidecar.nativefeed'
$own='com.marketdata.connectivity.ownership'
$cp="@$W/cp.args"
mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify
javac -proc:none $cp -d $W "$old-R2/probes/OpenLoop.java" "$old-R4/probes/RecoveryProof.java" "$d/probes/Handover.java" "$d/probes/CommitOutcome.java" "$d/probes/TimedPath.java" src/test/java/com/marketdata/rustsidecar/nativefeed/Cutoff.java
java "-Djava.net.preferIPv4Stack=true" "-Duser.timezone=UTC" $cp "$own.CommitOutcome"
java -Xmx1400m "-Djava.net.preferIPv4Stack=true" "-Duser.timezone=UTC" $cp "$pkg.Handover"
python "$d/probes/containers.py" "$W/cp.args"
~~~

containers.py uses pre-existing postgres:16-alpine and eclipse-temurin:21-jre images, a fresh internal Docker network without host ports and only disposable fixtures. Its three Java processes race and rejoin using test barriers. Never substitute an existing network or database. CommitOutcome loses a JDBC response after physical commit. Handover uses the release sidecar and deliberately allows an authorized publication to finish late. The driver indexes two initial offers as 2 and 3. Follow obligations.csv for the remaining 100 offers including the ten synthetic resubmissions. No claim of a continuously paced market during this barrier experiment.

## Timed runs

Use the exact source and a dedicated LF-verified materialization with matching classpath and compiled sidecar. The driver executes the real registration check every five seconds, including during timed load. Keep prior host data and all failures. Execute sequentially in Windows PowerShell 5.1, using UTF16 redirection. In a separate observer console run the first command with identical W and rows. This only samples the fixture process tree. Do not run builds during this measurement.

~~~powershell
$rows=Import-Csv "$d/commands.csv"
& "$d/probes/Watch.ps1" -Directory $W -Runs $rows.process *> "$W/monitor0.log"
~~~

~~~powershell
foreach($row in $rows) {
    $n=$row.process
    & "$d/probes/Conditions.ps1" -Run $n > "$W/$n.host"
    $flags=@('-Xmx1400m','-Dgrouped=true','-Ddefer=true','-Drecords=32','-Dcapacity=512','-DwaitMicros=22000','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',"-Dout=$W/$n")
    if($row.durable -eq '1') { $flags+='-DsyncDb=true' }
    $series=$row.args.Split(' ')
    java @flags $cp "$pkg.TimedPath" @series *> "$W/$n.log"
    if($LASTEXITCODE) { throw $n }
}
python "$d/probes/assemble.py" $W "$W/new-results"
~~~

Compare capacity.csv and the individual interval files. Parse CLAIM and OBSERVE entries from the fixture logs for coordination.csv. Keep each numeric value in nanoseconds for the proposed 250 ms deadline. See method.md and the R4.2 exclusive schedule oracle. No warmup qualifies as opening. Keep storage and host conditions visible. Disk use, database sync settings and IPC timing are specific to these fixtures.

## Paced transfer

Include probes/PacedTransfer.java in the same javac call as Handover. Run java -Xmx1400m -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC with the same classpath and main com.marketdata.rustsidecar.nativefeed.PacedTransfer. Capture PACED and TRANSFER lines. The addresses are the disposable loopback broker and database only. The owner change is triggered by offer index 400. The measured number of withheld offers can vary.
