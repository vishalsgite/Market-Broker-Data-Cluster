# Reproduction

Use the exact R4.2 evidence commit. From the repository root use Python 3 and Git. Neither offline mode starts services. Integrity validates source, checksums, retained identities, results, effective database settings, workload inventory, transaction batches, schedules, scopes, lag and miss coordinates. Qualification runs the same checks and exits 2 for mandatory timing failures. A failed integrity check is a separate error.

~~~powershell
$d='docs/verification/VYT-E2E-DHAN-02C-R4.2'
python "$d/verify.py" integrity
python "$d/verify.py" qualification
~~~

Use isolated resources only. Follow [R4.1](../VYT-E2E-DHAN-02C-R4.1/23-REPRODUCTION-INSTRUCTIONS.md) for the Windows Java 21 toolchain, full gated Maven commands, Flink, Docker, Rust builds and classpath. Repeat the supplemental interruption, storage, Kafka and semantic probes from its linked procedures. Use a fresh writable external output directory W first on the test runtime classpath. The candidate driver uses the checked out test class Cutoff and OpenLoop from R2. Run each row once in file order, without concurrent builds. PowerShell 5.1 redirection creates UTF16 logs.

~~~powershell
$pkg='com.marketdata.rustsidecar.nativefeed'
javac -proc:none "@$W/cp.args" -d $W docs/verification/VYT-E2E-DHAN-02C-R2/probes/OpenLoop.java "$d/probes/TimedPath.java" src/test/java/com/marketdata/rustsidecar/nativefeed/Cutoff.java
$runs = Import-Csv "$d/commands.csv"
foreach($row in $runs) {
    $name=$row.process
    & "$d/probes/Conditions.ps1" -Run $name > "$W/$name.host"
    $opts=@('-Xmx1400m','-Dgrouped=true','-Ddefer=true','-Drecords=32','-Dcapacity=512','-DwaitMicros=22000','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',"-Dout=$W/$name")
    if($row.durable -eq '1') { $opts+='-DsyncDb=true' }
    $spec=$row.args.Split(' ')
    java @opts "@$W/cp.args" "$pkg.TimedPath" @spec *> "$W/$name.log"
    if($LASTEXITCODE) { throw $name }
}
$names=$runs.process
python "$d/probes/assemble.py" $W "$W/new-results" @names
~~~

Assembly requires a nonexistent output directory. Never replace the published results. For the baseline repeat the R4.1 SocketTrial burst command on its recorded revision three times with fresh processes and record JFR on the third. For the separate diagnostic control compile TimedPath and Cutoff against those classes. The screen was an intermediate development measurement. Keep both outside the mandatory series. See method.md for settings, deadlines and platform limitations. Revert through reviewed follow-up commits with acquisition stopped. No schema rollback is needed.
