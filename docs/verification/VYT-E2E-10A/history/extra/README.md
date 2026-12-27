# Supplementary MBDC checks

Use a new disposable test folder on Windows with the probe files under `extra` and MBDC sources under `candidate`. The project copy must contain the original docs, scripts and Rust workspace. Keep it outside the real checkout. Run from `candidate` after the main gated tests have generated its Surefire reports, with only disposable test configuration, no credentials, no broker egress and Windows PowerShell 5.1. Use the retained Java 21, offline Maven and Rust tools. Check every command exit status. All scratch data goes into the disposable tree.

```powershell
python ../extra/prepare.py java
javac -encoding UTF-8 -d .. "@../cp.args" ../ArchiveGate.java
python ../extra/make_bridge.py
javac -encoding UTF-8 -d .. "@../cp.args" ../HistoricalChecks.java ../RelativeChecks.java ../extra/LedgerBridge.java
java -Xmx410m "-Duser.timezone=UTC" "@../cp.args" com.marketdata.historical.archive.LedgerBridge
```

This dispatches the existing fixtures through embedded Kafka. Processor tests and independent checks run with the following commands.

```powershell
$checks=@('instrument.parser.RosterChecks','historical.dhan.BoundaryChecks','historical.dhan.SegmentHistory',
          'common.time.TemporalChecks','dhan.EligibilityChecks','historical.archive.BrokerRevision',
          'historical.archive.BrokerEvidence','historical.archive.DualCharts','historical.coverage.BackfillReplay',
          'historical.coverage.CorporateAndCandle','historical.archive.BulkInterrupted',
          'rustsidecar.nativefeed.NativeRestore','rustsidecar.nativefeed.NativeRotate')
foreach ($test in $checks) {
  $name=$test.Split('.')[-1]
  javac -encoding UTF-8 -d .. "@../cp.args" "../extra/$name.java"
  if ($LASTEXITCODE) {throw $test}
  java -Xmx192m "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" "@../cp.args" "com.marketdata.$test"
  if ($LASTEXITCODE) {throw $test}
}
```

Run the Flink gate in the disposable project. It rebuilds that copy's Flink module. RollingRead uses the committed bytes saved by LedgerBridge. Its Iceberg append is a fixture boundary. The separate gate exercises the real archive job.

```powershell
java -Xmx1400m "-Dapi.version=1.44" "-Djava.net.preferIPv4Stack=true" "-Duser.timezone=UTC" "@../cp.args" com.marketdata.historical.archive.ArchiveGate ../cp.args
python ../extra/prepare.py flink
javac -d .. "@../flink.args" ../extra/RollingRead.java ../extra/LakeIntegrity.java
java -Xmx320m --add-opens=java.base/java.nio=ALL-UNNAMED "@../flink.args" com.marketdata.datalake.job.RollingRead
java -Xmx320m --add-opens=java.base/java.nio=ALL-UNNAMED "@../flink.args" com.marketdata.datalake.job.LakeIntegrity
```

For native parity and orphan fencing use the existing synthetic linked inputs. ShadowRestart halts only its child JVM, verifies the orphan's executable and removes its isolated retired process. The supervisor must get a new mapping acknowledgement. This check does not confer market authority.

```powershell
cargo build --manifest-path rust/Cargo.toml --locked --offline -p sidecar
Copy-Item -LiteralPath rust/target/debug/rust-sidecar.exe -Destination ../rust-sidecar.exe
$legacy='docs/verification/VYT-E2E-02A.2e'
javac -d .. "@../cp.args" "$legacy/probes/ShadowFields.java" ../extra/ShadowParity.java ../extra/ShadowRestart.java
java -Xmx410m "-Djava.net.preferIPv4Stack=true" "-Duser.timezone=UTC" "@../cp.args" com.marketdata.rustsidecar.nativefeed.ShadowFields ../native10-data "$legacy/logs/linked.txt" *> ../native10.log
python ../extra/prepare.py native
java -Xmx192m "@../cp.args" com.marketdata.rustsidecar.nativefeed.ShadowParity
java -Xmx192m "@../cp.args" com.marketdata.rustsidecar.mapping.ShadowRestart
```

prepare.py adapts the older native oracle assertion to the required positive CreateTime and the older archive probe to the producer-record overload and current candle-scope header. Never use optimized Python with asserts disabled.

## REC-25 retained evidence

From the MBDC checkout run `python path/to/extra/receipt_incidents.py`. An optional second command-line argument gives the audit-output root for additional checks of the original local files. The script reads the original records only. It uses LF-normalized text for the archived SHA-256 checks and verifies the historical fixture sources with git show when running inside the real repository. The 236 missing positions in syncLong1-2 remain unresolved. The three unconfirmed submissions in the separate R2 crash fixture have no demonstrated cross-incident link. No recovery or combined count is inferred.
