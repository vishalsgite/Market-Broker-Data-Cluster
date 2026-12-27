# Focused wire probes

Use a fresh PowerShell process, JDK 21, Git, tar and an offline Maven cache for the verified MBDC revision. Set `$repo` to the MBDC checkout and `$extra` to this directory. Run with outbound connectivity blocked except loopback. The commands export only the committed Maven sources into a new temporary directory. The fixture HTTP builder routes all WebSockets to local peers. Test credentials are synthetic. No broker authentication or BSS process is needed here.

OpsDiagnostic and DepthTierProbe ran separately in a disposable compiled tree via `javac` and `surefire:test`. The two extra helper files in those runs differed minimally from DhanRig and DhanWireTest. The patch recreates the exact variants on copies under new names. Both reconstructed files were compared to the executed inputs. These commands add the initial Maven compilation for a clean reproduction.

```powershell
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path -LiteralPath $repo).Path
$extra = (Resolve-Path -LiteralPath $extra).Path
$keep = 'Path','ComSpec','SystemRoot','SystemDrive','windir','USERPROFILE','HOME','APPDATA','LOCALAPPDATA','TEMP','TMP','HOMEDRIVE','HOMEPATH','ProgramFiles','ProgramFiles(x86)','ProgramData','CommonProgramFiles','NUMBER_OF_PROCESSORS','PROCESSOR_ARCHITECTURE','OS','PATHEXT','JAVA_HOME','MAVEN_HOME','M2_HOME','USERNAME','COMPUTERNAME','PUBLIC'
foreach ($name in (Get-ChildItem Env: -Name)) {
    if ($name -notin $keep) { [Environment]::SetEnvironmentVariable($name,$null,'Process') }
}
$work = Join-Path ([IO.Path]::GetTempPath()) ('wire-' + [guid]::NewGuid())
New-Item -Path $work -ItemType Directory | Out-Null
Set-Location -LiteralPath $work
git -C $repo -c core.autocrlf=false archive --format=tar "--output=$work/inputs.tar" HEAD -- pom.xml src
if ($LASTEXITCODE) { throw 'Export failed' }
tar -xf inputs.tar
if ($LASTEXITCODE) { throw 'Extraction failed' }
$tests = 'src/test/java/com/marketdata'
Copy-Item -LiteralPath "$tests/dhan/DhanRig.java" -Destination "$tests/dhan/OpsRig.java"
Copy-Item -LiteralPath "$tests/dhan/DhanWireTest.java" -Destination "$tests/dhan/DepthTierProbe.java"
Copy-Item -LiteralPath "$extra/OpsDiagnostic.java","$extra/KiteProbe.java" -Destination "$tests/dhan/"
Copy-Item -LiteralPath "$extra/DenialProbe.java" -Destination "$tests/historical/dhan/"
$patch = [IO.File]::ReadAllText("$extra/fixture-deltas.patch").Replace("`r`n","`n")
[IO.File]::WriteAllText("$work/fixture.patch",$patch,[Text.UTF8Encoding]::new($false))
git apply --no-index --check fixture.patch
if ($LASTEXITCODE) { throw 'Patch does not match this revision' }
git apply --no-index fixture.patch
if ($LASTEXITCODE) { throw 'Fixture reconstruction failed' }
$env:MAVEN_OPTS = '-Xmx240m'
$flags = @('-o','-DargLine=-Xmx260m -Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC','-Dmbdc.recovery.kafka-test=true','-Disolated.test.infrastructure=true')
mvn @flags test-compile
if ($LASTEXITCODE) { throw 'Compile failed' }
foreach ($suite in 'OpsDiagnostic','DepthTierProbe#specialistSidesReplaceIndependentlyOnRealTransport','DhanProductTest,DhanEntitlementTest','KiteQuoteSnapshotControllerTest') {
    mvn @flags "-Dtest=$suite" surefire:test
    if ($LASTEXITCODE) { throw "Failed $suite" }
}
$xml = [xml](Get-Content -Raw -LiteralPath 'target/surefire-reports/TEST-com.marketdata.dhan.OpsDiagnostic.xml')
$cp = ($xml.testsuite.properties.property | Where-Object { $_.name -eq 'surefire.test.class.path' }).value
if (-not $cp) { throw 'Missing Surefire classpath' }
[IO.File]::WriteAllText("$work/jvm.args",'-cp "' + $cp.Replace('\','/') + '"',[Text.UTF8Encoding]::new($false))
java -Xmx130m "@jvm.args" com.marketdata.dhan.KiteProbe
if ($LASTEXITCODE) { throw 'Link probe failed' }
[IO.File]::AppendAllText("$work/jvm.args",' -Xmx48m')
java "@jvm.args" com.marketdata.historical.dhan.DenialProbe "@jvm.args"
if ($LASTEXITCODE) { throw 'Denial probe failed' }
```

## Evidence boundaries

- **SUB-04/05/12/14/17/18 and REC-11/12/13/14.** OpsDiagnostic.exercise passed. Two ordinary JDK sockets, a real connection manager and disposable PostgreSQL saw one idempotent removal and re-add of 31. Spot moved 25000 ? 25050 ? 25000 ? 25200. A split old CE price 99 completed after removal and was quarantined. Key 33 retained 16. Silent put 32 and unknown key 777 were separately visible. After abrupt TCP loss and a clean close, each replacement requested exactly 21,39,40. A direct delayed invocation of the previous JDK listener with 81 left 32 unchanged. The independent socket reached 102. Reason 805 suspended with three assignments retained. An operator reconnect restored the keys and received 35. Reason 806 withheld access while login remained valid. SQL observed ten prices, two quarantines and two controls. Heartbeat monitoring is substituted, so use separate idle-timeout tests for REC-12. Socket restoration does not imply historical continuity.
- **DEP-14.** DepthTierProbe passed. Equity 11 retained the exact 20 bids and 20 asks after the ordinary channel delivered FULL 5+5. The test waits for the FULL SQL commit before comparing the specialist book.
- **REST.** The permanent DhanProductTest and DhanEntitlementTest cover request scope, malformed and sparse payloads, denied data access, family throttling and independent history. KiteQuoteSnapshotControllerTest passed 4/4 after a DISPATCHED fixture reproduced 503 instead of 200. KiteProbe prints ACTIVE true, DISPATCHED true and PENDING_ADD false. Before correction it printed DISPATCHED false. This last check uses a real HybridSources and isolated repository and socket substitutes.
- **BSS-WS-11 boundary.** DenialProbe passed in two JVMs with synthetic STATIC sessions. A parsed 806 denied the receiver. The other JVM remained authorized locally until its own historical DH-902. Intraday and rolling attempts made exactly one fixture call. Neither login was rejected. DhanAuthServiceImpl.dataDenial is process memory. No entitlement report is sent through the BSS token rejection API. Stop affected Dhan workers together, verify access and restart approved roles deliberately. Rotation alone cannot re-enable a denied process. A restart forgets its latch. See the main managed DhanAcquisitionTest and HybridGatewayTest separately for BSS and independent Kite continuity.

## REST-24 and AUTH-15 supplemental check

In the disposable tree prepared above with `$extra`, `$tests`, `$flags` and `jvm.args` still available, run the following. The measured execution used the isolated compiled MBDC classes, the same probe sources, and a single Java process with 212 MiB heap. The JDK log option is for the broker-free HTTP-only fixture. Never enable it on real WebSocket upgrade URLs.

```powershell
Copy-Item -LiteralPath "$extra/SupplementProbe.java" -Destination "$tests/dhan/"
Copy-Item -LiteralPath "$extra/HistoryMonitor.java" -Destination "$tests/historical/dhan/"
mvn @flags test-compile
if ($LASTEXITCODE) { throw 'Supplement compilation failed' }
java "@jvm.args" -Xmx212m "-XX:ActiveProcessorCount=2" "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" "-Djdk.httpclient.HttpClient.log=requests" com.marketdata.dhan.SupplementProbe
if ($LASTEXITCODE) { throw 'Supplement failed' }
```

Dhan requested CO, RATIOS and SHP for NSE_EQ 11. Two invented company snapshots represent the same reporting period. The test checks the supplied JSON without assigning broker field units. The cursor returned the original snapshot, then the revised snapshot, both also present in committed Kafka. Filtering the retained records by the first receipt exposed only the earlier holdings. There is no claim of a historical provider as-of endpoint.

Two separate HTTP 401 responses echoed the synthetic token inside the error body. JDK REST request logging remained enabled, header tracing disabled. A positive control proved the marker detector worked. The final probe found zero marker matches in captured logs, exception chains, reported diagnostics, two observed meter definitions, recorded SQL evidence, original byte columns or either committed Kafka event. The failing REST requests produced no additional outbox event. This does not certify deployment-specific proxy, debug or external logging configurations.
