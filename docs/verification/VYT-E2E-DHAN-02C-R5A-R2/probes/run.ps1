# From the MBDC root, Windows PowerShell 5.1, isolated test environment only.
param([Parameter(Mandatory=$true)][ValidatePattern('^[a-zA-Z][a-zA-Z0-9]+$')][string]$Stage,[Parameter(Mandatory=$true)][string]$Work)
$ErrorActionPreference='Stop'
$c=(Resolve-Path -LiteralPath $Work).Path
if (Test-Path "$c/$Stage.log") {throw "Preserve previous results. Use a new scratch folder."}
if ((git remote get-url origin) -notmatch 'vishalsgite/Market-Broker-Data-Cluster(\.git)?$') {throw "Check repository"}
Add-Type -AssemblyName System.Windows.Forms
$power=[System.Windows.Forms.SystemInformation]::PowerStatus
Write-Output "$($power.PowerLineStatus) $($power.BatteryLifePercent)"
if("$($power.PowerLineStatus)" -ne "Online" -or (Get-PSDrive C).Free -lt 6GB){exit 89}
$keep=@('Path','ComSpec','SystemRoot','SystemDrive','windir','USERPROFILE','HOME','APPDATA','LOCALAPPDATA','TEMP','TMP','HOMEDRIVE','HOMEPATH','ProgramFiles','ProgramFiles(x86)','ProgramData','CommonProgramFiles','NUMBER_OF_PROCESSORS','PROCESSOR_ARCHITECTURE','OS','PATHEXT','JAVA_HOME','MAVEN_HOME','M2_HOME','USERNAME','COMPUTERNAME','PUBLIC')
foreach ($key in (Get-ChildItem Env: -Name)) {if ($key -notin $keep) { [Environment]::SetEnvironmentVariable($key,$null,'Process') }}
$e='docs/verification/VYT-E2E-DHAN-02C'
$d="$e-R5A-R2"
$cp="@$c/cp.args"
$flags=@('-Xmx1400m','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC','-Dapi.version=1.44',$cp)
$pkg='com.marketdata.rustsidecar.nativefeed'
$own='com.marketdata.connectivity.ownership'
$ErrorActionPreference='Continue'
switch -CaseSensitive ($Stage) {
    'release' {
        Set-Location rust;
         cargo build --offline --locked -p sidecar --release *> "$c/release.log"
    }
    'debug' {
        Set-Location rust;
         cargo build --offline --locked -p sidecar *> "$c/debug.log"
    }
    'native' {
        Set-Location rust;
         cargo test --locked --offline --workspace *> "$c/native.log"
    }
    'fmt' {
        Set-Location rust;
         cargo fmt --all -- --check *> "$c/fmt.log"
    }
    'clippy' {
        Set-Location rust;
         cargo clippy --offline --locked --workspace --all-targets *> "$c/clippy.log"
    }
    'flink' {
        java @flags ArchiveGate *> "$c/flink.log"
    }
    'redis' {
        java @flags RestartGate *> "$c/redis.log"
    }
    'consumer' {
        java @flags ConsumerCheck *> "$c/consumer.log"
    }
    'crash' {
        java @flags "$pkg.CrashProbe" "$c/cp.args" *> "$c/crash.log"
    }
    'reduce' {
        java @flags "$pkg.ReductionProbe" *> "$c/reduce.log"
    }
    'context2' {
        java @flags "$pkg.ContextProbe" *> "$c/context2.log"
    }
    'truth' {
        java @flags "$pkg.RoutePolicy" *> "$c/truth.log"
    }
    'storage' {
        java @flags "$pkg.StorageFault" *> "$c/storage.log"
    }
    'back' {
        java @flags "$pkg.BacklogProbe" "$c/cp.args" *> "$c/back.log"
    }
    'finalpair' {
        java @flags "$pkg.OrderProof" "$c/cp.args" *> "$c/finalpair.log"
    }
    'cutsFinal' {
        java @flags "$pkg.Boundaries" "$c/cp.args" *> "$c/cutsFinal.log"
    }
    'restoreFinal' {
        java @flags "$pkg.RecoveryProof" "$c/cp.args" *> "$c/restoreFinal.log"
    }
    'partialFinal' {
        java @flags "$pkg.PartialWrite" "$c/cp.args" *> "$c/partialFinal.log"
    }
    'compoundFinal' {
        java @flags "$pkg.Combined" *> "$c/compoundFinal.log"
    }
    'overlapFinal' {
        java @flags "$pkg.ProducerLoss" *> "$c/overlapFinal.log"
    }
    'handover' {
        java @flags "$pkg.Handover" *> "$c/handover.log"
    }
    'paced' {
        java @flags "$pkg.PacedTransfer" *> "$c/paced.log"
    }
    'restartFinal' {
        java @flags "$pkg.RestartMarket" "$c/cp.args" *> "$c/restartFinal.log"
    }
    'lost' {
        java @flags "$own.CommitOutcome" *> "$c/lost.log"
    }
    'containersWithTiming' {
        python "$e-R5A-R1/probes/containers.py" "$c/cp.args" *> "$c/containersWithTiming.log"
    }
    'life' {
        python "$e/probes/lifecycle.py" "$c/cp.args" *> "$c/life.log"
    }
    'v3' {
        python -B "$e-R1/probes/corpus.py" (Resolve-Path rust/target/debug/rust-sidecar.exe).Path "$c/receipts.jsonl" *> "$c/v3.log"
    }
    'semantic' {
        java @flags "$pkg.ReceiptCost" "$c/receipts.jsonl" *> "$c/semantic.log"
    }
    'inline' {
        java @flags "$pkg.DemandProbe" *> "$c/inline.log"
    }
    'quoteFields' {
        java @flags "$own.KiteRoute" "$d/probes/golden.csv" *> "$c/quoteFields.log"
    }
    'compiled' {
        $a="docs/verification/VYT-E2E-DHAN-02AB-R2/probes";
        $q=Get-ChildItem -Path ../Quantitative-Financial-Analytics-Engine/src/main/java -File -Recurse | Where-Object { $_.Name -in @("IncomingMarketEvent.java","NormalizedTickDeserializer.java") } | Select-Object -ExpandProperty FullName;
         if($q.Count -ne 2){throw "QFAE source scope"};
        javac -proc:none $cp -d $c @q "$a/ConsumerCheck.java" "$a/ArchiveGate.java" "$a/RestartGate.java" "$e/probes/CrashProbe.java" "$e/probes/ReductionProbe.java" "$e/probes/ContextProbe.java" "$e/probes/CustodyRate.java" "$e/probes/BrokerFixture.java" "$e-R1/probes/ReceiptCost.java" "$e-R1/probes/StorageFault.java" "$e-R1/probes/RoutePolicy.java" "$e-R2/probes/OpenLoop.java" "$e-R2/probes/BacklogProbe.java" "$e-R3/probes/OrderProof.java" "$e-R4/probes/Boundaries.java" "$e-R4/probes/RecoveryProof.java" "$e-R4/probes/Combined.java" "$e-R4/probes/PartialWrite.java" "$e-R4/probes/ProducerLoss.java" "$e-R5A/probes/Handover.java" "$e-R5A/probes/PacedTransfer.java" "$e-R5A/probes/CommitOutcome.java" "$e-R5A-R1/probes/RestartMarket.java" "$e-R5A-R1/probes/PathProfile.java" src/test/java/com/marketdata/rustsidecar/nativefeed/Cutoff.java "$d/probes/TimedPath.java" "$d/probes/GoldRun.java" "$d/probes/DemandProbe.java" "$d/probes/KiteRoute.java" *> "$c/compiled.log"
    }
    'final' {
        mvn -o "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" clean verify *> "$c/final.log"
    }
    'golden' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=true" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/golden" "$pkg.TimedPath" 48 golden *> "$c/golden.log"
    }
    'pressure' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=true" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/pressure" "-DabruptEnd=true" "$pkg.TimedPath" 48 stall/1030/12/1 *> "$c/pressure.log"
    }
    'link' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=true" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/link" "$pkg.TimedPath" 48 reconnect/700/30/1 *> "$c/link.log"
    }
    'flow300' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=false" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/flow300" "$pkg.TimedPath" 48 mixed/300/60/1 *> "$c/flow300.log"
    }
    'flow700' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=false" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/flow700" "$pkg.TimedPath" 48 mixed/700/60/1 *> "$c/flow700.log"
    }
    'flow1000' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=false" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/flow1000" "$pkg.TimedPath" 48 mixed/1000/120/1 *> "$c/flow1000.log"
    }
    'flow1030' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=false" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/flow1030" "$pkg.TimedPath" 48 mixed/1030/120/1 *> "$c/flow1030.log"
    }
    'sync300' {
        java @flags "-Dgrouped=true" "-Ddefer=true" "-Drecords=32" "-Dcapacity=512" "-DwaitMicros=22000" "-DsyncDb=true" "-Dgolden=$d/probes/golden.csv" "-Dout=$c/sync300" "$pkg.TimedPath" 48 mixed/1030/300/1 *> "$c/sync300.log"
    }
    default {throw "Unknown stage"}
}
$code=$LASTEXITCODE
if ($code -ne 0) {exit $code}
switch -CaseSensitive ($Stage) {
    'golden' {
        $roster=(Select-String -Path "$c/golden.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/golden" golden 0 0 $roster *> "$c/goldenFields.log"
        exit $LASTEXITCODE
    }
    'pressure' {
        $roster=(Select-String -Path "$c/pressure.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/pressure" stall 1030 12 $roster *> "$c/pressureFields.log"
        exit $LASTEXITCODE
    }
    'link' {
        $roster=(Select-String -Path "$c/link.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/link" reconnect 700 30 $roster *> "$c/linkFields.log"
        exit $LASTEXITCODE
    }
    'flow300' {
        $roster=(Select-String -Path "$c/flow300.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/flow300" mixed 300 60 $roster *> "$c/flow300Fields.log"
        exit $LASTEXITCODE
    }
    'flow700' {
        $roster=(Select-String -Path "$c/flow700.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/flow700" mixed 700 60 $roster *> "$c/flow700Fields.log"
        exit $LASTEXITCODE
    }
    'flow1000' {
        $roster=(Select-String -Path "$c/flow1000.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/flow1000" mixed 1000 120 $roster *> "$c/flow1000Fields.log"
        exit $LASTEXITCODE
    }
    'flow1030' {
        $roster=(Select-String -Path "$c/flow1030.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/flow1030" mixed 1030 120 $roster *> "$c/flow1030Fields.log"
        exit $LASTEXITCODE
    }
    'sync300' {
        $roster=(Select-String -Path "$c/sync300.log" -Pattern "^ROSTER (.+)$").Matches[0].Groups[1].Value
        python -B "$d/probes/oracle.py" "$c/sync300" mixed 1030 300 $roster *> "$c/sync300Fields.log"
        exit $LASTEXITCODE
    }
}
