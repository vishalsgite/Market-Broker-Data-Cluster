# From the MBDC root, Windows PowerShell 5.1, isolated test environment only.
param([string]$Tests,[Parameter(Mandatory=$true)][ValidatePattern('^[a-zA-Z][a-zA-Z0-9]+$')][string]$Stage,[Parameter(Mandatory=$true)][string]$Work)
$ErrorActionPreference='Stop'
$c=(Resolve-Path -LiteralPath $Work).Path
if (Test-Path "$c/$Stage.log") {throw "Preserve previous results. Use a new scratch folder."}
if ((git remote get-url origin) -notmatch 'vishalsgite/Market-Broker-Data-Cluster(\.git)?$') {throw "Check repository"}
Add-Type -AssemblyName System.Windows.Forms
$power=[System.Windows.Forms.SystemInformation]::PowerStatus
Write-Output "$($power.PowerLineStatus) $($power.BatteryLifePercent)"
if ((Get-PSDrive C).Free -lt 6GB){exit 89}
if ("$($power.PowerLineStatus)" -ne "Online" -and ($power.BatteryLifePercent -lt 0.60 -or $power.BatteryLifeRemaining -lt 3600 -or $Stage -like 'final*')) {exit 89}
$keep=@('Path','ComSpec','SystemRoot','SystemDrive','windir','USERPROFILE','HOME','APPDATA','LOCALAPPDATA','TEMP','TMP','HOMEDRIVE','HOMEPATH','ProgramFiles','ProgramFiles(x86)','ProgramData','CommonProgramFiles','NUMBER_OF_PROCESSORS','PROCESSOR_ARCHITECTURE','OS','PATHEXT','JAVA_HOME','MAVEN_HOME','M2_HOME','USERNAME','COMPUTERNAME','PUBLIC')
foreach ($key in (Get-ChildItem Env: -Name)) {if ($key -notin $keep) { [Environment]::SetEnvironmentVariable($key,$null,'Process') }}
$ErrorActionPreference='Continue'
$goals=if($Tests){@("-Dtest=$Tests","test")}else{@("clean","verify")}
mvn -o -f flink-datalake/pom.xml "-DargLine=-Dapi.version=1.44 -Djava.net.preferIPv4Stack=true -Duser.timezone=UTC" "-Dmbdc.recovery.kafka-test=true" "-Disolated.test.infrastructure=true" @goals *> "$c/$Stage.log"
$exit=$LASTEXITCODE
if(Test-Path 'flink-datalake/target/surefire-reports'){ Copy-Item -Recurse -LiteralPath 'flink-datalake/target/surefire-reports' -Destination "$c/$Stage-reports" }
Write-Output "Maven exit $exit"
python "$c/record.py" $Stage "maven-$exit" "$Stage.log $Tests" "inspect reports"
exit $exit
