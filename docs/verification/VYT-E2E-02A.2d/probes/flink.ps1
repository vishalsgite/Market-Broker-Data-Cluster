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
python "$c/classpath.py"
if ($LASTEXITCODE -ne 0) {exit 2}
javac -d "$c" "@$c/cp.args" "$c/ArchiveGate.java"
if($LASTEXITCODE -ne 0) {exit 2}
java -Xmx1400m "-Djava.net.preferIPv4Stack=true" "-Duser.timezone=UTC" "-Dapi.version=1.44" "@$c/cp.args" com.marketdata.historical.archive.ArchiveGate "$c/cp.args" *> "$c/$Stage.log"
$exit=$LASTEXITCODE
if(Test-Path 'flink-datalake/target/surefire-reports'){ Copy-Item -Recurse -LiteralPath 'flink-datalake/target/surefire-reports' -Destination "$c/$Stage-reports" }
Write-Output "Maven exit $exit"
python "$c/record.py" $Stage "maven-$exit" "$Stage.log $Tests" "inspect reports"
exit $exit
