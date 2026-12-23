param(
    [Parameter(Mandatory)][string]$Directory,
    [Parameter(Mandatory)][string]$ClassPathFile,
    [Parameter(Mandatory)][string[]]$Runs
)
# Invoke in a fresh Windows PowerShell 5 process from the prepared disposable source root.
$ErrorActionPreference='Stop'
$directoryPath=(Resolve-Path -LiteralPath $Directory).Path
$argFile=(Resolve-Path -LiteralPath $ClassPathFile).Path
$jobs=Import-Csv -LiteralPath (Join-Path $PSScriptRoot '../commands.csv')
Add-Type -AssemblyName System.Windows.Forms
$keep=@('Path','ComSpec','SystemRoot','SystemDrive','windir','USERPROFILE','HOME','APPDATA','LOCALAPPDATA','TEMP','TMP','HOMEDRIVE','HOMEPATH','ProgramFiles','ProgramFiles(x86)','ProgramData','CommonProgramFiles','NUMBER_OF_PROCESSORS','PROCESSOR_ARCHITECTURE','OS','PATHEXT','JAVA_HOME','MAVEN_HOME','M2_HOME','USERNAME','COMPUTERNAME','PUBLIC')
foreach ($key in (Get-ChildItem Env: -Name)) {if ($key -notin $keep) { [Environment]::SetEnvironmentVariable($key,$null,'Process') }}

foreach ($name in $Runs) {
    $row=@($jobs | Where-Object { $_.process -ceq $name })
    if ($row.Count -ne 1) { throw 'Unknown or repeated process' }
    $row=$row[0]
    $out=Join-Path $directoryPath $row.process
    if (Test-Path -LiteralPath "$out.log") { throw 'Keep previous attempts in separate folders' }
    if ([System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus -ne 'Online') { throw 'AC required' }
    & "$PSScriptRoot/Conditions.ps1" -Run $name > "$out.host"
    $params=@('-Xmx1400m','-Dgrouped=true','-Ddefer=true','-Drecords=32','-Dcapacity=512','-DwaitMicros=22000',
        '-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',"-Dout=$out")
    if ($row.durable -eq 'on') { $params+='-DsyncDb=true' }
    $type='TimedPath'
    if ($row.profile -eq 'jfr-profile') { $params+="-XX:StartFlightRecording=filename=$out.jfr,settings=profile" }
    if ($row.profile -eq 'trace') { $type='PathProfile'; $env:MBDC_TIMING_GROUPS='65535' }
    else { [Environment]::SetEnvironmentVariable('MBDC_TIMING_GROUPS',$null,'Process') }
    $params+=@("@$argFile","com.marketdata.rustsidecar.nativefeed.$type")
    $params+=($row.args -split ' ')
    $epoch=[DateTime]::UtcNow
    $ErrorActionPreference='Continue'
    java @params *> "$out.log"
    $result=$LASTEXITCODE
    $ErrorActionPreference='Stop'
    if ($type -eq 'PathProfile') {
        Get-ChildItem -File -Path 'target/rust-sidecar-logs' |
            Where-Object { $_.LastWriteTimeUtc -ge $epoch } |
            ForEach-Object { Select-String -LiteralPath $_.FullName -Pattern '^GROUP_NS ' } |
            ForEach-Object { $_.Line } | Set-Content -Encoding ascii -LiteralPath "$out.rust"
    }
    if ($result) { throw "Preserve failed process $name, exit $result" }
}
