param([Parameter(Mandatory)][string]$Directory,[string[]]$Runs=@("primary1","primary2","primary3","long","pressure","primary4"))
# Read only the PIDs of this fixture's supervised processes. Output excludes paths, command lines and PIDs.
foreach ($run in $Runs) {
    $end = (Get-Date).AddMinutes(25)
    $file = Join-Path $Directory "$run.log"
    do {
        if (Test-Path -LiteralPath $file) {
            $info = Select-String -LiteralPath $file -Pattern "handshake OK, pid=(\d+)" | Select-Object -Last 1
            if ($info) { break }
        }
        Start-Sleep -Seconds 3
    } while ((Get-Date) -lt $end)
    if (!$info) { break }
    $native = [int]$info.Matches[0].Groups[1].Value
    $info = $null
    $fields = @("ProcessId","ParentProcessId","Name","WorkingSetSize","PeakWorkingSetSize","KernelModeTime","UserModeTime","WriteTransferCount")
    $worker = Get-CimInstance Win32_Process -Filter "Name='rust-sidecar.exe' AND ProcessId=$native" -Property $fields
    if (!$worker) { continue }
    $java = $worker.ParentProcessId
    $t = Get-Date
    do {
        $rows = Get-CimInstance Win32_Process -Filter "(Name='rust-sidecar.exe' AND ProcessId=$native AND ParentProcessId=$java) OR (Name='java.exe' AND ProcessId=$java)" -Property $fields
        if ($rows.Count -lt 2) { break }
        foreach ($item in $rows) {
            "$run,$([int]((Get-Date)-$t).TotalSeconds),$($item.Name),$($item.WorkingSetSize),$($item.PeakWorkingSetSize),$([long](($item.KernelModeTime+$item.UserModeTime)/10000)),$($item.WriteTransferCount)"
        }
        Start-Sleep -Seconds 10
    } while ((Get-Date) -lt $end)
}
