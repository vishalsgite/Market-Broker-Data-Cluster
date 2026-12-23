param([string]$Run)
$os=Get-CimInstance Win32_OperatingSystem
$cpu=Get-CimInstance Win32_Processor | Select-Object -First 1
$ram=Get-CimInstance Win32_LogicalDisk -Filter "DeviceID='C:'"
$pow=Get-CimInstance Win32_Battery | Select-Object -First 1
$perf=Get-CimInstance Win32_PerfFormattedData_Counters_ProcessorInformation -Filter "Name='_Total'"
$plan=(powercfg /getactivescheme | Select-String -Pattern '[0-9a-fA-F-]{36}').Matches.Value
$thermal=(Get-CimInstance -Namespace root/wmi -ClassName MSAcpi_ThermalZoneTemperature -ErrorAction SilentlyContinue | Measure-Object CurrentTemperature -Maximum).Maximum
$Run,$os.Caption,$os.Version,$cpu.Name,$cpu.NumberOfLogicalProcessors,$os.FreePhysicalMemory,$ram.FreeSpace,$ram.FileSystem,$pow.BatteryStatus,$pow.EstimatedChargeRemaining,$plan,$perf.PercentProcessorTime,$perf.ProcessorFrequency,$thermal,(Get-Date -Format o) -join '|'
