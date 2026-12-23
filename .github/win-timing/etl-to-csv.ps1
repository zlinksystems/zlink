# Turns a Microsoft-Windows-Kernel-Process trace into one CSV row per process start or stop.
param(
    [Parameter(Mandatory = $true)][string]$Etl,
    [Parameter(Mandatory = $true)][string]$Csv
)
$ErrorActionPreference = "Stop"
$fields = @("ProcessID", "ParentProcessID", "ImageName", "CPUCycleCount", "ReadTransferKiloBytes", "HardFaultCount")
$writer = [IO.StreamWriter]::new($Csv, $false, [Text.UTF8Encoding]::new($false))
try {
    $writer.WriteLine("Id,Time," + ($fields -join ","))
    Get-WinEvent -Path $Etl -Oldest | Where-Object { $_.Id -eq 1 -or $_.Id -eq 2 } | ForEach-Object {
        $data = @{}
        foreach ($item in ([xml]$_.ToXml()).Event.EventData.Data) { $data[$item.Name] = "$($item.'#text')".Trim() }
        $values = foreach ($field in $fields) { "$($data[$field])".Replace(",", "_") }
        $writer.WriteLine("$($_.Id),$($_.TimeCreated.ToUniversalTime().ToString('o'))," + ($values -join ","))
    }
} finally {
    $writer.Dispose()
}
