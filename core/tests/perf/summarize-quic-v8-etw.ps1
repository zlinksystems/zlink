# SPDX-License-Identifier: MPL-2.0

param(
    [Parameter(Mandatory)][string]$Artifact,
    [Parameter(Mandatory)][string]$Output
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Write-ListenerEvidence($Scenario, $Path, $ServerPid, $ServerCsv) {
    # IDs and API types are from the vendored manifest and quic_trace.h.
    $filter = "*[System[Execution[@ProcessID=$ServerPid] and (EventID=11 or EventID=4097 or EventID=4098 or EventID=4099 or EventID=4102)]]"
    $openUtc = $null
    $clock, $open = @(Get-Content -LiteralPath $ServerCsv | Where-Object {
        $_ -match '^v8_clock,server,|^v8_event,\d+,1,\d+,open_sent,'
    })
    if ($clock -and $open) {
        $anchor = $clock -split ','
        $openQpc = [long]($open -split ',')[3]
        $openUtc = [long]$anchor[5] + [long](($openQpc - [long]$anchor[3]) * 1e7 / [long]$anchor[4])
    }
    $events = @(Get-WinEvent -Path $Path -Oldest -FilterXPath $filter | ForEach-Object {
        $fields = $_.Properties
        $event = switch ($_.Id) {
            11 {
                if ($fields[0].Value -eq 9) { 'listener_close' }
                if ($fields[0].Value -eq 11) { 'listener_stop' }
            }
            4097 { 'listener_destroyed' }
            4098 { 'listener_started' }
            4099 { 'listener_stopped' }
            4102 { if ($fields[2].Value -eq 'NEW_CONNECTION callback') { 'callback_reject' } }
        }
        if ($event) {
            [pscustomobject]@{
                pid = $_.ProcessId
                utc_filetime = $_.TimeCreated.ToFileTimeUtc()
                event = $event
                listener = if ($_.Id -eq 11) { $fields[1].Value } else { $fields[0].Value }
                callback_status = if ($_.Id -eq 4102) { '0x{0:x8}' -f $fields[1].Value }
            }
        }
    } | Sort-Object utc_filetime)
    "$Scenario listener_etw_events=$($events.Count)" | Add-Content -LiteralPath "$Output/etw-summary.txt"
    $events | Export-Csv -LiteralPath "$Output/$Scenario-listener-etw.csv" -NoTypeInformation
    $firstStop = $events | Where-Object event -eq 'listener_stop' | Select-Object -First 1
    $rejects = @($events | Where-Object event -eq 'callback_reject')
    $rejects | Group-Object {
        if ($_.callback_status -eq '0x8007000e') { 'out_of_memory' }
        elseif ($_.callback_status -ne '0x800704c9') { 'other_status' }
        elseif ($firstStop -and $_.utc_filetime -ge $firstStop.utc_filetime) { 'refused_after_stop' }
        elseif ($Scenario -eq 'limit' -and $openUtc -and $rejects.Count -eq 1 -and
                $_.utc_filetime -ge $openUtc) { 'refused_limit_probe' }
        else { 'refused_accepting_or_slots_unresolved' }
    } | ForEach-Object {
        "$Scenario callback_reject_observed=$($_.Count) reason=$($_.Name)"
    } | Add-Content -LiteralPath "$Output/etw-summary.txt"
}

function Write-WorkerAssignments($Scenario, $Path, $ClientPid) {
    $filter = "*[System[Execution[@ProcessID=$ClientPid] and EventID=5131]]"
    Get-WinEvent -Path $Path -Oldest -FilterXPath $filter | ForEach-Object {
        $fields = $_.Properties
        [pscustomobject]@{
            pid = $_.ProcessId
            utc_filetime = $_.TimeCreated.ToFileTimeUtc()
            connection = '{0:x16}' -f [uint64]$fields[0].Value
            worker = '{0:x16}' -f [uint64]$fields[1].Value
        }
    } | Export-Csv -LiteralPath "$Output/$Scenario-worker-etw.csv" -NoTypeInformation
}

function Read-BenchPid($Scenario, $Role) {
    $path = "$Artifact/$Scenario-$Role.csv"
    if (Test-Path -LiteralPath $path) {
        $clock = Get-Content -LiteralPath $path | Where-Object { $_ -like "v8_clock,$Role,*" } |
            Select-Object -First 1
        if ($clock) { return [int]($clock -split ',')[2] }
    }
}

New-Item -ItemType Directory -Force -Path $Output | Out-Null
# Process churn first while the job still has time to decode the traces.
foreach ($log in (Get-ChildItem -File -LiteralPath $Artifact -Filter '*-msquic.log' | Sort-Object Name)) {
    $prefix = $log.BaseName
    $scenario = $prefix -replace '-msquic$', ''
    $traceFiles = @(Get-ChildItem -File -LiteralPath $Artifact -Filter "$prefix-*.etl" |
        ForEach-Object FullName)
    if ($traceFiles.Count -eq 0) { continue }

    foreach ($role in @('client', 'server')) {
        $timer = [Diagnostics.Stopwatch]::StartNew()
        Write-Host "$scenario $role ETW processing started (segments=$($traceFiles.Count))"
        try {
            $processId = Read-BenchPid $scenario $role
            if (!$processId) { continue }
            if ($role -eq 'client') {
                Write-WorkerAssignments $scenario $traceFiles $processId
            } else {
                Write-ListenerEvidence $scenario $traceFiles $processId "$Artifact/$scenario-server.csv"
            }
        } catch {
            Write-Warning "$scenario $role ETW evidence could not be summarized: $($_.Exception.Message)"
        } finally {
            Write-Host "$scenario $role ETW processing ended (seconds=$($timer.Elapsed.TotalSeconds))"
        }
    }
}
