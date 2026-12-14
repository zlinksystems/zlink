# SPDX-License-Identifier: MPL-2.0

param(
    [Parameter(Mandatory)][string]$Bench,
    [Parameter(Mandatory)][string]$Artifact,
    [switch]$NoEtw
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Read-Samples($Path) {
    $table = @(Get-Content -LiteralPath $Path | Where-Object { $_ -like 'sample,*' })
    $header = @($table | Where-Object { ($_ -split ',') -contains 'cycle' })
    if ($header.Count -ne 1) { throw "Invalid sample header in $Path" }
    $names = $header[0] -split ','
    foreach ($column in @('phase', 'Handles', 'quic_conn_active', 'quic_conn_connected',
            'quic_stream_active', 'quic_app_reject')) {
        if ($column -notin $names) { throw "Missing sample column $column in $Path" }
    }
    $table | Where-Object { $_ -ne $header[0] } | ConvertFrom-Csv -Header $names
}

function Get-Sample($Samples, $Phase, $Cycle) {
    $matches = @($Samples | Where-Object { $_.phase -eq $Phase -and $_.cycle -eq "$Cycle" })
    if ($matches.Count -ne 1) { throw "Expected one sample for $Phase in cycle $Cycle" }
    return $matches[0]
}

function Read-Counter($Sample, $Column) {
    $value = [long]0
    if (![long]::TryParse($Sample.$Column, [ref]$value) -or $value -lt 0) {
        throw "Invalid $Column in $($Sample.phase) sample"
    }
    return $value
}

function Test-BenchSamples($Path, [switch]$CheckLimit) {
    $samples = @(Read-Samples $Path)
    $closed = Get-Sample $samples 'closed' 1
    $start = Get-Sample $samples 'process_start' 0
    $end = Get-Sample $samples 'api_closed' 1
    $handleDelta = (Read-Counter $end 'Handles') - (Read-Counter $start 'Handles')
    $active = Read-Counter $closed 'quic_conn_active'
    $connected = Read-Counter $closed 'quic_conn_connected'
    $streams = Read-Counter $closed 'quic_stream_active'
    $result = "$(Split-Path -Leaf $Path): handle_delta=$handleDelta active=$active connected=$connected streams=$streams"
    if ($handleDelta -ne 0 -or $active -ne 0 -or $connected -ne 0 -or $streams -ne 0) {
        throw $result
    }
    if ($CheckLimit) {
        $open = Get-Sample $samples 'open' 1
        $rejected = (Read-Counter $closed 'quic_app_reject') - (Read-Counter $open 'quic_app_reject')
        $result += " overflow_rejected=$rejected"
        if ($rejected -ne 1) { throw $result }
    }
    return $result
}

function Start-MsQuicTrace($Session, $Path) {
    if (!('QuicV8Etw' -as [type])) {
        Add-Type -Path "$PSScriptRoot/quic-v8-etw.cs"
    }
    # API enter/exit/wait, worker start/queue delay, listener lifecycle/errors,
    # connection operation execution, worker assignment, and connection errors.
    $eventIds = [short[]]@(11, 12, 13, 14, 2048, 2049, 2052, 4096, 4097, 4098, 4099, 4101, 4102,
        5124, 5125, 5126, 5131, 5135, 5156, 5157)
    "level=5 keywords=0x082c event_ids=$($eventIds -join ',') mode=newfile" |
        Add-Content -LiteralPath "$Path.log"
    [QuicV8Etw]::Start($Session, "$Path-%d.etl", $eventIds)
}

function Stop-MsQuicTrace($Handle, $Path) {
    [QuicV8Etw]::Stop($Handle) | Add-Content -LiteralPath "$Path.log"
    $prefix = Split-Path -Leaf $Path
    $files = @(Get-ChildItem -File -LiteralPath (Split-Path -Parent $Path) -Filter "$prefix-*.etl")
    $bytes = ($files | Measure-Object -Property Length -Sum).Sum
    "trace_bytes=$bytes segments=$($files.Count) cap_mib=128 at_cap=$($files.Count -gt 1 -or $bytes -ge 128MB)" |
        Add-Content -LiteralPath "$Path.log"
    $files | ForEach-Object FullName
}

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
    "$Scenario listener_etw_events=$($events.Count)" | Add-Content -LiteralPath "$Artifact/bench-summary.txt"
    $events | Export-Csv -LiteralPath "$Artifact/$Scenario-listener-etw.csv" -NoTypeInformation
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
    } | Add-Content -LiteralPath "$Artifact/bench-summary.txt"
}

function Convert-QpcToFileTime($Tick, $Anchor) {
    [long]$Anchor[5] + [long](([long]$Tick - [long]$Anchor[3]) * 1e7 / [long]$Anchor[4])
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
    } | Export-Csv -LiteralPath "$Artifact/$Scenario-worker-etw.csv" -NoTypeInformation
}

function Write-SetParamWindows($Scenario, $ClientCsv) {
    if (!(Test-Path -LiteralPath $ClientCsv)) { return }
    $rows = Get-Content -LiteralPath $ClientCsv
    $anchor = ($rows | Where-Object { $_ -like 'v8_clock,client,*' } | Select-Object -First 1) -split ','
    if ($anchor.Count -lt 6) { return }
    $frequency = [long]$anchor[4]
    $begins = @($rows | Where-Object { $_ -like 'v8_setparam_begin,*' } | ConvertFrom-Csv)
    $calls = @($rows | Where-Object { $_ -like 'v8_setparam,*' } | ConvertFrom-Csv)
    $windows = @(foreach ($call in $calls) {
        $ticks = [long]$call.end_qpc - [long]$call.start_qpc
        if ($ticks -gt $frequency) {
            [pscustomobject]@{
                pid = $call.pid
                tid = $call.tid
                cycle = $call.cycle
                peer_index = $call.peer_index
                connection = $call.connection
                start_utc_filetime = Convert-QpcToFileTime $call.start_qpc $anchor
                end_utc_filetime = Convert-QpcToFileTime $call.end_qpc $anchor
                elapsed_ms = 1000.0 * $ticks / $frequency
            }
        }
    })
    if ($begins.Count -gt $calls.Count) {
        $pending = $begins[-1]
        $failed = $rows | Where-Object {
            $_ -match '^v8_event,\d+,0,\d+,stop opening keep-alive,'
        } | Select-Object -Last 1
        $windows += [pscustomobject]@{
            pid = $pending.pid
            tid = $pending.tid
            cycle = $pending.cycle
            peer_index = $pending.peer_index
            connection = $pending.connection
            start_utc_filetime = Convert-QpcToFileTime $pending.marker_qpc $anchor
            end_utc_filetime = if ($failed) { Convert-QpcToFileTime ($failed -split ',')[3] $anchor }
            elapsed_ms = $null
        }
    }
    if ($windows.Count -gt 0) {
        $windows | Export-Csv -LiteralPath "$Artifact/$Scenario-setparam-windows.csv" -NoTypeInformation
    }
    "$Scenario setparam_completed=$($calls.Count) setparam_windows=$($windows.Count)" |
        Add-Content -LiteralPath "$Artifact/bench-summary.txt"
}

function Write-BenchFailureEvidence($Scenario, $ServerCsv, $ClientCsv, $Server, $Client) {
    $summary = "$Artifact/bench-summary.txt"
    foreach ($role in @('server', 'client')) {
        $process = if ($role -eq 'server') { $Server } else { $Client }
        if ($process -and $process.HasExited) {
            "$Scenario $role pid=$($process.Id) exit_utc_filetime=$($process.ExitTime.ToFileTimeUtc()) exit_code=$($process.ExitCode)" |
                Add-Content -LiteralPath $summary
        }
    }
    if (Test-Path -LiteralPath $ServerCsv) {
        $opening = @(Get-Content -LiteralPath $ServerCsv | Where-Object {
            $_ -match '^sample,(cycle,phase,|\d+,(idle|opening|open|open_failed),)'
        })
        if ($opening.Count -gt 1) {
            $openingPath = "$Scenario-server-opening.csv"
            $opening | Set-Content -LiteralPath "$Artifact/$openingPath"
            "$Scenario server_opening=$openingPath" | Add-Content -LiteralPath $summary
        }
    }

    foreach ($path in @($ServerCsv, $ClientCsv)) {
        if (Test-Path -LiteralPath $path) {
            Get-Content -LiteralPath $path | Where-Object { $_ -like 'v8_clock,*' } | ForEach-Object {
                "$Scenario $_"
            } | Add-Content -LiteralPath $summary
        }
    }
    $shutdowns = @(if (Test-Path -LiteralPath $ClientCsv) {
        Get-Content -LiteralPath $ClientCsv | Where-Object { $_ -like 'quic_shutdown,*' } |
            ConvertFrom-Csv | Sort-Object { [long]$_.elapsed_us } -Stable
    })
    if ($shutdowns.Count -eq 0) {
        "$Scenario client_shutdowns=0 observed" | Add-Content -LiteralPath $summary
        return
    }

    $first = $shutdowns[0]
    "$Scenario first_client_shutdown cycle=$($first.cycle) peer_index=$($first.peer_index) elapsed_us=$($first.elapsed_us) connected=$($first.connected) reason=$($first.reason) status=$($first.status) error_code=$($first.error_code)" |
        Add-Content -LiteralPath $summary
    $firstTuple = Get-Content -LiteralPath $ClientCsv | Where-Object {
        $_ -match "^v8_failure_peer,\d+,$($first.cycle),\d+,$($first.peer_index),"
    } | Select-Object -First 1
    if ($firstTuple) { "$Scenario $firstTuple" | Add-Content -LiteralPath $summary }
    $shutdowns | Group-Object -Property reason, status, error_code | ForEach-Object {
        $event = $_.Group[0]
        "$Scenario client_shutdown_count=$($_.Count) reason=$($event.reason) status=$($event.status) error_code=$($event.error_code)"
    } | Add-Content -LiteralPath $summary
}

$connections = 10000
$port = 13512
$failures = @()
"etw_enabled=$(!$NoEtw)" | Add-Content -LiteralPath "$Artifact/bench-summary.txt"
foreach ($scenario in @('handshake', 'term', 'limit', 'churn')) {
    $controlPort = $port + 1
    $common = @($scenario, '--host', '127.0.0.1', '--connections', "$connections", '--seed', '85',
        '--port', "$port", '--control-port', "$controlPort")
    $port += 2
    $serverArgs = @('server') + $common + @('--cert', 'core/tests/certs/gen/server.crt',
        '--key', 'core/tests/certs/gen/server.key')
    $clientArgs = @('client') + $common + @('--cert', 'core/tests/certs/gen/ca.crt')
    $serverCsv = "$Artifact/$scenario-server.csv"
    $clientCsv = "$Artifact/$scenario-client.csv"
    $serverLog = "$Artifact/$scenario-server.log"
    $previousFailures = $failures.Count
    $passed = $false
    $traceSession = "zlink-quic-v8-$PID-$scenario"
    $tracePath = [IO.Path]::GetFullPath("$Artifact/$scenario-msquic")
    $traceHandle = $null
    $server = $null
    $client = $null
    try {
        if (!$NoEtw) {
            try {
                $traceHandle = Start-MsQuicTrace $traceSession $tracePath
            } catch {
                "$scenario etw_start_unavailable=$($_.Exception.Message)" |
                    Add-Content -LiteralPath "$tracePath.log"
                Write-Warning "$scenario MsQuic ETW start evidence is unavailable: $($_.Exception.Message)"
            }
        }
        $server = Start-Process -FilePath $Bench -ArgumentList $serverArgs -PassThru -WindowStyle Hidden `
            -RedirectStandardOutput $serverCsv -RedirectStandardError $serverLog
        $startup = [Diagnostics.Stopwatch]::StartNew()
        $readyLine = "waiting for client on 127.0.0.1:$controlPort"
        while (!$server.HasExited -and (Get-Content -LiteralPath $serverLog) -notcontains $readyLine) {
            if ($startup.Elapsed.TotalSeconds -ge 30) { throw "$scenario server did not listen within 30 seconds" }
            Start-Sleep -Milliseconds 100
        }
        if ($server.HasExited) {
            $failures += "$scenario server exited before listening ($($server.ExitCode))"
            continue
        }
        $client = Start-Process -FilePath $Bench -ArgumentList $clientArgs -PassThru -WindowStyle Hidden `
            -Environment @{ ZLINK_QUIC_BENCH_SHUTDOWN_TRACE = '1' } `
            -RedirectStandardOutput $clientCsv -RedirectStandardError "$Artifact/$scenario-client.log"
        if (!$server.WaitForExit(480000) -or !$client.WaitForExit(480000)) { throw "$scenario timed out" }
        if ($server.ExitCode -ne 0 -or $client.ExitCode -ne 0) {
            $failures += "$scenario exited with server=$($server.ExitCode) client=$($client.ExitCode)"
            continue
        }

        foreach ($path in @($serverCsv, $clientCsv)) {
            try {
                Test-BenchSamples $path -CheckLimit:($scenario -eq 'limit' -and $path -eq $serverCsv) |
                    Tee-Object -FilePath "$Artifact/bench-summary.txt" -Append
            } catch {
                $failures += "$path $($_.Exception.Message)"
            }
        }
        $passed = $failures.Count -eq $previousFailures
    } catch {
        $failures += "$scenario execution failed: $($_.Exception.Message)"
    } finally {
        foreach ($process in @($server, $client)) {
            if ($process -and !$process.HasExited) {
                try {
                    $process.Kill($true)
                    $process.WaitForExit()
                } catch {
                    $failures += "$scenario could not clean up bench pid=$($process.Id): $($_.Exception.Message)"
                }
            }
        }
        $traceFiles = @()
        if ($null -ne $traceHandle) {
            try {
                $traceFiles = @(Stop-MsQuicTrace $traceHandle $tracePath)
                if ($traceFiles.Count -gt 0 -and $server) {
                    Write-ListenerEvidence $scenario $traceFiles $server.Id $serverCsv
                }
            } catch {
                "$scenario etw_summary_unavailable=$($_.Exception.Message)" | Add-Content -LiteralPath "$Artifact/bench-summary.txt"
            }
        }
        if ($traceFiles.Count -gt 0 -and $client) {
            try {
                Write-WorkerAssignments $scenario $traceFiles $client.Id
            } catch {
                "$scenario worker_etw_unavailable=$($_.Exception.Message)" |
                    Add-Content -LiteralPath "$Artifact/bench-summary.txt"
            }
        }
        try {
            Write-SetParamWindows $scenario $clientCsv
        } catch {
            Write-Warning "$scenario SetParam evidence could not be summarized: $($_.Exception.Message)"
        }
        if (!$passed) {
            try {
                Write-BenchFailureEvidence $scenario $serverCsv $clientCsv $server $client
            } catch {
                Write-Warning "$scenario failure evidence could not be summarized: $($_.Exception.Message)"
            }
        }
        $failures | Select-Object -Skip $previousFailures |
            Tee-Object -FilePath "$Artifact/bench-summary.txt" -Append
    }
}
if ($failures.Count -gt 0) {
    throw 'QUIC V8 bench failed'
}
