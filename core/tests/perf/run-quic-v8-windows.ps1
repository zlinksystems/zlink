# SPDX-License-Identifier: MPL-2.0

param(
    [Parameter(Mandatory)][string]$Bench,
    [Parameter(Mandatory)][string]$Artifact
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
    $PSNativeCommandUseErrorActionPreference = $false
    $provider = '{ff15e657-4f26-570e-88ab-0796b258d11c}'
    # Listener, worker queue delay, binding drops, connection, API, and STOP_COMPLETE logs.
    $result = & logman start $Session -ets -p $provider 0x183c 5 -ct perf -bs 64 -nb 16 128 -f bincirc -max 128 -o $Path 2>&1
    $started = $LASTEXITCODE -eq 0
    $result | Add-Content -LiteralPath "$Path.log"
    return $started
}

function Stop-MsQuicTrace($Session, $Path) {
    $PSNativeCommandUseErrorActionPreference = $false
    $result = & logman stop $Session -ets 2>&1
    $stopped = $LASTEXITCODE -eq 0
    $result | Add-Content -LiteralPath "$Path.log"
    if ($stopped -and (Test-Path -LiteralPath $Path)) {
        $bytes = (Get-Item -LiteralPath $Path).Length
        "trace_bytes=$bytes cap_mib=128 at_cap=$($bytes -ge 128MB)" | Add-Content -LiteralPath "$Path.log"
    }
    return $stopped
}

function Write-ListenerEvidence($Scenario, $Path, $ServerPid, $ServerCsv) {
    # IDs and API types are from the vendored manifest and quic_trace.h.
    $filter = "*[System[Execution[@ProcessID=$ServerPid] and (EventID=11 or EventID=4097 or EventID=4098 or EventID=4099 or EventID=4102 or EventID=10243)]]"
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
            10243 { if ($fields[0].Value -like '*Indicating STOP_COMPLETE*') { 'listener_stop_complete' } }
        }
        if ($event) {
            [pscustomobject]@{
                pid = $_.ProcessId
                utc_filetime = $_.TimeCreated.ToFileTimeUtc()
                event = $event
                listener = if ($_.Id -eq 11) { $fields[1].Value } elseif ($_.Id -ne 10243) { $fields[0].Value }
                callback_status = if ($_.Id -eq 4102) { '0x{0:x8}' -f $fields[1].Value }
            }
        }
    })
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
foreach ($scenario in @('handshake', 'term', 'limit', 'churn')) {
    $controlPort = $port + 1
    $common = @($scenario, '--host', '127.0.0.1', '--connections', "$connections", '--seed', '85',
        '--port', "$port", '--control-port', "$controlPort")
    $serverArgs = @('server') + $common + @('--cert', 'core/tests/certs/gen/server.crt',
        '--key', 'core/tests/certs/gen/server.key')
    $clientArgs = @('client') + $common + @('--cert', 'core/tests/certs/gen/ca.crt')
    $serverCsv = "$Artifact/$scenario-server.csv"
    $clientCsv = "$Artifact/$scenario-client.csv"
    $serverLog = "$Artifact/$scenario-server.log"
    $previousFailures = $failures.Count
    $passed = $false
    $traceSession = "zlink-quic-v8-$PID-$scenario"
    $tracePath = "$Artifact/$scenario-msquic.etl"
    $traceStarted = $false
    $server = $null
    $client = $null
    try {
        try {
            $traceStarted = Start-MsQuicTrace $traceSession $tracePath
            if (!$traceStarted) { Write-Warning "$scenario MsQuic ETW session did not start" }
        } catch {
            Write-Warning "$scenario MsQuic ETW start evidence is unavailable: $($_.Exception.Message)"
        }
        $server = Start-Process -FilePath $Bench -ArgumentList $serverArgs -PassThru -WindowStyle Hidden `
            -RedirectStandardOutput $serverCsv -RedirectStandardError $serverLog
        $startup = [Diagnostics.Stopwatch]::StartNew()
        $readyLine = "waiting for client on 127.0.0.1:$controlPort"
        while (!$server.HasExited -and (Get-Content -LiteralPath $serverLog) -notcontains $readyLine) {
            if ($startup.Elapsed.TotalSeconds -ge 30) { throw "$scenario server did not listen within 30 seconds" }
            Start-Sleep -Milliseconds 100
        }
        $port += 2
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
    } finally {
        if ($traceStarted) {
            try {
                if ((Stop-MsQuicTrace $traceSession $tracePath) -and $server) {
                    Write-ListenerEvidence $scenario $tracePath $server.Id $serverCsv
                }
            } catch {
                "$scenario etw_summary_unavailable=$($_.Exception.Message)" | Add-Content -LiteralPath "$Artifact/bench-summary.txt"
            }
        }
        if (!$passed) {
            try {
                Write-BenchFailureEvidence $scenario $serverCsv $clientCsv $server $client
            } catch {
                Write-Warning "$scenario failure evidence could not be summarized: $($_.Exception.Message)"
            }
        }
    }
}
if ($failures.Count -gt 0) {
    $failures | Tee-Object -FilePath "$Artifact/bench-summary.txt" -Append
    throw 'QUIC V8 bench failed'
}
