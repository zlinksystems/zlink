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

function Write-BenchFailureEvidence($Scenario, $ServerCsv, $ClientCsv) {
    $summary = "$Artifact/bench-summary.txt"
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
    try {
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
        if (!$passed) {
            try {
                Write-BenchFailureEvidence $scenario $serverCsv $clientCsv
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
