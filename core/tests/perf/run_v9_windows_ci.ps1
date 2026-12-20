# SPDX-License-Identifier: MPL-2.0
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [string] $BaselineBin,
    [Parameter(Mandatory)]
    [string] $PatchedBin,
    [string] $CertDir = (Join-Path $PSScriptRoot '..\certs\gen'),
    [Parameter(Mandatory)]
    [string] $ArtifactDir,
    [ValidateRange(1, 10)]
    [int] $Pairs = 3,
    [int[]] $Connections = @(4000, 10000),
    [ValidateSet('pause-client', 'pause-server', 'pause-both')]
    [string] $Scenario = 'pause-client',
    [ValidateRange(1024, 48000)]
    [int] $BasePort = 47100
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

$BaselineBin = (Resolve-Path -LiteralPath $BaselineBin).Path
$PatchedBin = (Resolve-Path -LiteralPath $PatchedBin).Path
$CertDir = (Resolve-Path -LiteralPath $CertDir).Path
New-Item -ItemType Directory -Force -Path $ArtifactDir | Out-Null
$ArtifactDir = (Resolve-Path -LiteralPath $ArtifactDir).Path

$serverCert = Join-Path $CertDir 'server.crt'
$serverKey = Join-Path $CertDir 'server.key'
$caCert = Join-Path $CertDir 'ca.crt'
foreach ($req in @(
    (Join-Path $BaselineBin 'stream_quic_bench.exe'),
    (Join-Path $BaselineBin 'zlink.dll'),
    (Join-Path $BaselineBin 'zlinkquic.dll'),
    (Join-Path $PatchedBin 'stream_quic_bench.exe'),
    (Join-Path $PatchedBin 'zlink.dll'),
    (Join-Path $PatchedBin 'zlinkquic.dll'),
    $serverCert,
    $serverKey,
    $caCert
)) {
    if (-not (Test-Path -LiteralPath $req)) {
        throw "Missing required test input: $req"
    }
}

$seriesLog = Join-Path $ArtifactDir 'series.log'
function Write-SeriesLog([string] $Message) {
    $line = "$(Get-Date -Format o) $Message"
    Write-Host $line
    Add-Content -LiteralPath $seriesLog -Value $line -Encoding utf8
}

function Get-UdpEndpointCount {
    return @(Get-NetUDPEndpoint -ErrorAction Stop).Count
}

function Get-LatestTcpip4266([Nullable[DateTime]] $Since = $null) {
    $filter = @{
        LogName      = 'System'
        ProviderName = 'Tcpip'
        Id           = 4266
    }
    if ($null -ne $Since) {
        $filter.StartTime = $Since
    }
    return Get-WinEvent -FilterHashtable $filter -MaxEvents 1 -ErrorAction SilentlyContinue
}

function Get-DynamicUdpRange {
    $raw = & netsh int ipv4 show dynamicport udp 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) {
        throw "netsh show dynamicport udp failed (exit $LASTEXITCODE): $raw"
    }
    $startMatch = [regex]::Match($raw, '(?im)Start Port\s*:\s*(\d+)')
    $countMatch = [regex]::Match($raw, '(?im)Number of Ports\s*:\s*(\d+)')
    if (-not $startMatch.Success -or -not $countMatch.Success) {
        # Fallback for localized Windows output: grab the first two numeric values after ':' lines.
        $nums = @([regex]::Matches($raw, ':\s*(\d+)') | ForEach-Object { [int]$_.Groups[1].Value })
        if ($nums.Count -lt 2) {
            throw "Could not parse dynamic UDP port range from netsh output: $raw"
        }
        $startPort = $nums[0]
        $portCount = $nums[1]
    } else {
        $startPort = [int]$startMatch.Groups[1].Value
        $portCount = [int]$countMatch.Groups[1].Value
    }
    return [pscustomobject]@{
        StartPort = $startPort
        Count     = $portCount
        EndPort   = $startPort + $portCount - 1
        Raw       = $raw.Trim()
    }
}

function Get-ExcludedPortRanges([ValidateSet('udp', 'tcp')] [string] $Protocol) {
    $raw = & netsh int ipv4 show excludedportrange protocol=$Protocol 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) {
        throw "netsh show excludedportrange ($Protocol) failed (exit $LASTEXITCODE): $raw"
    }
    $ranges = New-Object System.Collections.Generic.List[object]
    foreach ($line in ($raw -split "`r?`n")) {
        if ($line -match '^\s*(\d+)\s+(\d+)(?:\s+\*)?\s*$') {
            $ranges.Add([pscustomobject]@{
                Start = [int]$Matches[1]
                End   = [int]$Matches[2]
            })
        }
    }
    return [pscustomobject]@{
        Protocol = $Protocol
        Ranges   = @($ranges)
        Raw      = $raw.Trim()
    }
}

function Get-OverlapPortCount([int] $RangeStart, [int] $RangeEnd, [object[]] $ExcludedRanges) {
    $total = 0
    foreach ($r in $ExcludedRanges) {
        $lo = [Math]::Max($RangeStart, [int]$r.Start)
        $hi = [Math]::Min($RangeEnd, [int]$r.End)
        if ($hi -ge $lo) {
            $total += ($hi - $lo + 1)
        }
    }
    return $total
}

function Test-PortExcluded([int] $Port, [object[]] $ExcludedRanges) {
    foreach ($r in $ExcludedRanges) {
        if ($Port -ge [int]$r.Start -and $Port -le [int]$r.End) {
            return $true
        }
    }
    return $false
}

function Select-FreePortPair([int] $CandidatePort, [object[]] $ExcludedUdp, [object[]] $ExcludedTcp, [int] $DynamicStart) {
    $port = $CandidatePort
    while ($port + 1 -lt $DynamicStart) {
        if (-not (Test-PortExcluded $port $ExcludedUdp) -and
            -not (Test-PortExcluded ($port + 1) $ExcludedTcp)) {
            return $port
        }
        $port += 2
    }
    throw "No unexcluded port pair found between $CandidatePort and $DynamicStart"
}

function Get-BenchBuildInfo([string] $BinDir) {
    $exe = Join-Path $BinDir 'stream_quic_bench.exe'
    $infoRaw = & $exe --build-info 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to run --build-info for $exe (exit $LASTEXITCODE): $infoRaw"
    }
    $sha = ''
    $dirty = ''
    foreach ($line in ($infoRaw -split "`r?`n")) {
        if ($line -match '^build_sha=(.+)$') { $sha = $Matches[1].Trim() }
        elseif ($line -match '^build_dirty=(.+)$') { $dirty = $Matches[1].Trim() }
    }
    $hashes = [ordered]@{}
    foreach ($file in @('stream_quic_bench.exe', 'zlink.dll', 'zlinkquic.dll')) {
        $hashes[$file] = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $BinDir $file)).Hash
    }
    return [pscustomobject]@{
        BinDir    = $BinDir
        BuildSha  = $sha
        BuildDirty = $dirty
        Sha256    = $hashes
    }
}

function Get-ProposedBudgetBytes([int] $ConnCount) {
    # Design §2.13 proposed: N * (64 KiB recv + 64 KiB send + 21 KiB fixed)
    return [int64]$ConnCount * (65536 + 65536 + 21 * 1024)
}

function Get-ConfiguredBudgetBytes([int] $ConnCount) {
    # Stream_quic_bench configured (§2.13 updated for 128 KiB recv window + 64 KiB retired chunk):
    # N * (128 KiB + 64 KiB + 64 KiB RCVHWM + 64 KiB SNDHWM + 21 KiB fixed)
    return [int64]$ConnCount * (131072 + 65536 + 65536 + 65536 + 21 * 1024)
}

function Format-GiB([Nullable[int64]] $Bytes) {
    if ($null -eq $Bytes) { return '—' }
    return ('{0:F2} GiB' -f ($Bytes / 1GB))
}

function Format-Bytes([Nullable[int64]] $Bytes) {
    if ($null -eq $Bytes) { return '—' }
    return ('{0:N0}' -f $Bytes)
}

function Test-TierCapacity {
    param(
        [int] $ConnCount,
        [int] $LogicalProcessors,
        [object] $DynUdp,
        [object] $ExcludedUdp,
        [Nullable[int64]] $MaxObservedCombinedWs4k = $null,
        [Nullable[int]] $MaxObservedUdpDelta4k = $null,
        [bool] $Prior4266Observed = $false,
        [int] $PriorPatchedPass4k = 0
    )

    $os = Get-CimInstance Win32_OperatingSystem
    $totalMemBytes = [int64]$os.TotalVisibleMemorySize * 1024
    $freeMemBytes = [int64]$os.FreePhysicalMemory * 1024
    $currentUdp = Get-UdpEndpointCount
    $excludedInDyn = Get-OverlapPortCount $DynUdp.StartPort $DynUdp.EndPort $ExcludedUdp.Ranges
    $usableDynPorts = $DynUdp.Count - $excludedInDyn
    $latest4266 = Get-LatestTcpip4266

    $udpReserve = [Math]::Max(2000, [int][Math]::Ceiling($ConnCount * 0.20))
    $requiredUdpPorts = $ConnCount + $LogicalProcessors + $currentUdp + $udpReserve
    if ($ConnCount -gt 4000 -and $null -ne $MaxObservedUdpDelta4k -and $MaxObservedUdpDelta4k -gt 0) {
        $scaledUdp = [int][Math]::Ceiling(($MaxObservedUdpDelta4k / 4000.0) * $ConnCount) + $currentUdp + 2000
        if ($scaledUdp -gt $requiredUdpPorts) {
            $requiredUdpPorts = $scaledUdp
        }
    }

    $configuredBudget = Get-ConfiguredBudgetBytes $ConnCount
    $proposedBudget = Get-ProposedBudgetBytes $ConnCount
    $osHeadroomBytes = [int64](2.0 * 1GB)

    if ($ConnCount -le 4000) {
        # v9w6 4,000-conn Windows loopback peaked at ~0.46 GiB server + ~6.62 GiB client (~7.1 GiB combined).
        $requiredMemBytes = [int64](9.0 * 1GB)
    } else {
        $floorCombined = $configuredBudget + [int64](4.0 * 1GB)
        if ($null -ne $MaxObservedCombinedWs4k -and $MaxObservedCombinedWs4k -gt 0) {
            $projected = [int64][Math]::Ceiling($MaxObservedCombinedWs4k * ($ConnCount / 4000.0))
            $requiredMemBytes = [Math]::Max($projected, $floorCombined) + $osHeadroomBytes
        } else {
            # Without 4k observation, require conservative 10k combined URO headroom (~14 GiB + 2 GiB OS).
            $requiredMemBytes = $configuredBudget + [int64](11.0 * 1GB) + $osHeadroomBytes
        }
    }

    $reasons = New-Object System.Collections.Generic.List[string]
    $portOk = ($requiredUdpPorts -le $usableDynPorts) -and (-not $Prior4266Observed)
    if ($requiredUdpPorts -gt $usableDynPorts) {
        $reasons.Add("UDP ports insufficient: required=$requiredUdpPorts > usable=$usableDynPorts (dynamic=$($DynUdp.Count), excluded=$excludedInDyn, current=$currentUdp)")
    }
    if ($Prior4266Observed) {
        $reasons.Add('Tcpip 4266 ephemeral port exhaustion occurred in an earlier tier')
    }
    $memOk = ($freeMemBytes -ge $requiredMemBytes)
    if (-not $memOk) {
        $reasons.Add("Free RAM insufficient: free=$(Format-GiB $freeMemBytes) < required=$(Format-GiB $requiredMemBytes) (total=$(Format-GiB $totalMemBytes))")
    }
    if ($ConnCount -gt 4000 -and $PriorPatchedPass4k -eq 0) {
        $reasons.Add('4,000-connection tier had no passing patched baseline to justify scaling to 10,000')
    }

    $canRun = $portOk -and $memOk -and ($reasons.Count -eq 0)
    return [pscustomobject]@{
        Connections             = $ConnCount
        CanRun                  = $canRun
        PortOk                  = $portOk
        MemoryOk                = $memOk
        Reasons                 = @($reasons)
        DynamicUdpStart         = $DynUdp.StartPort
        DynamicUdpCount         = $DynUdp.Count
        ExcludedUdpInDynamic    = $excludedInDyn
        UsableDynamicUdpPorts   = $usableDynPorts
        CurrentUdpEndpoints     = $currentUdp
        LogicalProcessors       = $LogicalProcessors
        RequiredUdpPorts        = $requiredUdpPorts
        TotalMemoryBytes        = $totalMemBytes
        FreeMemoryBytes         = $freeMemBytes
        RequiredMemoryBytes     = $requiredMemBytes
        ProposedBudgetBytes     = $proposedBudget
        ConfiguredBudgetBytes   = $configuredBudget
        MaxObservedCombinedWs4k = $MaxObservedCombinedWs4k
        MaxObservedUdpDelta4k   = $MaxObservedUdpDelta4k
        LatestTcpip4266RecordId = if ($latest4266) { $latest4266.RecordId } else { $null }
    }
}

function Parse-BenchCsv([string] $Path) {
    $data = [ordered]@{
        TrafficRows      = New-Object System.Collections.Generic.List[object]
        FillRows         = New-Object System.Collections.Generic.List[object]
        FillUnblocked    = New-Object System.Collections.Generic.List[object]
        DrainTimeoutRows = New-Object System.Collections.Generic.List[object]
        DrainRouteRows   = New-Object System.Collections.Generic.List[object]
        SampleRows       = New-Object System.Collections.Generic.List[object]
        LifetimeRows     = New-Object System.Collections.Generic.List[object]
        MonitorRows      = New-Object System.Collections.Generic.List[object]
    }
    if (-not (Test-Path -LiteralPath $Path)) {
        return $data
    }
    foreach ($line in (Get-Content -LiteralPath $Path)) {
        $cols = $line -split ','
        if ($cols.Count -lt 3) { continue }
        $kind = $cols[0]
        $cycle = $cols[1]
        if ($cycle -notin @('0', '1')) { continue }
        switch ($kind) {
            'traffic' {
                if ($cycle -eq '1' -and $cols.Count -ge 13) {
                    $data.TrafficRows.Add([pscustomobject]@{
                        Role            = $cols[2]
                        AcceptedTxBytes = [int64]$cols[3]
                        RxBeforeResume  = [int64]$cols[4]
                        RxAfterResume   = [int64]$cols[5]
                        Eagain          = [int64]$cols[6]
                        Writable        = [int64]$cols[7]
                        CapStalls       = [int64]$cols[8]
                        FlowBlockedUs   = [int64]$cols[9]
                        BlockedRoutes   = [int64]$cols[10]
                        SendErrors      = [int64]$cols[11]
                        CanceledSends   = [int64]$cols[12]
                    })
                }
            }
            'fill' {
                if ($cycle -eq '1' -and $cols.Count -ge 6) {
                    $data.FillRows.Add([pscustomobject]@{
                        Role                  = $cols[2]
                        BlockedRoutes         = [int64]$cols[3]
                        ExpectedBlockedRoutes = [int64]$cols[4]
                        Result                = $cols[5]
                    })
                }
            }
            'fill_unblocked' {
                if ($cycle -eq '1' -and $cols.Count -ge 5) {
                    $data.FillUnblocked.Add([pscustomobject]@{
                        Role   = $cols[2]
                        Reason = $cols[3]
                        Routes = [int64]$cols[4]
                    })
                }
            }
            'drain_timeout' {
                if ($cycle -eq '1' -and $cols.Count -ge 7) {
                    $data.DrainTimeoutRows.Add([pscustomobject]@{
                        Role          = $cols[2]
                        ReceivedBytes = [int64]$cols[3]
                        ExpectedBytes = [int64]$cols[4]
                        StalledRoutes = [int64]$cols[5]
                        WindowMs      = [int64]$cols[6]
                    })
                }
            }
            'drain_route' {
                if ($cycle -eq '1' -and $cols.Count -ge 6) {
                    $data.DrainRouteRows.Add([pscustomobject]@{
                        Role          = $cols[2]
                        RoutingIdHex  = $cols[3]
                        ReceivedBytes = [int64]$cols[4]
                        ExpectedBytes = [int64]$cols[5]
                    })
                }
            }
            'sample' {
                if ($cols.Count -ge 15) {
                    $data.SampleRows.Add([pscustomobject]@{
                        Cycle                 = [int]$cycle
                        Phase                 = $cols[2]
                        ElapsedMs             = [int64]$cols[3]
                        ReadyRoutes           = [int64]$cols[4]
                        Handles               = [int64]$cols[5]
                        WorkingSetKiB         = [int64]$cols[6]
                        PeakWorkingSetKiB     = [int64]$cols[7]
                        QuicConnActive        = [int64]$cols[8]
                        QuicConnConnected     = [int64]$cols[9]
                        QuicStreamActive      = [int64]$cols[10]
                        QuicAppReject         = [int64]$cols[11]
                        QuicHandshakeFail     = [int64]$cols[12]
                        ProposedBudgetBytes   = [int64]$cols[13]
                        ConfiguredBudgetBytes = [int64]$cols[14]
                    })
                }
            }
            'lifetime' {
                if ($cycle -eq '1' -and $cols.Count -ge 11) {
                    $data.LifetimeRows.Add([pscustomobject]@{
                        ReadySuccess         = [int64]$cols[2]
                        FailedChecks         = [int64]$cols[3]
                        Accepted             = [int64]$cols[4]
                        Ready                = [int64]$cols[5]
                        Disconnected         = [int64]$cols[6]
                        EventMismatches      = [int64]$cols[7]
                        RemainingReadyRoutes = [int64]$cols[8]
                        CloseMs              = [int64]$cols[9]
                        UnpairedAccepted     = [int64]$cols[10]
                    })
                }
            }
            'monitor_counts' {
                if ($cycle -eq '1' -and $cols.Count -ge 9) {
                    $data.MonitorRows.Add([pscustomobject]@{
                        ExpectedAcceptedReady = [int64]$cols[3]
                        ExpectedDisconnected  = [int64]$cols[4]
                        Accepted              = [int64]$cols[5]
                        Ready                 = [int64]$cols[6]
                        Disconnected          = [int64]$cols[7]
                        Mismatches            = [int64]$cols[8]
                    })
                }
            }
        }
    }
    return $data
}

function Wait-CleanIdle([int] $IdleUdpBaseline, [int] $MaxWaitSec = 60) {
    $remaining = @(Get-Process -Name 'stream_quic_bench' -ErrorAction SilentlyContinue)
    if ($remaining.Count -gt 0) {
        foreach ($proc in $remaining) {
            try { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue } catch {}
        }
        Start-Sleep -Seconds 2
    }
    $deadline = (Get-Date).AddSeconds($MaxWaitSec)
    $udp = Get-UdpEndpointCount
    while ($udp -gt ($IdleUdpBaseline + 100) -and (Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 2
        $udp = Get-UdpEndpointCount
    }
    return $udp
}

function Invoke-V9Trial {
    param(
        [string] $RunName,
        [string] $Variant,
        [string] $BinDir,
        [int] $ConnCount,
        [int] $Port,
        [int] $ControlPort,
        [int] $UdpAbortLimit,
        [int] $IdleUdpBaseline,
        [string] $TierDir
    )

    $runDir = Join-Path $TierDir $RunName
    New-Item -ItemType Directory -Force -Path $runDir | Out-Null
    $runLog = Join-Path $runDir 'run.log'
    function LogRun([string] $Msg) {
        $entry = "$(Get-Date -Format o) $Msg"
        Add-Content -LiteralPath $runLog -Value $entry -Encoding utf8
    }

    $exe = Join-Path $BinDir 'stream_quic_bench.exe'
    $serverCsv = Join-Path $runDir 'server.csv'
    $serverStderr = Join-Path $runDir 'server.stderr'
    $clientCsv = Join-Path $runDir 'client.csv'
    $clientStderr = Join-Path $runDir 'client.stderr'
    $serverMemCsv = Join-Path $runDir 'server-memory.csv'
    $clientMemCsv = Join-Path $runDir 'client-memory.csv'

    $udpBefore = Wait-CleanIdle $IdleUdpBaseline 60
    $trialStart = Get-Date
    $udpPeak = $udpBefore
    $udpGuardAborted = $false
    $watchdogTimeout = $false
    $tcpip4266New = $false
    $tcpip4266RecordId = $null
    $serverPeakWsPolled = [int64]0
    $clientPeakWsPolled = [int64]0
    $serverExit = $null
    $clientExit = $null
    $udpAfter = $null

    LogRun "start run=$RunName variant=$Variant connections=$ConnCount scenario=$Scenario port=$Port control_port=$ControlPort udp_before=$udpBefore udp_abort_limit=$UdpAbortLimit"
    Write-SeriesLog "start $RunName ($Variant, $ConnCount conn, port=$Port/$ControlPort, udp_before=$udpBefore)"

    $commonArgs = @(
        $Scenario,
        '--host', '127.0.0.1',
        '--port', "$Port",
        '--control-port', "$ControlPort",
        '--connections', "$ConnCount"
    )
    $serverArgs = @('server') + $commonArgs + @('--cert', $serverCert, '--key', $serverKey)
    $clientArgs = @('client') + $commonArgs + @('--cert', $caCert)

    'timestamp,working_set_bytes,peak_working_set_bytes' | Set-Content -LiteralPath $serverMemCsv -Encoding utf8
    'timestamp,working_set_bytes,peak_working_set_bytes' | Set-Content -LiteralPath $clientMemCsv -Encoding utf8

    $serverProc = $null
    $clientProc = $null
    $stopwatch = [System.Diagnostics.Stopwatch]::StartNew()
    $watchdogMinutes = if ($ConnCount -le 4000) { 12 } else { 18 }

    try {
        $serverProc = Start-Process -FilePath $exe -ArgumentList $serverArgs `
            -WorkingDirectory $runDir `
            -RedirectStandardOutput $serverCsv `
            -RedirectStandardError $serverStderr `
            -PassThru -WindowStyle Hidden
        LogRun "server_pid=$($serverProc.Id)"

        $readyPattern = [regex]::Escape("waiting for client on 127.0.0.1:$ControlPort")
        $readyDeadline = (Get-Date).AddSeconds(30)
        $ready = $false
        while ((Get-Date) -lt $readyDeadline) {
            $serverProc.Refresh()
            if ($serverProc.HasExited) {
                $serverProc.WaitForExit()
                throw "Server exited before listening (code=$($serverProc.ExitCode))"
            }
            $errText = Get-Content -LiteralPath $serverStderr -Raw -ErrorAction SilentlyContinue
            if ($errText -and ($errText -match $readyPattern)) {
                $ready = $true
                break
            }
            Start-Sleep -Milliseconds 100
        }
        if (-not $ready) {
            throw "Server did not listen on 127.0.0.1:$ControlPort within 30 s"
        }

        $clientProc = Start-Process -FilePath $exe -ArgumentList $clientArgs `
            -WorkingDirectory $runDir `
            -RedirectStandardOutput $clientCsv `
            -RedirectStandardError $clientStderr `
            -PassThru -WindowStyle Hidden
        LogRun "client_pid=$($clientProc.Id)"

        $nextUdpCheck = Get-Date
        $singleExitAt = $null
        while ($true) {
            $serverProc.Refresh()
            $clientProc.Refresh()
            $now = Get-Date
            $iso = $now.ToString('o')

            if (-not $serverProc.HasExited) {
                try {
                    $ws = [int64]$serverProc.WorkingSet64
                    $pk = [int64]$serverProc.PeakWorkingSet64
                    if ($pk -gt $serverPeakWsPolled) { $serverPeakWsPolled = $pk }
                    Add-Content -LiteralPath $serverMemCsv -Value "$iso,$ws,$pk" -Encoding utf8
                } catch {}
            }
            if (-not $clientProc.HasExited) {
                try {
                    $ws = [int64]$clientProc.WorkingSet64
                    $pk = [int64]$clientProc.PeakWorkingSet64
                    if ($pk -gt $clientPeakWsPolled) { $clientPeakWsPolled = $pk }
                    Add-Content -LiteralPath $clientMemCsv -Value "$iso,$ws,$pk" -Encoding utf8
                } catch {}
            }

            if ($serverProc.HasExited -and $clientProc.HasExited) {
                break
            }
            if ($serverProc.HasExited -or $clientProc.HasExited) {
                if ($null -eq $singleExitAt) {
                    $singleExitAt = $now
                    LogRun "one peer exited: server_exited=$($serverProc.HasExited) client_exited=$($clientProc.HasExited)"
                } elseif (($now - $singleExitAt).TotalSeconds -ge 15) {
                    LogRun 'peer grace period (15 s) expired; terminating remaining peer'
                    break
                }
            }

            if ($now -ge $nextUdpCheck) {
                $udp = Get-UdpEndpointCount
                if ($udp -gt $udpPeak) { $udpPeak = $udp }
                $incident = Get-LatestTcpip4266 $trialStart
                if ($incident) {
                    $tcpip4266New = $true
                    $tcpip4266RecordId = $incident.RecordId
                }
                if ($udp -gt $UdpAbortLimit -or $tcpip4266New) {
                    $udpGuardAborted = $true
                    LogRun "UDP_GUARD_ABORT udp=$udp limit=$UdpAbortLimit tcpip4266=$tcpip4266RecordId"
                    break
                }
                $nextUdpCheck = $now.AddSeconds(5)
            }

            if ($stopwatch.Elapsed.TotalMinutes -ge $watchdogMinutes) {
                $watchdogTimeout = $true
                LogRun "WATCHDOG_TIMEOUT minutes=$watchdogMinutes"
                break
            }

            Start-Sleep -Seconds 1
        }
    } finally {
        foreach ($pair in @(@{ Name = 'client'; Proc = $clientProc }, @{ Name = 'server'; Proc = $serverProc })) {
            $p = $pair.Proc
            if ($null -ne $p) {
                $p.Refresh()
                if (-not $p.HasExited) {
                    LogRun "terminating $($pair.Name) pid=$($p.Id)"
                    try { $p.Kill($true) } catch {}
                }
                try { $p.WaitForExit() } catch {}
            }
        }
        if ($null -ne $serverProc) { $serverExit = $serverProc.ExitCode }
        if ($null -ne $clientProc) { $clientExit = $clientProc.ExitCode }
        $stopwatch.Stop()

        $finalIncident = Get-LatestTcpip4266 $trialStart
        if ($finalIncident) {
            $tcpip4266New = $true
            $tcpip4266RecordId = $finalIncident.RecordId
        }
        $udpAfter = Wait-CleanIdle $IdleUdpBaseline 60
        LogRun "end server_exit=$serverExit client_exit=$clientExit elapsed_s=$([Math]::Round($stopwatch.Elapsed.TotalSeconds, 2)) udp_peak=$udpPeak udp_after=$udpAfter udp_guard_aborted=$udpGuardAborted watchdog_timeout=$watchdogTimeout tcpip4266=$tcpip4266RecordId"
    }

    $serverData = Parse-BenchCsv $serverCsv
    $clientData = Parse-BenchCsv $clientCsv

    $serverTraffic = if ($serverData.TrafficRows.Count -gt 0) { $serverData.TrafficRows[$serverData.TrafficRows.Count - 1] } else { $null }
    $clientTraffic = if ($clientData.TrafficRows.Count -gt 0) { $clientData.TrafficRows[$clientData.TrafficRows.Count - 1] } else { $null }
    $serverFill = if ($serverData.FillRows.Count -gt 0) { $serverData.FillRows[$serverData.FillRows.Count - 1] } else { $null }
    $drainTimeout = if ($clientData.DrainTimeoutRows.Count -gt 0) { $clientData.DrainTimeoutRows[$clientData.DrainTimeoutRows.Count - 1] } else { $null }

    $acceptedBytes = if ($null -ne $serverTraffic) { [int64]$serverTraffic.AcceptedTxBytes } else { $null }
    $receivedBytes = if ($null -ne $clientTraffic) { [int64]($clientTraffic.RxBeforeResume + $clientTraffic.RxAfterResume) } else { $null }

    if ($null -ne $drainTimeout -and $null -ne $acceptedBytes -and $null -ne $receivedBytes) {
        if ($drainTimeout.ReceivedBytes -ne $receivedBytes -or $drainTimeout.ExpectedBytes -ne $acceptedBytes) {
            LogRun "WARNING drain_timeout mismatch: timeout=($($drainTimeout.ReceivedBytes)/$($drainTimeout.ExpectedBytes)) traffic=($receivedBytes/$acceptedBytes)"
        }
    }

    $missingBytes = if ($null -ne $acceptedBytes -and $null -ne $receivedBytes) { $acceptedBytes - $receivedBytes } else { $null }
    $stalledRoutes = if ($null -ne $drainTimeout) {
        [int64]$drainTimeout.StalledRoutes
    } elseif ($null -ne $missingBytes -and $missingBytes -eq 0 -and $acceptedBytes -gt 0) {
        [int64]0
    } else {
        $null
    }

    $serverPeakCsvBytes = [int64]0
    foreach ($s in $serverData.SampleRows) {
        $b = [int64]$s.PeakWorkingSetKiB * 1024
        if ($b -gt $serverPeakCsvBytes) { $serverPeakCsvBytes = $b }
    }
    $clientPeakCsvBytes = [int64]0
    foreach ($s in $clientData.SampleRows) {
        $b = [int64]$s.PeakWorkingSetKiB * 1024
        if ($b -gt $clientPeakCsvBytes) { $clientPeakCsvBytes = $b }
    }
    $serverPeakWsBytes = [Math]::Max($serverPeakCsvBytes, $serverPeakWsPolled)
    $clientPeakWsBytes = [Math]::Max($clientPeakCsvBytes, $clientPeakWsPolled)

    $proposedBudget = Get-ProposedBudgetBytes $ConnCount
    $configuredBudget = Get-ConfiguredBudgetBytes $ConnCount
    $budgetSample = $serverData.SampleRows | Where-Object { $_.ConfiguredBudgetBytes -gt 0 } | Select-Object -Last 1
    if ($null -ne $budgetSample) {
        $proposedBudget = [int64]$budgetSample.ProposedBudgetBytes
        $configuredBudget = [int64]$budgetSample.ConfiguredBudgetBytes
    }

    $clientStderrText = if (Test-Path -LiteralPath $clientStderr) { Get-Content -LiteralPath $clientStderr -Raw -ErrorAction SilentlyContinue } else { '' }
    $serverStderrText = if (Test-Path -LiteralPath $serverStderr) { Get-Content -LiteralPath $serverStderr -Raw -ErrorAction SilentlyContinue } else { '' }
    $openingStopped = [bool]($clientStderrText -and ($clientStderrText -match 'QUIC connection stopped during open'))
    $lastOpening = $clientData.SampleRows | Where-Object { $_.Phase -eq 'opening' } | Select-Object -Last 1

    # Exact v9w6 drain verdict:
    # 1) accepted_tx_bytes > 0 and accepted_tx_bytes == received_bytes
    # 2) stalled_routes (>5 s) == 0
    # 3) server_exit == 0 and client_exit == 0
    # 4) no UDP guard abort, watchdog timeout, or Tcpip 4266
    $drainPass = (
        ($null -ne $acceptedBytes) -and ($acceptedBytes -gt 0) -and
        ($null -ne $receivedBytes) -and ($receivedBytes -eq $acceptedBytes) -and
        ($null -ne $stalledRoutes) -and ($stalledRoutes -eq 0) -and
        ($serverExit -eq 0) -and ($clientExit -eq 0) -and
        (-not $udpGuardAborted) -and (-not $watchdogTimeout) -and (-not $tcpip4266New)
    )

    $result = [pscustomobject]@{
        RunName               = $RunName
        Variant               = $Variant
        Connections           = $ConnCount
        Scenario              = $Scenario
        Port                  = $Port
        ControlPort           = $ControlPort
        ElapsedSeconds        = [Math]::Round($stopwatch.Elapsed.TotalSeconds, 2)
        FillResult            = if ($serverFill) { "$($serverFill.BlockedRoutes)/$($serverFill.ExpectedBlockedRoutes) ($($serverFill.Result))" } else { '—' }
        AcceptedBytes         = $acceptedBytes
        ReceivedBytes         = $receivedBytes
        MissingBytes          = $missingBytes
        StalledRoutes         = $stalledRoutes
        ServerExit            = $serverExit
        ClientExit            = $clientExit
        DrainPass             = $drainPass
        ServerPeakWsBytes     = $serverPeakWsBytes
        ClientPeakWsBytes     = $clientPeakWsBytes
        CombinedPeakWsBytes   = $serverPeakWsBytes + $clientPeakWsBytes
        ProposedBudgetBytes   = $proposedBudget
        ConfiguredBudgetBytes = $configuredBudget
        WsWithinConfigured    = ($serverPeakWsBytes -le $configuredBudget)
        WsWithinProposed      = ($serverPeakWsBytes -le $proposedBudget)
        UdpBefore             = $udpBefore
        UdpPeak               = $udpPeak
        UdpDelta              = [Math]::Max(0, $udpPeak - $udpBefore)
        UdpAfter              = $udpAfter
        UdpGuardAborted       = $udpGuardAborted
        WatchdogTimeout       = $watchdogTimeout
        Tcpip4266New          = $tcpip4266New
        Tcpip4266RecordId     = $tcpip4266RecordId
        OpeningStopped        = $openingStopped
        LastOpeningReady      = if ($lastOpening) { $lastOpening.ReadyRoutes } else { $null }
        ClientStderrSummary   = if ($clientStderrText) { (($clientStderrText -split "`r?`n") | Where-Object { $_.Trim() } | Select-Object -First 2) -join ' | ' } else { '' }
        ServerStderrSummary   = if ($serverStderrText) { (($serverStderrText -split "`r?`n") | Where-Object { $_.Trim() } | Select-Object -First 3) -join ' | ' } else { '' }
    }

    $verdictLabel = if ($drainPass) { 'PASS' } else { 'FAIL' }
    Write-SeriesLog "end $RunName verdict=$verdictLabel accepted=$acceptedBytes received=$receivedBytes missing=$missingBytes stalled=$stalledRoutes exit=$serverExit/$clientExit server_ws=$(Format-GiB $serverPeakWsBytes) client_ws=$(Format-GiB $clientPeakWsBytes) udp_peak=$udpPeak elapsed=$($result.ElapsedSeconds)s"
    return $result
}

# --- Runner Environment Snapshot ---
$osInfo = Get-CimInstance Win32_OperatingSystem
$cpuInfo = @(Get-CimInstance Win32_Processor)
$csInfo = Get-CimInstance Win32_ComputerSystem
$logicalProcessors = [int]$csInfo.NumberOfLogicalProcessors
$dynUdp = Get-DynamicUdpRange
$excludedUdp = Get-ExcludedPortRanges 'udp'
$excludedTcp = Get-ExcludedPortRanges 'tcp'
$idleUdpBaseline = Get-UdpEndpointCount
$baselineInfo = Get-BenchBuildInfo $BaselineBin
$patchedInfo = Get-BenchBuildInfo $PatchedBin

if ($baselineInfo.Sha256['zlinkquic.dll'] -eq $patchedInfo.Sha256['zlinkquic.dll']) {
    throw 'Baseline and patched zlinkquic.dll have identical SHA-256 hashes; aborting invalid A/B comparison'
}

$runnerEnv = [pscustomobject]@{
    CapturedAtUtc     = (Get-Date).ToUniversalTime().ToString('o')
    OSCaption         = $osInfo.Caption
    OSVersion         = $osInfo.Version
    OSArchitecture    = $osInfo.OSArchitecture
    TotalMemoryBytes  = [int64]$osInfo.TotalVisibleMemorySize * 1024
    FreeMemoryBytes   = [int64]$osInfo.FreePhysicalMemory * 1024
    LogicalProcessors = $logicalProcessors
    Processors        = @($cpuInfo | Select-Object Name, NumberOfCores, NumberOfLogicalProcessors)
    DynamicUdp        = $dynUdp
    ExcludedUdpCount  = Get-OverlapPortCount $dynUdp.StartPort $dynUdp.EndPort $excludedUdp.Ranges
    IdleUdpEndpoints  = $idleUdpBaseline
    BaselineBuild     = $baselineInfo
    PatchedBuild      = $patchedInfo
}
$runnerEnv | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $ArtifactDir 'runner-env.json') -Encoding utf8
Write-SeriesLog "runner: $($osInfo.Caption) cpus=$logicalProcessors total_ram=$(Format-GiB $runnerEnv.TotalMemoryBytes) free_ram=$(Format-GiB $runnerEnv.FreeMemoryBytes) dynamic_udp=$($dynUdp.StartPort)..$($dynUdp.EndPort) ($($dynUdp.Count) total, $($runnerEnv.ExcludedUdpCount) excluded) idle_udp=$idleUdpBaseline"
Write-SeriesLog "baseline sha=$($baselineInfo.BuildSha) dirty=$($baselineInfo.BuildDirty) zlinkquic=$($baselineInfo.Sha256['zlinkquic.dll'])"
Write-SeriesLog "patched  sha=$($patchedInfo.BuildSha) dirty=$($patchedInfo.BuildDirty) zlinkquic=$($patchedInfo.Sha256['zlinkquic.dll'])"

# --- Execute Tiers ---
$tierSummaries = New-Object System.Collections.Generic.List[object]
$nextPort = $BasePort
$maxCombinedWs4k = $null
$maxUdpDelta4k = $null
$prior4266Observed = $false
$patchedPass4k = 0
$anyHardFailure = $false
$ran4000 = $false

foreach ($connCount in $Connections) {
    $preflight = Test-TierCapacity `
        -ConnCount $connCount `
        -LogicalProcessors $logicalProcessors `
        -DynUdp $dynUdp `
        -ExcludedUdp $excludedUdp `
        -MaxObservedCombinedWs4k $maxCombinedWs4k `
        -MaxObservedUdpDelta4k $maxUdpDelta4k `
        -Prior4266Observed $prior4266Observed `
        -PriorPatchedPass4k $patchedPass4k

    $preflight | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $ArtifactDir "preflight-$connCount.json") -Encoding utf8

    if (-not $preflight.CanRun) {
        $reasonText = ($preflight.Reasons -join '; ')
        Write-SeriesLog "SKIP tier=$connCount preflight failed: $reasonText"
        $tierSummaries.Add([pscustomobject]@{
            Connections = $connCount
            Status      = 'SKIPPED'
            Preflight   = $preflight
            Runs        = @()
        })
        if ($connCount -eq 4000) {
            $anyHardFailure = $true
        }
        continue
    }

    if ($connCount -eq 4000) { $ran4000 = $true }
    $tierDir = Join-Path $ArtifactDir "conn-$connCount"
    New-Item -ItemType Directory -Force -Path $tierDir | Out-Null
    $udpAbortLimit = $preflight.UsableDynamicUdpPorts - 1000
    $runs = New-Object System.Collections.Generic.List[object]

    Write-SeriesLog "RUN tier=$connCount pairs=$Pairs free_ram=$(Format-GiB $preflight.FreeMemoryBytes) required_ram=$(Format-GiB $preflight.RequiredMemoryBytes) usable_udp=$($preflight.UsableDynamicUdpPorts) required_udp=$($preflight.RequiredUdpPorts) abort_udp=$udpAbortLimit"

    for ($pair = 1; $pair -le $Pairs; $pair++) {
        foreach ($spec in @(
            @{ Prefix = 'B'; Variant = 'baseline'; Bin = $BaselineBin },
            @{ Prefix = 'P'; Variant = 'patched';  Bin = $PatchedBin  }
        )) {
            $runName = "$($spec.Prefix)$pair"
            $port = Select-FreePortPair $nextPort $excludedUdp.Ranges $excludedTcp.Ranges $dynUdp.StartPort
            $controlPort = $port + 1
            $nextPort = $port + 4

            $trial = Invoke-V9Trial `
                -RunName $runName `
                -Variant $spec.Variant `
                -BinDir $spec.Bin `
                -ConnCount $connCount `
                -Port $port `
                -ControlPort $controlPort `
                -UdpAbortLimit $udpAbortLimit `
                -IdleUdpBaseline $idleUdpBaseline `
                -TierDir $tierDir

            $runs.Add($trial)

            if ($trial.Tcpip4266New -or $trial.UdpGuardAborted) {
                $prior4266Observed = $true
                $anyHardFailure = $true
            }
            if ($spec.Variant -eq 'patched' -and (-not $trial.DrainPass)) {
                $anyHardFailure = $true
            }
            if ($connCount -eq 4000) {
                if ($null -eq $maxCombinedWs4k -or $trial.CombinedPeakWsBytes -gt $maxCombinedWs4k) {
                    $maxCombinedWs4k = $trial.CombinedPeakWsBytes
                }
                if ($null -eq $maxUdpDelta4k -or $trial.UdpDelta -gt $maxUdpDelta4k) {
                    $maxUdpDelta4k = $trial.UdpDelta
                }
                if ($spec.Variant -eq 'patched' -and $trial.DrainPass) {
                    $patchedPass4k++
                }
            }
        }
    }

    $basePass = @($runs | Where-Object { $_.Variant -eq 'baseline' -and $_.DrainPass }).Count
    $patchPass = @($runs | Where-Object { $_.Variant -eq 'patched' -and $_.DrainPass }).Count
    $tierSummaries.Add([pscustomobject]@{
        Connections  = $connCount
        Status       = if ($patchPass -eq $Pairs) { 'PATCHED_PASS' } else { 'PATCHED_FAIL' }
        BaselinePass = $basePass
        PatchedPass  = $patchPass
        Pairs        = $Pairs
        Preflight    = $preflight
        Runs         = @($runs)
    })
}

# --- Build Summary Report (Markdown + JSON) ---
$md = New-Object System.Collections.Generic.List[string]
$md.Add("# Windows Loopback V9 (``$Scenario``) Baseline vs 0004")
$md.Add('')
$md.Add("- Runner: ``$($osInfo.Caption)`` | Logical CPUs: ``$logicalProcessors`` | Total RAM: ``$(Format-GiB $runnerEnv.TotalMemoryBytes)`` | Free RAM at start: ``$(Format-GiB $runnerEnv.FreeMemoryBytes)``")
$md.Add("- IPv4 dynamic UDP range: ``$($dynUdp.StartPort)..$($dynUdp.EndPort)`` (``$($dynUdp.Count)`` total, ``$($runnerEnv.ExcludedUdpCount)`` excluded, ``$($dynUdp.Count - $runnerEnv.ExcludedUdpCount)`` usable, idle endpoints ``$idleUdpBaseline``)")
$md.Add("- Baseline build: ``$($baselineInfo.BuildSha)`` (dirty=``$($baselineInfo.BuildDirty)``, ``zlinkquic.dll`` SHA-256 ``$($baselineInfo.Sha256['zlinkquic.dll'])``)")
$md.Add("- Patched build (0004): ``$($patchedInfo.BuildSha)`` (dirty=``$($patchedInfo.BuildDirty)``, ``zlinkquic.dll`` SHA-256 ``$($patchedInfo.Sha256['zlinkquic.dll'])``)")
$md.Add('- Verdict criterion (v9w6): `accepted_tx_bytes == received_bytes` (> 0), `stalled_routes (>5 s) == 0`, `server_exit == 0`, `client_exit == 0`, no UDP guard abort / Tcpip 4266.')
$md.Add('')

foreach ($tier in $tierSummaries) {
    $pf = $tier.Preflight
    $md.Add("## $($tier.Connections) Connections — $($tier.Status)")
    $md.Add('')
    $md.Add("- Preflight: Free RAM ``$(Format-GiB $pf.FreeMemoryBytes)`` vs required ``$(Format-GiB $pf.RequiredMemoryBytes)``; usable dynamic UDP ``$($pf.UsableDynamicUdpPorts)`` vs required ``$($pf.RequiredUdpPorts)`` (current ``$($pf.CurrentUdpEndpoints)``).")
    $md.Add("- Design §2.13 server budgets: proposed ``$(Format-Bytes $pf.ProposedBudgetBytes) B`` (``$(Format-GiB $pf.ProposedBudgetBytes)``), configured ``$(Format-Bytes $pf.ConfiguredBudgetBytes) B`` (``$(Format-GiB $pf.ConfiguredBudgetBytes)``).")
    if ($tier.Status -eq 'SKIPPED') {
        $md.Add("- Skipped reason: $($pf.Reasons -join '; ')")
        $md.Add('')
        continue
    }
    $md.Add("- Drain pass count: baseline ``$($tier.BaselinePass)/$($tier.Pairs)``, patched ``$($tier.PatchedPass)/$($tier.Pairs)``.")
    $md.Add('')
    $md.Add('| Run | Variant | Verdict | Accepted B | Received B | Missing B | Stalled (>5s) | Exit S/C | Server Peak WS | vs §2.13 Configured | Client Peak WS | UDP Peak | Elapsed |')
    $md.Add('|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|')
    foreach ($r in $tier.Runs) {
        $vLabel = if ($r.DrainPass) { 'PASS' } elseif ($r.OpeningStopped) { 'FAIL (open)' } elseif ($r.UdpGuardAborted) { 'ABORT (UDP)' } elseif ($r.WatchdogTimeout) { 'ABORT (timeout)' } else { 'FAIL' }
        $wsRatio = if ($r.ConfiguredBudgetBytes -gt 0) {
            $pct = [Math]::Round(($r.ServerPeakWsBytes * 100.0) / $r.ConfiguredBudgetBytes, 1)
            $tag = if ($r.WsWithinConfigured) { 'OK' } else { 'OVER' }
            "$tag ($pct%)"
        } else { '—' }
        $stalledText = if ($null -eq $r.StalledRoutes) { '—' } else { Format-Bytes $r.StalledRoutes }
        $md.Add("| $($r.RunName) | $($r.Variant) | $vLabel | $(Format-Bytes $r.AcceptedBytes) | $(Format-Bytes $r.ReceivedBytes) | $(Format-Bytes $r.MissingBytes) | $stalledText | $($r.ServerExit)/$($r.ClientExit) | $(Format-GiB $r.ServerPeakWsBytes) | $wsRatio | $(Format-GiB $r.ClientPeakWsBytes) | $($r.UdpPeak) | $($r.ElapsedSeconds)s |")
    }
    $md.Add('')
}

$summaryMdPath = Join-Path $ArtifactDir 'summary.md'
$summaryJsonPath = Join-Path $ArtifactDir 'summary.json'
$mdText = ($md -join "`n") + "`n"
Set-Content -LiteralPath $summaryMdPath -Value $mdText -Encoding utf8
[pscustomobject]@{
    RunnerEnv = $runnerEnv
    Tiers     = @($tierSummaries)
    Passed    = ($ran4000 -and (-not $anyHardFailure))
} | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $summaryJsonPath -Encoding utf8

Write-Host ''
Write-Host $mdText

if ($env:GITHUB_STEP_SUMMARY) {
    Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value $mdText -Encoding utf8
}

if (-not $ran4000) {
    Write-Error '4,000-connection V9 tier could not run due to preflight limits.'
    exit 1
}
if ($anyHardFailure) {
    Write-Error 'One or more patched V9 trials failed or hit a UDP/watchdog guard.'
    exit 1
}
exit 0
