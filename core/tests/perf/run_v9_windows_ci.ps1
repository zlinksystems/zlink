# SPDX-License-Identifier: MPL-2.0
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [string] $VariantABin,
    [Parameter(Mandatory)]
    [string] $VariantBBin,
    [Parameter(Mandatory)]
    [string] $VariantCBin,
    [string[]] $RunOrder = @('a', 'b', 'c', 'c', 'b', 'a'),
    [ValidateRange(1, 16)]
    [int] $JobId = 1,
    [string] $CertDir = (Join-Path $PSScriptRoot '..\certs\gen'),
    [Parameter(Mandatory)]
    [string] $ArtifactDir,
    [ValidateRange(4, 10000)]
    [int] $Connections = 4000,
    [ValidateRange(2, 64)]
    [int] $SmokeConnections = 4,
    [ValidateSet('pause-server', 'pause-client', 'pause-both')]
    [string] $Scenario = 'pause-server',
    [ValidateRange(1024, 48000)]
    [int] $BasePort = 47100,
    [switch] $SmokeOnly,
    [switch] $SkipSmoke
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

$variantMeta = [ordered]@{
    'a' = [pscustomobject]@{ Key = 'a'; Label = '가 (URO default)'; Bin = (Resolve-Path -LiteralPath $VariantABin).Path; MinBlock = 65536; MaxBlock = 131072 }
    'b' = [pscustomobject]@{ Key = 'b'; Label = '나 (URO capped 5888B)'; Bin = (Resolve-Path -LiteralPath $VariantBBin).Path; MinBlock = 5888; MaxBlock = 16368 }
    'c' = [pscustomobject]@{ Key = 'c'; Label = '다 (URO off 1472B)'; Bin = (Resolve-Path -LiteralPath $VariantCBin).Path; MinBlock = 1472; MaxBlock = 4096 }
}

foreach ($entry in $RunOrder) {
    if (-not $variantMeta.Contains($entry)) {
        throw "Unknown variant '$entry' in -RunOrder (expected a, b, or c)"
    }
}

$CertDir = (Resolve-Path -LiteralPath $CertDir).Path
New-Item -ItemType Directory -Force -Path $ArtifactDir | Out-Null
$ArtifactDir = (Resolve-Path -LiteralPath $ArtifactDir).Path

$serverCert = Join-Path $CertDir 'server.crt'
$serverKey = Join-Path $CertDir 'server.key'
$caCert = Join-Path $CertDir 'ca.crt'
foreach ($req in @($serverCert, $serverKey, $caCert)) {
    if (-not (Test-Path -LiteralPath $req)) {
        throw "Missing required certificate input: $req"
    }
}
foreach ($v in $variantMeta.Values) {
    foreach ($f in @('stream_quic_bench.exe', 'zlink.dll', 'zlinkquic.dll')) {
        $p = Join-Path $v.Bin $f
        if (-not (Test-Path -LiteralPath $p)) {
            throw "Missing required test binary for variant $($v.Key): $p"
        }
    }
}

$seriesLog = Join-Path $ArtifactDir 'series.log'
function Write-SeriesLog([string] $Message) {
    $line = "$(Get-Date -Format o) [job=$JobId] $Message"
    Write-Host $line
    Add-Content -LiteralPath $seriesLog -Value $line -Encoding utf8
}

function Get-UdpEndpointCount {
    return @(Get-NetUDPEndpoint -ErrorAction Stop).Count
}

function Test-LocalPortBusy([int] $UdpPort, [int] $TcpPort) {
    $udpHit = @(Get-NetUDPEndpoint -LocalPort $UdpPort -ErrorAction SilentlyContinue)
    if ($udpHit.Count -gt 0) { return $true }
    $tcpHit = @(Get-NetTCPConnection -LocalPort $TcpPort -ErrorAction SilentlyContinue |
        Where-Object { $_.State -ne 'TimeWait' -and $_.State -ne 'Closed' })
    return ($tcpHit.Count -gt 0)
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
    $ranges = [System.Collections.Generic.List[object]]::new()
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
            -not (Test-PortExcluded ($port + 1) $ExcludedTcp) -and
            -not (Test-LocalPortBusy $port ($port + 1))) {
            return $port
        }
        $port += 2
    }
    throw "No unexcluded free port pair found between $CandidatePort and $DynamicStart"
}

function Get-BenchBuildInfo([string] $BinDir) {
    $exe = Join-Path $BinDir 'stream_quic_bench.exe'
    $infoRaw = & $exe --build-info 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to run --build-info for $exe (exit $LASTEXITCODE): $infoRaw"
    }
    $sha = ''
    $dirty = ''
    $diag = ''
    foreach ($line in ($infoRaw -split "`r?`n")) {
        if ($line -match '^build_sha=(.+)$') { $sha = $Matches[1].Trim() }
        elseif ($line -match '^build_dirty=(.+)$') { $dirty = $Matches[1].Trim() }
        elseif ($line -match '^diag_recv_pool=(.+)$') { $diag = $Matches[1].Trim() }
    }
    $hashes = [ordered]@{}
    foreach ($file in @('stream_quic_bench.exe', 'zlink.dll', 'zlinkquic.dll')) {
        $hashes[$file] = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $BinDir $file)).Hash
    }
    return [pscustomobject]@{
        BinDir       = $BinDir
        BuildSha     = $sha
        BuildDirty   = $dirty
        DiagRecvPool = $diag
        Sha256       = $hashes
    }
}

function Get-ProposedBudgetBytes([int] $ConnCount) {
    return [int64]$ConnCount * (65536 + 65536 + 21 * 1024)
}

function Get-ConfiguredBudgetBytes([int] $ConnCount) {
    return [int64]$ConnCount * (131072 + 65536 + 65536 + 65536 + 21 * 1024)
}

function Format-GiB([Nullable[int64]] $Bytes) {
    if ($null -eq $Bytes) { return '—' }
    return ('{0:F2} GiB' -f ($Bytes / 1GB))
}

function Format-MiB([Nullable[int64]] $Bytes) {
    if ($null -eq $Bytes) { return '—' }
    return ('{0:F1} MiB' -f ($Bytes / 1MB))
}

function Format-Bytes([Nullable[int64]] $Bytes) {
    if ($null -eq $Bytes) { return '—' }
    return ('{0:N0}' -f $Bytes)
}

function Format-Pct([Nullable[double]] $Value) {
    if ($null -eq $Value) { return '—' }
    return ('{0:F1}%' -f $Value)
}

function Format-Sec([Nullable[double]] $Value) {
    if ($null -eq $Value) { return '—' }
    return ('{0:F2}s' -f $Value)
}

function Test-TierCapacity {
    param(
        [int] $ConnCount,
        [int] $LogicalProcessors,
        [object] $DynUdp,
        [object] $ExcludedUdp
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
    $configuredBudget = Get-ConfiguredBudgetBytes $ConnCount
    $proposedBudget = Get-ProposedBudgetBytes $ConnCount
    $requiredMemBytes = if ($ConnCount -le 4000) { [int64](9.0 * 1GB) } else { $configuredBudget + [int64](13.0 * 1GB) }

    $reasons = [System.Collections.Generic.List[string]]::new()
    $portOk = ($requiredUdpPorts -le $usableDynPorts)
    if (-not $portOk) {
        $reasons.Add("UDP ports insufficient: required=$requiredUdpPorts > usable=$usableDynPorts (dynamic=$($DynUdp.Count), excluded=$excludedInDyn, current=$currentUdp)")
    }
    $memOk = ($freeMemBytes -ge $requiredMemBytes)
    if (-not $memOk) {
        $reasons.Add("Free RAM insufficient: free=$(Format-GiB $freeMemBytes) < required=$(Format-GiB $requiredMemBytes) (total=$(Format-GiB $totalMemBytes))")
    }

    return [pscustomobject]@{
        Connections             = $ConnCount
        CanRun                  = ($portOk -and $memOk)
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
        LatestTcpip4266RecordId = if ($latest4266) { $latest4266.RecordId } else { $null }
    }
}

function Parse-BenchCsv([string] $Path) {
    $data = [ordered]@{
        TrafficRows       = [System.Collections.Generic.List[object]]::new()
        FillRows          = [System.Collections.Generic.List[object]]::new()
        FillUnblocked     = [System.Collections.Generic.List[object]]::new()
        DrainTimeoutRows  = [System.Collections.Generic.List[object]]::new()
        DrainRouteRows    = [System.Collections.Generic.List[object]]::new()
        DrainDoneRows     = [System.Collections.Generic.List[object]]::new()
        FlowControlRows   = [System.Collections.Generic.List[object]]::new()
        SampleRows        = [System.Collections.Generic.List[object]]::new()
        LifetimeRows      = [System.Collections.Generic.List[object]]::new()
        MonitorRows       = [System.Collections.Generic.List[object]]::new()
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
            'drain_done' {
                if ($cycle -eq '1' -and $cols.Count -ge 4) {
                    $data.DrainDoneRows.Add([pscustomobject]@{
                        Role    = $cols[2]
                        DrainMs = [int64]$cols[3]
                    })
                }
            }
            'flow_control_sample' {
                if ($cycle -eq '1' -and $cols.Count -ge 5) {
                    $data.FlowControlRows.Add([pscustomobject]@{
                        Route     = [int64]$cols[2]
                        BlockedUs = [int64]$cols[3]
                        Increased = ([int]$cols[4] -ne 0)
                    })
                }
            }
            'sample' {
                if ($cols.Count -ge 15) {
                    $hasDiag = ($cols.Count -ge 26)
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
                        ReceivedBytes         = if ($cols.Count -ge 16) { [int64]$cols[15] } else { [int64]0 }
                        FillTxBytesPerS       = if ($cols.Count -ge 17) { [int64]$cols[16] } else { [int64]0 }
                        PrivateUsageBytes     = if ($hasDiag) { [int64]$cols[17] } else { [int64]0 }
                        CoreQueueBytes        = if ($hasDiag) { [int64]$cols[18] } else { [int64]0 }
                        RecvPoolBlockBytes    = if ($hasDiag) { [int64]$cols[19] } else { [int64]0 }
                        RecvPoolLiveBlocks    = if ($hasDiag) { [int64]$cols[20] } else { [int64]0 }
                        RecvPoolPeakBlocks    = if ($hasDiag) { [int64]$cols[21] } else { [int64]0 }
                        RecvPoolLiveBytes     = if ($hasDiag) { [int64]$cols[22] } else { [int64]0 }
                        RecvPoolPeakBytes     = if ($hasDiag) { [int64]$cols[23] } else { [int64]0 }
                        HeapUnreturnedBytes   = if ($hasDiag) { [int64]$cols[24] } else { [int64]0 }
                        RecvPoolPartitions    = if ($hasDiag) { $cols[25] } else { '-' }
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

function Wait-CleanIdle {
    param(
        [int] $IdleUdpBaseline,
        [int] $UdpPort = 0,
        [int] $TcpPort = 0,
        [int] $MaxWaitSec = 60
    )

    $deadline = (Get-Date).AddSeconds($MaxWaitSec)

    # Condition 1: no lingering stream_quic_bench processes remain.
    $remaining = @(Get-Process -Name 'stream_quic_bench' -ErrorAction SilentlyContinue)
    foreach ($proc in $remaining) {
        try { $proc.Kill() } catch {}
    }
    foreach ($proc in $remaining) {
        $leftMs = [int][Math]::Max(1, ($deadline - (Get-Date)).TotalMilliseconds)
        try { [void]$proc.WaitForExit($leftMs) } catch {}
    }
    while (@(Get-Process -Name 'stream_quic_bench' -ErrorAction SilentlyContinue).Count -gt 0) {
        if ((Get-Date) -ge $deadline) {
            throw "Timed out after ${MaxWaitSec}s waiting for lingering stream_quic_bench processes to exit"
        }
        Start-Sleep -Milliseconds 100
    }

    # Condition 2: UDP endpoints returned near baseline and target ports are released.
    $udp = Get-UdpEndpointCount
    while ($true) {
        $udpSettled = ($udp -le ($IdleUdpBaseline + 100))
        $portsFree = ($UdpPort -le 0) -or (-not (Test-LocalPortBusy $UdpPort $TcpPort))
        if ($udpSettled -and $portsFree) {
            break
        }
        if ((Get-Date) -ge $deadline) {
            throw "Timed out after ${MaxWaitSec}s waiting for port release (udp=$udp baseline=$IdleUdpBaseline port=$UdpPort/$TcpPort)"
        }
        Start-Sleep -Milliseconds 200
        $udp = Get-UdpEndpointCount
    }
    return $udp
}

function Measure-DirectionVerdict {
    param(
        [string] $Direction,
        [bool] $Active,
        [object] $SenderTraffic,
        [object] $ReceiverTraffic,
        [object] $SenderFill,
        [object] $ReceiverDrainTimeout,
        [scriptblock] $LogFn
    )

    $accepted = if ($null -ne $SenderTraffic) { [int64]$SenderTraffic.AcceptedTxBytes } else { $null }
    $received = if ($null -ne $ReceiverTraffic) { [int64]($ReceiverTraffic.RxBeforeResume + $ReceiverTraffic.RxAfterResume) } else { $null }
    $sendErrors = if ($null -ne $SenderTraffic) { [int64]$SenderTraffic.SendErrors } else { $null }

    if ($null -ne $ReceiverDrainTimeout -and $null -ne $accepted -and $null -ne $received) {
        if ($ReceiverDrainTimeout.ReceivedBytes -ne $received -or $ReceiverDrainTimeout.ExpectedBytes -ne $accepted) {
            & $LogFn "WARNING $Direction drain_timeout mismatch: timeout=($($ReceiverDrainTimeout.ReceivedBytes)/$($ReceiverDrainTimeout.ExpectedBytes)) traffic=($received/$accepted)"
        }
    }

    $missing = if ($null -ne $accepted -and $null -ne $received) { $accepted - $received } else { $null }
    $stalled = if ($null -ne $ReceiverDrainTimeout) {
        [int64]$ReceiverDrainTimeout.StalledRoutes
    } elseif ($Active -and $null -ne $missing -and $missing -eq 0 -and $accepted -gt 0) {
        [int64]0
    } else {
        $null
    }

    $fillOk = ($null -ne $SenderFill) -and ($SenderFill.Result -eq 'complete')
    $fillText = if ($null -ne $SenderFill) {
        "$($SenderFill.BlockedRoutes)/$($SenderFill.ExpectedBlockedRoutes) ($($SenderFill.Result))"
    } else {
        '—'
    }

    $passed = if (-not $Active) {
        $true
    } else {
        $fillOk -and
        ($null -ne $accepted) -and ($accepted -gt 0) -and
        ($null -ne $received) -and ($received -eq $accepted) -and
        ($null -ne $stalled) -and ($stalled -eq 0) -and
        ($null -ne $sendErrors) -and ($sendErrors -eq 0)
    }

    return [pscustomobject]@{
        Direction     = $Direction
        Active        = $Active
        FillOk        = $fillOk
        FillResult    = $fillText
        AcceptedBytes = $accepted
        ReceivedBytes = $received
        MissingBytes  = $missing
        StalledRoutes = $stalled
        SendErrors    = $sendErrors
        Passed        = $passed
    }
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

    $udpBefore = Wait-CleanIdle -IdleUdpBaseline $IdleUdpBaseline -UdpPort $Port -TcpPort $ControlPort -MaxWaitSec 60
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
    $serverCpuTotalSec = $null
    $serverCpuUserSec = $null
    $serverCpuKernelSec = $null
    $clientCpuTotalSec = $null
    $clientCpuUserSec = $null
    $clientCpuKernelSec = $null
    $udpAfter = $null

    LogRun "start run=$RunName variant=$Variant connections=$ConnCount scenario=$Scenario port=$Port control_port=$ControlPort udp_before=$udpBefore udp_abort_limit=$UdpAbortLimit"
    Write-SeriesLog "start $RunName (variant=$Variant, $ConnCount conn, port=$Port/$ControlPort, udp_before=$udpBefore)"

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
    $watchdogMinutes = if ($ConnCount -le 64) { 2 } elseif ($ConnCount -le 4000) { 12 } else { 18 }

    try {
        $serverProc = Start-Process -FilePath $exe -ArgumentList $serverArgs `
            -WorkingDirectory $runDir `
            -RedirectStandardOutput $serverCsv `
            -RedirectStandardError $serverStderr `
            -PassThru -WindowStyle Hidden
        LogRun "server_pid=$($serverProc.Id)"

        # Condition wait: server announces listening socket on control port (30 s failure deadline).
        $readyPattern = [regex]::Escape("waiting for client on 127.0.0.1:$ControlPort")
        $readyDeadline = (Get-Date).AddSeconds(30)
        $ready = $false
        while ((Get-Date) -lt $readyDeadline) {
            if ($serverProc.WaitForExit(50)) {
                throw "Server exited before listening (code=$($serverProc.ExitCode))"
            }
            $errText = Get-Content -LiteralPath $serverStderr -Raw -ErrorAction SilentlyContinue
            if ($errText -and ($errText -match $readyPattern)) {
                $ready = $true
                break
            }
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

        $nextMemSample = Get-Date
        $nextUdpCheck = Get-Date
        $singleExitAt = $null
        while ($true) {
            $serverProc.Refresh()
            $clientProc.Refresh()
            $now = Get-Date

            if ($now -ge $nextMemSample) {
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
                $nextMemSample = $now.AddSeconds(1)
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

            # Wait directly on process exit event (up to 250 ms) instead of fixed sleep.
            if (-not $serverProc.HasExited) {
                [void]$serverProc.WaitForExit(250)
            } elseif (-not $clientProc.HasExited) {
                [void]$clientProc.WaitForExit(250)
            }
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
        if ($null -ne $serverProc) {
            $serverExit = $serverProc.ExitCode
            try {
                $serverCpuTotalSec = [Math]::Round($serverProc.TotalProcessorTime.TotalSeconds, 3)
                $serverCpuUserSec = [Math]::Round($serverProc.UserProcessorTime.TotalSeconds, 3)
                $serverCpuKernelSec = [Math]::Round($serverProc.PrivilegedProcessorTime.TotalSeconds, 3)
            } catch {}
        }
        if ($null -ne $clientProc) {
            $clientExit = $clientProc.ExitCode
            try {
                $clientCpuTotalSec = [Math]::Round($clientProc.TotalProcessorTime.TotalSeconds, 3)
                $clientCpuUserSec = [Math]::Round($clientProc.UserProcessorTime.TotalSeconds, 3)
                $clientCpuKernelSec = [Math]::Round($clientProc.PrivilegedProcessorTime.TotalSeconds, 3)
            } catch {}
        }
        $stopwatch.Stop()

        $finalIncident = Get-LatestTcpip4266 $trialStart
        if ($finalIncident) {
            $tcpip4266New = $true
            $tcpip4266RecordId = $finalIncident.RecordId
        }
        $udpAfter = Wait-CleanIdle -IdleUdpBaseline $IdleUdpBaseline -UdpPort $Port -TcpPort $ControlPort -MaxWaitSec 60
        LogRun "end server_exit=$serverExit client_exit=$clientExit elapsed_s=$([Math]::Round($stopwatch.Elapsed.TotalSeconds, 2)) server_cpu_s=$serverCpuTotalSec client_cpu_s=$clientCpuTotalSec udp_peak=$udpPeak udp_after=$udpAfter udp_guard_aborted=$udpGuardAborted watchdog_timeout=$watchdogTimeout tcpip4266=$tcpip4266RecordId"
    }

    $serverData = Parse-BenchCsv $serverCsv
    $clientData = Parse-BenchCsv $clientCsv

    $serverTraffic = if ($serverData.TrafficRows.Count -gt 0) { $serverData.TrafficRows[$serverData.TrafficRows.Count - 1] } else { $null }
    $clientTraffic = if ($clientData.TrafficRows.Count -gt 0) { $clientData.TrafficRows[$clientData.TrafficRows.Count - 1] } else { $null }
    $serverFill = if ($serverData.FillRows.Count -gt 0) { $serverData.FillRows[$serverData.FillRows.Count - 1] } else { $null }
    $clientFill = if ($clientData.FillRows.Count -gt 0) { $clientData.FillRows[$clientData.FillRows.Count - 1] } else { $null }
    $serverDrainTimeout = if ($serverData.DrainTimeoutRows.Count -gt 0) { $serverData.DrainTimeoutRows[$serverData.DrainTimeoutRows.Count - 1] } else { $null }
    $clientDrainTimeout = if ($clientData.DrainTimeoutRows.Count -gt 0) { $clientData.DrainTimeoutRows[$clientData.DrainTimeoutRows.Count - 1] } else { $null }
    $serverDrainDone = $serverData.DrainDoneRows | Where-Object { $_.Role -eq 'server' } | Select-Object -Last 1
    $clientDrainDone = $clientData.DrainDoneRows | Where-Object { $_.Role -eq 'client' } | Select-Object -Last 1

    $checkS2C = ($Scenario -ne 'pause-server')
    $checkC2S = ($Scenario -ne 'pause-client')
    $logCb = { param($m) LogRun $m }
    $s2c = Measure-DirectionVerdict -Direction 'S->C' -Active $checkS2C `
        -SenderTraffic $serverTraffic -ReceiverTraffic $clientTraffic `
        -SenderFill $serverFill -ReceiverDrainTimeout $clientDrainTimeout -LogFn $logCb
    $c2s = Measure-DirectionVerdict -Direction 'C->S' -Active $checkC2S `
        -SenderTraffic $clientTraffic -ReceiverTraffic $serverTraffic `
        -SenderFill $clientFill -ReceiverDrainTimeout $serverDrainTimeout -LogFn $logCb

    $serverPeakCsvBytes = [int64]0
    $recvPoolBlockBytes = [int64]0
    $peakRecvPoolBlocks = [int64]0
    $peakRecvPoolBytes = [int64]0
    $maxPrivateUsageBytes = [int64]0
    foreach ($s in $serverData.SampleRows) {
        $b = [int64]$s.PeakWorkingSetKiB * 1024
        if ($b -gt $serverPeakCsvBytes) { $serverPeakCsvBytes = $b }
        if ($s.RecvPoolBlockBytes -gt $recvPoolBlockBytes) { $recvPoolBlockBytes = $s.RecvPoolBlockBytes }
        if ($s.RecvPoolPeakBlocks -gt $peakRecvPoolBlocks) { $peakRecvPoolBlocks = $s.RecvPoolPeakBlocks }
        if ($s.RecvPoolPeakBytes -gt $peakRecvPoolBytes) { $peakRecvPoolBytes = $s.RecvPoolPeakBytes }
        if ($s.PrivateUsageBytes -gt $maxPrivateUsageBytes) { $maxPrivateUsageBytes = $s.PrivateUsageBytes }
    }
    $clientPeakCsvBytes = [int64]0
    foreach ($s in $clientData.SampleRows) {
        $b = [int64]$s.PeakWorkingSetKiB * 1024
        if ($b -gt $clientPeakCsvBytes) { $clientPeakCsvBytes = $b }
    }
    $serverPeakWsBytes = [Math]::Max($serverPeakCsvBytes, $serverPeakWsPolled)
    $clientPeakWsBytes = [Math]::Max($clientPeakCsvBytes, $clientPeakWsPolled)

    # Extract fill_end vs post-fill maximum WorkingSet sample for pre-registered root-cause check.
    $fillEndSample = $serverData.SampleRows | Where-Object { $_.Phase -eq 'fill_end' } | Select-Object -Last 1
    $postFillSamples = @()
    if ($null -ne $fillEndSample) {
        $postFillSamples = @($serverData.SampleRows | Where-Object {
            $_.ElapsedMs -gt $fillEndSample.ElapsedMs -and $_.Phase -in @('drain', 'drain_end', 'closing', 'closed')
        })
    }
    if ($postFillSamples.Count -eq 0) {
        $postFillSamples = @($serverData.SampleRows)
    }
    $maxWsSample = $null
    foreach ($s in $postFillSamples) {
        if ($null -eq $maxWsSample -or $s.WorkingSetKiB -gt $maxWsSample.WorkingSetKiB) {
            $maxWsSample = $s
        }
    }

    $fillEndWsBytes = if ($null -ne $fillEndSample) { [int64]$fillEndSample.WorkingSetKiB * 1024 } else { $null }
    $fillEndPrivateBytes = if ($null -ne $fillEndSample) { [int64]$fillEndSample.PrivateUsageBytes } else { $null }
    $fillEndLiveBytes = if ($null -ne $fillEndSample) { [int64]$fillEndSample.RecvPoolLiveBytes } else { $null }
    $fillEndHeapUnreturnedBytes = if ($null -ne $fillEndSample) { [int64]$fillEndSample.HeapUnreturnedBytes } else { $null }

    $maxSampleWsBytes = if ($null -ne $maxWsSample) { [int64]$maxWsSample.WorkingSetKiB * 1024 } else { $null }
    $maxSampleElapsedMs = if ($null -ne $maxWsSample) { [int64]$maxWsSample.ElapsedMs } else { $null }
    $maxSamplePhase = if ($null -ne $maxWsSample) { $maxWsSample.Phase } else { '—' }
    $maxSamplePrivateBytes = if ($null -ne $maxWsSample) { [int64]$maxWsSample.PrivateUsageBytes } else { $null }
    $maxSampleCoreQueueBytes = if ($null -ne $maxWsSample) { [int64]$maxWsSample.CoreQueueBytes } else { $null }
    $maxSampleLiveBlocks = if ($null -ne $maxWsSample) { [int64]$maxWsSample.RecvPoolLiveBlocks } else { $null }
    $maxSampleLiveBytes = if ($null -ne $maxWsSample) { [int64]$maxWsSample.RecvPoolLiveBytes } else { $null }
    $maxSamplePeakBytes = if ($null -ne $maxWsSample) { [int64]$maxWsSample.RecvPoolPeakBytes } else { $null }
    $maxSampleHeapUnreturnedBytes = if ($null -ne $maxWsSample) { [int64]$maxWsSample.HeapUnreturnedBytes } else { $null }
    $maxSamplePartitions = if ($null -ne $maxWsSample) { $maxWsSample.RecvPoolPartitions } else { '-' }

    $deltaSampleWsBytes = if ($null -ne $maxSampleWsBytes -and $null -ne $fillEndWsBytes) { $maxSampleWsBytes - $fillEndWsBytes } else { $null }
    $deltaPeakWsBytes = if ($null -ne $fillEndWsBytes) { $serverPeakWsBytes - $fillEndWsBytes } else { $null }
    $deltaPrivateBytes = if ($null -ne $maxSamplePrivateBytes -and $null -ne $fillEndPrivateBytes) { $maxSamplePrivateBytes - $fillEndPrivateBytes } else { $null }
    $deltaHeapUnreturnedBytes = if ($null -ne $maxSampleHeapUnreturnedBytes -and $null -ne $fillEndHeapUnreturnedBytes) { $maxSampleHeapUnreturnedBytes - $fillEndHeapUnreturnedBytes } else { $null }

    $liveShareDeltaWsPct = if ($null -ne $deltaSampleWsBytes -and $deltaSampleWsBytes -gt 0 -and $null -ne $maxSampleLiveBytes) {
        [Math]::Round(($maxSampleLiveBytes * 100.0) / $deltaSampleWsBytes, 1)
    } else { $null }
    $liveShareDeltaPeakWsPct = if ($null -ne $deltaPeakWsBytes -and $deltaPeakWsBytes -gt 0 -and $null -ne $maxSampleLiveBytes) {
        [Math]::Round(($maxSampleLiveBytes * 100.0) / $deltaPeakWsBytes, 1)
    } else { $null }
    $peakPoolShareDeltaPeakWsPct = if ($null -ne $deltaPeakWsBytes -and $deltaPeakWsBytes -gt 0 -and $peakRecvPoolBytes -gt 0) {
        [Math]::Round(($peakRecvPoolBytes * 100.0) / $deltaPeakWsBytes, 1)
    } else { $null }
    $liveShareDeltaPrivatePct = if ($null -ne $deltaPrivateBytes -and $deltaPrivateBytes -gt 0 -and $null -ne $maxSampleLiveBytes) {
        [Math]::Round(($maxSampleLiveBytes * 100.0) / $deltaPrivateBytes, 1)
    } else { $null }

    $proposedBudget = Get-ProposedBudgetBytes $ConnCount
    $configuredBudget = Get-ConfiguredBudgetBytes $ConnCount
    $budgetSample = $serverData.SampleRows | Where-Object { $_.ConfiguredBudgetBytes -gt 0 } | Select-Object -Last 1
    if ($null -ne $budgetSample) {
        $proposedBudget = [int64]$budgetSample.ProposedBudgetBytes
        $configuredBudget = [int64]$budgetSample.ConfiguredBudgetBytes
    }

    $fcTotal = $clientData.FlowControlRows.Count
    $fcIncreased = @($clientData.FlowControlRows | Where-Object { $_.Increased }).Count

    $clientStderrText = if (Test-Path -LiteralPath $clientStderr) { Get-Content -LiteralPath $clientStderr -Raw -ErrorAction SilentlyContinue } else { '' }
    $serverStderrText = if (Test-Path -LiteralPath $serverStderr) { Get-Content -LiteralPath $serverStderr -Raw -ErrorAction SilentlyContinue } else { '' }
    $openingStopped = [bool]($clientStderrText -and ($clientStderrText -match 'QUIC connection stopped during open'))
    $fillTimedOut = ($checkS2C -and $null -ne $serverFill -and $serverFill.Result -ne 'complete') -or
                    ($checkC2S -and $null -ne $clientFill -and $clientFill.Result -ne 'complete')

    $drainPass = (
        $s2c.Passed -and
        $c2s.Passed -and
        ($serverExit -eq 0) -and ($clientExit -eq 0) -and
        (-not $udpGuardAborted) -and (-not $watchdogTimeout) -and (-not $tcpip4266New)
    )

    $primaryDir = if ($Scenario -eq 'pause-server') { $c2s } else { $s2c }

    $result = [pscustomobject]@{
        JobId                        = $JobId
        RunName                      = $RunName
        Variant                      = $Variant
        Connections                  = $ConnCount
        Scenario                     = $Scenario
        Port                         = $Port
        ControlPort                  = $ControlPort
        ElapsedSeconds               = [Math]::Round($stopwatch.Elapsed.TotalSeconds, 2)
        ServerDrainMs                = if ($null -ne $serverDrainDone) { [int64]$serverDrainDone.DrainMs } else { $null }
        ClientDrainMs                = if ($null -ne $clientDrainDone) { [int64]$clientDrainDone.DrainMs } else { $null }
        ServerCpuTotalSec            = $serverCpuTotalSec
        ServerCpuUserSec             = $serverCpuUserSec
        ServerCpuKernelSec           = $serverCpuKernelSec
        ClientCpuTotalSec            = $clientCpuTotalSec
        ClientCpuUserSec             = $clientCpuUserSec
        ClientCpuKernelSec           = $clientCpuKernelSec
        FillResult                   = $primaryDir.FillResult
        FillTimedOut                 = $fillTimedOut
        FlowControlIncreased         = $fcIncreased
        FlowControlTotal             = $fcTotal
        AcceptedBytes                = $primaryDir.AcceptedBytes
        ReceivedBytes                = $primaryDir.ReceivedBytes
        MissingBytes                 = $primaryDir.MissingBytes
        StalledRoutes                = $primaryDir.StalledRoutes
        ServerExit                   = $serverExit
        ClientExit                   = $clientExit
        DrainPass                    = $drainPass
        FillEndWsBytes               = $fillEndWsBytes
        FillEndPrivateBytes          = $fillEndPrivateBytes
        FillEndLiveBytes             = $fillEndLiveBytes
        FillEndHeapUnreturnedBytes   = $fillEndHeapUnreturnedBytes
        ServerPeakWsBytes            = $serverPeakWsBytes
        ClientPeakWsBytes            = $clientPeakWsBytes
        CombinedPeakWsBytes          = $serverPeakWsBytes + $clientPeakWsBytes
        ProposedBudgetBytes          = $proposedBudget
        ConfiguredBudgetBytes        = $configuredBudget
        WsWithinConfigured           = ($serverPeakWsBytes -le $configuredBudget)
        RecvPoolBlockBytes           = $recvPoolBlockBytes
        PeakRecvPoolBlocks           = $peakRecvPoolBlocks
        PeakRecvPoolBytes            = $peakRecvPoolBytes
        MaxPrivateUsageBytes         = $maxPrivateUsageBytes
        MaxSampleElapsedMs           = $maxSampleElapsedMs
        MaxSamplePhase               = $maxSamplePhase
        MaxSampleWsBytes             = $maxSampleWsBytes
        MaxSamplePrivateBytes        = $maxSamplePrivateBytes
        MaxSampleCoreQueueBytes      = $maxSampleCoreQueueBytes
        MaxSampleLiveBlocks          = $maxSampleLiveBlocks
        MaxSampleLiveBytes           = $maxSampleLiveBytes
        MaxSamplePeakBytes           = $maxSamplePeakBytes
        MaxSampleHeapUnreturnedBytes = $maxSampleHeapUnreturnedBytes
        MaxSamplePartitions          = $maxSamplePartitions
        DeltaSampleWsBytes           = $deltaSampleWsBytes
        DeltaPeakWsBytes             = $deltaPeakWsBytes
        DeltaPrivateBytes            = $deltaPrivateBytes
        DeltaHeapUnreturnedBytes     = $deltaHeapUnreturnedBytes
        LiveShareDeltaWsPct          = $liveShareDeltaWsPct
        LiveShareDeltaPeakWsPct      = $liveShareDeltaPeakWsPct
        PeakPoolShareDeltaPeakWsPct  = $peakPoolShareDeltaPeakWsPct
        LiveShareDeltaPrivatePct     = $liveShareDeltaPrivatePct
        UdpBefore                    = $udpBefore
        UdpPeak                      = $udpPeak
        UdpDelta                     = [Math]::Max(0, $udpPeak - $udpBefore)
        UdpAfter                     = $udpAfter
        UdpGuardAborted              = $udpGuardAborted
        WatchdogTimeout              = $watchdogTimeout
        Tcpip4266New                 = $tcpip4266New
        Tcpip4266RecordId            = $tcpip4266RecordId
        OpeningStopped               = $openingStopped
        ClientStderrSummary          = if ($clientStderrText) { (($clientStderrText -split "`r?`n") | Where-Object { $_.Trim() } | Select-Object -First 2) -join ' | ' } else { '' }
        ServerStderrSummary          = if ($serverStderrText) { (($serverStderrText -split "`r?`n") | Where-Object { $_.Trim() } | Select-Object -First 3) -join ' | ' } else { '' }
    }

    $verdictLabel = if ($drainPass) { 'PASS' } else { 'FAIL' }
    Write-SeriesLog "end $RunName (variant=$Variant) verdict=$verdictLabel c2s=$($c2s.AcceptedBytes)/$($c2s.ReceivedBytes) exit=$serverExit/$clientExit peak_ws=$(Format-GiB $serverPeakWsBytes) budget_ok=$($result.WsWithinConfigured) block_b=$recvPoolBlockBytes live_at_max=$(Format-MiB $maxSampleLiveBytes) peak_pool=$(Format-MiB $peakRecvPoolBytes) drain_ms=$($result.ServerDrainMs) cpu_s=$serverCpuTotalSec/$clientCpuTotalSec elapsed=$($result.ElapsedSeconds)s"
    return $result
}

# --- Runner Environment Snapshot & Build Verification ---
$osInfo = Get-CimInstance Win32_OperatingSystem
$cpuInfo = @(Get-CimInstance Win32_Processor)
$csInfo = Get-CimInstance Win32_ComputerSystem
$logicalProcessors = [int]$csInfo.NumberOfLogicalProcessors
$dynUdp = Get-DynamicUdpRange
$excludedUdp = Get-ExcludedPortRanges 'udp'
$excludedTcp = Get-ExcludedPortRanges 'tcp'
$idleUdpBaseline = Get-UdpEndpointCount

$builds = [ordered]@{}
foreach ($k in @('a', 'b', 'c')) {
    $info = Get-BenchBuildInfo $variantMeta[$k].Bin
    if ($info.BuildDirty -ne '0') {
        throw "Variant $k build is dirty (build_dirty=$($info.BuildDirty))"
    }
    if ($info.DiagRecvPool -ne '1') {
        throw "Variant $k was not built with ZLINK_QUIC_DIAG_RECV_POOL=1 (diag_recv_pool=$($info.DiagRecvPool))"
    }
    $builds[$k] = $info
}

$dllHashes = @($builds['a'].Sha256['zlinkquic.dll'], $builds['b'].Sha256['zlinkquic.dll'], $builds['c'].Sha256['zlinkquic.dll'])
if (($dllHashes | Select-Object -Unique).Count -ne 3) {
    throw "Variants a/b/c do not have 3 distinct zlinkquic.dll SHA-256 hashes: $($dllHashes -join ', ')"
}

$runnerEnv = [pscustomobject]@{
    JobId             = $JobId
    RunOrder          = @($RunOrder)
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
    Builds            = $builds
}
$runnerEnv | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $ArtifactDir 'runner-env.json') -Encoding utf8
Write-SeriesLog "runner: $($osInfo.Caption) cpus=$logicalProcessors total_ram=$(Format-GiB $runnerEnv.TotalMemoryBytes) free_ram=$(Format-GiB $runnerEnv.FreeMemoryBytes) dynamic_udp=$($dynUdp.StartPort)..$($dynUdp.EndPort) idle_udp=$idleUdpBaseline order=$($RunOrder -join ',')"
foreach ($k in @('a', 'b', 'c')) {
    Write-SeriesLog "variant $k sha=$($builds[$k].BuildSha) diag=$($builds[$k].DiagRecvPool) zlinkquic=$($builds[$k].Sha256['zlinkquic.dll'])"
}

# --- Phase 1: 4-connection smoke verification for all 3 variants (fail fast before 4K) ---
$smokeRuns = [System.Collections.Generic.List[object]]::new()
$nextPort = $BasePort
$blkA = $null
$blkB = $null
$blkC = $null

if (-not $SkipSmoke) {
    $smokeDir = Join-Path $ArtifactDir "smoke-$SmokeConnections"
    New-Item -ItemType Directory -Force -Path $smokeDir | Out-Null
    $smokeUdpAbort = ($dynUdp.Count - $runnerEnv.ExcludedUdpCount) - 1000

    foreach ($k in @('a', 'b', 'c')) {
        $port = Select-FreePortPair $nextPort $excludedUdp.Ranges $excludedTcp.Ranges $dynUdp.StartPort
        $controlPort = $port + 1
        $nextPort = $port + 4
        $smoke = Invoke-V9Trial `
            -RunName "smoke-$k" `
            -Variant $k `
            -BinDir $variantMeta[$k].Bin `
            -ConnCount $SmokeConnections `
            -Port $port `
            -ControlPort $controlPort `
            -UdpAbortLimit $smokeUdpAbort `
            -IdleUdpBaseline $idleUdpBaseline `
            -TierDir $smokeDir
        $smokeRuns.Add($smoke)

        $meta = $variantMeta[$k]
        if (-not $smoke.DrainPass) {
            throw "Smoke test ($SmokeConnections conn) FAILED for variant ${k}: exit=$($smoke.ServerExit)/$($smoke.ClientExit), accepted=$($smoke.AcceptedBytes), received=$($smoke.ReceivedBytes)"
        }
        if ($smoke.RecvPoolBlockBytes -lt $meta.MinBlock -or $smoke.RecvPoolBlockBytes -gt $meta.MaxBlock) {
            throw "Smoke test variant $k unexpected RecvPoolBlockBytes=$($smoke.RecvPoolBlockBytes) (expected $($meta.MinBlock)..$($meta.MaxBlock))"
        }
        if ($smoke.PeakRecvPoolBlocks -le 0 -or $smoke.MaxPrivateUsageBytes -le 0) {
            throw "Smoke test variant $k diagnostic counters missing: peak_blocks=$($smoke.PeakRecvPoolBlocks), private_bytes=$($smoke.MaxPrivateUsageBytes)"
        }
    }
    $blkA = ($smokeRuns | Where-Object { $_.Variant -eq 'a' }).RecvPoolBlockBytes
    $blkB = ($smokeRuns | Where-Object { $_.Variant -eq 'b' }).RecvPoolBlockBytes
    $blkC = ($smokeRuns | Where-Object { $_.Variant -eq 'c' }).RecvPoolBlockBytes
    if (-not ($blkA -gt ($blkB * 4) -and $blkB -gt ($blkC * 2))) {
        throw "Unexpected relative RecvPoolBlockBytes ordering: a=$blkA, b=$blkB, c=$blkC"
    }
    Write-SeriesLog "SMOKE_PASS ($SmokeConnections conn): block_bytes a=$blkA, b=$blkB, c=$blkC"
}

if ($SmokeOnly) {
    $smokeSummary = [pscustomobject]@{
        Scenario         = $Scenario
        SmokeConnections = $SmokeConnections
        BlockBytes       = @{ a = $blkA; b = $blkB; c = $blkC }
        RunnerEnv        = $runnerEnv
        SmokeRuns        = @($smokeRuns)
        Passed           = $true
    }
    $smokeSummary | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $ArtifactDir 'smoke-summary.json') -Encoding utf8
    $smokeMd = @(
        "# Windows V9 URO 4-Connection Smoke Check (a/b/c)",
        "",
        "- Block sizes verified: ``a = $blkA B``, ``b = $blkB B``, ``c = $blkC B`` (all PASS, ``diag_recv_pool=1``)",
        ""
    ) -join "`n"
    Set-Content -LiteralPath (Join-Path $ArtifactDir 'smoke-summary.md') -Value $smokeMd -Encoding utf8
    if ($env:GITHUB_STEP_SUMMARY) {
        Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value $smokeMd -Encoding utf8
    }
    exit 0
}

# --- Phase 2: Preflight and 4,000-connection rotated measurement ---
$preflight = Test-TierCapacity `
    -ConnCount $Connections `
    -LogicalProcessors $logicalProcessors `
    -DynUdp $dynUdp `
    -ExcludedUdp $excludedUdp
$preflight | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $ArtifactDir "preflight-$Connections.json") -Encoding utf8
if (-not $preflight.CanRun) {
    throw "Preflight failed for $Connections connections: $($preflight.Reasons -join '; ')"
}

$tierDir = Join-Path $ArtifactDir "conn-$Connections"
New-Item -ItemType Directory -Force -Path $tierDir | Out-Null
$udpAbortLimit = $preflight.UsableDynamicUdpPorts - 1000
$runs = [System.Collections.Generic.List[object]]::new()
$anyFunctionalFailure = $false
$slotIdx = 0
$variantRep = @{ 'a' = 0; 'b' = 0; 'c' = 0 }

foreach ($k in $RunOrder) {
    $slotIdx++
    $variantRep[$k]++
    $runName = ("S{0:D2}-{1}{2}" -f $slotIdx, $k.ToUpper(), $variantRep[$k])
    $port = Select-FreePortPair $nextPort $excludedUdp.Ranges $excludedTcp.Ranges $dynUdp.StartPort
    $controlPort = $port + 1
    $nextPort = $port + 4

    $trial = Invoke-V9Trial `
        -RunName $runName `
        -Variant $k `
        -BinDir $variantMeta[$k].Bin `
        -ConnCount $Connections `
        -Port $port `
        -ControlPort $controlPort `
        -UdpAbortLimit $udpAbortLimit `
        -IdleUdpBaseline $idleUdpBaseline `
        -TierDir $tierDir

    $runs.Add($trial)
    if (-not $trial.DrainPass) {
        $anyFunctionalFailure = $true
    }
    if ($trial.Tcpip4266New -or $trial.UdpGuardAborted) {
        Write-SeriesLog "Aborting remaining slots in job $JobId due to UDP guard / Tcpip 4266"
        break
    }
}

# --- Build Job Summary (Markdown + JSON) ---
$md = [System.Collections.Generic.List[string]]::new()
$md.Add("# Windows V9 URO A/B/C Job $JobId (``$Scenario``, $Connections conn, order: ``$($RunOrder -join ',')``)")
$md.Add('')
$md.Add("- Runner: ``$($osInfo.Caption)`` | CPUs: ``$logicalProcessors`` | Total RAM: ``$(Format-GiB $runnerEnv.TotalMemoryBytes)`` | Free RAM: ``$(Format-GiB $runnerEnv.FreeMemoryBytes)``")
if (-not $SkipSmoke) {
    $md.Add("- Smoke ($SmokeConnections conn) verified block sizes: ``a = $blkA B``, ``b = $blkB B``, ``c = $blkC B`` (all PASS, ``diag_recv_pool=1``)")
} else {
    $obsA = ($runs | Where-Object { $_.Variant -eq 'a' } | Select-Object -First 1).RecvPoolBlockBytes
    $obsB = ($runs | Where-Object { $_.Variant -eq 'b' } | Select-Object -First 1).RecvPoolBlockBytes
    $obsC = ($runs | Where-Object { $_.Variant -eq 'c' } | Select-Object -First 1).RecvPoolBlockBytes
    $md.Add("- Observed RecvDatagramPool block sizes: ``a = $obsA B``, ``b = $obsB B``, ``c = $obsC B`` (smoke verified in build-and-smoke job)")
}
$md.Add("- §2.13 Configured Server Budget ($Connections conn): ``$(Format-Bytes $preflight.ConfiguredBudgetBytes) B`` (``$(Format-GiB $preflight.ConfiguredBudgetBytes)``)")
$md.Add('')
$md.Add('| Slot | Variant | Func | Fill | C->S Accepted / Recv | Exit | Fill-end WS | Peak WS | vs Budget | Peak Sample live B | Peak Pool B | PrivateUsage | Heap Unret. | live/ΔWS | peakPool/ΔPeakWS | Drain ms* | CPU S/C* |')
$md.Add('|---|---|---|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---|')
foreach ($r in $runs) {
    $func = if ($r.DrainPass) { 'PASS' } elseif ($r.OpeningStopped) { 'FAIL(open)' } elseif ($r.FillTimedOut) { 'FAIL(fill)' } elseif ($r.UdpGuardAborted) { 'ABORT(UDP)' } elseif ($r.WatchdogTimeout) { 'ABORT(to)' } else { 'FAIL' }
    $pct = if ($r.ConfiguredBudgetBytes -gt 0) { [Math]::Round(($r.ServerPeakWsBytes * 100.0) / $r.ConfiguredBudgetBytes, 1) } else { 0 }
    $bTag = if ($r.WsWithinConfigured) { "OK ($pct%)" } else { "OVER ($pct%)" }
    $drainCell = if ($null -ne $r.ServerDrainMs) { "$($r.ServerDrainMs)" } else { '—' }
    $cpuCell = "$(Format-Sec $r.ServerCpuTotalSec) / $(Format-Sec $r.ClientCpuTotalSec)"
    $md.Add("| $($r.RunName) | $($r.Variant) | $func | $($r.FillResult) | $(Format-Bytes $r.AcceptedBytes) / $(Format-Bytes $r.ReceivedBytes) | $($r.ServerExit)/$($r.ClientExit) | $(Format-GiB $r.FillEndWsBytes) | $(Format-GiB $r.ServerPeakWsBytes) | $bTag | $(Format-MiB $r.MaxSampleLiveBytes) | $(Format-MiB $r.PeakRecvPoolBytes) | $(Format-GiB $r.MaxSamplePrivateBytes) | $(Format-MiB $r.MaxSampleHeapUnreturnedBytes) | $(Format-Pct $r.LiveShareDeltaWsPct) | $(Format-Pct $r.PeakPoolShareDeltaPeakWsPct) | $drainCell | $cpuCell |")
}
$md.Add('')
$md.Add('_* Drain ms and Server/Client CPU times are secondary observations and are not used for pass/fail verdicts._')
$md.Add('')

$summaryMdPath = Join-Path $ArtifactDir 'summary.md'
$summaryJsonPath = Join-Path $ArtifactDir 'summary.json'
$mdText = ($md -join "`n") + "`n"
Set-Content -LiteralPath $summaryMdPath -Value $mdText -Encoding utf8
[pscustomobject]@{
    JobId             = $JobId
    Scenario          = $Scenario
    Connections       = $Connections
    RunOrder          = @($RunOrder)
    RunnerEnv         = $runnerEnv
    Preflight         = $preflight
    SmokeRuns         = @($smokeRuns)
    Runs              = @($runs)
    FunctionalPassed  = (-not $anyFunctionalFailure)
} | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $summaryJsonPath -Encoding utf8

Write-Host ''
Write-Host $mdText
if ($env:GITHUB_STEP_SUMMARY) {
    Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value $mdText -Encoding utf8
}

if ($anyFunctionalFailure) {
    Write-Error "One or more trials in job $JobId had a functional/guard failure."
    exit 1
}
exit 0
