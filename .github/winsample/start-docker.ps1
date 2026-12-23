<#
    GitHub-hosted windows-2025 러너의 WSL2 안에 Linux Docker를 띄우고 DOCKER_HOST로 가리킨다.
    docker job과 samples job이 똑같이 쓴다.

    -ProbeOnly: 이미 띄운 Docker가 살아 있고 이어지는지만 다시 본다(뒤 step에서 쓴다).

    남기는 것: 단계마다 걸린 시간(step summary, -ResultPath의 JSON), GITHUB_ENV의 DOCKER_HOST.
#>
param(
    [string]$ResultPath = '',
    [switch]$ProbeOnly
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$env:WSL_UTF8 = '1'   # 없으면 wsl.exe가 UTF-16으로 찍는다.

$Distro = 'Ubuntu-24.04'
$Images = @('redis:7.2-alpine', 'redis:7-alpine')   # 예제들이 쓰는 두 이미지
$DaemonPort = 2375
$LoopbackProbePort = 29400                          # 예제의 Redis 구간(20000-28099) 밖
$AddressProbePort = 29401
$Stages = [System.Collections.Generic.List[object]]::new()
$script:Note = ''

function Invoke-Stage {
    param([string]$Name, [scriptblock]$Body)
    $script:Note = ''
    $ok = $false
    Write-Host "::group::$Name"
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        & $Body
        $ok = $true
    } finally {
        $seconds = [math]::Round($watch.Elapsed.TotalSeconds, 1)
        Write-Host '::endgroup::'
        Write-Host "$Name — $(if ($ok) { '됨' } else { '안 됨' }), ${seconds}초 $script:Note"
        $Stages.Add([pscustomobject]@{ name = $Name; ok = $ok; seconds = $seconds; note = $script:Note })
    }
}

function Invoke-InstallScript {
    param([string]$Action)
    & wsl.exe -d $Distro -u root --cd $PSScriptRoot -- bash ./install-docker.sh $Action
}

# 처음 답을 받을 때까지 걸린 초. 제한 시간 안에 답이 없으면 $null.
function Measure-DaemonReady {
    param([string]$Address, [int]$TimeoutSeconds)
    $PSNativeCommandUseErrorActionPreference = $false
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    do {
        $client = [System.Net.Sockets.TcpClient]::new()
        try {
            if ($client.ConnectAsync($Address, $DaemonPort).Wait(1000)) {
                & docker -H "tcp://${Address}:$DaemonPort" version *> $null
                if ($LASTEXITCODE -eq 0) { return [math]::Round($watch.Elapsed.TotalSeconds, 1) }
            }
        } catch {
        } finally {
            $client.Dispose()
        }
        Start-Sleep -Milliseconds 200
    } while ($watch.Elapsed.TotalSeconds -lt $TimeoutSeconds)
    return $null
}

function Measure-RedisPong {
    param([string]$Address, [int]$Port, [int]$TimeoutSeconds)
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    do {
        $client = [System.Net.Sockets.TcpClient]::new()
        try {
            if ($client.ConnectAsync($Address, $Port).Wait(1000)) {
                $stream = $client.GetStream()
                $stream.ReadTimeout = 1000
                $ping = [System.Text.Encoding]::ASCII.GetBytes("PING`r`n")
                $stream.Write($ping, 0, $ping.Length)
                $buffer = [byte[]]::new(64)
                $count = $stream.Read($buffer, 0, $buffer.Length)
                if ([System.Text.Encoding]::ASCII.GetString($buffer, 0, $count).StartsWith('+PONG')) {
                    return [math]::Round($watch.Elapsed.TotalSeconds, 1)
                }
            }
        } catch {
        } finally {
            $client.Dispose()
        }
        Start-Sleep -Milliseconds 100
    } while ($watch.Elapsed.TotalSeconds -lt $TimeoutSeconds)
    return $null
}

function Format-Probe {
    param([string]$Label, $Seconds)
    if ($null -eq $Seconds) { "${Label}: 안 됨" } else { "${Label}: 됨(${Seconds}초)" }
}

function Get-WslAddress {
    $address = "$(Invoke-InstallScript address)".Trim()
    if ($address -notmatch '^\d+\.\d+\.\d+\.\d+$') { throw "WSL의 IP를 읽지 못했다: $address" }
    return $address
}

function Connect-Daemon {
    $address = Get-WslAddress
    $viaLocalhost = Measure-DaemonReady '127.0.0.1' 30
    $viaAddress = Measure-DaemonReady $address 10
    $script:Note = (Format-Probe 'localhost' $viaLocalhost) + ', ' + (Format-Probe "WSL IP $address" $viaAddress)
    $script:DaemonAddress = if ($null -ne $viaLocalhost) { '127.0.0.1' } elseif ($null -ne $viaAddress) { $address } else { $null }
    if (-not $script:DaemonAddress) { throw 'Windows에서 dockerd에 닿지 않는다.' }
    $env:DOCKER_HOST = "tcp://$($script:DaemonAddress):$DaemonPort"
    & docker version
}

# 예제와 똑같이 127.0.0.1로 묶은 포트가 실제 판정이다. WSL IP로 묶은 포트는 어느 길이 되는지 적으려고 함께 본다.
function Test-RedisPorts {
    $address = Get-WslAddress
    $names = @('winsample-probe-loopback', 'winsample-probe-address')
    try {
        & docker run -d --name $names[0] -p "127.0.0.1:${LoopbackProbePort}:6379" $Images[0]
        $viaLocalhost = Measure-RedisPong '127.0.0.1' $LoopbackProbePort 30
        & docker run -d --name $names[1] -p "${address}:${AddressProbePort}:6379" $Images[1]
        $viaAddress = Measure-RedisPong $address $AddressProbePort 10
    } finally {
        $PSNativeCommandUseErrorActionPreference = $false
        & docker rm -fv @names
    }
    $script:Note = (Format-Probe '127.0.0.1로 묶은 포트' $viaLocalhost) + ', ' +
        (Format-Probe "WSL IP $address 로 묶은 포트" $viaAddress)
    if ($null -eq $viaLocalhost) {
        throw '127.0.0.1로 묶은 컨테이너 포트가 Windows에서 보이지 않는다. 예제는 이 주소만 쓰므로 돌 수 없다.'
    }
}

# JVM 예제는 docker exec의 출력으로 Redis를 확인한다. 출력이 두 길에서 모두 오는지 보고, 오는 길을 쓴다.
function Test-DockerExec {
    $address = Get-WslAddress
    $name = 'winsample-probe-exec'
    $answers = [ordered]@{}
    try {
        & docker run -d --name $name $Images[0]
        Start-Sleep -Seconds 2
        foreach ($target in @('127.0.0.1', $address)) {
            $PSNativeCommandUseErrorActionPreference = $false
            $good = 0
            $last = ''
            foreach ($try in 1..5) {
                $output = "$(& docker -H "tcp://${target}:$DaemonPort" exec $name redis-cli ping 2>&1)".Trim()
                $last = "종료 코드 $LASTEXITCODE '$output'"
                if ($LASTEXITCODE -eq 0 -and $output -eq 'PONG') { $good++ }
            }
            $answers[$target] = $good
            Write-Host "exec ${target}: 5번 가운데 $good, 마지막 $last"
        }
    } finally {
        $PSNativeCommandUseErrorActionPreference = $false
        & docker rm -fv $name
    }
    $script:Note = (@($answers.Keys | ForEach-Object { "${_}: $($answers[$_])/5" }) -join ', ')
    $working = @($answers.Keys | Where-Object { $answers[$_] -eq 5 })
    if (-not $working.Count) { throw 'docker exec의 출력이 어느 길로도 오지 않는다.' }
    if ($env:DOCKER_HOST -notlike "*$($working[0])*") { $env:DOCKER_HOST = "tcp://$($working[0]):$DaemonPort" }
}

$failed = $true
try {
    if (-not $ProbeOnly) {
        Invoke-Stage 'WSL 배포판 설치' {
            # 예제가 CPU와 메모리를 쓰도록 WSL의 몫을 줄인다. 처음 켜기 전에 써야 먹는다.
            Set-Content -LiteralPath (Join-Path $env:USERPROFILE '.wslconfig') -Encoding ascii -Value @(
                '[wsl2]', 'memory=3GB', 'processors=2')
            & wsl.exe --version
            & wsl.exe --install --distribution $Distro --no-launch --web-download
            & wsl.exe --list --verbose
        }
        Invoke-Stage 'WSL2 처음 켜기' {
            & wsl.exe -d $Distro -u root -- uname -a
            # systemd 서비스는 배포판을 살려 두지 못한다. Windows 쪽에서 연 process가 있어야 한다
            # (https://learn.microsoft.com/windows/wsl/systemd). job이 끝나면 러너가 정리한다.
            Start-Process -FilePath wsl.exe -WindowStyle Hidden -ArgumentList @(
                '-d', $Distro, '-u', 'root', '--', 'sleep', 'infinity')
        }
        Invoke-Stage 'Docker Engine 설치' { Invoke-InstallScript packages }
        Invoke-Stage 'dockerd를 TCP로 띄우기' { Invoke-InstallScript daemon }
    }
    Invoke-Stage 'Windows에서 dockerd에 접속' { Connect-Daemon }
    if (-not $ProbeOnly) {
        Invoke-Stage 'Redis 이미지 받기' { foreach ($image in $Images) { & docker pull $image } }
    }
    Invoke-Stage 'Windows에서 Redis PING' { Test-RedisPorts }
    Invoke-Stage 'docker exec의 출력' { Test-DockerExec }
    if ($env:GITHUB_ENV) { "DOCKER_HOST=$env:DOCKER_HOST" >> $env:GITHUB_ENV }
    $failed = $false
} finally {
    $total = [math]::Round(($Stages | Measure-Object seconds -Sum).Sum, 1)
    $rows = @($Stages | ForEach-Object {
        "| $($_.name) | $(if ($_.ok) { '됨' } else { '**안 됨**' }) | $($_.seconds) | $($_.note) |"
    })
    $table = @(
        "### WSL2 안의 Linux Docker$(if ($ProbeOnly) { ' — 다시 확인' })", '',
        '| 단계 | 결과 | 초 | 비고 |', '|---|---|---:|---|') + $rows + "| 합계 | | $total | |" + ''
    $table | Out-Host
    if ($env:GITHUB_STEP_SUMMARY) { $table >> $env:GITHUB_STEP_SUMMARY }
    if ($ResultPath) {
        New-Item -ItemType Directory -Force -Path (Split-Path -Parent $ResultPath) | Out-Null
        ConvertTo-Json -InputObject @($Stages) | Set-Content -LiteralPath $ResultPath
    }
    if ($failed) {
        $PSNativeCommandUseErrorActionPreference = $false
        Write-Host '::group::WSL과 dockerd 진단'
        & wsl.exe --status
        & wsl.exe --list --verbose
        & netsh.exe interface ipv4 show excludedportrange protocol=tcp
        Invoke-InstallScript diagnose
        Write-Host '::endgroup::'
    }
}
