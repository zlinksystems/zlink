Set-StrictMode -Version Latest
. "$PSScriptRoot/../../redis-common.ps1"
$ErrorActionPreference = "Stop"

$SampleDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $SampleDir

$LogDir = Join-Path $SampleDir "build/sample-logs"
$FlowLogDir = Join-Path $SampleDir "logs"
$ConfigDir = Join-Path ([IO.Path]::GetTempPath()) ("zlink-bingo-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $LogDir, $FlowLogDir, $ConfigDir | Out-Null
Remove-Item -Force -ErrorAction SilentlyContinue (Join-Path $LogDir "*.log")
Remove-Item -Force -ErrorAction SilentlyContinue (Join-Path $FlowLogDir "*.log")
Remove-Item -Force -ErrorAction SilentlyContinue (Join-Path $ConfigDir "*.properties")

$Gradle = if ($IsWindows) { Join-Path $SampleDir "../../gradlew.bat" } else { Join-Path $SampleDir "../../gradlew" }
$Processes = New-Object System.Collections.Generic.List[System.Diagnostics.Process]
$LocationContainer = $null
$RedisContainer = $null

function Print-Logs {
    param([int]$Status)
    if ($Status -eq 0) { return }
    Get-ChildItem -Path $LogDir -Filter "*.log" -ErrorAction SilentlyContinue | ForEach-Object {
        [Console]::Error.WriteLine("===== $($_.FullName) =====")
        Get-Content -Path $_.FullName -Tail 200 -ErrorAction SilentlyContinue | ForEach-Object {
            [Console]::Error.WriteLine($_)
        }
    }
}

function Cleanup {
    param([int]$Status)
    Print-Logs $Status
    for ($i = $Processes.Count - 1; $i -ge 0; $i--) {
        Stop-ZlinkSampleProcessTree -Process $Processes[$i]
    }
    if ($LocationContainer) {
        Remove-ZlinkSampleLocation $LocationContainer
    }
    if ($RedisContainer) {
        Remove-ZlinkSampleRedis $RedisContainer
    }
    Remove-Item -Recurse -Force -ErrorAction SilentlyContinue $ConfigDir
}

function Wait-Port {
    param([string]$HostName, [int]$Port, [int]$TimeoutSeconds = 60)
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    while ([DateTime]::UtcNow -lt $deadline) {
        $client = [System.Net.Sockets.TcpClient]::new()
        try {
            $connect = $client.BeginConnect($HostName, $Port, $null, $null)
            if ($connect.AsyncWaitHandle.WaitOne(200)) {
                $client.EndConnect($connect)
                return
            }
        } catch {
        } finally {
            $client.Close()
        }
        Start-Sleep -Milliseconds 100
    }
    throw "Timed out waiting for ${HostName}:$Port"
}

function Split-Endpoint {
    param([string]$Endpoint)
    $parts = $Endpoint.Split(":")
    return @{ Host = $parts[0]; Port = [int]$parts[1] }
}

function Invoke-Gradle {
    param([string[]]$Arguments)
    Invoke-ZlinkSampleGradleBuild -GradleExecutable $Gradle -Arguments $Arguments
}

function Get-AppBin {
    param([string]$Project, [string]$Name)
    $binDir = Join-Path $SampleDir "$Project/build/install/$Name/bin"
    return Join-Path $binDir $(if ($IsWindows) { "$Name.bat" } else { $Name })
}

function Start-AppRole {
    param([string]$Project, [string]$Name, [string]$Config, [string]$LogName)
    $logPath = Join-Path $LogDir $LogName
    $errorLogPath = Join-Path $LogDir ($LogName + ".err.log")
    $process = Start-ZlinkSampleProcess -FilePath (Get-AppBin $Project $Name) -ArgumentList @("--config", $Config) -WorkingDirectory $SampleDir -RedirectStandardOutput $logPath -RedirectStandardError $errorLogPath
    $Processes.Add($process)
}

function Protect-ConfigFile {
    param([string]$Path)
    if ($IsWindows) {
        $identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
        & icacls $Path /inheritance:r /grant:r "${identity}:(R,W)" | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Could not restrict config file ACL: $Path" }
    } else {
        & chmod 0600 $Path
        if ($LASTEXITCODE -ne 0) { throw "Could not restrict config file mode: $Path" }
    }
}

function Get-LogCount {
    param([string[]]$Path, [string]$Evidence)
    $existingPaths = @($Path | Where-Object { Test-Path -LiteralPath $_ })
    if ($existingPaths.Count -eq 0) { return 0 }
    return @(Select-String -LiteralPath $existingPaths -Pattern $Evidence -SimpleMatch).Count
}

function Wait-LogCount {
    param([string[]]$Path, [string]$Evidence, [int]$Expected)
    for ($attempt = 0; $attempt -lt 300; $attempt++) {
        $actual = Get-LogCount -Path $Path -Evidence $Evidence
        if ($actual -eq $Expected) { return }
        if ($actual -gt $Expected) {
            throw "Expected $Expected matches for '$Evidence' in $Path, found $actual."
        }
        Start-Sleep -Milliseconds 100
    }
    throw "Timed out waiting for $Expected matches for '$Evidence' in $Path."
}

function Assert-LogCount {
    param([string[]]$Path, [string]$Evidence, [int]$Expected)
    $actual = Get-LogCount -Path $Path -Evidence $Evidence
    if ($actual -ne $Expected) {
        throw "Expected $Expected matches for '$Evidence' in $Path, found $actual."
    }
}

$Status = 1
try {
    $endpoints = @(Get-ZlinkSampleApplicationEndpoints -Language Java -Count 13)
    $apiAChannel = Split-Endpoint $endpoints[0]
    $apiAMesh = Split-Endpoint $endpoints[1]
    $sessionARouter = Split-Endpoint $endpoints[2]
    $playARouter = Split-Endpoint $endpoints[3]
    $sessionAStream = Split-Endpoint $endpoints[4]
    $apiBChannel = Split-Endpoint $endpoints[5]
    $apiBMesh = Split-Endpoint $endpoints[6]
    $sessionBRouter = Split-Endpoint $endpoints[7]
    $playBRouter = Split-Endpoint $endpoints[8]
    $sessionBStream = Split-Endpoint $endpoints[9]
    $apiAMatchmaking = Split-Endpoint $endpoints[10]
    $apiBMatchmaking = Split-Endpoint $endpoints[11]
    $matchmakingRouter = Split-Endpoint $endpoints[12]

    $location = Start-ZlinkSampleLocation "zlink-location-java-sample-bingo" -Language Java
    $LocationContainer = $location.ContainerId
    $redis = Start-ZlinkSampleRedis "zlink-redis-java-sample-bingo" -Language Java
    $RedisContainer = $redis.ContainerId
    $redisEndpoint = $redis.Endpoint
    $redis = Split-Endpoint $redisEndpoint
    Wait-Port $redis.Host $redis.Port
    $redisKeyPrefix = "bingo:java:${PID}:$([Guid]::NewGuid().ToString('N')):"
    $commonProperties = @"
sample.locationEndpoint=$($location.Endpoint)
sample.locationNamespace=$($location.Namespace)
sample.redisEndpoint=$redisEndpoint
sample.redisKeyPrefix=$redisKeyPrefix
sample.logDirectory=$FlowLogDir
sample.apiAChannelEndpoint=tcp://$($apiAChannel.Host):$($apiAChannel.Port)
sample.apiBChannelEndpoint=tcp://$($apiBChannel.Host):$($apiBChannel.Port)
sample.apiAMeshEndpoint=tcp://$($apiAMesh.Host):$($apiAMesh.Port)
sample.apiBMeshEndpoint=tcp://$($apiBMesh.Host):$($apiBMesh.Port)
sample.sessionARouterEndpoint=tcp://$($sessionARouter.Host):$($sessionARouter.Port)
sample.sessionBRouterEndpoint=tcp://$($sessionBRouter.Host):$($sessionBRouter.Port)
sample.playASpotRouterEndpoint=tcp://$($playARouter.Host):$($playARouter.Port)
sample.playBSpotRouterEndpoint=tcp://$($playBRouter.Host):$($playBRouter.Port)
sample.sessionAStreamEndpoint=tcp://$($sessionAStream.Host):$($sessionAStream.Port)
sample.sessionBStreamEndpoint=tcp://$($sessionBStream.Host):$($sessionBStream.Port)
sample.matchmakingRouterEndpoint=tcp://$($matchmakingRouter.Host):$($matchmakingRouter.Port)
"@
    function Write-SampleConfig {
        param([string]$Name, [string]$RoleName, [string]$RoleValue)
        $path = Join-Path $ConfigDir "$Name.properties"
        $matchmakingEndpoint = if ($RoleName -eq "apiNode" -and $RoleValue -eq "b") {
            "tcp://$($apiBMatchmaking.Host):$($apiBMatchmaking.Port)"
        } else {
            "tcp://$($apiAMatchmaking.Host):$($apiAMatchmaking.Port)"
        }
        Set-ZlinkSampleProperties -Path $path -Value "$commonProperties`nsample.apiMatchmakingRouterEndpoint=$matchmakingEndpoint`nsample.$RoleName=$RoleValue"
        Protect-ConfigFile $path
        return $path
    }
    $sessionAConfig = Write-SampleConfig "session-a" "sessionNode" "a"
    $sessionBConfig = Write-SampleConfig "session-b" "sessionNode" "b"
    $apiAConfig = Write-SampleConfig "api-a" "apiNode" "a"
    $apiBConfig = Write-SampleConfig "api-b" "apiNode" "b"
    $playAConfig = Write-SampleConfig "play-a" "playNode" "a"
    $playBConfig = Write-SampleConfig "play-b" "playNode" "b"
    $matchmakingConfig = Write-SampleConfig "matchmaking" "matchmakingNode" "matchmaking"
    $clientConfig = Join-Path $ConfigDir "client.properties"
    Set-ZlinkSampleProperties -Path $clientConfig -Value @(
        "sessionAStreamEndpoint=tcp://$($sessionAStream.Host):$($sessionAStream.Port)",
        "sessionBStreamEndpoint=tcp://$($sessionBStream.Host):$($sessionBStream.Port)"
    )
    Protect-ConfigFile $clientConfig

    Invoke-ZlinkSampleFrameworkJarBuild -FrameworkRoot "../../.." -GradleExecutable $Gradle -Arguments @(
        "--no-daemon",
        ":zlink-framework-core:jar",
        ":zlink-framework-spring-boot-starter:jar",
        ":zlink-framework-locations-etcd:jar",
        ":zlink-framework-codec-protobuf:jar",
        ":zlink-stream-connector:jar",
        "--quiet")

    Invoke-ZlinkSampleGradleBuild -GradleExecutable $Gradle -SettingsPath "standalone.settings.gradle.kts" -Arguments @("--no-daemon", ":Server:Session:installDist", ":Server:Api:installDist", ":Server:Play:installDist", ":Server:Matchmaking:installDist", ":Client:installDist", "--quiet")

    Start-AppRole "Server/Session" "Session" $sessionAConfig "session-a.log"
    Start-AppRole "Server/Matchmaking" "Matchmaking" $matchmakingConfig "matchmaking.log"
    Start-AppRole "Server/Session" "Session" $sessionBConfig "session-b.log"
    Start-AppRole "Server/Api" "Api" $apiAConfig "api-a.log"
    Start-AppRole "Server/Api" "Api" $apiBConfig "api-b.log"
    Start-AppRole "Server/Play" "Play" $playAConfig "play-a.log"
    Start-AppRole "Server/Play" "Play" $playBConfig "play-b.log"

    Wait-Port $sessionARouter.Host $sessionARouter.Port
    Wait-Port $sessionAStream.Host $sessionAStream.Port
    Wait-Port $sessionBRouter.Host $sessionBRouter.Port
    Wait-Port $sessionBStream.Host $sessionBStream.Port
    Wait-Port $apiAChannel.Host $apiAChannel.Port
    Wait-Port $apiBChannel.Host $apiBChannel.Port
    Wait-Port $matchmakingRouter.Host $matchmakingRouter.Port
    Wait-Port $playARouter.Host $playARouter.Port
    Wait-Port $playBRouter.Host $playBRouter.Port

    Wait-LogCount @((Join-Path $LogDir "play-a.log")) "bingo-ready kind=peer-route node=play-a peer=play-b" 1
    Wait-LogCount @((Join-Path $LogDir "play-b.log")) "bingo-ready kind=peer-route node=play-b peer=play-a" 1
    Wait-LogCount @((Join-Path $LogDir "api-a.log")) "bingo-ready kind=mesh-route node=api-a mesh=matchmaking" 1
    Wait-LogCount @((Join-Path $LogDir "api-a.log")) "bingo-ready kind=mesh-route node=api-a mesh=room" 1
    Wait-LogCount @((Join-Path $LogDir "api-b.log")) "bingo-ready kind=mesh-route node=api-b mesh=matchmaking" 1
    Wait-LogCount @((Join-Path $LogDir "api-b.log")) "bingo-ready kind=mesh-route node=api-b mesh=room" 1
    Wait-LogCount @((Join-Path $LogDir "session-a.log")) "bingo-ready kind=mesh-route node=session-a mesh=room" 1
    Wait-LogCount @((Join-Path $LogDir "session-b.log")) "bingo-ready kind=mesh-route node=session-b mesh=room" 1

    $clientLog = Join-Path $LogDir "client.log"
    Invoke-ZlinkSampleExecutable -Executable (Get-AppBin "Client" "Client") `
        -Arguments @("--config", $clientConfig) -OutputPath $clientLog
    if (-not (Select-String -Path $clientLog -Pattern "bingo=completed" -Quiet)) {
        throw "Client completion marker was not found."
    }
    if (-not (Select-String -Path $clientLog -Pattern "stream-handler sample=Bingo client=player1 message=PlayerJoinedNotify" -Quiet)) {
        throw "Client push-receipt evidence was not found."
    }

    $playLogs = @((Join-Path $LogDir "play-a.log"), (Join-Path $LogDir "play-b.log"))
    $sessionLogs = @((Join-Path $LogDir "session-a.log"), (Join-Path $LogDir "session-b.log"))
    $businessEvidence = @(
        "bingo-record fetched actor=player-1 wins=0 losses=0",
        "bingo-record fetched actor=player-2 wins=0 losses=0",
        "bingo-record reported actor=player-1 wins=1 losses=0",
        "bingo-record reported actor=player-2 wins=0 losses=1",
        "bingo-lifecycle room-leave actor=player-1",
        "bingo-lifecycle room-leave actor=player-2",
        "bingo-lifecycle room-leave actor=observer",
        "bingo-lifecycle entry-leave actor=player-1",
        "bingo-lifecycle entry-leave actor=player-2",
        "bingo-lifecycle entry-leave actor=observer",
        "bingo-lifecycle entry-destroy-complete actor=player-1",
        "bingo-lifecycle entry-destroy-complete actor=player-2"
    )
    foreach ($evidence in $businessEvidence) {
        Wait-LogCount $playLogs $evidence 1
    }
    Wait-LogCount $sessionLogs "bingo-lifecycle session-disconnect actor=player-1 destroy=false" 1
    Wait-LogCount $sessionLogs "bingo-lifecycle session-disconnect actor=player-2 destroy=false" 1
    Wait-LogCount $playLogs "bingo-record reported actor=observer" 0
    Wait-LogCount $playLogs "bingo-lifecycle entry-destroy-complete actor=observer" 0
    foreach ($evidence in $businessEvidence) {
        Assert-LogCount $playLogs $evidence 1
    }
    Assert-LogCount $playLogs "bingo-record reported actor=observer" 0
    Assert-LogCount $playLogs "bingo-lifecycle entry-destroy-complete actor=observer" 0
    Assert-LogCount $sessionLogs "bingo-lifecycle session-disconnect actor=player-1 destroy=false" 1
    Assert-LogCount $sessionLogs "bingo-lifecycle session-disconnect actor=player-2 destroy=false" 1

    $Status = 0
    Write-Output "bingo-placement=completed"
} finally {
    Cleanup $Status
}
