param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('install', 'build', 'run', 'verify', 'stop')]
    [string]$Action
)

$ErrorActionPreference = 'Stop'
$RunDirectory = Join-Path $PSScriptRoot '.run'

function Find-FreePort([int]$Start, [int]$End) {
    for ($port = $Start; $port -le $End; $port++) {
        $listener = $null
        try {
            $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $port)
            $listener.Start()
            return $port
        } catch {
        } finally {
            if ($null -ne $listener) { $listener.Stop() }
        }
    }
    throw "no free port in $Start-$End"
}

function Stop-Run {
    $pidFile = Join-Path $RunDirectory 'server.pid'
    $processId = $null
    try {
        if ($null -ne $serverProcess) {
            $processId = $serverProcess.Id
        }
        if (Test-Path -LiteralPath $pidFile) {
            $raw = Get-Content -Raw -LiteralPath $pidFile
            if (-not [string]::IsNullOrWhiteSpace($raw)) {
                $fileServerPid = $raw.Trim()
                $pidInt = 0
                if ($null -eq $processId -and [int]::TryParse($fileServerPid, [ref]$pidInt) -and $pidInt -gt 0) {
                    $processId = $pidInt
                }
            }
        }
        if ($null -ne $processId -and "$processId" -match '^\d+$') {
            taskkill /PID $processId /T /F 2>$null | Out-Null
        }
    } catch {
    }

    $containerFile = Join-Path $RunDirectory 'location.container'
    try {
        $containerId = $null
        if ($null -ne $container) {
            $containerId = "$container".Trim()
        }
        if (Test-Path -LiteralPath $containerFile) {
            $raw = Get-Content -Raw -LiteralPath $containerFile
            if (-not [string]::IsNullOrWhiteSpace($raw)) {
                $fileContainerId = $raw.Trim()
                if ($null -eq $containerId) {
                    $containerId = $fileContainerId
                }
            }
        }
        if ($containerId -match '^[0-9a-f]+$') {
            docker rm -fv $containerId 2>$null | Out-Null
        } elseif ($locationName) {
            docker rm -fv $locationName 2>$null | Out-Null
        }
    } catch {
    }
    try { Remove-Item -Force -ErrorAction Stop -LiteralPath $pidFile } catch {}
    try { Remove-Item -Force -ErrorAction Stop -LiteralPath $containerFile } catch {}
}

function Stop-Startup {
    try {
        if ($null -ne $serverProcess) {
            Stop-Process -Id $serverProcess.Id -Force -ErrorAction Stop
        }
    } catch {
    }
    try {
        if ($null -ne $container -and "$container" -match '^[0-9a-f]+$') {
            docker rm -fv $container 2>$null | Out-Null
        } elseif ($locationName) {
            docker rm -fv $locationName 2>$null | Out-Null
        }
    } catch {
    }
    if ($wrotePidFile) {
        try { Remove-Item -Force -ErrorAction Stop -LiteralPath (Join-Path $RunDirectory 'server.pid') } catch {}
    }
    if ($wroteContainerFile) {
        try { Remove-Item -Force -ErrorAction Stop -LiteralPath (Join-Path $RunDirectory 'location.container') } catch {}
    }
}

Push-Location $PSScriptRoot
try {
    switch ($Action) {
        'install' {
            dotnet restore EngineLobby.sln
            if ($LASTEXITCODE -ne 0) { throw "dotnet restore failed with exit code $LASTEXITCODE" }
        }
        'build' {
            dotnet build EngineLobby.sln -c Release
            if ($LASTEXITCODE -ne 0) { throw "dotnet build failed with exit code $LASTEXITCODE" }
        }
        'run' {
            $pidFile = Join-Path $RunDirectory 'server.pid'
            if (Test-Path -LiteralPath $pidFile) {
                $existingPid = 0
                $pidContents = (Get-Content -Raw -LiteralPath $pidFile).Trim()
                if ([int]::TryParse($pidContents, [ref]$existingPid) -and
                    $existingPid -gt 0 -and
                    (Get-Process -Id $existingPid -ErrorAction SilentlyContinue)) {
                    throw 'Engine Lobby is already running'
                }
            }

            New-Item -ItemType Directory -Force -Path $RunDirectory | Out-Null
            $locationPort = Find-FreePort 22000 22099
            $meshPort = Find-FreePort 22100 22699
            $streamPort = Find-FreePort 22700 23299
            $httpPort = Find-FreePort 23300 23999
            $locationName = "zlink-location-engine-lobby-$PID-$([Guid]::NewGuid().ToString('N').Substring(0, 8))"
            $locationImage = (Get-Content -Raw (Join-Path $PSScriptRoot 'location-server-image.txt')).Trim()
            $locationNamespace = "engine-lobby-$([DateTimeOffset]::UtcNow.ToUnixTimeSeconds())-$PID"
            $container = $null
            $serverProcess = $null
            $wroteContainerFile = $false
            $wrotePidFile = $false
            try {
                $createLines = @(docker create --name $locationName `
                    -p "127.0.0.1:${locationPort}:2379" $locationImage)
                if ($LASTEXITCODE -ne 0) { throw "docker create failed with exit code $LASTEXITCODE" }
                $createIds = @($createLines | ForEach-Object { "$($_)".Trim() } | Where-Object { $_.Length -gt 0 })
                if ($createIds.Count -ne 1 -or $createIds[0] -notmatch '^[0-9a-f]{12,64}$') {
                    throw 'docker create returned an invalid container ID'
                }
                $container = $createIds[0]
                $container | Out-File (Join-Path $RunDirectory 'location.container') -NoNewline
                $wroteContainerFile = $true
                $locationConfig = @{
                    data = '/data/store'
                    namespace = $locationNamespace
                    listen = '0.0.0.0:2379'
                    allowPlaintext = $true
                } | ConvertTo-Json -Compress
                [System.IO.File]::WriteAllText((Join-Path $RunDirectory 'location.json'), $locationConfig + "`n", [System.Text.UTF8Encoding]::new($false))
                docker cp (Join-Path $RunDirectory 'location.json') "${container}:/etc/zlink-location/location.json" | Out-Null
                if ($LASTEXITCODE -ne 0) { throw "docker cp failed with exit code $LASTEXITCODE" }
                docker start $container | Out-Null
                if ($LASTEXITCODE -ne 0) { throw "docker start failed with exit code $LASTEXITCODE" }
                $inspectLines = @(docker inspect -f '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}' $container)
                if ($LASTEXITCODE -ne 0) { throw "docker inspect failed with exit code $LASTEXITCODE" }
                $publishedLines = @($inspectLines | ForEach-Object { "$($_)".Trim() } | Where-Object { $_.Length -gt 0 })
                if ($publishedLines.Count -ne 1 -or $publishedLines[0] -ne $locationPort.ToString()) {
                    $published = ($publishedLines -join ', ')
                    throw "Location server published port mismatch: expected $locationPort, got $published"
                }

                $locationReady = $false
                for ($index = 0; $index -lt 60; $index++) {
                    $logs = docker logs $container 2>&1 | Out-String
                    if ($logs -match '(?m)^\{"version":"[^"]*","listen":"[^"]*"\}\r?$') {
                        $locationReady = $true
                        break
                    }
                    Start-Sleep -Seconds 1
                }
                if (-not $locationReady) { throw 'Location server did not become ready' }

                $settings = @{
                    LocationEndpoint = "http://127.0.0.1:$locationPort"
                    LocationNamespace = $locationNamespace
                    MeshEndpoint = "tcp://127.0.0.1:$meshPort"
                    StreamEndpoint = "ws://127.0.0.1:$streamPort"
                    HttpEndpoint = "http://127.0.0.1:$httpPort"
                }
                $settings | ConvertTo-Json | Set-Content (Join-Path $RunDirectory 'settings.json')
                $streamPort | Out-File (Join-Path $RunDirectory 'stream.port') -NoNewline
                $httpPort | Out-File (Join-Path $RunDirectory 'http.port') -NoNewline

                $serverProcess = Start-Process dotnet -ArgumentList @(
                    'run', '--project', 'Server/EngineLobby.Server.csproj', '-c', 'Release', '--no-build',
                    '--', 'server', (Join-Path $RunDirectory 'settings.json')
                ) -RedirectStandardOutput (Join-Path $RunDirectory 'server.log') `
                  -RedirectStandardError (Join-Path $RunDirectory 'server.err.log') `
                  -PassThru -WindowStyle Hidden
                $serverProcess.Id | Out-File (Join-Path $RunDirectory 'server.pid') -NoNewline
                $wrotePidFile = $true

                $ready = $false
                for ($index = 0; $index -lt 60; $index++) {
                    try {
                        $response = Invoke-RestMethod -Uri "http://127.0.0.1:$httpPort/ready"
                        if ($response.ready) { $ready = $true; break }
                    } catch { Start-Sleep -Seconds 1 }
                    if ($serverProcess.HasExited) { break }
                }
                if (-not $ready) { throw "Engine Lobby did not become ready; see .run/server.err.log" }
                Write-Output 'engine-lobby-server=ready'
            } catch {
                Stop-Startup
                throw
            }
        }
        'verify' {
            $httpPort = (Get-Content -Raw (Join-Path $RunDirectory 'http.port')).Trim()
            $streamPort = (Get-Content -Raw (Join-Path $RunDirectory 'stream.port')).Trim()
            $response = Invoke-RestMethod -Uri "http://127.0.0.1:$httpPort/ready"
            if (-not $response.ready) { throw 'Engine Lobby readiness check failed' }
            dotnet run --project Server/EngineLobby.Server.csproj -c Release --no-build -- `
                probe "ws://127.0.0.1:$streamPort"
            if ($LASTEXITCODE -ne 0) { throw "Engine Lobby probe failed with exit code $LASTEXITCODE" }
        }
        'stop' { Stop-Run }
    }
} finally {
    Pop-Location
}
