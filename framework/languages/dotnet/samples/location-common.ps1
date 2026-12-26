$script:ZlinkSampleLocationImageFile = Join-Path (Split-Path -Parent $PSScriptRoot) "location-server-image.txt"

function Remove-SampleLocationContainer {
    param([string]$ContainerId)
    if ($ContainerId -match '^[0-9a-f]{12,64}$') {
        Invoke-SampleDockerCommand -Arguments @("rm", "-fv", $ContainerId) -AllowFailure | Out-Null
    }
}

function Remove-SampleLocationAttempt {
    param([string]$ContainerId, [string]$Name)
    if ($ContainerId -notmatch '^[0-9a-f]{12,64}$' -and $Name) {
        for ($attempt = 0; $attempt -lt 5; $attempt++) {
            $lookup = Invoke-SampleDockerCommand -Arguments @("inspect", "--type", "container", "-f", "{{.Id}}", $Name) -TimeoutSeconds 5 -AllowFailure
            if ($lookup.ExitCode -eq 0) {
                $ContainerId = $lookup.StdOut
                break
            }
            Start-Sleep -Milliseconds 200
        }
    }
    Remove-SampleLocationContainer $ContainerId
}

function Start-SampleLocationContainer {
    param([Parameter(Mandatory = $true)][string]$Scope)
    $image = [System.IO.File]::ReadAllText($script:ZlinkSampleLocationImageFile).Trim()
    $check = Invoke-SampleDockerCommand -Arguments @("image", "inspect", $image) -TimeoutSeconds 5 -AllowFailure
    if ($check.ExitCode -ne 0) {
        $pull = Invoke-SampleDockerCommand -Arguments @("pull", "--quiet", $image) -TimeoutSeconds 300 -AllowFailure
        if ($pull.ExitCode -ne 0) { throw "Could not pull Location server image $image. $($pull.ErrorOutput)" }
    }
    $namespace = "$Scope-$PID-$([Guid]::NewGuid().ToString('N').Substring(0, 8))"
    $config = [System.IO.Path]::GetTempFileName()
    [System.IO.File]::WriteAllText($config, '{"data":"/data/store","namespace":"' + $namespace + '","listen":"0.0.0.0:2379","allowPlaintext":true}' + "`n")
    $containerId = ""
    try {
        for ($attempt = 0; $attempt -lt 100; $attempt++) {
            $port = Get-Random -Minimum 22000 -Maximum 22100
            if (-not (Test-SampleTcpPortAvailable -Port $port)) { continue }
            $name = "zlink-location-$Scope-$PID-$([Guid]::NewGuid().ToString('N'))"
            $created = Invoke-SampleDockerCommand -Arguments @("create", "--name", $name, "-p", "127.0.0.1:${port}:2379", $image) -AllowFailure
            $containerId = $created.StdOut
            if ($created.ExitCode -ne 0 -or $containerId -notmatch '^[0-9a-f]{12,64}$') {
                $failure = "$($created.StdOut)`n$($created.StdErr)"
                if ($failure -match '(?i)(address already in use|port is already allocated|failed to bind host port)') { continue }
                throw "Failed to create Location server container $name. $failure"
            }
            try {
                Invoke-SampleDockerCommand -Arguments @("cp", $config, "${containerId}:/etc/zlink-location/location.json") | Out-Null
                Invoke-SampleDockerCommand -Arguments @("start", $containerId) | Out-Null
                $deadline = [DateTime]::UtcNow.AddSeconds(60)
                while ([DateTime]::UtcNow -lt $deadline) {
                    $logs = Invoke-SampleDockerCommand -Arguments @("logs", "--tail", "20", $containerId) -AllowFailure
                    if ($logs.StdOut -match '(?m)^\{"version":"[^"]*","listen":"[^"]*"\}$') {
                        $running = Invoke-SampleDockerCommand -Arguments @("inspect", "-f", "{{.State.Running}}", $containerId)
                        $publishedPort = Invoke-SampleDockerCommand -Arguments @("inspect", "-f", '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}', $containerId)
                        if ($running.StdOut -ne "true" -or $publishedPort.StdOut -ne "$port") {
                            throw "Location server container $name did not bind the selected host port $port."
                        }
                        $result = [pscustomobject]@{ ContainerId = $containerId; Endpoint = "http://127.0.0.1:$port"; Namespace = $namespace }
                        $containerId = ""
                        return $result
                    }
                    Start-Sleep -Milliseconds 100
                }
                throw "Location server did not become ready: $($logs.StdOut) $($logs.StdErr)"
            } catch {
                Remove-SampleLocationAttempt $containerId $name
                $containerId = ""
                if ($_.Exception.Message -notmatch '(?i)(address already in use|port is already allocated|failed to bind host port)') { throw }
            }
        }
        throw "No Location server port became available."
    } finally {
        Remove-Item -LiteralPath $config -Force -ErrorAction SilentlyContinue
        Remove-SampleLocationContainer $containerId
    }
}
