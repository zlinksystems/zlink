$script:ZlinkSampleLocationImageFile = Join-Path (Split-Path -Parent $PSScriptRoot) "location-server-image.txt"

function Remove-SampleLocationContainer {
    param([string]$ContainerId)
    if ($ContainerId -match '^[0-9a-f]{12,64}$') {
        $removed = Invoke-SampleDockerCommand -Arguments @("rm", "-fv", $ContainerId) -AllowFailure
        if ($removed.ExitCode -eq 0) { return }
        $lookup = Invoke-SampleDockerCommand -Arguments @("inspect", "--type", "container", $ContainerId) -AllowFailure
        if ($lookup.ExitCode -ne 0 -and "$($lookup.StdOut)`n$($lookup.StdErr)" -match '(?i)no such (object|container)') { return }
        throw "Failed to remove Location server container $ContainerId. $($removed.StdErr) $($lookup.StdErr)"
    }
}

function Remove-SampleLocationAttempt {
    param([ref]$ContainerId, [string]$Name)
    if ($ContainerId.Value -notmatch '^[0-9a-f]{12,64}$' -and $Name) {
        $lookupFailure = $null
        for ($attempt = 0; $attempt -lt 5; $attempt++) {
            $lookup = Invoke-SampleDockerCommand -Arguments @("inspect", "--type", "container", "-f", "{{.Id}}", $Name) -TimeoutSeconds 5 -AllowFailure
            if ($lookup.ExitCode -eq 0) {
                $ContainerId.Value = $lookup.StdOut.Trim()
                break
            }
            $lookupFailure = "$($lookup.StdOut)`n$($lookup.StdErr)"
            Start-Sleep -Milliseconds 200
        }
        if ($ContainerId.Value -notmatch '^[0-9a-f]{12,64}$') {
            if ($lookupFailure -match '(?i)no such (object|container)') { return }
            throw "Could not inspect Location server attempt $Name. $lookupFailure"
        }
    }
    Remove-SampleLocationContainer $ContainerId.Value
}

function Start-SampleLocationContainer {
    param([Parameter(Mandatory = $true)][string]$Scope)
    $image = [System.IO.File]::ReadAllText($script:ZlinkSampleLocationImageFile).Trim()
    $check = Invoke-SampleDockerCommand -Arguments @("image", "inspect", $image) -TimeoutSeconds 5 -AllowFailure
    if ($check.ExitCode -ne 0) {
        $pull = Invoke-SampleDockerCommand -Arguments @("pull", "--quiet", $image) -TimeoutSeconds 300 -AllowFailure
        if ($pull.ExitCode -ne 0) { throw "Could not pull Location server image $image. $($pull.StdErr)" }
    }
    $namespace = "$Scope-$PID-$([Guid]::NewGuid().ToString('N').Substring(0, 8))"
    $config = [System.IO.Path]::GetTempFileName()
    [System.IO.File]::WriteAllText($config, '{"data":"/data/store","namespace":"' + $namespace + '","listen":"0.0.0.0:2379","allowPlaintext":true}' + "`n")
    $containerId = ""
    $name = $null
    $failures = @()
    try {
        if ([Environment]::OSVersion.Platform -ne [PlatformID]::Win32NT) {
            [System.IO.File]::SetUnixFileMode($config, [System.IO.UnixFileMode]::UserRead -bor [System.IO.UnixFileMode]::UserWrite -bor [System.IO.UnixFileMode]::GroupRead -bor [System.IO.UnixFileMode]::OtherRead)
        }
        for ($attempt = 0; $attempt -lt 100; $attempt++) {
            $port = Get-Random -Minimum 22000 -Maximum 22100
            if (-not (Test-SampleTcpPortAvailable -Port $port)) { continue }
            $name = "zlink-location-$Scope-$PID-$([Guid]::NewGuid().ToString('N'))"
            try {
                $created = Invoke-SampleDockerCommand -Arguments @("create", "--name", $name, "-p", "127.0.0.1:${port}:2379", $image) -AllowFailure
                $containerId = $created.StdOut
                if ($created.ExitCode -ne 0 -or $containerId -notmatch '^[0-9a-f]{12,64}$') {
                    $failure = "$($created.StdOut)`n$($created.StdErr)"
                    throw "Failed to create Location server container $name. $failure"
                }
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
                        $name = $null
                        return $result
                    }
                    Start-Sleep -Milliseconds 100
                }
                throw "Location server did not become ready: $($logs.StdOut) $($logs.StdErr)"
            } catch {
                $failure = $_.Exception.Message
                try {
                    Remove-SampleLocationAttempt ([ref]$containerId) $name
                    $name = $null
                    $containerId = ""
                } catch {
                    $failures += $failure
                    $failures += "Location cleanup failed: $($_.Exception.Message)"
                    break
                }
                if ($failure -notmatch '(?i)(address already in use|port is already allocated|failed to bind host port)') {
                    $failures += $failure
                    break
                }
            }
        }
        if (!$failures.Count) { $failures += "No Location server port became available." }
    } catch {
        $failures += $_.Exception.Message
    } finally {
        Remove-Item -LiteralPath $config -Force -ErrorAction SilentlyContinue
        if ($name) {
            try { Remove-SampleLocationAttempt ([ref]$containerId) $name }
            catch { $failures += "Final Location cleanup failed: $($_.Exception.Message)" }
        }
    }
    throw ($failures -join [Environment]::NewLine)
}
