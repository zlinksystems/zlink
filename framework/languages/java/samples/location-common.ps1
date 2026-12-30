# Starts and removes the Location server container of one sample run. redis-common.ps1 dot-sources
# this file and owns the port pool and the bounded Docker command that it uses.

# The only place that names the image and its version. The Java and Kotlin runners share it.
$script:ZlinkLocationImageFile = Join-Path (Split-Path -Parent $PSScriptRoot) "location-server-image.txt"

function Remove-ZlinkSampleLocation {
    param([string]$ContainerId)
    if ($ContainerId -match '^[0-9a-f]{12,64}$') {
        Invoke-ZlinkDockerCommand -Arguments @("rm", "-fv", $ContainerId) -AllowFailure | Out-Null
    }
}

# Removes the container of a failed attempt. A docker create that timed out returned no id,
# so look the id up by the name, which only this attempt used.
function Remove-ZlinkSampleLocationAttempt {
    param(
        [AllowEmptyString()][string]$ContainerId,
        [Parameter(Mandatory = $true)][string]$Name
    )

    $exactId = $ContainerId
    if ($exactId -notmatch '^[0-9a-f]{12,64}$') {
        $lookup = Invoke-ZlinkDockerCommand -Arguments @(
            "inspect", "--type", "container", "-f", "{{.Id}}", $Name
        ) -TimeoutSeconds 5 -AllowFailure
        if ($lookup.ExitCode -eq 0) {
            $exactId = $lookup.Output.Trim()
        }
    }
    Remove-ZlinkSampleLocation $exactId
}

function Get-ZlinkSampleLocationImage {
    $image = [System.IO.File]::ReadAllText($script:ZlinkLocationImageFile).Trim()
    $found = Invoke-ZlinkDockerCommand -Arguments @("image", "inspect", $image) `
        -TimeoutSeconds 5 -AllowFailure
    if ($found.ExitCode -ne 0) {
        Write-Host "Pulling the Location server image $image"
        $pulled = Invoke-ZlinkDockerCommand -Arguments @("pull", "--quiet", $image) `
            -TimeoutSeconds 300 -AllowFailure
        if ($pulled.ExitCode -ne 0) {
            throw "The Location server image $image is not available. In a source checkout, " +
                "build it with scripts/location-server/image.sh.`n$($pulled.ErrorOutput)"
        }
    }
    return $image
}

# Waits for the line that the server writes to stdout once it accepts requests. The published
# port accepts TCP before that, so a port check is not enough.
function Wait-ZlinkSampleLocationReady {
    param(
        [Parameter(Mandatory = $true)][string]$ContainerId,
        [int]$TimeoutSeconds = 60
    )

    $startedAt = (Invoke-ZlinkDockerCommand -Arguments @(
        "inspect", "-f", "{{.State.StartedAt}}", $ContainerId
    )).Output
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    while ([DateTime]::UtcNow -lt $deadline) {
        $logs = Invoke-ZlinkDockerCommand -Arguments @(
            "logs", "--since", $startedAt, $ContainerId
        ) -TimeoutSeconds 5 -AllowFailure
        if ($logs.Output -match '(?m)^\{"version":"[^"]*","listen":"[^"]*"\}\r?$') {
            return
        }
        $running = Invoke-ZlinkDockerCommand -Arguments @(
            "inspect", "-f", "{{.State.Running}}", $ContainerId
        ) -TimeoutSeconds 5 -AllowFailure
        if ($running.Output -eq "false") { break }
        Start-Sleep -Milliseconds 100
    }
    $tail = Invoke-ZlinkDockerCommand -Arguments @("logs", "--tail", "20", $ContainerId) `
        -TimeoutSeconds 5 -AllowFailure
    throw "Location server container $ContainerId did not become ready.`n" +
        "$($tail.Output)`n$($tail.ErrorOutput)"
}

# Starts the Location server of this run. Endpoint and Namespace go into the configuration files
# of the roles; ContainerId is for Remove-ZlinkSampleLocation.
function Start-ZlinkSampleLocation {
    param(
        [Parameter(Mandatory = $true)][string]$Scope,
        [Parameter(Mandatory = $true)]
        [ValidateSet("Java", "Kotlin")]
        [string]$Language
    )

    $image = Get-ZlinkSampleLocationImage
    $namespace = ($Scope -replace '^zlink-location-', '') + "-$PID-$(Get-Random -Maximum 100000)"
    # The port is published on 127.0.0.1 only, so the server may listen without TLS.
    $configPath = [System.IO.Path]::GetTempFileName()
    try {
        [System.IO.File]::WriteAllText(
            $configPath,
            '{"data":"/data/store","namespace":"' + $namespace +
                '","listen":"0.0.0.0:2379","allowPlaintext":true}' + "`n",
            [System.Text.UTF8Encoding]::new($false))
        if (-not $IsWindows) {
            # The server does not run as this user.
            & chmod 644 $configPath
        }

        $pool = Get-ZlinkSamplePortPool -Language $Language
        $rangeSize = $pool.LocationMaximum - $pool.LocationMinimum + 1
        $startOffset = Get-Random -Minimum 0 -Maximum $rangeSize
        for ($offset = 0; $offset -lt $rangeSize; $offset++) {
            $hostPort = $pool.LocationMinimum + (($startOffset + $offset) % $rangeSize)
            if (-not (Test-ZlinkSampleTcpPortAvailable -Port $hostPort)) {
                continue
            }

            $name = "$Scope-$PID-$([Guid]::NewGuid().ToString('N'))-$hostPort"
            $containerId = ""
            $ready = $false
            try {
                $created = Invoke-ZlinkDockerCommand -Arguments @(
                    "create", "--name", $name, "-p", "127.0.0.1:${hostPort}:2379", $image
                ) -AllowFailure
                $containerId = $created.Output.Trim()
                if ($created.ExitCode -ne 0 -or $containerId -notmatch '^[0-9a-f]{12,64}$') {
                    $failure = "$($created.Output)`n$($created.ErrorOutput)"
                    if ($failure -match
                        "address already in use|port is already allocated|failed to bind host port") {
                        continue
                    }
                    throw "Failed to create the Location server container: $name (exit=$($created.ExitCode))`n$failure"
                }

                # Replaces the default configuration of the image, which its health check reads too.
                Invoke-ZlinkDockerCommand -Arguments @(
                    "cp", $configPath, "${containerId}:/etc/zlink-location/location.json"
                ) | Out-Null

                $started = Invoke-ZlinkDockerCommand -Arguments @("start", $containerId) -AllowFailure
                if ($started.ExitCode -ne 0) {
                    $failure = "$($started.Output)`n$($started.ErrorOutput)"
                    if ($failure -match
                        "address already in use|port is already allocated|failed to bind host port") {
                        continue
                    }
                    throw "Failed to start the Location server container: $name (exit=$($started.ExitCode))`n$failure"
                }

                Wait-ZlinkSampleLocationReady -ContainerId $containerId
                $running = (Invoke-ZlinkDockerCommand -Arguments @(
                    "inspect", "-f", "{{.State.Running}}", $containerId
                )).Output
                $publishedPort = (Invoke-ZlinkDockerCommand -Arguments @(
                    "inspect", "-f", '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}', $containerId
                )).Output
                if ($running -ne "true" -or $publishedPort -ne "$hostPort") {
                    throw "Failed to inspect the Location server container: $name"
                }
                $ready = $true
                return [PSCustomObject]@{
                    ContainerId = $containerId
                    Endpoint = "http://127.0.0.1:$hostPort"
                    Namespace = $namespace
                }
            } finally {
                if (-not $ready) {
                    Remove-ZlinkSampleLocationAttempt -ContainerId $containerId -Name $name
                }
            }
        }
    } finally {
        Remove-Item -LiteralPath $configPath -Force -ErrorAction SilentlyContinue
    }

    throw "No bindable $Language Location server host port remained in " +
        "$($pool.LocationMinimum)-$($pool.LocationMaximum) for $Scope."
}
