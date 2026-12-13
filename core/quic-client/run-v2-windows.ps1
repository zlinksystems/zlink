# SPDX-License-Identifier: MPL-2.0
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [ValidateSet('OpenSSL', 'BuildClient', 'CTest', 'InstallWsl', 'BuildS1', 'Interop')]
    [string] $Step,
    [string] $WindowsOpenSSL = $env:QUIC_OPENSSL_PREFIX,
    [string] $ClientBuildDir = (Join-Path $env:RUNNER_TEMP 'quic-v2-client'),
    [string] $WslBuildDir = '/tmp/zlink-quic-v2',
    [string] $WslOpenSSL
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$repo = (Resolve-Path "$PSScriptRoot/../..").Path
$distro = 'Ubuntu-24.04'
$wsl = @('-d', $distro, '-u', 'root', '--exec')

function ConvertTo-WslPath([string] $Path) {
    (& wsl.exe @wsl wslpath -a ($Path.Replace('\', '/'))).Trim()
}

function Invoke-Cleanup([string] $Action, [ref] $Failure, [scriptblock] $Command) {
    try {
        & $Command
    } catch {
        Write-Host "${Action}: $($_.Exception.Message)"
        if (!$Failure.Value) { $Failure.Value = $_ }
    }
}

function Invoke-Trial([int] $Trial, [string] $Address, [string] $RunDir, [string] $WslRunDir,
                      [string] $WslCerts, [string] $Ca) {
    $ready = Join-Path $RunDir "trial-$Trial.port"
    $serverArgs = $wsl + @('timeout', '--kill-after=5s', '70s',
        "$WslBuildDir/core/bin/test_zlink_quic_v2_server", "$Trial",
        "$WslCerts/server.crt", "$WslCerts/server.key", "$WslRunDir/trial-$Trial.port")
    $server = Start-Job -ScriptBlock {
        $PSNativeCommandUseErrorActionPreference = $false
        & wsl.exe @args
        if ($LASTEXITCODE -ne 0) { throw "S1 fixture exit code $LASTEXITCODE" }
    } -ArgumentList $serverArgs
    $client = $null
    $failure = $null
    try {
        $deadline = [Diagnostics.Stopwatch]::StartNew()
        while (!(Test-Path -LiteralPath $ready) -and $server.State -in @('NotStarted', 'Running') -and
               $deadline.Elapsed.TotalSeconds -lt 15) {
            Start-Sleep -Milliseconds 50
        }
        if (!(Test-Path -LiteralPath $ready)) { throw "Trial $Trial did not publish a UDP port" }
        $port = [int](Get-Content -LiteralPath $ready -Raw).Trim()
        if ($port -lt 1 -or $port -gt 65535) { throw "Trial ${Trial}: invalid UDP port $port" }

        $info = [Diagnostics.ProcessStartInfo]::new()
        $info.FileName = Join-Path $ClientBuildDir 'test_zlink_quic_v2_client.exe'
        $info.UseShellExecute = $false
        $info.RedirectStandardOutput = $true
        $info.RedirectStandardError = $true
        foreach ($argument in @("$Trial", $Address, "$port", $Ca)) {
            $info.ArgumentList.Add($argument)
        }
        $client = [Diagnostics.Process]::Start($info)
        $clientOut = $client.StandardOutput.ReadToEndAsync()
        $clientErr = $client.StandardError.ReadToEndAsync()
        if (!$client.WaitForExit(60000)) { throw "Trial $Trial native client timed out" }
        Write-Host ($clientOut.GetAwaiter().GetResult())
        $stderr = $clientErr.GetAwaiter().GetResult()
        if ($stderr) { Write-Host $stderr }
        if ($client.ExitCode -ne 0) { throw "Trial $Trial native client exit code $($client.ExitCode)" }
    } catch {
        $failure = $_
        Write-Host "Trial $Trial failed: $($_.Exception.Message)"
    } finally {
        if ($client) {
            Invoke-Cleanup "Trial $Trial native client stop" ([ref] $failure) {
                if (!$client.HasExited) {
                    $client.Kill($true)
                    $client.WaitForExit()
                }
            }
            Invoke-Cleanup "Trial $Trial native client disposal" ([ref] $failure) {
                $client.Dispose()
            }
        }
        Invoke-Cleanup "Trial $Trial S1 fixture result" ([ref] $failure) {
            # The guest timeout owns the listener and bounds cleanup after client failure.
            if (!(Wait-Job $server -Timeout 80)) { throw "Trial $Trial S1 fixture did not exit" }
            Receive-Job $server -ErrorAction Continue -ErrorVariable fixtureErrors
            if ($server.State -ne 'Completed') {
                if ($fixtureErrors) { throw $fixtureErrors[0] }
                throw "Trial $Trial S1 fixture failed"
            }
        }
        Invoke-Cleanup "Trial $Trial S1 job cleanup" ([ref] $failure) {
            Remove-Job $server -Force
        }
    }
    if ($failure) { throw $failure }
}

$timer = [Diagnostics.Stopwatch]::StartNew()
try {
    switch ($Step) {
        OpenSSL {
            $flags = $env:QUIC_OPENSSL_WINDOWS_FLAGS -split ' '
            $strawberry = Join-Path $env:SystemDrive 'Strawberry/perl/bin'
            if (Test-Path "$strawberry/perl.exe") { $env:Path = "$strawberry;$env:Path" }
            if ((& perl -e 'print $^O') -ne 'MSWin32') { throw 'OpenSSL needs native Windows Perl' }
            $source = New-Item -ItemType Directory -Path (Join-Path $env:RUNNER_TEMP "quic-openssl-$([guid]::NewGuid())")
            Push-Location $source
            try {
                $archive = "openssl-$env:QUIC_OPENSSL_VERSION.tar.gz"
                $url = "${env:QUIC_OPENSSL_URL}openssl-$env:QUIC_OPENSSL_VERSION/$archive"
                curl.exe --fail --silent --show-error --location --output $archive $url
                if ((Get-FileHash -Algorithm SHA256 $archive).Hash -ne $env:QUIC_OPENSSL_SHA256) {
                    throw 'OpenSSL source SHA-256 mismatch'
                }
                Write-Host "Verified $archive SHA-256 $env:QUIC_OPENSSL_SHA256"
                tar.exe -xzf $archive --strip-components=1
                $prefix = $WindowsOpenSSL.Replace('\', '/')
                perl Configure @flags "--prefix=$prefix" "--openssldir=$prefix/ssl"
                nmake.exe /nologo
                nmake.exe /nologo install_sw
            } finally {
                Pop-Location
                if ($source.Parent.FullName -eq (Get-Item -LiteralPath $env:RUNNER_TEMP).FullName) {
                    Remove-Item -LiteralPath $source.FullName -Recurse
                }
            }
        }
        BuildClient {
            cmake -S "$repo/core/quic-client" -B $ClientBuildDir -G Ninja -DCMAKE_BUILD_TYPE=Release "-DZLINK_CLIENT_OPENSSL_ROOT=$WindowsOpenSSL"
            cmake --build $ClientBuildDir --parallel 4
        }
        CTest {
            ctest --test-dir $ClientBuildDir --no-tests=error --output-on-failure
        }
        InstallWsl {
            wsl.exe --set-default-version 2
            wsl.exe --install -d $distro --no-launch --web-download
            wsl.exe @wsl uname -a
        }
        BuildS1 {
            $source = ConvertTo-WslPath $repo
            $buildArgs = @($source, $WslBuildDir)
            if ($WslOpenSSL) { $buildArgs += $WslOpenSSL }
            $guestEnv = @("QUIC_OPENSSL_VERSION=$env:QUIC_OPENSSL_VERSION",
                          "QUIC_OPENSSL_SHA256=$env:QUIC_OPENSSL_SHA256",
                          "QUIC_OPENSSL_URL=$env:QUIC_OPENSSL_URL")
            wsl.exe @wsl env @guestEnv bash "$source/core/quic-client/build-v2-s1.sh" @buildArgs
        }
        Interop {
            $addrLine = & wsl.exe @wsl ip -4 -o addr show dev eth0 scope global
            if ("$addrLine" -notmatch '\binet (\d+\.\d+\.\d+\.\d+)/') {
                throw "No WSL guest IPv4 address on eth0: $addrLine"
            }
            $address = $Matches[1]
            $certs = "$repo/core/tests/certs/gen"
            $wslCerts = ConvertTo-WslPath $certs
            $runDir = (New-Item -ItemType Directory -Path (
                Join-Path $env:RUNNER_TEMP "quic-v2-$([guid]::NewGuid())")).FullName
            $failure = $null
            try {
                $wslRunDir = ConvertTo-WslPath $runDir
                Write-Host "WSL guest IPv4 $address; TLS server name localhost"
                foreach ($trial in 1..10) {
                    $trialTimer = [Diagnostics.Stopwatch]::StartNew()
                    Invoke-Trial $trial $address $runDir $wslRunDir $wslCerts "$certs/ca.crt"
                    Write-Host ('PASS V2 trial {0}/10 ({1:F2} s)' -f $trial, $trialTimer.Elapsed.TotalSeconds)
                }
            } catch {
                $failure = $_
                Write-Host "Windows V2 failed: $($_.Exception.Message)"
            } finally {
                Invoke-Cleanup 'Windows V2 run directory cleanup' ([ref] $failure) {
                    Get-ChildItem -LiteralPath $runDir | Remove-Item
                    Remove-Item -LiteralPath $runDir
                }
            }
            if ($failure) { throw $failure }
            Write-Host 'PASS Windows V2 10/10'
        }
    }
} finally {
    Write-Host ('{0}: {1:F2} s' -f $Step, $timer.Elapsed.TotalSeconds)
}
