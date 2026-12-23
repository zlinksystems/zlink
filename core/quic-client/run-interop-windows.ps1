# SPDX-License-Identifier: MPL-2.0
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [ValidateSet('OpenSSL', 'BuildClient', 'CTest', 'InstallWsl', 'BuildServer', 'Interop', 'NativeInterop')]
    [string] $Step,
    [string] $WindowsOpenSSL = $env:QUIC_OPENSSL_PREFIX,
    [string] $ClientBuildDir = (Join-Path $env:RUNNER_TEMP 'quic-interop-client'),
    [string] $WslBuildDir = '/tmp/zlink-quic-interop',
    [string] $WslOpenSSL,
    [string] $NativeServer,
    [ValidateSet('Success', 'WrongToken', 'WrongCA', 'WrongSAN', 'ReadyTimeout')]
    [string] $InteropCase = 'Success'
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

function Start-InteropChild([string] $Executable, [string[]] $Arguments, [string] $Name) {
    $info = [Diagnostics.ProcessStartInfo]::new()
    $info.FileName = $Executable
    $info.UseShellExecute = $false
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    foreach ($argument in $Arguments) {
        $info.ArgumentList.Add($argument)
    }
    $process = [Diagnostics.Process]::Start($info)
    return @{
        Process = $process
        Output = $process.StandardOutput.ReadToEndAsync()
        ErrorOutput = $process.StandardError.ReadToEndAsync()
        Name = $Name
    }
}

function Assert-InteropChildExit($Child) {
    if ($Child.Process.ExitCode -ne 0) {
        throw "$($Child.Name) exit code $($Child.Process.ExitCode)"
    }
}

function Close-InteropChild($Child, [bool] $GuestServer) {
    try {
        # Let the guest timeout reap the fixture before closing the WSL launcher.
        if ($GuestServer) { [void] $Child.Process.WaitForExit(80000) }
        if (!$Child.Process.HasExited) {
            $Child.Process.Kill($true)
            if (!$Child.Process.WaitForExit(5000)) { throw "$($Child.Name) did not stop" }
            Write-Host "Stopped $($Child.Name) (exit code $($Child.Process.ExitCode))"
        } elseif ($Child.Process.ExitCode -ne 0) {
            Write-Host "$($Child.Name) exit code $($Child.Process.ExitCode)"
        }
        foreach ($output in @($Child.Output, $Child.ErrorOutput)) {
            $log = $output.GetAwaiter().GetResult()
            if ($log) { Write-Host $log }
        }
    } finally {
        $Child.Process.Dispose()
    }
}

function Wait-InteropPort($Server, [string] $Path, [int] $TimeoutMs, [string] $WithheldPath = '') {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while (!(Test-Path -LiteralPath $Path)) {
        if ($Server.Process.HasExited) {
            Assert-InteropChildExit $Server
            throw "$($Server.Name) exited before publishing a UDP port"
        }
        if ($timer.ElapsedMilliseconds -ge $TimeoutMs) {
            if ($WithheldPath -and (Test-Path -LiteralPath $WithheldPath)) {
                Write-Host "$($Server.Name) is listening with its ready file withheld"
            }
            throw "$($Server.Name) timed out waiting for UDP port"
        }
        Start-Sleep -Milliseconds 20
    }
    $port = [int](Get-Content -LiteralPath $Path -Raw).Trim()
    if ($port -lt 1 -or $port -gt 65535) { throw "$($Server.Name) published invalid UDP port $port" }
    return $port
}

function Invoke-Trial([int] $Trial, [string] $Address, [string] $RunDir,
                      [string] $Certs, [bool] $Native,
                      [string] $GuestRunDir, [string] $GuestCerts) {
    $ready = Join-Path $RunDir "trial-$Trial.port"
    $publish = $ready
    if ($InteropCase -eq 'ReadyTimeout') { $ready = "$publish.withheld" }
    $sessions = 1
    $serverArgs = @("$Trial", "$Certs/server.crt", "$Certs/server.key", $publish)
    $executable = $NativeServer
    if (!$Native) {
        $executable = 'wsl.exe'
        $serverArgs = $wsl + @('timeout', '--kill-after=5s', '70s',
            "$WslBuildDir/core/bin/test_zlink_quic_interop_server", "$Trial",
            "$guestCerts/server.crt", "$guestCerts/server.key", "$guestRunDir/trial-$Trial.port")
    } elseif ($InteropCase -eq 'Success') {
        $serverArgs += '--reconnect'
        $sessions = 2
    }

    $server = $null
    $client = $null
    $failure = $null
    try {
        $serverTimer = [Diagnostics.Stopwatch]::StartNew()
        $server = Start-InteropChild $executable $serverArgs "Trial $Trial Core fixture"
        if ($InteropCase -eq 'ReadyTimeout') {
            $null = Wait-InteropPort $server $publish 15000
            $port = Wait-InteropPort $server $ready 3000 $publish
        } else {
            $port = Wait-InteropPort $server $ready 15000
        }

        $clientTrial = $Trial
        if ($InteropCase -eq 'WrongToken') { ++$clientTrial }
        $ca = if ($InteropCase -eq 'WrongCA') { "$Certs/server.crt" } else { "$Certs/ca.crt" }
        $clientArgs = @("$clientTrial", $Address, "$port", $ca)
        if ($InteropCase -eq 'WrongSAN') { $clientArgs += 'wrong.example' }
        for ($session = 0; $session -lt $sessions; ++$session) {
            if ($session -gt 0 -and (Wait-InteropPort $server "$ready.reconnect" 15000) -ne $port) {
                throw "$($server.Name) changed its UDP port before reconnect"
            }
            $clientTimer = [Diagnostics.Stopwatch]::StartNew()
            $client = Start-InteropChild (Join-Path $ClientBuildDir 'test_zlink_quic_interop_client.exe') `
                $clientArgs "Trial $Trial native client"
            while (!$client.Process.WaitForExit(20)) {
                if ($server.Process.HasExited) { Assert-InteropChildExit $server }
                if ($clientTimer.Elapsed.TotalSeconds -ge 60) { throw "$($client.Name) timed out" }
                if ($serverTimer.Elapsed.TotalSeconds -ge 70) { throw "$($server.Name) timed out" }
            }
            Assert-InteropChildExit $client
            try { Close-InteropChild $client $false } finally { $client = $null }
        }
        if (!$server.Process.WaitForExit([Math]::Max(0, 70000 - $serverTimer.ElapsedMilliseconds))) {
            throw "$($server.Name) timed out"
        }
        Assert-InteropChildExit $server
    } catch {
        $failure = $_
        Write-Host "Trial $Trial failed: $($_.Exception.Message)"
    } finally {
        if ($client) {
            Invoke-Cleanup "Trial $Trial client cleanup" ([ref] $failure) {
                Close-InteropChild $client $false
            }
        }
        if ($server) {
            Invoke-Cleanup "Trial $Trial Core fixture cleanup" ([ref] $failure) {
                Close-InteropChild $server (!$Native)
            }
        }
    }
    if ($failure) { throw $failure }
}

$timer = [Diagnostics.Stopwatch]::StartNew()
try {
    switch ($Step) {
        OpenSSL {
            $flags = $env:QUIC_OPENSSL_WINDOWS_FLAGS -split ' '
            if (!$env:QUIC_OPENSSL_WINDOWS_DIR) { throw 'Set OpenSSL inputs using --print-inputs' }
            $strawberry = Join-Path $env:SystemDrive 'Strawberry/perl/bin'
            if (Test-Path "$strawberry/perl.exe") { $env:Path = "$strawberry;$env:Path" }
            if ((& perl -e 'print $^O') -ne 'MSWin32') { throw 'OpenSSL needs native Windows Perl' }
            $source = New-Item -ItemType Directory -Path (Join-Path $env:RUNNER_TEMP "quic-openssl-$([guid]::NewGuid())")
            Push-Location $source
            try {
                $bash = Join-Path (git --exec-path) '../../../bin/bash.exe'
                $builder = "$($PSScriptRoot.Replace('\', '/'))/build-openssl-linux.sh"
                $archive = 'openssl.tar.gz'
                & $bash $builder --download $archive
                tar.exe -xzf $archive --strip-components=1
                $prefix = $WindowsOpenSSL.Replace('\', '/')
                perl Configure @flags "--prefix=$prefix" "--openssldir=$env:QUIC_OPENSSL_WINDOWS_DIR"
                $makefilePath = (Get-Item -LiteralPath 'Makefile').FullName
                $makefile = Get-Content -LiteralPath $makefilePath -Raw
                # LIB_CPPFLAGS embeds C string literals with doubled backslashes.
                $makePrefix = [IO.Path]::GetFullPath($prefix).Replace('\', '\\')
                $runtimePaths = @{
                    MODULESDIR = @('ossl-modules', $env:QUIC_OPENSSL_WINDOWS_MODULES_DIR)
                    ENGINESDIR = @('engines-3', $env:QUIC_OPENSSL_WINDOWS_ENGINES_DIR)
                }
                foreach ($name in $runtimePaths.Keys) {
                    $directory, $runtimePath = $runtimePaths[$name]
                    $definition = '-D"{0}=\"{1}\""'
                    $original = $definition -f $name, "$makePrefix\\lib\\$directory"
                    if (!$makefile.Contains($original)) {
                        throw "OpenSSL Makefile does not contain the expected $name compiler definition"
                    }
                    $makefile = $makefile.Replace($original, ($definition -f $name, $runtimePath))
                }
                [IO.File]::WriteAllText($makefilePath, $makefile, [Text.Encoding]::ASCII)
                nmake.exe /nologo "MODULESDIR=$env:QUIC_OPENSSL_WINDOWS_MODULES_DIR" "ENGINESDIR=$env:QUIC_OPENSSL_WINDOWS_ENGINES_DIR"
                nmake.exe /nologo install_dev "MODULESDIR=$env:QUIC_OPENSSL_WINDOWS_MODULES_DIR" "ENGINESDIR=$env:QUIC_OPENSSL_WINDOWS_ENGINES_DIR"
            } finally {
                Pop-Location
                if ($source.Parent.FullName -eq (Get-Item -LiteralPath $env:RUNNER_TEMP).FullName) {
                    Remove-Item -LiteralPath $source.FullName -Recurse
                }
            }
        }
        BuildClient {
            cmake -S "$repo/core/quic-client" -B $ClientBuildDir -G Ninja -DCMAKE_BUILD_TYPE=Release "-DZLINK_CLIENT_OPENSSL_ROOT=$WindowsOpenSSL" `
                "-DZLINK_CLIENT_OPENSSL_VERSION=$env:QUIC_OPENSSL_VERSION"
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
        BuildServer {
            $source = ConvertTo-WslPath $repo
            $buildArgs = @($source, $WslBuildDir)
            if ($WslOpenSSL) { $buildArgs += $WslOpenSSL }
            $guestEnv = @("QUIC_OPENSSL_VERSION=$env:QUIC_OPENSSL_VERSION",
                          "QUIC_OPENSSL_SHA256=$env:QUIC_OPENSSL_SHA256",
                          "QUIC_OPENSSL_URL=$env:QUIC_OPENSSL_URL")
            wsl.exe @wsl env @guestEnv bash "$source/core/quic-client/build-interop-server.sh" @buildArgs
        }
        { $_ -in @('Interop', 'NativeInterop') } {
            $native = $_ -eq 'NativeInterop'
            $address = '127.0.0.1'
            if ($native) {
                if (!$NativeServer) { throw 'NativeInterop requires -NativeServer' }
                $NativeServer = (Resolve-Path -LiteralPath $NativeServer).Path
            } else {
                if ($InteropCase -ne 'Success') { throw 'Failure controls require NativeInterop' }
                $addrLine = & wsl.exe @wsl ip -4 -o addr show dev eth0 scope global
                if ("$addrLine" -notmatch '\binet (\d+\.\d+\.\d+\.\d+)/') {
                    throw "No WSL guest IPv4 address on eth0: $addrLine"
                }
                $address = $Matches[1]
            }
            $certs = "$repo/core/tests/certs/gen"
            $runDir = (New-Item -ItemType Directory -Path (
                Join-Path $env:RUNNER_TEMP "quic-interop-$([guid]::NewGuid())")).FullName
            $failure = $null
            $trials = if ($InteropCase -eq 'Success') { 10 } else { 1 }
            try {
                $guestRunDir = $null
                $guestCerts = $null
                if (!$native) {
                    $guestRunDir = ConvertTo-WslPath $runDir
                    $guestCerts = ConvertTo-WslPath $certs
                }
                Write-Host "$Step against $address ($InteropCase)"
                foreach ($trial in 1..$trials) {
                    $trialTimer = [Diagnostics.Stopwatch]::StartNew()
                    Invoke-Trial $trial $address $runDir $certs $native $guestRunDir $guestCerts
                    if ($InteropCase -ne 'Success') { throw "Unexpected interop success for $InteropCase" }
                    Write-Host ('PASS interop trial {0}/{1} ({2:F2} s)' -f $trial, $trials, $trialTimer.Elapsed.TotalSeconds)
                }
            } catch {
                $failure = $_
                Write-Host "Windows interop failed: $($_.Exception.Message)"
            } finally {
                Invoke-Cleanup 'Windows interop run directory cleanup' ([ref] $failure) {
                    Get-ChildItem -LiteralPath $runDir | Remove-Item
                    Remove-Item -LiteralPath $runDir
                }
            }
            if ($failure) { throw $failure }
            Write-Host "PASS $Step $trials/$trials"
        }
    }
} finally {
    Write-Host ('{0}: {1:F2} s' -f $Step, $timer.Elapsed.TotalSeconds)
}
