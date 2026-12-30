$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest
. "$PSScriptRoot/../../dotnet/samples/windows-process-common.ps1"
$CppRoot = (Resolve-Path "$PSScriptRoot/..").Path
$LogDir = (New-Item -ItemType Directory -Path "$PSScriptRoot/process-logs").FullName
$binary = (Get-ChildItem -Path "$PSScriptRoot/build" -Recurse -Filter test_cpp_framework_process_executor.exe | Select-Object -First 1).FullName
$Processes = New-Object System.Collections.Generic.List[System.Diagnostics.Process]
$RoleProcesses = @{}
$RoleStdout = @{}
$RoleStartCount = @{}

function Start-Role([string]$Name, [string]$Binary, [string[]]$Arguments) {
    $generation = if ($RoleStartCount.ContainsKey($Name)) { [int]$RoleStartCount[$Name] + 1 } else { 1 }
    $RoleStartCount[$Name] = $generation
    $stdout = Join-Path $LogDir "$Name-$generation.stdout.log"
    $stderr = Join-Path $LogDir "$Name-$generation.stderr.log"
    $process = if ($IsWindows) {
        [Zlink.SampleWindowsProcessGroup]::Start($Binary, $Arguments, $CppRoot, $stdout, $stderr)
    } else {
        Start-Process -FilePath $Binary -ArgumentList $Arguments -NoNewWindow -PassThru `
            -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    }
    [void]$process.Handle
    [void]$Processes.Add($process)
    $RoleProcesses[$Name] = $process
    $RoleStdout[$Name] = $stdout
    return $process
}

function Remove-TrackedProcess([System.Diagnostics.Process]$Process) {
    [void]$Processes.Remove($Process)
}

function Stop-Role([string]$Name, [string]$Signal = "KILL") {
    if (-not $RoleProcesses.ContainsKey($Name)) { return }
    $process = [System.Diagnostics.Process]$RoleProcesses[$Name]
    if (-not $process.HasExited) {
        if ($Signal -eq "TERM") {
            if ($IsWindows) {
                [Zlink.SampleWindowsProcessGroup]::SendBreak($process.Id)
            } else {
                & kill -TERM $process.Id
            }
            if (-not $process.WaitForExit(5000)) {
                throw "$Name did not exit after graceful shutdown."
            }
            if ($process.ExitCode -ne 0) {
                throw "$Name graceful shutdown failed with exit code $($process.ExitCode)."
            }
        } else {
            Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
            [void]$process.WaitForExit(5000)
        }
    }
    Remove-TrackedProcess $process
    [void]$RoleProcesses.Remove($Name)
}

function Wait-RoleExit([string]$Name, [int]$TimeoutMilliseconds) {
    if (-not $RoleProcesses.ContainsKey($Name)) { throw "Role is not running: $Name" }
    $process = [System.Diagnostics.Process]$RoleProcesses[$Name]
    if (-not $process.WaitForExit($TimeoutMilliseconds)) {
        Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
        [void]$process.WaitForExit(5000)
        throw "$Name timed out after $([int]($TimeoutMilliseconds / 1000)) seconds."
    }
    $exitCode = $process.ExitCode
    if ($exitCode -ne 0) { Write-Warning "$Name exited with code $exitCode." }
    Remove-TrackedProcess $process
    [void]$RoleProcesses.Remove($Name)
    return $exitCode
}

function Get-Text([string]$Path) {
    if (-not (Test-Path -LiteralPath $Path)) { return "" }
    try { return [string](Get-Content -LiteralPath $Path -Raw -ErrorAction Stop) } catch { return "" }
}


$results = foreach ($i in 1..1200) {
    foreach ($mode in @("normal", "direct")) {
        [void](Start-Role "client" $binary @("multicast", "standalone", $mode))
        $rc = Wait-RoleExit "client" 15000
        $path = $RoleStdout["client"]
        $bytes = [IO.File]::ReadAllBytes($path)
        $evidence = [IO.File]::ReadAllText($path.Replace('.stdout.', '.stderr.'))
        $hex = [Convert]::ToHexString($bytes)
        if ($rc -ne 0 -or $hex -ne "73746172740D0A636F6D706C6574650D0A" -or
            !$evidence.StartsWith("mode=$mode good=1") -or
            ($mode -eq "direct" -and $evidence -notmatch "result=0 .*size=17 ferror=0")) {
            Write-Host "event $i $mode code=$rc data=$hex evidence=$evidence"
        }
        "code=$rc length=$($bytes.Length) $evidence"
    }
}
$results | Group-Object | ForEach-Object { Write-Host "rows $($_.Count) $($_.Name)" }
