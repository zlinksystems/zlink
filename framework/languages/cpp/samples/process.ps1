$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest
. "$PSScriptRoot/../../dotnet/samples/windows-process-common.ps1"
$CppRoot = (Resolve-Path "$PSScriptRoot/..").Path
$LogDir = (New-Item -ItemType Directory -Path "$PSScriptRoot/process-logs").FullName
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


$originalPath = $env:PATH
$apps = @{}
$counts = @{}
foreach ($tag in @("plain","before","after")) {
    $tree = if ($tag -eq "plain") { "before" } else { $tag }
    $exe = if ($tag -eq "plain") { "plain.exe" } else { "test_cpp_framework_process_executor.exe" }
    $apps[$tag] = (Get-ChildItem -Path "$CppRoot/$tree/build" -Recurse -Filter $exe | Select-Object -First 1).FullName
    $counts[$tag] = @{ok=0; status=0; late=0; missing=0}
}
foreach ($i in 1..12000) {
    foreach ($tag in @("plain","before","after")) {
        $env:PATH = if ($tag -eq 'plain') { $originalPath } else { "$env:GITHUB_WORKSPACE/artifacts/$tag/install/bin;$originalPath" }
        $proc = Start-Role $tag $apps[$tag] @("multicast", "standalone")
        $rc = Wait-RoleExit $tag 15000
        $proc.Dispose()
        $path = $RoleStdout[$tag]
        $hex = [Convert]::ToHexString([IO.File]::ReadAllBytes($path))
        if ($rc -eq 0 -and $hex -eq '73746172740D0A636F6D706C6574650D0A') { $counts[$tag].ok++; continue }
        $err = [IO.File]::ReadAllText($path.Replace('.stdout.', '.stderr.'))
        Write-Host "event $i $tag code=$rc data=$hex err=$err"
        if ($rc -ne 0) { $counts[$tag].status++; continue }
        Start-Sleep -Milliseconds 250
        if (((Get-Text $path) -split '\r?\n') -contains "complete") { $counts[$tag].late++ } else { $counts[$tag].missing++ }
    }
    if ($i % 1000 -eq 0) { Write-Host "rows $i $($counts | ConvertTo-Json -Compress)" }
}
