<#
Times the command a developer runs after an edit of an internal header: the product and one test.
  devtime.ps1 -Tree D:/t/wt/fastpick -BuildDir D:/b/pick -Repeat 3
A tree whose build-windows.ps1 has -OnlyTests is timed with it. In an older tree the command builds the
whole executable that holds the test. Only the modification time of the header changes. One line per turn.
#>
param(
    [Parameter(Mandatory)][string]$Tree,
    [Parameter(Mandatory)][string]$BuildDir,
    [int]$Repeat = 3,
    [string]$Test = "test_cpp_framework_fanout_subscription",
    # Where main puts the test; the other one is zlink_cpp_framework_allocation_tests.
    [string]$Program = "zlink_cpp_framework_tests",
    [string]$Header = "framework/src/runtime/spots/spot_runtime.hpp",
    [int]$Parallel = 8,
    # For example @{ LocalPackageRoot = "..."; CorePackagePrefix = "..."; VcpkgInstalledDir = "..." }
    [hashtable]$More = @{}
)
$ErrorActionPreference = "Stop"
$Cpp = Join-Path $Tree "framework/languages/cpp"
$Script = Join-Path $Cpp "build-windows.ps1"
$HeaderFile = Get-Item -LiteralPath (Join-Path $Cpp $Header)
$Picks = (Get-Command $Script).Parameters.ContainsKey("OnlyTests")
$Command = @{ IncludeTests = $true; Configuration = "Release"; BuildDir = $BuildDir; Parallel = $Parallel } + $More
if ($Picks) { $Command.OnlyTests = "^$Test`$" }
else { $Command.Target = @("zlink_framework", "zlink_http_client", "zlink_stream_connector", $Program) }
$Log = Join-Path ([IO.Path]::GetTempPath()) "devtime-$PID.log"

function Invoke-Turn([string]$Name) {
    $Low = [hashtable]::Synchronized(@{ Free = [double]::MaxValue; Stop = $false })
    $Watch = [powershell]::Create().AddScript({
            param($Low)
            while (-not $Low.Stop) {
                $Free = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1KB
                if ($Free -lt $Low.Free) { $Low.Free = $Free }
                Start-Sleep -Milliseconds 500
            }
        }).AddArgument($Low)
    $Running = $Watch.BeginInvoke()
    $Clock = [Diagnostics.Stopwatch]::StartNew()
    try { & $Script @Command *> $Log; $Result = "passed" }
    catch { $Result = "FAILED ($_)" }
    $Clock.Stop()
    $Low.Stop = $true
    [void]$Watch.EndInvoke($Running); $Watch.Dispose()
    $Lines = @(Get-Content -LiteralPath $Log)
    $Steps = @($Lines | Select-String -Pattern '^\[(\d+)/\d+\]' | ForEach-Object { [int]$_.Matches[0].Groups[1].Value })
    $Compiled = @($Lines | Select-String -Pattern '^\[\d+/\d+\] Building CXX object').Count
    "{0,-6} {1,7:N1} s  steps {2,4}  compiled {3,4}  least free memory {4,6:N0} MB  parallel {5}  {6}  {7}" -f $Name, $Clock.Elapsed.TotalSeconds,
        ($Steps | Measure-Object -Maximum).Maximum, $Compiled, $Low.Free, $Parallel, $(if ($Picks) { "-OnlyTests" } else { "whole $Program" }), $Result
    if ($Result -ne "passed") { $Lines | Select-Object -Last 30; throw "The build failed. Its output is in $Log" }
}

Invoke-Turn "first"   # brings the folder up to date; not a result
for ($Turn = 1; $Turn -le $Repeat; $Turn++) {
    $HeaderFile.LastWriteTime = Get-Date
    Invoke-Turn "$Turn"
}
Remove-Item -LiteralPath $Log
