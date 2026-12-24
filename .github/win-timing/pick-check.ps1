<#
Checks -OnlyTests by configuring only; -Build also builds three picks and runs them.
  pick-check.ps1 -Main <tree of the commit the branch starts from> -Pick D:/t/wt/fastpick -Work <empty folder>
1. With the option empty, every build command, target and CTest test is the one of main.
2. With it, CTest still lists the same tests, and zlink_cpp_picked_tests holds the picked test alone.
3. After it is cleared in the same folder, everything is as in 1.
4. A pattern that matches nothing, and -OnlyTests with -Target or without -IncludeTests, are errors.
#>
param(
    [Parameter(Mandatory)][string]$Main,
    [Parameter(Mandatory)][string]$Pick,
    [Parameter(Mandatory)][string]$Work,
    [hashtable]$More = @{},
    [int]$Parallel = 8,
    [switch]$Build
)
$ErrorActionPreference = "Stop"
$script:Bad = 0
function Say([bool]$Good, [string]$What) { if (-not $Good) { $script:Bad++ }; Write-Host "$(if ($Good) { 'ok  ' } else { 'BAD ' }) $What" }
function Same([string[]]$A, [string[]]$B, [string]$What) {
    $Difference = @(Compare-Object $A $B)
    Say ($A.Count -gt 0 -and $Difference.Count -eq 0) "$What ($($A.Count) and $($B.Count))"
    $Difference | Select-Object -First 6 | ForEach-Object { Write-Host "     $($_.SideIndicator) $("$($_.InputObject)".Substring(0, [Math]::Min(300, "$($_.InputObject)".Length)))" }
}
function Read-Plain([string[]]$Lines, [string]$Tree, [string]$Dir) {
    # The two trees differ only in where they are.
    $Names = foreach ($Path in @($Dir, $Tree)) { $Full = [IO.Path]::GetFullPath($Path).TrimEnd("\"); $Object = $Full.Replace(":", "_"); $Full; $Full.Replace("\", "/"); $Object; $Object.Replace("\", "/") }   # CMake writes D: as D_ in object paths
    foreach ($Line in $Lines) {
        for ($i = 0; $i -lt 8; $i++) { $Line = $Line.Replace($Names[$i], $(if ($i -lt 4) { '<build>' } else { '<tree>' }), [StringComparison]::OrdinalIgnoreCase) }
        $Line -replace '\b[0-9a-f]{32}\b', '<hash>'
    }
}
function Read-Build([string]$Tree, [string]$Dir) {
    $Json = (& ctest --test-dir $Dir --show-only=json-v1) -join "`n" | ConvertFrom-Json -Depth 50
    [pscustomobject]@{
        Commands = @(Read-Plain (& ninja -C $Dir -t commands all) $Tree $Dir)
        # Also what goes into the shared executables: a long link command only names a response file.
        Targets  = @(Read-Plain (@(& ninja -C $Dir -t targets all) + @(& ninja -C $Dir -t query zlink_cpp_framework_tests.exe zlink_cpp_framework_allocation_tests.exe)) $Tree $Dir)
        Tests    = @(Read-Plain ($Json.tests | ForEach-Object { "$($_.name) $($_.command -join ' ') $($_.properties | ConvertTo-Json -Depth 20 -Compress)" }) $Tree $Dir)
    }
}
function Compare-Build($A, $B, [string]$What) {
    Same $A.Commands $B.Commands "$What`: build commands"
    Same $A.Targets $B.Targets "$What`: targets"
    Same $A.Tests $B.Tests "$What`: CTest names, commands and properties"
}
function Set-Only([string]$Pattern) {
    $script:Said = (& cmake "-DZLINK_FRAMEWORK_CPP_ONLY_TESTS=$Pattern" $PickDir 2>&1 | Out-String); return $LASTEXITCODE
}

$PickScript = Join-Path $Pick "framework/languages/cpp/build-windows.ps1"
$MainDir = Join-Path $Work "main"; $PickDir = Join-Path $Work "pick"
$Common = @{ IncludeTests = $true; Configuration = "Release"; Target = @("help") } + $More   # "help" lists targets and builds nothing
& (Join-Path $Main "framework/languages/cpp/build-windows.ps1") @Common -BuildDir $MainDir | Out-Null
& $PickScript @Common -BuildDir $PickDir | Out-Null
foreach ($Dir in $MainDir, $PickDir) { & cmake $Dir *> $null }   # only a first configure lists CMake's own compiler checks as targets

$Before = Read-Build $Main $MainDir
$Empty = Read-Build $Pick $PickDir
Compare-Build $Before $Empty "option empty, against main"

$Picks = [ordered]@{
    "test_cpp_framework_fanout_subscription" = "zlink_cpp_framework_tests.exe"             # in the shared executable
    "test_cpp_framework_location_runtime"    = "zlink_cpp_framework_allocation_tests.exe"  # in the one that counts allocations
    "test_cpp_framework_offload_executor"    = "test_cpp_framework_offload_executor.exe"   # an executable of its own
    "test_connector_protocol"                = "test_connector_protocol.exe"               # calls add_test() itself
}
foreach ($Name in $Picks.Keys) {
    if ((Set-Only "^$Name`$") -ne 0) { Say $false "pick $Name`: configure"; Write-Host $script:Said; continue }
    $Now = Read-Build $Pick $PickDir
    Same $Empty.Tests $Now.Tests "pick $Name`: CTest lists the same tests"
    $Links = @(& ninja -C $PickDir -t commands zlink_cpp_picked_tests)
    $Programs = @($Links | Select-String -Pattern '/out:(\S+\.exe)' | ForEach-Object { Split-Path -Leaf $_.Matches[0].Groups[1].Value } | Where-Object { $_ -like '*test*' } | Sort-Object -Unique)
    Say ($Programs.Count -eq 1 -and $Programs[0] -eq $Picks[$Name]) "pick $Name`: links $($Programs -join ', ')"
    $Tests = @($Links | Select-String -Pattern 'CMakeFiles[\\/](test_\w+)\.dir[\\/]\S+\.obj' -AllMatches | ForEach-Object { $_.Matches } | ForEach-Object { $_.Groups[1].Value } | Sort-Object -Unique)
    Say ($Tests.Count -eq 1 -and $Tests[0] -eq $Name) "pick $Name`: compiles the tests $($Tests -join ', ')"
}
Say ((Set-Only "") -eq 0) "option cleared: configure"
Compare-Build $Empty (Read-Build $Pick $PickDir) "option cleared in the same folder"

Say ((Set-Only '^test_connector_protocol_named-response$') -eq 0 -and $script:Said -match 'zlink_cpp_picked_tests builds: test_connector_protocol\r?\n') "a test that calls add_test() itself is picked by its CTest name"
Say ((Set-Only '^test_connector_protocol') -eq 0 -and $script:Said -match 'builds: test_connector_protocol\r?\n') "several tests of one executable pick it once"
# "OFF" is false to CMake's if(), and a sample is an executable but no test.
foreach ($Pattern in '^no_such_test$', 'OFF', '^sample_cpp_framework_gamequest_client$', '^test_cpp_framework_terminator_inventory$') {
    $Code = Set-Only $Pattern
    Say ($Code -ne 0 -and $script:Said -match "matches no test") "'$Pattern' matches no test that has an executable: an error"
}
[void](Set-Only "")
foreach ($Case in @(@{ OnlyTests = "x"; Target = @("help"); IncludeTests = $true }, @{ OnlyTests = "x" })) {
    $Message = ""
    try { & $PickScript @Case @More -BuildDir $PickDir | Out-Null } catch { $Message = "$_" }
    Say ($Message -match "OnlyTests") "build-windows.ps1 $($Case.Keys -join ' '): $Message"
}

if ($Build) {
    foreach ($Name in $Picks.Keys) {
        & $PickScript -IncludeTests -Configuration Release -OnlyTests "^$Name`$" -BuildDir $PickDir -Parallel $Parallel @More | Select-Object -Last 1
        & ctest --test-dir $PickDir -R $(if ($Name -like "test_connector*") { "^${Name}_" } else { "^$Name`$" }) --no-tests=error --output-on-failure | Select-Object -Last 8
        Say ($LASTEXITCODE -eq 0) "pick $Name`: built and passed"
    }
}
if ($script:Bad) { throw "$script:Bad checks failed" }
Write-Host "all checks passed"
