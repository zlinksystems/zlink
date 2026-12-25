# Tests the Rust binding on Windows x64 with a Core package (bin\zlink.dll, lib\zlink.lib).
# The perf crates and the LD_PRELOAD fixtures of run_tests.sh are for Unix only.
param(
    [string] $CorePrefix = $env:ZLINK_CORE_PACKAGE_PREFIX
)

$ErrorActionPreference = 'Stop'

function Invoke-Stage {
    param(
        [string] $Name,
        [scriptblock] $Action
    )

    Write-Host "==> $Name"
    & $Action
    if ($LASTEXITCODE -ne 0) {
        throw "$Name exited with status $LASTEXITCODE"
    }
    $script:passed++
}

$passed = 0
$exitCode = 0
$oldNativeDir = $env:ZLINK_RUST_NATIVE_DIR
$oldPath = $env:PATH
$resolvedPrefix = $null
if ($CorePrefix) {
    if (-not (Test-Path -LiteralPath $CorePrefix -PathType Container)) {
        [Console]::Error.WriteLine("Rust tests: failed (0 stages passed). Core prefix directory was not found: $CorePrefix")
        exit 1
    }
    $resolvedPrefix = (Resolve-Path -LiteralPath $CorePrefix).Path
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if (-not $resolvedPrefix) {
        throw 'Pass -CorePrefix or set ZLINK_CORE_PACKAGE_PREFIX.'
    }
    $runtime = Join-Path $resolvedPrefix 'bin\zlink.dll'
    if (-not (Test-Path -LiteralPath $runtime -PathType Leaf)) {
        throw "Core runtime was not found: $runtime"
    }
    $env:ZLINK_RUST_NATIVE_DIR = $resolvedPrefix
    $env:PATH = "$(Split-Path -Parent $runtime);$oldPath"

    Invoke-Stage 'cargo test library and test suites' {
        cargo test --locked --no-fail-fast --lib --tests -- --test-threads=1
    }
    foreach ($sample in Get-ChildItem -Path samples -File -Filter '*_sample.rs' | Sort-Object Name) {
        Invoke-Stage "sample $($sample.BaseName)" { cargo run --locked --example $sample.BaseName }
    }
    Write-Host "Rust tests: passed ($passed stages)"
}
catch {
    [Console]::Error.WriteLine("Rust tests: failed ($passed stages passed). $($_.Exception.Message)")
    $exitCode = 1
}
finally {
    Pop-Location
    $env:ZLINK_RUST_NATIVE_DIR = $oldNativeDir
    $env:PATH = $oldPath
}
exit $exitCode
