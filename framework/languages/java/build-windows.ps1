[CmdletBinding()]
param(
    [string]$LocalPackageRoot = "",
    [switch]$RunTests
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$JavaRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepositoryRoot = [System.IO.Path]::GetFullPath(
    (Join-Path $JavaRoot "../../.."))
if (-not $LocalPackageRoot) {
    $LocalPackageRoot = Join-Path $RepositoryRoot ".artifacts/windows"
}
$LocalPackageRoot = [System.IO.Path]::GetFullPath($LocalPackageRoot)
if (-not (Test-Path -LiteralPath (Join-Path $LocalPackageRoot "maven") -PathType Container)) {
    throw "Local Maven package repository was not found: $LocalPackageRoot/maven"
}

$env:ZLINK_LOCAL_PACKAGE_ROOT = $LocalPackageRoot

# Fetch the zlink-wire generated sources, golden files and schema (framework/runtime/wire).
& bash (Join-Path $RepositoryRoot "scripts/wire/fetch-wire.sh")
if ($LASTEXITCODE -ne 0) {
    throw "fetch-wire.sh failed"
}

function Invoke-GradleBuild {
    param(
        [Parameter(Mandatory = $true)][string]$ProjectDirectory,
        [Parameter(Mandatory = $true)][string[]]$Tasks
    )

    $previousErrorActionPreference = $ErrorActionPreference
    try {
        # Windows PowerShell wraps legitimate Gradle stderr warnings as
        # NativeCommandError records. The native exit code remains the verdict.
        $ErrorActionPreference = "Continue"
        & (Join-Path $JavaRoot "gradlew.bat") `
            --no-daemon --no-parallel --max-workers=2 `
            -p $ProjectDirectory @Tasks
        $gradleExitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousErrorActionPreference
    }
    if ($gradleExitCode -ne 0) {
        throw "Gradle build failed in $ProjectDirectory"
    }
}

Invoke-GradleBuild -ProjectDirectory $JavaRoot -Tasks @("assemble")

$SamplesRoot = Join-Path $JavaRoot "samples"
Invoke-GradleBuild -ProjectDirectory $SamplesRoot -Tasks @("installDist")

if ($RunTests) {
    Invoke-GradleBuild -ProjectDirectory $JavaRoot -Tasks @("check")
}

Write-Output "Java/Kotlin Framework assemble and all sample installDist tasks completed"
if (-not $RunTests) {
    Write-Output "Tests were not run. Pass -RunTests to run the independent verification phase."
}
