[CmdletBinding(PositionalBinding = $false)]
param(
    [switch]$Local,
    [switch]$NoBuild,
    [switch]$BuildOnly,
    [switch]$CheckStructure,
    [switch]$CheckDomain,
    [switch]$Multi,
    [string]$Scenario,
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$RunnerArguments = @()
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$root = $PSScriptRoot
Push-Location $root
try {
    . (Join-Path $root 'scripts/run-helpers.ps1')
    Assert-PowerShellVersion
    New-Item -ItemType Directory -Force (Join-Path $root '.logs') | Out-Null
    $arguments = @()
    if ($CheckStructure) { $arguments += '--check-structure' }
    if ($Multi) { $arguments += '--multi' }
    if ($Scenario) { $arguments += '--scenario'; $arguments += $Scenario }
    $arguments += $RunnerArguments
    $checkOnly = $CheckStructure -or $CheckDomain -or ($RunnerArguments -contains '--check-structure') -or ($RunnerArguments -contains '--check-domain')
    $isMulti = $Multi -or ($RunnerArguments -contains '--multi')
    if (-not $BuildOnly -and -not $NoBuild -and -not $checkOnly -and -not $isMulti -and (Test-RunningServer)) {
        Write-Host 'Using the running server (.logs/server.json)'
        $java = Get-LocalJava
        & $java --enable-native-access=ALL-UNNAMED -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 -cp $e2eClasspath MyGame.e2e.Program --attach @arguments
        exit $LASTEXITCODE
    }
    if (-not $NoBuild) {
        Assert-NoRunningServer
        Build-Local test
    }
    if ($BuildOnly -or $CheckDomain -or ($RunnerArguments -contains '--check-domain')) { exit 0 }
    $java = Get-LocalJava
    if (-not $java) { throw 'Build with .\run-e2e.cmd -BuildOnly before using -NoBuild.' }
    & $java --enable-native-access=ALL-UNNAMED -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 -cp $e2eClasspath MyGame.e2e.Program @arguments
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
