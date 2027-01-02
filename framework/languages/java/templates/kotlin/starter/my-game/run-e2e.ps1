param(
    [switch]$Local,
    [switch]$NoBuild,
    [switch]$BuildOnly,
    [switch]$CheckStructure,
    [string]$Scenario,
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$RunnerArguments = @()
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$root = $PSScriptRoot
Push-Location $root
try {
    . (Join-Path $root 'scripts/run-helpers.ps1')
    New-Item -ItemType Directory -Force (Join-Path $root '.logs') | Out-Null
    $arguments = @()
    if ($CheckStructure) { $arguments += '--check-structure' }
    if ($Scenario) { $arguments += '--scenario'; $arguments += $Scenario }
    $arguments += $RunnerArguments
    $checkOnly = $CheckStructure -or ($RunnerArguments -contains '--check-structure') -or ($RunnerArguments -contains '--check-domain')
    if (-not $BuildOnly -and -not $NoBuild -and -not $checkOnly -and (Test-RunningServer)) {
        Write-Host 'Using the running server (.logs/server.json)'
        $java = Get-LocalJava
        & $java --enable-native-access=ALL-UNNAMED -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 -cp $e2eClasspath MyGame.e2e.ProgramKt --attach @arguments
        exit $LASTEXITCODE
    }
    if (-not $NoBuild) {
        Assert-NoRunningServer
        Build-Local
    }
    if ($BuildOnly) { exit 0 }
    $java = Get-LocalJava
    & $java --enable-native-access=ALL-UNNAMED -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 -cp $e2eClasspath MyGame.e2e.ProgramKt @arguments
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
