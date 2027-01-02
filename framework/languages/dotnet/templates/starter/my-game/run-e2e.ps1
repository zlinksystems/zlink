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
. (Join-Path $root 'scripts/run-helpers.ps1')
New-Item -ItemType Directory -Force (Join-Path $root '.logs') | Out-Null
$arguments = @()
if ($CheckStructure) { $arguments += '--check-structure' }
if ($Scenario) { $arguments += '--scenario'; $arguments += $Scenario }
$arguments += $RunnerArguments
$scenarioRun = -not $CheckStructure -and -not ($RunnerArguments -contains '--check-structure') -and -not ($RunnerArguments -contains '--check-domain') -and -not ($RunnerArguments -contains '--mode')
if (-not $BuildOnly -and $scenarioRun -and (Test-RunningServer)) {
    Write-Host 'Using the running server (.logs/server.json)'
    & dotnet $runner --root $root --attach @arguments
    exit $LASTEXITCODE
}
if (-not $NoBuild) {
    Build-Local
}
if ($BuildOnly) { exit 0 }
& dotnet $runner --root $root @arguments
exit $LASTEXITCODE
