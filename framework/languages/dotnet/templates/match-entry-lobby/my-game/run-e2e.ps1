param(
    [switch]$Local,
    [switch]$Multi,
    [switch]$NoBuild,
    [switch]$BuildOnly,
    [switch]$CheckStructure,
    [switch]$CheckDomain,
    [string]$Scenario,
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$RunnerArguments = @()
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$root = $PSScriptRoot
. (Join-Path $root 'scripts/run-helpers.ps1')
New-Item -ItemType Directory -Force (Join-Path $root '.logs') | Out-Null
$arguments = @()
if ($Multi) { $arguments += '--multi' }
if ($CheckStructure) { $arguments += '--check-structure' }
if ($CheckDomain) { $arguments += '--check-domain' }
if ($Scenario) { $arguments += '--scenario'; $arguments += $Scenario }
$arguments += $RunnerArguments
$checkOnly = $CheckStructure -or $CheckDomain -or ($RunnerArguments -contains '--check-structure') -or ($RunnerArguments -contains '--check-domain')
if (-not $BuildOnly -and -not $NoBuild -and -not $checkOnly -and (Test-RunningServer)) {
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
