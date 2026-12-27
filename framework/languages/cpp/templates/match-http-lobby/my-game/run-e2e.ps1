param(
    [switch]$Local,
    [switch]$NoBuild,
    [switch]$BuildOnly,
    [switch]$Attach,
    [switch]$CheckStructure,
    [switch]$CheckDomain,
    [string]$Scenario,
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$RunnerArguments = @()
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
Set-StrictMode -Version Latest
$root = $PSScriptRoot
. (Join-Path $root 'scripts/run-helpers.ps1')
Initialize-Console
New-Item -ItemType Directory -Force (Join-Path $root '.logs') | Out-Null
if ($CheckStructure) { $RunnerArguments = @('--check-structure') + $RunnerArguments }
elseif ($Scenario) { $RunnerArguments = @('--scenario', $Scenario) + $RunnerArguments }
$checkOnly = $CheckStructure -or ($RunnerArguments -contains '--check-structure') -or ($RunnerArguments -contains '--check-domain') -or $CheckDomain
if (-not ($Attach -or $Local -or $BuildOnly -or $checkOnly) -and (Test-RunningServer)) {
    $Attach = $true
}
if ($Attach) {
    if ($BuildOnly -or $checkOnly) { throw '-Attach requires a scenario run.' }
    $runner = Get-Runner
    if (-not (Test-Path $runner)) { throw 'Run run-server.ps1 to build and start the server before attaching.' }
    Write-Host 'Using the running server (.logs/server.json)'
    & $runner --root $root --attach @RunnerArguments
    exit $LASTEXITCODE
}
if ($Local) {
    if (-not $NoBuild) {
        Assert-NoRunningServer
        Build-Local
        & ctest --test-dir (Join-Path $root 'build') --verbose *>> (Join-Path $root '.logs/build.log')
        if ($LASTEXITCODE -ne 0) { throw 'Domain checks failed. See .logs/build.log.' }
    }
    if ($NoBuild -and $CheckDomain) {
        & ctest --test-dir (Join-Path $root 'build') --verbose --no-tests=error
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    if ($BuildOnly -or $CheckDomain) { exit 0 }
    & (Get-Runner) --root $root @RunnerArguments
    exit $LASTEXITCODE
}
if ($NoBuild) { throw '-NoBuild requires -Local; Docker builds reuse the layer cache automatically.' }
$project = 'my-game-e2e-' + [guid]::NewGuid().ToString('N')
$logs = Join-Path $root ".logs/docker-$project"
New-Item -ItemType Directory $logs | Out-Null
# BuildKit reuses the previous transfer of a build context with the same directory name and
# compares only file size and modification time, so two projects named my-game with equal
# timestamps would build each other's files. A link with a per-run name gives every build its own
# transfer.
$env:MY_GAME_BUILD_CONTEXT = Join-Path $logs $project
New-Item -ItemType ($IsWindows ? 'Junction' : 'SymbolicLink') -Path $env:MY_GAME_BUILD_CONTEXT -Target $root | Out-Null
$compose = @('compose', '-f', (Join-Path $root 'docker-compose.yml'), '-p', $project, '--profile', 'docker')
$result = 1
Write-Host "Docker logs: $logs"
try {
    & docker @compose build *> (Join-Path $logs 'build.log')
    if ($LASTEXITCODE -ne 0) {
        Get-Content (Join-Path $logs 'build.log') -Tail 30 | Write-Host
        throw 'Docker image build failed.'
    }
    if ($BuildOnly -or $CheckDomain) { $result = 0 }
    else {
        $checkArguments = @(if ($CheckStructure) { $RunnerArguments } else { '--check-structure' })
        & docker @compose run --rm --no-deps -T --name "$project-check" runner @checkArguments
        if ($LASTEXITCODE -ne 0) { throw 'Structure check failed.' }
        if ($CheckStructure) { $result = 0 }
        else {
            & docker @compose up -d --wait --wait-timeout 30 location *> (Join-Path $logs 'locations-start.log')
            if ($LASTEXITCODE -ne 0) { throw 'Infrastructure startup failed.' }
            & docker @compose run --rm --no-deps -T --name "$project-control" runner @RunnerArguments
            $result = $LASTEXITCODE
        }
    }
}
catch { Write-Host $_ -ForegroundColor Red }
finally {
    $containers = @(& docker ps -aq --filter "label=my-game.e2e=$project")
    if ($LASTEXITCODE -ne 0) { $result = 1 }
    if ($containers.Count -gt 0) {
        & docker rm -f @containers *> (Join-Path $logs 'containers-stop.log')
        if ($LASTEXITCODE -ne 0) { $result = 1 }
    }
    & docker @compose logs --no-color location *> (Join-Path $logs 'locations.log')
    if ($LASTEXITCODE -ne 0) { $result = 1 }
    & docker @compose down --volumes *> (Join-Path $logs 'cleanup.log')
    if ($LASTEXITCODE -ne 0) { $result = 1 }
    foreach ($image in @("$project-node", "$project-runner")) {
        & docker image inspect $image *> $null
        if ($LASTEXITCODE -eq 0) {
            & docker image rm $image *>> (Join-Path $logs 'cleanup.log')
            if ($LASTEXITCODE -ne 0) { $result = 1 }
        }
    }
    [IO.Directory]::Delete($env:MY_GAME_BUILD_CONTEXT)
}
exit $result
