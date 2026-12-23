<#
    내보낸 examples tree에서 한 언어의 예제 7개를 준비하고 하나씩 돌린다.
    examples/ 안(run_readme_step.sh 옆)에 놓고 부른다. 저장소는 필요 없다.

    -Phase install | build   README의 windows 블록을 그대로 돌리고, README가 한 예제만 다루면 나머지도 채운다.
    -Phase run               예제를 하나씩 따로 띄운다. 하나가 실패해도 다음을 계속하고, 끝에 실패가 있으면 1로 끝난다.

    결과는 results/<언어>-<단계>.json, 실패한 예제의 로그는 failed/<예제>/에 남긴다.
#>
param(
    [Parameter(Mandatory = $true)][ValidateSet('cpp', 'dotnet', 'node', 'java', 'kotlin')][string]$Language,
    [Parameter(Mandatory = $true)][ValidateSet('install', 'build', 'run')][string]$Phase,
    [int]$SampleTimeoutMinutes = 10
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false   # 종료 코드는 아래에서 하나씩 직접 본다.
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
$env:PYTHONUTF8 = '1'                               # README 블록에 한글 주석이 있다.

$SamplesRoot = Join-Path $PSScriptRoot "zlink-$Language-examples/samples"
$ResultsRoot = Join-Path $PSScriptRoot 'results'
$FailedRoot = Join-Path $PSScriptRoot 'failed'
$RunRoot = Join-Path $PSScriptRoot 'run'
$ResultPath = Join-Path $ResultsRoot "$Language-$Phase.json"
New-Item -ItemType Directory -Force -Path $ResultsRoot | Out-Null

$SampleNames = @('Bingo', 'DeliveryDispatch', 'GameQuest', 'ShoppingMall', 'SupportChat', 'TicTacToe', 'ZoneWorld')
$Results = [System.Collections.Generic.List[object]]::new()

function Get-SampleDirectory {
    param([string]$Name)
    switch ($Language) {
        'node' { return Join-Path $SamplesRoot $(if ($Name -eq 'ZoneWorld') { $Name } else { "$Name.Ts" }) }
        'java' { return Join-Path $SamplesRoot "java/$Name" }
        'kotlin' { return Join-Path $SamplesRoot "kotlin/$Name" }
        default { return Join-Path $SamplesRoot $Name }
    }
}

function Save-Results {
    ConvertTo-Json -InputObject @($Results) | Set-Content -LiteralPath $ResultPath
}

# 준비 명령 하나를 돌리고 종료 코드와 초를 적는다. 실패해도 다음 명령으로 간다.
function Invoke-Preparation {
    param([string]$Name, [string]$Directory, [string]$FilePath, [string[]]$Arguments)
    Write-Host "::group::$Name"
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    Push-Location $Directory
    try {
        & $FilePath @Arguments | Out-Host
        $exitCode = $LASTEXITCODE
    } finally {
        Pop-Location
    }
    $seconds = [math]::Round($watch.Elapsed.TotalSeconds, 1)
    Write-Host '::endgroup::'
    Write-Host "$Name — 종료 코드 $exitCode, ${seconds}초"
    $Results.Add([pscustomobject]@{ name = $Name; exitCode = $exitCode; seconds = $seconds })
    Save-Results
}

function Invoke-ReadmeBlock {
    param([string]$Section)
    # PATH의 bash는 WSL의 것일 수 있다. Git의 bash를 콕 집어 부른다.
    Invoke-Preparation "README '$Section' 블록" $SamplesRoot "$env:ProgramFiles\Git\bin\bash.exe" @(
        '../../run_readme_step.sh', 'README.ko.md', $Section, 'windows')
}

function Get-CleanLines {
    param([string]$Path)
    if (-not (Test-Path -LiteralPath $Path)) { return @() }
    return @(Get-Content -LiteralPath $Path | ForEach-Object { $_ -replace '\x1b\[[0-9;?]*[A-Za-z]', '' } |
        Where-Object { $_.Trim() })
}

function Get-LastMarker {
    param([string[]]$Lines)
    $marked = @($Lines | Where-Object { $_ -cmatch '=(completed|passed|ok)\b|\bpassed\b|^PASS ' })
    if ($marked.Count) { return $marked[-1].Trim() }
    if ($Lines.Count) { return $Lines[-1].Trim() }
    return ''
}

# runner가 마지막에 던진 오류 한 줄. PowerShell은 '~~~' 줄 뒤에, Node는 'Error:' 줄에 적는다.
function Get-LastError {
    param([string[]]$Lines)
    for ($index = $Lines.Count - 1; $index -ge 0; $index--) {
        if ($Lines[$index] -match '^\s*\|\s*~+\s*$') {
            $message = @($Lines | Select-Object -Skip ($index + 1) |
                Where-Object { $_ -match '^\s*\|' } | ForEach-Object { ($_ -replace '^\s*\|\s*', '').Trim() })
            if ($message.Count) { return $message -join ' ' }
        }
        if ($Lines[$index] -cmatch '^\w*Error\b.*: ') { return $Lines[$index].Trim() }
    }
    if ($Lines.Count) { return $Lines[-1].Trim() }
    return ''
}

function Format-Cell {
    param([string]$Text)
    if ($Text.Length -gt 200) { $Text = $Text.Substring(0, 200) + '…' }
    return $Text.Replace('|', '\|').Replace('<', '&lt;')
}

function Invoke-Sample {
    param([string]$Name)
    $directory = Get-SampleDirectory $Name
    $runDirectory = Join-Path $RunRoot $Name
    $temp = Join-Path $runDirectory 't'   # runner가 역할별 로그를 만드는 곳
    New-Item -ItemType Directory -Force -Path $temp | Out-Null
    $stdout = Join-Path $runDirectory 'stdout.log'
    $stderr = Join-Path $runDirectory 'stderr.log'

    $previousTemp = $env:TEMP
    $previousTmp = $env:TMP
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $env:TEMP = $temp
        $env:TMP = $temp
        $process = Start-Process -FilePath (Join-Path $PSHOME 'pwsh.exe') -PassThru -NoNewWindow `
            -WorkingDirectory $SamplesRoot -RedirectStandardOutput $stdout -RedirectStandardError $stderr `
            -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "`"$(Join-Path $directory 'run_sample.ps1')`"")
        [void]$process.Handle   # 끝난 뒤에도 ExitCode를 읽으려면 살아 있을 때 handle을 잡아야 한다.
    } finally {
        $env:TEMP = $previousTemp
        $env:TMP = $previousTmp
    }
    if ($process.WaitForExit($SampleTimeoutMinutes * 60 * 1000)) {
        $exitCode = "$($process.ExitCode)"
        $outcome = if ($process.ExitCode -eq 0) { '통과' } else { '실패' }
    } else {
        $exitCode = '-'
        $outcome = '시간 초과'
        & taskkill.exe /PID $process.Id /T /F | Out-Host
        [void]$process.WaitForExit(10000)
    }
    $seconds = [math]::Round($watch.Elapsed.TotalSeconds, 1)

    # 예제가 지우지 않은 컨테이너는 적고 지운다. 이 러너의 dockerd는 이 job만 쓴다.
    $note = ''
    $containers = @(& docker ps -aq)
    if ($LASTEXITCODE -ne 0) {
        $note = 'dockerd가 답하지 않는다'
    } elseif ($containers.Count) {
        $note = "남긴 컨테이너 $($containers.Count)개"
        & docker rm -fv @containers | Out-Host
    }

    $outLines = @(Get-CleanLines $stdout)
    $errLines = @(Get-CleanLines $stderr)
    $passed = $outcome -eq '통과'
    if ($passed) {
        Remove-Item -Recurse -Force -LiteralPath $runDirectory -ErrorAction SilentlyContinue
    } else {
        # 임시 폴더 대신 예제 폴더에 로그를 쓰는 runner도 있다.
        foreach ($relative in @('logs', 'build/sample-logs')) {
            $source = Join-Path $directory $relative
            if (Test-Path -LiteralPath $source) {
                Copy-Item -Recurse -Force -LiteralPath $source -ErrorAction Continue `
                    -Destination (Join-Path $runDirectory ($relative -replace '/', '-'))
            }
        }
        New-Item -ItemType Directory -Force -Path $FailedRoot | Out-Null
        Copy-Item -Recurse -Force -LiteralPath $runDirectory -Destination $FailedRoot -ErrorAction Continue
        Write-Host "::group::$Name 출력의 끝"
        Write-Host '--- stdout'
        $outLines | Select-Object -Last 60 | Out-Host
        Write-Host '--- stderr'
        $errLines | Select-Object -Last 60 | Out-Host
        Write-Host '::endgroup::'
    }

    $Results.Add([pscustomobject]@{
        name = $Name
        outcome = $outcome
        seconds = $seconds
        exitCode = $exitCode
        marker = Format-Cell (Get-LastMarker $outLines)
        error = if ($passed) { '' } else { Format-Cell (Get-LastError $errLines) }
        note = $note
    })
    Save-Results
    Write-Host "$Name — $outcome, ${seconds}초, 종료 코드 $exitCode $note"
}

switch ($Phase) {
    'install' {
        Invoke-ReadmeBlock '내려받기와 설치'
        if ($Language -eq 'node') {
            # README는 Bingo.Ts 하나를 보여 준다. 나머지도 같은 두 명령으로 설치한다.
            foreach ($name in @($SampleNames | Where-Object { $_ -ne 'Bingo' })) {
                $directory = Get-SampleDirectory $name
                Invoke-Preparation "$name npm install" $directory 'npm.cmd' @('install')
                if ($name -ne 'ShoppingMall') {
                    Invoke-Preparation "$name browser:install" $directory 'npm.cmd' @('run', 'browser:install')
                }
            }
        }
    }
    'build' {
        Invoke-ReadmeBlock '빌드'
        # README의 블록이 일부 예제만 빌드하는 두 언어는 나머지도 빌드한다.
        if ($Language -eq 'dotnet') {
            Invoke-Preparation 'Samples.sln 빌드' $SamplesRoot 'dotnet' @('build', 'Samples.sln')
        } elseif ($Language -eq 'node') {
            Invoke-Preparation '예제 7개 빌드' $SamplesRoot (Join-Path $PSHOME 'pwsh.exe') @(
                '-NoProfile', '-File', './build_samples.ps1')
        }
    }
    'run' {
        # Kotlin의 두 runner는 이 값이 있어야 실패한 실행의 로그를 남긴다.
        $env:SUPPORTCHAT_KEEP_RUN_DIR = '1'
        $env:TICTACTOE_KOTLIN_KEEP_RUN_DIR = '1'
        foreach ($name in $SampleNames) { Invoke-Sample $name }
    }
}

if ($Phase -eq 'run') {
    $failures = @($Results | Where-Object { $_.outcome -ne '통과' })
} else {
    $failures = @($Results | Where-Object { $_.exitCode -ne 0 })
}
if ($failures.Count) {
    Write-Host "::error::$Language ${Phase}: $($failures.name -join ', ')"
    exit 1
}
exit 0
