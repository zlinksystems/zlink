<#
    GitHub의 windows-2025 러너에서 Linux 컨테이너를 쓰게 한다. WSL2 안에 Docker Engine을 띄우고
    DOCKER_HOST를 GITHUB_ENV에 쓴다. 옆에 install-linux-docker.sh가 있어야 한다.
    .github/workflows/examples-smoke.yml의 checkout 없는 Windows job이 예제보다 먼저 한 번 부른다.
#>
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$env:WSL_UTF8 = '1'   # 없으면 wsl.exe가 UTF-16으로 찍는다.

$Distro = 'Ubuntu-24.04'
$ProbeName = 'linux-docker-probe'
$ProbePort = 29400    # 예제의 Redis 구간(20000-28099) 밖

function Invoke-InstallScript([string]$Action) {
    & wsl.exe -d $Distro -u root --cd $PSScriptRoot -- bash ./install-linux-docker.sh $Action
}

# Windows에서 127.0.0.1로 묶은 포트에 PING을 보내 답을 받는다. WSL이 포트를 이어 주는 데 1초쯤 걸린다.
function Test-RedisPort {
    $deadline = [DateTime]::UtcNow.AddSeconds(30)
    while ([DateTime]::UtcNow -lt $deadline) {
        $client = [System.Net.Sockets.TcpClient]::new()
        try {
            $client.ReceiveTimeout = 1000
            $client.Connect('127.0.0.1', $ProbePort)
            $stream = $client.GetStream()
            $stream.Write([System.Text.Encoding]::ASCII.GetBytes("PING`r`n"))
            if ([System.IO.StreamReader]::new($stream).ReadLine() -eq '+PONG') { return $true }
        } catch [System.Net.Sockets.SocketException], [System.IO.IOException] {
        } finally {
            $client.Dispose()
        }
        Start-Sleep -Milliseconds 200
    }
    return $false
}

try {
    # 예제가 CPU와 메모리를 쓰도록 WSL의 몫을 줄인다. 처음 켜기 전에 써야 먹는다.
    Set-Content -LiteralPath (Join-Path $env:USERPROFILE '.wslconfig') -Encoding ascii -Value @(
        '[wsl2]', 'memory=3GB', 'processors=2')
    & wsl.exe --install --distribution $Distro --no-launch --web-download
    & wsl.exe -d $Distro -u root -- uname -a
    # systemd 서비스는 배포판을 살려 두지 못한다. Windows 쪽에서 연 process가 있어야 한다
    # (https://learn.microsoft.com/windows/wsl/systemd). job이 끝나면 러너가 정리한다.
    Start-Process -FilePath wsl.exe -WindowStyle Hidden -ArgumentList @(
        '-d', $Distro, '-u', 'root', '--', 'sleep', 'infinity')
    Invoke-InstallScript packages
    $address = "$(Invoke-InstallScript daemon)".Trim()
    if ($address -notmatch '^\d+(\.\d+){3}$') { throw "WSL의 주소를 읽지 못했다: '$address'" }

    # localhost가 아니라 WSL의 주소를 쓴다. localhost로 이으면 `docker exec`의 출력이 비는데 종료
    # 코드는 0이다(다섯 번 가운데 다섯 번). 예제는 그 출력으로 Redis가 떴는지 본다.
    $env:DOCKER_HOST = "tcp://${address}:2375"

    # 예제는 docker 명령을 10초까지만 기다린다. 예제들이 쓰는 두 이미지를 먼저 받아 둔다.
    foreach ($image in 'redis:7.2-alpine', 'redis:7-alpine') { & docker pull --quiet $image }

    # 예제가 Redis에 닿는 두 길을 모두 본다.
    & docker run -d --rm --name $ProbeName -p "127.0.0.1:${ProbePort}:6379" redis:7-alpine
    if (-not (Test-RedisPort)) { throw '127.0.0.1로 묶은 컨테이너 포트가 Windows에서 이어지지 않는다.' }
    $reply = "$(& docker exec $ProbeName redis-cli ping)".Trim()
    if ($reply -ne 'PONG') { throw "docker exec의 출력이 PONG이 아니다: '$reply'" }
    & docker rm -f $ProbeName

    "DOCKER_HOST=$env:DOCKER_HOST" >> $env:GITHUB_ENV
    Write-Host "Linux Docker is ready at $env:DOCKER_HOST"
} catch {
    Write-Host "::error::$_"   # 아래 진단이 실패해도 원래 오류가 보이게 먼저 찍는다.
    $PSNativeCommandUseErrorActionPreference = $false
    & wsl.exe --list --verbose
    Invoke-InstallScript diagnose
    throw
}
