[English](./README.md) | [한국어](./README.ko.md)

# ZLink .NET quickstart

가장 단순한 프로젝트다. Location Store 없이 client가 server endpoint를 직접 지정하고, 두
process가 channel로 한 번 호출한다. 사이트의 `framework/doc/framework/dotnet/quickstart.ko.md` 페이지는
이 파일에서 코드 블록을 읽는다. 이 디렉터리는 `zlink-dotnet-examples` 저장소의
`quickstart/`다.

| | 목적 |
|---|---|
| **quickstart** (여기) | package 설치와 첫 응답 확인. 기능을 추가하지 않는다 |
| tutorial (`tutorial/`) | 기능을 단계별로 추가한다. 기능별 guide가 이 코드를 읽는다 |
| samples (`samples/`) | 완결된 업무 흐름을 보이는 application을 제공한다 |

## 전제 조건

bash 블록은 Linux·macOS·WSL에서, PowerShell 블록은 Windows PowerShell 7에서 실행한다. `cmd`는 지원하지 않는다.

- .NET SDK 8.0 이상. project의 target은 `net8.0`이다.
- `nuget.org`에 접속할 수 있어야 한다. `nuget.config`가 이 feed를 사용한다.
- Redis나 다른 외부 service는 필요하지 않다.

## 내려받기와 설치

[`zlink-dotnet-examples`](https://github.com/zlinksystems/zlink-dotnet-examples) 저장소를
clone한다. 아래 명령은 저장소의 `quickstart/`에서 실행한다.

`Directory.Packages.props`가 `Zlink.Framework`와 `Zlink.Framework.AspNetCore`의 버전을
고정한다. `Zlink` binding은 이 파일에 적지 않고 `Zlink.Framework`의 전이 의존에 맡긴다.

## 빌드

**Linux · macOS · WSL — bash**

```bash title="linux"
dotnet build
```

**Windows — PowerShell 7**

```powershell title="windows"
dotnet build
```

## 실행

server를 먼저 실행하고 별도 terminal에서 client를 실행한다. server는 `tcp://127.0.0.1:7101`에서
듣고 `greeting` channel을 처리한다. client는 `tcp://127.0.0.1:7102`에서 듣고
`tcp://127.0.0.1:7101`에 연결하며, `http://127.0.0.1:5080`에서 `GET /hello/{name}`을
제공한다.

**Linux · macOS · WSL — bash**

```bash title="linux"
dotnet run --project Server/Server.csproj > server.log 2>&1 &
echo $! > server.pid
dotnet run --project Client/Client.csproj > client.log 2>&1 &
echo $! > client.pid
for i in $(seq 1 60); do curl -sf http://127.0.0.1:5080/hello/world > /dev/null && break; sleep 1; done
```

**Windows — PowerShell 7**

```powershell title="windows"
$server = Start-Process -NoNewWindow dotnet -ArgumentList 'run','--project','Server/Server.csproj' -RedirectStandardOutput server.log -RedirectStandardError server.err.log -PassThru
$server.Id | Set-Content server.pid
$client = Start-Process -NoNewWindow dotnet -ArgumentList 'run','--project','Client/Client.csproj' -RedirectStandardOutput client.log -RedirectStandardError client.err.log -PassThru
$client.Id | Set-Content client.pid
foreach ($i in 1..60) { $answer = curl.exe -s http://127.0.0.1:5080/hello/world; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
if ($LASTEXITCODE -ne 0) { throw 'quickstart did not come up' }
```

## 검증

examples-smoke는 이 블록을 그대로 실행한다.

**Linux · macOS · WSL — bash**

```bash title="linux"
set -e
curl -sf http://127.0.0.1:5080/hello/world | grep -q '"hello, world"'
echo "quickstart=ok"
```

**Windows — PowerShell 7**

```powershell title="windows"
$answer = curl.exe -sf http://127.0.0.1:5080/hello/world
if ($LASTEXITCODE -ne 0 -or $answer -notmatch '"hello, world"') { throw 'quickstart failed' }
Write-Output 'quickstart=ok'
```

endpoint는 HTTP 상태 코드 200과 `"hello, world"`를 반환한다.

## 종료

실행 절에서 시작한 process를 종료한다.

**Linux · macOS · WSL — bash**

```bash title="linux"
for pid in "$(cat client.pid)" "$(cat server.pid)"; do
  pkill -TERM -P "$pid" 2>/dev/null || true
  kill "$pid" 2>/dev/null || true
done
```

**Windows — PowerShell 7**

```powershell title="windows"
foreach ($file in 'client.pid', 'server.pid') {
  if (-not (Test-Path $file)) { continue }
  $processId = Get-Content $file
  if ($processId -match '^[0-9]+$' -and (Get-Process -Id $processId -ErrorAction SilentlyContinue)) {
    taskkill /PID $processId /T /F | Out-Null
    if ($LASTEXITCODE -ne 0) { continue }
  }
  Remove-Item $file
}
```

## IDE에서 열기

Rider 또는 Visual Studio 2022·2026에서 `QuickStart.sln`을 연다. `Server`를 먼저, `Client`를
다음으로 하는 `Multiple startup projects` 구성으로 함께 실행하거나 각 project를 그 순서로
개별 실행한다. 종료는 IDE의 Stop 버튼으로 한다.

## 문제 해결

| 증상 | 원인과 조치 |
|---|---|
| 7101, 7102, 5080이 이미 사용 중이다 | 이전 Server 또는 Client process를 종료한 뒤 다시 실행한다 |
| curl 요청이 연결되지 않는다 | Server를 먼저 실행한 뒤 Client를 실행하고 process 출력을 확인한다 |
| 요청에 대상이 없다 | client의 `PeerConnections.Connect` endpoint와 server의 `Listen` endpoint를 같게 둔다 |
| handler가 호출되지 않는다 | `greeting` channel에 `HelloHandler`를 명시적으로 등록한다 |

## 구성

| 경로 | 내용 |
|---|---|
| `Shared/` | 두 process가 공유하는 `Hello`와 `Greeting` record 계약 |
| `Server/` | `greeting` handler를 등록하고 7101 port에서 듣는 process |
| `Client/` | server에 연결하고 5080 port에서 `GET /hello/{name}`을 제공하는 process |
| `Directory.Packages.props` | framework package의 중앙 version 고정 |
| `nuget.config` | NuGet package source 설정 |

## 내 프로젝트에 옮길 것

- 명시적인 `Zlink.Framework`와 `Zlink.Framework.AspNetCore` version을 포함한
  `Directory.Packages.props`. package 계약이 직접 참조를 요구하지 않으면 `Zlink` binding은
  framework의 전이 의존에 맡긴다.
- record 기반 message 계약을 정의하는 `Shared/Contracts.cs`.
- mesh 이름, `Listen`, `Channel("greeting").Server()`, 명시적인 `AddRequestHandler` 등록을
  담은 `Server/Program.cs`의 `AddZLinkFramework` 블록.
- `Channel("greeting").Client()`, `PeerConnections.Connect`,
  `RequestToChannel(...).Async<Greeting>()` 호출을 담은 `Client/Program.cs`의
  `AddZLinkFramework` 블록.
- 실제 서비스에서는 수동 peer connection 대신 Location server(etcd)를 사용하는 Location Store를 주로 사용한다.
  이 quickstart는 해당 서비스 의존성을 사용하지 않는다.

## 방과 플레이어를 추가할 때

이 예제는 주소를 직접 지정하므로 위치 저장소가 필요 없다.

접속, 방, API를 한 프로세스에서 실행할 때는 기본 패키지의 메모리 저장소 `ZLinkInMemoryLocationStore`를 등록한다. 종료하면 위치 기록이 사라진다. 이 구성으로 두 대를 실행하면 각자 다른 게임 서버가 된다.

여러 대가 같은 게임을 처리하려면 역할별로 프로세스를 나누고 각 프로세스에 같은 etcd 클러스터와 같은 네임스페이스를 지정한다. 그래야 어느 프로세스에서든 같은 ID로 방과 플레이어의 현재 위치를 찾을 수 있다.

RouteMesh 채널로 API를 호출하는 게임을 한 프로세스로 합칠 때는 API 처리기를 같은 프로세스에 등록하고 기존 원격 API용 클라이언트 등록을 같은 채널의 서버 등록으로 바꾼다.
