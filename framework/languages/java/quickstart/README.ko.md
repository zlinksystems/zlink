[English](./README.md) | [한국어](./README.ko.md)

가장 단순한 프로젝트다. Location Store 없이 각 client가 server endpoint를 직접 지정하고, 두
process가 channel로 한 번 호출한다.

<!-- zlink-lang: java -->
# ZLink Java quickstart

이 디렉터리는 `zlink-java-examples` 저장소의 `quickstart/`이며 Java subproject만 담는다.
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
# ZLink Kotlin quickstart

이 디렉터리는 `zlink-kotlin-examples` 저장소의 `quickstart/`이며 Kotlin subproject만 담는다.
<!-- zlink-lang: end -->

| | 목적 |
|---|---|
| **quickstart** (여기) | package 설치와 첫 응답 확인. 기능을 추가하지 않는다 |
| tutorial (`tutorial/`) | 기능을 단계별로 추가한다. 기능별 guide가 이 코드를 읽는다 |
| samples (`samples/`) | 완결된 업무 흐름을 보이는 application을 제공한다 |

## 전제 조건

bash 블록은 Linux·macOS·WSL에서, PowerShell 블록은 Windows PowerShell 7에서 실행한다. `cmd`는 지원하지 않는다.

- JDK 25 이상. 이 project의 toolchain은 25로 고정되어 있다.
- 이 디렉터리에 포함된 Gradle wrapper. 첫 빌드에서 Gradle과 package를 Maven Central에서
  내려받는다.
- Location 서버나 다른 외부 service는 필요하지 않다.

## 내려받기와 설치

<!-- zlink-lang: java -->
[`zlink-java-examples`](https://github.com/zlinksystems/zlink-java-examples) 저장소를 clone한다.
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
[`zlink-kotlin-examples`](https://github.com/zlinksystems/zlink-kotlin-examples) 저장소를 clone한다.
<!-- zlink-lang: end -->
아래 명령은 저장소의 `quickstart/`에서 실행한다.

`gradle/libs.versions.toml`이 framework와 Spring Boot·Kotlin·Jackson의 버전을 고정한다.
`systems.zlink:zlink` binding은 목록에 넣지 않고 `zlink-framework-core`의 전이 의존에 맡긴다.

<!-- zlink-lang: kotlin -->
Kotlin Client는 subproject build file에서 `kotlinx-coroutines-reactor`도 version 없이 선언한다.
이 package의 version은 전이 coroutine 제약으로 해석된다.
<!-- zlink-lang: end -->

## 빌드

**Linux · macOS · WSL — bash**

<!-- zlink-lang: java -->
```bash title="linux"
./gradlew :java:Server:installDist :java:Client:installDist
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```bash title="linux"
./gradlew :kotlin:Server:installDist :kotlin:Client:installDist
```
<!-- zlink-lang: end -->

**Windows — PowerShell 7**

<!-- zlink-lang: java -->
```powershell title="windows"
.\gradlew.bat :java:Server:installDist :java:Client:installDist
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```powershell title="windows"
.\gradlew.bat :kotlin:Server:installDist :kotlin:Client:installDist
```
<!-- zlink-lang: end -->

## 실행

한 번에 한 언어의 pair만 실행한다. 각 Server는 `tcp://127.0.0.1:7101`에서 듣고 `greeting`
channel을 처리한다. 각 Client는 `tcp://127.0.0.1:7102`에서 듣고
`tcp://127.0.0.1:7101`에 연결하며, `http://127.0.0.1:5080`에서 `GET /hello/{name}`을
제공한다.

**Linux · macOS · WSL — bash**

<!-- zlink-lang: java -->
```bash title="linux"
./java/Server/build/install/Server/bin/Server > server.log 2>&1 &
echo $! > server.pid
./java/Client/build/install/Client/bin/Client > client.log 2>&1 &
echo $! > client.pid
for i in $(seq 1 60); do curl -sf http://127.0.0.1:5080/hello/world > /dev/null && break; sleep 1; done
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```bash title="linux"
./kotlin/Server/build/install/Server/bin/Server > server.log 2>&1 &
echo $! > server.pid
./kotlin/Client/build/install/Client/bin/Client > client.log 2>&1 &
echo $! > client.pid
for i in $(seq 1 60); do curl -sf http://127.0.0.1:5080/hello/world > /dev/null && break; sleep 1; done
```
<!-- zlink-lang: end -->

**Windows — PowerShell 7**

<!-- zlink-lang: java -->
```powershell title="windows"
$server = Start-Process -NoNewWindow .\java\Server\build\install\Server\bin\Server.bat -RedirectStandardOutput server.log -RedirectStandardError server.err.log -PassThru
$server.Id | Set-Content server.pid
$client = Start-Process -NoNewWindow .\java\Client\build\install\Client\bin\Client.bat -RedirectStandardOutput client.log -RedirectStandardError client.err.log -PassThru
$client.Id | Set-Content client.pid
foreach ($i in 1..60) { $answer = curl.exe -s http://127.0.0.1:5080/hello/world; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
if ($LASTEXITCODE -ne 0) { throw 'quickstart did not come up' }
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```powershell title="windows"
$server = Start-Process -NoNewWindow .\kotlin\Server\build\install\Server\bin\Server.bat -RedirectStandardOutput server.log -RedirectStandardError server.err.log -PassThru
$server.Id | Set-Content server.pid
$client = Start-Process -NoNewWindow .\kotlin\Client\build\install\Client\bin\Client.bat -RedirectStandardOutput client.log -RedirectStandardError client.err.log -PassThru
$client.Id | Set-Content client.pid
foreach ($i in 1..60) { $answer = curl.exe -s http://127.0.0.1:5080/hello/world; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
if ($LASTEXITCODE -ne 0) { throw 'quickstart did not come up' }
```
<!-- zlink-lang: end -->

## 검증

examples-smoke는 이 블록을 그대로 실행한다.

**Linux · macOS · WSL — bash**

```bash title="linux"
set -e
curl -sf http://127.0.0.1:5080/hello/world | grep -q 'hello, world'
echo "quickstart=ok"
```

**Windows — PowerShell 7**

```powershell title="windows"
$answer = curl.exe -sf http://127.0.0.1:5080/hello/world
if ($LASTEXITCODE -ne 0 -or $answer -notmatch 'hello, world') { throw 'quickstart failed' }
Write-Output 'quickstart=ok'
```

endpoint는 HTTP 상태 코드 200과 `hello, world`를 반환한다.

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

## IDE에서 실행

IntelliJ에서 `quickstart/`를 Gradle project로 연다. Gradle tool window에서 Java의
`:java:Server:installDist`와 `:java:Client:installDist`, 또는 Kotlin의
`:kotlin:Server:installDist`와 `:kotlin:Client:installDist`를 실행한다. Application 구성에서
Server를 먼저, Client를 다음으로 실행한다. Java main class는
`systems.zlink.quickstart.server.ServerApplication`과
`systems.zlink.quickstart.client.ClientApplication`이고, Kotlin은 각각
`systems.zlink.quickstart.server.ServerApplicationKt`와
`systems.zlink.quickstart.client.ClientApplicationKt`이다. 종료는 IDE의 Stop 버튼으로 한다.

## 문제 해결

| 증상 | 원인과 조치 |
|---|---|
| 7101, 7102, 5080이 이미 사용 중이다 | 다른 언어 pair를 실행하기 전에 실행 중인 pair를 종료한다 |
| curl 요청이 연결되지 않는다 | Server를 먼저 실행한 뒤 Client를 실행하고 process 출력을 확인한다 |
| 요청에 대상이 없다 | client의 `peerConnections().connect` endpoint와 server의 `listen` endpoint를 같게 둔다 |
| Server가 시작 직후 종료된다 | 각 비웹 Server entry point에 `setKeepAlive(true)`를 유지한다 |
<!-- zlink-lang: java -->
| Client에서 path variable 오류가 발생한다 | Client compiler option에 `-parameters`를 유지한다 |
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
| Client coroutine 요청이 실패한다 | Client 의존성에 `kotlinx-coroutines-reactor`를 유지한다 |
| class 또는 payload가 실패한다 | Kotlin Spring plugin과 `jackson-module-kotlin`을 유지한다 |
<!-- zlink-lang: end -->

## 구성

| 경로 | 내용 |
|---|---|
<!-- zlink-lang: java -->
| `java/Shared` | Java record 계약 |
| `java/Server` | `greeting` handler를 등록하고 7101 port에서 듣는 process |
| `java/Client` | server에 연결하고 5080 port에서 `GET /hello/{name}`을 제공하는 process |
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
| `kotlin/Shared` | Kotlin data class 계약 |
| `kotlin/Server` | `greeting` handler를 등록하고 7101 port에서 듣는 process |
| `kotlin/Client` | server에 연결하고 5080 port에서 `GET /hello/{name}`을 제공하는 process |
<!-- zlink-lang: end -->
| `gradle/libs.versions.toml` | package와 plugin의 중앙 version 고정 |
| `gradlew`, `gradlew.bat` | Linux와 Windows용 Gradle wrapper 실행기 |

## 내 프로젝트에 옮길 것

- framework, Spring Boot, Kotlin, Jackson version을 명시하는
  `gradle/libs.versions.toml`. `systems.zlink:zlink`는 framework의 전이 의존에 맡긴다.
<!-- zlink-lang: java -->
- `Shared`에 있는 Java record 계약 형태.
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
- `Shared`에 있는 Kotlin data class 계약 형태.
<!-- zlink-lang: end -->
- mesh 이름, `listen(...)`, `channelName(...).server().addRequestHandler(...)`, 비웹
  process의 `setKeepAlive(true)`를 담은 Server `ZLinkFrameworkConfigurer` 블록.
- `channelName(...).client()`, `peerConnections().connect(...)`,
  `ZLinkRouteClient` 호출부를 담은 Client 블록.
- 실제 서비스에서는 수동 peer connection 대신 Location 서버를 쓰는 Location Store를 주로 사용한다.
  이 quickstart는 해당 서비스 의존성을 사용하지 않는다.

## 방과 플레이어를 추가할 때

이 예제는 주소를 직접 지정하므로 위치 저장소가 필요 없다.

접속, 방, API를 한 프로세스에서 실행할 때는 기본 패키지의 메모리 저장소 `ZLinkInMemoryLocationStore`를 등록한다. 종료하면 위치 기록이 사라진다. 이 구성으로 두 대를 실행하면 각자 다른 게임 서버가 된다.

여러 대가 같은 게임을 처리하려면 역할별로 프로세스를 나누고 각 프로세스에 같은 etcd 클러스터와 같은 네임스페이스를 지정한다. 그래야 어느 프로세스에서든 같은 ID로 방과 플레이어의 현재 위치를 찾을 수 있다.

RouteMesh 채널로 API를 호출하는 게임을 한 프로세스로 합칠 때는 API 처리기를 같은 프로세스에 등록하고 기존 원격 API용 클라이언트 등록을 같은 채널의 서버 등록으로 바꾼다.
