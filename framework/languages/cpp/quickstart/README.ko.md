[English](./README.md) | [한국어](./README.ko.md)

# C++ Quickstart

가장 단순한 프로젝트다. 두 process가 Location Store 없이 channel로 한 번 호출한다 — client가
server endpoint를 직접 지정한다. 사이트의 `framework/doc/framework/cpp/quickstart.ko.md` 페이지는
이 파일에서 코드 블록을 읽는다.

이 디렉터리는 `zlink-cpp-examples` 저장소의 `quickstart/`다. 설치는 `tutorial/`·`samples/`와
같다: `bootstrap.cmake` 하나와 GitHub Release의 플랫폼별 framework prebuilt 하나만 쓴다.

| | 목적 |
|---|---|
| **quickstart** (여기) | 설치와 첫 응답 확인. 기능을 추가하지 않는다 |
| tutorial (`tutorial/`) | 기능을 단계별로 추가한다. 기능별 guide가 이 코드를 읽는다 |
| samples (`samples/`) | 완결된 업무 흐름을 보이는 application |

## 전제 조건

bash 블록은 Linux·macOS·WSL에서, PowerShell 블록은 Windows PowerShell 7에서 실행한다. `cmd`는 지원하지 않는다.

다음 도구를 준비한다.

| 도구 | Windows | Linux / WSL |
|---|---|---|
| C++20 컴파일러 | Visual Studio 2022 17.4 이상 또는 Visual Studio 2026, **C++를 사용한 데스크톱 개발** 워크로드 | GCC 13 이상 |
| CMake | 3.24 이상 | 3.24 이상 |
| Ninja | 필요 없음 | 권장. 없으면 Makefile을 쓴다 |

이 밖에는 zlink 저장소, package manager, Node.js, 시스템 Boost가 필요 없다. `bootstrap.cmake`는
공개 prefix를 내려받아 푼다. `tutorial/`이나 `samples/`에서 bootstrap을 이미 실행했으면 같은
아카이브를 다시 내려받고 풀지 않도록 해당 tree를 재사용한다:
`cmake -DZLINK_ROOT=../tutorial/.zlink -P bootstrap.cmake`.

## 내려받기와 설치

[`zlink-cpp-examples`](https://github.com/zlinksystems/zlink-cpp-examples) 저장소를 clone한다.
아래 명령은 모두 그 저장소의 `quickstart/` 안에서 실행한다.

설치는 [빌드](#빌드) 블록 첫 줄의 `bootstrap.cmake`로 처리한다. 이 script는 GitHub Release에서
이 플랫폼의 framework prebuilt를 받아 단일 consumer prefix를 `.zlink/install/`에 풀고, 이 project를
`build/`에 구성한다. 아카이브에는 Core, C++ binding, framework library, `nlohmann_json`이 들어 있어
사용자 환경에서 package manager를 실행하지 않는다. 두 번째 실행부터는 받은 아카이브와 푼
prefix를 그대로 사용한다. 처음부터 다시 설치하려면 `.zlink/`와 `build/`를 지운다.

## 빌드

**Linux · macOS · WSL — bash**

```bash title="linux"
cmake -P bootstrap.cmake
cmake --build build --parallel
```

**Windows — PowerShell 7**

```powershell title="windows"
cmake -P bootstrap.cmake
cmake --build build --config Release --parallel
```

실행 파일은 Windows의 `build\Release\`, Linux의 `build/`에 생성된다.

## 실행

server는 `tcp://127.0.0.1:7301`에서 대기한다. client는 `127.0.0.1:7302`에서 대기하고 server에 연결한 뒤
`http://127.0.0.1:5083`에서 `GET /hello/{name}`을 제공한다.

**Linux · macOS · WSL — bash**

```bash title="linux"
./build/quickstart_server > server.log 2>&1 &
echo $! > server.pid
./build/quickstart_client > client.log 2>&1 &
echo $! > client.pid
for i in $(seq 1 60); do curl -sf http://127.0.0.1:5083/hello/world > /dev/null && break; sleep 1; done
```

**Windows — PowerShell 7**

```powershell title="windows"
$server = Start-Process -NoNewWindow .\build\Release\quickstart_server.exe -RedirectStandardOutput server.out -RedirectStandardError server.log -PassThru
$server.Id | Set-Content server.pid
$client = Start-Process -NoNewWindow .\build\Release\quickstart_client.exe -RedirectStandardOutput client.out -RedirectStandardError client.log -PassThru
$client.Id | Set-Content client.pid
foreach ($i in 1..60) { $answer = curl.exe -s http://127.0.0.1:5083/hello/world; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
if ($LASTEXITCODE -ne 0) { throw 'quickstart did not come up' }
```

## 검증

examples-smoke는 이 블록을 그대로 실행한다.

**Linux · macOS · WSL — bash**

```bash title="linux"
set -e
curl -sf http://127.0.0.1:5083/hello/world | grep -q '"hello, world"'
echo "quickstart=ok"
```

**Windows — PowerShell 7**

```powershell title="windows"
if ((curl.exe -s http://127.0.0.1:5083/hello/world) -notmatch '"hello, world"') { throw 'quickstart failed' }
Write-Output 'quickstart=ok'
```

응답은 `"hello, world"`, 상태 코드 200이다.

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

`bootstrap.cmake`는 이 폴더를 구성한 인자 그대로를 `CMakeUserPresets.json`의 preset `zlink`로 남긴다.
Visual Studio·Rider·CLion은 폴더를 열 때 이 preset을 읽으므로, bootstrap을 한 번 실행한 뒤에는
IDE가 같은 `build/`를 이어서 쓴다. 이 파일은 bootstrap이 매번 다시 쓰며 손으로 고치지 않는다.

1. 터미널에서 [빌드](#빌드) 절의 `cmake -P bootstrap.cmake`를 한 번 실행한다(IDE는 `-P` script를
   실행하지 못한다).
2. **Visual Studio 2022·2026**: 파일 › 열기 › 폴더로 이 디렉터리를 연다. CMake 설정에서 preset
   `zlink`를 고르면 구성이 끝나고, 시작 항목 목록에 `quickstart_server`와 `quickstart_client`가 나타난다. server를 먼저 실행하고
   client를 실행한다.
3. **Rider·CLion**: 이 디렉터리의 `CMakeLists.txt`를 프로젝트로 연다. Settings › Build, Execution,
   Deployment › CMake에서 preset `zlink`를 활성화하면 구성이 끝나고, Run 구성에 `quickstart_server`와 `quickstart_client`가 생긴다.
4. 종료는 IDE의 Stop 버튼으로 한다. IDE가 process tree를 함께 끝내므로 [종료](#종료) 절의 명령은
   필요 없다.

## 문제 해결

설치 단계의 증상(download 실패, 컴파일러 없음, `RuntimeLibrary` 불일치,
`STATUS_DLL_NOT_FOUND`)은 tutorial과 같으므로 해당 README를 참조한다. 이
프로젝트에서만 발생하는 증상은 다음과 같다.

| 증상 | 원인과 조치 |
|---|---|
| `bind: Address already in use` / `Only one usage of each socket address` | 7301·7302·5083을 다른 process가 사용 중이다 — 이전 실행의 `quickstart_server`·`quickstart_client`가 아직 실행 중일 수 있다 |
| `curl: (7) Failed to connect to 127.0.0.1 port 5083` | client가 아직 뜨지 않았거나 죽었다. `client.log`를 본다 |
| 호출이 대상 없음으로 끝난다 | server가 안 떠 있거나, client의 `peer_connections().connect(...)`가 server의 `listen(...)`과 다른 endpoint를 적었다 |

## 구성

| 디렉터리 | 내용 |
|---|---|
| `Shared/` | 두 process가 함께 컴파일하는 메시지 계약(`hello_t`, `greeting_t`) |
| `Server/` | `greeting` channel handler를 등록하고 `7301`에서 듣는다 |
| `Client/` | server에 연결하고 `GET /hello/{name}`을 열어 `greeting`을 호출한다 |
| `bootstrap.cmake` | 설치 script. tutorial·samples에서도 같은 파일을 사용한다 |
| `CMakeUserPresets.json` | bootstrap이 쓰는 IDE preset `zlink`(git이 무시한다). [IDE에서 실행](#ide에서-실행) |

## 내 프로젝트에 옮길 것

- `bootstrap.cmake`, 그리고 `CMakeLists.txt`의 `find_package(zlink_framework CONFIG REQUIRED)`
  + `target_link_libraries(... zlink::framework)` 쌍.
- `Shared/messages.hpp`의 `zlink::json::dto_traits` 메시지 계약 패턴.
- `Server/main.cpp`의 `add_route_mesh(...).listen(...).set_object_role(none).set_routing_id(...)`
  블록 — channel만 쓰는 node에도 모두 필요하다.
- `Client/main.cpp`의 `peer_connections().connect(...)`와 HTTP handler 구성. 실제 서비스는 수동
  연결 대신 Location Store(etcd)를 사용하며, tutorial의 Location 단계가 그 구성을 보인다.

## 방과 플레이어를 추가할 때

이 예제는 주소를 직접 지정하므로 위치 저장소가 필요 없다.

접속, 방, API를 한 프로세스에서 실행할 때는 기본 패키지의 메모리 저장소 `zlink::framework::in_memory_location_store_t`를 등록한다. 종료하면 위치 기록이 사라진다. 이 구성으로 두 대를 실행하면 각자 다른 게임 서버가 된다.

여러 대가 같은 게임을 처리하려면 역할별로 프로세스를 나누고 각 프로세스에 같은 etcd 클러스터와 같은 네임스페이스를 지정한다. 그래야 어느 프로세스에서든 같은 ID로 방과 플레이어의 현재 위치를 찾을 수 있다.

RouteMesh 채널로 API를 호출하는 게임을 한 프로세스로 합칠 때는 API 처리기를 같은 프로세스에 등록하고 기존 원격 API용 클라이언트 등록을 같은 채널의 서버 등록으로 바꾼다.
