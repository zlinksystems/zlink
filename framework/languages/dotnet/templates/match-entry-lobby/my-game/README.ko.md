# MyGame 매치 Entry 로비

## 메시지 계약과 연결 종료

1. 공유 DTO에 null 허용과 JSON 표현을 선언합니다.
   - null을 허용하는 필드는 `string?`과 같은 nullable 참조 타입이나 `long?`과 같은 nullable 값 타입으로 선언합니다. 필드 생략을 허용하려면 생성자 매개변수에 기본값을 지정합니다.
   - 64비트 정수는 JSON에서 10진 문자열로 표현합니다. 브라우저 클라이언트도 `"handNumber": "42"`처럼 문자열을 보냅니다. [메시지 모델](https://docs.zlink.systems/dotnet/guide/server/20-channel-messaging/#12-message-value-rules)

시나리오 하나만 실행하려면 `./run-e2e.sh --scenario hit`를 사용합니다. 마지막 request의 응답을 받은 뒤 연결을 닫습니다. send 직후 연결을 닫으면 서버가 메시지를 처리하지 못할 수 있습니다.

Entry Spot, 고정 Matchmaking User Spot, 동적 Room User Spot으로 액션 게임 로비를 구성합니다. Matchmaking은 모드별로 플레이어를 짝짓습니다. Room은 위치, 체력, 시퀀스 검증, 사거리와 벽 교차 판정을 소유합니다.

```mermaid
flowchart LR
    subgraph playNodes["Play nodes"]
      matchA["Play node A (match): Entry, Matchmaking, Room, Player"]
      matchB["Play node B (match): Entry, Room, Player"]
    end
    players[Players] -->|STREAM| session["Session node"]
    session -->|relay| matchA
    matchA -->|Location / lease| location[(Location server)]
    matchB --> location
    matchA <-->|host relocation| matchB
```

이 템플릿은 참고용입니다. 새 게임을 개발할 때는 새 프로젝트를 만들고, 이 템플릿의 구조와 규칙을 참고해 해당 게임의 노드, Spot, Actor, 메시지를 설계합니다. 템플릿의 이름이나 내용을 바꿔 게임 프로젝트로 사용하지 않습니다.

## 준비

.NET 8 SDK를 설치합니다. Bash 또는 Windows용 PowerShell 7에서 스크립트를 실행합니다. Docker Compose v2는 여러 대 구성에서 etcd를 띄울 때(`docker compose up -d location` 또는 `./run-e2e.sh --multi`)만 필요합니다. `Directory.Packages.props`는 공개 Framework와 STREAM connector 0.35.0, binding 1.27.0을 사용합니다. NuGet.org에서 복원하며 저장소 checkout 없이 빌드할 수 있습니다.

## 한 대로 실행 (Docker 없음)

인자 없이 스크립트나 실행 파일을 바로 실행합니다.

```bash
./run-server.sh
```

Windows:

```powershell
.\run-server.cmd
```

직접 실행:

```bash
dotnet run --project server/MyGame.Server
```

시작하면 고른 구성, 저장소 종류, 등록한 역할, 여는 주소를 로그 한 줄로 찍습니다.

```text
Started layout=single store=in-memory roles=match,players listeners=my-game-arena=tcp://127.0.0.1:...,players=ws://0.0.0.0:7000
```

모르는 구성 이름을 주면 시작하지 않고 오류를 냅니다.

```bash
dotnet run --project server/MyGame.Server -- unknown
```

## 여러 대로 실행

etcd 위치 저장소를 띄운 뒤(예: `docker compose up -d location`) `HOST_IP`를 지정해 같은 실행 파일로 각 구성을 실행합니다.

```bash
HOST_IP=127.0.0.1 NODE_ID=matchA MESH_PORT=7101 dotnet run --project server/MyGame.Server -- match
HOST_IP=127.0.0.1 NODE_ID=matchB MESH_PORT=7103 BOOTSTRAP_MATCHMAKING=false dotnet run --project server/MyGame.Server -- match
HOST_IP=127.0.0.1 NODE_ID=session MESH_PORT=7102 dotnet run --project server/MyGame.Server -- session
```

`STREAM_BIND`(기본 `ws://0.0.0.0:7000`), `ETCD_ENDPOINT`(기본 `http://127.0.0.1:2379`), `NODE_ID`(기본 구성 이름), `MESH_PORT`, `ROOM_CAPACITY`, `BOOTSTRAP_MATCHMAKING`(기본 `true`)은 환경 변수로 바꿀 수 있습니다.

## 로컬 E2E

기본 `./run-e2e.sh`는 Docker 없이 한 대 구성(`hit`, `wall`, `input`, `reconnect`)을 검증합니다. `--multi`를 주면 etcd(`zlink-location`)와 여러 노드로 `update` 재배치까지 모두 검증합니다.

```bash
./run-e2e.sh
./run-e2e.sh --multi
./run-e2e.sh --build-only
./run-e2e.sh --check-structure
./run-e2e.sh --check-domain
```

PowerShell:

```powershell
.\run-e2e.cmd
.\run-e2e.cmd -Multi
.\run-e2e.cmd -BuildOnly
.\run-e2e.cmd -CheckStructure
.\run-e2e.cmd -CheckDomain
```

## 클라이언트 연결

Session 주소에 서로 다른 Player ID를 사용하는 클라이언트 두 개를 연결합니다. 첫 매치메이킹 패킷을 동일한 모드로 보내고 매치와 Room 알림을 구독합니다. 접속 주소는 `Server ready` 또는 Session의 READY JSON에서 확인합니다. 로컬 주소는 같은 호스트에서 사용할 수 있습니다. 외부 클라이언트에는 접근 가능한 인터페이스와 포트를 제공하며 HTTPS 페이지에는 wss://를 설정합니다. 브라우저의 HTTP 호출에는 접근 가능한 origin과 CORS 정책도 필요합니다.

`Directory.Packages.props`의 Zlink.Framework와 Zlink.Stream.Connector에 고정한 버전을 설치 명령의 `<version>`에 사용합니다.

| 클라이언트 | 설치 | 가이드 |
| --- | --- | --- |
| Unity | Native 및 Editor에서는 NuGetForUnity로 Zlink.Stream.Connector를 복원합니다. WebGL에서는 com.zlink.stream-connector.webgl UPM 패키지를 추가합니다. | [.NET engine integration](https://docs.zlink.systems/dotnet/guide/stream-connector/12-engine-integration/) |
| Unreal | Plugins/ZLinkStreamConnector에 네이티브 플러그인을 복사하고 ThirdParty/ZLink에 해당 SDK를 패키징합니다. | [C++ engine integration](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/) |
| Godot | .NET에서 Zlink.Stream.Connector를 복원합니다. GDExtension은 호환 godot-cpp와 Framework 사전 빌드를 사용합니다. .NET 예제는 Web 내보내기를 지원하지 않습니다. | [.NET](https://docs.zlink.systems/dotnet/guide/stream-connector/12-engine-integration/), [C++](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/) |
| Cocos Creator | Web 대상에 npm install @zlink-systems/stream-connector@`<version>`을 사용합니다. | [TypeScript engine integration](https://docs.zlink.systems/node/guide/stream-connector/12-engine-integration/) |
| Axmol | ZLinkStreamConnector adapter를 복사하고 zlink_stream_connector_cpp에 링크합니다. | [C++ engine integration](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/) |
| 웹 브라우저 | 웹 빌드의 package root를 import합니다. 페이지 보안 정책에 맞춰 `ws://` 또는 wss://를 사용합니다. | [TypeScript connector](https://docs.zlink.systems/node/guide/stream-connector/) |
| C++ | C++ Framework 사전 빌드와 find_package(zlink_stream_connector_cpp CONFIG REQUIRED)를 사용합니다. | [C++ connector](https://docs.zlink.systems/cpp/guide/stream-connector/) |
| C#/.NET | dotnet add package Zlink.Stream.Connector --version `<version>`을 실행합니다. | [.NET connector](https://docs.zlink.systems/dotnet/guide/stream-connector/) |
| Java | Maven 또는 Gradle에서 systems.zlink:zlink-stream-connector:`<version>`을 사용합니다. | [Java connector](https://docs.zlink.systems/java/guide/stream-connector/) |
| Kotlin | Java 의존성에 systems.zlink:zlink-framework-kotlin:`<version>`을 추가합니다. | [Kotlin connector](https://docs.zlink.systems/kotlin/guide/stream-connector/) |
| Node | Node.js 22 이상에서 npm install @zlink-systems/stream-connector@`<version>`을 사용합니다. | [Node connector](https://docs.zlink.systems/node/guide/stream-connector/) |

### 연결 코드

별도 .NET 8 콘솔 프로젝트를 만들고 공개 STREAM connector를 추가합니다. 다음 예제는 실행 중인 노드의 주소를 사용합니다.

```csharp
using MyGame.Shared;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
var ct = deadline.Token;
async Task QueueAsync(string playerId)
{
    await using var client = ZlinkStreamConnectorFactory.Create(new ZlinkStreamConnectorOptions
    {
        Endpoint = new Uri(args[0]),
        DispatchMode = ZlinkStreamDispatchMode.Immediate,
        Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
    });
    var received = new TaskCompletionSource<MatchFound>(TaskCreationOptions.RunContinuationsAsynchronously);
    using var found = client.On<MatchFound>((message, _) =>
    {
        received.TrySetResult(message.Payload!);
        return ValueTask.CompletedTask;
    });
    using var rejected = client.On<ActionRejected>((message, _) =>
    {
        received.TrySetException(new InvalidOperationException(message.Payload!.ToString()));
        return ValueTask.CompletedTask;
    });
    using var error = client.OnErrorReceived((message, _) =>
    {
        received.TrySetException(new IOException(message.Message));
        return ValueTask.CompletedTask;
    });
    using var disconnected = client.OnDisconnected((_, _) =>
    {
        received.TrySetException(new IOException("Disconnected before MatchFound"));
        return ValueTask.CompletedTask;
    });
    await client.Connect.Async(ct);
    await client.Send(new QueueRequest(playerId, "duel")).Async(ct);
    Console.WriteLine(await received.Task.WaitAsync(ct));
}
await Task.WhenAll(QueueAsync("guide-player-a"), QueueAsync("guide-player-b"));
```

## 로컬 e2e

```bash
./run-e2e.sh
./run-e2e.sh --scenario hit,wall,input,reconnect,update
./run-e2e.sh --check-structure
```

```powershell
.\run-e2e.cmd
.\run-e2e.cmd -Scenario hit,wall,input,reconnect,update
.\run-e2e.cmd -CheckStructure
```

실행 중인 서버가 있으면 .logs/server.json을 확인하고 자동 연결합니다. 서버를 종료한 상태에서는 Docker로 격리 실행합니다. 노드 교체가 필요한 update는 연결 실행에서 제외합니다.

| 시나리오 | 검증 내용 |
| --- | --- |
| `hit` | 매치메이킹, 클라이언트의 RoomAssignment 거부, 적중 후 HP 75, 벽 또는 사거리 밖의 발사 거부, 부재한 대상과 최종 승자를 확인합니다. |
| `wall` | 발사 경로의 벽은 발사를 차단합니다. 대상 뒤의 벽이나 벽 아래를 지나가는 경로에서는 적중을 확인합니다. |
| `input` | 공유 시퀀스, 이동 경계와 예산, 발사 간격을 검증합니다. 입력 거부는 상태를 바꾸지 않으며 서버가 반환한 재시도 시간 이후에 입력을 다시 받을 수 있습니다. |
| `reconnect` | 새 Session으로 Actor, Room, 위치, HP, 시퀀스를 복원합니다. 경기가 끝난 상태에서는 경기 단계와 승자도 유지됩니다. |
| `update` | relocation과 안전 종료 뒤에도 기존 클라이언트 연결과 Room 상태를 유지합니다. 교체 노드가 새 Room을 수락합니다. |

격리 실행은 독립 Compose 프로젝트를 만들고 READY를 확인한 뒤 시나리오를 실행합니다. docker cp로 설정을 전달하고 docker start -a -i로 노드 표준 입출력을 연결합니다. 각 실행은 자신이 시작한 프로세스와 컨테이너를 정리합니다. 호스트 노드를 디버깅하려면 `--local` 또는 -Local을 사용합니다. Location server는 Docker에서 실행합니다. Debug 빌드가 있으면 `--no-build` 또는 -NoBuild로 빌드를 생략할 수 있습니다.

도메인 검사는 `./run-e2e.sh --check-domain` 또는 .\run-e2e.cmd -CheckDomain으로 실행합니다. 일반 e2e에서도 해당 검사를 실행합니다.

콘솔에 시나리오별 성공·실패와 합계를 표시합니다. .logs/run-<id>/에 노드의 `.out.log`, `.err.log`, .flow.log와 실패 상세 *-failure.log를 기록합니다. Framework dispatch 진단은 `Normal`입니다. 독립 배포를 사용하는 시나리오는 해당 실행 디렉터리 아래 시나리오 디렉터리에 노드 로그를 기록합니다. Docker 빌드와 정리 로그는 .logs/docker-<project>/에 있습니다.

## Framework 동작

- **DB 또는 파일 I/O** 일반 async 호출은 Spot 실행 권한을 유지합니다. Yield는 기다리는 동안 다른 handler의 실행을 허용합니다. [Guide](https://docs.zlink.systems/dotnet/guide/server/32-execution-model/#io-worker-wait)
- **생성 기한** 생성 기한 초과와 호출자의 취소는 별도의 결과입니다. [Guide](https://docs.zlink.systems/dotnet/guide/server/22-actor/#creation-deadline) [server/MyGame.Server/PlayerSession.cs:46](server/MyGame.Server/PlayerSession.cs)
- **생성 기한** 생성 기한 초과와 호출자의 취소는 별도의 결과입니다. [Guide](https://docs.zlink.systems/dotnet/guide/server/25-location/#creation-load)
- **송신 부하** 송신은 수용 공간을 기다리며 애플리케이션에는 최종 결과가 전달됩니다. [Guide](https://docs.zlink.systems/dotnet/guide/server/33-backpressure/#send-backpressure) [server/MyGame.Server/Infrastructure/ZLink/Handlers.cs:76](server/MyGame.Server/Infrastructure/ZLink/Handlers.cs)
- **중복 로그인** 기본 bind는 다른 Session을 받아들입니다. 거부 정책은 Actor callback에서 정합니다. [Guide](https://docs.zlink.systems/dotnet/guide/server/39-session-binding/#duplicate-session-bind)
- **ObjectGeneration** ObjectGeneration은 같은 ID의 논리 인스턴스를 식별합니다. 데이터 버전이나 쓰기 권한은 별도 계약을 따릅니다. [Guide](https://docs.zlink.systems/dotnet/guide/server/34-activation-lifetime/#object-generation) [server/MyGame.Server/PlayerSession.cs:64](server/MyGame.Server/PlayerSession.cs)
- **READY와 Serving** Framework가 공개 런타임의 Serving을 확인한 뒤 READY를 출력합니다. [Guide](https://docs.zlink.systems/dotnet/guide/server/12-operations/#wait-for-serving) [server/MyGame.Shared/NodeControl.cs:19](server/MyGame.Shared/NodeControl.cs) [server/MyGame.Shared/NodeControl.cs:46](server/MyGame.Shared/NodeControl.cs)

## 검증 대상 버전

공개 Framework 0.35.0 패키지로 검증합니다.

## 배포 순서

Location server, match A, match B, Session 순으로 시작합니다. match A가 공개 GetOrCreate로 고정 Matchmaking Spot을 생성하고 READY를 표시한 뒤 match B를 시작합니다. play node 두 개는 같은 stable type과 relocation adapter를 등록합니다.

etcd Location server(`docker compose up -d location`)를 띄우고, 같은 `MyGame.Server` 실행 파일에 구성 이름(`match`, `session`)과 환경 변수(`HOST_IP`, `NODE_ID`, `ETCD_ENDPOINT`, `MESH_PORT`, `STREAM_BIND`, `BOOTSTRAP_MATCHMAKING`)를 넘겨 실행한 뒤 READY를 확인합니다. 교체 대상 표준 입력에 drain을 보내고 RELOCATION_REQUESTED, RELOCATED, SAFE_TO_SHUTDOWN을 확인한 뒤 shutdown을 보내 종료를 기다립니다. 교체 노드는 같은 논리 노드 설정으로 시작합니다. 배포 전에 플레이어 인증과 접근 가능한 listener를 구성합니다. Framework가 배치, bind, membership, 라우팅과 relocation 완료를 관리합니다.

## 알려진 문제

drain 확인에 약 30초가 걸리므로 대기하는 동안 진행 중인 판의 턴 시간이 끝날 수 있습니다. 턴 시계가 있는 게임의 update 시나리오에서는 판을 끝낸 뒤 옮깁니다. 남은 시간이 이전되는지는 시계를 제어하는 도메인 검사에서 확인합니다.
