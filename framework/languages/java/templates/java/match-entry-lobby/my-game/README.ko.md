# MyGame Entry 매치메이킹

## 메시지 계약과 연결 종료

1. 공유 DTO에 null 허용과 JSON 표현을 선언합니다.
   - null을 허용하는 레코드 컴포넌트에는 `@Nullable`을 붙입니다. 필드 생략을 허용하려면 별도로 `@ZLinkJsonOptional`을 붙입니다.
   - 64비트 정수는 JSON에서 10진 문자열로 표현합니다. 브라우저 클라이언트도 `"handNumber": "42"`처럼 문자열을 보냅니다. [메시지 모델](https://docs.zlink.systems/java/guide/server/20-channel-messaging/#12-message-value-rules)

시나리오 하나만 실행하려면 `./run-e2e.sh --scenario hit`를 사용합니다. 마지막 request의 응답을 받은 뒤 연결을 닫습니다. send 직후 연결을 닫으면 서버가 메시지를 처리하지 못할 수 있습니다.

[English](README.md)

두 플레이어가 Entry Spot의 모드별 큐를 통해 동적 Room User Spot에 입장합니다. 매치메이킹은 큐와 방 생성을, Room은 위치·체력·사거리·벽 교차와 승자 결정을 소유합니다.

이 템플릿은 동작하는 참고 프로젝트입니다. 새 게임을 만들 때는 새 프로젝트를 만들고 이 템플릿의 구조와 규칙을 참고해 그 게임에 맞는 노드, Spot, Actor, 메시지를 설계합니다. 템플릿의 이름을 바꾸거나 이 자리에서 수정해 새 게임으로 전환하지 않습니다.

```mermaid
flowchart LR
  subgraph playNodes["Play nodes"]
    matchA["Play node A (match): Entry, Matchmaking, Room"]
    matchB["Play node B (match): Entry, Room"]
  end
  players[Players] -->|STREAM| session["Session node"]
  session -->|relay| matchA
  matchA -->|Location / lease| location[(Location server)]
  matchA -. host relocation .-> matchB
```

## 준비

JDK 25를 설치합니다. Bash 또는 Windows용 PowerShell 7에서 스크립트를 실행합니다. Docker Compose v2는 여러 대 구성에서 etcd를 띄울 때(`docker compose up -d location` 또는 `./run-e2e.sh --multi`)만 필요합니다. Gradle Wrapper가 Maven Central에서 의존성을 받습니다. Framework와 binding 버전은 `build.gradle.kts`를 따릅니다.

## 한 대로 실행 (Docker 없음)

인자 없이 스크립트나 실행 파일을 바로 실행합니다.

```sh
./run-server.sh
```

Windows:

```powershell
.\run-server.cmd
```

직접 실행:

```sh
./gradlew --no-daemon installDist
./server/app/build/install/app/bin/app
```

시작하면 고른 구성, 저장소 종류, 등록한 역할, 여는 주소를 로그 한 줄로 찍습니다.

```text
Started layout=single store=in-memory roles=match,players listeners=my-game-arena=tcp://127.0.0.1:...,players=ws://0.0.0.0:7000
```

모르는 구성 이름을 주면 시작하지 않고 오류를 냅니다.

```sh
./server/app/build/install/app/bin/app unknown
```

## 여러 대로 실행

etcd 위치 저장소를 띄운 뒤(예: `docker compose up -d location`) `HOST_IP`를 지정해 같은 실행 파일로 각 구성을 실행합니다.

```sh
HOST_IP=127.0.0.1 NODE_ID=matchA MESH_PORT=7101 ./server/app/build/install/app/bin/app match
HOST_IP=127.0.0.1 NODE_ID=matchB MESH_PORT=7103 BOOTSTRAP_MATCHMAKING=false ./server/app/build/install/app/bin/app match
HOST_IP=127.0.0.1 NODE_ID=session MESH_PORT=7102 ./server/app/build/install/app/bin/app session
```

`STREAM_BIND`(기본 `ws://0.0.0.0:7000`), `ETCD_ENDPOINT`(기본 `http://127.0.0.1:2379`), `NODE_ID`(기본 구성 이름), `MESH_PORT`, `ROOM_CAPACITY`, `BOOTSTRAP_MATCHMAKING`(기본 `true`)은 환경 변수로 바꿀 수 있습니다.

## 클라이언트 연결

Session의 `players` STREAM 리스너에 접속합니다. 기본 설정은 `ws://127.0.0.1:0`이며 포트 0은 운영체제가 가용 포트를 고르게 합니다. `READY`의 `streamEndpoint`가 실제 주소입니다. 브라우저, Unity WebGL, Cocos Creator 웹 클라이언트는 WebSocket 루트 경로(`/`)를 사용할 수 있습니다. HTTPS 페이지에서는 접근 가능한 `wss://` 주소를 사용합니다.

루프백 주소는 같은 호스트나 네트워크 네임스페이스에서 사용할 수 있습니다. 배포 시 접근 가능한 인터페이스에 바인딩하고 클라이언트에 포트를 노출합니다. RouteMesh와 Location 서버에는 서버 내부 주소를 사용합니다.

### 첫 패킷

`QueueRequest`의 인자 하나를 받는 생성자는 기본 모드를 사용합니다. 아래 예제는 같은 기본 모드에 등록할 두 번째 클라이언트가 필요합니다.

입장은 `send(...).submit()`과 미리 등록한 푸시 핸들러로 처리합니다. 입장과 바인딩 뒤에만 `request(new SessionInfoRequest()).submit(SessionInfo.class)`로 Session 식별 정보를 조회할 수 있습니다.

첫 패킷은 `QueueRequest(PlayerId, Mode)`입니다. `MatchFound` 핸들러를 먼저 등록합니다. 템플릿에서 클라이언트가 주장하는 식별자를 사용하므로 배포 전에 인증을 적용합니다.

| 클라이언트 | 커넥터 설치 |
| --- | --- |
| Unity | Native/Editor는 NuGetForUnity에서 `Zlink.Stream.Connector`를 복원합니다. WebGL은 `com.zlink.stream-connector.webgl` UPM Git 패키지를 사용합니다. |
| Unreal | `ZLinkStreamConnector` 플러그인과 대응하는 네이티브 라이브러리를 패키징합니다. |
| Godot | .NET은 NuGet `Zlink.Stream.Connector`를 사용합니다. GDExtension은 C++ 어댑터를 호환되는 `godot-cpp`로 빌드합니다. |
| Cocos Creator | 웹에서 `npm install @zlink-systems/stream-connector@<version>`을 실행합니다. |
| Axmol | `zlink_axmol_connector` 어댑터를 가져오고 `zlink::stream_connector`에 연결합니다. |
| C++ | Framework prebuilt의 `zlink_stream_connector_cpp` 패키지를 사용합니다. |
| C#/.NET | `dotnet add package Zlink.Stream.Connector --version <version>` |
| Java | `systems.zlink:zlink-stream-connector:<version>` |
| Kotlin | Java 커넥터와 코루틴 래퍼 `systems.zlink:zlink-framework-kotlin:<version>`을 사용합니다. |
| Node.js 및 브라우저 | `npm install @zlink-systems/stream-connector@<version>` 후 패키지 루트를 사용합니다. Node.js 22 이상을 사용합니다. |

### Java 접속 예제

```java
import MyGame.*;
import systems.zlink.stream.connector.*;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.*;

public final class ConnectOnce {
    public static void main(String[] args) throws Exception {
        var uri = URI.create(args[0]);
        var d = ZLinkStreamConnectorOptions.createDefault(uri);
        var connector = ZLinkStreamConnectorFactory.create(
                new ZLinkStreamConnectorOptions(uri, ZLinkStreamDispatchMode.IMMEDIATE,
                        d.requestTimeout(), d.maxReconnectAttempts(), d.connectTimeout(), d.heartbeatEnabled(), d.heartbeatInterval(),
                        d.heartbeatTimeout(), false, d.reconnectInitialDelay(),
                        d.reconnectMaxDelay(), d.reconnectBackoffFactor()));
        var received = new CompletableFuture<MatchFound>();
        try (var push = connector.on(MatchFound.class, message -> {
                    received.complete(message.payload());
                    return CompletableFuture.completedFuture(null);
                });
                var error = connector.onErrorReceived(event -> {
                    received.completeExceptionally(new IllegalStateException(event.toString()));
                    return CompletableFuture.completedFuture(null);
                });
                var disconnected = connector.onDisconnected(event -> {
                    received.completeExceptionally(new IllegalStateException(event.toString()));
                    return CompletableFuture.completedFuture(null);
                })) {
            try {
                connector.connect().submit().toCompletableFuture().join();
                connector.send(new QueueRequest("guide-player")).submit().toCompletableFuture().join();
                System.out.println(received.get(5, TimeUnit.SECONDS));
            } finally {
                connector.close().submit().toCompletableFuture().join();
            }
        }
    }
}
```

## E2E 시나리오

```sh
./run-e2e.sh
./run-e2e.sh --scenario hit,wall,input,reconnect,update
./run-e2e.sh --check-structure
```

```powershell
.\run-e2e.cmd
.\run-e2e.cmd -Scenario hit,wall,input,reconnect,update
.\run-e2e.cmd -CheckStructure
```

| 시나리오 | 검사 |
| --- | --- |
| `hit` | 피격에 따른 체력 감소, 사거리와 벽 판정, 승자 결정을 확인합니다. |
| `wall` | 벽이 이동과 사격에 미치는 영향을 확인합니다. |
| `input` | 입력 순서·경계·쿨다운 검증과 거부 시 상태 유지를 확인합니다. |
| `reconnect` | 재접속 후 새 Session에서 Actor 식별자와 게임 상태를 확인합니다. |
| `update` | 노드 drain과 상태 재배치, 기존 Session 유지, 교체 노드의 새 요청 처리를 확인합니다. |

기본 `./run-e2e.sh`는 Docker 없이 한 대 구성(`hit`, `wall`, `input`, `reconnect`)을 검증합니다. `--multi`(Windows는 `-Multi`)를 주면 etcd(`zlink-location`)와 여러 노드로 `update` 재배치까지 모두 검증합니다. 구조만 검사할 때는 `--check-structure`, 도메인 테스트만 돌릴 때는 `--check-domain`, 기존 배포본을 재사용할 때는 `--no-build` 또는 `-NoBuild`를 사용합니다.

## 대전 규칙

`RoomState`가 이동, 사격, 행동 순번, 쿨다운과 승자를 결정합니다. 두 플레이어는 (40, 10)과 (60, 10)에서 시작합니다. 이동 입력의 최대 변위는 2이며 맵 경계와 벽을 검사합니다. 내부 패킷은 Session에서 거부합니다. 재접속에서는 같은 Actor로 이어지고, 기존 Room의 위치와 체력, 순번, 게임 단계와 승자 정보가 유지됩니다.

## Framework 동작

- 일반 비동기 작업을 기다리는 동안 해당 handler turn은 유지됩니다. 같은 Spot의 다른 핸들러가 진행되어야 하는 I/O에는 Framework의 `Yield`를 사용합니다. [실행 모델](https://docs.zlink.systems/java/guide/server/32-execution-model/#io-worker-wait)
- Actor 생성의 `DeadlineExceeded`와 호출자 취소는 서로 다른 결과입니다. 서로 다른 ID가 한꺼번에 생성되면 ID마다 Location Store 왕복이 필요합니다. [Actor 생성](https://docs.zlink.systems/java/guide/server/22-actor/#creation-deadline)
- 전송 용량이 찼을 때 send는 용량을 기다리고 최종 결과를 반환합니다. [Backpressure](https://docs.zlink.systems/java/guide/server/33-backpressure/#send-backpressure)
- 중복 로그인에서 기본 바인딩 동작을 바꾸려면 Actor의 중복 바인딩 콜백을 사용합니다. `ObjectGeneration`은 동일 ID의 활성화 세대를 구분합니다. [Session 바인딩](https://docs.zlink.systems/java/guide/server/39-session-binding/#duplicate-session-bind)
- 호스트는 Framework가 `Serving` 상태에 도달하면 `READY`와 실제 리스너 주소를 출력합니다. [운영 가이드](https://docs.zlink.systems/java/guide/server/12-operations/#wait-for-serving)

## 릴리스와 진단

Framework 0.34.2와 binding 1.26.0을 사용합니다. 실패하면 첫 노드 stderr와 message-flow 기록을 보존합니다.

Message Follow는 30초입니다. `SAFE_TO_SHUTDOWN` 관찰 예산은 Message Follow와 기존 호스트 재배치 예산을 합한 값입니다. 패킷과 재배치 작업 자체의 기한은 그대로입니다.

## 배포 순서

Location 서버, 매치메이킹을 생성하는 matchA, matchB, Session 순서로 시작합니다. matchA가 `READY`를 출력한 뒤 다음 play 노드를 시작합니다. 격리 E2E는 play 노드당 방 하나를 둡니다. etcd Location 서버(`docker compose up -d location`)를 띄우고, 같은 `server/app/build/install/app/bin/app`(Windows는 `.bat`) 실행기에 구성 이름(`match`, `session`)과 환경 변수(`HOST_IP`, `NODE_ID`, `ETCD_ENDPOINT`, `MESH_PORT`, `STREAM_BIND`, `BOOTSTRAP_MATCHMAKING`)를 넘겨 실행합니다.

계획된 교체 시 노드 표준 입력에 `drain`을 보내고 `RELOCATION_REQUESTED`, `RELOCATED`, `SAFE_TO_SHUTDOWN`을 확인합니다. `shutdown` 뒤 `STOPPED`와 정상 종료를 확인한 다음 교체 노드를 시작합니다.

등록과 구조 검사 변경 지침은 [개발 가이드](AGENTS.md)를 참고합니다.

## 알려진 문제

drain 확인에 약 30초가 걸리므로 대기하는 동안 진행 중인 판의 턴 시간이 끝날 수 있습니다. 턴 시계가 있는 게임의 update 시나리오에서는 판을 끝낸 뒤 옮깁니다. 남은 시간이 이전되는지는 시계를 제어하는 도메인 검사에서 확인합니다.
