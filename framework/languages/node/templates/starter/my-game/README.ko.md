# MyGame Node.js starter

## 메시지 계약과 연결 종료

1. 공유 DTO에 null 허용과 JSON 표현을 선언합니다.
   - null을 허용하는 필드는 `T | null`로 선언합니다. 템플릿의 스키마 생성기는 해당 패킷에 `{ type: "nullable", value }`를 생성합니다. 필드 생략을 허용하려면 별도로 `?`를 붙입니다.
   - 64비트 정수는 JSON에서 10진 문자열로 표현합니다. 브라우저 클라이언트도 `"handNumber": "42"`처럼 문자열을 보냅니다. [메시지 모델](https://docs.zlink.systems/node/guide/server/20-channel-messaging/#12-message-value-rules)

시나리오 하나만 실행하려면 `./run-e2e.sh --scenario connect`를 사용합니다. 마지막 request의 응답을 받은 뒤 연결을 닫습니다. send 직후 연결을 닫으면 서버가 메시지를 처리하지 못할 수 있습니다.

`./run-server.sh`를 실행하면 한 프로세스에서 플레이어 접속, 방, Ping API와 메모리 위치 저장소가 함께 실행됩니다. 같은 프로그램에 구성 이름을 주면 역할별로 나눠 실행할 수 있습니다.

```mermaid
flowchart LR
    Client["STREAM 클라이언트"] -->|WebSocket| Server["single: 접속, 방, API, 메모리 저장소"]

```

이 템플릿은 참고용입니다. 새 게임을 개발할 때는 새 프로젝트를 만들고, 이 템플릿의 구조와 규칙을 참고해 그 게임에 맞는 노드, Spot, Actor, 메시지를 설계합니다. 이 템플릿의 이름을 바꾸거나 폴더 안에서 직접 수정해 새 게임으로 사용하지 않습니다.

[English README](README.md) · [개발 지침](AGENTS.md)

## 준비 및 빌드

Node.js 22 이상과 npm, Bash 또는 PowerShell 7이 필요합니다. Docker와 Compose v2는 컨테이너 빌드와 격리된 컨테이너 시험에서만 사용합니다. 로컬 빌드는 `npm ci` 후 `npm run build`를 실행합니다.

공개 Framework 0.34.0과 binding 1.26.0을 사용합니다. 아래 명령은 TypeScript를 컴파일하고 기본 typed JSON serializer에 사용하는 schema를 생성합니다. Docker는 `Dockerfile`에 명시된 Node.js와 Docker CLI 이미지 버전을 사용하며 재사용 가능한 build layer를 유지합니다.

```bash
./run-e2e.sh --build-only
```

```powershell
.\run-e2e.cmd -BuildOnly
```

## 로컬 서버와 e2e 실행

프로젝트 폴더에서 서버를 시작하고 다른 터미널에서 e2e를 실행합니다.

```bash
./run-server.sh
./run-e2e.sh
```

```powershell
.\run-server.cmd
.\run-e2e.cmd
```

`run-server`는 패키지를 설치하고 빌드한 뒤 기본 구성 `single`을 실행합니다. Ctrl+C로 종료합니다. 포트를 바꾸려면 실행 전에 `STREAM_BIND=ws://127.0.0.1:7010`을 지정합니다.

`run-e2e`는 `.logs/server.json`에 기록된 서버에 연결합니다. Docker 없이 별도 프로세스에서 연결과 배치 중단, 종료까지 확인하려면 `./run-e2e.sh --local` 또는 `.\run-e2e.cmd -Local`을 실행합니다. 기존 빌드를 재사용할 때는 `--no-build` 또는 `-NoBuild`를 추가합니다.

`.logs/run-<id>/`에는 노드 설정, `*.out.log`, `*.err.log`, `*.flow.log`와 실패 상세 파일을 저장합니다. 연결 e2e는 별도 폴더에 client 결과를 저장합니다. Docker 빌드와 정리 로그는 `.logs/docker-<project>/`에 저장합니다.

## 클라이언트 연결

`players`의 기본 주소는 `ws://0.0.0.0:7000`입니다. 같은 PC에서는 `ws://127.0.0.1:7000`으로 접속합니다. 포트를 0으로 지정하면 `READY`에서 OS가 배정한 포트를 확인할 수 있습니다.

공개 connector가 STREAM handshake를 완료한 뒤 연결을 닫습니다. 게임 패킷을 추가할 때는 typed DTO와 handler, e2e 시나리오를 함께 추가합니다.

브라우저에서도 ZLink STREAM connector로 handshake를 수행합니다.

### Connector 설치

루프백 listener는 같은 network namespace에서 접근합니다. 외부 클라이언트에는 접근할 수 있는 listener 주소와 컨테이너 포트를 설정합니다. 브라우저, Unity WebGL, Cocos Creator Web은 WebSocket을 사용할 수 있습니다. HTTPS 페이지에서 연결하려면 `wss://`를 사용하고, HTTP API에는 접근 가능한 origin과 CORS 정책을 설정합니다.

`<version>`에는 `package.json`에 지정된 Framework 및 STREAM connector 릴리스를 사용합니다.

| Client        | Connector 설치                                                                                                                                                                                           | 문서                                                                                                                                                                         |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Unity         | Native와 Editor는 NuGetForUnity로 `Zlink.Stream.Connector`를 복원합니다. WebGL은 `com.zlink.stream-connector.webgl` UPM Git 패키지를 사용합니다.                                                         | [Unity README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unity/README.md)                                                                  |
| Unreal        | `framework/languages/cpp/connector/engines/unreal`을 `Plugins/ZLinkStreamConnector`에 복사하고 `ThirdParty/ZLink`에 native connector를 패키징합니다.                                                     | [Unreal README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unreal/README.md)                                                                |
| Godot         | .NET은 NuGet 패키지 `Zlink.Stream.Connector`를 설치하고 `dotnet restore`를 실행합니다. GDExtension은 Framework prebuilt와 호환되는 `godot-cpp`로 빌드합니다. .NET 예제는 Web export를 지원하지 않습니다. | [.NET](https://docs.zlink.systems/dotnet/guide/stream-connector/12-engine-integration/), [C++](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/) |
| Cocos Creator | Web target은 `npm install @zlink-systems/stream-connector@<version>`으로 설치합니다.                                                                                                                     | [TypeScript 엔진 통합](https://docs.zlink.systems/node/guide/stream-connector/12-engine-integration/)                                                                        |
| Axmol         | `framework/languages/cpp/connector/engines/axmol`을 `third_party/zlink_axmol_connector`로 복사하고 `zlink::stream_connector`를 링크합니다.                                                               | [Axmol README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Axmol/README.md)                                                                  |
| 브라우저      | `npm install @zlink-systems/stream-connector@<version>`으로 설치하고 package root를 import합니다.                                                                                                        | [TypeScript connector](https://docs.zlink.systems/node/guide/stream-connector/)                                                                                              |
| C++           | Framework prebuilt를 설치하고 `find_package(zlink_stream_connector_cpp CONFIG REQUIRED)`로 `zlink::stream_connector`를 링크합니다.                                                                       | [C++ connector](https://docs.zlink.systems/cpp/guide/stream-connector/)                                                                                                      |
| .NET          | `dotnet add package Zlink.Stream.Connector --version <version>`                                                                                                                                          | [.NET connector](https://docs.zlink.systems/dotnet/guide/stream-connector/)                                                                                                  |
| Java          | Maven 또는 Gradle에 `systems.zlink:zlink-stream-connector:<version>`을 추가합니다.                                                                                                                       | [Java connector](https://docs.zlink.systems/java/guide/stream-connector/)                                                                                                    |
| Kotlin        | Coroutine wrapper인 `systems.zlink:zlink-framework-kotlin:<version>`을 추가합니다.                                                                                                                       | [Kotlin connector](https://docs.zlink.systems/kotlin/guide/stream-connector/)                                                                                                |
| Node.js       | Node.js 22 이상에서 `npm install @zlink-systems/stream-connector@<version>`으로 설치하고 package root를 사용합니다.                                                                                      | [Node.js connector](https://docs.zlink.systems/node/guide/stream-connector/)                                                                                                 |

### 연결 예제

별도 프로젝트 복사본의 `e2e/connect-once.mts`에 예제를 저장하고 `npm run build`를 실행합니다. 서버가 실행 중일 때 `node dist/e2e/connect-once.mjs <actual-session-endpoint>`를 실행합니다. 이 예제는 공개 connector의 연결과 해제를 검사합니다.

```typescript
import {
  zlinkStreamConnectorFactory,
  zlinkStreamJsonCodec,
  ZlinkStreamDispatchMode
} from '@zlink-systems/stream-connector';

const endpoint = process.argv[2];
if (!endpoint) throw new Error('Pass the Session endpoint from READY');
const client = zlinkStreamConnectorFactory.create({
  endpoint,
  codec: zlinkStreamJsonCodec,
  dispatchMode: ZlinkStreamDispatchMode.Immediate,
  reconnect: { enabled: false }
});
try {
  await client.connect();
  console.log('STREAM connected; no game packets are registered');
} finally {
  await client.close();
}
```

## Docker e2e

Docker로 실행하면 서버와 클라이언트가 네트워크를 공유합니다. 실행마다 고유한 Compose 프로젝트를 만들고 끝나면 해당 컨테이너를 정리합니다.

`connect`는 connector를 연결하고 해제합니다. 격리 실행은 drain marker와 정상 종료도 확인합니다.

```bash
./run-e2e.sh
./run-e2e.sh --scenario connect
```

```powershell
.\run-e2e.cmd
.\run-e2e.cmd -Scenario connect
.\run-e2e.cmd -CheckStructure
```

```bash
./run-e2e.sh --check-structure
```

## Framework 동작

- **Handler의 I/O 대기.** 일반 async terminal은 실행 turn을 유지합니다. `Yield`를 사용하면 같은 Spot의 다른 handler가 진행할 수 있습니다. [가이드](https://docs.zlink.systems/node/guide/server/32-execution-model/#io-worker-wait)
- **Actor 생성 기한.** `DeadlineExceeded`와 호출자 취소는 서로 다른 결과입니다. [가이드](https://docs.zlink.systems/node/guide/server/22-actor/#creation-deadline)
- **동시 로그인.** 고유 ID마다 Actor를 만들 때 Location Store 왕복이 필요하므로 예상 부하를 측정해 기한을 정합니다. [가이드](https://docs.zlink.systems/node/guide/server/25-location/#creation-load)
- **송신 용량 부족.** Send가 용량을 기다리고 애플리케이션은 최종 결과를 확인합니다. [가이드](https://docs.zlink.systems/node/guide/server/33-backpressure/#send-backpressure)
- **중복 로그인.** 두 번째 Session의 바인딩을 거부하려면 Actor의 duplicate-bind callback을 사용합니다. [가이드](https://docs.zlink.systems/node/guide/server/39-session-binding/#duplicate-session-bind)
- **ObjectGeneration.** 같은 ID에 속하는 서로 다른 논리 인스턴스를 구분합니다. [가이드](https://docs.zlink.systems/node/guide/server/34-activation-lifetime/#object-generation)
- **준비 상태.** Host가 Framework의 `Serving`을 관찰한 뒤 `READY`를 출력합니다. [가이드](https://docs.zlink.systems/node/guide/server/12-operations/#wait-for-serving)

## 여러 대로 실행하기

`npm ci`와 `npm run build`로 한 번 빌드합니다. `docker compose up -d location`으로 공유 저장소를 초기화한 뒤 세 터미널에서 같은 프로그램을 실행합니다. `HOST_IP`는 각 서버가 다른 서버에 알릴 주소입니다. 같은 PC에서는 아래처럼 루프백 주소를 씁니다. 세 프로세스에 같은 `ETCD_ENDPOINT`를 지정합니다. 기본값은 `http://127.0.0.1:2379`이고 네임스페이스는 `zlink`입니다.

```bash
HOST_IP=127.0.0.1 node dist/server/main.js api
HOST_IP=127.0.0.1 node dist/server/main.js room
HOST_IP=127.0.0.1 node dist/server/main.js session
```

| 구성            | 역할                           | 수신 주소                                  |
| --------------- | ------------------------------ | ------------------------------------------ |
| `single` (기본) | rooms, api, api-calls, players | 루프백 TCP 자동 포트 두 개와 `STREAM_BIND` |
| `session`       | room-calls, api-calls, players | TCP 7102와 `STREAM_BIND`                   |
| `room`          | rooms, api-calls               | TCP 7101                                   |
| `api`           | api                            | TCP 7201                                   |

[server/main.ts](server/main.ts)에서 구성을 선택하고 [server/parts.ts](server/parts.ts)에서 같은 역할을 등록합니다. 모르는 이름이면 시작 전에 오류를 냅니다. 구성을 바꾸려면 서버를 다시 시작합니다. 시작 로그에서 실제 주소를 확인할 수 있습니다.

```text
Started layout=single store=in-memory roles=rooms,api,api-calls,players listeners=game=tcp://127.0.0.1:34555,api=tcp://127.0.0.1:34863,players=ws://127.0.0.1:7000
```

클라이언트 연결을 닫은 뒤 stdin으로 `drain`을 보냅니다. `RELOCATION_REQUESTED`, `RELOCATED`, `SAFE_TO_SHUTDOWN`을 확인하고 `shutdown`을 보낸 뒤 정상 종료를 확인합니다.
