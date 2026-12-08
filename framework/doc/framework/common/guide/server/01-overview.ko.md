# 1. 개요

!!! info "이 장을 읽고 나면"

    ZLink Framework가 해결하는 문제와 주요 메시징 표면을 구분할 수 있다.
    이 장의 코드는 [언어별 예제 저장소](https://github.com/zlink-systems/zlink-<언어>-examples)에서 가져왔다.

=== "C#/.NET"

    > 이 문서는 `.NET` 가이드의 진입점이다. 가이드는 `ASP.NET Core` 개발자가
    > ZLink Framework의 기능을 **읽고 바로 따라 사용할 수 있도록** 개념과 사용법을
    > 직접 설명한다. 개념만 먼저 확인하려면 [핵심 개념](03-concepts.ko.md)으로 간다.

=== "C++"

    > 이 문서는 C++ 가이드의 진입점이다. 가이드는 C++ 개발자가
    > ZLink Framework의 기능을 **읽고 바로 따라 사용할 수 있도록** 개념과 사용법을
    > 직접 설명한다. 개념만 먼저 확인하려면 [핵심 개념](03-concepts.ko.md)으로 간다.

=== "Java"

    > 이 문서는 Java 가이드의 진입점이다. 가이드는 Java 개발자가
    > ZLink Framework의 기능을 **읽고 바로 따라 사용할 수 있도록** 개념과 사용법을
    > 직접 설명한다. 개념만 먼저 확인하려면 [핵심 개념](03-concepts.ko.md)으로 간다.

=== "Kotlin"

    > 이 문서는 Kotlin 가이드의 진입점이다. 가이드는 Kotlin 개발자가
    > ZLink Framework의 기능을 **읽고 바로 따라 사용할 수 있도록** 개념과 사용법을
    > 직접 설명한다. 개념만 먼저 확인하려면 [핵심 개념](03-concepts.ko.md)으로 간다.

=== "Node/TypeScript"

    > 이 문서는 Node.js 가이드의 진입점이다. 가이드는 TypeScript 개발자가
    > ZLink Framework의 기능을 **읽고 바로 따라 사용할 수 있도록** 개념과 사용법을
    > 직접 설명한다. 개념만 먼저 확인하려면 [핵심 개념](03-concepts.ko.md)으로 간다.

## 1. 한 줄 정의

=== "C#/.NET"

    `ZLink Framework`는 **기존 메이저 프레임워크와 통합되는 실시간 메시징
    프레임워크**다. Spring 위에 Spring MVC가 웹 계층으로 올라가듯, `ASP.NET Core` 위에
    ZLink Framework가 **실시간 메시징 계층**으로 올라간다. 별도 런타임이나 전용 서버로
    갈아타는 것이 아니라, 쓰던 DI·hosted service·설정·로깅 모델 안에 그대로 들어온다.

=== "C++"

    `ZLink Framework`는 **실시간 메시징 프레임워크**다. 다른 언어에서는 `ASP.NET Core`나
    Spring Boot 위에 계층으로 올라가지만, **C++에는 그런 표준 애플리케이션 프레임워크가
    없다.** 그래서 C++ framework는 DI·설정·HTTP hosting을 함께 제공하고 프로세스 자체를
    구성한다. 쓰던 모델 안에 들어가는 대신 그 모델을 같이 준다.

=== "Java"

    `ZLink Framework`는 **기존 메이저 프레임워크와 통합되는 실시간 메시징
    프레임워크**다. Spring 위에 Spring MVC가 웹 계층으로 올라가듯, `Spring Boot` 위에
    ZLink Framework가 **실시간 메시징 계층**으로 올라간다. 별도 런타임이나 전용 서버로
    갈아타는 것이 아니라, 쓰던 DI·hosted service·설정·로깅 모델 안에 그대로 들어온다.

=== "Kotlin"

    `ZLink Framework`는 **기존 메이저 프레임워크와 통합되는 실시간 메시징
    프레임워크**다. Spring 위에 Spring MVC가 웹 계층으로 올라가듯, `Spring Boot` 위에
    ZLink Framework가 **실시간 메시징 계층**으로 올라간다. 별도 런타임이나 전용 서버로
    갈아타는 것이 아니라, 쓰던 DI·hosted service·설정·로깅 모델 안에 그대로 들어온다.

=== "Node/TypeScript"

    `ZLink Framework`는 **기존 메이저 프레임워크와 통합되는 실시간 메시징
    프레임워크**다. Spring 위에 Spring MVC가 웹 계층으로 올라가듯, `NestJS` 위에
    ZLink Framework가 **실시간 메시징 계층**으로 올라간다. 별도 런타임이나 전용 서버로
    갈아타는 것이 아니라, 쓰던 DI·hosted service·설정·로깅 모델 안에 그대로 들어온다.

이 계층은 서버 간 호출, pub/sub, 그리고 실시간 상태 단위를 제공한다. 서버 간
호출과 pub/sub는 별도 **gateway나 전용 로드밸런서 없이** 논리 `channel name`만으로
대상을 찾는다. 실시간 상태 단위는 `SPOT`(room · stage · zone), actor(연결·사용자
하나를 대표하는 상태 객체), `STREAM`(외부 client 연결)이다(용어가 낯설면
[03-concepts](03-concepts.ko.md)의 개념 설명을 먼저 본다). 개발자는 HTTP/gRPC를
쓰던 감각으로 **handler, client, filter**를 작성하고, 연결·위치 조회·라우팅·재연결·
correlation은 framework가 처리한다.

> **ZLink는 여러 언어에서 같은 계약으로 쓰는 framework다.** 같은 계층이 Spring
> (Java/Kotlin)과 NestJS(Node) 위에도 똑같이 올라가고, 호출 계약이 언어 중립 wire
> protocol(ZMP) + codec + 논리 channel/packet이라 서로 다른 언어로 구현된 서비스가
> 같은 channel 위에서 상호 호출한다(예: room 서버 C++, API 서버 .NET·Java). 이
> 가이드는 `.NET` 기준이며 `.NET` 구현을 reference implementation(기준 구현)으로
> 삼는다.

## 2. 사용이 필요한 상황

### 2.1 실시간 게임 서버 구축

**무엇이 어려운가.** 게임 서버에는 웹의 `ASP.NET Core`/Spring 같은 표준화된
프레임워크가 없다. 우연이 아니라 이유가 있다.

- **장르마다 요구하는 네트워크 토폴로지가 다르다.** 웹은 어떤 서비스든 "client
  요청 → 서버 응답" 한 모양이라 프레임워크가 표준화될 수 있었다. 게임은 다르다 —
  보드게임은 방 단위 매칭과 턴 진행, MORPG는 room/stage 서버와 매칭·로비의 분리,
  MMORPG는 zone/field 서버 mesh와 대규모 브로드캐스트, FPS는 소규모 세션의 저지연
  tick 루프를 요구한다. **장르가 토폴로지를 결정하니 하나의 정해진 형태가 없고**, 팀마다
  소켓 위에서 자기 토폴로지를 다시 짠다.
- **상태가 메모리에 유지된다.** 웹은 상태를 DB에 두고 stateless로 scale-out하면
  되지만, 게임은 빠른 처리를 위해 room·참가자 상태를 **in-memory**에 두고 멀티
  스레드로 로직을 실행한다. 그 순간 lock, 경합, 데드락, "어느 스레드가 이 room을
  만지는가"라는 동기화 문제를 업무 로직이 함께 처리하게 된다.
- **연결 자체가 관리 대상이다.** 유저는 장기 연결을 유지한다. 소켓 framing과
  세션 수명을 직접 다루고, 재접속하면 어느 서버의 어느 room에 있었는지 이어 줘야
  하고, 배포·축소 때 접속 유저와 진행 중인 게임 상태를 유지해야 한다.

그래서 지금까지는 이걸 전부 직접 만들거나, 게임 서버 엔진이라는
**별도 런타임으로 옮겨가** 로직 작성 방식·설정·배포·운영을 엔진 방식으로 다시
배우는 수밖에 없었다.

**실제로는 어떻게 만들어 왔나.** 업계에서 통용되는 이름이 붙은 패턴으로 묶인다.
어느 패턴이든 login/auth, gateway, DB cache 같은 상자가 반복해서
등장하지만 — 그걸 받쳐 주는 공통 프레임워크는 없어서, 팀은 자기 장르의 방식을
골라 그 구조를 소켓부터 다시 만든다.

<iframe class="zlink-diagram" src="/common/diagrams/01-arch-existing.html" title="게임 백엔드 4가지 유형 — 기존 방식" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-arch-existing.html" target="_blank">↗ 크게 보기</a></p>

- **① zone 분할.** 월드를 지리적 구역으로 나눠 구역마다 서버(노드)가
  담당하고, 캐릭터가 경계를 넘으면 시뮬레이션을 인접 구역 서버로 넘긴다. 대규모
  오픈월드를 감당하기 위한 MMORPG의 대표적인 확장 방식이다. sharding(월드 전체를
  복제해 플레이어를 나눔), instancing(같은 구역의 독립된 사본을 여러 개 생성)도
  많은 동시 접속자를 처리하기 위해 함께 사용하는 대표적인 월드 분산 방식이다.
- **② lobby + room.** 유저를 lobby/매칭에서 받아 room에 배정하고, 그 room이 판이
  끝날 때까지 참가자 상태를 소유한다. room은 보통 한 프로세스 안에 여러 개가
  함께 도는 논리 단위다. 캐주얼·모바일 MO·보드게임에서 흔하다.
- **③ session 기반 dedicated fleet.** 매칭 ticket이 모이면 fleet에서 판 전용
  서버 프로세스를 하나 할당하고, client는 그 서버에 직접 접속한다. 판이 끝나면
  프로세스가 반납된다. ②와 달리 **판 하나 = 프로세스 하나**가 기본 단위다.
  경쟁 FPS·배틀로얄 같은 세션 기반 게임의 표준 구성이다.
- **④ stateful actor.** 플레이어·길드 같은 엔티티 상태를 서버 메모리 위 actor로
  유지하고, DB는 주기적 저장소 역할만 한다. 읽기 편중 부하가 줄고 별도 캐싱
  계층이 필요 없어져, 메타·소셜 백엔드에서 흔히 쓰인다. 대표 프레임워크는
  Orleans·Akka다. **개념 차이 하나** — Akka의 actor는 사용자 하나가 아니라 어디에나
  쓰는 범용 동시성 단위이고, ZLink는 이걸 Spot(실행 격리 단위)과 Actor(도메인
  엔티티)로 나눴다. Orleans의 virtual actor·grain에 더 가까운 건 ZLink Actor가
  아니라 이 방식이 쓰는 **Instance Spot**이다.

**ZLink가 제공하는 것.** 어려움 하나하나에 기능이 대응한다.

| 어려움 | ZLink 기능 | 자세히 |
| --- | --- | --- |
| 장르별 토폴로지를 소켓부터 직접 만듦 | **channel 조합으로 토폴로지 선언** — 1:N 요청/응답, fan-out, 노드 지목 route mesh, room 단위 spot mesh를 등록 몇 줄로 조합, 연결은 location store가 자동 유지 | [§3 아키텍처](#33-계층-구조와-등록-지점) · [05](20-channel-messaging.ko.md)·[06](21-spot.ko.md)·[10](25-location.ko.md) |
| in-memory 상태의 lock·경합 | **SPOT 직렬 실행** — 한 room의 모든 message가 Spot queue에 들어가 순서대로 실행된다. lock이 업무 로직에서 사라진다 | 아래 코드 · [06](21-spot.ko.md) |
| 소켓 framing·세션 수명 직접 구현 | **STREAM** — 연결 수명·framing·packet codec을 framework가 소유(TCP/TLS/WS/WSS) | [09](23-stream.ko.md) |
| 재접속 유저 위치 추적 | **actor binding** — 재접속한 새 연결이 같은 actor로 이어진다 | [08](24-actor-session.ko.md) |
| 배포 때 유저 튕김 | **graceful drain** — 신규 차단, actor handoff, 진행 중 마무리 후 종료. 앱 코드 0줄 | [12](12-operations.ko.md) |

그리고 위의 **네 방식이 전부 같은 선언 모델 위의 조합**이 된다. 방식마다 소켓부터
다시 만들 필요가 없다.

session node는 클라이언트 세션을 관리하는 node입니다. play node는 Spot이 있는 node입니다.
Spot은 zone, dungeon instance, table, match 등을 맡습니다. api node는 일반 HTTP 서버처럼
요청을 받아 처리하는 node입니다. 매치메이킹 요청과 Actor 정보 DB 저장·조회가 이에 해당합니다.
play node가 ZLink [ClientServer Channel](../../../common/spec/server/02-channel-transport/03-client-server-channel.ko.md)로 api node를 호출할 때 play node는 Client, api node는 Server 역할을 맡습니다.

실시간 게임 서버의 배치 예시는 `client → L4 → session node ×N → play node ×N → api node ×N`입니다.

- **① zone 분할.** play node에서 zone Spot을 실행합니다. Actor가 zone 경계를 넘으면
  RouteMesh를 통해 현재 위치를 옮깁니다. [ZoneWorld](56-zoneworld.ko.md)가 이 흐름을 보여 줍니다.
- **② lobby + room.** play node의 Entry Spot이 입장을 처리합니다. `GetOrCreate`로 방을
  얻거나 만들고, api node는 매치메이킹 요청을 받습니다. [Bingo](50-bingo.ko.md)를 참고합니다.
- **③ matchmaker + dedicated.** api node가 매치메이킹 요청을 처리하고, session node가
  게임 메시지를 준비된 room Spot에 전달합니다. [TicTacToe](51-tictactoe.ko.md)에서는
  하나의 프로세스가 session node와 play node 역할을 함께 맡습니다.
- **④ Actor 서비스.** api node가 엔티티 ID로 요청하면 play node의 Instance Spot이
  활성화되어 해당 상태를 직렬로 처리합니다. [길드 서비스 예시](#22-하나의-엔티티에-대한-동시-접근)에서 이어집니다.

앞의 네 유형은 다음과 같이 session node, play node, api node로 구성할 수 있습니다.

<iframe class="zlink-diagram" src="/common/diagrams/01-arch-zlink.html" title="게임 백엔드 4가지 유형 — ZLink 방식" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-arch-zlink.html" target="_blank">↗ 크게 보기</a></p>

초록 박스는 Spot을 실행하는 play node를 표시합니다. 기존에는 방식마다 인프라(전용 fleet orchestrator, sticky routing,
actor 클러스터)가 따로 필요했지만, ZLink에서는 네 방식 전부 같은
RouteMesh·Spot·Instance Spot 조합으로 구현한다. 방식이 바뀌어도 새로 배워야 할
런타임이 없다.

> 트위치 FPS의 **초저지연 snapshot netcode**는 유실을 허용하는 비신뢰 전송을 쓴다.
> STREAM은 TCP, TLS, WebSocket 기반 transport를 제공한다. 다만 그런 게임에서도 매칭·로비·메타·
> 소셜은 지금 이 네 방식으로 충분히 처리된다.

**게임 서버 엔진·서비스와는 어떻게 다른가.** 직접 만들지 않는 길로는 엔진과
관리형 서비스가 있다. 이들이 제공하는 것을 영역별로 놓고 보면 ZLink의 자리가
분명해진다.

| 제공 영역 | 대표 제품 | 제공 형태 |
| --- | --- | --- |
| 연결·전송 최적화 — 소켓/세션 관리, 암호화·압축, TCP/UDP 병행, 네트워크 I/O와 로직 스레드 분리 | [ProudNet](https://docs.proudnet.com/proudnet.eng) | 전용 서버 모듈 + client SDK |
| room·lobby·매칭 — room 생성/조회, lobby, 매치 초대 | [Photon](https://www.photonengine.com/)·[SmartFoxServer](https://docs2x.smartfoxserver.com/Overview/zones-room-architecture) | 자체 런타임 위의 room 모델 |
| 호스팅·fleet — dedicated 서버 할당, autoscaling, 매치메이킹 규칙 엔진(FlexMatch) | [AWS GameLift](https://aws.amazon.com/gamelift/servers/)·Agones | 클라우드 관리형 서비스 |
| 소셜·메타 기능 — 친구, 리더보드, 그룹, 채팅 | [Nakama](https://heroiclabs.com/nakama-gamelift/) | 백엔드 서버 제품 |

ZLink는 이 중 **연결·세션(STREAM), room·상태 단위(SPOT), 서버 간 메시징(channel),
참가자 상태(actor), 무중단 종료(host relocation)** 를 제공한다 — 단, 전용 런타임이나 관리형
서비스가 아니라 **쓰던 메이저 프레임워크 위의 라이브러리 계층**으로.

- **호스팅·fleet은 ZLink의 몫이 아니다.** K8s든 GameLift든 그 위에서 ZLink 서버가
  돌면 된다 — 호스팅 서비스와 경쟁하지 않고 조합된다.
- **매치메이킹 규칙과 소셜 기능은 제품 기능이 아니라 앱 로직이다.** channel
  handler와 spot으로 직접 작성한다. 미리 만들어진 기능은 적지만, 로직의 소유권과
  자유도가 앱에 남는다.

ZLink는 언어마다 처음부터 다시 만드는 대신, 어려운 런타임을 담은 **native Core(C API)**
하나를 두고 그 위를 언어별 계층으로 감싼다. 언어별 **`bindings`** 가 그 C API를 각 언어의
소켓 API로 잇고, 그 위에 언어별 **ZLink Framework** 가 RouteMesh · SPOT · actor · STREAM
같은 표면을 제공한다. 이렇게 얇은 3계층으로 나눈 이유는 **다중 언어 지원**이다 — Core를
한 번만 구현하고 언어 표면만 갈아 끼우면 C++ · .NET · JVM · Node가 같은 코어를 공유한다.
`bindings`와 Core는 프레임워크 내부 구현이라 public API에 노출되지 않고, 나중에 교체돼도
application 코드는 바뀌지 않는다 — 이 backend 경계는
[internals/backend-dependency-policy](../../../node/internals/backend-dependency-policy.ko.md)가
별도로 설명한다.

<iframe class="zlink-diagram" src="/common/diagrams/overview-stack.html" title="ZLink 계층 관계 — 다중 언어를 위한 얇은 3계층" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/overview-stack.html" target="_blank">↗ 크게 보기</a></p>

**코드로 보면.** 아래는 tutorial이 실제로 등록하고 실행하는 room spot 코드 그대로다 —
mesh 이름과 room 타입 이름은 이 장의 "빙고 room"이 아니라 tutorial의 `"game"`·`"game-room"`이다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:object-server"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:spot-register"
    ```

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Spots/GameRoomHandlers.cs:spot-handlers"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:mesh-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:object-server"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:spot-register"
    ```

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/spots/game_room.hpp:spot-handlers"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:mesh-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:object-server"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:spot-register"
    ```

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/spots/GameRoom.java:spot-handlers"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:object-server"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:spot-register"
    ```

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/spots/GameRoom.kt:spot-handlers"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/main.ts:mesh-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:object-server"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:spot-register"
    ```

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Spots/game-room.ts:spot-handlers"
    ```

여러 플레이어가 동시에 채팅을 보내고 상태를 조회하는 room인데 `lock`도,
`Interlocked`도, Redis 분산 락도 없다. framework가 한 room의 모든 메시지(요청,
구독 이벤트, timer tick, actor packet)가 **Spot queue에 들어가 순서대로**
실행되기 때문이다 — timer와 actor packet도 같은 Spot queue에 들어가지만, 이 tutorial 코드는
채팅 메시지와 상태 조회만 다룬다. 여기서 직렬은 codec 직렬화가 아니라 **실행
순서의 직렬화**다([06 §3](21-spot.ko.md)).

실행되는 근거 샘플: [TicTacToe](../../../common/sample/tictactoe/README.ko.md) ·
[Bingo](../../../common/sample/bingo/README.ko.md) · [GameQuest](../../../common/sample/event/gamequest.ko.md)

### 2.2 하나의 엔티티에 대한 동시 접근

Instance Spot의 직렬 처리는 같은 Location Store의 위치 정보를 공유하는 node들에 적용된다.
Owner 장애 뒤 자동 재생성을 보장하지 않으며, DB의 다른 쓰기 경로와 금전 상태는 저장소에서도
보호한다. [단일 활성 범위와 영속 상태 보호](34-activation-lifetime.ko.md#11-instance-spot의-단일-활성-범위)가
장애 시 결과와 공개 세대 값의 한계를 설명한다.

**왜 어려운가.** 길드처럼 **서로 다른 여러 유저가 같은 엔티티를 동시에 수정**해야
하는 경우가 있다. 두 유저가 동시에 가입을 신청해 정원을 넘기거나, 두 기부가 동시에
반영돼 하나가 유실되는 것처럼, stateless API 서버 여러 대가 같은 row를 동시에
만지면 race condition이 생긴다.

- **동시 수정이 충돌한다.** 여러 API 인스턴스가 같은 길드 row를 동시에
  읽고-고치고-쓰면 lost update가 생긴다.
- **직렬화 장치를 직접 구성해야 한다.** Redis 분산 락이나 DB row lock으로 길드
  단위 critical section을 만들어야 한다.
- **락 자체가 새 실패 모드다.** 락 획득 실패·타임아웃·데드락·락 만료 후 stale
  write 처리가 앱의 책임으로 남는다.

**ZLink가 제공하는 것.** 락을 직접 구성하는 대신 그 엔티티를 직렬 실행 단위로 만든다.

| 직접 구성하던 것 | ZLink 기능 | 자세히 |
| --- | --- | --- |
| 길드 id별 Redis 분산 락 | **Instance Spot** — 길드 id로 cold activation되는 spot 하나가 그 길드의 모든 요청을 직렬 처리 | [06](21-spot.ko.md) |
| 락 획득·해제·타임아웃 처리 | **직렬 실행** — 락 개념 자체가 없어지고, 항상 spot 큐 순서대로 처리된다 | [06 §3](21-spot.ko.md) |
| 길드 spot을 찾는 서버 간 호출·LB | **channel name + location store** | [05](20-channel-messaging.ko.md)·[10](25-location.ko.md) |
| 새 길드의 사전 프로비저닝 | 첫 요청이 오면 그 자리에서 cold activation — 별도 준비 불필요 | |

**기존 방식** — 락 획득·해제가 매 요청마다 왕복한다.

<iframe class="zlink-diagram" src="/common/diagrams/01-guild-existing.html" title="길드 상태 변경 — 기존 방식" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-guild-existing.html" target="_blank">↗ 크게 보기</a></p>

**ZLink 방식** — 락이 사라지고, 길드 id가 곧 그 요청이 도착할 spot 주소가 된다.

<iframe class="zlink-diagram" src="/common/diagrams/01-guild-zlink.html" title="길드 상태 변경 — ZLink 방식" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-guild-zlink.html" target="_blank">↗ 크게 보기</a></p>

같은 길드로 온 요청은 항상 같은 GuildSpot의 큐를 통과하므로, 두 번째 요청은 첫
번째가 끝난 뒤에야 처리된다 — 락을 잡고 있는 시간만큼 다른 요청이 막히는 게 아니라,
애초에 동시에 두 요청이 같은 상태를 만질 수 없다.

**코드로 보면.** 락 획득·해제가 있던 자리에 Instance Spot 호출 하나가 남는다. 아래는
tutorial의 대기열 호출이다 — 길드 id 자리에 큐 id가 있을 뿐, 호출 모양은 같다. 사전 락도,
사전 생성도 없다([06](21-spot.ko.md)).

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:instance-spot-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:instance-spot-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:instance-spot-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/MatchQueueEndpoints.kt:instance-spot-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Client/main.ts:instance-spot-call"
    ```

길드 자체는 아직 실행 가능한 기준 샘플이 없다 — 실제로 쓰이는 같은 API 표면은 GameQuest의
`PlayerQuestSpot` 등록·호출 방식에서 볼 수 있다.

### 2.3 기존 웹 서비스의 실시간 기능 추가

**왜 복잡도가 올라가는가.** **배달 주문 앱**을 떠올려 보자 — 주문 넣기·조회는 평범한
HTTP 요청/응답이지만, "준비 중 → 배달 출발 → 곧 도착" 상태는 앱을 새로고침하지 않아도
실시간으로 전달해야 한다. 대규모 웹 서비스의 표준 구성 — Spring/`ASP.NET Core` +
Redis(캐시) + Kafka(이벤트) + LB/K8s — 은 **stateless 요청/응답**에 최적화되어 있어서,
이런 실시간 기능을 추가하는 순간 전제들이 하나씩 안 맞으면서 복잡도가 올라간다.

- **연결이 상태가 된다.** HTTP 요청은 아무 인스턴스가 받아도 되지만, WebSocket
  연결은 특정 인스턴스에 설정되어 있다. 그래서 연결을 고정하는 sticky LB가 생기고,
  "이 사용자가 지금 어느 인스턴스에 연결돼 있지?"를 앱이 Redis로 관리하기 시작한다.
- **서버 사이 실시간 전달이 우회한다.** 연결이 인스턴스마다 흩어져 있으니 서버 간
  전달은 브로커(Redis pub/sub, 또는 replay가 필요 없는데도 Kafka)를 경유한다 —
  운영할 인프라가 또 하나 늘어난다.
- **순서가 중요한 단위가 생긴다.** 주문·대화는 이벤트 처리 순서가 곧 정합성이다.
  여러 인스턴스가 같은 주문을 동시에 만질 수 있으니 분산 락으로 직렬화한다.

기능 하나 붙였는데 WebSocket 서버, sticky LB, 브로커 경유, 분산 락 — 직접 구성할 목록
한 벌과 그 운영 부담이 늘어난다.

**ZLink가 제공하는 것.** 그 목록의 항목마다 기능이 대응한다.

| 직접 구성하던 것 | ZLink 기능 | 자세히 |
| --- | --- | --- |
| WebSocket 서버 + sticky LB | **STREAM** — 앱 서버가 client 연결을 직접 받는다 | [09](23-stream.ko.md) |
| 분산 락으로 순서 보장 | **SPOT owner routing** — 같은 주문·대화는 항상 자기 Spot 한 곳에서 직렬 실행 | [06](21-spot.ko.md) |
| 브로커 경유 실시간 전달 | **channel·fanout** — 서버 간 전달과 fan-out을 transport가 직접 | [05](20-channel-messaging.ko.md) |
| "누가 어디 연결돼 있지" 관리 | **actor binding + location store** — 재접속 이전성과 위치 조회를 framework가 소유 | [08](24-actor-session.ko.md)·[10](25-location.ko.md) |

같은 배달 주문 앱 — HTTP 주문 처리 + 실시간 배달 상태 push — 을 두 방식으로 그리면
차이가 그림에서 바로 보인다.

**기존 방식** — 실시간 기능을 위한 구성 요소(주황)가 본체만큼 추가된다.

<iframe class="zlink-diagram" src="/common/diagrams/01-delivery-existing.html" title="기존 방식 — 배달 주문 앱" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-delivery-existing.html" target="_blank">↗ 크게 보기</a></p>

**ZLink 방식** — 주황 조각이 전부 사라지고, node·actor·spot 위치정보를 제공하는
location store 하나가 남는다.

<iframe class="zlink-diagram" src="/common/diagrams/01-delivery-zlink.html" title="ZLink 방식 — 배달 주문 앱" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-delivery-zlink.html" target="_blank">↗ 크게 보기</a></p>

api node는 HTTP로 주문·조회 요청을 받습니다. play node의 Instance Spot은 주문 상태를
순서대로 처리합니다. session node는 WebSocket 연결을 관리하고 상태 변경을 클라이언트에게
전달합니다. Location Store는 서버 주소를 찾는 데 쓰입니다.

**코드로 보면.** 분산 락이 있던 자리는 Instance Spot 호출 하나로 줄어든다 — 아래는
tutorial의 실제 코드다([06](21-spot.ko.md)).

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:instance-spot-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:instance-spot-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:instance-spot-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/MatchQueueEndpoints.kt:instance-spot-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Client/main.ts:instance-spot-call"
    ```

sticky 라우팅이 있던 자리는 actor의 bound session push로 줄어든다 — 이것도 tutorial의
실제 코드다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Actors/PlayerHandlers.cs:actor-push"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/spots/lobby_spot.hpp:actor-push"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/actors/ChangeNicknameHandler.java:actor-push"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/actors/PlayerHandlers.kt:actor-push"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Actors/player.ts:actor-push"
    ```

실행되는 근거 샘플: [SupportChat](../../../common/sample/supportchat/README.ko.md) ·
[DeliveryDispatch](../../../common/sample/deliverydispatch/README.ko.md)

### 2.4 이벤트 중심 업무 처리 단순화

Instance Spot은 같은 id의 callback을 직렬로 실행한다. 업무 이벤트의 중복 반영은 application의
요청 id와 저장소 transaction으로 막는다. [단일 활성 범위와 영속 상태 보호](34-activation-lifetime.ko.md#11-instance-spot의-단일-활성-범위)가
생성 경쟁·Store 장애·relocation 중의 대기와 실패를 설명한다.

ZLink의 사용 지점은 실시간 기능만이 아니다. 주문 처리·정산·재고처럼 **같은 엔티티의
이벤트를 순서대로, 중복 없이 처리해야 하는** 업무는 화면에 실시간 push가 하나도 없어도
같은 복잡도 문제를 만난다.

**왜 복잡해지는가.** 이런 업무의 표준 답은 Kafka 같은 log 기반 파이프라인이다(이벤트
소싱 구성도 보통 이 위에 올린다). 그런데 log가 실제로 해결하는 것은 "같은 key를 한
곳에 모아 순서대로"인데, 그 하나를 위해 조각이 줄줄이 따라온다.

- **순서가 partition에 묶인다.** 같은 주문의 이벤트를 순서대로 처리하려면 key
  partition으로 모아야 하고, 소비자 수는 partition 수에 묶이며, consumer group의
  rebalance와 offset 관리가 운영 항목으로 따라온다.
- **소비자가 stateless라 상태는 매번 DB 왕복이다.** 이벤트 하나를 처리할 때마다 DB에서
  현재 상태를 읽고-고치고-쓴다. 반복 읽기를 줄이려 캐시를 붙이면 무효화 문제가
  따라온다.
- **at-least-once라 멱등성이 앱 몫이 된다.** 재전달·rebalance·재처리로 같은 이벤트가
  두 번 올 수 있어, version check나 dedupe 정책 없이는 중복 반영된다.
- 처리 결과 조회용 read model을 따로 만들고, 파이프라인이 밀리면 lag 모니터링과
  재동기화 잡이 남는다.

stateful stream processor(Kafka Streams/Flink)로 상태를 소비자 곁에 두면 DB 왕복은
줄지만, partition 설계·state store 복구·rebalance가 운영 책임으로 남는다 — 이 비교의
상세는 [GameQuest 공통 시나리오 §3](../../../common/sample/event/gamequest.ko.md)이 다룬다.

같은 업무 — 주문 workflow — 를 두 방식으로 그리면 조각 차이가 그림에서 바로 보인다.

**기존 방식** — 순서 처리를 위한 파이프라인 조각(주황)이 본체만큼 추가된다.

<iframe class="zlink-diagram" src="/common/diagrams/01-order-existing.html" title="주문 처리 — 기존 방식" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-order-existing.html" target="_blank">↗ 크게 보기</a></p>

**ZLink 방식** — Kafka를 대체하는 것이 아니다. **주문 처리 경로에서** 파이프라인
조각(주황)이 사라지고, Kafka는 자기 본연의 자리 — 확정된 사실을 독립 시스템들에
전파하고 replay가 필요한 이벤트를 보존하는 durable log — 로 남는다(회색).

<iframe class="zlink-diagram" src="/common/diagrams/01-order-zlink.html" title="주문 처리 — ZLink 방식" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-order-zlink.html" target="_blank">↗ 크게 보기</a></p>

두 그림에서 Kafka의 색이 바뀐다. 처리 경로 **안에서** 순서를 담당하던
Kafka(주황)가 처리 경로 **밖으로** 나가 전파·보존만 맡는다(회색). 그러면서 순서
담당을 위해 직접 구성했던 항목들 — 주문 처리 소비자 그룹(offset·rebalance·dedupe), 캐시,
조회용 read model, 재동기화 잡 — 이 사라진다. 같은 `OrderId`가 항상 같은 owner에서
직렬로 처리되므로, 파이프라인이 제공하던 순서·중복 방지를 직접 구성할 필요가 없어진
것이다.

**서버 간 호출의 LB도 사라진다.** 주문 처리는 재고·결제 같은 다른 서비스를 동기
호출하는데, 기존 방식은 그 경로마다 K8s Service나 service discovery로 상대를 찾아
분배해야 한다(주소를 코드에 하드코딩할 수는 없으니까). ZLink에서는 `"inventory"` 같은
channel name으로 부르고 location store가 현재 사용 가능한 peer를 알려 주므로, **서버 간
호출용 LB 계층이 따로 필요 없다** — 그래서 after 그림에서 주황 `서버 간 호출용 LB`가
사라진다.

**남는 것은 남는다.** 클라이언트 HTTP 진입은 여전히 stateless라 L7 LB/Ingress가 평소처럼
API 서버에 분배하고(회색), 주문 상태는 여전히 DB에 저장한다. gRPC와 달리 이 HTTP 진입
경로에 L7 분배 장치를 **추가로** 요구하지도 않는다.

**ZLink가 제공하는 것.** "같은 key를 한 곳에 모아 순서대로"를 log가 아니라 **owner
routing**으로 풀면, 위 항목의 대부분은 직접 구성할 필요 자체가 사라진다.

| 직접 구성하던 것 | ZLink 기능 | 자세히 |
| --- | --- | --- |
| key partition + consumer group | **SPOT owner routing** — 같은 `OrderId`는 항상 같은 Spot에서 직렬 실행. 어느 API 인스턴스가 받아도 같은 owner로 route된다 | [06](21-spot.ko.md) |
| 이벤트마다 DB load-modify-store | **owner spot의 hot state** — 상태가 owner 메모리에 있고, 저장 시점은 업무 규칙에 맞춰 앱이 결정한다 | [06](21-spot.ko.md) |
| 재전달 대비 version check·분산 락 | **직렬 실행** — 같은 단위에 동시 writer가 없어 정상 경로에서 락·version 경합이 없다 | [06 §3](21-spot.ko.md) |
| 서버 간 호출용 LB·service discovery | **channel name + location store** — `"inventory"` 이름으로 부르면 현재 사용 가능한 peer로 직접 전송한다 | [05](20-channel-messaging.ko.md)·[10](25-location.ko.md) |
| offset·lag·재동기화 잡 운영 | 소비 파이프라인이 없으므로 해당 운영 항목 자체가 없다 | |

**기존 스택을 대체하는 것이 아니다.** Kafka는 내구성 있는 이벤트 스트림으로, Redis는
캐시/영속 보조로 그대로 남는다. ZLink가 줄이는 것은 그 사이에서 직접 구성하던
**연결·라우팅·상태 관리의 복잡도**다.

**경계는 그대로다.** durable log가 진짜 필요한 요구 — 이벤트 replay, 장기 보존, 독립
시스템들로의 광범위 fan-out — 는 Kafka가 맞고 그대로 남긴다.
ZLink가 줄이는 것은 "엔티티 단위 순서 처리"만을 위해 log 파이프라인을 직접 구성하던
경우다. 순서와 정합성이 목적의 전부였다면, owner routing이 그 목적을 파이프라인 없이
직접 달성한다.

**코드로 보면.** partition 소비자 자리에 owner Spot handler가 온다 — 같은 id로 오는
요청을 하나의 Spot이 직렬로 받는다. 아래는 tutorial의 대기열 handler다. 주문 id 자리에 큐
id가 있을 뿐, partition도 offset도 분산 락도 없이 Spot 상태를 그대로 만진다([06](21-spot.ko.md)).

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Spots/MatchQueue.cs:instance-spot-handler"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/spots/match_queue.hpp:instance-spot-handler"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/spots/JoinMatchQueueHandler.java:instance-spot-handler"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/spots/MatchQueue.kt:instance-spot-handler"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Spots/match-queue.ts:instance-spot-handler"
    ```

실행되는 근거 샘플: [ShoppingMall](../../../common/sample/event/shoppingmall.ko.md) — 실시간 push
없이 HTTP API + 주문 workflow만으로 구성된 이 상황의 기준 샘플이다. 주문 상태
전이·보상 흐름·중복 방지·projection 재생성을 owner routing 위에서 검증한다.

지금까지 살펴본 상황들의 차이는 진입점일 뿐, 쓰는 표면은 같다. 기능 하나씩 제공하는 제품은
있어도 — RPC는 gRPC가, actor는 Orleans가, 연결은 게임 엔진이 — **메이저
프레임워크 통합 + 직렬 실행 상태 단위 + 자동 연결 토폴로지를 함께 제공하는
조합**이 ZLink의 자리다.

## 3. 표면과 구조

### 3.1 호출 단위 — MeshName과 ChannelName

ZLink Framework의 서버 간 호출은 **`MeshName`과 `ChannelName`**으로 대상을 고른다.
application에서는 "`services` mesh의 `orders` channel로 요청을 보낸다"처럼 사용한다.
어느 노드가 그 channel을 처리하는지는 location store에 등록된 membership을 framework가
확인해 선택한다.

서버 하나를 만들 때 직접 작성해야 했던 것들을 framework가 처리한다.

=== "C#/.NET"

    | 직접 만들어야 했던 것 | framework가 처리하는 방식 |
    | --- | --- |
    | endpoint 개설·peer 연결 관리 | MeshNode와 STREAM node를 선언하면 hosted service가 연결 |
    | 메시지 직렬화·역직렬화 | codec 등록과 handler 계약에 맞춰 DTO를 그대로 주고받음 |
    | 요청 routing·dispatch | `ChannelName`의 typed handler 등록으로 메시지가 알맞은 handler에 도착 |
    | 로깅·검증·권한 확인 같은 공통 처리 반복 | HTTP route는 middleware, ZLink handler는 `IZLinkHandlerFilter`로 분리 |
    | 동시 요청의 상태 보호 | SPOT의 직렬 실행으로 lock 없이 상태 관리 |
    | 서비스 생성·의존성 관리 | ASP.NET Core DI에서 handler, client, filter를 생성 |
    | 서버 주소 관리·연결 결정 | location store를 통해 현재 활성 endpoint 추적 |
    | 설정·로그·모니터링 | ASP.NET Core 설정·logging·hosted service와 통합 |

=== "C++"

    | 직접 만들어야 했던 것 | framework가 처리하는 방식 |
    | --- | --- |
    | endpoint 개설·peer 연결 관리 | MeshNode와 STREAM node를 선언하면 hosted service가 연결 |
    | 메시지 직렬화·역직렬화 | codec 등록과 handler 계약에 맞춰 DTO를 그대로 주고받음 |
    | 요청 routing·dispatch | `ChannelName`의 typed handler 등록으로 메시지가 알맞은 handler에 도착 |
    | 로깅·검증·권한 확인 같은 공통 처리 반복 | HTTP route는 middleware, ZLink handler는 handler filter로 분리 |
    | 동시 요청의 상태 보호 | SPOT의 직렬 실행으로 lock 없이 상태 관리 |
    | 서비스 생성·의존성 관리 | framework DI 컨테이너에서 handler, client, filter를 생성 |
    | 서버 주소 관리·연결 결정 | location store를 통해 현재 활성 endpoint 추적 |
    | 설정·로그·모니터링 | framework 내장 config·logging·hosted service |

=== "Java"

    | 직접 만들어야 했던 것 | framework가 처리하는 방식 |
    | --- | --- |
    | endpoint 개설·peer 연결 관리 | MeshNode와 STREAM node를 선언하면 hosted service가 연결 |
    | 메시지 직렬화·역직렬화 | codec 등록과 handler 계약에 맞춰 DTO를 그대로 주고받음 |
    | 요청 routing·dispatch | `ChannelName`의 typed handler 등록으로 메시지가 알맞은 handler에 도착 |
    | 로깅·검증·권한 확인 같은 공통 처리 반복 | HTTP route는 middleware, ZLink handler는 `ZLinkHandlerFilter`로 분리 |
    | 동시 요청의 상태 보호 | SPOT의 직렬 실행으로 lock 없이 상태 관리 |
    | 서비스 생성·의존성 관리 | Spring DI에서 handler, client, filter를 생성 |
    | 서버 주소 관리·연결 결정 | location store를 통해 현재 활성 endpoint 추적 |
    | 설정·로그·모니터링 | Spring 설정·logging·수명주기와 통합 |

=== "Kotlin"

    | 직접 만들어야 했던 것 | framework가 처리하는 방식 |
    | --- | --- |
    | endpoint 개설·peer 연결 관리 | MeshNode와 STREAM node를 선언하면 hosted service가 연결 |
    | 메시지 직렬화·역직렬화 | codec 등록과 handler 계약에 맞춰 DTO를 그대로 주고받음 |
    | 요청 routing·dispatch | `ChannelName`의 typed handler 등록으로 메시지가 알맞은 handler에 도착 |
    | 로깅·검증·권한 확인 같은 공통 처리 반복 | HTTP route는 middleware, ZLink handler는 `ZLinkHandlerFilter`로 분리 |
    | 동시 요청의 상태 보호 | SPOT의 직렬 실행으로 lock 없이 상태 관리 |
    | 서비스 생성·의존성 관리 | Spring DI에서 handler, client, filter를 생성 |
    | 서버 주소 관리·연결 결정 | location store를 통해 현재 활성 endpoint 추적 |
    | 설정·로그·모니터링 | Spring 설정·logging·수명주기와 통합 |

=== "Node/TypeScript"

    | 직접 만들어야 했던 것 | framework가 처리하는 방식 |
    | --- | --- |
    | endpoint 개설·peer 연결 관리 | MeshNode와 STREAM node를 선언하면 hosted service가 연결 |
    | 메시지 직렬화·역직렬화 | codec 등록과 handler 계약에 맞춰 DTO를 그대로 주고받음 |
    | 요청 routing·dispatch | `ChannelName`의 typed handler 등록으로 메시지가 알맞은 handler에 도착 |
    | 로깅·검증·권한 확인 같은 공통 처리 반복 | HTTP route는 middleware, ZLink handler는 `ZLinkHandlerFilter`로 분리 |
    | 동시 요청의 상태 보호 | SPOT의 직렬 실행으로 lock 없이 상태 관리 |
    | 서비스 생성·의존성 관리 | NestJS DI에서 handler, client, filter를 생성 |
    | 서버 주소 관리·연결 결정 | location store를 통해 현재 활성 endpoint 추적 |
    | 설정·로그·모니터링 | NestJS 설정·logging·수명주기와 통합 |

### 3.2 기존 방식 대비 체감 난이도

같은 "서버 간 요청/응답"을 붙이는 코드량 차이다.

**raw 바인딩으로 직접 (개념적)** — 실행되는 코드가 아니라 직접 구성해야 할 작업
목록이다. 지원 언어에서 같은 목록을 사용하므로 언어 탭으로 나누지 않는다.

```text
위치 저장소 조회, endpoint 연결, 재연결 관리,
correlation id 매칭, 직렬화, 수신 루프 ... 수십 줄의 연결·설정 코드
```

**ZLink Framework** — 아래는 tutorial의 실제 "profile" channel 코드다(handler
등록, 서버 등록, 클라이언트 호출). 대상이 가격 조회가 아니라 플레이어 프로필
조회로 바뀐 것 말고는 같은 모양이다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Channel/GetPlayerProfileHandler.cs:channel-request-handler"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:channel-register"
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:channel-request-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/channel/get_player_profile_handler.hpp:channel-request-handler"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:mesh-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:channel-register"
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:channel-request-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/channel/GetPlayerProfileHandler.java:channel-request-handler"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:mesh-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:channel-register"
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:channel-request-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/channel/GetPlayerProfileHandler.kt:channel-request-handler"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:channel-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/PlayerEndpoints.kt:channel-request-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Channel/get-player-profile-handler.ts:channel-request-handler"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:mesh-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:channel-register"
    --8<-- "framework/languages/node/tutorial/Client/main.ts:channel-request-call"
    ```

연결·설정 코드가 사라지고 남는 것은 handler와 channel 등록 몇 줄이다.

### 3.3 계층 구조와 등록 지점

<iframe class="zlink-diagram" src="/common/diagrams/01-layers.html" title="계층 구조 — host 위에 ZLink, 그 위에 비즈니스 로직" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-layers.html" target="_blank">↗ 크게 보기</a></p>

쓰던 host framework(ASP.NET Core · Spring Boot · NestJS · C++ host)를 바닥에 두고, 거기에
ZLink Framework를 `AddZLinkFramework`로 등록한다 — 엔진을 새로 들여와 별도 생태계로
옮겨가는 것과는 정반대로, 이 전부가 쓰던 프레임워크 안에서 돌아간다. 그 위에서 내가
작성하는 건 맨 위 **비즈니스 로직**(Spot · Actor · handler)뿐이고, Framework는 자신의
기능을 **DI · hosted service · handler · attribute** 모델로 제공한다.

application이 이 스택과 만나는 지점은 **등록 코드 한 곳**이다. 여기서 location
store, MeshNode, fanout과 STREAM node를 선언한다. 아래는 tutorial의 실제 등록
코드를 그대로 이어 붙인 것이다 — mesh·channel·fanout 이름은 `"services"`·
`"orders"`·`"events"`가 아니라 tutorial의 `"game"`·`"profile"`·`"broadcast"`다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:location-store"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:channel-register"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:fanout-subscribe"
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:stream-register"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:location-store"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:mesh-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:channel-register"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:fanout-subscribe"
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:stream-register"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:location-store"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:mesh-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:channel-register"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:fanout-subscribe"
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:stream-register"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:location-store"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:channel-register"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:fanout-subscribe"
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:stream-register"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/main.ts:location-store"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:mesh-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:channel-register"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:fanout-subscribe"
    --8<-- "framework/languages/node/tutorial/Server/main.ts:stream-register"
    ```

gRPC+LB, broker, WebSocket 서버로 각각 직접 구성하던 토폴로지들이 **같은 선언 모델
하나**로 내려온다. location store를 등록했으므로 서버가 늘어나거나 줄어들 때
connection도 자동으로 새로 연결되거나 정리된다 — 설정 파일을 고치거나 LB를
재구성할 일이 없다.
([05](20-channel-messaging.ko.md)·[06](21-spot.ko.md)·[09](23-stream.ko.md)·[10](25-location.ko.md))

무엇을 어디서 선언하는지는 다음 세 자리로 정리된다.

| 표면 | 역할 | 다루는 장 |
| --- | --- | --- |
| `builder.Services.AddZLinkFramework(...)` | channel·SPOT·STREAM 선언 | [5장](20-channel-messaging.ko.md)~[9장](23-stream.ko.md) |
| `options.AddRouteMesh(...)` / `AddFanoutChannel(...)` | RouteMesh·fanout 선언 | [5장](20-channel-messaging.ko.md) |
| `IZLink*Runtime` status | 상태 관측과 진단 | [11장](26-monitoring.ko.md) |


생성된 wire 형식은 애플리케이션 공개 API에 나타나지 않는다.
Runtime은 zlink-wire 저장소의 생성 모듈을 버전 tag로 고정해 참조한다.
참조 방식은 [5.2](#52-wire-저장소와-생성-모듈)에서 설명한다.

## 4. 통합 4축 요약

=== "C#/.NET"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-dotnet.html" title="ZLink 계층 — .NET" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-dotnet.html" target="_blank">↗ 크게 보기</a></p>

    | 축 | 사용자에게 보이는 것 | 가이드 챕터 |
    | --- | --- | --- |
    | channel messaging | `IZLinkRequestHandler`, `IZLinkSendHandler`, `IZLinkRouteClient`, `IZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | fanout | `AddFanoutChannel`, `IZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | SPOT | typed spot factory, Spot context outbound, timer | [06-spot](21-spot.ko.md) |
    | actor / session | actor factory, Entry Spot, `IZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.ko.md) · [08-actor-session](24-actor-session.ko.md) |
    | STREAM | framework session packet, Stream Connector | [09-stream](23-stream.ko.md) |
    | 인프라 | Location 기반 자동 연결·운영 조회, runtime monitoring | [10-location](25-location.ko.md), [11-monitoring](26-monitoring.ko.md) |
    | 운영 | 런타임 메트릭(`AddMeter` 한 줄), graceful drain, readiness probe | [12-operations](12-operations.ko.md) |

=== "C++"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-cpp.html" title="ZLink 계층 — C++" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-cpp.html" target="_blank">↗ 크게 보기</a></p>

    | 축 | 사용자에게 보이는 것 | 가이드 챕터 |
    | --- | --- | --- |
    | channel messaging | request handler, send handler, `request_client_t`, handler filter | [05-channel-messaging](20-channel-messaging.ko.md) |
    | fanout | `AddFanoutChannel`, fanout handler | [05-channel-messaging](20-channel-messaging.ko.md) |
    | SPOT | typed spot factory, Spot context outbound, timer | [06-spot](21-spot.ko.md) |
    | actor / session | actor factory, Entry Spot, `bound_session_t`, session actor dispatch | [07-actor-spot](22-actor.ko.md) · [08-actor-session](24-actor-session.ko.md) |
    | STREAM | framework session packet, Stream Connector | [09-stream](23-stream.ko.md) |
    | 인프라 | Location 기반 자동 연결·운영 조회, runtime monitoring | [10-location](25-location.ko.md), [11-monitoring](26-monitoring.ko.md) |
    | 운영 | 런타임 메트릭(등록 한 줄), graceful drain, readiness probe | [12-operations](12-operations.ko.md) |

=== "Java"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-java.html" title="ZLink 계층 — Spring Boot" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-java.html" target="_blank">↗ 크게 보기</a></p>

    | 축 | 사용자에게 보이는 것 | 가이드 챕터 |
    | --- | --- | --- |
    | channel messaging | `ZLinkRequestHandler`, `ZLinkSendHandler`, `ZLinkRouteClient`, `ZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | fanout | `AddFanoutChannel`, `ZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | SPOT | typed spot factory, Spot context outbound, timer | [06-spot](21-spot.ko.md) |
    | actor / session | actor factory, Entry Spot, `ZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.ko.md) · [08-actor-session](24-actor-session.ko.md) |
    | STREAM | framework session packet, Stream Connector | [09-stream](23-stream.ko.md) |
    | 인프라 | Location 기반 자동 연결·운영 조회, runtime monitoring | [10-location](25-location.ko.md), [11-monitoring](26-monitoring.ko.md) |
    | 운영 | 런타임 메트릭(등록 한 줄), graceful drain, readiness probe | [12-operations](12-operations.ko.md) |

=== "Kotlin"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-kotlin.html" title="ZLink 계층 — Spring Boot" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-kotlin.html" target="_blank">↗ 크게 보기</a></p>

    | 축 | 사용자에게 보이는 것 | 가이드 챕터 |
    | --- | --- | --- |
    | channel messaging | `ZLinkRequestHandler`, `ZLinkSendHandler`, `ZLinkRouteClient`, `ZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | fanout | `AddFanoutChannel`, `ZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | SPOT | typed spot factory, Spot context outbound, timer | [06-spot](21-spot.ko.md) |
    | actor / session | actor factory, Entry Spot, `ZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.ko.md) · [08-actor-session](24-actor-session.ko.md) |
    | STREAM | framework session packet, Stream Connector | [09-stream](23-stream.ko.md) |
    | 인프라 | Location 기반 자동 연결·운영 조회, runtime monitoring | [10-location](25-location.ko.md), [11-monitoring](26-monitoring.ko.md) |
    | 운영 | 런타임 메트릭(등록 한 줄), graceful drain, readiness probe | [12-operations](12-operations.ko.md) |

=== "Node/TypeScript"

    <iframe class="zlink-diagram" src="/common/diagrams/01-lang-node.html" title="ZLink 계층 — NestJS" style="width:100%;border:0"></iframe>
    <p><a href="/common/diagrams/01-lang-node.html" target="_blank">↗ 크게 보기</a></p>

    | 축 | 사용자에게 보이는 것 | 가이드 챕터 |
    | --- | --- | --- |
    | channel messaging | `ZLinkRequestHandler`, `ZLinkSendHandler`, `ZLinkRouteClient`, `ZLinkHandlerFilter` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | fanout | `AddFanoutChannel`, `ZLinkFanoutHandler` | [05-channel-messaging](20-channel-messaging.ko.md) |
    | SPOT | typed spot factory, Spot context outbound, timer | [06-spot](21-spot.ko.md) |
    | actor / session | actor factory, Entry Spot, `ZLinkBoundSession`, session actor dispatch | [07-actor-spot](22-actor.ko.md) · [08-actor-session](24-actor-session.ko.md) |
    | STREAM | framework session packet, Stream Connector | [09-stream](23-stream.ko.md) |
    | 인프라 | Location 기반 자동 연결·운영 조회, runtime monitoring | [10-location](25-location.ko.md), [11-monitoring](26-monitoring.ko.md) |
    | 운영 | 런타임 메트릭(등록 한 줄), graceful drain, readiness probe | [12-operations](12-operations.ko.md) |

## 5. 전체 topology

각 기능이 어떻게 맞물리는지 보여주는 예시다. 이 지도를 각 기능 장이 확대해 들어간다.

<iframe class="zlink-diagram" src="/common/diagrams/01-topology.html" title="전체 topology" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/01-topology.html" target="_blank">↗ 크게 보기</a></p>

- **api node**는 HTTP 요청을 받고 필요하면 play node를 호출합니다. channel client는
  이름으로 node handler 또는 Instance Spot을 호출합니다. spot client와 actor client는
  각각 ID로 Spot과 Actor를 호출합니다.
- **session node**는 L4를 통해 클라이언트의 STREAM 연결을 받습니다.
- **play node**의 Spot과 Actor는 상태를 소유하고 메시지를 순서대로 처리합니다.
- **Location store**는 node의 endpoint를 찾는 데 쓰입니다. 점선은 주소 조회를 표시합니다.

### 5.1 세션 노드

STREAM 연결을 전담하는 session node에서 Actor dispatch를 사용하려면, 같은 프로세스에
STREAM listener와 **Object Client 역할의 MeshNode**를 등록합니다. Session relay가 play
node의 Actor에 도달하도록 두 프로세스에 같은 `MeshName`과 같은 Location Store를
설정합니다. Actor dispatch를 활성화한 프로세스에 Object Client나 Object Server 역할의
MeshNode가 하나도 없으면 시작 검증이 실패합니다. .NET에서 STREAM 이름이 `players`이면
다음 오류가 표시됩니다.

```text
STREAM node 'players' requires at least one local Object Client or Server MeshNode.
```

지연 응답을 클라이언트로 보내려면 [대상 Actor에 메시지를 보내고](../../../common/spec/server/03-spot-actor/04-actor-model.ko.md#5-actor-메시징)
Actor에서 [현재 bound session으로 전송합니다](../../../common/spec/server/04-session/02-session-actor-binding.ko.md#5-bind와-relay).
Session–Actor binding이 사용할 세션을 결정합니다. Object Client에는
[애플리케이션 Node direct handler를 등록할 수 없습니다](../../../common/spec/server/02-channel-transport/01-channel-topology.ko.md#4-local-server-없이도-호출을-시작할-수-있는-경우).
Object Client를 대상으로 한 Node direct 호출은 [`NotFound`로 끝납니다](../../../common/spec/server/02-channel-transport/02-channel-messaging.ko.md#2-target을-선택하는-방법--node-direct).

다음 예시는 `session`, `play`, `api`를 별도 프로세스에 등록하는 구성을 보여줍니다.
세 프로세스 모두 `game` mesh와 같은 Location Store를 사용합니다. 예제에는 mesh 역할과
STREAM 등록을 제시하며, Location Store 설정, play의 Actor·Spot factory, api의 HTTP
handler는 각 프로세스의 애플리케이션 구성에 추가합니다.

=== "C#/.NET"

    ```csharp
    // session
    sessionOptions.AddRouteMesh("game").Listen(sessionMeshEndpoint).Objects().Client();
    sessionOptions.AddStreamNode("players")
        .Bind(streamEndpoint)
        .EnableActorDispatch()
        .AddSession<PlayerSession>();

    // play
    playOptions.AddRouteMesh("game").Listen(playMeshEndpoint).Objects().Server();

    // api
    apiOptions.AddRouteMesh("game").Listen(apiMeshEndpoint).Objects().Client();
    ```

=== "C++"

    ```cpp
    // session
    session_options.add_route_mesh ("game").listen (session_mesh_endpoint).objects ().client ();
    session_options.add_stream_node ("players")
      .bind (stream_endpoint)
      .enable_actor_dispatch ()
      .register_session<game_session_t> ();

    // play
    play_options.add_route_mesh ("game").listen (play_mesh_endpoint).objects ().server ();

    // api
    api_options.add_route_mesh ("game").listen (api_mesh_endpoint).objects ().client ();
    ```

=== "Java"

    ```java
    // session
    sessionOptions.addRouteMesh("game").listen(sessionMeshEndpoint).objects().client();
    sessionOptions.addStreamNode("players")
        .bind(streamEndpoint)
        .enableActorDispatch()
        .registerSession(GameSession.class);

    // play
    playOptions.addRouteMesh("game").listen(playMeshEndpoint).objects().server();

    // api
    apiOptions.addRouteMesh("game").listen(apiMeshEndpoint).objects().client();
    ```

=== "Kotlin"

    ```kotlin
    // session
    sessionOptions.addRouteMesh("game").listen(sessionMeshEndpoint).objects().client()
    sessionOptions.addStreamNode("players")
        .bind(streamEndpoint)
        .enableActorDispatch()
        .registerSession<GameSession>()

    // play
    playOptions.addRouteMesh("game").listen(playMeshEndpoint).objects().server()

    // api
    apiOptions.addRouteMesh("game").listen(apiMeshEndpoint).objects().client()
    ```

=== "Node/TypeScript"

    ```typescript
    // session
    sessionOptions.addRouteMesh('game').listen(sessionMeshEndpoint).objects().client();
    sessionOptions
      .addStreamNode('players')
      .bind(streamEndpoint)
      .enableActorDispatch()
      .registerSession(SessionFactory);

    // play
    playOptions.addRouteMesh('game').listen(playMeshEndpoint).objects().server();

    // api
    apiOptions.addRouteMesh('game').listen(apiMeshEndpoint).objects().client();
    ```

### 5.2 wire 저장소와 생성 모듈

Runtime 빌드는 wire 형식을 zlink-wire 저장소의 생성 모듈에서 가져온다.
근거는 [저장소 경계와 버전 고정](../../../common/spec/server/02-channel-transport/06-wire-protocol.ko.md#저장소-경계와-버전-고정)다.

```text
 [zlink-wire 저장소]  schema/ golden/ gen/ + CI(schema self-test, 생성 결과 대조)
        | 생성 + 버전 tag (고정)
        v
 생성 모듈 (생성한 파일만, 손코드 없음)  C++ | .NET | Java | Node
        ^ 참조 (Runtime -> 생성 코드, 한 방향)
 [zlink 저장소] framework/languages/<lang>/ Runtime + 언어별 codec 시험(golden 읽기)
```

zlink-wire 저장소는 규범 schema와 golden 파일을 소유하고 생성 결과 대조 검사를 자체 CI에서 실행한다.
Runtime은 생성 모듈을 경로가 아니라 고정된 버전 tag로 참조한다.

Runtime은 Message 소유권, relocation 상태, 완료와 취소를 결정한다.
애플리케이션이 쓰는 공개 API와 wire 형식은 이 저장소 구조와 무관하다.

## 6. 가이드의 대상과 범위

이 가이드는 runtime 내부 구조보다 channel, handler, SPOT, STREAM, location store를
언제 골라 쓰는지에 초점을 둔다.

주요 독자는 다음과 같다.

- **백엔드 API 개발자**: HTTP endpoint 안에서 다른 내부 서비스로 요청을 보내거나,
  기존 gRPC 호출을 논리 `channel name` 기반 request / response로 바꾸려는 사람.
- **마이크로서비스 운영 개발자**: 서버 instance가 늘고 줄어도 주소를 코드에 하드코딩하지 않고,
  location store가 관리하는 현재 서버 목록으로 자동 연결하려는 사람.
- **실시간 서비스 개발자**: game room, stage, zone, 주문 workflow처럼 상태를 가진
  단위를 SPOT으로 묶고, 같은 상태에 들어오는 packet을 한 실행 흐름에서 처리하려는 사람.
- **gateway / connector 개발자**: 외부 client는 TCP, TLS, WebSocket 같은 STREAM으로
  받고, 내부 처리는 channel이나 actor로 넘기려는 사람.
- **기술 리더와 리뷰어**: ZLink를 도입할 만한 문제인지 판단하고, 어떤 책임은 ZLink가
  맡고 어떤 책임은 DB, broker, domain service에 남겨야 하는지 확인하려는 사람.

ZLink의 용도를 구체적인 업무 흐름으로 확인할 때는 [공통 샘플](../../../common/sample/README.ko.md)을
본다. 실시간 game server 구조는 [TicTacToe](../../../common/sample/tictactoe/README.ko.md)와
[Bingo](../../../common/sample/bingo/README.ko.md)에서 확인한다.
[ShoppingMall](../../../common/sample/event/shoppingmall.ko.md),
[DeliveryDispatch](../../../common/sample/deliverydispatch/README.ko.md),
[GameQuest](../../../common/sample/event/gamequest.ko.md),
[SupportChat](../../../common/sample/supportchat/README.ko.md)은 주문 workflow, 배정·상태 추적,
게임 진행, 상담·채팅처럼 업무 도메인까지 붙인 end-to-end 샘플이다.

**이 계층이 하지 않는 것도 분명하다.** ZLink Framework는 transport 구현을 application
=== "C#/.NET"

    코드에 노출하는 계층이 아니다. application 개발자는 DI, hosted service, handler와
    location store 모델로 공개 기능을 사용한다. runtime 내부 구조를 고치는 사람은
    [internals/](../../../dotnet/internals/backend-dependency-policy.ko.md)를 같이 봐야 한다.

=== "C++"

    코드에 노출하는 계층이 아니다. application 개발자는 DI, hosted service, handler와
    location store 모델로 공개 기능을 사용한다. runtime 내부 구조를 고치는 사람은
    [internals/](../../../cpp/internals/backend-dependency-policy.ko.md)를 같이 봐야 한다.

=== "Java"

    코드에 노출하는 계층이 아니다. application 개발자는 DI, hosted service, handler와
    location store 모델로 공개 기능을 사용한다. runtime 내부 구조를 고치는 사람은
    [internals/](../../../java/internals/backend-dependency-policy.ko.md)를 같이 봐야 한다.

=== "Kotlin"

    코드에 노출하는 계층이 아니다. application 개발자는 DI, hosted service, handler와
    location store 모델로 공개 기능을 사용한다. runtime 내부 구조를 고치는 사람은
    [internals/](../../../java/internals/backend-dependency-policy.ko.md)를 같이 봐야 한다.

=== "Node/TypeScript"

    코드에 노출하는 계층이 아니다. application 개발자는 DI, hosted service, handler와
    location store 모델로 공개 기능을 사용한다. runtime 내부 구조를 고치는 사람은
    [internals/](../../../node/internals/backend-dependency-policy.ko.md)를 같이 봐야 한다.

## 7. 이름 표기 규칙

=== "C#/.NET"

    가이드 전체에서 다음 표기를 일관되게 쓴다.

    - **framework adapter가 노출하는 모든 public 타입**(interface, record, enum,
      attribute, exception, DI 확장 메서드)은 `ZLink` prefix(대문자 `L`)를 쓴다. 예:
      `IZLinkRouteClient`, `IZLinkMessageContext`, `[ZLinkRequest]`, `AddZLinkFramework`,
      `ZLinkFrameworkException`.
    - **단, client 측 Stream Connector 패키지**(`Zlink.Stream.Connector`)의
      타입은 `Zlink` prefix(소문자 `l`)를 쓴다. 예: `IZlinkStreamConnector`,
      `ZlinkStreamConnectorOptions`, `ZlinkStreamMessage`. 이는 connector가 서버
      framework 패키지에 의존하지 않는 독립 client 라이브러리이기 때문이다.
    - **하부 zlink core C API**는 `zlink_*` snake_case다.
    - NuGet package id는 `Zlink` 또는 `Zlink.*`를 사용한다. namespace와 assembly
      이름은 기존 값을 유지하며 package id와 별개다.

    > 정리하면: **서버 framework = `ZLink`, client connector = `Zlink`.** 한 코드에
    > 두 표기가 같이 보이면 오타가 아니라 위 규칙 때문이다.

=== "C++"

    가이드 전체에서 다음 표기를 일관되게 쓴다.

    - C++ framework public 타입과 함수는 `zlink::framework` 네임스페이스에 둔다.
    - 타입 이름은 `_t` 접미사를 쓴다. 예: `spot_context_t`, `message_context_t`.
    - facade header는 `#include <zlink/framework.hpp>`, CMake target은 `zlink::framework`다.
    - client 측 HTTP 요청은 framework가 아니라 별도 `zlink::http_client` 산출물이 맡는다.
    - 하부 zlink core C API는 `zlink_*` snake_case다.

=== "Java"

    가이드 전체에서 다음 표기를 일관되게 쓴다.

    - Java framework public 타입은 `ZLink` prefix(대문자 `L`)를 쓴다. 예:
      `ZLinkRouteClient`, `ZLinkMessageContext`, `ZLinkFrameworkOptions`.
    - annotation도 같은 prefix다. 예: `@ZLinkRequest`, `@ZLinkSpotActorSend`.
    - Maven 좌표와 패키지는 `systems.zlink.*`다.
    - client 측 Stream Connector는 서버 framework 아티팩트에 의존하지 않는 독립 라이브러리다.
    - 하부 zlink core C API는 `zlink_*` snake_case다.

=== "Kotlin"

    Java 표기를 그대로 쓴다. Kotlin 레이어가 추가하는 표면도 같은 규칙이다.

    - public 타입은 `ZLink` prefix(대문자 `L`)를 쓴다.
    - coroutine 확장은 `suspend` 함수이거나 `Flow`를 돌려준다.
    - Maven 좌표와 패키지는 `systems.zlink.*`다.
    - 하부 zlink core C API는 `zlink_*` snake_case다.

=== "Node/TypeScript"

    가이드 전체에서 다음 표기를 일관되게 쓴다.

    - 계약 타입은 `ZLink` prefix(대문자 `L`)를 쓴다. 예: `ZLinkRouteClient`.
    - 데코레이터는 소문자로 시작한다. 예: `zlinkRequestHandler`.
    - 주입 토큰은 대문자 SNAKE다. 예: `ZLINK_ROUTE_CLIENT`.
    - npm 패키지는 `@zlink-systems/*`다.
    - 하부 zlink core C API는 `zlink_*` snake_case다.

## 8. 가이드 읽는 순서

=== "C#/.NET"

    - [퀵스타트](../../../dotnet/quickstart.ko.md) — 설치부터 첫 동작 확인까지
    - [핵심 개념](03-concepts.ko.md) — channel, 역할, DI

    **기능별 가이드**

    - [20-channel-messaging](20-channel-messaging.ko.md) — Channel 메시징 — request·send·pub/sub
    - [21-spot](21-spot.ko.md) — Spot — room·stage·zone과 timer
    - [22-actor](22-actor.ko.md) — Actor — 활성화와 상태 소유
    - [23-stream](23-stream.ko.md) — STREAM — 외부 client를 받는 endpoint
    - [24-actor-session](24-actor-session.ko.md) — Session과 Actor 연결 — client push
    - [25-location](25-location.ko.md) — Location — 자동 연결과 운영 조회
    - [26-monitoring](26-monitoring.ko.md) — 모니터링 — 상태 관측과 진단

    **동작 원리**

    - [30-channel-patterns](30-channel-patterns.ko.md) — Channel 동작 원리
    - [31-handler-dispatch](31-handler-dispatch.ko.md) — Handler와 메시지 처리
    - [32-execution-model](32-execution-model.ko.md) — 실행 모델
    - [33-backpressure](33-backpressure.ko.md) — Backpressure — 처리보다 도착이 빠를 때
    - [34-activation-lifetime](34-activation-lifetime.ko.md) — 활성화와 수명
    - [35-actor-membership](35-actor-membership.ko.md) — Actor membership
    - [36-timer-worker](36-timer-worker.ko.md) — Timer와 worker
    - [37-relocation](37-relocation.ko.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.ko.md) — STREAM의 동작 원리
    - [39-session-binding](39-session-binding.ko.md) — Session 묶음의 동작 원리

    **운영과 확인**

    - [12-operations](12-operations.ko.md) — 운영 — 배포와 장애 대응
    - [14-samples](14-samples.ko.md) — 실행되는 샘플로 확인하기
    - [15-e2e-testing](15-e2e-testing.ko.md) — e2e 테스트
    - [16-options](../../../dotnet/guide/server/16-options.ko.md) — 옵션 목록과 기본값
    - [공통 샘플](../../../common/sample/README.ko.md) — 대표 업무 시나리오와 검증 기준

    ---

=== "C++"

    - [퀵스타트](../../../cpp/quickstart.ko.md) — 설치부터 첫 동작 확인까지
    - [핵심 개념](03-concepts.ko.md) — channel, 역할, DI

    **기능별 가이드**

    - [20-channel-messaging](20-channel-messaging.ko.md) — Channel 메시징 — request·send·pub/sub
    - [21-spot](21-spot.ko.md) — Spot — room·stage·zone과 timer
    - [22-actor](22-actor.ko.md) — Actor — 활성화와 상태 소유
    - [23-stream](23-stream.ko.md) — STREAM — 외부 client를 받는 endpoint
    - [24-actor-session](24-actor-session.ko.md) — Session과 Actor 연결 — client push
    - [25-location](25-location.ko.md) — Location — 자동 연결과 운영 조회
    - [26-monitoring](26-monitoring.ko.md) — 모니터링 — 상태 관측과 진단

    **동작 원리**

    - [30-channel-patterns](30-channel-patterns.ko.md) — Channel 동작 원리
    - [31-handler-dispatch](31-handler-dispatch.ko.md) — Handler와 메시지 처리
    - [32-execution-model](32-execution-model.ko.md) — 실행 모델
    - [33-backpressure](33-backpressure.ko.md) — Backpressure — 처리보다 도착이 빠를 때
    - [34-activation-lifetime](34-activation-lifetime.ko.md) — 활성화와 수명
    - [35-actor-membership](35-actor-membership.ko.md) — Actor membership
    - [36-timer-worker](36-timer-worker.ko.md) — Timer와 worker
    - [37-relocation](37-relocation.ko.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.ko.md) — STREAM의 동작 원리
    - [39-session-binding](39-session-binding.ko.md) — Session 묶음의 동작 원리

    **운영과 확인**

    - [12-operations](12-operations.ko.md) — 운영 — 배포와 장애 대응
    - [14-samples](14-samples.ko.md) — 실행되는 샘플로 확인하기
    - [15-e2e-testing](15-e2e-testing.ko.md) — e2e 테스트
    - [16-options](../../../cpp/guide/server/16-options.ko.md) — 옵션 목록과 기본값
    - [공통 샘플](../../../common/sample/README.ko.md) — 대표 업무 시나리오와 검증 기준

    ---

=== "Java"

    - [퀵스타트](../../../java/quickstart.ko.md) — 설치부터 첫 동작 확인까지
    - [핵심 개념](03-concepts.ko.md) — channel, 역할, DI

    **기능별 가이드**

    - [20-channel-messaging](20-channel-messaging.ko.md) — Channel 메시징 — request·send·pub/sub
    - [21-spot](21-spot.ko.md) — Spot — room·stage·zone과 timer
    - [22-actor](22-actor.ko.md) — Actor — 활성화와 상태 소유
    - [23-stream](23-stream.ko.md) — STREAM — 외부 client를 받는 endpoint
    - [24-actor-session](24-actor-session.ko.md) — Session과 Actor 연결 — client push
    - [25-location](25-location.ko.md) — Location — 자동 연결과 운영 조회
    - [26-monitoring](26-monitoring.ko.md) — 모니터링 — 상태 관측과 진단

    **동작 원리**

    - [30-channel-patterns](30-channel-patterns.ko.md) — Channel 동작 원리
    - [31-handler-dispatch](31-handler-dispatch.ko.md) — Handler와 메시지 처리
    - [32-execution-model](32-execution-model.ko.md) — 실행 모델
    - [33-backpressure](33-backpressure.ko.md) — Backpressure — 처리보다 도착이 빠를 때
    - [34-activation-lifetime](34-activation-lifetime.ko.md) — 활성화와 수명
    - [35-actor-membership](35-actor-membership.ko.md) — Actor membership
    - [36-timer-worker](36-timer-worker.ko.md) — Timer와 worker
    - [37-relocation](37-relocation.ko.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.ko.md) — STREAM의 동작 원리
    - [39-session-binding](39-session-binding.ko.md) — Session 묶음의 동작 원리

    **운영과 확인**

    - [12-operations](12-operations.ko.md) — 운영 — 배포와 장애 대응
    - [14-samples](14-samples.ko.md) — 실행되는 샘플로 확인하기
    - [15-e2e-testing](15-e2e-testing.ko.md) — e2e 테스트
    - [16-options](../../../java/guide/server/16-options.ko.md) — 옵션 목록과 기본값
    - [공통 샘플](../../../common/sample/README.ko.md) — 대표 업무 시나리오와 검증 기준

    ---

=== "Kotlin"

    - [퀵스타트](../../../kotlin/quickstart.ko.md) — 설치부터 첫 동작 확인까지
    - [핵심 개념](03-concepts.ko.md) — channel, 역할, DI

    **기능별 가이드**

    - [20-channel-messaging](20-channel-messaging.ko.md) — Channel 메시징 — request·send·pub/sub
    - [21-spot](21-spot.ko.md) — Spot — room·stage·zone과 timer
    - [22-actor](22-actor.ko.md) — Actor — 활성화와 상태 소유
    - [23-stream](23-stream.ko.md) — STREAM — 외부 client를 받는 endpoint
    - [24-actor-session](24-actor-session.ko.md) — Session과 Actor 연결 — client push
    - [25-location](25-location.ko.md) — Location — 자동 연결과 운영 조회
    - [26-monitoring](26-monitoring.ko.md) — 모니터링 — 상태 관측과 진단

    **동작 원리**

    - [30-channel-patterns](30-channel-patterns.ko.md) — Channel 동작 원리
    - [31-handler-dispatch](31-handler-dispatch.ko.md) — Handler와 메시지 처리
    - [32-execution-model](32-execution-model.ko.md) — 실행 모델
    - [33-backpressure](33-backpressure.ko.md) — Backpressure — 처리보다 도착이 빠를 때
    - [34-activation-lifetime](34-activation-lifetime.ko.md) — 활성화와 수명
    - [35-actor-membership](35-actor-membership.ko.md) — Actor membership
    - [36-timer-worker](36-timer-worker.ko.md) — Timer와 worker
    - [37-relocation](37-relocation.ko.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.ko.md) — STREAM의 동작 원리
    - [39-session-binding](39-session-binding.ko.md) — Session 묶음의 동작 원리

    **운영과 확인**

    - [12-operations](12-operations.ko.md) — 운영 — 배포와 장애 대응
    - [14-samples](14-samples.ko.md) — 실행되는 샘플로 확인하기
    - [15-e2e-testing](15-e2e-testing.ko.md) — e2e 테스트
    - [공통 샘플](../../../common/sample/README.ko.md) — 대표 업무 시나리오와 검증 기준

    ---

=== "Node/TypeScript"

    - [퀵스타트](../../../node/quickstart.ko.md) — 설치부터 첫 동작 확인까지
    - [핵심 개념](03-concepts.ko.md) — channel, 역할, DI

    **기능별 가이드**

    - [20-channel-messaging](20-channel-messaging.ko.md) — Channel 메시징 — request·send·pub/sub
    - [21-spot](21-spot.ko.md) — Spot — room·stage·zone과 timer
    - [22-actor](22-actor.ko.md) — Actor — 활성화와 상태 소유
    - [23-stream](23-stream.ko.md) — STREAM — 외부 client를 받는 endpoint
    - [24-actor-session](24-actor-session.ko.md) — Session과 Actor 연결 — client push
    - [25-location](25-location.ko.md) — Location — 자동 연결과 운영 조회
    - [26-monitoring](26-monitoring.ko.md) — 모니터링 — 상태 관측과 진단

    **동작 원리**

    - [30-channel-patterns](30-channel-patterns.ko.md) — Channel 동작 원리
    - [31-handler-dispatch](31-handler-dispatch.ko.md) — Handler와 메시지 처리
    - [32-execution-model](32-execution-model.ko.md) — 실행 모델
    - [33-backpressure](33-backpressure.ko.md) — Backpressure — 처리보다 도착이 빠를 때
    - [34-activation-lifetime](34-activation-lifetime.ko.md) — 활성화와 수명
    - [35-actor-membership](35-actor-membership.ko.md) — Actor membership
    - [36-timer-worker](36-timer-worker.ko.md) — Timer와 worker
    - [37-relocation](37-relocation.ko.md) — Relocation
    - [38-stream-boundary](38-stream-boundary.ko.md) — STREAM의 동작 원리
    - [39-session-binding](39-session-binding.ko.md) — Session 묶음의 동작 원리

    **운영과 확인**

    - [12-operations](12-operations.ko.md) — 운영 — 배포와 장애 대응
    - [14-samples](14-samples.ko.md) — 실행되는 샘플로 확인하기
    - [15-e2e-testing](15-e2e-testing.ko.md) — e2e 테스트
    - [16-options](../../../node/guide/server/16-options.ko.md) — 옵션 목록과 기본값
    - [공통 샘플](../../../common/sample/README.ko.md) — 대표 업무 시나리오와 검증 기준

    ---

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}function a(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(a,t);});window.addEventListener("resize",function(){setTimeout(a,150);});})();
</script>
