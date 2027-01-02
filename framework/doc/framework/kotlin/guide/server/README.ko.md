---
title: "가이드 홈 · Kotlin"
---

# ZLink Framework Kotlin — 사용 가이드

<!-- language-switch:start -->
다른 언어로 보기 — [C++](../../../cpp/guide/server/README.ko.md) · [C#/.NET](../../../dotnet/guide/server/README.ko.md) · [Java](../../../java/guide/server/README.ko.md) · **Kotlin** · [Node/TypeScript](../../../node/guide/server/README.ko.md)
{ .zlink-langswitch }
<!-- language-switch:end -->

**실시간 메시징이 중요한 서버 시스템**을 여러 프로세스로 나눠 만드는 Kotlin
애플리케이션 프레임워크다. Spring Boot 위에 그대로 들어가므로 별도 런타임으로 옮겨갈
필요가 없다.

```kotlin
--8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
```

handler 하나를 등록하면 메시지 디코딩·routing·인코딩은 framework가 처리한다.

---

## 한 프로세스에서 여러 대로 확장하기

접속, 방, API를 한 프로세스에서 실행할 때는 기본 패키지의 메모리 저장소 `ZLinkInMemoryLocationStore`를 등록한다. 종료하면 위치 기록이 사라진다. 이 구성으로 두 대를 실행하면 각자 다른 게임 서버가 된다.

여러 대가 같은 게임을 처리하려면 역할별로 프로세스를 나누고 각 프로세스에 같은 etcd 클러스터와 같은 네임스페이스를 지정한다. 그래야 어느 프로세스에서든 같은 ID로 방과 플레이어의 현재 위치를 찾을 수 있다. 자동 장애 전환이 필요하면 서로 다른 컴퓨터에 띄운 Location 서버 세 대를 클러스터 하나로 묶고 앱에 세 주소를 모두 등록한다.

RouteMesh 채널로 API를 호출하는 게임을 한 프로세스로 합칠 때는 API 처리기를 같은 프로세스에 등록하고 기존 원격 API용 클라이언트 등록을 같은 채널의 서버 등록으로 바꾼다.

## 적합한 시스템

여러 서버 프로세스가 역할을 나눠 협력하고, 상태 변화를 실시간으로 client에 전달해야
하는 시스템에 맞게 설계됐다.

| 도메인 | 핵심 시나리오 |
|--------|--------------|
| **실시간 게임** | room 생성 → player 입장 → 게임 상태 갱신 → client push |
| **고객 지원 채팅** | 대화 개설 → 상담원 배정 → 메시지 중계 → 대화 상태 push |
| **주문 워크플로** | 주문 접수 → 단계별 처리 → 상태 변경 → client 알림 |
| **배송·배차** | 배차 요청 → 수행자 배정·수락 → 상태 추적 → 실시간 push |

공통 구조는 역할별 서버 프로세스가 typed 메시지로 통신하고, client는 실시간 연결로
상태 변화를 받는 것이다.

session node는 클라이언트 세션을 관리하는 node입니다. play node는 Spot이 있는 node입니다.
Spot은 zone, dungeon instance, table, match 등을 맡습니다. api node는 일반 HTTP 서버처럼
요청을 받아 처리하는 node입니다. 매치메이킹 요청과 Actor 정보 DB 저장·조회가 이에 해당합니다.
play node가 ZLink [ClientServer Channel](../../../common/spec/server/02-channel-transport/03-client-server-channel.ko.md)로 api node를 호출할 때 play node는 Client, api node는 Server 역할을 맡습니다.

<iframe class="zlink-diagram" src="/common/diagrams/guide-topology.html"
        title="역할별 서버가 typed 메시지로 통신하고, client는 STREAM으로 받는다" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/guide-topology.html" target="_blank">↗ 크게 보기</a></p>

---

## 핵심 기능

### Channel 메시징 — 서버 간 typed 요청-응답

channel은 서버 사이의 통신 경로에 붙인 이름이다. 한쪽이 channel 이름으로 요청을 보내면
반대편이 처리해 응답한다. 직렬화(JSON · MessagePack · Protobuf)는 framework가 처리한다.

보내는 쪽이다.

```kotlin
--8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/PlayerEndpoints.kt:channel-request-call"
```

받는 쪽이다.

```kotlin
--8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/channel/GetPlayerProfileHandler.kt:channel-request-handler"
```

request-reply 외에 fanout(pub/sub)과 route mesh(주소 라우팅) 패턴도 제공한다.
[Channel 메시징 →](20-channel-messaging.ko.md)

---

### Spot — 상태 단위를 lock 없이 관리

Spot은 게임 room, 지원 대화, 주문 처리 단위처럼 **상태 영역 하나**와 그 참가자를 묶는
실행 단위다. 한 Spot 안에서 일어나는 일 — 참가자 packet, timer, 입장과 퇴장 — 은 모두
**직렬로** 처리된다. lock 없이 상태에 접근하며, 비동기 처리를 사용해도 같은 Spot에 두
요청이 겹치지 않는다.

```kotlin
--8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/spots/GameRoom.kt:spot-class"
```

배정을 담당하는 entry spot(node마다 하나)과 상태 본체인 room spot(단위마다 하나)으로
나뉜다. 주기 작업은 timer로 등록한다.
[Spot →](21-spot.ko.md)

---

### STREAM과 Actor — client 실시간 연결

client의 실시간 양방향 연결을 **STREAM**이라 하고, 연결 하나를 대표하는 서버 쪽 객체가
**Actor**다. client가 접속하면 session이 Actor를 만들고, Actor는 Spot에 입장해 상태 처리에
참가한다.

```kotlin
--8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/sessions/GameSession.kt:session-actor-relay"
```

client 쪽 접속은 별도 산출물인 stream connector가 담당한다.
[STREAM →](23-stream.ko.md) · [Session과 Actor 연결 →](24-actor-session.ko.md)

---

### Location — endpoint를 코드에 적지 않는다

같은 역할의 서버 여러 대가 떠 있을 때 어느 쪽으로 연결할지 주소를 코드에 적지 않는다.
공용 location store가 주소를 관리하고, 각 서버는 id로 지금 있는 node를 조회한다.

```kotlin
--8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:location-store"
```

[Location →](25-location.ko.md)

---

### Spring Boot가 제공하는 것

DI container, configuration, HTTP endpoint, logging은 Spring Boot의 것을 그대로 사용한다.
ZLink Framework는 그 위에 handler와 mesh를 등록하므로, 같은 프로세스 안에서 REST
endpoint와 실시간 연결이 함께 동작한다.

---

## 목차

| 순서 | 문서 | 내용 |
|----|------|------|
| 1 | [개요](01-overview.ko.md) | 핵심 표면, 계층 구조, topology를 빠르게 파악하기 |
| 2 | [둘러보기](02-tour.ko.md) | MORPG 하나로 기능별 동작을 직접 눌러 보며 확인하기 |
| 3 | [퀵스타트](../../quickstart.ko.md) | 설치, 두 process가 서로 호출하는 최소 project, 첫 실행 점검 |
| 4 | [핵심 개념](03-concepts.ko.md) | channel·Spot·Actor·session이 각각 무엇인가 |
| 5 | [기능별 상한과 보장 범위](04-capabilities.ko.md) | 하려는 일별 시작점, 크기 상한, 필요한 저장소, 보장하는 것 |
| 6 | [Channel 메시징](20-channel-messaging.ko.md) | 이름으로 부르는 경로 — 등록과 호출 |
| 7 | [Spot](21-spot.ko.md) | 여럿이 함께 사용하는 자리를 id로 만들고 부르기 |
| 8 | [Actor](22-actor.ko.md) | 개체 하나를 id로 만들고 부르기 |
| 9 | [STREAM](23-stream.ko.md) | mesh 밖의 client가 연결 하나로 붙기 |
| 10 | [Session과 Actor 연결](24-actor-session.ko.md) | 연결 하나를 Actor 하나에 묶기 |
| 11 | [Location](25-location.ko.md) | id로 지금 있는 node를 조회하기 |
| 12 | [모니터링](26-monitoring.ko.md) | 기능별 가이드 자리 표시 — 본문은 아직 없다 |
| 13 | [실행 모델](32-execution-model.ko.md) | 두 queue, 직렬화 범위, 실행권 |
| 14 | [Backpressure](33-backpressure.ko.md) | 처리보다 도착이 빠를 때와 영향을 주는 옵션 |
| 15 | [활성화와 수명](34-activation-lifetime.ko.md) | 종류별 생성 시점, lifecycle callback, 주입 수명 |
| 16 | [Actor membership](35-actor-membership.ko.md) | Spot 사이 이동, 예약과 상한 |
| 17 | [Timer와 worker](36-timer-worker.ko.md) | 주기 실행, 줄 밖 실행, 실행권 반납 |
| 18 | [Relocation](37-relocation.ko.md) | 옮겨도 남는 것, adapter, 이동 단위 |
| 19 | [Channel 동작 원리](30-channel-patterns.ko.md) | 패턴 차이, 대상 선택, pub/sub, 연결과 discovery |
| 20 | [Handler와 메시지 처리](31-handler-dispatch.ko.md) | 등록 변형, filter, codec, handler 종류 |
| 21 | [STREAM의 동작 원리](38-stream-boundary.ko.md) | 등록 검증, 오류 귀속, 응답 token, 실행 방식 |
| 22 | [Session 묶음의 동작 원리](39-session-binding.ko.md) | 묶는 개수, 경로 갱신, 끊김 통지, 실패 |
| 23 | [운영과 lifecycle](12-operations.ko.md) | 런타임 메트릭, relocate, drain, readiness 연결 |
| 24 | [로그인 버스트와 입장 제한](40-login-admission.ko.md) | backend 처리량에서 인증 동시 수와 대기 상한 정하기 |
| 25 | [Options](16-options.ko.md) | 옵션 목록, 기본값과 바꾸는 시점 |
| 26 | [샘플 고르기](14-samples.ko.md) | 어떤 샘플을 먼저 볼지 고르고 실행하는 방법 |
| 27 | [Bingo 따라 읽기](50-bingo.ko.md) | 인증·매칭·room·timer·multicast·cleanup을 코드 순서로 |
| 28 | [TicTacToe 따라 읽기](51-tictactoe.ko.md) | 수동 연결·수동 등록, 다른 node로의 Actor join |
| 29 | [SupportChat 따라 읽기](52-supportchat.ko.md) | session 하나에 Actor 여럿, metadata relay, idle timer |
| 30 | [DeliveryDispatch 따라 읽기](53-deliverydispatch.ko.md) | one-way send, deadline 기록과 재배정, 고객 push |
| 31 | [ShoppingMall 따라 읽기](54-shoppingmall.ko.md) | owner Instance Spot, replay·다음 단계·expected version |
| 32 | [GameQuest 따라 읽기](55-gamequest.ko.md) | player별 owner, best-effort push와 보정 |
| 33 | [ZoneWorld 따라 읽기](56-zoneworld.ko.md) | capacity placement, 경계 join과 relocation, fanout·관찰 |
| 34 | [E2E 테스트](15-e2e-testing.ko.md) | client library로 시스템 전체를 검증하기 |
| 35 | [주요 타입 사용 색인](13-interface-catalog.ko.md) | 계약 인터페이스를 검증 코드로 색인 |
| 36 | [모니터링](26-monitoring.ko.md) | 재작성 대기 — 상태 snapshot과 진단 |

파일 번호는 언어에 상관없이 같은 장을 가리키는 식별자다. 읽는 순서는 이 표가 정한다.

**Kotlin은 Java 런타임을 그대로 사용한다.** `zlink-framework-kotlin`은 별도 구현이 아니라
coroutine idiom을 추가하는 얇은 레이어다. 그래서 이 가이드는 **Java와 다른 지점만** 사용하고
나머지는 [Java 가이드](../../../java/guide/server/README.ko.md)를 가리킨다.

- **01** — 의존성과 등록 코드 모양이 달라 Kotlin 전용으로 사용한다.
- **11 · 13 · 16** — 표면은 Java와 같고 idiom만 다르다. 차이만 사용하고 나머지는 Java 장을
  가리킨다.

같은 내용을 두 벌로 두지 않는 것이 목적이다. Java 문서가 바뀌면 Kotlin 독자도 같은
문서를 본다.

## 다이어그램 읽는 법

이 가이드의 다이어그램은 같은 시각 언어를 사용한다 — 색이 곧 개념이다.

<iframe class="zlink-diagram" src="/common/diagrams/guide-element-kinds.html"
        title="구성도에 나오는 다섯 가지" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/guide-element-kinds.html" target="_blank">↗ 크게 보기</a></p>

여러 장이 같은 토폴로지를 그리며, 장마다 확대하는 위치만 바뀐다.

## 관련 문서

- 공개 계약: [Kotlin 공개 계약](../../../common/spec/server/languages/kotlin/README.ko.md)
- 언어 중립 의미: [공통 스펙](../../../common/README.ko.md)
- client library: [HTTP client](../http-client/README.ko.md) · [Stream connector](../stream-connector/README.ko.md)
