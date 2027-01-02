---
title: "가이드 홈 · C#/.NET"
---

# ZLink Framework .NET — 사용 가이드

<!-- language-switch:start -->
다른 언어로 보기 — [C++](../../../cpp/guide/server/README.ko.md) · **C#/.NET** · [Java](../../../java/guide/server/README.ko.md) · [Kotlin](../../../kotlin/guide/server/README.ko.md) · [Node/TypeScript](../../../node/guide/server/README.ko.md)
{ .zlink-langswitch }
<!-- language-switch:end -->

**실시간 메시징이 중요한 서버 시스템**을 여러 프로세스로 나눠 만드는 `.NET`
애플리케이션 프레임워크다. `ASP.NET Core` 위에 그대로 들어가므로 별도 런타임으로 옮겨갈
필요가 없다.

접속, 방, API를 한 프로세스에서 실행할 때는 기본 패키지의 메모리 저장소 `ZLinkInMemoryLocationStore`를 등록한다. 종료하면 위치 기록이 사라진다. 이 구성으로 두 대를 실행하면 각자 다른 게임 서버가 된다.

여러 대가 같은 게임을 처리하려면 역할별로 프로세스를 나누고 각 프로세스에 같은 etcd 클러스터와 같은 네임스페이스를 지정한다. 그래야 어느 프로세스에서든 같은 ID로 방과 플레이어의 현재 위치를 찾을 수 있다. 자동 장애 전환이 필요하면 서로 다른 컴퓨터에 띄운 Location 서버 세 대를 클러스터 하나로 묶고 앱에 세 주소를 모두 등록한다.

RouteMesh 채널로 API를 호출하는 게임을 한 프로세스로 합칠 때는 API 처리기를 같은 프로세스에 등록하고 기존 원격 API용 클라이언트 등록을 같은 채널의 서버 등록으로 바꾼다.

크기 상한, 필요한 저장소와 앱이 직접 하는 일은 [기능별 상한과 보장 범위](04-capabilities.ko.md)에 모아 두었다.
[Store 설정](25-location.ko.md#store-setup)과 [단일 프로세스 채팅 서버](#single-process-chat)에 등록 예가 있다.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
```

handler 하나를 등록하면 메시지 디코딩·routing·인코딩은 framework가 처리한다.

---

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

```csharp
--8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:channel-request-call"
```

받는 쪽이다.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Channel/GetPlayerProfileHandler.cs:channel-request-handler"
```

request-reply 외에 fanout(pub/sub)과 route mesh(주소 라우팅) 패턴도 제공한다.
[Channel 메시징 →](20-channel-messaging.ko.md)

---

### Spot — 상태 단위를 lock 없이 관리

Spot은 게임 room, 지원 대화, 주문 처리 단위처럼 **상태 영역 하나**와 그 참가자를 묶는
실행 단위다. 한 Spot 안에서 일어나는 일 — 참가자 packet, timer, 입장과 퇴장 — 은 모두
**직렬로** 처리된다. lock 없이 상태에 접근하며, 비동기 처리를 사용해도 같은 Spot에 두
요청이 겹치지 않는다.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Spots/GameRoom.cs:spot-class"
```

배정을 담당하는 entry spot(node마다 하나)과 상태 본체인 room spot(단위마다 하나)으로
나뉜다. 주기 작업은 timer로 등록한다.
[Spot →](21-spot.ko.md)

---

### STREAM과 Actor — client 실시간 연결

client의 실시간 양방향 연결을 **STREAM**이라 하고, 연결 하나를 대표하는 서버 쪽 객체가
**Actor**다. client가 접속하면 session이 Actor를 만들고, Actor는 Spot에 입장해 상태 처리에
참가한다.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Sessions/GameSession.cs:session-actor-relay"
```

client 쪽 접속은 별도 산출물인 stream connector가 담당한다.
[STREAM →](23-stream.ko.md) · [Session과 Actor 연결 →](24-actor-session.ko.md)

---

### Location — endpoint를 코드에 적지 않는다

같은 역할의 서버 여러 대가 떠 있을 때 어느 쪽으로 연결할지 주소를 코드에 적지 않는다.
공용 location store가 주소를 관리하고, 각 서버는 id로 지금 있는 node를 조회한다.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:location-store"
```

[Location →](25-location.ko.md)

---

### `ASP.NET Core`가 제공하는 것

DI container, configuration, HTTP endpoint, logging은 `ASP.NET Core`의 것을 그대로 사용한다.
ZLink Framework는 그 위에 handler와 mesh를 등록하므로, 같은 프로세스 안에서 REST
endpoint와 실시간 연결이 함께 동작한다.

---

## 설치형 채팅 서버

### 단일 프로세스 채팅 서버 {#single-process-chat}

설치형 채팅 서버는 ASP.NET Core host 하나에서 session·play·api 역할을 함께 실행할 수 있다.
STREAM session이 연결을 받고, Object Server가 대화 Spot과 기기 Actor를 호스팅한다.
ASP.NET Core는 같은 host에서 HTTP endpoint를 제공한다.
역할별로 프로세스를 늘리는 배치는 [개념 가이드 §10.7](03-concepts.ko.md#107-역할-분리--작게-시작해도-스케일아웃할-수-있게)을 참고한다.
다음 등록에서 session·Spot·Actor와 factory는 앱이 정의하는 타입이다. `ConversationSpot`이 대화 Spot이고 `DeviceActor`가 기기 Actor다.

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddZLinkFramework(options =>
{
    options.AddLocationStore(new ZLinkInMemoryLocationStore());

    var objects = options.AddRouteMesh("chat")
        .Listen("tcp://127.0.0.1:7201")
        .Objects().Server();
    objects.AddEntrySpot<ChatEntrySpot>();
    objects.AddSpotFactory<ConversationSpot>(
        "conversation", factory => factory.DisableRelocation());
    objects.AddActorFactory<DeviceActor, DeviceActorFactory>(
        "device", factory => factory.DisableRelocation());

    options.AddStreamNode("chat-stream")
        .Bind("tcp://127.0.0.1:7301")
        .EnableActorDispatch()
        .AddSession<ChatSession>();
});

var app = builder.Build();
app.MapGet("/ready", (IZLinkFrameworkRuntime runtime) =>
    runtime.Status.IsReady ? Results.Ok() : Results.StatusCode(503));
app.Run();
```

### ASP.NET Core 서비스와 배치의 메시지 제출

같은 host에서 HTTP 서비스나 `BackgroundService`에 `IZLinkSpotClient`와 `IZLinkActorClient`를 주입한다.
Framework가 준비된 뒤 HTTP 요청이나 배치의 실행 문맥에서 대상 ID로 새 호출을 만들고 `Async()`를 기다린다.
서버가 만든 메시지는 `IZLinkActorClient.SendToActor`로 Actor ID를 지정해 제출한다.
클라이언트의 STREAM 요청을 전달할 때는 session dispatch 중에 대상 binding의 `RelayAsync(payload)`를 호출한다.
Relay는 원래 요청의 correlation과 session sequence를 보존하므로 Actor의 reply가 그 클라이언트 요청을 완료한다.

```csharp
public sealed class ChatNotifications(IZLinkSpotClient spots, IZLinkActorClient actors)
{
    public ValueTask SendToConversationAsync<TMessage>(string spotId, TMessage message) =>
        spots.SendToSpot(spotId, message).Async();

    public ValueTask SendToDeviceAsync<TMessage>(string actorId, TMessage message) =>
        actors.SendToActor(actorId, message).Async();
}
```

여러 요청이나 배치가 client를 공유할 때는 호출 빌더를 제출마다 새로 만든다.
Spot·Actor의 mutable 상태는 그 소유 turn에서만 변경한다.
`Async()`로 send 제출을 기다리면 수락 결과를 확인할 수 있다. 처리 결과가 필요하면 request와 reply를 사용한다.

### 채팅 메시지 저장과 확인 응답 {#durable-chat-messages}

채팅에서 저장 완료를 뜻하는 확인 응답(ack)은 메시지 트랜잭션이 커밋된 뒤에 보낸다.
재시도에는 같은 메시지 ID를 사용한다. 업무 DB에서 그 ID의 중복을 막고, 이미 커밋한 ID에는 기존 결과를 돌려준다.

- **Turn 안에서 커밋**. `IZLinkActorContext`에는 `RunIoWorker`가 없으므로 대화 Spot에 `AddActorPacket<THandler, TActor>()`로 등록한 handler에서 저장을 기다린다.
  `HandleAsync(spot, actor, …)`에서 `spot.Context.RunIoWorker(...).Yield(...)`로 DB 커밋을 기다린 뒤 응답한다.
  `Yield()`는 `SpotWide` User Spot과 Instance Spot에서 사용할 수 있고, 아래 Spot-Actor 예제는 `SpotWide` User Spot에 등록한다.
  `Async()`로 기다리면 thread를 반납해도 현재 turn은 유지되므로 `SpotWide`에서는 같은 Spot의 다른 turn이 대기한다.
  `Yield()`는 공유 gate를 반납하므로 다른 Actor, Spot handler와 timer가 진행할 수 있지만, 같은 Actor의 다음 메시지는 재개한 handler가 끝날 때까지 대기한다.
  `Yield()` 전에 현재 turn의 상태를 일관되게 확정하고, 저장에 필요한 값을 불변 사본으로 만든다.
  재개하면 Spot 공유 상태나 다른 Actor의 상태를 다시 확인한 뒤 사용한다.
  한 turn에서 `Yield()`는 한 번만 호출할 수 있다.
- **Turn 밖에서 저장(write-behind)**. Spot은 저장에 필요한 값의 불변 사본을 app의 저장 작업에 넘긴 뒤 turn을 끝낸다.
  접수에 응답한다면 저장 대기 중임을 응답에 표시한다.
  저장 작업은 대화별 기록 순서를 지켜 커밋한다. 커밋 뒤에는 별도의 저장 완료 통지를 보낸다.
  메모리에만 대기 중이던 쓰기는 프로세스 종료로 유실될 수 있으므로, 클라이언트는 완료 통지를 받지 못하면 같은 ID로 다시 제출할 수 있게 한다.

다음 예제의 `PrepareWrite`는 권한을 확인하고 저장에 쓸 불변 입력을 만드는 앱 메서드다.
`CommitAsync`는 그 입력으로 DB 트랜잭션을 커밋하고 저장 결과를 반환하는 앱 메서드다.
`ApplyIfCurrent`는 재개 뒤 현재 상태를 확인하고, 여전히 적용할 수 있는 결과만 Spot 상태에 반영한다.

```csharp
public sealed partial class ConversationSpot
{
    public void Configure() =>
        Context.Handlers.AddActorPacket<CommitChatMessageHandler, DeviceActor>();
}

public sealed class CommitChatMessageHandler(IChatMessageStore store)
    : IZLinkSpotActorRequestHandler<ConversationSpot, DeviceActor, PostMessage, MessageSaved>
{
    public async ValueTask<MessageSaved> HandleAsync(
        ConversationSpot spot,
        DeviceActor actor,
        IZLinkMessageContext context,
        PostMessage request,
        CancellationToken cancellationToken)
    {
        var write = spot.PrepareWrite(actor, request);
        var saved = await spot.Context
            .RunIoWorker(ct => store.CommitAsync(write, ct))
            .Yield(cancellationToken);

        spot.ApplyIfCurrent(write, saved);
        return saved;
    }
}
```

[개념 가이드](03-concepts.ko.md) §10.1의 게임 진행 중 DB 대기 제한과 [§10.9](03-concepts.ko.md#109-핸들러와-실행-순서)의 블로킹 금지는 그대로 적용된다.

### 단기 접속 클라이언트와 여러 기기 {#chat-client-actors}

에이전트 CLI의 작업 상태가 접속보다 오래 필요하면, 인증한 에이전트나 작업의 안정적인 ID로 `GetOrCreate(...).Async()`를 호출한다.
재접속 시 같은 ID로 이 절차를 다시 수행한다.

- `Created`이면 결과의 `ActorRef`를 `BindOrGetAsync`에 전달하고, 대화에 들어가야 하는 Actor에 join 요청을 보낸다.
- `Existing`이면 같은 방식으로 bind하고, 목표 Spot에 아직 속하지 않은 경우에만 join을 요청한다.
- `Rejected`이면 생성이 거절된 것이므로 bind와 join 요청을 생략한다.

Session callback과 HTTP 요청에는 Spot에 직접 join하는 API가 없으므로 Actor에 join을 요청하는 메시지를 보낸다.
Actor handler에서 `actor.Context.JoinSpot(...).Defer()`를 호출하면 Framework가 handler의 정상 종료 뒤에 join을 실행한다.
Join 결과는 Actor의 `OnJoinCompletedAsync`에서 확인한다.
이미 속한 User Spot으로 다시 join하면 `Accepted`로 끝나며 Location Store와 membership은 그대로 유지되고 Spot lifecycle callback은 실행되지 않는다.
같은 Spot이어도 대상을 확인하며, 위치 cache에 대상이 없으면 Location Store 조회가 발생한다.

공개 session API에는 개별 Actor를 unbind하는 메서드가 없다.
작업이 끝났거나 대화에서 나간 Actor를 정리하려면 그 Actor의 handler에서 `JoinEntrySpot().Defer()`로 복귀를 예약한다.
`OnJoinCompletedAsync`의 `Accepted`로 복귀를 확인한 뒤, 복귀한 Entry Spot의 context에서 `DestroyActorAsync(actor)`로 그 Actor를 정리한다.
복귀를 요청한 직후 `IZLinkActorManager.DestroyAsync`를 호출하면 아직 진행 중인 이동과 경쟁할 수 있다.

한 사용자가 여러 기기에서 동시에 접속하면, 사용자 ID와 기기 ID의 조합마다 Actor를 두고 해당 기기의 session을 bind한다.
Actor 하나는 동시에 session 하나에만 bind되므로, 새 binding이 확정되면 같은 Actor의 이전 binding은 무효가 된다.
같은 기기의 session에는 채널별 Actor를 여러 개 bind할 수 있으며, 여러 기기가 공유하는 기록은 대화 ID로 저장한다.
채널별 handle과 기본 Actor는 [Stream Connector의 채팅 연결](../stream-connector/README.ko.md#chat-connection-actors)에서 설명한다.

### 재연결 뒤 대화 기록 복구 {#chat-history-after-reconnect}

서버가 재시작해도 Location Store에 이전 process의 record가 남아 있을 수 있다.
이전 owner lease가 무효여도 record의 조건부 해제가 확정되기 전에는 새 Actor나 Spot을 만들 수 없으며, 이 상태의 생성 요청은 `Unavailable`로 끝난다.
해제 뒤에는 새 `GetOrCreate`로 Actor나 User Spot을 만들고, Instance Spot은 Instance intent를 지정한 새 메시지로 새 `ObjectGeneration`에서 cold activation을 시작할 수 있다.
앱은 업무 DB에 커밋한 데이터로 Actor와 Spot의 앱 상태를 다시 구성한다.

재연결한 클라이언트는 마지막으로 적용한 대화별 연속 순번 `seq` 이후의 기록을 앱에 요청한다.
앱은 순번을 메시지와 같은 트랜잭션에 기록한다. 인증과 bind 뒤에는 요청한 대화의 조회 권한을 확인한다.
클라이언트는 실시간 알림 수신을 먼저 시작하고, 기록을 받는 동안 도착한 알림을 보관한다.
서버는 조회 시작 시점에 커밋이 끝난 연속 범위의 마지막 순번을 정하고, 요청한 `seq`보다 크고 그 순번 이하인 기록을 순서대로 반환한다.
클라이언트는 기록과 알림을 대화 ID와 순번으로 합쳐 중복을 제거하고, 빠진 순번을 조회해 채운 뒤 연속해서 적용한 지점까지 저장한다.
이 기록 조회는 앱이 구현한다. [SupportChat 샘플](52-supportchat.ko.md)은 실시간 relay를 보여 준다.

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

01 · 11 · 13 · 16장은 설치 방법과 표면 이름이 언어마다 달라 `.NET` 전용으로 따로 사용한다.

## 다이어그램 읽는 법

이 가이드의 다이어그램은 같은 시각 언어를 사용한다 — 색이 곧 개념이다.

<iframe class="zlink-diagram" src="/common/diagrams/guide-element-kinds.html"
        title="구성도에 나오는 다섯 가지" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/guide-element-kinds.html" target="_blank">↗ 크게 보기</a></p>

여러 장이 같은 토폴로지를 그리며, 장마다 확대하는 위치만 바뀐다.

## 관련 문서

- `.NET` 문서 진입점: [ZLink Framework for .NET](../../README.ko.md)
- 공개 계약: [.NET 공개 계약](../../../common/spec/server/languages/dotnet/README.ko.md)
- 언어 중립 의미: [공통 스펙](../../../common/README.ko.md)
- client library: [HTTP client](../http-client/README.ko.md) · [Stream connector](../stream-connector/INDEX.ko.md)
