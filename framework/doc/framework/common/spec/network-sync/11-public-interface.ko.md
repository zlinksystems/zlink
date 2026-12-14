---
title: "공개 인터페이스"
---

[네트워크 동기화 목차](README.ko.md) · [이전: 10. 기법과 적용 범위](10-techniques-and-coverage.ko.md) · [다음: 13. 관심 영역](13-area-of-interest.ko.md)

# 공개 인터페이스

> 이 문서는 게임이 서버 플러그인과 Unity connector에서 직접 쓰는 공개 선언의 시그니처, 호출 시점, 반환, 오류를 정한다. 각 동작의 규칙은 해당 문서가 소유하고, 이 문서는 그 규칙에 접근하는 이름과 모양만 정한다. 관심 영역은 게임이 구현해서 고르는 선택 인터페이스이다(§8). 델타는 없다([기법과 적용 범위 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)). [기법과 적용 범위](10-techniques-and-coverage.ko.md)의 나머지 '필수' 기법은 아직 구현하지 않았다.

> '(제안)' 표시는 아직 구현하지 않은 부분이다. 객체 단위 스냅샷(0.37.0, #6862·#6863)은 이 문서가 먼저 정하고 구현이 따라온다. 그 밖에 표시가 없는 내용은 0.36.0 구현(서버 #6672, Unity client #6711)과 같다. 0.35.x에서 바뀐 점의 목록은 [§12](#12-바뀐-점)에 있다. 재설계안은 Framework를 바꾸지 않는다. 이 문서의 '(확정)'에는 대표님 승인 시각을 근거로 달았다(시각 목록은 [§12](#12-바뀐-점)). 정하지 못한 것은 [§10](#10-미정)에 있다.

## 1. 범위와 이름 공간

- 서버 플러그인의 공개 선언은 이름 공간 `Zlink.NetworkSync.Server`와 `Zlink.NetworkSync.Simulation`에 있다. 이름 공간은 0.35.x와 같다(확정: 07:05 승인, v2 §2.1). 입력 검증 결과 타입(`NetworkSyncActionValidation`, `NetworkSyncActionValidationStatus`)과 정책 열거형 `NetworkSyncLateActionPolicy`는 `Zlink.NetworkSync.Simulation`에 남고, 이 가운데 검증 결과 타입은 공개 타입으로 둔다(§4.2). 새 타입(게임 계약 `INetworkSyncGame`, 입력 뷰 `NetworkSyncStep`, 옵션 `NetworkSyncOptions`, 입력 출처 `NetworkSyncInputSource`, 되감기 계약 `INetworkSyncRewindable`, 객체 캡처 `NetworkSyncObjectWriter<TObject>`·`NetworkSyncObjectId`, 선택 인터페이스 `INetworkSyncInterest`)는 `Zlink.NetworkSync.Server`에 둔다. client의 객체 저장소 `NetworkSyncObjects<TObject>`는 client의 이름 공간 `Zlink.NetworkSync`에 둔다. `NetworkSyncOverloadPolicy`는 공개하지 않는다(§3, 열거형과 설정 속성 모두 internal: `plugins/network-sync/server/Simulation/SimulationSettings.cs:10,35`, #6746).
- Unity connector(client)의 공개 선언은 이름 공간 `Zlink.NetworkSync`에 있다.
- 이 문서에 없는 타입과 멤버(wire packet 클래스, 틱 코어, 시계, 표본 보관 구조, 객체 선택기·조각기)는 공개 인터페이스가 아니다. 게임은 이를 직접 쓰지 않는다. wire는 [wire](../../../../../../plugins/network-sync/protocol/README.md)가 소유한다.
- 코드 예시는 C#이다.

## 2. 서버: 매치 Spot

서버에서 게임이 구현하는 핵심 계약은 `INetworkSyncGame<TInput, TAction, TObject>`이다. 게임은 한 틱을 진행하는 일(`Step`)과 객체를 내놓는 일(`CaptureObjects`)만 정하면 된다. 틱 반복, 시간축, 입력 선택, 객체 선택·조각·삭제 추적, 스냅샷 송신은 플러그인이 맡는다. 이 계약을 Framework Spot에 연결하는 일은 편의 기반 클래스 `NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>`가 대신 하며, 게임은 이 클래스를 상속해 매치 Spot을 만든다. 인터페이스만 직접 구현하는 길은 Framework에 없는 구독점이 필요해 이번 범위에 넣지 않는다(§9).

**핵심 계약**

```csharp
public interface INetworkSyncGame<TInput, TAction, TObject>
{
    // 서버가 틱마다 한 번 부른다. 동기 호출이며 안에서 기다리지 않는다.
    // step은 이 호출 안에서만 유효하다.
    void Step(in NetworkSyncStep<TInput, TAction> step);

    // 스냅샷 기회마다 수신자가 있으면 한 번 부른다. 그 시점에 존재하는 객체를 모두 Put한다.
    // 앞선 기회에 Put한 ID를 빼면 그 객체는 삭제된다.
    void CaptureObjects(NetworkSyncObjectWriter<TObject> writer);

    // 어떤 플레이어의 입력이 없고 유지할 직전 입력도 없을 때 그 틱에 쓸 값이다.
    // 기본은 default(TInput)이다.
    TInput MissingInput(string actorId) => default!;
}

// 게임이 정한 객체 ID. 0을 포함한 아무 값이나 쓸 수 있다.
public readonly record struct NetworkSyncObjectId(uint Value);

public readonly struct NetworkSyncObjectWriter<TObject>
{
    // 존재하는 객체 하나를 내놓는다. priority는 보내는 빈도의 상대 값이며 기본 1이다.
    public void Put(NetworkSyncObjectId id, TObject value);
    public void Put(NetworkSyncObjectId id, TObject value, float priority);
}
```

**기반 클래스**

```csharp
public abstract class NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>
    : IZLinkSpot<TActor>, INetworkSyncGame<TInput, TAction, TObject>
    where TSpot : NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>
    where TActor : class, IZLinkActor
{
    protected NetworkSyncSpot(IZLinkSpotContext context, ILogger logger);

    public IZLinkSpotContext Context { get; }

    // 옵션. 게임이 재정의한다. §3
    protected virtual NetworkSyncOptions Options => new();

    // Framework Spot의 이름 그대로 게임이 재정의한다. 기반 클래스가 내부 처리를 한 뒤 부른다.
    protected virtual void Configure();
    protected virtual ValueTask OnInitializeAsync(CancellationToken ct);
    protected abstract ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken ct);
    protected virtual ValueTask OnJoinedActorAsync(TActor actor, CancellationToken ct);
    protected virtual ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct);
    protected virtual ValueTask OnDisconnectActorAsync(TActor actor, CancellationToken ct);
    protected virtual ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct);

    // INetworkSyncGame
    public abstract void Step(in NetworkSyncStep<TInput, TAction> step);
    public abstract void CaptureObjects(NetworkSyncObjectWriter<TObject> writer);
    public virtual TInput MissingInput(string actorId);
}
```

- 타입 인자: `TSpot`은 게임이 상속해 만든 Spot 자신이고, `TActor`는 게임의 Actor 타입이며, `TInput`은 매 틱 보내는 입력, `TAction`은 일회성 행동, `TObject`는 객체 하나의 값이다. 점수판 같은 전역 상태도 게임이 정한 고정 ID의 객체로 표현한다. 세 타입은 Framework의 코덱(옵션 `Codec`, §3)으로 직렬화된다. JSON 외에 Protobuf·MessagePack도 쓸 수 있다(`Codec` 참고). `TSpot`을 남기는 이유는 Framework가 timer handler 같은 Spot 연결의 타입이 Spot의 실제 타입과 정확히 같아야 한다고 검사하기 때문이다(`framework/languages/dotnet/src/Zlink.Framework/Runtime/Spots/ZLinkSpotDescriptorFactory.cs:223,261`, origin/main 기준).
- 기반 클래스가 대신 하는 일: `network-sync-tick` timer 등록, 입력·ping handler 등록, 멤버십 관찰, 스냅샷 수신자의 생성과 정리, 입력 패킷을 Spot으로 넘기는 연결. 이 일을 위한 두 번째 생명주기 어휘는 없다. 게임은 Framework Spot의 이름(`Configure`, `OnInitializeAsync`, `OnActorJoinAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`, `OnDisconnectActorAsync`, `OnClosingAsync`)을 재정의하고, 기반 클래스가 자기 처리를 한 뒤 그 virtual을 부른다(확정: 07:05 승인, v2 §2.2. 구현에서 이 호출 순서가 Framework와 맞지 않으면 호출 순서만 바꾸고 이름은 유지한다. 0.35.x에서는 `ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, `OnMatchClosingAsync`였다).
- 등록: 매치 Spot은 SpotWide 실행 방식으로 등록하고 재배치를 꺼야 한다. 플러그인은 이를 검사하지 않는다([틱 루프 §5](04-tick-loop.ko.md#5-spot-등록)). 게임의 session handler가 `NetworkSyncSession.TryRelayAsync`를 부르는 것도 0.35.x와 같다(§5).
- 코덱 등록: network-sync를 쓰는 서버 host는 Framework 설정에서 `options.Codecs.Use(new NetworkSyncWireCodec())`를 한 번 부른다(이름 공간 `Zlink.NetworkSync.Server`). 스냅샷 봉투(`NetworkSyncObjectsV2`)를 base64 없이 이진 그대로 보내기 위한 등록이며, Codec 레지스트리는 런타임 시작 때 고정되어 Spot이 대신 등록할 수 없다. 빠지면 첫 스냅샷 송신(수신자가 하나 이상일 때)에서 `InvalidOperationException`("NetworkSyncWireCodec is not registered")이 나고 틱 처리 오류 규칙(§2.1, Spot 닫기)을 따른다. Spot의 공개 Context에는 코덱 등록 조회가 없어 구성 단계에서는 알 수 없다. `Codec`을 Protobuf·MessagePack으로 쓸 때 그 Framework 코덱을 host에 등록하는 것과 같은 자리이다(§3).
- 생성자는 Framework가 넘기는 `IZLinkSpotContext`와 로거를 받는다. `Context`로 Spot의 식별자(`SpotId`)와 timer, handler 등록, 닫기를 쓴다. `SpotId`가 wire의 `match_id`이다.

### 2.1 callback 호출 시점과 계약

모든 callback은 Spot의 handler 큐에서 한 번에 하나씩 실행된다. callback 안에서 게임 상태를 바꿔도 된다.

- `Configure()`: Spot 구성 단계에서 기반 클래스가 입력·ping handler를 등록하고 `Options`를 읽어 검사한 직후 한 번 불린다. 기본 구현은 아무것도 하지 않는다. 게임이 자기 handler를 등록할 때 쓴다. 예외는 그대로 전달된다. 0.35.x에서는 `ConfigureMatch(match)`였고 옵션과 `RewindHistory` 등록을 여기서 했다.
- `OnInitializeAsync(ct)`: 기반 클래스의 handler 등록과 옵션 검사, `Configure` 뒤, 매치 시간축을 만들고 timer를 등록하기 전에 한 번 불린다. 기본 구현은 즉시 끝난다. (확정: PM 판정 2026-12-07)
- `OnActorJoinAsync(actorId, request, ct)`: 플레이어의 입장 요청마다 불린다. `ZLinkSpotActorJoinResult.Accept()` 또는 `Reject()`를 돌려준다. 이 callback은 반드시 구현해야 한다(`abstract`). (확정: PM 판정 2026-12-07)
- `OnJoinedActorAsync(actor, ct)`: 입장이 받아들여져 플레이어가 매치에 들어간 뒤 불린다.
- `OnLeaveActorAsync(actor, ct)`: 플레이어가 매치에서 나간 뒤 불린다. 서버는 그 플레이어의 입력 기록과 스냅샷 수신 상태를 지운다([재접속 §3](08-reconnect.ko.md#3-매치에서-나갔다-다시-들어올-때)).
- `OnDisconnectActorAsync(actor, ct)`: Framework가 플레이어의 연결이 닫혔다고 알릴 때 불린다. 같은 Actor에 새 연결이 먼저 연결되면 옛 연결의 끊김은 불리지 않는다. 플레이어를 일시정지하거나 제거하는 시간 정책은 게임이 이 안에서 정한다. 플러그인은 timer를 두지 않는다([재접속 §1](08-reconnect.ko.md#1-끊기는-동안)).
- `OnClosingAsync(context, ct)`: Spot이 닫힐 때 불린다. 서버는 이 callback 전에 모든 수신자를 정리한다.
- `MissingInput(actorId)`: 어떤 플레이어의 입력이 없고 유지할 직전 입력도 없을 때 그 틱의 입력으로 쓸 값을 돌려준다. 구현하지 않아도 되며, 구현하지 않으면 `default(TInput)`을 돌려준다. 플레이어마다 다른 값(AI 대리 입력 등)이 필요할 때만 재정의한다. 규칙은 [입력과 스냅샷 §3](05-input-and-snapshot.ko.md#3-틱에-쓰는-입력-정하기)이 소유한다.
- `Step(in step)`: 시뮬레이션 틱 하나를 실행한다. 동기 호출이며 안에서 기다리지 않는다([틱 루프 §4](04-tick-loop.ko.md#4-시뮬레이션-호출)). `step`은 이 호출 안에서만 유효하며 다른 곳에 저장하지 않는다(§4).
- `CaptureObjects(writer)`: 스냅샷 기회마다 수신자가 하나 이상이면 권위 상태에서 한 번 불린다. 그 시점에 존재하는 객체를 모두 `Put`한다. 앞선 기회에 `Put`한 ID가 없으면 그 객체는 삭제된다. `Put`한 값은 플러그인이 보관하는 동안 바뀌지 않는 불변 값이어야 한다. 같은 기회에 같은 ID를 두 번 `Put`하거나, 삭제 송신이 끝나기 전에 같은 ID를 다시 쓰거나, 값 인코딩이 60 KiB를 넘으면 `ArgumentException`이다. 한 기회에 `Put`이 `MaxObjects`(16,384)를 넘으면 `InvalidOperationException`, priority가 0보다 큰 유한 값이 아니면 `ArgumentOutOfRangeException`이다. 규칙은 [입력과 스냅샷 §4](05-input-and-snapshot.ko.md#4-스냅샷)가 소유한다. 0.36.0의 `TState Capture()`와 그 구성 단계 검사는 없다(§12).
- 오류: `Step`, `CaptureObjects`, `Select`(§8) 같은 틱 처리 중 처리되지 않은 예외가 나면 서버는 Spot 닫기를 요청하고 예외를 다시 던진다. 닫기가 끝나기를 기다리지 않는다([틱 루프 §1](04-tick-loop.ko.md#1-틱-번호의-소유)).

## 3. 서버: 매치 옵션

게임은 `NetworkSyncSpot`의 `Options`를 재정의해 매치 옵션을 정한다. 옵션 하나마다 메서드를 부르던 방식을 없애고 값을 옵션 객체 `NetworkSyncOptions` 하나로 모은다. 옵션을 정하는 방법은 이것 하나뿐이다. 재정의하지 않으면 모든 옵션이 기본값이다.

```csharp
protected virtual NetworkSyncOptions Options => new();

public sealed record NetworkSyncOptions
{
    public int TickRate { get; init; } = 30;
    public int SnapshotRate { get; init; } = 20;
    public TimeSpan InputHold { get; init; } = TimeSpan.FromMilliseconds(150);
    public NetworkSyncLateActionPolicy LateAction { get; init; } = NetworkSyncLateActionPolicy.Drop;
    public NetworkSyncRewindFailurePolicy RewindFailure { get; init; } = NetworkSyncRewindFailurePolicy.Current;
    public string Codec { get; init; } = "application/json";
    public int SnapshotFragments { get; init; } = 4;
}

public enum NetworkSyncRewindFailurePolicy { Reject, Current, Clamp }
```

**옵션**
- `TickRate`: 초당 틱 수. 기본 30. 0보다 크고 1,000,000 이하이며 시계 주파수 이하여야 한다.
- `SnapshotRate`: 초당 스냅샷 수. 기본 20. 0보다 크고 `TickRate` 이하여야 한다.
- `InputHold`: 입력이 끊겼을 때 직전 입력을 유지할 시간. 기본 150밀리초. 0 이상이어야 한다. 서버는 `⌈InputHold / 틱 하나의 길이⌉` 틱까지 유지한다. 규칙은 [입력과 스냅샷 §3](05-input-and-snapshot.ko.md#3-틱에-쓰는-입력-정하기)이 소유한다.
- `LateAction`: 목표 틱이 지난 뒤 도착한 일회성 행동의 정책. 값은 `Drop`, `NextTick`이고 기본은 `Drop`이다. [과부하와 늦은 행동 §2](09-overload-and-late-actions.ko.md#2-늦은-일회성-행동)가 소유한다.
- `RewindFailure`: 행동의 보기 시각 검증이 실패했을 때의 정책. 값은 `Reject`, `Current`, `Clamp`이고 기본은 `Current`이다. 값의 뜻은 [지연 보상](07-lag-compensation.ko.md)이 소유한다. 되감기 계약(`INetworkSyncRewindable`)을 구현한 게임에만 뜻이 있다.
- `SnapshotFragments`: 스냅샷 기회마다 한 수신자에게 보내는 정기 조각의 예산 K이다. 기본 4. 1 이상 255 이하여야 한다(채널 `1 + k`가 255를 넘지 않음). 정기 조각 k는 비신뢰 채널 `1 + k`를 쓴다([입력과 스냅샷 §4.1·4.2](05-input-and-snapshot.ko.md#41-객체-선택기)).
- `Codec`: `TInput`, `TAction`, `TObject`를 직렬화할 Framework 코덱의 콘텐츠 타입 문자열이다. 기본은 JSON(`application/json`)이다. 받는 값은 Framework 기본 코덱의 고정 3개(`application/json`, `application/x-protobuf`, `application/x-msgpack`, 대소문자 무시)이고 그 밖은 구성 단계에서 `ArgumentException`이다(`NetworkSyncPayloadCodec.Resolve`). JSON·Protobuf·MessagePack을 지원한다(확정: 07:53 코덱 지원, 구현: 대표님 2026-12-08 11:45 "같이 진행해", #6746). Protobuf·MessagePack일 때 입력·행동·ping 패킷의 STREAM 코덱은 그대로 JSON이고, 게임 소유 `input`과 행동 `payload`만 그 코덱의 바이트를 padding된 base64 문자열로 담으며 Input에 선택 필드 `payload_codec`(콘텐츠 타입, 표준 소문자)을 붙인다. 스냅샷(`NetworkSyncObjectsV2`)은 이진 봉투이므로 객체 값을 코덱 바이트 그대로 담고(base64 없음) 코덱은 봉투에 적는다([wire](../../../../../../plugins/network-sync/protocol/README.md)). 서버에서 Framework가 입력의 JSON 봉투를 디코드하지 못하면 dispatch 오류(`PayloadDecodeFailed`)로 보고한다. 플러그인은 `payload_codec`이 설정 코덱과 다르거나 게임 값을 디코드하지 못하면 그 패킷만 버리고 연결을 유지한다. 이진 게임 값의 `null`도 디코드 오류에 포함된다. 서버 플러그인은 `ILogger`로 경고한다. Unity client는 Unity Console에 경고를 기록한다(Unity 밖의 managed 빌드에서는 `Trace.TraceWarning`을 사용한다). Unity client는 수신한 스냅샷의 봉투 오류도 같은 경고로 보고한다. 서버는 수신자마다, Unity client는 연결마다 첫 폐기를 경고한다. 이후에는 직전 경고에서 5초 이상 지난 뒤 처음 폐기할 때 그 폐기를 포함한 누적 건수를 경고한다. Unity client는 connector의 `PayloadCodec`이 Framework Protobuf·MessagePack 등록 코덱이면 그 코덱을 쓴다. wire 정의는 `plugins/network-sync/protocol/README.md`와 `wire-v2.json`이다.
- 읽는 시점: 서버는 구성 단계에서 `Options`를 한 번만 읽고 값 전체를 검사한다. 읽은 뒤에 `Options`가 돌려주는 값이 바뀌어도 반영하지 않는다. 정의되지 않은 열거형 값이거나 범위를 벗어나면 `ArgumentOutOfRangeException`이고, 같은 예외를 Spot 구성 밖으로 전달한다. `Options`가 `null`을 돌려주면 `ArgumentNullException`이다.
- 옵션을 하나씩 한 번만 설정하는 규칙과 builder는 없다.
- 옵션 객체는 `Options`를 구성 단계에서 한 번 읽어 쓴다. `Options`는 Spot이 재정의해 정한다(확정: 07:52 추천 결정).

**공개하지 않는 값**
- `WakeupBudget`(틱 하나 길이의 절반), `MaxInterpolationDelay`(스냅샷 간격의 세 배, `3 / 초당 스냅샷 수`초), `OverloadPolicy`(`Resync` 하나)는 내부 값이며 게임이 바꾸지 못한다. 값이 하나뿐이거나 내부 구현에 묶여 있어 게임이 고를 것이 없기 때문이다. 0.35.x에서 이 값을 쓰던 호출은 없어졌다(§12).

**되감기 기록**
- 지연 보상을 쓰려는 게임은 매치 Spot에서 `INetworkSyncRewindable<TRewind>`도 구현한다. 서버는 시뮬레이션 틱 하나를 실행한 직후 `CaptureRewind()`를 불러 그 틱의 기록을 남긴다. 돌려주는 값은 이후 바뀌지 않는 불변 값이어야 한다. 기록은 틱 번호로 색인한 고정 크기 링이고, 시간축을 다시 맞추면 비워진다([지연 보상](07-lag-compensation.ko.md)).
- `TRewind`는 서버가 구성 단계에서 Spot이 구현한 `INetworkSyncRewindable<T>`의 `T`를 읽어 정한다(확정: 07:52 추천 결정). 행동의 `TryGetRewound<T>`에서 `T`가 이 값과 다르면 호출할 때 `InvalidOperationException`을 던진다(확정: PM 판정 2026-12-07). 한 Spot이 `INetworkSyncRewindable`을 서로 다른 `T`로 둘 이상 구현하는 경우는 미정이다(§10).
- 한 Spot이 `INetworkSyncRewindable<T>`를 서로 다른 `T`로 둘 이상 구현하면 구성 단계에서 `InvalidOperationException`이다(`NetworkSyncSpot.cs:151-152`, 확정: PM 판정 2026-12-08).
- 구현하지 않은 게임은 기록을 남기지 않고 `TryGetRewound`가 항상 `false`이다.

```csharp
public interface INetworkSyncRewindable<TRewind>
{
    TRewind CaptureRewind();
}
```

## 4. 서버: 틱 입력과 지연 보상 조회

### 4.1 틱 입력

`Step`이 받는 `NetworkSyncStep<TInput, TAction>`은 한 틱의 시간과 플레이어별 입력의 읽기 전용 뷰이다. `ref struct`이므로 `Step` 호출 밖에 보관할 수 없다.

```csharp
public readonly ref struct NetworkSyncStep<TInput, TAction>
{
    public long Epoch { get; }
    public long Tick { get; }
    public TimeSpan DeltaTime { get; }
    public ReadOnlySpan<NetworkSyncPlayerInput<TInput, TAction>> Players { get; }
}

public readonly struct NetworkSyncPlayerInput<TInput, TAction>
{
    public string ActorId { get; }
    public TInput Input { get; }
    public long? LastAppliedInputTick { get; }
    public NetworkSyncInputSource Source { get; }
    public ReadOnlySpan<NetworkSyncAction<TAction>> Actions { get; }
}

public enum NetworkSyncInputSource { Received, Held, Missing }

public readonly struct NetworkSyncAction<TAction>
{
    public ulong Id { get; }
    public TAction Payload { get; }
    public NetworkSyncActionValidation? Validation { get; }
    public bool TryGetRewound<TRewind>(out NetworkSyncRewindFrame<TRewind> frame);
}
```

- `Epoch`는 시간축 번호이고 `Tick`은 서버가 센 틱 번호이다. 플레이어별 `LastAppliedInputTick`은 그 플레이어의 입력이 마지막으로 적용된 틱이며 아직 없으면 `null`이다(확정: 07:52 추천 결정).
- `Players`와 각 플레이어의 `Actions` span은 `Step` 호출 안에서만 유효하다. 호출 뒤 보관할 복사본이 필요하면 게임이 만든다(확정: PM 판정 2026-12-07). `Players`는 이 틱에 입력을 정한 플레이어들이다. `ReadOnlySpan`의 원소로 쓰려면 원소 타입이 `ref struct`일 수 없으므로 `NetworkSyncPlayerInput`을 `readonly struct`로 두고 `Players`는 `ReadOnlySpan`으로 둔다(확정: 07:52 추천 결정. v2 문서는 `NetworkSyncPlayerInput`을 `ref struct`로 두었다).
- `DeltaTime`은 틱 하나의 길이이며 `1 / TickRate`초를 100나노초 단위로 내림한 값이다(확정: PM 판정 2026-12-07). 게임은 이것으로 이동량을 계산하고 `TickRate`를 따로 알 필요가 없다.
- `Input`은 이 틱에 받은 입력, 직전 입력을 유지한 값, `MissingInput`이 만든 값 중 하나이다. 어느 쪽인지는 `Source`(`Received`, `Held`, `Missing`)가 알려 준다. wire의 `used_fallback_input`은 `Held`와 `Missing`일 때 참이다. 규칙은 [입력과 스냅샷 §3](05-input-and-snapshot.ko.md#3-틱에-쓰는-입력-정하기)이 소유한다.
- `Actions`의 `Id`는 client가 붙인 `action_id`이다. `Validation`은 보기 시각(`view`)이 없는 행동이면 `null`이고, 있으면 서버의 검증 결과이다. 보기 시각을 실은 행동의 되감기 조회는 §4.2의 `TryGetRewound`로 한다.

### 4.2 지연 보상 조회

```csharp
public readonly record struct NetworkSyncRewindFrame<TRewind>(
    long FromTick, TRewind From, long ToTick, TRewind To, double Fraction);
```

- `action.TryGetRewound<TRewind>(out frame)`는 `TRewind`가 구성된 rewind 타입과 다르면 호출 시 `InvalidOperationException`을 던진다(확정: PM 판정 2026-12-07). 행동이 보기 시각을 실었고, 서버의 검증 결과가 받아들임(`Accepted`) 또는 보정(`Clamped`)이며, 그 `FromTick`과 `ToTick`의 기록이 모두 남아 있을 때만 `true`를 돌려주고 `frame`에 두 기록과 비율을 채운다. 그 밖의 조건을 만족하지 않으면(보기 시각이 없음, `Rejected`, `Current`, 되감기 계약을 구현하지 않음, 기록이 밀려남) `false`이고 `frame`은 기본값이다. 검증이 실패했을 때 어떻게 할지는 옵션 `RewindFailure`가 정한다. 결정 규칙은 [지연 보상](07-lag-compensation.ko.md)이 소유한다.
- `NetworkSyncActionValidation`(`Status`, `FromTick`, `ToTick`, `Fraction`)은 공개 타입이고 `NetworkSyncAction.Validation`으로 노출한다(확정: 07:52 추천 결정). `TryGetRewound`가 `false`일 때 게임은 `Validation`의 `Status`로 `Rejected`와 `Current`를 구분한다. 관계는 이렇다. `Validation`은 서버가 내린 판정이고 `TryGetRewound`는 그 판정에 기록 조회를 합친 편의 호출이다. `Validation.Status`가 `Accepted`·`Clamped`여도 기록이 밀려났으면 `TryGetRewound`는 `false`이고, 이때 `Validation`은 그대로 남는다. `Validation`이 `null`이면 보기 시각이 없는 행동이다.

## 5. 서버: session 연결

```csharp
public static class NetworkSyncSession
{
    public static ValueTask<bool> TryRelayAsync(
        ZLinkSessionDispatchContext dispatch, ZLinkMessage payload, IZLinkSessionActor? actor);
}
```

- 게임의 session handler는 패킷을 받을 때마다 `TryRelayAsync`를 먼저 부른다. `actor`는 게임이 고른, 인증된 현재 바인딩의 Actor이다. Framework를 바꾸지 않으므로 이 호출은 재설계안에서도 게임이 한다.
- 반환이 `true`이면 network sync의 패킷이므로 게임은 그 패킷을 더 처리하지 않는다. `false`이면 network sync의 패킷이 아니므로 게임이 처리한다.
- 패킷 이름이 `NetworkSyncInputV1`, `NetworkSyncActionsV1`, `NetworkSyncPingV1` 중 하나이면 `true`를 돌려준다. 그중 아래는 Actor로 넘기지 않고 버린다. `actor`가 `null`일 때, `dispatch.CanReply`가 참일 때(응답을 기다리는 호출로 온 패킷), 입력·행동 패킷의 바이트 길이가 0이거나 4,096을 넘을 때이다. 나머지는 `actor.RelayAsync(payload)`로 매치 Spot에 넘긴다.
- 예외는 `RelayAsync`가 던진 것을 그대로 전달한다.

## 6. 클라이언트

Unity connector의 `NetworkSyncClient<TInput, TAction, TObject>`는 매치 하나에 붙은 Actor 하나의 시계와 객체 저장소를 소유한다. 타입 인자는 서버와 같은 `TInput`, `TAction`, `TObject`이다. connector를 돌리는 스레드와 같은 스레드에서 부른다.

```csharp
public sealed class NetworkSyncClient<TInput, TAction, TObject> : IDisposable
{
    public NetworkSyncClient();

    public void Attach(IZlinkStreamConnector connector, string matchId);
    public ValueTask<NetworkSyncFrame> Advance(
        TimeSpan deltaTime, TInput input, CancellationToken cancellationToken = default);
    public void Fire(TAction action);
    public NetworkSyncClient<TInput, TAction, TObject> WithPrediction(
        INetworkSyncPredictor<TInput, TAction, TObject> predictor, int maxRecordBytes = 1_048_576);
    public NetworkSyncObjects<TObject> Objects { get; }
    public bool RequiresResynchronization { get; }
    public void Dispose();
}

public readonly struct NetworkSyncFrame
{
    public bool HasState { get; }
    public double RenderTick { get; }
    public bool RequiresResynchronization { get; }
}

public readonly record struct NetworkSyncObjectId(uint Value);

public sealed class NetworkSyncObjects<TObject> : IEnumerable<NetworkSyncObjectId>
{
    public int Count { get; }
    // 마지막 Advance의 RenderTick에서 그 객체의 두 표본과 비율을 돌려준다.
    public bool TryGet(NetworkSyncObjectId id, out NetworkSyncObjectSample<TObject> sample);
    public event Action<NetworkSyncObjectId> Appeared;
    public event Action<NetworkSyncObjectId> Removed;
}

public readonly struct NetworkSyncObjectSample<TObject>
{
    public ulong FromTick { get; }
    public ulong ToTick { get; }
    public TObject From { get; }
    public TObject To { get; }
    public double Ratio { get; }
    public bool IsHolding { get; }
}
```

- 생성자는 스냅샷 간격을 받지 않는다(확정: 07:05 승인, v2 §2.3). 서버가 스냅샷 간격을 앵커의 선택 필드 `snapshot_us`로 알리고(확정: 07:52 추천 결정. wire 정의는 [wire](../../../../../../plugins/network-sync/protocol/README.md)), 없으면(옛 서버) 50밀리초를 쓴다([타임라인 앵커 §1](03-timeline-anchor.ko.md#1-앵커)). 서버의 `SnapshotRate`를 바꿔도 client를 맞출 필요가 없다.
- `Attach(connector, matchId)`: 매치의 pong과 스냅샷 handler를 등록하고 연결 상태 변화를 관찰한다. connector는 수동 dispatch(`ZlinkStreamDispatchMode.Manual`)를 사용해야 하며, `PayloadCodec`을 비워 JSON을 쓰거나 §3의 Protobuf·MessagePack 등록 코덱을 써야 한다. 오류는 이미 붙었으면 `InvalidOperationException`, `connector`가 `null`이면 `ArgumentNullException`, `matchId`가 비었거나 connector 옵션이 맞지 않으면 `ArgumentException`, 이미 `Dispose`했으면 `ObjectDisposedException`이다. `matchId`는 서버 Spot의 `SpotId`와 같아야 한다. 재접속 때 다시 부르지 않는다. 연결 상태 변화는 client가 알아서 처리한다([재접속 §2](08-reconnect.ko.md#2-다시-붙을-때)).
- `Advance(deltaTime, input, ct)`: 프레임마다 connector의 dispatch를 처리한 뒤 한 번 부른다. 안에서 보낼 때가 된 ping을 보내고, 틱 속도를 조절하고, 보낼 때가 되면 밀린 틱을 최대 4개까지 따라잡고 각 입력을 전송하며, 지금 그릴 시점을 돌려준다. 4틱을 넘게 밀리면 추가 실행하지 않고 [예측과 롤백 §2](06-prediction-and-rollback.ko.md#2-틱-속도-조절)의 재동기화 규칙을 따른다(확정: 대표님 09:06·PM 09:08). 규칙은 [예측과 롤백 §2.1](06-prediction-and-rollback.ko.md#21-프레임-호출-advance)이 소유한다. `Advance`는 `ValueTask`로 유지하고(확정: 07:52 추천 결정. v2 문서는 동기 호출), connector의 dispatch는 게임이 `Advance` 앞에서 부른다(확정: 07:52 추천 결정. 예제 §7).
  - 붙지 않았거나 준비 전이면([시간 동기화 §7](02-time-synchronization.ko.md#7-준비-상태)) 입력을 보내지 않고 `HasState`가 `false`이다.
  - 목표 틱이 이미 보낸 목표 틱 이하이면 입력을 보내지 않는다.
  - `ct`가 이미 취소됐으면 `OperationCanceledException`이다. 목표 틱과 `action_id` 부여, 보기 시각 첨부 규칙은 [입력과 스냅샷](05-input-and-snapshot.ko.md)이 소유한다.
- `Fire(action)`: 한 번만 일어나는 행동(사격 등)을 낸다. 다음 `Advance`가 다음 목표 틱의 행동 패킷으로 신뢰 Send에 제출한다. 제출이 실패하면 같은 `action_id`와 처음의 view로 보관했다가 다음 `Advance`에서 다시 제출한다. 다시 연결하거나 epoch가 바뀌면 보관한 행동을 버린다([재접속 §2](08-reconnect.ko.md#2-다시-붙을-때)). 유지 입력 전송이 실패해도 행동 제출은 막히지 않는다.
- `NetworkSyncFrame`: `Advance`가 돌려주는 한 프레임이다. `HasState`가 `false`이면 아직 그릴 상태가 없거나(준비 전, 새 스냅샷 없이 유지 시간이 끝남) `RequiresResynchronization`을 제외한 나머지 값을 쓰지 않는다. `RenderTick`은 지금 그릴 시점의 틱(소수 포함)이며 규칙은 [타임라인 앵커](03-timeline-anchor.ko.md)가 소유한다. 0.36.0의 `From`·`To`·`Ratio`는 객체마다 갱신 시점이 달라 객체별 표본(`NetworkSyncObjectSample`)으로 옮겼다.
- `Objects`: 받은 객체의 저장소이다. 규칙은 [입력과 스냅샷 §4.4](05-input-and-snapshot.ko.md#44-client-적용)가 소유한다. `TryGet(id, out sample)`은 그 객체의 마지막 두 표본과 마지막 `Advance`의 `RenderTick`에서의 비율을 돌려준다. 두 표본의 틱이 같으면(`IsHolding`) `Ratio`는 0이다. 없는 ID이면 `false`이다. 열거는 지금 있는 객체 ID이다. `Appeared`는 객체가 처음 들어오거나 다시 보이게 될 때, `Removed`는 삭제나 관심 영역 이탈을 받았을 때 `Advance` 안에서 한 번 불린다. 재접속과 epoch 변경 때는 남은 객체마다 `Removed`를 부르고 비운다.
- `RequiresResynchronization`: `HasState` 값과 관계없이 항상 유효하다. 참이면 client를 `Dispose`하고 새 client를 만들어 `Attach`해 복구한다(확정: PM 판정 2026-12-07).
- `Advance`를 동시에 두 번 호출하면 두 번째 호출은 `InvalidOperationException`이다. `Dispose` 중 호출하면 `ObjectDisposedException`이다(확정: PM 판정 2026-12-07). `deltaTime`이 음수이면 `ArgumentOutOfRangeException`이고 0은 허용한다.
- `Dispose()`: handler 등록을 풀고 connector 참조를 놓는다. 여러 번 불러도 된다.

### 6.1 예측

```csharp
public interface INetworkSyncPredictor<TInput, TAction, TObject>
{
    byte[] Save();
    void Restore(NetworkSyncObjectId id, TObject? server);
    void RunTick(in NetworkSyncPredictionTick<TInput, TAction> tick);
    bool Matches(NetworkSyncObjectId id, TObject? server, byte[] predicted);
}

public readonly ref struct NetworkSyncPredictionTick<TInput, TAction>
{
    public readonly ulong Tick;
    public readonly TInput Input;
    public readonly ReadOnlySpan<TAction> Actions;
    public readonly TimeSpan DeltaTime;
    public readonly bool IsReplay;
}
```

- `client.WithPrediction(predictor, maxRecordBytes)`는 한 번의 호출로 예측을 켠다(확정: 07:52 추천 결정). `predictor`가 `null`이면 `ArgumentNullException`이고, 이미 켰으면 `InvalidOperationException`이다.
- 설정 호출 `WithPrediction`은 client 자신을 돌려주므로 게임이 이어 쓴다: `new NetworkSyncClient<...>().WithPrediction(predictor, maxRecordBytes)` 다음에 `Attach`를 부른다(확정: 대표님이 2026-12-07 17:05 KST에 #mcp에서 fluent 설정을 승인했다. 10:10 질문 "api 는 fluent builder 형식으로 하면 인자 긴건 해결되지 않어?"에 대한 답이다). 서버 옵션 객체 `NetworkSyncOptions`와 프레임워크가 부르는 `RunTick(in NetworkSyncPredictionTick)`은 그대로다. 옛 이름 `EnablePrediction`과 `UseDeltaDecoder`, 0.36.0의 `WithDeltaDecoder`는 별칭 없이 없앤다(호환 없음, 08:27·12-09 23:32).
- `maxRecordBytes`: 예측 기록이 쓸 최대 바이트이며 입력, 행동, 저장 상태의 바이트를 합산한다(확정: 대표님 09:06·PM 09:08). 기본은 1 MiB(1,048,576)이다. 0 이하이면 `ArgumentOutOfRangeException`이다.
- `NetworkSyncPredictionTick<TInput,TAction>`은 `readonly ref struct`이며 callback 호출 안에서만 유효하다. (확정: 대표님 09:06·PM 09:08)
- `Save()`: 틱을 실행한 뒤의 상태를 바이트 배열로 돌려준다. 플러그인이 그 배열을 보관하므로 같은 배열을 다시 쓰면 안 된다.
- `Restore(id, server)`: 서버가 확정한 객체 `id`의 값으로 그 객체의 예측 상태를 되돌린다. `server`가 `null`이면 그 객체가 삭제된 것이다.
- `RunTick(in tick)`: `tick`의 `Tick`, `Input`, `Actions`, `DeltaTime`, `IsReplay`로 시뮬레이션 한 틱을 실행한다. 재생 때 기록한 같은 행동과 같은 틱 길이를 공급한다. (확정: 대표님 09:06·PM 09:08)
- `Matches(id, server, predicted)`: 받은 스냅샷에 있는 객체마다 불린다. 서버의 객체 값과 저장한 예측이 게임이 정한 허용 오차 안에서 같으면 `true`를 돌려준다. 게임이 예측하지 않는 객체(다른 플레이어 소유 등)는 `true`를 돌려준다. 하나라도 `false`이면 그 객체들에 `Restore`를 부른 뒤 재생한다([예측과 롤백](06-prediction-and-rollback.ko.md)).
- 예측을 켜면 `Advance`가 입력을 보내기 전에 목표 틱을 `RunTick`으로 먼저 실행한다. 예측이 실행할 다음 틱과 그때까지의 시간은 `Advance`가 정하므로 `TryGetPredictionTickInterval`은 없다. 호출 순서와 재생 규칙은 [예측과 롤백](06-prediction-and-rollback.ko.md)이 소유한다.

## 7. 최소 사용 예시

서버 등록 → client 연결 → 입력 → 객체 수신 순서이다. 타입은 예시로 정한 것이다.

**서버: Spot과 session 연결**

```csharp
public readonly record struct Move(double X, double Y);
public readonly record struct Fire(double X, double Y);
public sealed class DuelSpot : NetworkSyncSpot<DuelSpot, PlayerActor, Move, Fire, Move>
{
    // 플레이어 객체 ID는 게임이 정한다. 여기서는 입장 순서 번호를 쓴다.
    private readonly Dictionary<string, NetworkSyncObjectId> ids = new();
    private readonly Dictionary<NetworkSyncObjectId, Move> positions = new();

    public DuelSpot(IZLinkSpotContext context, ILogger<DuelSpot> logger) : base(context, logger) { }

    protected override NetworkSyncOptions Options => new() { TickRate = 30, SnapshotRate = 20 };

    protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken ct) =>
        ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public override void Step(in NetworkSyncStep<Move, Fire> step)
    {
        var dt = step.DeltaTime.TotalSeconds;
        foreach (var player in step.Players)
        {
            if (!ids.TryGetValue(player.ActorId, out var id))
                ids[player.ActorId] = id = new NetworkSyncObjectId((uint)ids.Count);
            positions.TryGetValue(id, out var current);
            positions[id] = new Move(current.X + player.Input.X * dt, current.Y + player.Input.Y * dt);
        }
    }

    // 나간 플레이어를 positions에서 지우면 다음 기회에 client에서 삭제된다.
    public override void CaptureObjects(NetworkSyncObjectWriter<Move> writer)
    {
        foreach (var (id, move) in positions)
            writer.Put(id, move);
    }
}

// 게임의 session handler. PlayerActor는 게임이 정의한다
public async ValueTask OnDispatchAsync(
    ZLinkSessionDispatchContext dispatch, ZLinkMessage payload, CancellationToken ct)
{
    if (await NetworkSyncSession.TryRelayAsync(dispatch, payload, Context.Actors.Bound.SingleOrDefault()))
        return;
    // 게임의 다른 패킷 처리
}
```

**client: 연결, 입력, 객체 수신**(PlayerActor, deltaTime, firePressed, ReadMove, ReadFire, Draw는 게임이 정의한다)

```csharp
var connector = ZlinkStreamConnectorFactory.Create(new ZlinkStreamConnectorOptions
{
    Endpoint = endpoint,
    DispatchMode = ZlinkStreamDispatchMode.Manual,
});
await connector.Connect.Async(ct);

var client = new NetworkSyncClient<Move, Fire, Move>();
client.Attach(connector, matchId);        // matchId는 서버 Spot의 SpotId

while (running)
{
    await connector.Dispatch.Async(ct);   // 받은 pong과 스냅샷을 처리한다

    if (firePressed)
        client.Fire(ReadFire());          // 일회성 행동. 보관과 재전송은 client가 한다

    var frame = await client.Advance(deltaTime, ReadMove(), ct);   // ping, 입력 전송, 보간을 한다
    if (frame.HasState)
        foreach (var id in client.Objects)
            if (client.Objects.TryGet(id, out var sample))
                Draw(id, sample.From, sample.To, sample.Ratio);
}
```

- 서버 쪽 `Step`은 매 틱 입력을 받아 상태를 바꾸고, 스냅샷 기회마다 `CaptureObjects`가 객체를 내놓으면 플러그인이 수신자마다 골라 보낸다.
- client는 준비 전에는 `Advance`가 입력을 보내지 않고 `HasState`가 `false`이다. 시간 동기화 표본과 스냅샷 둘이 모이면 준비가 끝난다.

## 8. 선택 인터페이스

관심 영역은 게임이 구현해서 고른다. 구현하지 않는 게임의 수신자에게는 모든 객체가 보이고 관심 배율은 1이다. 동작은 [관심 영역](13-area-of-interest.ko.md)이 정한다. 델타는 없다([기법과 적용 범위 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)).

```csharp
public interface INetworkSyncInterest<TObject>
{
    // 스냅샷 기회마다 수신자마다 한 번 부른다.
    void Select(string actorId, NetworkSyncObjectView<TObject> objects, NetworkSyncInterestWriter interest);
}

public readonly ref struct NetworkSyncObjectView<TObject>
{
    public int Count { get; }
    public bool TryGet(NetworkSyncObjectId id, out TObject value);
    public Enumerator GetEnumerator();   // (NetworkSyncObjectId, TObject)
    // 이번 캡처의 셀 후보 검색. 같은 캡처에서 cellSize와 position이 같으면 처음 만든 격자를 쓴다.
    public NetworkSyncCells Cells(float cellSize, Func<TObject, Vector3> position);
}

public readonly ref struct NetworkSyncCells
{
    // center에서 각 축 ±radius인 상자와 겹치는 셀의 객체 ID를 destination에 담는다.
    public void Near(Vector3 center, float radius, List<NetworkSyncObjectId> destination);
}

public readonly ref struct NetworkSyncInterestWriter
{
    // 이 수신자에게 보이는 객체와 관심 배율(기본 1). 부르지 않은 객체는 보이지 않는다.
    public void Show(NetworkSyncObjectId id);
    public void Show(NetworkSyncObjectId id, float weight);
}
```

- `Select(actorId, objects, interest)`: 이번 기회에 `CaptureObjects`로 받은 객체(`objects`)에서 그 수신자에게 보이는 객체를 `interest.Show`로 고른다. `objects`와 `interest`는 이 호출 안에서만 유효하다. 같은 ID를 두 번 `Show`하면 뒤의 배율을 쓴다. weight가 0보다 큰 유한 값이 아니면 `ArgumentOutOfRangeException`이다. `objects`에 없는 ID를 `Show`하면 `ArgumentException`이다(틱 처리 오류, §2.1). weight와 ID가 둘 다 잘못되면 weight 검사가 먼저여서 `ArgumentOutOfRangeException`이다(#78, 사용자 결정 2026-12-13).
- `objects.Cells(cellSize, position)`: 셀(공간 격자) 후보 검색 보조이며 선택 사항이다. 동작은 [관심 영역 §4](13-area-of-interest.ko.md#4-셀-후보-검색-보조)가 정한다. 반환값은 이 `Select` 호출 안에서만 유효하다. cellSize가 0보다 큰 유한 값이 아니거나 `position`이 돌려준 좌표가 유한하지 않거나 셀 번호가 32비트 정수 범위를 넘으면 `ArgumentOutOfRangeException`이다. `position`이 null이면 `ArgumentNullException`이다. `position`이 던진 예외는 그대로 전달된다. 모두 틱 처리 오류다(§2.1).
- `Near(center, radius, destination)`: radius가 0 이상의 유한 값이 아니거나 center가 유한하지 않으면 `ArgumentOutOfRangeException`, destination이 null이면 `ArgumentNullException`이다(틱 처리 오류, §2.1).
- 0.36.0의 `CaptureFor(recipientActorId)`, `INetworkSyncDeltaEncoder`, `INetworkSyncDeltaDecoder`는 없다(호환 없음, §12).

## 9. 공개 인터페이스에 없는 것

[기법과 적용 범위](10-techniques-and-coverage.ko.md)가 '필수'나 '보류'로 적은 기법 가운데 관심 영역은 §8의 선택 인터페이스이다. 델타 스냅샷은 0.37.0에서 보류로 바꿨다. 아래는 이후 기능이며 공개 인터페이스를 정하지 않는다.

- desync 체크섬
- 네트워크 조건 시뮬레이터
- 상태 정의 코드 생성
- 서버 물리 연동
- UDP 전송

근거: 이 기능들은 `Step`과 `CaptureObjects`의 계약(입력 뷰, 객체를 내놓는 일)을 바꾸지 않으므로 지금 공개 인터페이스를 정하지 않아도 이 문서의 계약에 영향이 없다. 공통 타입과 양자화는 판정이 없고, 양자화는 wire의 보기 시각 비율(`fraction_q16`)에만 쓰인다.

### 9.1 이후 과제: 인터페이스만 직접 구현하는 길

게임이 기반 클래스를 상속하지 않고 `INetworkSyncGame`만 구현해 한 줄(예: `UseNetworkSync`)로 등록하는 길은 이번 범위에 넣지 않는다. 그러려면 Framework에 아래가 있어야 하고, 지금은 없거나 확인하지 않았다(미확인). 이 문단은 구현 계획이 아니다. 아래 네 가지는 목록만 그대로 두며, 하나라도 쓰려면 Framework 변경이므로 별도 승인이 필요하다.

- Spot 멤버십 구독점: 입장·퇴장·연결 끊김을 Spot의 구현 밖에서 관찰하는 방법
- 세션 handler 한 줄 등록: 게임의 session handler가 `TryRelayAsync`를 부르는 배선을 없애는 방법
- SpotWide 실행 방식과 재배치 끄기를 플러그인이 읽거나 검사하는 방법
- timer handler 타입 일치 완화: timer handler의 Spot 타입이 Spot의 실제 타입과 정확히 같아야 하는 검사(`ZLinkSpotDescriptorFactory.cs:223,261`)를 플러그인이 쓸 수 있게 하는 방법

## 10. 미정

이 절에는 정하지 못한 것만 둔다. 다른 설계 결정은 위 본문에 승인 근거와 함께 적었고, 근거가 없는 것은 그 자리에 근거 없음을 적었다.

- `Advance`를 동기 호출로 바꿀 수 있는지(미확인)와 `Advance`가 connector의 dispatch를 대신 부를지의 최종 형태([예측과 롤백 §5](06-prediction-and-rollback.ko.md#5-미정)). 0.36.0은 `ValueTask`이고 dispatch는 게임이 부른다(확정: 07:52 추천 결정).
- 같은 `epoch`에서 `snapshot_us`가 다른 앵커를 무시할지([타임라인 앵커 §5](03-timeline-anchor.ko.md#5-미정)). 생략 가능한 필드를 wire에 적는 규칙은 wire 소유 문서 [wire v1](../../../../../../plugins/network-sync/protocol/README.md)과 `wire-v1.json`에 정의했다.

## 11. 검증 요구

이 절은 서버 플러그인의 공개 옵션과 callback, client의 공개 표면만으로 확인한다.

**서버 옵션**
- `Options`의 `TickRate`가 0이면 구성 단계의 검사에서 `ArgumentOutOfRangeException`이다.
- `SnapshotRate`가 `TickRate`보다 크면 같은 검사에서 거부한다.
- `Options`를 재정의하지 않으면 값은 기본값(30, 20, 150밀리초, `Drop`, `Current`)이다.
- `Options`는 구성 단계에서 한 번만 읽는다.
- `INetworkSyncRewindable`을 구현하지 않은 게임에서 `TryGetRewound`는 항상 `false`이다.
- `TInput`이 참조 형식이고 `MissingInput`을 재정의하지 않으면 구성 시 경고 로그를 남긴다. 예외로 처리하지 않는다(확정: PM 판정 2026-12-07).
- `Options.Codec`이 등록되지 않은 콘텐츠 타입이면 구성 단계에서 `ArgumentException`이다.
- `TryGetRewound<T>`의 `T`가 Spot이 구현한 `INetworkSyncRewindable<T>`의 `T`와 다르면 호출 시 `InvalidOperationException`이다(확정: PM 판정 2026-12-07).

**서버 callback**
- 입력을 보낸 플레이어의 `Step` 입력에 그 값이 실리고 `Source`가 `Received`이다. 입력이 없는 틱에는 유지 시간 안이면 `Held`, 그 뒤이면 `Missing`이다.
- `MissingInput`을 구현하지 않은 게임의 `Missing` 입력은 `default(TInput)`이다.
- `Step`의 입력 뷰 `DeltaTime`은 `1 / TickRate`초를 100나노초 단위로 내림한 값이다(확정: PM 판정 2026-12-07).
- `OnActorJoinAsync`는 `abstract`이다. 초기화 순서는 기반 클래스의 handler 등록과 옵션 검사, `Configure`, `OnInitializeAsync`, 매치 시간축 생성, timer 등록이다(확정: PM 판정 2026-12-07).
- `TryGetRewound`는 `Rejected`나 `Current` 검증 결과에 `false`를 돌려주고, 같은 행동의 `Validation.Status`는 `Rejected`나 `Current`로 구분된다.
- 입력 뷰의 `Epoch`와 플레이어별 `LastAppliedInputTick`은 서버의 값과 같다.

**선택 인터페이스**
- `INetworkSyncInterest`를 구현하지 않은 게임의 수신자는 모든 객체를 받는다.
- `Select`에서 `objects`에 없는 ID를 `Show`하면 `ArgumentException`이고 Spot이 닫힌다.
- client `Objects`는 객체가 처음 들어오면 `Appeared`, 삭제를 받으면 `Removed`를 한 번 부른다.
- 객체 단위 스냅샷의 나머지 확인 항목은 [입력과 스냅샷 §7](05-input-and-snapshot.ko.md#7-검증-요구)과 [관심 영역](13-area-of-interest.ko.md)이 정한다.

**session 연결**
- 길이가 0인 입력·행동 패킷은 Actor로 넘어가지 않고 `TryRelayAsync`는 `true`를 돌려준다.
- network sync의 것이 아닌 패킷에는 `false`를 돌려준다.

**client**
- 준비 전에 `Advance`는 입력을 보내지 않고 `HasState`가 `false`이다.
- 제출하지 못한 `Fire`의 행동은 다음 `Advance`에서 같은 `action_id`로 한 번 더 제출되고, 서버에서 한 번만 적용된다.
- 앵커에 `snapshot_us`가 없으면 client는 50밀리초를 쓴다(확정: 07:52 추천 결정).
- 수동 dispatch가 아닌 connector를 `Attach`하면 `ArgumentException`이다.
- `Attach`를 두 번 부르면 `InvalidOperationException`이다.
- `WithPrediction`을 두 번 부르면 `InvalidOperationException`이다.

## 12. 바뀐 점

### 12.1 0.37.0 (#6862·#6863, 호환 없음: 대표님 12-09 23:32, 설계 승인 12-10 17:52 "추천안으로")

| 항목 | 0.36.0 | 0.37.0 |
|---|---|---|
| 스냅샷 계약 | `TState Capture()`(`virtual`), 타입 인자 `TState` | `void CaptureObjects(NetworkSyncObjectWriter<TObject>)`(`abstract`), 타입 인자 `TObject`. 빠진 ID = 삭제 |
| 델타 | `INetworkSyncDeltaEncoder`·`INetworkSyncDeltaDecoder`·`WithDeltaDecoder` | 없음(보류, [10 §5.1](10-techniques-and-coverage.ko.md#51-델타-스냅샷)) |
| 관심 영역 | `INetworkSyncInterest<TState>.CaptureFor(actorId)` | `INetworkSyncInterest<TObject>.Select(actorId, objects, interest)` |
| client | `NetworkSyncFrame<TState>`(`From`·`To`·`Ratio`) | `NetworkSyncFrame`(`RenderTick`) + `Objects`(`NetworkSyncObjects<TObject>`, 객체별 표본·`Appeared`·`Removed`) |
| 예측 | `Restore(TState?)`·`Matches(TState?, byte[])` | 객체 단위 `Restore(id, TObject?)`·`Matches(id, TObject?, byte[])` |
| 옵션 | — | `SnapshotFragments`(기회당 조각 예산, 기본 4) |
| host 등록 | — | `options.Codecs.Use(new NetworkSyncWireCodec())` 한 줄(없으면 첫 스냅샷 송신에서 틱 처리 오류) |
| wire | `NetworkSyncSnapshotV1`(JSON), 입력의 `last_snapshot_tick` | `NetworkSyncObjectsV2`(이진, 조각·레코드·삭제), `last_snapshot_tick` 없음 |

옛 이름은 별칭 없이 없앤다.

### 12.2 0.36.0

이 절은 0.35.x 공개 인터페이스에서 0.36.0으로 바뀐 점만 기록한다. 바꾸지 않은 것: Framework(구독점, 세션 등록, 실행 방식 읽기 같은 Framework API를 더하지 않는다), `NetworkSyncSpot` 기반 클래스와 `TSpot` 타입 인자, `NetworkSyncSession`, 예측 callback, client의 `Attach`, 이름 공간.

**옛 이름은 제거되었다(대표님 결정 2026-12-07 08:27 "호환성 없이 그냥 진행해 쓰는 사람 없어").** `[Obsolete]`로 남기지 않고 옛 이름을 부르는 기본 구현도 없다. 제거한 이름: 생명주기 일곱 callback(`ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, `OnMatchClosingAsync`), `GetMissingInput`, builder(`NetworkSyncMatchBuilder`의 `TickRate(...)`·`RewindHistory(...)` 등과 옛 `RewindFailurePolicy`), `UsedFallbackInput`, `ViewValidation`, client의 `Update`·`SendInputAsync`·`TryGetInterpolation`·`TryGetClientTickInterval`·`TryGetPredictionTickInterval`·`Prediction(...)`와 `snapshotInterval` 생성자.

**승인 근거(대표님, KST):** 07:05 재설계안 v2 추천안 진행(v2 문서 §2.1~2.3: `INetworkSyncGame`, `NetworkSyncStep`, `Options`, `Advance`, `Fire`, `snapshotInterval` 제거, `EnablePrediction`), 07:08 델타·관심 영역 인터페이스를 포함해 구현, 07:25~26 `NetworkSyncSpot` 편의 기반 클래스, 07:52 '추천대로'(감독자가 07:50 #mcp에 올린 '§10 미정 → 추천 결정': `Options` 재정의, `Players`(`ReadOnlySpan`+`readonly struct`), `Advance`(`ValueTask`, dispatch는 게임), `snapshot_us` 앵커 선택 필드, `TRewind` 읽기, `Validation` 공개, `Epoch`·`LastAppliedInputTick` 복원, 델타 Encoder/Decoder 분리, `CaptureFor`, `EnablePrediction`, 문서 수정 등), 07:53 코덱 지원, 2026-12-07 08:27 옛 이름 제거(호환 없이 진행), 08:48 추천안 승인(`Capture()` 기본 거부, `EnablePrediction`의 `maxRecordBytes` 인자, `UseDeltaDecoder` 이름), 17:05 fluent 설정 승인(`WithPrediction`·`WithDeltaDecoder`, 둘 다 client 자신을 돌려준다). 아래 '근거' 열이 이 시각 중 어느 것인지 적는다.

| 영역 | 0.35.x | 0.36.0 | 바뀐 점 | 근거 |
|---|---|---|---|---|
| 핵심 계약 | `NetworkSyncSpot`의 `abstract` `Step(epoch, tick, inputs)`와 `CaptureSnapshot()` | `INetworkSyncGame`의 `Step(in step)`와 `Capture()`(`virtual`)를 기반 클래스가 구현하고 게임이 재정의 | 재정의 시그니처가 바뀌어 컴파일 오류가 된다 | 07:05 승인(v2 §2.1) |
| 생명주기 이름 | `ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, `OnMatchClosingAsync` | Framework 이름 `Configure`, `OnInitializeAsync`, `OnActorJoinAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`, `OnDisconnectActorAsync`, `OnClosingAsync` | 옛 이름은 제거되었다 | 이름: 07:05 승인(v2 §2.2). 옛 이름 제거: 대표님 결정 2026-12-07 08:27 |
| 옵션 | builder 메서드 8개(`TickRate` 등), 하나당 한 번 | `protected virtual NetworkSyncOptions Options`를 재정의, 구성 단계에서 한 번 읽음 | builder는 제거되었다 | 07:05 승인(v2 §2.2), `Options` 재정의 07:52 추천 결정. builder 제거: 대표님 결정 2026-12-07 08:27 |
| 코덱 | 서버·client 모두 JSON 고정 | 옵션 `Codec`(기본 JSON, JSON·Protobuf·MessagePack 지원). 이진 코덱은 wire v1 선택 필드 `payload_codec`과 base64 게임 값 | 서버와 client를 함께 올린다 | 07:53 코덱 지원, 2026-12-08 11:45 구현 지시 |
| 공개하지 않는 값 | `WakeupBudget`, `MaxInterpolationDelay`, `OverloadPolicy`를 게임이 바꿀 수 있다 | 내부 값 | 바꾸던 게임은 값을 잃는다. 이 값을 바꾸는 게임이 있는지는 확인하지 않았다(미확인) | 07:05 승인(v2 §2.2) |
| 입력 유지 | 5틱 고정 | `InputHold` 150밀리초(`⌈InputHold / 틱 길이⌉` 틱) | 초당 틱 30에서는 같고 60에서는 9틱이 된다 | 07:05 승인(v2 §2.2) |
| 빠진 입력 | `GetMissingInput`은 `abstract` | `MissingInput`, `virtual`, 기본 `default(TInput)` | 옛 이름은 제거되었다. 새로 작성하는 게임이 구현을 빠뜨려도 컴파일 오류가 나지 않고 `default(TInput)`이 쓰인다. `TInput`이 참조 형식이면 `null`이 되어 `Step`에서 `NullReferenceException`이 날 수 있다 | 07:05 승인(v2 §2.1). 옛 이름 제거: 대표님 결정 2026-12-07 08:27 |
| 셀 후보 검색 보조 | 없음(미정) | `NetworkSyncObjectView.Cells`·`NetworkSyncCells.Near`(#31, 옛 #6863) | 선택 사항, 쓰지 않던 게임은 바뀌지 않는다 | PM 판정 12-11 03:13 |
| 입력 뷰 | `NetworkSyncInputs`(`Count`, 인덱서), `Step`의 `epoch` 인자, `LastAppliedInputTick` | `NetworkSyncStep`(`Epoch`, `Tick`, `DeltaTime`, `Players`), 플레이어별 `LastAppliedInputTick` 유지 | 읽던 코드는 컴파일 오류가 된다. `epoch`와 `LastAppliedInputTick` 값은 그대로 있다 | 07:05 승인(v2 §2.1), `Epoch`·`LastAppliedInputTick` 복원 07:52 추천 결정. `Players`의 `readonly struct` 원소: 07:52 추천 결정(v2는 `ref struct`) |
| 입력 출처 | `UsedFallbackInput`(bool) | `Source`(`Received`, `Held`, `Missing`) | 옛 속성은 제거되었다. wire의 `used_fallback_input`은 그대로 | 07:05 승인(v2 §2.1). 옛 속성 제거: 대표님 결정 2026-12-07 08:27 |
| 틱 길이 | 게임이 `TickRate`를 따로 알아야 함 | 입력 뷰의 `DeltaTime` | 추가라 영향 없음 | 07:05 승인(v2 §2.1) |
| 지연 보상 | builder의 `RewindHistory(capture)`가 돌려준 기록 객체를 Spot 필드에 보관하고 `NetworkSyncAction.ViewValidation`과 `TryGet`으로 조회 | `INetworkSyncRewindable<TRewind>.CaptureRewind()` 구현, `NetworkSyncAction.Validation`(공개 `NetworkSyncActionValidation`)과 `TryGetRewound` | 기록 객체와 등록 단계가 없어진다(builder의 `RewindHistory`는 제거되었다). `ViewValidation`은 `Validation`으로 이름이 바뀐다. `RewindFailurePolicy`는 `NetworkSyncRewindFailurePolicy`로 바뀐다 | 07:52 추천 결정(`TRewind` 읽기, `Validation` 공개) |
| client 생성자 | `snapshotInterval` 인자 | 인자 없음, 서버가 앵커의 `snapshot_us`로 알림 | 인자를 넘기던 코드는 컴파일 오류. 서버가 `snapshot_us`를 보내지 않는 옛 서버에서는 50밀리초를 쓴다 | `snapshotInterval` 제거: 07:05 승인(v2 §2.3). 앵커 `snapshot_us`: 07:52 추천 결정. wire 필드: wire v1 README·`wire-v1.json`에 정의 |
| client 프레임 호출 | `Update`, `SendInputAsync`, `TryGetInterpolation`, `TryGetClientTickInterval`, `TryGetPredictionTickInterval`, `RequiresResynchronization` | `Advance`(`ValueTask`), `Fire`, `NetworkSyncFrame`. connector dispatch는 게임이 부름 | 다섯 호출이 없어진다. 게임의 틱 간격 대기와 보낸 행동 보관 코드를 걷어낸다 | `Advance`·`Fire`: 07:05 승인(v2 §2.3). `Advance`를 `ValueTask`로 하는 것과 dispatch를 게임이 부르는 것: 07:52 추천 결정(v2는 동기) |
| 예측 callback | `RunTick(tick, input, replay)` | `RunTick(in NetworkSyncPredictionTick<TInput,TAction> tick)`; `readonly ref struct`가 `Tick`, `Input`, `Actions`, `DeltaTime`, `IsReplay` 제공 | 재생 기록에 행동을 저장하고 같은 행동과 틱 길이를 다시 공급하며 `maxRecordBytes`에 행동 바이트를 포함한다 | 확정: 대표님 09:06·PM 09:08 |
| Advance 따라잡기 | 호출마다 입력 하나 | 한 호출에 최대 4틱 | 4틱 초과 밀림은 §2 재동기화 규칙 적용 | 확정: 대표님 09:06·PM 09:08 |
| 예측 켜기 | `Prediction(predictor)`가 돌려준 builder에서 `MaxRecordBytes`와 `Enable()` | `WithPrediction(predictor, maxRecordBytes)` 한 호출 | 옛 호출은 제거되었다 | 한 호출로 켜기(`EnablePrediction`): 07:52 추천 결정. `maxRecordBytes` 인자: 08:48 추천안 승인(v2 서명에 없음). 이름 `WithPrediction`(client를 돌려줌): 17:05 fluent 승인 |
| 델타·관심 영역 | 없음 | 선택 인터페이스 `INetworkSyncDeltaEncoder`, `INetworkSyncDeltaDecoder`, `INetworkSyncInterest` | 구현하지 않으면 영향 없음 | 07:08 승인(인터페이스 포함·구현), 07:52 추천 결정(`CaptureFor`, Encoder/Decoder 분리) |
| wire | 앵커에 `snapshot_us` 없음 | 앵커에 선택 필드 `snapshot_us`(0.36.0 스냅샷 델타는 0.37.0에서 지웠다) | wire v1에 생략 가능한 필드를 적는 규칙이 없어 [wire v1](../../../../../../plugins/network-sync/protocol/README.md)에 선택 필드 규칙과 `snapshot_us`를 정의했다 | wire v1 README·`wire-v1.json`에 정의 |
| `Capture()` 기본 | 인터페이스·재정의 없어도 컴파일됨(`abstract`였다가 `virtual`) | 인터페이스도 재정의도 없으면 구성 단계에서 `InvalidOperationException` | 구현하지 않은 게임은 구성 단계에서 막힌다 | 확정: 대표님 추천안 승인 08:48 |
