---
title: "Actor 모델"
---

# Actor 모델

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 03. MeshNode](03-mesh-node.ko.md) · [다음: 05. Spot과 Actor membership](05-spot-actor-membership.ko.md)

> **이 장이 정의하는 것** — Actor의 identity, 위치, message queue, lifecycle과
> session binding.

## 1. Actor 모델 개요

ID별 상태와 mailbox를 갖는 [Actor](../00-foundation/02-glossary.ko.md#actor)가 주소와 상태를 가진 논리 instance인 [Spot](../00-foundation/02-glossary.ko.md#spot) —
[Entry Spot](../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)이나 User Spot —
또는 여러 node가 참여하는 연결 topology에서 message를 보내거나 받는 runtime node인
remote [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)에 있더라도
application payload는 Actor 자신의 queue에 제출한다. Queue에 들어온 handler를 실행할
gate는, Actor가 현재 어느 Entry Spot 또는 User Spot에 속하는지 나타내는 관계인
[Actor membership](../00-foundation/02-glossary.ko.md#actor-membership)과 User Spot execution
mode가 결정한다.

관련 계약의 소유 문서는 다음과 같다.

| 관련 계약 | 정의하는 문서 |
|---|---|
| MeshNode route와 peer admission | [MeshNode](03-mesh-node.ko.md) |
| [Spot](../00-foundation/02-glossary.ko.md#spot) membership transaction과 relocation | [Spot과 Actor membership](05-spot-actor-membership.ko.md) |
| [STREAM session](../00-foundation/02-glossary.ko.md#stream-session)(하나의 client connection을 수락한 때부터 닫을 때까지 유지하는 서버 실행 단위) 연동 | [Session–Actor binding](../04-session/02-session-actor-binding.ko.md) |
| Payload와 metadata | [메시지 모델](../00-foundation/05-message-model.ko.md) |
| Callback 실행과 completion | [비동기 실행 정책](../01-execution/01-submit-and-completion.ko.md) |

## 2. Actor identity와 서로 독립적인 상태

### 2.1 ActorId와 stable type

Actor는 각 Spot의 현재 owner, ObjectGeneration과 lifecycle 상태를 여러 node가 함께
확인하도록 보관하는 저장소인 [Location Store](../00-foundation/02-glossary.ko.md#location-store)
namespace 전체에서 유일한 logical `ActorId`로 식별하는 stateful object다.

`ActorId`는 UTF-8 `1..255` bytes이며 대소문자를 구분해 그대로 비교하는 값이다. Framework는
Unicode normalization이나 case folding을 적용하지 않는다.

[`MeshName`](../00-foundation/02-glossary.ko.md#meshname)은 Actor를 처음 배치할 곳을
선택할 때 사용하는 속성이며 Actor identity에 포함되지 않는다. 따라서 같은 `ActorId`를 서로 다른 Mesh마다 중복 생성할 수 없다.

Actor type은 UTF-8 `1..255` bytes의 stable name이다. Actor를 생성할 때 이 이름으로
factory를 선택한다. 언어의 class 이름이나 generic type 이름을 Store 또는 wire의
identity로 사용하지 않는다. 같은 server에 같은 stable type을 두 번 등록하면
startup 오류다.

### 2.2 ActorRef

`ActorRef`는 특정 시점의 Actor 위치를 나타내는 변경할 수 없는 snapshot이다.

| `ActorRef` field | 의미 |
|---|---|
| `ActorId` | Logical Actor identity다. |
| [`ObjectGeneration`](../00-foundation/02-glossary.ko.md#objectgeneration) | 같은 ActorId의 서로 다른 logical incarnation을 구분하는 0이 아닌 unsigned 63-bit 값이다. Relocation 중 target에서 Actor 객체를 다시 만드는 `RecreateOnRelocation`은 같은 incarnation을 계속 사용하므로 이 값을 바꾸지 않는다. |
| 현재 `MeshName` | 현재 owner가 속한 Mesh다. |
| 현재 `NodeRid` | 현재 [owner](../00-foundation/02-glossary.ko.md#owner) node의 RID다. |

`ActorRef`는 Actor message의 target으로 사용하는 값이 아니다. Actor가 이동하거나
다시 만들어지면 이전 `ActorRef`는 stale할 수 있다.

[`ObjectGeneration`](../00-foundation/02-glossary.ko.md#objectgeneration)은 JSON에서 decimal
string으로 표현한다. 별도의 `ActorRefSnapshot` public type은 제공하지 않는다.

### 2.3 Spot membership과 STREAM binding

Actor는 다음 두 상태를 서로 독립적으로 관리한다.

| 상태 축 | 가능한 상태 | 이 상태가 나타내는 것 |
|---|---|---|
| Spot membership | [Entry Spot](../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot), user Spot, 이동 중 | Actor의 logical 위치와 Spot membership을 나타낸다. |
| STREAM binding | unbound, bound | 현재 client session으로 push하거나 session payload를 받을 수 있는지를 나타낸다. |

Actor가 user Spot에 존재하기 위해 bound session이 필요하지 않다. Session bind나
unbind도 Actor의 현재 Spot을 바꾸지 않는다.

한 Actor는 동시에 session 하나에만 bind할 수 있다. 반대로 session 하나에는 여러
Actor를 bind할 수 있다.

## 3. Actor queue

Actor payload의 queue와 실행 gate는
[실행 계약 §2](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)가 정의한다.
Actor send/request, [STREAM session](../00-foundation/02-glossary.ko.md#stream-session) relay와 Actor 사이의
호출은 이 Actor queue를 사용한다.

Gate·turn·Yield·Actor claim은
[실행 계약 §2·§3](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)이 소유한다.
Entry Spot과 User Spot의 membership 처리 순서는
[Spot과 Actor membership](05-spot-actor-membership.ko.md#3-entry-spot과-user-spot의-actor-membership)을 따른다.

### 3.1 Deferred Join barrier

Actor Join은 `JoinSpot(...)` 또는 `JoinEntrySpot(...)` call의 `Defer()`로 등록한다.
`Defer()`는 현재 handler가 끝난 뒤 Join을 실행하도록 예약하는 동기 terminal이다.
호출한 자리에서는 target을 찾거나 Store에 접근하지 않는다. 현재
handler에 변경할 수 없는 Join 요청을 기록하고, 이 Actor의 다음 message가 Join보다
먼저 실행되지 않도록 [Deferred Join barrier](../00-foundation/02-glossary.ko.md#deferred-join-barrier)(비활성
queue barrier)만 등록한다.

Join call에는 `Async`, `await`, `submit`, coroutine terminal과 `Yield`를 제공하지
않는다. `Defer()` 자체도 Spot gate나 Actor queue claim을 반납하지 않는다. 현재
handler는 계속 실행하며, 마지막 awaited continuation까지 정상적으로 끝나야
Framework가 barrier를 활성화하고 Join을 시작한다. Handler가 exception이나
cancellation으로 끝나면 그 handler가 등록한 비활성 barrier를 모두 폐기한다.

Registration은 Actor generation, current membership, immutable request
snapshot, absolute deadline과 non-zero 128-bit operation ID를 고정한다.

Cross-node Join request와 application reply에는
[service wire의 application payload 크기 규칙](../02-channel-transport/06-wire-protocol.ko.md#decode-검증과-크기-상한)을
적용한다. Request를 생략하면 empty `ZLinkMessage`를 고정한다. 각 `Defer()`는
request를 변경할 수 없는 snapshot으로 만들고 monotonic clock을 기준으로 absolute
deadline을 계산한다. Timeout 기본값은 5초이며, 명시한 값은 millisecond로 올림한
`1..INT_MAX` 범위의 유한한 값이어야 한다. 범위 밖 timeout의 현재 registration은 일부
record를 남기지 않고 동기 startup configuration error로 실패한다.

Actor send/request handler와 User·Entry Spot의 packet·request·subscription·timer handler에서 local member
Actor의 Join을 등록할 수 있다. [Factory](../00-foundation/02-glossary.ko.md#factory)(등록된
stable type에 맞는 Actor instance를 생성하는 application 제공 코드), `Configure`, lifecycle callback, relocation adapter, detached task,
Instance Spot handler와 Framework가 관리하지 않는 thread에서는 `InvalidOperation`이다. 같은 call의
두 번째 `Defer()`는 `InvalidOperation`, 같은 Actor의 다른 pending membership transition은 `Unavailable`이다.

Framework가 `Defer()`를 허용하는 시간 범위를 handler registration scope라 한다.
Handler가 실행되는 동안과 Framework가 추적하는 awaited continuation에서는 이
scope가 열려 있다. Scope가 닫힌 뒤 호출하면 `InvalidOperation`이다.
Application이 handler에서 시작하고 기다리지 않은 detached task에서 `Defer()`를
호출하는 것은 계약 위반이다. Framework는 모든 언어에서 이 오용을 handler 종료
전에 발견한다고 보장하지 않는다.

Handler turn, 비활성 barrier와 scope는 현재 process의 메모리에만 유지한다. Join
실행이나 Location Store commit 전에 process가 종료되면 이 registration과
completion을 재생하지 않으며 source authority와 membership을 그대로 유지한다.

Registration 뒤 source를 seal하기 전에 도착한 payload는 barrier 뒤의 Actor queue가
수락한다. Cross-node relocation에서는 이 payload도 accepted journal과 아직 실행하지 않은
queue 작업과 함께 target으로 옮긴다.

Source를 seal한 뒤에는 owner 변경 commit 전후의 처리 방식이 다르다. Commit 전 payload는
relocation ingress hold에 보관한다. Commit이 끝난 뒤 이전 owner에 도착한 payload는
[Message Follow](../00-foundation/02-glossary.ko.md#message-follow)로 새 owner에 전달한다.

같은 handler가 barrier를 등록한 Actor에 request를 보내고 그 reply를 기다리면,
request는 barrier 뒤에서 기다리고 handler도 끝날 수 없어 순환 대기가 생긴다.
Framework는 이 request를 제출하기 전에 `InvalidOperation`으로 거부한다.

Join과 maintenance가 경쟁하면 먼저 확정한 제어 상태를 따른다. Join claim이
`Relocate`보다 먼저면 maintenance는 Join이 terminal 상태가 될 때까지 기다린다.
`Relocate` seal이 먼저면 Join은 `Unavailable`, shutdown admission seal이 먼저면
`ShuttingDown`으로 실패한다.

Actor가 이미 요청한 User Spot에 속해 있거나 Entry Spot Actor가 다시
`JoinEntrySpot`을 호출하면 실제 위치를 바꾸지 않고 `Accepted` completion을
실행한다. Location Store와 membership을 변경하지 않으며 join·joined·leave
lifecycle callback도 실행하지 않는다.

Request handler가 application reply를 encoding하지 못하면 handler failure로
처리하여 비활성 barrier를 폐기한다. Encoding이 끝난 뒤 caller가 연결을
종료했거나 transport가 reply를 수락하지 못한 경우에는 이미 등록한 Join을
취소하지 않는다.

Actor handler는 Actor 자신의 mutable state를 소유한다. Room, stage 또는 zone처럼
Spot이 소유한 상태를 읽거나 바꾸려면 Actor handler가 명시적인 Spot send/request를
제출해야 한다. 이 작업은 target Spot turn에서 실행된다.

Actor handler는 containing Spot object를 받는다. `SpotWide`에서는 shared gate 안에서 Spot state를 사용할
수 있다. `PerActor`와 Entry에서는 containing Spot의 mutable state를 직접 공유하지 않고 위의 명시적인
Spot send/request를 사용한다.

Actor가 Ready가 되었다는 notification, request 완료, relocation 단계 전환과 session
binding 진행은 Framework가 전용 queue에서 처리한다. Actor의 업무 handler가
실행되는 queue와 분리되어 있으므로 application handler가 비동기 작업을 기다리는
동안에도 계속 처리할 수 있어야 한다.

## 4. Spot이 처리하는 Actor control

Spot은 Actor application payload를 처리하지 않는다. [Spot turn](../00-foundation/02-glossary.ko.md#spot-turn)에서 처리하는 Actor
관련 작업은 membership과 lifecycle control뿐이다.

| Control 작업 | Spot에서 처리하는 내용 |
|---|---|
| Join | Actor membership을 허용할지 판단하고 Spot이 소유한 membership을 갱신한다. |
| Leave | membership을 해제하고 Spot이 소유한 상태를 정리한다. |
| Relocation prepare·commit·abort | 이동 transaction에 맞춰 Spot이 소유한 상태를 일관되게 변경한다. |
| Actor lifecycle notification | Actor 생성·종료 뒤 Spot이 소유한 후속 작업을 실행한다. |

Framework는 이 lifecycle 작업을 target Spot의 전용 queue에 넣는다.
Callback의 gate와 turn은 [실행 계약 §2](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)를 따른다.

Actor가 소유한 상태를 바꾸는 lifecycle 작업도 Actor의 전용 queue에서 하나씩
실행한다. Actor와 Spot 양쪽 상태를 함께 바꾸는 순서와 오래된 owner의 변경을
거부하는 규칙은 [Spot과 Actor membership](05-spot-actor-membership.ko.md)이 정의한다.

Actor의 lifecycle 작업과 application payload 작업 사이의 lane 우선순위와 수락 순서는 [실행 계약 §7](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-lanes)이 정한다.

## 5. Actor 메시징

Actor send/request의 target은 global `ActorId`다. Framework는 [Ready](../00-foundation/02-glossary.ko.md#ready) 상태인 현재
incarnation과 [authority](../00-foundation/02-glossary.ko.md#authority)가 가리키는 owner route를
positive route cache 또는 [Location Store](../00-foundation/02-glossary.ko.md#location-store)에서 찾는다.
그 뒤 owner fence를 확인하고 target queue에 message를 제출한다. 찾을 때 확인한
`ObjectGeneration`은 route snapshot과 stale cache를 구분하는 정보이며 Actor handler의 target
일치 조건이 아니다.

Local Actor와 remote Actor는 handler 실행과 completion에 같은 의미를 사용한다.

Caller는 다음 값을 Actor message target으로 지정하지 않는다.

- `MeshName`
- `ActorRef`
- Owner RID
- 현재 Spot의 전역 주소

### 5.1 Route cache와 generation

- Missing, Creating과 Store failure 결과는 negative cache에 저장하지 않는다.
- Ready 상태인 현재 위치를 보관하는 positive cache의 수명은
  [Location runtime §7.3](../05-location-relocation/01-location-runtime.ko.md#73-이전-owner로-도착한-message를-새-owner에게-전달한다)을 따른다.
- 더 큰 StoreVersion 또는 stale result를 확인하면 positive
  cache를 즉시 무효화한다.
- `ObjectGeneration`은 Actor direct message의 target 일치 조건이 아니다.
- Resolve 뒤 같은 owner에서 Actor가 destroy되고 같은 `ActorId`로 다시 만들어졌다면,
  target queue가 수락하는 시점의 current Ready Actor가 message를 처리한다.
- 찾은 owner가 더 이상 해당 ActorId를 소유하지 않으면 현재 operation은 stale route
  오류로 끝낸다. 재제출 경계는 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.
- Request timeout이나 실행 여부를 알 수 없는 실패 뒤 재제출은 같은 [§5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)를 따른다.
- Actor direct messaging은 session binding을 만들거나 바꾸지 않는다.

### 5.2 Handler 선택

Framework는 Actor type, message kind와 packet name으로 handler를 선택한다. 같은
Actor handler namespace에 같은 key를 두 번 등록하면 startup 오류다.

Handler type과 signature는 언어별 공개 interface 문서가 정의한다.
Handler instance와 scoped dependency는 hosting Spot이 아니라 해당 Actor activation이
소유한다. 서로 다른 Actor가 같은 handler instance를 공유하지 않으며 relocation과
cross-node Join 뒤 target Actor activation에서 다시 만든다. 자세한 수명 계약은
[Framework API의 handler 수명](../00-foundation/06-framework-api.ko.md#11-handler-실행-객체와-dependency-수명)을
따른다.

Actor와 Actor Context는 composition 관계다. Framework는 factory를 호출하기 전에 `ActorId`,
`ObjectGeneration`, current `MeshName`, nullable current `SpotId`와 bound-session capability를 가진 Context를 만든다. Factory는 ID를 별도 인자로 받지 않고 이 Context만 받는다. 반환한 Actor는 전달받은
Context를 read-only `Context` member로 그대로 노출해야 하며 `Configure()`는 Context 인자를 받지 않는다.
다른 Context를 반환하면 staging Actor를 Ready로 공개하지 않는다.

Same-node Join은 Actor instance와 Context를 유지하고 membership commit에서 `SpotId`만 바꾼다. Cross-node
Join은 Actor ID와 ObjectGeneration을 유지하되 target owner와 membership에 결합한 새 Context를 target
factory에 전달한다. Commit 뒤 source Context의 identity는 source leave callback까지 읽을 수 있지만 새
send/request/session mutation/Join은 `Unavailable`로 끝나며 current target으로 자동 전달하지
않는다.

## 6. Actor lifecycle

### 6.1 Factory와 relocation policy 등록

Object Server는 다음 값을 함께 등록한다.

- Actor [stable type](../00-foundation/02-glossary.ko.md#stable-type)
- [Factory](../00-foundation/02-glossary.ko.md#factory)
- factory configure callback에서 선택하는 relocation policy

Relocation policy를 생략하는 overload나 compatibility default는 제공하지 않는다.

`PreserveStateWith`를 선택하면 해당 Actor type에 맞는 `ActorRelocationAdapter`를 같은
등록에서 제공해야 한다. Adapter는 Actor 상태를 application만 해석하는 byte sequence로
저장하고 복원한다. Framework는 이 byte sequence의 내용을 해석하지 않으며 별도의
state contract ID도 관리하지 않는다.

`PreserveStateWith`는 source handler가 정상적으로 끝난 시점의 application state를
capture하여 target Actor에 복원한다. `RecreateOnRelocation`은 target에서 Actor 객체를 다시
만들지만 application state를 복원하지 않는다. 대신 Framework가 소유한 실행 전
queue와 timer 정보는 이동 후에도 유지한다. 두 policy 모두 같은 logical Actor의
이동이므로 `ObjectGeneration`을 바꾸지 않는다. Cross-node 이동에서 owner가 바뀌면,
같은 object incarnation에서 authority owner가 바뀐 순서를 나타내는
값인 [`AuthorityOwnerGeneration`](../00-foundation/02-glossary.ko.md#authorityownergeneration)만
증가한다.

Session에 bind된 Actor의 이동에서 command 44 `sessionRelocationRoute`를 제출하는 시점은
[Spot과 Actor membership §4.2](05-spot-actor-membership.ko.md#42-다른-node의-spot으로-actor를-join하는-순서)가,
Session owner의 처리는
[Session–Actor binding §8](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
정한다.

다음 .NET 발췌는 factory와 relocation policy를 함께 등록하는 공통 규칙을 이해하기
위한 예시다. 다른 언어에 같은 signature를 요구하지 않으며, 정확한 .NET 계약은
[.NET Actor interface](../languages/dotnet/interfaces/06-actors.ko.md)가
정의한다.

```csharp
public interface IZLinkActorRelocationAdapter<TActor>
    where TActor : class, IZLinkActor
{
    ValueTask<byte[]> CaptureAsync(
        TActor actor,
        CancellationToken cancellationToken);
    ValueTask RestoreAsync(
        TActor actor,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken);
}

public interface IZLinkActorFactoryBuilder<TActor>
    where TActor : class, IZLinkActor
{
    IZLinkActorFactoryBuilder<TActor> DisableRelocation();
    IZLinkActorFactoryBuilder<TActor> RecreateOnRelocation();
    IZLinkActorFactoryBuilder<TActor> PreserveStateWith<TAdapter>()
        where TAdapter : class, IZLinkActorRelocationAdapter<TActor>;
}
```

### 6.2 Create와 GetOrCreate 입력

Actor manager의 `Create`와 `GetOrCreate`는 한 번만 제출할 수 있는 fluent call이다.
두 call 모두 다음 required 값을 받는다.

- `ActorId`
- Stable Actor type

다음 값은 선택 사항이다.

- `InMesh`
- Encoded creation request
- Timeout

Caller는 target RID, predicate, factory class 또는 placement callback을 지정할 수
없다.

같은 option을 두 번 설정하면 `InvalidOperation`이다. Terminal submit을 두 번
실행하면 `InvalidOperation`이다.

Terminal submit을 시작할 때 end-to-end [deadline](../00-foundation/02-glossary.ko.md#deadline) 하나를 고정한다. 이 deadline은
resolve, reservation, factory 실행과 Ready barrier 전체에 적용된다.
Deadline까지 생성 terminal(Ready commit의 Store 응답 포함)이 확정되지 않으면 caller는 deadline에
`DeadlineExceeded`로 끝나며 Store 응답을 기다리지 않는다. Deadline 전에 보낸 commit이 deadline 뒤에
accepted되어도 그 caller의 결과는 바꾸지 않고, Store에 들어간 authority와 terminal record도 되돌리거나 다시 쓰지
않는다. Actor가 실제로 생성됐는지는 Store authority가 정하며 이후 `Find`·create가 Store를 읽어 판정한다
([Submit과 완료 §9](../01-execution/01-submit-and-completion.ko.md#9-request-completion--완료-경쟁과-timeout-budget)의
timeout이 원격 업무를 되돌리지 않는 규칙과 같다).

다음 .NET 발췌는 fluent call에서 required 값과 optional 값을 나누는 방법을 보여준다.

```csharp
public abstract record ZLinkActorCreateResult
{
    public sealed record Existing(ActorRef Actor)
        : ZLinkActorCreateResult;

    public sealed record Created(
        ActorRef Actor,
        ZLinkMessage? Reply)
        : ZLinkActorCreateResult;

    public sealed record Rejected(ZLinkMessage? Reply)
        : ZLinkActorCreateResult;
}

public interface IZLinkActorManager
{
    IZLinkActorCreateCall Create(string actorId, string actorType);
    IZLinkActorGetOrCreateCall GetOrCreate(string actorId, string actorType);
    ValueTask<ActorRef?> FindAsync(
        string actorId,
        CancellationToken cancellationToken = default);
    ValueTask<bool> DestroyAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default);
}

public interface IZLinkActorCreateCall
{
    // Actor를 처음 생성할 Mesh를 지정한다.
    // Object role Mesh가 하나면 생략할 수 있고, 둘 이상인데 생략하면 InvalidOperation이다.
    IZLinkActorCreateCall InMesh(string meshName);
    IZLinkActorCreateCall Request(ZLinkMessage request);
    IZLinkActorCreateCall Request<TRequest>(TRequest request);
    IZLinkActorCreateCall Timeout(TimeSpan timeout); // 전체 생성 deadline을 정한다.
    ValueTask<ZLinkActorCreateResult> Async(
        CancellationToken cancellationToken = default);
}

public interface IZLinkActorGetOrCreateCall
{
    IZLinkActorGetOrCreateCall InMesh(string meshName);
    IZLinkActorGetOrCreateCall Request(ZLinkMessage request);
    IZLinkActorGetOrCreateCall Request<TRequest>(TRequest request);
    IZLinkActorGetOrCreateCall Timeout(TimeSpan timeout);
    ValueTask<ZLinkActorCreateResult> Async(
        CancellationToken cancellationToken = default);
}
```

```csharp
ZLinkActorCreateResult result = await actorManager
    .Create("player-42", "player") // ActorId와 stable type은 required 값이다.
    .InMesh("world")
    .Timeout(TimeSpan.FromSeconds(5))
    .Async(cancellationToken);     // Created 또는 Rejected를 반환한다.
```

### 6.3 Mesh와 placement target 선택

`InMesh`를 지정했다면 해당 Mesh를 사용한다. 생략했다면 다음 규칙으로 Mesh를 정한다.

| 조건 | 결과 |
|---|---|
| Object `Client` 또는 `Server` role을 가진 Mesh가 하나다. | 그 Mesh를 자동 선택한다. |
| 후보가 없다. | `NotConfigured`로 끝난다. |
| 후보가 둘 이상이다. | `InvalidOperation`으로 끝난다. |
| `InMesh`로 지정한 Mesh가 없다. | `NotFound`로 끝난다. |

Framework는 다음 순서로 target 후보를 검사한다.

1. Object role을 확인한다.
2. 요청한 stable type이 등록되어 있는지 확인한다. 새 Actor를 만드는 Create·GetOrCreate는 이 가운데
   그 Actor stable type을 받는 Entry Spot type을 등록한 Object Server(descriptor capability의 `entryAccepted`가
   `true`인 node)만 남긴다.
3. Active·pending capacity가 남아 있는지 확인한다.
4. 남은 후보에 node-wide placement weight를 적용한다.

Caller는 target node나 endpoint를 선택하지 않는다.

새 Actor의 initial Entry Spot membership은 생성 node에서 그 Actor stable type을 받는 Entry Spot이 `OnCreateActor`로
승인한다([Spot model §3.2](01-spot-model.ko.md#32-spot-종류별-lifecycle-callback)). 따라서 Actor factory만 등록하고 그 type을 받는 Entry Spot type이 없는
node는 새 Actor를 만들지 않는다. 그런 node도 이미 있는 Actor의 join·relocation target은 될 수 있다. 선택한 target에
그런 Entry Spot type이 없으면 target은 callback 전 Framework 처리 실패(`Unavailable`, [오류 모델 §2.1](../00-foundation/07-framework-error-model.ko.md#21-wire-failure-code와-errorkind)의 wire 대표 code)로 그 생성을 끝낸다. 이 결과는 application
`Rejected`가 아니므로, Framework는 [Location runtime §7](../05-location-relocation/01-location-runtime.ko.md#7-actor와-user-spot을-만든다)의
`Reserve` 실패와 같이 그 host 실행 세대를 제외하고 deadline까지 다른 후보를 고른다.

### 6.4 Creation request와 factory 실행

Encoded creation request는 최대 1 MiB다. 생성 권한을 확정하는 전체 절차 — reservation,
factory 실행이 안전해야 하는 이유, Entry Spot `OnCreateActor`의 승인·거절·예외 처리와
그 결과로 공개되는 authority — 는 [Spot과 Actor membership §2](05-spot-actor-membership.ko.md#2-object를-하나만-생성하도록-확정하는-과정)가
소유한다. 이 절은 Actor manager가 그 절차를 어떤 입력으로 시작하는지만 정의한다.

Factory가 만든 Actor는 아직 외부에 공개되지 않은 staging instance다. 승인 여부는
Entry Spot의 `OnCreateActor`가 결정하며, 거절된 Actor는 `Find`로 조회할 수 없고
message를 받을 수 없으며 active capacity를 소비하지 않는다. Actor를 Ready로 공개한 뒤
destroy하는 방식으로 거절을 구현하지 않는다.

### 6.5 Create와 GetOrCreate의 차이

Exclusive `Create`를 실행할 때 같은 type의 Ready Actor가 이미 있으면
`AlreadyExists`로 끝난다. 다른 type의 Actor가 있으면 `TypeMismatch`로
끝난다. 같은 type의 Actor가 Creating이면 그 생성의 결과를 기다린다. 거절되거나 실패한 생성은 Actor를
남기지 않으므로 Creating만 보고 이미 있다고 답하지 않는다. Ready가 되면 `AlreadyExists`로 끝나고, authority가
없어지면 남은 deadline 안에서 새 생성을 경쟁한다. Destroy가 진행 중이면 끝나기를 기다리지 않고 `AlreadyExists`로
끝난다.

Owner가 끝난(강제 종료 등) Actor record는 [Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의 해제 규칙을 따른다.

`GetOrCreate`는 같은 type의 Ready Actor가 있으면 새 reservation과 callback 실행 없이
현재 incarnation을 `Existing`으로 반환한다. 같은 type의 Actor가 Creating이거나 destroy가
진행 중이면 그 상태가 끝날 때까지 bounded backoff로 authority를 다시 확인한다. Destroy가 끝나
authority가 없어지면 남은 deadline 안에서 새 incarnation의 생성을 경쟁한다. 동일한 ActorId에
여러 process가 동시에 `GetOrCreate`를 호출해도 Location Store의
[reservation](../00-foundation/02-glossary.ko.md#reservation-id)에 성공한 target만 생성을 실행한다.

**Destroy를 호출한 turn에서는 같은 ActorId를 다시 만들 수 없다.** [§6.8](#68-종료와-destroy)의 두 turn에서 호출한
destroy가 수락됐고 아직 끝나지 않았으면, 그 turn에서 같은 ActorId로 호출한 `GetOrCreate`는 destroy가 끝나기를
기다리지 않고 제출 전에 `InvalidOperation`으로 끝난다. 그 destroy가 끝나는 데 현재 turn의 종료가 필요할 수 있기
때문이다. 진행 중이던 destroy에 합류한 호출에도 똑같이 적용한다. Runtime이 현재 turn을 알 수 없는 자리에서 호출한
`GetOrCreate`는 아래의 다른 turn과 같이 기다린다. `Create`는 다른 자리에서와 같이 `AlreadyExists`로
끝난다. 두 오류의 메시지에는 이 turn에서 destroy한 Actor이며 turn이 끝난 뒤에 만들 수 있다는 것을 적는다. 다른
turn에서 호출한 `GetOrCreate`는 위의 규칙대로 destroy가 끝나기를 기다린다.

`Created`·`Rejected`·`Failed`·`Existing` 각 상태의
의미, 동시 생성 경쟁에서 나중 operation이 어떻게 합류하는지, 그리고 `OperationId` 재전송이
terminal record를 얼마나 보존하는지는
[Spot과 Actor membership §2](05-spot-actor-membership.ko.md#2-object를-하나만-생성하도록-확정하는-과정)가
정의한다.

### 6.6 Find

Manager의 `Find(ActorId)`는 Ready 상태인 current authority의 `ActorRef`를 반환한다.
Actor 생성을 시작하지 않으며 별도의 Actor directory도 제공하지 않는다.

### 6.7 Spot 이동

Actor를 user Spot으로 옮기는 join·leave·relocation은
[Spot과 Actor membership](05-spot-actor-membership.ko.md)의 fencing과 barrier를 따른다.

이동 중에 수락한 payload를 이전 Spot callback으로 보내지 않는다. Payload는 Actor
queue에서 순서를 유지한다.

### 6.8 종료와 destroy

Actor 종료는 새로운 payload admission을 닫고 session binding과 location ownership을
정리한다. Bound session의 연결이 종료되었다는 이유만으로 Actor를 자동 종료하거나
현재 Spot에서 자동 leave하지 않는다.

Lifecycle 종료를 허용하는 정확한 상태와 transaction은
[Spot과 Actor membership](05-spot-actor-membership.ko.md)이 정의한다.

Actor destroy는 `ActorRef`를 받는다. Actor가 user Spot에 있으면 먼저 leave
또는 Entry Spot join을 완료해야 한다.

Destroy는 membership 이동이 아니다. 따라서 성공 과정에서 `OnLeaveActor`를 다시
호출하지 않는다.

Framework는 다음 순서로 destroy를 진행한다.

1. 새로운 payload admission을 닫고, Location Store의 Actor authority record를 `Closing`으로
   바꾼다. 이 변경은 현재 `objectGeneration`과 owner를 보존하는 CAS 한 번이다. 다른 node는 이
   상태로 destroy가 진행 중임을 관찰한다(`GetOrCreate`의 대기는 [§6.5](#65-create와-getorcreate의-차이), `Create`의 결과는
   [Location runtime §7](../05-location-relocation/01-location-runtime.ko.md#7-actor와-user-spot을-만든다) 결과 표의 `Closing` 행).
2. 진행 중인 lifecycle 작업을 정리한다.
3. Session binding을 제거하고 [Session owner에 알린다](../04-session/02-session-actor-binding.ko.md#actor-destroy-unbound).
4. Location ownership과 registry entry를 제거한다.

| 상태 | Destroy 결과 |
|---|---|
| 같은 incarnation이 이미 없다. | Idempotent `false`를 반환한다. |
| 같은 incarnation의 destroy가 진행 중이다. | Owner node에서 호출했으면 그 destroy에 합류해 1단계의 결과를 받는다. 1단계가 이미 성공했으면 바로 `true`를 반환한다. 다른 node에서 호출했으면 아래 결과 관찰 표를 따른다. |
| 같은 ActorId의 다른 generation이 있다. | `InvalidOperation`으로 끝난다. |
| Actor가 이동을 위한 seal 상태다. | `Unavailable`로 끝난다. |

Framework는 current `ActorRef`를 다시 찾아 새 incarnation을 종료하지 않는다.

**Destroy는 1단계 `Closing` CAS의 결과를 받으면 반환한다.** Entry Spot context의 destroy와 Actor manager의
`Destroy`가 같고, 어디서 호출했는지와 관계없다. CAS가 성공한 것을 destroy가 수락됐다고 한다. 2~4단계는 owner가 이어서
진행하며 어느 호출도 기다리지 않는다.

남은 단계에는 그 Actor의 turn이 필요하고, 그 Actor의 진행 중인 lifecycle callback은
[Entry Spot의 Spot gate](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)를 필요로 할 수 있다.
호출이 destroy의 끝까지 기다리면 자기 turn의 종료를 기다리는 순환이 될 수 있고, runtime은 호출한 자리만으로 그런 호출을
모두 구별할 수 없다. 그래서 반환 시점을 호출한 자리로 나누지 않는다.

다음 두 turn에서 시작한 destroy의 남은 단계는 그 turn이 끝난 뒤에 진행한다. 두 turn은 언제나 그 Actor의 owner node에 있다.

- Actor가 자신의 handler turn에서 호출한 자기 destroy
- Entry Spot의 Spot handler·timer·lifecycle callback에서 호출한, 그 Entry Spot에 있는 Actor의 destroy

그 밖의 자리나 runtime이 현재 turn을 알 수 없는 자리에서 시작한 destroy의 남은 단계는 바로 진행한다.

1단계의 실패는 owner node에서 시작하거나 합류한 호출이 받는다. 2~4단계의 실패는 이미 반환한 호출의 결과를 바꾸지 않으며, owner가 원래 오류를 진단에
남긴다. 남은 단계가 실패하면 authority는 `Closing`으로 남아 새 작업을 받지 않고, 그 record가 해제될 때까지 같은
ActorId를 다시 만들 수 없다. Record 해제는
[Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)이 정한다.

**1단계 `Closing` CAS가 실패하면 그 destroy는 그 실패로 끝나고 incarnation은 destroy 전 상태로 돌아간다.**
authority는 그대로 `Ready`이며 Actor는 새 작업을 계속 받는다. 이 시도가 닫은 admission과 teardown 표시는 되돌리고,
같은 incarnation에 대한 다음 destroy 호출은 이 실패에 합류하지 않고 1단계부터 새로 시도한다. 시도를 되돌리기 전에
합류한 호출은 같은 실패를 받는다.

1단계의 결과를 기다리는 동안 이 Actor에 Session 연결이 끊겼다는 통지가 도착하면 owner는 그 통지를 잡아 둔다. CAS가 실패하면
잡아 둔 통지를 Actor에 전달하고, 성공하면 실행하지 않고 버린다. 버린 통지는 오류로 기록하지 않는다. Location Store가 응답하지 않아 1단계가
실패한 Actor도 자신의 Session이 끊긴 것을 알게 하기 위해서다.

Destroy는 Actor의 owner node만 실행한다. Owner가 아닌 node에서 destroy를 호출하면 그 node는
authority record가 가리키는 owner에게 command 27 `actorDestroy`
([wire command 표](../02-channel-transport/06-wire-protocol.ko.md#3-command-space))를 보낸다.
이 command는 응답이 없는 infrastructure command이며, body는 `correlation`과 `ActorRef`의 ActorId·generation·owner fence를 담은 actor route fence다(규범 schema의 `actorDestroy`).
Owner는 받은 incarnation에 대해 위 순서의 destroy를 시작하거나, 같은 incarnation의 destroy가
진행 중이면 그 destroy에 합류한다. Generation이 다르거나 seal 상태이면 위 표와 같이 destroy를 시작하지 않는다. 호출한 node가 받는
결과는 아래 관찰 표가 정한다.

호출한 node는 owner의 응답을 기다리지 않고 Location Store의 authority로 1단계의 결과를 관찰한다. 결과는
command를 보내기 전에 읽은 authority와 그 뒤의 관찰로 정한다.

| 관찰 | 결과 |
|---|---|
| 보내기 전에 읽은 authority가 없다. | Command를 보내지 않고 `false`로 끝난다. |
| 보내기 전에 읽은 authority가 이미 다른 generation이다. | Command를 보내지 않고 `InvalidOperation`으로 끝난다. |
| 보내기 전에 읽은 authority가 seal 상태다. | Command를 보내지 않고 `Unavailable`로 끝난다. |
| 보내기 전에 읽은 authority가 그 generation의 `Closing`이다. | Command를 보내지 않고 `true`로 끝난다. Destroy는 이미 수락됐다. Owner lease가 무효이면 끝나기 전에 Location runtime §6.1의 해제를 시작한다. |
| 보내기 전에 읽은 authority가 그 generation의 `Ready`이고 owner lease가 무효이다. | Command를 보내지 않고 `Unavailable`로 끝난다. |
| 보낸 뒤 그 generation의 authority가 `Closing`이 되거나, 없어지거나, 더 큰 generation으로 바뀐다. | `true`로 끝난다. 그 incarnation은 더는 새 작업을 받지 않고 되살아나지 않는다. |
| Deadline까지 그 generation의 authority가 `Closing`이 되지 않고 남아 있다. | 호출의 기존 deadline 결과로 끝난다. Owner의 1단계 실패 사유는 응답이 없어 전달되지 않는다. |

호출한 node는 owner가 살아 있는 Actor의 authority를 직접 지우지 않는다 — destroy 단계의 소유자는
owner 하나다. Owner가 없거나 owner lease가 끝난 Actor record는
[Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의 해제 규칙을 따른다.
Destroy가 `Closing`까지 진행된 뒤 owner가 끝난 record도 그 규칙이 해제한다.

## 7. Session binding

Session binding은 Actor와 현재 STREAM session 사이의 runtime 관계다. Binding token은
재연결과 늦게 도착한 이전 session 작업을 구분한다.

Actor handler는 현재 bound session을 사용해 다음 작업을 할 수 있다.

- Client로 one-way push 전송
- Session 연결 종료 요청

Session에서 들어와 Actor로 향하는 payload도 Actor queue에 직접 제출한다. Spot
membership은 route와 lifecycle 검증에 사용할 수 있지만 payload를 Spot callback으로
보내는 근거로 사용하지 않는다.

Bind, rebind, disconnect와 request correlation은
[Session–Actor binding](../04-session/02-session-actor-binding.ko.md)이 정의한다.

## 8. 실패와 관측

### 8.1 실패

| 조건 | 결과 |
|---|---|
| Logical ActorId에 Ready authority가 없다. | Actor target 오류로 끝난다. |
| ActorRef로 직접 지정한 호출에서 mapping이 없다. | `Unavailable`로 끝난다. Destroy는 [§6.8](#68-종료와-destroy)에 따라 `false`를 반환한다. |
| ActorRef로 직접 지정한 호출의 generation이 current generation과 다르다. | `InvalidOperation`으로 끝난다. |
| Actor가 commit 전 seal 상태다. | `Unavailable`로 끝난다. |
| Bound session이 필요한 작업에 유효한 binding이 없다. | `InvalidOperation`으로 끝난다. Binding을 먼저 만들어야 하는 순서 문제다. |

<a id="where-a-bound-session-failure-surfaces"></a>
이 줄은 binding을 한 번도 만들지 않은 상태와 만들었던 binding이 닫힌 상태를 함께 덮는다.
어느 쪽이든 지금 유효한 binding이 없으므로 bound session을 요구하는 작업은 실패한다. 다만
관측에는 두 경우를 구분해 남긴다. 닫힌 session은 상대가 사라졌음을 알 수 있어야 한다.

Bound session 실패도 다른 호출 실패와 같은 자리에서 관측한다. 호출 객체를 만드는 accessor가
아니라 그 호출의 terminal에서 끝나며, 언어별 비동기 완료 수단으로 관찰할 수 있다. Accessor가
먼저 던지면 같은 계약의 호출이 언어마다 다른 표면을 갖게 된다.

Handler가 없거나 decode가 실패하거나 application handler가 예외를 반환하면 request는
복원 가능한 reply route로 오류를 반환한다. One-way message는 runtime 관측 경로에
오류를 기록한다. 이 기록으로 끝난 one-way 실패는 그 Actor의 이후 호출을 실패하게 만들지
않는다. Actor는 계속 사용할 수 있는 상태로 남는다.

Drain 중에는 새로운 Actor 생성과 membership 배정을 막는다. 이미 수락한 Actor turn과
control transaction은 deadline까지 진행한다.

`OperationId`를 가진 durable lifecycle operation(Actor create·join, session bind 등)의 최초 수락·실패와
재제출 경계는 application request와 같이 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)와
[§9](../01-execution/01-submit-and-completion.ko.md#9-request-completion--완료-경쟁과-timeout-budget)가 정한다. Framework는 이 operation을
다시 보내지 않는다. `OperationId`와 target의 terminal record는 operation identity와 결과의 소유 계약이며
([membership §2](05-spot-actor-membership.ko.md#2-object를-하나만-생성하도록-확정하는-과정)) 자동 재전송의 근거가 아니다.

- **Deadline의 소유자는 operation(sender) 하나다.** Deferred join이나 remote transaction
  wrapper처럼 operation을 감싸는 층은 deadline을 operation에 전달하고 그 terminal을 기다리며,
  admission 대기 중 자기 timer로 경쟁하지 않는다 — timer가 둘이면 같은 operation이 서로 다른
  시점·종류로 두 번 끝난다.

### 8.2 관측 정보

Runtime은 다음 정보를 서로 구분하여 관측할 수 있어야 한다.

- Current `MeshName`과 Actor type
- Application queue와 control backlog
- ObjectGeneration
- membership state
- Session-binding state
- Dispatch 결과

ActorId는 metric label로 사용하지 않는다.

## 9. 구현 및 contract test 검증 요구

- Entry Spot과 user Spot의 Actor payload가 모두 Actor queue로 직접 전달된다.
- Actor payload가 Spot callback이나 [Spot application queue](../00-foundation/02-glossary.ko.md#spot-application-queue)를 거치지 않는다.
- Spot의 lifecycle 전용 queue에는 join·leave·relocation과 lifecycle control만
  넣으며 Actor 업무 payload를 넣지 않는다.
- Inbound dispatch가 Actor application instance를 찾기 전에 현재 relocation temporary queue가
  등록되어 있는지 확인한다. 있으면 해당 queue에 넣고, 없으면 기존 Actor dispatch를 사용한다.
- Restore 중 도착한 message를 temporary queue에서 실행하지 않는다. Commit 뒤 saved work,
  boundary 전 relay와 나머지 temporary 작업을 실제 Actor queue에 순서대로 넣고 regular route로
  전환한다. 필요한 lifecycle 작업을 끝낸 뒤 dispatch를 연다.
- Temporary queue 제거와 regular route 전환을 atomic하게 처리하여 message가 중복되거나
  누락되지 않게 한다.
- Relocation Restore가 relay-ready reply accepted 전에 명시적으로 실패하면 target temporary queue를
  실행하지 않고 폐기하며 source가 소유한 원본을 되돌린다. 그 뒤 source 재개와 target staging 정리는 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 authority 판정을 따른다.
- 같은 `RelocationId`, target attempt와 owner generation의 Restore를 여러 번 받아도 temporary
  queue와 application instance를 한 번만 만든다. 이전 attempt의 temporary queue는 사용하지 않는다.
- 같은 Actor의 payload가 ingress 종류와 관계없이 Actor queue 수락 순서대로 실행된다.
Gate·Yield·Actor claim과 self-request의 관찰은
[실행 계약 §16](../01-execution/02-handler-turn-and-execution-gate.ko.md#16-검증-요구)을 참조한다.

- Actor Join은 `Async`와 `Yield`를 제공하지 않고 handler 안에서 동기 `Defer()`로
  등록한다. 결과는 Actor completion callback으로 전달한다.
- `Defer()`는 target 조회나 Store I/O 없이 Join intent와
  [비활성 barrier](../00-foundation/02-glossary.ko.md#deferred-join-barrier)만
  등록하며 handler가 정상적으로 끝난 뒤에만 Join을 실행한다.
- 기본 5초 timeout을 적용하며, cross-node Join request와 reply의 크기는 service wire의
  application payload 규칙을 따른다.
- Same-node Join, cross-node Join과
  [`RecreateOnRelocation` relocation policy](../00-foundation/02-glossary.ko.md#relocation-policy)에서 같은 logical
  incarnation의 `ObjectGeneration`을 유지한다.
- Actor handler가 mutable Spot state에 직접 접근하지 않고 명시적인 Spot 호출을 사용한다.
- Session bind와 Spot membership이 독립적으로 바뀌며 서로를 암묵적으로 변경하지 않는다.
- 같은 ActorId를 서로 다른 MeshName에 중복 생성하지 않는다.
- Actor messaging이 ActorId만 받고 [owner route](../00-foundation/02-glossary.ko.md#owner-route)와 generation을 application에 요구하지 않는다.
- 동시에 같은 Actor 생성을 요청해도 생성 권한을 얻지 못한 target은 factory를
  추가로 실행하지 않고 같은 attempt의 완료를 기다린다.
- Creating을 관찰한 서로 다른 operation은 Ready 뒤 `Existing`을 받고, rejection·failure
  cleanup 뒤 새 reservation을 경쟁하며 앞선 application reply를 공유하지 않는다. `Create`는 Ready 뒤
  `Existing` 대신 `AlreadyExists`를 받는다.
- 다른 turn이나 다른 node에서 destroy가 진행 중인 Actor를 `Create`하면 기다리지 않고 `AlreadyExists`로 끝난다.
- 같은 source Node RID·lifecycle generation·`OperationId`로 다시 보낸 create는 original deadline 뒤
  5분 안에서는 처음과 같은 semantic 결과(`Created`·`Rejected`·`Failed`와 optional reply)를 받고,
  그 뒤 Ready authority가 없으면 새 reservation으로 다시 생성된다. 처음 caller가 deadline에
  `DeadlineExceeded`로 끝난 뒤 terminal이 accepted된 경우에는 재전송이 저장된 terminal의 결과를 받으므로 처음
  결과와 다를 수 있다(`DeadlineExceeded`는 terminal record가 아니다).
- `Rejected`·`Failed` 뒤에는 `Find`가 Actor를 찾지 못하고 reserved capacity가 반환된다.
- Durable lifecycle operation(Actor create·join, session bind)은 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)의
  판정 순서를 따르며 binding request를 0번 또는 1번 시작한다. 검증에는 선택 route가 준비된 상태에서 무관한
  outgoing 연결만 실패한 경우, 최초 대기 중 실패가 확정된 경우, 시작 뒤 handover가 일어난 경우를 포함하며, 각
  결과는 Submit §5·§9와 같고 같은 operation을 다시 시작하지 않는다.
- Deferred join과 remote transaction wrapper를 거친 호출은 감싼 operation의 terminal과 같은
  종류·같은 시점에 끝나며, admission 대기 중 wrapper가 먼저 timeout을 만들지 않는다.
- Destroy가 같은 generation만 인정하고 새 incarnation으로 다시 지정하지 않는다.
- Entry Spot의 Spot handler·timer·lifecycle callback 각각에서 그 Entry Spot에 있는 Actor의 destroy를 호출하면
  `Closing` CAS가 성공한 때에 반환한다. 그 Actor의 다른 lifecycle callback이 같은 Spot gate를 기다리고 있어도
  반환하며, 호출한 turn이 끝난 뒤 그 callback과 destroy의 남은 단계가 모두 끝난다.
- Entry Spot context의 destroy와 Actor manager의 `Destroy`는 어디서 호출해도(두 turn, Framework 밖의 비동기 완료, application
  worker, 다른 node) 남은 단계가 끝나지 않은 동안 `Closing` CAS의 성공으로 반환한다.
- `Closing` CAS가 실패하면 owner node에서 시작한 호출과 합류한 호출이 같은 실패를 받고 Actor는 새 작업을 계속 받는다.
- 남은 단계가 실패해도 이미 반환한 호출의 결과는 바뀌지 않고, owner의 진단에 원래 오류가 남는다.
- 두 turn에서 호출한 destroy가 수락됐고 아직 끝나지 않은 동안, 같은 turn에서 같은 ActorId로 호출한 `Create`는 `AlreadyExists`로,
  `GetOrCreate`는 기다리지 않고 `InvalidOperation`으로 끝난다. 다른 turn이나 runtime이 현재 turn을 알 수 없는 자리의
  `GetOrCreate`는 destroy가 끝나기를 기다린 뒤 새 incarnation의 생성을 경쟁한다.

---

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 03. MeshNode](03-mesh-node.ko.md) · [다음: 05. Spot과 Actor membership](05-spot-actor-membership.ko.md)
