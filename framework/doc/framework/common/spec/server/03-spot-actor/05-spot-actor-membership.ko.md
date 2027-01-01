---
title: "Spot과 Actor membership"
---

# Spot과 Actor membership

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 04. Actor 모델](04-actor-model.ko.md) · [다음: 06. Spot 주소 메시징](06-spot-address-messaging.ko.md)

> **이 장이 정의하는 것** — Actor 생성, Spot membership, relocation과 aggregate
> relocation. 자동 failover는 범위 밖이다.

Process 종료 뒤 다른 runtime이 relocation을 이어받는 자동 failover는 이 문서의
계약에 포함하지 않는다.

[Core](../00-foundation/02-glossary.ko.md#location-store)는 raw socket과 transport만 제공한다. Object가
현재 어느 [Spot](../00-foundation/02-glossary.ko.md#spot) — 주소와 상태를 가진 논리 instance인 Entry
Spot 또는 User Spot — 에 속하는지 나타내는 관계인
[Actor membership](../00-foundation/02-glossary.ko.md#actor-membership), relocation 상태와 lifecycle은
각 언어의 Framework runtime이 관리한다.

## 1. Identity와 authority

Entry·User·Instance 세 종류가 있는 Spot의 ID는 ActorId와 함께 Location Store
namespace 전체에서 전역인 logical key다. [`MeshName`](../00-foundation/02-glossary.ko.md#meshname)은
object를 처음 배치할 곳을 정할 때 사용하는 속성이며 authority key에는 포함되지 않는다.

[Location Store](../00-foundation/02-glossary.ko.md#location-store)는 각 logical key마다 현재 object를 어느 node가 처리하는지와 Actor가
어느 [Spot](../00-foundation/02-glossary.ko.md#spot)에 속하는지를 기록한다. 이 현재 처리 권한과 위치 기록을 authority라
한다. Object가 다른 node로 이동하면 logical key는 그대로 유지하면서 현재 owner
정보만 새 값으로 바꾼다.

`ActorRef`와 `SpotRef`의 [`ObjectGeneration`](../00-foundation/02-glossary.ko.md#objectgeneration)은
같은 logical identity로 다시 만들어진 incarnation을 구분하는, 0이 아닌 unsigned 63-bit
conceptual value다. 같은 incarnation에서 membership이나 [owner](../00-foundation/02-glossary.ko.md#owner) MeshNode가 바뀌어도
`ObjectGeneration`은 유지한다. 대신 Framework가 더 큰, 같은 incarnation에서 authority owner가
바뀐 순서를 나타내는
[`AuthorityOwnerGeneration`](../00-foundation/02-glossary.ko.md#authorityownergeneration)을
발급하여 새 owner를 구분한다.

Location Store에 기록하는 authority에는 다음 정보가 들어간다.

| 항목 | 의미 |
|---|---|
| Current owner | 현재 Actor·Spot을 처리하는 owner를 가리킨다. |
| Spot membership | Actor가 현재 속한 Entry Spot 또는 User Spot을 가리킨다. |
| `ObjectGeneration` | 같은 logical identity로 다시 만들어진 incarnation을 구분한다. |
| `AuthorityOwnerGeneration` | 같은 incarnation에서 owner가 바뀔 때 이전 owner의 작업을 구분한다. |
| `StoreVersion` | 읽은 authority와 같은 상태일 때만 CAS를 적용하도록 검증한다. |
| 현재 owner lease | Authority에 기록된 owner lifecycle이 아직 유효한지 검증한다. |

Runtime route cache는 [authority](../00-foundation/02-glossary.ko.md#authority) row의 snapshot일
뿐이며 cache만으로 current authority를
결정하지 않는다. Join, leave, relocation, destroy와 close는 expected
`StoreVersion`, generation과 [owner lease](../00-foundation/02-glossary.ko.md#owner-lease)를 검증하는 transaction만 사용한다.
User Spot에 membership을 추가하는 transaction은 same-node와 cross-node 모두 대상 Spot authority의
SpotId·`ObjectGeneration`·`StoreVersion`과 그 authority에 기록된 owner lease의 유효성을 commit 조건으로
검사한다. Application의 Join 승인이나 local 활성 Spot 확인으로 이 조건을 대신하지 않는다.
Relocation aggregate commit이 그 Spot authority를 같은 commit으로 함께 옮기면, "그 authority에 기록된 owner
lease"는 이 commit이 기록하는 target owner lease다. 함께 옮겨지지 않는 Spot이면 현재 기록된 lease다. 이 lease
조건은 membership 추가의 조건이며, commit 자체의 target liveness 검증이 아니다([Location runtime §9.1](../05-location-relocation/01-location-runtime.ko.md#91-복원-데이터가-공식-데이터가-되는-시점)).

Object Client 또는 Server role은 Location Store가 필수다. Store가 없으면 startup에서 거부하며 hidden local
Store, runtime-local object manager와 같은 이름의 축소된 의미를 만들지 않는다. Object role이 `None`인 manual
topology는 Node direct와 Channel operation만 사용할 수 있다.

## 2. Object를 하나만 생성하도록 확정하는 과정

여러 node가 같은 Actor나 Spot을 동시에 만들려고 해도 factory는 생성 권한을 얻은
한 곳에서만 시작해야 한다. Framework는 Location Store에 생성할 object와 target
node의 capacity를 함께 예약하여 이 권한을 하나로 확정한다. 이 기록을 placement
reservation이라 한다.

**세 종류 모두 선택된 target이 자신을 owner로 reservation을 요청한다.** Source는 target을 고르고 필요한 것을 보낼 뿐
자리를 예약하지 않는다. 까닭과 정확한 조건은
[Location runtime §7](../05-location-relocation/01-location-runtime.ko.md#7-actor와-user-spot을-만든다)이 정한다.
Source가 target에 보내는 것은 생성 방식마다 다르다.

| 생성 방식 | Source가 target에 보내는 것 |
|---|---|
| Actor·User Spot manager create | 생성 요청이다. User Spot은 command 47, Actor는 command 49에 싣는다. |
| [Spot direct](../00-foundation/02-glossary.ko.md#spot-direct)(Spot을 식별하는 전역 논리 주소인 global [Spot ID](../00-foundation/02-glossary.ko.md#spot-id) 하나를 지정해 그 Spot에 send/request를 보내는 방식)로 만드는 Instance Spot [cold activation](../00-foundation/02-glossary.ko.md#cold-activation) | 최초 message와 생성 정보다. Target은 현재 사용할 수 있는 Spot이 없을 때만 reservation을 요청한다. |

두 방식의 공통 결과는 같다. Location Store가 한 target에만 생성 권한을 주고, 다른
target은 별도 [factory](../00-foundation/02-glossary.ko.md#factory)를 시작하지 않는다.

Object factory를 등록하고 같은 type인지 비교할 때 사용하는 변경되지 않는 이름을
stable type이라 한다.

Remote Actor·User Spot manager create는 target에 별도 terminal service operation을 보낸다. 이 operation은 source와 target의
node lifecycle, global key·[stable type](../00-foundation/02-glossary.ko.md#stable-type), 생성 요청과 deadline을 고정한다. Target은
reservation, factory·initialize와 Commit을 차례로 실행한다. Location row polling이나 application control packet은 terminal
result가 아니다.

Remote User Spot close도 종료 대상 `SpotRef`, owner generation·`StoreVersion`과 target lifecycle을 가진 별도
terminal service operation이다. Target은 active Actor membership과 relocation 상태를 admission 전에
확인한다.

1. 같은 ID의 record가 남아 있으면 [Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의 판정을 먼저 따른다. 아래는
   `Missing`에서 시작하는 절차다. Runtime이 global key, stable type, optional Mesh·placement와 creation input을 고정하고 role, type
   capability와 typed population capacity를 만족하는 positive node-wide weight 후보를 선택한다.
2. Source가 후보 target에 Actor·User Spot의 생성 요청이나 Instance Spot의 first-message activation envelope를 제출하고,
   target이 `Reserve`를 호출한다. Target이 만들지 못하면 그 답에 따라 source가 다음 후보를 고르거나 현재 record를 다시 읽는다.
3. Store `Reserve`는 object 상태를 `Missing`에서 `Creating`으로 바꾸고 target에서
   해당 object를 만드는 데 필요한 allocation과 typed capacity bundle을 같은
   transaction에서 `Reserved`로 고정한다. Authority의 상태 변경을
   `Missing → Creating` transition이라 한다.
4. 이 예약에 성공한 target만 factory와 initialize를 실행한다. 동시에 요청했지만
   예약에 실패한 target은 같은 object를 별도로 만들지 않는다.
5. 생성 callback이 승인하면 Store terminal `Commit`이 같은 fence를, Spot 생성·초기화와
   Location Store 기록이 끝나 application message를 받을 수 있는 상태인
   [`Ready`](../00-foundation/02-glossary.ko.md#ready)로
   바꾸고 allocation과 typed capacity bundle을 `Reserved → Active`로 전환하면서
   `Created` result를 publish한다.
   Instance Spot은 별도 application 생성 승인이 없으며 envelope에 포함된 first
   message를 activation barrier 뒤 local queue에 한 번 제출한다.
6. 생성 callback이 거절하면 같은 terminal `Commit`이 Ready와 active capacity를
   만들지 않고 Creating authority와 reserved allocation·typed capacity bundle을 정리하면서 `Rejected`
   result를 publish한다.
7. Callback exception에서는 그 target이 Creating authority와 `Reserved` allocation·typed capacity bundle을 정리하면서
   `Failed` failure를 publish한다. Deadline이나 종료로 callback이 취소되면 `Abort`로 같은 것을 정리하고 terminal record는
   만들지 않는다. Node 종료로 남은
   reservation은 recovery cleanup의 `Abort`가 정리하며 terminal record는 만들지 않는다(아래
   terminal record 문단).

Reservation에는 어떤 object를 어느 target에 만들 것인지, 필요한 capacity와 현재
owner를 검증할 정보가 들어간다. 정확히는 object kind, global key, stable type,
target descriptor, typed capacity bundle, 현재 owner lease와 `StoreVersion`을
고정한다. 고정 만료 시간인 TTL로 생성 권한을 판단하지 않는다. Store에 기록한
`Creating` 상태와 target owner lease를 함께 확인하여 생성 복구, 다른 target의
인계와 취소 여부를 결정한다. Actor와 Spot은 이 공통 reservation operation을 함께
사용한다.

Encoded creation request는 최대 1 MiB다. Source가 target에 보내며 Location Store에 저장하지 않는다. 생성 권한을 얻은
target만 이 request를 factory에 전달한다. Factory와 initialize는 `(logical key, ObjectGeneration,
attempt)` 기준으로 한 번 이상 실행될 수 있으므로 같은 입력의 재실행을 안전하게
처리해야 한다.

Actor factory가 만든 staging instance는 Entry Spot의 `OnCreateActor`에 전달한다. Callback은 승인 여부와
optional reply를 반환한다. 승인하면 initial Entry membership·Ready authority·active capacity와
`Created` terminal record를 함께 공개한다. 거절하면 Ready와 message admission을 열지 않고 Creating
authority·pending capacity를 정리하면서 `Rejected` terminal record를 공개한다. Callback exception은
application rejection이 아니라 기존 typed creation failure다.

동시에 요청했지만 생성 권한을 얻지 못한 caller는 다른 factory를 시작하지 않는다.
서로 다른 operation은 authority 변경을 기다린다. Authority가 Ready가 되면 `GetOrCreate`는 `Existing`을,
`Create`는 `AlreadyExists`를 받는다. Callback rejection·failure cleanup으로 Missing이 되면 새 reservation을 경쟁하여
자신의 creation request를 처리한다. 앞선 operation의 `Rejected` state나 application
reply는 공유하지 않는다.
Terminal call의 deadline 하나가 resolve, 대기, reservation, factory와
[Ready](../00-foundation/02-glossary.ko.md#ready) 준비 전체에 적용된다. [Deadline](../00-foundation/02-glossary.ko.md#deadline)이 끝나면,
operation에 허용된 deadline까지 완료 조건을 만족하지 못했을 때 발생하는 Framework
exception인 [`DeadlineExceeded`](../00-foundation/02-glossary.ko.md#deadlineexceeded)다. Creating 상태를 재확인하던 caller가 이 deadline에 도달하면 해당
caller는 `DeadlineExceeded`로 끝나지만, 생성 attempt 자체가 실패했다고 간주하지는 않는다.
다음 call은 Store의 현재 authority와 retained terminal record를 다시 확인하여 중단된
attempt를 정리하거나 이어간다. `Missing`, `Creating`과 Store failure는 negative
cache에 저장하지 않는다.

동일한 ActorId에 여러 process가 동시에 `GetOrCreate`를 호출하면 Location Store의
`Reserve`에 성공한 target만 factory와 `OnCreateActor`를 실행한다. 같은 Actor가
Creating이면 다른 caller는 새 reservation을 만들지 않고 authority 변경을 기다린다.

```text
Missing
  → Reserved(R1)
      ├─ Created(R1, ActorRef, ReplyRef?)
      ├─ Rejected(R1, ReplyRef?)
      └─ Failed(R1, Failure)
```

`Created`와 `Rejected`는 reservation winner operation의 정상
[terminal result](../00-foundation/02-glossary.ko.md#creation-terminal-result)다. Callback exception은
`Failed`, recovery cleanup은 terminal record를 만들지 않는 `Abort`다. `Existing`은
Ready Actor를 찾은 다른 operation의 조회 결과이며 새 reservation이나 callback을 만들지 않는다.

Created terminal publish는 Ready authority와 active capacity 전환을 함께 수행한다.
Rejected terminal publish는 Ready authority와 active capacity를 만들지 않고 Creating
authority와 reserved capacity를 정리한다. Terminal record는 source Node
RID·lifecycle generation·`OperationId`가 모두 일치해야 식별하며 같은 operation이 다시 도착했을 때에만
사용한다. Request correlation과 reply route가 없는 `creation-operation-terminal-v2` semantic
envelope와 SHA-256을 original deadline 뒤 5분까지 보존한다. 같은 operation이 다시 도착하면 Framework는
그 request의 correlation과 reply route로 새 command reply를 encode한다. Sender는 이 operation을 다시 보내지
않는다([Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)).

Entry Spot은 startup initialization을 마치기 전 descriptor와 resolver에 publish하지 않는다. Actor creation은
initial Entry Spot membership과 Ready barrier를 같은 lifecycle에서 완료하며 `OnActorJoin`과
`OnJoinedActor`를 호출하지 않는다.

## 3. Entry Spot과 User Spot의 Actor membership

세 Spot 종류의 생성 방식과 기능 차이, Entry Spot의 전체 역할은
[Spot 모델](01-spot-model.ko.md)이 정의한다. 이 절은 Entry·User Spot이 Actor
membership을 처리하는 순서만 정의한다.

Actor를 만들면 selected owner [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)의 Entry Spot이 initial membership을 처리한다. Actor 업무 message는
Actor queue로 직접 전달하며 Entry Spot이나 User Spot callback을 경유하지 않는다.

Actor payload를 Actor queue에 넣는 위치와 handler 실행 권한을 결정하는 gate는
서로 다른 계약이다. Entry Spot Actor·User Spot Actor의 execution gate 배정,
`Yield` 허용 범위와 Actor Join `Defer()`의 등록 규칙·timeout 제한은
[Actor 모델 §3](04-actor-model.ko.md#3-actor-queue)이 소유하며 membership 상태와
관계없이 그대로 적용된다.

User Spot은 Join 요청 처리, joined, leave와 disconnected lifecycle control을 해당 Spot
control queue에서 직렬화한다. 같은 Spot의 packet·timer turn과 callback 순서는 Spot turn이
정한다. Instance Spot은 Actor membership target이 아니다.

Actor disconnected callback은 physical Session disconnect의 current binding snapshot 또는 public
`NotifyDisconnected`의 명시적 logical notification에서 실행된다. Framework는 binding identity마다
최대 한 번 실행하며 Actor destroy, leave 또는 membership 변경으로 해석하지 않는다. 한 Actor callback
failure는 다른 binding 통지와 Session cleanup을 막지 않는다.

일반 User Spot Close는 current Actor membership이 하나라도 있으면 public `false`로 끝나고 admission과
authority를 유지한다. Caller가 명시적 leave 또는 destroy를 끝낸 뒤에만 닫을 수 있다. Framework는 Actor를
숨겨서 이동하거나 파괴하지 않는다.

## 4. Actor join과 commit 순서

`JoinSpot`은 이동할 User Spot의 global Spot ID를 받는다. `JoinEntrySpot`은 target node
RID를 받지 않는다. Framework가 사용할 target Spot과 owner node를 찾는다. `JoinEntrySpot`의 target node는
[MeshNode §5.2](03-mesh-node.ko.md)의 조건 1~5를 그 Actor의 Mesh와 stable type에 적용해 고른다. 후보는 그 Actor
stable type을 받는 Entry Spot type을 등록한 node(descriptor의 `entryAccepted`가 `true`)이며, Actor가 지금 속한
node도 같은 조건으로 후보에 넣는다. 현재 node를 우선하지 않고 남은 후보에 node-wide placement weight를
적용한다. 선택된 node가 Actor의 현재 node이면 same-node Join으로 처리하고, 후보가 없으면 `Unavailable`로
끝낸다. Actor와 target
Spot의 owner node가 다르면 같은 Join operation 안에서 Actor relocation도 수행한다.
Framework는 같은 node의 Actor Join을 단일 local Join 경로에서 직접 처리하며, Mesh `actorJoin`
요청과 그 요청을 대신하는 local control record를 제출하지 않는다.

Application은 relocation 단계, target node, state adapter 또는 owner token을 직접 지정하지
않는다. 이 값은 Framework가 현재 설정과 authority를 기준으로 결정한다.

다음 C# 발췌는 공통 join 동작을 이해하기 위한 .NET 표현이다. 다른 언어에 같은
signature를 요구하지 않으며, 정확한 전체 계약은
[.NET Actor interface](../languages/dotnet/interfaces/06-actors.ko.md)가
정의한다.

```csharp
public interface IZLinkActorContext
{
    IZLinkActorJoinSpotCall JoinSpot(
        string spotId,
        ZLinkMessage request);

    IZLinkActorJoinEntrySpotCall JoinEntrySpot(
        ZLinkMessage request);
}

public interface IZLinkActorJoinSpotCall : IZLinkActorJoinCall
{
    IZLinkActorJoinSpotCall Timeout(TimeSpan timeout);
}

public interface IZLinkActorJoinCall
{
    void Defer();
}
```

Actor handler에서 특정 User Spot에 join하는 최소 예시는 다음과 같다. Application은
[Spot ID](../00-foundation/02-glossary.ko.md#spot-id)와 admission 판단에 필요한 request만 지정한다. Framework가
현재 owner를 찾고, 다른 node에 있으면 같은 operation 안에서 relocation을 수행한다.

```csharp
Context
    .JoinSpot(targetSpotId, ZLinkMessage.From(joinRequest))
    .Timeout(TimeSpan.FromSeconds(5)) // Join과 필요한 relocation 전체에 적용한다.
    .Defer(); // 현재 handler가 정상 종료한 뒤 실행할 Join을 등록한다.
```

Join request는 선택 사항이다. 생략하면 target User Spot의 `OnActorJoin` callback에 빈
request를 전달한다. `Defer()`를 호출하면 Framework가 request의 변경할 수 없는 복사본과
absolute deadline을 저장한다. 이 request는 Join admission을 판단할 때만 사용하며
relocation state payload로 재사용하지 않는다.

`Defer()`는 현재 handler의 registration scope가 열려 있을 때만 호출할 수 있다.
Framework가 추적하는 awaited continuation도 같은 scope를 사용한다. Handler가 끝난 뒤
scope가 닫힌 상태에서 호출하면 `InvalidOperation`이다. Handler가 시작한 작업을 기다리지
않고 background의 detached task에서 호출하는 것은 application contract 위반이다.
Framework는 모든 언어에서 이런 호출을 scope가 닫히기 전에 항상 발견한다고 보장하지 않는다.

Handler가 정상적으로 끝나면 Framework는 등록한 barrier를 모두 활성화한다. Handler가
exception, cancellation 또는 request reply encoding failure로 끝나면 barrier를 모두
폐기한다. Reply encoding이 끝난 뒤 caller가 연결을 종료했거나 transport가 reply를
수락하지 못해도 Join은 취소하지 않는다.

<a id="actor-join-completion"></a>

Framework는 Join 결과를 0이 아닌 128-bit `OperationId`와 함께 Actor Join completion
callback으로 application에 알린다. 이 callback은 handler가 끝난 뒤 비동기로 진행된 Join의
최종 결과를 전달하는 용도다. `Accepted`는 위치 변경을 commit한 target Actor가 받는다.
`Rejected`와 relay-ready reply가 accepted 상태가 되기 전 `Failed`는 기존 source Actor가 받는다.
Relay-ready reply가 accepted 상태가 된 뒤에는 Framework가 owner 확정 결과에 따라 completion callback을 받을 Actor를 정한다.

- [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의
  source `Preserve` 성공이 확인되면 source Actor가 `Failed(DeadlineExceeded)`를 받는다. Source는 이 completion
  callback을 실행한 뒤 barrier 뒤의 보관 작업을 원래 수락 순서로 재개한다.
- Target commit이 확인되면 source Actor는 결과를 받지 않는다. 결과는 target Actor가 받는다.
- 어느 쪽도 확인되지 않은 동안에는 source와 target 모두 결과를 전달하지 않는다. Source가 owner로 남은 것을
  확인하지 못하고 source lease가 끝나면 source Actor는 `Failed`를 받지 않는다.

한 `OperationId`의 결과는 하나다. Source Actor가 `Failed`를 받은 Join에서 target Actor가 결과를 받지 않으며, 그 반대도 같다.

Target의 `OnJoinedActor` callback이 끝나기 전에는 completion callback이나 뒤에 대기한
application payload를 실행하지 않는다. Source의 `OnLeaveActor` notification은 one-way으로
보낸다. 이 notification의 완료나 실패는 completion을 막지 않는다. Source에 남은 resource의
별도 cleanup 단계를 Join 절차에 추가하지 않는다.

Bound Session 유무와 관계없이 target의 `OnJoinedActor` callback이 끝나면 target Actor가
Join completion callback으로 `Accepted` 결과를 받는다. 이 callback이 끝난 뒤 target Actor가
대기 중인 message를 처리한다. Bound Session이 있으면 relocation을 시작하기 전에 Session
owner가 해당 binding을 seal한다. Target 준비와 target-only Location Store CAS가 끝난 뒤
Session owner는 binding route와 current `ActorRef` 위치 snapshot을 target으로 바꾸고 seal을
해제한다. Session은 target을 선택하거나 Location Store를 변경하지 않는다. 갱신 전의 route로
도착한 message는, Actor가 relocation된 뒤에도 이전 owner에 도착한 message를 새 owner에게
대신 전달하는 동작인 source의 [Message Follow](../00-foundation/02-glossary.ko.md#message-follow)
route가 target Actor에 전달한다. Session owner가
이 seal·검증·route 전환을 어떻게 수행하는지는
[Session–Actor binding §8](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
소유한다.

Same-node와 cross-node Join의 completion, `OperationId`, optional reply와 retry cursor는
현재 source와 target process가 실행되는 동안만 보존한다. Relocation payload는 source가
memory에 유지해 정상 handoff에서 state와 queue를 target으로 직접 전달하는 데 사용하며,
process 종료 뒤 completion을 자동 replay하는 근거로 사용하지 않는다.

`OperationId`는 application이 completion callback 재시도를 같은 작업으로 구분할 때
사용하는 idempotency ID다. Relocation 전체를 식별하는 `RelocationId`, placement
reservation ID 또는 여러 Store 항목을 함께 확정하는 [aggregate commit ID](../00-foundation/02-glossary.ko.md#bounded-aggregate-commit)와는 다른 값이다.

| Completion outcome | Callback을 실행하는 Actor | Application이 받는 정보 |
|---|---|---|
| `Accepted` | 위치 변경을 commit한 target Actor가 받는다. Same-target no-op에서는 현재 Actor가 받는다. | Current `ActorRef`와 target User Spot의 `OnActorJoin` callback이 반환한 optional reply를 받는다. |
| `Rejected` | 기존 source Actor가 받는다. | Target User Spot의 `OnActorJoin` callback이 반환한 optional reply를 받는다. |
| `Failed` | Relay-ready reply가 accepted 상태가 되기 전에는 source Actor가 받는다. 그 뒤에도 source `Preserve` 성공이 확인되면 source Actor가 받는다. Target commit 뒤 같은 target runtime에서 실패하면 target Actor가 받을 수 있다. Process가 종료되면 다른 runtime에서 callback을 다시 실행하지 않는다. | Typed Framework error kind를 받는다. |

Target은 queue 개방과 lifecycle 완료 뒤 source에 별도의 완료 reply를 보내지 않는다. Source는
cutover를 one-way로 보낸 뒤 Message Follow 정리를 진행한다. Bound Actor라면 target runtime이
Session owner에 target route 적용과 seal 해제를 one-way로 알린다.

<a id="join-failed-kind"></a>
`Failed`가 전달하는 error kind는 실패 지점을 다음과 같이 구분한다. Target의
`OnActorJoin` callback이 정상적으로 거절한 결과는 오류가 아니므로 `Failed`가 아니라
`Rejected`다.

| 실패한 지점 | `Failed.Kind` |
|---|---|
| 요청한 User Spot을 찾을 수 없다. | `NotFound` |
| 이동할 수 있는 Entry Spot이나 호환 target node가 없다. | `Unavailable` |
| Target node가 더 받을 수 없다. | `Unavailable` |
| Actor의 relocation policy가 cross-node 이동을 금지한다. | `Rejected` |
| Deadline까지 위치 변경을 commit하지 못한다. Relay-ready reply가 accepted 상태가 된 뒤 source `Preserve` 성공이 확인된 경우도 포함한다. Relay-ready accepted 전 연결 손실이나 handover로 결과가 deadline 전에 불명확해졌으면 아래 행을 따른다. | `DeadlineExceeded` |
| Relay-ready reply가 accepted 상태가 되기 전에, 그리고 deadline이 만료되기 전에 target과의 연결이 끊기거나 handover되어 결과가 불명확해지고, source `Preserve` 성공이 확인된다. `Preserve`를 확인하는 동안 deadline이 지나도 같다([Relocation flow §9](../05-location-relocation/04-relocation-flow.ko.md#9-timeout-failure와-cancellation)). | `Unavailable` |
| Capture·factory·restore·staging이 내부 오류로 실패한다. | `InternalFailure` |
| Authority generation 발급이 [Location runtime §3.2](../05-location-relocation/01-location-runtime.ko.md#32-object-재생성과-owner-변경은-다른-세대-번호를-사용한다)의 `GenerationExhausted`로 실패한다. | `InternalFailure` |
| 전송한 relocation payload의 chunk 조립 또는 checksum 검증이 실패한다. | `DataLost` |
| Actor generation이 현재 값과 다르다. | `InvalidOperation` |
| Owner 또는 membership fence가 다르거나 Actor가 이동 중이다. [Location runtime §8.1](../05-location-relocation/01-location-runtime.ko.md#81-같은-이동과-target-요청을-구분하는-값)의 `SpotWide` aggregate 제약으로 대상 User Spot의 membership 변경이 거부된 경우도 포함한다. | `Unavailable` |
| Runtime shutdown이 먼저 시작되어 relay-ready accepted 전에 중단한다. | `ShuttingDown` |
| Target User Spot이 [Location runtime §5.1](../05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)로 폐기되어 relay-ready accepted 전에 중단한다([Relocation flow §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)). | `Unavailable` |

`Accepted`는 위치와 membership 변경이 commit되었다는 뜻이다. Completion callback 실행까지
끝났다는 뜻은 아니다. Framework는 lifecycle callback과 source membership cleanup을 처리한
뒤 completion callback을 실행한다. Completion이 계속 실패하면 Actor를 sealed 상태로
유지하고 barrier 뒤의 일반 message를 실행하지 않는다. 그 뒤 도착한 일반 request는 기다리게 두지 않고
실행 없이 즉시 `Unavailable`로 끝낸다. 다른 node의 송신 측도 같은 `Unavailable`을 받는다(handoff·Message Follow·
relocation terminal relay가 오류 종류를 그대로 전달한다).
`OnJoinedActor`와 completion callback은 위치 변경을 commit한 뒤 실행되므로, 이 callback의 예외나 그 안의 application
송신 실패는 이미 commit한 `Accepted`와 target publication을 되돌리거나 실패로 바꾸지 않는다.

한 handler가 여러 Actor의 Join을 등록해도 각 Join은 해당 Actor의 operation이다. 위 표의 "Actor가 이동
중이다"는 그 Actor 자신의 Join terminal과
[Deferred Join barrier](../00-foundation/02-glossary.ko.md#deferred-join-barrier)의 completion ordering이
끝나면 해제한다. 같은 handler가 등록한 다른 Actor의 Join 완료는 해제 조건이 아니다.

Same-node join은 relocation이 아니므로 relocation policy가 `DisableRelocation`이어도 허용한다.

Actor가 이미 요청한 User Spot에 속해 있거나 Entry Spot Actor가 다시
`JoinEntrySpot`을 호출하면 Framework는 실제 이동 없이 `Accepted` completion을
제출한다. 이 경우 Location Store, membership과 capacity를 변경하지 않는다. 또한
`OnActorJoin`, `OnJoinedActor`와 `OnLeaveActor`를 호출하지 않는다.

Join과 host maintenance가 동시에 시작되면 먼저 seal하거나 claim한 작업이 우선한다.
Join claim이 `Relocate`보다 먼저면 maintenance는 Join이 terminal 상태가 될 때까지
기다린다. `Relocate` seal이 먼저면 Join은 `Unavailable`로 끝난다. Runtime이 종료를 진행
중이어서 새 operation admission을 받을 수 없는 상태인
[Shutdown](../00-foundation/02-glossary.ko.md#shutdown) admission
seal이 먼저면 Join은 `ShuttingDown`으로 끝난다.

같은 handler가 barrier를 등록한 Actor에 request를 보내고 reply를 기다리면 request와
handler가 서로 끝나기를 기다리는 순환이 생길 수 있다. Framework는 request를 queue에
제출하기 전에 `InvalidOperation`으로 거부한다.

### 4.1 Entry Spot과 User Spot의 callback 비교

Entry Spot과 User Spot은 서로 다른 Spot instance다. User Spot은 `OnActorJoin`에서 Actor를
받을지 결정한다. Entry Spot에는 이 callback이 없다. 일반적인 same-node membership 변경에서는
commit 뒤 target Spot의 `OnJoinedActor`와 source Spot의 `OnLeaveActor`를 실행한다.
Cross-node Join에서는 restore 요청과 source relay를 먼저 처리한다. Target restore와 membership
commit이 끝난 뒤 target Spot의 `OnJoinedActor`를 호출하고, source Spot에는
`OnLeaveActor`를 one-way으로 보낸다.

새 Actor를 처음 Entry Spot에 배치할 때는 Entry Spot의 `OnCreateActor`를 사용한다.
Entry Spot에서 User Spot으로 이동할 때는 target User Spot의 `OnActorJoin`으로 admission을 결정한다.
User Spot에서 Entry Spot으로 복귀할 때는 admission 없이 membership을 commit한다. 두 일반 이동은 commit 뒤
target의 `OnJoinedActor`와 source의 `OnLeaveActor`를 사용한다.

```mermaid
%%{init: {"theme": "base", "themeVariables": {"primaryTextColor": "#111827", "secondaryTextColor": "#111827", "tertiaryTextColor": "#111827", "textColor": "#111827", "lineColor": "#374151", "actorBkg": "#ffffff", "actorBorder": "#111827", "actorTextColor": "#111827", "signalColor": "#111827", "signalTextColor": "#111827", "labelBoxBkgColor": "#ffffff", "labelBoxBorderColor": "#111827", "labelTextColor": "#111827", "noteBkgColor": "#ffffff", "noteBorderColor": "#374151", "noteTextColor": "#111827"}}}%%
sequenceDiagram
    participant E as Entry Spot
    participant F as Framework
    participant U as User Spot

    rect rgb(235, 245, 255)
        Note over E,F: 새 Actor의 initial membership
        F->>E: OnCreateActor 호출
        alt 승인
            E-->>F: Accepted와 optional reply 반환
            F->>F: Actor와 Entry membership을 Ready로 확정
        else 거절
            E-->>F: Rejected와 optional reply 반환
            F->>F: Staging Actor와 reservation 정리
        end
    end

    rect rgb(240, 255, 240)
        Note over E,U: Entry Spot에서 User Spot으로 이동
        F->>U: OnActorJoin 호출 (Actor ID와 join request 전달)
        alt 승인
            U-->>F: Accepted와 optional reply 반환
            F->>F: User Spot membership 확정
            F->>U: OnJoinedActor 호출
            F->>E: OnLeaveActor 호출
        else 거부
            U-->>F: Rejected와 optional reply 반환
            F->>F: Entry Spot membership 유지
        end
    end

    rect rgb(255, 245, 235)
        Note over E,U: User Spot에서 Entry Spot으로 복귀
        F->>F: Entry Spot membership 확정
        F->>E: OnJoinedActor 호출
        F->>U: OnLeaveActor 호출
    end
```

따라서 User Spot에서 Entry Spot으로 복귀하는 Actor는 새 Actor가 아니다. Target
Entry Spot에서 `OnCreateActor`와 `OnActorJoin`을 호출하지 않고 `OnJoinedActor`만 실행하며,
source User Spot에서 `OnLeaveActor`를 실행한다.

<a id="leave-actor-completion"></a>
**`LeaveActor`는 Entry Spot으로의 membership commit이 확정되면 성공으로 끝난다.** 뒤에 실행할 Entry Spot의
`OnJoinedActor`와 source User Spot의 `OnLeaveActor`는 기다리지 않으며, 이 callback의 실패는 결과를 바꾸지 않는다. Commit하지
못한 것이 확인되면 Actor는 source User Spot에 남고, 호출은 [Join의 `Failed.Kind`](#join-failed-kind)와 같은 종류의 오류로
끝난다. Store의 답이 불확정이면 [Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)에
따라 확정될 때까지 기다리고, 그 전에 owner lease가 끝나면 `Unavailable`로 끝난다.

- Handler, timer와 lifecycle callback 어디서 부르든 commit을 기다리며, 그동안 runtime은 commit에 필요한 실행 권한을
  반납한다. Lifecycle callback이 부른 leave의 commit은 그 callback이 속한
  [lifecycle lane](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-lanes) 항목 안에서 실행하며, 이 때문에 lane의
  다음 항목을 시작하지는 않는다. 그래서 callback이 자신이나 다른 member를 내보내고 기다려도 서로 기다려 멈추지 않는다.
- User Spot의 `OnJoinedActor`에서 방금 들어온 Actor를 내보낼 수 있다. 이 호출에는 그 Join의 "이동 중" 판정을 적용하지
  않는다. Join의 결과는 `Accepted` 그대로이고, `OnJoinedActor`가 끝난 뒤 Entry Spot으로 옮긴 같은 Actor가 completion
  callback으로 받는다. 이 completion callback과 Entry Spot의 `OnJoinedActor`가 모두 끝난 뒤에 Actor의 다음 message를 실행한다.
- Commit 뒤 Entry Spot의 `OnJoinedActor`가 끝날 때까지 그 Actor의 다음 message를 실행하지 않으며, destroy의 정리는 이 callback보다
  먼저 시작하지 않는다. Source User Spot의
  `OnLeaveActor`는 그 Spot의 뒤이은 Close보다 먼저 실행한다.
- Actor가 이미 그 node의 Entry Spot에 있으면 아무것도 바꾸지 않고 성공으로 끝난다. 다른 User Spot의 member이면 옮기지
  않고 `NotFound`로 끝난다.
- 호출자가 취소하면 기다림만 끝난다. 이미 시작한 commit은 계속한다.

### 4.2 다른 node의 Spot으로 Actor를 Join하는 순서

Owner 전환, ordered relay, target queue 병합과 Location Store CAS의 전체 순서는
[Actor와 Spot relocation 전체 흐름](../05-location-relocation/04-relocation-flow.ko.md)이 단일 기준이다. 이 절은 그
공통 흐름에서 Actor Join에만 필요한 target admission, membership과 lifecycle callback을
정의한다. 이동하는 Actor가 Session에 bind되어 있으면 target runtime이 command 44
`sessionRelocationRoute`를 제출하는 시점은 아래 8-step 흐름의 8번이 정한다. Command 44의 구성과
Session owner의 처리는
[Session–Actor binding §8](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
소유한다.

다른 node로의 Actor Join에서 target이 보내는 승인 wire 응답은 target의 수락과 temporary queue·factory
준비를 알리며, owner·membership commit을 확정하지 않는다. Target-only CAS의 실행 조건과 확정된 authority에
따른 후속 처리는 [Actor와 Spot relocation 전체 흐름 §4.4–§4.6](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)을
따르고, CAS 응답 불확정의 판정과 재제출은 그 흐름이 참조하는
[Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)을 따른다. 승인 응답이
수락된 뒤 난 실패는 같은 wire 요청에 다시 응답하지 않고, 확정된 authority에 따라 Actor Join
completion으로 전달한다.

Actor handler가 `JoinSpot(...)` 또는 `JoinEntrySpot(...)`을 호출한 뒤 반환된 call 객체에서
`Defer()`를 호출하면 Framework는 handler가 정상적으로 끝난 뒤 다음 순서로 Join을 실행한다.

1. Handler가 `JoinSpot(...)` 또는 `JoinEntrySpot(...)`을 호출하고 `Defer()`를 실행한다.
   `Defer()`는 Join을 등록할 뿐이다. Handler가 정상적으로 끝나기 전에는 Actor를 만들거나
   message를 보내지 않는다.
2. Handler가 정상적으로 끝나면 Framework가 target을 확인한다. Target이 User Spot이면
   target의 `OnActorJoin`에 `ActorId`와 join request를 전달한다. Target은 이 승인 request를
   처리하면서 `Accepted`를 반환하기 전에 해당 ActorId와 `ObjectGeneration`의
   [relocation temporary queue](../00-foundation/02-glossary.ko.md#relocation-temporary-queue) 등록과 factory
   실행 준비를 함께 끝낸다. factory의 stable type은 wire로 받은 type이 아니라 Actor의 Location
   Store Authority row(`allocation.stableType`, `ActorId`로 키잉)에서 해석하고 join request의 actor
   route fence와 대조한다 — 교차 언어 wire 형식은 Actor stable type을 싣지 않는다
   ([51 §9](../02-channel-transport/06-wire-protocol.ko.md) 참조). 이후 Restore 요청에서 이 준비를 반복하지
   않으므로 왕복 수는 그대로이고 seal 뒤 처리 시간만 줄어든다. 승인 reply에는 relocation payload를 나눠 보내는
   단위인 [relocation state chunk](../00-foundation/02-glossary.ko.md#relocation-state-chunk)의 target 유효
   수신 상한을 함께 싣는다 — 이 값은 재계산에도 낮아지지 않는 안정 하한 기반의 보수값이다.
   `Accepted`이면 계속하고, `Rejected`이면 target이 같은 처리 안에서 등록한 temporary
   queue와 준비한 factory 자원을 제거하며 source membership을 유지한 채 끝낸다. Target이
   Entry Spot이면 같은 승인 request를 처리하되 `OnActorJoin`을 호출하지 않는다 — temporary
   queue 등록, factory 실행 준비와 승인 reply의 chunk 상한은 User Spot과 같다. Join 요청을 받은 node는 자기 node의 활성 target Spot
   항목으로만 Join을 수락한다. `Closing` 상태인 target은
   [Spot 주소 메시징 §9](06-spot-address-messaging.ko.md#9-실패와-관측)의 `Closing` 행을 따른다. 그 밖에
   항목이 없거나 활성화되지 않았으면 Spot을 생성하지 않고 `Unavailable`로 거절한다.
3. Framework가 relocation policy와 target capacity를 확인한다. 이동을 진행할 수 있으면
   source Actor의 새 message 처리를 잠시 막고, application state와 현재 Actor queue를
   capture해 source memory에 유지한다. Relocation payload는 저장소를 거치지 않고
   source에서 target으로 직접 전달한다. `DisableRelocation`이면 이 단계에서 거부한다.
4. Source runtime이 target runtime에 **Actor Restore 요청을 먼저 보낸다**. Restore 요청에는
   payload 전체 크기, chunk 수와 checksum을 담은 manifest가 포함되고, payload는 같은
   ordered 연결로 chunk 단위로 뒤따라 전송된다 — chunk 크기·checksum 규칙은
   [Actor와 Spot relocation 전체 흐름](../05-location-relocation/04-relocation-flow.ko.md)이 정의한다. Target
   dispatcher는 승인 처리에서 등록한 relocation temporary queue를 사용한다. 이후 같은 Actor로 들어오는 message는 application instance를 찾지 않고 temporary queue에
   넣는다. Target은 조립한 payload의 checksum을 확인한 뒤 Actor를 만들고 application
   state와 기존 queue를 복원하지만 아직 application 작업을 실행하지 않는다.
5. Source의 ingress hold와 boundary 전 relay는 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 순서를 따른다. Target은 Join 승인 때 등록한 temporary queue를 사용한다.
6. Cutover 검증 뒤 target의 owner·membership·capacity·generation CAS는 [공통 relocation §4.4–§4.5](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따른다. Join membership 변경은 이 CAS에 포함한다.
7. CAS 뒤 queue 병합과 regular route 전환은 [공통 relocation §4.6](../05-location-relocation/04-relocation-flow.ko.md#46-target은-기존-작업부터-점진적으로-queue를-연다)을 따른다. Actor가 Session에 bind되어 있으면 이어서 8번의 command 44를 제출한다. 그다음 Target Spot의 `OnJoinedActor`를 호출하고 source Spot에 `OnLeaveActor`를 one-way로 보낸 뒤 Actor의 Join completion callback을 끝내고 dispatch를 연다. Target은 authority의 relocation 기록을 [Location runtime §9.3](../05-location-relocation/01-location-runtime.ko.md#93-source가-바뀐-뒤-끝난-request를-처리한다)의 완료 조건이 충족된 뒤 steady로 정규화한다. 수락한 request가 없으면 Join completion callback 전에 정규화를 한 번 시도한다. 그 시도를 기다리는 한도와 남은 정리는 [Location runtime §8.3](../05-location-relocation/01-location-runtime.ko.md#83-aggregate-기록과-이동-대상-목록의-저장-형식)을 따르고, callback과 dispatch 개방은 다시 시도하는 것을 기다리지 않는다. 수락한 request가 있으면 dispatch를 열 때 정규화하고, 그 request의 남은 완료 결과는 reply row가 전달한다([Location runtime §9.3](../05-location-relocation/01-location-runtime.ko.md#93-source가-바뀐-뒤-끝난-request를-처리한다)). 정규화는 row 상태를 기다리지 않는다. 수락한 request가 있을 때 Join completion callback과 dispatch 개방은 그 정규화를 기다리지 않는다. Source는 target commit을 확인한 뒤 source Spot의 `OnLeaveActor`를 한 번 실행한다. Commit 뒤 target이 authority를 지워 source가 `Missing`을 읽으면 이 `actorLeft`(29)가 commit 증거다([Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)).

   Source PerActor User Spot 셸이 `OnClosing(RelocationOut)`을 성공적으로 마쳐 정상 종료한 뒤 그 셸에 대한 일치하는 유효 `actorLeft`(29) 통지가 도착하면, source runtime은 `Information` 진단(`source_leave_relocation_closed`)을 남기고 통지를 무시한다. 셸이 비정상 종료되었거나 shutdown으로 닫혔거나 일치하지 않는 통지는 오류로 보고한다.

8. Actor가 Session에 bind되어 있으면 target runtime은 CAS, queue 병합과 regular route 전환을 끝내고 그 Session의 message를
   받을 준비가 되면 바로 command 44 `sessionRelocationRoute` commit을 Session owner에 one-way로 제출한다. `OnJoinedActor`,
   Join completion callback, dispatch 개방과 7번의 정규화를 기다리지 않는다. 새 route로 온 message는 이미 병합한 작업
   뒤에 서고 dispatch를 열 때까지 실행하지 않는다. Command 구성과 Session
   owner의 검증·route 적용·held message·seal·timeout 처리는
   [Session–Actor binding §8](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
   정한다.

승인이 `Accepted`여도 그 뒤의 relocation policy 검사(`DisableRelocation`), capacity
충돌이나 state 호환성 실패로 이동이 시작되지 않을 수 있다. 준비 자원은 `RelocationId`와
target attempt로 구성한 identity로 식별하며, 이동이 시작되지 않으면 준비
유효시간이 지난 뒤 target이 제거한다. 준비 유효시간은 target이 그 Join을 `Accepted`로 승인한 때부터
target 자신의 기본 request timeout이다. `actorJoin`(28) 요청에는 deadline이 없으므로 source의 기한을 쓰지 않으며,
따로 정한 보존 시간이나 상수 사본을 두지 않는다. 준비 유효시간이 지난 뒤 도착한
Actor Restore 요청은 target이 이미 준비를 제거했으므로 `Unavailable`로 끝난다. 준비 유효시간 안에 도착한 첫 Actor Restore 요청(command 40)은 그 target attempt의 준비 자원을 인수하며, 인수한 뒤에는 준비 유효시간 만료로 준비를 제거하지 않는다. 그 뒤의 기한은 command 40의 source operation deadline이다(확정: PM 판정 2026-12-08). 준비만 된 target이 owner가 되는 경로는 없고,
temporary queue가 등록되어 있어도 Location Store CAS 전에는 application handler를
실행하지 않는다.

같은 object의 relocation temporary queue는 하나만 존재한다. 기존 준비가 정리되기 전에
다른 identity의 승인이나 Restore가 도착하면 target은 기존 준비 상태를 먼저
abort·정리한 뒤 새 identity의 준비를 만든다 — 나중 attempt가 유효하며, 이전 identity의
늦은 chunk와 Restore는 조립에 연결하지 않고 폐기한다.

같은 object의 이전 이동이 source 정리를 아직 끝내지 않았다는 것은 승인을 거절할 이유가 아니다.
Target은 요청을 받아들이고, Restore 전에 그 source 정리가 끝나기를 기다린다. 남은 source 이동을
충돌로 보고하지 않는다.

승인 뒤 Restore를 기다리는 동안 target Spot이 Close되면, target은 Restore를 받을 때 위 2단계의
수락 규칙으로 결과 종류를 정한다 — `Closing`이면 [Spot 주소 메시징 §9](06-spot-address-messaging.ko.md#9-실패와-관측)의
`Closing` 행, 항목이 없거나 활성화되지 않았으면 `Unavailable`이다. Target은 그 종류를
`relocationFailed`(53)의 `failureCode`로 보내고, source는 그 값으로 Join을 정산하며 다른 종류로
바꾸지 않는다.

Relay-ready 뒤 target staging 폐기와 source 재개는 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 authority 판정을 따른다. Target
commit(Location Store CAS)이 성공한 뒤부터는 이동이 확정된 것으로 보고, 실패해도 이미 이동한
상태를 되돌리지 않기 때문이다. 이 불변조건은 Actor Join, User Spot aggregate relocation(§6)과 §7 실패 처리
범위에 공통으로 적용되며, 아래 세 곳은 모두 이 조항을 가리킨다.

`Accepted`와 `Rejected`는 동시에 발생하지 않는 서로 다른 결과이므로 다이어그램에서
`alt`로 나눈다. Bound Session이 있는지는 선택 사항이므로 그 부분만 `opt`로 표시한다.

```mermaid
sequenceDiagram
    participant Handler
    participant SourceRuntime as Source runtime
    participant SourceActor as Source Actor
    participant SourceSpot as Source Spot
    participant TargetRuntime as Target runtime
    participant TargetTemp as Actor temporary queue
    participant TargetQueue as Target Actor queue
    participant TargetSpot as Target Spot
    participant LocationStore as Location Store
    participant TargetActor as Target Actor
    participant SessionOwner as Session owner

    Handler->>SourceRuntime: [local] JoinSpot(...) 호출 뒤 반환 객체에서 Defer() 호출
    Handler-->>SourceRuntime: [local] Handler 정상 종료
    Note over SourceRuntime,TargetSpot: 아래 흐름은 target이 User Spot인 경우
    SourceRuntime->>TargetSpot: [request] OnActorJoin · target Spot에 Actor 수용 여부 결정 요청
    alt Accepted
        TargetRuntime->>TargetTemp: [local] 승인 처리에서 relocation temporary queue 등록·factory 준비
        TargetSpot-->>SourceRuntime: [reply] Actor 수용 Accepted · optional reply와 유효 수신 chunk 상한
        SourceRuntime->>SourceActor: [local] source Actor 새 message 차단
        SourceRuntime->>SourceRuntime: [local] Capture 실행 · payload를 source memory에 유지
        SourceRuntime->>TargetRuntime: [request] Actor Restore 요청 · payload 크기, chunk 수와 checksum 포함
        loop payload를 chunk 단위로 전송
            SourceRuntime->>TargetRuntime: [send] payload chunk · 같은 ordered 연결
        end
        TargetRuntime->>TargetActor: [local] chunk 조립·checksum 확인 · Actor 생성과 application state Restore
        TargetRuntime-->>SourceRuntime: [reply] Actor Restore·relay 수신 준비 완료 · source owner 유지
        SourceRuntime->>TargetRuntime: [send/request relay] ingress hold
        TargetRuntime->>TargetTemp: [local] boundary 전 relay 구간에 message 추가
        SourceRuntime->>TargetRuntime: [send] cutover · boundary 전 relay 전송 완료
        TargetRuntime->>TargetRuntime: [local] 완전한 relay와 cutover 확인
        TargetRuntime->>LocationStore: [request] source fence가 같으면 membership·owner를 target으로 CAS
        LocationStore-->>TargetRuntime: [reply] target membership·owner CAS 성공
        TargetRuntime->>TargetQueue: [local] saved work·boundary 전 relay·나머지 temporary 순서로 병합
        TargetRuntime->>TargetTemp: [local] temporary queue 제거 후 regular route로 전환 · dispatch 닫힘
        opt bound session이 있으면
            TargetRuntime-)SessionOwner: [send] command 44 sessionRelocationRoute
            Note over TargetRuntime,SessionOwner: Session owner의 처리는 Session–Actor binding §8
        end
        TargetRuntime->>TargetSpot: [local] OnJoinedActor 호출
        SourceRuntime-)SourceSpot: [send] OnLeaveActor
        TargetRuntime->>TargetActor: [local] Join completion callback에 Accepted 전달
        TargetRuntime->>TargetQueue: [local] application dispatch 개방
        TargetQueue->>TargetActor: [local] queue 순서대로 message 처리
    else Rejected
        TargetSpot-->>SourceRuntime: [reply] Actor 수용 Rejected와 optional application reply
        SourceRuntime->>SourceActor: [local] 기존 source membership 유지
    end
```

이 다이어그램은 정상적으로 끝나는 경로만 보여준다. `OnActorJoin`이 `Rejected`를
반환하거나 relay-ready reply가 accepted 상태가 되기 전에 명시적으로 실패하면 source membership을
유지한다(위 규칙 참고). `OnLeaveActor`는 owner commit 뒤에만 보내므로 이 source 복구 경로에서는 호출하지 않는다. Target은 승인 처리에서
등록한 relocation temporary queue를 사용한다. 그동안 도착한 message와 request는 temporary queue에서
기다리며 실제 Actor queue로 옮기기 전에는 실행하지 않는다. Target commit 뒤에 실패하면
source로 되돌리지 않는다. 같은 target process가
실행 중일 때만 deadline 안에서 다시 시도하며, process가 종료되면 relocation을 자동으로
이어받지 않는다.

Relay-ready reply가 accepted 상태가 되기 전 reject, timeout 또는 `Capture`·`Restore` failure가
명시적으로 발생하면 target application instance를 공개하지 않는다. Target이 받은 relay record는
staging 사본이므로 temporary queue에서 실행하거나 terminal 결과를 만들지 않고 폐기한다. Source가
ingress hold의 request와 one-way message를 원래 Actor queue에 도착 순서대로 되돌린다. Queue가
비면 해당 temporary queue 등록을 제거한다. 이때 source owner, state와 membership을 그대로 유지한다.
Relay-ready 뒤 cutover submit 결과나 source를 가리키는 이전 read만으로 source dispatch를 열지 않는다. [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 source `Preserve` fence가 확인되면 보관 작업을 source에서 재개하고, target commit이 확인되면 source로 되돌리지 않는다. 같은 target process가 실행
중이면 확정된 위치정보와 source가 memory에 유지한 payload의 재전송으로 deadline 안에서
다시 시도할 수 있다. Target
process가 종료되면 다른 runtime이 자동 복구하지 않는다.

[ObjectGeneration](../00-foundation/02-glossary.ko.md#objectgeneration)은 그대로 유지한다. Cross-node 이동으로
owner가 바뀌므로 `AuthorityOwnerGeneration`만 증가한다. Target Context는 기존
`ObjectGeneration`과 새 owner generation을 사용한다. Location Store CAS가 성공하면
Source Context가 더 이상 operation을 실행하지 못하도록 차단한다.

`Defer()` 뒤 source seal 전에 도착한 message는 현재 Actor queue와 함께 capture하여
source memory에 유지한 relocation payload에 포함한다. Source seal 뒤 도착한 message는
ingress hold에 임시로
보관한다. 이 hold에는 relocation 전용 record 수나 byte 상한이 없다.

Source runtime은 hold의 record와 이후 이전 route로 들어오는 record를 target temporary
queue로 계속 relay한다. Relay-ready reply가 accepted 상태가 되기 전에 명시적으로 중단하면 hold의
record를 도착 순서대로 source queue에 되돌리고 target temporary queue를 폐기한다(위 규칙 참고).
Owner commit이 성공하면 저장된 기존 작업 뒤에
boundary 전 relay와 나머지 temporary record를 순서대로 옮긴다. Source는 target의 완료 reply를 기다리지 않는다. Cutover를
보낸 뒤 ingress hold를 Message Follow relay로 전환하고 정해진 Message Follow 기간이 끝나면
원본을 제거한다.

Application이 요청한 User Spot join에서는 target User Spot의 `OnActorJoin`으로 먼저
admission을 결정한다. Cross-node Join에서는 restore 요청과 source relay 뒤 target restore와
membership commit을 끝낸다. 그다음 target의 `OnJoinedActor`를 호출하고 source의
`OnLeaveActor`를 one-way으로 보내며 Join completion을 끝낸 뒤 target dispatch를 연다.
User Spot에서 Entry Spot으로 복귀할 때는 `OnActorJoin`을 호출하지 않고 membership을
바로 commit한다. 그 뒤 target Entry Spot의 `OnJoinedActor`와 source User Spot의
`OnLeaveActor`를 호출한다. 이 callback들은 application이 요청한 logical membership 변경에만
사용한다.

Entry Spot 자체는 relocation participant가 아니며 mesh spot routing으로 주소를 지정할 수도
없다. [Actor와 Spot relocation 전체
흐름](../05-location-relocation/04-relocation-flow.ko.md#3-무엇을-한-번에-옮기는가)을 참고한다. Node의 Entry Spot을
대상으로 하는 framework notification은 node 단위로 전달되며 수신 node가 local Entry Spot에
dispatch한다. Host `Relocate`로 source Entry Spot의
Actor를 target node의 Entry Spot으로 옮길 때 Framework는 Actor adapter로 state를 복원한다.
Owner, membership, queue, timer와 session route도 target으로 이전한다. 이 infrastructure
relocation에서는 target의 `OnJoinedActor`와 source의 `OnLeaveActor`를 호출하지 않는다.
Relocation 전용 application callback도 제공하지 않는다. Target Actor dispatch는 Restore 중
들어오는 message를 relocation temporary queue에 보관한다. Commit 뒤 저장된 queue와 timer,
boundary 전 relay와 나머지 temporary message를 실제 Actor queue에 순서대로 넣는다. 전환 뒤
Message Follow와 target direct message는 기존 Actor queue 경로를 사용한다.

## 5. Spot 종료와 lifecycle callback

Spot의 terminal lifecycle callback은 `OnClosing(ClosingContext)`이다. Actor는 항상 Entry
또는 User Spot에 속하므로 Actor별 closing callback을 제공하지 않는다. `ClosingContext`는 닫힌 reason 네 값(`ExplicitClose`·`HostShutdown`·`RelocationOut`·`IdleEvicted`)과
operation의 absolute deadline을 제공한다. Reason별 값·호출 조건과 Spot 종류별 적용 범위는
[Spot 모델 §3.4](01-spot-model.ko.md#34-spot-instance가-종료될-때-호출하는-callback)의 표가 소유한다.

Standalone Actor 이동은 Entry Spot 자체를 닫지 않으므로 Entry Spot의 `OnClosing`을
호출하지 않는다. Infrastructure relocation에서는 Actor membership callback도
호출하지 않는다. User Spot에 Actor membership이 남아 explicit close가 거부되면
`OnClosing`을 호출하지 않는다. Host `Shutdown`에서는 accepted handler와 timer turn을 terminal 상태로 만든 뒤,
Actor membership과 local instance가 아직 유효한 상태에서 Spot `OnClosing`을 호출한다. Callback 완료 뒤 Actor·Spot
scope를 정리하고 Location authority와 resource를 정리한다.

언어 runtime에 표준 cooperative cancellation 표현이 있으면 callback에 남은 cleanup budget을 함께 전달할 수
있다. Spot closing만을 위한 별도 Framework cancellation 타입을 만들지는 않는다. 표준 표현이 없는 언어에서는 `ClosingContext`의
deadline만 전달한다. `HostShutdown`의 callback은 deadline이 지나도 돌아올 때까지 기다리고
([Host relocation §14](../05-location-relocation/05-host-relocation-flow.ko.md#shutdown-after-deadline)), 다른 이유의 callback은
Framework가 deadline에 completion 대기를 끝낸다. 그 뒤에도 실행 중인 callback은 host 종료가 기다리는 application
코드에 든다. Application은 callback 이후
context와 cancellation signal을 보관하지 않는다. `HostShutdown`은 callback failure로 relocation나 rollback을
시작하지 않는다. Callback exception은 `ForceStopped/TeardownFailed`, deadline 만료는
`ForceStopped/DeadlineExceeded`로 끝난다. Process crash와 `SIGKILL`에서는 callback 실행을 보장하지 않는다.
정확한 enum, context와 표준 cancellation 표현은 언어별 interface 문서가 정한다.

## 6. 모든 이동 경로가 공유하는 relocation policy

Actor·User Spot·Instance Spot의 [Object Server](../00-foundation/02-glossary.ko.md#object-client와-object-server-role) factory는 다음 policy 중 하나를 반드시 등록한다.

| Policy | 의미 |
|---|---|
| `DisableRelocation` | Cross-node relocation을 capture 전에 거부하고 source owner와 admission을 유지한다. |
| `RecreateOnRelocation` | Target factory를 실행하고 Framework queue·timer 정보는 유지하지만 application state payload는 전달하지 않는다. 새 application 객체를 만들더라도 같은 logical incarnation이므로 `ObjectGeneration`을 유지한다. |
| `PreserveStateWith` | Handler가 정상적으로 끝난 경계의 application state를 object 종류에 맞는 relocation adapter로 opaque byte sequence에 갈무리하고 target에 복원한다. Framework queue·timer 정보도 함께 유지한다. |

Actor는 `ActorRelocationAdapter`를 사용한다. `SpotWide` User Spot과 Instance Spot은
`SpotRelocationAdapter`를 사용한다. `PerActor` User Spot의 Spot shell은 application
state를 이전하지 않으므로 `RecreateOnRelocation` policy만 허용하며 Spot adapter를 등록하면
startup configuration error다.

두 adapter의 operation 이름은 `Capture`와 `Restore`다. `Capture`는 source
instance를 받아 byte sequence를 반환하고, `Restore`는 target factory가 만든
instance와 byte sequence를 받아 상태를 적용한다. Instance를 반환하지 않는다.

Application은 byte format, version, compatibility와 migration을 관리한다. Framework는 state contract ID,
generic state type, serialization profile과 message codec을 relocation adapter 계약에 추가하지 않는다.
Framework는 application bytes를 그대로 opaque payload로 source에서 target으로 직접 전송하고,
payload를 나눈 chunk와 전체 checksum만 Framework가 검증한다. Chunk 크기·checksum 규칙과
동시 전송량을 제한하는
[in-flight payload budget](../00-foundation/02-glossary.ko.md#in-flight-payload-budget)은
[Actor와 Spot relocation 전체 흐름](../05-location-relocation/04-relocation-flow.ko.md)이 정의한다.

`Capture`가 반환하는 byte sequence에는 relocation이 별도 크기 상한을 추가하지 않는다.
전송 중 연결 점유는 chunk 크기와 in-flight 예산이 제한하며, 예산보다 큰 payload도
chunk가 순서대로 흘러가며 시작하고 완료할 수 있다. 빈 byte
sequence는 유효한 application state이고 null result는 adapter contract 위반이다. Callback이 성공하면 Framework가 결과를 즉시
복사하거나 소유권을 넘겨받으므로 application은 그 뒤 결과를 바꾸지 않는다. `Restore`에 전달한 bytes는 callback이
완료될 때까지만 유효하고 callback이 보관하려면 직접 복사해야 한다.

Join과 host maintenance는 같은 factory relocation 구성과 adapter registration을 사용한다.
`PreserveStateWith`를 선택한 Actor가 다른
node의 User Spot·Entry Spot으로 join하거나 maintenance로 이동할 때 Actor adapter를 호출한다.
User Spot aggregate relocation에서는 `PreserveStateWith`로 등록한 Spot과 각 member Actor의 adapter를 각각
호출한다. Same-node join, `DisableRelocation` 거부와 `RecreateOnRelocation`에서는 adapter를 호출하지
않는다. Operation별 policy, 생략 overload와 별도 adapter registry를 제공하지 않는다.
Policy와 adapter registration은 startup 뒤 바뀌지 않는다.

Host relocation에서 Entry Spot Actor, `PerActor`·`SpotWide` User Spot과 Instance Spot을
옮기는 정확한 단계와 sequence diagram은
[Graceful drain과 handoff §8](../05-location-relocation/05-host-relocation-flow.ko.md#9-unit-하나를-이전하는-순서--04를-따른다)이
정의한다.

## 7. User Spot과 member Actor를 함께 이동하는 maintenance aggregate

Host `Relocate`가 User Spot을 이전할 때는 해당 Spot과 seal 시점의 current member
Actor 전체를 하나의 aggregate로 처리한다. Application은 aggregate에 포함할
participant나 relocation phase를 선택하지 않는다.

Host가 `Relocating`으로 전환되면 Framework는 aggregate의 Spot control queue에 infrastructure intent notification을
예약한다. 이 notification은 application callback이 아니다. Notification을 처리한 turn 경계에서 permit을 얻지 못하면
seal하지 않고 다음 notification을 예약하므로 Spot과 member Actor는 application message와 timer를 계속 처리한다.

Aggregate ID는 non-zero 128-bit value다. Aggregate에 포함할 수 있는 Actor 총수에는
고정 상한을 두지 않는다. 실제 총수는 source에 존재하는 membership과 target이 광고한
population capacity로 제한한다.

Framework는 participant 전체를 record 하나에 넣지 않는다. Object kind, global key,
ObjectGeneration, owner fence와 policy를 정렬한 뒤 Location Store에 여러 immutable
inventory chunk로 저장한다. Leaf chunk 하나에는 최대 1,024개를 저장하며 encoded
크기는 1 MiB를 넘지 않는다. 목록이 leaf 하나에 들어가지 않으면 index chunk를
추가하여 tree를 만든다. Aggregate authority에는 다음 값만 둔다.

| 값 | 용도 |
|---|---|
| `AggregateId`와 generation | 같은 User Spot 이동과 그 commit 세대를 식별한다. |
| Participant count | Tree에 들어 있는 Spot과 Actor의 전체 수다. |
| Inventory root와 digest | Location Store가 authority로 사용하는 전체 목록을 가리킨다. |
| Owner | 현재 owner를 가리킨다. 복원할 payload는 저장소가 아니라 source memory가 원본이므로 authority가 가리키지 않는다. |

```mermaid
flowchart LR
    Members["User Spot과 member Actor 전체"] --> Split["최대 1,024개씩 나눈다"]
    Split --> C1["Inventory leaf 1"]
    Split --> C2["Inventory leaf 2"]
    Split --> CN["Inventory leaf N"]
    C1 --> Root["Inventory root<br/>count와 digest"]
    C2 --> Root
    CN --> Root
    Root --> CAS["Aggregate authority CAS"]
    CAS --> Visible["Spot과 모든 Actor가<br/>새 owner를 사용한다"]
```

`SpotWide` User Spot에 속한 Actor의 current owner는 User Spot aggregate authority를
따른다. Actor별 membership record는 해당 aggregate를 가리키며 relocation 때 owner를
하나씩 공개하지 않는다.

1. Spot queue turn 경계에서 source User Spot의 join·leave와 모든 participant application
   admission을 reversible하게 seal한다.
2. Seal 시점의 participant inventory를 그대로 immutable tree로 저장하고 root·count·digest를 검증한다.
3. 모든 relocation 구성과 target type·state 보존 adapter capability를 확인한다.
4. `PreserveStateWith` participant의 state, 실행하지 않은 message queue와 timer logical
   registration·pending tick을 갈무리하고 target factory·restore를 admission이 닫힌 상태로 준비한다.
5. 준비를 끝낸 target이 Location Store의 단일 CAS로 aggregate owner, generation과 inventory
   root를 전환한다. 이 CAS가 성공하면 Spot과 모든 member Actor가 함께 새 owner를 사용한다.
6. Authority commit 뒤 target lifecycle callback, 저장한 message replay와 Framework timer 자동
   복원을 끝내고 target User Spot과 member Actor가 message를 처리하기 시작한다. Bound Actor의
   target runtime은 bound Actor마다 Session owner에 target route 적용과 seal 해제를 one-way로
   알린다. Session owner는 그 update를 받으면 route를 바꾸고 seal을 해제한다. 같은 Session에서
   aggregate 밖 Actor의 route와 physical STREAM connection은 유지한다.

4번의 restore는 5번 aggregate commit 전에 끝나야 한다. `SpotWide` User Spot
aggregate는 logical membership을 그대로 이동하므로 member Actor에 대한 application
membership callback을 호출하지 않는다. Spot·Actor adapter의 restore와 Spot
lifecycle callback만 target admission 전에 끝낸다.

Commit 전 새 inventory tree와 target staging은 resolver에 보이지 않는다. **Participant
하나라도 relay-ready reply가 accepted 상태가 되기 전에 실패하면 target staging을 폐기하고
aggregate 전체 source 상태를 유지하며, 그 뒤의 authority 판정은 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따른다. 같은 aggregate identity와 inventory root를 유지하고 participant별로 source 복원을 결정하지 않는다.** 같은 target process가 실행 중일
때만 aggregate 전체를 계속 처리하며, process가 종료되면 다른 runtime이 이어받지 않는다.

`PerActor` User Spot은 aggregate owner 변경을 사용하지 않는다. Framework는 target에
runtime-private Spot shell을 준비하고 Spot queue의 현재 turn과 진행 중인
Create·Join을 끝낸 뒤 Location Store의 Spot authority를 target으로 CAS한다. Public
SpotId와 ObjectGeneration은 바꾸지 않으며 임시 public SpotId를 만들거나 target
activation 뒤 SpotId를 다시 지정하지 않는다.

Spot authority commit 뒤 새 `ToSpot`, Actor Create와 Join은 target으로 보낸다.
Source shell은 이미 source에 남은 Actor의 handler와 relocation control만 실행한다.
각 Actor는 독립된 relocation unit이며 Actor queue를 seal한 뒤 state, 실행하지 않은
queue, timer와 bound-session current Actor location
snapshot을 target으로 옮긴다. Snapshot은 같은 ActorId·ObjectGeneration을 유지하고 target
MeshName·NodeRid를 제공한다. Actor별
owner CAS가 성공하면 이전 owner로 도착한 message를 같은 operation identity,
ObjectGeneration, deadline, request correlation과 reply route로 target에 relay한다.

마지막 Actor가 target owner가 되고 source가 이미 수락한 Spot 작업과 relay를 모두
끝내면 source shell을 `RelocationOut`으로 닫는다. Relocation 중에는 일부 Actor가
source에 있고 일부가 target에 있을 수 있다. 이 분산 상태는 같은 relocation
operation에서만 허용하며 steady 상태에서는 Spot authority와 모든 member Actor
owner가 같아야 한다.

`SpotWide` User Spot이 application-signaled relocation 경계를 사용하면
`RelocationReady().Defer()`가 현재 turn 뒤에 Framework-owned barrier를 등록한다.
Framework는 aggregate CAS, queue 병합과 regular route 전환 뒤 dispatch를 열기 전에 target
owner에서 Spot의 기본 no-op `OnRelocationReadyCompleted` callback을 호출한다. 이 callback은 Actor membership
변경 callback이 아니며 member Actor에 전달하지 않는다. Callback을 재정의한
application은 다음 round나 match를 여기서 시작할 수 있다.

## 8. 실패 처리 범위

**Relay-ready reply가 accepted 상태가 되기 전 명시적 failure는 `Aborted` CAS, route와 source
location snapshot 취소 확인, relocation reservation·target staging 정리와 source 상태 복원을
끝낸 뒤 source admission을 다시 연다. 이 경계 뒤에는 cutover submit 성공·실패와 관계없이
source 재개는 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 `Preserve` fence를 따른다** — 공통 authority 규칙이며 Actor Join, User Spot aggregate relocation(§7) 모두에 적용된다. Cutover 뒤 Location Store 변경 결과가 불명확하면 [Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)의 같은 `RelocationId` authority read로 결과를 확정한다. Target CAS 재제출과 staging terminal은 [Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)을 따른다.

`Capture`가 실패하면 Restore 요청을 보내지 않고 source를 유지한다. `Restore`가
실패하면 target staging instance와 temporary queue를 폐기한다. 같은 source와 target process가
계속 실행 중이고 deadline이 남아 있으면 새 instance를 만들어 같은 payload의 Restore를 다시
시도할 수 있다. 재-Restore의 payload 원본은 저장소가 아니라 source memory이며, source가
같은 payload를 다시 전송한다. 다른 target을 자동 선택하지 않으며, deadline까지 성공하지 못하면 source를
유지하고 `StateIncompatible` 또는 원인에 맞는 `Failed` 결과로 끝낸다.

Owner와 membership commit 뒤 failure는 source rollback 조건이 아니다. 같은 target process가
실행 중이면 target admission을 닫은 상태로 lifecycle callback이나 dispatch 전환을 deadline
안에서 다시 시도할 수 있다. Source나 target process가 종료되면 다른 runtime이 relocation을
이어받지 않는다. Commit 뒤 target이 종료되면 authority는 target을 유지하지만 object는
unavailable 상태가 된다. 자동 target replacement와 process 재시작 뒤 relocation 재개는 이
계약의 범위 밖이다.

같은 process 안의 재시도 때문에 factory, `Restore`와 lifecycle callback은 두 번 이상 호출될
수 있다. Callback은 같은 object generation과 입력을 다시 받아도 수렴해야 하며 exactly-once
external side effect를 가정하면 안 된다. Process pause 뒤 재개한 이전 owner는 stale
[AuthorityOwnerGeneration](../00-foundation/02-glossary.ko.md#authorityownergeneration), owner lease와
[실행권 판정](../05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다) 때문에 새 message, timer, phase update와 cleanup을 수행하지 못한다.

## 9. Message Follow

Commit 뒤 source는 `MessageFollowDuration` 안에서 이전 주소로 도착한 message를 committed
target으로 relay한다([Location runtime §10](../05-location-relocation/01-location-runtime.ko.md#10-store-응답을-받지-못했을-때)의 연속 이동 예외 제외). Relay는 Store를 읽거나 application handler를 실행하지 않으며 original
operation identity, generation, payload와 reply route를 유지한다. Route duration이 끝난 뒤 이전
주소로 도착한 request는 `Unavailable`로 끝난다.

Message Follow는 Session route update를 기다리기 위한 재전송 queue가 아니다. Target이
Session route update를 보내더라도, 이미 이전 주소로 전송된 server message를 처리하기
위해 정해진 기간 동안 유지한다. 서로 다른 connection의 message 사이에 전역 순서는 보장하지
않는다.

## 10. Bound Session

Actor가 이동해도 physical STREAM connection, Session identity와 ObjectGeneration은
유지된다. Relocation 전체 흐름에서 Session owner가 담당하는 seal 설치, held message 보관,
route 검증과 전환, timeout 처리는 §4.2의 8-step 흐름(특히 8번)이 Actor·target 쪽 절차를
정의하며,
[Session–Actor binding §8](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
Session owner 쪽 검증·처리 절차를 소유한다 — 이 문서는 그 문서를 다시 서술하지 않고
가리킨다.

정확한 Session route 계약은
[Session–Actor binding §8.2](../04-session/02-session-actor-binding.ko.md#82-control-message-424344)가
정의한다.

## 11. 구현 및 contract test 검증 요구

- Object role이 Store 없이 시작하지 않고 hidden local manager를 만들지 않는다.
- Creation reservation이 global key authority와 pending capacity를 atomic하게 고정한다.
- 동시에 같은 Actor 생성을 요청해도 `Reserve`에 성공한 target만 factory와 creation
  callback을 실행하며, 나머지 요청은 authority 변경을 기다린다.
- 서로 다른 operation은 Ready 뒤 `GetOrCreate`이면 `Existing`, `Create`이면 `AlreadyExists`를 받고 cleanup 뒤 새 reservation을
  경쟁하며, 같은 source lifecycle·`OperationId`의 재전송만 terminal을 다시 적용한다.
- `Rejected`와 `Failed`가 Ready authority와 active capacity를 만들지 않고 pending
  capacity를 반환한다.
- Terminal record가 original deadline 뒤 5분 동안 같은 operation의 replay를 허용하고,
  TTL 뒤 Ready authority가 없으면 새 reservation으로 다시 생성할 수 있다.
- Target User Spot의 `OnActorJoin`이 `Capture`보다 먼저 실행되고 relay-ready reply가 accepted되기
  전 명시 failure가 source 전체를 유지한다. 그 뒤 source 재개는 공통 relocation §4.4의 `Preserve` fence를 따른다.
- Relay-ready reply가 accepted 상태가 되기 전에 연결 손실이나 handover로 결과가 불명확해지면 source는 deadline을 기다리지
  않고 바로 `Preserve`를 시작한다. Deadline 전에 `Preserve` 성공이 확인되면 source Actor만 `Failed(Unavailable)`을 한 번
  받는다. `Preserve`를 확인하는 동안 deadline이 지나도 결과는 `Unavailable`이다. 성공을 확인하기 전에는 source를 재개하지 않는다.
- Relay-ready reply가 accepted 상태가 된 뒤 deadline까지 target commit이 없고 source `Preserve` 성공이 확인되면,
  source Actor가 `Failed(DeadlineExceeded)`를 받고, 그 callback이 끝난 뒤에만 barrier 뒤의 message를 원래 수락 순서로
  처리한다. 같은 `OperationId`의 결과를 target Actor는 받지 않는다. `Preserve`의 결과를 모르는 동안에는 `Failed`를 전달하지
  않는다. 모르는 채 source lease가 끝나면, 늦게 온 `Preserve` 성공 응답으로 source callback이나 보관 작업을 실행하지 않는다.
- Actor join은 execution mode와 관계없이 `Yield`를 제공하지 않는다.
- `Defer()`가 target 조회나 Store I/O 없이 현재 handler에 Join 등록과 비활성 barrier만 남기고,
  handler의 마지막 continuation이 정상 종료한 뒤 실행한다.
- Handler가 실패하면 해당 handler가 등록한 barrier를 모두 폐기한다.
- Cross-node Join request와 reply의 크기는 service wire의 application payload 규칙을 따르며,
  범위 밖 timeout의 registration이 partial record 없이 동기 실패한다.
- Timeout 생략 시 5초를 사용하고 `Defer()` 시점에 monotonic absolute deadline을
  고정한다.
- Registration scope가 닫힌 뒤 `Defer()`를 거부하며 detached task의 호출을
  application contract 위반으로 처리한다.
- `SpotWide` member Actor의 request·worker `Yield`가 Actor queue claim을 유지하여 같은 Actor의 다음
  job보다 continuation을 먼저 완료한다.
- Barrier가 걸린 Actor를 같은 handler에서 awaited request하면
  `InvalidOperation`으로 거부한다.
- Join과 Relocate·Shutdown 경합에서 먼저 확정한 claim·seal에 따라 wait,
  `Unavailable` 또는 `ShuttingDown`으로 끝난다.
- Same-target User Spot Join과 Entry Spot Actor의 `JoinEntrySpot`을 Store mutation과
  lifecycle callback이 없는 `Accepted`로 완료한다.
- Reply encoding 실패는 barrier를 폐기하지만 encoding 뒤 caller disconnect나
  transport admission 실패는 Join을 취소하지 않는다.
- Cross-node join이 shared factory policy를 사용하며 same-node join은 `DisableRelocation`으로 차단하지 않는다.
- Same-node Join, cross-node Join과 `RecreateOnRelocation`에서 Actor `ObjectGeneration`을
  유지하고 cross-node owner 변경에서만 `AuthorityOwnerGeneration`을 증가시킨다.
- Actor authority, source·target membership, capacity와 aggregate generation을
  bounded aggregate commit 하나로 확정하며 후처리를 위해 같은 aggregate를 다시
  commit하지 않는다.
- Public [Actor Join `OperationId`](../00-foundation/02-glossary.ko.md#actor-join-operationid)를
  completion idempotency에만 사용하고 `RelocationId`,
  reservation ID와 aggregate commit ID를 재사용하지 않는다.
- `Defer()` 뒤 source seal 전 message는 barrier 뒤 Actor queue에 두고, seal 뒤
  message만 [relocation ingress hold](../00-foundation/02-glossary.ko.md#relocation-ingress-hold)에 보관한다.
- Cross-node Join의 target이 Join 승인 처리에서 Actor instance보다 먼저 relocation
  temporary queue를 등록한다 — User Spot join과 Entry Spot join이 같다. Restore 중 message는 이 queue에서 application handler를 실행하지 않는다.
- Join 승인이 `Rejected`이면 target에 temporary queue와 준비한 factory 자원이 남지 않는다.
- 승인 왕복에서 준비를 마친 target도 Location Store CAS 전에는 application handler를
  실행하지 않으며, 이동이 시작되지 않으면 준비 유효시간 뒤 준비 자원이 제거된다.
- 기존 준비가 남은 상태에서 다른 identity의 승인·Restore가 도착하면 기존 준비가
  먼저 정리되고 나중 attempt가 유효하다.
- 승인 reply가 target의 유효 수신 chunk 상한을 실어 보낸다. `JoinEntrySpot`의 승인
  reply도 같다.
- `Restore` 재시도의 payload 원본이 저장소가 아니라 source memory 재전송이다.
- Queue 병합과 source 복구 결과는 [공통 relocation §4.4–§4.6](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)을 따른다.
- `RelocationId`, target attempt와 owner generation이 같은 중복 Restore는 작업을 다시
  시작하지 않고 기존 temporary queue와 진행 상태를 사용한다.
- Join callback과 dispatch 순서는 [§4.2](#42-다른-node의-spot으로-actor를-join하는-순서)를 따른다.
- `PreserveStateWith`는 handler 종료 경계의 application state와 Framework queue·timer를
  복원하고, `RecreateOnRelocation`은 application state 없이 Framework queue·timer만 복원한다.
- User Spot과 member Actor는 target이 실행하는 Location Store conditional batch CAS 한 번으로
  함께 전환된다.
- Commit 뒤 failure가 participant 일부를 source로 되돌리지 않는다.
- Message Follow는 commit된 route만 사용한다. Relay queue에는 relocation 전용 record 수나
  byte 상한을 두지 않으며, [operation identity](../00-foundation/02-glossary.ko.md#operation-identity)를
  그대로 보존한다.
- Entry Spot의 `OnJoinedActor`가 시작하지 못하게 막아도 `LeaveActor`는 commit 뒤에 성공으로 끝난다. `OnJoinedActor`가
  시작한 뒤에도 끝나기 전에는 그 Actor의 다음 message가 실행되지 않는다.
- Commit되지 않은 것이 확인되면 `LeaveActor`는 오류로 끝나고 Actor는 source User Spot에서 다시 message를 받는다.
- User Spot의 `OnActorJoin`과 `OnJoinedActor`에서 다른 member의 `LeaveActor`를, `OnJoinedActor`에서 방금 들어온 Actor의
  `LeaveActor`를, Actor handler에서 자신의 `LeaveActor`를 기다려도 `SpotWide`와 `PerActor` 모두에서 성공으로 끝난다.
- 마지막 member의 `LeaveActor`를 기다린 뒤 바로 Close해도 `OnLeaveActor`가 `OnClosing`보다 먼저 실행된다.
- 다른 User Spot의 member에 `LeaveActor`를 부르면 `NotFound`이고 그 membership은 그대로다. 이미 Entry Spot에 있으면 성공이고
  callback을 호출하지 않는다.
- Bound STREAM connection은 이동하지 않는다. Session owner 한 곳에서 current Session, binding
  generation과 relocation identity를 확인하고 해당 Actor route와 location snapshot만 target으로
  바꾼다. ActorId·ObjectGeneration은 유지한다.

---

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 04. Actor 모델](04-actor-model.ko.md) · [다음: 06. Spot 주소 메시징](06-spot-address-messaging.ko.md)
