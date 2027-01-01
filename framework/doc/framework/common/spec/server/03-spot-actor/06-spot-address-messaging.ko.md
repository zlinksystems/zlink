---
title: "Spot 주소 메시징"
---

# Spot 주소 메시징

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 05. Spot과 Actor membership](05-spot-actor-membership.ko.md) · [다음: 07. Stage wrapper on Spot](07-stage-wrapper-on-spot.ko.md)

> global SpotId를 만들고 조회하는 방법, 그 SpotId로 주소와 상태를 가진 논리 instance인
> [Spot](../00-foundation/02-glossary.ko.md#spot)을 직접 호출하는 방법, 그리고 message로
> [Instance Spot](../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)을
> 처음 만드는 cold activation 절차를 정의한다.

## 1. Spot 주소 메시징 개요

User Spot과 Instance Spot은 같은 logical address와 placement lifecycle을 사용한다. User Spot만
Actor가 현재 어느 Entry Spot 또는 User Spot에 속하는지 나타내는
[Actor membership](../00-foundation/02-glossary.ko.md#actor-membership)을 지원한다.

| 주체 | 책임 |
|---|---|
| Core | raw socket과 transport만 제공한다. [Spot kind](../00-foundation/02-glossary.ko.md#spot-kind)(Entry·User·Instance 중 어떤 종류인지 나타내는 값)·type, logical address, owner claim, generation, activation과 maintenance authority는 해석하지 않는다. |
| Framework | target 선택, Store transaction, route cache와 activation barrier를 관리한다. |
| Application | [Spot ID](../00-foundation/02-glossary.ko.md#spot-id)(Spot을 식별하는 전역 논리 주소)·stable type을 지정해 Create·GetOrCreate·direct call을 호출한다. owner node나 endpoint는 지정하지 않는다. |

이 문서는 message로 Instance Spot을 처음 만드는 절차([cold activation](../00-foundation/02-glossary.ko.md#cold-activation))
전체를 단독으로 소유한다 — 다른 문서는 이 절차를 요약하고 이 문서로 링크한다. Positive route
cache의 정확한 필드와 무효화 조건은 [Spot·Actor routing](08-routing.ko.md)이 소유하며, 이
문서는 그 경계에서 필요한 만큼만 설명한다(§7). Actor가 User Spot에 join하는 순서와 relocation의
seal·commit·restore 절차는 [Spot과 Actor membership](05-spot-actor-membership.ko.md)이 소유하며,
이 문서는 그 절차와 맞물리는 message routing만 설명한다(§8).

## 2. Spot ID와 SpotRef

User·[Instance Spot](../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)은, 각 Spot의
현재 owner와 상태를 여러 node가 함께 확인하도록 보관하는
[Location Store](../00-foundation/02-glossary.ko.md#location-store) namespace 전체에서 유일한 Spot ID로
식별한다.

- **Spot ID는 UTF-8 encoded 크기 1..255 bytes의, 대소문자를 구분해 그대로 비교하는 문자열이다.**
- **Spot ID는 transport routing identity가 아니다.** 여러 MeshNode가 참여하여 node와 Channel
  message를 주고받는 범위인 [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)에서 message를 보내거나
  받는 runtime node인 [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)의 `NodeRid`만 Core `RoutingId`를
  사용한다. Framework는 Spot address를 Core routing ID로 변환하거나 Spot ID 문자열을 parse하여
  owner node를 추론하지 않는다. Location Store에서 current authority를 조회하고 그 결과의
  `NodeRid`를 transport route로 사용한다.
- Service wire에서 Spot ID와 source·target Spot ID에서 파생한 field는 `text8` 또는
  `optional-text8`로 encode한다. Node RID field만 `rid` 또는 `optional-rid` encoding을 사용한다.
  Framework는 이전 binary Spot address를 자동으로 decode하거나 base64·replacement character
  string으로 변환하지 않는다.
- Invalid UTF-8, 0-byte와 256-byte 이상 값은 application admission과 Store mutation 전에 protocol
  또는 configuration failure로 거부한다.

하나의 RouteMesh 물리 연결 그룹을 식별하는 이름인
[`MeshName`](../00-foundation/02-glossary.ko.md#meshname)은 [Spot](../00-foundation/02-glossary.ko.md#spot)을
처음 배치할 곳을 정할 때만 사용하며 Spot identity에는 포함되지 않는다. 따라서 같은 Spot ID를
`MeshName`, [Spot kind](../00-foundation/02-glossary.ko.md#spot-kind) 또는 stable type만 다르게 하여 동시에
사용할 수 없다.

User·Instance Spot type은 UTF-8 1..255 bytes의 case-sensitive stable name이다. Framework는
normalization이나 case folding을 적용하지 않으며 언어 class 이름(namespace를 포함한 전체 이름)을 Store 또는 wire identity로
사용하지 않는다. 같은 Object Server에 같은 [stable type](../00-foundation/02-glossary.ko.md#stable-type)을 중복
등록하면 startup 오류다.

### 2.1 Entry Spot ID

Entry Spot ID는 Framework가 발급하며 caller가 create 대상으로 지정하지 않는다.
`<diagnostic-prefix>-entry-<lowercase-canonical-uuid-v4>` 형식은 Framework가 발급하는 Entry
Spot ID를 위해 예약한다. UUID 부분은 MeshNode RID와 별도로 만드는 RFC 4122 UUID v4 값이다.

**Caller가 지정한 User·Instance Spot ID가 이 예약 형식과 일치하면 Location Store reservation이나
factory를 시작하기 전에 `InvalidOperation`으로 거부한다.** User·Instance Spot의 generic
`Reserve`도 같은 global namespace를 검사하므로, active Entry Spot ID를 caller-created Spot
authority로 사용할 수 없다. Framework는 Spot ID 문자열로 MeshNode 관계를 계산하지 않고
MeshNode descriptor가 게시한 Entry Spot ID mapping을 사용한다.

Entry Spot ID는 같은 Object Server lifecycle 동안 유지한다. Endpoint가 같은 replacement
lifecycle에서도 새 Entry Spot ID를 발급하며, automatic RID이면 MeshNode RID도 새로 발급한다. Framework는 full MeshNode
RID를 이어 붙여 Entry Spot ID를 만들지 않는다.

Object Server descriptor의 `NewClaim`은 `(MeshName, NodeRid)` descriptor identity를 owner lease와
lifecycle에 연결하여 Location Store에 만든다. `EntrySpotId`는 Store claim을 두지 않는다 — 유일성은 lifecycle마다
새로 발급하는 UUID v4와, caller가 지정한 User·Instance Spot ID의 예약 형식 거부(위 문단)로 보장한다. Descriptor
identity가 active claim과 충돌하면 descriptor와 index를 변경하지 않고 startup configuration error를 반환하며
두 번째 Entry UUID를 만들지 않는다.

remote runtime이 endpoint, identity와 상태를 발견할 수 있도록 게시하는 등록 정보인
[Descriptor](../00-foundation/02-glossary.ko.md#descriptor) remove와 owner cleanup은 저장된 descriptor의
owner lease와 lifecycle이 요청과 일치할 때만 descriptor를 해제한다. 이전 lifecycle의 stale cleanup은
replacement lifecycle의 descriptor를 삭제할 수 없다. `EntrySpotId`는 descriptor immutable field와 immutable
digest에 포함하며 `Renew` 또는 mutable descriptor update로 바꿀 수 없다.

### 2.2 SpotRef

`SpotRef`는 조회한 시점의 위치를 나타내는 변경할 수 없는 snapshot이다.

```text
SpotRef                              // contract pseudocode이며 실제 API가 아니다.
  SpotId        global Spot ID
  ObjectGeneration  non-zero unsigned 63-bit  // JSON에서 decimal string으로 표현한다.
  MeshName      조회 시점의 배치 Mesh
  NodeRid       조회 시점의 owner node
```

`SpotRef`는 messaging target이나 [owner](../00-foundation/02-glossary.ko.md#owner) capability가 아니다. Owner가
이동하면 `MeshName`과 `NodeRid`가 현재 위치와 다를 수 있다. Application이 현재 위치를 확인하려면
[Spot ID](../00-foundation/02-glossary.ko.md#spot-id)로 다시 조회한다. `SpotHandle`, 별도 resolver handle과
`InstanceSpotAddress`는 제공하지 않는다.

### 2.3 Instance Spot

Instance Spot은 [Actor membership](../00-foundation/02-glossary.ko.md#actor-membership)이 없는 Spot이다. Direct
packet handler, timer와 outbound call은 사용할 수 있지만 Actor create·join·leave·relocation과, ChannelName과
topic으로 같은 Channel의 여러 Spot에 message 하나를 전달하는
[Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast) subscription은 사용할 수 없다.

## 3. User Spot 명시적 생성 — Create와 GetOrCreate

Spot manager의 `Create`와 `GetOrCreate`는 User Spot만 명시적으로 생성한다.

| Operation | Caller가 지정하는 identity |
|---|---|
| `Create` | Caller는 required stable type을 지정하고 Framework가 global Spot ID를 만든다. |
| `GetOrCreate` | Caller가 global Spot ID와 stable type을 모두 지정한다. |

**Instance Spot kind를 받는 manager overload와 Instance Spot 전용 create operation은 제공하지
않는다.** 두 operation은 target node나 endpoint를 받지 않으며 한 번만 제출할 수 있는 fluent
call이다.

`InMesh`, encoded creation request와 timeout은 선택 항목이다. Caller callback, target RID와
predicate를 받지 않는다. 같은 option을 두 번 설정하거나 terminal submit을 두 번 실행하면
`InvalidOperation`이다. Terminal submit을 시작할 때 resolve, reservation, factory와, Spot 생성이
끝나 application message를 받을 수 있는 상태인 [Ready](../00-foundation/02-glossary.ko.md#ready) barrier
전체에 적용할 end-to-end deadline 하나를 고정한다.

다음 .NET 발췌는 두 operation의 identity 입력과 공통 optional 값을 보여준다. 다른 언어에 같은
signature를 요구하지 않으며, 정확한 .NET 계약은
[.NET Spot interface](../languages/dotnet/interfaces/05-spots.ko.md)가 정의한다.

```csharp
public interface IZLinkSpotManager
{
    IZLinkSpotCreateCall Create(string spotType);
    IZLinkSpotGetOrCreateCall GetOrCreate(
        string spotId,
        string spotType);
}

public interface IZLinkSpotGetOrCreateCall
{
    IZLinkSpotGetOrCreateCall InMesh(string meshName);
    IZLinkSpotGetOrCreateCall Request<TRequest>(TRequest request);
    IZLinkSpotGetOrCreateCall Timeout(TimeSpan timeout);
    ValueTask<ZLinkSpotCreateResult> Async(
        CancellationToken cancellationToken = default);
}
```

```csharp
ZLinkSpotCreateResult result = await spotManager
    .GetOrCreate(roomId, "room")  // Caller가 global Spot ID와 stable type을 함께 지정한다.
    .InMesh("world")              // 최초 배치 Mesh만 제한한다.
    .Timeout(TimeSpan.FromSeconds(5))
    .Async(cancellationToken);    // Existing, Created 또는 Rejected를 반환한다.
```

### 3.1 Mesh와 capacity 선택

`InMesh`를 지정하면 해당 Mesh를 사용한다. 생략했을 때 object Client 또는 Server role의 Mesh가
하나면 자동 선택한다. 후보가 0개이면 `NotConfigured`, 둘 이상이면 `InvalidOperation`, 명시한
Mesh가 없으면 `NotFound`로 끝난다. Framework는 role, stable type capability, active·pending
capacity를 먼저 검사하고 남은 후보를 node-wide placement weight로 선택한다.

Encoded creation request는 최대 1 MiB다. Source가 target에 보내며 Location Store에 저장하지
않는다. 생성 권한을 얻은 target만 request를
[factory](../00-foundation/02-glossary.ko.md#factory)에 전달한다. **Factory는, 같은 ActorId/Spot ID의
서로 다른 logical incarnation을 구분하는 번호인
[ObjectGeneration](../00-foundation/02-glossary.ko.md#objectgeneration)을 포함한 `(SpotId,
ObjectGeneration, creation attempt)` 기준으로 한 번 이상 실행될 수 있으므로 같은 입력의 재실행을
안전하게 처리해야 한다.**

### 3.2 동시 요청의 수렴

`Create`는 lowercase canonical UUID v4 문자열을 automatic global Spot ID로 발급한다. Active
[authority](../00-foundation/02-glossary.ko.md#authority)와 충돌하면 새 UUID나 reservation을 만들지 않고
`AlreadyExists`로 terminal completion을 반환한다. 같은 caller Spot ID의 kind 또는 stable type이
다르면 `TypeMismatch`다.

`GetOrCreate`는 같은 User Spot type의 Ready object를 owner lease가 유효하면 `Existing`으로 반환하고,
무효하면 [Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의 해제 결과를 따른다. 진행 중인
Creating attempt나 Closing authority를 관찰한 서로 다른 operation은 새 reservation이나 factory를 시작하지 않고
authority 변경을 기다린다. 같은 type의 Ready authority를 관찰하면 `Existing`과 그 incarnation의
`SpotRef`를 반환한다. Rejected·failure cleanup이나 Close 완료로 Missing이 되면 남은 deadline 안에서 새
reservation을 경쟁하고, winner가 자신의 creation request로 factory와 callback을 실행한다. 서로
다른 operation은 앞선 attempt의 `Rejected` state와 application reply를 공유하지 않는다. 동일한
operation ID가 재전달된 경우에만 retained terminal result를 재전송한다.
[Deadline](../00-foundation/02-glossary.ko.md#deadline)까지 authority가 Ready 또는 Missing으로 바뀌지 않으면,
operation에 허용된 deadline까지 완료 조건을 만족하지 못했을 때 발생하는 Framework exception인
[`DeadlineExceeded`](../00-foundation/02-glossary.ko.md#timed-out)이며, 다음 call은 Store의 현재 authority를
다시 확인한다.

Terminal result는 해당 attempt의 `SpotRef`, `Existing`·`Created`·`Rejected` state와 optional
creation reply를 함께 반환한다.

| State | 뜻 |
|---|---|
| `Existing` | 같은 stable type의 Ready incarnation을 사용했으며 factory callback을 실행하지 않았다. Application reply가 없다. |
| `Created` | 새 incarnation이 Ready로 commit됐다. Callback이 만든 reply가 선택적으로 들어갈 수 있다. |
| `Rejected` | application create callback이 거부해 reservation과 authority를 정리했다. `SpotRef`는 거부된 attempt를 식별하며 current Ready location을 보장하지 않는다. Callback이 만든 reply가 선택적으로 들어갈 수 있다. |

Reply는 create callback이 반환한 opaque framework message다.

### 3.3 Remote User Spot 생성 — command 47과 20

만들 target이 다른 MeshNode이면 source는 command 47 `userSpotCreate`를 그 target으로 보낸다. Source는 자리를 예약하지
않는다. 이 command에는 다음 값이 들어간다.

- Reply를 원래 request와 연결하는 correlation
- Terminal result를 한 번만 만들게 하는 operation ID
- Source node RID와 [lifecycle generation](../00-foundation/02-glossary.ko.md#lifecycle-generation)
- Target node RID와 lifecycle generation
- Global Spot ID와 stable type
- Create 전체에 적용하는 하나의 deadline
- Application payload로 싣는 creation request

Target은 자신을 owner로 reservation을 만든 뒤에만 받은 creation request로 factory와 initialize를 실행한다. 만들지 못했을
때의 답과, 그 답을 받은 source가 하는 일은
[Location runtime §7](../05-location-relocation/01-location-runtime.ko.md#7-actor와-user-spot을-만든다)이 정한다.

Target은 그 reservation을 commit한 결과를 command 20 `reply`로 한 번만 반환한다. Reply의
`correlation`, `terminalResult`, `failureCode`, operation-specific tail 순서는 바꾸지 않는다.
성공 tail에는 `Existing`·`Created`·`Rejected`와 `SpotRef`가 들어간다. `Existing`에는
application reply가 없고 `Created`와 `Rejected`에는 callback이 만든 reply가 선택적으로 들어갈
수 있다. Source는 Location row를 조회한 결과를 현재 call의 terminal reply로 사용하지 않으며,
application packet으로 create control을 대신 만들 수 없다.

### 3.4 Find와 query

Manager `Find(SpotId)`는 current Ready authority의 `SpotRef`를 반환하며 creation을 시작하지
않는다. Manager가 제공하는 current Spot query와 page size 1..1000, encoded 4 MiB 이하의
operational query 외에 unbounded list와 별도 resolver는 제공하지 않는다.

## 4. Cold activation — message로 Instance Spot을 처음 만드는 방법

이 절은 Instance intent가 있는 call의 cold activation 순서와 최초 message 보존을
소유한다. 언어별 interface는 marker overload, stable type과 완료 타입을 투영하며
공통 activation 절차를 다시 정의하지 않는다.

Global Spot ID 하나를 지정해 그 Spot에 send/request를 보내는
[Spot direct](../00-foundation/02-glossary.ko.md#spot-direct) call은 기본적으로 이미 존재하는 Spot만
호출한다. Call builder에서 Instance Spot
intent를 명시하지 않은 send·request는 RID가 Missing이어도 factory를 실행하거나 creation
intent를 만들지 않는다.

다음 .NET 발췌는 일반 direct call과 cold activation을 허용한 call의 차이를 보여준다. 다른
언어에 같은 signature를 요구하지 않으며, 정확한 .NET 계약은
[.NET Spot interface](../languages/dotnet/interfaces/05-spots.ko.md)가 정의한다.

```csharp
public interface IZLinkSpotClient
{
    IZLinkSpotRequestCall RequestToSpot<TRequest>(
        string spotId,
        TRequest request);
}

public interface IZLinkSpotRequestCall
    : IZLinkMetadataCall<IZLinkSpotRequestCall>
{
    IZLinkSpotRequestCall InstanceSpot(); // Mesh에 등록된 type이 하나일 때만 자동 선택한다.
    IZLinkSpotRequestCall InstanceSpot(string instanceSpotType);
    // Missing Instance Spot을 처음 생성할 Mesh를 지정한다.
    // 후보 Mesh가 하나면 생략할 수 있고, 둘 이상인데 생략하면 InvalidOperation이다.
    IZLinkSpotRequestCall InMesh(string meshName);
    IZLinkSpotRequestCall Timeout(TimeSpan timeout);
    ValueTask<TReply> Async<TReply>(
        CancellationToken cancellationToken = default);
}
```

```csharp
var reply = await spotClient
    .RequestToSpot<CartRequest>(cartId, request)
    .InstanceSpot("shopping-cart") // Missing이면 이 stable type으로 준비한다.
    .InMesh("commerce")            // Existing owner의 현재 Mesh는 바꾸지 않는다.
    .Timeout(TimeSpan.FromSeconds(5))
    .Async<CartReply>(cancellationToken);
```

Location Store의 authority가 `Missing`인 Instance Spot을 새로 만들고 최초 message를 처리할 수
있게 준비하는 과정을 [cold activation](../00-foundation/02-glossary.ko.md#cold-activation)이라 한다.
Cold activation을 허용하려면 같은 [Spot direct](../00-foundation/02-glossary.ko.md#spot-direct) call
builder에서 Instance intent를 명시한다.

Builder는 stable type을 생략하는 형식과 명시하는 형식을 모두 제공한다. `InMesh`는
[Instance intent](../00-foundation/02-glossary.ko.md#instance-intent)를 명시한 call에서만 사용할 수 있으며
Missing Spot을 처음 배치할 Mesh를 선택한다. Existing Ready owner를 다른 Mesh로 이동하거나 현재
placement를 제한하는 option이 아니다.

### 4.1 절차 — resolve부터 activation까지

Terminal call은 별도 check와 send로 나누지 않고 다음 순서로 resolve와 activation을 수행한다.

1. global Spot ID의 current authority를 조회한다.
2. Owner lease가 유효한 Ready authority가 있으면 저장된 kind와 stable type을 사용해 current owner로 전송한다.
   caller가 명시한 type이 저장된 type과 다르면 `TypeMismatch`다.
3. authority가 Missing이고 Instance intent가 없으면 §9 표의 결과로 끝낸다.
4. authority가 Missing이거나 owner lease가 무효인 Ready이고 Instance intent가 있으면 eligible Object
   Mesh를 선택한다. 뒤의 경우 source는 authority를 Missing으로 보고하지 않고, 저장된 kind·stable type·Mesh로
   대상을 정한다(caller가 명시한 type이 다르면 `TypeMismatch`). Optional initial Mesh와 type 자동 선택은
   Missing일 때만 사용한다. Target은 현재 authority를 다시 읽어 `Reserve` 전에
   [Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의 해제를 요청하고, 해제가 commit되지 않으면 factory를
   실행하지 않고 `Unavailable`로 끝낸다. 해제 자격은 source에서 판정하지 않는다. 이
   단계부터 후보 계산에 사용하는 descriptor는 owner lease가 유효한 것으로 한정한다 —
   판정 기준은
   [Location runtime §4.1](../05-location-relocation/01-location-runtime.ko.md#41-대상-descriptor의-owner-lease-검증)이
   정한다. authority가 Missing이고 `InMesh`를 생략했을 때 후보가 0개이면 `NotConfigured`, 둘 이상이면
   `InvalidOperation`이다.
5. authority가 Missing이고 stable type을 명시하면 해당 capability를 가진 serving node만 후보로 사용한다.
   해당 type을 제공하는 node가 없으면 `NotFound`다.
6. authority가 Missing이고 stable type을 생략하면 선택한 Mesh의 serving descriptor에 등록된 distinct Instance type을
   계산한다. 하나면 자동 선택하고, 0개이면 `NotFound`, 둘 이상이면 required type을 생략한
   `InvalidOperation`이다.
7. 선택한 stable type을 제공하면서 더 받을 수 있는 node가 없으면 `Unavailable`이다. Owner lease가 무효인
   Ready에서는 저장된 stable type이 선택한 type이다. 그 type을 제공하는 node가 하나도 없어도 `NotFound`가
   아니라 `Unavailable`이다.
8. Source는 다음 값을 하나의 activation envelope에 넣어 target으로 보낸다 — global Spot ID,
   선택한 Mesh·stable type과 target descriptor fence, source node RID·lifecycle
   generation·optional source Spot ID, operation identity·reply correlation·deadline, command
   39의 optional metadata 존재 여부와 metadata frame, 최초 application message.
   - **Source는 자신이나 target을 owner로 등록하거나 생성 reservation과 수용 공간을 미리 확보하지 않는다.**
     Target이 현재 owner와 local Spot을 확인한 뒤 생성 권한과 capacity를 함께 확보해야 하기
     때문이다.
   - Command 39의 route kind `1`은 이미 Ready인 authority의 generation fence를 사용한다.
   - Missing cold activation은 route kind `2`를 사용하며 target Mesh·node RID·lifecycle, Spot
     ID, stable type, descriptor version과 deadline만 전달한다. 아직 존재하지 않는 authority
     generation은 포함하지 않는다.
   - Cold activation send와 request는 모두 중복 실행을 막는 non-zero operation identity를
     사용한다.
9. Target은 Location Store의 현재 owner 기록과 자신의 Spot 목록을 함께 확인한다. 현재 owner가
   자신이고 같은 generation의 Spot이 이미 있으면 최초 message를 그 Spot의 기존 queue에 넣는다.
   자신의 목록에 Spot이 있더라도 Store가 다른 owner나 generation을 가리키면 오래된 Spot으로
   판단하여 message를 실행하지 않는다.
10. Store에 owner가 없고 target에도 현재 사용할 Spot이 없으면 target은 받은
    [activation envelope](../00-foundation/02-glossary.ko.md#activation-envelope)를 memory에 두고, 자신에게 이
    Spot을 만들어도 되는지 `Reserve`로 요청한다. 최초 message는 저장소에 저장하지 않는다. Location Store는 target의
    lifecycle, owner lease, type과 남은 capacity를 다시 확인한다. 조건을 만족하면 object
    상태를 `Missing`에서 `Creating`으로 바꾼다(`Missing → Creating` transition). 같은
    transaction에서 생성 예약과 생성 중 capacity를 기록한다.
11. 이 예약에 성공한 target만 factory와 initialize를 실행한다. 같은 reservation의 `Commit`은 `Ready` authority와
    active capacity를 게시한다. Target은 최초 message를 local queue 선두에 둔 채 `Ready`를 게시한 뒤 queue를 연다.
    후속 message는 최초 message를 추월할 수 없으며, Source는 준비 완료 뒤 같은 message를 다시 보내지 않는다.
    Target이 최초 request를 시작하지 못했을 때, 같은 operation이 다시 도착했을 때와 `Reserve`의 응답을 받지 못했을 때의 처리는
    [Location runtime §7.1](../05-location-relocation/01-location-runtime.ko.md#71-message를-받은-node에서-instance-spot을-처음-만든다)이 정한다.

```mermaid
sequenceDiagram
    participant Caller
    participant Source
    participant Store as Location Store
    participant Target
    participant Spot

    Caller->>Source: Instance intent를 포함한 request 제출
    Source->>Store: current authority 조회
    Store-->>Source: Missing 반환
    Source->>Target: 최초 request를 activation envelope로 전달
    Target->>Store: owner 예약 요청
    Store-->>Target: Creating authority와 reservation fence 확정
    Target->>Spot: factory 실행과 초기화
    Target->>Store: Ready commit
    Target->>Spot: 최초 request를 queue 선두에서 실행
    Spot-->>Caller: 원래 correlation으로 reply 반환
```

이 다이어그램은 Location Store에 owner가 없고 선택된 target이 생성 권한을 얻은 request의 정상
흐름을 보여준다. 이미 owner lease가 유효한 Ready owner가 있으면 factory를 실행하지 않고 기존 Spot
queue에 request를 넣는다. 다른 target이 먼저 생성 권한을 얻었다면 현재 target은 Spot을 만들지 않고 §4.2의
답을 보낸다.

### 4.1.1 Target process가 activation 도중 종료된 경우

**Target process가 `Reserve` 뒤 종료되면 startup의 complete authority scan이 이전 lifecycle의
`Creating` authority를 [Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의
reservation 해제에 넘긴다.** 최초 message는 process와 함께 사라졌으므로 생성을 이어 가지 않는다.

**`Ready` commit 뒤 최초 message가 끝나기 전에 process가 종료됐으면, 다시 시작한 host는 그
message를 이어받지 않는다.** Authority는
[Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의 조건으로 해제되고,
다음 Instance intent message가 새 incarnation을 만든다. Owner lease가
무효가 된 authority의 activation에는, 그 handler가 아직 돌고 있어도 새 message가 합류하지 않는다.

### 4.2 여러 node가 동시에 첫 message를 받는 경우

여러 [MeshNode](../00-foundation/02-glossary.ko.md#meshnode)가 같은 stable Instance type을 등록해도 type은
하나이고 배치 후보 node가 여러 개인 것으로 처리한다. 동시에 보낸 첫 message가 서로 다른
target에 도착해도 Store에서 생성 권한을 얻은 target 하나만 factory를 실행한다. 나머지 target은
local Spot을 만들지 않는다.

**한 target은 같은 Spot ID에서 owner lease가 유효한 local activation을 하나만 둔다.** Owner lease가 무효가 된
authority의 activation은 여기서 세지 않는다. 그 handler가 늦게 끝나도 새 activation을 바꾸지 않는다. 그
target에서 같은 Spot의 유효한 activation이 진행 중일 때 도착한 Instance-intent operation은 `Reserve`를 다시 시도하지 않고 그 activation에 합류한다.
합류한 operation은 activation이 `Ready`가 된 뒤 target에 도착한 순서대로 queue에 들어간다. Activation 실패는
합류한 각 operation의 원래 identity·deadline·reply correlation·reply route를 보존해 기존 완료 계약으로
처리한다. Request는 이미 확정된 terminal을 유지하고, 아직 유효하면 원래 reply route로 activation 오류를 한 번
반환한다. Outbound admission이 끝난 one-way send의 완료 결과는 바꾸지 않고 실패를 기존 diagnostics에
기록한다. 아래 `Reserve` 패자 규칙은 서로 다른 target 사이의
경쟁에만 적용된다.

`Reserve`에서 진 target은 current owner를 다시 선택하거나 최초 operation을 전달하지 않는다.
그 target이 원래 operation ID, payload, absolute deadline, reply correlation과 reply route를
보존해 `Unavailable`과 failure code `spotMoving`으로 한 번 답한다. Request의 source는 이 답을 admission 전 stale route로
보고 §9의 절차로 현재 authority를 다시 읽는다. 생성 권한을 얻은 target이 `Ready`가 되면 그 request도 그 Spot에서 실행된다. Deadline이 끝났으면 기존 timeout terminal을 유지한다. 이미 source-local outbound admission이 끝난 one-way send에는
실패를 diagnostics에 기록한다.
`Creating` authority를 source resolver가 본 Instance-intent call은
[Object lifecycle §3](09-object-lifecycle.ko.md#3-없는-객체를-언제-만드는가)의 activation 대기를 따른다. 기존 authority가 User Spot이거나 builder에 명시한 stable type과 다르면
`TypeMismatch`다. 기존 Instance Spot에 type을 명시하지 않은 일반 direct call은 authority에
저장된 type을 사용하므로 등록 type 수와 관계없이 전송할 수 있다.

## 5. Existing owner를 향한 direct call과 완료 경계

Spot direct send/request의 시작 method는 global Spot ID와 typed payload만 받는다. Framework는
positive route cache 또는 Location Store에서 current Ready Spot과 owner route를 찾는다.
Cache의 정확한 field, 수명과 무효화 조건은 [Spot·Actor routing](08-routing.ko.md)이 소유한다.

찾을 때 확인한 `ObjectGeneration`은 route snapshot에 기록하지만 application message의
target 일치 조건으로 사용하지 않는다. Local과 remote owner는 같은 handler, metadata와
completion 의미를 가진다. Instance intent가 없는 direct call은 existing-only operation이며,
이미 존재하는 Ready Spot만 대상으로 한다.

Spot ID로 주소를 정한 message(direct call과 Instance intent의 cold activation)는 Spot ID와 route로 target을
찾고 packet name으로 handler를 찾는다. 내부 application envelope header의 `channelName`은 이 dispatch에
쓰지 않는다. 송신 MeshNode는 이 값을 빈 문자열로 둘 수 있고, 수신 MeshNode는 값이 비어 있거나 어떤 값이든
그 이유로 message를 거절하지 않는다.

- **Resolve 뒤 같은 owner에서 close와 recreate가 발생했다면 target queue가 수락하는 시점의
  current Ready Spot이 message를 처리한다.**
- **찾은 owner가 더 이상 해당 SpotId를 소유하지 않으면 현재 operation은 stale route
  오류로 끝낸다.** 재제출 경계는 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.
- **Timeout·cancellation·disconnect 뒤 재제출은 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)의 경계를 따른다.**

<a id="ready-spot-arrival-order"></a>
**같은 Spot으로 온 message는 target이 받은 순서대로 그 Spot의 queue에 들어간다.** Target MeshNode가 Location Store를
읽거나 local Spot을 준비하기 전에 그 message를 처음 받은 때가 순서의 기준이다. User Spot과 Instance Spot, 서로 다른
source와 연결에서 온 message, 같은 host에서 보낸 message에 같은 기준을 쓴다. §4.2에서 activation에 합류한 message는
`Ready`가 된 뒤에 받은 message보다 먼저 들어간다.

- **기다림:** 앞 message의 Store 읽기나 local Spot 준비가 끝나지 않았으면 같은 Spot의 뒤 message는 기다린다. 앞 message가
  실패하거나 만료되면 그 message만 끝내고 다음 message로 넘어간다. 각 message는 queue에 들어갈 때 이 절과
  [§7](#7-close와-generation-경계)의 수락 조건을 따른다.
- **기다림의 끝:** Request는 자기 deadline을 쓴다. Source는 `spotRequest`의 `ChannelHeader.deadline`에 그 request의 timeout이
  끝나는 UTC 시각을 [ClientServer Channel §5.4](../02-channel-transport/03-client-server-channel.ko.md#54-보낼-자리를-기다리는-reply)와
  같은 형식으로 적는다. Target은 값이 없거나, 읽을 수 없거나, 받은 때 이미 지난 값이면 deadline이 없는 request로 다룬다.
  받은 때 유효했던 deadline이 기다리는 동안 지나면 그 request를 만료로 끝내고, 그 request를 위한 Store 읽기를 새로 시작하지 않는다.
  Deadline이 없는 request와 one-way send를 위한 Store 읽기에는 target MeshNode의 기본
  request timeout을 쓴다. 그 안에 읽지 못하면 그 message를 실패로 끝내고 diagnostics에 남긴다. 이 시한은
  factory가 local Spot을 준비하는 시간에는 적용하지 않으며, 준비 시간에는 따로 정한 상한이 없다.
- **다른 일을 막지 않음:** 이 기다림은 그 연결의 receive를 멈추지 않는다. 다른 Spot의 message는
  [Application job queue와 backpressure](../01-execution/04-application-job-queue-and-backpressure.ko.md)의 공용 한도 안에서 따로 진행한다.
- **정하지 않는 순서:** 재연결 앞뒤로 source가 제출한 순서는 보장하지 않는다. Relocation 중 source가 보관한 message의 순서는
  [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따르며, 두 node가
  받은 시각을 견주지 않는다.

One-way call은 local outbound admission까지만 기다린다. Cold activation이 필요해도 application
handler 실행은 기다리지 않는다. 여기서 outbound admission은 activation envelope가 선택한
target transport에 수락된 시점이며 reservation이나 Ready commit 완료를 뜻하지 않는다. One-way call의
activation deadline(route kind `2`의 deadline)은 terminal send 제출을 시작한 시각에 source MeshNode의
기본 request timeout을 더해 한 번 계산하며, resolve 뒤에 다시 계산하지 않는다. 이 deadline은 target의 activation 작업에만 적용하며 caller의
send 대기를 끝내지 않는다 — send의 대기는 [Submit과 완료 §7](../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)을 따른다. Request는
resolve, cold activation, 최초 message dispatch와 reply를 하나의 deadline 안에서 terminal-once로
완료한다. Target queue admission 뒤의 failure를 current owner를 다시 찾아 몰래 다시 시도하지
않는다.

## 6. Route cache 수치와 Message Follow

Route cache와 Message Follow의 기본값·기간·검증·전달 결과는
[Location runtime §7.3](../05-location-relocation/01-location-runtime.ko.md#73-이전-owner로-도착한-message를-새-owner에게-전달한다)가 정의한다.
실패한 application operation의 재제출 경계는
[Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.

### 6.1 SpotWide와 PerActor의 route 설치

`SpotWide` User Spot relocation은 Spot과 member Actor의 Message Follow route를 같은 aggregate
commit에서 설치한다. 개별 participant route를 commit 전에 current route로 공개하지 않는다.

`PerActor` User Spot relocation은 Spot과 Actor의 Message Follow route를 분리한다. Spot
authority commit 뒤 `ToSpot`, Actor Create와 Join은 target으로 보낸다. 아직 source에 남은
Actor의 `ToActor` route는 해당 Actor의 current owner를 계속 가리킨다. Actor가 이전될 때마다
Actor별 source→target Message Follow route를 설치한다.

Relocation 절차 전체의 seal·commit·restore 순서는
[Spot과 Actor membership](05-spot-actor-membership.ko.md)이 소유한다. 이 문서는 그 절차와
맞물리는 message routing만 설명한다.

- **Relocation unit을 seal한 뒤 source route로 도착한 ingress는 relocation hold에 보관하며,
  application handler는 실행하지 않는다.**
- **Relay-ready reply가 accepted 상태가 되기 전에 명시적으로 중단하면 보관한 ingress를 도착
  순서대로 source queue에 되돌린다.** 그 뒤에는 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 authority 판정에 따라 source가 보관 ingress를 처리하거나 원래 operation ID, generation과 reply route로 target에 전달한다.
- **Permit을 기다리는 `Relocating` unit은 아직 seal되지 않았다.** 따라서 기존
  [owner route](../00-foundation/02-glossary.ko.md#owner-route)에서 application message와 timer를 계속
  수락한다.

## 7. Close와 generation 경계

Spot manager의 public `Close`는 User Spot의 `SpotRef`를 받는다. Instance Spot은
application handler나 timer가 자신의 lifecycle context에서 local `Close`를 요청한다. Host
shutdown과 `Relocate`는 별도 운영 lifecycle로 Instance Spot을 정리하거나 이동할 수 있다.

Close 절차는 다음 순서로 진행한다.

1. Close 요청은 그 Spot의 lifecycle lane에 Close 작업 하나로 들어간다. Close 작업이 시작되기 전에 실행된
   message와 timer는 기존 generation에서 실행된다. Close 작업이 시작될 때 아직 실행되지 않은 message와
   그 뒤에 이 node에 도착한 message는 Close 작업 뒤에 놓인다. 실행되지 않은 timer는 기존 incarnation과
   함께 정리된다.
2. Close 작업이 시작되면 expected owner와 ObjectGeneration을 검증해 authority를 `Closing`으로 전이한다.
   그 Spot의 worker 작업이 모두 끝나면([Spot 모델 §3.4](01-spot-model.ko.md#closing-waits-for-workers))
   `OnClosing`을 Close당 최대 한 번 호출한 뒤 handler scope, timer와 local activation resource를 한 번
   정리한다. `OnClosing` 호출이 실패하면 그 실패를 diagnostics에 기록하고 정리를 계속한다. Close를
   재개해도 이미 호출한 `OnClosing`은 다시 호출하지 않는다.
3. Close 작업 뒤에 Instance intent message가 있고 이 host가 drain이나 relocation 중이 아니면,
   [Location runtime §6.1](../05-location-relocation/01-location-runtime.ko.md#61-read와-cas)의
   `Reincarnate`로 authority를 같은 node의 새 `ObjectGeneration`으로 바꾼다. 새 incarnation은 초기화와
   저장 상태 복원이 끝난 뒤 그 Instance intent message만 도착 순서대로 실행한다. 초기화나 복원이 실패하면
   그 generation을 `Delete`하고 기다리던 message는 typed 실패로 끝난다. 이 단계의 `Reincarnate` 조건(Instance intent
   message가 있고 drain이나 relocation 중이 아님)을 만족하지 않으면 같은 fence로 authority를 해제한다. 이때 기다리던 Instance intent request는 이 host가 drain 중이면 `ShuttingDown`,
   relocation 중이면(seal 전후 모두) `Unavailable`로 끝나며 send는 diagnostics에 남는다. 이미 수락한 message를
   다시 배치하지 않는다([Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)).

**같은 incarnation의 Close가 이미 등록되어 있으면 뒤 Close 요청은 새 Close 작업을 만들지 않고 그 Close의
결과에 합류한다.** 합류는 요청이 들어올 때 그 incarnation의 Close 등록 하나로 정해진다. 요청은 catalog나
lifecycle lane의 차례를 기다린 뒤에 판정하지 않으며, 진행 중인 Close의 단계를 기다리는 동안 다시 판정하지 않는다.
등록은 그 Close의 결과가 정해질 때 풀린다. 합류한 호출자의 취소를 공유 결과가 정해지기 전에 관찰하면 그 호출은 취소로 끝나고, 진행 중인
Close에는 영향을 주지 않는다. Lifecycle turn을 다시 시작하지 못한 내부 사유(Spot이 닫힘)는 합류한 호출의 결과가
아니다 — 합류한 호출은 공유 결과나 자기 취소 중 하나로만 끝난다. 자기 취소는 공개 Close가 호출자 취소 수단(cancellation token·signal 등)을 받는 언어에만 있다. 받지 않는 언어(C++ `spot_context_t::close()`)의 합류 호출은 공유 결과로만 끝난다.

**Ready 전에 요청한 context Close는 Ready 뒤에 시작한다.** Ready 전에는 handler와 timer callback이
실행되지 않으므로([Spot timer §1](10-spot-timer.ko.md#1-timer-generation과-cancel)) 이런 요청은 `Configure`·`OnCreateAsync`·
`OnInitializeAsync` 안에서만 생긴다. 이 요청은 1단계의 Close 작업 하나로 lifecycle lane에 들어가 그 Spot이
Ready가 된 뒤 시작한다. Message로 만든 Instance Spot(cold activation과 3단계의 `Reincarnate`)에서는 Ready만으로 부족하다. 그 incarnation의
queue에서 첫 번째인 message가 끝난 뒤에야 시작한다. Handler가 끝났거나 handler를 실행하지 않고 끝났거나 같다. 그 전에
시작하면 그 message가 다음 generation으로 넘어가고, 그 초기화가 다시 Close를 요청하면 끝내 실행되지 않는다. 시작한 Close는
이 절의 membership 확인, owner·generation fence와 완료 규칙을 그대로 따른다. 미루었다고 `true`가 보장되지는
않는다. 예를 들어 relocation target 초기화에서 요청한 Close는 member Actor가 있으면 `false`다. 요청한 callback은
Close 완료를 기다리지 않는다 — Close는 그 callback이 끝나 Ready가 된 뒤에야 시작하므로 callback 안에서 기다리면
완료될 수 없다. 새 User Spot 생성, Instance Spot cold activation이나 `Reincarnate`가 Ready 전에 거부·실패해 끝나면 닫을 incarnation이
없으므로 그 Close는 idempotent `false`로 끝난다. Relocation target 초기화는 authority CAS 뒤에 실행되므로 이 규칙에
들지 않으며, 그 실패는 [relocation 규칙](../05-location-relocation/04-relocation-flow.ko.md#46-target은-기존-작업부터-점진적으로-queue를-연다)을 따른다.

<a id="self-close-wait"></a>
**Handler와 timer callback은 자기 Spot의 Close를 요청할 수 있지만 그 완료를 기다리지 않는다.** Close는 이미 시작한
handler와 timer callback이 끝나야 진행한다. 그래서 그 안에서 기다리면 handler와 Close가 서로를 기다려 둘 다 끝나지 않는다.
Handler가 시작한 다른 비동기 작업이 Close를 기다리고 handler가 그 작업을 기다리는 것도 같다. Application은 Close를 요청한 뒤
handler를 끝낸다. Runtime은 Close를 부른 때에 caller가 기다릴지 알 수 없으므로 이 호출을 거부하지 않는다.

Close 작업 뒤에 놓인 message 가운데 Instance intent가 없는 message는 [§9](#9-실패와-관측)의 결과로
끝난다. 같은 incarnation이 이미 없으면 idempotent `false`, 같은 Spot ID의 다른 generation이 있으면
`InvalidOperation`, 이동 seal 중이면 `Unavailable`로 끝난다. Framework는 current ref를 다시
찾아 새 incarnation을 닫지 않는다.

**User Spot에 current Actor membership이 하나라도 있으면 Close는 `false`로 끝나며 admission과
authority를 유지한다.** Framework는 member Actor를 숨겨서 이동하거나 destroy하지 않는다. Close는
User Spot의 [lifecycle lane](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-lanes)에서
membership을 확인하고 1단계를 실행한다. 그 lane에 먼저 수락된 Join 또는 leave는 lane의 완료 경계에 따라
membership 결과가 확정된 뒤 끝나므로, Close는 그 결과를 반영한 membership을 확인한다.

### 7.1 Remote Close — command 48과 20

Remote owner를 닫을 때 source는 command 48 `userSpotClose`를 current owner로 보낸다. Request에는
correlation, terminal result를 한 번만 만들 operation ID, source node RID와 lifecycle
generation, `SpotRef`, target node RID와 lifecycle generation, expected
`AuthorityOwnerGeneration`·`StoreVersion`과 하나의 deadline이 들어간다.

Target은 service admission에서 확인한 peer identity와 target lifecycle을 먼저 검증하고 current
User Spot authority를 Store에서 직접 읽는다. 그다음 object generation, owner generation,
`StoreVersion`, active Actor membership, `Closing`과 relocation 상태를 모두 확인한 뒤에만
Close 작업을 그 Spot의 실행 순서에 넣는다. 이 확인과 1단계는 §7의 lifecycle lane 규칙에 따라
실행한다.

Command 20의 close 성공 tail은 `closed` bool 하나다. `false`는 같은 incarnation이 이미 없거나
active membership 때문에 authority를 유지한 경우에만 사용한다. Stale generation과 moving
conflict는 typed failure다. Source는 current ref를 다시 찾아 다른 incarnation으로 target을
바꾸지 않으며 Location row 조회를 completion으로 사용하지 않는다.

## 8. Maintenance materialization — Spot owner 이동

이미 존재하는 Spot owner의 이동은 명시적인 host `Relocate` transaction만 시작한다.
[Object Server](../00-foundation/02-glossary.ko.md#object-client와-object-server-role) factory는
`DisableRelocation`, `RecreateOnRelocation`, `PreserveStateWith` 중 하나를 반드시 선택한다.
생략 overload와 compatibility default는 제공하지 않는다. `PreserveStateWith`는 Spot type에
맞는 `SpotRelocationAdapter`를 요구한다. Adapter는 application이 형식과 version을 관리하는
opaque byte sequence를 갈무리하고 restore한다.

`PerActor` User Spot은 `RecreateOnRelocation`만 허용하고 Spot adapter를 사용하지 않는다. Target
Spot shell은 같은 public SpotId와 ObjectGeneration을 유지하지만 Location Store authority가
target으로 바뀌기 전까지 resolver와 application handler에 노출하지 않는다. 임시 public
SpotId를 만들거나 생성 뒤 SpotId를 바꾸지 않는다.

Source seal, durable capture, target reservation·factory·restore, authority commit과 admission
순서는 [Spot과 Actor membership](05-spot-actor-membership.ko.md)이 정한다.

- **Relay-ready reply가 accepted 상태가 되기 전 명시적 failure만 source를 유지한다.** 그 뒤 authority 판정은 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따른다. Target commit이면 선택한 같은 target process에서 절차를 계속한다. Target process가 종료되면 다른 target을 선택하거나
  relocation을 자동으로 재개하지 않는다.
- **Seal 시점의 실행하지 않은 message, accepted journal과 timer logical registration·pending
  tick은 relocation payload에 포함하며 target Framework가 timer를 자동 복원한다.** Application은
  `Restore`에서 Framework timer를 다시 등록하지 않는다.
- 이 queue·timer 규칙은 `SpotWide`와 Instance Spot에 적용한다. `PerActor`에서는 Actor queue와
  Actor timer만 Actor와 함께 이전하고 Spot-level application timer는 이전하지 않는다.

Original send·request의 재제출 경계는 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.
Seal 뒤 source ingress hold는 commit된 Message Follow route로 relay한다.

## 9. 실패와 관측

| 조건 | 결과 |
|---|---|
| Object role Mesh 후보가 없거나 여러 개인 create와 cold activation | §3·§4의 typed error(`NotConfigured`·`InvalidOperation`·`NotFound`)로 끝난다. |
| Instance intent가 없는 Spot direct send·request의 target authority가 `Missing` 또는 `Creating`이다 | `NotFound`다. |
| `ActorRef`·`SpotRef`로 지정한 control의 generation이 current generation과 다르다(direct message는 [08-routing §2.6](08-routing.ko.md#26-objectgeneration을-어디에-사용하고-어디에-사용하지-않는가)대로 generation을 비교하지 않는다) | `InvalidOperation`이다. |
| [owner fence](../00-foundation/02-glossary.ko.md#owner-fence)가 다르다 | Instance intent가 있는 Spot direct request는 아래 authority 추종 절차를 따른다. 그 밖의 작업은 `Unavailable`이다. |
| `Closing` owner에 작업이 도착했거나 resolver가 `Closing` authority를 확인했다 | User Spot `GetOrCreate`는 §3.2를 따른다. Instance intent가 있는 작업은 그 owner node로 보내며 §7 3단계에 따라 새 generation에서 실행된다. 그 밖의 작업은 `Missing`과 같은 `NotFound`다. |
| `Draining`·`Stopped` 상태거나 admission이 닫힌 owner에 신규 admission을 요청했다 | 신규 request는 답 없이 버리지 않고 즉시 `ShuttingDown` 오류 reply로 끝낸다(owner fence 불일치는 위 행대로 `Unavailable`). |
| Relocation seal 이후 source route로 ingress가 도착했다 | 거부하지 않고 relocation hold에 보관한다. |
| `Relocating`이지만 아직 seal하지 않은 unit에 message가 도착했다 | 기존 owner admission을 유지해 수락한다. |
| Request가 실패했다 | 다른 Spot ID, MeshName이나 owner로 우회하지 않는다. |
| Owner가 expired다 | 신규 message·timer admission과 location update를 수행할 수 없다. 거부된 신규 request는 답 없이 버리지 않고 즉시 `ShuttingDown` 오류 reply로 끝낸다. |

Instance intent가 있는 Spot direct request가 target queue admission 전에 owner fence 불일치나
`SpotMoving` 같은 stale route 오류로 거부되면, Framework는 같은 logical request와 terminal entry를
유지하고 원래 deadline 안에서 authority를 다시 조회한다. `Missing`이면 cold activation하고,
`Ready`이면 현재 owner로 보내며, `Creating`·`Closing`이면 각 상태의 대상 선택·대기 규칙을 따른다.
다시 admission 전 stale route로 거부되면 같은 절차를 반복한다. 같은 authority와 같은 target으로 다시 보내기 전의 기다림은
[Location runtime §7.1](../05-location-relocation/01-location-runtime.ko.md#instance-first-request-refusal)이 정한다. 횟수 상한은 두지 않으며 원래
deadline이 지나면 `DeadlineExceeded` 또는 해당 언어의 기존 timeout typed 결과로 완료한다.
Cold activation의 target이 이 node에는 만들 수 없다고 답했으면
[Location runtime §7.1](../05-location-relocation/01-location-runtime.ko.md#instance-first-request-refusal)에 따라 그 host를
제외하고 다시 고른다. 다른 실패는 해당 typed 결과로 완료한다.

이 절차는 admission 전 stale route에 대해 현재 authority를 따르는 전달 절차이며, 표의
“Request가 실패했다” 이후 다른 owner로 우회하는 동작이 아니다. Binding operation 자체를
재제출하지 않으며, 이미 수락된 message와 timeout·cancellation·disconnect에는 적용하지 않는다.

관측 정보는 global Spot ID, current [MeshName](../00-foundation/02-glossary.ko.md#meshname), ObjectGeneration,
resolve·cache 결과, creation attempt, cold activation·close·maintenance operation kind,
Message Follow hop·drop과 stale 분류를 구분한다. Spot ID는 metric label로 사용하지 않는다.

## 10. 구현 및 contract test 검증 요구

공개 표면(Spot manager의 `Create`·`GetOrCreate`·`Find`·`Close`, Spot direct call builder의
Instance intent·`InMesh`, `SpotRef`, command 47·20·48의 wire tail, 반환값과 typed error)만으로
다음을 확인한다. 각 항목은 contract test 하나로 이어진다.

**Spot ID와 예약 형식**

- Spot ID가 Store namespace 전체의 global key이고 MeshName별 중복을 허용하지 않는다.
- Caller가 `<prefix>-entry-<lowercase-canonical-uuid-v4>` 예약 형식으로 User·Instance Spot ID를
  지정하면 Store reservation과 factory 실행 전에 `InvalidOperation`으로 거부한다.
- User Spot `Create`가 lowercase canonical UUID v4 문자열을 발급하고 active conflict에서 두 번째
  UUID를 만들지 않는다.
- Entry Spot join과 placement가 descriptor의 lifecycle mapping을 사용하고 Spot ID 문자열을
  분석하지 않는다.

**Create와 GetOrCreate의 수렴**

- User Spot Create·GetOrCreate가 target RID와 endpoint를 application에 요구하지 않는다.
- Spot manager가 Instance Spot create·get-or-create를 제공하지 않는다.
- Concurrent create가 authority attempt와 factory execution 하나로 수렴한다.
- Remote User Spot create는 생성 요청과 target lifecycle을 command 47에 싣고, target이 자신을 owner로 예약해 만든 뒤
  command 20으로 terminal result를 한 번만 반환한다.
- `SpotRef`가 public generation을 보존하되 messaging target으로 사용되지 않는다.

**Direct call과 cold activation**

- Spot direct 시작 method가 Spot ID만 받고 owner route를 요구하지 않는다.
- Instance intent가 없는 Missing Spot message가 creation intent를 만들지 않는다.
- Instance intent가 Missing Spot에서만 optional initial Mesh와 stable type을 사용해 cold
  activation을 시작한다.
- 선택한 Mesh의 distinct Instance type이 하나면 type을 자동 선택하고 여러 개면 type 명시를
  요구한다.
- Cold activation source가 owner claim을 만들지 않고 최초 message를 포함한 activation envelope를
  target에 제출한다.
- 생성 권한을 얻은 target만 자신을 owner로 기록하고 factory를 실행하며, 그 Spot이 처리하는
  message 중 cold activation의 최초 message가 항상 먼저 처리된다.
- 없는 Instance Spot에 두 source가 동시에 보낸 최초 request가 서로 다른 target에 도착해도 factory는 한 번만 실행된다. 생성
  권한을 얻은 target이 deadline 안에 `Ready`가 되면 두 request가 그 Spot에서 한 번씩 실행되고, handler가 정상으로 답하면 둘 다
  성공한다.
- 한 연결로 one-way message A와 B를 같은 `Ready` Spot에, 이어서 C를 다른 Spot에 보내고 A를 위한 Store 읽기를 붙잡아 둔다.
  Close와 relocation이 없고 수용 여력이 있을 때, 그동안 C는 실행되고 B는 시작하지 않는다. A의 읽기가 시한 안에 성공하면
  A와 B의 handler가 차례로 시작한다. A의 읽기가 실패하거나 시한을 넘기면 B의 handler만 시작한다. B를 위한 읽기는 성공한다.
- Store의 현재 authority와 일치하지 않는 local Instance에는 message를 전달하지 않는다. 생성
  권한을 얻지 못한 target은 별도 instance를 만들지 않는다.

**Route cache와 Message Follow**

- Missing, Creating과 Store failure를 negative 결과로 캐시에 두지 않는다.
- Message Follow는 commit된 route만 사용한다. Relay queue에는 relocation 전용 record 수나
  byte 상한을 두지 않으며 operation identity를 그대로 보존한다.

**Close**

- Close가 generation 일치를 검사하고 새 incarnation으로 다시 지정하지 않는다.
- User Spot Close가 active membership을 숨겨서 정리하지 않는다.
- Remote User Spot Close가 `SpotRef`, owner generation, `StoreVersion`과 target
  lifecycle을 command 48에 고정하고 Location row 조회나 application control packet을
  completion으로 사용하지 않는다.

**언어 사이 정합**

- C++, .NET, JVM과 Node.js가 create 경쟁, logical messaging, cold activation, close와 Message
  Follow에서 같은 terminal 결과를 제공한다.

---

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 05. Spot과 Actor membership](05-spot-actor-membership.ko.md) · [다음: 07. Stage wrapper on Spot](07-stage-wrapper-on-spot.ko.md)
