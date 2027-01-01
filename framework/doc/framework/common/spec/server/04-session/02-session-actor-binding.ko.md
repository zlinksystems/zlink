---
title: "Session과 Actor binding"
---

# Session과 Actor binding

[Session 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 01. STREAM 서버 session](01-stream-session.ko.md)

> 이 문서는 STREAM session과 Actor runtime을 연결하는 typed dispatch, binding, owner
> handoff와 실행 순서를 정의한다. Application·Runtime·Actor owner·relocation runtime의
> 책임 경계, 정상 흐름과 실패 규칙을 caller가 의존하는 계약으로 서술하고, 그 계약을
> 만족시키는 실행 engine 구조와 교체 순서를 모든 언어 runtime이 따라야 하는 구현
> 규칙으로 함께 담는다.

## 1. Session–Actor binding 개요

Session이 Actor를 bind할 때는 앱의 기본 request timeout을 적용한다. bind 시작부터 소유자 조회에 쓴 시간을 뺀 남은 시간만 native bind에 전달한다. 소유자 조회에서 시간을 모두 썼으면 native bind를 제출하지 않고 DeadlineExceeded로 종료한다.

Application은 session object, `ActorRef`, typed payload·reply와 bound-session API만
사용한다. Node RID, STREAM transport handle, raw relay envelope, request sequence,
[AuthorityOwnerGeneration](../00-foundation/02-glossary.ko.md#authorityownergeneration)과 endpoint를
직접 조립하거나 보관하지 않는다.

이 문서에서 같은 Actor의 서로 다른 incarnation을 구분하는 번호를
[ObjectGeneration](../00-foundation/02-glossary.ko.md#objectgeneration)이라 하며, Actor가
relocation으로 node를 옮겨도 같은 incarnation이면 이 값을 그대로 유지하고, Actor를
destroy한 뒤 같은 ActorId로 새 incarnation을 만들면 새 값을 받아 이전 binding을 무효로
만든다. Actor가 속한 논리 instance는 [Spot](../00-foundation/02-glossary.ko.md#spot)이라
하며, 한 client가 보낸 packet 처리가 그 Spot 전체를 붙잡지 않도록 서로 다른 Actor를
session의 실행 문맥으로 직렬화하지 않는다. Actor 사이의 실행 순서는 Actor 모델의 실행
모드가 정한다. Spot과 Actor의 current owner 위치는
[Location Store](../00-foundation/02-glossary.ko.md#location-store)가 여러 node가 함께 확인할 수
있도록 보관하며, 아래에서 보듯 이 문서의 binding은 message마다 이 저장소를 다시
조회하지 않는다.

전체 흐름은 다음 다섯 단계다.

1. Session callback이 client를 인증하고 domain Actor identity와 type을 정한다.
2. Global ActorId로, 생성과 초기화를 마쳐 message를 받을 수 있는
   [Ready](../00-foundation/02-glossary.ko.md#ready) `ActorRef`를 lookup하거나 application
   정책에 따라 Actor를 명시적으로 생성한다.
3. Session과 Actor를
   [binding token](../00-foundation/02-glossary.ko.md#binding-token)으로 bind한다.
4. Session handler가 typed payload를 current Actor route로 제출한다.
5. Actor handler는 typed reply를 반환하거나 current bound session으로 one-way push를
   보낸다.

| 확인할 질문 | 계약 |
|---|---|
| Session 하나가 bind할 수 있는 Actor 수 | 여러 Actor를 bind할 수 있다. |
| Actor 하나가 동시에 bind할 수 있는 session 수 | 하나다. 새 binding이 확정되면 이전 binding은 무효화한다. |
| Message마다 Actor 위치를 찾는 방법 | Bind 때 확인한 route를 사용한다. Relay할 때 Location Store를 다시 조회하지 않는다. |
| [Actor가 다른 node로 이동한 뒤의 route와 위치](../00-foundation/02-glossary.ko.md#binding-route-ack) | Relocation commit 뒤 Framework가 session에 보관한 해당 Actor route와 bound-session current Actor location snapshot을 target으로 갱신한다. `ActorId`·`ObjectGeneration`은 유지한다. |
| Connection이 끊겼을 때 Actor가 알 수 있는 방법 | Framework가 current binding snapshot의 각 Actor에 자동 통지한다. |

## 2. 역할과 책임

| 주체 | 책임 |
|---|---|
| Application | Session callback에서 domain identity를 정하고 `ActorRef`를 bind한다. Session owner가 보관하는 Actor 전달 경로인 [Binding route](../00-foundation/02-glossary.ko.md#binding-route), Location row나 session 간 global proxy를 직접 만들지 않는다. |
| Session owner | Binding token·route·generation을 보관하고, relay·rebind·disconnect·relocation 중 route 전환을 수행한다. |
| Actor owner | Bind·rebind 요청을 검증해 binding generation을 등록하고 current binding을 하나로 유지한다. |
| Relocation runtime | Actor·Spot 이동의 target 선택, 준비 판정과 Location Store 접근을 수행한다. Session owner에는 seal 설치와 route 적용만 요청한다. |

같은 값을 두 번 검증하면 재시도 중 값이 바뀌는 시점에 언어마다 다른 결과가 나올 수
있다. `SessionBindingAggregate`는 physical Session identity, binding generation,
`ActorId`·`ObjectGeneration`, relocation identity와 route 변경을 하나의 직렬 실행
구간에서 다루는, Session 쪽 검증을 모으는 이름이다. 이 aggregate는 relocation target을
선택하지 않고 Location Store를 읽거나 쓰지 않으며 Actor authority를 다시 검증하지
않는다. 검증 책임은 다음처럼 경계마다 한 번씩만 둔다. 아래 표에 나오는
[Message Follow](../00-foundation/02-glossary.ko.md#message-follow)는 relocation 뒤 이전
owner로 늦게 도착한 message를 새 owner에게 대신 전달하는 동작이며, 이 경계에서도 다시
검증하지 않는다.

| 경계 | 한 번 검증하는 값 | 재검증하지 않는 곳 |
|---|---|---|
| Transport ingress | Authenticated peer RID·node generation, frame 형식 | Target queue, Session owner |
| Target handoff(relocation) | Source owner fence, target fence, Store version, [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 완전한 relay·cutover 검증 | Source, Message Follow, Session owner |
| Session owner(`SessionBindingAggregate`) | Physical Session identity·SessionRid, binding generation과 그것이 가리키는 `ActorId`·`ObjectGeneration`, relocation identity | Actor Join, host relocation, Message Follow, route cache |

## 3. Startup 조건

`EnableActorDispatch()`는 여러 물리 연결 그룹 중 하나를 식별하는 이름인
[`MeshName`](../00-foundation/02-glossary.ko.md#meshname)을 받지 않고 global object dispatch
capability를 활성화한다. Startup은 같은 process에 Object `Client` 또는 `Server` role과 Location
Store가 하나 이상 구성되어 있는지 확인한다.

여러 Mesh가 구성되어 있어도 오류가 아니다. Global ActorId authority가 current Mesh와
owner를 찾는다. STREAM-only node가 Actor dispatch를 사용하지 않는다면 MeshNode는
필요하지 않다.

| 조건 | 결과 |
|---|---|
| Object `Client`·`Server` role이 없다. | Configuration error로 startup에 실패한다. |
| Location Store가 없다. | Configuration error로 startup에 실패한다. |
| 같은 packet key의 handler를 중복 등록했다. | Configuration error로 startup에 실패한다. |

Object role이 `None`이거나 Location Store가 없으면 Actor dispatch enablement를
startup에서 거부한다. Hidden same-process Actor
[authority](../00-foundation/02-glossary.ko.md#authority)나 local-only binding 의미를 제공하지
않는다.

## 4. Binding이 잇는 값과 보관하는 정보

Binding은 다음 값을 연결하는 runtime 관계다.

- 바인딩한 `ActorRef`의 `ActorId`와 `ObjectGeneration`
- Current `AuthorityOwnerGeneration`과
  [OwnerLeaseGeneration](../00-foundation/02-glossary.ko.md#ownerleasegeneration)
- [STREAM session](../00-foundation/02-glossary.ko.md#stream-session) identity
- Binding generation과 token. Binding generation은 같은 session owner lifecycle에서
  binding이 교체된 순서를 구분한다.

한 Actor는 동시에 session binding 하나만 가진다. Session 하나에는 여러 Actor를 bind할
수 있다. 따라서 session은 Actor별 binding과 route를 각각 보관한다.

Actor direct send/request는 global ActorId가 가리키는 current Ready Actor를 대상으로
하지만, Session relay는 먼저 current binding token을 확인한다. Actor를 destroy하면 해당
incarnation의 binding도 종료한다. 이후 같은 ActorId로 새 incarnation을 만들어도 이전
binding token은 다시 유효해지지 않는다. 늦게 도착한 relay·unbind·disconnect는
`ObjectGeneration`을 application message target으로 비교해서가 아니라 종료되거나
교체된 binding identity이기 때문에 거부한다. Application은 새 `ActorRef`로 bind를 다시
시작해야 한다.

같은 `ObjectGeneration`을 유지하는 Actor relocation의 route와 current location snapshot
갱신은 새 binding identity를 만들지 않으며 rebind가 아니다. Destroy 뒤 같은 ActorId로 새
`ObjectGeneration`이 만들어지면 이전 binding은 유효하지 않으므로 application이 새
`ActorRef`를 명시적으로 bind해야 한다.

Session owner는 Actor마다 다음 정보를 하나의 binding으로 보관한다.

| 정보 | 사용하는 이유 |
|---|---|
| `ActorId`, `ObjectGeneration` | 같은 ID로 다시 만들어진 다른 Actor에게 보내지 않기 위해 사용한다. |
| `MeshName`, owner `NodeRid` | Bind 이후 relay와 disconnect 통지를 보낼 주소로 사용한다. |
| `NodeGeneration`, `AuthorityOwnerGeneration`, `OwnerLeaseGeneration` | 재시작 전 node나 이전 owner에게 보내지 않기 위해 검증한다. |
| Session owner identity(아래 정의), binding generation과 token | 이전 connection이나 교체된 binding의 늦은 message를 거부한다. |
| [Session sequence](../00-foundation/02-glossary.ko.md#session-sequence) | 같은 session에서 수락한 message의 순서를 보존한다. |
| Actor slot | STREAM session 안에서 binding 하나를 가리키는 `0`이 아닌 `u16` 주소다. 새 binding에만 아직 발급하지 않은 다음 값을 할당하고 같은 session 안에서 다시 쓰지 않는다. 같은 physical session의 current binding을 다시 bind하거나 `BindOrGet`으로 얻으면 기존 slot을 유지한다. `65535`까지 발급한 session에서 새 binding이 필요하면 기존 binding을 바꾸지 않고 `InvalidOperation`으로 끝낸다. |

**Session owner identity는 Node RID·lifecycle generation·owner ID·owner lease generation 네 값이다.** Owner ID와 owner
lease generation은 Session owner host의 `(OwnerId, LeaseGeneration)`([Location runtime §3.1](../05-location-relocation/01-location-runtime.ko.md#31-host-process가-다시-시작됐는지-구분한다))이며
그 node의 MeshNode descriptor에 게시된 값이다. Actor owner는 bind를 수락할 때 이 값을 descriptor에서 얻어 current binding에
저장한다. Session owner가 다른 node이면 그 peer의 [Peer admission](../00-foundation/02-glossary.ko.md#peer-admission)과
RID·lifecycle generation이 일치하고 [Location runtime §4.1](../05-location-relocation/01-location-runtime.ko.md#41-대상-descriptor의-owner-lease-검증)의
owner lease 검증을 통과한 descriptor를, 같은 node이면 자기 descriptor를 사용한다. 그런 descriptor가 없으면 그 operation을
`Unavailable`로 거부한다. 이 identity를 담는 command 42·51·54·57은
저장한 값을 그대로 보내고, 받는 Session owner는 자기 현재 값과 정확히 비교한다
(같은 lifecycle의 바로 이전 generation 수락은 [§5](#5-bind와-relay)를 따른다). 아래 binding identity는 이 중 Node RID와
lifecycle generation만 사용하며, owner ID와 owner lease generation은 command 42·51·54·57의 fence 값이다.

Binding identity는 session owner Node RID, 그 node의 lifecycle generation과
owner-local binding generation을 함께 사용한다. Binding generation의 대소 비교는 같은
session owner lifecycle 안에서만 유효하다. 다른 MeshNode가 bind하거나 session owner가
재시작하면 owner-local counter가 이전 값보다 작더라도 새로운 lifecycle identity로
등록할 수 있다.

## 5. Bind와 relay

**Store 장애와 fence 사본.** Store에 닿지 못하는 동안에는 기존 binding의 양쪽 fence 사본과 정확 일치 검사를 그대로 사용한다. 실행을
계속하는지는 [Location runtime §5.1](../05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)이 정하며, 같은 token의 갱신이 성공하면 fence도 그대로다. Actor owner가 lease를
잃으면 그 Actor는 폐기되므로 Actor 쪽 fence를 새 token으로 바꾸지 않는다. Session owner는 다른 owner·incarnation·lifecycle 또는
Location runtime §6.1의 해제 commit을 확인하면 Routing §3.2대로 route를 무효화한다.

**Session owner의 lease가 바뀌면 fence를 갱신한다.** Session은 Location Store에 기록하는 객체가 아니므로, Session owner가 lease를 잃고
같은 `OwnerId`로 다시 claim해도 client 연결과 binding은 남는다. 이때 Actor owner가 보관한 Session fence를 갱신한다. Actor owner는 기존
Location `PollingInterval`의 descriptor 확인에서 Session owner의 lease token이 사본과 달라졌음을 관찰하면 그 owner lease를 exact read하고,
같은 RID·lifecycle이면 기존 binding 관리자가 execution gate에서 사본의 lease token만 갱신한다. Manual topology도 같은 polling 경로를
사용하며 메시지마다 Store를 읽거나 새 timer·wire를 추가하지 않는다.

변경된 token을 관찰한 뒤 Store 확인 전에는 이전 fence로 새 control을 제출하지 않는다.
갱신 후 relay와 command 42·51·54·57을 제출·수락한다. 이 command의 Session fence는
Session owner 자신의 owner ID·lease generation을 담는다. Session owner는 자기 현재 lease가
유효하고 같은 RID·node lifecycle·owner ID·SessionRid·binding generation·ActorRef이면,
fence의 lease generation이 같은 lifecycle에서 자기 바로 이전 `LeaseGeneration`이어도 같은
binding으로 수락하고 처리하며 사본을 현재 generation으로 갱신한다. 이 판정은 자기 lifecycle
안의 값 비교이며 Store를 읽지 않는다. 다른 lifecycle·owner·binding 또는 그 밖의 lease generation은
기존 정확 일치 검사와 결과 분류로 거부한다. Command 42의 Actor owner 값은
[§8.3](#83-이미-정리된-binding에-대한-seal)을, command 51의 source fence는
[§6](#6-rebind와-이전-연결-교체)의 기존 판정을 따른다.
Binding generation·token, Actor incarnation과 Session sequence는 유지한다. 새 wire field나
재전송은 추가하지 않는다. 이 갱신은 기존 binding fence 관리가 소유한다.

STREAM packet은 먼저 session의 typed handler registry로 dispatch된다. Framework는 packet의
`actor_slot`([Stream Connector 공통 스펙 §4.2](../../stream-connector/32-stream-connector.ko.md#42-header))을
현재 binding으로 해석해 dispatch context의 Actor로 넣는다 — slot이 없으면 Actor 없음이다. 이 해석은
packet handler turn이 시작할 때 한 번 하며, turn 동안 그 결과를 유지한다. 연결 수립 callback은 그 연결의 첫
packet callback보다 먼저, 연결 종료 callback은 이미 수락한 packet callback 뒤에 완료한다.
**Handler turn 시작 시 현재 binding이 없는 slot을 실은 packet은 session handler에 전달하지
않는다.** `Request`는 같은 sequence의 `Error` reply(`InvalidOperation`)로 끝내고 `zlink.dispatch_error`에
`surface=stream`, `message_kind=request`, `outcome=failed`, `reason=stale_target`, `action=reply_error`로
기록한다. `Send`는 버리고 message-flow에 `surface=stream`, `message_kind=send`, `outcome=dropped`,
`reason=stale_target`으로 기록한다([Message-flow tracing](../06-observability/03-message-flow-tracing.ko.md)).
따라서 session handler가 받는 Actor 없음은 slot 없음과 같다. handler에 전달된 Request의
`Response`와 `Error`는 session handler가 만든 결과이고, handler가 terminal reply를 만들지 않으면
기존 request timeout 규칙을 따른다. Session callback은 그 Actor로 relay하거나 다른 처리를 고른다. Handler가 Actor
dispatch를 선택하면 Framework는 다음 값을 internal envelope에 보존한다.

- 원본 request correlation
- 등록된 binding generation. Binding token은 session owner가 local에서 current binding을
  가리키는 handle이며 record에 싣지 않는다.
- Actor `ObjectGeneration`
- `AuthorityOwnerGeneration`
- `OwnerLeaseGeneration`: current owner host process lifecycle을 구분한다.
- Session sequence: 현재 session에서 수락한 message의 순서를 나타낸다.

Bind는 caller가 제출한 `ActorRef`의 위치를 최초 route로 사용해 control request를 한 번
보낸다. Actor와 STREAM session이 서로 다른 MeshNode에 있으면 session owner가
`boundSessionBind(38)` control request를 Actor owner에 보낸다. Actor owner는 Actor
`ObjectGeneration`, target `NodeGeneration`(target node process lifecycle을 식별하는
generation)과 `AuthorityOwnerGeneration`을 모두 확인한 뒤 §6의 중복 bind 결정을 거쳐
수락한 요청의 [binding generation](../00-foundation/02-glossary.ko.md#binding-generation)을 등록하고
성공 또는 실패 terminal reply를 한 번만 반환한다. **Authority 검증은 이 세 값으로만 한다.** 콘텐츠가 중복 bind를 받아들일지 거부할지는
[§6](#6-rebind와-이전-연결-교체)에서 정한다.
Bind가 완료되면 session owner는 binding의 Actor slot과 `ActorId`를 `$zlink.actor.bound`
control packet으로 client에 보낸다. **Session owner는 `$zlink.actor.bound`를 그 slot을 싣는 첫
STREAM packet보다 먼저 제출하고, `$zlink.actor.unbound`를 그 slot을 싣는 마지막 STREAM packet
뒤에 제출한다.** Push와 relay된 request의 reply는 이 한 규칙의 사례다. Binding이 끝나는 시점은
§6의 교체, §7의 tombstone과 Actor destroy다. 같은 current binding을 다시 bind하면 §4의 규칙대로
slot을 유지하며 `$zlink.actor.bound`를 다시 보내지 않는다. 두 control packet의 형식은
[Stream Connector 공통 스펙 §4.6](../../stream-connector/32-stream-connector.ko.md#46-control-frame)이 소유한다.

`OwnerLeaseGeneration`은 envelope에 보존하는 값이지 bind 승인 판정의 입력이 아니다 —
caller 측 lookup·projection이 실어 온 lease 사본과 Actor owner의 current lease가
다르다는 이유로 bind를 거부하지 않는다. lease는 route fence
검증([routing](../03-spot-actor/08-routing.ko.md))의 관심사이고, bind 승인에까지 사용하면
파생 사본 불일치가 stale 판정 근거가 되어 §8.1의 판정 권위 원칙과 충돌한다.

**Actor owner는 authority 검증을 통과한 요청을 current binding과 한 번 비교해 결과를 정한다.** binding generation의
대소는 [§4](#4-binding이-잇는-값과-보관하는-정보)대로 같은 Session owner lifecycle 안에서만 비교한다.

| 요청과 current binding의 관계 | 결과 |
|---|---|
| Binding identity(§4)와 SessionRid가 모두 같다. | current를 유지하고 성공한다. |
| 첫 행에 해당하지 않고, Session owner Node RID·lifecycle generation이 같으며 요청 binding generation이 current 이하다. | current를 유지하고 [§12](#12-실패와-오류)의 binding fence stale(`Unavailable`)로 끝난다. |
| 그 밖의 경우(current 없음, 같은 Session owner lifecycle의 더 큰 generation, 다른 Session owner lifecycle) | Current가 없으면 요청 identity를 등록한다. 다른 Session이 current이면 [§6](#6-rebind와-이전-연결-교체)의 중복 bind 결정이 받아들임일 때만 등록한다(callback이 없으면 항상 받아들인다). 같은 physical Session의 재제출은 §6의 기존 idempotent 규칙을 따른다. |

`boundSessionBind(38)` 성공 reply의 tail은 이 비교에서 수락한 binding의 binding generation과
`AuthorityOwnerGeneration`이다. 성공은 첫 행이거나 요청 identity를 등록한 경우뿐이므로 두 값은
요청 값과 같다. Session owner는 이 두 값으로 binding을 commit한다.

Session에서 Actor로 들어가는 payload는 등록된 binding generation과
session sequence를 포함한 `actorSend(24)`나 `actorRequest(25)`
record로 Actor owner에 전달한다. Relocation seal이 없으면 payload를 local·remote 여부와 관계없이 target Actor의
application queue에 직접 추가한다. Seal 중에는 §8.1에 따라 Session owner가 보관하고 route 적용 또는 abort 뒤 제출한다. Current Spot은 authority 검증에 사용하지만 callback
실행 문맥이 아니다. Session callback thread에서 Actor handler를 실행하지 않으며 서로
다른 Actor를 session의 실행 문맥으로 직렬화하지 않는다. Actor 사이의 실행 순서는
[Actor 모델](../03-spot-actor/04-actor-model.ko.md)의 실행 모드(`PerActor`·`SpotWide`)가
정한다 — `SpotWide` User Spot에 속한 Actor들은 그 Spot의 공통 gate를 함께 사용한다.

- Actor owner는 각 binding에서 이미 수락한 Session sequence보다 큰 sequence만 relay로 수락한다. 중복하거나
  더 작은 sequence는 Actor handler에 전달하지 않는다. `Request`는 같은 request sequence의
  `Error(InvalidOperation)`로 끝나고 `zlink.dispatch_error`에 `surface=stream`, `message_kind=request`,
  `outcome=failed`, `reason=stale_target`, `action=reply_error`로 기록된다. `Send`는 버리고 message-flow에
  `surface=stream`, `message_kind=send`, `outcome=dropped`, `reason=stale_target`으로 기록된다.

- **session의 실행 권한과 Actor의 실행 권한은 서로 다른 권한이다.** Session callback을 실행하는 문맥은 Actor
  handler를 실행하지 않는다. 나누지 않으면 한 client가 보낸 packet 처리가 그 Actor가 속한
  Spot 전체를 잡거나, 반대로 Spot이 바쁠 때 그 연결의 keepalive 처리까지 밀린다. 연결
  수명 관리와 업무 처리는 빈도도 지연 요구도 다르다.
- **runtime이 사용하는 제어 record는 application queue에 넣지 않는다.** 연결 유지 신호가 업무 message와 같은 queue에서
  기다리면, 업무가 밀릴 때 연결이 끊긴 것으로 오판할 수 있다.

Actor가 session에 보내는 push는 `boundSessionSend(36)` record로 session owner에
전달한다. Session owner는 [§8.1](#81-seal-held-message와-route-전환)의 Session-owned binding 검증을
통과한 push만 실제 STREAM connection에 제출한다. Source node·authority generation은
transport와 Actor owner 경계에서 각각 확인한다. 제출하는 frame에는 그 binding의 Actor slot을 싣는다.
Push의 application payload에는 신뢰·`unreliable`(`0x10`) 모두 STREAM frame이 정확히 하나 있어야 한다. 공개 bound Session push API는
메시지 하나만 받으므로 push 하나가 frame 하나이고, 비신뢰 제출은 비신뢰 메시지 하나(UDP에서는 datagram 하나)에 STREAM header 하나와
payload 하나를 담는다([Stream connector](../../stream-connector/32-stream-connector.ko.md)).
frame이 하나가 아니거나, `unreliable` push의 frame header에 payload compressed flag가 서 있으면(비신뢰 송신은 압축하지 않는다, [Stream connector §5.1](../../stream-connector/32-stream-connector.ko.md#51-message-kind)) 그 record는 protocol error다([Wire protocol](../02-channel-transport/06-wire-protocol.ko.md)).
`unreliable` push를 비신뢰로 보낼 경로가 없으면 제출에서 `InvalidOperation`으로 거부한다. Native Session binding이 아닌 binding(Spot 경유)이 그렇고, native binding이라도 로컬 직접 송신·원격 relay 어느 쪽으로도 보낼 수 없어 신뢰 송신만 남는 경우도 같다. 신뢰 push로 바꿔 보내지 않고, 보낸 것이 없고 호출자가 오류를 받으므로 drop도 기록하지 않는다.

**Binding의 완료와 그 인지는 해석의 여지가 없는 두 선형화점으로 정의한다. push의
current 판정에 그 선형화점 밖의 사본을 사용하지 않는다.**

1. **Actor owner 측 완료 — terminal reply 제출 뒤 공개.** Actor owner는 위 검증을 통과한
   binding 상태를 **하나의 소유 turn 안에서** 준비하고, `boundSessionBind(38)` terminal
   reply를 먼저 제출한 뒤에만 그 binding을 `boundSessionSend(36)`와 `boundSessionClose(54)`
   송신 경로에 공개한다. 따라서 binding 성립 이후 실행되는 Actor handler(join callback 포함)가
   보내는 push는 그 노드에서 항상 등록된 binding으로 관찰된다. Terminal reply와 command 36·54는
   서로 다른 connection으로 가므로 먼저 제출한 reply가 먼저 도착한다고 보지 않는다. 먼저 온
   record는 아래 "Bind가 끝나기 전에 온 push, close와 seal"이 처리한다.
2. **Session owner 측 완료 = binding 완료의 인지 시점.** Session owner는 reply를 처리하는
   turn에서 registry의 binding을 commit하고 `$zlink.actor.bound`를 그 session의 단일 ordered
   STREAM 제출 queue에 먼저 넣은 뒤, 그 binding을 command 36과 relay된 reply의 제출 경로에
   공개한다. 이 순서가 끝난 시점이 "binding이 완료되었다"를 인지하는 시점이며, bind caller의
   성공 완료는 그 뒤에만 관찰된다. 공개할 때는 push 판정·STREAM 제출 경로가 참조하는 **모든
   파생 상태(projection·route 사본)를 같은 선형화점에서 함께 공개해**, commit이 관찰 가능해진
   뒤 도착한 record가 아직 갱신되지 않은 파생 상태와 대조되는 창을 만들지 않는다. Binding이
   끝날 때는 역순이다 — 새 slotted 제출을 먼저 막고, 이미 수락한 frame을 제출한 뒤
   `$zlink.actor.unbound`를 같은 queue에 넣는다. Terminal reply의 Actor slot은 Session owner의
   단일 ordered 제출 경로가 제출 turn에서 한 번 정한다. 해당 binding이 이미 끝났으면
   `actor_slot`을 제거하고 같은 request sequence의 session reply로 제출한다. Reply 생성
   시점의 binding 상태는 이 판정에 사용하지 않는다.
3. **판정 권위는 하나다.** push의 current 판정은 [§8.1](#81-seal-held-message와-route-전환)이
   열거한 Session owner 검증 항목만 사용한다. 파생 사본의
   미갱신·불일치를 binding이 stale하다는 근거로 사용하지 않는다. Source 측도 전송 조건으로
   binding 정체성(SessionRid·binding generation) 외의 field 일치를
   요구하지 않는다 — binding 성립 후 owner lifecycle field가 갱신되어도 같은 binding의
   push는 현행 등록 route로 전송된다.
4. **거절은 조용히 사라지지 않는다.** current가 아니어서 제출을 거절한 push는
   [flow tracing](../06-observability/03-message-flow-tracing.ko.md)의 기존 닫힌
   vocabulary로 기록한다.

**한 binding의 reply·push·close는 같은 connection으로 보낸다.** 두 node 사이에서 command 20은 Core의 Completion
connection으로, command 24·25·33·36·54·56·57은 Application connection으로 간다. 한 connection 안의 순서는 유지되지만 두
connection 사이의 도착 순서는 정해지지 않는다. 그래서 relay한 Request의 결과를 command 20으로 보내면 그 앞뒤의 push나 close와
순서가 바뀔 수 있다.

- **Actor owner의 한 줄.** Command 33·36·42·54·56·57은 binding마다 한 줄로 제출한다. 어느 turn이나 timer, 다른 Actor가 보냈는지와
  관계없이 이 줄에 들어간 순서가 그 binding의 제출 순서이며, 앞의 것이 제출되기 전에 뒤의 것을 제출하지 않는다.
- **Request의 결과.** Bound session tail이 있는 `actorRequest(25)`가 Actor turn에 들어갔으면 그 결과는 성공과 오류 모두
  `boundSessionReply(56)`로 보낸다. 받는 쪽은 Request를 수락할 때 generation을 확인한 binding의 Session owner이고 command 36의
  목적지와 같다. Message Follow로 온 Request도 같다. Reply의 자리는 그 Actor의 다음 turn이 열리기 전에 정한다. 보낼 공간이 없으면
  버리지 않고 자기 자리에서 기다린다. 이 기다림은 다음 turn의 실행과 다른 binding의 제출을 막지 않는다. Session owner와의 route가
  끝나 제출하지 못하면 자리를 비우고 원래 Core request를 `Unavailable` 실패의 command 20으로 한 번 끝낸다.
- **원래 Core request의 끝.** Actor owner는 command 56의 제출이 수락된 뒤 원래 request를 `boundSessionReplied` tail만 담은 command
  20으로 끝낸다. 이 command 20에는 결과와 payload가 없다. Message Follow로 거쳐 온 node는 이 tail이나 실패를 그대로 돌려준다. Actor turn에
  들어가기 전에 거절한 Request는 앞뒤로 맞출 순서가 없으므로 기존처럼 command 20으로 결과를 보낸다.
- **이전으로 옮겨진 Request.** Source가 수락하고 target이 실행한 Request의 결과는 기존처럼 command 33으로 보내고, 이 command 33이
  command 56의 자리를 쓴다. 목적지는 Message Follow로 거쳐 온 Request라도 그 binding의 Session owner이며, Request를 수락할 때
  [Location runtime §9.3](../05-location-relocation/01-location-runtime.ko.md#93-source가-바뀐-뒤-끝난-request를-처리한다)의 source request 정보로 그
  binding이 가리키는 Session owner identity를 기록한다. Row 기록이 끝나야 보낼 수 있으므로 같은 binding의 뒤 record는 그때까지 줄에서
  기다린다. 자리는 command 33을 처음 제출했을 때, 그 결과를 쓰지 않기로 판정했거나 row를 읽을 수 없을 때, writer lease가 끝났을 때 비운다.
  기록 결과를 아직 모르거나 route가 잠시 없는 동안에는 자리를 유지한다. Command 46은 기다리지 않는다.
- **이전으로 옮겨진 Request의 원래 Core request.** Source는 target의 owner 확정을 확인한 뒤, `accepted` row를 만든 이 Request의 원래
  Core request를 `boundSessionReplied` tail만 담은 command 20으로 끝낸다. 확인하기 전에는 끝내지 않는다. 이전이 취소되면 source가 그
  Request를 다시 실행하기 때문이다. 확정을 확인하지 못했으면 command 20을 보내지 않고, 실패로 대신 끝내지도 않는다. 이 command 20을
  받은 Session owner는 그 뒤 source와의 connection이 끝나도 Request를 끝내지 않고 command 33을 기다린다.
- **연결이 다시 이어졌을 때.** Session owner와의 connection이 끝나면 줄에 있던 command 36·54·56·57은 제출 실패로 끝난다. 새 connection이
  이어지면 아직 command 46을 받지 못한 그 binding의 command 33을 먼저 다시 보내고, 그 뒤에 새 record를 보낸다. 이전에 실패해 다시
  실행하는 source도 같은 줄을 이어서 쓴다.
- **Session owner의 순서.** 한 node에서 받은 command 33·36·54·56·57을 받은 순서대로 그 binding의 STREAM 제출 순서에 넣는다. 받은 record를
  다른 실행 문맥으로 넘기면서 순서를 바꾸지 않는다. Command 42는 같은 connection에서 먼저 받은 그 binding의 record를 모두 STREAM 제출
  순서에 넣거나 버리기로 판정한 뒤에 처리한다. 그래서 command 43은 그 앞의 record가 모두 처리됐다는 뜻이기도 하다.
- **Session owner에서 Request의 끝.** Request는 command 56이나 33의 결과, command 20이 실은 거절, 원래 Core request의 실패, deadline, 취소
  가운데 먼저 확정된 하나로 한 번 끝난다. Command 56은 `OperationId`, binding generation, Session sequence가 모두 맞는 아직 끝나지 않은
  Request에만 적용하고, 없으면 버린다. `boundSessionReplied`는 결과가 command 56이나 33으로 따로 온다는 뜻이며 Core request만 끝낸다. 그때
  결과를 아직 받지 못한 Request는 command 56이나 33을 기다리며, 그 뒤에는 원래 deadline이나 취소로도 끝난다. 이 기다림을 위한 새 timer는 두지 않는다.
- **같은 process.** Session owner와 Actor owner가 같은 process에 있으면 command 없이 같은 순서로 STREAM 제출 순서에 넣는다.

비신뢰 push(`channel`이 있는 command 36)는 이 순서에 들지 않는다. 신뢰 전송과의 순서를 보장하지 않고 채널마다 최신 한 건만 남기
때문이다.

**Bind가 끝나기 전에 온 push, close와 seal.** Command 36·54·57의 binding generation이 아직 terminal reply를 처리하지 않은 bind 요청의
것이고 ActorId·`ObjectGeneration`이 같으면 Session owner는 그 bind가 끝날 때까지 보관한다. 이전 binding의 record는 기다리지
않는다. Bind가 성공하면 위 2번의 공개 뒤에 도착 순서대로 §8.1의 검증을 거쳐 제출하고, 그동안 온 같은 binding의 record는 그 뒤에
제출한다. Bind가 실패하거나 다른 bind에 져서 공개되지 않으면 보관한 push는 하나씩 message-flow에 `outcome=dropped`,
`reason=stale_target`으로 기록하고, 보관한 close 가운데 아직 끝나지 않은 것은 `Unavailable`로 한 번 끝낸다. 보관한 command 57은 버린다. 어느 쪽도 다른 binding에 제출하지 않으며 bind
호출자의 결과를 바꾸지 않는다. 보관에는 건수와 bytes 상한이 없고([오류 모델 §5](../00-foundation/07-framework-error-model.ko.md#bounded-queue-failure)),
보관하는 동안 두 connection의 수신을 멈추지 않는다. 비신뢰 push도 이 규칙을 따른다. Command 54의 기존 deadline과 취소는 보관 중에도
적용된다. 같은 bind 요청을 가리키는 command 42도 도착 순서의 자기 자리에서 기다렸다가 bind가 끝난 뒤 §8.3으로 판정한다. 그래서 막 수락한
binding을 없는 것으로 보고 이전에서 빼지 않는다. 기다리는 동안 같은 relocation의 command 44 abort가 오면 그 command 42를 버리고 seal을
설치하지 않는다.

**Relocation 뒤에도 같은 순서를 지킨다.** Source가 보낸 record와 target이 보낸 record는 서로 다른 connection으로 간다. Source는
[공통 relocation §4.2](../05-location-relocation/04-relocation-flow.ko.md#42-source는-실행을-멈추지만-message-수신은-멈추지-않는다)에 따라 자기가
보낸 것을 Session owner가 모두 처리했는지 확인하기 전에는 target이 이전을 끝낼 수 있게 하지 않는다. 그래서 target의 첫 record는 source의
마지막 record보다 먼저 제출되지 않는다.

이 계약이 요구하지 않는 것 — 전달 확인 응답(ack), 재전송, client delivery 보장.
one-way push의 공개 완료 의미는 [제출과 완료](../01-execution/01-submit-and-completion.ko.md)의
one-way 계약을 그대로 따른다.

정상 경로를 한 그림으로 보면 다음과 같다. 이 그림은 bind·relay·push의 논리 순서와 각
단계의 검증 주체만 보여준다. Node 경계와 physical socket의 위치는
[STREAM 서버 session 「8. Session에서 Actor로」](01-stream-session.ko.md#8-session에서-actor로)의
그림이 보여준다.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Session owner
    participant A as Actor owner
    participant Q as Actor queue
    participant L as Location Store

    Note over S,L: bind 전에 Store를 조회하지 않는다
    S->>A: [request] command 38 · caller가 제출한 ActorRef 위치로 bind
    A->>A: [local] ObjectGeneration·NodeGeneration·AuthorityOwnerGeneration 확인 후 binding generation 등록
    A-->>S: [reply] bind terminal (1회)
    S->>S: [local] 검증된 Actor route를 binding에 저장

    C->>S: STREAM packet
    S->>A: [send] command 24 또는 [request] command 25 · binding generation과 session sequence를 붙여 relay
    A->>A: [local] binding generation 확인
    A->>Q: [local] Actor application queue에 직접 제출
    Note over S,L: message마다 Store를 조회하지 않는다

    A->>S: [send] command 56 · Request의 결과
    A-->>S: [reply] command 20 · boundSessionReplied, 결과 없음
    A->>S: [send] command 36 · Actor→session push
    S->>S: [local] §8.1의 current Session identity, ActorId/ObjectGeneration과 expected binding generation 확인
    S-->>C: 실제 STREAM connection에 제출

    alt 저장한 route가 더 이상 유효하지 않다
        S->>A: [send] 저장한 route로 보내면 active Message Follow route가 target에 정확히 한 번 전달
    else Message Follow route가 없다
        S-->>C: Unavailable
    end
```

Source는 bind 전에 Store에서 current route를 미리 조회하지 않는다. Local Actor
instance를 받는 overload도 제공하지 않는다.

Bind가 성공하면 session owner는 검증된 Actor route를 binding에 저장한다. 이후 relay,
disconnect 통지와 Actor에서 session으로 보내는 push는 이 binding 정보를 사용하며
message를 보낼 때마다 Location Store를 다시 조회하지 않는다. 저장한 route가 더 이상
유효하지 않으면 active Message Follow route로 정확히 한 번 전달하거나 `Unavailable`로
끝낸다. 같은 message의 재제출 경계는 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.

저장한 route의 수명은 [Routing §3.2](../03-spot-actor/08-routing.ko.md#32-저장한-route로-message를-보낸다)를 따른다.
새 route를 추측하지 않는다.

Target에 지정한 Actor가 없고 active committed Message Follow route가 있으면 original
bind control request와 reply route를 해당 route의 target으로 relay한다. Message
Follow route가 없거나 만료됐으면 `Unavailable`, 같은 ActorId의 `ObjectGeneration`이
다르면 `InvalidOperation`, relocation pre-commit seal 중이면 `Unavailable`로 끝난다.
Source는 Store에서 새 route를 찾아 같은 bind를 몰래 다시 시도하지 않는다. `BindOrGet`의
Get은 같은 session의 지정한 ActorId·
ObjectGeneration binding만 반환하며 다른
generation이나 directory Actor를 반환하지 않는다.

Binding route는 Framework가 관리한다. Application은 별도 Location row, proxy, session
RID나 endpoint를 만들지 않는다.

Bound-session API는 current binding으로 one-way push를 보내거나 connection close를
요청한다. 임의의 session을 지정하는 global proxy는 제공하지 않는다. Disconnect는
binding을 해제하지만 Actor를 destroy하거나 Spot membership을 바꾸지 않는다.

**Connection close는 Session owner가 수행한다.** Actor가 current binding의 close를 요청하면 Actor owner는 current
binding이 가리키는 Session owner identity, SessionRid, binding generation과
ActorId·ObjectGeneration을 보존해 `boundSessionClose(54)`에 담아 Session owner에 보낸다. Session owner가 같은
process에 있어도 같은 판정을 거친다. Session owner의 binding aggregate는 §2의 binding 검증을 한 번 수행하고, 요청의
전체 identity가 §5의 같은 lifecycle 내 바로 이전 lease generation 수락 규칙을 포함해 current binding과
일치할 때만 그 session의 physical connection close를 시작한다. 불일치는 `Unavailable`로
끝내며 다른 binding이나 connection으로 대상을 바꾸지 않는다. Actor route의 발신 권한은 기존 transport·authority 경계가
검증하며, Session owner는 Actor authority를 다시 조회하지 않는다. Relocation seal과 route 적용은 유효한 current binding의
close를 지연시키지 않는다.

**Close는 같은 binding으로 먼저 제출된 reply와 신뢰 push 뒤에 수행한다.** Session owner는 위 "한 binding의 reply·push·close"의
순서에 따라 Actor owner가 close보다 먼저 제출한 reply·신뢰 push를 Core에 제출한 뒤 physical connection close를 시작한다.
이 순서를 위한 별도 timer·ack·재전송은 두지 않으며, 먼저 제출된 송신이 끝나지 않으면
command 54의 기존 deadline으로 끝난다. Core에 수락된 write의 완료는
[STREAM session §4.1](01-stream-session.ko.md#41-transport-종료-경계)이 소유한다.

앞 turn의 handler가 반환한 reply는 그 Actor의 다음 turn이 열리기 전에 이 순서에 등록된다. 그래서 다음 turn에서
요청한 close도 앞 turn의 reply 뒤에 Core에 제출된다. 이 순서는 Core 제출 순서이며, client가 reply를 받아 처리했다는
확인이 아니다. 그런 확인이 필요하면 application protocol로 한다. (#4889)

Close reply는 transport close terminal을 전달하며, 이 close가 일으킨 §7의 disconnect callback·tombstone·local cleanup
완료를 기다리지 않는다. Binding 정리와 Actor 통지는 §7이 한 번 수행하며, close 요청 경로는 binding을 따로 해제하지
않는다. Command 54의 request/reply는 기존 correlation·deadline·취소·오류 terminal 계약을 따른다. Close reply는
application payload를 싣지 않는다. Payload가 있는 close reply는 protocol error다([Wire protocol](../02-channel-transport/06-wire-protocol.ko.md)).

<a id="actor-destroy-unbound"></a>
**Actor destroy는 그 Actor의 binding만 끝낸다.** Destroy가 binding을 제거하면 Actor owner는 그 binding의 줄에
`boundSessionUnbound(57)`을 마지막으로 넣고, 더는 이 binding으로 보내지 않는다. Destroy의 다음 단계는 이 제출을 기다리지 않는다.
Actor owner는 Actor의 registry entry를 지운 뒤에도 그 줄이 빌 때까지 위 규칙대로 제출하며, 같은 ActorId의 새 incarnation은 자기
binding의 줄을 따로 쓴다.
Session owner는 §4의 바로 이전 lease generation 수락을 적용해 전체 identity가 current binding과 일치하면 위 "Session owner 측 완료"의 역순으로 binding을 끝내
`$zlink.actor.unbound`를 낸다. STREAM 연결과 같은 Session의 다른 Actor binding은 그대로이고, §7의 disconnect 통지도 하지 않는다.
Binding이 seal 중이면 command 44를 처리한 뒤에 이 record를 처리한다. Identity가 일치하지 않으면 버린다. Session owner가 같은 process에 있으면 command 없이 같은 순서와 판정을 거친다.

전송하지 못해도 다시 보내지 않는다. 그 binding으로 Actor에 온 record는 Actor owner가 계속 거부하고, 남은 binding은 rebind나
Session 종료로 끝난다. 같은 Session이 같은 ActorId의 새 `ObjectGeneration`을 bind하는 데 성공하면, 남아 있던 이전 binding을 먼저 끝내
`$zlink.actor.unbound`를 낸 뒤 새 slot으로 `$zlink.actor.bound`를 낸다.

이 절과 §8.2가 사용하는 control command는 다음과 같다.

| Command | 이름 | 오가는 방향과 용도 | 완료 방식 |
|---|---|---|---|
| 38 | `boundSessionBind` | Session owner → Actor owner: bind 요청, 중복 bind의 콘텐츠 판정은 §6 | request/reply, terminal 1회 |
| 24 | `actorSend` | Session owner → Actor owner: session→Actor one-way(bound-session tail 포함) | send |
| 25 | `actorRequest` | Session owner → Actor owner: session→Actor Request(bound-session tail 포함) | request — 결과를 전하는 command는 §5를 따른다. 기존 correlation·deadline 계약 그대로 |
| 36 | `boundSessionSend` | Actor owner → Session owner: Actor→session push | send |
| 56 | `boundSessionReply` | Actor owner → Session owner: Actor turn이 끝낸 relay Request의 결과 | send, Request마다 1회 |
| 51 | `boundSessionReplaced` | Actor owner → 이전 Session owner: binding 교체 통지 | one-way, 최대 1회 |
| 54 | `boundSessionClose` | Actor owner → Session owner: current binding의 physical connection close 요청 | request/reply, terminal 1회 |
| 57 | `boundSessionUnbound` | Actor owner → Session owner: Actor destroy로 끝난 binding 통지 | one-way, binding마다 최대 1회 |
| 42 | `sessionRelocationSeal` | Relocation coordinator → Session owner: 이동 대상 binding에 seal 설치 요청 | request |
| 43 | `sessionRelocationSealed` | Session owner → Relocation coordinator: seal 설치 결과 또는 exact binding 부재(`sealResult`, §8.3) | reply |
| 44 | `sessionRelocationRoute` | Target runtime 또는 relocation coordinator → Session owner: route 적용 또는 abort | one-way(send), 응답 없음 |
| 45 | (reserved) | Reserved | 보내지도 수락하지도 않는다 |

Public interface 발췌는 §13에 있다.

## 6. Rebind와 이전 연결 교체

이미 다른 session에 bind된 Actor를 새 session에 연결하면 physical connection 두 개가
잠시 유지될 수 있다. 그러나 Actor owner의 current binding은 항상 하나여야 한다.

**다른 Session이 current인 bind의 콘텐츠 판정은 Actor owner 한 곳에서 한다.** §5의 authority·binding
fence 검증을 통과한 요청에 대해 Actor owner는 `onDuplicateBind(current, incoming)`를 해당 Actor의
handler 순서 안에서 한 번 호출한다. `current`와 `incoming`은 판정 대상 Session을 구별하는 읽기 전용
정보로, §4의 binding identity인 session owner node RID, 그 node lifecycle generation과 binding generation을
담는다. Callback은 결과가 없거나 빈 문자열이면 받아들이고, 비어 있지 않은 문자열이 있으면 그 내용으로 거부한다.
거부 메시지는 command 20의
`streamBind` rejection tail로 반환한다. 정확한 언어별 표현은
각 언어의 Actor interface가 소유한다. Current가 없거나 같은 physical Session의 idempotent 재제출이면
이 callback을 호출하지 않는다. Callback이 없으면 항상 받아들여 기존의 뒤에 온 Session이 이기는 동작을 유지한다.

Callback은 [Handler turn과 execution gate §2·§7](../01-execution/02-handler-turn-and-execution-gate.ko.md)의
Actor gate와 lifecycle lane을 사용한다. `SpotWide`에서는 shared Spot gate를 사용하고, Entry Actor와
`PerActor` Actor에서는 Actor gate를 사용한다. Session callback의 실행 문맥에서 직접 호출하거나
중복 bind 판정을 위한 별도 queue·gate·current 상태를 두지 않는다. 판정과 그 결과의 binding 반영은
같은 Actor owner 순서에서 수행한다.

**Callback을 호출하지 않는 bind는 Actor gate를 기다리지 않는다.** Current가 없거나, 같은 physical Session의
idempotent 재제출이거나, callback이 없는 bind는 사용자 코드를 실행하지 않는 infrastructure 진행이다.
Actor owner는 §5의 fence 검증 뒤 이 bind의 binding 반영을 Actor gate·lifecycle lane에 넣지 않고 바로
확정한다([Handler turn과 execution gate §1·§13](../01-execution/02-handler-turn-and-execution-gate.ko.md)).
Actor gate를 쓰는지는 callback을 호출하는지 하나로 정한다.

**Actor가 bind 통지 callback을 정의했으면 Actor owner는 bind를 확정하는 같은 Actor handler 순서 안에서 그 callback을 한 번
호출한다.** 인자는 확정한 binding identity다. Callback은 bind 결과를 바꾸지 않는다. 이 bind는 callback을 호출하므로 Actor gate를
사용하고, callback이 없으면 지금처럼 gate를 기다리지 않는다. Actor의 destroy가 수락된 뒤 도착한 bind는 §12의
결과로 끝난다. 기본 구현은 아무것도 하지 않는다.

Callback은 bind를 확정한 뒤 실행되므로 그 실패는 bind 결과와 incoming bind reply를 바꾸지 않는다. Callback이 예외로 끝나면
Framework는 그 예외를 runtime task 예외로 한 번 보고하고 Actor를 계속 실행한다. 실행 제한 시간은 위 `SessionReplacementCallbackTimeout`이며,
넘으면 callback에 취소를 전달하고 같은 방식으로 한 번 보고한다. Actor 종료나 runtime 종료로 취소된 callback은 보고하지 않는다.

| 언어 | 공개 callback |
| --- | --- |
| .NET | `ValueTask OnSessionBoundAsync(ZLinkSessionBindingIdentity incoming, CancellationToken cancellationToken)` |
| Java | `default CompletionStage<Void> onSessionBound(ZLinkSessionBindingIdentity incoming, ZLinkActorCallbackCancellation cancellation)` |
| Kotlin | `open suspend fun onSessionBoundSuspending(incoming: ZLinkSessionBindingIdentity, cancellation: ZLinkActorCallbackCancellation)` |
| Node.js | `onSessionBound?(incoming: ZLinkSessionBindingIdentity, signal: AbortSignal): void \| Promise<void>` |
| C++ | `task_t<void> on_session_bound(const actor_session_binding_identity_t &incoming, std::stop_token)` |

인자 type과 취소 표현은 각 언어의 중복 bind callback(`OnDuplicateBindAsync`·`onDuplicateBind`·`on_duplicate_bind`)과 같다.

Callback 실행 제한 시간은 server 설정 `SessionReplacementCallbackTimeout`이며 기본값은 `30,000 ms`다.
이 값은 Actor owner의 중복 bind callback에도 적용한다. 제한 시간 안에 결과가 없으면 incoming bind를 `DeadlineExceeded`로
끝내고 callback에 취소를 전달한다. 늦게 반환한 받아들임은 binding을 바꾸지 않는다. 기존 bind operation의
deadline을 연장하지 않으며, 취소와 callback continuation의 실행 권한은 위 execution gate 계약을 따른다.

거부 또는 제한 시간 초과이면 current binding을 유지한다. Incoming bind는 §12의 오류로 끝내고,
Framework는 incoming 연결을 종료하거나 command 51을 보내지 않는다. Callback 실행 중에도 판정 전의
binding이 current다. 다음의 교체 절차는 받아들임일 때만 수행한다.

- **중복 bind를 받아들이면 새 연결을 확정하고 이전 session에는 one-way로 교체를 통지한다.** 새 identity를 Actor owner에 먼저
  atomic하게 등록하고, 성공 reply를 받은 새 session owner가 새 route를 저장한다. Actor owner의 등록이 끝나는 시점부터
  Actor에는 새 session 하나만 current binding으로 존재한다. 이전 session의 ingress는 이전 binding
  generation이므로 거부하며, Actor에서 session으로 보내는 push는 새 session으로만 전달한다. 새 bind의 terminal은 새
  session owner가 route를 저장하면 반환하며 이전 session의 응답, callback 또는 연결 종료를 기다리지 않는다. 새 bind
  자체가 실패한 경우에만 기존 binding route를 유지한다.

```mermaid
sequenceDiagram
    participant SO as Session owner
    participant AO as Actor owner
    participant PO as 이전 Session owner

    SO->>AO: 지정한 Actor를 새 session에 bind
    AO->>AO: Actor turn에서 중복 bind 판정 · 받아들임
    AO->>AO: 새 current binding 설치
    AO-->>SO: bind terminal 반환
    SO->>SO: 새 route로 전환
    AO-)PO: 퇴역 binding 통지
    PO->>PO: 교체 callback 실행
    PO->>PO: callback terminal 뒤 100 ms 대기
    PO->>PO: 이전 connection 종료
```

Framework는 교체된 이전 binding에 `boundSessionReplaced(51)` one-way record를
최대 한 번 적용한다. Record는 Actor authority source fence와 이전 session owner의 Session
owner identity(§4)·session RID·retired binding generation을 함께 전달한다. 보내는 node는 record의 Actor authority target과 일치해야
한다. 받는 node는 이전 session owner identity의 모든 값이 현재 교체 대상과 일치할
때만(§5의 같은 lifecycle 내 바로 이전 lease generation 수락 규칙 포함) session의 Actor 중복 연결 callback을 실행한다. Actor authority source fence는
받는 node가 local Actor를 찾는 용도로 사용하지 않는다.

- **연결 관계는 값 하나가 아니라 `(연결 식별자, 교체 순번)` 쌍으로 식별한다.** 교체 중에 이전 연결로 보낸 응답이 늦게 도착할 수 있고, 순번을
  비교해야 그 응답이 지금 연결에 대한 것인지 판단할 수 있다.

Callback은 application이 client에 중복 연결 안내를 보낼 수 있는 마지막 lifecycle
turn이다. Application은 callback에서 연결 종료를 직접 요청하지 않는다. 이전 session은
callback을 시작하기 전에 closing 상태로 전이하여 새로운 inbound application dispatch를
받지 않으며 callback에서 제출하는 outbound send는 허용한다.

Callback이 성공 또는 실패로 terminal이 되면 Framework는 이전 session callback
terminal로부터 `100 ms` 뒤 이전 connection을 종료하는 non-blocking timer를 예약하고
callback turn을 즉시 반환한다. `sleep`, blocking wait 또는 session serial lane·worker
점유로 100 ms를 기다리지 않는다. Timer callback은 예약할 때 저장한 session owner
lifecycle·session RID·retired binding generation이 여전히 교체 대상인지 다시 확인한 뒤
닫는다. Outbound queue가 먼저 비어도 이 시간을 줄이지 않는다. Callback이 정해진 시간 안에 terminal이 되지
않으면 Framework는 그 시점에 이전 connection을 강제로 종료한다. 이 시간은 server 설정
`SessionReplacementCallbackTimeout`이며 기본값은 `30,000 ms`다. Application이 중복 연결
안내를 보내는 데 그보다 오래 걸리는 배포에서는 설정으로 늘리거나 줄인다.

이전 session 통지의 전송 실패, callback 실패와 연결 종료 지연은 제한된 diagnostics로
기록하지만 새 binding을 복원하거나 제거하지 않는다. 이 통지의 전송도 one-way send의 일반 규칙
([Submit과 completion §7](../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout))을 따른다.
Framework는 그 위에 별도 재시도를 하지 않으며 bind terminal을 지연시키지도 않는다. 연결이
끊긴 경우의 복구는 Core의 reconnect가 담당한다. 이전 owner에 끝내 도달할 수 없으면 physical close는 해당 owner의 일반
connection liveness와 shutdown에 맡기며 새 binding을 되돌리지 않는다. 통지가
전달되지 않더라도 이전 binding generation의 ingress는 Actor owner에서 계속 거부한다.
늦거나 중복된 `boundSessionReplaced(51)`는 retired identity에만 적용하며 새
session을 종료하지 않는다. 일반 disconnect와 논리 통지는 [§7](#7-disconnect-통지)의 통지를 처리한
Actor turn에서, 통지를 낼 수 없는 binding은 `boundSessionBind(38)`의 tombstone transition으로 정확히
해당하는 이전 identity만 제거한다. 이전 owner lifecycle에서 늦게 도착한 push·ingress·close, 이전 Actor
`ObjectGeneration`, 이전 authority owner와 재시작 전 `NodeGeneration`은 current
binding이나 connection에 적용하지 않는다. 형식이 잘못된 control 및 one-way record는
application queue에 넣지 않으며 one-way record에는 별도 terminal route를 만들지 않는다.

같은 physical session이 이미 current인 binding을 다시 제출하면 idempotent
성공으로 끝내고 `boundSessionReplaced(51)`를 자신에게 보내거나 connection을 닫지
않는다. 이전 session의 connection을 닫을 때는 그 session에 남은 다른 Actor binding도
일반 physical disconnect 절차로 각각 한 번 정리한다. 이 cleanup이 교체된 Actor의 새
binding identity를 제거해서는 안 된다.

다른 owner나 다른 Actor generation으로 rebind할 때도 새 Actor owner는 이 절의 중복 bind 판정이
받아들임이면 새 identity를 atomic하게 등록하고 bind terminal reply를 반환한다. 그 뒤 이전 binding route에
`boundSessionReplaced(51)`를 one-way로 보낸다. 이전 owner의 처리 완료를 확인하는 ACK나
request/reply는 만들지 않는다. 같은 owner에서 새 identity가 이전 identity를 이미
대체한 경우에도 늦은 통지나 tombstone이 새 identity를 제거하지 않는다.

## 7. Disconnect 통지

Framework는 physical connection disconnect를 관찰하면 current binding snapshot을
고정하고 각 binding identity에 disconnect를 자동 제출한다. Application의
Session disconnect callback은 bound Actor를 순회하지 않는다. Framework는 binding에
보관한 route와 generation을 검증해 통지를 Actor queue로 전달하며 이 과정에서도
Location Store를 조회하지 않는다.

통지는 그 binding의 identity를 담는다. Packet `zlink.framework.actor.session_disconnected`의
본문은 다음 세 값을 이 순서로 담는다: Session owner Node RID의 길이(u8, 1–255)와 그 바이트, Session
owner lifecycle generation(u64 big-endian), binding generation(u64 big-endian). 통지는 Message Follow로
다른 node를 거쳐 도착할 수 있으므로 Actor owner는 transport source가 아니라 본문으로 identity를
확인한다. Actor owner는 Actor turn에서 이 identity를 current binding과 비교해, 다른 current binding이
있으면 통지를 버리고, current binding이 없거나 같은 binding이면 callback을 실행한다. 본문이 이
형식이 아니면 통지를 버리고 `ProtocolError` Warning을 남긴다. Actor owner는 통지를 버린 경우에도
성공 응답을 보낸다. 성공 응답 본문은 0바이트이며 Session owner는 이 본문을 해석하지 않는다.

**통지를 처리한 Actor turn이 binding을 정리한다.** Callback이 terminal에 이르면 Actor owner는 같은
turn에서 본문의 identity와 정확히 같은 binding을 tombstone으로 만든 뒤 성공 응답을 보낸다. Callback이
실패하거나 취소돼도 정리하며, 통지를 버린 경우에는 어떤 binding도 바꾸지 않는다. 따라서 통지보다 먼저
Actor queue에 들어간 relay는 정리 전에 처리되고, Actor가 옮겨 간 node에 Message Follow로 도착한 통지는
그 node의 binding을 정리한다. Session owner는 통지를 제출한 binding에 `boundSessionBind(38)` tombstone을
보내지 않는다. 이 tombstone은 bind가 Actor owner에 등록됐지만 Session owner가 current binding으로
공개하지 못한 경우처럼 통지를 낼 수 없는 binding에만 쓴다.

통지가 Actor queue에 이르지 못하고 유실되면, Session owner process가 갑자기 종료된 때와 같이 옛 binding이
Actor owner에 남을 수 있다. Session owner는 통지를 다시 제출하거나 다른 정리 요청을 보내지 않는다. 남은
binding은 다음 bind가 §6대로 교체하거나 Actor가 destroy될 때 정리한다. 그때까지 이 binding으로 온 push와
close는 Session owner에 그 identity의 current binding이 없으므로 적용하지 않는다. Connection이 유지되는 논리
통지에서도 같다.

한 Actor의 제출이나 callback이 실패해도 나머지 Actor 통지와 Session cleanup을 계속하는
all-settled 규칙을 사용한다. Automatic 통지와 public `NotifyDisconnectedAsync(...)`
논리 통지가 경쟁하면 같은 binding identity로 중복을 제거하고 current Spot의 callback은
최대 한 번 실행한다. Automatic 통지는 lifecycle deadline 안에서 callback terminal을
기다린 뒤 Session owner의 local cleanup을 진행하며, deadline 또는 callback failure가
발생해도 나머지 binding cleanup을 계속한다.

**수락한 callback이 통지보다 먼저.** Session owner는 연결 종료를 관찰하기 전에 그 Session이 수락한
packet callback이 모두 terminal에 이를 때까지 그 Session의 automatic 통지 제출을 미룬다. Callback이
relay를 이미 제출했어도 terminal까지 기다린다. 따라서 연결을 닫기 직전에 보낸 `Send`도 수락됐다면,
그 callback이 제출한 relay는 모두 같은 Actor queue에서 disconnect 통지보다 먼저 처리된다. Packet의
Actor slot으로 기다릴 callback을 나누지 않는다. Slot이 있는 packet의 callback도 같은 Session에 bind된
다른 Actor로 relay할 수 있기 때문이다.

이 대기는 위 lifecycle deadline을 넘지 않는다. Deadline이 지나면 남은 callback을 기다리지 않고 통지를
제출하며, 그 뒤에 제출되는 relay는 `Unavailable`로 끝나고 message-flow에 `outcome=dropped`로 기록한다.
이 대기는 그 Session의 통지 제출만 미루며 다른 Session의 통지와 handler, infrastructure task는 막지
않는다([§10](#10-실행과-수명)).

Public logical notification도 해당 callback terminal을 deadline까지 기다린 뒤, 성공·실패·deadline 만료와
관계없이 Session owner의 그 binding을 tombstone으로 제거한다. Callback failure는 diagnostics에 기록하지만 binding을
복원하지 않으며, 같은 identity에 callback을 다시 실행하지 않는다. Physical connection과
Actor·Spot membership은 유지한다.

Actor가 속한 현재 Entry Spot 또는 User Spot은 이 통지를 `OnDisconnectActorAsync(...)`로
받는다. Public `NotifyDisconnectedAsync(...)`는 physical connection이 유지된 상태에서
application이 선택한 Actor 하나에 같은 logical notification을 명시적으로 보내는
operation이다. 이 언어 중립 operation을 `NotifyDisconnected`라 하며 `.NET` interface
문서에서는 `NotifyDisconnectedAsync(...)`로 표현한다.

두 통지는 connection 종료 사실만 알리며 Actor를 destroy하거나 Spot membership을 변경하지 않는다.

```mermaid
sequenceDiagram
    participant Client
    participant SessionOwner as Session owner node
    participant ActorOwner as Actor owner node
    participant ActorQueue as Actor queue
    participant CurrentSpot as Current Spot

    Client->>SessionOwner: 업무 message 전송
    Note over SessionOwner: Bind 때 저장한 Actor route 사용<br/>Location Store 조회 없음
    SessionOwner->>ActorOwner: binding generation과 session sequence로 relay
    ActorOwner->>ActorQueue: Actor message 제출

    Client-xSessionOwner: connection 종료
    SessionOwner->>SessionOwner: current binding snapshot 고정
    loop bind된 Actor마다
        SessionOwner->>ActorOwner: 저장한 route로 disconnect 통지
        ActorOwner->>ActorQueue: disconnect 작업 제출
        ActorQueue->>CurrentSpot: OnDisconnectActorAsync 호출
        ActorQueue->>ActorQueue: 같은 turn에서 그 binding을 tombstone으로 정리
    end
    SessionOwner->>SessionOwner: all-settled 뒤 local cleanup
```

## 8. Actor relocation 중 Session의 책임

Actor가 다른 MeshNode로 이동해도 physical STREAM connection과 Session scope는 Session
owner process에 유지된다. Socket, transport handle과 Session callback state를 target
Actor process로 이동하거나 복제하지 않는다. Session은 이동 중 해당 binding에
seal을 설치하고, 이동 결과에 맞춰 Actor route를 한 번 바꾼 뒤 seal을 해제한다. Session은
relocation target을 선택하거나 Actor·Spot의 준비 상태를 판정하지 않으며 Location
Store를 읽거나 변경하지 않는다.

Source·target이 수행하는 temporary queue 설치, Restore, cutover, Location Store CAS와
queue 병합의 전체 순서는
[Actor와 Spot relocation 전체 흐름 「4. 정상 처리 순서」](../05-location-relocation/04-relocation-flow.ko.md#4-정상-처리-순서)가
소유한다. 이 절은 그 흐름에서 Session owner가 담당하는 seal, held message와 route
전환만 정의한다.

- **relocation seal과 retired binding 거부는 서로 다른 전이다.** §6의 retired binding 거부는 current
  binding을 새 session으로 교체한 뒤 이전 generation의 ingress를 막는다. Relocation seal은 같은 binding의
  Actor route를 옮기는 동안 Session에서 Actor로 가는 message를 보관한다. Actor에서 Session으로 가는 push는
  보관하지 않고 [§5](#5-bind와-relay)의 binding 판정만 거쳐 곧바로 제출한다. 두 규칙은 함께 적용되며 서로를 대신하지 않는다.

### 8.1 Seal, held message와 route 전환

Session binding에 관한 검증은 Session owner 한 곳에서만 수행한다. Session owner는
다음 값만 검증한다.

- 현재 physical Session identity와 SessionRid
- 현재 binding generation과 binding이 가리키는 `ActorId`·`ObjectGeneration`
- 같은 relocation인지 구분하는 relocation identity
- seal을 설치한 binding과 route를 바꿀 binding이 같은지 여부

Transport는 [Authenticated peer](../00-foundation/02-glossary.ko.md#authenticated-peer)의
RID와 node generation, frame 형식을 transport 경계에서 검증한다. Target relocation
runtime은 준비를 끝낸 뒤 예상 source owner와 generation으로 Location Store CAS를 수행한다.

- **Transport 검증, target의 owner CAS와 Session owner의 binding route 검증은 각 소유
  경계에서 한 번만 수행한다.** Actor join, host relocation, Message Follow, Session
  owner와 callback 경로가 다른 경계의 검증을 반복하거나 그 결과를 다시 판단하면 같은
  사실에 판정 주체가 여럿 생긴다.

Session route
변경에는 numeric high-water, message별 ACK journal 또는 relocation 전용 capacity
조건을 사용하지 않는다. Seal 중 Session에서 Actor로 도착한 message는 aggregate가 보관하며 개별 message
크기와 transport 제한은 그대로 적용한다.

[Submit과 완료 §4](../01-execution/01-submit-and-completion.ko.md#4-one-way-submit--admission-경계)의 admission 경계에서 수락한 one-way relay는
호출자가 seal 해제를 기다리지 않으며, 수락으로 완료됐으므로 이후 deadline과 취소가 적용되지 않는다. Relay request는
기존 correlation, deadline과 취소를 유지한다. 보관한 one-way relay를 route 적용이나 abort 뒤 제출하지 못하거나
seal timeout으로 정리하면, 이미 끝난 호출자 결과는 바꾸지 않고 그 message의 flow에 한 번 기록한다
([Message-flow tracing §6](../06-observability/03-message-flow-tracing.ko.md#6-완료-실패와-수명)).

Restore·relay·cutover·CAS와 queue 병합의 순서는 [공통 relocation §4](../05-location-relocation/04-relocation-flow.ko.md#4-정상-처리-순서)를 따른다. 이 절의 Session seal·route 전환은 위 검증 값과 아래 timeout 규칙을 따른다.

Command 42로 seal을 설치할 때 command 42가 실은 target node(`targetNodeRid`·`targetNodeGeneration`)가 Session
owner 자신이 아니면, Session owner는 그 node와 [ready](../00-foundation/02-glossary.ko.md#ready) route가
있는지 확인하고, 없으면 자신의
auto-connect owner에 그 peer의 즉시 reconcile을 요청한다([MeshNode §7.1](../03-spot-actor/03-mesh-node.ko.md#71-peer-연결)).
이 요청은 seal 결과나 command 43을 기다리게 하지 않는다. Target 쪽 준비와 함께
[relocation §4.3](../05-location-relocation/04-relocation-flow.ko.md#43-target은-실행하지-않은-상태로-복원한다)이
target의 relay 수신 준비 전에 route가 ready가 되게 한다.

Session owner는 seal 설치 시점부터 설정 가능한 `SessionRelocationSealTimeout`을
적용한다. 기본값은 3,000 ms이며 server 설정으로 바꿀 수 있고, seal 설치부터 해당
binding의 command 44 도착까지의 시간에 적용한다. 그 안에 command 44가 오지
않으면 physical Session을 닫고 binding, held message와 seal state를 정리한다. Timeout과
command 44 처리는 같은 직렬 실행 구간에서 먼저 처리된 하나만 유효하다. 뒤늦은 command
44나 다른 relocation의 update는 `late_session_route_update` Warning만 기록하고
무시한다. 같은 update를 다시 받으면 state를 바꾸지 않는 no-op이다.

Seal timeout은 matching command 44 commit을 수락하는 순간 끝난다. 그 뒤의 route 적용(언어별 native
route 준비와 공개 포함)은 seal timeout의 대상이 아니다. 수락한 commit의 route 적용이 실패하면 Session
owner는 seal timeout과 같은 terminal로 physical Session을 한 번 닫고 binding, held message와 seal
state를 정리한다. Target authority는 이미 commit됐으므로 source route로 되돌리거나 source 쪽 route를
다시 준비하지 않는다.

Target은 lifecycle callback과 dispatch 개방을 기다리지 않고 command 44 commit을 제출한다
([Spot과 Actor membership §4.2](../03-spot-actor/05-spot-actor-membership.ko.md#42-다른-node의-spot으로-actor를-join하는-순서)).
제출한 뒤 dispatch를 열기 전에 그 Actor를 쓸 수 없게 되어도 이동과 binding route를 되돌리지 않는다. Physical Session과
binding은 유지하며, 그 Actor로 가는 request는 `Unavailable`로 끝난다. Target이 이미 받은 one-way는 실행하지 않고, 위의
보관한 one-way처럼 그 message의 flow에 한 번 기록한다.

Cutover와 command 44는 one-way라 response 유실 상태를 만들지 않는다. 짧은 handoff
동안의 server 간 전송은 TCP의 순서와 재전송에 의존한다. `send`는 별도 application
ACK를 추가하지 않으며, `request`는 기존 correlation, deadline과 caller retry 계약을
그대로 사용한다.

Target이 relay-ready reply가 accepted 상태가 되기 전에 명시적으로 실패하면 source가
owner다. Relocation coordinator는 durable abort와 source queue 복원을 먼저 확정한 뒤 command
44 abort를 one-way로 보낸다. Session owner는 matching seal을 해제하고 보관한 Session
message를 source route로 다시 제출하며 reply를 만들지 않는다. Relay-ready reply가 accepted 상태가 되기 전에 PREPARE나 chunk 전송의 결과가 불명확해지면 coordinator는 source `Preserve` 성공을 확인한 뒤에 같은 순서로 source queue를 복원하고 command 44 abort를 보낸다([Location runtime §9.4](../05-location-relocation/01-location-runtime.ko.md#94-relay-ready-accepted-전-취소)). Relay-ready 뒤에는 CAS 또는 cutover submit 결과만으로 source route를 열지 않는다. Source `Preserve` fence가 성공하면 coordinator는 같은 command 44 abort로 matching seal을 해제하고 보관한 message를 source route에 제출한다. Authority 판정 중 seal timeout은 기존 규칙을 따른다.

### 8.2 Control message 42·43·44

Command 42와 43은 Session seal의 설치 request와 reply를 전달한다. Command 43은 seal 설치 결과(`sealResult`)만 전달하며 Session message sequence나 high-water는 포함하지 않는다. `sealResult`는 `sealed`(1) 또는 `bindingAbsent`(2)이고, `bindingAbsent`의 판정과 처리는 §8.3이 소유한다. **Session owner가 command 42를 거부하면 command 43을 보내지 않는다.** 거부는 §4의 descriptor 부재와 §8.3의 불일치·protocol error다. Session owner는 거부를 [message flow](../06-observability/03-message-flow-tracing.ko.md)에 남기고, coordinator는 아래 "실패"의 seal 대기 deadline으로 그 participant의 실패를 확정한다. **Command 42는 seal을 설치하려고 한 번, [공통 relocation §4.2](../05-location-relocation/04-relocation-flow.ko.md#42-source는-실행을-멈추지만-message-수신은-멈추지-않는다)의 순서 확인으로 한 번 제출하고 application 수준에서 재전송하지 않는다.** 설치하려고 보낸 command 42의 command 43이 그 deadline까지 오지 않는 경우도 같은 실패이며, 재전송 주기나 별도 response 대기를 두지 않는다. 전달은 server 간 TCP의 순서와 재전송에 맡긴다.

Command 44는 target runtime의 commit 또는 relocation coordinator의 relay-ready accepted
전 abort를 전달하는 one-way control이다. **Command 44는 response 없이 한 번만 제출하고
application 수준에서 재전송하지 않는다.** Session owner의 seal timeout이 미도착 처리를
소유하므로 별도 response 대기나 재전송 주기를 두지 않는다.

`sessionRelocationRoute` commit에는
relocation identity, ActorId, ObjectGeneration, target MeshName·NodeRid, Session
identity, SessionRid와 binding generation을 넣는다. Target은 자신이 commit한 authority의
`OwnerLeaseGeneration`도 넣으며, Session owner는 이 값을 route에 보관해 이후 envelope에 싣는다. Session owner는 자신이 소유한
current Session과 binding에 필요한 값만 대조한다. 이를 적용할 때 route와 current
`ActorRef` location snapshot을 한 번에 바꾼다. Route 적용, 보관한 message 제출과 seal
해제는 모두 같은 직렬 실행 구간에서 일어나므로, **보관한 message는 seal이 풀린 뒤 도착한
message보다 먼저 target route에 제출된다.** 이 구간 안에서 셋의 실행 순서는 관찰되지
않으므로 **언어별 재량**이다. Route 갱신은 같은 ObjectGeneration에만 적용하고 rebind가
아니므로 disconnect callback을 실행하지 않는다(§3). 같은 Session에서 relocation 대상이 아닌
다른 Actor의 route와 physical connection은 바꾸지 않는다. 언어별 interface는 공개 ActorRef
조회 타입을 투영하고 route 갱신 절차는 이 절을 참조한다.

Abort에는 matching seal identity와 abort action만 넣는다. Session owner는 matching
seal만 해제하고 보관한 message를 source route로 제출한다.

Command들은 relocation을 조정하기 위한 내부 message이며 Location Store owner를
확정하는 protocol이 아니다. Target authority가 유효한지는 이미 target-only Location
Store CAS가 결정했으므로 Session owner가 Store나 Actor authority mirror를 다시
조회하지 않는다. Reserved command 45는 보내지 않으며 수락하지도 않는다. 각 command의
방향·용도·완료 방식은 §5의 command 표에 있다.

### 8.3 이미 정리된 binding에 대한 seal

§7의 disconnect 통지나 logical notification으로 binding이 이미 정리된 뒤 command 42가 도착할 수
있다. Session owner는 command 42를 아래 순서로 한 번 판정한다. 판정은 §8.1의 Session owner 한
곳에서만 하며, 조회 범위는 그 Session owner가 소유한 모든 Session이다.

1. **같은 relocation identity와 같은 `ActorId`의 결과 기록**이 있으면 아래 결과 기록 규칙으로
   처리한다. Current binding을 다시 판정하지 않는다. 같은 relocation의 다른 Actor participant는 각자의
   기록을 가진다.
2. Session owner 안에서 command 42의 `ActorId`에 대한 **current binding을 찾는다.** SessionRid나
   binding generation으로 먼저 좁히지 않는다.
   - Current binding이 없으면 **exact binding 부재**다.
   - Current binding이 있고 Session identity·SessionRid, binding generation,
     `ObjectGeneration`이 command 42와 모두 같으면(§5의 같은 lifecycle 내 바로 이전 lease generation
     수락 규칙 포함) **seal 설치**다. 그 binding에 다른 relocation
     identity의 seal이 이미 있으면 불일치다.
   - Current binding이 있으나 위 값 중 하나라도 다르면 **불일치**다. Command 42의
     `expectedOwnerLeaseGeneration`이 current binding route에 보관한 `OwnerLeaseGeneration`(§8.2)보다
     작으면 이미 끝난 relocation의 요청이므로 역시 불일치다.

| 판정 | Session owner 처리 |
|---|---|
| Seal 설치 | §8.1대로 seal을 설치하고 command 43을 `sealResult = sealed`로 반환한다. |
| Exact binding 부재 | Seal, held message, seal timeout을 만들지 않고 command 43을 `sealResult = bindingAbsent`로 반환한다. |
| 불일치 | 거부한다(§8.2, command 43 없음). 부재로 바꿔 반환하지 않는다. |

`bindingAbsent`는 seal을 설치했다는 뜻이 아니라 seal할 current binding이 없다는 뜻이다. 이 결과는
Session binding과 seal에 관한 결과만 나타내며, disconnect callback의 진행 상태를 알려 주지 않는다.

**결과 기록과 수명.** Session owner는 relocation identity와 `ActorId`를 키로 결과를 기록한다. 이 기록은
binding이나 seal이 아니며 1단계 조회에만 쓴다. 같은 키의 command 42는 원 요청의 모든 field가 같아야
하며, 다르면 protocol error로 거부한다.

- `sealed` 기록은 seal이 열려 있는 동안 같은 command 42에 `sealed`를 다시 반환한다. Seal이 command 44
  적용, abort 또는 seal timeout으로 끝나면 기록은 **닫힌 기록**이 되어 그 binding에 남는다. 한 binding은
  마지막 닫힌 기록 하나만 보관하며, 다음 seal이 설치되거나 binding이 제거되면 함께 지운다. 닫힌 기록과
  같은 command 42는 reply 없이 `late_session_relocation_seal` Warning만 남기고 무시한다. 이미 끝난
  relocation의 seal을 다시 설치하지 않는다.
- `bindingAbsent` 기록은 판정 시점부터 `SessionRelocationSealTimeout` 동안 유지한다. 기록이 사라진 뒤
  같은 command 42가 도착하면 2단계부터 다시 판정한다. 그 사이 생긴 binding은 더 큰 binding
  generation을 가지므로 command 42와 일치하지 않고, 재판정 결과는 부재 또는 불일치만 될 수 있다. Seal은
  설치되지 않는다.
- Binding이 제거되면 그 binding의 닫힌 기록도 사라진다. 그 뒤 같은 command 42는 2단계부터 다시
  판정한다. Current binding이 없으면 부재, 같은 Actor에 다른 binding이 있으면 불일치다.

**이전 relocation의 지연 요청.** 닫힌 기록을 다음 seal 설치 때 지울 수 있는 근거는 command 42의 전달
순서다. Relocation coordinator는 relocation이 terminal에 도달한 뒤 그 relocation의 command 42를 다시
보내지 않으며, 같은 Actor의 다음 relocation은 이전 relocation의 terminal 뒤에만 시작한다. 같은 source
node가 보낸 command 42가 Session owner에 도착하는 경우는 둘이다.

- 같은 pipe로 오면 보낸 순서대로 도착한다. 이전 relocation의 요청은 다음 relocation의 요청보다 먼저
  도착한다.
- 다음 relocation의 요청이 새로 선택된 pipe로 오면, Session owner의 ROUTER는 그 pipe를 선택할 때 이전
  pipe에 남은 DATA·REQUEST를 버린다([Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.ko.md)).
  다음 relocation의 요청은 선택된 뒤에만 반환되므로, 그 뒤 이전 pipe의 요청이 반환되지 않는다.

따라서 다음 relocation의 command 42가 도착한 뒤에는 같은 source node의 이전 relocation 요청이 도착하지
않는다. 다른 node가 보낸 이전 relocation 요청은
owner가 바뀌었으므로 위 `OwnerLeaseGeneration` fence로 불일치가 된다.

별도 message ACK journal이나 두 번째 binding registry를 두지 않는다.

**Coordinator 처리.** Relocation coordinator는 participant마다 처음 받은 command 43만 seal 결과로 사용한다. 같은
relocation identity의 이후 command 43은 공통 relocation §4.2의 순서 확인에만 쓴다. `bindingAbsent`를 받은 participant는 bind되지 않은
participant와 같이 다룬다. Relocation envelope의 `sessionBindings`에 넣지 않고, target은 그 Session에
command 44를 보내지 않으며, relocation은 계속 진행한다. Participant의 Actor와 Spot membership은
그대로 envelope에 들어간다. 부재 판정은 Session owner만 소유한다. Coordinator와 Actor owner는 자신이
보관한 binding 정보로 seal을 생략하거나 부재를 추측하지 않는다. `bindingAbsent` 기록에 대해 늦게
도착한 command 44는 §8.1의 `late_session_route_update` Warning만 남기고 무시한다. 이 command 44는
이후 생긴 binding이나 다른 relocation의 seal을 바꾸지 않는다.

**진행 중인 disconnect 통지.** `bindingAbsent` 시점에 그 binding의 disconnect 통지가 아직 Actor에
도착하지 않았을 수 있다. 통지의 중복 제거와 callback 최대 1회 실행은 §7의 Session owner가 binding
identity 단위로 계속 소유한다. 통지는 일반 Actor message와 같이 처리한다. Source가 capture 전에
수락했으면 saved work로 target에 옮겨지고, capture 뒤에 도착하면 Message Follow로 target에 전달된다.
Actor owner는 §7의 identity 비교로 통지를 판정한다. Coordinator는 disconnect 통지를 새로 만들거나 다시 제출하지 않는다.

**실패.** Seal 대기 deadline까지 command 43을 받지 못하면 relocation은 실패한다. Session owner의 거부(§8.2)도 이 경우다.
복원 대상은 이미 시작한 모든 participant의 capture와, command 42를 제출했고 `bindingAbsent`나 거부를 받지 않은 participant의 seal이다.
Command 43을 받지 못했어도 Session owner에 seal이 설치됐거나 bind가 끝난 뒤 설치될 수 있기 때문이다. §5의 줄에 남아 아직 제출하지
않은 그 relocation의 command 42는 제출하지 않고 뺀다.
복원 순서는 §8.1의 abort 순서를 따른다. Durable abort와 source queue 복원을 먼저 확정한 뒤 matching
command 44 abort를 보낸다
([Relocation §9](../05-location-relocation/04-relocation-flow.ko.md#9-timeout-failure와-cancellation)).

## 9. 재접속과 이동의 구분

이 둘은 겉보기에 비슷하지만 정반대로 처리한다.

| 상황 | 연결 관계 | Application이 할 일 |
|---|---|---|
| client 재접속 | 새로 만든다 | 인증과 연결을 다시 수행한다 |
| Actor가 다른 node로 이동 | 유지한다 | 없다. Runtime이 경로만 갱신한다 |

재접속은 새 session을 만들고, 이전 연결의 응답과 갱신은 새 session에 적용하지 않는다
([장애 대응과 failover 범위 「7. Store 장애」](../05-location-relocation/06-failure-failover-policy.ko.md#7-store-장애)).
재접속 시도 자체는 client 라이브러리의 몫이다.

- **이전 연결 관계를 새 session으로 옮기려 시도하지 않는다.** 이전 연결 정보를 보관했다가 새 session에 복원하면 인증을 거치지 않은 연결이
  이전 권한을 이어받을 수 있고, 정식 계약과도 어긋난다.

이동한 Actor에 연결을 유지하려면 옛 주소로 온 message를 새 owner로 넘기는 경로를
유지해야 한다([이동 중 message 연속성](../05-location-relocation/04-relocation-flow.ko.md)). 그
경로가 없으면 이동 자체는 성공해도 session이 조용히 끊긴다.

이전 owner에서 새 owner로 전환된 뒤 이전 주소로 도착한 server message는 Message Follow가
target에 전달한다.
서로 다른 connection에서 들어온 message 사이의 전역 순서는 보장하지 않는다. Physical
Session disconnect는 relocation 성공이나 실패의 증거가 아니며, Session owner process가
종료되면 connection을 다른 process로 복구하지 않고 닫는다.

## 10. 실행과 수명

같은 session의 handler turn, binding mutation, close와 relocation barrier는 session
owner가 직렬화한다. Actor에 제출한 뒤에는 Actor queue가 순서를 소유한다. Session
turn과 Actor turn을 shared lock이나 callback stack으로 합치지 않는다.

Request와 binding operation completion, binding update, relocation barrier와
disconnect cleanup은 infrastructure task에서 진행한다. Session 또는 Actor application
callback이 비동기 작업을 기다리는 동안에도 진행해야 한다. 예외는 §7의 수락한 callback 대기 하나이며,
그 대기도 해당 Session의 disconnect 통지 제출만 lifecycle deadline까지 미룬다.

Actor owner host의 Relocate는 §8의 barrier를 사용한다. Session owner host의 Relocate와
Shutdown은 신규 session·binding을 거부하고 accepted callback·reply·cleanup을
[deadline](../00-foundation/02-glossary.ko.md#deadline)까지 처리한 뒤 connection을 닫는다. Physical
connection을 다른 process로 이동하지 않는다. Shutdown이 닫는 connection의 bound Actor 정리는
§7의 disconnect 통지와 같다 — shutdown 전용 unbind 경로나 remote terminal 요구는 두지 않는다.

위 규칙의 내부 확인 조건 — 같은 연결의 두 session callback이 동시에 실행되지 않고, session
callback을 실행하는 문맥에서 Actor handler가 실행되지 않는다 — 는 white-box 불변 조건으로
확인한다.

Session application record와 ordinary control이 공유하는 host permit 규칙은
[Application job queue와 backpressure 「3. Ordinary ingress permit 순서」](../01-execution/04-application-job-queue-and-backpressure.ko.md#3-ordinary-ingress-permit-순서)가 소유한다.

## 11. 실행 engine과 lane 정책 타입

Spot, session, Actor 전달과 두 도메인 mailbox마다 직렬 실행 원시 타입을 따로 만들면
순서, admission과 ready set을 관리하는 규칙도 각 타입으로 흩어진다.

- **순서, admission과 ready set을 관리하는 실행 engine은 하나만 둔다.** 타입을 따로 만들면 [Handler turn과 execution gate](../01-execution/02-handler-turn-and-execution-gate.ko.md)의 한도 처리와 ready set 관리를 각 타입에서 다시 구현해야 한다. 그러면
  같은 문제를 여러 곳에서 고쳐야 한다.
- **적용 위치별 차이는 여러 boolean 설정이 아니라 lane 정책 타입으로 표현한다.** 세 lane이 표현해야 하는 상태는 다음과 같다.

| 자리 | 갖는 상태 | 갖지 않는 상태 |
|---|---|---|
| Spot lane | 반납 대기, 이동 봉인 | 연결 닫힘 |
| session lane | 연결 닫힘 | 반납 대기, 이동 봉인 |
| Actor 전달 lane | 없음 | 반납 대기, 이동 봉인, 연결 닫힘 |

참·거짓 두세 개로 표현하면 안 되는 이유는 조합의 대부분이 의미가 없기 때문이다.
"session에서 이동 봉인 켜짐", "Actor 전달에서 반납 대기 켜짐" 같은 조합은 존재할 수
없는 상태인데 타입이 그것을 허용하면 호출하는 쪽이 유효한 조합을 알고 있어야 한다.
봉인·반납 대기·닫힘은 각각 다른 lifecycle과 다른 전이 규칙을 가진 도메인 개념이지
기능 스위치가 아니다.

각 lane에서 유효한 상태만 표현하는 정책 타입을 공통 engine에 넘긴다. **언어별
재량** — 언어에 따라 sealed 계층이든 tagged union이든 상관없다. 판정 기준은 의미
없는 조합을 만들 수 없는가이다. 그 조건을 만족하는 한 관찰 가능한 실행 순서와 lane
상태 전이는 어떤 표현을 쓰든 같다.

내부 확인 조건은 두 가지다. 직렬 실행 원시 타입이 runtime 안에서 하나라는 것은 white-box
불변 조건으로, lane 정책 타입이 표에 없는 조합(예: session lane의 이동 봉인)을 표현할 수 없다는
것은 정적 검사로 확인한다.

이 lane 정책은
[Handler turn과 execution gate](../01-execution/02-handler-turn-and-execution-gate.ko.md)가 정의하는 queue와
execution gate의 분리, [Handler turn과 execution gate](../01-execution/02-handler-turn-and-execution-gate.ko.md)가
정의하는 ready set 관리 위에서 동작한다.

## 12. 실패와 오류

Request reply·error는 original STREAM correlation을 terminal-once로 완료한다. Request를
target Actor route에 제출한 뒤 timeout, cancellation 또는 route failure가 발생하면
target이 이미 업무를 실행했는지 확정하지 못할 수 있다. 이런 실패 뒤 request의 재제출 경계는
[Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다. Session이 닫힌 뒤 늦게 도착한 reply도 새
session이나 새 binding의 reply로 사용하지 않는다. 서로 다른 session의 request가 같은
업무 결과를 공유하는 것을 막기 위한 경계다.

| 조건 | 결과 |
|---|---|
| `ActorRef` 위치가 stale하고 Message Follow route도 없다. | `Unavailable`로 끝난다. |
| ActorRef로 지정한 Actor의 authority가 없다(생성된 적 없거나 destroy로 지워졌다). | `NotFound`로 끝난다. Route가 없는 `Unavailable`과 구분하며, 같은 ref로 다시 시도해도 성공하지 않는다([Framework API §19](../00-foundation/06-framework-api.ko.md#19-오류-kind)). |
| `ObjectGeneration`이 다르다. | `InvalidOperation`으로 끝난다. |
| Actor가 relocation pre-commit seal 상태다. | `Unavailable`로 끝난다. |
| Actor factory가 없다. | `NotFound`로 끝난다. 등록되지 않은 type이므로 재시도로 해결되지 않는다. |
| Current binding 없이 push 또는 close를 요청했다. | Session-not-bound 오류로 끝난다. Public kind는 `InvalidOperation`이다. 대상이 없는 것이 아니라 binding을 먼저 만들어야 하는 순서 문제이며, binding이 생기면 같은 호출이 성공한다. |
| Actor·owner·binding fence가 stale하다. | `Unavailable`로 끝나며 다른 대상으로 넘어가지 않는다. |
| §6의 중복 bind callback이 거부한다. | Bind admission을 `Rejected`로 끝내고 콘텐츠가 반환한 메시지를 오류에 보존한다. Binding과 연결의 처리는 §6을 따른다. |
| §6의 중복 bind callback 제한 시간이 지난다. | Incoming bind를 `DeadlineExceeded`로 끝낸다. Binding과 연결의 처리는 §6을 따른다. |

## 13. Public interface 발췌

다음 .NET 발췌는 session이 `ActorRef`를 bind하고 payload를 Actor queue로 relay하는
공개 표면을 보여주는 예시다. 다른 언어에 같은 signature를 요구하지 않으며, 정확한
.NET 계약은
[.NET STREAM session interface](../languages/dotnet/interfaces/07-stream-session.ko.md)가
정의한다.

```csharp
// session object에서 얻는다. 이 session이 가진 Actor binding 전체를 다룬다.
public interface IZLinkSessionActors
{
    // 이 session에 현재 bind된 Actor를 모두 제공한다.
    IReadOnlyCollection<IZLinkSessionActor> Bound { get; }

    // 지정한 ActorRef(ActorId + ObjectGeneration)를 이 session에 bind한다. control request 1회,
    // terminal은 route 저장 시점. 위치가 stale하면 Unavailable, generation이 다르면 InvalidOperation (§5, §12).
    ValueTask<IZLinkSessionActor> BindAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default);
    // 같은 session에 동일 binding이 있으면 그것을 반환하고, 없으면 BindAsync와 같다.
    // 다른 generation이나 directory Actor는 반환하지 않는다.
    ValueTask<IZLinkSessionActor> BindOrGetAsync(
        ActorRef actor,
        CancellationToken cancellationToken = default);

    // Global Actor directory가 아니라 현재 session의 binding만 찾는다. 없으면 null.
    IZLinkSessionActor? Find(string actorId);
}

// binding 하나. bind 때 저장한 route를 쓰며 message마다 Location Store를 조회하지 않는다.
public interface IZLinkSessionActor
{
    // bind한 ActorRef. relocation 뒤에도 ActorId·ObjectGeneration은 같다.
    ActorRef Ref { get; }
    // 원래 request 정보와 session sequence를 보존해 current Actor route로 제출한다 (command 24).
    ValueTask RelayAsync(
        ZLinkMessage payload);
    // connection이 유지된 상태에서 이 Actor 하나에 논리적 disconnect 통지를 보낸다.
    // Actor를 destroy하거나 Spot membership을 바꾸지 않는다 (§7).
    ValueTask NotifyDisconnectedAsync(
        CancellationToken cancellationToken = default);
}
```

```csharp
var boundActor = await session.Actors
    .BindAsync(actorRef, cancellationToken); // 이 incarnation과 session을 고정한다.

await boundActor.RelayAsync(
    payload); // 원래 request 정보와 session sequence를 보존해 제출한다.
```

## 14. 검증 요구

공개 표면(`EnableActorDispatch()`, bind·`BindOrGet`·relay·push·close·`NotifyDisconnected`
operation과 그 `ErrorKind`, Spot의 `OnDisconnectActorAsync(...)` 호출, Location Store provider에
도착하는 조회, client가 관찰하는 connection 상태, node 사이 wire record)만으로 다음을 확인한다.
각 항목은 contract test 하나로 이어진다. 내부 구조로만 확인할 수 있는 조건(실행 engine 하나,
lane 정책 타입, 검증 지점 하나)은 [§10](#10-실행과-수명)·[§11](#11-실행-engine과-lane-정책-타입)이
규칙과 함께 소유하며 여기 적지 않는다.

**Startup과 bind**

- `EnableActorDispatch()`는 `MeshName`을 받지 않는다. Object role 또는 Location Store가 없으면
  startup이 configuration error로 실패한다.
- Local bind와 다른 MeshNode의 bind 모두에서 `$zlink.actor.bound`가 그 slot을 싣는 첫 STREAM
  packet보다 먼저 도착하고, `$zlink.actor.unbound`가 마지막 slotted packet 뒤에 도착한다.
- 한 Session에 Actor 둘을 bind하고 하나가 신뢰 push와 deadline 안의 reply를 보낸 뒤 destroy되면, client는 그 push와 reply를 받은 뒤 그 Actor의
  `$zlink.actor.unbound`를 한 번 받는다. 연결은 끊기지 않고 다른 Actor와 계속 주고받는다. Session owner와 Actor owner가 같은
  process일 때와 다른 node일 때가 같다.
- 같은 `ActorId`를 destroy한 뒤 새로 만들어 bind했으면, 이전 binding의 늦은 command 57은 새 binding을 끝내지 않는다.
  Command 57이 유실돼도 client는 이전 slot의 `$zlink.actor.unbound`를 새 slot의 `$zlink.actor.bound`보다 먼저 받는다.
- Push와 Actor로 relay한 request의 reply가 binding의 Actor slot을 싣는다.
- Reply 생성 뒤 binding이 끝나고 terminal reply를 제출하면 `bound → unbound → Response/Error`
  순서로 관찰되며 terminal reply에는 slot이 없고 client의 같은 sequence 요청이 완료된다.
- `actor_slot`이 있는 packet의 dispatch context가 그 binding의 Actor를 가리킨다.
- 현재 binding이 아닌 slot으로 도착한 packet은 session handler에 도달하지 않는다. `Request`는
  같은 sequence의 `Error`(`InvalidOperation`)로 끝나 `zlink.dispatch_error`(`outcome=failed`, `reason=stale_target`, `action=reply_error`)로 기록되고, `Send`는
  `outcome=dropped`, `reason=stale_target`으로 기록된다.
- 두 Actor를 bind하면 서로 다른 slot을 받고, 같은 current binding을 다시 bind하면 같은 slot을
  유지하며 통지를 다시 보내지 않고, 끝난 binding의 slot을 다시 쓰지 않으며, `65535`까지 발급한
  session의 새 bind가 `InvalidOperation`으로 끝난다.
- 한 session에서 Actor 둘을 bind하면 둘 다 bind되고 각각 독립된 route와 binding token으로 relay된다.
- 위치가 stale한 `ActorRef`를 bind하면 Message Follow route가 있을 때 그 route로 한 번 relay되고,
  없으면 `Unavailable`로 끝난다. Store를 다시 읽어 재시도하지 않는다.
- `ObjectGeneration`이 다른 `ActorRef`로 bind하면 `InvalidOperation`으로 끝난다.
- Binding 없이 push 또는 close를 요청하면 `InvalidOperation`(session-not-bound)으로 끝나고, bind
  뒤 같은 호출은 성공한다.

**Relay와 reply**

- Bind 뒤 relay하면 Location Store provider에 조회가 발생하지 않고 payload가 Actor handler에
  도달한다. Spot callback을 거치지 않는다.
- 다른 MeshNode의 Actor에 bind·relay·push하면 node 사이에 command 38, bound-session tail을 포함한
  command 24, command 36 record가 각각 raw ROUTER 경로로 오간다.
- 같은 binding에 중복하거나 더 작은 Session sequence를 relay하면 Actor handler에 도달하지 않는다. `Request`는
  같은 request sequence의 `Error(InvalidOperation)`와 `zlink.dispatch_error`(`reason=stale_target`)로 끝나고,
  `Send`는 message-flow에 `outcome=dropped`, `reason=stale_target`으로 남는다. 더 큰 sequence는 수락된다.
- Actor handler가 반환한 reply는 원래 STREAM request correlation으로 정확히 한 번 완료된다.
- 다른 node의 Actor에 bind할 때 Actor가 바로 보낸 push와 close가 bind의 terminal reply보다 먼저 도착해도, client는
  `$zlink.actor.bound` 뒤에 그 push를 받고 close는 그 뒤에 수행된다. 그 bind가 실패하면 push는 client에 가지 않고
  `reason=stale_target`으로 기록되며 close는 `Unavailable`로 한 번 끝난다.
- 다른 node의 Actor가 보낸 reply(성공과 오류), 신뢰 push, close는 Actor owner가 제출한 순서대로 client에 나간다. Handler 안에서 보낸 push는
  그 reply보다 먼저, 다음 turn이나 timer가 보낸 push와 close는 그 reply 뒤에 나간다. 두 connection 가운데 어느 쪽이 늦어져도 같다.
- `boundSessionReplied`가 command 56보다 먼저 오든 나중에 오든 Request는 한 번만 끝난다. Command 56이 오지 않으면 원래 deadline으로
  끝나고, 그 뒤 온 command 56은 client에 가지 않는다.
- Message Follow로 전달된 Request의 결과와, 이전 전에 수락되어 target이 실행한 Request의 결과도 target이 보낸 push와 제출 순서대로 나간다.
- Actor가 옮겨진 직후 target이 보낸 reply·push·close는 source가 보낸 reply·push보다 먼저 나가지 않는다. Actor가 잇달아 두 번 옮겨지고 첫
  이전에서 넘겨받은 Request의 결과를 아직 기록하는 중이어도 같다.
- Actor owner가 bind를 수락한 직후 이전을 시작해 command 42가 bind의 terminal reply보다 먼저 도착해도, seal 대기 deadline 안에 bind가
  성공하고 command 43을 받으면 그 binding은 `sealed`로 함께 옮겨진다. Deadline이 먼저 지나 이전이 실패하면 Session owner는 bind를
  기다리는 중에 matching command 44 abort를 받았을 때 command 42를 버리고, bind가 먼저 성공해 seal을 설치했으면 seal timeout 전에 도착한
  matching command 44 abort로 seal을 해제한다. 두 경우 모두 physical session은 유지된다.
- Command 33을 보낸 connection이 끊겨 결과가 도착하지 않았으면, 다시 이어진 connection에서 그 결과가 뒤의 push·close보다 먼저 나간다.
- 순서 확인 command 43을 받지 못해 이전이 실패하고 matching command 44 abort가 seal timeout 전에 도착하면, source가 다시 실행하는 turn의
  record는 앞서 보낸 record 뒤에 나간다. 그 전에 seal timeout이 끝나면 physical Session이 닫히고, 그 record는 다른 Session에 가지 않는다.
- 이전으로 옮겨진 Request에서 Session owner가 `boundSessionReplied`를 받은 뒤 source host가 종료하고, 원래 deadline이나 취소보다 먼저
  command 33을 받으면, target이 실행한 결과가 client에 한 번 나간다.
- 위 순서는 Session owner와 Actor owner의 언어가 달라도 같다.
- Bind가 끝나기를 기다리는 record가 있는 동안 같은 Session의 다른 binding으로 가는 push와 reply는 기다리지 않는다.
- Request 제출 뒤 timeout·cancellation이 나도 같은 request가 다른 Actor·owner·MeshNode로 다시
  보내지지 않는다.
- Session이 닫힌 뒤 도착한 reply는 새 session이나 새 binding에 전달되지 않는다.

**Rebind와 교체**

- 이미 bind된 Actor를 새 session에서 bind하면 새 bind는 이전 session의 callback·종료를 기다리지
  않고 완료되고, 이후 push는 새 session으로만 온다.
- 교체 뒤 이전 session의 relay는 거부되고 current binding은 바뀌지 않는다.
- 교체 callback이 terminal이 되면 `100 ms` 뒤 이전 connection이 닫힌다. Outbound queue가 먼저
  비어도 더 빨리 닫히지 않는다.
- 같은 session이 current binding을 다시 bind하면 idempotent 성공으로 끝나고 교체 callback도
  connection 종료도 일어나지 않는다.
- 이전 연결로 늦게 도착한 응답은 현재 connection에 적용되지 않는다.

**Disconnect**

- Actor 둘을 bind한 connection을 끊으면 각 Actor의 current Spot에서 `OnDisconnectActorAsync(...)`가
  정확히 한 번 호출되고, 한 Actor의 callback이 실패해도 다른 Actor는 통지받는다.
- `NotifyDisconnected`와 physical disconnect가 경쟁해도 같은 binding에 대한 callback은 최대 한
  번이다.
- Disconnect 통지 뒤에도 Actor는 destroy되지 않고 Spot membership도 그대로다.
- Actor가 reply를 반환한 뒤 다음 handler 순서에서 close를 요청하면 client는 그 reply를 받은 뒤 연결 종료를
  관찰한다. push 뒤 close도 같다.
- Client가 재접속하면 이전 binding이 복원되지 않고 새 bind가 필요하다.
- 수락한 callback이 relay를 두 번 제출하고 끝나기 전에 연결이 끊겨도 Actor는 두 relay를 모두 처리한 뒤
  disconnect 통지를 한 번 받는다. Callback이 끝나지 않으면 Session owner는 lifecycle deadline에 통지를
  제출한다.
- 한 Session의 callback이 끝나지 않아도 다른 Session의 disconnect 통지는 기다리지 않고 제출된다.
- Session owner와 Actor owner가 다른 언어여도 disconnect 통지는 §7의 본문 형식으로 같은 binding
  identity를 전하며, Actor owner는 같은 binding이면 callback을 실행하고 다른 current binding이 있으면
  통지를 버린다.

**Actor relocation**

- Bound Actor를 다른 node로 relocation하면 client connection은 유지되고, commit 뒤 relay가
  target에서 처리되며, bound-session의 current Actor location snapshot이 target으로 바뀐다.
  `ActorId`·`ObjectGeneration`은 같다.
- Relocation 중 client가 relay한 message는 수락 시점에 따라 saved work 또는 ingress hold에 포함되어
  target에서 처리된다. 유실되거나 두 번 처리되지 않는다.
- Command 44가 `SessionRelocationSealTimeout`(기본 3,000 ms) 안에 오지 않으면 physical session이
  닫히고 그 binding의 held message는 전달되지 않는다.
- Timeout 뒤 또는 중복으로 온 command 44는 route를 다시 바꾸지 않고 Warning만 남긴다.
- Target의 `OnJoinedActor`나 Join completion callback이 아직 끝나지 않았어도 Session owner의 route는 target으로 바뀐다. 그 뒤 Session에서
  보낸 message는 callback이 끝나 dispatch가 열린 뒤, 이동할 때 옮긴 작업 다음에 한 번 실행된다. `SpotWide`·`PerActor` User Spot
  이동과 host `Relocate`에서도 route 갱신은 dispatch 개방을 기다리지 않는다.
- Route가 바뀐 뒤 dispatch를 열기 전에 target Actor를 쓸 수 없게 되면 client connection은 유지되고 그 Actor로 보낸 request는
  `Unavailable`로 끝난다.
- Actor relocation으로 binding이 seal된 동안 current binding 판정을 통과한 Actor→Session push는 route update나
  seal 해제를 기다리지 않고 STREAM session에 제출된다.
- Relay-ready 전에 target이 명시적으로 실패하면 held message가 source route로 처리되고 connection은
  유지된다.
- Relay-ready 뒤 source route 재개는 공통 relocation §4.4의 source `Preserve` fence 결과를 따른다. Fence 판정 중 seal timeout은 기존대로 처리한다.
- Disconnect로 이미 정리된 binding을 seal하려 하면 command 43이 `bindingAbsent`로 끝나고, relocation은
  그 Session 없이 진행된다. Session owner는 seal을 설치하지 않는다.
- Wire에서 command 43에는 sequence·high-water가 없고, command 44에는 응답이 없으며, command 45는
  오가지 않는다.

---

[Session 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 01. STREAM 서버 session](01-stream-session.ko.md)
