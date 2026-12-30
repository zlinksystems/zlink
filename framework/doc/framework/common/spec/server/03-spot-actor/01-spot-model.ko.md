---
title: "Spot 모델 — Entry, User, Instance"
---

# Spot 모델 — Entry, User, Instance

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Spot 메시징](02-spot-messaging.ko.md)

> Entry Spot, User Spot과 Instance Spot의 공통점과 차이점을 정의한다. 세 종류 모두
> 주소와 상태를 가지고 순서대로 callback을 실행하는 [Spot](../00-foundation/02-glossary.ko.md#spot)이지만
> 생성 목적, Actor가 현재 어느 Entry Spot 또는 User Spot에 속하는지 나타내는 관계인
> [Actor membership](../00-foundation/02-glossary.ko.md#actor-membership), 종료와 relocation 계약이 서로
> 다르다.

## 1. Spot 모델 개요

이 문서는 "어떤 Spot 종류를 사용해야 하는가?"와 "Entry Spot이 어떤 역할을 하는가?"에
답한다.

여러 node가 참여하는 연결 topology에서 message를 보내거나 받는 runtime node를
[MeshNode](../00-foundation/02-glossary.ko.md#meshnode)라 한다. 다음 계약은 다른 문서가 소유한다.

- Message 전달 방법: [Spot 메시징](02-spot-messaging.ko.md)
- Gate·turn·Yield·Actor claim: [실행 계약 §2·§3](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)
- Actor callback의 정확한 순서: [Spot과 Actor membership](05-spot-actor-membership.ko.md)
- Entry Spot ID의 발급·형식·충돌 규칙, Object role과 factory 등록: [MeshNode](03-mesh-node.ko.md)
- User·Instance Spot의 생성과 주소 계약: [Spot 주소 메시징](06-spot-address-messaging.ko.md)

## 2. 세 Spot은 준비되는 시점과 목적이 다르다

```mermaid
flowchart LR
    Server["Object Server startup"] -->|"등록한 Entry Spot 초기화"| Entry["Entry Spot<br/>Actor의 기본 membership"]
    Manager["Application manager call"] -->|"Create 또는 GetOrCreate"| User["User Spot<br/>Application이 관리하는 Actor container"]
    Message["Instance intent를 가진 첫 message"] -->|"대상이 Missing이면 준비"| Instance["Instance Spot<br/>Actor가 없는 message 처리 단위"]
```

Entry Spot은 Object Server와 함께 준비된다. User Spot은 application이 manager로
명시적으로 만들며, Instance Spot은 별도 create operation 없이 첫 direct message가
필요할 때 준비된다.

## 3. 공통점과 차이점

| 구분 | Entry Spot | User Spot | Instance Spot |
|---|---|---|---|
| 주된 목적 | 해당 Object Server에 배치된 Actor의 초기·기본 membership을 관리한다. | Application이 명시적으로 만드는 Spot이며 Actor membership을 관리할 수 있다. | Actor 없이 direct message와 timer를 처리한다. |
| 등록·생성 | Object Server builder에 Spot 구현 type을 등록하고 startup에서 초기화한다. | 배포 version이나 실행 node가 바뀌어도 같은 종류의 Spot임을 식별하는 고정 이름인 [Stable type](../00-foundation/02-glossary.ko.md#stable-type)의 factory를 등록하고 manager `Create`·`GetOrCreate`로 만든다. | Stable type의 factory를 등록하고, target이 없을 때 새 Instance Spot을 준비해도 된다는 caller의 명시적 선택인 [Instance intent](../00-foundation/02-glossary.ko.md#instance-intent)를 가진 첫 direct call로 준비한다. |
| Spot을 식별하는 전역 논리 주소인 [Spot ID](../00-foundation/02-glossary.ko.md#spot-id) | Framework가 발급한다. 형식과 충돌 처리 규칙은 [MeshNode](03-mesh-node.ko.md)가 정의한다. | `Create`는 Framework가 발급하고 `GetOrCreate`는 caller가 지정한다. | Caller가 direct message의 target Spot ID를 지정한다. |
| Stable type 입력 | 별도 stable-type 문자열을 등록하지 않는다. | UTF-8 1..255 byte stable type이 필수다. | UTF-8 1..255 byte stable type을 사용한다. Missing activation에서는 명시하거나 유일한 등록 type을 선택한다. |
| Actor membership | 지원한다. Actor 생성의 initial membership이며 `JoinEntrySpot`의 대상이다. | 지원한다. Actor가 `JoinSpot`과 leave로 membership을 변경할 수 있다. | 지원하지 않는다. |
| Direct packet | 지원한다. | 지원한다. | 지원한다. |
| Timer와 outbound call | 지원한다. | 지원한다. | 지원한다. |
| 기본 실행 mode | Entry 고정 — 실행 계약 §2 참조 | `SpotWide` — 실행 계약 §2 참조 | Instance 고정 — 실행 계약 §2 참조 |
| Optional 실행 방식 | 제공하지 않는다. | Factory 등록에서 `PerActor`를 선택할 수 있다. | 제공하지 않는다. |
| Relocation 경계 | Actor별 current turn 경계를 사용한다. | `SpotWide`는 기본적으로 임의의 안전한 turn 경계를 사용하고, 선택적으로 application이 알린 경계만 사용할 수 있다. `PerActor`는 Actor별 current turn 경계를 사용한다. | 현재 Spot turn 경계를 사용한다. |
| ChannelName과 topic으로 같은 Channel의 여러 Spot에 message 하나를 전달하는 [Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast) subscription | 지원한다. | 지원한다. | 지원하지 않는다. |
| Application의 명시적 close | Entry Spot context와 manager에 close operation을 제공하지 않는다. | 지정한 `SpotRef`를 manager `Close`에 전달하거나 local context에서 닫는다. | 자신의 handler나 timer context에서 닫는다. |
| Relocation | Entry Spot 자체는 이동하지 않는다. Actor를 독립된 relocation unit으로 옮긴다. | `SpotWide`는 Spot과 member Actor 전체를 한 번에 옮긴다. `PerActor`는 Spot state를 옮기지 않고 Actor를 독립적으로 옮긴다. | Actor가 없는 Spot 하나를 relocation unit으로 이동한다. |
| Host shutdown | Accepted turn을 정리한 뒤 `HostShutdown` reason으로 `OnClosing`을 호출한다. | 같은 shutdown closing 계약을 적용한다. | 같은 shutdown closing 계약을 적용한다. |
| .NET 구현 type | `IZLinkEntrySpot`, Actor type을 지정하면 `IZLinkEntrySpot<TActor>` | `IZLinkSpot`, Actor type을 지정하면 `IZLinkSpot<TActor>` | `IZLinkInstanceSpot` |

Host relocation의 공통 단계와 Spot 종류별 sequence diagram은
[Graceful drain과 handoff §8](../05-location-relocation/05-host-relocation-flow.ko.md#9-unit-하나를-이전하는-순서--04를-따른다)이
정의한다.

Framework는 작업의 대상에 따라 실행을 기다릴 queue를 정한다. 세 종류의 Spot에
전달된 direct packet과 timer callback은
[Spot application queue](../00-foundation/02-glossary.ko.md#spot-application-queue)에 넣는다.
Actor에 전달된 업무 payload는 Spot queue를 거치지 않고 해당 Actor의 queue에
바로 넣는다.

### 3.1 Relocation 중에는 temporary queue를 먼저 확인한다

일반 dispatch는 기존처럼, 생성·초기화와, 각 Spot의 현재 owner와 상태를 여러 node가 함께
확인할 수 있도록 보관하는 저장소인 [Location Store](../00-foundation/02-glossary.ko.md#location-store)
기록이 끝나 message를 받을 수 있는 상태인 [Ready](../00-foundation/02-glossary.ko.md#ready) Actor나
Spot의 execution queue를 찾아 message를 넣는다.
Target runtime이 Restore 요청을 받으면 다음 packet을 dispatch하기 전에
[relocation temporary queue](../00-foundation/02-glossary.ko.md#relocation-temporary-queue)를 등록한다. 이후
Actor나 Spot message의 dispatch 순서는 다음과 같다.

1. Object 종류, ID와, 같은 논리 ID의 서로 다른 incarnation을 구분하는 번호인
   [`ObjectGeneration`](../00-foundation/02-glossary.ko.md#objectgeneration)을 검사한다.
2. 같은 `RelocationId`와 target attempt에 등록된 temporary queue가 있는지 확인한다.
3. 있으면 실제 application instance를 찾지 않고 temporary queue에 넣는다.
4. 없으면 기존 object lookup과 execution queue 경로를 사용한다.

Temporary queue에는 source ingress hold에서 relay한 message와 owner 변경 전후 target에
도착한 message가 함께 들어갈 수 있다. Target은 temporary queue의 application payload를
실행하지 않는다. Actor나 Spot 생성, state Restore, owner 변경과 필요한 lifecycle callback이
끝난 뒤 다음 순서로 실제 execution queue에 옮긴다.

```text
+----------------------------------------------------------------------+
| Target object queue                                                  |
|                                                                      |
| Restored work -> Temporary queue work -> New direct work             |
+----------------------------------------------------------------------+
```

이 전환은 dispatch와 atomic하게 처리한다. 전환 전에 temporary queue가 수락한 message를 실제
queue에 모두 넣은 뒤 temporary queue 등록을 제거한다. 동시에 들어온 message는 temporary
queue와 실제 queue 중 정확히 한 곳에만 들어간다. 실제 queue는 이 전환이 끝나기 전에
application handler를 실행하지 않는다.

저장했다가 복원한 기존 작업은 temporary queue의 message보다 먼저 처리한다. Temporary queue
안에서는 target dispatcher가 message를 수락한 순서를 유지한다. 서로 다른 network route에서
동시에 들어온 message 사이에 별도의 전역 순서를 만들지는 않는다.

`SpotWide` User Spot relocation에서는 Spot과 모든 member Actor를 같은 relocation group으로
등록한다. Temporary queue의 각 record는 실제 target Spot 또는 Actor identity를 보존한다.
복원이 끝나면 Spot message는 Spot queue, Actor message는 해당 Actor queue로 나눠 넣으며 각
target 안의 수신 순서를 유지한다. `PerActor`에서는 Spot과 Actor relocation을 독립적으로
등록하므로 이동하지 않는 Actor의 기존 dispatch를 막지 않는다.

같은 Restore 요청을 다시 받으면 기존 temporary queue와 Restore 진행 상태를 사용한다. 이전
target attempt나 다른 `ObjectGeneration`의 queue에는 message를 넣지 않는다. Relay-ready reply가
accepted 상태가 되기 전 명시적 abort에서만 target temporary queue를 실행하지 않고 폐기하며
source가 보관한 작업을 원래 queue로 되돌린다. 그 뒤 source 재개와 target staging 정리는 [공통 relocation §4.4](../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 authority 판정을 따른다. owner commit 뒤에는 같은 target process가 실행 중일 때만 temporary queue를 실제
queue로 옮긴다. Target process가 종료되면 다른 runtime이 이 작업을 자동으로 이어받지 않는다.

Queue와 gate의 관계는 [실행 계약 §2](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)를 따른다.
`Yield`의 call별 제공 범위는 [§16](../01-execution/02-handler-turn-and-execution-gate.ko.md#yield-call-eligibility)이 소유한다.

Entry Spot과 `PerActor` User Spot은 relocation에서도 같은 Actor 단위 모델을 사용한다.
Spot instance는 handler와 dependency를 제공하는 실행 shell이며 relocation 후 유지할
application state를 소유하지 않는다. Actor state, Actor queue와 Actor timer만 Actor
단위로 이전한다. 여러 Actor가 공유해야 하는 state는 application이 Redis, database
또는 별도 state service처럼 node 밖의 저장소에서 관리한다.

Spot handler는 Spot activation scope에서, Actor handler는 Actor activation scope에서
각각 한 번 만들어 재사용한다. Entry Spot과 `PerActor` User Spot의 서로 다른 Actor는
handler instance나 scoped dependency를 공유하지 않는다. 정확한 생성·정리와 relocation
규칙은 [Framework API의 handler 수명](../00-foundation/06-framework-api.ko.md#11-handler-실행-객체와-dependency-수명)을
따른다.

`SpotWide` User Spot은 이 제한을 받지 않는다. Spot과 member Actor가 하나의
relocation aggregate이므로 Spot field와 Spot timer를 Spot relocation adapter로
함께 이전할 수 있다.

### 3.2 Spot 종류별 lifecycle callback

다음 표의 callback 이름은 .NET 표기를 사용한다. 다른 언어는 이름과 비동기 표현이
다를 수 있지만 호출 조건과 순서는 같다. `Configure`는 비동기 lifecycle callback이
아니라 handler를 등록하는 구성 단계이지만, Spot instance가 준비되는 순서를
함께 이해할 수 있도록 표에 포함했다.

| Callback | Entry Spot | User Spot | Instance Spot | 호출 목적 |
|---|---:|---:|---:|---|
| `Configure` | O | O | O | 해당 Spot instance가 사용할 handler를 등록한다. |
| `OnCreateAsync` | X | O | X | Manager가 새 User Spot을 만들 때 creation request를 확인하고 생성 수락 여부와 optional reply를 반환한다. 기존 User Spot을 찾은 `Existing` 결과에서는 호출하지 않는다. |
| `OnInitializeAsync` | O | O | O | 생성된 Spot instance의 application 초기화를 완료한다. Instance Spot은 `OnCreateAsync` 없이 이 callback을 사용한다. |
| `OnClosingAsync` | O | O | O | 아직 유효한 local Spot instance가 종료되기 전에 application resource를 정리한다. 호출 조건은 §3.4에서 구분한다. |
| `OnActorJoinAsync` | X | O¹ | X | 이미 존재하는 Actor가 User Spot으로 이동하려 할 때 target User Spot이 요청을 승인하거나 거부한다. Entry Spot 복귀는 기본 membership이므로 admission callback을 사용하지 않는다. |
| `OnJoinedActorAsync` | O¹ | O¹ | X | 일반 join의 membership commit이 끝났음을 target Spot에 알린다. Actor 최초 생성과 maintenance 복원에서는 호출하지 않는다. |
| `OnLeaveActorAsync` | O¹ | O¹ | X | membership commit 뒤 Actor가 빠져나간 source Spot에 알린다. Actor 소멸을 뜻하지 않는다. |
| `OnDisconnectActorAsync` | O¹ | O¹ | X | 해당 Spot에 속한 Actor의 연결 단절을 알린다. |
| `OnCreateActorAsync` | O¹ | X | X | 새 Actor의 initial Entry Spot membership을 승인하거나 거절하고 optional reply를 반환한다. 일반 join callback과 구분한다. |

¹ Actor type을 지정해 Actor membership을 지원하는 Entry Spot 또는 User Spot에만
적용한다.

### 3.3 Actor membership callback은 source와 target에서 나누어 실행한다

Entry Spot과 User Spot은 서로 다른 Spot instance다. 두 종류가 같은 Actor membership
interface를 구현하더라도 callback은 이동 전 Spot과 이동 후 Spot에서 각각 실행한다.

Application이 User Spot으로 보내는 join에서는 target User Spot이
`OnActorJoinAsync`로 이동을 승인한다. Entry Spot 복귀는 별도 admission 없이
membership을 commit한다. 두 경우 모두 commit 뒤 target의 `OnJoinedActorAsync`와
source의 `OnLeaveActorAsync`를 실행한다. 따라서 User Spot에 있던 Actor가 Entry
Spot으로 돌아가더라도 Entry Spot의 `OnCreateActorAsync`와 `OnActorJoinAsync`를
호출하지 않는다. Entry Spot과 User Spot 사이의 양방향 callback 비교와 정확한
commit 순서는
[Spot과 Actor membership §4](05-spot-actor-membership.ko.md)가
정의한다.

### 3.4 Spot instance가 종료될 때 호출하는 callback

`OnClosingAsync`는 Actor별 callback이 아니라 Entry·User·Instance Spot instance의
terminal lifecycle callback이다. Framework는 callback을 실행할 때 종료 이유와
absolute deadline을 전달한다.

| 값 | 종료 이유 | Entry Spot | User Spot | Instance Spot | 호출 조건 |
|---:|---|---:|---:|---:|---|
| 0 | `ExplicitClose` | X | O | O | Application이 User·Instance Spot close를 시작하고 해당 local instance를 정상적으로 정리할 때 호출한다. |
| 1 | `HostShutdown` | O | O | O | Relocation 없이 host가 local Spot을 정리할 때 호출한다. |
| 2 | `RelocationOut` | X | O | O | User·Instance Spot owner를 target으로 commit한 뒤 source local instance를 정리할 때 호출한다. |
| 3 | `IdleEvicted` | X | X | O | Instance Spot이 사용하지 않고 남아 있는 시간 기준을 넘겨 local instance를 내릴 때 호출한다. |

`RelocationOut`의 deadline은 Framework가 callback을 호출하는 시각에 source host의 기본 request timeout을
더한 값이다. 이동 operation의 deadline을 이어 쓰지 않으므로, 이동이 그 deadline 뒤에 확정돼도 callback을
호출한다. Host가 `Draining`이고 stop deadline이 더 이르면 stop deadline을 쓴다.

<a id="closing-waits-for-workers"></a>
**`OnClosingAsync`는 그 Spot의 worker 작업이 모두 끝난 뒤에 호출한다.** 종료 이유와 상관없다. Worker를 부른 쪽이 timeout이나
취소로 먼저 돌아와도 worker 작업은 계속 실행될 수 있다. 그 전에 callback을 호출하면 작업이 사용 중인 resource를 callback이
정리하게 된다. 기다리는 대상은 그 Spot의 context와 그 Spot에 속한 Actor의 context에서 맡긴 CPU·I/O worker 작업이다.

- Runtime이 받은 작업은 끝날 때까지 미완료 작업으로 센다. 실행 차례를 기다리는 작업과 부른 쪽이 완료를 기다리지 않는 작업도 센다.
  시작하기 전에 timeout이나 취소로 끝이 정해진 작업은 그때 끝난 것이다. 시작한 작업은 본문이 실제로 돌아와야 끝난 것이다.
- Actor가 맡긴 작업은 받은 시점에 그 Actor가 속한 local Spot instance가 기다린다. 그 뒤 Actor가 이동하거나 떠나도 바뀌지 않는다.
- Framework는 이 대기에 상한을 두지 않고, 기다린다는 이유로 작업에 취소를 요청하지도 않는다. 끝나지 않는 작업이 있으면 그 Spot은
  닫히지 않는다. 다른 Spot의 종료는 늦추지 않는다.
- 이 대기에 쓴 시간은 callback에 전달하는 deadline을 줄이지 않는다. Callback을 호출할 때 deadline을 정한다.
- Host `Shutdown`이 시작된 뒤에는 이 대기가 먼저 시작했는지와 상관없이 deadline과 취소 요청이
  [Host relocation §14](../05-location-relocation/05-host-relocation-flow.ko.md#shutdown-after-deadline)를 따른다. 기다리는 동안
  shutdown deadline이 지나면 callback에 이미 만료된 값을 전달한다.
- Callback이 시작한 worker 작업은 이 대기에 들지 않는다.

User Spot에 Actor membership이 남아 있어 explicit close가 `false`로 끝나면
`OnClosingAsync`를 호출하지 않는다. Standalone Actor만 다른 Entry Spot으로 이동하는
작업도 Entry Spot instance를 닫지 않으므로 Entry Spot의 `OnClosingAsync`를 호출하지
않는다. Host shutdown에서는 Actor membership과 local Spot instance가 아직 유효한
상태에서 callback을 실행하고, callback이 끝난 뒤 scope와 authority를 정리한다.

**`Ready`로 확정되지 못한 User·Instance Spot에는 `OnClosingAsync`를 호출하지 않는다.** 생성이나 활성화가
실패·취소되거나 host 종료로 거절돼 instance를 버리는 경우이며, `OnInitializeAsync`가 이미 끝났어도 같다.
이동이 확정되기 전에 폐기한 target instance에도 이 규칙을 적용한다.
위 표의 종료 이유는 `Ready`였던 Spot을 닫는 경우만 나타낸다. Framework는 버리는 instance의 scope와
local resource를 정리한다.

## 4. Entry Spot

### 4.1 Object Server의 Actor 진입점

Entry Spot은 Object Server role을 가진 MeshNode에 등록한다. Framework는 startup에서
Entry Spot ID를 발급하고 instance를 초기화한다. Initialization이 끝나기 전에는
descriptor와 resolver에 Entry Spot을 공개하지 않는다. Entry Spot ID의 발급 규칙,
형식과 충돌 처리는 [MeshNode](03-mesh-node.ko.md)가 소유한다.

Actor를 새로 만들면 Framework가 선택한 owner MeshNode의 Entry Spot이 initial
membership을 처리한다. Actor 생성과 initial Entry Spot membership은 같은
[Ready](../00-foundation/02-glossary.ko.md#ready) barrier 안에서 완료한다. Actor가 Entry Spot에
속하더라도 업무 message는 Entry Spot callback을 경유하지 않고 Actor queue로
전달한다.

### 4.2 Entry Spot의 Actor lifecycle

Actor type을 지정한 Entry Spot은 다음 세 상황을 구분한다.

| 상황 | Target Entry Spot | Source Spot |
|---|---|---|
| 새 Actor의 initial membership | `OnCreateActorAsync`로 승인·거절 → 승인 시 membership·Ready commit | 없음 |
| Application이 요청한 일반 `JoinEntrySpot` | Admission callback 없이 membership commit → `OnJoinedActorAsync` | Commit 뒤 source Entry Spot 또는 User Spot의 `OnLeaveActorAsync` |
| Host maintenance의 standalone Actor relocation | Application membership callback을 호출하지 않는다. | Application membership callback을 호출하지 않는다. |

`OnCreateActorAsync`는 새 Actor를 처음 Entry Spot에 배치할 때만 사용하며 생성 승인
여부와 optional reply를 반환한다. 거절하면 staging Actor와 reservation을 정리하고
Ready로 공개하지 않는다. 이미 존재하는 Actor가 User Spot에서 돌아오거나 다른 Entry
Spot에서 application join으로 이동하는 경우에는 `OnCreateActorAsync`와
`OnActorJoinAsync`를 호출하지 않는다.

Host `Relocate`가 standalone Actor를 다른 node의 Entry Spot으로 옮기는 작업은
application이 요청한 membership 변경이 아니다. Framework는 target에서 Actor
state를 복원하고 Actor owner와 target Entry Spot membership을 commit하지만 target의
`OnJoinedActorAsync`나 source의 `OnLeaveActorAsync`를 호출하지 않는다. Relocation
전용 application callback도 제공하지 않는다.

Target에서 Actor state와 queue를 복원하고 owner·membership을 commit하면 Target Actor가
queue 병합, regular route 전환과 lifecycle을 끝낸 뒤 message를 처리하기 시작한다. 이 Actor가
Session에 bind되어 있으면 target runtime은 regular route로 전환한 뒤 lifecycle을 기다리지 않고 command 44
`sessionRelocationRoute` commit을 one-way로 보내 Session owner가 보관한 해당 Actor의 현재 전달 경로인 binding route를 target owner로
갱신한다. Route switch와 함께
bound-session accessor가 반환하는 current Actor location snapshot도 같은
ActorId·ObjectGeneration을 유지한 채 target의, 하나의 물리 연결 그룹을 식별하는 이름인
[MeshName](../00-foundation/02-glossary.ko.md#meshname)·NodeRid로 갱신한다. 같은 Session에 bind된
relocation 대상에 포함되지 않은 다른 Actor의 route와 physical STREAM connection은 바꾸지 않는다.
Session owner는 Session·binding·Actor generation이 일치하는지와 relocation identity를 확인하고 held
message를 target route로 제출한 뒤 matching seal을 해제한다. 적용 reply는 없으며 그 command
44가 `SessionRelocationSealTimeout` 안에 없으면 physical Session과 관련 state를 정리한다. Target
Actor는 command 44 적용 reply 없이 message를 처리하며 이전 route의 message는, Actor나 Spot이
다른 MeshNode로 옮겨진 뒤에도 이전 owner에 도착한 message를 새 owner에게 대신 전달하는
[Message Follow](../00-foundation/02-glossary.ko.md#message-follow) route가 전달한다. Route 갱신은 같은
`ObjectGeneration`에만 적용하며, application은 relocation을 알기 위해 rebind하지 않는다. 새
incarnation은 application이 명시적으로 다시 bind해야 한다.

Application은 relocation 사실을 Entry Spot lifecycle callback으로 추적하지 않는다.

### 4.3 Entry Spot 자체는 이동하지 않는다

Entry Spot은 해당 Object Server lifecycle에 속하므로 relocation participant가
아니다. Host `Relocate`에서는 Entry Spot에 속한 Actor를 target node의 Entry Spot으로
옮기지만 source Entry Spot instance 자체를 옮기지는 않는다. Target Entry Spot은
target Object Server startup에서 Framework가 새 RID와 lifecycle로 준비한다.

Standalone Actor 이동은 Entry Spot을 닫는 작업이 아니므로 Entry Spot의
`OnClosing`을 호출하지 않는다. Host가 relocation 없이 shutdown될 때는 accepted
handler와 timer turn을 정리한 뒤 local Entry Spot에 `HostShutdown` closing
context를 전달한다.

## 5. User Spot

User Spot은 application이 stable type의 factory를 등록하고 manager를 사용해
명시적으로 만든다.

- `Create`는 caller가 stable type을 지정하고 Framework가 global Spot ID를 만든다.
- `GetOrCreate`는 caller가 global Spot ID와 stable type을 모두 지정한다.
- Actor membership을 지원하는 User Spot은 join·joined·leave·disconnect control을
  자신의 Spot queue에서 다른 callback과 직렬화한다.
- Current Actor membership이 하나라도 남아 있으면 public close는 `false`로 끝나며
  Framework가 member Actor를 숨겨서 이동하거나 제거하지 않는다.
- `SpotWide` relocation은 User Spot과 seal 시점의 member Actor를 하나의 aggregate로
  사전 점검하고 commit한다.
- `PerActor` relocation은 target에 stateless Spot shell을 준비하고 Spot authority를
  먼저 옮긴 뒤 member Actor를 독립된 unit으로 옮긴다.

User Spot의 기본 [execution mode](../00-foundation/02-glossary.ko.md#user-spot-execution-mode)는
`SpotWide`다. 등록된 stable type에 맞는 Spot instance를 만드는 application 코드인
[Factory](../00-foundation/02-glossary.ko.md#factory)를 등록할 때 `PerActor`를 선택할 수 있다.
Mode는 MeshNode lifecycle 시작 전에 고정하고 실행 중에는 바꾸지 않는다.
Mode별 gate와 Yield는 [실행 계약 §2·§3](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)을 따른다.

### 5.1 SpotWide relocation 경계

[`Spot relocation coordination mode`](../00-foundation/02-glossary.ko.md#spot-relocation-coordination-mode)의
기본값은 `FrameworkManaged`다. 이 mode에서는 Framework가 현재 turn이 끝난 안전한
경계를 선택하므로 application이 별도 준비 신호를 보내지 않는다.

Round·match가 끝난 뒤에만 이동할 수 있는 Spot은 factory 등록에서
`ApplicationSignaled`를 선택한다. Application은 안전한 turn에서
`RelocationReady().Defer()`를 등록하고 handler를 끝낸다. `Defer()` 뒤 일반
Framework operation을 같은 turn에서 시작하면 `InvalidOperation`이다.

Framework는 등록한 경계 뒤 일반 application job을 잠시 보류하고 다음 중 하나를
처리한다.

| 조건 | 처리 owner | Completion outcome |
|---|---|---|
| 사용할 relocation이 없음 | 현재 owner | `Continued` |
| Relocation이 relay-ready accepted 전에 취소됨 | 복원한 source owner | `Continued` |
| Relocation이 완료됨 | target owner | `Relocated` |

Framework는 표의 처리 owner에서 `OnRelocationReadyCompleted`를 다음 application job보다
먼저 호출한다. `Relocated`이면 target이 queue 병합과 regular route 전환을 끝내고 dispatch를
열기 전에 호출하며, `Continued`이면 source가 다음 job 전에 호출한다. Callback이 완료되면 보류한
message와 timer를 다시 처리한다. Application은 다음 round를 이 callback에서 시작할 수 있다.

**닫히기 시작한 Spot에 남은 등록은 callback 없이 끝낸다.** 다음 application job이 없기 때문이다. Relocation이 완료되어 물러나는
source도 같다. 이때 `Relocated`는 target만 알린다. 닫기보다 먼저 `Continued`로 정해진 등록은 닫기 전에 callback을 호출한다.

Callback은 Spot interface의 기본 no-op 구현이다. `ApplicationSignaled`를 선택해도
override를 강제하지 않는다. 정상 실행에서는 readiness 등록마다 logical completion
하나를 만든다. Callback 실행 중 process가 종료되면 완료를 확인할 수 없으므로
recovery에서 같은 completion을 다시 호출할 수 있다. Override는 retry-safe해야 한다.

`FrameworkManaged`, `PerActor`, Entry Spot 또는 Instance Spot에서
`RelocationReady().Defer()`를 호출하면 queue mutation 전에
`InvalidOperation`으로 실패하고 completion callback을 호출하지 않는다.

Creation request, placement, `SpotRef`와 close의 generation 일치 검사는
[Spot 주소 메시징](06-spot-address-messaging.ko.md)이 정의한다.

### 5.2 User Spot lifecycle

새 User Spot은 factory가 instance를 만든 뒤 `Configure`, `OnCreateAsync`와
`OnInitializeAsync`를 거쳐 Ready 상태가 된다. `OnCreateAsync`는 creation request를
검사하고 생성 수락 여부와 optional reply를 반환한다. 같은 stable type의 Ready User
Spot을 찾아 `Existing`으로 끝난 `GetOrCreate`에서는 factory와 `OnCreateAsync`를
실행하지 않는다.

Actor membership을 지원하는 User Spot은 일반 join에서 target이면
`OnActorJoinAsync`와 `OnJoinedActorAsync`를 실행하고, source이면 commit 뒤
`OnLeaveActorAsync`를 실행한다. Actor 연결 단절은 `OnDisconnectActorAsync`로
알린다. 이 callback들은 User Spot의 선택한 execution mode에 따라 Spot lifecycle
lane에서 실행한다.

`SpotWide` User Spot을 다른 node로 relocation할 때는 Spot과 member Actor의 logical
membership을 그대로 유지한다. 따라서 member Actor에 대해 Entry Spot 또는 User
Spot의 `OnActorJoinAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`를 호출하지
않는다. Source User Spot instance를 정리할 때는 `RelocationOut` 이유로
`OnClosingAsync`를 호출한다.

Relocation target에서 User Spot instance를 다시 만들 때는 factory가 instance를 만든 뒤
`Configure`와 `OnInitializeAsync`를 실행한다. Creation request가 없으므로 `OnCreateAsync`는
실행하지 않는다. `OnInitializeAsync`는 target admission seal이 외부 ingress를 막고 있는 동안
실행하며, 이 callback이 끝나야 target이 Ready가 된다. Callback이 예외로 끝났을 때의 처리는
[공통 relocation §4.6](../05-location-relocation/04-relocation-flow.ko.md#46-target은-기존-작업부터-점진적으로-queue를-연다)이 정한다. 이는 §5.1 callback 표가 정한
"생성된 Spot instance의 application 초기화를 완료한다"를 relocation으로 재생성한 instance에도
그대로 적용한다는 뜻이다 — application이 여기에 둔 초기화(예: event replay)를 건너뛰면
target이 source와 다른 상태로 Ready가 된다.

Member Actor가 Session에 bind되어 있으면 target runtime은 Spot과 Actor를 복원해 aggregate owner를 commit하고 queue 병합과
regular route 전환을 끝낸 뒤, lifecycle callback과 dispatch 개방을 기다리지 않고 각 Session owner에 command 44
`sessionRelocationRoute` commit을 one-way로 보낸다.
Session owner는 aggregate에 포함된 각 Actor의 [binding route](../00-foundation/02-glossary.ko.md#binding-route)를
target owner로 갱신한다. Route switch와 함께 각 bound-session accessor가 반환하는 current Actor
location snapshot도 같은 ActorId·ObjectGeneration을 유지한 채 target MeshName·NodeRid로 갱신한다.
같은 Session에 bind되어 있지만 이 aggregate에 포함되지 않은 Actor의 route와 physical STREAM
connection은 바꾸지 않는다. 각 Session owner는 binding을 한 번 갱신하고 held message를
target route로 제출한 뒤 seal을 해제한다. 적용 reply는 없으며 timeout이면 physical Session을
정리한다. Target User Spot과 member Actor는 command 44 적용 reply 없이 message를 처리한다. Route
갱신은 같은 `ObjectGeneration`에만 적용하며, application은 relocation을 알기 위해 rebind하지
않는다. 새 incarnation은 application이 명시적으로 다시 bind해야 한다.

`PerActor` relocation에서는 target에 같은 `SpotId`와 `ObjectGeneration`을 사용하는
private Spot shell을 먼저 준비한다. 이 shell은 Location Store의 Spot authority가
target으로 바뀌기 전까지 application 요청을 받지 않는다. Authority가 바뀐 뒤 새
`ToSpot`, Actor Create와 Join은 target이 처리하고, source shell은 아직 source에
남은 Actor의 기존 작업과 relocation control만 처리한다.

Actor는 normal host scheduler에서 각각 이전하며 relocation 전용 동시 unit 상한을 두지 않는다.
Actor의 `ObjectGeneration`과 logical User Spot membership은 유지하고 Actor owner generation만
바꾼다. Infrastructure relocation은 `OnActorJoinAsync`, `OnJoinedActorAsync`,
`OnLeaveActorAsync` 또는 `OnDisconnectActorAsync`를 호출하지 않는다. 마지막 Actor와 source에서
이미 수락한 Spot 작업을 모두 정리한 뒤 source shell에 `RelocationOut`을 전달하고 종료한다. 각
Actor가 Session에 bind되어 있으면 target runtime이 그 Actor의 regular route 전환 뒤 바로 command 44
`sessionRelocationRoute` commit을 one-way로 보내 해당 binding route와 bound-session current Actor location snapshot을 같은
ActorId·ObjectGeneration을 유지한 채 target owner 및 target MeshName·NodeRid로 갱신한다. 이
control은 command 44 commit의 one-way send이며 적용 reply나 재전송 journal이 없다. Target
Actor는 command 44 적용 reply 없이 message를 처리한다. Application은 이 갱신을 위해 rebind하지
않는다.

## 6. Instance Spot

Instance Spot은 Actor membership이 없는 Spot이다. Direct packet handler, timer와
outbound call은 사용할 수 있지만 다음 기능은 사용할 수 없다.

- Actor create·join·leave·relocation
- Logical Multicast subscription
- Manager `Create`·`GetOrCreate`

Global Spot ID 하나를 지정해 send나 request를 보내는
[Spot direct](../00-foundation/02-glossary.ko.md#spot-direct) call은 기본적으로 실행 중인 Spot만
찾는다. Missing RID에서 Instance
Spot을 준비하려면 같은 call에 Instance intent를 명시해야 한다. 일반 message와
`Find`는 hidden create를 시작하지 않는다. 최초 message를 보존하는 cold activation,
factory 실행과 Ready barrier는
[Spot 주소 메시징](06-spot-address-messaging.ko.md)이
정의한다.

Instance Spot은 application handler나 timer가 자신의 context에서 닫을 수 있다.
Host `Relocate`에서는 Actor가 없는 Spot 하나를 relocation unit으로 처리한다.
Instance Spot callback의 실행과 Yield는
[실행 계약 §2·§3](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-gate)을 따른다.

### 6.1 Instance Spot lifecycle

Instance Spot은 Actor membership을 지원하지 않으므로 Actor
create·join·joined·leave·disconnect callback을 제공하지 않는다. Missing Instance
Spot의 cold activation에서는 factory가 instance를 만든 뒤 `Configure`와
`OnInitializeAsync`를 실행한다. User Spot 생성에 사용하는 `OnCreateAsync`나 빈
creation request를 사용하지 않는다. Activation을 시작한 최초 message를 Ready 뒤 가장 먼저 처리한다.

Application이 자신의 context에서 정상적으로 닫으면 `ExplicitClose`, Host가
relocation 없이 종료하면 `HostShutdown`, relocation commit 뒤 source instance를
정리하면 `RelocationOut` 이유로 `OnClosingAsync`를 호출한다.

### 6.2 사용하지 않고 남아 있는 Instance Spot 정리

Framework는 Instance Spot을 사용하지 않고 남아 있는 시간 기준으로 정리할 수 있다.
**User Spot과 Entry Spot은 정리하지 않는다** — 일반 message는 없는 object를 만들지
않으므로([Spot·Actor routing](08-routing.ko.md)) 정리한 User Spot으로 온 message는
되살아나지 못하고 실패한다. Instance Spot은 Instance intent를 명시한 call이 다시
cold activation하므로 정리해도 다음 call에서 복구된다.

정리는 다음 두 조건을 **함께** 만족할 때만 시작한다.

| 조건 | 내용 |
|---|---|
| 사용하지 않고 남아 있는 시간 | 마지막 application 작업(worker 작업 포함) 완료 이후 `InstanceSpotIdleTimeout`을 넘겼다. 기본값은 `0`이며 `0`은 정리하지 않음을 뜻한다. |
| 진행 중 작업 없음 | application queue와 timer queue가 비어 있고, 끝나지 않은 worker 작업(§3.4), 완료를 기다리는 operation과 relocation 참여가 없다. |

정리는 `IdleEvicted`로 `OnClosingAsync`를 호출한 뒤 local instance를 내리고 Location
Store의 owner record를 제거한다. Application 상태를 보존하지 않으므로, 유지해야 하는
상태는 `OnClosingAsync`에서 application이 저장한다.

정리 뒤 같은 ID로 온 Instance intent call은 새 `ObjectGeneration`으로 cold activation한다.
정리 뒤 도착한 일반 message는 `NotFound`로 끝난다.

## 7. .NET에서 보이는 차이

다음 코드는 Object Server builder에 선언된 세 registration method의 발췌다.
Entry Spot은 구현 type만 등록하지만 User·Instance Spot은 stable type, object 종류별
factory configure callback에서 option과 relocation policy를 함께 등록한다. Callback은 policy를 정확히
하나 선택해야 한다.

```csharp
IZLinkMeshObjectServerBuilder AddEntrySpot<TEntrySpot>()
    where TEntrySpot : class, IZLinkEntrySpot;

IZLinkMeshObjectServerBuilder AddSpotFactory<TSpot>(
    string spotType,
    Action<IZLinkUserSpotFactoryBuilder<TSpot>> configure)
    where TSpot : class, IZLinkSpot;

IZLinkMeshObjectServerBuilder AddInstanceSpotFactory<TSpot>(
    string instanceSpotType,
    Action<IZLinkInstanceSpotFactoryBuilder<TSpot>> configure)
    where TSpot : class, IZLinkInstanceSpot;
```

세 Context는 공통 identity, outbound call, timer와 worker 기능을 공유한다. Framework는 factory를 호출하기
전에 `MeshName`, `SpotId`, `ObjectGeneration`, `NodeRid`와 owner fence가 결합된 Context를 만든다.
Factory가 반환한 User·Entry·Instance Spot은 전달받은 Context를 read-only member로 그대로 노출해야 하며,
다른 Context를 반환하면 staging Spot을 Ready로 공개하지 않는다. Same-node operation은 Spot instance와
Context를 유지한다. Cross-node relocation은 SpotId와 ObjectGeneration을 유지하고 target owner generation에
결합한 새 Context를 target factory에 전달하며 commit 뒤 source Context의 새 operation을 fence한다.
User Spot에는 Actor leave와 close가 있고 Instance Spot에는 close만 있다.

```csharp
public interface IZLinkSpotCommonContext
{
    string MeshName { get; }
    string SpotId { get; }
    ulong ObjectGeneration { get; }
    RoutingId NodeRid { get; }
    IZLinkSpotOutbound Outbound { get; }

    ValueTask<IZLinkTimer> AddTimer<THandler>(
        string name,
        TimeSpan period,
        ZLinkTimerOptions? options = null,
        CancellationToken cancellationToken = default)
        where THandler : class;

    IZLinkWorkerCall<TResult> RunCpuWorker<TResult>(
        Func<CancellationToken, TResult> work);
    IZLinkWorkerCall<TResult> RunIoWorker<TResult>(
        Func<CancellationToken, ValueTask<TResult>> work);
}

public interface IZLinkSpotContext : IZLinkSpotCommonContext
{
    IZLinkSpotHandlerRegistry Handlers { get; } // Direct와 subscription handler

    ValueTask LeaveActorAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken = default);

    ValueTask<bool> CloseAsync(
        CancellationToken cancellationToken = default);
}

public interface IZLinkInstanceSpotContext : IZLinkSpotCommonContext
{
    IZLinkInstanceSpotHandlerRegistry Handlers { get; } // Direct handler만 등록

    ValueTask<bool> CloseAsync(
        CancellationToken cancellationToken = default);
}
```

Entry Spot은 close operation 대신 Actor destroy와 full Spot handler registry를
제공한다.

```csharp
public interface IZLinkEntrySpotContext : IZLinkSpotCommonContext
{
    IZLinkSpotHandlerRegistry Handlers { get; } // Direct와 subscription handler

    ValueTask DestroyActorAsync(
        IZLinkActor actor,
        CancellationToken cancellationToken = default);
}
```

정확한 전체 interface와 lifecycle callback은
[.NET Spot interface](../languages/dotnet/interfaces/05-spots.ko.md)가 소유한다.

## 8. 문서 경계

| 문서 | 소유하는 상세 계약 |
|---|---|
| [Spot 메시징](02-spot-messaging.ko.md) | Spot direct, Logical Multicast, queue admission과 dispatch |
| [MeshNode](03-mesh-node.ko.md) | Object role, Entry Spot ID와 factory 등록, placement capability |
| [Spot과 Actor membership](05-spot-actor-membership.ko.md) | Actor 생성, Entry·User Spot membership과 callback·commit 순서 |
| [Spot 주소 메시징](06-spot-address-messaging.ko.md) | User·Instance Spot의 ID, 생성, cold activation, route와 close |
| [Host Relocate, Shutdown과 handoff](../05-location-relocation/05-host-relocation-flow.ko.md) | 세 Spot 종류의 shutdown, relocation과 recovery 순서 |

## 9. 검증 요구

공개 표면(Spot lifecycle callback, manager `Create`·`GetOrCreate`, application이 관찰하는
relocation 결과)만으로 다음을 확인한다.

- Entry Spot은 Object Server startup에서 Framework가 Spot ID를 발급하고 initialization
  뒤에만 공개한다.
- User Spot manager만 명시적인 `Create`·`GetOrCreate`를 제공한다.
- Instance intent가 없는 일반 direct message와 `Find`는 Missing Instance Spot을
  만들지 않는다.
- Entry·User Spot은 Actor membership과 Logical Multicast subscription을 지원하고
  Instance Spot은 둘 다 거부한다.
- Actor 업무 payload는 Entry·User Spot callback을 경유하지 않고 Actor queue에
  직접 제출한다.
- Entry Spot 자체는 relocation하지 않으며 target Object Server startup에서 새
  identity로 준비한다.
- User Spot은 member Actor와 aggregate로 이동하고 Instance Spot은 Actor가 없는
  단일 relocation unit으로 이동한다.
- 이동 operation의 deadline이 지난 뒤 이동이 확정돼도 source Spot의 `OnClosingAsync(RelocationOut)`를 한 번
  호출한다. Host의 stop deadline이 지나지 않았으면 받은 deadline은 호출한 시각보다 뒤이고 cancellation은 아직
  요청되지 않았다. 이 callback이 실패해도 `Relocate`의 결과는 같다.
- Worker를 부른 handler가 timeout으로 먼저 돌아오고 작업은 실행 중일 때 Spot을 닫으면, 작업이 끝날 때까지
  `OnClosingAsync`를 호출하지 않고 끝난 뒤 한 번 호출한다. `ExplicitClose`, `HostShutdown`, `RelocationOut`과 CPU·I/O
  worker에 모두 적용한다. 그동안 다른 Spot은 닫힌다. 실행 차례를 기다리던 작업도 같다.
- 끝나지 않은 worker 작업이 있는 Instance Spot은 사용하지 않은 시간이 기준을 넘어도 정리를 시작하지 않는다.

Entry Spot ID 형식, replacement lifecycle과 active conflict의 검증 요구는
[MeshNode 「구현 및 contract test 검증 요구」](03-mesh-node.ko.md)가 소유한다.

---

[Spot·Actor 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Spot 메시징](02-spot-messaging.ko.md)
