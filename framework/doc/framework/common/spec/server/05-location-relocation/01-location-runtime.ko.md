---
title: "Location runtime"
---

# Location runtime

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Location Store](02-location-store.ko.md)

> Framework가 application object의 현재 위치를 찾고 다른 node로 옮기는 방법을 정의한다.

## 1. Location 개요 — Location Store의 책임

Message handler와 Actor를 실행하는 단위를 [Spot](../00-foundation/02-glossary.ko.md#spot)이라고 한다.
Actor는 Entry Spot이나 User Spot에 속할 수 있다. Framework 시작과 함께 server 진입점으로
만드는 Spot을 [Entry Spot](../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)이라고
한다. Application이 명시적으로 생성하고 관리하는 Spot은
[User Spot](../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)이다. 별도 create call
없이 최초 message로 만드는 Spot은
[Instance Spot](../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)이다.

Actor·Spot 하나를 현재 처리하는 node를 [owner](../00-foundation/02-glossary.ko.md#owner)라고 한다.
**Framework는 owner가 동시에 둘이 되지 않도록 관리한다.** 현재 owner와 위치를 여러 node가
함께 확인하도록 보관하는 저장소를 [Location Store](../00-foundation/02-glossary.ko.md#location-store)라고
한다. Instance Spot이 없을 때 최초 message로 새로 만들고 초기화하는 과정을
[cold activation](../00-foundation/02-glossary.ko.md#cold-activation)이라고 한다. 최초 message와
Actor·Spot relocation의 application state·queue·timer handoff payload는 저장하지 않는다. 최초 message는
받은 target이 memory에 두고, handoff payload는 source가 target에 직접 전송한다.

저장소 구현자가 지켜야 하는 정확한 SPI는 [Location Store provider](02-location-store.ko.md)
문서가 정의한다. 이 문서는 Framework가 Location Store를 사용하는 순서와 실패했을 때 유지해야 하는
상태를 설명한다.

### 1.1 Framework가 보장하는 결과

Framework는 다음 결과를 보장한다.

- 현재 요청을 처리할 수 있는 service와 연결 주소를 찾는다.
- Actor·Spot마다 현재 owner를 하나만 인정한다.
- Actor·Spot을 만들 node에 필요한 수용 공간을 미리 확보한다. 옮길 때의 수용 공간은 §8.1과 §8.2를 따른다.
- 같은 Actor·Spot을 동시에 두 번 만들지 않는다.
- 이전 owner가 뒤늦게 위치를 변경하지 못하게 한다.
- Host 교체 중 application state와 아직 실행하지 않은 작업을 다른 node에서 복원한다.

**Relocation은 source와 선택한 target process가 실행되는 동안에만 진행한다.** Process가
종료된 뒤 다른 runtime이 relocation을 이어받거나 다른 target으로 자동으로 넘어가지
않는다 — automatic failover를 만들면 이전 process가 뒤늦게 살아났을 때 owner가 둘이 되는
경로를 새로 여는 것이기 때문이다. Location Store 응답이 유실됐을 때 실제 owner를 다시
확인하는 동작은 이 이유로 failover가 아니라 owner를 둘로 만들지 않기 위한 필수 확인이다.

Core transport는 byte를 전달할 뿐 Actor·Spot의 위치, 생성과 relocation 상태를 해석하지
않는다.

### 1.2 Location Store에 저장하는 정보와 저장하지 않는 정보

Framework는 위치를 판단하는 정보와 완료 결과만 Location Store에 저장한다.

| 정보 | 두는 곳 |
|---|---|
| 현재 owner와 위치, 세대 번호, Spot membership, 확보한 수용 공간과 relocation 진행 상태 | Location Store. 어떤 node를 현재 owner로 인정할지 최종 결정한다. |
| Relocation 뒤 완료되는 request의 결과 | Location Store row(§9.3) |
| Instance Spot의 최초 message | 그 message를 받은 target의 memory. Target process가 종료되면 함께 사라진다(§7.1). |
| 새 owner가 복원할 application state, 실행하지 않은 queue와 timer | Source의 memory. Target에 직접 전송한다(§8). |

어떤 Actor가 User Spot에 속하는 관계를
[Actor membership](../00-foundation/02-glossary.ko.md#actor-membership)이라고 한다. Location Store에
저장한 이동 대상 목록이 membership의 기준이다. Restore 대화가 전달하는 payload는 이
관계를 바꾸지 못한다.

**Actor가 많아도 이동 대상 목록 전체를 record 하나에 넣지 않는다.** Framework는 이 목록을
여러 페이지로 나누어 저장한다.

| 제한 대상 | 값 |
|---|---|
| 시스템 전체 Actor·Spot 수 | 이 계약에서 고정 상한을 두지 않는다. |
| User Spot 하나에 속한 Actor 총수 | 이 계약에서 고정 상한을 두지 않는다. |
| 이동 대상 목록 한 페이지 | Actor·Spot 항목 최대 1,024개, 저장 크기 최대 1 MiB. |

목록의 항목 하나는 "어떤 object를 옮겨야 하는가"만 나타낸다. Object identity, generation,
membership과 relocation 때 적용할 변경 정보를 기록한다. 여기서 generation은 같은 ID로 다시
만든 object나 이전 owner의 늦은 요청을 구분하는 세대 번호다(§3). Actor state나 message
payload는 넣지 않는다 — 실제 application state와 실행하지 않은 작업은 source가 memory에
유지하다가 Restore 대화로 target에 직접 전송한다(§8).

예를 들어 User Spot에 Actor가 10,000개 있으면 약 10개의 목록 페이지를 만든다. 마지막
페이지에는 남은 항목만 들어간다.

```text
User Spot object list
|
+-- Page 1  : User Spot + Actor 1..1023
+-- Page 2  : Actor 1024..2047
+-- ...
+-- Page 10 : Remaining Actors
```

페이지가 많으면 페이지를 찾는 상위 목록도 여러 페이지로 나눈다. **Location Store는 전체
목록의 시작 위치, 전체 항목 수와 내용 확인값을 보관한다.** Framework는 이 세 값으로
페이지가 빠지거나 바뀌지 않았는지 확인하기 때문이다.

복원 데이터 자체는 저장소를 거치지 않는다. Target은 Restore 요청이 선언한 전체 길이, chunk
수와 checksum으로 직접 전송받은 payload를 검증하고, 이동 대상 목록은 Location Store의
전체 항목 수와 내용 확인값으로 검증한다. **두 검증이 모두 성공해야 복원을 시작한다.**
Actor용 Store와 Spot용 Store를 따로 만들지 않는다.

**외부 Store provider는 Location Store SPI만 구현하며, Framework의
Actor·Spot 규칙을 provider가 직접 구현하지 않는다.**

| 책임 | 담당 |
|---|---|
| 의미를 해석하지 않는 key와 bytes를 읽고, 지정한 버전이 그대로일 때만 함께 변경한다. | Location Store provider |
| 실행 중인 node 정보, owner 사용 기한과 현재 위치 record의 의미를 해석한다. | Framework |
| 남은 수용 공간을 계산하고 여러 object를 함께 옮기며 실패 결과를 정리한다. | Framework |

예를 들어 Location Store provider는 저장할 bytes가 Actor owner인지 capacity인지 알 필요가
없다. Framework가 필요한 record를 만들고 provider에는 읽기와 "전부 성공하거나 전혀 변경하지
않는 쓰기"만 요청한다.

여러 runtime node가 참여하는 연결 그룹에서 message를 보내거나 받는 runtime node를
[MeshNode](../00-foundation/02-glossary.ko.md#meshnode)라고 한다. Host가 자신의 network 주소와
실행 상태를 Location Store에 게시하는 등록 정보 중, MeshNode 자신의 것은
[MeshNode descriptor](../00-foundation/02-glossary.ko.md#meshnode-descriptor)이고 classic fanout
publisher가 게시하는 것은
[fanout publisher descriptor](../00-foundation/02-glossary.ko.md#fanout-publisher-descriptor)다.

**MeshNode descriptor, owner lease, ClientServer descriptor, fanout publisher descriptor와
authority record의 key와 값은 언어마다 다르게 정할 수 있는 내부 구현이 아니라 공개 계약이다.** 서로 다른 언어의 runtime이
같은 논리 record를 읽고 써야 하므로, 모든 언어의 Framework가 같은 key와 같은 byte를 provider에 넘긴다. §3.4가 이 형식을
정한다. Provider가 언어 전용으로 추가하는 보조 색인은 이 공개 계약에 포함되지 않는다.

Framework는 provider를 특정 구현체로 변환하여 SPI에 없는 기능을 호출하지 않는다.
따라서 다른 database provider도 같은 Location Store SPI와 §3.4가 요약하는 record 형식을 구현할
수 있다.

Application이 사용하는 위치 조회와 readiness API는 Store 구현 API가 아니다. Application은
Framework runtime API를 사용하며 Store provider를 직접 호출하지 않는다.

### 1.3 정상 이동 순서 — 개요

Actor나 Spot을 다른 node로 이전할 때는 다음 순서를 따른다. 각 단계의 상세 mechanics —
payload chunk 전송, temporary queue, ingress hold, backlog 병합 순서 — 는
[Actor와 Spot relocation 전체 흐름](04-relocation-flow.ko.md)이 정의한다. 이 문서는 그중
Location Store가 기록하는 record와 조건만 §8~§9에서 다시 구체화한다.

1. Framework가 현재 실행 중인 node 정보, owner의 사용 기한과 위치 record를 확인한다.
2. `SpotWide` User Spot 전체를 함께 옮길 때는 Location Store에서 target node가 사용할 수용 공간을 확보한다
   ([§8.1](#81-같은-이동과-target-요청을-구분하는-값)). Object 하나를 옮길 때는 미리 확보하지 않고
   6단계의 CAS가 target의 남은 수용 공간을 확인하고 차감한다.
3. Source는 현재 application turn을 끝낸 뒤 application state와 아직 실행하지 않은
   작업을 capture하여 memory에 유지한다. Location Store에는 capture 완료를 `Captured`로
   기록한다.
4. Source가 Target에 Restore 요청을 보낸다. 요청에는 payload의 전체 길이, chunk 수와
   checksum이 들어가고, source는 같은 ordered connection으로 payload를 chunk로 나눠 직접
   전송한다.
5. Target은 요청을 받으면 relocation temporary queue를 먼저 등록하고, 전송받은 chunk를
   조립해 checksum을 확인한 뒤 외부에 아직 공개하지 않은 instance에 복원한다. Restore가
   끝나면 source에 relay 수신 준비를 알린다. Source는 이 통지 뒤 ingress hold를 relay하고
   같은 ordered connection으로 cutover를 one-way로 보낸다.
6. Target은 [공통 relocation §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의
   완전한 relay batch와 cutover를 검증한 뒤, Location Store의 처음 읽은 version이 그대로일
   때만 owner, membership과 수용 공간을 한 번에 변경한다. 이 방식을 compare-and-set,
   줄여서 [CAS](../00-foundation/02-glossary.ko.md#compare-and-set)라고 한다.
7. Owner 변경 뒤 저장된 기존 작업, cutover 전 relay와 나머지 temporary 작업을 실제 object
   queue에 순서대로 넣는다. Temporary queue 등록을 제거하고 regular route로 전환하되
   dispatch는 닫아 둔다. 필요한 lifecycle callback을 끝낸 뒤 application message 처리를
   시작한다.
8. Source는 cutover를 보낸 뒤 완료 reply를 기다리지 않고 Message Follow를 유지한다(§10의 연속 이동 예외 제외).
   Memory에 유지한 payload와 relay batch는 [공통 relocation §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 authority 판정 또는 source lease 만료 terminal까지 유지한다.

**Handoff payload와 owner 변경은 하나의 distributed transaction이나 2PC로 묶지 않는다.**
Restore 요청, 각 chunk와 target의 owner CAS는 같은 `RelocationId`, target attempt와 source
fence로 결합되고, Location Store의 owner CAS 한 번으로 새 owner를 공개한다 — 두 시스템을
동기화하는 대신, 하나의 CAS만이 owner를 확정하는 유일한 지점이 되도록 설계했기 때문이다.

작업마다 payload를 다루는 방법이 다르다.

| 작업 | Framework 동작 |
|---|---|
| Same-node Actor join | Location Store에서 membership만 변경하며 payload를 만들지 않는다. |
| `DisableRelocation` cross-node 이동 | Capture 전에 거부한다. |
| `RecreateOnRelocation` cross-node Actor·Spot 이동 | Application state 없이 실행 전 queue·timer를 capture하여 target에 직접 전송한다. |
| `PreserveStateWith` cross-node Actor·Spot 이동 | Application state와 실행 전 queue·timer를 capture하여 target에 직접 전송한다. |
| Host maintenance의 Actor·User Spot 이동 | 이동 대상별 state와 완료되지 않은 작업을 target에 직접 전송한다. Relocation 뒤 완료되는 request의 결과만 Location Store row로 저장한다(§9.3). |
| Cross-node Actor `JoinSpot`·`JoinEntrySpot` | 이동하는 Actor의 policy에 맞는 payload를 target에 직접 전송한다. |
| Instance Spot을 처음 만들면서 message 처리 | 생성 정보와 최초 message를 target에 직접 보낸다. Target은 최초 message를 memory에 두고 처리한다. Policy와 관계없이 같다(§7.1). |

실행 중인 node를 알리는 정보는 해당 host의 owner 사용 기한이 끝나면 더 이상 사용하지
않는다. Actor·Spot의 현재 위치 record는 정해진 조건으로 삭제할 때까지 유지한다. Transport가
message를 보낼 준비가 된 상태, node 정보의 존재와 Actor·Spot의 현재 owner는 서로 다른
조건이다. Framework는 요청을 보내거나 새 object를 배치하기 전에 필요한 조건을 모두
확인한다.

## 2. 역할과 책임 — provider vs Framework

Location Store는 Framework 설정에 정확히 한 번 등록한다.

여러 runtime node가 message를 주고받는 연결 그룹을
[RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)라고 한다. MeshNode는 RouteMesh에 참여하여
message를 보내거나 받는다.
[Object Client role](../00-foundation/02-glossary.ko.md#object-client와-object-server-role)은 Spot
생성·조회와 message를 요청할 수 있다.
[Object Server role](../00-foundation/02-glossary.ko.md#object-client와-object-server-role)은 이 기능에
더해 Spot을 만드는 함수와 lifecycle을 제공한다. Application이 등록하고 Framework가 object를
만들 때 호출하는 이 함수를 [factory](../00-foundation/02-glossary.ko.md#factory)라고 한다.

**Object role이 `Client` 또는 `Server`인 MeshNode는 Location Store가 필수다.** Store가
없으면 network socket을 열기 전에 startup configuration error로 끝난다. Framework는 대신
사용할 process 내부 Store를 만들지 않는다. Role이 `None`인 MeshNode는 object create, find,
message와 factory를 제공하지 않는다.

Object를 다른 node로 옮길 때 application state를 어떻게 복원할지 정하는 방식을
[relocation policy](../00-foundation/02-glossary.ko.md#relocation-policy)라고 한다. `RecreateOnRelocation`은
application state 없이 새 instance를 만들고,
[PreserveStateWith](../00-foundation/02-glossary.ko.md#preserve-state-relocation-policy)는 저장한
application state를 복원한다.

등록에 성공하면 Framework가 Store instance를 종료할 책임을 가진다. Store를 사용하는 작업을
먼저 끝낸 뒤 instance를 정확히 한 번 정리한다.

다음은 .NET의 등록 예제다. 다른 언어도 같은 등록 규칙을 따른다.

```csharp
services.AddZLinkFramework(options =>
{
    options.AddLocationStore(locationStore);     // 현재 owner와 위치를 최종 결정한다.
});
```

### 2.1 Provider package 원칙

Location Store SPI의 정확한 operation 목록은
[02](02-location-store.ko.md#2-공개-spi의-책임)가 정의한다. Provider package의 경계는 다음과 같다.

- **SPI type과 interface는 기본 Framework API와 분리된 provider abstraction package 또는
  module이 소유한다.** 기본 Framework package는 이 abstraction에 의존하지만 Store operation을
  application API로 다시 노출하지 않는다.
- **외부 provider는 application·Actor·Spot package에 의존하지 않고 abstraction만 구현할 수
  있어야 한다.** Provider 개발자가 Framework의 Actor·Spot 구현 전체를 끌어오지 않고도 SPI를
  만족하는 provider를 작성할 수 있게 하기 위해서다.
- Host가 게시하는 등록 정보(§4)나 authority, reservation, capacity, aggregate, lease와 change-stamp별 public
  method나 DTO는 SPI에 추가하지 않는다. 저장소의 명령, key layout과 private record
  encoding도 SPI에 노출하지 않는다 — 이 경계가 §1.2가 말하는 "provider는 의미를 해석하지
  않는다"를 만드는 지점이다.

## 3. 같은 ID의 재생성과 owner 변경을 구분하는 값

### 3.1 Host process가 다시 시작됐는지 구분한다

Host process 하나가 실행되는 동안 Framework는 `(OwnerId, LeaseGeneration)` 조합을 사용한다.
**Process가 다시 시작되면 이전 값과 다른 조합을 발급한다.** Process가 실행되는 동안 Location Store가 비워졌거나 바뀌었거나 옛 상태로 되돌아간 것을 알면
`OwnerId`를 새로 만든다([§5.1](#51-실행권을-판정하고-다시-참여한다)). 이때 MeshNode의 RID와 node 실행 세대는 그대로 두고, 이미 맺은
연결도 끊지 않는다.

| 값 | 발급과 용도 |
|---|---|
| `OwnerId` | Framework가 만드는 재사용 불가능한 값이다. |
| [LeaseGeneration](../00-foundation/02-glossary.ko.md#ownerleasegeneration) | Location Store에 유지하는 counter를 조건부로 증가시켜 발급한다. 0은 사용하지 않는다. 이전 process의 늦은 요청을 거부할 때 사용하며 object owner 변경 횟수와는 관계없다. |

Host가 현재 유효한지는 Store에 기록한 만료 시각으로 판단한다. 이 유효 기간을
[owner lease](../00-foundation/02-glossary.ko.md#owner-lease)라고 한다. 모든 MeshNode, ClientServer,
fanout publisher와 Actor·Spot 위치 record가 같은 host 실행 조합과 owner lease를 사용한다.

Framework는 필요한 `OwnerId` record를 직접 읽는다. Store 전체의 owner lease를 열거한
결과만으로 변경 권한을 판단하지 않는다.

새 host가 owner 자격을 얻거나 만료된 자격을 인계받을 때만 새 `LeaseGeneration`을 발급한다.
사용 기한 연장과 정상 해제는 값을 바꾸지 않는다. Counter가 `2^63-1`이면
`GenerationExhausted`다. 이 결과는 다시 시도해도 성공하지 않으며 Store record와 counter를
변경하지 않는다.

Owner lease를 연장할 때 SPI value bytes는 유지하고 만료 시각과 provider version을 갱신한다.
Framework가 owner lease 자체를 변경하지 않는 Store batch에서 host의 자격을 조건으로 검사할
때는, source·target을 구분하지 않고 검사하는 각 lease에 해당 host 실행 조합의 canonical SPI
value bytes를 기대값으로 하는
[`Value` 조건](02-location-store.ko.md#4-conditional-atomic-batch)을 사용한다.

### 3.2 Object 재생성과 owner 변경은 다른 세대 번호를 사용한다

Location Store에서 Actor·Spot의 현재 owner와 변경 세대를 결정하는 공식 record를
[authority](../00-foundation/02-glossary.ko.md#authority)라고 한다. Authority는 다음 값을 서로 다른
목적으로 사용한다.

같은 ID를 삭제한 뒤 다시 만든 object와 이전 object를 구분하는 번호를
[ObjectGeneration](../00-foundation/02-glossary.ko.md#objectgeneration)이라고 한다. Object를 다른 node로
옮길 때는 같은 object가 계속 처리되므로 이 번호를 바꾸지 않는다.

| 값 | 의미 |
|---|---|
| `ObjectGeneration` | 같은 ID로 object를 삭제한 뒤 다시 만들었는지 구분한다. Relocation은 같은 object를 옮기는 작업이므로 값을 유지한다. |
| [AuthorityOwnerGeneration](../00-foundation/02-glossary.ko.md#authorityownergeneration) | 같은 object의 owner가 바뀐 순서를 나타낸다. |
| `StoreVersion` | 처음 읽은 뒤 다른 caller가 record를 바꿨는지 CAS에서 확인하는 provider 발급 값이다. Framework는 내부 구성을 해석하지 않는다. |
| `OwnerLeaseGeneration` | 현재 owner host가 어느 process 실행에 속하는지 나타낸다. |

**Framework가 object와 owner의 generation을 증가하는 counter로 발급한다. `StoreVersion`만
provider가 발급한다.** ActorRef와 SpotRef는 ObjectGeneration을 사용한다.

저장하는 generation 범위는 `1..2^63-1`이며 `2^63-1`은 소진 sentinel로 저장만 하고 발급하지
않는다. 따라서 발급 범위는 `1..2^63-2`다. 저장한 counter가 sentinel이면 다음 발급은
`GenerationExhausted`이며 Store를 변경하지 않는다. 반복 호출도 같은 결과다. Framework는 해당
authority를 오류 상태로 기록하고 network command를 보내지 않는다. Counter를 0으로 되돌리거나
범위를 넘어 다시 사용하지 않는다.

### 3.3 현재 위치 record에 저장하는 값

같은 이름으로 등록한 node가 하나의 RouteMesh 연결 그룹에 참여한다. 이 그룹 이름을
[MeshName](../00-foundation/02-glossary.ko.md#meshname)이라고 한다. Object를 처음 배치할 Mesh를 고를 때
사용하지만 SpotId의 일부는 아니다.

Spot을 system 전체에서 찾을 때 사용하는 전역 문자열 주소를
[Spot ID](../00-foundation/02-glossary.ko.md#spot-id)라고 한다. Public interface에서는 `SpotId`로
표기한다.

**Authority의 key는 전역 ActorId 또는 SpotId다.** 두 ID는 UTF-8 `1..255` bytes이며 대소문자까지
같아야 같은 ID다. Unicode normalization과 대소문자 변환은 하지 않는다. Spot 종류는
`Entry | User | Instance` 중 하나다. MeshName은 현재 배치 위치이며 identity key의 일부가
아니다.

Factory를 등록할 때 언어와 관계없이 같은 object type을 가리키도록 정한 문자열을
[stable type](../00-foundation/02-glossary.ko.md#stable-type)이라고 한다.

| 저장 항목 | 계약 |
|---|---|
| 변경 충돌을 막는 값 | `StoreVersion`, `ObjectGeneration`, `AuthorityOwnerGeneration`, 현재 `OwnerId`와 `OwnerLeaseGeneration` |
| 배치 정보 | `Reserved \| Active`, object 종류, stable type, target node 실행 세대와 종류별 수용 공간 |
| Store가 읽은 시각 | `StoreNow` |
| Framework 내부 데이터 | 최초 배치 요청, 생성 중인 예약의 `reservationId`와 relocation 진행 상태 |

Key와 배치 정보는 Framework 내부 데이터에 다시 넣지 않는다. Provider는 저장한 bytes의
의미를 해석하지 않는다.

| Object | 필요한 수용 공간(범위 `0..2^31-1`인 slot) |
|---|---|
| Actor | Actor slot 1 |
| User·Instance Spot | Spot slot 1과 해당 Spot 종류·stable type slot 1 |
| User Spot과 member Actor의 relocation | Spot slot 1, 해당 Spot type slot 1과 member Actor 수만큼의 Actor slot |

한 번에 확보하는 묶음에는 하나 이상의 양수 slot이 있어야 한다. 생성과 relocation에서 확보한
수용 공간, 현재 사용량과 Store counter는 같은 종류 구분을 사용한다.

**Authority record에는 자동 만료 시간을 두지 않는다.** Owner lease가 끝난 뒤에도 record를
유지한다. Owner 교체와 record 삭제는 [§6.1](#61-read와-cas)의 명시적 작업(`NewOwner`·`Delete`)이나
조건부 해제로만 하며, 처음 읽은 `StoreVersion`을 조건으로 삼는다. Record가 없으면 Store가 읽은 시각만 반환한다. 없는 record를
위해 임시 `StoreVersion`이나 generation을 만들지 않는다.

### 3.4 여러 언어가 같은 record를 읽고 쓰는 방법

MeshNode descriptor, owner lease, ClientServer server descriptor, fanout publisher
descriptor, authority record(§4, §3.2, §3.3), creation terminal(§7)과 Store ID([§5.1](#51-실행권을-판정하고-다시-참여한다))는 언어가 달라도 같은
key와 값으로 기록해야 다른 언어의 runtime이 그 record를 읽을 수 있다. Framework는 이를 "opaque record"라고 부른다.
각 record의 key는 byte 그대로 고정한 문자열("logical key preimage")이며 Framework는 이것을 그대로 provider에 넘긴다. ClientServer server descriptor와 fanout
publisher descriptor의 key가 참조하는, message를 보낼 Channel 범위를 식별하는 이름을
[ChannelName](../00-foundation/02-glossary.ko.md#channelname)이라고 한다.

| Record | Logical key preimage(UTF-8, `\0`으로 값을 구분) |
|---|---|
| MeshNode descriptor | `mesh-node\0{MeshName}\0{hex(RoutingId)}` |
| Owner lease | `owner-lease\0{OwnerId}` |
| Store ID | `store-id` |
| ClientServer server descriptor | `client-server\0{ChannelName}\0{hex(RoutingId)}` |
| Fanout publisher descriptor | `fanout-publisher\0{ChannelName}\0{hex(RoutingId)}` |
| Authority | `authority\0{actor \| spot}\0{Id}` |
| Creation terminal | `creation-terminal\0{hex(SourceNodeRid)}\0{SourceHostGeneration}\0{hex(OperationId)}` |
| Authority isolation revision | `authority-isolation-revision` |
| Authority isolation marker | `authority-isolation\0{actor \| spot}\0{Id}` |
| Authority isolation acknowledgment | `authority-isolation-ack\0{actor \| spot}\0{Id}\0{hex(IsolationGeneration)}\0{OwnerId}\0{LeaseGeneration}` |

`{hex(RoutingId)}`와 `{hex(SourceNodeRid)}`는 각 식별자의 raw bytes를 소문자 16진수로 표기한
값이다. `{SourceHostGeneration}`은 부호와 선행 0이 없는 10진수이고, `{hex(OperationId)}`는
128-bit `OperationId`를 big-endian 16 bytes로 두고 같은 방식으로 표기한 32자리다. `{MeshName}`,
`{ChannelName}`, `{OwnerId}`와 authority의 `{Id}`(전역 ActorId 또는 SpotId, §3.3)는 UTF-8
bytes를 그대로 이어 붙이며 길이 접두사를 붙이지 않는다 — preimage 안의 `\0` byte만으로 값의
경계를 고정하므로, `MeshName`·`ChannelName`·`Id` 자체에는 `\0` byte를 허용하지 않는다(§3.3이
이미 ActorId·SpotId에 이 제약을 둔다). Authority preimage의 두 번째 segment는 object 종류를
그대로 적은 literal `actor` 또는 `spot`이다 — 같은 문자열 Id라도 actor와 spot은 다른 key이며
(예: `authority\0actor\0user:42`와 `authority\0spot\0user:42`는 다른 key다), Spot 종류
(`Entry | User | Instance`)는 이 segment를 공유해 한 Id당 하나의 authority row만
존재한다(§3.3). [Store record golden fixture](https://github.com/zlinksystems/zlink-wire/blob/v0.1.0/golden/store-record-v1.json)가
이 preimage 구조의 key 파생 벡터를 고정한다.

각 record의 value는 provider가 의미를 해석하지 않고 bytes로만 저장·비교한다. Creation
terminal의 value는 `creation-operation-terminal-v2` bytes 그대로다(§7). Store ID의 value는 16 bytes
그대로다([Location Store §8.1](02-location-store.ko.md#81-store-id)). 나머지 record의 value는
canonical JSON 값이며 최소한 다음 field를 포함한다.

| Field | 의미 |
|---|---|
| `recordVersion` | 이 record의 JSON 구조 버전이다. 현재 값은 `1`이다. Provider가 아니라 Framework가 이 값을 확인하며, 인식하지 못하는 값을 만나면 명시적으로 실패시키고 추측해서 읽지 않는다. |
| `ownerId`, `leaseGeneration` | 이 record를 게시한 host의 `(OwnerId, LeaseGeneration)`(§3.1)이다. Authority record는 대신 `ownerId`·`ownerLeaseGeneration`이라는 이름을 사용한다(아래 표). |
| `descriptorRevision` | §4의 Revision이다. Owner lease record와 authority record에는 없다. |
| `descriptor` | MeshNode·ClientServer·fanout publisher 각각의 descriptor 내용(§4)이다. Owner lease record와 authority record에는 없다. |

`descriptor`의 정확한 field 목록은 이 문서 §3.3·§4의 계약과
[glossary](../00-foundation/02-glossary.ko.md#meshnode-descriptor)가 이미 고정한 .NET 표기를 기준으로
정한다. generation·revision류 정수 field는 다른 record의 generation field와 마찬가지로
JSON number가 아닌 JSON string으로 사용한다. 반면 weight·limit·capacity count류의 크기 값은
JSON number로 사용한다 — golden fixture가 고정한 형태가 기준이다. RoutingId는 소문자 16진수
문자열로, timestamp는 Unix epoch millisecond를 담은 문자열로 사용한다. 세 record 모두
`descriptor` 안에 자신의 `ownerId`·`leaseGeneration`·`descriptorRevision`을 다시 담는다 —
이 값은 record 최상위 field와 같은 publish 작업이 사용하는 같은 값이므로 항상 같아야 한다(최상위와
`descriptor` 안 두 곳에 각각 사용하지만 CAS는 record 전체를 하나의 opaque bytes로 다루므로 두
값이 어긋나는 중간 상태는 없다). 언어별 provider가 내부적으로 관리하는 storage-row 버전
counter(예: 일부 구현이 `generation`이라는 이름으로 descriptor 안에 넣던 값)는 canonical JSON에 넣지 않는다. Provider가
돌려주는 `StoreVersion`이 이미 그 역할을 하므로, 두 곳에 두면 어느 쪽이 진짜인지 다시 정의해야 한다.

**MeshNode descriptor** — [glossary](../00-foundation/02-glossary.ko.md#meshnode-descriptor)의
`ZLinkMeshNodeDescriptor`에서 파생한다.

| Field | 의미 |
|---|---|
| `meshName` | RouteMesh 그룹 이름이다. |
| `routingIdHex` | RoutingId의 raw bytes를 소문자 16진수로 표기한 값이다. |
| `lifecycleGeneration` | 현재 MeshNode 실행을 구분하는 값이다. |
| `descriptorRevision` | 위 최상위 field와 같은 값이다. |
| `endpoint` | 실제로 연결할 advertised ROUTER endpoint다. |
| `entrySpotId` | Object Server lifecycle의 Entry Spot ID다. `Server` role이 아니면 `null`이다. |
| `channelWeights` | ClientServer ChannelName마다의 선택 비중이다. Key는 ChannelName, value는 `0..10000` 정수다. |
| `applicationVersion` | Application 배포 순번이다. |
| `objectCapabilities` | 등록한 object 종류별 배치 능력 목록이다. 각 원소는 `objectKind`(`actor \| userSpot \| instanceSpot`), `stableType`, `policy`(`unspecified \| disabled \| recreate \| snapshot`), `hasSnapshotAdapter`(boolean), `limit`(정수, `0`은 무제한)와 `entryAccepted`(boolean)를 포함한다. `entryAccepted`는 `objectKind`가 `actor`이고 그 node에 등록한 Entry Spot type이 그 Actor stable type을 받을 때만 `true`이며, 새 Actor 생성 후보 판정([Actor model §6.3](../03-spot-actor/04-actor-model.ko.md#63-mesh와-placement-target-선택))에 쓴다. 최대 1,024개다. |
| `objectRole` | `none \| client \| server` 중 하나다. |
| `placementWeight` | `0..10000`, 기본값 100이다(§4). |
| `capacity` | §4의 "Descriptor의 count는 운영자가 상태를 확인하기 위한 복사본" 투영이다. `actors`와 `spots`는 각각 `{active, reserved, limit}`이다. `spotTypes`는 `{objectKind, stableType, active, reserved, limit}` 배열이다. Entry Spot은 포함하지 않는다(§4). |
| `activationConcurrency` | 동시 생성 중인 Instance Spot factory 실행 수 제한이다. `{active, limit}`이다. |
| `maintenanceWave` | Optional maintenance wave stable ID다. 없으면 `null`이다. |
| `state` | `preparing \| serving \| relocating \| relocated \| draining \| stopped \| error` 중 하나다. |
| `securityIdentity` | 연결 상대를 검증하는 identity다. |
| `ownerId`, `leaseGeneration` | 위 최상위 field와 같은 값이다. |
| `updatedAtEpochMs` | Store에 기록한 갱신 시각이다. |

**ClientServer server descriptor** — [glossary](../00-foundation/02-glossary.ko.md#clientserver-server-descriptor)의
`ZLinkClientServerServerDescriptor`에서 파생한다.

| Field | 의미 |
|---|---|
| `channelName` | Client가 조회할 service Channel 이름이다. |
| `serverRoutingIdHex` | Server RoutingId를 소문자 16진수로 표기한 값이다. |
| `lifecycleGeneration` | 현재 Server 실행을 구분하는 값이다. |
| `descriptorRevision` | 위 최상위 field와 같은 값이다. |
| `endpoint` | 실제로 연결할 advertised endpoint다. |
| `weight` | `0..10000`, 기본값 100이다. 새 request와 send의 상대 선택 비중이다. |
| `state` | MeshNode descriptor와 같은 값 집합이다. |
| `securityIdentity` | Transport admission identity다. |
| `ownerId`, `leaseGeneration` | 위 최상위 field와 같은 값이다. |
| `updatedAtEpochMs` | Store에 기록한 갱신 시각이다. |

**Fanout publisher descriptor** — [glossary](../00-foundation/02-glossary.ko.md#fanout-publisher-descriptor)의
`ZLinkFanoutPublisherDescriptor`에서 파생한다. ClientServer server descriptor와 같은
field에서 `weight`만 뺀 형태다.

| Field | 의미 |
|---|---|
| `channelName` | Fanout Channel 이름이다. |
| `publisherRoutingIdHex` | Publisher RoutingId를 소문자 16진수로 표기한 값이다. |
| `lifecycleGeneration` | 현재 publisher 실행을 구분하는 값이다. |
| `descriptorRevision` | 위 최상위 field와 같은 값이다. |
| `endpoint` | Subscriber가 연결할 advertised PUB endpoint다. |
| `state` | MeshNode descriptor와 같은 값 집합이다. |
| `securityIdentity` | 연결 admission identity다. |
| `ownerId`, `leaseGeneration` | 위 최상위 field와 같은 값이다. |
| `updatedAtEpochMs` | Store에 기록한 갱신 시각이다. |

**Authority record**(§3.2, §3.3)는 네 언어 모두 하나의 logical key가 가리키는 하나의
opaque-record 행으로 저장한다. `objectGeneration`은 ID마다 하나인 counter에서 발급한다. 그 key와 발급 계약은
[02 §8](02-location-store.ko.md#8-generation-counter)이 정한다.

Authority record value(아래 canonical JSON, base64로 담은 `payload` 포함) 전체의 인코딩 크기는 Location Store value 상한
([02 §3](02-location-store.ko.md#3-key-value-version과-clock), 1 MiB) 이하여야 한다. Framework는 record를 쓰기 전에 인코딩한
크기로 한 곳에서 판정하고, 넘으면 Store에 쓰지 않고 그 생성·저장 요청을 caller 오류(언어의 표준 argument 오류,
[오류 모델 §3](../00-foundation/07-framework-error-model.ko.md#3-호출-전에-확인할-수-있는-오류))로 거부한다. payload 크기 상한을
따로 두지 않는다.

Authority record의 canonical JSON은 최소한 다음 field를 포함한다. `payload`를 제외한 정수
field는 다른 record의 generation field와 마찬가지로 JSON number가 아닌 JSON string으로 사용한다
(64-bit 값이 JSON number 정밀도를 넘을 수 있으므로).

| Field | 의미 |
|---|---|
| `recordVersion` | 위와 같다. 현재 값은 `1`이다. |
| `payload` | Actor·Spot authority 상태를 담은 Framework authority payload bytes다. 형식은 `ZLAU` envelope(`authority-payload-v1`, 0.37.0에서도 바뀌지 않음 — [07 §10](../02-channel-transport/07-service-wire-schema.ko.md#10-durable-envelope))이고 바이트 배치는 공용 golden(`framework/runtime/wire/golden/aggregate-storage-v1.json`의 `*AuthorityPayloadHex`)과 같다. 안에 든 owner ID·owner lease generation·mesh 이름·node RID·node generation(이하 **owner 위치 값**)은 이 record의 owner와 같은 변경에서 함께 쓴다. Location Store는 이 bytes를 해석하지 않는다. 네 언어 모두 JSON 안에서 base64로 인코딩한다. |
| `objectGeneration` | 이 object(§3.2)의 현재 generation이다. 위에서 정한 Store 전역 단조 sequence에서 발급한다. |
| `authorityOwnerGeneration` | Owner 변경을 구분하는 값이다(§3.2). |
| `ownerId`, `ownerLeaseGeneration` | 현재 owner의 `(OwnerId, LeaseGeneration)`이다(§3.1). |
| `allocation` | 배치 정보(§3.3)다. dotnet `ZLinkPlacementAllocation`(내부 구현)에서 파생한다. `state`(`reserved \| active`), `objectKind`(`actor \| userSpot \| instanceSpot` — Entry Spot은 없다. Entry Spot의 Actor는 `actor`로 집계한다, §4), `stableType`, `descriptor`(`{meshName, routingIdHex}` — MeshNode descriptor key와 같은 모양), `descriptorLifecycleGeneration`(target MeshNode의 `lifecycleGeneration`과 CAS로 맞춰야 하는 값)과 `capacity`를 포함한다. `capacity`는 `{actors, spots, spotType}`이며 `actors`·`spots`는 이번 allocation이 확보한 정수 slot 수, `spotType`은 Spot이 아니면 `null`이고 Spot이면 `{objectKind, stableType, count}`다(§3.3의 "Spot slot 1과 해당 Spot 종류·stable type slot 1" — flat counter 하나로는 어떤 `(spotKind, stableType)` 조합을 확보했는지 표현할 수 없다). |
| `pendingCreation` | 생성 진행 상태다(§7). 없으면 `null`이다. 있으면 `reservationId` 하나만 가지며, Actor, User Spot과 Instance Spot이 같다. 생성 요청과 최초 message는 저장하지 않는다(§7, §7.1). 다른 field가 있으면 아래의 읽을 수 없는 authority record다. |
| `aggregate` | 이 record가 참여 중인 aggregate 변경의 진행 정보다(§8.1). 없으면 field를 쓰지 않는다. 있으면 `aggregateId`(lowercase canonical UUID), `aggregateGeneration`(문자열 정수), `index`(JSON number, 참여 목록 안의 위치), `expectedStoreVersion`, `ownerTransition`(`preserve \| newOwner`), `targetAuthorityOwnerGeneration`(문자열 정수), `authorityPayloadSha256`·`membershipMutationSha256`(hex 64자)를 포함한다. |
| `visibleStoreVersion` | Aggregate 준비 전의 공개 `StoreVersion`이다. Aggregate marker를 materialize하는 변경이 쓰고, 준비가 이 record를 다시 써도 바꾸지 않는다. Framework가 공개 `StoreVersion`으로 내놓는 값은 marker가 가리키는 aggregate 기록([§8.3](#83-aggregate-기록과-이동-대상-목록의-저장-형식))의 `state`로 정한다. `preparing`·`prepared`이면 이 값을 내놓고, `committed`·`aborted`이면 이 record의 물리 `StoreVersion`을 내놓는다. `aborted`이면 marker를 무시하고 marker가 없는 authority로 읽는다. 이때 이 record의 relocation 단계를 어느 단계로 읽는지는 [§8.2](#82-단계마다-어느-node가-owner인지)가 정한다. `aggregate`가 없으면 field를 쓰지 않는다. |
| `aggregate.relocation` | 이 authority record의 relocation 진행 정보다(§9.1). `relocationId`(lowercase canonical UUID), `phase`(`preparing \| captured \| prepared \| committed \| activating \| activated \| cleaning \| completed \| aborted`), `source`, `target`, `coordinator`, `sourceInventorySha256`(hex 64자), `applicationVersion`(문자열 정수)을 포함한다. `source`·`target`은 `nodeRid`, `nodeGeneration`, `ownerId`, `ownerLeaseGeneration`을 담고 `target`은 `attemptGeneration`도 담는다. `target`은 `preparing`·`captured`에서 `null`이고 `prepared`부터 전체 값을 갖는다. `aborted`는 abort 직전 phase의 `target`을 그대로 둔다. 그래서 `preparing`·`captured`에서 abort하면 `null`이고 `prepared` 이후에서 abort하면 전체 값이다. 64-bit 정수는 문자열로 쓴다. 이 목록이 field 전체이며, 목록에 없는 field(이전 형식의 `completion` 포함)가 있으면 읽지 않고 `DataLost`로 처리한다. |
| `aggregate.relocation.coordinator.expectedStoreVersion` | 이동을 시작한 coordinator가 읽은 원래 authority StoreVersion이다. Opaque 문자열이며 같은 값인지만 비교한다. Phase CAS의 현재 expected StoreVersion과 구분한다. |

예약은 별도의 record가 아니라 이 record의 상태다. `allocation.state`가 `reserved`이고
`pendingCreation`이 있는 구간이 하나의 예약이며, `pendingCreation.reservationId`가 그
예약의 식별자다. 예약 전용 logical key를 두지 않으며, 다른 node가 만든 예약의
해제도 이 record만으로 판정한다(§6.1). 예약 상태를 위 표의 field 밖에
두지 않는다 — 한 언어만 읽는 field에 예약 정보를 담으면 다른 언어가 그 record를 갱신할 때
그 정보가 남지 않는다. Aggregate·relocation 진행도 별도 lock record가 아니라 이 record의 상태다. 진행 여부와 commit 전 값은
`aggregate`·`visibleStoreVersion` 두 field만으로 판정한다. Aggregate 기록, 이동 대상 목록과 participant 변경 bytes의 key와 본문 형식은 [§8.3](#83-aggregate-기록과-이동-대상-목록의-저장-형식)이 정한다.

`aggregate` field는 aggregate marker field와 선택적인 `relocation` field를 담는다. Aggregate marker가 아직 materialize되지 않은 relocation에서는 `aggregate`에 `relocation`만 기록할 수 있으며, 이 형태는 aggregate transaction marker가 준비되었음을 뜻하지 않는다. `aggregate`가 있으면 marker field는 전부 있거나 전부 없어야 하고, 빈 object는 유효하지 않다. Aggregate marker를 materialize하거나 갱신하는 authority 변경은 기존 `aggregate.relocation`을 보존하며, 그동안 `visibleStoreVersion`은 aggregate 준비 전 공개 StoreVersion을 유지한다. Relocation 진행 정보는 기존 terminal cleanup의 조건부 authority 변경에서 제거하고, 제거 뒤 marker도 없으면 `aggregate` field를 쓰지 않는다.

`aggregate.relocation`은 이 record의 durable relocation phase와 source·target·coordinator fence를 소유한다. 같은 사실을 `payload`나 `visibleStoreVersion`에 중복 기록하지 않으며, `payload`는 §3.4 authority record `payload`(`ZLAU` envelope)로 유지한다. Aggregate generation은 같은 record의 aggregate marker(`aggregate.aggregateGeneration`)만 소유하고 `aggregate.relocation`에 사본을 두지 않는다. Marker가 아직 없는 Direct Join은 호출자가 가진 이동 요청의 fence로 aggregate generation을 받는다. Source 정리의 진행은 phase `cleaning` 하나로 나타내며 별도 정리 상태 field를 두지 않는다. 이 표현 하나만 읽고 쓴다. 이 field는 `recordVersion` 1의 선택 field다. Field가 없다는 것만으로 relocation이 없다고 추측하지 않는다.

**읽을 수 없는 authority record는 `DataLost`로 끝낸다.** Authority record의 canonical JSON이나 `payload`(`ZLAU` envelope)를 decode할 수 없거나, 위 표의 필수 field가 없거나 형식이 다르면 그 ID의 조회·생성·삭제·이동은 `DataLost`로 실패한다. 그 record를 '없음'으로 보지 않고 덮어쓰지 않으며, 아래 §3.5 절차 밖에서 지우지 않는다 — 깨진 record에 남은 owner·relocation 정보를 잃으면 같은 object가 두 node에 만들어질 수 있기 때문이다. Framework는 실패할 때마다 object 종류·ID와 Location Store key를 log에 남긴다. 이 실패를 remote reply로 보낼 때는 [오류 모델 §2.1](../00-foundation/07-framework-error-model.ko.md#21-wire-failure-code와-errorkind)에 따라 `DataLost` 행의 code `relocationDataLost`를 쓰며 새 code를 두지 않는다. Framework는 그 record를 바로 지우지 않고 [§3.5](#35-읽을-수-없는-authority-record의-격리와-자동-제거)에 따라 격리한 뒤, 그 ID를 가질 수 있는 모든 host가 손을 뗀 것을 확인했을 때만 지운다(2026-12-15 사용자 결정, #129 — 2026-12-11 '운영자가 지운다' 규칙을 대체한다).

**`payload`의 activation recovery 구간은 언제나 비어 있다.** `ZLAU` body의 마지막 구간은 존재 여부(1 byte)와
길이(4 byte)로 시작한다. Writer는 둘을 `0`으로 쓰고 그 뒤에 아무것도 쓰지 않는다. Reader가 `0`이 아닌 값을 읽으면
위의 읽을 수 없는 authority record로 처리한다. 최초 message를 저장소에 남기던 이전 판의 record가 여기에 해당한다.
이전 판이 쓰던 저장소는 비우고 시작하며, 옛 값을 읽는 길을 두지 않는다.
각 언어 구현은 opaque record의 key 파생과 value byte 표현을 확인하는 공용 golden fixture
대상 conformance test를 실행해야 한다(§12).

### 3.5 읽을 수 없는 authority record의 격리와 자동 제거

§3.4의 `DataLost` record는 다음 순서로만 지운다. 목적은 두 가지다: 깨진 record 때문에 그 ID를 영원히 쓰지 못하는 일을 없애고, 지우는 동안 옛 owner와 새 owner가 같은 ID를 함께 실행하는 일을 막는다. 운영자 도구·CLI·운영 HTTP는 두지 않는다(2026-12-15 사용자 결정, #129).

1. **격리.** `DataLost`를 확인한 Framework는 provider raw read로 얻은 그 record의 raw version을 조건으로, 그 ID에 격리 marker가 없을 때만 marker를 만든다. 두 조건은 한 batch에서 검사한다. Marker는 `(object 종류, ID, 깨진 raw version)`마다 고유한 격리 세대를 가진다. 같은 raw version을 본 다른 호출자는 새 marker를 만들지 않고 기존 격리 세대를 쓴다. 격리하는 동안 authority bytes는 그대로 둔다. `DataLost`와 격리는 provider의 exact read가 성공해 bytes와 raw version을 돌려준 record에만 적용한다. Provider가 자기 저장 형식 손상이나 전송 실패를 Store failure로 돌려준 경우([etcd §3.2](07-location-store-etcd.ko.md#32-metadata-형식)의 알 수 없는 `formatTag`·한쪽만 있는 key·범위 밖 만료 시각 등)는 `DataLost`가 아니며 격리하지 않고 [§10](#10-store-응답을-받지-못했을-때)으로 처리한다.
2. **실행권을 닫는다.** 격리된 ID에 대해 각 host는 그 ID의 이전 incarnation과 관련된 local admission을 영구히 닫고, 기존 gate에서 시작 전 queue·timer와 늦게 온 completion을 정리한다. 조회, 생성·복구 확정, 같은 token의 갱신 뒤 실행 재개, relocation 확정·되돌리기 어느 경로도 격리를 우회하지 않는다. 한 번 닫은 incarnation은 다시 열지 않으며, [§5.1](#51-실행권을-판정하고-다시-참여한다)의 재참여와 새 host의 시작에도 같은 규칙을 적용한다. 이미 시작한 handler는 끝까지 실행될 수 있고, 그 완료는 늦게 온 completion으로 정리한다. 정리가 실패하면 다음 heartbeat에 다시 한다.
3. **각 host가 손을 뗐음을 기록한다.** 격리 marker 집합을 바꾸는 batch는 domain의 격리 revision을 함께 바꾼다. Owner lease claim·renew는 격리 revision을 **scan 전에** 읽고, 격리 목록을 끝까지 읽어 2에 따라 admission을 닫은 뒤, 정리가 끝난 ID마다 `(격리 세대, 깨진 raw version, OwnerId, LeaseGeneration)` 확인을 기록한다. **그 ID의 handler가 실행 중이거나 정리를 끝내지 못한 ID는 확인만 미룬다.** 미룬 확인은 claim·renew를 막지 않으며, 정리가 끝난 뒤의 heartbeat에 쓴다. 확인을 먼저 쓰면 handler가 실행 중인데 4가 record를 지워 새 owner가 같은 ID를 함께 실행할 수 있고, 정리를 기다리느라 renew를 미루면 ID 하나 때문에 host 전체가 owner lease를 잃기 때문이다. Claim·renew의 조건부 쓰기는 읽은 격리 revision이 그대로인지도 함께 검사한다. 이번 회차의 scan을 끝까지 하지 못했거나 미루지 않은 확인의 쓰기를 증명하지 못하면 그 claim·renew를 제출하지 않으며 성공한 갱신으로 세지 않는다. 격리 revision 충돌은 소유권 상실이 아니며, 정확한 read로 확인한 뒤 다시 scan한다. 이미 있는 확인은 다시 쓰지 않는다. 새로 쓸 확인과 claim·renew 쓰기를 합쳐 provider batch 한도를 넘으면, 확인을 같은 격리 revision 조건을 단 batch 여러 개로 먼저 쓰고 claim·renew batch는 그 revision 조건으로 commit한다 — 같은 lease generation이 같은 revision에서 남긴 확인이므로 한 batch와 같다. 미루지 않은 확인을 다 쓰지 못하면 그 claim·renew를 제출하지 않는다.
4. **지운다.** 격리 marker를 commit한 Store 시각을 `q`라 한다. Marker bytes는 쓰기 전에 정해지므로 격리 batch는 `isolatedAtStoreMs`를 `null`로 쓰고, commit 응답이 돌려준 Store 시각을 marker raw version을 조건으로 다시 써 넣는다. 응답을 잃었으면 그 marker를 처음 exact read한 Store 시각을 `q`로 쓴다(실제 commit보다 늦으므로 보수적이다). `isolatedAtStoreMs`가 `null`인 동안에는 3의 확인은 하되 삭제하지 않는다. 지우는 host는 `q` 뒤에 owner lease 목록을 끝까지 읽고, 그 scan의 `StoreNow`(`s`)와 3의 확인을 남기지 않은 lease들의 `ExpiresAt` 가운데 가장 큰 값(`e`, 없으면 `s`)을 기억한다. **그 뒤의 scan에서 확인을 남기지 않은 살아 있는 lease를 볼 때마다 그 scan으로 `s`와 `e`를 새로 잡는다.** 지울 수 있는 가장 이른 시각은 `max(s, e) + 해제 대기`([§6.1](#61-read와-cas))다. 확인을 미룬 generation은 계속 갱신할 수 있어, 처음 본 `e`가 그 만료를 정하지 못하기 때문이다. TTL이 host마다 달라도 lease에 적힌 `ExpiresAt`을 쓰므로 맞다. 이 시각이 지났는지는 §6.1과 같이 두 시계로 모두 확인한다. Store 시각은 `max(s, e) + 해제 대기`에 닿아야 하고, 자기 local monotonic은 그 scan의 첫 page 응답을 받은 때부터 `max(s, e) - s + 해제 대기`만큼 지나야 한다. 지우는 host가 재시작해 이 값들을 잃으면 scan부터 다시 한다. 그 시각 뒤의 완전한 scan에서 살아 있는 모든 lease가 확인을 남겼으면 옛 token마다 따로 무효 관측과 해제 대기를 증명하지 않는다. 지우는 host가 보지 못한 사이에 갱신하고 만료된 lease도 따로 기다리지 않는다. 확인을 미룬 generation은 renew하기 전에 그 ID의 이전 incarnation의 admission을 이미 닫았으므로, 어느 경우에도 그 incarnation의 새 일은 시작되지 않는다. 이미 시작한 handler는 만료 뒤까지 실행될 수 있고, 삭제 뒤 같은 ID를 새로 만든 owner의 실행과 겹칠 수 있다. 해제 대기로도 이것은 막지 못한다. 남는 위험은 [§5.2](#52-실행이-겹치지-않는-범위와-남는-위험)와 같다. 따라서 지난 generation 목록(inventory)은 따로 저장하지 않는다. 그 scan에 확인을 남기지 않은 살아 있는 lease가 있으면 지우지 않고, 새로 잡은 시각 뒤에 다시 본다. 최종 batch는 같은 격리 세대·같은 raw version과 인덱스·수용 공간·membership·relocation 정리 조건을 함께 검사하고, authority 삭제와 marker 종료를 같은 batch로 commit한다. 그 뒤에야 그 ID의 생성은 일반 `Missing` 경로를 탄다. 4의 판단과 최종 batch는 claim·renew와 별개 작업이다: claim·renew의 결과는 1~3만으로 정하고, 4의 Store 오류·지연·parse 실패는 claim·renew 실패로 세지 않으며 log에 남기고 다음 heartbeat에 다시 시도한다. 정리 입력(수용 공간 차감량과 대상 node, membership, relocation 상태)은 다음 중 하나로 확정될 때만 쓴다: (가) canonical JSON은 읽히고 손상이 `payload`(`ZLAU` envelope)에만 있으면, 독립적으로 decode·검증되는 JSON field의 값을 쓴다. (나) JSON 자체를 읽을 수 없어도 그 ID의 영구 세대 counter(`ObjectGeneration`·`AuthorityOwnerGeneration` 발급 counter)가 모두 `Missing`이면 할당된 적 없는 ID이므로 차감 없이 지우며, 최종 batch가 두 counter의 `Missing`도 함께 검사한다. 수용 공간은 node별 합계라 그 밖의 경우 차감량을 추측해 빼지 않는다. 이렇게 확정되지 않는 정리 입력이 있거나 결과를 알 수 없으면 격리를 유지하고(Framework는 그 ID·Store key를 log와 monitoring에 계속 드러낸다) [§10](#10-store-응답을-받지-못했을-때)으로 다시 확인한다.
5. **격리 중에는 바꾸지 않는다.** Authority를 바꾸는 모든 batch는 그 ID가 격리 중이 아님을 같은 요청에서 확인한다. 격리 전에 다른 batch가 먼저 commit해 raw version이 바뀌었으면 격리는 새 record부터 다시 판정한다.

새 durable 상태는 격리 lifecycle 하나다: domain 격리 revision 1개, 격리 ID마다 marker 1개, 격리 ID × 확인한 lease generation마다 확인 1개. Key preimage는 §3.4 표의 세 행이다. Value는 authority와 같은 canonical JSON이며 `recordVersion`은 1이다 — revision은 `{"recordVersion":1,"revision":"<부호 없는 10진수>"}`, marker는 `{"recordVersion":1,"kind":"actor|spot","id":…,"isolationGeneration":"<32자리 소문자 hex, 128-bit 무작위>","brokenRawVersion":"<provider raw version 문자열>","isolatedAtStoreMs":<q>}`, 확인은 `{"recordVersion":1,"isolationGeneration":…,"brokenRawVersion":…,"ownerId":…,"leaseGeneration":"<10진수>"}`. Key의 `{hex(IsolationGeneration)}`는 같은 32자리 hex, `{LeaseGeneration}`은 부호와 선행 0이 없는 10진수다. 같은 key·value 벡터를 zlink-wire Store record golden fixture에 더한다. 새 periodic timer와 object별 lease 갱신은 두지 않고 기존 heartbeat 주기를 쓴다. 동시에 처리할 격리·holder 수가 provider batch 한도를 넘으면 나눠 지우지 않고 격리를 유지한다.

## 4. 실행 중인 node와 제공 기능을 찾는다

Host는 자신의 network 주소, 실행 상태와 제공 기능을 Store에 게시한다. 이 정보를
[descriptor](../00-foundation/02-glossary.ko.md#descriptor)라고 한다. MeshNode, ClientServer server와
fanout publisher가 각각 자신의 descriptor를 게시하며 현재 host 실행 조합을 포함한다.

Framework가 Store에서 이 정보를 읽어 필요한 connection을 자동으로 구성하는 기능을
[automatic discovery](../00-foundation/02-glossary.ko.md#automatic-discovery)라고 한다. Framework는
descriptor 페이지를 읽은 뒤 그 host를 대상으로 삼기 전에 owner lease가 살아 있는지
확인한다. 판정 기준은 §4.1이 정한다.

| Descriptor 항목 | 계약 |
|---|---|
| Revision | Host가 descriptor마다 발급하는 0이 아닌 증가 값이다. Provider 전체에서 공유하는 counter가 아니다. 다음 값이 `2^63-1`을 넘으면 host를 `Error`로 바꾸고 게시를 중단한다. |
| Page | 항목은 `1..1000`개이며 저장 크기는 최대 4 MiB다. 다음 페이지를 읽는 값은 provider가 발급하고 Framework는 해석하지 않는다. |
| Descriptor 하나 | 저장 크기는 최대 1 MiB다. 등록 type 목록과 state adapter 지원 목록은 각각 최대 1,024개다. |

Framework는 목록을 읽기 전과 후에 변경 번호를 확인한다. 두 번호가 같을 때만 전체 페이지를
사용한다. Provider는 저장소 고유의 cursor를 Framework에 노출하지 않는다.

**Publisher가 이미 저장된 것과 같은 Revision으로 보낸 `RENEW`는 무해한 no-op이다.** Store는
이를 ignored/stale로 보고하고 descriptor를 다시 저장하지 않는다. Publisher는 게시 내용을
바꾸려면 반드시 Revision을 증가시켜야 한다 — Revision이 바뀌지 않은 `RENEW`는 여러 번
반복되더라도 error가 되지 않고 저장된 descriptor를 덮어쓰지도 않는다.

**Descriptor 내용을 바꾸는 runtime 호출은 그 변경을 반영한 다음 Revision의 게시를 그
호출에서 시작한다.** Host는 게시를 automatic discovery polling 주기까지 미루지 않는다 — 그
주기는 다른 host가 게시한 descriptor를 읽는 간격이며, 자신의 변경을 게시하는 시점을 정하지
않는다. 게시가 끝나는 시점은 host의 실행 모델을 따른다. 호출자는 호출이 반환한 시점에 새
Revision이 Store에 저장되어 있다고 가정하지 않는다.

**Automatic discovery coordinator는 자기 descriptor 게시를 실행 자원을 붙잡지 않고
기다린다.** Store 복구 뒤 재게시처럼 coordinator가 게시 완료를 확인해야 하는 경우에도
thread를 막는 동기 대기를 하지 않고, 게시 완료를 continuation으로 받는다. 같은
coordinator는 현재 게시가 끝난 뒤에 다음 snapshot을 처리해도 된다 — snapshot 처리 순서는
유지한다. 게시 대기 하나는 renew timeout 안에 끝난다. Renew timeout까지 확인되지 않은
게시는 그 회차의 게시 실패로 처리하고, 다음 갱신이 다시 게시한다. **Stop은 진행 중인 게시
대기를 취소하고, Store가 응답하지 않아도 renew timeout 안에 끝난다.** 취소 뒤 늦게 끝난
Store 요청은 coordinator가 다음 snapshot을 처리하거나 다시 게시하게 만들지 않는다.

`capacity`의 count와 `activationConcurrency.active`는 후보 선택과 운영 조회에 쓰는 복사본이며,
수락을 보장하지 않는다. 수용 공간은 Location Store의 atomic reservation이 확보하고, activation
수락은 target MeshNode가 자신의 admission으로 정한다. **이 count가 바뀐 것만으로 descriptor 게시나
Revision 증가를 시작하지 않는다.**

Host는 startup 중 descriptor 전체를 먼저 만든다. 크기 제한을 넘으면 일부를 자르거나 나누어
게시하지 않고 startup 전체를 실패시킨다. Application state의 format과 version은 descriptor에
넣지 않는다.

Descriptor가 있다는 사실만으로 message를 보낼 수 있는 것은 아니다. RouteMesh는
실제 connection의 handshake와 사용 승인까지, ClientServer는 Core의 연결 완료까지 끝나야 한다. 이 상태를
[ready](../00-foundation/02-glossary.ko.md#ready)라고 한다. Fanout subscriber는 publisher별 connection에서
첫 정상 application record 또는 형식이 올바른
[liveness beacon](../00-foundation/02-glossary.ko.md#liveness와-liveness-beacon)을 받은 뒤 ready다.
Liveness beacon은 publisher가 연결 상태를 확인하려고 보내는 전용 record이며 application
message가 아니다.

### 4.1 대상 descriptor의 owner lease 검증

Host가 정상 종료할 때 자신이 게시한 descriptor를 직접 지운다. Process가 그 전에 멈추면
descriptor를 지울 주체가 없고 기록은 Store에 남는다 — descriptor의 수명은 §11이 정한다.

Automatic RID를 쓰는 node의 routing ID는 host process마다 새로 만든다. 그래서 같은 설정으로 다시 시작한 host는
새 routing ID로 자신의 descriptor를 추가하며, 멈춘 host의 descriptor는 같은 endpoint를
가리킨 채 남는다. Store에는 한 endpoint를 가리키는 descriptor가 둘이 된다.

동일 endpoint를 가리킨다는 이유로 다른 RID의 descriptor를 self 또는 만료된 host로 판정하지
않는다. Self 식별은 node RID를 사용하며, 게시 host의 생존 여부는 이 절의 owner lease 검증으로
판정한다.

**Framework는 Store에서 읽은 descriptor를 대상으로 삼기 전에 그 descriptor를 게시한 host의
owner lease가 살아 있는지 확인한다.** 이 규칙은 Store descriptor로 연결 상대나 operation
대상을 정하는 **모든 경로**에 적용한다. 아래 표는 그중 자주 쓰이는 경로와 확인하지 않았을
때의 결과를 보이는 것이며, 여기 없는 경로를 규칙에서 빼지 않는다.

| 대상 선택 | 확인하지 않으면 생기는 결과 |
|---|---|
| Automatic discovery의 connection 구성 | 멈춘 host의 routing ID로 연결을 맺고, 그리로 보낸 message가 모두 전달되지 않는다. |
| 새 Actor·Spot의 배치 후보 | 멈춘 host를 골라 object를 만들 수 없고, 한 번도 사용하지 않은 ID까지 실패한다. |
| Instance Spot **cold activation**의 target | 멈춘 host를 골라 activation이 전달되지 않는다. |
| Relocation의 **최초** 이동 target 선택 | 멈춘 host로 옮기려다 실패하고, source의 상태 정리가 함께 막힌다. |
| RouteMesh·ClientServer의 select-one target | 멈춘 host를 골라 request가 전달되지 않는다. |
| 수동 object peer endpoint를 Store descriptor와 결합하는 경로 | 멈춘 host의 routing ID를 connection intent에 넣는다. |

Framework는 descriptor를 후보 집합이나 connection intent에 반영할 때, descriptor가 기록한
owner ID로 owner lease를 **exact read**한다. 그 read는 lease record의 bytes와 version,
만료 시각과 `StoreNow`를 함께 돌려준다. **Framework는 그 read가 돌려준 두 시각을 비교하고,
그 owner token의 `ExpiresAt`을 기억한다.** Descriptor 페이지를 읽을 때의 시각과 비교하지
않는다 — 두 읽기는 서로 다른 시점을 관측하므로 같은 lease를 구현마다 다르게 판정한다.

같은 descriptor revision과 같은 owner token(owner ID와 lease generation)을 사용하는
select-one은 Store를 다시 읽지 않는다. [§5.1](#51-실행권을-판정하고-다시-참여한다)의 확인한 Store 시각이 기억한 `ExpiresAt`에
닿지 않은 ready target만 후보로 사용한다. 자기 시계로 지난 시간을 세어 target을 빼지 않으므로, Store가 멈춘 동안에도 ready인 target은
후보로 남는다. 다시 읽은 lease의 `ExpiresAt`이 늘었으면 그 값으로 바꾼다. **Store를 읽지 않으므로 select-one은 손상된 read 결과를 만나지 않는다** — 손상
판정은 후보 집합을 만들 때 이미 끝나 있다.

**이미 이어진 peer가 보낸 것을 받을 때도 같은 규칙으로 기억한 값을 쓴다.** 받는 쪽이 보낸 node의 owner 값(`OwnerId`,
`LeaseGeneration`)을 쓰는 모든 경우에 적용한다. [§9.3](#93-source가-바뀐-뒤-끝난-request를-처리한다)의 source request 정보와
[Session·Actor binding §4](../04-session/02-session-actor-binding.ko.md#4-binding이-잇는-값과-보관하는-정보)의 bind가 그런 경우다.

- Peer admission이 끝났을 때 그 peer의 값이 없으면 바로 이 절의 검증을 시작한다. Admission은 그 검증을 기다리지 않는다.
- **기억한 값이 있으면 message 때문에 Store를 읽거나 진행 중인 읽기를 기다리지 않는다.** 기억한 값은 message를 받은 route의 peer와 mesh,
  Node RID, lifecycle generation이 모두 같을 때만 쓴다. 그 route는 지금 이어진 peer의 route이거나 그 RID의
  [종료된 admitted generation](../02-channel-transport/05-transport-liveness.ko.md#ended-admitted-generation)이어야 한다.
- `PollingInterval`마다 하는 descriptor 확인이 이어진 모든 peer의 descriptor와 owner lease를 검증하고, 성공하면 기억한 `ExpiresAt`을 새로
  고친다. Automatic discovery를 쓰지 않는 수동 연결도 같다. 그래서 한동안 message가 없던 peer의 `ExpiresAt`도 오래되지 않는다.
- 기억한 값은 다음 경우에만 버린다. 지난 시간이나 통신 실패로는 버리지 않는다. Store가 멈춘 동안에도 이어진 node 사이의 message를
  [§5](#5-store-장애-중-실행권과-새-작업-수용)의 표대로 처리하기 위해서다.
  - §5.1의 확인한 Store 시각이 `ExpiresAt`에 닿았다.
  - Store의 확정 응답이 그 lease를 다른 token이라고 했거나, `Missing`이라고 했고 아래의 정상 반납이 아니다.
  - 읽은 descriptor의 owner token이 기억한 값과 다르다. 이때는 새 token의 lease를 검증하기 전이라도 이전 값을 새 request와 bind에 쓰지 않는다.
  - §5.1대로 Store가 바뀐 것을 알았다.
- **정상 종료한 peer가 종료 전에 보내 Core가 이미 받아 둔 message는 끝까지 처리한다.** 기억한 값이 있는 동안 그 owner lease를 exact
  read한 결과가 `Missing`이고, 그 응답의 `StoreNow`가 기억한 `ExpiresAt`보다 앞이면 peer가 lease를 정상 반납한 것으로 본다. 그 peer는 새 대상
  선택에서 바로 제외한다. 이미 admission을 마친 RouteMesh route에서 받은 record의 source를 확인할 때만 기억한 값을 계속 쓰고, 다음 중 먼저
  일어나는 때에 버린다. 이미 버린 값은 늦게 도착한 응답으로 되살리지 않는다.
  - 위의 나머지 경우 가운데 하나가 일어났다. 곧 확인한 Store 시각이 `ExpiresAt`에 닿았거나, 다른 token을 읽었거나, Store가 바뀐 것을 알았다.
  - 그 peer의 [종료된 admitted generation](../02-channel-transport/05-transport-liveness.ko.md#ended-admitted-generation) 기록을 지웠다.
- 값을 버려도 이미 수락한 request에 기록한 source 정보는 바꾸지 않는다. 기존 binding의 fence는
  [Session·Actor binding §5](../04-session/02-session-actor-binding.ko.md#5-bind와-relay)를 따른다.
- 기억한 값이 없으면 message는 그 peer의 검증을 시작하거나, 이미 진행 중이면 그 검증을 함께 기다린다. 다른 peer의 message는 기다리지 않는다.
  검증은 이미 읽어 둔 그 peer의 descriptor가 있으면 그 descriptor의 lease만 읽는다. Lease가 다른 token이면 descriptor를 한 번 다시 읽어 검증한다.
  읽지 못하거나 검증을 통과하지 못하면 `Unavailable`이다.
- 자기 node의 owner 값은 Store에서 읽지 않는다. 이 host가 지금 가진 owner lease의 값을 쓴다.

Lease가 살아 있다는 판정은 다음 세 조건을 모두 만족하는 것이다.

1. Lease record의 owner ID가 descriptor가 기록한 owner ID와 같다.
2. Lease record의 lease generation이 descriptor가 기록한 lease generation과 같다.
3. Read가 돌려준 만료 시각이 같은 read의 `StoreNow`보다 뒤다.

이 세 조건을 만족하는 owner lease를 가진 descriptor의 목록이 live host descriptor 목록이다.
기록만 남은 descriptor는 live 목록에 포함하지 않는다.

Store의 시각을 기준으로 하는 이유는 host마다 지역 시계가 어긋나기 때문이다. 지역 시계로
비교하면 같은 lease를 host마다 다르게 판정한다.

이 검증은 새 target 선택과 connect·재연결 후보에 적용한다. 이미 admitted된 물리 연결에서
확정된 bound route를 사용하는 동안에는 lease 만료만으로 그 연결의 intent를 제거하지 않는다.
그 사용은 §5의 실행권과 §6.1의 해제 경계 안에서만 허용하며, 물리 연결의 liveness 규칙은
그대로 적용한다. 새 route를 조회하거나 만료 descriptor로 새 연결을 admission하는 근거가 아니다.

**세 조건 중 하나라도 어긋나면 그 descriptor를 후보에서 제외한다.** Owner lease read가
`Missing`을 돌려준 경우도 제외한다. 제외는 그 descriptor 하나에만 적용하며, 남은 후보로
대상 선택을 계속한다.

**Owner lease exact read가 만료 시각이 없는 `Found`를 돌려주면 만료가 아니라 손상으로
판정한다.** Lease는 언제나 양수 TTL과 함께 기록하므로 만료 시각이 없는 read 결과는 정상
경로에서 만들어지지 않는다. 없는 값을 만료로 해석하면 유효한 host의 descriptor를 후보에서
잘못 제외하고, 손상을 조용히 지나치면 그 다음 판정도 같은 record 위에서 이루어진다.

**한 번의 대상 선택이 읽은 descriptor 전부를 검증하기 전에는 target 선택, reservation과
connection intent 변경을 적용하지 않는다.** 여기서 "전부"는 그 operation이 후보로 고려한
descriptor를 말한다 — 후보에서 이미 제외된 것과 읽지 않은 것은 포함하지 않는다. 만료 시각이 없는 `Found`를 하나라도 받으면
다음과 같이 끝낸다.

| 호출 형태 | 처리 |
|---|---|
| Application 호출이 기다리는 create·activation·relocation | `InternalFailure`로 끝낸다. 남은 후보로 계속하지 않는다. |
| Background로 도는 discovery reconciliation과 수동 peer 결합 | 그 snapshot의 변경을 하나도 적용하지 않는다. 이미 맺은 connection은 그대로 둔다. |

§4.1 첫 표의 대상 선택 경로는 **대상 후보에서 죽은 host를 빼는 규칙**을 따른다. 남은 후보가 message를 받을 수
있는 상태인지는 앞 절의 ready 판정으로 따로 확인한다.

이 규칙은 **descriptor를 후보 집합이나 connection intent에 처음 넣는 단계에만** 적용한다. 이미 정해진 owner나 확정한 target을
lease 만료를 근거로 교체하지 않는다 — 선택 후의 장애 처리는
[장애와 failover 정책](06-failure-failover-policy.ko.md)이 소유한다. Store 장애 유예 중
connection intent를 어떻게 유지하는지는 §10이 소유한다. 그 유예 동안에도 **마지막 owner
lease read에서 얻은 만료 시각이 지난 descriptor는 새 target 선택에 사용하지 않는다** —
select-one의 후보 갱신도 여기에 포함한다.

Object Server descriptor에는 `Server` role, node-wide placement weight, node별 Actor·Spot
count와 limit, 지원하는 Spot stable type, Entry Spot ID가 있다.

여러 target 후보에 새 object를 배정할 상대 비중을
[weight](../00-foundation/02-glossary.ko.md#weight)라고 한다. 값이 클수록 다른 조건이 같은 후보보다 자주
선택하며, 처리 가능한 동시 작업 수를 뜻하지 않는다.

| 설정 | 범위와 의미 |
|---|---|
| Weight | `0..10000`, 기본값 100이다. 0이면 새 object를 배치하거나 relocation할 node를 선택할 때 제외한다. |
| Actor·Spot 전체 limit | 기본값 0은 제한 없음이다. 양수는 `1..2^31-1`이다. |
| User·Instance Spot type limit | 기본값 0은 제한 없음이다. 양수는 `1..2^31-1`이다. |
| 음수 limit | Startup configuration error다. |

Entry Spot은 Spot 수에 포함하지 않는다. Entry Spot의 Actor는 Actor 전체 사용량에 포함한다.
Actor type별 limit은 없다. Location Store에 기록한 현재 사용량과 확보한 수용 공간이 최종
기준이다. Descriptor의 count는 운영자가 상태를 확인하기 위한 복사본이다.

Actor를 배치하거나 Entry Spot으로 보낼 때는 target descriptor, host 실행 세대와 Entry Spot
ID를 함께 고정한다. SpotId 문자열을 분석하여 이 관계를 계산하지 않는다.

Framework는 §4.1이 정한 owner lease 생존, `Serving` 상태와 남은 수용 공간을 확인한다. Location Store에서
현재 사용량과 다른 작업이 확보한 양을 한 번에 검사한 뒤 weight 비율로 target을 고른다.
Weight 0으로 바뀌어도 이미 Ready인 object나 완료된 reservation을 취소하지 않는다.

Topology 열거는 MeshNode descriptor만 대상으로 한다. ClientServer channel과 fanout channel의
상태는 [Runtime 상태와 운영 진단 §5](../06-observability/01-runtime-monitoring.ko.md#5-topology-상태--routemeshclientserverautomatic-fanout)로
확인한다(§7.4에서 다시 인용한다).

<a id="5-store-연결이-끊기면-이전-owner의-새-작업을-막는다"></a>
## 5. Store 장애 중 실행권과 새 작업 수용

**Location Store에 닿지 못한다는 이유만으로 실행 중인 객체를 내리지 않는다.** Store가 멈추면 누구도 owner를 바꿀 수
없으므로, 이미 실행 중인 Actor·Spot은 Store가 돌아올 때까지 시간 제한 없이 message와 timer를 처리한다. 객체를 내려야
하는 것은 Store는 동작하는데 이 host만 닿지 못하는 경우다. 그때는 다른 host가 같은 객체를 만들 수 있다. 이 절은 두 경우를
구별하는 방법을 정한다. 어떤 경우에 실행이 겹치지 않고 어떤 경우에 겹칠 수 있는지는 [§5.2](#52-실행이-겹치지-않는-범위와-남는-위험)가 정한다.

Location runtime이 실행권을 host마다 하나로 판정하고 기존 execution gate가 그 결과를 적용한다. 다른 모듈은 실행권을 따로
판정하지 않는다.

| 상태 | 뜻 | 새 작업 |
|---|---|---|
| 열림 | 실행권이 있다. Store에 닿지 못하는 동안에도 열림일 수 있다. | 받는다. Store가 필요한 작업만 아래 표대로 실패한다. |
| 잠시 닫힘 | 실행권을 확인하는 중이다. 다시 열릴 수 있다. | `ShuttingDown`으로 끝낸다. 이미 받은 것은 보류한다. |
| 폐기 | 실행권을 잃었다. 그 객체를 다시 열지 않는다. | 받지 않는다. [§5.1](#51-실행권을-판정하고-다시-참여한다)의 정리를 한다. |

**Location Store를 사용하는 모든 host는 startup에서 다음 관계를 검증한다.** 각 node의 접속
식별자를 자동으로 만들었는지 수동으로 지정했는지와는 관계없다.

```text
max(renew interval, renew timeout) + renew timeout < owner lease TTL - owner lease fencing margin
0.0005 × (owner isolation timeout + owner lease fencing margin) + 1초 <= owner lease fencing margin
(10초 + renew timeout + owner lease TTL) + (renew interval + renew timeout + 5초)
    < owner isolation timeout + owner lease fencing margin
```

- 첫째 식은 갱신이 한 번 실패해도 lease가 끝나기 전에 다시 시도할 수 있게 한다.
- 둘째 식은 Store 시각이 실제보다 빨리 갈 수 있는 양이 fencing margin 안에 드는지 본다. 0.0005와 1초는
  [etcd provider §4.1](07-location-store-etcd.ko.md#41-store-시각이-지키는-성질)이 정한 상한이며, 직접 구현한 Location Store에도 같은
  식을 쓴다. 기본 margin 5초에서는 owner isolation timeout이 약 2시간 13분을 넘을 수 없다.
- 셋째 식은 다른 host가 객체를 가져갈 수 있는 때보다 만료 소식이 먼저 오는지 본다. 첫 괄호는 이 host가 만료로 보는 가장 늦은
  시각이고(§5.1의 규칙 2), 둘째 괄호는 상대가 만료 뒤의 Store 시각을 읽고 다음 ACK로 알릴 때까지다. 5초는 RouteMesh의
  probe 주기([Transport liveness §3](../02-channel-transport/05-transport-liveness.ko.md))다. 기본값은 `43 + 13 = 56 < 65`다.

| 설정(host 하나 기준) | 기본값 |
|---|---:|
| Renew interval | 5초 |
| Owner lease TTL | 30초 |
| Renew timeout | 3초 |
| Owner lease fencing margin | 5초 |
| Owner isolation timeout | `owner lease TTL + 30초`(기본 TTL에서 60초) |

모든 값은 양수여야 한다. 위 관계를 위반하면 startup error다. **같은 Location Store namespace를 쓰는 모든 host는 fencing margin,
그리고 owner isolation timeout에서 owner lease TTL을 뺀 값을 같게 설정해야 한다.** 해제하는 host의 값이 옛 owner의 값보다 작으면
해제 대기([§6.1](#61-read와-cas))가 짧아져 실행이 겹칠 수 있다. 이것은 운영 요구이며 Framework는 host끼리 설정을 교환해 검사하지 않는다.
Isolation timeout을 지정하지 않으면 TTL이 host마다 달라도 이 요구를 지킨다.

다음 갱신은 직전 갱신을 시작한 시각에서 renew interval 뒤에 시작하며, 직전 갱신이 아직 끝나지 않았으면 끝난 뒤에 시작한다.
Owner lease 갱신 한 번이 host 전체의 실행권을 갱신한다. 객체마다 갱신하지 않는다. Automatic RID descriptor 등록도 같은 host
실행 조합을 사용한다.

**Store에 닿지 못하는 동안의 새 작업.** 상태가 열림이면 다음과 같이 나뉜다. Store 장애만으로 상태를 바꾸지 않는다.

| 작업 | Store에 닿지 못하는 동안 |
|---|---|
| 이 host가 실행 중인 Actor·Spot의 message, Spot timer, 확정된 binding과 그 Session | 그대로 처리한다. |
| 위치를 이미 아는 다른 host의 Actor·Spot으로 보내기 | 그대로 처리한다([§7.3](#73-이전-owner로-도착한-message를-새-owner에게-전달한다)의 cache 규칙). |
| 위치를 모르는 대상 찾기, 객체 생성, factory·restore 결과 확정 | `Unavailable`로 끝난다. |
| 새 relocation 시작, 수용 공간 변경, descriptor 게시, automatic RID owner 변경 | 하지 않는다. 진행 중인 relocation은 [Relocation flow §9](04-relocation-flow.ko.md#9-timeout-failure와-cancellation)의 실패 표를 따른다. |

**잠시 닫힘에서 막는 것과 보류하는 것.** 위 표의 모든 새 작업과 새 callback 시작을 막는다.

- 이미 local queue가 받은 미시작 작업과 이미 queue에 들어간 timer tick은 보류한다. Gate가 다시 열리면 아래에서 실행하지 않는다고
  정한 작업을 빼고 한 번 실행하며 재생성하거나 재전송하지 않는다.
- 닫혀 있는 동안 새로 들어온 operation은 queue에 받지 않고 `ShuttingDown`으로 끝낸다. 이때 이 host가 위치를 모르는 대상을 새로
  찾거나 객체를 새로 만들려고 하면 그것도 `ShuttingDown`으로 끝난다. 위 표의 `Unavailable`은 상태가 열림일 때의 결과다.
- Timer의 아직 queue에 넣지 않은 tick은 넣지 않고 보존하며, 다시 열린 뒤
  [Spot timer](../03-spot-actor/10-spot-timer.ko.md) 규칙에 따라 전달한다.
- **보류는 operation의 deadline과 취소를 연장하지 않는다.** Caller는 gate를 기다리지 않고 자기 deadline이나 취소로 끝난다. 이 host는 gate가 다시
  열릴 때 보류한 작업마다 실행할지 정한다. Deadline이 이미 지났거나 취소된 것으로 확인된 작업은 실행하지 않고 permit을 반환한다. Deadline이
  닫히기 전에 지났는지 닫힌 동안 지났는지는 따지지 않는다. Caller가 끝난 뒤 같은 일을 다시 요청했을 수 있어, 오래 보류한 request를
  실행하면 두 번 실행되기 쉽기 때문이다.
  - 다른 host가 보낸 Spot request는 `ChannelHeader.deadline`으로, Actor request는
    [`ActorRequest.deadline_unix_ms`(command 25)](../02-channel-transport/06-wire-protocol.ko.md#actor-typed-message-profile)로 판정한다.
    Source는 그 요청에 실제로 적용한 timeout이 끝나는 시각을 적는다. Target은 받은 때 남은 시간을 한 번 계산하고 이후에는 단조 시계로 잰다.
    값이 없거나 받은 때 이미 기한에 이르렀으면 기한이 없는 요청으로 보아 실행한다.
    [Spot 주소 메시징 §5](../03-spot-actor/06-spot-address-messaging.ko.md#5-existing-owner를-향한-direct-call과-완료-경계)에 따라 Spot의 기한을 읽을 수 없을 때도 같다.
  - 전달되지 않은 취소는 이 host가 알 수 없으므로 판정에 쓰지 않는다.
  - Deadline이 없는 one-way send와 timer tick은 위 규칙대로 실행한다.
  - Gate가 열린 뒤에 deadline이 지난 request는 [Submit과 완료 §9](../01-execution/01-submit-and-completion.ko.md#9-request-completion--완료-경쟁과-timeout-budget)에 따라 기존 순서에서 실행한다.
- 이미 시작한 작업의 결과 처리와 정리는 별도 deadline 안에서 진행할 수 있다. 무효가 된 owner 자격으로 새 Store 변경을
  만들지 않는다.

Startup의 최초 owner lease claim도 갱신과 같은 Store 요청이며 renew timeout 안에 끝낸다.
요청을 시작한 뒤 timeout이나 provider error를 받으면 §10대로 같은 key를 다시 읽어 결과를
확인하되, 이 확인도 같은 renew timeout 안에서 한다. Renew timeout까지 lease를 확인하지
못한 host는 잠시 닫힘 상태로 startup을 마치고 renew interval마다 claim을 계속하며, 확보한 뒤에 descriptor를
게시한다. Descriptor 게시 확인은 `Serving` 전이의 필수조건이다 — host는 게시를 확인하기 전까지
[`Preparing`](05-host-relocation-flow.ko.md#3-host-state와-완료-결과)이고, `Serving` 전이는 그 절의 준비 완료
조건을 따른다. Lease를 확보한 뒤 timeout이나 provider error로 게시 결과를 받지 못하면 §10대로 다시 확인하고,
그래도 확인하지 못하면 host는 `Preparing`으로 startup을 마치고 renew interval마다 게시를 다시 시도한다.
다른 owner의 점유로 인한 확정 거절은 startup error다.
Fixed RID 재claim의 무효 관찰 뒤 대기와 유효 lease의 `Conflict` 처리는
[MeshNode §3.3](../03-spot-actor/03-mesh-node.ko.md#33-fixed-rid)을 따른다.
그 밖의 claim 결과 `Conflict`와 `GenerationExhausted`는 startup 오류다. Caller가 startup을
cancellation하면 startup은 취소로 끝나며 이 규칙으로 성공이 되지 않는다. 이미 시작한 claim은
§10대로 같은 key를 다시 읽어 확인하고, 확인된 lease는 정상 해제하며 heartbeat를 시작하지 않는다.
이 확인과 해제는 startup의 renew timeout에 묶이지 않는다. Host의 Stop deadline이 유일한 기한이며,
그 안에서 시작한 claim 요청의 결과를 끝까지 받고, 결과를 받지 못하면 §10대로 다시 읽고, 자기 lease로
확인되면 해제한다. Stop deadline이 먼저 끝나면 Store를 더 부르지 않고 lease는 TTL 만료에 맡기며,
진단 레코드 한 건(`location.startup_claim_cleanup_abandoned`)을 남긴다.

### 5.1 실행권을 판정하고 다시 참여한다

**지난 시간을 세어 lease가 끝났다고 짐작하지 않는다.** Lease의 만료 시각은 Store 시각으로 적혀 있고, Store가 멈추면 Store 시각도
멈춘다. 이 host는 Store 시각을 직접 받거나 다른 host에게서 들어서 만료를 안다. 아무에게서도 듣지 못할 때만 자기 시계를 쓴다.

**Store ID.** Store ID는 namespace마다 하나인 무작위 16 bytes 값이다. 한 mesh에 서로 다른 namespace를 쓰는 host가 섞여
있어도 남의 Store 시각을 자기 lease에 적용하지 않고, 비워진 Store에 옛 process가 모르고 다시 들어가지 않기 위해 쓴다. 저장
형식과 만드는 절차는 [Location Store §8.1](02-location-store.ko.md#81-store-id)이 정한다.

- Host는 저장 형식을 먼저 판정한다([Location Store §8.2](02-location-store.ko.md#82-저장-형식)). Store ID가 이미 있어도 이 판정을 건너뛰지 않는다. 그다음 최초 claim 전에 Store ID를 읽어 기억하고, 값이 없으면 만든다. **기억한 값이 있는 process는 만들지 않는다.** 비워진 Store에 옛
  process가 새 값을 만들면 Store가 바뀐 것을 모르게 되기 때문이다.
- 저장 형식을 준비하는 batch와 owner lease를 새로 얻는 batch에는 기억한 Store ID의 `Value` 조건을 넣는다. 이 batch가 `Conflict`이면 Store ID를 다시 읽는다. 다른
  쓰기에는 이 조건을 넣지 않는다. 그 쓰기들은 자기 owner lease나 방금 읽은 record의 version을 조건으로 가지므로 비워진 Store에서
  이미 거절된다([§6.1](#61-read와-cas)).
- 기억한 값과 다르거나 값이 없으면 **Store가 바뀐 것**이다. 모든 객체를 폐기하고, 기억한 Store ID·확인한 Store 시각·generation 시작값과
  위치 cache처럼 옛 Store에서 읽은 값을 모두 버린 뒤, **새 `OwnerId`를 만들어** 다시 참여한다. 순서는 처음 시작하는 host와 같다: 저장 형식 판정, Store ID,
  저장 형식 준비, owner lease claim, descriptor 게시. 다시 참여할 때는 앞의 세 단계도 합쳐서 renew timeout 안에 끝낸다. 넘기면 그 시도를 실패로 세고 다음
  renew interval에 처음부터 다시 한다. 같은 `OwnerId`를 쓰면 비워진 Store가 같은 `LeaseGeneration`을
  다시 발급해, 늦게 도착한 옛 쓰기가 새 lease의 것으로 받아들여질 수 있다. 이렇게 값을 버린 process는 기억한 값이 없으므로, 비워진
  Store에 다른 host보다 먼저 닿으면 Store ID를 만든다. 폐기를 이미 기록했으므로 Store가 바뀐 것을 모르고 이어 가는 일은 없다.

**소식과 상대.** Host는 RouteMesh의 `livenessAck`에 자기가 **Store에서 직접 받은 응답 가운데 가장 큰 Store 시각**과 그 Store ID를
싣는다([Transport liveness §3](../02-channel-transport/05-transport-liveness.ko.md)). 받은 응답이 없으면 비운다. 다른 host에게서 들은
값은 다시 전하지 않는다. 이 절에서 **상대**는 ready인 RouteMesh peer 가운데, 지금 연결에서 이 host와 같은 Store ID의 소식을 한 번
이상 준 peer다. 연결이 끊기면 상대가 아니며, 다시 이어져도 새 연결에서 소식이 올 때부터 상대다. 객체를 만들지 않는 host도 소식을 주면
상대다. 소식이 빈 peer와 `not_required` peer는 상대가 아니다.

**확인한 Store 시각**은 이 host가 직접 받은 응답과, 같은 Store ID의 소식 가운데 가장 큰 Store 시각이다. 늦게 읽은 소식, 중복된
소식, 이미 끊긴 연결에서 받은 소식도 쓴다. 그 시각이 이미 지났다는 사실은 변하지 않기 때문이다.

다음 규칙으로 상태를 정한다. 새 turn을 시작하기 전에 받은 소식을 모두 반영하고 규칙 1~4를 확인한다.

1. **다른 owner를 확인하면 폐기한다.** Store의 확정 응답(`Conflict`, `Missing`, 다른 token)으로 자기 owner lease가 없거나
   다른 token임을 확인하면 이 host의 모든 객체를 폐기한다. 객체 하나의 authority가 다른 owner나 다른 incarnation으로 바뀐 것을
   확인하면 그 객체만 폐기한다. 통신 실패는 확정 응답이 아니다.
2. **Lease의 만료를 확인하면 폐기한다.** 확인한 Store 시각이 자기 lease의 `ExpiresAt`에 닿으면 이 host의 모든 객체를 폐기한다.
   결과를 모르는 갱신이 있으면 그 갱신이 반영됐을 때의 만료까지 기다린다. 이렇게 늦춰 보는 갱신은 마지막 성공 갱신의 요청
   시작부터 **10초 안에**(10초 포함) 시작한 것뿐이다. 만료는
   `마지막 성공 응답의 ExpiresAt + (그 갱신의 요청 시작 − 마지막 성공 갱신의 요청 시작) + renew timeout`으로 본다. 기본값에서
   마지막 성공 갱신의 요청 시작부터 43초가 가장 늦다. 10초를 넘겨 시작한 갱신은 결과를 몰라도 만료를 늦춰 보지 않는다.
   한도가 없으면 만료 소식을 들은 host가 계속 실행을 늘릴 수 있기 때문이다.
3. **오래 혼자이면 닫고, 계속 혼자이면 폐기한다.** 마지막 성공 갱신의 요청 시작부터 owner isolation timeout이 지났고 상대가 하나도
   없으면 **잠시 닫힘**으로 바꾼다. 닫은 때부터 상대가 없는 상태가 15초 동안 이어졌으면 모든 객체를 폐기한다. 그 전에 상대가 생기면 이
   규칙으로 닫은 까닭은 없어진다. 15초를 두는 까닭은 Store가 멈춘 동안 연결이 잠깐 끊겼다고 모든 객체를 내리지 않기 위해서다.
   첫 갱신 전에는 성공한 claim 요청의 시작 시각을 쓴다.
   - **객체를 만들 수 있는 host에만 적용한다.** Object Server가 아닌 host는 다른 host가 가져갈 객체를 갖고 있지 않으므로 혼자여도 닫지 않는다.
   - **가져갈 host가 없으면 닫지도 폐기하지도 않는다.** 마지막으로 끝까지 읽은 MeshNode descriptor 목록에 객체를 만들 수 있는 다른
     host가 없었던 경우다. 자기 MeshName의 목록에 그런 host가 없으면, host는 갱신에 성공할 때마다 namespace 전체의 MeshNode
     descriptor(prefix `mesh-node\0`)를 확인한다. 같은 namespace의 다른 MeshName도 같은 객체를 만들 수 있기 때문이다. 목록 읽기가
     실패하면 앞의 목록을 그대로 쓰고, 한 번도 끝까지 읽지 못했으면 다른 host가 있는 것으로 본다.
4. **멈췄다 깨어나면 닫고 확인한다.** 직전 갱신 시도의 시작부터 `renew interval + renew timeout`(기본 8초)이 넘도록 다음 시도를
   시작하지 못했으면 process가 멈췄던 것이다. 새 turn을 시작하기 전과 다음 갱신을 시작하기 전에 모두 이것을 확인한다. 갱신이 먼저
   실행되어 직전 시도의 시각을 덮으면 멈췄던 사실을 잃기 때문이다. 멈췄던 것이면 다음 순서를 따른다.
   1. **잠시 닫힘**으로 바꾸고, 그때의 상대를 모두 적는다.
   2. 갱신 하나를 시작하고, 적은 상대마다 **새 ID의 probe**를 보낸다. 기다리던 이전 ID는 새 ID로 바꾼다.
   3. 갱신이 끝나고, 적은 상대마다 새 ID의 ACK가 오거나 연결이 끊기면 이 확인을 끝낸다.
   4. 처음 닫은 때부터 15초가 지나면 오지 않은 ACK와 끝나지 않은 갱신을 더 기다리지 않고 이 확인을 끝낸다.
   5. 확인하는 동안 다시 멈췄던 것을 알면 상대를 다시 적고 갱신과 새 ID의 probe부터 다시 한다. 15초는 처음 닫은 때부터 잰다. 다시
      깨어났을 때 그 15초가 이미 지났으면 앞의 확인은 끝난 것이다. 이번에 멈췄던 것은 1부터 새로 닫고 확인하며 15초도 새로 잰다. 그러지
      않으면 오래 멈췄던 host가 아무것도 확인하지 않고 연다.

**닫은 까닭이 모두 없어져야 연다.** 닫는 까닭은 셋이다: 규칙 3, 규칙 4, 그리고 새 claim의 descriptor 게시를 아직 확인하지 못한 것(startup의 첫
claim과 폐기한 뒤의 재참여). 하나가 없어질 때마다 규칙 1~4를 다시 확인하고, 남은 까닭이 없을 때만 연다. 폐기한 객체는 이때도 다시 열지
않으며, host는 새로 만드는 객체부터 받는다. 규칙 4의 확인이 끝나기 전에 갱신이 성공하거나 상대가 생겨도 열지 않는다.

**시계.** 규칙 3과 4의 경과 시간은 host가 suspend된 동안에도 진행하는 단조 시계로 잰다. 플랫폼이 그런 시계를 주지 않으면 단조 시계의
경과와 wall clock의 경과 가운데 큰 값을 쓴다. Wall clock이 앞으로 뛰면 필요 없이 닫고 확인할 뿐이고, 규칙 3의 15초는 닫은 뒤부터 새로
재므로 그것만으로 객체를 폐기하지 않는다.

**Store가 돌아오면** renew interval마다 하던 갱신이 결과를 정한다.

- **같은 token의 갱신이 성공하면 그대로 이어 간다.** 규칙 3으로 닫은 까닭은 없어진다. 이미 폐기한 객체는 되살리지 않는다. 객체를 하나씩 다시 읽지 않는다. 만료된 token의 갱신은
  거절되므로 갱신이 성공했다면 lease는 한 번도 끊기지 않았고, 유효한 lease를 가진 owner의 객체는 다른 host가 해제하거나 가져갈 수
  없기 때문이다(§6.1). 결과를 모르던 개별 Store 요청은 [§10](#10-store-응답을-받지-못했을-때)대로 확인한다.
- **갱신이 확정 응답으로 거절되면** 규칙 1에 따라 폐기한다.

**폐기한 host는 빈 상태로 다시 참여한다.** 폐기는 즉시 기록(latch)하며 다음 turn까지 미루지 않는다. 기록한 뒤에는 peer나 Store가
돌아와도, 새 claim이 성공해도 그 객체를 다시 열거나 복원하지 않는다.

- 아직 시작하지 않은 queue 작업과 timer는 callback을 실행하지 않고 실행권 상실(`NotFound`)로 끝난다. Queue·timer·binding·지연
  completion을 정리하고 메모리의 상태를 버린다.
- Owner lease를 잃었으면 같은 process가 같은 `OwnerId`로 새 `LeaseGeneration`을 claim한다(Store가 바뀌었거나 되돌아갔으면 새 `OwnerId`). 이 claim은 이미 시작한 callback의 종료를
  기다리지 않는다. 그 callback이 만드는 Store 변경은 옛 token을 쓰므로 Store가 거절한다. 종료를 기다리면 오래 실행되는 callback 하나가
  host 전체의 재참여를 막는다.
- **폐기했지만 owner lease는 잃지 않았으면** 그 token을 계속 쓴다. 규칙 3으로 폐기했거나, 규칙 2로 만료를 확인했다고 보았는데 결과를 모르던
  갱신이 실제로는 반영됐던 경우다. 같은 token의 갱신이 성공하면 새 claim과 아래의 다시 게시를 하지 않고, 닫은 까닭이 모두 없어진 뒤 새로 만드는 객체부터
  받는다. 폐기한 객체의 record는 유효한 자기 token으로 정리한다.
- 새 claim이 성공하면 새 `LeaseGeneration`을 기록한 descriptor를 §4의 Revision 증가와 `Renew` intent로 다시 게시한다. **일반 새
  작업은 이 게시가 Store에 반영된 것을 확인한 뒤에 받는다.** 먼저 열면 다른 host가 옛 descriptor를 보는 동안 새 token으로 작업을
  시작하게 된다. 게시 결과가 불확정이면 §10으로 확인한다. 새 `OwnerId`로 참여할 때
  Store에 있는 같은 MeshName·RID의 descriptor에 따라 다음과 같이 한다.
  - **Node 실행 세대도 같으면** 거기 적힌 `OwnerId`가 옛것이어도 이 process 자신의 것이다. 해제 대기 없이, 읽은 `StoreVersion`을 조건으로
    바꾼다.
  - **Node 실행 세대가 다르면** 다른 process가 그 RID를 쓰는 것이다. Fixed RID는
    [MeshNode §3.3](../03-spot-actor/03-mesh-node.ko.md#33-fixed-rid)대로 그 owner lease가 유효하면 바꾸지 않고, 무효이면 해제 대기 뒤에
    바꾼다. 바꾸지 못하는 동안 이 host는 게시를 확인하지 못했으므로 닫혀 있고, renew interval마다 다시 확인한다. Automatic RID는 그
    descriptor를 바꾸지 않고 새 UUID도 만들지 않으며, 이미 실행 중인 host이므로 `Error`로 바꾸고 게시를 중단한다
    ([RID 충돌](../02-channel-transport/04-network-listener-identity.ko.md#62-rid-충돌과-lifecycle)).
  - **그 key의 descriptor가 `Missing`이면** `Missing`을 조건으로 새로 만든다.
- Store 후퇴를 감지하면([Location Store §1](02-location-store.ko.md#1-범위와-독자)) 규칙 1~4와 관계없이 모든 객체를 폐기하고, Store가 바뀐 때와
  같이 **새 `OwnerId`로** 다시 참여한다. 되돌아간 counter가 같은 `LeaseGeneration`을 다시 발급할 수 있기 때문이다. 다른
  owner의 Store record를 지우거나 namespace를 비우는 것을 허용하는 뜻은 아니다.
- User Spot을 폐기할 때 그 Spot이 target으로 수락한 incoming Join attempt 중 검증된 cutover 전인 것은
  [Relocation flow §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)에 따라 이 폐기 기록으로 끝난다. 폐기 기록과
  cutover 검증의 순서는 그 attempt를 소유한 실행 경계에서 한 번만 확정하며, 이 종료는 cutover 도착이나 handler turn을 기다리지 않는다.
- User Spot이 폐기되면 이 host에 있는 그 incarnation의 local member Actor도 함께 폐기한다. Local member 하나가 폐기되어도 Spot과
  다른 member는 그대로다. 폐기한 member의 record는 공유 gate에서도 폐기 기록으로 막는다. 다른 host의 member Actor는 포함하지 않는다.
  그 Actor의 실행권은 그 host가 판정한다.
- Relocation 진행 중인 객체(source와 target 모두)는 Relocation flow §9의 실패 표와 이 문서 §10으로 먼저 결과를 정한다. 그 뒤 source가
  owner로 남았고 이 host가 그 사이 owner lease를 잃었으면 그때 폐기하고 아래 정리를 한다. `Closing` 객체는 자기 lifecycle 절차를
  따른다.
- **만드는 중인(`Creating`) 객체도 함께 폐기하며, 만들기가 끝나기를 기다리지 않는다.** 이미 시작한 factory·초기화·생성 callback은
  끝까지 실행될 수 있지만, 그 결과로 `Ready`를 기록하거나 queue를 열지 않는다. 새로 얻은 token으로 이어서 만들지도 않는다. 생성을
  요청한 operation과 그 생성에 합류한 operation은 이미 확정된 결과가 없으면 `Unavailable`로 한 번 끝나며, 기다리던 message의 handler는
  실행하지 않는다. 남은 예약은 자기 token이 유효하면 `Abort`로, 무효이면 [§6.1](#61-read와-cas)의 reservation 해제로 지우고, 어느 쪽에도
  해제 대기를 두지 않는다. 폐기 전에 제출한 `Ready` 기록의 결과를 모르면 §10으로 확인하고, 반영됐으면 폐기한 `Ready` 객체로서 아래
  정리를 한다.

**폐기한 객체의 authority를 정리한다.** 정리는 Store가 돌아온 뒤 Location repository 한 곳이 객체 하나씩 수행한다. Actor 하나의 정리
batch는 그 Actor 하나만 다루며, 다른 Actor의 authority·수용 공간·membership row를 같은 batch에 묶지 않는다. 그 batch에는 §6.1이 요구하는
condition(authority `StoreVersion`, owner lease, descriptor, 수용 공간)과 그 Actor의 조회용 index 변경, member Actor면 그 Actor의
membership row 제거를 포함한다. 객체마다 Store exact read 결과로 다음 중 하나를 적용한다.

- Authority가 같은 자기 owner·node lifecycle·`ObjectGeneration`·`AuthorityOwnerGeneration`이고 현재 자기의 유효 lease token을
  가리키면, 현재 읽은 `StoreVersion`을 조건으로 §6.1의 `Delete`를 수행한다.
- Authority가 같은 incarnation이지만 무효가 된 자기 옛 token을 가리키면, 애플리케이션의 생성 호출 없이 이 정리가 §6.1의 해제를
  시작한다. **이 경우에는 해제 대기를 두지 않는다.** 해제 대기는 옛 owner가 아직 실행 중인지 모르는 다른 host를 위한 것인데, 이 객체를
  실행하던 것은 이미 폐기를 기록한 이 process 자신이기 때문이다. Authority `StoreVersion`·owner lease 무효·descriptor·수용 공간을 한
  batch의 조건으로 검사해 authority와 수용 공간을 해제한다. 새 incarnation을 만들지 않으며, 무효 token으로 `Delete`하지 않는다.
- 다른 owner·incarnation으로 바뀌었거나 authority가 `Missing`이면 그 객체의 정리를 끝낸다.

폐기한 User Spot은 폐기한 local member Actor의 정리 완료를 모두 확인한 뒤 정리한다. Spot 자신도 위 세 경우를 따른다.

- Spot 정리는 그 Spot이 폐기 전에 수락한 membership 추가 operation(다른 node에서 오는 target Join attempt와 같은 node의 Join 모두)이
  모두 settle된 것을 확인한 뒤 시작한다. Target Join attempt는
  [Relocation flow §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 pre-cutover 종료 규칙(폐기
  기록 포함), Relocation flow §9와 이 문서 §10으로 settle된다. 같은 node의 Join은 폐기 기록 뒤 transaction을
  다시 제출하지 않고 §10의 재확인으로만 결과를 확정한다. 이 확인은 기존 operation의 continuation으로
  받으며 handler turn에서 기다리거나 새 gate·queue를 만들지 않는다. 어느 경로든 commit이 확인된 Actor는
  그 Spot의 local member가 된 것이므로 위 폐기·정리 규칙을 적용하고 row 제거를 확인한다. Source가 owner로
  확정되면 그 attempt는 더 이상 row를 추가하지 않는다.
- 그 뒤 그 SpotId·`ObjectGeneration`의 membership snapshot을 끝까지 읽어 row가 하나도 없음을 확인한 뒤에만
  `Delete`나 해제 batch를 제출한다. 폐기한 incarnation의 gate가 닫혀 새 가입을 수락하지 않고, 이미 수락한 operation은 snapshot 전에
  settle되므로 snapshot 뒤에 새 row가 commit되지 않는다. Store failure나 끝까지 읽지 못한 scan은 빈 membership으로 보지 않는다. 살아
  있는 owner의 Actor가 `Missing` Spot을 가리키지 않게 하기 위해서다.
- 다른 host member의 row가 남아 있으면 Spot authority를 바꾸지 않고 기존 renew interval마다 재확인한다. 그 row는 해당 owner의
  leave·destroy, 그 ActorId의 생성 operation이 시작하는 §6.1 Actor 해제, 또는 이 Spot의 lease도 무효가 된 뒤 생성
  operation이 시작하는 §6.1 Spot 해제로만 줄어든다. Owner가 끝난 remote member가 남고 생성 호출이
  없으면 이 Spot record는 남는다. §11의 owner 정리는 종료 token과 일치하는 record만 회수하므로, 폐기
  record가 옛 token을 가리키면 정상 종료 뒤에도 남을 수 있으며 해제는 §6.1의 조건을 만족하는 생성
  operation을 따른다. Local 폐기만으로 다른 owner의 Actor나 그 row를 지우지 않는다.
- 폐기한 Spot의 record를 읽은 `GetOrCreate`는 그 owner lease가 유효하면 §7 표의 `Ready` 결과를, 무효이면 §6.1과 §7의 무효 lease
  결과를 따른다. Local member의 row는 각 Actor batch가 이미 지웠으므로 local member 수는 Spot batch 크기에 들어가지 않는다.

정리 요청의 응답이 불확정이면 §10으로 재확인한다. 대상 record가 남아 있는 동안 기존 renew interval마다 재확인하고 필요한 요청을 다시
제출한다. 삭제·해제 확인 또는 다른 owner·incarnation으로의 변경 확인으로 정리를 끝낸다. 다른 owner·incarnation의 record는 삭제하지
않는다.

### 5.2 실행이 겹치지 않는 범위와 남는 위험

Store는 동작하는데 host A만 닿지 못하면, 다른 host는 A의 마지막 성공 갱신부터 owner isolation timeout + margin(기본 65초)이 지난 뒤에야
A의 객체를 가져갈 수 있다(§6.1). 그 전에 A가 닫거나 폐기하는 때는 다음과 같다.

| A의 상태 | A가 새 작업을 멈추는 때 |
|---|---|
| Store에 닿는 상대와 이어져 있다 | 그 상대가 만료 뒤의 Store 시각을 읽고 그 값이 실린 ACK가 A에 온 때 |
| 상대가 하나도 없다 | Owner isolation timeout(기본 60초). 상대가 그 직전에 끊겼어도 이때 닫는다. 객체를 만들 수 있는 다른 host를 모르면 멈추지 않는다(규칙 3). |
| Store에 닿지 못하는 상대와만 이어져 있다 | **멈추지 않는다.** |

다음 경우에는 같은 객체가 두 host에서 함께 실행될 수 있다.

- **둘 이상의 host가 함께 떨어져 나갔다.** 서로는 이어져 있고 모두 Store에 닿지 못하면 Store가 멈춘 것과 구별할 수 없으므로 계속
  실행한다. 겹치는 시간에는 상한이 없다. 다시 이어지면 규칙 1이나 2로 폐기하며, 그동안 처리한 일은 합쳐지지 않는다.
- **만료 소식이 크게 늦는다.** 상대가 만료 뒤 해제 대기 내내 Store를 읽지 못했거나, 상대나 A가 받은 record를 오래 처리하지 못한 경우다.
  멈췄다 깨어난 A가 15초 안에 ACK를 받지 못한 경우도 같다.
- **A가 아는 다른 host가 없을 때 A만 떨어져 나갔다.** 규칙 3의 예외 때문에 A는 닫지 않는다. A가 떨어진 뒤에 시작한 host뿐 아니라, A가 마지막으로
  descriptor 목록을 끝까지 읽은 뒤 떨어지기 전에 시작한 host도 A는 모른다. 목록은 갱신에 성공할 때마다 읽으므로 이 틈은 보통 renew
  interval 하나다. 겹치는 시간에는 상한이 없다.
- **Host가 살아 있는 동안 Store가 비워졌다.** 비워진 Store에는 record가 없으므로 다른 host가 대기 없이 같은 객체를 만들 수 있다. 옛
  host는 다음 갱신에서야 안다. 그래서 운영자는 Store를 비우기 전에 그 Store를 쓰던 host를 모두 끝낸다.
- **Suspend된 동안 wall clock이 뒤로 바뀌었다.** Suspend된 시간을 세는 단조 시계가 없는 플랫폼에서는 host가 멈췄던 것을 모를 수 있다. 그러면
  규칙 4의 확인 없이, 다음 갱신이나 만료 소식으로 lease를 잃은 것을 알 때까지 실행한다.
- **이미 시작한 callback은 끝날 때까지 실행된다.** 새 turn을 막는 것이 이미 시작한 callback의 종료를 보장하지 않는다. 이는
  Orleans·Akka의 lease/fencing에서도 남는 한계다.

Store에 기록하는 변경은 이 경우에도 token·generation·version 조건으로 한쪽만 성공한다. Store 밖의 부작용은 막지 못하므로, 두 번 처리되면
안 되는 일은 application의 저장소에서 막아야 한다.

**운영 요구.** Location Store가 멈춘 동안에는 application host를 다시 시작하지 않는다. 다시 시작한 host는 Store 응답을 받은 적이 없어 상대가
되지 못하므로, 남은 host가 혼자가 되면 객체를 폐기한다. 직접 구현한 Location Store에서 Store 시각이 멈춘 동안에도 진행하면, 그 Store가
owner lease TTL보다 오래 멈췄다 돌아올 때 lease가 만료되어 객체를 폐기한다. 규칙은 같다.

## 6. 현재 위치 record를 읽고 변경한다

`Reserve`, `Preserve`, `NewOwner`, `Commit`과 `Abort`는 Framework 내부에서 위치 record를
바꾸는 작업 이름이다. Store provider의 public method가 아니다. Framework는 필요한 조건과
변경 내용을 만들어 전부 성공하거나 전혀 변경하지 않는 Store 요청으로 실행한다.

### 6.1 Read와 CAS

Authority를 읽으면 record가 없는 `Missing(StoreNow)` 또는 현재 값이 있는
`Found(currentRecord, StoreNow)`를 반환한다. 기존 record를 바꿀 때는 처음 읽은
`StoreVersion`이 그대로인지 CAS로 확인한다.

| 작업 | 허용하는 변경 |
|---|---|
| `Reserve` | `Missing → Reserved`. ObjectGeneration, 첫 AuthorityOwnerGeneration과 수용 공간을 발급한다. |
| `Commit` | 그 reservation의 `Reserved → Active`다. |
| `Abort` | 그 reservation의 `Reserved → Missing`이다. |
| `Preserve` | Active owner, ObjectGeneration·AuthorityOwnerGeneration과 사용 중인 수용 공간은 유지하고 `StoreVersion`과 Framework 내부 데이터만 바꾼다. Lease token은 바꾸지 않는다. 일반 사용에는 target 정보가 없어야 한다. Relocation 정리에서는 같은 `RelocationId`의 target 정보를 제거할 수 있다. |
| `NewOwner` | Active record를 target owner로 바꾼다. ObjectGeneration은 유지하고 AuthorityOwnerGeneration을 증가시킨다. Record가 쓰던 수용 공간을 같은 요청에서 source 사용량에서 target 사용량으로 옮긴다. 단독 object 이동에는 relocation 전용 수용 공간 reservation이 없다([§8.2](#82-단계마다-어느-node가-owner인지)). |
| `Delete` | Active record와 조회용 index를 제거하고 사용 중인 수용 공간을 같은 요청에서 감소시킨다. |
| `Reincarnate` | Explicit Close 중인 Active record를 같은 owner의 새 incarnation으로 바꾼다. 새 ObjectGeneration과 첫 AuthorityOwnerGeneration을 발급하고 owner·lease와 사용 중인 수용 공간을 유지한다. [Spot 주소 메시징 §7](../03-spot-actor/06-spot-address-messaging.ko.md#7-close와-generation-경계) 3단계에서만 쓴다. |

Reserved record에 `Preserve`, `NewOwner`, `Reincarnate` 또는 `Delete`를 적용하면 `Conflict`이며 아무것도
변경하지 않는다. Active owner 변경은 `NewOwner` 또는 User Spot 전체 이동의 최종 변경으로만
수행한다. 별도의 create 작업 이름은 없다.

Framework는 예상 version, counter, record와 조회용 index 변경을 한 Store 요청에 넣는다.

**Record를 새로 만드는 batch는, 읽은 record의 `Version`을 조건으로 갖지 않으면 쓰는 host 자신의 owner lease를 조건으로 갖는다.** Target의
lease만 조건으로 쓰면, 비워진 Store를 아직 모르는 옛 host가 새 host를 target으로 예약해 옛 generation을 다시 쓸 수 있다. Lease를 얻기
전에 하는 저장 형식 준비와 lease claim은 대신 Store ID를 조건으로 갖는다(§5.1).

`Preserve`, `Reincarnate`와 `Delete`는 현재 owner lease를 검증한다. `NewOwner`는 처음 읽은 `StoreVersion`, target lease와 target의 남은
수용 공간을 검증한다. 성공하면 record의 object 종류·stable type·수용 공간 묶음은 그대로 두고 같은 요청에서
source와 target 사용량을 갱신한다. 생성 전이(`Reserve`, `Commit`, `Abort`)는 target owner
lease(owner ID와 lease generation)와 처음 읽은 target MeshNode descriptor record의 `StoreVersion`을 함께
검증한다. `Reserve`는 요청한 host 자신의 owner lease도 검증한다. `descriptorLifecycleGeneration`의 CAS는 descriptor 조건이 맡는다 — owner lease는 같은 process의
MeshNode lifecycle 재시작에서 바뀌지 않을 수 있기 때문이다. Record가 없거나 lease가 오래됐으면
`Conflict`이며 아무것도 변경하지 않는다. Target 정보 조합 자체가 잘못됐으면 Store를
호출하기 전에 Framework 내부 오류로 끝낸다.

**다른 host가 소유한 steady `Ready` record의 해제·재생성과 Fixed RID 재claim은 해제 대기를 지킨 뒤에만 한다.**
옛 owner가 Store에 닿지 못한 채 아직 실행 중일 수 있기 때문이다. 다음에는 이 대기를 적용하지 않는다.

- Authority record 자체가 `Missing`이다. 해제할 record가 없으므로 §7의 생성 절차를 그대로 따른다.
- 아래의 target lifecycle이 끝난 reservation 해제다. 기존 조건만 검사한다.
- 이 process가 스스로 폐기를 기록한 객체의 정리다([§5.1](#51-실행권을-판정하고-다시-참여한다)).
- 이 process의 현재 node 실행 세대를 가리키는 descriptor를 새 `OwnerId`로 바꾸는 것이다(§5.1).

```text
해제 대기 = owner isolation timeout + owner lease fencing margin - owner lease TTL
          = 60 + 5 - 30 = 35초 (기본값)
```

해제자는 해당 authority record에 기록된 owner token이 Store exact read에서 무효 — 그 token의 owner lease record가 `Missing`, 다른
`LeaseGeneration`, 또는 `ExpiresAt ≤ StoreNow`인 만료 record — 인 것을 처음 관찰한 순간의 **자기 local monotonic과 그 응답의
`StoreNow`를 한 쌍으로** 기록한다. 해제 CAS는 두 시각이 **모두** 해제 대기만큼 지난 뒤에만 제출한다.

- **자기 시계만으로는 부족하다.** Store가 멈춰 있던 시간에는 옛 owner가 만료를 알 방법이 없으므로 그 시간을 대기로 세지 않는다.
- **Store 시각만으로도 부족하다.** Store 시각은 실제보다 한도만큼 빨리 갈 수 있다.
- 이 쌍은 owner token(owner id와 `LeaseGeneration`)마다 하나다. 같은 token을 기록한 다른 authority record를 해제할 때와 User Spot
  member를 해제할 때도 그 token에 이미 기록한 쌍을 그대로 쓴다. 다른 token의 관찰을 넘겨 쓰지 않는다. Store ID가 바뀌면 버린다.
- 대기 중에는 `Unavailable`이다. 해제자가 재시작해 관찰을 잃으면 무효를 다시 관찰하여 두 시각을 처음부터 잰다. 늦어지는 방향이므로
  안전하다. Mesh 질의·응답·연결 상태는 해제 조건에 사용하지 않는다. 만료 lease의 `ExpiresAt`이나 owner의 마지막 갱신 시각을 복원할
  필요도 없다.

Lease는 마지막 성공 갱신 요청이 시작된 뒤 TTL이 지나야 무효가 되므로, 해제 시각은
`마지막 성공 갱신 요청 시작 + TTL + 해제 대기 − ε = 마지막 성공 갱신 요청 시작 + owner isolation timeout + margin − ε` 이상이다. `ε`은
Store 시각이 앞서 가는 양과 두 host의 local monotonic 진행 차이를 합한 오차다. `ε ≤ margin`이면 이 시각은 혼자 남은 owner가 새 작업을
닫는 때(owner isolation timeout)보다 이르지 않다. 이 관계는 서로 다른 clock의 절대값을 비교하는 식이 아니며,
[Location Store §1](02-location-store.ko.md#1-범위와-독자)의 시계 운영 한계 안에서 적용한다. 강제 token 교체나 삭제로 대기를 앞당기는
운영은 허용하지 않는다.

Host가 비정상 종료된 뒤 그 객체를 다시 만들 수 있는 시점은 마지막 성공 갱신 요청 시작부터 기본값에서 65초다. 종료가 마지막 갱신 뒤
0~5초 사이면 대략 종료 뒤 60~65초부터다. Store가 멈춰 있던 시간, 관찰 지연과 해제자 재시작은 이를 더 늦춘다. 정상 종료는 authority와
lease를 스스로 정리하므로 이 대기가 없다. 대기 경과 자체가 해제 성공은 아니며 최종 CAS는 authority version·lease 무효·descriptor·수용
공간 조건을 모두 검사한다. CAS 시점에도 같은 authority token의 lease가 무효여야 한다.

**Target lifecycle이 끝난 reservation은 해제한다.** `Reserved` record의 target owner lease가 없거나,
다른 `LeaseGeneration`이거나, 만료됐으면, 또는 target MeshNode descriptor record가 없거나 다른
`descriptorLifecycleGeneration`을 가지면 그 reservation의 target lifecycle은 끝난 것이다. 이때
Framework는 그 reservation을 만든 자격 없이 `Reserved → Missing`으로 바꾸고 pending 수용 공간을
반납한다. 요청은 처음 읽은 authority `StoreVersion`, 읽은 owner lease record의 상태(version 또는
없음), 읽은 descriptor record의 상태와 수용 공간 record를 조건으로 함께 검사한다. 수용 공간은
[Location Store §4.1](02-location-store.ko.md)의 counter key이며 예약이 항상 만들므로, 반납할 key가 없으면
Store 데이터 손상이다. 수용 공간 record는 Mesh 이름과 RID마다 하나이고 MeshNode
lifecycle이 바뀌어도 이어진다 — 해제하지 않은 모든 allocation을 집계하며 descriptor를 다시
게시해도 초기화하지 않는다. 따라서 이전 lifecycle의 reservation을 해제할 때 같은 record에서
반납한다. 반납 결과가 0보다 작아지면 Store 데이터 손상으로 판정하고
아무것도 변경하지 않는다. 이 판정은 Location repository 한 곳이 내린다 — `Reserve`가 기존
`Reserved`를 읽었을 때와 startup scan이 이전 lifecycle의 `Creating`을 넘겼을 때 같은 판정을 쓴다.
Target owner lease가 유효하고 descriptor가 같은 lifecycle이면 해제하지 않는다.

**Owner가 끝난 object의 steady `Ready` record도 다시 만들 때 해제한다.** 같은 ID의 새 incarnation을
만드는 operation은 Actor `Create`·`GetOrCreate`, User Spot `GetOrCreate`, [Instance intent](../00-foundation/02-glossary.ko.md#instance-intent)가 있는 새
message다. 이 operation이 steady `Ready` record를 읽었고, 그 record의 owner lease가 없거나 다른
`LeaseGeneration`이거나 만료됐으면 Location repository가 그 record를 해제한다. **그 type의 relocation 정책은
보지 않는다.** 정책은 계획된 이동의 설정이고, owner가 끝난 뒤 되살릴 상태는 어느 정책에도 없기 때문이다. User Spot의 `Closing`은
allocation이 `Active`라는 이유로 이 대상이 되지 않으며 자기 lifecycle 절차를 따른다. Instance Spot의 최초 message가
끝났는지는 steady `Ready`의 판정에 영향을 주지 않는다. 이 해제를 가리키는 다른 문서의 steady `Ready`도 같다.
Actor의 `Closing`은 destroy가 admission을 이미 닫은 상태이므로, owner lease가 없거나 다른
`LeaseGeneration`이거나 만료됐으면 같은 조건부 batch로 해제한다. 이
해제는 생성 operation과 같은 generation을 destroy하려는 호출이 시작한다. Instance Spot의 해제는 activation
envelope를 받은 target이 요청한다. 해제가 commit된 뒤 배치할 target이 없거나 `Reserve`가 실패해도 record는 이미
`Missing`이므로 일반 생성 절차를 따른다. 생성을 요청한 node가 그 type을 등록하지 않아도 된다 — 세션 node와 play
node를 나눈 배치에서 요청 node에는 factory가 없기 때문이다. User Spot은 그 SpotId와 `ObjectGeneration`에 남은 Actor membership이
모두 **owner가 끝난 member**일 때만 해제한다. Membership이 없으면 이 조건을 만족한다. Owner가 끝난
member는 membership이 가리키는 Actor authority가 같은 SpotId·`ObjectGeneration`을 가리키는 steady
`Ready`이고, 그 authority에 기록된 owner lease가 없거나 다른 `LeaseGeneration`이거나 만료된 Actor다.
Owner lease가 유효한 member, relocation 진행 정보나 aggregate에 속한 member, 최초 activation을 끝내지
않은 member가 하나라도 있으면 아무것도 바꾸지 않는다. 살아 있는 owner의 Actor가 없는 Spot을 가리키게
되거나 진행 중인 이동을 끊지 않기 위해서다. Repository는 old Spot authority에 기록된 owner lease가
무효임을 exact read로 확인한 뒤 새 snapshot을 시작해 membership을 끝까지 읽고, 각 member의 Actor
authority를 같은 snapshot에서 읽는다. Membership을 추가하는
transaction의 commit 조건은 [Spot·Actor membership §1](../03-spot-actor/05-spot-actor-membership.ko.md#1-identity와-authority)을 따르므로, lease가 무효인
뒤에는 그 incarnation에 membership이 새로 commit되지 않는다. Snapshot이 만료되면 앞 page의 결과를 버리고
다시 읽으며, Store failure나 끝까지 읽지 못한 scan을 빈 membership으로 보지 않는다. process 안의 목록으로도
판정하지 않는다. Relocation 진행 정보나
aggregate에 속한 record는 이 해제 대상이 아니며 각자의 복구 절차를 따른다. 최초 message의 handler가 끝나기 전에
해제된 Instance Spot의 최초 message는 다시 실행하지 않는다. 해제는 위 reservation 해제와 같은 조건(authority `StoreVersion`, owner lease 상태,
descriptor 상태, 수용 공간 record)을 한 batch로 검사하고, authority와 그 incarnation의 membership을
함께 지우며 active 수용 공간을 반납한다. Owner가 끝난 member가 있으면 같은 batch에서 각 member Actor
authority의 `StoreVersion`과 owner lease 무효를 함께 조건으로 걸고, 그 Actor authority와 수용 공간도
같은 방식으로 해제한다. 해제된 member Actor는 `Missing`이 되며, 이후 같은 ActorId의 생성은 새
incarnation으로 시작한다. 이 batch가 provider의 한 batch 상한을 넘으면 일부만 지우지 않고 아무것도
바꾸지 않은 채 `Unavailable`을 반환한다. 해제가 commit된 뒤에만 `Missing`에서 새 incarnation을
만든다 — 이전 incarnation의 상태와 수락된 operation은 이어받지 않는다. 해제 판정 전에
kind와 stable type이 같은지 확인한다(다르면 기존 `TypeMismatch`). Owner lease가 유효하면 type과
operation에 따른 기존 결과를 반환한다. Owner lease가 무효이고 해제 조건을 만족하지 않으면
`Unavailable`을 반환한다. 일반 message와 `Find`는 이 해제를 시작하지 않는다. 이 해제는 유효한 owner
lease를 요구하는 `Delete`와 다른, repository의 조건부 batch다. 생성 operation과 Actor `Closing`을 destroy하려는 호출 외에는 §5.1의 폐기 후
정리만 이 해제를 시작한다. Owner 자신의 같은 incarnation record가 자기 옛 무효 token을 가리킬 때다.
조건은 같고 새 incarnation을 만들지 않는다.

**`Conflict`를 받은 작업은 작업 자격을 다시 확인해 이어 간다.** Provider `Conflict`는 아무것도 변경하지
않았지만 어느 조건이 맞지 않았는지는 알려 주지 않는다. Framework는 authority record를 다시 읽어, 처음
읽은 상태(처음에 `Missing`이었으면 여전히 `Missing`, 아니면 처음 읽은 `StoreVersion`)와 그 작업에 있는
reservation identity가 그대로이고 그 작업의 §6.1 자격이 유지되는지 Location repository가 다시 판정한다. 그대로면 요청 계산에 필요한 수용 공간·
counter·descriptor record를 다시 읽어 조건과 변경 전체를 다시 구성해 요청한다. 그렇지 않으면 그 작업의
기존 결과 분류를 따른다. Factory와 application callback은 다시 실행하지 않는다. 이 반복은 그 operation의
deadline 안에서 하며 별도 횟수 상한을 두지 않는다. 다만 relocation target의 `NewOwner`와 `SpotWide`
whole-unit batch의 반복이 끝나는 조건은 [§10](#10-store-응답을-받지-못했을-때)이 정한다.

`Preserve`에는 relocation 수용 공간 reservation 정보가 없다. 단독 relocation의 `Preserve`는 처음 읽은
`StoreVersion`을 조건으로 target 준비 정보를 갱신하고 owner와 사용량을
유지한다. Target 준비 조건은 [§8.2](#82-단계마다-어느-node가-owner인지)를 따른다. Relocation 정리의 `Preserve`도 기존 작업이다. `SpotWide` unit에서는 source `Preserve`와 target의 전체-unit 조건부 batch가 같은 Spot aggregate authority record의 `StoreVersion`을 조건으로 검사하고, 성공한 요청이 그 version을 변경한다. 따라서 둘 다 commit할 수 없다. Source가 target `NewOwner`가 기대하는 `StoreVersion`을 조건으로 이를 먼저 commit하면
owner와 generation은 그대로 두고 version을 바꾸므로 늦은 target CAS는 실패한다. Source는
현재 owner lease를 확인하고 같은 `RelocationId`의 target 정보를 정리한다. 반대로 target
`NewOwner`가 먼저 commit했으면 source `Preserve`는 성공하지 않는다. 응답이 불명확하면
[§10](#10-store-응답을-받지-못했을-때)에 따라 같은 key와 version으로 확인한다.

### 6.2 여러 페이지를 같은 시점의 목록으로 읽는다

복구 작업은 Store record를 여러 페이지로 읽는다. **첫 페이지를 읽기 시작한 시점의 목록을
마지막 페이지까지 유지해야 한다.** 한 페이지는 `1..1000`개이며 저장 크기는 최대 4 MiB다.

첫 요청에는 다음 페이지 값이 없다. 이후 값은 비어 있지 않은 최대 4,096 bytes이며 Framework는
내용을 해석하거나 조합하지 않는다. 만료됐거나 다른 목록 읽기에 사용한 값이면
`ScanExpired`다.

Provider는 key byte 순서로 record를 반환한다. 페이지에서 찾은 record는 변경 후보일 뿐이다.
Framework는 해당 key를 다시 읽고 처음 읽은 version이 그대로일 때만 변경한다. Provider가
같은 시점의 목록, 삭제 표시와 오래된 데이터를 정리하는 방법은 공개 계약이 아니다.

## 7. Actor와 User Spot을 만든다

Actor와 User Spot은 Manager의 `Create` 또는 `GetOrCreate`로 만든다. Instance Spot은 별도
생성 API를 사용하지 않는다. Instance Spot이 없을 때 최초 message를 받은 node가 Spot을
만들고 같은 message를 처리한다. 이 동작은 §7.1에서 설명한다.

| Object | ID 결정 방법 |
|---|---|
| Actor | Caller가 전역 ActorId를 지정한다. |
| User Spot `Create` | Framework가 소문자 표준 UUID v4 문자열을 SpotId로 발급한다. |
| User Spot `GetOrCreate` | Caller가 전역 SpotId와 stable type을 지정한다. |
| Entry Spot | Framework만 ID를 발급한다. |

`InMesh`를 지정하면 해당 Mesh에서 node를 고른다. 생략했을 때 Object role Mesh가 하나면 그
Mesh를 사용한다. 후보가 없으면 `NotConfigured`, 둘 이상이면 `InvalidOperation`, 지정한
Mesh가 없으면 `NotFound`다.

Create call은 한 번만 제출할 수 있다. 제출할 때 위치 조회부터 `Ready` 확정까지 하나의
deadline을 사용한다. 같은 option을 중복 지정하거나 같은 call을 다시 제출하면
`InvalidOperation`이다.

생성 요청은 encode한 뒤 최대 1 MiB다. Source는 이것을 command 47·49의 application payload로 보내며 Location
Store에 저장하지 않는다. Target이 생성 도중에 종료되면 아무도 그 생성을 이어 가지 않으므로 남겨 둘 까닭이 없다.

```mermaid
sequenceDiagram
    participant S as Source
    participant T as Target
    participant L as Location Store

    S->>L: 현재 위치를 읽는다
    S->>T: 생성 요청을 보낸다
    T->>L: 자신을 owner로 Creating record와 수용 공간을 확보한다
    L-->>T: 생성 세대와 StoreVersion을 반환한다
    T->>T: factory, initialization과 callback을 실행한다
    T->>L: Ready 또는 실패 결과와 공간 반환을 함께 기록한다
    T-->>S: 최종 결과를 반환한다
```

**Source는 자리를 예약하지 않는다.** Source는 현재 record를 읽어 아래의 결과 표를 적용하고, `Missing`일 때만 weight가
0보다 큰 후보 중 하나를 골라 요청을 보낸다. 새 Actor 생성의 Entry Spot 조건은
[Actor model §6.3](../03-spot-actor/04-actor-model.ko.md#63-mesh와-placement-target-선택)이 정한다. Descriptor의 수용 공간 수는
후보를 고르는 데만 쓰며, 자리가 있는지는 target의 `Reserve`가 정한다. 예약을 source가 하면 여러 source가 한 target의
수용 공간 record를 함께 바꾸다 서로 `Conflict`를 낸다. Source와 target이 같은 node이면 command를 보내지 않고 같은
절차를 그 node 안에서 실행한다.

**Target은 자신을 owner로 `Reserve`한다.** 요청 bytes를 memory에 두고 다음을 확인한 뒤 `Reserve`를 제출한다.

- Command의 target node RID와 실행 세대가 자신과 같고, source의 RID와 실행 세대가 현재 연결된 peer와 같다.
- `Serving` 상태이고 요청한 stable type을 등록했다. Actor는 그 type을 받는 Entry Spot도 있다.
- Deadline이 지나지 않았다.

`Reserve`는 다음을 한 batch로 처리한다. 조건이 하나라도 맞지 않으면 아무것도 쓰지 않는다. Instance Spot의 `Reserve`에는
둘째 조건이 없다. 생성 결과를 저장하지 않기 때문이다.

| 조건 | 쓰는 것 |
|---|---|
| Authority record가 `Missing`이다. | `Creating` record. `ObjectGeneration`과 `AuthorityOwnerGeneration`을 발급하고 `pendingCreation.reservationId`를 적는다. |
| 같은 operation의 최종 결과 record가 `Missing`이다. | — |
| Target의 owner lease가 유효하고 descriptor가 같은 실행 세대다. | — |
| 남은 수용 공간이 있다. | Pending 수용 공간을 더한다. |

`Reserve`에 성공한 target만 factory를 실행한다. 받은 요청을 factory에 넘기며, 생성 요청을 Store에서 읽지 않는다.

**만들지 못한 target은 그 까닭을 답하고, 다음에 무엇을 할지는 source가 정한다.**

| Target이 확인한 것 | 답 | Source가 하는 일 |
|---|---|---|
| 이 node에는 만들 수 없다. 수용 공간이 없거나, `Serving`이 아니거나, type이나 Entry Spot 조건이 맞지 않거나, 실행 세대가 다르다. | `Unavailable`, `routeNotConnected` | 그 host 실행 세대를 제외하고 deadline까지 다른 후보를 고른다. |
| 자기 예약이 아닌 authority record가 있다. 또는 예약한 뒤 그 예약을 이어 갈 수 없게 됐다. | `Unavailable`, Actor는 `actorLocationStale`, User Spot은 `spotMoving` | 후보를 제외하지 않고 현재 record를 다시 읽어 결과 표를 적용한다. |
| 같은 operation의 최종 결과가 이미 있다. | 저장된 그 결과 | 그 결과로 끝낸다. |
| Deadline이 지났다. | `DeadlineExceeded` | 끝낸다. |

- `routeNotConnected`는 이 operation의 예약이 Store에 없는 것을 확인했을 때만 쓴다. 예약한 뒤의 실패에는 쓰지 않는다.
- 최종 결과를 기록하는 요청을 보낸 뒤에는, 그 요청이 반영되지 않은 것을 확인하기 전에 위의 `Unavailable`로 답하지
  않는다. 이미 거절되거나 만들어진 생성을 source가 다시 시작하지 않게 한다.
- 남은 후보가 없으면 source는 마지막에 받은 `Unavailable`로 끝낸다.

**`Reserve`가 `Conflict`이거나 응답을 받지 못하면 target은 authority를 읽고, 이어서 같은 operation의 최종 결과를
읽는다.** 최종 결과가 있으면 그 결과로 답한다. 없을 때만 읽은 authority를 §7.1의 규칙으로 판정하고, 다시 제출할 때도 위의
조건을 모두 확인한다. 최종 결과를 보지 않으면 이미 거절된 생성은 authority가 `Missing`이라 deadline까지 다시 제출하게
된다. Authority가 다른 예약이나 다른 owner의 record이면 `actorLocationStale`이나 `spotMoving`으로 답한다. Deadline 뒤에
반영된 예약도 §7.1처럼 지운다.

| Callback 결과 | Location Store에 함께 기록하는 결과 |
|---|---|
| 승인 | `Creating → Ready`, 확보한 공간을 사용 중으로 바꾸고 `Created`를 기록한다. Actor와 User Spot이 같다. |
| Application 거절 | `Creating`을 삭제하고 공간을 반환하며 `Rejected`를 기록한다. 거절된 예약의 object ID와 `ObjectGeneration`을 함께 적는다. Actor와 User Spot이 같다. |
| Exception | `Creating`을 삭제하고 공간을 반환하며 typed `Failed`를 기록한다. |
| Callback 전에 Framework 처리 실패 | 정확히 같은 생성 record를 취소하고 공간을 반환한다. 최종 application 결과는 만들지 않는다. |
| Callback 실행 중 취소(operation deadline·종료) | 위 행과 같다. 취소는 생성 결과가 아니므로 `Failed`를 기록하지 않는다. |

Actor 생성은 Entry Spot callback, User Spot 생성은 해당 User Spot callback이 결정한다.
Application이 반환한 `Rejected`와 callback exception은 다른 결과다. Process가 중간에
종료되면 같은 ID와 같은 generation에 대해 factory가 다시 실행될 수 있다. 따라서 factory는
같은 요청을 다시 실행해도 상태가 깨지지 않아야 한다.

기존 record의 owner lease가 무효이면 [§6.1](#61-read와-cas)의 결과로 끝내고, 해제가 commit된 경우에만
`Missing`의 생성 절차로 진행한다. 아래 표의 `Ready` 행은 owner lease가 유효한 record에만 적용한다.

| 현재 record | `Create` | `GetOrCreate` |
|---|---|---|
| 같은 type의 `Ready` | `AlreadyExists` | 기존 ref |
| 같은 type의 `Creating` | Actor는 진행 중인 생성 결과를 기다린 뒤 [Actor 모델 §6.5](../03-spot-actor/04-actor-model.ko.md#65-create와-getorcreate의-차이)를 따른다. User Spot은 `AlreadyExists`다. | 진행 중인 생성 결과를 기다린다. |
| 같은 type의 `Closing` | `AlreadyExists` | Actor와 User Spot은 [Spot 주소 메시징 §3.2](../03-spot-actor/06-spot-address-messaging.ko.md#32-동시-요청의-수렴)의 authority 변경 대기와 후속 절차를 따른다. 그 Actor를 destroy한 turn에서 호출하면 Store를 읽기 전에 [Actor 모델 §6.5](../03-spot-actor/04-actor-model.ko.md#65-create와-getorcreate의-차이)의 오류로 끝난다. |
| 다른 Actor type | `TypeMismatch` | `TypeMismatch` |
| 다른 Spot 종류 또는 type | User Spot은 `AlreadyExists`다. ID를 Framework가 발급하므로 type을 비교하지 않는다. | `TypeMismatch` |

기다리는 동안 생성 완료 조건을 만족하지 못한 채 deadline을 넘으면
[`DeadlineExceeded`](../00-foundation/02-glossary.ko.md#deadlineexceeded)다. 다음 call은 Location Store를
다시 읽는다.

응답이 유실되어도 같은 요청의 결과를 다시 확인할 수 있어야 한다. Framework는 source Node
RID, source host 실행 세대와 128-bit `OperationId`를 요청 식별자로 사용한다.

| 저장한 최종 결과 | 계약 |
|---|---|
| 형식 | `creation-operation-terminal-v2`(protobuf message, [07 §10](../02-channel-transport/07-service-wire-schema.ko.md#10-durable-envelope))이다. Network correlation과 reply route는 저장하지 않는다. |
| 저장 위치 | §3.4의 opaque record `creation-terminal` 하나에 둔다. meta·payload를 나눈 보조 key를 두지 않는다. |
| 크기 | 최대 1,048,576 bytes다. |
| 보관 기한 | 최초 deadline에서 5분 뒤까지다. Provider가 반환한 Store 시각을 사용한다. |
| 재응답 | 같은 요청만 읽을 수 있다. 현재 connection의 correlation과 reply route로 응답을 새로 만든다. |

**Application reply를 encode하지 못하거나 reply를 넣은 최종 결과가 이 크기를 넘으면 target은 그 생성을 실패로 끝낸다.**
Encode와 크기 확인은 결과를 제출하기 전에 한다. 어느 쪽이든 위의 callback exception과 같이 `Creating`을 삭제하고 공간을
반환하며 typed `Failed`를 기록하고, 만든 object를 버린다. 호출은 `InternalFailure`로 끝난다. Callback이 승인했을 때와
거절했을 때, Actor와 User Spot, local 생성과 remote 생성이 모두 같다. Reply만 빼고 `Created`를 기록하면
답을 잃은 source가 다른 결과를 읽게 된다.

**최종 결과는 target만 쓴다.** Target은 `Ready` 변경이나 `Creating` 삭제와 같은 batch에서, 같은 operation의 최종
결과가 `Missing`인 조건으로 쓴다. Source는 읽기만 한다. 이 batch가 `Conflict`이거나 응답을 받지 못하면 target은
authority를 다시 읽고, **그다음에** 최종 결과를 다시 읽는다. 순서를 바꾸면 두 읽기 사이에 반영된 결과를 놓친다.

**결과를 확인하기 전에 target의 owner lease나 lifecycle이 끝나면 target은 답을 보내지 않는다.** 결과가 기록됐는지 모르기
때문이다. 진행 중이던 읽기가 그 뒤에 최종 결과를 가져와도 같다. Source는 답을 잃은 것으로 다룬다. 아래 표는 그 전에 두
읽기를 마친 경우에 적용한다.

| 다시 읽은 것 | Target이 하는 일 |
|---|---|
| 최종 결과가 있다. | 그 결과로 답한다. |
| 최종 결과가 없고, authority가 자기 `reservationId`의 `Creating`이다. | 수용 공간 record도 다시 읽고, authority에는 자기 예약의 `StoreVersion`을, 수용 공간에는 방금 읽은 version을 조건으로 걸어 이미 정한 결과를 다시 제출한다. Callback은 다시 실행하지 않는다. |
| 최종 결과가 없고, authority가 그 밖의 상태다. | 이 예약은 이미 끝났고, 앞서 제출한 batch도 이제 반영될 수 없다. 다시 제출하지 않고 `actorLocationStale`이나 `spotMoving`으로 답한다. |

같은 target의 다른 생성이 수용 공간 record를 먼저 바꾸면 이 batch는 `Conflict`가 된다. 그때 그만두면 owner lease가
유효한 동안 `Creating`과 pending 공간이 남는다. 그래서 다시 제출하는 데에는 deadline을 두지 않으며, 이 예약이 끝난 것을
확인하거나 target의 owner lease나 lifecycle이 끝날 때까지 한다. 뒤의 경우는 [§6.1](#61-read와-cas)의 해제를 따른다.
최종 결과의 보관 기한이 지났으면 그 record 없이 나머지만 제출한다. 최종 결과 없이 예약만 취소하는 batch도 같은
방법으로 끝낸다.

Remote 생성에서 source는 command 20으로 받은 결과로 호출을 끝낸다. 성공 응답은 `Existing | Created | Rejected`와 정확한
ref이고, application reply는 `Created`와 `Rejected`에만 있을 수 있다. `Failed`는 실패 응답이다. `Existing`은 이미 있는
object의 ref를 돌려주는 답이며 저장하지 않는다. `Rejected`의 ref는 거절된 예약의 object ID와 `ObjectGeneration`이며, 저장된
`Rejected`로 답하거나 source가 그것을 직접 읽어도 같은 값이다. Actor의 공개 결과는 이 ref를 돌려주지 않는다.

**취소, timeout 또는 response loss만으로 생성이 실패했다고 판단하지 않는다.** Source는 보낸 요청의 답을 잃으면 그 요청을
다시 보내지 않고 다른 target에도 보내지 않는다. Target이 아직 처리하고 있는지 알 수 없기 때문이다. 같은 `OperationId`의
최종 결과를 한 번 읽어, 있으면 그것으로 끝내고 없으면 원래의 실패로 끝낸다. 요청이 연결에 제출되지 않은 것이
확실하면 답을 잃은 것이 아니므로 위 표의 첫 행처럼 다른 후보를 고른다. `Rejected`를 받은 operation은 다른 target에
제출하지 않는다.

이 읽기는 [호출의 deadline](../03-spot-actor/04-actor-model.ko.md#62-create와-getorcreate-입력)을 넘기지 않는다. 답을 잃은
때부터 owner lease의 renew timeout(기본 3초)과 호출의 남은 시간 중 짧은 쪽까지만 기다린다.

| 그동안 일어난 일 | 호출의 결과 |
|---|---|
| Renew timeout이 먼저 끝나거나 Store에 닿지 못했다. | 원래의 실패 |
| Deadline이 됐다. | `DeadlineExceeded`. 읽기를 시작하지 않고, 읽는 중이면 더 기다리지 않는다. |
| 읽은 record를 decode할 수 없다. | `DataLost` |
| Application이 호출을 취소했다. | 취소. 읽기를 시작하지 않고, 읽는 중이면 더 기다리지 않는다. |

**한 operation은 object를 둘 만들지 않는다.** 늦게 도착한 요청은 deadline 검사에서 끝난다. Deadline 안에 도착하면
`Reserve`의 앞 두 조건이 막는다. 앞의 시도가 진행 중이거나 성공했으면 authority가 있고, 거절됐거나 만든 object가 이미
지워졌으면 최종 결과가 있다. 최종 결과는 최초 deadline 뒤 5분까지 남는다. 생성하는 동안 같은 operation이 같은 target에
다시 도착하면 §7.1처럼 한 번만 실행한다.

### 7.1 Message를 받은 node에서 Instance Spot을 처음 만든다

Spot 주소로 보내는 일반 message는 이미 `Ready`인 Spot만 대상으로 한다. Instance Spot
요청임을 표시했고 Spot이 없을 때만, message를 받은 target node가 cold activation으로 Spot을
만든다.

| 현재 위치와 option | 동작 |
|---|---|
| `Ready` record가 있음 | 저장된 Spot 종류, type과 Mesh를 사용한다. Request option으로 현재 owner를 바꾸지 않는다. |
| Record가 없고 `InMesh` 지정 | 해당 Mesh에서 target node를 고른다. |
| Record가 없고 `InMesh` 생략 | Object role Mesh가 없으면 `NotConfigured`, 둘 이상이면 `InvalidOperation`이다. |
| Record가 없고 type 생략 | 사용 가능한 Instance Spot type이 하나면 선택한다. 0개면 `NotFound`, 둘 이상이면 `InvalidOperation`이다. |

같은 type을 여러 node가 등록해도 type 하나와 여러 target 후보로 처리한다.

```mermaid
sequenceDiagram
    participant S as Source
    participant T as Target
    participant L as Location Store

    S->>T: 생성 정보와 최초 message를 보낸다
    T->>T: 최초 message를 memory에 둔다
    T->>L: 자신을 owner로 Creating record를 확보한다
    L-->>T: generation과 StoreVersion을 반환한다
    T->>T: factory와 initialization을 실행한다
    T->>L: Ready와 사용 중인 수용 공간을 기록한다
    T->>T: 최초 message를 queue 선두에서 처리한다
```

Request와 reply를 같은 호출로 연결하는 식별 정보를
[reply correlation](../00-foundation/02-glossary.ko.md#reply-correlation)이라고 한다.

Source가 보내는 생성 정보에는 type, Mesh, target descriptor, SpotId, source Node RID와
host 실행 세대, 선택적인 source SpotId, operation ID, reply correlation, deadline, command
39 정보와 최초 message가 들어간다. Source는 owner나 generation을 미리 만들지 않는다.

Target은 Location Store와 process 내부 Instance Spot 목록을 함께 확인한다. 자신이 같은
generation의 `Ready` owner이면 기존 queue를 사용한다. Record가 없을 때만 최초 message를 memory에 두고
`Creating` record와 수용 공간을 함께 확보한다. 동시에 여러 target이 시도해도 성공한 하나만 factory를
실행한다.

**최초 message는 저장하지 않는다.** Target은 factory와 초기화가 끝나면 그 message를 아직 열지 않은 queue의 선두에
둔 채 `Ready`를 기록한다. 그동안 도착한 message를 최초 message 뒤에 도착한 순서로 넣은 다음 queue를 연다. 최초 message의 호출이 취소나 deadline으로 먼저 끝나도 다른 message를 `Ready` 전에 실행하지 않는다.
Source는 최초 message를 다시 보내지 않는다. 아래 표에서 target이 시작하지 않았다고 답한 request만 예외다.

<a id="instance-first-request-refusal"></a>
**Target이 최초 request를 시작하지 못했으면 그 까닭을 답하고, source는 시작하지 않은 것이 확실할 때만 다시 보낸다.**
Target은 그 request를 queue와 activation에서 빼서 나중에도 실행되지 않게 한 뒤에 아래 첫 두 행으로 답한다. Queue를 열기 전에
activation이 끝나면 합류한 request에도 각각 같은 답을 보낸다. Queue를 연 뒤에는 request마다 자기 결과로 답한다. `Ready` 전에 닫힌
queue에 넣어 둔 request는 아직 수락한 것이 아니다.

| Target이 확인한 것 | 답 | Source가 하는 일 |
|---|---|---|
| 이 node에는 만들 수 없다. 수용 공간이 없거나, `Serving`이 아니거나, 이 node가 그 type을 등록하지 않았거나, 실행 세대가 다르거나, 무효인 owner의 해제가 commit되지 않았다. | `Unavailable`, `routeNotConnected` | 그 host 실행 세대를 제외하고 authority를 다시 읽는다. `Missing`이나 owner lease가 무효인 `Ready`이면 남은 후보에 보내고, 그 밖의 상태이면 [Spot 주소 메시징 §9](../03-spot-actor/06-spot-address-messaging.ko.md#9-실패와-관측)를 따른다. |
| 같은 type의 Instance Spot authority record가 있는데 자기 예약이 아니다. 또는 예약한 뒤 그 예약을 이어 갈 수 없게 됐고 handler를 시작하지 않았다. | `Unavailable`, `spotMoving` | 후보를 제외하지 않고 같은 §9의 절차로 authority를 다시 읽는다. |
| Factory, 초기화 또는 handler가 실패했다. | 그 실패의 `ErrorKind`와 메시지를 담은 channel envelope의 오류 reply | 끝낸다. |

- 두 행에 모두 들면 첫 행으로 답한다. 해제되지 않은 무효 owner의 record가 그렇다.
- `routeNotConnected`는 authority를 읽어 이 activation의 예약이 없을 때만 쓴다. 결과를 모르는 `Reserve`가 남아 있으면 그
  `reservationId`를 아래의 늦은 예약 정리에 넣은 뒤 답한다. 그 예약이 나중에 반영돼도 이 activation을 이어 가지 않는다.
- 한 번 제외한 host 실행 세대는 그 호출이 끝날 때까지 다시 고르지 않는다. 남은 후보가 없으면 마지막에 받은 `Unavailable`로
  끝낸다.
- 다시 읽은 authority의 `StoreVersion`과 고른 target이 거절될 때와 같으면 바로 보내지 않는다. Authority가 바뀌었다는 알림이나
  다음 위치 갱신을 기다린 뒤 다시 읽는다.
- 다시 보낼 때 operation ID, payload, 원래 deadline과 reply correlation을 그대로 쓴다. Deadline이 지나면 기존 timeout 결과로
  끝낸다.
- 요청이 연결에 제출되지 않은 것이 확실하면 첫 행처럼 다른 후보를 고른다. 제출됐는지 알 수 없거나, 답을 받지 못했거나, 호출이
  취소됐으면 다시 보내지 않는다. Handler가 이미 시작됐을 수 있기 때문이다.
- One-way send는 다시 보내지 않는다. 제출이 끝난 send의 결과는 바꾸지 않고 실패를 기존 diagnostics에 기록한다.
- **Application이 돌려준 실패는 다시 보낼 근거가 아니다.** Source는 자신이 보낸 request에 대한 command 20의 거절에 앞의 두 행의
  failure code가 있을 때만 다시 보낸다. 셋째 행의 답은 `ErrorKind`가 `Unavailable`이어도 이 거절이 아니다. 이미 `Ready`인 Spot의
  handler가 실패한 답도 같다.

**같은 operation이 activation 중에 다시 도착하면 한 번만 실행한다.** Target은 queue를 열거나 activation이 실패로 끝날
때까지 받은 operation의 source node RID·실행 세대와 operation ID를 memory에 둔다. 그동안 도착한 message는 합류하거나
queue에 넣기 전에 먼저 이 값과 견주며, 셋이 모두 같으면 버린다. 내용은 대조하지 않는다. Queue를 연 뒤에 도착한
message는 이미 있는 Spot에 온 message로 다룬다.

**`Reserve`의 응답을 받지 못하면 authority를 다시 읽어 판정한다(§10).** Target은 `reservationId`를 요청하기 전에
만들고, 다시 제출할 때 같은 값을 쓴다. 그 operation의 deadline이 지나면 새로 제출하거나 factory를 시작하지 않는다.

- 다시 읽은 record의 `pendingCreation.reservationId`가 그 값이면 자기 예약이다. 그 record의 owner lease와 target
  lifecycle이 유효하고 deadline 안이면 이어 간다. 아니면 그 예약을 정리한다.
- `Missing`이면 다시 제출한다. 재제출이 `Conflict`이거나 다시 응답을 받지 못하면 authority를 또 읽어 같은 판정을 한다.
  앞의 제출이 늦게 반영됐을 수 있기 때문이다.
- 다른 예약이나 다른 owner의 record이면 아래의 `Reserve` 패배 결과를 따른다.
- 읽기 실패와 deadline은 기존 오류와 완료 규칙을 따른다.
  Target이 authority를 읽지 못해 최초 request를 시작하지 못했으면 앞의 표의 셋째 행처럼 `Unavailable`과 메시지를 담은 channel envelope의 오류 reply로 답한다. 예약이 없다고 확인한 것이 아니므로 `routeNotConnected`를 쓰지 않는다.

**Deadline이 지났거나 위 표로 답한 뒤에 반영된 예약은 그 예약을 제출한 target이 지운다.** 이미 제출한 쓰기는 그 뒤에도 반영될 수 있으므로
`Missing`을 한 번 읽은 것으로 끝났다고 보지 않는다. Target은 결과를 모르는 `reservationId`를 memory에 두고, owner lease를
갱신할 때마다 그 authority를 다시 읽는다. 자기 예약이 있으면 fence를 조건으로 지운다. 지운 것을 확인했거나,
제출한 쓰기가 모두 반영되지 않은 것으로 확정됐으면 그만둔다. 그 예약의 owner lease나 target lifecycle이 먼저 끝나면
[§6.1](#61-read와-cas)의 해제를 따른다. 새 timer를 두지 않는다. 이 정리는 생성 처리가 끝난 예약에만 하며, `Ready`를 확인해
object를 연 예약은 대상이 아니다.

| Target process가 종료된 시점 | 그 뒤의 처리 |
|---|---|
| `Creating` 기록 전 | 저장소에 남은 것이 없다. |
| `Creating` 기록 뒤 `Ready` 전 | [§6.1](#61-read와-cas)의 reservation 해제 판정을 따른다. |
| `Ready` 뒤 | 다시 시작한 host는 다른 실행이므로 이 authority를 이어받지 않는다. [§6.1](#61-read와-cas)의 해제 뒤 `Missing`이 된다. |

어느 경우에도 최초 message를 다시 실행하지 않는다. 그 handler는 실행되지 않았거나, 도중에 끊겼거나, 이미
끝났을 수 있다. 결과를 받지 못한 request는 기존 완료 계약으로 끝난다.

Owner lease가 무효인 steady `Ready` authority는 먼저 [§6.1](#61-read와-cas)의 해제를 요청하고, 해제가 commit되면
`Missing`에서 `Reserve`한다. 해제되지 않았으면 위 표의 첫 행으로 답한다. 이미 `Ready`인 authority가 유효한 다른 owner를
가리키거나 `Creating`이면, 수신 target은
[Spot 주소 메시징 §4.2](../03-spot-actor/06-spot-address-messaging.ko.md#42-여러-node가-동시에-첫-message를-받는-경우)의
`Reserve` 패배 결과를 따른다. 이전 generation의 process 내부 instance에서는 message를 실행하지 않는다. User
Spot이거나 type이 다르면 `TypeMismatch`다. 위치 확인과 message 전달 사이에 별도의 owner
변경을 허용하지 않는다.

### 7.2 현재 object를 찾고 정확한 generation만 변경한다

Manager의 `Find(global ID)`는 현재 `Ready`인 object만 반환하며 새 object를 만들지 않는다.
ActorRef와 SpotRef에는 전역 ID, `ObjectGeneration`, `MeshName`과 `NodeRid`가 들어간다.
`ObjectGeneration`은 0이 아닌 63-bit unsigned 값이며 JSON에서는 decimal string이다.
`MeshName`과 `NodeRid`는 조회 당시 위치를 보여 주며 일반 message target 또는 새 배치
조건으로 사용하지 않는다. Bound session accessor가 반환하는 ActorRef snapshot은 relocation의
route switch 뒤 target MeshName·NodeRid로 갱신되지만, binding route 자체는 Location
Store가 저장하거나 선택하지 않는다.

`Destroy`와 `Close`는 caller가 넘긴 ref의 generation만 대상으로 한다. 해당 generation이
없으면 `false`, 같은 ID의 다른 generation이 있으면 stale-generation error, 이동 중이면
typed moving error다. Framework는 최신 ref를 임의로 찾아 새로 만든 object를 종료하지 않는다.

Remote User Spot 종료는 command 48 `userSpotClose`를 사용한다. Source와 target의 host 실행
세대, operation ID, `SpotRef`, `AuthorityOwnerGeneration`, `StoreVersion`과 deadline을
고정한다. Target은 현재 record, Actor membership과 이동 상태가 모두 같을 때만 `Closing`으로
변경한다. Command 20은 `closed` 결과를 한 번만 반환한다. 별도의 Store 조회나 application
packet으로 이 결과를 대신하지 않는다.

### 7.3 이전 owner로 도착한 message를 새 owner에게 전달한다

Framework는 `Ready` 위치를 잠시 캐시에 둘 수 있다. Cache에는 ID, `ObjectGeneration`,
`AuthorityOwnerGeneration`, `StoreVersion`, owner lease, node 실행 세대와 route를 저장한다.
`RouteCacheMaxAge` 기본값은 15초다. `Missing`, `Creating`과 Store 오류는 캐시에 두지 않는다. 더 높은 `StoreVersion`을 확인하거나,
[§5.1](#51-실행권을-판정하고-다시-참여한다)의 확인한 Store 시각이 그 owner lease의 `ExpiresAt`에 닿으면 즉시 제거한다. 실행 중 변경한
`RouteCacheMaxAge`는 새 cache entry부터 적용하며 기존 entry의 수명을 연장하지 않는다.

**기간이 지난 entry는 Store에 닿지 못하는 동안에만 계속 쓴다.** `RouteCacheMaxAge`가 지난 entry는 다음 사용 때 Store를 다시 읽어
확인한다. 이 읽기가 통신 실패로 끝나면 버리지 않고 그 route로 보낸다. Store가 멈춘 동안에는 owner가 바뀔 수 없으므로 마지막으로 읽은
위치가 여전히 맞고, 버리면 실행 중인 Actor·Spot끼리의 message가 15초 뒤에 끊기기 때문이다. 이 host만 Store에 닿지 못해 그 사이 owner가
바뀌었으면, 확인한 Store 시각이 만료에 닿아 entry가 제거되거나 이전 owner가 generation 검증으로 거절한다. Store 읽기가 이미 실패하고 있는
동안에는 message마다 다시 읽지 않고 renew interval마다 한 번만 다시 확인한다. `RouteCacheMaxAge`가 0이면 cache가 없으므로 이 규칙도 없다.
Cache miss를 Store 장애만으로 `Missing`으로 해석하지 않는다.

이동 직후 이전 owner로 들어온 message는 새 owner에게 전달할 수 있다. 이 기능을 Message
Follow라고 하며, 기간인 `MessageFollowDuration`의 기본값은 30초다. 값이 0이면 각각 cache 또는
전달을 끈다. 두 기능을 모두 사용하면 cache 보관 시간은 전달 기간보다 최소 5초 짧아야 한다.
기본값은 `15 <= 30 - 5`를 만족한다.
잘못된 설정은 configuration error다. Message Follow 기간은 relocation commit에서 시작한다.
이전 owner는 새 owner의 `ActorRef` 또는 Spot 위치와 만료 시각을 보관하고, 만료 뒤 route를 제거한다.

**이전 owner는 commit된 source→target Message Follow route만 사용하며 Store를 새로 읽거나
application handler를 실행하지 않는다.** Route는 global object ID, `ObjectGeneration`,
source·target `AuthorityOwnerGeneration`과 owner fence를 검증한다. Owner generation은 hop마다
증가해야 하며 최대 8번까지만 이어서 전달한다. Route 하나의 queue에는 message 수와 저장
크기 상한을 두지 않지만 각 message의 negotiated message bound는 지킨다. 기존 operation ID,
`ObjectGeneration`, payload와 reply route를 그대로 유지한다. Route가 없거나 만료됐거나 순환하면
`Unavailable`, generation 불일치는 `InvalidOperation`이다. Message Follow route는 이전 `ObjectGeneration`의 packet과 reply를 거부한다. 이 generation 검사는 일반 message의
target 제한이 아니라 같은 incarnation의 이동인지 확인한다. 실행 중 변경한
`MessageFollowDuration`은 새 relocation부터 적용한다.

**이전 owner node의 application이 이동 뒤 스스로 보낸 message도 처음 보내는 것부터 같은 규칙을 따른다.** 목적지는 다른
node의 application이 보낼 때와 같은 발신 규칙과 위의 cache 규칙으로 정한다. 정한 목적지가 이 node의 이전 위치이면 이 node는 위의
Message Follow 규칙으로 전달하며, 자기가 이제 owner가 아니라는 이유만으로 `Unavailable`로 끝내지 않는다. 전달 단계에서는
route를 찾으려고 Store를 다시 읽지 않는다.

**Ready Instance Spot one-way(command 39, operation ID 0)는 command 55 `instanceSpotFollow`로 전달한다.**
Spot 전달 command 21·22는 0이 아닌 operation ID와 source Spot ID를 요구하므로, 이 message를 그
command로 바꾸면 operation ID가 바뀌거나 원래 발신자 정보가 사라진다. Command 55는 operation ID를 0으로
두고, 원래 source node RID·실행 세대, 있으면 source Spot ID, metadata와 payload를 그대로 싣는다. Reply
route는 없다. 이전 owner는 위의 route·hop·fence 검증을 그대로 적용한다. Command 55는 전달된 message에만
쓰므로 hop은 `1..8`이다. 수신 측은 hop 0인 command 55를 protocol error로 거부한다.

- **Operation ID가 0인 전달은 중복 제거 key를 만들지 않는다.** 같은 발신자의 서로 다른 send가 같은 key로
  합쳐지지 않게 하기 위해서다. 전달 중에 새 operation ID를 발급하지 않는다.
- **이전 owner는 command 55를 전달한 뒤 위치 cache 무효화 통지(command 50)를 보내지 않는다.** Command 50은
  0이 아닌 원래 operation ID로 통지를 구분한다. 발신자의 cache는 `RouteCacheMaxAge` 안에 만료되고, 그 사이의
  send도 같은 route로 전달된다.
- **Route가 없거나 만료됐거나 순환하거나 전달이 8회를 넘어야 하면 이전 owner는 그 message를 버리고
  진단을 한 번 남긴다.** One-way는 outbound admission에서 완료되므로 발신자에게 돌려줄 결과가 없다.
  Generation 불일치도 같다.
- Target은 command 55를 command 39의 Ready one-way와 같은 Instance Spot 경로로 처리하며, 원래 source node
  RID·실행 세대를 발신자로 본다(전달한 이전 owner가 아니다).

### 7.4 운영 도구에서 현재 위치를 조회한다

운영 도구는 ActorId 또는 SpotId로 현재 위치를 조회할 수 있다. Object 종류와 stable type별
목록도 페이지로 읽을 수 있다. 이 결과는 운영 상태를 확인하기 위한 것이며 application
message의 target 목록이나 배치 조건으로 사용하지 않는다.

- ID별 조회는 Actor와 Spot을 구분한다. Record가 없으면 empty를 반환하며 `Missing` entry를
  만들지 않는다.
- Paged list는 object kind를 필수 filter로 받고 stable type과 MeshName을 선택 filter로
  받는다.
- 한 페이지에는 `1..1000`개를 반환한다. 호출자가 크기를 정하지 않으면 100개다.
- Encoding된 한 page의 크기는 최대 4 MiB다. 다음 항목을 더하면 상한을 넘는 경우 그 항목부터
  다음 continuation page로 넘긴다. Entry field의 기존 길이 제한은 단일 항목이 이 상한 안에
  들어오도록 유지한다.
- 각 항목에는 전역 ID, `ObjectGeneration`, `MeshName`, Node RID, 상태와 stable type이
  들어간다.
- Continuation token은 opaque이며 application이 해석하거나 수정하지 않는다. 같은 page
  cycle에서는 ID를 중복해서 반환하지 않고, cycle 중 끝난 변경은 다음 cycle부터 보일 수 있다.
- 전체를 제한 없이 한 번에 반환하는 함수는 제공하지 않는다.
- `Missing`, `Creating`과 Store 오류를 "없는 object"로 캐시에 두지 않는다.

조회 결과는 다음 상태를 사용한다.

| 저장 상태 | ID별 조회 | Paged list |
|---|---|---|
| Record 없음 | empty | 항목 없음 |
| `Creating` | `Creating` entry | `Creating` entry 포함 |
| `Ready` | `Ready` entry | `Ready` entry 포함 |
| Commit 뒤 current owner를 사용할 수 없음 | `Unavailable` entry | `Unavailable` entry 포함 |
| Store 조회 실패 | `Unavailable` Framework error | Page 전체를 error로 끝내고 일부 항목을 성공으로 반환하지 않음 |

Topology 열거는 MeshNode descriptor만 대상으로 한다. ClientServer channel과 classic fanout
channel은 MeshNode가 아니므로 이 목록에 나타나지 않으며, 그것들의 상태는
[Runtime 상태와 운영 진단 §5](../06-observability/01-runtime-monitoring.ko.md#5-topology-상태--routemeshclientserverautomatic-fanout)로
확인한다(§4). Object 위치 조회는 이 열거와 별개이며 ActorId·SpotId 기준으로만 답한다.

MeshName별 service summary는 같은 열거의 descriptor를 센다. [§4.1](#41-대상-descriptor의-owner-lease-검증)의 owner lease
검증을 통과한 descriptor는 ready, 통과하지 못한 descriptor는 stopped로 세며, 전체 수는 둘의 합이다.
Error 수는 이 열거에서 쓰지 않으므로 0이다. Owner lease 조회가 실패하거나 §4.1이 손상으로 판정한 lease를
읽으면 summary를 반환하지 않고 query 전체를 오류로 끝낸다. 조회 실패는 `Unavailable`, 손상은
`InternalFailure`다.

## 8. Actor·Spot을 다른 node로 옮길 때 이 Store가 하는 일

Actor와 Spot이 공통으로 따르는 source·target handoff와 queue 순서의 단일 기준은
[Actor와 Spot relocation 전체 흐름](04-relocation-flow.ko.md)이다. 이 절은 그중 Location
Store가 소유하는 record, generation과 target-only CAS 조건만 구체화한다. Entry Spot Actor,
`PerActor` User Spot의 Actor, `SpotWide` User Spot aggregate를 source node에서 target
node로 옮기는 이동이 대상이다.

Runtime이 종료를 진행하여 새 작업을 받지 않는 상태를
[`Shutdown`](../00-foundation/02-glossary.ko.md#shutdown)이라고 한다. Host 전체의 target 선택과
`Relocate`, `Shutdown` 완료 조건은 [Host relocation와 shutdown](05-host-relocation-flow.ko.md)이
정의한다.

**Location Store의 owner를 source에서 target으로 바꾸는 CAS는 준비를 마친 target만
실행한다.** Source와 Session owner는 target 선택 결과나 timeout을 근거로 Location Store를
사용하지 않는다. Target의 authority CAS는 [공통 relocation §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 완전성 검증 뒤에만 시작한다. CAS가 실패하면 application dispatch를 열지 않는다.

다음 그림은 §5의 owner lease 갱신이 §3.1의 host 실행 조합을 유지하는 동안, target이 현재
record를 읽고 CAS로 owner를 바꾸는 흐름을 보여준다 — Location Store가 소유하는 부분만
그리며, payload chunk 전송과 backlog 병합은 [04](04-relocation-flow.ko.md)가 정의한다.

```mermaid
sequenceDiagram
    participant S as Source runtime
    participant L as Location Store
    participant T as Target runtime

    loop Renew interval마다
        S->>L: owner lease 갱신
        L-->>S: StoreNow·ExpiresAt
        S->>S: 실행권 갱신(§5)
    end
    T->>L: object ID·예상 AuthorityOwnerGeneration으로 현재 record 조회
    L-->>T: 현재 owner·membership·StoreVersion
    Note over T: Restore·temporary queue 등록 완료(04 소유)
    T->>L: 처음 읽은 StoreVersion이 그대로면 owner·membership·수용 공간을 target으로 CAS
    L-->>T: CAS 결과
    alt 성공
        T->>T: dispatch 열기 전 lifecycle 완료
        loop Renew interval마다
            T->>L: 자신의 owner lease 갱신
            L-->>T: StoreNow·ExpiresAt
            T->>T: 실행권 갱신(§5)
        end
    else 조건 불일치
        L-->>T: Conflict · 무변경
        T->>T: 준비된 target 제거(§10)
    end
```

### 8.1 같은 이동과 target 요청을 구분하는 값

| 값 | 용도 |
|---|---|
| `RelocationId` | 이동 하나를 식별하는 0이 아닌 128-bit 난수다. Runtime만 사용한다. |
| `TargetAttemptGeneration` | 같은 target에 보낸 중복 또는 이전 Restore 요청을 구분하는 0이 아닌 값이다. 다른 target 선택에 사용하지 않는다. 언제나 정확 equality로만 대조하며 숫자 크기 순서로 판정하지 않는다([51 §9](../02-channel-transport/06-wire-protocol.ko.md#9-maintenance-capture와-relocation-envelope)). Target node의 lifecycle generation에서 유도해서는 안 된다 — 그 값으로는 같은 target node로 보낸 두 번째 시도를 첫 번째와 구분할 수 없다. |
| [Reservation ID](../00-foundation/02-glossary.ko.md#reservation-id) | `SpotWide` User Spot 전체 이동에서 target 수용 공간을 확보한 요청을 식별하는 0이 아닌 128-bit 값이다. 생성용 ID와 별개다. Object 하나의 이동은 수용 공간을 미리 확보하지 않으므로 이 값을 쓰지 않는다. |

Location Store의 object별 위치 record는 최대 1 MiB다. 큰 목록은 여러 record로 나누고,
relocation 뒤 완료되는 request의 결과는 request별 row로 둔다(§9.3).

| 저장 위치 | 저장 내용 |
|---|---|
| Object별 위치 record | Source와 target, 현재 단계, application version |
| Location Store의 이동 대상 목록 | 정렬된 object ID, generation, membership과 이동할 때 적용할 변경 |
| `SpotWide` User Spot 전체 이동 record | Owner, 전체 변경 세대, 전체 항목 수, 목록 시작 위치와 내용 확인값 |
| `PerActor` User Spot 이동 record | Spot authority source·target, relocation operation ID, 전체 Actor 수와 source·target Actor 수 |
| Request별 결과 row | Relocation 뒤 완료되는 request의 reply bytes와 전달 상태(§9.3) |

복원할 application state·queue·timer는 source memory에만 있으며 Location Store에 저장하지
않는다. 어떤 Actor가 User Spot에 속하는지는 Location Store의 전체 항목 수와 목록 내용
확인값으로 판단한다.

`SpotWide` User Spot 전체 이동은 target 공간을 먼저 확보한다. 이때 object ID, `StoreVersion`, 종류와 stable
type, source와 target의 host 실행 세대, owner 정보와 필요한 공간을 모두 고정한다. Object 하나의
이동은 이 확보 단계를 거치지 않고 §6.1 `NewOwner` CAS가 target의 남은 수용 공간을 확인하고 차감한다.

| 확인 결과 | 처리 |
|---|---|
| 현재 owner와 사용 중인 공간이 요청과 같음 | Target 검사를 계속한다. |
| Source descriptor가 없거나 그 owner lease가 만료됨 | Relocation을 자동으로 이어받지 않는다. 남은 staging record와 payload는 정리 대상으로 둔다. |
| Target host 실행 세대, owner lease, 제공 type과 남은 공간이 모두 유효함 | Target 공간을 같은 Store 요청에서 확보한다. |
| 같은 Reservation ID와 같은 내용 | 앞서 발급한 값을 다시 반환한다. |
| 같은 ID의 내용이 다르거나 target이 만료됨 | `Conflict`이며 아무것도 변경하지 않는다. |

공간을 확보했다는 사실만으로 owner를 바꾸거나 source의 새 작업을 허용하지 않는다. 시간이
지났다는 이유만으로 공간을 반환하지 않는다. 실행 중인 source와 target이 Location Store의
정확한 record를 확인한 뒤에만 계속하거나 취소할 수 있다.

`SpotWide` User Spot 전체를 옮길 때는 두 종류의 Store 변경만 허용한다.

| 변경 목적 | 허용 내용 |
|---|---|
| 새 owner로 이동 | 하나 이상의 object owner를 바꾸며, 필요한 target 공간을 모두 합산해 확보한다. |
| Source fence 또는 이동 완료 뒤 불필요한 진행 정보 제거 | Spot aggregate authority record의 `StoreVersion`을 조건으로 확인하고 변경한다. 모든 object owner, generation, membership과 사용 중인 공간을 유지하며 같은 이동의 진행 정보만 지운다. |

두 목적에 맞지 않는 공간 또는 membership 변경이 있으면 `Conflict`이며 아무것도 바꾸지
않는다. 준비에 성공하면 `(AggregateId, AggregateGeneration)`과 `Prepared` 상태를 기록한다.
같은 요청은 `AlreadyPrepared`, 다른 요청은 `Conflict`다.

`SpotWide`의 마지막 변경은 이동 대상 목록의 시작 위치, 전체 항목 수와 내용 확인값을 다시
검사한다. Owner를 바꾸는 경우 확보한 target 공간을 사용 중으로 전환한다. 이 한 번의 CAS가
성공해야 User Spot과 모든 Actor가 새 owner를 따른다. 취소할 때는 User Spot 전체용으로
확보한 공간만 반환한다.

`PerActor` User Spot은 Spot authority와 Actor owner를 분리해 바꾼다. Target에
runtime-private Spot shell을 준비한 뒤 Spot queue의 current turn과 진행 중인
Create·Join을 끝낸다. 그다음 같은 public SpotId와 ObjectGeneration을 유지한 채 Spot
authority만 target으로 CAS한다. 이 CAS가 target의 남은 수용 공간을 확인하고 차감한다.
이 CAS 뒤 새 `ToSpot`, Create와 Join은 target이 처리한다.

Member Actor는 각자 현재 owner를 유지한다. Framework는 source에 남은 Actor를 독립된
relocation unit으로 준비하고 Actor별 owner CAS를 실행한다. Location Store는 relocation
operation ID와 source·target Actor 수를 함께 갱신하여 합계가 전체 membership 수와 같은지
확인한다. 마지막 Actor와 source relay가 끝나야 PerActor User Spot relocation을
`Completed`로 기록한다.

### 8.2 단계마다 어느 node가 owner인지

Source와 Session owner는 target 선택 결과나 timeout을 근거로 Location Store를 사용하지 않는다.

| 단계 | 인정하는 owner와 target 조건 |
|---|---|
| `Preparing`, `Captured` | Source가 owner다. 최초 `Captured`에는 target 정보가 없다. Capture를 마친 뒤에는 normal host admission을 통과한 target 정보를 같은 이동에 연결할 수 있다. |
| `Prepared` | Source가 owner다. Target 시도 번호, target owner lease와 target node가 모두 있어야 한다. Object 하나의 이동은 수용 공간을 기록하지 않으며 owner 변경 CAS가 확인·차감한다. `SpotWide` User Spot 전체 이동은 §8.3 준비 record의 `capacity`가 확보한 공간이다. |
| `Committed`부터 `Completed`까지 | 정확히 기록된 target이 owner다. 같은 target 시도 번호를 유지한다. |

Aggregate에 참여한 record는 aggregate 기록([§8.3](#83-aggregate-기록과-이동-대상-목록의-저장-형식))이 `committed`이면 `aggregate.relocation.phase`가 아직 `prepared`여도 `Committed` 행으로 읽는다. Authority read([§6.1](#61-read와-cas))가 이 record를 `Found(currentRecord)`로 반환할 때 `aggregate.relocation`은 phase만 `committed`로 바꾸고 기록된 나머지 값(`target` 포함)을 그대로 내놓는다. 이 field를 생략하지 않는다.

Aggregate 기록이 `aborted`이면 그 aggregate의 `aggregate.relocation`(`relocationId`가 marker의 `aggregateId`와 같은 것)도 marker와 함께 없는 것으로 읽는다. 이 marker를 지우는 변경은 같은 쓰기에서 이 relocation도 지운다.

User Spot membership을 바꾸지 않는 Actor 이동은 `NewOwner` CAS 한 번으로 owner를 바꾼다.
같은 target process에서 준비를 다시 하면 target 시도 번호와 준비 정보만 교체한다. 다른
target으로 교체하지 않는다. 이전 시도는 owner를 바꿀 수 없다.

- **같은 relocation의 첫 target 시도 번호는 `1`이고, 시도를 바꿀 때마다 1씩 늘린다.** 비교는 equality로만 한다.
- **Target 시도 번호는 대표 authority 하나가 소유한다.** `Prepared` 뒤 같은 target의 새 시도는 대표
  authority의 `target.attemptGeneration`을 그 `StoreVersion` 조건 CAS 한 번으로 바꾼다. Aggregate 기록은
  준비 요청 내용이 같으므로 바꾸지 않고(`AlreadyPrepared`), participant record와 이동 대상 목록도 바꾸지 않는다.
  Commit CAS는 대표 authority의 현재 시도 번호를 조건으로 하므로 이전 시도는 commit할 수 없다.
- Target의 Restore는 대표가 `Captured`이거나, `Prepared`이고 기록된 target이 자기 자신인 경우를 받는다.
  `Prepared`에 다른 target이 기록돼 있으면 `Conflict`다.

| 이동 종류 | Location Store에서 함께 바꾸는 값 |
|---|---|
| Actor 하나의 host relocation | Actor owner와 `AuthorityOwnerGeneration`. Entry Spot member라면 source와 target Entry membership도 바꾼다. |
| Cross-node `JoinSpot`·`JoinEntrySpot` | Actor owner, source·target membership, 수용 공간과 전체 변경 세대 |
| `SpotWide` User Spot host relocation | Spot과 모든 member Actor의 owner, membership과 수용 공간 |
| `PerActor` User Spot authority 전환 | Spot owner와 generation, target Spot 수용 공간, relocation operation ID |
| `PerActor` member Actor 이전 | Actor owner와 generation, source·target Actor 수, Actor 수용 공간 |

Relocation은 `ObjectGeneration`을 유지하고 `AuthorityOwnerGeneration`만 증가시킨다.
`SpotWide` owner 변경이 완료되기 전에는 일부 object만 target owner로 조회되지 않는다.
`PerActor` relocation에서는 Spot authority 전환 뒤 Actor별 current owner를 조회하므로 일부
Actor가 source에 있고 일부가 target에 있는 상태를 허용한다. 이 상태는 해당 relocation
operation 안에서만 유효하다.

`SpotWide` User Spot의 이동 대상 수에는 고정 상한을 두지 않는다. §1.2에서 설명한 것처럼
목록 한 페이지에는 최대 1,024개와 최대 1 MiB 제한을 적용하고, 페이지가 많으면 상위 목록을
만든다. Actor 하나라도 relocation policy, adapter 또는 target 지원 조건을 만족하지 못하면
state를 저장하기 전에 User Spot 전체 이동을 거부한다.

Target factory와 `Restore`는 `Prepared`를 기록하기 전에 끝낸다. Queue 병합, regular route
전환, callback과 dispatch 개방의 정확한 순서는
[04 「4. 정상 처리 순서」](04-relocation-flow.ko.md)가 정의한다.

### 8.3 Aggregate 기록과 이동 대상 목록의 저장 형식

이 절은 aggregate 변경(§8.1의 `SpotWide` User Spot 전체 이동 등)이 Location Store에 남기는
aggregate 기록, 이동 대상 목록(inventory)과 participant 변경 bytes의 key와 본문 형식을 정한다.
네 runtime은 같은 key에 같은 bytes를 쓰고 서로가 쓴 record를 읽는다. Location Store
provider는 이 record를 opaque bytes로만 다루며 의미를 해석하지 않는다
([02 §4](02-location-store.ko.md#4-conditional-atomic-batch)).

**key.** `{prefix}`는 authority record와 같은 provider storage namespace prefix다. `aggregateId`는
lowercase canonical UUID(8-4-4-4-12)이고 `aggregateGeneration`과 `index`·`level`은 앞에 0을
붙이지 않은 10진 정수다.

| Record | Key |
|---|---|
| Aggregate 기록 | `{prefix}aggregate:{aggregateId}:{aggregateGeneration}` |
| 목록 root | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:root` |
| 목록 page | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:page:{level}:{index}` |
| Participant의 새 authority payload | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:participant:{index}:authorityPayload` |
| Participant의 membership 변경 | `{prefix}aggregate-inventory:{aggregateId}:{aggregateGeneration}:participant:{index}:membershipMutation` |

**Relocation의 key 값.** Relocation(§9.1의 `aggregate.relocation`)이 이 절의 record를 쓸 때
`aggregateId`는 그 `relocationId`이고 `aggregateGeneration`은 `1`이다. 단, aggregate 기록이 없는 Actor 하나의 이동은 목록을 쓰지 않는다(위 `sourceInventorySha256` 문단). 그 밖의 relocation에서 Source는 target을 고르기 전 seal 때
이 목록을 한 번 쓰고, target 시도(`target.attemptGeneration`)가 바뀌어도 같은 목록을 그대로 쓴다.

**Participant 변경 bytes.** Participant의 새 authority payload record와 membership 변경 record는
JSON이 아니라 bytes를 그대로 저장한다. 새 authority payload record는 commit 때 그 participant의
authority `payload`가 될 bytes에서 owner 위치 값(§3.4 authority record `payload`)만 source authority의 값으로 둔 bytes이고, membership 변경 record는
`aggregate-participant-mutation-bytes` 본문 bytes다([09. JSON 저장 형식 §3](09-json-storage-formats.ko.md#3-형식을-바꾸지-않은-값)). 길이 prefix는 record에
저장하지 않는다. 크기 제한과 SHA-256은 본문 bytes에 적용한다. 아래 본문 공통 규칙은 이 두 record에 적용하지 않는다.

**Participant 변경 bytes에는 target에 따라 정해지는 값을 넣지 않는다.** 이 record는 target을 고르기 전 seal 때
쓰고 target 시도가 바뀌어도 그대로 쓰기 때문이다. Target node·route·target 쪽 membership처럼 target 선택에
따라 정해지는 값은 aggregate 기록의 target field(`targetDescriptor`, `targetDescriptorLifecycleGeneration`,
`targetOwner`)와 Restore 요청(command 40)이 소유하고, commit은 그 값으로 target 쪽 변경을 만든다.
Commit이 쓰는 participant authority `payload`는 새 authority payload record bytes에서 owner 위치 값만
`targetOwner`(owner ID·owner lease generation), `targetDescriptor`(mesh 이름·node RID),
`targetDescriptorLifecycleGeneration`(node generation)으로 바꾼 bytes다. `authorityPayloadSha256`은 바꾸기 전
record 저장 bytes의 SHA-256이다. 목록을 저장하지 않는 Actor 하나의 이동에서 commit은 읽은 source authority
`payload`의 owner 위치 값과 현재 Spot 값(Spot ID·종류·generation)을 target 시도의 값으로 바꿔 쓰고, 나머지 값은
source 그대로 둔다. 현재 Spot 값은 Cross-node Actor Join이면 target이 승인한 User Spot, Entry Spot Actor host
relocation이면 target node의 Entry Spot이다([Relocation flow §8](04-relocation-flow.ko.md#8-actor와-spot별-차이)).

**`ownerTransition`이 `preserve`인 participant는 owner 위치 값을 바꾸지 않는다.** 그 participant의 owner는 이 aggregate가 바꾸지 않으므로 commit은 새 authority payload record bytes의 owner 위치 값(owner ID·owner lease generation·mesh 이름·node RID·node generation)이 aggregate 기록의 target 값(`targetOwner`·`targetDescriptor`·`targetDescriptorLifecycleGeneration`)과 이미 같은지 비교한다. 같으면 그 bytes를 바꾸지 않고 payload로 쓰고, 하나라도 다르면 그 aggregate를 commit하지 않고 `DataLost`로 처리한다. `newOwner`인 participant는 위 규칙대로 owner 위치 값을 target 값으로 바꿔 쓴다. 네 언어는 같은 비교를 한다.

**Membership 변경 bytes는 opaque이며 다른 runtime은 내용을 해석하지 않고 SHA-256만 비교한다.** Membership 변경이
없는 participant의 본문은 UTF-8 `[]`(2 bytes)다. 빈 본문은 쓰지 않는다. 논리 Spot ID와 generation이 그대로인
`SpotWide` host 이동에서 이미 그 Spot에 속한 Actor의 membership은 바뀌지 않으므로 그 본문은 `[]`다 —
기존 membership을 다시 직렬화하지 않는다.

**본문 공통 규칙.** Aggregate 기록, 목록 root와 page의 본문은 UTF-8 JSON object이며
[RFC 8785](https://www.rfc-editor.org/rfc/rfc8785)(JSON Canonicalization Scheme, JCS)로
직렬화한 bytes를 그대로 저장한다. 64-bit 정수(generation)는 10진 문자열, 개수·위치(32-bit 범위)는
JSON number, SHA-256은 lowercase hex 64자다. 아래 표에 없는 field가 있거나 표의 field가 빠진
record는 손상된 record로 취급한다. 형식 version field는 두지 않는다 — 이 형식을 쓰는 runtime은
네 언어를 동시에 올리고, 올리기 전에 진행 중인 aggregate를 끝낸다.

**Aggregate 기록.** 같은 aggregate 변경의 준비 요청 내용과 진행 상태를 담는다. 같은 요청인지는
`state`를 뺀 나머지 field가 모두 같은지로 판정한다(§8.1의 `AlreadyPrepared`·`Conflict`).

| Field | 형식 | 의미 |
|---|---|---|
| `aggregateId`, `aggregateGeneration` | UUID 문자열, 10진 문자열 | Key의 값과 같아야 한다. |
| `state` | `preparing \| prepared \| committed \| aborted` | 진행 상태다. `preparing`에서 `prepared` 또는 `aborted`로, `prepared`에서 `committed` 또는 `aborted`로만 바뀐다. Relocation phase(`aggregate.relocation.phase`)와 다른 값이다. |
| `participantCount` | number | 목록 전체 항목 수다. |
| `inventoryDigestSha256` | hex 64자 | 목록 root의 `digestSha256`과 같은 값이다. |
| `targetDescriptor` | `{meshName, routingIdHex}` | 준비 요청이 고정한 target MeshNode다. 모양은 authority의 `allocation.descriptor`와 같다(§3.3). |
| `targetDescriptorLifecycleGeneration` | 10진 문자열 | 준비 요청이 고정한 target 실행 세대다. |
| `targetOwner` | `{ownerId, ownerLeaseGeneration}` | 준비 요청이 고정한 target owner다. `ownerLeaseGeneration`은 10진 문자열이다. |
| `capacity` | `{actors, spots, spotType}` | 합산 확보 공간이다. 모양은 authority의 `allocation.capacity`와 같다(§3.3). |

**목록 root와 page.** 목록은 participant를 canonical authority key의 UTF-8 bytes 오름차순으로 정렬해
0부터 번호(`index`)를 붙인 것이다. Saved-work의 participant ID는 `index + 1`이다([09. JSON 저장 형식 §3](09-json-storage-formats.ko.md#3-형식을-바꾸지-않은-값)의
participant ID 규칙). Level 0 page(leaf)는 항목을 담고, level 1 이상 page는 바로 아래 level의
page reference를 담는다. Page 하나에는 항목이나 reference를 최대 1,024개, encoded 크기 최대 1 MiB까지
담는다([02 §4](02-location-store.ko.md#4-conditional-atomic-batch)).

Page 분할은 저장 bytes만으로 정해서, 같은 목록은 어느 언어가 써도 같은 page와 확인값이 된다. 항목
하나의 크기는 authority key(최대 776 bytes)와 `expectedStoreVersion`(최대 4,096 bytes)에 따라 다르므로
개수만으로는 1 MiB 상한을 지킬 수 없다.

1. Level 0 page는 `index` 순서로 항목을 채운다. 다음 항목을 더하면 그 page의 저장 bytes가 1 MiB를 넘거나
   항목이 1,025개가 되면 그 항목부터 다음 page를 시작한다. Page `index`는 0부터 1씩 늘어난다.
2. 한 level의 page가 둘 이상이면 그 위 level을 만든다. Level `L + 1`의 page는 level `L`의 page reference를
   page `index` 순서로 같은 방법(1 MiB와 1,024개)으로 채운다.
3. Page가 하나뿐인 level이 가장 위 level이다. Root의 `topLevel`은 그 level이고 `topPages`는 그 page
   하나의 reference다.
4. 항목이 0개이면 page를 만들지 않는다. Root는 `totalCount` 0, `topLevel` 0, 빈 `topPages`다.

항목 하나의 저장 bytes는 1 MiB보다 훨씬 작으므로 모든 page는 항목이나 reference를 하나 이상 담는다.

| Record·field | 형식 | 의미 |
|---|---|---|
| root `totalCount` | number | 목록 전체 항목 수다. Aggregate 기록의 `participantCount`와 같다. |
| root `topLevel` | number | 가장 위 page의 level이다. |
| root `topPages` | reference 배열 | 가장 위 level의 page reference다. |
| root `digestSha256` | hex 64자 | 목록 전체의 확인값이다(아래 확인값 규칙). |
| page `level`, `index` | number | Key의 값과 같아야 한다. |
| page `startIndex`, `entryCount` | number | 이 page 아래에 있는 항목의 첫 `index`와 개수다. |
| page `entries` | 항목 배열 | Level 0에서만 항목을 담고 level 1 이상에서는 빈 배열이다. |
| page `children` | reference 배열 | Level 1 이상에서만 reference를 담고 level 0에서는 빈 배열이다. |
| reference `level`, `index`, `startIndex`, `entryCount` | number | 가리키는 page의 같은 field와 같다. |
| reference `sha256` | hex 64자 | 가리키는 page의 저장 bytes(JCS bytes) 전체의 SHA-256이다. |
| 항목 `index` | number | 목록 안의 위치다. |
| 항목 `authorityKey` | 문자열 | Participant의 canonical authority key다. |
| 항목 `expectedStoreVersion` | 문자열 | 준비 때 읽은 participant authority의 `StoreVersion`이다. Opaque 값이며 같은지만 비교한다. |
| 항목 `ownerTransition` | `preserve \| newOwner` | Participant authority의 `aggregate.ownerTransition`과 같다. |
| 항목 `authorityPayloadSha256`, `membershipMutationSha256` | hex 64자 | 같은 `index`의 participant 변경 bytes record(위 key 표) 저장 bytes의 SHA-256이다. Participant authority의 `aggregate`에 있는 같은 이름의 값과 같다. |

**확인값 규칙.** 확인값은 모두 저장 bytes의 SHA-256이다. 저장 bytes가 JCS bytes이므로 같은 내용은
어느 언어가 써도 같은 확인값이 된다.

- Page reference의 `sha256`은 가리키는 page record 하나의 저장 bytes 전체(그 page의 모든 field 포함)를
  입력으로 한다. 항목 하나나 `entries` 배열만 따로 hash하지 않는다.
- Root의 `digestSha256`은 root object에서 `digestSha256` field만 뺀 object(`totalCount`, `topLevel`,
  `topPages`)의 JCS bytes를 입력으로 한다. Reference에 아래 page의 확인값이 들어 있으므로 이 값이
  목록 전체를 고정한다.
- Aggregate 기록의 `inventoryDigestSha256`은 root의 `digestSha256`과 같은 값이다. 확인값을 따로
  계산해 두 번 기록하지 않는다.
- Authority의 `aggregate.relocation.sourceInventorySha256`도 seal 때 고정한 이동 대상 목록 root의
  `digestSha256`과 같은 값이다. 항목의 `expectedStoreVersion`은 준비 때 읽은 값이므로 이 값은 `preparing`
  뒤에 바뀌지 않는다. Aggregate 기록이 없는 Actor 하나의 이동은 그 Actor 하나를 항목으로 가진 목록의
  root `digestSha256`을 쓴다. 한 항목 목록은 authority record만으로 다시 만들 수 있으므로 이 이동은 목록 root·page·participant
  record를 저장하지 않는다(아래 「Relocation의 key 값」의 예외). Target은 읽은 authority record로 한 항목 목록을 만들어 root `digestSha256`을
  계산하고 `sourceInventorySha256`과 비교하며, Store에서 목록 record를 읽지 않는다.

**이 기록들을 처음 쓰는 batch에는 쓰는 host 자신의 owner lease 조건을 넣는다.** 목록 root·page와 participant 변경 record는 source가,
aggregate 기록은 target이 쓴다. 비워진 Store에 주인 없는 기록이 남지 않게 하기 위해서다. 이 batch가 `Conflict`이면 자기 owner lease를
다시 읽고, 유효하지 않으면 다시 쓰지 않고 그 relocation을 끝낸다.

목록 root, page와 participant 변경 bytes record는 한 번 쓰면 바꾸지 않는다. 같은
`(aggregateId, aggregateGeneration)`의 record를 다른 내용으로 다시 쓰지 않으며, 다른 내용이 필요하면
새 `aggregateGeneration`을 쓴다. Commit 또는 abort 뒤 이 record들의 정리는 §8.1의 진행 정보
제거 변경이 맡는다.

**이 aggregate를 가리키는 authority record의 marker를 모두 지운 뒤에만 목록과 aggregate 기록을 지운다.** Marker가
가리키는 기록이 먼저 없어지면 살아 있는 record를 읽을 수 없게 되기 때문이다. **정리는 page와 participant 변경
record를 먼저, 목록 root를 그다음, aggregate 기록을 마지막에 지운다.** Batch
key 상한 때문에 여러 batch로 나눌 수 있다. 읽는 쪽은 aggregate 기록이 `committed`·`aborted`인데 목록 root가
없으면 정리가 끝난 것으로 보고, aggregate 기록이 `preparing`·`prepared`인데 root나 page가 없으면 손상된
record로 처리한다.

**Commit된 aggregate의 participant record는 target이 정리가 확인될 때까지 맡는다.** Owner 변경 commit을 확인한 target은
participant마다 marker를 먼저 지우고, 그다음 `aggregate.relocation`을 지운다(§8.1의 진행 정보 제거). Dispatch를 여는 때와의 순서는
아래에서 이동의 종류별로 정한다. Store 오류, 받지 못한
응답이나 조건 불일치로 끝내지 못하면 이미 있는 주기(owner lease renew interval 또는 relocation polling)마다 그 authority record를
다시 읽고 남은 것만 지운다. 횟수 제한, 별도 deadline과 새 timer를 두지 않는다. Runtime은 정리가 남은 record만 기억한다.

- 다시 읽은 record의 `ObjectGeneration`, `AuthorityOwnerGeneration`과 owner가 이 이동의 commit 결과와 같을 때만 지운다. 여기에 더해
  marker는 `aggregateId`와 `aggregateGeneration`이, `aggregate.relocation`은 `RelocationId`가 이 이동의 것일 때만 지운다. 지우는 변경은
  그때 읽은 `StoreVersion`을 조건으로 하고, commit 뒤에 바뀐 `payload`를 그대로 둔다.
- Record가 `Missing`이거나, 세대나 owner가 다르거나, 이 이동의 marker와 `aggregate.relocation`이 모두 없으면 그 record의 정리는
  끝난 것이다. 한 participant의 실패가 다른 participant의 정리를 막지 않는다.
- 이 target의 owner lease가 끝나거나 host가 `Draining`에 들어가면 새로 다시 시도하지 않는다. 이미 보낸 Store 요청은
  [Host relocation §14](05-host-relocation-flow.ko.md#14-shutdown과-relocate의-경쟁)의 deadline을 따른다. Target process가 끝난 뒤의 object는
  [실패 정책 §5](06-failure-failover-policy.ko.md#5-host-relocation-장애)를 따른다.
- 정리가 늦어져도 확인된 commit의 결과를 바꾸지 않는다. Dispatch는 정리의 첫 시도만 기다리고, 다시 시도하는 것은 기다리지 않는다.
  첫 시도는 모든 participant를 합쳐 owner lease의 renew timeout(기본 3초)까지만 기다린다. 일부가 실패했거나 그때까지 결과를
  받지 못했으면 그대로 진행하고, 남은 것은 위의 주기에 다시 시도한다. Owner lease 갱신은 이 정리를 기다리지 않는다.
  - 기본 순서에서 첫 시도는 marker 제거다. 그다음 dispatch를 열고 `aggregate.relocation`을 지운다.
  - 수락한 request가 없는 Deferred Join은 Join completion callback 전에 정규화하므로
    ([Actor membership §4.2](../03-spot-actor/05-spot-actor-membership.ko.md#42-다른-node의-spot으로-actor를-join하는-순서)), 첫 시도가 marker와
    `aggregate.relocation`을 모두 지운다. 그다음 callback을 끝내고 dispatch를 연다. 첫 시도가 실패해도 이 순서는 같다.
- Target 흐름은 모든 participant의 정리가 끝난 뒤에 terminal이 되고, 그때 완료 신호를 낸다. 정리가 끝나기 전에 시작한 다음 Actor Join과
  User Spot authority 이전은 [공통 relocation §9](04-relocation-flow.ko.md#9-timeout-failure와-cancellation)대로 자기 deadline 안에서 이
  신호를 기다린다. Host `Relocate`는 같은 절의 `Blocked/OperationInProgress` 규칙을 따른다.
- 정리가 남은 채 다시 시도하지 않게 되면 target 흐름은 그때 terminal이 되고 완료 신호를 낸다. 깨어난 호출은 host가 종료 중이면
  `ShuttingDown`, 아니면 `Unavailable`로 끝난다. 정리가 끝난 것을 확인하지 못했기 때문이다.

**Aggregate 기록 없이 남은 목록도 진행 정보를 지우는 쪽이 지운다.** §8.1의 진행 정보 제거 변경이 성공한 뒤 그
relocation의 aggregate 기록이 없으면(seal 때 목록을 쓰고 aggregate 기록을 쓰기 전에 취소한 경우), 제거한 쪽이 같은
`(aggregateId, aggregateGeneration)`의 page와 participant 변경 record를 먼저, 목록 root를 그다음에 지운다. 그
runtime이 아직 이 record들을 쓰는 중이면 쓰기가 끝난 뒤에 지운다. Process가 먼저 끝나거나 삭제가 실패해 남은
record는 그대로 둔다. 진행 정보가 없는 relocation의 목록은 어느 runtime도 사용하지 않으며, 남은 record를 찾아
지우는 scan, timer와 만료를 두지 않는다.

## 9. Restore·완료 기록과 Store의 관계

Queue 중지, 동시 이동 수, payload 구성, timer와 Session 처리는
[05 「7. Relocation unit과 batch 순서」](05-host-relocation-flow.ko.md)가 정의한다. Payload의
chunk 분할, 전송 예산과 전송 실패 규칙은
[Actor와 Spot relocation 전체 흐름](04-relocation-flow.ko.md)이 정의한다. 이 절은 Location
Store가 어느 데이터를 복원 근거로 인정하는지만 정의한다.

### 9.1 복원 데이터가 공식 데이터가 되는 시점

"이 bytes가 이 이동의 공식 snapshot"임은 Restore 대화가 확정한다. Restore 요청은 payload의
전체 길이, chunk 수와 CRC-32C checksum을 선언하고, 이 요청과 각 chunk, target의 Location
Store CAS는 같은 `RelocationId`, target attempt와 source fence로 결합된다. Target은 이
값들이 정확히 같지 않은 Restore와 chunk를 조립에 연결하지 않고 폐기하므로, 늦게 도착한 이전
attempt의 payload가 현재 이동에 섞이지 않는다. Location Store는 payload의 위치나 checksum을
가리키지 않는다.

| 단계 | Location Store에 기록하는 값 | 다음 단계 조건 |
|---|---|---|
| `Preparing` | Source owner 정보와 이동 대상 목록의 내용 확인값 | 현재 source와 모두 같아야 한다. |
| `Captured` | Capture 완료와 목록 내용 확인값. Payload 위치는 기록하지 않는다. | Source가 payload 전체를 memory에 유지하고 있어야 한다. |
| `Prepared` | Target 시도 번호와 target owner 정보 | Target이 payload 조립과 checksum 확인, Restore와 relocation temporary queue 등록을 끝내야 한다. |
| Owner 변경 | Target owner와 membership | Restore를 끝내고 Object 하나 또는 User Spot 전체의 CAS가 성공해야 한다. Object 하나는 같은 authority CAS가 target 수용 공간을 확인하고 source에서 target으로 사용량을 옮긴다. `SpotWide` User Spot 전체는 §8.1에서 확보한 공간을 같은 CAS에서 사용 중으로 전환한다. |
| `Completed` | Target dispatch와 필요한 lifecycle을 열고 필요한 Session route update를 보냈다는 상태 | 별도 target completion reply는 없으며 이전 주소를 통한 모든 relay 종료를 기다리지 않는다. 늦은 relay는 Message Follow가 처리한다(§7.3). [§9.3](#93-source가-바뀐-뒤-끝난-request를-처리한다)의 완료 결과 row 상태를 기다리지 않는다. |

Target은 Restore 요청과 결합 값이 같은 chunk만 조립에 넣는다. 조립한 payload의 checksum이
선언한 값과 다르거나 이동 대상 목록의 내용 확인값이 다르면 복원과 owner 변경을 시작하지
않고 명시적 실패로 응답하며, 부분 조립 payload로 복원하지 않는다. 같은 `RelocationId`라도
target attempt가 다르면 이전 attempt의 temporary queue와 조립 상태를 사용하지 않는다. 결합
값이 같은 Restore 재전송은 선언한 길이와 checksum이 처음 값과 같을 때만 기존 조립 상태를
재사용한다. 같은 결합 값에 다른 길이나 checksum이 도착하면 기존 조립 상태를 재사용하지도
덮어쓰지도 않고 명시적 conflict 실패로 끝낸다.

**Authority commit(위 "Owner 변경" 행의 CAS)은 authority row 자신의 identity — `SpotWide` User Spot 전체 이동이면 reservation
id, 그리고 이 CAS가 어느 이동에 속하는지 식별하는 generation(`AuthorityOwnerGeneration`, target
attempt) — 와 §6.1 `NewOwner` 조건(`StoreVersion`·target owner lease·수용 공간)만 검증한다.**
Target node의 liveness와 descriptor lifecycle generation 검증은
여기서 하지 않으며, 그 검증은 Restore 이전에 실행된 admission/join 경로(§7)의 책임이지 Store
commit 자체의 책임이 아니다. 일치하는 identity fence 아래 성공한 Store commit은 그 순간
가리키는 target node가 실제로 살아 있는지와 무관하게 authoritative하다.

| 실패 시점 | 처리 |
|---|---|
| `Preparing` 또는 capture 중 source 종료 | 현재 source owner를 확인한 뒤 이동을 취소한다. |
| `Captured` 뒤 relay-ready reply가 accepted되기 전 target의 명시 실패 | 이동을 취소하고 source owner를 유지한다. Source는 memory에 유지한 payload로 source queue를 복원한다. 다른 target을 자동 선택하지 않는다. |
| 조립한 payload의 checksum 불일치 | Target은 복원을 시작하지 않고 명시적 실패로 응답한다. 재시도하지 않으며, source는 위와 같이 복원한다. |
| `Captured` 또는 `Prepared` 직전에 필수 정보가 사라짐 | Owner를 바꾸지 않고 이동을 취소한다. |

`Captured` 전의 요청 실패는 일반 connection failure, timeout 또는 cancellation으로 처리한다.
이미 받았던 작업을 다른 node에서 자동 실행한다고 보장하지 않는다. `Captured` 뒤에는 source
memory의 payload를 현재 source와 target process가 정상 handoff를 계속하는 근거로 사용한다.
Process 재시작 뒤 자동 복구에는 사용하지 않는다.

Target은 object ID와 예상 `AuthorityOwnerGeneration`으로 현재 위치를 직접 읽는다. 여기서
종류, stable type, membership, 수용 공간과 `StoreVersion`을 얻는다. Record가 없거나
generation이 다르면 factory와 복원 준비를 시작하지 않는다. Network command에 이 위치 정보
전체를 복사하여 보내지 않는다.

### 9.2 Target이 새 message를 받기 시작하는 시점

Target은 factory와 `Restore`를 실행하는 동안 새 message를 relocation temporary queue에
보관하고 application handler에는 전달하지 않는다. 같은 target process 안에서 Restore를
다시 시도하면 실패한 instance를 버리고 새 instance를 만든다. Application callback은 같은
입력을 다시 받아도 상태가 깨지지 않아야 한다. Framework는 callback이 외부 system에 만든
변경을 정확히 한 번만 실행했다고 보장하지 않는다. Target process가 종료되면 다른 runtime이
같은 payload로 Restore를 자동 재개하지 않는다.

**Target은 다음 조건을 모두 만족한 뒤에만 `Ready`가 된다.**

- Owner와 membership 변경을 완료했다.
- 미완료 작업과 timer 복원을 완료했다.
- Saved work, boundary 전 relay와 나머지 temporary work를 실제 execution queue에 순서대로
  넣었다.
- Temporary queue 등록을 제거하고 regular route로 atomic하게 전환했다.
- 필요한 lifecycle callback을 끝내고 application dispatch를 열었다.

Source ingress hold 원본 제거, 위치 record의 `Completed` 변경과 Session Actor command 44
route update 적용은 target application message 처리를 막지 않는다. 실행 중인 source와
target runtime이 이 후속 작업을 각자 계속한다.

Owner 변경이 commit되면 resolver는 target을 그 object의 route로 반환한다. 위 `Ready` 조건을
아직 다 만족하지 않은 target은 그 route로 온 message를 거절(`NotFound` 등)하지 않는다. Regular route로
전환하기 전에는 이 절 첫 문단의 temporary queue에, 전환한 뒤에는 실제 execution queue의 이미 넣은 작업
뒤에 받아 application dispatch를 열 때 순서대로 실행한다. 그래서 dispatch가 정상으로 열리면 caller는
commit과 dispatch 개방 사이에 보낸 첫 요청도 실패 없이 처리받는다. Lifecycle이나 Join completion이 계속 실패해
dispatch를 열지 못하면 [Spot과 Actor membership §4](../03-spot-actor/05-spot-actor-membership.ko.md#4-actor-join과-commit-순서)의
규칙으로 끝낸다. Target dispatch 전환 뒤 이전
owner를 통한 reply 전달(§9.3 row)은 `Ready`와 `Completed`를 막지 않는다. (#5576)

`PerActor` User Spot의 target shell은 Spot authority CAS, source Spot queue relay와 target
Spot admission 준비가 끝나면 `ToSpot`, Create와 Join에 대해 Ready가 된다. Member Actor
전체의 이전을 기다리지 않는다. Actor direct resolve는 각 Actor의 current owner와 Ready
상태를 사용하며 아직 source에 있는 Actor를 target으로 추측하지 않는다.

### 9.3 Source가 바뀐 뒤 끝난 request를 처리한다

| 값 | 용도 |
|---|---|
| `OperationId` | 이미 수락한 request를 중복 처리하지 않게 구분한다. |
| Source request 정보 | Source `OwnerId`, `LeaseGeneration`, Node RID와 node 실행 세대를 함께 기록한다. |
| `ReplyRouteId` | 원래 request의 reply를 보낼 route를 구분한다. Send와 event에는 없다. |
| 저장한 완료 결과의 key | `RelocationId`, source request 정보와 `OperationId`를 함께 사용한다. |

`OperationId`와 `ReplyRouteId`는 같은 source host 실행 중에 0이 아니며 재사용하지 않는다.
값을 모두 사용하면 runtime이 더 진행할 수 없는 오류다.

**Source request 정보의 `OwnerId`와 `LeaseGeneration`은 request를 보낸 admitted peer의 MeshNode descriptor에서
얻는다. Bound session tail이 있는 Actor request는 그 binding이 이미 가리키는 Session owner identity를 쓴다. Descriptor를 고르는 규칙과 찾지 못했을 때의 결과는 bind의 Session owner identity와 같다([Session·Actor
binding §4](../04-session/02-session-actor-binding.ko.md#4-binding이-잇는-값과-보관하는-정보)).** Request를 처음 수락하는
owner가 수락할 때 이 값을 한 번 읽어 기록한다. Relay나 relocation으로 넘겨받은 request는 기록한 값을 그대로 쓰고
Store를 다시 읽지 않는다. Peer admission은 Store에서 이 descriptor를 읽을 때까지 기다리지 않는다.

**완료 결과는 request마다 Location Store row 하나로 저장한다.** Authority의 집계 필드
(완료 수, 전달 대기 수, payload reference·checksum)는 쓰지 않는다.

**Row key와 값.** Row의 logical key는 `$zlink/relocation-reply/<relocationId>/<ownerId>.<leaseGeneration>.<nodeRid>.<nodeGeneration>/<operationId>`이다.
`<relocationId>/`까지가 한 relocation의 prefix이고, 끝의 `/`까지 포함해 prefix snapshot scan에 쓴다. 정수는 부호와 선행 0이 없는
10진수, `nodeRid`는 RoutingId raw bytes의 소문자 16진수, `operationId`는 §3.4 creation terminal key와 같은 32자 소문자 16진수다.
값은 [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785) canonical JSON object이며 Location Store value 상한(1 MiB,
[Location Store](02-location-store.ko.md))을 따른다. 값의 정수(`formatVersion`, `replyRouteId`, `leaseGeneration`, `nodeGeneration`)는 key와 같은 10진수 JSON 문자열이며, 이 형식이 아닌 정수 값은 `DataLost`다.

| Field | 의미 |
|---|---|
| `formatVersion` | 현재 값은 문자열 `"1"`이다. 다른 값은 읽지 않고 `DataLost`로 처리한다. |
| `relocationId`, `objectKey`, `source`, `operationId`, `replyRouteId` | Key와 위 표의 값이다. Key와 다르면 `DataLost`다. |
| `writer` | 이 row를 바꿀 수 있는 target owner lease(`ownerId`, `leaseGeneration`)다. |
| `state` | `accepted`, `pending`, `terminalReceived`, `alreadyTerminal`, `sourceLeaseExpired` 중 하나다. |
| `reply` | `pending` 이후의 최종 reply bytes(기존 reply 직렬화, [RFC 4648 §4](https://www.rfc-editor.org/rfc/rfc4648#section-4) base64)다. `accepted`에는 없다. 한 번 쓰면 바꾸지 않는다. |

**수락 집합은 target commit에서 확정한다.** Target commit CAS는 authority·membership 변경과 같은 batch에서 capture와
boundary 전 relay request마다 `accepted` row를 하나씩 `Missing` 조건으로 만든다. Boundary 뒤의 일반 request, send, event와
timer는 집합에 넣지 않는다. 이 batch는 Location Store batch 상한(2,048 key, encoded 4 MiB)을 authority·membership key와
함께 쓴다. 상한을 넘으면 commit하지 않고 그 relocation을 `InternalFailure`로 abort한다. 이 상한은
[Relocation flow §5.3](04-relocation-flow.ko.md#53-relocation-전용-capacity-제한을-두지-않는다)이 유지하는 relocation 밖의 제한이다.

**결과는 row CAS 한 번으로 받는다.** Request가 끝나면 writer는 그 row를 `accepted`에서 `pending`으로 바꾸며 `reply`를 쓴다
(`Version` 조건). 이미 `pending` 이후이면 그 결과를 버린다. 같은 request의 결과는 한 번만 받는다. Reply bytes를 넣은 row가
value 상한을 넘으면 그 reply 대신 `InternalFailure`(failure code `requestFailed`,
[Framework error model §2](../00-foundation/07-framework-error-model.ko.md)) 실패 reply를 넣는다. Request는 이미 실행됐고 결과
bytes만 보관하지 못한 것이므로 새 error kind를 두지 않고 relocation도 실패로 바꾸지 않는다. 원래 requester에게 reply를 보내는
일은 `pending` CAS가 끝난 뒤에만 한다.

**전달 확인도 row CAS다.** 아래 표의 근거를 얻으면 writer는 그 row를 `pending`에서 해당 상태로 한 번 바꾼다. 이미 같은 상태면
멱등으로 성공이고, 다른 terminal 상태면 바꾸지 않는다.

| 상태 | 완료를 확인하는 근거 |
|---|---|
| `terminalReceived` | 원래 request를 보낸 source가 첫 완료 결과를 받았다고 응답했다. |
| `alreadyTerminal` | Source가 같은 완료 결과를 이미 받았다고 응답했다. |
| `sourceLeaseExpired` | Location Store에서 row의 source owner lease가 끝났음을 확인했다. |

Connection 종료나 재연결, 중간 node의 submit 성공만으로 완료 결과를 받았다고 판단하지 않는다. Target은 `pending` row를
현재 route로 계속 보낸다. `Relocate` deadline은 `Relocate` 호출만 끝내며 전달을 멈추지 않는다.

**Writer.** Row를 바꾸는 CAS는 row의 `writer`가 가리키는 owner lease가 유효할 때만 한다. Writer는 그 relocation의 target
owner lease이며, dispatch가 열려 relocation publication을 해제한 뒤에도 같은 lease로 결과와 확인을 기록한다. 새 relocation이
object owner를 바꿔도 이전 relocation의 row writer는 바뀌지 않는다. Writer lease가 끝난 row는 아래 보관 기한이 지나면
사라지고, 다른 runtime이 그 row를 이어받지 않는다.

**보관 기한.** Row는 Location Store expiry로 보관한다. `accepted`와 `pending` row는 24시간이며 writer가 만료 전에 같은 값으로
다시 써서 연장한다. Terminal 상태 row는 그 CAS에서 5분으로 줄인다(creation terminal과 같다). Store가 만료한 row를 지우므로
별도 삭제 주체를 두지 않는다.
읽을 수 없는 row(값 해석 실패·key와 다른 field)는 `DataLost`로 관측만 하고 writer가 연장하지 않는다. 상태를 알 수 없어
연장 기한(24시간·5분)을 고를 수 없기 때문이다. 그 row는 마지막으로 쓴 expiry에 Store가 지운다. Runtime은 그 row를 지우거나
덮어쓰지 않으며, scan은 그 row만 건너뛰고 나머지 row를 계속 처리한다.

**Relocation 종료와 다음 relocation.** Dispatch가 열리면 relocation publication을 해제하고 `Completed`를 기록한다. `Completed`는
row 상태를 기다리지 않는다. `pending` row가 남아 있어도 그 object의 다음 `Relocate`를 막지 않는다. 다음 relocation은 진행 중인
handoff만 기다린다.

**Target 실행이 끝난 뒤.** [실패 정책 §5](06-failure-failover-policy.ko.md#5-host-relocation-장애)대로 다른 runtime이 이 relocation을
이어받지 않는다. 그 정책이 object를 다시 활성화하는 경우에만, 그 runtime은 활성화 전에 relocation prefix snapshot으로 row를 찾아
`pending` row의 reply bytes만 다시 보낸다. Handler, Restore, 끝나지 않은 queue와 target 재선택은 다시 하지 않는다. 결과 CAS 전에
target이 끝나 `accepted`로 남은 row는 보내지 않고 만료로 사라진다. 그 request의 caller는 자기 deadline으로 끝난다.

### 9.4 Relay-ready accepted 전 취소

Relay-ready reply가 accepted 상태가 되기 전 명시적으로 취소할 때는 다음 순서를 지킨다.

1. Source가 새 작업을 받지 않는 상태를 유지한다.
2. Target temporary queue의 작업을 실행하지 않고 폐기한다. Source ingress hold 원본과
   저장해 둔 기존 작업은 원래 순서대로 source queue에 되돌린다.
3. Bound Session이 있으면 command 44 abort를 one-way로 보낸다. Session owner가 이 abort에서
   하는 일 — matching seal 해제와 held message 제출 순서 — 은
   [session/02 「8. Actor relocation 중 Session의 책임」](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임)이
   정의한다. 여기서는 적용 reply를 기다리지 않는다는 사실만 필요하다.
4. 확보한 target 공간과 target의 조립 중인 chunk staging을 정리한다.
5. Location Store를 읽거나 쓰지 않고 source owner, generation과 사용 중인 공간을 유지하며
   이동 진행 정보만 제거한다.
6. Source가 새 작업을 다시 받는다.

위 정리가 끝나기 전에 source가 새 작업을 받으면 안 된다.
Location Store에서 진행 정보를 지우는 §8.1 변경과 그 뒤의 이동 대상 목록 정리(§8.3)는 위 순서에 들지 않으며,
source가 새 작업을 받는 조건이 아니다.

Relay-ready reply가 accepted 상태가 되기 전에 PREPARE나 chunk 전송의 결과가 불명확해지면([공통 relocation §9](04-relocation-flow.ko.md#9-timeout-failure와-cancellation))
명시적 취소가 아니다. Source는 새 작업을 받지 않는 상태로 [§10](#10-store-응답을-받지-못했을-때)의 `Preserve`를 실행하고, 성공을 확인한 뒤에 위
순서대로 source queue를 복원하고 command 44 abort를 보낸다. 5번의 Store 접근 생략은 이 경우에 적용하지 않는다.

Relay-ready 뒤의 source 재개는 [공통 relocation §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 `Preserve` fence 성공으로 결정한다. Target CAS가 실패하면 target staging을 정리한다.

## 10. Store 응답을 받지 못했을 때

Framework가 Store 요청의 결과를 받지 못하면 성공이나 실패를 추측하지 않는다. 같은 key와
처음 읽은 version으로 Store를 다시 확인한다. 이 규칙은 target이 실행한 Location Store
CAS에 적용한다. Cutover와 Session route update는 one-way이므로 target이 source에 보내는
completion reply가 없으며, source는 Location Store를 대신 갱신하지 않는다. Provider 함수의
정확한 반환값과 입력 제한은 [Location Store](02-location-store.ko.md)가 정의한다.

일시적 오류나 불확정 응답의 target CAS는 같은 expected source fence, `RelocationId`와 expected `StoreVersion`으로 원래 `NewOwner` CAS(`SpotWide`에는 §8.1의 whole-unit batch)를 다시 제출한다. Target은 이 재제출에 deadline이나 별도 timeout을 두지 않는다. 재제출은 같은 `RelocationId`의 target commit 확인, 이 target commit을 배제하는 definitive `Conflict`, source `Preserve` 확인, commit 확인 전 target lease 만료 중 하나로 끝난다. Target commit이 확인되면 target dispatch를 열고, 나머지 경우에는 staging을 폐기한다. Commit 확인 전에는 dispatch를 열지 않는다.

Commit 없이 staging을 폐기하는 standalone Actor target은 relocation `phase`를 `aborted`(§9.1)로 바꾸는 CAS도 이 규칙으로 다시 제출하며, 이 재제출은 위 종료 조건에 더해 그 CAS의 적용으로도 끝난다. Expected `StoreVersion`이 그대로인 `Conflict`는 target commit을 배제하지 않으므로 불확정 응답으로 다룬다.

Restore 유효시간(relocation을 시작한 operation의 deadline)은 source가 판정한다. Source는 이 시각에 target `NewOwner` CAS가 기대하는 `StoreVersion`을 조건으로 §6.1의
`Preserve`를 실행한다. 다만 cutover를 제출하기 전에 PREPARE나 chunk 전송이 결과를 알 수 없는 실패로 끝나면
([공통 relocation §9](04-relocation-flow.ko.md#9-timeout-failure와-cancellation)) 이 시각을 기다리지 않고 바로 같은 조건으로 `Preserve`를 실행한다. Source `Preserve` 성공이 확인되면 target의 늦은 CAS는 commit할 수
없다. Source는 owner로 남아 [공통 relocation §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의
보관 작업을 다시 처리한다. 같은 `RelocationId`의 target owner가 이미 확인되면 source는
target route를 채택한다.

**이후 이동이 이어진 경우.** Target이 commit한 뒤 authority를 steady로 정규화하거나 같은 object를 다시
이동하면, source가 다시 읽은 authority에는 이 `RelocationId`도 첫 target owner도 남지 않는다. Source는
다시 읽은 authority가 다음 세 조건을 모두 만족하면 이 relocation의 target commit이 확인된 것으로
판정한다.

- `ObjectGeneration`이 source가 이동한 object와 같다.
- `AuthorityOwnerGeneration`이 source가 relocation을 시작할 때의 값보다 크다.
- Owner가 source가 아니다.

근거는 §6.1의 owner 변경 종류다. `ObjectGeneration`을 유지하고 `AuthorityOwnerGeneration`을 올리는
것은 `NewOwner`와 `SpotWide`의 whole-unit batch(§8.1)뿐이다. Owner lease 만료 뒤의 재생성과
`Reincarnate`는 새 `ObjectGeneration`을 만든다. Source가 owner인 동안 source에서 owner를 옮기는 이
두 변경은 진행 중인 이 relocation의 target CAS뿐이다. Source는 한 object에 relocation을 하나만 진행하며,
이는 그 object가 속한 aggregate relocation에도 같다. 이전 relocation의 늦은 CAS는 source `Preserve`가
배제한다. 따라서 세 조건이 성립하면 이 relocation의 target CAS가 먼저 commit됐고, 그 뒤의 owner 변경은
그 target에서 이어진 이동이다. 이 판정은 별도 commit 기록을 추가하지 않는다.

이 경우 source는 보관 사본을 해제하고 source 정리를 한 번 수행한다. Message Follow route는 다시 읽은
owner에 따라 다르다.

- **Owner가 첫 target이면** source는 다시 읽은 authority의 현재 `AuthorityOwnerGeneration`으로 §7.3의
  route를 설치한다. 첫 target이 정규화만 했다면 이 값은 첫 commit 값과 같고(§6.1의 `Preserve`는 owner와
  generation을 유지한다), 다른 node를 거쳐 첫 target으로 돌아왔다면 첫 target이 지금 보유한 authority의
  값이다. 어느 경우든 route가 전달하는 message는 그 값을 가진 현재 owner가 받는다.
- **Owner가 첫 target도 source도 아니면**(첫 target에서 다음 이동이 이어졌다) 다시 읽은 authority에는
  첫 target의 commit 값이 남지 않고, Store는 그 뒤 이동마다 그 ID의 counter에서 새 generation을 발급하므로 source는 그 값을
  알 수 없다. Source는 §7.3의 route를 설치하지 않는다. 이 **연속 이동 예외**에서 이후 source로 도착한
  message는 §7.3의 route 없음 결과(`Unavailable`)로 끝난다. Source는 다시 읽은 현재 owner로 직접 가는
  route를 만들거나 첫 target의 generation을 추측하지 않는다. Bound Session의 route는 각 target의 command 44와 이후
  이동의 seal·route 전환([Session과 Actor binding §8](../04-session/02-session-actor-binding.ko.md#8-actor-relocation-중-session의-책임))이
  옮기며, source의 Message Follow route에 의존하지 않는다. `ObjectGeneration`이
다르거나 `AuthorityOwnerGeneration`이 커지지 않았는데 owner가 source도 첫 target도 아니면 기존대로
실패(`DataLost`)로 판정한다. `Preserve` 응답이 불확정이면 source lease가 유효한 동안 새 timer 없이 이 절의 Store-failure 정책으로 반복한다. Source lease 만료는 source의 작업을 [공통 relocation §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)의 expired-owner terminal로 끝낸다. Source가 다시 읽은 authority가 없으면(`Missing`) source fence가 성립하지 않으므로 source는 `Preserve`를 시도하지 않는다. Source는 owner lease가
§5에 따라 유효할 때만 dispatch를 재개한다.

**Commit 뒤 authority가 지워진 경우.** Target이 commit한 뒤 Actor를 파괴하면 source가 commit을 읽기 전에 authority가 `Missing`이 될 수 있다. 그래서 source는 `Missing`만으로 terminal을 정하지 않고 이 relocation의 target이 보낸 `actorLeft`(29)로 commit을 확인한다. Target은 CAS commit 뒤에만 29를 보내므로([Spot과 Actor membership §4.2](../03-spot-actor/05-spot-actor-membership.ko.md#42-다른-node의-spot으로-actor를-join하는-순서) 7단계) 다음 조건을 모두 만족하는 29는 이 relocation의 commit 증거다.

- 보낸 node가 source가 cutover를 보낸 target attempt의 node(RID와 node lifecycle generation)다.
- `actor`의 `ActorId`와 `ObjectGeneration`이 source가 이동한 object와 같다.
- `previousMembership`이 source가 relocation을 시작할 때의 membership과 같다.
- `currentAuthorityOwnerGeneration`이 source가 relocation을 시작할 때의 `AuthorityOwnerGeneration`보다 크다.

이 29가 `Missing`을 읽기 전에 이미 도착했거나, restore 유효시간과 source lease 만료 중 먼저 오는 시각 전에 도착하면 source는 target commit이 확인된 것으로 판정한다. Source는 보관 사본을 해제하고 source 정리와 source Spot의 `OnLeaveActor`를 한 번 수행하며, Message Follow route는 설치하지 않는다 — 위 연속 이동 예외와 같이 이후 source로 도착한 message는 §7.3의 route 없음 결과(`Unavailable`)로 끝난다. 그 시각까지 일치하는 29가 없으면 expired-owner terminal로 끝낸다. 이 판정은 새 timer, 상수나 별도 commit 기록을 추가하지 않고 이미 오가는 29와 source가 가진 restore 유효시간·lease만 쓴다. 29가 유실되면 expired-owner terminal로 끝나며, 이는 `OnLeaveActor` 통지의 실패가 completion을 막지 않는다는 규칙([Spot과 Actor membership §4](../03-spot-actor/05-spot-actor-membership.ko.md#actor-join-completion))과 같다.

`StoreFailureGrace` 동안에는 마지막으로 완전히 읽은 descriptor 목록을 유지한다. 그 목록의
target에 대한 connection intent(아직 연결되지 않은 target 포함)를 유지하고 기존 connection의 연결
상태 판단을 계속하되, 그 목록 밖의 새 target에는 connect하지 않는다. Grace가 끝난 뒤에도 descriptor
전체를 같은 시점의 목록으로 다시 읽기 전에는 이 목록을 바꾸지 않는다.
Grace 종료는 실행권이나 admitted 연결을 바꾸지 않으며, grace는 새 target 연결 범위만 정한다.

이 유예 시간은 owner lease나 relocation deadline을 연장하지 않는다. 실행권은 §5 한 곳에서 결정한다. Store 연결이 복구되면 owner 정보와 descriptor 전체 목록을 다시 확인한 뒤 필요한
connection 변경만 적용한다.

복구 뒤 처음 다시 읽은 전체 목록에서 빠진 target의 connection intent는 곧바로 제거하지 않는다.
Store가 비거나 lease가 만료된 동안에는 살아 있는 owner도 아직 descriptor를 다시 게시하지 않았을 수
있기 때문이다. 제거는 복구 시점부터 owner lease TTL([§5](#5-store-장애-중-실행권과-새-작업-수용))이
지난 뒤 다시 읽은 전체 목록에도 그 target이 없을 때부터 한다. MeshNode는 [MeshNode §7.1](../03-spot-actor/03-mesh-node.ko.md#71-peer-연결)의
조건을 따르며, 그 조건은 admitted peer의 연결을 끊지 않는다. ClientServer client는
[ClientServer channel §7](../02-channel-transport/03-client-server-channel.ko.md#descriptor-removed)의 조건을 따른다. 새로 보인 target의 connect는 복구 직후
적용한다.

Provider 요청을 시작하기 전에 cancellation되면 Store를 호출하지 않을 수 있다. 요청을 시작한
뒤 cancellation, timeout 또는 provider error가 발생하면 Store 변경 여부를 알 수 없다. 이때
Framework는 같은 key와 예상 `StoreVersion`을 다시 읽어 결과를 확인한 뒤 필요한 경우에만
재시도한다.
MeshNode descriptor 쓰기를 다시 보냈을 때 저장된 record가 보낸 descriptor와 갱신 시각(`updatedAtEpochMs`)만
다르면 앞선 쓰기가 이미 반영된 것이므로, intent(`NewClaim`·`Renew`)와 관계없이 `Stored`로 끝난다.

Provider가 비동기 요청이 끝난 뒤에도 입력 bytes를 보관하면 복사본을 만들어야 한다. 성공 결과로 반환한
bytes는 이후 바뀌지 않아야 한다.

## 11. Host가 종료될 때 Store record를 정리한다

Host 명령의 상태와 최종 결과는 [Host relocation와 shutdown](05-host-relocation-flow.ko.md)이
정의한다. 이 절은 Location runtime이 Store record와 process 내부 resource를 정리하는 순서만
정의한다.

Actor·Spot의 현재 위치 record는 [§6.1](#61-read와-cas)의 명시적 `Delete`나 조건부 해제로만 제거한다. `Delete`는 `StoreVersion`,
현재 owner와 사용 중인 수용 공간을 확인한다. Host descriptor가 사라졌다는 이유만으로
object의 위치 record를 삭제하지 않는다.

**Owner cleanup sweep(`removeAllByOwner`)은 authority row만 회수한다** — shutdown하는 host의
owner id와 lease generation이 일치하는 row만 대상이다. Descriptor는 host가 정상 종료할 때
자신이 직접 삭제한다. **Descriptor에는 만료를 걸지 않는다.** Automatic RID를 쓰는 replacement lifecycle은
새 routing ID로 새 descriptor를 게시하므로 이전 descriptor를 대체하거나 삭제하지 않는다 —
descriptor key에 routing ID가 들어가기 때문이다. 따라서 automatic RID를 쓰는 host가 정상 종료 전에
멈추면 이전 descriptor를 지울 주체가 없다. Owner lease는 갱신이 끊겨 만료되지만 그 descriptor는
Store에 남는다. 이를 대상으로 삼지 않는 규칙은 §4.1이 정한다. Fixed RID의 lifecycle 규칙은
[MeshNode §3.3](../03-spot-actor/03-mesh-node.ko.md#33-fixed-rid)이 정한다. 두 정리 경로는
서로 독립적이며 서로 다른 lifetime으로 동작한다.

**Host 종료가 실행 중 discard 정리를 기다린 뒤 새로 확정된 discard는 local 정리만 하고 정상으로 끝난다.**
종료는 transport를 닫기 전에 그때까지 수락한 discard 정리를 기다린다. 그 뒤 lease 상실이나 §5.1의 규칙 3 같은
판정이 discard를 새로 확정하면, 그 정리는 transport나 completion table이 닫힌 것을 오류로 보고하지 않고
"이미 종료 중"인 terminal로 처리한다. Local object 제거와 registry 정리는 끝까지 수행한다. 종료하는 host의
peer는 그 host의 연결 종료로 결과를 관찰하므로 보낼 것이 남지 않는다. 이 경우를 위한 별도 상태나 순서는 두지 않는다.

Owner lease는 종료 lifecycle이 보유한 동일 token으로 해제한다. 다른 lifecycle의 lease를
다시 읽어 해제하지 않는다. Store 정리의 시간 범위와 `ForceStopped` 반환 경계는
[Host shutdown §14](05-host-relocation-flow.ko.md#14-shutdown과-relocate의-경쟁)를 따른다.

## 12. 구현 및 contract test 검증 요구

공개 표면 — host startup의 결과(성공·startup error·취소), Location Store
SPI(`ReadAsync`·`WriteAsync`·`ScanAsync`)의 결과, Manager의 `Create`·
`GetOrCreate`·`Find`·`Destroy`·`Close` 결과, remote command 20·47·48·49의 응답, 그리고
provider conformance test가 store record golden fixture로 관찰하는 key·value byte — 만으로
다음을 확인한다. 각 항목은 test 하나로 이어진다.

**Generation과 owner lease**

- Object 재생성, owner 변경과 host 재시작을 구분하는 값(`ObjectGeneration`,
  `AuthorityOwnerGeneration`, `OwnerLeaseGeneration`)은 서로 바뀌지 않는다.
- `2^63-1` 다음 세대 발급은 항상 `GenerationExhausted`이며 Store를 변경하지 않는다.
- 모든 Location host가 startup에서 §5의 시간 관계를 검사하며, 위반하면 startup error다.
- Store를 10분 멈춰도 실행 중이던 Actor·Spot은 message와 timer를 계속 처리하고, 돌아온 뒤 같은 incarnation과 같은 token으로
  이어진다. 그동안 상태가 열림이면 새 객체 생성과 위치를 모르는 대상 찾기는 `Unavailable`이고 돌아온 뒤 성공한다. Store에 닿는
  응답이 없는 경우와 연결이 거절되는 경우 모두 같다.
- Store가 멈춘 지 `RouteCacheMaxAge`보다 오래 지나도, 멈추기 전에 위치를 읽은 다른 host의 Actor·Spot으로 보내는 message가 성공한다.
  그동안 Store 읽기는 renew interval마다 한 번을 넘지 않는다.
- Host 하나만 Store에 닿지 못하고 다른 host와 이어져 있으면, 만료 뒤의 Store 시각이 실린 `livenessAck`를 받은 뒤 새 turn을 시작하지
  않고 객체를 폐기한다. 다른 host가 다시 만든 객체와 함께 실행되는 순간이 없다.
- ClientServer Server만 가진 host는 Store가 10분 멈춰도 업무 message를 계속 받는다.
- Host 하나를 Store와 다른 모든 host에게서 떼어 놓으면 owner isolation timeout에 새 작업을 닫고, 상대가 없는 상태가 15초 이어진 뒤
  폐기한다. 다른 host는 마지막 성공 갱신의 요청 시작부터 `owner isolation timeout + margin`이 지나기 전에는 그 객체를 가져가지 못한다.
- 객체를 만들 수 있는 다른 host가 마지막 목록에 없으면 Store에 닿지 못해도 닫거나 폐기하지 않는다. 다른 MeshName에 그런 host가 있으면
  이 예외를 적용하지 않는다. 목록 읽기가 실패해도 앞의 목록을 비우지 않는다.
- Store가 멈춘 뒤 owner isolation timeout이 지나 상대가 모두 끊겼다가 15초 안에 새 소식이 오면 객체를 폐기하지 않고, 그동안 새 작업만
  `ShuttingDown`이다. 새 객체 생성과 위치를 모르는 대상 찾기도 여기에 든다. 15초를 넘기면 폐기한다.
  소식 없이 연결만 돌아온 peer는 상대로 세지 않는다.
- 마지막 성공 갱신의 요청 시작부터 10초에 시작해 응답을 잃은 갱신은 만료를 늦춰 본다. 10초를 넘겨 시작한 갱신은 늦춰 보지 않는다.
- Process를 8초 넘게 멈췄다 깨우면 갱신 timer가 새 turn보다 먼저 돌든 나중에 돌든, 규칙 4의 확인이 끝날 때까지 새 turn을 시작하지 않는다.
  확인은 갱신의 결과가 나오고 적은 상대마다 새 ID의 ACK가 오거나 연결이 끊긴 때에 끝나고, 늦어도 처음 닫은 뒤 15초에 끝난다. 멈추기 전에 보낸
  probe의 늦은 ACK는 세지 않는다. 확인이 끝나면 규칙 1~4와 게시 상태를 다시 판정한다.
- 그 확인 중에 직전 갱신 시도의 시작부터 8초가 넘도록 다음 시도를 시작하지 못했으면 다시 멈춘 것이다. 처음 닫은 뒤 15초 안에 깨어나면 앞의 갱신 결과와 앞 ID의 ACK는 세지
  않고 다시 시작한 갱신과 새 ID로 확인하며, 15초는 새로 재지 않는다. 15초 뒤에 깨어나면 앞의 확인으로 열지 않고, 그때 새로 닫아 처음부터 확인하며
  15초도 새로 잰다. 직전 시도의
  시작부터 8초를 넘기지 않았으면 확인을 다시 시작하지 않는다.
- 규칙 2로 폐기한 뒤 같은 token의 갱신이 성공하면 폐기한 객체는 실행되지 않고, 새 claim 없이 새로 만든 객체가 실행된다.
- 다른 Store ID의 소식은 확인한 Store 시각에 반영하지 않고, 그 peer를 상대로 세지 않는다. 늦게 온 소식, 중복된 소식, 끊긴 연결에서 온
  소식은 확인한 Store 시각을 낮추지 않고, 지금 값보다 크면 높인다.
- 같은 token의 갱신이 성공하면 객체 authority를 하나씩 읽지 않고 이어 간다. 닫은 까닭이 모두 없어지면 보류한 작업을 한 번 실행한다.
- Queue가 받아 둔 request의 deadline이 닫히기 전에 지났거나 잠시 닫힌 동안 지나면, 다시 열려도 그 handler는 한 번도 실행되지 않고 잡았던 permit이
  반환된다. Caller는 gate가 열리기 전에 자기 deadline으로 끝난다. 같은 Spot이나 Actor에서 deadline이 남은 request, one-way send와 timer tick은
  각각 queue에 들어간 순서대로 한 번씩 실행된다. 같은 host가 보낸 request와 다른 host가 보낸 Spot·Actor request가 같다.
- 다른 host가 기본 request timeout보다 긴 timeout으로 보낸 request는, 기본 timeout이 지난 뒤 다시 열려도 자기 deadline이 남았으면 한 번 실행된다.
  Deadline 값이 없거나 받은 때 이미 지난 request도 다시 열린 뒤 한 번 실행된다.
- 다시 열린 뒤 앞선 handler가 끝나기를 기다리다 deadline이 지난 request는 기존 순서에서 한 번 실행된다.
- 멈췄다 깨어난 host에 상대 하나가 연결을 유지하고, 확인하는 동안 규칙 4의 기준으로 다시 멈추지 않았고, 다른 닫은 까닭이 없으면, 보류한 작업은 다음 두 때 가운데 먼저 온 때에 한 번 실행되고
  그 전에는 실행 횟수가 0이다: 갱신이 끝나고 새 ID의 ACK도 받은 때, 처음 닫은 뒤 15초가 지난 때. ACK가 갱신보다 먼저 와도 15초가
  되기 전에는 갱신이 끝날 때까지 실행하지 않는다.
- Lease의 `ExpiresAt`을 읽은 위치 entry는, `RouteCacheMaxAge`가 지나고 재조회가 통신 실패여도 그 route로 보낸다. 같은 Store ID의 소식으로
  `ExpiresAt`에 닿은 Store 시각을 확인하면 entry를 제거하고 그 route로 보내지 않는다. 그 소식이 이미 끊긴 연결에서 왔어도 같다.
- Store가 멈춘 동안에도 ready인 ClientServer·RouteMesh target은 select-one의 후보로 남는다.
- 실행권이 열려 있는 동안, 멈추기 전에 owner 값을 검증한 peer가 보낸 request와 one-way는 Store가 멈춘 지 `PollingInterval`보다 오래 지나도 각각
  한 번 실행된다. 자동으로 연결한 peer와 수동으로 연결한 peer가 같고, 그 전에 message를 한 번도 보내지 않은 peer도 같다. Message 때문에 늘어난
  Store 읽기는 0건이고, 응답하지 않는 읽기를 기다리지 않는다.
- Message가 없는 동안 peer가 같은 token을 갱신하고, 받는 host가 `PollingInterval`의 확인으로 새 `ExpiresAt`을 기억한 다음, 확인한 Store 시각이
  옛 `ExpiresAt`과 새 `ExpiresAt` 사이로 나아간 뒤 Store가 멈춘다. 그 peer의 request는 실행된다.
- 다른 Store ID의 소식으로는 기억한 owner 값을 버리지 않는다. 같은 Store ID의 소식이나 직접 받은 응답이 기억한 `ExpiresAt`에 닿으면 그 값을 쓰지
  않는다. 그 뒤의 request는 다시 검증해 성공하면 수락하고, 실패하면 `Unavailable`로 끝낸다.
- Peer가 request와 one-way를 보낸 뒤 정상 종료해 owner lease를 반납했고, 받는 host가 그 message를 처리하기 전에 lease의 `Missing`을 읽는다. 두
  message는 각각 한 번 실행된다. 연결이 이미 끊긴 뒤에 처리해도 같다. 그 peer는 `Missing`을 읽은 뒤의 새 대상 선택에서 제외된다. 자동으로
  연결한 peer와 수동으로 연결한 peer가 같다.
- 위와 같은 순서에서 message를 처리하기 전에 확인한 Store 시각이 기억한 `ExpiresAt`에 닿거나, 다른 token을 읽거나, Store가 바뀐 것을 알면 그
  값을 쓰지 않는다. 같은 RID의 새 route가 admission을 마친 뒤에는 이전 generation의 값을 쓰지 않는다. 값을 버린 뒤 늦게 도착한 `Missing` 응답은
  그 값을 되살리지 않는다.
- 검증한 값이 없는 peer의 request는 Store를 읽지 못하면 `Unavailable`이다. 같은 peer의 동시 request는 읽기 하나를 함께 기다리고, 그동안 다른
  peer의 request는 처리된다.
- 새 token의 descriptor를 본 뒤 그 lease 읽기가 늦어지면, 그동안 이전 값으로 bind를 수락하거나 새 control을 제출하지 않는다. RID가 같고 lifecycle이
  다른 peer에게도 이전 값을 쓰지 않는다. 검증하면 새 값으로 받는다.
- 자기 node가 보낸 request와 bind는 owner 값을 얻으려고 Store를 읽지 않는다.
- Lease가 만료된 host는 이전 객체를 다시 열지 않는다. 같은 `OwnerId`로 새 claim을 하고 새 `LeaseGeneration`의 descriptor를 다시
  게시하며, 그 게시가 Store에 반영되기 전에는 새 Actor·Spot 생성과 message 수용이 거절된다.
- 예기치 않게 Store가 비워지면, 살아 있던 host는 새 host보다 먼저 닿든 나중에 닿든 모든 객체를 폐기하고 새 `OwnerId`로 참여한다. 비워진
  Store에 옛 `OwnerId`의 record를 쓰지 않는다. 옛 lease를 조건으로 가진 늦은 쓰기는 거절된다. Store 후퇴를 감지한 host도 새 `OwnerId`로
  참여한다.
- TTL이 60초인 host가 가진 깨진 authority를 TTL이 30초인 host가 격리해 지울 때, 확인을 남기지 않은 lease의 `ExpiresAt`에서 해제 대기가
  지나기 전에는 지우지 않는다.
- 재claim 시점에 실행 중이던 callback이 끝난 뒤 옛 token으로 제출한 Store 변경은 거절되고, 재claim은 그
  callback의 종료를 기다리지 않고 진행한다.
- 폐기한 객체는 §5.1의 정리로 authority·수용 공간·membership row가 없어지고 새 incarnation을 만들 수 있다. 유효한 token을 가리키면
  `Delete`, 무효가 된 자기 옛 token을 가리키면 대기 없이 해제한다. 정리 응답이 불확정이면 §10으로 재확인한다. 각 batch에 §6.1의 필수
  condition과 index 변경이 포함되며, condition이 달라진 batch는 변경 없이 `Conflict`다.
- Factory나 생성 callback이 실행되는 도중에 host가 폐기를 기록하면, 그 callback이 정상으로 끝나도 `Ready`가 기록되지 않고 기다리던
  message의 handler 실행 횟수는 0이다. 생성 요청과 합류한 request는 만들 다른 후보가 없으면 `Unavailable`로 한 번 끝난다. 새 lease를 얻은 뒤 같은 ID를 다시 만들면
  새 incarnation이 생기고, 늦게 끝난 옛 callback은 그것을 바꾸지 않는다.
- User Spot을 폐기하면 local member를 모두 정리한 뒤 Spot을 정리한다. Local member 수가 2,048을 넘어도 끝난다. 다른 host의 member row가
  남아 있는 동안 Spot authority를 바꾸지 않고 기다리며, 그 member가 leave하면 다음 renew interval에 끝난다. 다른 host의 Actor와 그 row는
  지우지 않는다.
- Relocation 진행 중인 local member가 있는 Spot이 폐기되면 그 member는 §9·§10으로 결과가 정해질 때까지 정리하지 않는다. Target commit이
  확인되면 정리를 끝내고, source `Preserve`가 이기면 폐기하고 정리한다.
- 폐기 전에 수락한 incoming Join의 target CAS가 폐기 뒤 commit되면 그 Actor를 local member로 정리한 뒤에만 Spot을 정리한다. Cutover
  전에 source process가 끝나 cutover가 오지 않는 attempt는 폐기 기록으로 staging이 끝난다. 폐기 뒤 도착한 옛 cutover는 row를 만들지
  않는다. 같은 node의 Join이 적용됐지만 응답을 잃었으면 §10의 재확인으로 commit을 확인한 뒤 정리한다.
- 같은 token으로 정상 종료하면 §11이 폐기 record를 회수하고, 새 token claim 뒤 종료하면 옛 token record는 남는다.
- 다른 host의 객체를 해제할 때는 그 owner token의 무효를 처음 관찰한 뒤 자기 local monotonic과 Store 시각이 **모두** 해제 대기만큼
  지나야 한다. 무효를 관찰한 직후 Store를 멈췄다 다시 켜면 멈춘 시간을 대기로 세지 않는다. Lease `Missing`·다른 token·만료 record를 같은
  무효로 취급한다. Authority 자체가 `Missing`인 최초 생성과 target lifecycle이 끝난 reservation 해제에는 이 대기를 적용하지 않는다.
  재시작한 해제자는 관찰과 대기를 다시 시작하고, 반복 생성 호출은 같은 token의 최초 관찰을 유지한다.
- Owner isolation timeout을 지정하지 않으면 `owner lease TTL + 30초`다. 지정한 값이 §5의 식을 어기면 startup error다.
- 정상 record의 과거 generation과 병렬 발급 응답 역전은 후퇴가 아니다. 이전 counter 현재값
  관측 뒤에 수행한 더 작은 현재값 관측만 후퇴로 판정한다.
- Session owner 자신의 lease가 바뀌면 binding identity·sequence를 유지한 채 Session fence만 갱신하고 relay·seal·replacement·close를
  허용한다. 바로 이전 generation을 실은 command 42·51·54·57은 Session binding §5의 같은 binding 조건에서 Store read 없이 수락하고 사본을
  갱신한다. 다른 lifecycle·binding·그 밖의 generation은 거부한다. Command 42의 Actor owner 값은 Session binding §8.3을, command 51의
  source fence는 같은 문서 §6의 기존 판정을 따른다.
- 최초 owner lease claim이 renew timeout까지 lease를 확인하지 못하면 startup은 성공하고 host는
  잠시 닫힘 상태로 남는다.
- Lease 없이 startup을 마친 host는 renew interval마다 claim하며, 확보한 뒤에야 descriptor를
  게시한다.
- Lease를 확보한 뒤 descriptor 게시 결과를 확인하지 못한 host는 startup에 성공하고 `Preparing`으로
  남으며 renew interval마다 게시를 다시 시도한다. 다른 owner의 점유로 인한 확정 거절은 startup error다.
- Claim 오류 분류와 Fixed RID 재claim 보류는 §5와
  [MeshNode §3.3](../03-spot-actor/03-mesh-node.ko.md#33-fixed-rid)을 따른다.
- Startup을 cancellation하면 결과는 취소이며, 이미 commit된 claim은 해제되고 heartbeat가
  시작되지 않는다.
- 취소 뒤 startup의 renew timeout보다 늦게 commit된 claim도 Stop deadline 안이면 읽어서 해제한다.
  Stop deadline이 지나면 Store 호출 없이 TTL에 맡기고 진단 레코드 한 건을 남긴다.

**Descriptor와 위치 조회**

- Descriptor 개수나 크기 제한을 넘으면 일부만 게시하지 않고 startup을 실패시킨다.
- 없는 record를 읽으면 generation을 만들지 않고 `Missing`을 반환하며, 위치 record는 자동
  만료하지 않는다.
- 전역 ID로 조회한 위치는 MeshName과 독립적으로 같은 결과를 반환한다.
- 목록 읽기의 다음 페이지 값은 최대 4,096 bytes이고, 한 페이지는 최대 1,000개·4 MiB이며
  모든 페이지가 같은 시점의 목록이다.
- Polling 주기를 길게 설정한 host에서도 runtime descriptor 변경이 그 주기 전에 새 Revision
  으로 Store에서 관찰되며, 변경이 없으면 같은 대기가 관찰에 실패한다.

**생성**

- 동시에 같은 ID를 요청해도 `Creating`이 하나만 생기고 하나의 target만 factory를 실행한다.
- Instance Spot의 최초 message handler가 도는 도중에 process를 강제로 끝내고 다시 시작하면, lease 만료와 해제 대기 뒤에
  같은 ID의 다음 Instance intent message가 새 `ObjectGeneration`으로 성공한다. 끊긴 최초 message는 다시 실행되지 않는다.
  같은 process가 owner lease를 잃었다가 새 lease를
  얻은 경우에도 옛 authority를 이어 쓰지 않고 같은 결과가 된다. Owner lease가 유효한
  동안에는 해제되지 않는다.
- 옛 실행의 최초 handler가 아직 도는 동안 lease가 무효가 되고 해제 대기가 지나 같은 ID의 새 incarnation이 만들어진
  뒤에 옛 handler가 끝나면, 옛 실행이 Location Store에 보내는 쓰기는 거절되고 새 incarnation의 authority는 그대로 남는다.
- [§6.1](#61-read와-cas)의 owner가 끝난 record 해제는 provider와 in-memory repository, 네 구현에 같은 입력을
  적용한다. 해제되는 입력(Actor, member가 없거나 owner가 끝난 member만 남은 User Spot, steady `Ready` Instance Spot의 새 Instance
  intent)은 relocation 정책마다(`PerActor` User Spot 포함) 새 `ObjectGeneration`, 이전 allocation의 공간 반환과 factory 실행 한 번을 확인한다. 해제 조건을
  하나씩 어긴 입력(유효한 lease, owner lease가 유효하거나 이동 중인 member가 남은 User Spot, provider 한 batch 상한을 넘는 member, User Spot의 `Closing`, owner lease가 유효한 Actor `Closing`, aggregate·relocation 진행, 일반 message·`Find`)은 authority·membership·수용 공간과
  factory 실행 수가 바뀌지 않음을 확인한다. 요청 node에 type이 등록되지 않은 분리 배치에서도 해제되는 입력을 넣는다. 해제 뒤 배치할
  target이 없는 입력은 record가 `Missing`이 되고 공간을 반환하며 factory를 실행하지 않음을 확인한다. Owner가 끝난 member가 남은 User Spot의 해제는 그 member
  Actor authority와 수용 공간도 같은 batch에서 해제되고, 이후 같은 ActorId 생성이 새 incarnation으로 시작함을 확인한다.
- 첫 page 뒤에 member가 있는 scan, snapshot 만료, Store failure를 빈 membership으로 처리하지 않는다. Old
  Spot의 lease 무효화와 늦은 Join commit을 경합시키고, 두 재생성 요청을 경합시켜 old version으로 새
  authority를 지우거나 수용 공간을 두 번 반환하지 않음을 확인한다.
- 생성이 끝나면 `Ready`, 수용 공간과 최종 결과를 한 번에 기록하거나, record 삭제와 공간
  반환과 실패 결과를 한 번에 기록한다.
- 같은 요청은 최초 deadline에서 5분 동안 저장한 최종 결과를 다시 읽을 수 있다.
- Actor와 User Spot에서 승인과 거절의 application reply를 encode하지 못하거나 그 reply 때문에 최종 결과가
  1,048,576 bytes를 넘으면 `Failed`가 한 번 기록되고 호출은 `InternalFailure`로 끝난다. Object와 pending
  공간이 남지 않고, 같은 ID의 다음 `GetOrCreate`가 새로 만든다.
- 한 언어의 source가 보낸 command 47·49로 다른 언어의 target이 예약하고 끝내며, 그 사이 Store에는 authority record와
  최종 결과 record 외의 생성 record가 생기지 않는다.
- 여러 source가 한 target에 동시에 만들 때 그 target의 수용 공간을 확보하는 batch는 모두 그 target이 제출한다.
- 첫 후보에 자리가 없으면 source가 다음 후보에서 만들고, 첫 후보에는 예약과 pending 공간이 남지 않는다.
- 다른 요청의 authority record 때문에 `Reserve`가 실패하면 후보를 제외하지 않고 다시 읽는다. 읽은 record가 같은
  type의 `Ready`이면 `Create`는 `AlreadyExists`, `GetOrCreate`는 `Existing`으로 끝나고, `Creating`이면 §7의 표를 따른다.
- Actor와 User Spot에서 deadline 전에 연결이 끊겨 command 20만 잃으면 source는 저장된 `Created`와 `Rejected`를 받고,
  요청을 다시 보내지 않는다.
- Command 20을 잃고 Store가 답하지 않으면, renew timeout이 먼저 끝날 때는 원래의 실패로, 호출의 deadline이 먼저 될 때는 그
  시점에 `DeadlineExceeded`로 끝난다. 읽은 최종 결과 record를 decode할 수 없으면 `DataLost`로 끝난다.
- Command 20을 잃은 뒤 application이 읽기 전에 취소하면 Store를 읽지 않는다. 읽는 중에 취소하면 바로 취소로 끝나고 늦게 온
  답은 결과를 바꾸지 않는다.
- 거절된 operation의 요청이 deadline 안에 다시 도착하고 그 `Reserve`의 응답까지 잃어도, target은 다시 제출하지 않고
  저장된 `Rejected`로 답한다.
- User Spot 생성이 거절되면 처음 받은 답, 다시 도착한 요청의 답과 source가 저장된 결과를 읽어 만든 답의 `SpotRef`와
  reply가 모두 같다.
- 최종 결과를 기록하는 요청의 응답을 잃고 확인하기 전에 target의 owner lease가 끝나면, target은 답을 보내지 않고 source는
  다른 target에 요청을 보내지 않는다.
- 같은 상황에서 owner lease는 유효하고 target lifecycle만 끝나도 결과가 같다.
- Callback이 끝난 뒤 같은 target의 다른 생성이 수용 공간 record를 먼저 바꿔 결과를 기록하는 batch가 `Conflict`가 돼도,
  callback은 한 번만 실행되고 그 결과가 기록되며 `Creating`과 pending 공간이 남지 않는다.
- 최종 결과가 저장된 operation의 요청이 deadline 안에 다른 target에 도착하면 factory를 실행하지 않고 그 결과로 답한다. 만든
  object를 지운 뒤에도 같다.
- Command 47·49는 source와 target 실행 세대와 `OperationId`를, command 48은 여기에 `StoreVersion`과 object
  generation을 더해 확인하고, command 20 결과는 한 번만 반환된다.
- `Creating` record와 공간 확보·사용·반환은 각각 하나의 Store 요청으로 처리되며, 같은 공간
  정보를 Framework 내부 bytes에 중복 저장하지 않는다.
- 수용 공간이 찼거나 수락을 닫은 host가 Instance Spot의 최초 request를 받으면, 다른 후보가 그 request를 한 번 실행하고
  호출은 성공한다. 받을 후보가 하나도 없으면 `Unavailable`로 끝난다. 거절한 target의 `Reserve`가 늦게 반영돼도 그 target에서는
  실행되지 않고 예약이 지워진다.
- Target이 같은 authority를 두고 계속 `spotMoving`으로 답하면 source는 쉬지 않고 다시 보내지 않으며, deadline에 기존 timeout
  결과로 끝난다.
- Instance Spot의 최초 request, activation에 합류한 request와 이미 `Ready`인 Spot의 request에서 factory, 초기화나 handler가
  Framework exception을 던지면 호출은 그 종류와 메시지로 끝난다. 종류가 `Unavailable`이거나 원인이 `spotMoving`이어도 어느
  host에서도 그 request를 다시 실행하지 않는다.
- 최초 request의 답을 받기 전에 연결이 끊기면 다시 보내지 않고 기존 완료 계약으로 끝낸다.
- Instance Spot 최초 생성에서 source는 owner를 미리 만들지 않고, 하나의 target만 factory를
  실행한다. 최초 message는 저장소에 쓰이지 않고 새 Spot에서 가장 먼저 실행된다(§7.1).
- 최초 request가 취소되거나 deadline이 지난 뒤에 도착한 message도 `Ready` 전에는 실행되지 않는다(§7.1).
- Activation 중에 같은 source의 같은 operation이 다시 도착하면 handler는 한 번만 실행된다(§7.1).
- `Reserve`가 반영되고 응답만 잃으면 같은 target이 그 예약을 이어 가고 factory를 한 번만 실행한다(§7.1). Actor와 User
  Spot도 같다.
- `Reserve`가 그 operation의 deadline과 그 뒤 한 번의 `Missing` 조회보다 늦게 반영돼도, owner lease와 lifecycle이 유효하면 target이 다음 owner lease 갱신 때 그 예약과 pending 공간을 지우고 같은 ID의 다음 생성이 성공한다(§7.1). Actor와 User Spot도 같다.
- Activation recovery 구간이 비어 있지 않은 authority record와, `pendingCreation`에 `reservationId` 외의 field가 있는
  record는 `DataLost`로 끝난다(§3.4).
- Instance Spot factory와 `RecreateOnRelocation`·`PreserveStateWith` factory를 등록한 host가 Location Store만으로
  시작하고, Actor·User Spot·Instance Spot을 다른 node로 옮긴다(§2).

**Relocation 공간과 단계**

- Source descriptor가 없거나 그 owner lease가 만료돼도 Location Store의 정확한 owner와 사용
  중인 공간으로 복구할 수 있다. Owner lease가 만료된 target은 Store를 변경하지 않고 거부한다.
- User Spot 전체 이동에서 owner를 바꿀 때는 새 owner가 사용할 공간만 확보하고, 완료 정보를
  지울 때는 owner, generation, membership과 공간을 유지한다. 잘못된 조합은 Store를 변경하지
  않는다.
- 삭제는 현재 owner lease와 사용 중인 공간을 확인하고 위치 record 삭제와 공간 감소를 함께
  처리한다.
- §8.2의 owner 규칙과 target 시도 번호를 지킨다 — 이전 target 시도는 owner를 바꾸거나 새
  message를 받을 수 없다.
- Target이 현재 target attempt의 temporary queue를 등록한 뒤에도 source message를 계속
  받는다. Temporary queue의 폐기는 relay-ready accepted 전 취소에서는 §9.4, 검증된 cutover 전
  staging 종료에서는 [공통 relocation §4.4](04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover),
  검증 뒤 CAS settlement에서는 §10을 따른다. Source 원본의 보관·해제·재개는 공통 relocation
  §4.4를 따른다.
- Entry Spot member Actor와 User Spot 전체 이동은 각각 필요한 owner와 membership을 한 번에
  바꾼다.
- Commit된 `SpotWide` User Spot 이동에서 participant의 marker 제거와 `aggregate.relocation` 제거가 각각 Store 오류나 반복된 조건 불일치로
  실패해도, Store가 돌아온 뒤 target이 둘을 모두 지우고 그 participant의 다음 이동, `Join`, `Leave`와 `Destroy`가 성공한다.
  Owner가 바뀌지 않은 participant와 commit 뒤 `payload`가 바뀐 participant에서도 같고, 바뀐 `payload`는 남는다. 정리하는 동안 시작한
  Join은 정리가 끝나면 이어진다. 첫 시도가 실패하거나 Store가 답하지 않아도 첫 시도를 기다리는 것은 renew timeout
  안에 끝나고 dispatch가 열린다. Deferred Join이면 Join completion callback이 끝난 뒤에 열린다. 첫 시도가 성공하면 첫 handler가 부른
  User Spot `Close`가 이 이동의 marker 때문에 실패하지 않는다. Owner lease 갱신은 멈추지 않는다. 다른 owner나 다른 이동의 것으로 바뀐 record는 바꾸지
  않는다. 정리가 남은 record가 없으면 이 정리를 위한 Store 요청도 없다. 정리가 남은 채 owner lease가 끝나거나 host가
  `Draining`에 들어가면 기다리던 Join은 deadline까지 남지 않고 `Unavailable` 또는 `ShuttingDown`으로 끝난다(§8.3).

**위치 cache와 완료 결과**

- `Missing`, `Creating`과 Store 오류는 위치 cache에 남지 않는다. Store에 닿는 동안에는
  `RouteCacheMaxAge`가 지난 entry를 다시 읽지 않고 쓰지 않으며, 확인한 Store 시각이 그 owner lease의 `ExpiresAt`에 닿은
  entry는 어느 때든 쓰지 않는다. 이전 owner를 통한 전달은 최대 8번이며 보관량에는 상한이 없다
  (§7.3).
- 이동이 commit된 뒤 이전 owner node의 application이 옮긴 Actor와 Spot에 이전 위치로 처음 보내는 send와 request가, 같은
  `ObjectGeneration`의 유효한 Message Follow route가 있으면 새 owner에서 한 번씩 실행된다. 발신 단계에서 새 owner를 읽은
  경우에도 새 owner에서 실행된다. Route가 없거나 만료됐으면 `Unavailable`, generation이 다르면 `InvalidOperation`이다(§7.3).
- 완료 결과 row는 target commit batch에서 수락 request마다 하나씩 생기고, 결과 CAS는 request마다 한 번만 성공하며,
  전달 확인은 원 requester 응답 또는 source lease 종료로만 바뀐다. 다른 terminal 상태로의 두 번째 전이와 writer lease가
  끝난 CAS는 거절된다(§9.3).
- 1 MiB를 넘는 reply는 `InternalFailure` 실패 reply로 저장되고, accepted row가 batch 상한을 넘는 relocation은 target commit 전에 abort된다. Dispatch가 열리면 `pending` row가 남아 있어도 `Completed`가 기록되고 다음 `Relocate`가 막히지 않는다(§9.3).
- 직접 전송한 handoff payload의 checksum 불일치는 복원 전 명시적 실패로 관찰되며
  부분 조립 payload로 복원되지 않는다. 이미 변경한 owner는 source로 되돌아가지 않는다.
- Relay-ready reply가 accepted 상태가 되기 전 명시적 취소에서는 Location Store가 바뀌지
  않고 target temporary queue만 폐기된다. Bound Session이 있으면 command 44 abort가
  one-way로 전송된 뒤 source queue가 다시 열리며 적용 reply는 기다리지 않는다. 그 뒤에도 cutover submit 결과만으로 source queue를 열지 않는다. §10의 source `Preserve` 성공은 다시 연다.

**Store 장애와 상호 운용**

- Store 장애 유예 시간에는 새 discovery connection만 막히고 owner deadline은 연장되지
  않는다. Relocation CAS 재제출의 종료와 staging terminal은 §10을 따른다. Target commit 확인 전에는 Session update를 보내지 않는다.
- Owner lease exact read가 `Missing`을 돌려주거나, owner ID·lease generation이 descriptor와
  다르거나, 같은 read의 `StoreNow` 기준으로 owner lease가 만료된 descriptor는 automatic discovery, 새
  object 배치, Instance Spot cold activation, relocation의 최초 target 선택, select-one
  target 선택과 수동 object peer 결합에서 후보로 사용되지 않는다.
- Owner lease exact read가 만료 시각 없는 `Found`를 돌려주면 application 호출이 기다리는
  대상 선택은 `InternalFailure`로 끝나고, background discovery reconciliation과 수동 object peer 결합은 그 snapshot의
  connection intent 변경을 하나도 적용하지 않는다.
- MeshNode descriptor, owner lease, ClientServer server descriptor, fanout publisher
  descriptor와 authority record는 언어별 구현이 같은 key와 같은 canonical JSON value를 만든다. Authority의
  `objectGeneration`은 그 ID의 counter에서 발급된 값으로 관찰된다.
- 각 언어는 store record golden fixture가 정하는 key 파생 벡터와 value byte 벡터를 그대로
  소비하는 conformance test로 검증하며, 인식하지 못하는 `recordVersion`은 명시적으로
  실패한다.

Permit, queue, timer, Session handoff와 host 최종 결과 검증은
[05 「17. 구현 및 contract test 검증 요구」](05-host-relocation-flow.ko.md)가 정의한다.

---

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Location Store](02-location-store.ko.md)
