---
title: "Location Store provider SPI"
---

# Location Store provider SPI

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 01. Location runtime](01-location-runtime.ko.md) · [다음: 04. Relocation 흐름](04-relocation-flow.ko.md)

> Provider가 지켜야 하는 공개 SPI(조건부 commit, 페이지 제한 snapshot)와, Framework가 이 SPI로 발급하는
> generation counter의 key와 값을 정의한다.

## 1. 범위와 독자

Message를 받는 논리 대상인 [Spot](../00-foundation/02-glossary.ko.md#spot)과 Actor의
현재 owner와 상태를 여러 node가 함께 확인할 수 있도록 보관하는 저장소가
[Location Store](../00-foundation/02-glossary.ko.md#location-store)다. 이 문서는 그
provider를 구현하는 개발자가 지켜야 하는 계약을 정의한다.
Provider는 Framework가 만든 opaque key와 bytes를 저장한다. 여러 key의 조건 검사와 변경은
하나의 commit으로 적용한다. 복구용 snapshot은 page 크기를 제한해 제공한다.

Provider가 Actor·Spot authority, owner lease, placement reservation, aggregate commit과
relocation phase의 의미를 알아야 하는 것은 아니다. Framework가 이 SPI를 사용해 해당 상태를
구성하는 방법과 Store 등록 조건은 [Location runtime](01-location-runtime.ko.md)이 소유한다.
이 문서는 그 동작을 반복하지 않는다.

**운영 요구: Location Store는 되돌아가지 않아야 한다.** 장애 전환과 Store 노드 교체 뒤에도 성공한 변경과 generation counter의 연속성을 보장한다.
설정 이름만으로 이 보장을 충족한다고 간주하지 않는다. 운영자는 복구·승격 뒤 성공한 쓰기를
잃지 않고 이전 primary의 쓰기가 차단되는 구성을 사용해야 한다. 마지막 성공 변경 이후의 쓰기를
담지 않은 백업으로 같은 namespace를 복원하는 것도 후퇴다. 비동기 복제와 자동 승격을 함께 쓰는
저장소는 이 요구를 만족하지 않는다. 여러 process가 함께 쓰는 공식 provider는 합의(Raft)로 복제하는
[07. Location Store (etcd)](07-location-store-etcd.ko.md)다. 한 process에서만 쓰는 공식 provider는
[메모리 provider](#71-공식-메모리-provider)이며, 저장한 내용이 process와 함께 사라지므로 이전 상태로 되돌아가지 않는다. 후퇴를 감지하면 Framework는
local 객체를 모두 정리하고 빈 상태로 재참여한다([Location runtime §5.1](01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)).
Node는 같은 발급 counter 자체의 현재값을 관측하고, 그 이전 관측 뒤에 수행했음이 확인되는
현재값 관측이 더 작을 때만 후퇴로 판정한다. 기존 object record의 과거 generation read나
병렬 발급 요청의 응답 순서 역전은 이 비교에 포함하지 않는다. 이 비교는 일부 후퇴만 감지하며, 관측 최대값보다
작아지지 않은 후퇴나 아직 관측하지 않은 counter의 후퇴는 감지하지 못한다. 후퇴 뒤 빈 상태로
재참여하기 전에 Store 연속성이 복구됐는지 확인하는 책임은 운영자에게 있다.
정상 TTL 만료로 인한 lease `Missing`은 그 자체로 후퇴 증거가 아니다. Opaque `StoreVersion`을
수치 비교하거나, 후퇴를 관측하지 못했다는 사실을 연속성 증명으로 사용하지 않는다.

**시계 운영 한계.** Store 시각은 lease 만료 판정과 해제 대기에 사용한다. Store 시계는
앞으로 전진하는 양(장애 전환·승격 시의 튐 포함)과 각 node local monotonic의 진행 차이를
합한 오차가 fencing margin(기본값 예시 5초) 안에 있어야 한다. Store가 요청을 처리하지 못하는 동안에는 Store 시각이 멈추는 것이 좋다.
그동안에도 진행하는 Store는 owner lease TTL보다 오래 멈췄다 돌아올 때 실행 중이던 객체를 모두 잃게 한다.
Host가 suspend됐다 깨어나거나 callback 도중 오래 멈췄다 재개하면, Framework는 새 turn을 닫고 확인하지만
([Location runtime §5.1](01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)) 이미 시작한 callback은 막지 못한다.
Store 밖 부작용의 배타성이 필요하면 application 자원에도 fencing이 필요하다.

Application은 이 SPI의 operation을 직접 호출하지 않는다. Provider package만 SPI를 구현하며
Framework가 등록된 instance를 사용한다.

**§2~§6은 Location Store를 구현하는 모든 provider가 지켜야 하는 SPI 계약이고, §8은 Framework가 이 SPI로 쓰는
counter의 계약이다.** 코드가 이와 다르면 코드를 고친다. 서로 다른 언어의 provider가 같은 저장소를 함께 쓰기 위한
저장 형식은 그 provider의 문서가 소유한다. 공식 etcd provider의 저장 형식은
[07. Location Store (etcd)](07-location-store-etcd.ko.md)에 있다.

## 2. 공개 SPI의 책임

Location Store SPI는 다음 세 operation군만 제공한다.

| Operation군 | Provider가 보장하는 결과 |
|---|---|
| Exact read | 하나의 opaque key에 대해 현재 bytes, provider version, optional expiry와 `StoreNow`를 같은 관측으로 반환한다. |
| Conditional atomic batch | 모든 condition이 참일 때만 모든 mutation을 하나의 commit으로 적용한다. |
| Snapshot scan | 첫 page에서 고정한 [snapshot](../00-foundation/02-glossary.ko.md#snapshot)을 정해진 page 크기와 opaque cursor로 이어 읽는다. |

SPI type과 interface가 따르는 provider abstraction package 경계는
[Location runtime §2.1](01-location-runtime.ko.md#21-provider-package-원칙)이
정의한다. 공개 SPI에는 descriptor, authority, reservation, capacity, aggregate, lease와
change-stamp별 public method나 DTO를 추가하지 않는다. 저장소의 명령, key layout과
private record encoding도 공개 SPI에 노출하지 않는다.

다음 .NET 발췌는 공통 SPI의 최소 모양을 보여준다. 정식 선언은
[.NET 언어별 interface](../languages/dotnet/interfaces/08-authority-relocation.ko.md)에 있다.

```csharp
public interface IZLinkLocationStore
{
    ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default);

    ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default);

    ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default);
}
```

다른 언어의 정식 모양은
[Java](../languages/java/interfaces/location-maintenance.ko.md),
[Kotlin](../languages/kotlin/interfaces/location-maintenance.ko.md),
[Node.js](../languages/node/interfaces/08-location-maintenance.ko.md)와
[C++](../languages/cpp/interfaces/07-location-store.ko.md) 언어별 interface를 따른다. 등록
예제는 [Location runtime §2](01-location-runtime.ko.md#2-역할과-책임--provider-vs-framework)에만
둔다.

## 3. Key, value, version과 clock

| 항목 | 계약 |
|---|---|
| Key | Framework가 발급하는 opaque UTF-8 `1..1024` bytes다. 대소문자를 구분해 그대로 비교하며 normalization과 case folding을 적용하지 않는다. |
| Value | 최대 1 MiB인 bytes다. Commit 뒤에는 해당 version이 교체되거나 삭제될 때까지 변경되지 않는다. Expiry가 없으면 explicit delete까지 유지한다. |
| Version | Provider가 발급하는 opaque UTF-8 `1..4096` bytes다. Framework는 값의 크기나 내부 구성을 해석하지 않는다. 같은 key에 한 번 발급한 값은 그 key를 지웠다 다시 만들어도 다시 발급하지 않는다. 해제와 정리가 이 값만 믿고 record를 지우기 때문이다. Store를 비우거나 다시 만들 때도 이전에 발급한 값이 다시 나오지 않게 구성한다. 공식 provider의 방법은 [etcd §2](07-location-store-etcd.ko.md)와 [§7.1](#71-공식-메모리-provider)이 정한다. |
| `StoreNow` | Read, commit과 scan page가 기준으로 삼는 provider wall clock이다. TTL과 expiry correctness는 이 시각만 사용한다. |
| Retention | Provider는 retention을 밀리초 단위로 적용하며, 밀리초 미만의 나머지가 있으면 올림한다. 반환하는 expiry는 저장된 값에 적용된 retention을 기준으로 계산한 만료 시각이다. |

Exact read는 `Missing(StoreNow)` 또는 `Found(bytes, version, optional expiry, StoreNow)`를
반환한다. 만료된 value는 `Missing`으로 반환한다. Provider는 consumer가 read result를 사용하는
동안 bytes를 변경하거나 다른 result buffer에 재사용하지 않는다.

Framework domain generation은 provider version과 다르다. Provider는 domain counter를
해석하거나 별도 generation API를 제공하지 않는다.

## 4. Conditional atomic batch

Write request는 condition 집합과 mutation 집합으로 구성한다.

- `Missing(key)`는 key가 없거나 만료된 경우에만 참이다.
- `Version(key, expected)`는 key가 있고 만료되지 않았으며 current version이 `expected`와 같은
  경우에만 참이다.
- `Value(key, expected)`는 key가 있고 만료되지 않았으며 current bytes가 `expected`와 byte 단위로
  같은 경우에만 참이다.
- `Put(key, bytes, optional retention)`은 새 opaque version을 발급한다.
- `Delete(key)`는 key를 제거한다.

**Provider는 모든 condition을 먼저 검사한다. 모두 참일 때만 모든 mutation을 하나의 commit으로
적용한다.** 다른 caller는 commit의 중간 상태를 관찰할 수 없다. Condition 하나라도 거짓이면
`Conflict`를 반환하고 mutation과 version 증가는 0이다. `Conflict`는 실패한 condition이나
current value를 반환하지 않는다.

### 4.1 수용 공간 counter

수용 공간처럼 여러 caller가 동시에 같은 값을 더하고 빼는 집계는 `Version` 조건으로 gate하지 않는다.
`Version` 조건은 서로 다른 object의 생성끼리도 충돌시키기 때문이다. 이런 값은 **bare decimal counter
key**(§8의 counter와 같은 형식: sign·leading zero 없는 `0..2^63-1`)로 저장하고 다음 두 연산만 쓴다.

- `SumAtMost(keys, delta, limit)` condition: 나열한 key들의 현재 값(없으면 `0`) 합에 `delta`를 더한
  값이 `limit` 이하일 때만 참이다.
- `Add(key, delta)` mutation: key 값에 `delta`(음수 가능)를 더해 Put한다. 결과가 `0`보다 작으면 batch
  전체가 `Corrupt`로 끝나고 mutation은 0이다. `Corrupt`는 `Conflict`와 다른 결과이며 Store 데이터 손상을
  뜻한다([Location runtime §6.1](01-location-runtime.ko.md)의 반납 음수 판정). 이 연산이 읽은 key 값이 canonical
  decimal(`0..2^63-1`)이 아니거나 `Add` 결과가 `2^63-1`을 넘어도 batch 전체가 `Corrupt`다. Framework는
  `Corrupt`를 `DataLost`로 끝낸다. §8 ID counter의 소진 행(`2^63-1`)만 `Corrupt`가 아니라 `GenerationExhausted`다.

Limit이 `0`(제한 없음, [Location runtime §3.3](01-location-runtime.ko.md))인 차원에는 `SumAtMost`를
넣지 않는다. Provider는 이 두 연산이 가리키는 key만 숫자로 해석한다. 다른 key는 여전히 opaque다. 같은 batch의
`SumAtMost`와 `Add`는 하나의 commit에서 평가·적용된다. `Add`만 있고 조건이 없는 batch는 다른
caller의 `Add`와 충돌하지 않는다. 값 비교 compare만 있는 Store(공식 etcd provider)는 읽고 계산한 뒤
revision compare로 commit하고, 그 사이 다른 caller가 같은 key를 바꿨으면 provider 안에서 다시 시도한다 —
이 재시도는 Framework에 `Conflict`로 보이지 않는다. `SumAtMost`가 거짓이면 그때만 `Conflict`다.

유한 상한 차원의 `SumAtMost`를 넣은 예약 batch가 `Conflict`로 끝나면 Framework는 이 순서로 판정한다. 먼저
그 operation의 authority 조건을 다시 읽어 자격을 확인한다 — 바뀌었으면 그 operation의 기존 `Conflict` 처리를
따른다. 자격이 같으면 같은 `SumAtMost` 조건만 넣고 mutation이 없는 batch로 다시 검사한다. 거짓이면 그
후보 MeshNode를 수용 공간 소진으로 판정해 placement의 기존 소진 처리(진단 reason `capacity_exceeded`)를 따르고, 참이면 그 operation의 deadline 안에서 batch를 다시 구성해 제출한다.

Framework는 MeshNode 수용 공간을 Mesh 이름·RID·차원(Actor 총수, Spot 총수, Spot 종류·type별 수)·상태
(`active`, `pending`)마다 counter key 하나로 둔다. 예약은 차원마다 `SumAtMost([active, pending], n,
limit)`와 `Add(pending, n)`을, commit은 `Add(pending, -n)`과 `Add(active, n)`을, 반납은 `Add(..., -n)`을
그 authority 변경과 같은 batch에 넣는다.

수용 공간 counter의 logical key는 `zlink:v12:capacity\0<mesh>\0<rid>\0<dimension>\0<state>`이다. `<mesh>`는
MeshName의 UTF-8 bytes, `<rid>`는 descriptor key와 같은 lowercase `routingIdHex`, `<state>`는 `active` 또는
`pending`이다. `<dimension>`은 `actors`, `spots`, 또는 `spot-type\0<objectKind>\0<stableType>`이며
`<objectKind>`는 allocation의 `userSpot`·`instanceSpot`([Location runtime §3.3](01-location-runtime.ko.md)), `<stableType>`은 UTF-8
bytes다. 네 언어가 이 key 하나를 쓴다. **상한은 예약에서만 검사한다** — commit과 relocation 이동은
이미 예약한 공간을 옮기므로 그 사이 limit이 낮아져도 실패하지 않는다.

Batch에는 다음 bound를 적용한다.

- Condition과 mutation에 나타난 unique key 합계는 최대 2,048개다.
- Encoded request는 최대 4 MiB다.
- 같은 key를 condition 안에서 또는 mutation 안에서 두 번 사용하지 않는다.
- `Applied`는 각 `Put`의 opaque version과 commit에서 관측한 하나의 `StoreNow`를 반환한다.

User Spot participant 전체를 이 batch 하나에 넣지 않는다. Framework는 이동 대상 목록
페이지 하나당 최대 1,024개 항목과 encoded 1 MiB로 제한한 immutable inventory chunk를
미리 저장한다 — 이 페이지 상한은 위 CAS batch의 unique key 합계 상한과는 다른 대상에
적용되는 별개의 수치다. 마지막 batch에는 aggregate authority, inventory root·count·digest와
capacity counter처럼 공개 시점에 함께 바뀌어야 하는 작은 record만 넣는다.

따라서 한 User Spot에 속할 수 있는 Actor 총수는 batch의 2,048-key 제한으로 정하지 않는다.
Provider는 inventory chunk, participant와 aggregate의 의미를 해석하지 않는다.

## 5. 크기를 제한한 snapshot scan

Snapshot scan은 복구와 maintenance가 Framework record를 제한된 크기로 읽게 한다.

- Prefix는 UTF-8 `0..1024` bytes이며 key와 같은 방식으로 대소문자를 구분해 그대로 비교한다.
- 첫 page 요청에는 cursor가 없다. Provider는 크기를 제한한 snapshot을 만들고 다음 page가
  있으면 opaque cursor를 반환한다.
- 같은 cursor의 다음 page는 처음 고정한 snapshot만 읽는다.
- Snapshot을 고정할 때 그 관측의 `StoreNow`도 함께 고정한다. 모든 page는 이 시각을 `StoreNow`로
  반환하고 만료 판정에도 이 시각만 사용한다. Provider instance가 실행되는 host의 local clock으로
  대신하지 않는다.
- Page limit은 `1..1000`이고 encoded page 크기는 최대 4 MiB다.
- Cursor는 opaque UTF-8 `1..4096` bytes다.
- Snapshot이 더 이상 존재하지 않거나 cursor가 유효하지 않으면 `Expired`를 반환한다.

Framework는 `Expired`를 받으면 이전 page 결과를 버리고 첫 page부터 다시 읽는다. Scan item은
복구 후보일 뿐이므로 mutation 전에 직접 읽기와 expected version 조건으로 다시
확인한다.

Cursor encoding과 snapshot 보존 구조는 provider implementation detail이다.

## 6. Cancellation, 결과 유실과 오류

Operation 시작 전 cancellation은 I/O와 commit 시작을 막는다. Operation 시작 뒤 cancellation,
timeout 또는 transport error가 발생하면 commit 여부가 불명확할 수 있다. Provider는 이를
성공이나 `Conflict`로 추정하지 않는다. Framework가 직접 읽기와 expected version으로 결과를
재구성할 수 있어야 한다.

입력 bound 위반과 같은 key를 condition 또는 mutation 안에서 중복 지정한 caller 오류는
언어별 argument validation error다. `Missing`, `Conflict`와 `Expired`는 정상적인 closed
result다. Provider-specific failure는 Framework가 Store failure로 분류할 수 있어야 하지만
저장소의 명령이나 key layout 정보를 application public API에 노출하지 않는다.

Input bytes는 asynchronous operation이 끝날 때까지 변경되지 않아야 한다. Provider가 그 뒤에도
보관하려면 복사한다. Success result의 bytes는 consumer가 사용하는 동안 stable해야 한다.

Framework가 결과 관찰을 끝낸 호출([Host relocation §14](05-host-relocation-flow.ko.md#14-shutdown과-relocate의-경쟁)의
인계)도 provider는 그 asynchronous operation이 끝날 때까지 input과 호출 자원을 유지한다. 그
완료는 runtime callback이나 후속 Store 호출을 시작하지 않는다.

## 7. 등록과 provider instance 수명

Provider instance의 등록 조건과 Framework root의 소유권은
[Location runtime §2](01-location-runtime.ko.md#2-역할과-책임--provider-vs-framework)를 따른다.
Framework가 instance 수명을 소유하는 구성에서는 Store를 사용하는 runtime과 background
operation, Shutdown이 수명 보관자에게 인계한 provider 호출이 모두 끝난 뒤 정확히 한 번
정리한다. 인계한 호출이 남아 있으면 그 정리는 마지막 수명 보관자가 이어받는다. 여러 instance가 물리 connection을 공유할 때
중복 정리를 막는 책임은 provider 구현에 있다.

### 7.1 공식 메모리 provider

접속, 방, API 같은 모든 역할을 한 process에서 돌리는 서버를 위한 공식 provider다. 기본 Framework package가
제공하며 설정과 바깥 프로그램이 없다. §2~§6의 계약을 다른 provider와 똑같이 지키므로 Framework의 동작은 달라지지 않는다.

| 항목 | 계약 |
|---|---|
| 범위 | Record는 그 instance 안에만 있다. 다른 instance나 다른 process와 공유하지 않는다. |
| 수명 | 저장한 내용은 process와 함께 사라진다. 다시 시작한 process의 새 Store에는 아래의 두 시작값 key만 있다. |
| Version | Instance를 만들 때 암호학적 난수 16 bytes를 만들어 모든 version 앞에 붙인다. 전체 길이는 [§3](#3-key-value-version과-clock)의 상한을 지킨다. 그래서 다시 시작한 뒤에도 이전에 발급한 version이 나오지 않는다. |
| Store 시각 | Instance를 만들 때의 system clock 시각에, 그 뒤 monotonic clock으로 흐른 시간을 더한 값이다. 실행 중에 system clock이 바뀌어도 남은 lease 시간은 바뀌지 않는다. |
| Generation의 시작값 | Instance를 만들 때 `zlink:v12:generation-floor`와 `zlink:v11:owner-counter`([§8](#8-generation-counter))를 그때의 Store 시각(Unix epoch 밀리초)으로, 만료 없이 쓴다. 그 시각이 1보다 작으면 1을 쓴다. 다시 시작하기 전에 받은 ActorRef·SpotRef가 같은 ID로 새로 만든 object를 가리키지 않게 하기 위해서다. |
| 만료된 record | 다시 읽지 않는 record도 만료 뒤에 메모리에서 지운다. 끝까지 읽지 않은 scan snapshot은 첫 page를 반환한 뒤 적어도 1분 동안 이어 읽을 수 있고, 그 뒤에 지운다. 지운 snapshot의 cursor에는 `Expired`를 반환한다. 1분이나 만료 시각이 지난 뒤 정확히 언제 지우는지는 계약이 아니다. 지우기 전에도 만료된 record는 `Missing`이다. |

Generation의 시작값은 새 instance를 만들 때의 system clock 시각(밀리초)이 앞서 발급한 값보다 클 때만 그 값보다 크다.
System clock이 뒤로 갔거나, 같은 밀리초 안에 다시 만들었거나, 앞선 instance가 밀리초마다 하나보다 빠르게 계속 발급했으면
이 보장이 없다.

**여러 process가 서로를 찾아야 하면 이 provider를 쓰지 않는다.** 이 provider를 등록한 process 둘은 서로의 descriptor와
object를 보지 못하고, 같은 ID의 object를 각자 만든다. Framework는 이 구성을 알아채지 못한다. 옮겨 갈 다른 process가
없으므로 점검할 때 object를 다른 서버로 옮기는 것도 할 수 없다.

## 8. Generation counter

다음 logical key는 언어 공통의 하나의 계약이다. Framework가 만들어 SPI로 읽고 쓰며, provider version이나 저장소의 내부
counter가 아니다. 각 counter는 현재 owner가 속한 host process lifecycle을 구분하는
[OwnerLeaseGeneration](../00-foundation/02-glossary.ko.md#owner-lease-generation), 같은
ActorId·Spot ID의 서로 다른 logical incarnation을 구분하는
[ObjectGeneration](../00-foundation/02-glossary.ko.md#objectgeneration), 또는 같은 object
incarnation 안에서 authority owner가 바뀐 순서를 나타내는
[AuthorityOwnerGeneration](../00-foundation/02-glossary.ko.md#authority-owner-generation)
값을 발급한다.

| Logical key | 발급 값 |
|---|---|
| `zlink:v11:owner-counter` | `OwnerLeaseGeneration` |
| `zlink:v12:object-counter\0<kind>\0<id>` | 그 Actor·Spot ID의 `ObjectGeneration` |
| `zlink:v12:authority-owner-counter\0<kind>\0<id>` | 그 Actor·Spot ID의 `AuthorityOwnerGeneration` |

`<kind>`는 `actor` 또는 `spot`이고 `<id>`는 공개 ActorId·SpotId의 UTF-8 bytes다.
**`ObjectGeneration`과 `AuthorityOwnerGeneration` counter는 ID마다 하나다.** 두 값은 같은 ID 안의
incarnation과 owner 순서만 구분하고, 서로 다른 ID의 값을 비교해 실행 여부를 정하는 규칙은 없다.
따라서 서로 다른 object의 생성·commit은 counter 조건으로 충돌하지 않는다.

- **보존:** ID별 counter 행은 object 삭제, authority 정리, retention 만료로 지우지 않는다. caller의
  ActorRef·SpotRef에는 수명 상한이 없으므로([Location runtime §7.1](01-location-runtime.ko.md)), 행이
  사라진 뒤 같은 ID가 낮은 값을 다시 받으면 옛 ref의 제어가 새 incarnation에 닿을 수 있다. 저장 공간은
  발급한 ID 수에 비례한다.
- **시작값:** 행이 없을 때 다음 값은 `zlink:v12:generation-floor`(bare decimal)의 값이다. 이 key는 Store를 초기화하는 쪽만
  쓸 수 있고, 한 번 쓰면 바꾸지 않는다. 쓰지 않아도 되며, 이 key가 없으면 `1`로 본다.
- **Relocation:** aggregate relocation은 participant마다 그 ID의 `authority-owner-counter`에서 하나씩
  발급한다. 전역 연속 범위를 나눠 주지 않는다.

각 value는 sign, leading zero, JSON envelope, `recordVersion`이 없는 bare UTF-8 canonical
decimal이다. 행이 없으면 다음 값은 `owner-counter`는 `1`, ID별 counter는 위의 시작값이다. `v`를 발급하면 CAS로
`v + 1`을 Put한다. `n`개 묶음 발급은 `owner-counter`에만 쓰며 `v..v+n-1`을 발급하고 `v+n`을 Put한다. 저장 가능한 counter 범위는 `1..2^63-1`이며,
`0`은 저장하거나 발급하지 않는다. `2^63-1`을 저장한 행은 소진 상태이며 typed
`GenerationExhausted` 결과를 반환하고 record와 counter를 모두 바꾸지 않는다. 따라서 최대로
발급할 수 있는 값은 `2^63-2`다.

**Counter mutation은 그 값이 gate하는 record와 같은 conditional write batch에 반드시 들어가야 한다.** ID별 counter도
같다 — 그 ID의 record와 같은 batch에서 발급한다. Counter logical key는 `authority\0` 및 descriptor scan-preimage prefix
밖에 둔다.

Framework 0.36 이하가 쓰던 Store는 읽거나 변환하지 않는다. 비우고 시작한다([§8.2](#82-저장-형식)).

### 8.1 Store ID

Store ID는 Location Store의 namespace 하나를 가리키는 무작위 값이다. Framework가 만들어 SPI로 읽고 쓰며 provider는 해석하지 않는다.
쓰임은 [Location runtime §5.1](01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)이 정한다.

| Logical key | 값 |
|---|---|
| `store-id` | 암호학적 난수 16 bytes. 만료를 걸지 않는다. |

- **만들기:** [§8.2](#82-저장-형식)의 형식을 판정한 뒤에만 만든다. 기억한 Store ID가 없는 process만 `Missing(store-id)` 조건으로 `Put`한다. 여러 host가 동시에 시작해도 하나만 성공하며,
  실패한 host는 다시 읽어 그 값을 쓴다.
- **바꾸지 않는다.** 한 번 만든 값을 고치거나 지우지 않는다. 길이가 16 bytes가 아니면 Store 데이터 손상이다.
- **조건은 `Value`로 건다.** `Version`은 provider가 발급하므로, §3의 구성 요구를 지키지 않고 다시 만든 저장소가 같은 version을 낼 수 있다. Store가
  바뀐 것을 알아채는 이 조건은 그 요구에 기대지 않는다.
- 옛 사본으로 되돌린 Store는 Store ID가 같으므로 이 값으로 알아챌 수 없다. §1의 후퇴 판정을 따른다.

### 8.2 저장 형식

Location Store 하나를 함께 쓰는 node는 모두 같은 저장 형식을 쓴다. Node는 Location Store를 쓰는 초기화를 시작하기 전에
`zlink:v12:format` key를 읽고 그 값으로 정한다. 이 Store에 무엇이든 쓰는 일은 모두 이 판정 뒤에 한다.

| 값 | 할 일 |
|---|---|
| `single-store` | 그대로 시작한다. |
| 없음 | Store ID를 정한 뒤([§8.1](#81-store-id)) `single-store`를 Put하고 시작한다. 조건은 이 key의 `Missing`과 기억한 Store ID의 `Value`다. `Conflict`나 응답 유실이면 이 key와 Store ID를 다시 읽는다. Store ID가 기억한 것과 같으면 이 표로 정하고, 다르거나 없으면 [Location runtime §5.1](01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)의 Store가 바뀐 때를 따른다. |
| `converted` | Framework 0.36 이하가 쓰던 Store다. 아무것도 쓰지 않고 startup configuration error로 멈춘다. |
| 그 밖의 값 | 아무것도 쓰지 않고 startup configuration error로 멈춘다. |

`converted`에서 멈출 때의 오류는 할 일을 말한다: `The Location Store was used by Framework 0.36 or earlier. Stop
every server, empty the store, and start again.` 0.36이 쓰던 record에는 이 판이 읽지 않는 것이 있으므로
([Location runtime §3.4](01-location-runtime.ko.md#34-여러-언어가-같은-record를-읽고-쓰는-방법)) 옮기지 않고 비우게 한다. 0.36 이하의 node도 `single-store`를 읽으면
모르는 값으로 보고 멈춘다. 다만 빈 Store에서 두 판이 동시에 시작하면 0.36의 Java·Kotlin node는 이 key를 쓰는 데 지고도 값을 다시 확인하지
않아 함께 실행될 수 있다. 그래서 0.36 이하의 node를 모두 멈춘 뒤에 이 판을 시작한다.

## 9. 검증 요구

공개 표면인 Location Store SPI 세 operation의 반환값만으로 다음을 확인한다. 각 항목은 test 하나로
이어진다.

- Exact read가 bytes, version, optional expiry와 `StoreNow`를 같은 관측으로 반환한다.
- 만료된 value는 provider clock 기준 `Missing`이고 durable value는 explicit delete 전까지
  유지된다.
- Condition 하나가 실패하면 모든 mutation과 version 증가가 0이다.
- 만료된 key에 읽기 때 받은 version으로 `Version` 조건을 걸면 `Conflict`이고 mutation은 0이다.
- `Value`는 같은 bytes로 `Put`해 version과 expiry가 바뀌어도 참이고, bytes 변경·삭제·만료 시
  거짓이며 그때 batch mutation은 0이다.
- 최대 2,048 unique key와 encoded 4 MiB request가 하나의 atomic commit으로 적용된다.
- Scan page가 같은 snapshot을 사용하며 snapshot 또는 cursor가 유효하지 않으면 `Expired`를
  반환한다.
- 같은 snapshot의 모든 page가 첫 page와 같은 `StoreNow`를 반환하고, 첫 page 뒤에 만료 시각이
  지난 item도 그 snapshot의 page에는 그대로 나온다. Provider host의 local clock을 Store 시각과
  다르게 맞춰도 결과가 같다.
- Cursor는 4,096 bytes까지 opaque하게 왕복하고 page는 1,000 item·4 MiB bound를 지킨다.
- Cancellation이나 결과 유실 뒤 직접 읽기와 version으로 commit 여부를 재구성할 수 있다.
- Provider의 public declaration에 authority·reservation·aggregate DTO와 key layout type이 없다.
- Store ID가 없는 Store에서 host 여럿이 동시에 시작하면 하나의 값만 남고 모두 그 값을 쓴다.
- `zlink:v12:generation-floor`가 없는 Store에서 처음 만든 object의 `ObjectGeneration`은 `1`이고, 있으면 그 값이다.
- 메모리 provider의 instance 둘에 같은 key를 차례로 `Put`하면 두 version이 다르고, 한쪽에 쓴 record는 다른 쪽에서
  `Missing`이다.
- 메모리 provider를 쓰는 동안 system clock을 앞이나 뒤로 바꿔도 `StoreNow`는 흐른 시간만큼만 늘고, 만료되지 않은
  record는 계속 `Found`다.
- 앞선 instance가 발급한 `ObjectGeneration`보다 큰 system clock 시각(밀리초)에 메모리 provider의 새 instance를 만들면,
  같은 ID로 처음 만든 object의 `ObjectGeneration`은 앞선 값보다 크다.
- 메모리 provider의 새 instance를 `Scan`하면 두 시작값 key만 나온다. System clock이 Unix epoch 이전이면 두 값은 `1`이다.

---

[Location·Relocation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 01. Location runtime](01-location-runtime.ko.md) · [다음: 04. Relocation 흐름](04-relocation-flow.ko.md)
